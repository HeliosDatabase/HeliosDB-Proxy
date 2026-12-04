//! Switchover hold gate, and the query buffer it grew out of.
//!
//! During a planned switchover, automatic standby promotion, or (opt-in) while
//! the write leader is lost, the daemon closes a gate in front of new writes
//! instead of letting them reach the old primary. Each request that has to wait
//! keeps its own pending message in its own session and takes a [`HoldPermit`]:
//! this module only admits, counts, bounds and wakes those sessions. Nothing is
//! replayed outside the session that sent it, so a held statement keeps its
//! role, settings, temporary tables, prepared statements and transaction.
//!
//! ```text
//!   begin_hold ──► Buffering ──► release / primary change / max hold ──► Passthrough
//!                    │
//!   request ── hold(deadline) ──► HoldPermit::wait ──► Released | TimedOut
//! ```
//!
//! The gate check is one atomic load ([`SwitchoverBuffer::holds_requests`]).
//! Behind `closed: AtomicBool`, [`HoldScope`] records whether the hold covers
//! the whole cluster (`HoldScope::Global`) or a shard slot range
//! (`HoldScope::ShardRange`, S4-ready for `PX-W09` range hand-overs without
//! touching the PG-wire hot path).

use parking_lot::Mutex;
use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicU8, AtomicUsize, Ordering};
use std::sync::OnceLock;
use std::time::Duration;
use tokio::sync::{broadcast, oneshot, Notify};
use tokio::time::Instant;

use super::{ProxyError, Result};
use crate::metrics_hist::{HistogramSnapshot, LatencyHistogram};

/// Buffer configuration
#[derive(Debug, Clone)]
pub struct BufferConfig {
    /// Longest a hold (or a buffering window) lasts (default: 5s). The hold
    /// ends at this age whatever else happens; a query queued with
    /// [`SwitchoverBuffer::buffer_query`] that waited longer completes with
    /// [`BufferResult::Timeout`].
    pub buffer_timeout: Duration,
    /// Most requests held at once by [`SwitchoverBuffer::hold`], and,
    /// separately, most queries queued by [`SwitchoverBuffer::buffer_query`]
    /// (default: 10000).
    pub max_buffered_queries: usize,
    /// Most bytes of statement text and parameters queued by
    /// [`SwitchoverBuffer::buffer_query`] (default: 100MB).
    pub max_buffer_memory: usize,
    /// While queued queries are being replayed (`Draining`), whether new
    /// requests pass the gate (`true`, the default) or keep waiting until the
    /// replay ends.
    pub allow_queries_during_drain: bool,
}

impl Default for BufferConfig {
    fn default() -> Self {
        Self {
            buffer_timeout: Duration::from_secs(5),
            max_buffered_queries: 10000,
            max_buffer_memory: 100 * 1024 * 1024, // 100MB
            allow_queries_during_drain: true,
        }
    }
}

/// A buffered query waiting to be executed
#[derive(Debug)]
pub struct BufferedQuery {
    /// SQL statement
    pub sql: String,
    /// Query parameters
    pub params: Vec<Vec<u8>>,
    /// Time when query was buffered
    pub buffered_at: std::time::Instant,
    /// Channel to send result back to client
    pub response_tx: oneshot::Sender<BufferResult>,
    /// Client identifier (for logging/debugging)
    pub client_id: u64,
}

/// Result of a buffered query after replay
#[derive(Debug)]
pub enum BufferResult {
    /// Query executed successfully
    Success,
    /// Query failed with error
    Error(String),
    /// Query timed out while buffered
    Timeout,
    /// Switchover was cancelled/failed
    SwitchoverFailed,
}

/// Buffer state
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BufferState {
    /// Normal operation: the gate is open.
    Passthrough,
    /// A hold is active: new requests wait at the gate.
    Buffering,
    /// Queued queries are being replayed ([`SwitchoverBuffer::drain`]).
    Draining,
}

impl BufferState {
    fn from_u8(v: u8) -> Self {
        match v {
            1 => BufferState::Buffering,
            2 => BufferState::Draining,
            _ => BufferState::Passthrough,
        }
    }

    /// Lower-case name, as the admin API reports it.
    pub fn as_str(self) -> &'static str {
        match self {
            BufferState::Passthrough => "passthrough",
            BufferState::Buffering => "holding",
            BufferState::Draining => "draining",
        }
    }

    /// The value of the `heliosdb_proxy_switchover_state` gauge: 0 open,
    /// 1 holding, 2 draining.
    pub fn gauge(self) -> u8 {
        match self {
            BufferState::Passthrough => 0,
            BufferState::Buffering => 1,
            BufferState::Draining => 2,
        }
    }
}

/// Scope of an active switchover hold (`PX-W05` / S4-ready for `PX-W09`).
///
/// Stored behind `closed: AtomicBool` inside `HoldInfo`, so normal operation
/// pays only one shared L1d atomic load (`holds_requests()`).
#[derive(Debug, Clone, PartialEq, Eq, Default, serde::Serialize, serde::Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum HoldScope {
    /// Cluster-wide hold across all write targets.
    #[default]
    Global,
    /// Shard slot-range hold (`start_slot..=end_slot`) for S4 range hand-overs.
    ShardRange {
        shard_id: String,
        start_slot: u16,
        end_slot: u16,
    },
}

impl HoldScope {
    /// Whether this hold scope applies to `(shard_id, slot)`.
    ///
    /// - `Global` matches every request.
    /// - `ShardRange` matches when the shard matches (or is unspecified) and
    ///   `slot` falls in `start_slot..=end_slot` (or `slot` is `None`,
    ///   conservatively holding unslotted writes).
    pub fn matches(&self, shard_id: Option<&str>, slot: Option<u16>) -> bool {
        match self {
            HoldScope::Global => true,
            HoldScope::ShardRange {
                shard_id: target_shard,
                start_slot,
                end_slot,
            } => {
                if shard_id.is_some_and(|id| id != target_shard) {
                    return false;
                }
                match slot {
                    Some(s) => s >= *start_slot && s <= *end_slot,
                    None => true,
                }
            }
        }
    }

    /// Combine two active scopes conservatively so a broader hold never
    /// narrows an already-active one.
    fn widen(&mut self, other: HoldScope) {
        if *self == HoldScope::Global || other == HoldScope::Global {
            *self = HoldScope::Global;
            return;
        }
        if *self != other {
            *self = HoldScope::Global;
        }
    }
}

/// Why a hold began. A stronger reason replaces a weaker one when a hold is
/// asked for while one is already active
/// (`Manual > Cutover > Promotion > LeaderLost`), so an operator's hold is not
/// ended by a standby promotion finishing or the leader coming back.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HoldReason {
    /// The write leader was lost (`[switchover] auto_hold_on_leader_loss`).
    LeaderLost,
    /// Automatic standby promotion (`[auto_promote]`) is in flight.
    Promotion,
    /// A migration cutover (`POST /api/migration/cutover` with `hold_ms`).
    Cutover,
    /// An operator (`POST /api/switchover`, or [`SwitchoverBuffer::start_buffering`]).
    Manual,
}

impl HoldReason {
    /// Lower-case name, as the admin API reports it.
    pub fn as_str(self) -> &'static str {
        match self {
            HoldReason::LeaderLost => "leader_lost",
            HoldReason::Promotion => "promotion",
            HoldReason::Cutover => "cutover",
            HoldReason::Manual => "manual",
        }
    }

    fn rank(self) -> u8 {
        match self {
            HoldReason::LeaderLost => 0,
            HoldReason::Promotion => 1,
            HoldReason::Cutover => 2,
            HoldReason::Manual => 3,
        }
    }
}

/// Why a hold ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReleaseCause {
    /// An operator released it (or [`SwitchoverBuffer::stop_buffering`]).
    Manual,
    /// The write leader moved to another node.
    PrimaryChanged,
    /// The write leader the hold was waiting for is back.
    LeaderRestored,
    /// Standby promotion (`[auto_promote]`) completed or aborted.
    Promotion,
    /// The cutover that held writes finished.
    Cutover,
    /// The hold reached [`BufferConfig::buffer_timeout`].
    MaxHold,
}

impl ReleaseCause {
    /// Lower-case name, for structured logs and telemetry.
    pub fn as_str(self) -> &'static str {
        match self {
            ReleaseCause::Manual => "manual",
            ReleaseCause::PrimaryChanged => "primary_changed",
            ReleaseCause::LeaderRestored => "leader_restored",
            ReleaseCause::Promotion => "promotion",
            ReleaseCause::Cutover => "cutover",
            ReleaseCause::MaxHold => "max_hold",
        }
    }
}

/// How a held request's wait ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HoldOutcome {
    /// The gate opened (a release, a primary change, or the maximum hold
    /// time): the request goes on.
    Released,
    /// The request's own deadline passed first: it must not be sent.
    TimedOut,
}

/// Why [`SwitchoverBuffer::hold`] did not hold a request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HoldError {
    /// No hold is active for this scope (or the active hold has just reached
    /// its maximum age): the request goes on at once.
    NotHolding,
    /// [`BufferConfig::max_buffered_queries`] requests are held already.
    Full,
}

impl std::fmt::Display for HoldError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            HoldError::NotHolding => write!(f, "no switchover hold is active"),
            HoldError::Full => write!(f, "the switchover hold is full"),
        }
    }
}

impl std::error::Error for HoldError {}

/// A request held at the gate. Dropping it (the request's task was
/// cancelled, or it was answered) frees its place.
pub struct HoldPermit<'a> {
    buffer: &'a SwitchoverBuffer,
    deadline: Instant,
    /// When the hold this request waits on reaches its maximum age.
    expires: Option<Instant>,
    generation: u64,
    since: Instant,
}

impl HoldPermit<'_> {
    /// Wait until the gate opens or the request's deadline passes. A hold
    /// past its maximum age is ended here (it releases every request).
    pub async fn wait(&mut self) -> HoldOutcome {
        loop {
            // Registered before the state is read: a transition after the
            // read finds this permit counted (`hold` counted it before this
            // call) and wakes it.
            let woken = self.buffer.wake.notified();
            tokio::pin!(woken);
            woken.as_mut().enable();
            if !self.buffer.closes(self.buffer.load_state()) {
                return HoldOutcome::Released;
            }
            let until = match self.expires {
                Some(expires) if expires < self.deadline => expires,
                _ => self.deadline,
            };
            tokio::select! {
                _ = woken => {}
                _ = tokio::time::sleep_until(until) => {
                    let now = Instant::now();
                    if self.expires.is_some_and(|e| e <= self.deadline && now >= e) {
                        self.buffer.end_hold(Some(self.generation), ReleaseCause::MaxHold);
                        // A new hold may have begun meanwhile: wait on it.
                        let (generation, expires, _) = self.buffer.current_hold();
                        self.generation = generation;
                        self.expires = expires;
                        continue;
                    }
                    self.buffer.stats.hold_timeouts.fetch_add(1, Ordering::Relaxed);
                    return HoldOutcome::TimedOut;
                }
            }
        }
    }

    /// How long this request has been held.
    pub fn held_for(&self) -> Duration {
        self.since.elapsed()
    }
}

impl Drop for HoldPermit<'_> {
    fn drop(&mut self) {
        self.buffer.stats.held_now.fetch_sub(1, Ordering::AcqRel);
        self.buffer.hold_seconds().record(self.since.elapsed());
    }
}

/// The current hold, as the admin API reports it.
#[derive(Debug, Clone)]
pub struct HoldStatus {
    pub state: BufferState,
    /// Why the active hold began (`None` without one).
    pub reason: Option<HoldReason>,
    /// Active hold scope (`None` when not holding).
    pub scope: Option<HoldScope>,
    /// How long the active hold has lasted.
    pub held_for: Option<Duration>,
    /// Requests waiting at the gate now.
    pub held_requests: usize,
    /// Counts every hold begun since start.
    pub generation: u64,
}

/// The active hold, under [`SwitchoverBuffer::hold_info`].
#[derive(Debug, Default)]
struct HoldInfo {
    generation: u64,
    reason: Option<HoldReason>,
    scope: HoldScope,
    since: Option<Instant>,
}

/// The queued queries and the bytes they hold, under one lock so the
/// capacity checks cannot be overtaken between the check and the push.
#[derive(Default)]
struct Queue {
    items: VecDeque<BufferedQuery>,
    memory: usize,
    hold_since: Option<std::time::Instant>,
}

/// Shorthand alias used by the sharding range-handover gate (`PX-W09` `S4`).
pub type SwitchoverGate = SwitchoverBuffer;

/// Switchover hold gate and query buffer.
pub struct SwitchoverBuffer {
    /// Configuration
    config: BufferConfig,
    /// The gate is closed: a request must wait (`Buffering`, or `Draining`
    /// without `allow_queries_during_drain`). One atomic load on the request
    /// path while it is open.
    closed: AtomicBool,
    /// The state is `Buffering`.
    buffering: AtomicBool,
    /// The [`BufferState`], as `u8`.
    state: AtomicU8,
    /// The active hold. A hold begins and ends under this lock.
    hold_info: Mutex<HoldInfo>,
    /// Wakes the held requests on a state change.
    wake: Notify,
    /// State changes, for subscribers of [`Self::subscribe`].
    events: broadcast::Sender<BufferState>,
    /// Queued queries ([`Self::buffer_query`]).
    queue: Mutex<Queue>,
    /// Statistics
    stats: BufferStats,
    /// How long each held request waited. Built at the first use, so a
    /// buffer used only as a query queue allocates nothing for it.
    hold_seconds: OnceLock<LatencyHistogram>,
    /// Its bucket bounds in milliseconds (`None`: the defaults).
    hold_buckets_ms: Option<Box<[f64]>>,
}

impl SwitchoverBuffer {
    /// Create a new switchover buffer
    pub fn new(config: BufferConfig) -> Self {
        let (events, _) = broadcast::channel(16);
        Self {
            config,
            closed: AtomicBool::new(false),
            buffering: AtomicBool::new(false),
            state: AtomicU8::new(BufferState::Passthrough as u8),
            hold_info: Mutex::new(HoldInfo::default()),
            wake: Notify::new(),
            events,
            queue: Mutex::new(Queue::default()),
            stats: BufferStats::default(),
            hold_seconds: OnceLock::new(),
            hold_buckets_ms: None,
        }
    }

    /// Use these bucket bounds (milliseconds, see
    /// [`crate::metrics_hist::validate_buckets_ms`]) for the hold-time
    /// histogram.
    pub fn with_latency_buckets(mut self, bounds_ms: &[f64]) -> Self {
        self.hold_buckets_ms = Some(bounds_ms.into());
        self.hold_seconds = OnceLock::new();
        self
    }

    /// The hold-time histogram, built at its first use.
    fn hold_seconds(&self) -> &LatencyHistogram {
        self.hold_seconds
            .get_or_init(|| match self.hold_buckets_ms.as_deref() {
                Some(bounds_ms) => LatencyHistogram::new(bounds_ms),
                None => LatencyHistogram::new(&crate::metrics_hist::default_latency_buckets_ms()),
            })
    }

    /// The configuration.
    pub fn config(&self) -> &BufferConfig {
        &self.config
    }

    /// Whether new requests must wait at the gate: one atomic load. The
    /// maximum hold age is applied by [`Self::hold`], [`Self::state`] and
    /// [`Self::hold_status`], not here.
    #[inline]
    pub fn holds_requests(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }

    /// Check if currently buffering (a hold is active).
    pub fn is_buffering(&self) -> bool {
        self.buffering.load(Ordering::Acquire)
    }

    /// Get current state (ending a hold past its maximum age first).
    pub fn state(&self) -> BufferState {
        self.expire_if_due();
        self.load_state()
    }

    fn load_state(&self) -> BufferState {
        BufferState::from_u8(self.state.load(Ordering::SeqCst))
    }

    /// Subscribe to state changes
    pub fn subscribe(&self) -> broadcast::Receiver<BufferState> {
        self.events.subscribe()
    }

    /// Whether `state` keeps requests at the gate.
    fn closes(&self, state: BufferState) -> bool {
        match state {
            BufferState::Buffering => true,
            BufferState::Draining => !self.config.allow_queries_during_drain,
            BufferState::Passthrough => false,
        }
    }

    /// Publish `state` and wake the held requests, if any.
    fn set_state(&self, state: BufferState) {
        self.buffering
            .store(state == BufferState::Buffering, Ordering::Release);
        self.closed.store(self.closes(state), Ordering::Release);
        // Stored before the held count is read, and a held request counts
        // itself before it reads the state: one of the two sees the other.
        self.state.store(state as u8, Ordering::SeqCst);
        if self.stats.held_now.load(Ordering::SeqCst) > 0 {
            self.wake.notify_waiters();
        }
        let _ = self.events.send(state);
    }

    /// When the hold `info` describes reaches its maximum age.
    fn expiry(&self, info: &HoldInfo) -> Option<Instant> {
        info.since.map(|since| since + self.config.buffer_timeout)
    }

    /// The active hold's generation, expiry, and scope (no expiry outside
    /// `Buffering`: the hold fields may be stale after a drain).
    fn current_hold(&self) -> (u64, Option<Instant>, HoldScope) {
        let info = self.hold_info.lock();
        let buffering = self.is_buffering();
        let expires = if buffering { self.expiry(&info) } else { None };
        let scope = if buffering {
            info.scope.clone()
        } else {
            HoldScope::Global
        };
        (info.generation, expires, scope)
    }

    /// End a hold that has reached its maximum age.
    fn expire_if_due(&self) {
        if !self.is_buffering() {
            return;
        }
        let (generation, expires, _) = self.current_hold();
        if expires.is_some_and(|e| Instant::now() >= e) {
            self.end_hold(Some(generation), ReleaseCause::MaxHold);
        }
    }

    /// Begin a cluster-wide (`HoldScope::Global`) hold for `reason`: new
    /// requests wait at the gate until it ends.
    pub fn begin_hold(&self, reason: HoldReason) -> Option<u64> {
        self.begin_hold_scoped(reason, HoldScope::Global)
    }

    /// Begin a scoped hold (`HoldScope::Global` or `HoldScope::ShardRange`).
    ///
    /// Returns the hold's generation when this call began it, or `None` when
    /// one was active already (its reason is raised to `reason` if stronger,
    /// its scope is widened if needed, and its start / maximum age stays).
    pub fn begin_hold_scoped(&self, reason: HoldReason, scope: HoldScope) -> Option<u64> {
        let mut info = self.hold_info.lock();
        let std_now = std::time::Instant::now();
        let now = Instant::from_std(std_now);
        if self.is_buffering() && self.expiry(&info).is_none_or(|e| now < e) {
            if info.reason.is_none_or(|r| r.rank() < reason.rank()) {
                info.reason = Some(reason);
            }
            info.scope.widen(scope);
            return None;
        }
        info.generation += 1;
        info.reason = Some(reason);
        info.scope = scope;
        info.since = Some(now);
        self.queue.lock().hold_since = Some(std_now);
        self.set_state(BufferState::Buffering);
        self.stats
            .buffering_sessions
            .fetch_add(1, Ordering::Relaxed);
        tracing::info!(
            reason = reason.as_str(),
            max_hold_ms = self.config.buffer_timeout.as_millis() as u64,
            "switchover hold begun: new writes wait at the gate"
        );
        Some(info.generation)
    }

    /// End the active hold (`generation`: only that hold). The state becomes
    /// `Passthrough`, or `Draining` while queued queries wait for
    /// [`Self::drain`] or [`Self::fail_all`]. Wakes every held request.
    /// Returns whether a hold ended.
    fn end_hold(&self, generation: Option<u64>, cause: ReleaseCause) -> bool {
        let mut info = self.hold_info.lock();
        if !self.is_buffering() || generation.is_some_and(|g| g != info.generation) {
            return false;
        }
        let held_for = info.since.map(|s| s.elapsed()).unwrap_or_default();
        let reason = info.reason.take();
        info.scope = HoldScope::Global;
        info.since = None;
        let queued = {
            let mut q = self.queue.lock();
            q.hold_since = None;
            q.items.len()
        };
        self.set_state(if queued == 0 {
            BufferState::Passthrough
        } else {
            BufferState::Draining
        });
        let held = self.stats.held_now.load(Ordering::Acquire);
        if cause == ReleaseCause::MaxHold {
            self.stats.forced_releases.fetch_add(1, Ordering::Relaxed);
            tracing::warn!(
                reason = reason.map_or("none", HoldReason::as_str),
                held_ms = held_for.as_millis() as u64,
                held,
                queued,
                "switchover hold reached its maximum age and was released"
            );
        } else {
            tracing::info!(
                reason = reason.map_or("none", HoldReason::as_str),
                cause = cause.as_str(),
                held_ms = held_for.as_millis() as u64,
                held,
                queued,
                "switchover hold released"
            );
        }
        true
    }

    /// Release the active hold (whatever began it). Returns whether one was
    /// active.
    pub fn release(&self) -> bool {
        self.end_hold(None, ReleaseCause::Manual)
    }

    /// Release the active hold for `cause`. Returns whether one was active.
    pub fn release_for(&self, cause: ReleaseCause) -> bool {
        self.end_hold(None, cause)
    }

    /// Release the hold `generation` (from [`Self::begin_hold`]) if it is
    /// still the active one.
    pub fn release_generation(&self, generation: u64, cause: ReleaseCause) -> bool {
        self.end_hold(Some(generation), cause)
    }

    /// Release the active hold only if `reason` is why it is held.
    pub fn release_if_reason(&self, reason: HoldReason, cause: ReleaseCause) -> bool {
        let generation = {
            let info = self.hold_info.lock();
            if info.reason != Some(reason) {
                return false;
            }
            info.generation
        };
        self.end_hold(Some(generation), cause)
    }

    /// Hold a request at the gate until `deadline`.
    pub fn hold(&self, deadline: Instant) -> std::result::Result<HoldPermit<'_>, HoldError> {
        self.hold_for_slot(deadline, None, None)
    }

    /// Hold a request targeting `(shard_id, slot)` at the gate until
    /// `deadline`. Returns [`HoldError::NotHolding`] when the gate is open,
    /// when the active hold is scoped to a disjoint shard/slot range, or when
    /// the active hold has reached its maximum age; returns [`HoldError::Full`]
    /// when [`BufferConfig::max_buffered_queries`] requests are held already.
    pub fn hold_for_slot(
        &self,
        deadline: Instant,
        shard_id: Option<&str>,
        slot: Option<u16>,
    ) -> std::result::Result<HoldPermit<'_>, HoldError> {
        if !self.holds_requests() {
            return Err(HoldError::NotHolding);
        }
        let (generation, expires, scope) = self.current_hold();
        if self.is_buffering() && expires.is_some_and(|e| Instant::now() >= e) {
            self.end_hold(Some(generation), ReleaseCause::MaxHold);
            return Err(HoldError::NotHolding);
        }
        if !scope.matches(shard_id, slot) {
            return Err(HoldError::NotHolding);
        }
        let cap = self.config.max_buffered_queries;
        let mut cur = self.stats.held_now.load(Ordering::Relaxed);
        loop {
            if cur >= cap {
                self.stats.hold_refused.fetch_add(1, Ordering::Relaxed);
                return Err(HoldError::Full);
            }
            match self.stats.held_now.compare_exchange_weak(
                cur,
                cur + 1,
                Ordering::SeqCst,
                Ordering::Relaxed,
            ) {
                Ok(_) => break,
                Err(actual) => cur = actual,
            }
        }
        self.stats.held_total.fetch_add(1, Ordering::Relaxed);
        Ok(HoldPermit {
            buffer: self,
            deadline,
            expires,
            generation,
            since: Instant::now(),
        })
    }

    /// The active hold (ending one past its maximum age first).
    pub fn hold_status(&self) -> HoldStatus {
        self.expire_if_due();
        let info = self.hold_info.lock();
        let state = self.load_state();
        let holding = state == BufferState::Buffering;
        HoldStatus {
            state,
            reason: info.reason.filter(|_| holding),
            scope: holding.then(|| info.scope.clone()),
            held_for: info.since.filter(|_| holding).map(|s| s.elapsed()),
            held_requests: self.stats.held_now.load(Ordering::Acquire),
            generation: info.generation,
        }
    }

    /// How long held requests waited.
    pub fn hold_histogram(&self) -> HistogramSnapshot {
        self.hold_seconds().snapshot()
    }

    /// Start buffering (called when switchover begins): a manual hold.
    pub fn start_buffering(&self) {
        self.begin_hold(HoldReason::Manual);
    }

    /// Stop buffering (called when switchover completes or fails). With no
    /// query queued the state returns to `Passthrough`; otherwise it stays
    /// `Draining` until [`Self::drain`] or [`Self::fail_all`].
    pub fn stop_buffering(&self) {
        self.end_hold(None, ReleaseCause::Manual);
    }

    /// Buffer a query (returns receiver for result)
    #[inline]
    pub fn buffer_query(
        &self,
        sql: String,
        params: Vec<Vec<u8>>,
        client_id: u64,
    ) -> Result<oneshot::Receiver<BufferResult>> {
        if !self.is_buffering() {
            return Err(ProxyError::Internal("Not in buffering mode".to_string()));
        }

        let query_size = if params.is_empty() {
            sql.len()
        } else {
            sql.len() + params.iter().map(|p| p.len()).sum::<usize>()
        };
        let now = std::time::Instant::now();

        let mut queue = self.queue.lock();
        if queue
            .hold_since
            .is_some_and(|s| now.saturating_duration_since(s) > self.config.buffer_timeout)
        {
            return Err(ProxyError::Timeout("Buffer timeout exceeded".to_string()));
        }
        if queue.items.len() >= self.config.max_buffered_queries {
            self.stats.rejected_queries.fetch_add(1, Ordering::Relaxed);
            return Err(ProxyError::PoolExhausted("Buffer full".to_string()));
        }
        if queue.memory + query_size > self.config.max_buffer_memory {
            self.stats.rejected_queries.fetch_add(1, Ordering::Relaxed);
            return Err(ProxyError::PoolExhausted(
                "Buffer memory exhausted".to_string(),
            ));
        }

        let (response_tx, response_rx) = oneshot::channel();
        queue.items.push_back(BufferedQuery {
            sql,
            params,
            buffered_at: now,
            response_tx,
            client_id,
        });
        queue.memory += query_size;
        drop(queue);
        self.stats.buffered_queries.fetch_add(1, Ordering::Relaxed);

        Ok(response_rx)
    }

    /// Drain buffer and replay queries to new primary
    pub async fn drain<F, Fut>(&self, execute_fn: F)
    where
        F: Fn(String, Vec<Vec<u8>>) -> Fut,
        Fut: std::future::Future<Output = Result<()>>,
    {
        tracing::info!("Switchover buffer: draining buffer");

        let queries = {
            let mut queue = self.queue.lock();
            queue.memory = 0;
            queue.hold_since = None;
            std::mem::take(&mut queue.items)
        };

        let total = queries.len();
        let mut success = 0;
        let mut failed = 0;
        let mut timed_out = 0;
        let mut now = std::time::Instant::now();

        for (idx, query) in queries.into_iter().enumerate() {
            if idx > 0 {
                now = std::time::Instant::now();
            }
            if now.saturating_duration_since(query.buffered_at) > self.config.buffer_timeout {
                let _ = query.response_tx.send(BufferResult::Timeout);
                timed_out += 1;
                continue;
            }

            match execute_fn(query.sql, query.params).await {
                Ok(()) => {
                    let _ = query.response_tx.send(BufferResult::Success);
                    success += 1;
                }
                Err(e) => {
                    let _ = query.response_tx.send(BufferResult::Error(e.to_string()));
                    failed += 1;
                }
            }
        }

        self.stats
            .replayed_queries
            .fetch_add(success, Ordering::Relaxed);
        self.stats
            .failed_replays
            .fetch_add(failed, Ordering::Relaxed);
        self.stats
            .timed_out_queries
            .fetch_add(timed_out, Ordering::Relaxed);

        self.return_to_passthrough();

        tracing::info!(
            "Switchover buffer: drained {} queries (success: {}, failed: {}, timeout: {})",
            total,
            success,
            failed,
            timed_out
        );
    }

    /// Fail all buffered queries (called if switchover fails)
    pub fn fail_all(&self, error: &str) {
        let queries = {
            let mut queue = self.queue.lock();
            queue.memory = 0;
            queue.hold_since = None;
            std::mem::take(&mut queue.items)
        };

        let query_count = queries.len();

        for query in queries {
            let _ = query.response_tx.send(BufferResult::SwitchoverFailed);
        }

        self.stats
            .failed_replays
            .fetch_add(query_count as u64, Ordering::Relaxed);

        self.return_to_passthrough();

        tracing::warn!(
            "Switchover buffer: failed {} queries due to: {}",
            query_count,
            error
        );
    }

    fn return_to_passthrough(&self) {
        self.set_state(BufferState::Passthrough);
    }

    /// Get current buffer length
    pub fn len(&self) -> usize {
        self.queue.lock().items.len()
    }

    /// Check if buffer is empty
    pub fn is_empty(&self) -> bool {
        self.queue.lock().items.is_empty()
    }

    /// Get buffer statistics
    pub fn stats(&self) -> BufferStatsSnapshot {
        let (current_buffer_size, current_memory_usage) = {
            let queue = self.queue.lock();
            (queue.items.len(), queue.memory)
        };
        BufferStatsSnapshot {
            buffering_sessions: self.stats.buffering_sessions.load(Ordering::Relaxed),
            buffered_queries: self.stats.buffered_queries.load(Ordering::Relaxed),
            replayed_queries: self.stats.replayed_queries.load(Ordering::Relaxed),
            failed_replays: self.stats.failed_replays.load(Ordering::Relaxed),
            timed_out_queries: self.stats.timed_out_queries.load(Ordering::Relaxed),
            rejected_queries: self.stats.rejected_queries.load(Ordering::Relaxed),
            current_buffer_size,
            current_memory_usage,
            held_requests: self.stats.held_now.load(Ordering::Acquire),
            held_total: self.stats.held_total.load(Ordering::Relaxed),
            hold_timeouts: self.stats.hold_timeouts.load(Ordering::Relaxed),
            hold_refused: self.stats.hold_refused.load(Ordering::Relaxed),
            forced_releases: self.stats.forced_releases.load(Ordering::Relaxed),
        }
    }
}

/// Internal statistics (atomic counters)
#[derive(Default)]
struct BufferStats {
    buffering_sessions: AtomicU64,
    buffered_queries: AtomicU64,
    replayed_queries: AtomicU64,
    failed_replays: AtomicU64,
    timed_out_queries: AtomicU64,
    rejected_queries: AtomicU64,
    held_now: AtomicUsize,
    held_total: AtomicU64,
    hold_timeouts: AtomicU64,
    hold_refused: AtomicU64,
    forced_releases: AtomicU64,
}

/// Statistics snapshot
#[derive(Debug, Clone)]
pub struct BufferStatsSnapshot {
    /// Holds begun.
    pub buffering_sessions: u64,
    pub buffered_queries: u64,
    pub replayed_queries: u64,
    pub failed_replays: u64,
    pub timed_out_queries: u64,
    pub rejected_queries: u64,
    pub current_buffer_size: usize,
    pub current_memory_usage: usize,
    /// Requests waiting at the gate now.
    pub held_requests: usize,
    /// Requests held since start.
    pub held_total: u64,
    /// Held requests whose own deadline passed before the gate opened.
    pub hold_timeouts: u64,
    /// Requests refused because the hold was full.
    pub hold_refused: u64,
    /// Holds ended because they reached their maximum age.
    pub forced_releases: u64,
}

// ── Complete Read-Only Single-Statement Classifier (`PX-W05` Audit Fix #1) ──

/// Strictly sorted allowlist of SQL syntax keywords and pure PostgreSQL built-in
/// functions permitted to precede `(` in a provably pure read-only statement.
///
/// Excludes sequence mutators (`nextval`, `setval`), configuration mutators
/// (`set_config`), advisory locks (`pg_advisory_*`), administrative / WAL /
/// replication functions (`pg_promote`, `pg_notify`, `pg_terminate_backend`,
/// `txid_current`, `pg_current_xact_id`, etc.), large-object mutators, and
/// arbitrary user-defined functions (which may be `VOLATILE` and write rows).
const PURE_READ_CALL_ALLOWLIST: &[&str] = &[
    "abs",
    "acos",
    "acosh",
    "age",
    "all",
    "and",
    "any",
    "any_value",
    "array",
    "array_agg",
    "array_append",
    "array_cat",
    "array_dims",
    "array_fill",
    "array_length",
    "array_lower",
    "array_ndims",
    "array_position",
    "array_positions",
    "array_prepend",
    "array_remove",
    "array_replace",
    "array_to_json",
    "array_to_string",
    "array_upper",
    "as",
    "asc",
    "ascii",
    "asin",
    "asinh",
    "atan",
    "atan2",
    "atanh",
    "avg",
    "bernoulli",
    "between",
    "bit_and",
    "bit_count",
    "bit_length",
    "bit_or",
    "bit_xor",
    "bool_and",
    "bool_or",
    "btrim",
    "by",
    "cardinality",
    "case",
    "cast",
    "cbrt",
    "ceil",
    "ceiling",
    "char_length",
    "character_length",
    "chr",
    "clock_timestamp",
    "coalesce",
    "col_description",
    "collate",
    "concat",
    "concat_ws",
    "convert",
    "convert_from",
    "convert_to",
    "corr",
    "cos",
    "cosh",
    "cot",
    "count",
    "covar_pop",
    "covar_samp",
    "cross",
    "cube",
    "cume_dist",
    "current_database",
    "current_query",
    "current_schema",
    "current_schemas",
    "current_setting",
    "date",
    "date_bin",
    "date_part",
    "date_trunc",
    "decode",
    "degrees",
    "dense_rank",
    "desc",
    "distinct",
    "div",
    "else",
    "encode",
    "end",
    "every",
    "except",
    "exists",
    "exp",
    "extract",
    "factorial",
    "fetch",
    "filter",
    "first",
    "first_value",
    "floor",
    "following",
    "for",
    "format",
    "from",
    "full",
    "gcd",
    "gen_random_uuid",
    "generate_series",
    "generate_subscripts",
    "get_bit",
    "get_byte",
    "greatest",
    "group",
    "grouping",
    "has_column_privilege",
    "has_database_privilege",
    "has_function_privilege",
    "has_schema_privilege",
    "has_table_privilege",
    "having",
    "in",
    "inet_client_addr",
    "inet_client_port",
    "inet_server_addr",
    "inet_server_port",
    "initcap",
    "inner",
    "intersect",
    "interval",
    "is",
    "isfinite",
    "join",
    "json_agg",
    "json_array_elements",
    "json_array_elements_text",
    "json_array_length",
    "json_build_array",
    "json_build_object",
    "json_each",
    "json_each_text",
    "json_exists",
    "json_extract_path",
    "json_extract_path_text",
    "json_object",
    "json_object_agg",
    "json_object_keys",
    "json_populate_record",
    "json_populate_recordset",
    "json_query",
    "json_scalar",
    "json_serialize",
    "json_strip_nulls",
    "json_table",
    "json_to_record",
    "json_to_recordset",
    "json_typeof",
    "json_value",
    "jsonb_agg",
    "jsonb_array_elements",
    "jsonb_array_elements_text",
    "jsonb_array_length",
    "jsonb_build_array",
    "jsonb_build_object",
    "jsonb_each",
    "jsonb_each_text",
    "jsonb_extract_path",
    "jsonb_extract_path_text",
    "jsonb_insert",
    "jsonb_object",
    "jsonb_object_agg",
    "jsonb_object_keys",
    "jsonb_path_exists",
    "jsonb_path_match",
    "jsonb_path_query",
    "jsonb_path_query_array",
    "jsonb_path_query_first",
    "jsonb_populate_record",
    "jsonb_populate_recordset",
    "jsonb_pretty",
    "jsonb_set",
    "jsonb_set_lax",
    "jsonb_strip_nulls",
    "jsonb_to_record",
    "jsonb_to_recordset",
    "jsonb_typeof",
    "justify_days",
    "justify_hours",
    "justify_interval",
    "lag",
    "last_value",
    "lateral",
    "lcm",
    "lead",
    "least",
    "left",
    "length",
    "limit",
    "ln",
    "localtime",
    "localtimestamp",
    "log",
    "log10",
    "lower",
    "lpad",
    "ltrim",
    "make_date",
    "make_interval",
    "make_time",
    "make_timestamp",
    "make_timestamptz",
    "max",
    "md5",
    "min",
    "mod",
    "mode",
    "natural",
    "next",
    "nlevel",
    "not",
    "now",
    "nth_value",
    "ntile",
    "null",
    "nullif",
    "nulls",
    "num_nonnulls",
    "num_nulls",
    "obj_description",
    "octet_length",
    "offset",
    "on",
    "only",
    "or",
    "order",
    "outer",
    "over",
    "overlay",
    "parse_ident",
    "partition",
    "percent_rank",
    "percentile_cont",
    "percentile_disc",
    "pg_backend_pid",
    "pg_client_encoding",
    "pg_column_size",
    "pg_conf_load_time",
    "pg_current_wal_flush_lsn",
    "pg_current_wal_insert_lsn",
    "pg_current_wal_lsn",
    "pg_database_size",
    "pg_get_constraintdef",
    "pg_get_expr",
    "pg_get_functiondef",
    "pg_get_indexdef",
    "pg_get_userbyid",
    "pg_get_viewdef",
    "pg_has_role",
    "pg_indexes_size",
    "pg_is_in_recovery",
    "pg_last_wal_receive_lsn",
    "pg_last_wal_replay_lsn",
    "pg_last_xact_replay_timestamp",
    "pg_postmaster_start_time",
    "pg_relation_size",
    "pg_size_bytes",
    "pg_size_pretty",
    "pg_sleep",
    "pg_sleep_for",
    "pg_sleep_until",
    "pg_table_size",
    "pg_total_relation_size",
    "pg_typeof",
    "pi",
    "position",
    "power",
    "preceding",
    "quote_ident",
    "quote_literal",
    "quote_nullable",
    "radians",
    "random",
    "range",
    "rank",
    "regexp_count",
    "regexp_instr",
    "regexp_like",
    "regexp_match",
    "regexp_matches",
    "regexp_replace",
    "regexp_split_to_array",
    "regexp_split_to_table",
    "regexp_substr",
    "regr_avgx",
    "regr_avgy",
    "regr_count",
    "regr_intercept",
    "regr_r2",
    "regr_slope",
    "regr_sxx",
    "regr_sxy",
    "regr_syy",
    "repeat",
    "repeatable",
    "replace",
    "returning",
    "reverse",
    "right",
    "rollup",
    "round",
    "row",
    "row_number",
    "row_to_json",
    "rows",
    "rpad",
    "rtrim",
    "scale",
    "select",
    "set_bit",
    "set_byte",
    "sets",
    "sha224",
    "sha256",
    "sha384",
    "sha512",
    "sign",
    "sin",
    "sinh",
    "some",
    "split_part",
    "sqrt",
    "starts_with",
    "statement_timestamp",
    "stddev",
    "stddev_pop",
    "stddev_samp",
    "string_agg",
    "string_to_array",
    "string_to_table",
    "strpos",
    "substr",
    "substring",
    "sum",
    "system",
    "table",
    "tablesample",
    "tan",
    "tanh",
    "then",
    "time",
    "timeofday",
    "timestamp",
    "to_ascii",
    "to_char",
    "to_date",
    "to_hex",
    "to_json",
    "to_jsonb",
    "to_number",
    "to_timestamp",
    "to_tsquery",
    "to_tsvector",
    "transaction_timestamp",
    "translate",
    "trim",
    "trim_scale",
    "trunc",
    "unbounded",
    "union",
    "unnest",
    "upper",
    "using",
    "values",
    "var_pop",
    "var_samp",
    "variance",
    "version",
    "when",
    "where",
    "width_bucket",
    "window",
    "with",
    "within",
    "xmlagg",
    "xmlconcat",
    "xmlelement",
    "xmlexists",
    "xmlforest",
    "xmlparse",
    "xmlpi",
    "xmlroot",
    "xmlserialize",
    "xmltable",
];

fn is_allowed_read_call(name: &str) -> bool {
    let mut buf = [0u8; 64];
    if name.len() > buf.len() || !name.is_ascii() {
        return false;
    }
    let slice = &mut buf[..name.len()];
    slice.copy_from_slice(name.as_bytes());
    slice.make_ascii_lowercase();
    let Ok(lower) = std::str::from_utf8(slice) else {
        return false;
    };
    PURE_READ_CALL_ALLOWLIST.binary_search(&lower).is_ok()
}

fn is_forbidden_read_keyword(word: &str) -> bool {
    // Rejects any DML, DDL, procedural, lock, transaction-control, or
    // session-mutating verb anywhere inside a candidate read statement.
    const FORBIDDEN: &[&str] = &[
        "ABORT",
        "ALTER",
        "ANALYSE",
        "ANALYZE",
        "BEGIN",
        "CALL",
        "CLUSTER",
        "COMMENT",
        "COMMIT",
        "CREATE",
        "DEALLOCATE",
        "DECLARE",
        "DELETE",
        "DISCARD",
        "DO",
        "DROP",
        "EXECUTE",
        "GRANT",
        "IMPORT",
        "INSERT",
        "INTO",
        "LISTEN",
        "LOAD",
        "LOCK",
        "MERGE",
        "MOVE",
        "NOTIFY",
        "PREPARE",
        "PROGRAM",
        "REASSIGN",
        "REFRESH",
        "REINDEX",
        "RELEASE",
        "RESET",
        "REVOKE",
        "ROLLBACK",
        "SAVEPOINT",
        "SECURITY",
        "SET",
        "START",
        "TRUNCATE",
        "UNLISTEN",
        "UPDATE",
        "VACUUM",
    ];
    let mut buf = [0u8; 24];
    if word.len() > buf.len() || !word.is_ascii() {
        return false;
    }
    let slice = &mut buf[..word.len()];
    slice.copy_from_slice(word.as_bytes());
    slice.make_ascii_uppercase();
    let Ok(upper) = std::str::from_utf8(slice) else {
        return false;
    };
    FORBIDDEN.binary_search(&upper).is_ok()
}

fn has_casefold_quirk_char(word: &str) -> bool {
    !word.is_ascii() && word.chars().any(|c| matches!(c, 'İ' | 'ı' | 'ſ' | 'K'))
}

/// Returns `true` iff `sql` is provably at most one pure read-only statement
/// under both PostgreSQL backslash-escaping interpretations.
///
/// Used by the switchover hold gate (PG-wire simple & extended protocols and
/// the HTTP / GraphQL / MCP gateways) so every write or ambiguous statement —
/// including data-modifying CTEs (`WITH d AS (DELETE ...)`), `MERGE`,
/// `COPY ... FROM STDIN`, `CALL`, `DO`, `EXECUTE`, `REFRESH MATERIALIZED VIEW`,
/// `LOCK TABLE`, `SELECT ... FOR UPDATE`, `SELECT ... INTO`, `EXPLAIN ANALYZE`,
/// sequence/config/advisory-lock calls (`nextval`, `setval`, `set_config`,
/// `pg_advisory_lock`), and multi-statement batches (`SELECT 1; INSERT ...`) —
/// is held during a switchover unless `hold_reads = true` (which holds reads too).
pub fn is_pure_readonly_single_statement(sql: &str) -> bool {
    if !crate::replay_sql::single_statement(sql) {
        return false;
    }

    #[derive(Clone, Copy, PartialEq, Eq)]
    enum Lead {
        None,
        Show,
        Query,
        With,
        Copy,
    }

    for escapes in [false, true] {
        let mut lead = Lead::None;
        let mut prev_was_for = false;
        let mut prev_allows_col_list = false;
        let mut in_cte_header = false;
        let mut copy_saw_top_to = false;
        let mut copy_saw_top_stdout = false;
        let mut ok = true;

        let res = crate::replay_sql::words_reading(sql, escapes, |w| {
            if !w.quoted && has_casefold_quirk_char(w.text) {
                ok = false;
                return false;
            }
            if lead == Lead::None {
                if w.quoted || !w.text.is_ascii() {
                    ok = false;
                    return false;
                }
                lead = if w.text.eq_ignore_ascii_case("SHOW") {
                    if w.call {
                        ok = false;
                        return false;
                    }
                    Lead::Show
                } else if w.text.eq_ignore_ascii_case("TABLE") {
                    if w.call {
                        ok = false;
                        return false;
                    }
                    Lead::Query
                } else if w.text.eq_ignore_ascii_case("SELECT")
                    || w.text.eq_ignore_ascii_case("VALUES")
                    || w.text.eq_ignore_ascii_case("EXPLAIN")
                {
                    Lead::Query
                } else if w.text.eq_ignore_ascii_case("WITH") {
                    in_cte_header = true;
                    prev_allows_col_list = true;
                    Lead::With
                } else if w.text.eq_ignore_ascii_case("COPY") {
                    Lead::Copy
                } else {
                    ok = false;
                    return false;
                };
                return true;
            }

            if lead == Lead::Show {
                if w.call {
                    ok = false;
                    return false;
                }
                return true;
            }

            if !w.quoted && is_forbidden_read_keyword(w.text) {
                ok = false;
                return false;
            }

            // Reject row-locking clauses: `FOR UPDATE`, `FOR NO KEY UPDATE`,
            // `FOR SHARE`, `FOR KEY SHARE` (while allowing `SUBSTRING(x FROM 1 FOR 3)`).
            if prev_was_for
                && !w.quoted
                && (w.text.eq_ignore_ascii_case("UPDATE")
                    || w.text.eq_ignore_ascii_case("NO")
                    || w.text.eq_ignore_ascii_case("SHARE")
                    || w.text.eq_ignore_ascii_case("KEY"))
            {
                ok = false;
                return false;
            }

            if lead == Lead::Copy && w.paren_depth == 0 && !w.quoted {
                if w.text.eq_ignore_ascii_case("FROM") || w.text.eq_ignore_ascii_case("STDIN") {
                    ok = false;
                    return false;
                }
                if w.text.eq_ignore_ascii_case("TO") {
                    copy_saw_top_to = true;
                } else if copy_saw_top_to && w.text.eq_ignore_ascii_case("STDOUT") {
                    copy_saw_top_stdout = true;
                }
            }

            // Track CTE header (`WITH [RECURSIVE] cte_name(col1, col2) AS (...)`)
            // and table alias column lists (`FROM tbl AS u(col1, col2)`), where
            // an identifier followed by `(` names columns rather than calling a
            // function.
            let is_col_list_ident = prev_allows_col_list
                || (in_cte_header
                    && w.paren_depth == 0
                    && !w.quoted
                    && !w.text.eq_ignore_ascii_case("SELECT"));

            if w.call && !is_col_list_ident && (w.quoted || !is_allowed_read_call(w.text)) {
                ok = false;
                return false;
            }

            if in_cte_header
                && w.paren_depth == 0
                && !w.quoted
                && (w.text.eq_ignore_ascii_case("SELECT")
                    || w.text.eq_ignore_ascii_case("VALUES")
                    || w.text.eq_ignore_ascii_case("TABLE"))
            {
                in_cte_header = false;
            }

            prev_was_for = !w.quoted && w.text.eq_ignore_ascii_case("FOR");
            prev_allows_col_list = !w.quoted
                && (w.text.eq_ignore_ascii_case("AS")
                    || (in_cte_header
                        && w.paren_depth == 0
                        && (w.text.eq_ignore_ascii_case("WITH")
                            || w.text.eq_ignore_ascii_case("RECURSIVE"))));
            true
        });

        let Ok(saw_quoted_backslash) = res else {
            return false;
        };
        if !ok {
            return false;
        }
        if lead == Lead::Copy && !(copy_saw_top_to && copy_saw_top_stdout) {
            return false;
        }
        if !saw_quoted_backslash {
            break;
        }
    }

    true
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    #[test]
    fn allowlists_are_strictly_sorted() {
        for pair in PURE_READ_CALL_ALLOWLIST.windows(2) {
            assert!(
                pair[0] < pair[1],
                "PURE_READ_CALL_ALLOWLIST out of order: {:?} >= {:?}",
                pair[0],
                pair[1]
            );
        }
    }

    #[test]
    fn classifier_accepts_pure_reads_and_holds_every_write_shape() {
        // Pure single-statement reads pass:
        for sql in [
            "",
            " ; /* empty */ ",
            "SELECT 1",
            "/* comment */ SELECT id, lower(email), count(*) FROM users WHERE id IN (1, 2, 3)",
            "SELECT substring('abcdef' FROM 2 FOR 3), coalesce(null, 'ok')",
            "WITH active(id) AS (SELECT id FROM users WHERE enabled = true) SELECT * FROM active",
            "SHOW transaction_isolation",
            "EXPLAIN SELECT * FROM users WHERE id = 1",
            "VALUES (1, 'a'), (2, 'b')",
            "TABLE public.users",
            "COPY (SELECT id FROM public.events) TO STDOUT",
        ] {
            assert!(
                is_pure_readonly_single_statement(sql),
                "expected pure read-only: {sql}"
            );
        }

        // Every write, lock, multi-statement, procedural, or non-pure call is held:
        for sql in [
            "INSERT INTO events VALUES (1)",
            "UPDATE events SET v = 2 WHERE id = 1",
            "DELETE FROM events WHERE id = 1",
            "WITH d AS (DELETE FROM events WHERE id = 1 RETURNING id) SELECT * FROM d",
            "WITH u AS (UPDATE events SET v = 2 RETURNING id) SELECT * FROM u",
            "WITH i AS (INSERT INTO events VALUES (1) RETURNING id) SELECT * FROM i",
            "MERGE INTO target t USING src s ON t.id = s.id WHEN MATCHED THEN DELETE",
            "COPY events FROM STDIN",
            "COPY (SELECT 1) TO '/var/lib/postgresql/out.csv'",
            "COPY (SELECT 1) TO PROGRAM 'id'",
            "CALL run_job()",
            "DO $$ BEGIN PERFORM 1; END $$",
            "EXECUTE prepared_write(1)",
            "REFRESH MATERIALIZED VIEW mv_daily",
            "LOCK TABLE events IN ACCESS EXCLUSIVE MODE",
            "SELECT 1; INSERT INTO events VALUES (1)",
            "SELECT 1; SELECT 2",
            "SELECT * FROM events WHERE id = 1 FOR UPDATE",
            "SELECT * FROM events WHERE id = 1 FOR NO KEY UPDATE",
            "SELECT * FROM events WHERE id = 1 FOR SHARE",
            "SELECT * FROM events WHERE id = 1 FOR KEY SHARE",
            "SELECT * INTO events_copy FROM events",
            "EXPLAIN ANALYZE SELECT * FROM events",
            "EXPLAIN (ANALYZE, BUFFERS) SELECT * FROM events",
            "SELECT nextval('events_id_seq')",
            "SELECT setval('events_id_seq', 10)",
            "SELECT set_config('app.tenant', 'acme', false)",
            "SELECT pg_advisory_lock(42)",
            "SELECT custom_mutating_fn(1)",
            "BEGIN",
            "SET application_name = 'app'",
        ] {
            assert!(
                !is_pure_readonly_single_statement(sql),
                "expected held as potential write: {sql}"
            );
        }
    }

    #[test]
    fn hold_scope_global_and_shard_range_matching() {
        let buffer = SwitchoverBuffer::new(BufferConfig::default());
        let range = HoldScope::ShardRange {
            shard_id: "shard-0".into(),
            start_slot: 100,
            end_slot: 200,
        };
        assert!(buffer
            .begin_hold_scoped(HoldReason::Promotion, range.clone())
            .is_some());
        assert_eq!(buffer.hold_status().scope, Some(range));
        assert_eq!(buffer.hold_status().reason, Some(HoldReason::Promotion));

        // Out-of-range slot or other shard bypasses a ShardRange hold:
        assert_eq!(
            buffer.hold_for_slot(far(), Some("shard-0"), Some(50)).err(),
            Some(HoldError::NotHolding)
        );
        assert_eq!(
            buffer
                .hold_for_slot(far(), Some("shard-1"), Some(150))
                .err(),
            Some(HoldError::NotHolding)
        );
        // In-range slot or unspecified slot is held:
        assert!(buffer
            .hold_for_slot(far(), Some("shard-0"), Some(150))
            .is_ok());
        assert!(buffer.hold(far()).is_ok());

        // Merging a Manual Global hold raises reason and widens scope to Global:
        assert_eq!(buffer.begin_hold(HoldReason::Manual), None);
        assert_eq!(buffer.hold_status().reason, Some(HoldReason::Manual));
        assert_eq!(buffer.hold_status().scope, Some(HoldScope::Global));
        assert!(buffer
            .hold_for_slot(far(), Some("shard-1"), Some(50))
            .is_ok());
    }

    #[test]
    fn test_buffer_state_transitions() {
        let buffer = SwitchoverBuffer::new(BufferConfig::default());

        assert_eq!(buffer.state(), BufferState::Passthrough);
        assert!(!buffer.is_buffering());
        assert!(!buffer.holds_requests());

        buffer.start_buffering();
        assert_eq!(buffer.state(), BufferState::Buffering);
        assert!(buffer.is_buffering());
        assert!(buffer.holds_requests());

        // Nothing queued: stopping returns straight to passthrough instead
        // of leaving the buffer stuck in `Draining` with nothing to drain.
        buffer.stop_buffering();
        assert_eq!(buffer.state(), BufferState::Passthrough);
        assert!(!buffer.is_buffering());
        assert!(!buffer.holds_requests());
    }

    #[tokio::test]
    async fn stop_with_queued_queries_drains_then_passes() {
        let buffer = SwitchoverBuffer::new(BufferConfig::default());
        buffer.start_buffering();
        let rx = buffer
            .buffer_query("INSERT INTO t VALUES (1)".to_string(), vec![], 1)
            .unwrap();
        buffer.stop_buffering();
        assert_eq!(buffer.state(), BufferState::Draining);
        assert!(!buffer.holds_requests(), "allow_queries_during_drain");
        buffer.drain(|_sql, _params| async { Ok(()) }).await;
        assert_eq!(buffer.state(), BufferState::Passthrough);
        assert!(matches!(rx.await.unwrap(), BufferResult::Success));
    }

    #[tokio::test]
    async fn test_buffer_query() {
        let buffer = SwitchoverBuffer::new(BufferConfig::default());

        let result = buffer.buffer_query("SELECT 1".to_string(), vec![], 1);
        assert!(result.is_err());

        buffer.start_buffering();

        let rx = buffer
            .buffer_query("INSERT INTO t VALUES (1)".to_string(), vec![], 1)
            .unwrap();
        assert_eq!(buffer.len(), 1);

        buffer.drain(|_sql, _params| async { Ok(()) }).await;

        let result = rx.await.unwrap();
        assert!(matches!(result, BufferResult::Success));
        assert!(buffer.is_empty());
    }

    #[test]
    fn test_buffer_limits() {
        let config = BufferConfig {
            max_buffered_queries: 2,
            ..Default::default()
        };
        let buffer = SwitchoverBuffer::new(config);
        buffer.start_buffering();

        drop(buffer.buffer_query("Q1".to_string(), vec![], 1).unwrap());
        drop(buffer.buffer_query("Q2".to_string(), vec![], 2).unwrap());

        let result = buffer.buffer_query("Q3".to_string(), vec![], 3);
        assert!(result.is_err());
        assert_eq!(buffer.stats().rejected_queries, 1);
    }

    #[test]
    fn concurrent_enqueue_never_exceeds_the_cap() {
        let buffer = Arc::new(SwitchoverBuffer::new(BufferConfig {
            max_buffered_queries: 50,
            ..Default::default()
        }));
        buffer.start_buffering();
        let threads: Vec<_> = (0..8)
            .map(|t| {
                let buffer = Arc::clone(&buffer);
                std::thread::spawn(move || {
                    let mut kept = Vec::new();
                    for i in 0..40 {
                        if let Ok(rx) = buffer.buffer_query(format!("Q{t}-{i}"), vec![], t) {
                            kept.push(rx);
                        }
                    }
                    kept.len()
                })
            })
            .collect();
        let accepted: usize = threads.into_iter().map(|t| t.join().unwrap()).sum();
        assert_eq!(accepted, 50);
        assert_eq!(buffer.len(), 50);
        assert_eq!(buffer.stats().rejected_queries, 8 * 40 - 50);
    }

    fn far() -> Instant {
        Instant::now() + Duration::from_secs(3600)
    }

    #[test]
    fn hold_is_refused_when_the_gate_is_open() {
        let buffer = SwitchoverBuffer::new(BufferConfig::default());
        assert_eq!(buffer.hold(far()).err(), Some(HoldError::NotHolding));
        assert_eq!(buffer.stats().held_total, 0);
    }

    #[tokio::test]
    async fn release_wakes_every_held_request() {
        let buffer = Arc::new(SwitchoverBuffer::new(BufferConfig::default()));
        let generation = buffer.begin_hold(HoldReason::Manual).unwrap();
        let mut waiters = Vec::new();
        for _ in 0..16 {
            let buffer = Arc::clone(&buffer);
            waiters.push(tokio::spawn(async move {
                let mut permit = buffer.hold(far()).unwrap();
                permit.wait().await
            }));
        }
        while buffer.stats().held_requests < 16 {
            tokio::task::yield_now().await;
        }
        assert!(buffer.release_generation(generation, ReleaseCause::Manual));
        for w in waiters {
            assert_eq!(w.await.unwrap(), HoldOutcome::Released);
        }
        let stats = buffer.stats();
        assert_eq!(stats.held_requests, 0);
        assert_eq!(stats.held_total, 16);
        assert_eq!(buffer.hold_histogram().count(), 16);
        assert_eq!(buffer.state(), BufferState::Passthrough);
    }

    #[tokio::test]
    async fn a_cancelled_waiter_drops_its_permit() {
        let buffer = Arc::new(SwitchoverBuffer::new(BufferConfig {
            max_buffered_queries: 1,
            ..Default::default()
        }));
        buffer.begin_hold(HoldReason::Manual);
        let held = {
            let buffer = Arc::clone(&buffer);
            tokio::spawn(async move {
                let mut permit = buffer.hold(far()).unwrap();
                permit.wait().await
            })
        };
        while buffer.stats().held_requests < 1 {
            tokio::task::yield_now().await;
        }
        assert_eq!(buffer.hold(far()).err(), Some(HoldError::Full));
        held.abort();
        assert!(held.await.unwrap_err().is_cancelled());
        assert_eq!(buffer.stats().held_requests, 0);
        assert!(buffer.hold(far()).is_ok());
    }

    #[tokio::test]
    async fn hold_capacity_is_enforced() {
        let buffer = SwitchoverBuffer::new(BufferConfig {
            max_buffered_queries: 3,
            ..Default::default()
        });
        buffer.begin_hold(HoldReason::Manual);
        let permits: Vec<_> = (0..3).map(|_| buffer.hold(far()).unwrap()).collect();
        assert_eq!(buffer.hold(far()).err(), Some(HoldError::Full));
        assert_eq!(buffer.stats().hold_refused, 1);
        drop(permits);
        assert_eq!(buffer.stats().held_requests, 0);
    }

    #[tokio::test(start_paused = true)]
    async fn a_held_request_times_out_at_its_deadline() {
        let buffer = SwitchoverBuffer::new(BufferConfig {
            buffer_timeout: Duration::from_secs(60),
            ..Default::default()
        });
        buffer.begin_hold(HoldReason::Manual);
        let started = Instant::now();
        let mut permit = buffer.hold(started + Duration::from_millis(250)).unwrap();
        assert_eq!(permit.wait().await, HoldOutcome::TimedOut);
        assert!(started.elapsed() >= Duration::from_millis(250));
        drop(permit);
        assert_eq!(buffer.stats().hold_timeouts, 1);
        assert_eq!(buffer.state(), BufferState::Buffering);
    }

    #[tokio::test(start_paused = true)]
    async fn a_hold_is_released_at_its_maximum_age() {
        let buffer = Arc::new(SwitchoverBuffer::new(BufferConfig {
            buffer_timeout: Duration::from_millis(500),
            ..Default::default()
        }));
        buffer.begin_hold(HoldReason::Manual);
        let started = Instant::now();
        let mut waiters = Vec::new();
        for _ in 0..3 {
            let buffer = Arc::clone(&buffer);
            waiters.push(tokio::spawn(async move {
                let mut permit = buffer.hold(far()).unwrap();
                permit.wait().await
            }));
        }
        for w in waiters {
            assert_eq!(w.await.unwrap(), HoldOutcome::Released);
        }
        assert!(started.elapsed() >= Duration::from_millis(500));
        assert_eq!(buffer.state(), BufferState::Passthrough);
        assert_eq!(buffer.stats().forced_releases, 1);
    }

    #[tokio::test(start_paused = true)]
    async fn an_expired_hold_lets_the_next_request_through() {
        let buffer = SwitchoverBuffer::new(BufferConfig {
            buffer_timeout: Duration::from_millis(100),
            ..Default::default()
        });
        buffer.begin_hold(HoldReason::Manual);
        tokio::time::sleep(Duration::from_millis(150)).await;
        assert!(buffer.holds_requests(), "the flag alone is not re-read");
        assert_eq!(buffer.hold(far()).err(), Some(HoldError::NotHolding));
        assert!(!buffer.holds_requests());
        assert_eq!(buffer.stats().forced_releases, 1);
        buffer.begin_hold(HoldReason::Manual);
        tokio::time::sleep(Duration::from_millis(150)).await;
        assert_eq!(buffer.hold_status().state, BufferState::Passthrough);
        assert_eq!(buffer.stats().forced_releases, 2);
    }

    #[test]
    fn releases_target_their_own_hold() {
        let buffer = SwitchoverBuffer::new(BufferConfig::default());
        let first = buffer.begin_hold(HoldReason::LeaderLost).unwrap();
        assert_eq!(buffer.begin_hold(HoldReason::LeaderLost), None);
        assert!(buffer.release_generation(first, ReleaseCause::LeaderRestored));
        let second = buffer.begin_hold(HoldReason::LeaderLost).unwrap();
        assert!(!buffer.release_generation(first, ReleaseCause::LeaderRestored));
        assert!(buffer.is_buffering());
        // Promotion > LeaderLost, Cutover > Promotion, Manual > Cutover:
        assert_eq!(buffer.begin_hold(HoldReason::Promotion), None);
        assert_eq!(buffer.hold_status().reason, Some(HoldReason::Promotion));
        assert!(!buffer.release_if_reason(HoldReason::LeaderLost, ReleaseCause::LeaderRestored));
        assert_eq!(buffer.begin_hold(HoldReason::Manual), None);
        assert_eq!(buffer.hold_status().reason, Some(HoldReason::Manual));
        assert!(!buffer.release_if_reason(HoldReason::Promotion, ReleaseCause::Promotion));
        assert!(buffer.is_buffering());
        assert!(buffer.release_generation(second, ReleaseCause::PrimaryChanged));
        assert!(!buffer.is_buffering());
        assert!(!buffer.release());
    }

    #[tokio::test]
    async fn the_gate_stays_closed_while_draining_when_asked() {
        let buffer = Arc::new(SwitchoverBuffer::new(BufferConfig {
            allow_queries_during_drain: false,
            ..Default::default()
        }));
        buffer.start_buffering();
        drop(buffer.buffer_query("Q".into(), vec![], 1).unwrap());
        buffer.stop_buffering();
        assert_eq!(buffer.state(), BufferState::Draining);
        assert!(buffer.holds_requests());
        let waiter = {
            let buffer = Arc::clone(&buffer);
            tokio::spawn(async move {
                let mut permit = buffer.hold(far()).unwrap();
                permit.wait().await
            })
        };
        while buffer.stats().held_requests < 1 {
            tokio::task::yield_now().await;
        }
        buffer.drain(|_sql, _params| async { Ok(()) }).await;
        assert_eq!(waiter.await.unwrap(), HoldOutcome::Released);
    }
}
