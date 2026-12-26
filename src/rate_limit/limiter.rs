//! Rate Limiter
//!
//! Central rate limiting coordinator that combines token buckets,
//! sliding windows, and concurrency limiters.
//!
//! # One state per key
//!
//! Each key has one [`KeyState`]: its token bucket, its optional sliding
//! window and the requests waiting for one of its tokens. A state is sized
//! from the configuration it was last synced with: every configuration
//! change (an override, a SIGHUP reload) gets a new generation, and a state
//! of an older generation is resized in place at its key's next request,
//! so overrides and reloads apply to buckets that already exist. A request's
//! priority does not resize its bucket: it scales the request's charge in
//! milli-tokens, so sessions sharing a bucket may run at different priorities.
//!
//! # Bounded memory
//!
//! A key whose state holds nothing a fresh one would not (a full bucket, an
//! empty window, nobody waiting) is evicted by [`RateLimiter::evict_idle`].
//! At most `max_buckets` keys have a state of their own; the requests of any
//! other key share one overflow state, sized with the defaults, until idle
//! keys are evicted: a flood of distinct keys never grows memory and never
//! gets a fresh bucket per key.

use std::collections::HashMap;
use std::io::Write as _;
use std::net::IpAddr;
use std::sync::atomic::{AtomicU32, AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use arc_swap::ArcSwap;
use dashmap::mapref::entry::Entry;
use dashmap::DashMap;

use super::concurrency::ConcurrencyLimiter;
use super::config::{
    ExceededAction, LimitOverride, PriorityLevel, RateLimitConfig, SessionPriority,
};
use super::cost_estimator::QueryCostEstimator;
use super::metrics::{DecisionKind, RateLimitMetrics};
use super::sliding_window::SlidingWindow;
use super::token_bucket::{TokenBucket, MILLI};

/// Key for identifying rate limit buckets
#[derive(Debug, Clone, Hash, Eq, PartialEq)]
pub enum LimiterKey {
    /// Global limiter
    Global,

    /// Per-user limits
    User(String),

    /// Per-client IP limits
    ClientIp(IpAddr),

    /// Per-database limits
    Database(String),

    /// Per-tenant limits (multi-tenancy)
    Tenant(String),

    /// Per-query-pattern limits
    QueryPattern(String),

    /// Per-role limits
    Role(String),

    /// Composite key (multiple dimensions)
    Composite(Vec<LimiterKey>),
}

impl LimiterKey {
    /// Create a user key
    pub fn user(name: impl Into<String>) -> Self {
        Self::User(name.into())
    }

    /// Create a database key
    pub fn database(name: impl Into<String>) -> Self {
        Self::Database(name.into())
    }

    /// Create a tenant key
    pub fn tenant(id: impl Into<String>) -> Self {
        Self::Tenant(id.into())
    }

    /// Create a pattern key
    pub fn pattern(pattern: impl Into<String>) -> Self {
        Self::QueryPattern(pattern.into())
    }

    /// Create a composite key
    pub fn composite(keys: Vec<LimiterKey>) -> Self {
        Self::Composite(keys)
    }

    /// Parse a key as it is displayed (`user:alice`, `ip:10.0.0.7`,
    /// `db:shop`, `tenant:acme`, `global`): the form `[[rate_limit.overrides]]`
    /// and `GET /api/rate_limit?key=` take.
    pub fn parse(text: &str) -> Result<Self, String> {
        let text = text.trim();
        if text.eq_ignore_ascii_case("global") {
            return Ok(Self::Global);
        }
        let (kind, value) = text.split_once(':').ok_or_else(|| {
            format!(
                "rate-limit key {text:?} is not one of global, user:<name>, ip:<address>, \
                 db:<database>, tenant:<id>"
            )
        })?;
        if value.is_empty() {
            return Err(format!("rate-limit key {text:?} names no {kind}"));
        }
        match kind {
            "user" => Ok(Self::User(value.to_string())),
            "db" => Ok(Self::Database(value.to_string())),
            "tenant" => Ok(Self::Tenant(value.to_string())),
            "ip" => value
                .parse()
                .map(Self::ClientIp)
                .map_err(|_| format!("rate-limit key {text:?}: {value:?} is not an IP address")),
            other => Err(format!(
                "rate-limit key {text:?}: unknown kind {other:?} (global, user, ip, db, tenant)"
            )),
        }
    }
}

impl std::fmt::Display for LimiterKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            LimiterKey::Global => write!(f, "global"),
            LimiterKey::User(u) => write!(f, "user:{}", u),
            LimiterKey::ClientIp(ip) => write!(f, "ip:{}", ip),
            LimiterKey::Database(d) => write!(f, "db:{}", d),
            LimiterKey::Tenant(t) => write!(f, "tenant:{}", t),
            LimiterKey::QueryPattern(p) => write!(f, "pattern:{}", p),
            LimiterKey::Role(r) => write!(f, "role:{}", r),
            LimiterKey::Composite(keys) => {
                let parts: Vec<_> = keys.iter().map(|k| k.to_string()).collect();
                write!(f, "composite:[{}]", parts.join(","))
            }
        }
    }
}

/// Stack buffer for zero-allocation rendering of short [`LimiterKey`] values.
enum RenderedKey {
    Static(&'static str),
    Stack { buf: [u8; 192], len: usize },
    Heap(String),
}

impl RenderedKey {
    fn of(key: &LimiterKey) -> Self {
        if matches!(key, LimiterKey::Global) {
            return Self::Static("global");
        }
        let mut buf = [0u8; 192];
        let mut cursor = &mut buf[..];
        if write!(cursor, "{key}").is_ok() {
            let remaining = cursor.len();
            let len = 192 - remaining;
            Self::Stack { buf, len }
        } else {
            Self::Heap(key.to_string())
        }
    }

    fn as_str(&self) -> &str {
        match self {
            Self::Static(s) => s,
            Self::Stack { buf, len } => std::str::from_utf8(&buf[..*len]).unwrap_or(""),
            Self::Heap(s) => s.as_str(),
        }
    }
}

/// The name the overflow state's requests are counted under.
pub const OVERFLOW_KEY: &str = "overflow";

/// A `LimiterKey` paired with its pre-rendered `Display` string, and where
/// its requests' priority comes from.
#[derive(Debug)]
pub struct CachedLimiterKey {
    key: LimiterKey,
    display: Arc<str>,
    /// The user whose `priority_by_user` entry applies.
    user: Option<Arc<str>>,
    /// The client's own priority, which may only lower the user's.
    hint: Option<SessionPriority>,
    /// `generation << 3 | (level + 1)`, `0` = not resolved yet.
    resolved: AtomicU64,
}

impl CachedLimiterKey {
    /// Resolve a key and render its display string once.
    pub fn new(key: LimiterKey) -> Self {
        let display: Arc<str> = Arc::<str>::from(key.to_string());
        Self {
            key,
            display,
            user: None,
            hint: None,
            resolved: AtomicU64::new(0),
        }
    }

    /// The requests of this key run at `user`'s priority (`priority_by_user`),
    /// lowered to `hint` when the client asked for a lower one.
    pub fn with_priority_source(
        mut self,
        user: Option<&str>,
        hint: Option<SessionPriority>,
    ) -> Self {
        self.user = user.map(Arc::from);
        self.hint = hint;
        self
    }

    /// The underlying bucket key.
    pub fn key(&self) -> &LimiterKey {
        &self.key
    }

    /// The pre-rendered `Display` form, shareable without re-formatting.
    pub fn display(&self) -> &Arc<str> {
        &self.display
    }

    /// The client's own priority hint, if it gave one.
    pub fn priority_hint(&self) -> Option<SessionPriority> {
        self.hint
    }

    /// The priority this key's requests run at under `live`.
    fn priority(&self, live: &Live) -> SessionPriority {
        if self.hint.is_none() && (self.user.is_none() || live.config.priority_by_user.is_empty()) {
            return SessionPriority::Normal;
        }
        let resolved = self.resolved.load(Ordering::Relaxed);
        if resolved != 0 && resolved >> 3 == live.generation {
            return SessionPriority::from_index((resolved & 0b111) - 1);
        }
        let level = live.resolve_user_priority(self.user.as_deref(), self.hint);
        self.resolved.store(
            (live.generation << 3) | (level as u64 + 1),
            Ordering::Relaxed,
        );
        level
    }
}

impl Clone for CachedLimiterKey {
    fn clone(&self) -> Self {
        Self {
            key: self.key.clone(),
            display: Arc::clone(&self.display),
            user: self.user.clone(),
            hint: self.hint,
            resolved: AtomicU64::new(self.resolved.load(Ordering::Relaxed)),
        }
    }
}

impl From<LimiterKey> for CachedLimiterKey {
    fn from(key: LimiterKey) -> Self {
        Self::new(key)
    }
}

impl std::fmt::Display for CachedLimiterKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.display)
    }
}

impl PartialEq for CachedLimiterKey {
    fn eq(&self, other: &Self) -> bool {
        self.key == other.key
    }
}

impl Eq for CachedLimiterKey {}

/// Result of rate limit check
#[derive(Debug, Clone)]
pub enum RateLimitResult {
    /// Request allowed
    Allowed,

    /// Request should be queued (returns wait time)
    Queued(Duration),

    /// Request should be throttled (returns delay)
    Throttled(Duration),

    /// Request allowed but logged a warning
    Warned(String),

    /// Request denied
    Denied(RateLimitExceeded),
}

impl RateLimitResult {
    /// Check if request is allowed (including queued, throttled, warned)
    pub fn is_allowed(&self) -> bool {
        !matches!(self, RateLimitResult::Denied(_))
    }

    /// Get wait/delay duration if applicable
    pub fn wait_duration(&self) -> Option<Duration> {
        match self {
            RateLimitResult::Queued(d) | RateLimitResult::Throttled(d) => Some(*d),
            _ => None,
        }
    }
}

/// Rate limit exceeded error
#[derive(Debug, Clone)]
pub struct RateLimitExceeded {
    /// Which key was exceeded
    pub key: LimiterKey,

    /// Type of limit exceeded
    pub limit_type: LimitType,

    /// Current rate/count
    pub current: u64,

    /// Limit value
    pub limit: u64,

    /// When to retry
    pub retry_after: Duration,

    /// Human-readable message
    pub message: String,
}

impl std::fmt::Display for RateLimitExceeded {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{}: {} exceeded for {} ({}/{}), retry after {}ms",
            self.message,
            self.limit_type,
            self.key,
            self.current,
            self.limit,
            self.retry_after.as_millis()
        )
    }
}

impl std::error::Error for RateLimitExceeded {}

/// Type of rate limit
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LimitType {
    /// Token bucket (QPS)
    TokenBucket,
    /// Sliding window (per-minute, per-hour)
    SlidingWindow,
    /// Concurrency
    Concurrency,
}

impl std::fmt::Display for LimitType {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            LimitType::TokenBucket => write!(f, "qps"),
            LimitType::SlidingWindow => write!(f, "window"),
            LimitType::Concurrency => write!(f, "concurrency"),
        }
    }
}

/// How [`RateLimiter::admit`] admitted a request.
#[derive(Debug, Clone, PartialEq)]
pub enum Admitted {
    /// At once.
    Now,
    /// After waiting `waited` for its token: in the bucket's queue
    /// ([`DecisionKind::Queued`]) or through throttle delays
    /// ([`DecisionKind::Throttled`]).
    Waited {
        waited: Duration,
        kind: DecisionKind,
    },
    /// Over the limit, let through with a warning (`ExceededAction::Warn`).
    Warned(String),
}

impl Admitted {
    /// How long the request waited for its token, if it did.
    pub fn waited(&self) -> Option<Duration> {
        match self {
            Admitted::Waited { waited, .. } => Some(*waited),
            _ => None,
        }
    }
}

/// Why [`RateLimiter::admit`] refused a request.
#[derive(Debug, Clone)]
pub enum RateLimitRefusal {
    /// Over the limit, and the key's action is to reject.
    Exceeded(RateLimitExceeded),
    /// The bucket already had `queue_size` requests waiting for a token.
    QueueFull { key: LimiterKey, queue_size: u32 },
    /// No token within the longest wait (`max_wait`).
    TimedOut {
        key: LimiterKey,
        max_wait: Duration,
        waited: Duration,
        retry_after: Duration,
    },
    /// Its client cancelled the request while it waited `waited` for its
    /// token ([`PendingAdmission::wait`]); the request took none.
    Cancelled { key: LimiterKey, waited: Duration },
}

impl RateLimitRefusal {
    /// When a retry may be admitted.
    pub fn retry_after(&self) -> Duration {
        match self {
            RateLimitRefusal::Exceeded(e) => e.retry_after,
            RateLimitRefusal::QueueFull { .. } | RateLimitRefusal::Cancelled { .. } => {
                Duration::ZERO
            }
            RateLimitRefusal::TimedOut { retry_after, .. } => *retry_after,
        }
    }

    /// How long the request waited before it was refused, if it waited.
    pub fn waited(&self) -> Option<Duration> {
        match self {
            RateLimitRefusal::TimedOut { waited, .. }
            | RateLimitRefusal::Cancelled { waited, .. } => Some(*waited),
            RateLimitRefusal::Exceeded(_) | RateLimitRefusal::QueueFull { .. } => None,
        }
    }
}

impl std::fmt::Display for RateLimitRefusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            RateLimitRefusal::Exceeded(e) => write!(f, "{}", e.message),
            RateLimitRefusal::QueueFull { key, queue_size } => write!(
                f,
                "{queue_size} requests of {key} are already waiting for a token (queue_size)"
            ),
            RateLimitRefusal::TimedOut { key, max_wait, .. } => write!(
                f,
                "no token for {key} within {} ms (max_wait_ms)",
                max_wait.as_millis()
            ),
            RateLimitRefusal::Cancelled { key, waited } => write!(
                f,
                "cancelled by its client after waiting {} ms for a token of {key}",
                waited.as_millis()
            ),
        }
    }
}

/// Requests in flight per bucket for `[rate_limit] max_concurrent`.
type InFlightMap = DashMap<Arc<str>, u32>;

/// A bucket is at its `max_concurrent` cap: the request is refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct InFlightRefusal {
    /// The cap the bucket is at (`[rate_limit] max_concurrent`).
    pub limit: u32,
}

/// One in-flight slot of a bucket, given back when it is dropped.
pub struct BucketPermit {
    slot: Option<(Arc<InFlightMap>, Arc<str>)>,
}

impl BucketPermit {
    /// Whether the permit holds a slot of a bucket.
    pub fn holds_slot(&self) -> bool {
        self.slot.is_some()
    }
}

impl Drop for BucketPermit {
    fn drop(&mut self) {
        if let Some((map, key)) = self.slot.take() {
            release_in_flight(&map, &key);
        }
    }
}

impl std::fmt::Debug for BucketPermit {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BucketPermit")
            .field("holds_slot", &self.holds_slot())
            .finish()
    }
}

fn release_in_flight(map: &InFlightMap, key: &str) {
    let idle = match map.get_mut(key) {
        Some(mut count) => {
            *count = count.saturating_sub(1);
            *count == 0
        }
        None => false,
    };
    if idle {
        map.remove_if(key, |_, count| *count == 0);
    }
}

#[derive(Clone, Copy)]
enum ChargePriority {
    Library(PriorityLevel),
    Session(SessionPriority),
}

/// The configuration in force, with what is derived from it once per
/// change instead of per request.
struct Live {
    config: RateLimitConfig,
    /// Bumped by every change; a [`KeyState`] of another generation is
    /// resized at its next request.
    generation: u64,
    /// Milli-tokens per unit of cost for library [`PriorityLevel`] (`1000 / multiplier`).
    priority_milli: [u64; 4],
    /// Milli-tokens per unit of cost for [`SessionPriority`] (`1000 * cost_factor`).
    session_milli: [u64; 5],
    /// Overrides indexed by canonical rendered key string for zero-alloc `&str` lookup.
    overrides_by_str: HashMap<Arc<str>, LimitOverride>,
    /// The cost estimator with the configured weights.
    estimator: QueryCostEstimator,
    /// Some key queues (`ExceededAction::Queue`).
    any_queue: bool,
    /// Some bucket has an in-flight cap.
    in_flight_on: bool,
}

impl Live {
    fn new(config: RateLimitConfig, generation: u64) -> Self {
        let priority_milli = [
            PriorityLevel::Low,
            PriorityLevel::Normal,
            PriorityLevel::High,
            PriorityLevel::Critical,
        ]
        .map(|level| {
            let multiplier = config.priority_multiplier(level);
            if multiplier.is_finite() && multiplier > 0.0 {
                ((MILLI as f64 / f64::from(multiplier)).round() as u64).max(1)
            } else {
                MILLI
            }
        });
        let session_milli = [
            SessionPriority::Background,
            SessionPriority::Low,
            SessionPriority::Normal,
            SessionPriority::High,
            SessionPriority::Critical,
        ]
        .map(|level| {
            let factor = config.priority_cost_multipliers.factor(level);
            if factor.is_finite() && factor > 0.0 {
                ((MILLI as f64 * f64::from(factor)).round() as u64).max(1)
            } else {
                MILLI
            }
        });
        let overrides_by_str = config
            .overrides
            .iter()
            .map(|(k, v)| (Arc::from(k.to_string()), v.clone()))
            .collect();
        let any_queue = matches!(config.exceeded_action, ExceededAction::Queue { .. })
            || config
                .overrides
                .values()
                .any(|o| matches!(o.exceeded_action, Some(ExceededAction::Queue { .. })));
        Self {
            estimator: QueryCostEstimator::with_weights(config.cost_weights.clone()),
            in_flight_on: config.in_flight_enforced(),
            config,
            generation,
            priority_milli,
            session_milli,
            overrides_by_str,
            any_queue,
        }
    }

    fn resolve_user_priority(
        &self,
        user: Option<&str>,
        hint: Option<SessionPriority>,
    ) -> SessionPriority {
        let base = user
            .and_then(|u| self.config.priority_by_user.get(u))
            .copied()
            .unwrap_or(SessionPriority::Normal);
        hint.map_or(base, |h| h.min(base))
    }

    fn sizes_str(&self, key_str: Option<&str>) -> (u32, u32) {
        match key_str.and_then(|k| self.overrides_by_str.get(k)) {
            Some(o) => (
                o.qps.unwrap_or(self.config.default_qps),
                o.burst.unwrap_or(self.config.default_burst),
            ),
            None => (self.config.default_qps, self.config.default_burst),
        }
    }

    fn action_for_str(&self, key_str: &str) -> ExceededAction {
        self.overrides_by_str
            .get(key_str)
            .and_then(|o| o.exceeded_action.clone())
            .unwrap_or_else(|| self.config.exceeded_action.clone())
    }

    fn in_flight_cap_str(&self, key_str: &str) -> u32 {
        self.overrides_by_str
            .get(key_str)
            .and_then(|o| o.max_concurrent)
            .unwrap_or(self.config.max_in_flight)
    }

    fn charge(&self, cost: u32, prio: ChargePriority, capacity: u32) -> u64 {
        let capacity = capacity.max(1);
        let cap = match self.config.max_cost {
            0 => capacity,
            max => max.min(capacity),
        };
        let cost = u64::from(cost.clamp(1, cap.max(1)));
        let unit_milli = match prio {
            ChargePriority::Library(level) => self.priority_milli[level as usize],
            ChargePriority::Session(level) => self.session_milli[level as usize],
        };
        (cost * unit_milli).clamp(1, u64::from(capacity) * MILLI)
    }
}

/// Why a request of a key did not get its token.
#[derive(Debug, Clone, Copy)]
struct Shortfall {
    limit_type: LimitType,
    retry_after: Duration,
    current: u64,
    limit: u64,
}

impl Shortfall {
    fn into_exceeded(self, key: &LimiterKey) -> RateLimitExceeded {
        RateLimitExceeded {
            key: key.clone(),
            limit_type: self.limit_type,
            current: self.current,
            limit: self.limit,
            retry_after: self.retry_after,
            message: match self.limit_type {
                LimitType::TokenBucket => "QPS rate limit exceeded",
                LimitType::SlidingWindow => "Window rate limit exceeded",
                LimitType::Concurrency => "Concurrency limit exceeded",
            }
            .to_string(),
        }
    }
}

fn parse_or_fallback_key(key_str: &str) -> LimiterKey {
    LimiterKey::parse(key_str).unwrap_or_else(|_| LimiterKey::User(key_str.to_string()))
}

/// The limiter's state of one key: its token bucket, its window, and the
/// requests waiting for its tokens.
pub(crate) struct KeyState {
    bucket: TokenBucket,
    window: SlidingWindow,
    generation: AtomicU64,
    waiters: AtomicU32,
    window_on: std::sync::atomic::AtomicBool,
    queue: tokio::sync::Mutex<()>,
}

impl KeyState {
    fn new(live: &Live, key_str: Option<&str>) -> Self {
        let (qps, burst) = live.sizes_str(key_str);
        Self {
            bucket: TokenBucket::from_qps(qps, burst),
            window: SlidingWindow::with_sub_windows(
                live.config.window_size,
                live.config.window_max_requests,
                live.config.window_sub_windows,
            ),
            generation: AtomicU64::new(live.generation),
            waiters: AtomicU32::new(0),
            window_on: std::sync::atomic::AtomicBool::new(live.config.window_max_requests > 0),
            queue: tokio::sync::Mutex::new(()),
        }
    }

    fn sync(&self, live: &Live, key_str: Option<&str>) {
        if self.generation.load(Ordering::Acquire) == live.generation {
            return;
        }
        let (qps, burst) = live.sizes_str(key_str);
        if self.bucket.capacity() != burst
            || self.bucket.refill_rate().to_bits() != f64::from(qps).to_bits()
        {
            self.bucket.reconfigure(burst, f64::from(qps));
        }
        self.window.reconfigure(
            live.config.window_size,
            live.config.window_sub_windows,
            live.config.window_max_requests,
        );
        self.window_on
            .store(live.config.window_max_requests > 0, Ordering::Relaxed);
        self.generation.store(live.generation, Ordering::Release);
    }

    fn take(&self, milli: u64) -> Result<(), Shortfall> {
        if let Err(e) = self.bucket.try_acquire_milli(milli) {
            return Err(Shortfall {
                limit_type: LimitType::TokenBucket,
                retry_after: e.retry_after,
                current: u64::from(e.current_tokens),
                limit: u64::from(self.bucket.capacity()),
            });
        }
        if self.window_on.load(Ordering::Relaxed) {
            if let Err(e) = self.window.try_record() {
                self.bucket.return_milli(milli);
                return Err(Shortfall {
                    limit_type: LimitType::SlidingWindow,
                    retry_after: e.retry_after,
                    current: u64::from(e.current_count),
                    limit: u64::from(e.max_count),
                });
            }
        }
        Ok(())
    }

    fn give_back(&self, milli: u64) {
        self.bucket.return_milli(milli);
        if self.window_on.load(Ordering::Relaxed) {
            self.window.unrecord_n(1);
        }
    }

    fn is_idle(&self) -> bool {
        self.waiters.load(Ordering::Acquire) == 0
            && self.bucket.is_full()
            && (!self.window_on.load(Ordering::Relaxed) || self.window.is_idle())
    }
}

struct Waiter<'a> {
    state: &'a KeyState,
}

impl<'a> Waiter<'a> {
    fn join(state: &'a KeyState, queue_size: u32) -> Option<Self> {
        let mut current = state.waiters.load(Ordering::Acquire);
        loop {
            if current >= queue_size {
                return None;
            }
            match state.waiters.compare_exchange_weak(
                current,
                current + 1,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return Some(Self { state }),
                Err(actual) => current = actual,
            }
        }
    }
}

impl Drop for Waiter<'_> {
    fn drop(&mut self) {
        self.state.waiters.fetch_sub(1, Ordering::AcqRel);
    }
}

enum Decision {
    Allowed {
        overflow: bool,
    },
    Short {
        shortfall: Shortfall,
        state: Arc<KeyState>,
        milli: u64,
        overflow: bool,
    },
}

/// A key's state and limits, for `GET /api/rate_limit?key=`.
#[derive(Debug, Clone, serde::Serialize)]
pub struct KeySnapshot {
    pub key: String,
    pub tracked: bool,
    pub tokens_available: f64,
    pub bucket_capacity: u32,
    pub refill_per_second: f64,
    pub window_count: u32,
    pub window_max: u32,
    pub waiting: u32,
    pub in_flight: u32,
    pub max_in_flight: u32,
    pub overridden: bool,
    pub exceeded_action: String,
    pub requests: u64,
    pub allowed: u64,
    pub refused: u64,
    pub last_request_age_ms: Option<u64>,
}

/// The limiter as a whole, for `GET /api/rate_limit`.
#[derive(Debug, Clone, serde::Serialize)]
pub struct LimiterSummary {
    pub tracked_keys: usize,
    pub max_buckets: usize,
    pub overflow_requests: u64,
    pub overflow_admissions: u64,
    pub waiting: u64,
    pub in_flight_buckets: usize,
    pub decisions: HashMap<&'static str, u64>,
}

/// Main rate limiter
pub struct RateLimiter {
    live: ArcSwap<Live>,
    next_generation: AtomicU64,
    /// Keyed by canonical rendered `Arc<str>` so both `CachedLimiterKey` and
    /// `&str` gateway lookups borrow `&str` on hits with zero allocation.
    states: DashMap<Arc<str>, Arc<KeyState>>,
    state_count: AtomicUsize,
    overflow: Arc<KeyState>,
    overflow_display: Arc<str>,
    overflow_requests: AtomicU64,
    overflow_admissions: AtomicU64,
    concurrency: DashMap<LimiterKey, Arc<ConcurrencyLimiter>>,
    in_flight: Arc<InFlightMap>,
    metrics: Arc<RateLimitMetrics>,
    created_at: Instant,
}

impl RateLimiter {
    /// Create a new rate limiter
    pub fn new(config: RateLimitConfig) -> Self {
        let live = Live::new(config, 1);
        Self {
            overflow: Arc::new(KeyState::new(&live, None)),
            live: ArcSwap::from_pointee(live),
            next_generation: AtomicU64::new(2),
            states: DashMap::new(),
            state_count: AtomicUsize::new(0),
            overflow_display: Arc::from(OVERFLOW_KEY),
            overflow_requests: AtomicU64::new(0),
            overflow_admissions: AtomicU64::new(0),
            concurrency: DashMap::new(),
            in_flight: Arc::new(InFlightMap::new()),
            metrics: Arc::new(RateLimitMetrics::new()),
            created_at: Instant::now(),
        }
    }

    /// Create with custom cost estimator weights
    pub fn with_cost_estimator(mut config: RateLimitConfig, estimator: QueryCostEstimator) -> Self {
        config.cost_weights = estimator.weights().clone();
        Self::new(config)
    }

    /// Check rate limit for a key
    pub fn check(&self, key: &LimiterKey, cost: u32) -> RateLimitResult {
        self.check_with_priority(key, cost, PriorityLevel::Normal)
    }

    /// Check rate limit with priority
    pub fn check_with_priority(
        &self,
        key: &LimiterKey,
        cost: u32,
        priority: PriorityLevel,
    ) -> RateLimitResult {
        let live = self.live.load();
        if !live.config.enabled {
            return RateLimitResult::Allowed;
        }
        let rendered = RenderedKey::of(key);
        let key_str = rendered.as_str();
        self.check_resolved_str(
            &live,
            key,
            key_str,
            || Arc::from(key_str),
            cost,
            ChargePriority::Library(priority),
        )
    }

    /// Check rate limit for a pre-resolved key (no key rebuild, no
    /// `Display` formatting), at the key's own session priority.
    pub fn check_cached(&self, key: &CachedLimiterKey, cost: u32) -> RateLimitResult {
        let live = self.live.load();
        if !live.config.enabled {
            return RateLimitResult::Allowed;
        }
        let level = key.priority(&live);
        self.check_resolved_str(
            &live,
            &key.key,
            &key.display,
            || Arc::clone(&key.display),
            cost,
            ChargePriority::Session(level),
        )
    }

    /// Check rate limit for a pre-resolved key, with library priority.
    pub fn check_cached_with_priority(
        &self,
        key: &CachedLimiterKey,
        cost: u32,
        priority: PriorityLevel,
    ) -> RateLimitResult {
        let live = self.live.load();
        if !live.config.enabled {
            return RateLimitResult::Allowed;
        }
        self.check_resolved_str(
            &live,
            &key.key,
            &key.display,
            || Arc::clone(&key.display),
            cost,
            ChargePriority::Library(priority),
        )
    }

    fn display_for<'a>(&'a self, display: &'a Arc<str>, overflow: bool) -> &'a Arc<str> {
        if overflow {
            &self.overflow_display
        } else {
            display
        }
    }

    fn check_resolved_str(
        &self,
        live: &Live,
        key: &LimiterKey,
        key_str: &str,
        make_arc: impl FnOnce() -> Arc<str>,
        cost: u32,
        prio: ChargePriority,
    ) -> RateLimitResult {
        let start = Instant::now();
        let (result, kind, overflow) =
            match self.decide_str(live, key_str, make_arc, cost, prio, false) {
                Decision::Allowed { overflow } => {
                    if overflow {
                        self.overflow_admissions.fetch_add(1, Ordering::Relaxed);
                    }
                    (RateLimitResult::Allowed, DecisionKind::Allowed, overflow)
                }
                Decision::Short {
                    shortfall,
                    overflow,
                    ..
                } => {
                    let error = shortfall.into_exceeded(key);
                    match live.config.action_for_key(key) {
                        ExceededAction::Reject => (
                            RateLimitResult::Denied(error),
                            DecisionKind::Refused,
                            overflow,
                        ),
                        ExceededAction::Queue { max_wait } => (
                            RateLimitResult::Queued(error.retry_after.min(max_wait)),
                            DecisionKind::Queued,
                            overflow,
                        ),
                        ExceededAction::Throttle { delay } => (
                            RateLimitResult::Throttled(delay),
                            DecisionKind::Throttled,
                            overflow,
                        ),
                        ExceededAction::Warn => {
                            if overflow {
                                self.overflow_admissions.fetch_add(1, Ordering::Relaxed);
                            }
                            (
                                RateLimitResult::Warned(format!("Rate limit warning: {}", error)),
                                DecisionKind::Warned,
                                overflow,
                            )
                        }
                    }
                }
            };
        if overflow {
            self.metrics
                .record_kind(&self.overflow_display, kind, start.elapsed());
        } else {
            self.metrics.record_kind_str(key_str, kind, start.elapsed());
        }
        result
    }

    /// Zero-allocation hit-path lookup by `&str`. `make_arc` is invoked ONLY
    /// when inserting a brand-new key into `self.states`.
    fn decide_str(
        &self,
        live: &Live,
        key_str: &str,
        make_arc: impl FnOnce() -> Arc<str>,
        cost: u32,
        prio: ChargePriority,
        queue_behind: bool,
    ) -> Decision {
        if let Some(state) = self.states.get_mut(key_str) {
            return Self::decide_on(
                live,
                state.value(),
                Some(key_str),
                cost,
                prio,
                queue_behind,
                false,
            );
        }
        let max = live.config.max_buckets;
        if max > 0 && self.state_count.load(Ordering::Relaxed) >= max {
            self.overflow_requests.fetch_add(1, Ordering::Relaxed);
            return Self::decide_on(live, &self.overflow, None, cost, prio, queue_behind, true);
        }
        match self.states.entry(make_arc()) {
            Entry::Occupied(state) => Self::decide_on(
                live,
                state.get(),
                Some(key_str),
                cost,
                prio,
                queue_behind,
                false,
            ),
            Entry::Vacant(slot) => {
                self.state_count.fetch_add(1, Ordering::Relaxed);
                let state = slot.insert(Arc::new(KeyState::new(live, Some(key_str))));
                Self::decide_on(
                    live,
                    state.value(),
                    Some(key_str),
                    cost,
                    prio,
                    queue_behind,
                    false,
                )
            }
        }
    }

    fn decide_on(
        live: &Live,
        state: &Arc<KeyState>,
        key_str: Option<&str>,
        cost: u32,
        prio: ChargePriority,
        queue_behind: bool,
        overflow: bool,
    ) -> Decision {
        state.sync(live, key_str);
        let milli = live.charge(cost, prio, state.bucket.capacity());
        if queue_behind && state.waiters.load(Ordering::Acquire) > 0 {
            return Decision::Short {
                shortfall: Shortfall {
                    limit_type: LimitType::TokenBucket,
                    retry_after: Duration::ZERO,
                    current: 0,
                    limit: u64::from(state.bucket.capacity()),
                },
                state: Arc::clone(state),
                milli,
                overflow,
            };
        }
        match state.take(milli) {
            Ok(()) => Decision::Allowed { overflow },
            Err(shortfall) => Decision::Short {
                shortfall,
                state: Arc::clone(state),
                milli,
                overflow,
            },
        }
    }

    /// [`Self::admit_with`] for a request of `cost` tokens.
    pub async fn admit(
        &self,
        key: &CachedLimiterKey,
        cost: u32,
    ) -> Result<Admitted, RateLimitRefusal> {
        self.admit_with(key, |_| cost).await
    }

    /// Admit one request of `key` (at the key's priority) whose cost `cost`
    /// computes from the configuration in force (see [`CostScope`]).
    pub async fn admit_with(
        &self,
        key: &CachedLimiterKey,
        cost: impl FnOnce(&CostScope<'_>) -> u32,
    ) -> Result<Admitted, RateLimitRefusal> {
        match self.try_admit_with(key, cost) {
            Admission::Decided(result) => result,
            Admission::Pending(pending) => pending.wait(std::future::pending(), || false).await,
        }
    }

    /// Zero-allocation `&str` admission for stateless HTTP / GraphQL / MCP
    /// gateways: borrows `key_str` on existing-key hits without allocating an
    /// `Arc<str>` or `LimiterKey`, while supporting `priority_by_user`,
    /// `cost_estimation`, and async `on_limit = "queue" | "throttle"`.
    pub async fn admit_str_with(
        &self,
        key_str: &str,
        user: Option<&str>,
        hint: Option<SessionPriority>,
        cost: impl FnOnce(&CostScope<'_>) -> u32,
    ) -> Result<Admitted, RateLimitRefusal> {
        let start = Instant::now();
        let (shortfall, state, milli, overflow, action, queue_size, throttle_wait) = {
            let live = self.live.load();
            if !live.config.enabled {
                return Ok(Admitted::Now);
            }
            let cost = cost(&CostScope { live: &live });
            let level = live.resolve_user_priority(user, hint);
            let action = live.action_for_str(key_str);
            let queue_behind = live.any_queue && matches!(action, ExceededAction::Queue { .. });
            match self.decide_str(
                &live,
                key_str,
                || Arc::from(key_str),
                cost,
                ChargePriority::Session(level),
                queue_behind,
            ) {
                Decision::Allowed { overflow } => {
                    if overflow {
                        self.overflow_admissions.fetch_add(1, Ordering::Relaxed);
                        self.metrics.record_kind(
                            &self.overflow_display,
                            DecisionKind::Allowed,
                            start.elapsed(),
                        );
                    } else {
                        self.metrics.record_kind_str(
                            key_str,
                            DecisionKind::Allowed,
                            start.elapsed(),
                        );
                    }
                    return Ok(Admitted::Now);
                }
                Decision::Short {
                    shortfall,
                    state,
                    milli,
                    overflow,
                } => (
                    shortfall,
                    state,
                    milli,
                    overflow,
                    action,
                    live.config.queue_size,
                    live.config.queue_max_wait,
                ),
            }
        };
        let decided = start.elapsed();
        let parsed_key = parse_or_fallback_key(key_str);
        let record = |kind: DecisionKind| {
            if overflow {
                self.metrics
                    .record_kind(&self.overflow_display, kind, decided);
            } else {
                self.metrics.record_kind_str(key_str, kind, decided);
            }
        };
        let (throttle, max_wait, kind) = match action {
            ExceededAction::Reject => {
                record(DecisionKind::Refused);
                return Err(RateLimitRefusal::Exceeded(
                    shortfall.into_exceeded(&parsed_key),
                ));
            }
            ExceededAction::Warn => {
                if overflow {
                    self.overflow_admissions.fetch_add(1, Ordering::Relaxed);
                }
                record(DecisionKind::Warned);
                return Ok(Admitted::Warned(format!(
                    "Rate limit warning: {}",
                    shortfall.into_exceeded(&parsed_key)
                )));
            }
            ExceededAction::Queue { max_wait } => (None, max_wait, DecisionKind::Queued),
            ExceededAction::Throttle { delay } => {
                (Some(delay), throttle_wait, DecisionKind::Throttled)
            }
        };
        let outcome = self
            .wait_for_token(&state, milli, throttle, max_wait, queue_size, shortfall)
            .await;
        match outcome {
            WaitOutcome::Admitted(waited) => {
                if overflow {
                    self.overflow_admissions.fetch_add(1, Ordering::Relaxed);
                }
                record(kind);
                Ok(Admitted::Waited { waited, kind })
            }
            WaitOutcome::QueueFull(queue_size) => {
                record(DecisionKind::Refused);
                Err(RateLimitRefusal::QueueFull {
                    key: parsed_key,
                    queue_size,
                })
            }
            WaitOutcome::TimedOut {
                waited,
                retry_after,
            } => {
                record(DecisionKind::Refused);
                Err(RateLimitRefusal::TimedOut {
                    key: parsed_key,
                    max_wait,
                    waited,
                    retry_after,
                })
            }
            WaitOutcome::Cancelled(waited) => {
                record(DecisionKind::Cancelled);
                Err(RateLimitRefusal::Cancelled {
                    key: parsed_key,
                    waited,
                })
            }
        }
    }

    /// [`Self::admit_with`] up to the point a request would wait: decided
    /// at once (admitted, warned or refused), or [`Admission::Pending`],
    /// whose [`PendingAdmission::wait`] the caller may race against a
    /// cancellation. Never awaits.
    pub fn try_admit_with<'a>(
        &'a self,
        key: &'a CachedLimiterKey,
        cost: impl FnOnce(&CostScope<'_>) -> u32,
    ) -> Admission<'a> {
        let start = Instant::now();
        let (shortfall, state, milli, overflow, action, queue_size, throttle_wait) = {
            let live = self.live.load();
            if !live.config.enabled {
                return Admission::Decided(Ok(Admitted::Now));
            }
            let cost = cost(&CostScope { live: &live });
            let level = key.priority(&live);
            let action = live.config.action_for_key(&key.key);
            let queue_behind = live.any_queue && matches!(action, ExceededAction::Queue { .. });
            match self.decide_str(
                &live,
                &key.display,
                || Arc::clone(&key.display),
                cost,
                ChargePriority::Session(level),
                queue_behind,
            ) {
                Decision::Allowed { overflow } => {
                    if overflow {
                        self.overflow_admissions.fetch_add(1, Ordering::Relaxed);
                    }
                    self.metrics.record_kind(
                        self.display_for(&key.display, overflow),
                        DecisionKind::Allowed,
                        start.elapsed(),
                    );
                    return Admission::Decided(Ok(Admitted::Now));
                }
                Decision::Short {
                    shortfall,
                    state,
                    milli,
                    overflow,
                } => (
                    shortfall,
                    state,
                    milli,
                    overflow,
                    action,
                    live.config.queue_size,
                    live.config.queue_max_wait,
                ),
            }
        };
        let decided = start.elapsed();
        let display = self.display_for(&key.display, overflow);
        let (throttle, max_wait, kind) = match action {
            ExceededAction::Reject => {
                self.metrics
                    .record_kind(display, DecisionKind::Refused, decided);
                return Admission::Decided(Err(RateLimitRefusal::Exceeded(
                    shortfall.into_exceeded(&key.key),
                )));
            }
            ExceededAction::Warn => {
                if overflow {
                    self.overflow_admissions.fetch_add(1, Ordering::Relaxed);
                }
                self.metrics
                    .record_kind(display, DecisionKind::Warned, decided);
                return Admission::Decided(Ok(Admitted::Warned(format!(
                    "Rate limit warning: {}",
                    shortfall.into_exceeded(&key.key)
                ))));
            }
            ExceededAction::Queue { max_wait } => (None, max_wait, DecisionKind::Queued),
            ExceededAction::Throttle { delay } => {
                (Some(delay), throttle_wait, DecisionKind::Throttled)
            }
        };
        Admission::Pending(PendingAdmission {
            limiter: self,
            key,
            state,
            milli,
            overflow,
            throttle,
            max_wait,
            queue_size,
            kind,
            shortfall,
            decided,
        })
    }

    fn record_wait_outcome(
        &self,
        key: &LimiterKey,
        display: &Arc<str>,
        overflow: bool,
        outcome: WaitOutcome,
        (kind, max_wait, decided): (DecisionKind, Duration, Duration),
    ) -> Result<Admitted, RateLimitRefusal> {
        match outcome {
            WaitOutcome::Admitted(waited) => {
                if overflow {
                    self.overflow_admissions.fetch_add(1, Ordering::Relaxed);
                }
                self.metrics.record_kind(display, kind, decided);
                Ok(Admitted::Waited { waited, kind })
            }
            WaitOutcome::QueueFull(queue_size) => {
                self.metrics
                    .record_kind(display, DecisionKind::Refused, decided);
                Err(RateLimitRefusal::QueueFull {
                    key: key.clone(),
                    queue_size,
                })
            }
            WaitOutcome::TimedOut {
                waited,
                retry_after,
            } => {
                self.metrics
                    .record_kind(display, DecisionKind::Refused, decided);
                Err(RateLimitRefusal::TimedOut {
                    key: key.clone(),
                    max_wait,
                    waited,
                    retry_after,
                })
            }
            WaitOutcome::Cancelled(waited) => {
                self.metrics
                    .record_kind(display, DecisionKind::Cancelled, decided);
                Err(RateLimitRefusal::Cancelled {
                    key: key.clone(),
                    waited,
                })
            }
        }
    }

    async fn wait_for_token(
        &self,
        state: &KeyState,
        milli: u64,
        throttle: Option<Duration>,
        max_wait: Duration,
        queue_size: u32,
        first: Shortfall,
    ) -> WaitOutcome {
        let Some(_waiter) = Waiter::join(state, queue_size) else {
            return WaitOutcome::QueueFull(queue_size);
        };
        let started = tokio::time::Instant::now();
        let deadline = started
            .checked_add(max_wait)
            .unwrap_or_else(|| started + Duration::from_secs(86_400 * 365 * 30));
        let timed_out = |retry_after: Duration| WaitOutcome::TimedOut {
            waited: started.elapsed(),
            retry_after,
        };
        match throttle {
            None => {
                let Ok(_turn) = tokio::time::timeout_at(deadline, state.queue.lock()).await else {
                    return timed_out(first.retry_after);
                };
                loop {
                    match state.take(milli) {
                        Ok(()) => return WaitOutcome::Admitted(started.elapsed()),
                        Err(short) => {
                            let now = tokio::time::Instant::now();
                            match now.checked_add(short.retry_after) {
                                Some(due) if due <= deadline => {}
                                _ => return timed_out(short.retry_after),
                            }
                            if short.retry_after.is_zero() {
                                tokio::task::yield_now().await;
                            } else {
                                tokio::time::sleep(short.retry_after).await;
                            }
                        }
                    }
                }
            }
            Some(delay) => {
                let mut last = first;
                loop {
                    let now = tokio::time::Instant::now();
                    if now >= deadline {
                        return timed_out(last.retry_after);
                    }
                    tokio::time::sleep(delay.min(deadline - now)).await;
                    match state.take(milli) {
                        Ok(()) => return WaitOutcome::Admitted(started.elapsed()),
                        Err(short) => last = short,
                    }
                }
            }
        }
    }

    /// Charge a message that continues a request admitted already (it is
    /// never refused).
    pub async fn pace(
        &self,
        key: &CachedLimiterKey,
        cost: impl FnOnce(&CostScope<'_>) -> u32,
    ) -> Option<Duration> {
        match self.try_pace(key, cost) {
            None => None,
            Some(pending) => Some(pending.wait().await),
        }
    }

    /// [`Self::pace`] up to its wait: `None` when the message took its
    /// tokens at once (or the limiter is off), else the [`PendingPace`] to
    /// wait out. Never awaits.
    pub fn try_pace<'a>(
        &'a self,
        key: &'a CachedLimiterKey,
        cost: impl FnOnce(&CostScope<'_>) -> u32,
    ) -> Option<PendingPace<'a>> {
        let start = Instant::now();
        let live = self.live.load();
        if !live.config.enabled {
            return None;
        }
        let cost = cost(&CostScope { live: &live });
        let level = key.priority(&live);
        match self.decide_str(
            &live,
            &key.display,
            || Arc::clone(&key.display),
            cost,
            ChargePriority::Session(level),
            false,
        ) {
            Decision::Allowed { overflow } => {
                if overflow {
                    self.overflow_admissions.fetch_add(1, Ordering::Relaxed);
                }
                self.metrics.record_kind(
                    self.display_for(&key.display, overflow),
                    DecisionKind::Allowed,
                    start.elapsed(),
                );
                None
            }
            Decision::Short {
                shortfall,
                state,
                milli,
                overflow,
            } => {
                let rate = state.bucket.refill_rate();
                let min_pace = if matches!(shortfall.limit_type, LimitType::TokenBucket)
                    && rate > 0.0
                    && rate.is_finite()
                {
                    Duration::from_secs_f64((milli as f64 / MILLI as f64) / rate)
                } else {
                    Duration::ZERO
                };
                Some(PendingPace {
                    limiter: self,
                    key,
                    state,
                    milli,
                    wait: shortfall
                        .retry_after
                        .max(min_pace)
                        .min(live.config.queue_max_wait),
                    max_wait: live.config.queue_max_wait,
                    overflow,
                    start,
                    decided: start.elapsed(),
                })
            }
        }
    }

    /// Whether requests are charged their estimated cost (`[rate_limit]
    /// cost_estimation`).
    pub fn cost_estimation(&self) -> bool {
        self.live.load().config.cost_estimation_enabled
    }

    /// The cost of one execution of `sql` under the configured weights and
    /// `cost_hints` (1 without cost estimation).
    pub fn statement_cost(&self, sql: &str) -> u32 {
        let live = self.live.load();
        if !live.config.cost_estimation_enabled {
            return 1;
        }
        live.estimator.cost(sql, live.config.cost_hints)
    }

    /// Check and acquire concurrency slot (library-level limiter).
    pub fn check_concurrency(
        &self,
        key: &LimiterKey,
    ) -> Result<Arc<ConcurrencyLimiter>, RateLimitExceeded> {
        let live = self.live.load();

        if !live.config.enabled {
            return Ok(Arc::new(ConcurrencyLimiter::new(u32::MAX)));
        }

        let max = live
            .config
            .effective_concurrency(key, PriorityLevel::Normal);

        let limiter = match self.concurrency.get_mut(key) {
            Some(existing) => Arc::clone(existing.value()),
            None => self
                .concurrency
                .entry(key.clone())
                .or_insert_with(|| Arc::new(ConcurrencyLimiter::new(max)))
                .clone(),
        };

        if limiter.at_capacity() {
            return Err(RateLimitExceeded {
                key: key.clone(),
                limit_type: LimitType::Concurrency,
                current: limiter.active_count() as u64,
                limit: max as u64,
                retry_after: Duration::ZERO,
                message: "Concurrency limit exceeded".to_string(),
            });
        }

        Ok(limiter)
    }

    /// Whether some bucket has an in-flight cap (`[rate_limit]
    /// max_concurrent`, or an override's).
    pub fn in_flight_enforced(&self) -> bool {
        self.live.load().in_flight_on
    }

    /// Take one in-flight slot of `key`'s bucket.
    pub fn try_acquire_in_flight(
        &self,
        key: &CachedLimiterKey,
    ) -> Result<BucketPermit, InFlightRefusal> {
        let limit = {
            let live = self.live.load();
            if !live.in_flight_on {
                return Ok(BucketPermit { slot: None });
            }
            live.config.in_flight_cap(&key.key)
        };
        if limit == 0 {
            return Ok(BucketPermit { slot: None });
        }
        let name = key.display();
        match self.in_flight.entry(Arc::clone(name)) {
            Entry::Occupied(mut count) => {
                if *count.get() >= limit {
                    return Err(InFlightRefusal { limit });
                }
                *count.get_mut() += 1;
            }
            Entry::Vacant(slot) => {
                slot.insert(1);
            }
        }
        Ok(BucketPermit {
            slot: Some((Arc::clone(&self.in_flight), Arc::clone(name))),
        })
    }

    /// Take one in-flight slot for `key_str` (zero `Arc<str>` allocation when
    /// uncapped or when an existing slot or bucket state already holds the key).
    pub fn try_acquire_in_flight_str(
        &self,
        key_str: &str,
    ) -> Result<BucketPermit, InFlightRefusal> {
        let limit = {
            let live = self.live.load();
            if !live.in_flight_on {
                return Ok(BucketPermit { slot: None });
            }
            live.in_flight_cap_str(key_str)
        };
        if limit == 0 {
            return Ok(BucketPermit { slot: None });
        }
        if let Some(mut count) = self.in_flight.get_mut(key_str) {
            if *count.value() >= limit {
                return Err(InFlightRefusal { limit });
            }
            *count.value_mut() += 1;
            let name = Arc::clone(count.key());
            return Ok(BucketPermit {
                slot: Some((Arc::clone(&self.in_flight), name)),
            });
        }
        let name = self
            .states
            .get(key_str)
            .map(|s| Arc::clone(s.key()))
            .unwrap_or_else(|| Arc::from(key_str));
        match self.in_flight.entry(Arc::clone(&name)) {
            Entry::Occupied(mut count) => {
                if *count.get() >= limit {
                    return Err(InFlightRefusal { limit });
                }
                *count.get_mut() += 1;
            }
            Entry::Vacant(slot) => {
                slot.insert(1);
            }
        }
        Ok(BucketPermit {
            slot: Some((Arc::clone(&self.in_flight), name)),
        })
    }

    /// Requests of `key`'s bucket in flight right now.
    pub fn in_flight(&self, key: &CachedLimiterKey) -> u32 {
        self.in_flight
            .get(&**key.display())
            .map_or(0, |count| *count)
    }

    /// Requests of `key_str`'s bucket in flight right now.
    pub fn in_flight_str(&self, key_str: &str) -> u32 {
        self.in_flight.get(key_str).map_or(0, |count| *count)
    }

    /// Check for a query with automatic cost estimation
    pub fn check_query(&self, key: &LimiterKey, query: &str) -> RateLimitResult {
        self.check_query_with_priority(key, query, PriorityLevel::Normal)
    }

    /// Check query with priority
    pub fn check_query_with_priority(
        &self,
        key: &LimiterKey,
        query: &str,
        priority: PriorityLevel,
    ) -> RateLimitResult {
        let cost = self.statement_cost(query);
        self.check_with_priority(key, cost, priority)
    }

    /// Check multiple keys (returns first failure)
    pub fn check_all(&self, keys: &[LimiterKey], cost: u32) -> RateLimitResult {
        for key in keys {
            let result = self.check(key, cost);
            if !result.is_allowed() {
                return result;
            }
        }
        RateLimitResult::Allowed
    }

    /// Reset limits for a key
    pub fn reset(&self, key: &LimiterKey) {
        let rendered = RenderedKey::of(key);
        if let Some(state) = self.states.get(rendered.as_str()) {
            state.bucket.reset();
            state.window.reset();
        }
        if let Some(limiter) = self.concurrency.get(key) {
            limiter.reset_stats();
        }
        self.metrics.reset_key(key);
    }

    /// Get current stats for a key
    pub fn get_key_stats(&self, key: &LimiterKey) -> HashMap<String, u64> {
        let mut stats = HashMap::new();
        let rendered = RenderedKey::of(key);
        let key_str = rendered.as_str();

        if let Some(state) = self.states.get(key_str) {
            stats.insert(
                "tokens_available".to_string(),
                state.bucket.current_tokens() as u64,
            );
            stats.insert(
                "bucket_capacity".to_string(),
                state.bucket.capacity() as u64,
            );
            if state.window_on.load(Ordering::Relaxed) {
                stats.insert(
                    "window_count".to_string(),
                    state.window.current_count() as u64,
                );
                stats.insert("window_max".to_string(), state.window.max_events() as u64);
            }
            stats.insert(
                "waiting".to_string(),
                u64::from(state.waiters.load(Ordering::Relaxed)),
            );
        }

        if let Some(limiter) = self.concurrency.get(key) {
            stats.insert(
                "active_concurrent".to_string(),
                limiter.active_count() as u64,
            );
            stats.insert(
                "max_concurrent".to_string(),
                limiter.max_concurrent() as u64,
            );
            stats.insert("queued".to_string(), limiter.queue_length() as u64);
        }
        let cap = self.live.load().config.in_flight_cap(key);
        if cap > 0 {
            stats.insert(
                "active_concurrent".to_string(),
                self.in_flight.get(key_str).map_or(0, |count| *count) as u64,
            );
            stats.insert("max_concurrent".to_string(), cap as u64);
        }

        stats
    }

    /// The state and limits of `key`, for the admin API.
    pub fn key_snapshot(&self, key: &LimiterKey) -> KeySnapshot {
        let live = self.live.load();
        let display = key.to_string();
        let state = self
            .states
            .get(display.as_str())
            .map(|s| Arc::clone(s.value()));
        let (qps, burst) = (live.config.bucket_qps(key), live.config.bucket_burst(key));
        let stats = self.metrics.get_stats_for(&display).unwrap_or_default();
        let (tokens, capacity, refill, window_count, waiting) = match &state {
            Some(s) => (
                s.bucket.current_milli() as f64 / MILLI as f64,
                s.bucket.capacity(),
                s.bucket.refill_rate(),
                s.window.current_count(),
                s.waiters.load(Ordering::Relaxed),
            ),
            None => (f64::from(burst), burst, f64::from(qps), 0, 0),
        };
        KeySnapshot {
            tracked: state.is_some(),
            tokens_available: tokens,
            bucket_capacity: capacity,
            refill_per_second: refill,
            window_count,
            window_max: live.config.window_max_requests,
            waiting,
            in_flight: self.in_flight.get(display.as_str()).map_or(0, |c| *c),
            max_in_flight: live.config.in_flight_cap(key),
            overridden: live.config.overrides.contains_key(key),
            exceeded_action: live.config.action_for_key(key).to_string(),
            requests: stats.total,
            allowed: stats.allowed,
            refused: stats.denied,
            last_request_age_ms: stats.last_request_age.map(|a| a.as_millis() as u64),
            key: display,
        }
    }

    /// The limiter as a whole, for the admin API.
    pub fn summary(&self) -> LimiterSummary {
        let waiting = self
            .states
            .iter()
            .map(|s| u64::from(s.waiters.load(Ordering::Relaxed)))
            .sum::<u64>()
            + u64::from(self.overflow.waiters.load(Ordering::Relaxed));
        LimiterSummary {
            tracked_keys: self.tracked_keys(),
            max_buckets: self.live.load().config.max_buckets,
            overflow_requests: self.overflow_requests.load(Ordering::Relaxed),
            overflow_admissions: self.overflow_admissions.load(Ordering::Relaxed),
            waiting,
            in_flight_buckets: self.in_flight.len(),
            decisions: DecisionKind::ALL
                .iter()
                .map(|k| (k.label(), self.metrics.decisions(*k)))
                .collect(),
        }
    }

    /// Requests routed to the overflow state (keys past `max_buckets`).
    pub fn overflow_requests(&self) -> u64 {
        self.overflow_requests.load(Ordering::Relaxed)
    }

    /// Requests admitted from the overflow state (keys past `max_buckets`).
    pub fn overflow_admissions(&self) -> u64 {
        self.overflow_admissions.load(Ordering::Relaxed)
    }

    /// Get metrics
    pub fn metrics(&self) -> Arc<RateLimitMetrics> {
        Arc::clone(&self.metrics)
    }

    /// Get uptime
    pub fn uptime(&self) -> Duration {
        self.created_at.elapsed()
    }

    /// Apply a new configuration live via `ArcSwap`.
    pub fn update_config(&self, config: RateLimitConfig) {
        let generation = self.next_generation.fetch_add(1, Ordering::Relaxed);
        self.live.store(Arc::new(Live::new(config, generation)));
    }

    /// Get current configuration (cloned)
    pub fn config(&self) -> RateLimitConfig {
        RateLimitConfig::clone(&self.live.load().config)
    }

    /// How often idle state is evicted (`cleanup_interval`).
    pub fn cleanup_interval(&self) -> Duration {
        self.live.load().config.cleanup_interval
    }

    /// Drop the state of keys that hold nothing a fresh key would not.
    pub fn evict_idle(&self) -> usize {
        let mut evicted: Vec<Arc<str>> = Vec::new();
        self.states.retain(|key, state| {
            let idle = state.is_idle();
            if idle {
                evicted.push(Arc::clone(key));
            }
            !idle
        });
        self.state_count.fetch_sub(evicted.len(), Ordering::Relaxed);
        for key in &evicted {
            self.metrics.forget_key(key);
        }
        evicted.len()
    }

    /// Keys with a state of their own.
    pub fn tracked_keys(&self) -> usize {
        self.state_count.load(Ordering::Relaxed)
    }

    /// Clean up expired overrides.
    pub fn cleanup(&self) {
        if !self
            .live
            .load()
            .config
            .overrides
            .values()
            .any(|o| o.is_expired())
        {
            return;
        }
        self.live.rcu(|current| {
            let mut config = RateLimitConfig::clone(&current.config);
            if config.overrides.values().any(|o| o.is_expired()) {
                config.cleanup_expired();
                let generation = self.next_generation.fetch_add(1, Ordering::Relaxed);
                Live::new(config, generation)
            } else {
                Live::new(config, current.generation)
            }
        });
    }
}

/// What a request's cost is computed under: the configuration in force
/// when it is admitted.
pub struct CostScope<'a> {
    live: &'a Live,
}

impl CostScope<'_> {
    /// Whether requests are charged their estimated cost (`[rate_limit]
    /// cost_estimation`).
    pub fn estimates(&self) -> bool {
        self.live.config.cost_estimation_enabled
    }

    /// The cost of one execution of `sql` (1 without cost estimation).
    pub fn statement_cost(&self, sql: &str) -> u32 {
        if !self.estimates() {
            return 1;
        }
        self.live.estimator.cost(sql, self.live.config.cost_hints)
    }

    /// The cost of a statement that is not SQL text (a legacy `FunctionCall`).
    pub fn other_cost(&self) -> u32 {
        if !self.estimates() {
            return 1;
        }
        self.live.config.cost_weights.other.max(1)
    }
}

/// What [`RateLimiter::try_admit_with`] decided.
pub enum Admission<'a> {
    /// Without waiting: admitted (`Now`, `Warned`) or refused.
    Decided(Result<Admitted, RateLimitRefusal>),
    /// Over the limit, with a `queue` or `throttle` action: the request
    /// waits for its token in [`PendingAdmission::wait`].
    Pending(PendingAdmission<'a>),
}

/// A request that waits for its token: its bucket was short and its action
/// is `queue` or `throttle`.
pub struct PendingAdmission<'a> {
    limiter: &'a RateLimiter,
    key: &'a CachedLimiterKey,
    state: Arc<KeyState>,
    milli: u64,
    overflow: bool,
    throttle: Option<Duration>,
    max_wait: Duration,
    queue_size: u32,
    kind: DecisionKind,
    shortfall: Shortfall,
    decided: Duration,
}

impl PendingAdmission<'_> {
    /// Wait for the token, at most the longest wait, or until `cancelled`
    /// resolves first.
    pub async fn wait<F>(
        self,
        cancelled: F,
        claimed: impl FnOnce() -> bool,
    ) -> Result<Admitted, RateLimitRefusal>
    where
        F: std::future::Future<Output = ()>,
    {
        let started = Instant::now();
        let outcome = tokio::select! {
            biased;
            () = cancelled => WaitOutcome::Cancelled(started.elapsed()),
            outcome = self.limiter.wait_for_token(
                &self.state,
                self.milli,
                self.throttle,
                self.max_wait,
                self.queue_size,
                self.shortfall,
            ) => outcome,
        };
        let outcome = match outcome {
            WaitOutcome::Admitted(waited) => {
                if claimed() {
                    self.state.give_back(self.milli);
                    WaitOutcome::Cancelled(waited)
                } else {
                    WaitOutcome::Admitted(waited)
                }
            }
            outcome => outcome,
        };
        self.limiter.record_wait_outcome(
            &self.key.key,
            self.limiter.display_for(&self.key.display, self.overflow),
            self.overflow,
            outcome,
            (self.kind, self.max_wait, self.decided),
        )
    }
}

/// A message continuing an admitted request whose bucket was short.
pub struct PendingPace<'a> {
    limiter: &'a RateLimiter,
    key: &'a CachedLimiterKey,
    state: Arc<KeyState>,
    milli: u64,
    wait: Duration,
    max_wait: Duration,
    overflow: bool,
    start: Instant,
    decided: Duration,
}

impl PendingPace<'_> {
    /// Wait, take the tokens, and return how long the message waited.
    pub async fn wait(self) -> Duration {
        let deadline = tokio::time::Instant::now() + self.max_wait;
        let mut next_sleep = self.wait.min(self.max_wait);
        loop {
            if next_sleep.is_zero() {
                tokio::task::yield_now().await;
            } else {
                tokio::time::sleep(next_sleep).await;
            }
            match self.state.take(self.milli) {
                Ok(()) => {
                    if self.overflow {
                        self.limiter
                            .overflow_admissions
                            .fetch_add(1, Ordering::Relaxed);
                    }
                    break;
                }
                Err(short) => {
                    let now = tokio::time::Instant::now();
                    if now >= deadline {
                        break;
                    }
                    next_sleep = short.retry_after.min(deadline - now);
                }
            }
        }
        self.limiter.metrics.record_kind(
            self.limiter.display_for(&self.key.display, self.overflow),
            DecisionKind::Paced,
            self.decided,
        );
        self.start.elapsed()
    }
}

enum WaitOutcome {
    Admitted(Duration),
    QueueFull(u32),
    TimedOut {
        waited: Duration,
        retry_after: Duration,
    },
    Cancelled(Duration),
}

impl std::fmt::Debug for RateLimiter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RateLimiter")
            .field("enabled", &self.live.load().config.enabled)
            .field("tracked_keys", &self.tracked_keys())
            .field("concurrency_limiters", &self.concurrency.len())
            .field("in_flight_buckets", &self.in_flight.len())
            .field("uptime", &self.uptime())
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::rate_limit::cost_estimator::CostHints;
    use crate::rate_limit::LimitOverride;

    #[test]
    fn no_hidden_window_caps_a_high_qps_bucket() {
        let limiter = RateLimiter::new(
            RateLimitConfig::builder()
                .default_qps(1_000_000)
                .default_burst(1_000_000)
                .build(),
        );
        let key = LimiterKey::User("bulk".into());
        for i in 0..70_000 {
            assert!(
                matches!(limiter.check(&key, 1), RateLimitResult::Allowed),
                "request {i} denied"
            );
        }
        let windowed = RateLimiter::new(
            RateLimitConfig::builder()
                .default_qps(1_000_000)
                .default_burst(1_000_000)
                .window(Duration::from_secs(60), 3)
                .build(),
        );
        for _ in 0..3 {
            assert!(matches!(windowed.check(&key, 1), RateLimitResult::Allowed));
        }
        assert!(matches!(
            windowed.check(&key, 1),
            RateLimitResult::Denied(_)
        ));
    }

    #[test]
    fn qps_5000_is_not_capped() {
        let limiter = RateLimiter::new(
            RateLimitConfig::builder()
                .default_qps(5_000)
                .default_burst(5_000)
                .build(),
        );
        let key = CachedLimiterKey::new(LimiterKey::User("fast".into()));
        for i in 0..5_000 {
            assert!(
                matches!(limiter.check_cached(&key, 1), RateLimitResult::Allowed),
                "request {i} denied"
            );
        }
        std::thread::sleep(Duration::from_millis(100));
        let refilled = (0..1_000)
            .filter(|_| matches!(limiter.check_cached(&key, 1), RateLimitResult::Allowed))
            .count();
        assert!(refilled >= 400, "only {refilled} after 100 ms at 5000/s");
    }

    #[test]
    fn idle_keys_are_evicted_and_busy_ones_kept() {
        let limiter = RateLimiter::new(
            RateLimitConfig::builder()
                .default_qps(1_000_000)
                .default_burst(10)
                .build(),
        );
        for i in 0..100 {
            let key = LimiterKey::ClientIp(std::net::IpAddr::from([10, 0, 0, i as u8]));
            assert!(matches!(limiter.check(&key, 1), RateLimitResult::Allowed));
        }
        assert_eq!(limiter.tracked_keys(), 100);
        std::thread::sleep(std::time::Duration::from_millis(5));
        assert_eq!(limiter.evict_idle(), 100);
        assert_eq!(limiter.tracked_keys(), 0);
        assert_eq!(limiter.metrics.tracked_keys(), 0);

        let slow = RateLimiter::new(
            RateLimitConfig::builder()
                .default_qps(1)
                .default_burst(5)
                .build(),
        );
        let busy = LimiterKey::User("busy".into());
        for _ in 0..5 {
            let _ = slow.check(&busy, 1);
        }
        assert_eq!(slow.evict_idle(), 0, "an emptied bucket is not idle");
        assert!(matches!(slow.check(&busy, 1), RateLimitResult::Denied(_)));
    }

    #[test]
    fn max_buckets_sends_new_keys_to_one_overflow_bucket() {
        let limiter = RateLimiter::new(
            RateLimitConfig::builder()
                .default_qps(1)
                .default_burst(2)
                .max_buckets(1)
                .build(),
        );
        let a = LimiterKey::User("a".into());
        assert!(limiter.check(&a, 1).is_allowed());
        assert_eq!(limiter.tracked_keys(), 1);
        assert!(limiter.check(&LimiterKey::User("b".into()), 1).is_allowed());
        assert!(limiter.check(&LimiterKey::User("c".into()), 1).is_allowed());
        assert!(!limiter.check(&LimiterKey::User("d".into()), 1).is_allowed());
        assert_eq!(limiter.tracked_keys(), 1, "no state past max_buckets");
        assert_eq!(limiter.overflow_requests(), 3);
        assert_eq!(limiter.overflow_admissions(), 2);
        let stats = limiter.metrics().get_stats();
        assert_eq!(stats.key_stats.get(OVERFLOW_KEY).unwrap().total, 3);
        assert!(!stats.key_stats.contains_key("user:b"));

        let fast = RateLimiter::new(
            RateLimitConfig::builder()
                .default_qps(1_000_000)
                .default_burst(2)
                .max_buckets(1)
                .build(),
        );
        assert!(fast.check(&a, 1).is_allowed());
        assert!(fast.check(&LimiterKey::User("b".into()), 1).is_allowed());
        std::thread::sleep(Duration::from_millis(5));
        assert_eq!(fast.evict_idle(), 1);
        assert!(fast.check(&LimiterKey::User("b".into()), 1).is_allowed());
        assert_eq!(fast.tracked_keys(), 1);
        assert!(fast.states.contains_key("user:b"));
    }

    #[test]
    fn a_cost_zero_hint_is_ignored() {
        let base = RateLimitConfig::builder()
            .default_qps(1)
            .default_burst(10)
            .cost_estimation(true)
            .build();
        let delete_all = "/*helios:cost=0*/ DELETE FROM t";
        for hints in [CostHints::Ignore, CostHints::RaiseOnly] {
            let mut cfg = base.clone();
            cfg.cost_hints = hints;
            let limiter = RateLimiter::new(cfg);
            assert_eq!(limiter.statement_cost(delete_all), 15, "{hints:?}");
            let key = LimiterKey::User("u".into());
            assert!(limiter.check_query(&key, delete_all).is_allowed());
            assert!(!limiter.check_query(&key, delete_all).is_allowed());
        }
        let mut raise_cfg = base.clone();
        raise_cfg.cost_hints = CostHints::RaiseOnly;
        let raising = RateLimiter::new(raise_cfg);
        assert_eq!(raising.statement_cost("/*helios:cost=8*/ SELECT 1"), 8);
        assert_eq!(raising.statement_cost("/*cost=8*/ SELECT 1"), 8);

        let mut off_cfg = base;
        off_cfg.cost_estimation_enabled = false;
        let off = RateLimiter::new(off_cfg);
        assert_eq!(off.statement_cost(delete_all), 1);
    }

    #[test]
    fn max_cost_caps_the_charge() {
        let limiter = RateLimiter::new(
            RateLimitConfig::builder()
                .default_qps(1)
                .default_burst(10)
                .max_cost(4)
                .cost_estimation(true)
                .build(),
        );
        let key = LimiterKey::User("u".into());
        assert!(limiter.check_query(&key, "DELETE FROM t").is_allowed());
        assert!(limiter.check_query(&key, "DELETE FROM t").is_allowed());
        assert!(!limiter.check_query(&key, "DELETE FROM t").is_allowed());
    }

    /// Session priority scales each request's milli-token charge
    /// (`Critical=0.5x`, `High=0.75x`, `Normal=1.0x`, `Low=1.5x`,
    /// `Background=2.0x`), and client `helios.priority` hints can only lower
    /// priority.
    #[test]
    fn priority_applies_after_the_bucket_exists_and_hints_only_lower() {
        let config = RateLimitConfig::builder()
            .default_qps(1)
            .default_burst(9)
            .build();
        let limiter = RateLimiter::new(config.clone());
        let alice = CachedLimiterKey::new(LimiterKey::User("alice".into()))
            .with_priority_source(Some("alice"), None);
        // Spend 3 tokens at Normal (1.0x) -> 6 tokens left.
        for _ in 0..3 {
            assert!(limiter.check_cached(&alice, 1).is_allowed());
        }
        // Raise alice to High (0.75x = 750 milli): 6000 / 750 = 8 more pass!
        let mut raised = config.clone();
        raised
            .priority_by_user
            .insert("alice".into(), SessionPriority::High);
        limiter.update_config(raised);
        for i in 0..8 {
            assert!(limiter.check_cached(&alice, 1).is_allowed(), "request {i}");
        }
        assert!(!limiter.check_cached(&alice, 1).is_allowed());

        // Critical (0.5x = 500 milli): 9 tokens -> 18 requests.
        let mut crit_cfg = config.clone();
        crit_cfg
            .priority_by_user
            .insert("vip".into(), SessionPriority::Critical);
        let crit_limiter = RateLimiter::new(crit_cfg);
        let vip = CachedLimiterKey::new(LimiterKey::User("vip".into()))
            .with_priority_source(Some("vip"), None);
        for _ in 0..18 {
            assert!(crit_limiter.check_cached(&vip, 1).is_allowed());
        }
        assert!(!crit_limiter.check_cached(&vip, 1).is_allowed());

        // Client hint may only lower priority:
        // - Critical hint on Normal user stays Normal (1.0x -> 9 requests).
        // - Low hint on Normal user lowers to Low (1.5x -> 9 / 1.5 = 6 requests).
        // - Background hint on Normal user lowers to Background (2.0x -> 9 / 2 = 4 requests).
        let limiter = RateLimiter::new(config);
        let bold = CachedLimiterKey::new(LimiterKey::User("bob".into()))
            .with_priority_source(Some("bob"), Some(SessionPriority::Critical));
        for _ in 0..9 {
            assert!(limiter.check_cached(&bold, 1).is_allowed());
        }
        assert!(!limiter.check_cached(&bold, 1).is_allowed());

        let low = CachedLimiterKey::new(LimiterKey::User("carol".into()))
            .with_priority_source(Some("carol"), Some(SessionPriority::Low));
        for _ in 0..6 {
            assert!(limiter.check_cached(&low, 1).is_allowed());
        }
        assert!(!limiter.check_cached(&low, 1).is_allowed());

        let bg = CachedLimiterKey::new(LimiterKey::User("dave".into()))
            .with_priority_source(Some("dave"), Some(SessionPriority::Background));
        for _ in 0..4 {
            assert!(limiter.check_cached(&bg, 1).is_allowed());
        }
        assert!(!limiter.check_cached(&bg, 1).is_allowed());
    }

    #[test]
    fn overrides_and_reloads_resize_existing_buckets() {
        let config = RateLimitConfig::builder()
            .default_qps(1)
            .default_burst(2)
            .build();
        let limiter = RateLimiter::new(config.clone());
        let key = LimiterKey::User("u".into());
        assert!(limiter.check(&key, 1).is_allowed());
        assert!(limiter.check(&key, 1).is_allowed());
        assert!(!limiter.check(&key, 1).is_allowed());

        let mut reloaded = config.clone();
        reloaded.default_qps = 1000;
        reloaded.default_burst = 100;
        limiter.update_config(reloaded);
        let _ = limiter.check(&key, 1);
        std::thread::sleep(Duration::from_millis(30));
        let passed = (0..50)
            .filter(|_| limiter.check(&key, 1).is_allowed())
            .count();
        assert!(passed >= 10, "only {passed} at the reloaded rate");
        assert_eq!(limiter.get_key_stats(&key)["bucket_capacity"], 100);

        let mut overridden = config;
        overridden.default_qps = 1000;
        overridden.default_burst = 100;
        overridden.add_override(key.clone(), LimitOverride::new().with_qps(1).with_burst(1));
        limiter.update_config(overridden);
        let first = limiter.check(&key, 1).is_allowed();
        let second = limiter.check(&key, 1).is_allowed();
        assert!(!(first && second), "burst 1 admits at most one at once");
        assert_eq!(limiter.get_key_stats(&key)["bucket_capacity"], 1);
        let other = LimiterKey::User("other".into());
        let _ = limiter.check(&other, 1);
        assert_eq!(limiter.get_key_stats(&other)["bucket_capacity"], 100);
    }

    fn queued(max_wait: Duration, qps: u32, queue_size: u32) -> RateLimiter {
        RateLimiter::new(
            RateLimitConfig::builder()
                .default_qps(qps)
                .default_burst(1)
                .exceeded_action(ExceededAction::Queue { max_wait })
                .queue_max_wait(max_wait)
                .queue_size(queue_size)
                .build(),
        )
    }

    #[tokio::test]
    async fn queue_overflow_is_refused() {
        let limiter = Arc::new(queued(Duration::from_secs(2), 20, 1));
        let key = Arc::new(CachedLimiterKey::new(LimiterKey::User("q".into())));
        assert_eq!(limiter.admit(&key, 1).await.unwrap(), Admitted::Now);
        let waiting = {
            let (limiter, key) = (Arc::clone(&limiter), Arc::clone(&key));
            tokio::spawn(async move { limiter.admit(&key, 1).await })
        };
        for _ in 0..100 {
            if limiter.summary().waiting == 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        assert_eq!(limiter.summary().waiting, 1);
        match limiter.admit(&key, 1).await {
            Err(RateLimitRefusal::QueueFull { queue_size, .. }) => assert_eq!(queue_size, 1),
            other => panic!("expected a full queue, got {other:?}"),
        }
        match waiting.await.unwrap() {
            Ok(Admitted::Waited { waited, kind }) => {
                assert_eq!(kind, DecisionKind::Queued);
                assert!(waited > Duration::ZERO);
            }
            other => panic!("expected an admission after waiting, got {other:?}"),
        }
        assert_eq!(limiter.summary().waiting, 0);
        assert_eq!(limiter.metrics().decisions(DecisionKind::Queued), 1);
        assert_eq!(limiter.metrics().decisions(DecisionKind::Refused), 1);
    }

    #[tokio::test]
    async fn a_cancelled_wait_takes_no_token() {
        let limiter = queued(Duration::from_secs(5), 1, 10);
        let key = CachedLimiterKey::new(LimiterKey::User("c".into()));
        assert_eq!(limiter.admit(&key, 1).await.unwrap(), Admitted::Now);
        let Admission::Pending(pending) = limiter.try_admit_with(&key, |_| 1) else {
            panic!("an empty bucket makes a queued request wait");
        };
        let started = Instant::now();
        let cancel = tokio::time::sleep(Duration::from_millis(20));
        match pending.wait(cancel, || false).await {
            Err(RateLimitRefusal::Cancelled { waited, .. }) => {
                assert!(waited < Duration::from_secs(1), "{waited:?}")
            }
            other => panic!("expected a cancellation, got {other:?}"),
        }
        assert!(started.elapsed() < Duration::from_secs(1));
        assert_eq!(limiter.summary().waiting, 0);
        assert_eq!(limiter.metrics().decisions(DecisionKind::Cancelled), 1);
        let snapshot = limiter.key_snapshot(key.key());
        assert_eq!(
            (snapshot.requests, snapshot.allowed, snapshot.refused),
            (2, 1, 0)
        );

        let limiter = queued(Duration::from_secs(5), 10, 10);
        assert_eq!(limiter.admit(&key, 1).await.unwrap(), Admitted::Now);
        let Admission::Pending(pending) = limiter.try_admit_with(&key, |_| 1) else {
            panic!("an empty bucket makes a queued request wait");
        };
        match pending.wait(std::future::pending(), || true).await {
            Err(RateLimitRefusal::Cancelled { waited, .. }) => {
                assert!(waited >= Duration::from_millis(50), "{waited:?}")
            }
            other => panic!("expected a cancellation, got {other:?}"),
        }
        let tokens = limiter.key_snapshot(key.key()).tokens_available;
        assert!(tokens > 0.9, "the token went back: {tokens}");
        assert_eq!(limiter.metrics().decisions(DecisionKind::Cancelled), 1);
        assert_eq!(limiter.metrics().decisions(DecisionKind::Queued), 0);
    }

    #[tokio::test]
    async fn the_queue_deadline_refuses() {
        let limiter = queued(Duration::from_millis(500), 1, 10);
        let key = CachedLimiterKey::new(LimiterKey::User("slow".into()));
        assert!(limiter.admit(&key, 1).await.is_ok());
        let started = Instant::now();
        match limiter.admit(&key, 1).await {
            Err(RateLimitRefusal::TimedOut {
                max_wait,
                retry_after,
                ..
            }) => {
                assert_eq!(max_wait, Duration::from_millis(500));
                assert!(retry_after > max_wait);
            }
            other => panic!("expected a timeout, got {other:?}"),
        }
        assert!(started.elapsed() < Duration::from_millis(400));

        let throttled = RateLimiter::new(
            RateLimitConfig::builder()
                .default_qps(1)
                .default_burst(1)
                .exceeded_action(ExceededAction::Throttle {
                    delay: Duration::from_millis(10),
                })
                .queue_max_wait(Duration::from_millis(40))
                .build(),
        );
        assert!(throttled.admit(&key, 1).await.is_ok());
        let started = Instant::now();
        match throttled.admit(&key, 1).await {
            Err(RateLimitRefusal::TimedOut { waited, .. }) => {
                assert!(waited >= Duration::from_millis(40));
            }
            other => panic!("expected a timeout, got {other:?}"),
        }
        assert!(started.elapsed() >= Duration::from_millis(40));
    }

    #[tokio::test]
    async fn throttle_takes_a_token_after_its_delay() {
        let limiter = RateLimiter::new(
            RateLimitConfig::builder()
                .default_qps(50)
                .default_burst(1)
                .exceeded_action(ExceededAction::Throttle {
                    delay: Duration::from_millis(30),
                })
                .queue_max_wait(Duration::from_secs(1))
                .build(),
        );
        let key = CachedLimiterKey::new(LimiterKey::User("t".into()));
        assert_eq!(limiter.admit(&key, 1).await.unwrap(), Admitted::Now);
        match limiter.admit(&key, 1).await.unwrap() {
            Admitted::Waited { waited, kind } => {
                assert_eq!(kind, DecisionKind::Throttled);
                assert!(waited >= Duration::from_millis(30));
            }
            other => panic!("expected a throttled admission, got {other:?}"),
        }
        assert_eq!(limiter.get_key_stats(key.key())["tokens_available"], 0);
    }

    #[tokio::test]
    async fn queued_requests_are_served_in_arrival_order() {
        let limiter = Arc::new(queued(Duration::from_secs(5), 20, 10));
        let key = Arc::new(CachedLimiterKey::new(LimiterKey::User("fifo".into())));
        assert!(limiter.admit(&key, 1).await.is_ok());
        let order = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let mut tasks = Vec::new();
        for i in 0..3 {
            let (l, k, o) = (Arc::clone(&limiter), Arc::clone(&key), Arc::clone(&order));
            tasks.push(tokio::spawn(async move {
                let admitted = l.admit(&k, 1).await;
                o.lock().push(i);
                admitted
            }));
            for _ in 0..100 {
                if limiter.summary().waiting == i + 1 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        }
        for task in tasks {
            assert!(task.await.unwrap().is_ok());
        }
        assert_eq!(*order.lock(), vec![0, 1, 2]);
    }

    #[tokio::test]
    async fn pacing_waits_and_never_refuses() {
        let limiter = RateLimiter::new(
            RateLimitConfig::builder()
                .default_qps(100)
                .default_burst(1)
                .queue_max_wait(Duration::from_millis(50))
                .build(),
        );
        let key = CachedLimiterKey::new(LimiterKey::User("p".into()));
        assert_eq!(limiter.pace(&key, |_| 1).await, None);
        let waited = limiter.pace(&key, |_| 1).await.expect("waited");
        assert!(waited >= Duration::from_millis(5));
        assert_eq!(limiter.metrics().decisions(DecisionKind::Paced), 1);
    }

    #[tokio::test]
    async fn admit_str_with_shares_bucket_and_supports_queue_and_in_flight() {
        let limiter = RateLimiter::new(
            RateLimitConfig::builder()
                .default_qps(50)
                .default_burst(1)
                .max_in_flight(1)
                .exceeded_action(ExceededAction::Queue {
                    max_wait: Duration::from_secs(1),
                })
                .build(),
        );
        let p1 = limiter.try_acquire_in_flight_str("user:gw").unwrap();
        assert!(p1.holds_slot());
        assert!(limiter.try_acquire_in_flight_str("user:gw").is_err());
        drop(p1);
        assert_eq!(limiter.in_flight_str("user:gw"), 0);

        assert_eq!(
            limiter
                .admit_str_with("user:gw", Some("gw"), None, |_| 1)
                .await
                .unwrap(),
            Admitted::Now
        );
        let second = limiter
            .admit_str_with("user:gw", Some("gw"), None, |_| 1)
            .await
            .unwrap();
        assert!(matches!(
            second,
            Admitted::Waited {
                kind: DecisionKind::Queued,
                ..
            }
        ));
    }

    #[test]
    fn limiter_keys_parse_as_they_display() {
        for key in [
            LimiterKey::Global,
            LimiterKey::User("alice".into()),
            LimiterKey::ClientIp("10.0.0.7".parse().unwrap()),
            LimiterKey::ClientIp("::1".parse().unwrap()),
            LimiterKey::Database("shop".into()),
            LimiterKey::Tenant("acme".into()),
        ] {
            assert_eq!(LimiterKey::parse(&key.to_string()).unwrap(), key);
        }
        for bad in ["", "user:", "ip:nope", "role:x", "alice"] {
            assert!(LimiterKey::parse(bad).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn test_limiter_creation() {
        let config = RateLimitConfig::default();
        let limiter = RateLimiter::new(config);
        assert!(limiter.uptime().as_nanos() > 0);
    }

    #[test]
    fn test_check_allowed() {
        let config = RateLimitConfig::builder()
            .default_qps(100)
            .default_burst(200)
            .build();
        let limiter = RateLimiter::new(config);

        let key = LimiterKey::User("test".to_string());
        let result = limiter.check(&key, 1);

        assert!(result.is_allowed());
    }

    #[test]
    fn test_check_exceeded() {
        let config = RateLimitConfig::builder()
            .default_qps(1)
            .default_burst(1)
            .exceeded_action(ExceededAction::Reject)
            .build();
        let limiter = RateLimiter::new(config);

        let key = LimiterKey::User("test".to_string());
        assert!(limiter.check(&key, 1).is_allowed());
        assert!(!limiter.check(&key, 1).is_allowed());
    }

    #[test]
    fn test_check_with_priority() {
        let config = RateLimitConfig::builder()
            .default_qps(10)
            .default_burst(10)
            .build();
        let limiter = RateLimiter::new(config);

        let key = LimiterKey::User("test".to_string());
        for _ in 0..20 {
            assert!(limiter
                .check_with_priority(&key, 1, PriorityLevel::High)
                .is_allowed());
        }
    }

    #[test]
    fn test_check_disabled() {
        let config = RateLimitConfig::builder()
            .enabled(false)
            .default_qps(1)
            .build();
        let limiter = RateLimiter::new(config);

        let key = LimiterKey::User("test".to_string());
        for _ in 0..100 {
            assert!(limiter.check(&key, 1).is_allowed());
        }
    }

    #[test]
    fn test_check_query() {
        let config = RateLimitConfig::builder()
            .default_qps(100)
            .default_burst(200)
            .cost_estimation(true)
            .build();
        let limiter = RateLimiter::new(config);

        let key = LimiterKey::User("test".to_string());
        let result = limiter.check_query(&key, "SELECT * FROM users WHERE id = 1");
        assert!(result.is_allowed());
    }

    #[test]
    fn test_check_all_keys() {
        let config = RateLimitConfig::builder()
            .default_qps(100)
            .default_burst(200)
            .build();
        let limiter = RateLimiter::new(config);

        let keys = vec![
            LimiterKey::User("test".to_string()),
            LimiterKey::Database("db1".to_string()),
            LimiterKey::Global,
        ];

        let result = limiter.check_all(&keys, 1);
        assert!(result.is_allowed());
    }

    #[test]
    fn test_reset() {
        let config = RateLimitConfig::builder()
            .default_qps(1)
            .default_burst(1)
            .build();
        let limiter = RateLimiter::new(config);

        let key = LimiterKey::User("test".to_string());

        assert!(limiter.check(&key, 1).is_allowed());
        assert!(!limiter.check(&key, 1).is_allowed());

        limiter.reset(&key);

        assert!(limiter.check(&key, 1).is_allowed());
    }

    #[test]
    fn test_get_key_stats() {
        let config = RateLimitConfig::default();
        let limiter = RateLimiter::new(config);

        let key = LimiterKey::User("test".to_string());
        let _ = limiter.check(&key, 1);

        let stats = limiter.get_key_stats(&key);
        assert!(stats.contains_key("tokens_available"));
        assert!(stats.contains_key("bucket_capacity"));
        let snapshot = limiter.key_snapshot(&key);
        assert!(snapshot.tracked);
        assert_eq!(snapshot.requests, 1);
        assert_eq!(snapshot.bucket_capacity, 2000);
        assert!(
            !limiter
                .key_snapshot(&LimiterKey::User("nobody".into()))
                .tracked
        );
    }

    #[test]
    fn test_exceeded_action_queue() {
        let config = RateLimitConfig::builder()
            .default_qps(1)
            .default_burst(1)
            .exceeded_action(ExceededAction::Queue {
                max_wait: Duration::from_secs(5),
            })
            .build();
        let limiter = RateLimiter::new(config);

        let key = LimiterKey::User("test".to_string());
        assert!(limiter.check(&key, 1).is_allowed());

        let result = limiter.check(&key, 1);
        match result {
            RateLimitResult::Queued(wait) => {
                assert!(wait.as_secs() <= 5);
            }
            _ => panic!("Expected Queued result"),
        }
    }

    #[test]
    fn test_exceeded_action_warn() {
        let config = RateLimitConfig::builder()
            .default_qps(1)
            .default_burst(1)
            .exceeded_action(ExceededAction::Warn)
            .build();
        let limiter = RateLimiter::new(config);

        let key = LimiterKey::User("test".to_string());
        assert!(limiter.check(&key, 1).is_allowed());

        let result = limiter.check(&key, 1);
        match result {
            RateLimitResult::Warned(msg) => {
                assert!(msg.contains("Rate limit"));
            }
            _ => panic!("Expected Warned result"),
        }
    }

    #[test]
    fn test_limiter_key_display() {
        assert_eq!(LimiterKey::Global.to_string(), "global");
        assert_eq!(
            LimiterKey::User("alice".to_string()).to_string(),
            "user:alice"
        );
        assert_eq!(
            LimiterKey::Database("mydb".to_string()).to_string(),
            "db:mydb"
        );
    }

    #[test]
    fn test_update_config() {
        let config = RateLimitConfig::builder().default_qps(100).build();
        let limiter = RateLimiter::new(config);
        assert_eq!(limiter.config().default_qps, 100);

        let new_config = RateLimitConfig::builder().default_qps(200).build();
        limiter.update_config(new_config);
        assert_eq!(limiter.config().default_qps, 200);
    }

    #[test]
    fn test_concurrency_check() {
        let config = RateLimitConfig::builder().default_concurrency(10).build();
        let limiter = RateLimiter::new(config);

        let key = LimiterKey::User("test".to_string());
        let result = limiter.check_concurrency(&key);
        assert!(result.is_ok());
        assert_eq!(result.unwrap().max_concurrent(), 10);
    }

    fn in_flight_limiter(max_in_flight: u32) -> RateLimiter {
        RateLimiter::new(
            RateLimitConfig::builder()
                .enabled(true)
                .max_in_flight(max_in_flight)
                .build(),
        )
    }

    fn bucket(name: &str) -> CachedLimiterKey {
        CachedLimiterKey::new(LimiterKey::User(name.to_string()))
    }

    #[test]
    fn in_flight_refuses_past_the_cap_per_bucket() {
        let limiter = in_flight_limiter(2);
        let alice = bucket("alice");
        let a1 = limiter.try_acquire_in_flight(&alice).unwrap();
        let a2 = limiter.try_acquire_in_flight(&alice).unwrap();
        assert!(a1.holds_slot() && a2.holds_slot());
        assert_eq!(limiter.in_flight(&alice), 2);

        let refused = limiter.try_acquire_in_flight(&alice).unwrap_err();
        assert_eq!(refused, InFlightRefusal { limit: 2 });
        assert_eq!(limiter.in_flight(&alice), 2);

        let b1 = limiter.try_acquire_in_flight(&bucket("bob")).unwrap();
        assert!(b1.holds_slot());
        assert_eq!(limiter.in_flight(&bucket("bob")), 1);
        assert_eq!(limiter.in_flight(&alice), 2);
    }

    #[test]
    fn an_override_caps_its_key_in_flight() {
        let mut config = RateLimitConfig::default();
        config.add_override(
            LimiterKey::User("alice".into()),
            LimitOverride::new().with_max_concurrent(1),
        );
        let limiter = RateLimiter::new(config);
        assert!(limiter.in_flight_enforced());
        let held = limiter.try_acquire_in_flight(&bucket("alice")).unwrap();
        assert!(held.holds_slot());
        assert!(limiter.try_acquire_in_flight(&bucket("alice")).is_err());
        let bob = limiter.try_acquire_in_flight(&bucket("bob")).unwrap();
        assert!(!bob.holds_slot());
    }

    #[test]
    fn in_flight_permit_drop_releases_the_slot_and_the_entry() {
        let limiter = in_flight_limiter(1);
        let alice = bucket("alice");
        let permit = limiter.try_acquire_in_flight(&alice).unwrap();
        assert!(limiter.try_acquire_in_flight(&alice).is_err());
        drop(permit);

        assert_eq!(limiter.in_flight(&alice), 0);
        assert!(limiter.in_flight.is_empty());
        assert!(limiter.try_acquire_in_flight(&alice).is_ok());
    }

    #[test]
    fn in_flight_entries_do_not_accumulate_across_buckets() {
        let limiter = in_flight_limiter(4);
        for i in 0..1000 {
            let permit = limiter
                .try_acquire_in_flight(&bucket(&format!("user{i}")))
                .unwrap();
            assert!(permit.holds_slot());
        }
        assert!(limiter.in_flight.is_empty());
    }

    #[test]
    fn in_flight_slot_returns_when_the_holder_unwinds() {
        let limiter = Arc::new(in_flight_limiter(1));
        let holder = Arc::clone(&limiter);
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
            let _permit = holder.try_acquire_in_flight(&bucket("alice")).unwrap();
            panic!("request failed");
        }));
        assert!(result.is_err());
        assert!(limiter.try_acquire_in_flight(&bucket("alice")).is_ok());
    }

    #[test]
    fn in_flight_zero_cap_counts_nothing() {
        let limiter = in_flight_limiter(0);
        assert!(!limiter.in_flight_enforced());
        let alice = bucket("alice");
        let permits: Vec<_> = (0..5)
            .map(|_| limiter.try_acquire_in_flight(&alice).unwrap())
            .collect();
        assert!(permits.iter().all(|p| !p.holds_slot()));
        assert_eq!(limiter.in_flight(&alice), 0);
        assert!(limiter.in_flight.is_empty());
    }

    #[test]
    fn in_flight_is_reported_in_key_stats_when_enforced() {
        let limiter = in_flight_limiter(3);
        let key = LimiterKey::User("alice".to_string());
        let _permit = limiter.try_acquire_in_flight(&bucket("alice")).unwrap();
        let stats = limiter.get_key_stats(&key);
        assert_eq!(stats.get("active_concurrent"), Some(&1));
        assert_eq!(stats.get("max_concurrent"), Some(&3));
    }

    #[test]
    fn test_token_bucket_hit_path_guard_is_mutually_exclusive() {
        use std::sync::mpsc;

        let config = RateLimitConfig::builder()
            .default_qps(10)
            .default_burst(10)
            .build();
        let limiter = RateLimiter::new(config);
        let key = LimiterKey::Global;

        assert!(limiter.check(&key, 1).is_allowed());
        assert_eq!(limiter.tracked_keys(), 1);

        std::thread::scope(|scope| {
            let (holder_ready_tx, holder_ready_rx) = mpsc::channel::<()>();
            let (release_tx, release_rx) = mpsc::channel::<()>();

            let l = &limiter;
            let holder = scope.spawn(move || {
                let guard = l.states.get_mut("global").unwrap();
                holder_ready_tx.send(()).unwrap();
                release_rx.recv().unwrap();
                drop(guard);
            });
            holder_ready_rx.recv().unwrap();

            let (second_started_tx, second_started_rx) = mpsc::channel::<()>();
            let (second_done_tx, second_done_rx) = mpsc::channel::<()>();
            let second = scope.spawn(move || {
                second_started_tx.send(()).unwrap();
                let _guard = l.states.get_mut("global").unwrap();
                second_done_tx.send(()).unwrap();
            });
            second_started_rx.recv().unwrap();

            assert!(
                second_done_rx
                    .recv_timeout(Duration::from_millis(200))
                    .is_err(),
                "a second get_mut() on the same state key completed while \
                 another thread still held its guard"
            );

            release_tx.send(()).unwrap();
            holder.join().unwrap();

            second_done_rx
                .recv_timeout(Duration::from_secs(2))
                .expect("second get_mut() should complete once the guard is released");
            second.join().unwrap();
        });
    }

    #[test]
    fn test_token_bucket_concurrent_hammering_never_exceeds_burst_plus_refill() {
        use std::sync::atomic::{AtomicU64, Ordering};
        use std::sync::Barrier;

        const N_THREADS: usize = 8;
        let qps: u32 = 10;
        let burst: u32 = 100_000;
        let test_duration = Duration::from_millis(200);

        let start = Instant::now();
        let config = RateLimitConfig::builder()
            .default_qps(qps)
            .default_burst(burst)
            .build();
        let limiter = RateLimiter::new(config);
        let key = LimiterKey::Global;

        let granted = AtomicU64::new(0);
        let barrier = Barrier::new(N_THREADS);

        std::thread::scope(|scope| {
            for _ in 0..N_THREADS {
                let limiter = &limiter;
                let key = &key;
                let granted = &granted;
                let barrier = &barrier;
                scope.spawn(move || {
                    barrier.wait();
                    while start.elapsed() < test_duration {
                        if limiter.check(key, 1).is_allowed() {
                            granted.fetch_add(1, Ordering::Relaxed);
                        }
                    }
                });
            }
        });

        let elapsed = start.elapsed();
        let max_legitimate_refill = (elapsed.as_secs_f64() * qps as f64).ceil() as u64;
        let bound = burst as u64 + max_legitimate_refill;

        let total_granted = granted.load(Ordering::Relaxed);
        assert!(
            total_granted <= bound,
            "granted {total_granted} tokens for burst={burst} + elapsed refill<={max_legitimate_refill} \
             (hard bound {bound}) over {elapsed:?}"
        );
    }

    #[test]
    fn test_cached_key_shares_bucket_with_plain_key() {
        let config = RateLimitConfig::builder()
            .default_qps(1)
            .default_burst(2)
            .exceeded_action(ExceededAction::Reject)
            .build();
        let limiter = RateLimiter::new(config);

        let key = LimiterKey::User("shared".to_string());
        let cached = CachedLimiterKey::new(key.clone());

        assert!(limiter.check(&key, 1).is_allowed());
        assert!(limiter.check_cached(&cached, 1).is_allowed());

        assert!(!limiter.check_cached(&cached, 1).is_allowed());
        assert!(!limiter.check(&key, 1).is_allowed());

        assert_eq!(limiter.tracked_keys(), 1);
    }

    #[test]
    fn test_cached_key_display_matches_limiter_key() {
        for key in [
            LimiterKey::Global,
            LimiterKey::User("alice".to_string()),
            LimiterKey::Database("mydb".to_string()),
            LimiterKey::ClientIp("10.0.0.7".parse().unwrap()),
            LimiterKey::composite(vec![
                LimiterKey::User("u".to_string()),
                LimiterKey::Database("d".to_string()),
            ]),
        ] {
            let cached = CachedLimiterKey::new(key.clone());
            assert_eq!(cached.to_string(), key.to_string());
            assert_eq!(&**cached.display(), key.to_string().as_str());
            assert_eq!(cached.key(), &key);
        }
    }

    #[test]
    fn test_cached_and_plain_paths_record_same_metric_key() {
        let config = RateLimitConfig::builder()
            .default_qps(100)
            .default_burst(200)
            .build();
        let limiter = RateLimiter::new(config);

        let key = LimiterKey::User("metered".to_string());
        let cached = CachedLimiterKey::new(key.clone());

        limiter.check(&key, 1);
        limiter.check_cached(&cached, 1);

        let stats = limiter.metrics().get_stats();
        assert_eq!(stats.total_requests, 2);
        assert_eq!(stats.key_stats.len(), 1);
        assert_eq!(stats.key_stats.get("user:metered").unwrap().total, 2);
    }

    #[test]
    fn test_update_config_visible_to_cached_path() {
        let config = RateLimitConfig::builder()
            .enabled(true)
            .default_qps(1)
            .default_burst(1)
            .exceeded_action(ExceededAction::Reject)
            .build();
        let limiter = RateLimiter::new(config);
        let cached = CachedLimiterKey::new(LimiterKey::User("reload".to_string()));

        assert!(limiter.check_cached(&cached, 1).is_allowed());
        assert!(!limiter.check_cached(&cached, 1).is_allowed());

        limiter.update_config(
            RateLimitConfig::builder()
                .enabled(false)
                .default_qps(1)
                .build(),
        );

        assert!(!limiter.config().enabled);
        for _ in 0..10 {
            assert!(limiter.check_cached(&cached, 1).is_allowed());
        }
    }

    #[test]
    fn test_cleanup_publishes_pruned_config() {
        let mut config = RateLimitConfig::builder().default_qps(100).build();
        config.add_override(
            LimiterKey::User("expiring".to_string()),
            LimitOverride::new()
                .with_qps(5)
                .with_duration(Duration::from_millis(10)),
        );
        config.add_override(
            LimiterKey::User("permanent".to_string()),
            LimitOverride::new().with_qps(7),
        );

        let limiter = RateLimiter::new(config);
        assert_eq!(limiter.config().overrides.len(), 2);

        std::thread::sleep(Duration::from_millis(20));
        limiter.cleanup();

        let after = limiter.config();
        assert_eq!(after.overrides.len(), 1);
        assert!(after
            .overrides
            .contains_key(&LimiterKey::User("permanent".to_string())));
    }

    #[test]
    fn test_rate_limit_result_methods() {
        assert!(RateLimitResult::Allowed.is_allowed());
        assert!(RateLimitResult::Queued(Duration::from_secs(1)).is_allowed());
        assert!(RateLimitResult::Throttled(Duration::from_secs(1)).is_allowed());
        assert!(RateLimitResult::Warned("test".to_string()).is_allowed());

        let error = RateLimitExceeded {
            key: LimiterKey::Global,
            limit_type: LimitType::TokenBucket,
            current: 0,
            limit: 100,
            retry_after: Duration::from_secs(1),
            message: "test".to_string(),
        };
        assert!(!RateLimitResult::Denied(error).is_allowed());

        assert_eq!(
            RateLimitResult::Queued(Duration::from_secs(5)).wait_duration(),
            Some(Duration::from_secs(5))
        );
        assert_eq!(RateLimitResult::Allowed.wait_duration(), None);
    }
}
