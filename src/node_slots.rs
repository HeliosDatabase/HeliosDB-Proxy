//! Per-node backend connection caps (H-05 slice 1) and counts.
//!
//! A node's cap is its `[[nodes]] max_connections`, else `[pool]
//! max_connections` (`0` = unlimited). It bounds the backend connections this
//! proxy keeps to the node — in use and parked idle alike — with a FIFO
//! semaphore per node. A connection carries its slot (an owned permit) for its
//! whole life, including while it sits in the idle pool; dropping the
//! connection releases the slot. An uncapped node's semaphore holds
//! `Semaphore::MAX_PERMITS`, so it never waits: its permits count the open
//! connections (`/pools`, `[pool] min_connections`). The caps are read once at
//! startup; a node first seen later (added by a SIGHUP reload) is uncapped.
//!
//! `[limits] max_concurrent_reconnects_per_node` bounds, per node, how many
//! backend connections the proxy is opening at once on a session's behalf
//! (a transaction-replay re-home, a reconnect after a lost backend, a standby
//! connection), from TCP connect through authentication. It meters the
//! reconnect wave a failover sends to the new primary. Default 16; `0`
//! takes no permit at all.

use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio::sync::{oneshot, OwnedSemaphorePermit, Semaphore};

use crate::config::ProxyConfig;

/// A backend connection's hold on its node's slot (`None` only for a
/// connection opened outside the node accounting, e.g. in tests).
pub type Slot = Option<OwnedSemaphorePermit>;

/// Phrase every slot refusal carries, so the in-band health logic can tell a
/// proxy-side cap (the node is fine) from a failing backend.
pub const REFUSAL_MARKER: &str = "proxy connection cap";

struct NodeSlot {
    /// The cap; `None` = unlimited (the semaphore then only counts).
    limit: Option<usize>,
    sem: Arc<Semaphore>,
    /// Sessions waiting for a slot right now (raw slot waits + handoff fallbacks).
    waiting: AtomicUsize,
    /// Sessions waiting ONLY for a raw slot (e.g., startup dial or Session
    /// mode) and NOT registered in the pool's direct-handoff queue.
    direct_waiting: AtomicUsize,
    waits: AtomicU64,
    refusals: AtomicU64,
    /// Connections opened to the node since startup.
    opened: AtomicU64,
    /// In-flight requests currently executing on this node (`PX-P02`).
    inflight_requests: AtomicUsize,
}

impl NodeSlot {
    fn new(limit: usize) -> Self {
        let limit = (limit > 0).then_some(limit);
        Self {
            limit,
            sem: Arc::new(Semaphore::new(limit.unwrap_or(Semaphore::MAX_PERMITS))),
            waiting: AtomicUsize::new(0),
            direct_waiting: AtomicUsize::new(0),
            waits: AtomicU64::new(0),
            refusals: AtomicU64::new(0),
            opened: AtomicU64::new(0),
            inflight_requests: AtomicUsize::new(0),
        }
    }

    /// Connections holding a slot now (in use and parked).
    fn open(&self) -> usize {
        let total = self.limit.unwrap_or(Semaphore::MAX_PERMITS);
        total - self.sem.available_permits().min(total)
    }

    fn take(&self, permit: OwnedSemaphorePermit) -> Slot {
        self.opened.fetch_add(1, Ordering::Relaxed);
        Some(permit)
    }
}

/// Counts one waiter while alive, so a wait dropped mid-way (a request's
/// `[pool_mode] acquire_timeout_secs` deadline, a client gone) never leaves
/// the gauge raised.
struct Waiting<'a>(&'a AtomicUsize);

impl<'a> Waiting<'a> {
    fn new(gauge: &'a AtomicUsize) -> Self {
        gauge.fetch_add(1, Ordering::Relaxed);
        Self(gauge)
    }
}

impl Drop for Waiting<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
    }
}

/// What `/metrics` reports for one capped node.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct NodeSlotStats {
    pub node: String,
    pub limit: usize,
    pub in_use: usize,
    pub waits: u64,
    pub refusals: u64,
}

/// What `/pools` reports for one node, capped or not.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct NodeConnStats {
    pub node: String,
    /// The cap; `None` = unlimited.
    pub limit: Option<usize>,
    /// Backend connections open now, in use and parked.
    pub open: usize,
    /// Sessions waiting for a slot right now.
    pub waiting: usize,
    /// Connections opened since startup.
    pub opened: u64,
    pub waits: u64,
    pub refusals: u64,
}

/// No slot came free within the wait.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SlotTimeout {
    pub node: String,
    pub limit: usize,
}

impl std::fmt::Display for SlotTimeout {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "node {} is at its max_connections ({}): {REFUSAL_MARKER} reached",
            self.node, self.limit
        )
    }
}

/// RAII guard counting one in-flight backend request on a node (`PX-P02`).
pub struct InflightGuard {
    slot: Arc<NodeSlot>,
}

impl Drop for InflightGuard {
    fn drop(&mut self) {
        self.slot.inflight_requests.fetch_sub(1, Ordering::Relaxed);
    }
}

struct ReplayWaiter {
    id: u64,
    tx: oneshot::Sender<()>,
}

#[derive(Default)]
struct FairReplayState {
    in_use: usize,
    next_id: u64,
    active_tenants: VecDeque<String>,
    queues: HashMap<String, VecDeque<ReplayWaiter>>,
}

impl FairReplayState {
    fn release_one(&mut self) {
        while let Some(tenant) = self.active_tenants.pop_front() {
            let mut granted = false;
            let mut keep_tenant = false;
            if let Some(queue) = self.queues.get_mut(&tenant) {
                while let Some(waiter) = queue.pop_front() {
                    if waiter.tx.send(()).is_ok() {
                        granted = true;
                        break;
                    }
                }
                keep_tenant = !queue.is_empty();
            }
            if keep_tenant {
                self.active_tenants.push_back(tenant);
            } else {
                self.queues.remove(&tenant);
            }
            if granted {
                return;
            }
        }
        self.in_use = self.in_use.saturating_sub(1);
    }

    fn cancel_waiter(&mut self, tenant: &str, id: u64) {
        let mut found = false;
        let mut empty_now = false;
        if let Some(queue) = self.queues.get_mut(tenant) {
            if let Some(pos) = queue.iter().position(|w| w.id == id) {
                queue.remove(pos);
                found = true;
            }
            empty_now = queue.is_empty();
        }
        if empty_now {
            self.queues.remove(tenant);
            self.active_tenants.retain(|t| t != tenant);
        }
        if !found {
            // A concurrent release already popped this waiter and sent `()`
            // into its oneshot right as the caller timed out / cancelled.
            // Hand the slot on to the next live waiter so no slot leaks.
            self.release_one();
        }
    }
}

struct FairReplayNode {
    limit: usize,
    state: parking_lot::Mutex<FairReplayState>,
}

impl FairReplayNode {
    fn new(limit: usize) -> Self {
        Self {
            limit,
            state: parking_lot::Mutex::new(FairReplayState::default()),
        }
    }

    fn in_use(&self) -> usize {
        self.state.lock().in_use
    }
}

/// RAII permit bounding concurrent transaction replays on a node (`PX-S03`).
pub struct ReplayPermit {
    node: Arc<FairReplayNode>,
}

impl Drop for ReplayPermit {
    fn drop(&mut self) {
        self.node.state.lock().release_one();
    }
}

struct ReplayWaitCancel<'a> {
    node: &'a FairReplayNode,
    tenant: &'a str,
    id: u64,
    granted: bool,
}

impl Drop for ReplayWaitCancel<'_> {
    fn drop(&mut self) {
        if !self.granted {
            self.node.state.lock().cancel_waiter(self.tenant, self.id);
        }
    }
}

/// No replay permit came free within the failover replay budget (`PX-S03`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReplayTimeout {
    pub node: String,
    pub limit: usize,
}

impl std::fmt::Display for ReplayTimeout {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "node {} already has max_concurrent_replays_per_node ({}) transaction replays in progress: {REFUSAL_MARKER} reached",
            self.node, self.limit
        )
    }
}

/// What `/metrics` / unit tests inspect for the per-node replay cap (`PX-S03`).
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct ReplayLimitStats {
    pub limit_per_node: usize,
    pub in_progress: usize,
    pub peak_per_node: usize,
    pub waits: u64,
    pub refusals: u64,
}

/// The slots of every node: the configured ones built at startup with their
/// caps, any newly configured ones registered on SIGHUP, and any ad-hoc target
/// added uncapped when first dialed.
#[derive(Default)]
pub struct NodeSlots {
    nodes: dashmap::DashMap<String, Arc<NodeSlot>>,
    /// Some configured node is capped: only then can a session wait for a
    /// slot ([`Self::has_waiters`]).
    any_capped: AtomicBool,
    /// `[limits] max_concurrent_reconnects_per_node`; 0 = unlimited.
    reconnect_limit: usize,
    /// One FIFO semaphore per node being dialed (created on first use, so a
    /// node added by a reload or a topology provider is covered too).
    reconnecting: dashmap::DashMap<String, Arc<Semaphore>>,
    reconnect_waits: AtomicU64,
    reconnect_refusals: AtomicU64,
    /// Most reconnects one node had in progress at once, as each dial got its
    /// permit.
    reconnect_peak: AtomicUsize,
    /// `[limits] max_concurrent_replays_per_node`; 0 = unlimited (`PX-S03`).
    replay_limit: usize,
    replaying: dashmap::DashMap<String, Arc<FairReplayNode>>,
    replay_waits: AtomicU64,
    replay_refusals: AtomicU64,
    replay_peak: AtomicUsize,
}

/// What `/metrics` reports for the reconnect limit.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct ReconnectStats {
    pub limit_per_node: usize,
    pub in_progress: usize,
    /// Most connections being opened at once to one node since startup.
    pub peak_per_node: usize,
    pub waits: u64,
    pub refusals: u64,
}

/// No reconnect permit came free within the wait.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReconnectTimeout {
    pub node: String,
    pub limit: usize,
}

impl std::fmt::Display for ReconnectTimeout {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "node {} already has max_concurrent_reconnects_per_node ({}) connections being opened: {REFUSAL_MARKER} reached",
            self.node, self.limit
        )
    }
}

impl NodeSlots {
    pub fn from_config(config: &ProxyConfig) -> Self {
        let nodes: dashmap::DashMap<String, Arc<NodeSlot>> = config
            .nodes
            .iter()
            .map(|n| {
                (
                    n.address().to_string(),
                    Arc::new(NodeSlot::new(config.node_connection_cap(n))),
                )
            })
            .collect();
        let any_capped = nodes.iter().any(|e| e.value().limit.is_some());
        Self {
            nodes,
            any_capped: AtomicBool::new(any_capped),
            reconnect_limit: config.limits.max_concurrent_reconnects_per_node,
            replay_limit: config.limits.max_concurrent_replays_per_node,
            ..Self::default()
        }
    }

    /// Register any newly added `[[nodes]]` from a SIGHUP reload with their
    /// configured connection caps (`[[nodes]] max_connections`, else `[pool]
    /// max_connections`), and warn if an already-registered node's cap
    /// changed on disk (existing semaphores cannot shrink while permits are
    /// held).
    pub fn register_configured_nodes(&self, config: &ProxyConfig) {
        for n in &config.nodes {
            let addr = n.address().to_string();
            let cap = config.node_connection_cap(n);
            let desired_limit = (cap > 0).then_some(cap);
            if let Some(existing) = self.nodes.get(&addr) {
                if existing.limit != desired_limit {
                    tracing::warn!(
                        node = %addr,
                        old_limit = ?existing.limit,
                        new_limit = ?desired_limit,
                        "[[nodes]] max_connections changed on SIGHUP for an existing node — keeping the startup cap (restart to resize)"
                    );
                }
                continue;
            }
            self.nodes
                .entry(addr)
                .or_insert_with(|| Arc::new(NodeSlot::new(cap)));
            if desired_limit.is_some() {
                self.any_capped.store(true, Ordering::Relaxed);
            }
        }
    }

    /// Current in-flight requests executing on `node` (`PX-P02`, `O(1)`).
    pub fn inflight(&self, node: &str) -> usize {
        self.nodes
            .get(node)
            .map_or(0, |s| s.inflight_requests.load(Ordering::Relaxed))
    }

    /// Track one in-flight backend request on `node` until the returned guard
    /// drops (`PX-P02`).
    pub fn track_inflight(&self, node: &str) -> InflightGuard {
        let slot = self.slot(node);
        slot.inflight_requests.fetch_add(1, Ordering::Relaxed);
        InflightGuard { slot }
    }

    /// A session is waiting for a slot of `node` now. Without a capped node
    /// nobody can wait, and this is one atomic read.
    pub fn has_waiters(&self, node: &str) -> bool {
        self.any_capped.load(Ordering::Relaxed)
            && self
                .nodes
                .get(node)
                .is_some_and(|s| s.waiting.load(Ordering::Relaxed) > 0)
    }

    /// A session is waiting for a *raw* slot of `node` (e.g., startup dial or
    /// Session mode, not registered in the pool's direct-handoff queue).
    pub fn has_direct_waiters(&self, node: &str) -> bool {
        self.any_capped.load(Ordering::Relaxed)
            && self
                .nodes
                .get(node)
                .is_some_and(|s| s.direct_waiting.load(Ordering::Relaxed) > 0)
    }

    /// Wait on `node`'s semaphore as the fallback arm alongside the pool's
    /// direct-handoff queue (Row 15). Increments `waiting` (visible in
    /// `/pools`) and `waits`, but NOT `direct_waiting`, so a releasing session
    /// prefers direct handoff over closing the socket.
    #[cfg(feature = "pool-modes")]
    pub async fn wait_for_handoff_fallback(&self, node: &str) -> Option<(Slot, Duration)> {
        let slot = self.slot(node);
        let _waiting = Waiting::new(&slot.waiting);
        slot.waits.fetch_add(1, Ordering::Relaxed);
        let started = Instant::now();
        let permit = slot.sem.clone().acquire_owned().await.ok()?;
        Some((slot.take(permit), started.elapsed()))
    }

    /// Record a refusal when a Row 15 handoff wait reaches
    /// `[limits] backend_slot_wait_ms` without obtaining a connection or slot.
    #[cfg(feature = "pool-modes")]
    pub fn note_slot_refusal(&self, node: &str) -> SlotTimeout {
        let slot = self.slot(node);
        slot.refusals.fetch_add(1, Ordering::Relaxed);
        SlotTimeout {
            node: node.to_string(),
            limit: slot.limit.unwrap_or(Semaphore::MAX_PERMITS),
        }
    }

    /// Count a new backend connection dialed using a yielded slot permit
    /// (Row 15 cross-identity slot transfer).
    #[cfg(feature = "pool-modes")]
    pub fn note_opened(&self, node: &str) {
        self.slot(node).opened.fetch_add(1, Ordering::Relaxed);
    }

    /// `node`'s slot, an uncapped one created for a node first seen now.
    fn slot(&self, node: &str) -> Arc<NodeSlot> {
        if let Some(slot) = self.nodes.get(node) {
            return Arc::clone(&slot);
        }
        Arc::clone(
            &self
                .nodes
                .entry(node.to_string())
                .or_insert_with(|| Arc::new(NodeSlot::new(0))),
        )
    }

    /// The cap of `node`; `None` = unlimited.
    pub fn limit(&self, node: &str) -> Option<usize> {
        self.nodes.get(node).and_then(|s| s.limit)
    }

    /// Backend connections open to `node` now, in use and parked.
    pub fn open(&self, node: &str) -> usize {
        self.nodes.get(node).map_or(0, |s| s.open())
    }

    /// A slot on `node` without waiting and without closing a parked
    /// connection: `None` when the node is full (the idle reaper's top-ups,
    /// which never compete with sessions).
    pub fn try_acquire(&self, node: &str) -> Option<Slot> {
        let slot = self.slot(node);
        let permit = slot.sem.clone().try_acquire_owned().ok()?;
        Some(slot.take(permit))
    }

    /// A permit to open a connection to `node` on a session's behalf, held
    /// from TCP connect through authentication. `None` at once when the limit
    /// is off; otherwise waits up to `wait` in FIFO order. Returns the wait
    /// when there was one.
    pub async fn acquire_reconnect(
        &self,
        node: &str,
        wait: Duration,
    ) -> Result<(Option<OwnedSemaphorePermit>, Option<Duration>), ReconnectTimeout> {
        if self.reconnect_limit == 0 {
            return Ok((None, None));
        }
        let sem = match self.reconnecting.get(node) {
            Some(s) => s.clone(),
            None => self
                .reconnecting
                .entry(node.to_string())
                .or_insert_with(|| Arc::new(Semaphore::new(self.reconnect_limit)))
                .clone(),
        };
        if let Ok(p) = sem.clone().try_acquire_owned() {
            self.note_reconnect_peak(&sem);
            return Ok((Some(p), None));
        }
        self.reconnect_waits.fetch_add(1, Ordering::Relaxed);
        let started = Instant::now();
        match tokio::time::timeout(wait, sem.clone().acquire_owned()).await {
            Ok(Ok(p)) => {
                self.note_reconnect_peak(&sem);
                Ok((Some(p), Some(started.elapsed())))
            }
            _ => {
                self.reconnect_refusals.fetch_add(1, Ordering::Relaxed);
                Err(ReconnectTimeout {
                    node: node.to_string(),
                    limit: self.reconnect_limit,
                })
            }
        }
    }

    /// A reconnect permit for `node` without waiting (the idle reaper's
    /// top-ups): `None` when the node's reconnects are all in progress;
    /// `Some(None)` when the limit is off.
    pub fn try_acquire_reconnect(&self, node: &str) -> Option<Option<OwnedSemaphorePermit>> {
        if self.reconnect_limit == 0 {
            return Some(None);
        }
        let sem = self
            .reconnecting
            .entry(node.to_string())
            .or_insert_with(|| Arc::new(Semaphore::new(self.reconnect_limit)))
            .clone();
        let permit = sem.clone().try_acquire_owned().ok()?;
        self.note_reconnect_peak(&sem);
        Some(Some(permit))
    }

    fn note_reconnect_peak(&self, sem: &Semaphore) {
        let in_progress = self.reconnect_limit - sem.available_permits().min(self.reconnect_limit);
        self.reconnect_peak
            .fetch_max(in_progress, Ordering::Relaxed);
    }

    /// The reconnect limit's state; `None` when it is off.
    pub fn reconnect_stats(&self) -> Option<ReconnectStats> {
        (self.reconnect_limit > 0).then(|| ReconnectStats {
            limit_per_node: self.reconnect_limit,
            in_progress: self
                .reconnecting
                .iter()
                .map(|e| {
                    self.reconnect_limit - e.value().available_permits().min(self.reconnect_limit)
                })
                .sum(),
            peak_per_node: self.reconnect_peak.load(Ordering::Relaxed),
            waits: self.reconnect_waits.load(Ordering::Relaxed),
            refusals: self.reconnect_refusals.load(Ordering::Relaxed),
        })
    }

    /// Acquire a per-node transaction-replay slot (`[limits]
    /// max_concurrent_replays_per_node`) with per-tenant round-robin fair
    /// queuing so one noisy tenant with hundreds of sessions cannot starve
    /// other tenants during failover (`PX-S03`). Returns `(None, None)` at
    /// once when `max_concurrent_replays_per_node == 0`.
    pub async fn acquire_replay(
        &self,
        node: &str,
        tenant: &str,
        wait: Duration,
    ) -> Result<(Option<ReplayPermit>, Option<Duration>), ReplayTimeout> {
        if self.replay_limit == 0 {
            return Ok((None, None));
        }
        let limiter = match self.replaying.get(node) {
            Some(l) => Arc::clone(&l),
            None => Arc::clone(
                &self
                    .replaying
                    .entry(node.to_string())
                    .or_insert_with(|| Arc::new(FairReplayNode::new(self.replay_limit))),
            ),
        };
        let (rx, waiter_id) = {
            let mut state = limiter.state.lock();
            if state.in_use < limiter.limit && state.active_tenants.is_empty() {
                state.in_use += 1;
                self.replay_peak.fetch_max(state.in_use, Ordering::Relaxed);
                drop(state);
                return Ok((Some(ReplayPermit { node: limiter }), None));
            }
            let id = state.next_id;
            state.next_id = state.next_id.wrapping_add(1);
            let (tx, rx) = oneshot::channel();
            let was_empty = {
                let queue = state.queues.entry(tenant.to_string()).or_default();
                let empty = queue.is_empty();
                queue.push_back(ReplayWaiter { id, tx });
                empty
            };
            if was_empty {
                state.active_tenants.push_back(tenant.to_string());
            }
            (rx, id)
        };
        self.replay_waits.fetch_add(1, Ordering::Relaxed);
        let started = Instant::now();
        let mut cancel_guard = ReplayWaitCancel {
            node: &limiter,
            tenant,
            id: waiter_id,
            granted: false,
        };
        match tokio::time::timeout(wait, rx).await {
            Ok(Ok(())) => {
                cancel_guard.granted = true;
                drop(cancel_guard);
                let in_use = limiter.in_use();
                self.replay_peak.fetch_max(in_use, Ordering::Relaxed);
                Ok((
                    Some(ReplayPermit { node: limiter }),
                    Some(started.elapsed()),
                ))
            }
            _ => {
                drop(cancel_guard);
                self.replay_refusals.fetch_add(1, Ordering::Relaxed);
                Err(ReplayTimeout {
                    node: node.to_string(),
                    limit: self.replay_limit,
                })
            }
        }
    }

    /// The per-node failover replay limit's state; `None` when it is off (`0`).
    pub fn replay_stats(&self) -> Option<ReplayLimitStats> {
        (self.replay_limit > 0).then(|| ReplayLimitStats {
            limit_per_node: self.replay_limit,
            in_progress: self.replaying.iter().map(|e| e.value().in_use()).sum(),
            peak_per_node: self.replay_peak.load(Ordering::Relaxed),
            waits: self.replay_waits.load(Ordering::Relaxed),
            refusals: self.replay_refusals.load(Ordering::Relaxed),
        })
    }

    /// Take a slot on `node` for a new backend connection. Uncapped: at
    /// once. Full: call `free_idle` once (it should close one idle pooled
    /// connection to `node`, returning whether it did) and retry, then wait
    /// up to `wait` in FIFO order. Returns the wait in `waited` when there was
    /// one.
    pub async fn acquire(
        &self,
        node: &str,
        wait: Duration,
        free_idle: impl FnOnce() -> bool,
    ) -> Result<(Slot, Option<Duration>), SlotTimeout> {
        let slot = self.slot(node);
        if let Ok(p) = slot.sem.clone().try_acquire_owned() {
            return Ok((slot.take(p), None));
        }
        // Counted as waiting before looking for an idle connection to close:
        // a session parking one while this runs either finds the waiter
        // (`has_waiters`) and closes it, or parks it before `free_idle`
        // looks, which then closes it. No gap leaves a parked connection
        // holding the slot this request waits for.
        let waiting = Waiting::new(&slot.waiting);
        let direct_waiting = Waiting::new(&slot.direct_waiting);
        if free_idle() {
            if let Ok(p) = slot.sem.clone().try_acquire_owned() {
                return Ok((slot.take(p), None));
            }
        }
        slot.waits.fetch_add(1, Ordering::Relaxed);
        let started = Instant::now();
        let acquired = tokio::time::timeout(wait, slot.sem.clone().acquire_owned()).await;
        drop(direct_waiting);
        drop(waiting);
        match acquired {
            Ok(Ok(p)) => Ok((slot.take(p), Some(started.elapsed()))),
            _ => {
                slot.refusals.fetch_add(1, Ordering::Relaxed);
                Err(SlotTimeout {
                    node: node.to_string(),
                    limit: slot.limit.unwrap_or(Semaphore::MAX_PERMITS),
                })
            }
        }
    }

    /// Per capped node: limit, slots in use, waits and refusals since start.
    pub fn stats(&self) -> Vec<NodeSlotStats> {
        let mut out: Vec<NodeSlotStats> = self
            .nodes
            .iter()
            .filter_map(|e| {
                let s = e.value();
                s.limit.map(|limit| NodeSlotStats {
                    node: e.key().clone(),
                    limit,
                    in_use: s.open(),
                    waits: s.waits.load(Ordering::Relaxed),
                    refusals: s.refusals.load(Ordering::Relaxed),
                })
            })
            .collect();
        out.sort_by(|a, b| a.node.cmp(&b.node));
        out
    }

    /// Per node, capped or not: what `/pools` reports.
    pub fn conn_stats(&self) -> Vec<NodeConnStats> {
        let mut out: Vec<NodeConnStats> = self
            .nodes
            .iter()
            .map(|e| {
                let s = e.value();
                NodeConnStats {
                    node: e.key().clone(),
                    limit: s.limit,
                    open: s.open(),
                    waiting: s.waiting.load(Ordering::Relaxed),
                    opened: s.opened.load(Ordering::Relaxed),
                    waits: s.waits.load(Ordering::Relaxed),
                    refusals: s.refusals.load(Ordering::Relaxed),
                }
            })
            .collect();
        out.sort_by(|a, b| a.node.cmp(&b.node));
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn capped(limit: usize) -> NodeSlots {
        let mut config = ProxyConfig::default();
        config.add_node("db:5432", "primary").unwrap();
        config.add_node("other:5432", "standby").unwrap();
        config.nodes[0].max_connections = limit;
        NodeSlots::from_config(&config)
    }

    #[tokio::test]
    async fn reconnects_are_bounded_per_node_when_configured() {
        let mut config = ProxyConfig::default();
        config.add_node("db:5432", "primary").unwrap();
        assert_eq!(config.limits.max_concurrent_reconnects_per_node, 16);
        assert_eq!(
            NodeSlots::from_config(&config)
                .reconnect_stats()
                .map(|r| r.limit_per_node),
            Some(16),
            "on by default"
        );
        config.limits.max_concurrent_reconnects_per_node = 0;
        let off = NodeSlots::from_config(&config);
        let (p, w) = off
            .acquire_reconnect("db:5432", Duration::from_millis(1))
            .await
            .unwrap();
        assert!(p.is_none() && w.is_none());
        assert_eq!(off.reconnect_stats(), None);

        config.limits.max_concurrent_reconnects_per_node = 2;
        let slots = NodeSlots::from_config(&config);
        let wait = Duration::from_millis(20);
        let a = slots.acquire_reconnect("db:5432", wait).await.unwrap().0;
        let b = slots.acquire_reconnect("db:5432", wait).await.unwrap().0;
        assert!(a.is_some() && b.is_some());
        assert_eq!(slots.reconnect_stats().unwrap().peak_per_node, 2);
        // Another node (e.g. one a reload added) has its own permits.
        assert!(slots
            .acquire_reconnect("new:5432", wait)
            .await
            .unwrap()
            .0
            .is_some());
        // The third dial to db waits, then is refused with the marker.
        let err = slots.acquire_reconnect("db:5432", wait).await.unwrap_err();
        assert!(err
            .to_string()
            .contains("max_concurrent_reconnects_per_node (2)"));
        assert!(err.to_string().contains(REFUSAL_MARKER));
        // A finished dial admits a waiter.
        let release = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(30)).await;
            drop(a);
        });
        let (c, waited) = slots
            .acquire_reconnect("db:5432", Duration::from_secs(5))
            .await
            .unwrap();
        release.await.unwrap();
        assert!(c.is_some() && waited.is_some());
        assert_eq!(
            slots.reconnect_stats(),
            Some(ReconnectStats {
                limit_per_node: 2,
                in_progress: 2,
                peak_per_node: 2,
                waits: 2,
                refusals: 1,
            })
        );
        drop((b, c));
        let idle = slots.reconnect_stats().unwrap();
        assert_eq!((idle.in_progress, idle.peak_per_node), (0, 2));
    }

    /// An uncapped node never waits; its slots only count its connections.
    #[tokio::test]
    async fn uncapped_nodes_never_wait_and_are_counted() {
        let slots = capped(1);
        let mut held = Vec::new();
        for _ in 0..3 {
            let (slot, waited) = slots
                .acquire("other:5432", Duration::from_millis(1), || false)
                .await
                .unwrap();
            assert!(slot.is_some() && waited.is_none());
            held.push(slot);
        }
        assert_eq!(slots.stats().len(), 1, "/metrics lists capped nodes only");
        assert_eq!(slots.open("other:5432"), 3);
        assert_eq!(slots.limit("other:5432"), None);
        held.pop();
        assert_eq!(slots.open("other:5432"), 2);
        let other = slots
            .conn_stats()
            .into_iter()
            .find(|s| s.node == "other:5432")
            .unwrap();
        assert_eq!((other.limit, other.open, other.opened), (None, 2, 3));
        // A node first seen now (added by a reload) is counted, uncapped.
        let late = slots.try_acquire("late:5432").expect("uncapped");
        assert!(late.is_some());
        assert_eq!(slots.open("late:5432"), 1);
    }

    #[cfg(feature = "pool-modes")]
    #[tokio::test]
    async fn handoff_fallback_wait_tracks_waiting_without_marking_direct_waiter() {
        let slots = Arc::new(capped(1));
        let (held, _) = slots
            .acquire("db:5432", Duration::from_millis(50), || false)
            .await
            .unwrap();
        assert!(!slots.has_waiters("db:5432"));
        assert!(!slots.has_direct_waiters("db:5432"));

        let s_wait = Arc::clone(&slots);
        let waiter = tokio::spawn(async move { s_wait.wait_for_handoff_fallback("db:5432").await });
        tokio::time::sleep(Duration::from_millis(15)).await;
        assert!(slots.has_waiters("db:5432"));
        assert!(
            !slots.has_direct_waiters("db:5432"),
            "handoff fallback waiters must not force socket closure"
        );
        drop(held);
        let (slot, _) = waiter.await.unwrap().expect("acquired after drop");
        assert!(slot.is_some());
        assert!(!slots.has_waiters("db:5432"));
    }

    /// `[pool] max_connections` caps every node; a `[[nodes]]
    /// max_connections` overrides it; 0 is unlimited.
    #[test]
    fn the_pool_cap_applies_to_every_node_unless_overridden() {
        let mut config = ProxyConfig::default();
        config.add_node("a:5432", "primary").unwrap();
        config.add_node("b:5432", "standby").unwrap();
        config.pool.max_connections = 8;
        config.nodes[1].max_connections = 3;
        let slots = NodeSlots::from_config(&config);
        assert_eq!(slots.limit("a:5432"), Some(8));
        assert_eq!(slots.limit("b:5432"), Some(3));
        assert_eq!(
            slots
                .stats()
                .iter()
                .map(|s| (s.node.as_str(), s.limit))
                .collect::<Vec<_>>(),
            [("a:5432", 8), ("b:5432", 3)]
        );
        config.pool.max_connections = 0;
        let slots = NodeSlots::from_config(&config);
        assert_eq!(slots.limit("a:5432"), None);
        assert_eq!(slots.limit("b:5432"), Some(3));
    }

    /// A session waiting for a full node's slot is seen (the release path
    /// then closes a connection instead of parking it); an uncapped node
    /// never has one.
    #[tokio::test]
    async fn a_waiter_for_a_full_node_is_seen() {
        let slots = Arc::new(capped(1));
        assert!(!slots.has_waiters("db:5432"));
        let held = slots.try_acquire("db:5432").expect("free");
        let waiter = {
            let slots = Arc::clone(&slots);
            tokio::spawn(async move {
                slots
                    .acquire("db:5432", Duration::from_secs(5), || false)
                    .await
                    .map(|(slot, _)| slot.is_some())
            })
        };
        let deadline = Instant::now() + Duration::from_secs(5);
        while !slots.has_waiters("db:5432") {
            assert!(Instant::now() < deadline, "the waiter never showed");
            tokio::task::yield_now().await;
        }
        assert!(!slots.has_waiters("other:5432"));
        drop(held);
        assert_eq!(waiter.await.unwrap(), Ok(true));
        assert!(!slots.has_waiters("db:5432"));
        // A wait abandoned by its caller (an outer deadline) is no waiter.
        let held = slots.try_acquire("db:5432").expect("free");
        let abandoned = tokio::time::timeout(
            Duration::from_millis(20),
            slots.acquire("db:5432", Duration::from_secs(5), || false),
        )
        .await;
        assert!(abandoned.is_err());
        assert!(!slots.has_waiters("db:5432"));
        assert_eq!(slots.stats()[0].refusals, 0, "not refused by the node cap");
        drop(held);
        let uncapped = NodeSlots::from_config(&{
            let mut config = ProxyConfig::default();
            config.add_node("db:5432", "primary").unwrap();
            config
        });
        assert!(!uncapped.any_capped.load(Ordering::Relaxed));
    }

    /// The top-ups' slot: never waits, never frees an idle connection.
    #[tokio::test]
    async fn try_acquire_refuses_a_full_node_at_once() {
        let slots = capped(1);
        let first = slots.try_acquire("db:5432").expect("free");
        assert!(first.is_some());
        assert!(slots.try_acquire("db:5432").is_none());
        drop(first);
        assert!(slots.try_acquire("db:5432").is_some());
    }

    #[tokio::test]
    async fn a_full_node_frees_an_idle_connection_then_waits_then_refuses() {
        let slots = capped(1);
        let held = slots
            .acquire("db:5432", Duration::from_millis(1), || false)
            .await
            .unwrap()
            .0;
        assert_eq!(slots.stats()[0].in_use, 1);

        // Nothing idle to free and nobody releases: refused after the wait.
        let err = slots
            .acquire("db:5432", Duration::from_millis(20), || false)
            .await
            .unwrap_err();
        assert!(err.to_string().contains("max_connections (1)"));
        assert_eq!(slots.stats()[0].refusals, 1);

        // Freeing an idle connection (dropping its slot) hands it over at once.
        let mut holder = Some(held);
        let (slot, waited) = slots
            .acquire("db:5432", Duration::from_millis(20), || {
                holder.take();
                true
            })
            .await
            .unwrap();
        assert!(slot.is_some() && waited.is_none());

        // A waiter is admitted when a slot is released within the wait.
        let releaser = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(30)).await;
            drop(slot);
        });
        let (slot, waited) = slots
            .acquire("db:5432", Duration::from_secs(5), || false)
            .await
            .unwrap();
        releaser.await.unwrap();
        assert!(slot.is_some() && waited.is_some());
        assert_eq!(slots.stats()[0].waits, 2);
    }

    #[test]
    fn register_configured_nodes_and_inflight_guard_track_nodes() {
        let mut config = ProxyConfig::default();
        config.add_node("a:5432", "primary").unwrap();
        let slots = NodeSlots::from_config(&config);
        assert_eq!(slots.limit("a:5432"), None);
        assert!(!slots.any_capped.load(Ordering::Relaxed));

        // Add a capped standby on SIGHUP.
        config.add_node("b:5432", "standby").unwrap();
        config.nodes[1].max_connections = 5;
        slots.register_configured_nodes(&config);
        assert_eq!(slots.limit("b:5432"), Some(5));
        assert!(slots.any_capped.load(Ordering::Relaxed));

        assert_eq!(slots.inflight("b:5432"), 0);
        let g1 = slots.track_inflight("b:5432");
        let g2 = slots.track_inflight("b:5432");
        assert_eq!(slots.inflight("b:5432"), 2);
        drop(g1);
        assert_eq!(slots.inflight("b:5432"), 1);
        drop(g2);
        assert_eq!(slots.inflight("b:5432"), 0);
    }

    #[tokio::test]
    async fn fair_replay_limiter_rotates_round_robin_across_tenants() {
        let mut config = ProxyConfig::default();
        config.add_node("db:5432", "primary").unwrap();
        config.limits.max_concurrent_replays_per_node = 1;
        let slots = Arc::new(NodeSlots::from_config(&config));

        // Hold the single replay slot so incoming waiters queue up.
        let initial = slots
            .acquire_replay("db:5432", "seed", Duration::from_secs(1))
            .await
            .unwrap()
            .0
            .expect("replay slot");

        let grant_order = Arc::new(parking_lot::Mutex::new(Vec::<&'static str>::new()));
        let mut handles = Vec::new();

        // Enqueue 4 waiters for noisy tenant BEFORE 2 waiters for quiet tenant.
        for _ in 0..4 {
            let slots = Arc::clone(&slots);
            let order = Arc::clone(&grant_order);
            handles.push(tokio::spawn(async move {
                let (permit, _) = slots
                    .acquire_replay("db:5432", "noisy", Duration::from_secs(5))
                    .await
                    .unwrap();
                order.lock().push("noisy");
                tokio::time::sleep(Duration::from_millis(5)).await;
                drop(permit);
            }));
        }
        let deadline = Instant::now() + Duration::from_secs(2);
        while slots
            .replaying
            .get("db:5432")
            .and_then(|n| n.state.lock().queues.get("noisy").map(VecDeque::len))
            != Some(4)
        {
            assert!(Instant::now() < deadline, "noisy waiters did not queue");
            tokio::task::yield_now().await;
        }

        for _ in 0..2 {
            let slots = Arc::clone(&slots);
            let order = Arc::clone(&grant_order);
            handles.push(tokio::spawn(async move {
                let (permit, _) = slots
                    .acquire_replay("db:5432", "quiet", Duration::from_secs(5))
                    .await
                    .unwrap();
                order.lock().push("quiet");
                tokio::time::sleep(Duration::from_millis(5)).await;
                drop(permit);
            }));
        }
        let deadline = Instant::now() + Duration::from_secs(2);
        while slots
            .replaying
            .get("db:5432")
            .and_then(|n| n.state.lock().queues.get("quiet").map(VecDeque::len))
            != Some(2)
        {
            assert!(Instant::now() < deadline, "quiet waiters did not queue");
            tokio::task::yield_now().await;
        }

        // Release the seed slot: grants must alternate noisy, quiet, noisy, quiet, noisy, noisy!
        drop(initial);
        for h in handles {
            h.await.unwrap();
        }
        assert_eq!(
            *grant_order.lock(),
            vec!["noisy", "quiet", "noisy", "quiet", "noisy", "noisy"]
        );
        let stats = slots.replay_stats().unwrap();
        assert_eq!(stats.in_progress, 0);
        assert_eq!(stats.peak_per_node, 1);
        assert_eq!(stats.waits, 6);
        assert_eq!(stats.refusals, 0);
    }
}
