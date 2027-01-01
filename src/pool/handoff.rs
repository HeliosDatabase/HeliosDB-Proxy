//! Fair cross-identity direct connection handoff queue (Row 15).
//!
//! When concurrent clients exceed a node's `max_connections` (or a tenant's
//! `pool_max_connections`), closing a released connection so a waiting session
//! can acquire the freed semaphore permit and dial a brand new TCP/TLS +
//! PostgreSQL startup + auth handshake causes ~1 new backend connection per
//! request.
//!
//! [`HandoffCoordinator`] replaces that close-and-redial cycle with direct
//! live-connection handoff:
//!
//! - Waiting sessions register in a per-node FIFO queue with their exact
//!   `pool_key` (encoding `(node, user, database, startup_options, tenant)`),
//!   optional [`PoolOwnerKey`], and optional `wanted_guc_digest`.
//! - When a session releases a clean/reset connection, the coordinator hands
//!   the live [`PooledBackendConn`] (with its node and tenant semaphore permits
//!   intact!) directly over a `oneshot` channel to a compatible waiter.
//! - Identity isolation is strictly enforced: a live socket is ONLY handed to a
//!   waiter with the exact same `pool_key`.
//! - Cross-identity starvation is prevented by bounded bypass accounting:
//!   compatible handoffs may bypass an incompatible FIFO head waiter at most
//!   `max_skips` times (or `zero_progress_skips` times if that head waiter's
//!   identity has not released any connection since the waiter queued). Once
//!   the bound is reached, the releasing connection closes its socket and
//!   transfers its slot permit directly to the head waiter as
//!   [`HandoffOutcome::YieldedSlot`] so it can dial immediately without permit
//!   stealing.

use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;

use dashmap::DashMap;
use parking_lot::Mutex;
use tokio::sync::oneshot;

use super::backend_pool::PooledBackendConn;
use super::owner::{ConnectionOwnerState, PoolOwnerKey};

/// Default maximum number of compatible handoffs allowed to bypass an
/// incompatible FIFO head waiter whose identity is actively making progress
/// before yielding a slot for fairness.
pub const DEFAULT_HANDOFF_MAX_SKIPS: usize = 16;

/// Default maximum number of compatible handoffs allowed to bypass an
/// incompatible FIFO head waiter whose identity has not released any
/// connection recently (e.g., holds 0 connections on the node or is stalled).
pub const DEFAULT_ZERO_PROGRESS_SKIPS: usize = 2;

/// What a waiting session receives from [`HandoffCoordinator`].
pub enum HandoffOutcome {
    /// A live, authenticated backend connection handed directly from a
    /// releasing session of the same `pool_key`, carrying its node/tenant
    /// permits and Row 14 [`ConnectionOwnerState`].
    Conn {
        conn: Box<PooledBackendConn>,
        owner_state: Box<ConnectionOwnerState>,
        source_worker: Option<usize>,
    },
    /// A releasing session of an incompatible identity closed its socket and
    /// transferred its slot permit(s) directly to this waiter so it can dial
    /// without starving or losing the permit to a race.
    YieldedSlot {
        node_slot: crate::node_slots::Slot,
        tenant_slot: crate::node_slots::Slot,
    },
}

/// Snapshot of direct-handoff activity on a [`super::BackendIdlePool`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, serde::Serialize)]
pub struct HandoffStats {
    /// Sessions currently queued for a direct handoff across all nodes.
    pub waiting: usize,
    /// Live connections handed directly from a releasing session to a waiter
    /// without closing or re-dialing.
    pub direct_handoffs: u64,
    /// Slots yielded directly to an incompatible waiter (socket closed, permit
    /// transferred).
    pub slot_yields: u64,
    /// Subset of `slot_yields` triggered by the anti-starvation fairness bound.
    pub fairness_yields: u64,
    /// Queued waits cancelled (timeout, client drop, or fallback slot won).
    pub cancelled_waits: u64,
}

/// Pre-reset decision returned by [`HandoffCoordinator::plan_release`] so a
/// releasing connection that must yield its slot does not waste a `DISCARD ALL`
/// round-trip on a socket it is about to close.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ReleasePlan {
    /// A compatible waiter is eligible for a live handoff.
    DirectHandoff,
    /// An incompatible waiter in the handoff queue must receive this slot now
    /// (either no compatible waiter exists or its anti-starvation bound was hit).
    YieldSlotToWaiter,
    /// A raw `NodeSlots` / `TenantPool` waiter (e.g., startup dial or Session
    /// mode) needs a slot now.
    YieldToDirectWaiter,
    /// No waiter needs this connection or slot; park normally.
    Park,
}

/// Context describing a released connection being offered to waiting sessions.
pub(crate) struct DeliveryContext<'a> {
    pub(crate) node: &'a str,
    pub(crate) key: &'a str,
    pub(crate) source_worker: Option<usize>,
    pub(crate) conn_tenant_suffix: Option<&'a str>,
    pub(crate) has_direct_waiter: bool,
}
/// Result of attempting to deliver a live released connection to a waiter.
pub(crate) enum DeliveryResult {
    /// Delivered live `PooledBackendConn` directly to a compatible waiter.
    HandedOff,
    /// Closed the connection and transferred its slot to a waiter (or dropped
    /// it for a raw direct waiter).
    YieldedSlot,
    /// No live waiter needed the connection; caller should park it.
    NotConsumed(Box<PooledBackendConn>, Box<ConnectionOwnerState>),
}

struct HandoffWaiter {
    id: u64,
    key: String,
    tenant_suffix: Option<String>,
    wanted_guc_digest: Option<[u8; 32]>,
    owner_key: Option<PoolOwnerKey>,
    enqueued_seq: u64,
    skips: usize,
    tx: oneshot::Sender<HandoffOutcome>,
}

#[derive(Default)]
struct QueueState {
    next_id: u64,
    release_seq: u64,
    /// Most recent `release_seq` observed for each pool key on this node.
    last_release_seq: HashMap<String, u64>,
    waiters: VecDeque<HandoffWaiter>,
    direct_waiter_skips: usize,
}

impl QueueState {
    fn purge_closed_front(&mut self, queue_waiting: &AtomicUsize, total_waiting: &AtomicUsize) {
        while self.waiters.front().is_some_and(|w| w.tx.is_closed()) {
            self.waiters.pop_front();
            queue_waiting.fetch_sub(1, Ordering::SeqCst);
            total_waiting.fetch_sub(1, Ordering::SeqCst);
        }
    }

    fn effective_skip_limit(
        &self,
        head: &HandoffWaiter,
        max_skips: usize,
        zero_progress_skips: usize,
    ) -> usize {
        // An identity is considered actively circulating connections on this
        // node if it released a connection within the recent progress window
        // (scaled to `max_skips * 4`, at least 16 releases). When it is
        // actively circulating, its own connections will serve `head` shortly
        // without closing/re-dialing other identities' live sockets; when it
        // has NOT released recently (0 connections or stalled), cap bypasses
        // tightly at `zero_progress_skips` so it gets a slot immediately.
        let recent_window = (max_skips.saturating_mul(4)).max(16) as u64;
        let active_identity = self.last_release_seq.get(&head.key).is_some_and(|&seq| {
            seq > head.enqueued_seq || self.release_seq.saturating_sub(seq) <= recent_window
        });
        if active_identity {
            max_skips
        } else {
            zero_progress_skips.min(max_skips)
        }
    }

    /// Find the best compatible waiter for `key`, preferring same-owner (Row 14)
    /// then exact `guc_digest` match within a bounded prefix of compatible
    /// waiters, otherwise strict FIFO order.
    fn find_compatible_index(
        &self,
        key: &str,
        owner_state: Option<&ConnectionOwnerState>,
        conn_guc_digest: Option<[u8; 32]>,
    ) -> Option<usize> {
        let mut first_compatible = None;
        let mut guc_match = None;
        let last_owner = owner_state.and_then(ConnectionOwnerState::last_owner);

        // Scan up to 16 compatible waiters so large queues stay O(1) while
        // preserving strong locality for same-owner / same-GUC hits.
        let mut compatible_seen = 0usize;
        for (idx, w) in self.waiters.iter().enumerate() {
            if w.key != key || w.tx.is_closed() {
                continue;
            }
            if first_compatible.is_none() {
                first_compatible = Some(idx);
            }
            if let (Some(lo), Some(wo)) = (last_owner, w.owner_key.as_ref()) {
                if lo == wo {
                    return Some(idx);
                }
            }
            if guc_match.is_none() {
                if let (Some(cd), Some(wd)) = (conn_guc_digest, w.wanted_guc_digest) {
                    if cd != [0u8; 32] && cd == wd {
                        guc_match = Some(idx);
                    }
                }
            }
            compatible_seen += 1;
            if compatible_seen >= 16 {
                break;
            }
        }
        guc_match.or(first_compatible)
    }

    fn note_key_release(&mut self, key: &str) {
        self.release_seq = self.release_seq.wrapping_add(1);
        let seq = self.release_seq;
        // Bound the progress map to avoid unbounded growth under high key churn.
        if self.last_release_seq.len() >= 1024 && !self.last_release_seq.contains_key(key) {
            self.last_release_seq.clear();
        }
        self.last_release_seq.insert(key.to_string(), seq);
    }
}

struct NodeHandoffQueue {
    waiter_count: AtomicUsize,
    state: Mutex<QueueState>,
}

impl Default for NodeHandoffQueue {
    fn default() -> Self {
        Self {
            waiter_count: AtomicUsize::new(0),
            state: Mutex::new(QueueState::default()),
        }
    }
}

/// Fair cross-identity direct-handoff coordinator shared across a
/// [`super::BackendIdlePool`].
pub struct HandoffCoordinator {
    nodes: DashMap<String, Arc<NodeHandoffQueue>>,
    total_waiting: AtomicUsize,
    max_skips: AtomicUsize,
    zero_progress_skips: AtomicUsize,
    direct_handoffs: AtomicU64,
    slot_yields: AtomicU64,
    fairness_yields: AtomicU64,
    cancelled_waits: AtomicU64,
}

impl Default for HandoffCoordinator {
    fn default() -> Self {
        Self::new()
    }
}

impl HandoffCoordinator {
    pub fn new() -> Self {
        Self {
            nodes: DashMap::new(),
            total_waiting: AtomicUsize::new(0),
            max_skips: AtomicUsize::new(DEFAULT_HANDOFF_MAX_SKIPS),
            zero_progress_skips: AtomicUsize::new(DEFAULT_ZERO_PROGRESS_SKIPS),
            direct_handoffs: AtomicU64::new(0),
            slot_yields: AtomicU64::new(0),
            fairness_yields: AtomicU64::new(0),
            cancelled_waits: AtomicU64::new(0),
        }
    }

    /// Tune how many compatible handoffs may bypass an incompatible FIFO head
    /// waiter whose identity is actively releasing connections.
    pub fn set_max_skips(&self, max_skips: usize) {
        self.max_skips.store(max_skips, Ordering::Relaxed);
    }

    /// Tune how many compatible handoffs may bypass an incompatible FIFO head
    /// waiter whose identity has not released any connection since it queued.
    pub fn set_zero_progress_skips(&self, skips: usize) {
        self.zero_progress_skips.store(skips, Ordering::Relaxed);
    }

    /// Fast O(1) check whether any session is waiting for handoff on any node.
    #[inline]
    pub fn has_any_waiters(&self) -> bool {
        self.total_waiting.load(Ordering::SeqCst) > 0
    }

    /// Whether any session is queued for a direct handoff on `node`.
    #[inline]
    pub fn has_waiters_for_node(&self, node: &str) -> bool {
        self.total_waiting.load(Ordering::SeqCst) > 0
            && self
                .nodes
                .get(node)
                .is_some_and(|q| q.waiter_count.load(Ordering::SeqCst) > 0)
    }

    /// Whether any live session of `tenant_suffix` is queued for handoff on a
    /// different node (`other_node != exclude_node`). Fast O(1) atomic return
    /// when no handoff waiters exist anywhere.
    pub fn has_tenant_waiter_on_other_node(&self, exclude_node: &str, tenant_suffix: &str) -> bool {
        if self.total_waiting.load(Ordering::SeqCst) == 0 {
            return false;
        }
        for entry in self.nodes.iter() {
            if entry.key() == exclude_node
                || entry.value().waiter_count.load(Ordering::Relaxed) == 0
            {
                continue;
            }
            let st = entry.value().state.lock();
            if st
                .waiters
                .iter()
                .any(|w| !w.tx.is_closed() && w.tenant_suffix.as_deref() == Some(tenant_suffix))
            {
                return true;
            }
        }
        false
    }

    /// Snapshot of handoff statistics.
    pub fn stats(&self) -> HandoffStats {
        HandoffStats {
            waiting: self.total_waiting.load(Ordering::Relaxed),
            direct_handoffs: self.direct_handoffs.load(Ordering::Relaxed),
            slot_yields: self.slot_yields.load(Ordering::Relaxed),
            fairness_yields: self.fairness_yields.load(Ordering::Relaxed),
            cancelled_waits: self.cancelled_waits.load(Ordering::Relaxed),
        }
    }

    fn queue(&self, node: &str) -> Arc<NodeHandoffQueue> {
        if let Some(q) = self.nodes.get(node) {
            return Arc::clone(&q);
        }
        Arc::clone(
            &self
                .nodes
                .entry(node.to_string())
                .or_insert_with(|| Arc::new(NodeHandoffQueue::default())),
        )
    }

    /// Register a waiting session on `node` for `key`.
    ///
    /// Increments the node's and global `SeqCst` waiter counts BEFORE returning
    /// so a subsequent idle-pool check by the caller forms a race-free Dekker
    /// pair with `deliver_or_park`.
    pub(crate) fn register(
        self: &Arc<Self>,
        node: &str,
        key: String,
        tenant_suffix: Option<String>,
        wanted_guc_digest: Option<[u8; 32]>,
        owner_key: Option<PoolOwnerKey>,
    ) -> HandoffTicket {
        let queue = self.queue(node);
        let (tx, rx) = oneshot::channel();
        let waiter_id = {
            let mut st = queue.state.lock();
            let id = st.next_id;
            st.next_id = st.next_id.wrapping_add(1);
            let enqueued_seq = st.release_seq;
            st.waiters.push_back(HandoffWaiter {
                id,
                key: key.clone(),
                tenant_suffix,
                wanted_guc_digest,
                owner_key,
                enqueued_seq,
                skips: 0,
                tx,
            });
            queue.waiter_count.fetch_add(1, Ordering::SeqCst);
            self.total_waiting.fetch_add(1, Ordering::SeqCst);
            id
        };
        HandoffTicket {
            coordinator: Arc::clone(self),
            queue,
            node: node.to_string(),
            key,
            waiter_id,
            rx: Some(rx),
            completed: false,
        }
    }

    /// Inspect what a releasing connection of `key` on `node` should do BEFORE
    /// running `reset_backend` (`DISCARD ALL`).
    pub(crate) fn plan_release(
        &self,
        node: &str,
        key: &str,
        has_direct_waiter: bool,
    ) -> ReleasePlan {
        if !self.has_waiters_for_node(node) {
            return if has_direct_waiter {
                ReleasePlan::YieldToDirectWaiter
            } else {
                ReleasePlan::Park
            };
        }
        let Some(queue) = self.nodes.get(node).map(|q| Arc::clone(&q)) else {
            return if has_direct_waiter {
                ReleasePlan::YieldToDirectWaiter
            } else {
                ReleasePlan::Park
            };
        };
        let max_skips = self.max_skips.load(Ordering::Relaxed);
        let zero_skips = self.zero_progress_skips.load(Ordering::Relaxed);
        let mut st = queue.state.lock();
        st.purge_closed_front(&queue.waiter_count, &self.total_waiting);
        let Some(head) = st.waiters.front() else {
            st.direct_waiter_skips = 0;
            return if has_direct_waiter {
                ReleasePlan::YieldToDirectWaiter
            } else {
                ReleasePlan::Park
            };
        };
        if has_direct_waiter && st.direct_waiter_skips >= max_skips {
            return ReleasePlan::YieldToDirectWaiter;
        }
        if head.key == key {
            return ReleasePlan::DirectHandoff;
        }
        let has_compatible = st.waiters.iter().any(|w| w.key == key && !w.tx.is_closed());
        if !has_compatible {
            return ReleasePlan::YieldSlotToWaiter;
        }
        let limit = st.effective_skip_limit(head, max_skips, zero_skips);
        if head.skips >= limit {
            ReleasePlan::YieldSlotToWaiter
        } else {
            ReleasePlan::DirectHandoff
        }
    }

    /// Transfer the slot permits of a closed connection directly to the front
    /// waiter on `node` (used when `plan_release` returned
    /// [`ReleasePlan::YieldSlotToWaiter`]). Returns `true` if a waiter accepted
    /// the slot; if no live waiter remains, the permits are dropped (releasing
    /// them back to `NodeSlots` / `TenantPool`).
    pub(crate) fn deliver_yielded_slot(
        &self,
        node: &str,
        conn_tenant_suffix: Option<&str>,
        mut node_slot: crate::node_slots::Slot,
        mut tenant_slot: crate::node_slots::Slot,
    ) -> bool {
        let Some(queue) = self.nodes.get(node).map(|q| Arc::clone(&q)) else {
            return false;
        };
        loop {
            let popped = {
                let mut st = queue.state.lock();
                st.purge_closed_front(&queue.waiter_count, &self.total_waiting);
                let w = st.waiters.pop_front();
                if w.is_some() {
                    queue.waiter_count.fetch_sub(1, Ordering::SeqCst);
                    self.total_waiting.fetch_sub(1, Ordering::SeqCst);
                    st.direct_waiter_skips = 0;
                }
                w
            };
            let Some(waiter) = popped else {
                return false;
            };
            let same_tenant = conn_tenant_suffix.is_some()
                && waiter.tenant_suffix.as_deref() == conn_tenant_suffix;
            let give_tenant = if same_tenant {
                tenant_slot.take()
            } else {
                None
            };
            match waiter.tx.send(HandoffOutcome::YieldedSlot {
                node_slot: node_slot.take(),
                tenant_slot: give_tenant,
            }) {
                Ok(()) => {
                    self.slot_yields.fetch_add(1, Ordering::Relaxed);
                    if waiter.skips > 0 {
                        self.fairness_yields.fetch_add(1, Ordering::Relaxed);
                    }
                    return true;
                }
                Err(HandoffOutcome::YieldedSlot {
                    node_slot: ns,
                    tenant_slot: ts,
                }) => {
                    node_slot = ns;
                    if ts.is_some() {
                        tenant_slot = ts;
                    }
                }
                Err(_) => unreachable!("sent YieldedSlot"),
            }
        }
    }

    /// Attempt to deliver a live, clean/owner-tagged `conn` directly to an
    /// eligible waiting session on `ctx.node`, or yield its slot if an
    /// incompatible head waiter must be served for fairness.
    pub(crate) fn try_deliver_conn(
        &self,
        ctx: &DeliveryContext<'_>,
        conn: PooledBackendConn,
        owner_state: ConnectionOwnerState,
    ) -> DeliveryResult {
        if !self.has_waiters_for_node(ctx.node) {
            if ctx.has_direct_waiter {
                drop(conn);
                return DeliveryResult::YieldedSlot;
            }
            return DeliveryResult::NotConsumed(Box::new(conn), Box::new(owner_state));
        }
        let Some(queue) = self.nodes.get(ctx.node).map(|q| Arc::clone(&q)) else {
            if ctx.has_direct_waiter {
                drop(conn);
                return DeliveryResult::YieldedSlot;
            }
            return DeliveryResult::NotConsumed(Box::new(conn), Box::new(owner_state));
        };
        let max_skips = self.max_skips.load(Ordering::Relaxed);
        let zero_skips = self.zero_progress_skips.load(Ordering::Relaxed);
        self.try_deliver_conn_inner(&queue, ctx, conn, owner_state, max_skips, zero_skips)
    }

    fn try_deliver_conn_inner(
        &self,
        queue: &Arc<NodeHandoffQueue>,
        ctx: &DeliveryContext<'_>,
        mut conn: PooledBackendConn,
        mut owner_state: ConnectionOwnerState,
        max_skips: usize,
        zero_skips: usize,
    ) -> DeliveryResult {
        let key = ctx.key;
        let source_worker = ctx.source_worker;
        let conn_tenant_suffix = ctx.conn_tenant_suffix;
        let has_direct_waiter = ctx.has_direct_waiter;
        enum PopAction {
            SendConn(HandoffWaiter),
            YieldHead {
                waiter: HandoffWaiter,
                fairness: bool,
            },
            YieldDirect,
            Park,
        }

        loop {
            let action = {
                let mut st = queue.state.lock();
                st.purge_closed_front(&queue.waiter_count, &self.total_waiting);
                if st.waiters.is_empty() {
                    st.direct_waiter_skips = 0;
                    if has_direct_waiter {
                        PopAction::YieldDirect
                    } else {
                        PopAction::Park
                    }
                } else if has_direct_waiter && st.direct_waiter_skips >= max_skips {
                    st.direct_waiter_skips = 0;
                    PopAction::YieldDirect
                } else {
                    let head_is_compatible = st.waiters[0].key == key;
                    if head_is_compatible {
                        let idx = st
                            .find_compatible_index(
                                key,
                                Some(&owner_state),
                                Some(conn.settings.guc_digest),
                            )
                            .unwrap_or(0);
                        let waiter = st.waiters.remove(idx).expect("valid waiter index");
                        queue.waiter_count.fetch_sub(1, Ordering::SeqCst);
                        self.total_waiting.fetch_sub(1, Ordering::SeqCst);
                        if has_direct_waiter {
                            st.direct_waiter_skips += 1;
                        } else {
                            st.direct_waiter_skips = 0;
                        }
                        st.note_key_release(key);
                        PopAction::SendConn(waiter)
                    } else {
                        let compat_idx = st.find_compatible_index(
                            key,
                            Some(&owner_state),
                            Some(conn.settings.guc_digest),
                        );
                        let limit = st.effective_skip_limit(&st.waiters[0], max_skips, zero_skips);
                        match compat_idx {
                            Some(idx) if st.waiters[0].skips < limit => {
                                st.waiters[0].skips += 1;
                                let waiter = st.waiters.remove(idx).expect("valid waiter index");
                                queue.waiter_count.fetch_sub(1, Ordering::SeqCst);
                                self.total_waiting.fetch_sub(1, Ordering::SeqCst);
                                if has_direct_waiter {
                                    st.direct_waiter_skips += 1;
                                } else {
                                    st.direct_waiter_skips = 0;
                                }
                                st.note_key_release(key);
                                PopAction::SendConn(waiter)
                            }
                            _ => {
                                let fairness = compat_idx.is_some();
                                let waiter = st.waiters.pop_front().expect("non-empty waiters");
                                queue.waiter_count.fetch_sub(1, Ordering::SeqCst);
                                self.total_waiting.fetch_sub(1, Ordering::SeqCst);
                                st.note_key_release(key);
                                PopAction::YieldHead { waiter, fairness }
                            }
                        }
                    }
                }
            };

            match action {
                PopAction::Park => {
                    return DeliveryResult::NotConsumed(Box::new(conn), Box::new(owner_state))
                }
                PopAction::YieldDirect => {
                    drop(conn);
                    return DeliveryResult::YieldedSlot;
                }
                PopAction::SendConn(waiter) => {
                    match waiter.tx.send(HandoffOutcome::Conn {
                        conn: Box::new(conn),
                        owner_state: Box::new(owner_state),
                        source_worker,
                    }) {
                        Ok(()) => {
                            self.direct_handoffs.fetch_add(1, Ordering::Relaxed);
                            return DeliveryResult::HandedOff;
                        }
                        Err(HandoffOutcome::Conn {
                            conn: returned_conn,
                            owner_state: returned_owner,
                            ..
                        }) => {
                            conn = *returned_conn;
                            owner_state = *returned_owner;
                        }
                        Err(_) => unreachable!("sent Conn"),
                    }
                }
                PopAction::YieldHead { waiter, fairness } => {
                    // Close the incompatible socket first, keeping its slot permits
                    // to hand directly to the waiting session.
                    let PooledBackendConn {
                        stream,
                        mut slot,
                        mut tenant_slot,
                        ..
                    } = conn;
                    drop(stream);

                    let same_tenant = conn_tenant_suffix.is_some()
                        && waiter.tenant_suffix.as_deref() == conn_tenant_suffix;
                    let give_tenant = if same_tenant {
                        tenant_slot.take()
                    } else {
                        None
                    };
                    match waiter.tx.send(HandoffOutcome::YieldedSlot {
                        node_slot: slot.take(),
                        tenant_slot: give_tenant,
                    }) {
                        Ok(()) => {
                            self.slot_yields.fetch_add(1, Ordering::Relaxed);
                            if fairness {
                                self.fairness_yields.fetch_add(1, Ordering::Relaxed);
                            }
                            return DeliveryResult::YieldedSlot;
                        }
                        Err(HandoffOutcome::YieldedSlot {
                            node_slot: ns,
                            tenant_slot: ts,
                        }) => {
                            slot = ns;
                            if ts.is_some() {
                                tenant_slot = ts;
                            }
                            // The chosen waiter cancelled right as we sent the
                            // slot: pass the freed slot to the next waiter (or
                            // drop it to release the permit to NodeSlots).
                            let _ = self.deliver_yielded_slot_on_queue(
                                queue,
                                conn_tenant_suffix,
                                slot,
                                tenant_slot,
                            );
                            return DeliveryResult::YieldedSlot;
                        }
                        Err(_) => unreachable!("sent YieldedSlot"),
                    }
                }
            }
        }
    }

    fn deliver_yielded_slot_on_queue(
        &self,
        queue: &Arc<NodeHandoffQueue>,
        conn_tenant_suffix: Option<&str>,
        mut node_slot: crate::node_slots::Slot,
        mut tenant_slot: crate::node_slots::Slot,
    ) -> bool {
        loop {
            let popped = {
                let mut st = queue.state.lock();
                st.purge_closed_front(&queue.waiter_count, &self.total_waiting);
                let w = st.waiters.pop_front();
                if w.is_some() {
                    queue.waiter_count.fetch_sub(1, Ordering::SeqCst);
                    self.total_waiting.fetch_sub(1, Ordering::SeqCst);
                }
                w
            };
            let Some(waiter) = popped else {
                return false;
            };
            let same_tenant = conn_tenant_suffix.is_some()
                && waiter.tenant_suffix.as_deref() == conn_tenant_suffix;
            let give_tenant = if same_tenant {
                tenant_slot.take()
            } else {
                None
            };
            match waiter.tx.send(HandoffOutcome::YieldedSlot {
                node_slot: node_slot.take(),
                tenant_slot: give_tenant,
            }) {
                Ok(()) => {
                    self.slot_yields.fetch_add(1, Ordering::Relaxed);
                    return true;
                }
                Err(HandoffOutcome::YieldedSlot {
                    node_slot: ns,
                    tenant_slot: ts,
                }) => {
                    node_slot = ns;
                    if ts.is_some() {
                        tenant_slot = ts;
                    }
                }
                Err(_) => unreachable!("sent YieldedSlot"),
            }
        }
    }
}

/// RAII ticket for a session queued in [`HandoffCoordinator`].
///
/// If dropped before receiving an outcome (e.g., timeout, client disconnect, or
/// a competing `select!` branch won), its `Drop` removes the waiter from the
/// queue — and if a releasing task already popped and delivered a connection or
/// slot concurrently, `Drop` recovers it via `rx.close()` + `rx.try_recv()` and
/// forwards it to the next waiter (or drops it cleanly releasing its permit) so
/// neither connections nor semaphore permits can ever leak.
pub(crate) struct HandoffTicket {
    coordinator: Arc<HandoffCoordinator>,
    queue: Arc<NodeHandoffQueue>,
    node: String,
    key: String,
    waiter_id: u64,
    rx: Option<oneshot::Receiver<HandoffOutcome>>,
    completed: bool,
}

impl HandoffTicket {
    /// Await the handoff outcome. Marks the ticket completed once a value is
    /// received so `Drop` performs no redundant cleanup.
    pub(crate) async fn recv(&mut self) -> Option<HandoffOutcome> {
        let rx = self.rx.as_mut()?;
        match rx.await {
            Ok(outcome) => {
                self.completed = true;
                Some(outcome)
            }
            Err(_) => {
                self.completed = true;
                None
            }
        }
    }

    /// Explicitly cancel this ticket and recover any concurrently delivered
    /// connection back to the next waiter or idle pool.
    pub(crate) fn cancel_into_pool(
        mut self,
        pool: &super::BackendIdlePool,
        max_idle: usize,
        tenant_suffix: Option<&str>,
    ) {
        if self.completed {
            return;
        }
        self.completed = true;
        if let Some(outcome) = self.unregister_and_take_raced() {
            match outcome {
                HandoffOutcome::Conn {
                    conn,
                    owner_state,
                    source_worker,
                } => {
                    let ctx = DeliveryContext {
                        node: &self.node,
                        key: &self.key,
                        source_worker,
                        conn_tenant_suffix: tenant_suffix,
                        has_direct_waiter: false,
                    };
                    let _ = pool.deliver_or_park(&ctx, *conn, *owner_state, max_idle);
                }
                HandoffOutcome::YieldedSlot {
                    node_slot,
                    tenant_slot,
                } => {
                    let _ = self.coordinator.deliver_yielded_slot_on_queue(
                        &self.queue,
                        tenant_suffix,
                        node_slot,
                        tenant_slot,
                    );
                }
            }
        }
    }

    fn unregister_and_take_raced(&mut self) -> Option<HandoffOutcome> {
        let removed_from_queue = {
            let mut st = self.queue.state.lock();
            if let Some(pos) = st.waiters.iter().position(|w| w.id == self.waiter_id) {
                st.waiters.remove(pos);
                self.queue.waiter_count.fetch_sub(1, Ordering::SeqCst);
                self.coordinator
                    .total_waiting
                    .fetch_sub(1, Ordering::SeqCst);
                true
            } else {
                false
            }
        };
        if removed_from_queue {
            self.coordinator
                .cancelled_waits
                .fetch_add(1, Ordering::Relaxed);
            return None;
        }
        // Already popped by a releasing session: close `rx` and drain any
        // value that raced into the channel before close took effect.
        let mut rx = self.rx.take()?;
        rx.close();
        rx.try_recv().ok()
    }
}

impl Drop for HandoffTicket {
    fn drop(&mut self) {
        if self.completed {
            return;
        }
        self.completed = true;
        if let Some(outcome) = self.unregister_and_take_raced() {
            match outcome {
                HandoffOutcome::Conn {
                    conn,
                    owner_state,
                    source_worker,
                } => {
                    // Forward to the next live waiter; if none exists, `conn`
                    // drops cleanly here and releases its semaphore permit(s).
                    let ctx = DeliveryContext {
                        node: &self.node,
                        key: &self.key,
                        source_worker,
                        conn_tenant_suffix: None,
                        has_direct_waiter: false,
                    };
                    let _ = self.coordinator.try_deliver_conn(&ctx, *conn, *owner_state);
                }
                HandoffOutcome::YieldedSlot {
                    node_slot,
                    tenant_slot,
                } => {
                    let _ = self.coordinator.deliver_yielded_slot_on_queue(
                        &self.queue,
                        None,
                        node_slot,
                        tenant_slot,
                    );
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;
    use tokio::net::{TcpListener, TcpStream};
    use tokio::sync::Semaphore;
    use uuid::Uuid;

    async fn live_pair(listener: &TcpListener) -> (TcpStream, TcpStream) {
        let addr = listener.local_addr().unwrap();
        let (client, accepted) = tokio::join!(TcpStream::connect(addr), listener.accept());
        (client.unwrap(), accepted.unwrap().0)
    }

    fn plain_local_addr(stream: &crate::backend::Stream) -> std::net::SocketAddr {
        match stream {
            crate::backend::Stream::Plain(s) => s.local_addr().unwrap(),
            crate::backend::Stream::Tls(_) => panic!("expected plain stream in test"),
        }
    }

    fn conn_with_permit(stream: TcpStream, sem: &Arc<Semaphore>) -> PooledBackendConn {
        let mut conn = PooledBackendConn::fresh(stream);
        conn.slot = Some(sem.clone().try_acquire_owned().unwrap());
        conn
    }

    #[tokio::test]
    async fn direct_handoff_serves_same_identity_fifo_without_releasing_slot() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let sem = Arc::new(Semaphore::new(1));
        let coord = Arc::new(HandoffCoordinator::new());

        let mut t1 = coord.register("db:5432", "k_alice".into(), None, None, None);
        let t2 = coord.register("db:5432", "k_alice".into(), None, None, None);
        assert_eq!(coord.stats().waiting, 2);

        let (c1, _s1) = live_pair(&listener).await;
        let expected_local = c1.local_addr().unwrap();
        let conn = conn_with_permit(c1, &sem);
        assert_eq!(sem.available_permits(), 0);

        let ctx = DeliveryContext {
            node: "db:5432",
            key: "k_alice",
            source_worker: None,
            conn_tenant_suffix: None,
            has_direct_waiter: false,
        };
        assert!(matches!(
            coord.try_deliver_conn(&ctx, conn, ConnectionOwnerState::new()),
            DeliveryResult::HandedOff
        ));
        // Permit stays held inside the handed-off connection (never released to redial).
        assert_eq!(sem.available_permits(), 0);
        assert_eq!(coord.stats().direct_handoffs, 1);
        assert_eq!(coord.stats().waiting, 1);

        let got = t1.recv().await.expect("t1 should receive FIFO first");
        match got {
            HandoffOutcome::Conn { conn, .. } => {
                assert_eq!(plain_local_addr(&conn.stream), expected_local);
                assert!(conn.slot.is_some());
                drop(conn);
            }
            HandoffOutcome::YieldedSlot { .. } => panic!("expected live Conn handoff"),
        }
        assert_eq!(sem.available_permits(), 1);
        drop(t2);
        assert_eq!(coord.stats().waiting, 0);
    }

    #[tokio::test]
    async fn cross_identity_fairness_yields_slot_after_skip_bound_and_never_leaks_identity() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let sem = Arc::new(Semaphore::new(4));
        let coord = Arc::new(HandoffCoordinator::new());
        coord.set_max_skips(4);
        coord.set_zero_progress_skips(2);

        // Bob is at head with 0 progress; three Alice waiters follow.
        let mut bob = coord.register("db:5432", "k_bob".into(), None, None, None);
        let mut a1 = coord.register("db:5432", "k_alice".into(), None, None, None);
        let mut a2 = coord.register("db:5432", "k_alice".into(), None, None, None);
        let mut a3 = coord.register("db:5432", "k_alice".into(), None, None, None);

        let ctx = DeliveryContext {
            node: "db:5432",
            key: "k_alice",
            source_worker: None,
            conn_tenant_suffix: None,
            has_direct_waiter: false,
        };

        // First two Alice releases bypass Bob (zero_progress_skips == 2) and hand off to a1, a2.
        for waiter in [&mut a1, &mut a2] {
            let (c, _s) = live_pair(&listener).await;
            let conn = conn_with_permit(c, &sem);
            assert!(matches!(
                coord.try_deliver_conn(&ctx, conn, ConnectionOwnerState::new()),
                DeliveryResult::HandedOff
            ));
            assert!(matches!(
                waiter.recv().await,
                Some(HandoffOutcome::Conn { .. })
            ));
        }

        // Third Alice release hits Bob's anti-starvation bound -> yields slot directly to Bob!
        assert_eq!(
            coord.plan_release("db:5432", "k_alice", false),
            ReleasePlan::YieldSlotToWaiter
        );
        let (c3, _s3) = live_pair(&listener).await;
        let conn3 = conn_with_permit(c3, &sem);
        assert!(matches!(
            coord.try_deliver_conn(&ctx, conn3, ConnectionOwnerState::new()),
            DeliveryResult::YieldedSlot
        ));
        match bob.recv().await {
            Some(HandoffOutcome::YieldedSlot { node_slot, .. }) => {
                assert!(node_slot.is_some(), "Bob received the transferred permit");
            }
            other => panic!(
                "Bob must receive YieldedSlot (never Alice's live socket): {:?}",
                other.is_some()
            ),
        }
        let stats = coord.stats();
        assert_eq!(stats.direct_handoffs, 2);
        assert_eq!(stats.slot_yields, 1);
        assert_eq!(stats.fairness_yields, 1);

        // Next Alice release serves a3 directly.
        let (c4, _s4) = live_pair(&listener).await;
        let conn4 = conn_with_permit(c4, &sem);
        assert!(matches!(
            coord.try_deliver_conn(&ctx, conn4, ConnectionOwnerState::new()),
            DeliveryResult::HandedOff
        ));
        assert!(matches!(a3.recv().await, Some(HandoffOutcome::Conn { .. })));
    }

    #[tokio::test]
    async fn dropped_ticket_recovers_raced_connection_to_next_waiter() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let sem = Arc::new(Semaphore::new(1));
        let coord = Arc::new(HandoffCoordinator::new());

        let t1 = coord.register("db:5432", "k_alice".into(), None, None, None);
        let mut t2 = coord.register("db:5432", "k_alice".into(), None, None, None);

        let (c, _s) = live_pair(&listener).await;
        let expected_local = c.local_addr().unwrap();
        let conn = conn_with_permit(c, &sem);
        let ctx = DeliveryContext {
            node: "db:5432",
            key: "k_alice",
            source_worker: None,
            conn_tenant_suffix: None,
            has_direct_waiter: false,
        };
        // Deliver to t1 while t1 has not called recv() yet.
        assert!(matches!(
            coord.try_deliver_conn(&ctx, conn, ConnectionOwnerState::new()),
            DeliveryResult::HandedOff
        ));
        // Now drop t1 without receiving -> its Drop must forward the connection to t2!
        drop(t1);

        match t2.recv().await {
            Some(HandoffOutcome::Conn { conn, .. }) => {
                assert_eq!(plain_local_addr(&conn.stream), expected_local);
                assert!(conn.slot.is_some());
            }
            _ => panic!("expected raced connection to be forwarded to t2"),
        }
    }

    #[tokio::test]
    async fn direct_handoff_prefers_matching_owner_for_row14() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let coord = Arc::new(HandoffCoordinator::new());
        let vars = HashMap::new();
        let owner_a = PoolOwnerKey::from_startup_vars(
            "alice",
            "db",
            None,
            None,
            &vars,
            Some(Uuid::from_u128(1)),
        );
        let owner_b = PoolOwnerKey::from_startup_vars(
            "alice",
            "db",
            None,
            None,
            &vars,
            Some(Uuid::from_u128(2)),
        );

        let mut wait_b = coord.register(
            "db:5432",
            "k_alice".into(),
            None,
            None,
            Some(owner_b.clone()),
        );
        let mut wait_a = coord.register(
            "db:5432",
            "k_alice".into(),
            None,
            None,
            Some(owner_a.clone()),
        );

        let (c, _s) = live_pair(&listener).await;
        let mut dirty_a = ConnectionOwnerState::with_owner(owner_a.clone());
        dirty_a.mark_dirty();
        let ctx = DeliveryContext {
            node: "db:5432",
            key: "k_alice",
            source_worker: None,
            conn_tenant_suffix: None,
            has_direct_waiter: false,
        };
        assert!(matches!(
            coord.try_deliver_conn(&ctx, PooledBackendConn::fresh(c), dirty_a),
            DeliveryResult::HandedOff
        ));

        // Same-owner waiter `wait_a` gets the connection with zero reset needed.
        match wait_a.recv().await {
            Some(HandoffOutcome::Conn { owner_state, .. }) => {
                assert!(!owner_state.owner_changed(&owner_a));
                assert!(!owner_state.needs_reset_for(&owner_a));
            }
            _ => panic!("expected wait_a to receive same-owner connection"),
        }
        drop(wait_b.recv());
    }

    #[test]
    fn has_tenant_waiter_on_other_node_is_exact() {
        let coord = Arc::new(HandoffCoordinator::new());
        assert!(!coord.has_tenant_waiter_on_other_node("n1:5432", "\0t=acme"));

        // Same-node waiter for acme must NOT count as an other-node waiter.
        let t_same = coord.register("n1:5432", "k1".into(), Some("\0t=acme".into()), None, None);
        assert!(!coord.has_tenant_waiter_on_other_node("n1:5432", "\0t=acme"));
        assert!(coord.has_tenant_waiter_on_other_node("n2:5432", "\0t=acme"));
        assert!(!coord.has_tenant_waiter_on_other_node("n2:5432", "\0t=globex"));

        // Another-node waiter for a different tenant must NOT match acme.
        let t_other = coord.register(
            "n2:5432",
            "k2".into(),
            Some("\0t=globex".into()),
            None,
            None,
        );
        assert!(!coord.has_tenant_waiter_on_other_node("n1:5432", "\0t=acme"));
        assert!(coord.has_tenant_waiter_on_other_node("n1:5432", "\0t=globex"));

        // Another-node waiter for acme matches until dropped/cancelled.
        let t_acme_n2 = coord.register("n2:5432", "k3".into(), Some("\0t=acme".into()), None, None);
        assert!(coord.has_tenant_waiter_on_other_node("n1:5432", "\0t=acme"));

        drop(t_acme_n2);
        assert!(!coord.has_tenant_waiter_on_other_node("n1:5432", "\0t=acme"));
        drop(t_other);
        assert!(!coord.has_tenant_waiter_on_other_node("n1:5432", "\0t=globex"));
        drop(t_same);
        assert!(!coord.has_tenant_waiter_on_other_node("n2:5432", "\0t=acme"));
    }
}
