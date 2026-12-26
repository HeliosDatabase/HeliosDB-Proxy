//! Per-worker idle connection shards for `[runtime] mode = "thread_per_core"`.
//!
//! Every worker parks the connections it releases in a shard of its own and
//! leases from it first, so the steady state takes only that shard's lock,
//! which no other core wants. The limits of the pool stay those of the pool as
//! a whole, not of a worker:
//!
//! - an identity's parked connections are counted once, over every shard,
//!   against its idle cap (`[pool_mode] max_pool_size`, a tenant's
//!   `pool_max_idle`);
//! - a worker whose shard holds no connection of the identity takes one that
//!   another worker parked, before the caller opens a new one: a connection
//!   the proxy cannot open again (pass-through authentication) is never out
//!   of reach because of the worker the client was dispatched to;
//! - with `[pool_mode] multiplex_session_settings` a connection that already
//!   has the session's settings is leased first, whichever worker parked it;
//! - the idle reaper and the evictions reach every shard.

use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use parking_lot::Mutex;

use super::backend_pool::PooledBackendConn;
use super::owner::{ConnectionOwnerState, PoolOwnerKey};

/// One connection parked in a shard.
pub(crate) struct LocalParked {
    pub(crate) conn: PooledBackendConn,
    pub(crate) owner_state: ConnectionOwnerState,
    /// The worker that parked it, whose runtime its socket is registered
    /// with; `None` when no worker did (the idle reaper opens connections
    /// ahead of use on the main runtime).
    pub(crate) home: Option<usize>,
    parked_at: Instant,
}

/// The connections of one identity in one shard, newest last.
struct Stack {
    parked: Vec<LocalParked>,
    /// The identity's connections in all shards together.
    total: Arc<AtomicUsize>,
}

impl Stack {
    /// Take one of the connections `usable` accepts. The worker's own shard
    /// gives its newest (`newest_first`); another worker's gives its oldest,
    /// the one that worker would lease last itself.
    fn take(
        &mut self,
        usable: impl Fn(&LocalParked) -> bool,
        newest_first: bool,
    ) -> Option<LocalParked> {
        let index = if newest_first {
            self.parked.iter().rposition(usable)
        } else {
            self.parked.iter().position(usable)
        }?;
        self.total.fetch_sub(1, Ordering::Relaxed);
        Some(self.parked.remove(index))
    }

    fn take_all(&mut self) -> Vec<LocalParked> {
        self.total.fetch_sub(self.parked.len(), Ordering::Relaxed);
        std::mem::take(&mut self.parked)
    }
}

/// How often [`WorkerShards::take`] looks through the shards. One look can
/// miss although a connection was free all the time: one is parked in a shard
/// it has already seen, then another is taken from a shard it has yet to see.
const LOOKS: usize = 3;

/// On a cache line of its own, so that workers do not share one.
#[repr(align(64))]
#[derive(Default)]
struct WorkerShard {
    /// Identity key -> its connections here.
    stacks: Mutex<HashMap<String, Stack>>,
}

pub(crate) struct WorkerShards {
    /// One per worker.
    shards: Box<[WorkerShard]>,
    /// The per-identity counts every shard's [`Stack::total`] points to.
    totals: Mutex<HashMap<String, Arc<AtomicUsize>>>,
    /// Where the next connection no worker parked goes.
    next: AtomicUsize,
}

impl WorkerShards {
    pub(crate) fn new(workers: usize) -> Self {
        Self {
            shards: (0..workers.max(1))
                .map(|_| WorkerShard::default())
                .collect(),
            totals: Mutex::new(HashMap::new()),
            next: AtomicUsize::new(0),
        }
    }

    /// The identity's count over all shards.
    fn total(&self, key: &str) -> Arc<AtomicUsize> {
        let mut totals = self.totals.lock();
        match totals.get(key) {
            Some(total) => Arc::clone(total),
            None => Arc::clone(totals.entry(key.to_string()).or_default()),
        }
    }

    /// Park `conn` in `worker`'s shard, or in the shards by turns when no
    /// worker parks it. `false` when `max_idle` (at least 1) connections of
    /// `key` are parked already, in whichever shard: `conn` is closed.
    pub(crate) fn park(
        &self,
        worker: Option<usize>,
        key: &str,
        conn: PooledBackendConn,
        owner_state: ConnectionOwnerState,
        max_idle: usize,
    ) -> bool {
        let shard = worker.unwrap_or_else(|| self.next.fetch_add(1, Ordering::Relaxed));
        let refused = {
            let mut stacks = self.shards[shard % self.shards.len()].stacks.lock();
            // Looked up twice only for an identity this shard does not know,
            // so that the usual case does not build an owned key.
            if !stacks.contains_key(key) {
                let total = self.total(key);
                let parked = Vec::new();
                stacks.insert(key.to_string(), Stack { parked, total });
            }
            match stacks.get_mut(key) {
                // The place is reserved before it is taken: other workers
                // park connections of the identity at the same time.
                Some(stack) if stack.total.fetch_add(1, Ordering::Relaxed) < max_idle.max(1) => {
                    stack.parked.push(LocalParked {
                        conn,
                        owner_state,
                        home: worker,
                        parked_at: Instant::now(),
                    });
                    None
                }
                Some(stack) => {
                    stack.total.fetch_sub(1, Ordering::Relaxed);
                    Some(conn)
                }
                None => Some(conn),
            }
        };
        // A refused connection is closed here, after the lock is released.
        refused.is_none()
    }

    /// Take a parked connection of `key`: `worker`'s own first, then any
    /// other worker's. The caller checks that it is alive, outside the
    /// shard's lock. With `wanted_owner` (Row 14) a same-owner connection is
    /// preferred first; with `wanted` GUC digest every shard is asked for a
    /// connection that has it before any other is taken: moving a socket costs
    /// far less than the round trips that change its settings.
    pub(crate) fn take(
        &self,
        worker: Option<usize>,
        key: &str,
        wanted: Option<[u8; 32]>,
        wanted_owner: Option<&PoolOwnerKey>,
        plain_only: bool,
    ) -> Option<LocalParked> {
        let own = worker.unwrap_or(0) % self.shards.len();
        let usable = |p: &LocalParked| !(plain_only && p.conn.stream.is_tls());
        (0..LOOKS).find_map(|_| {
            let owner_hit = wanted_owner.and_then(|owner| {
                self.look(own, key, |p| {
                    usable(p) && !p.owner_state.owner_changed(owner)
                })
            });
            owner_hit
                .or_else(|| {
                    wanted.and_then(|digest| {
                        let has_it = |p: &LocalParked| p.conn.settings.guc_digest == digest;
                        self.look(own, key, |p| usable(p) && has_it(p))
                    })
                })
                .or_else(|| self.look(own, key, usable))
        })
    }

    /// Take a connection of `key` that `usable` accepts out of shard `own`,
    /// else out of the first other shard that has one.
    fn look(
        &self,
        own: usize,
        key: &str,
        usable: impl Fn(&LocalParked) -> bool,
    ) -> Option<LocalParked> {
        let count = self.shards.len();
        let parked = match self.shards[own].stacks.lock().get_mut(key) {
            Some(stack) => {
                if let Some(parked) = stack.take(&usable, true) {
                    return Some(parked);
                }
                stack.total.load(Ordering::Relaxed)
            }
            None => self.count_for_key(key),
        };
        if parked == 0 {
            return None;
        }
        (1..count).find_map(|offset| {
            let mut stacks = self.shards[(own + offset) % count].stacks.lock();
            stacks.get_mut(key)?.take(&usable, false)
        })
    }

    /// The idle reaper's pass over every shard, with the rules of
    /// [`super::BackendIdlePool::reap`]: `keep_newest` counts an identity's
    /// connections in all shards together, and `closable` is the budget the
    /// caller also spends on the connections parked outside the shards.
    /// Returns how many were closed for being idle and for their lifetime.
    pub(crate) fn reap(
        &self,
        idle_ttl: Option<Duration>,
        max_lifetime: Option<Duration>,
        keep_newest: usize,
        mut closable: Option<&mut HashMap<String, usize>>,
    ) -> (usize, usize) {
        let floors = self.floors(keep_newest);
        let idle = |p: &LocalParked| idle_ttl.is_some_and(|ttl| p.parked_at.elapsed() >= ttl);
        let (mut idle_closed, mut expired) = (0usize, 0usize);
        for shard in &self.shards {
            // Closed after the shard's lock is released.
            let mut closed = Vec::new();
            let mut stacks = shard.stacks.lock();
            for (key, stack) in stacks.iter_mut() {
                let due = |p: &LocalParked| p.conn.expired(max_lifetime) || idle(p);
                if !stack.parked.iter().any(due) {
                    continue;
                }
                let node = key.split('\0').next().unwrap_or_default();
                let floor = floors.get(key);
                for p in std::mem::take(&mut stack.parked) {
                    if p.conn.expired(max_lifetime) {
                        expired += 1;
                    } else {
                        let mut keep = !idle(&p) || floor.is_some_and(|from| p.parked_at >= *from);
                        if !keep {
                            // The node's floor: close only while it stays above it.
                            let budget = closable.as_deref_mut().and_then(|c| c.get_mut(node));
                            if let Some(budget) = budget {
                                keep = *budget == 0;
                                *budget = budget.saturating_sub(1);
                            }
                        }
                        if keep {
                            stack.parked.push(p);
                            continue;
                        }
                        idle_closed += 1;
                    }
                    stack.total.fetch_sub(1, Ordering::Relaxed);
                    closed.push(p);
                }
            }
            stacks.retain(|_, stack| !stack.parked.is_empty());
        }
        // Forget the identities with nothing parked. A count another thread is
        // about to park under is held by that thread as well.
        self.totals
            .lock()
            .retain(|_, total| Arc::strong_count(total) > 1);
        (idle_closed, expired)
    }

    /// When the oldest of the `keep_newest` most recently parked connections
    /// of each identity was parked: the idle reaper keeps those.
    fn floors(&self, keep_newest: usize) -> HashMap<String, Instant> {
        if keep_newest == 0 {
            return HashMap::new();
        }
        let mut parked: HashMap<String, Vec<Instant>> = HashMap::new();
        for shard in &self.shards {
            for (key, stack) in shard.stacks.lock().iter() {
                parked
                    .entry(key.clone())
                    .or_default()
                    .extend(stack.parked.iter().map(|p| p.parked_at));
            }
        }
        parked
            .into_iter()
            .filter_map(|(key, mut at)| {
                at.sort_unstable();
                let from = at.len().saturating_sub(keep_newest);
                at.get(from).map(|at| (key, *at))
            })
            .collect()
    }

    /// Close every connection in `worker`'s shard, as the worker exits.
    /// Returns how many.
    pub(crate) fn drain(&self, worker: usize) -> usize {
        let closed: Vec<LocalParked> = {
            let mut stacks = self.shards[worker % self.shards.len()].stacks.lock();
            stacks
                .drain()
                .flat_map(|(_, mut stack)| stack.take_all())
                .collect()
        };
        closed.len()
    }

    /// Close the longest-parked connection of the first identity `matches`
    /// accepts, looking at `start`'s shard first. `false` when none is parked.
    pub(crate) fn evict_one_where(&self, start: usize, matches: impl Fn(&str) -> bool) -> bool {
        let count = self.shards.len();
        // Closed, and its node slot released, after the shard's lock is.
        let evicted = (0..count).find_map(|offset| {
            let mut stacks = self.shards[(start + offset) % count].stacks.lock();
            stacks
                .iter_mut()
                .filter(|(key, _)| matches(key))
                .find_map(|(_, stack)| stack.take(|_| true, false))
        });
        evicted.is_some()
    }

    /// Close every connection of the identities `matches` accepts. Returns how
    /// many.
    pub(crate) fn evict_all_where(&self, matches: impl Fn(&str) -> bool) -> usize {
        let evicted: Vec<LocalParked> = self
            .shards
            .iter()
            .flat_map(|shard| {
                let mut stacks = shard.stacks.lock();
                stacks
                    .iter_mut()
                    .filter(|(key, _)| matches(key))
                    .flat_map(|(_, stack)| stack.take_all())
                    .collect::<Vec<_>>()
            })
            .collect();
        evicted.len()
    }

    /// Connections parked under `key`, in all shards.
    pub(crate) fn count_for_key(&self, key: &str) -> usize {
        self.totals
            .lock()
            .get(key)
            .map_or(0, |total| total.load(Ordering::Relaxed))
    }

    /// Connections parked under the identities `matches` accepts.
    pub(crate) fn count_where(&self, matches: impl Fn(&str) -> bool) -> usize {
        self.totals
            .lock()
            .iter()
            .filter(|(key, _)| matches(key))
            .map(|(_, total)| total.load(Ordering::Relaxed))
            .sum()
    }
}
