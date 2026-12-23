//! Per-worker cache-padded idle connection shards for `thread_per_core` mode.
//!
//! Each worker thread predominantly accesses only its own `WorkerShard`
//! (`worker_id % MAX_WORKER_SHARDS`), keeping fast-path checkouts and check-ins
//! uncontended with zero per-lookup heap allocations while still allowing
//! `evict_one_idle_for_node` / `evict_idle_for_node` / `evict_one_idle_for_tenant`
//! to reclaim idle slots across workers when `NodeSlots` or tenant caps fill.

use std::collections::HashMap;
use std::time::{Duration, Instant};

use parking_lot::Mutex;

use super::backend_pool::PooledBackendConn;

pub(crate) const MAX_WORKER_SHARDS: usize = 64;

pub(crate) struct LocalParked {
    pub(crate) owner_worker: usize,
    pub(crate) conn: PooledBackendConn,
    pub(crate) parked_at: Instant,
}

#[repr(align(64))]
struct WorkerShard {
    map: Mutex<HashMap<String, Vec<LocalParked>>>,
}

impl WorkerShard {
    fn new() -> Self {
        Self {
            map: Mutex::new(HashMap::new()),
        }
    }
}

pub(crate) struct WorkerShards {
    shards: Box<[WorkerShard]>,
}

impl WorkerShards {
    pub(crate) fn new() -> Self {
        let mut shards = Vec::with_capacity(MAX_WORKER_SHARDS);
        for _ in 0..MAX_WORKER_SHARDS {
            shards.push(WorkerShard::new());
        }
        Self {
            shards: shards.into_boxed_slice(),
        }
    }

    #[inline]
    fn shard(&self, worker_id: usize) -> &WorkerShard {
        &self.shards[worker_id % MAX_WORKER_SHARDS]
    }

    /// Push `conn` into `worker_id`'s shard under `key` up to `local_cap`
    /// entries. Returns `false` if already at capacity, dropping `conn` outside
    /// the shard mutex.
    pub(crate) fn push_for_worker(
        &self,
        worker_id: usize,
        key: &str,
        conn: PooledBackendConn,
        local_cap: usize,
    ) -> bool {
        let cap = local_cap.max(1);
        let rejected = {
            let mut map = self.shard(worker_id).map.lock();
            if let Some(stack) = map.get_mut(key) {
                if stack.len() >= cap {
                    Some(conn)
                } else {
                    stack.push(LocalParked {
                        owner_worker: worker_id,
                        conn,
                        parked_at: Instant::now(),
                    });
                    None
                }
            } else {
                let mut stack = Vec::with_capacity(cap.min(16));
                stack.push(LocalParked {
                    owner_worker: worker_id,
                    conn,
                    parked_at: Instant::now(),
                });
                map.insert(key.to_string(), stack);
                None
            }
        };
        if let Some(dropped) = rejected {
            drop(dropped);
            return false;
        }
        true
    }

    /// Pop an eligible parked connection owned by `worker_id`.
    /// Calls `on_evict(expired, stale)` for each discarded entry outside the
    /// shard mutex.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn pop_for_worker<FProbe, FEvict>(
        &self,
        worker_id: usize,
        key: &str,
        wanted_guc_digest: Option<[u8; 32]>,
        plain_only: bool,
        max_lifetime: Option<Duration>,
        probe: bool,
        mut probe_alive: FProbe,
        mut on_evict: FEvict,
    ) -> Option<PooledBackendConn>
    where
        FProbe: FnMut(&mut crate::backend::Stream) -> bool,
        FEvict: FnMut(bool, bool),
    {
        let mut selected: Option<PooledBackendConn> = None;
        let mut discarded: Vec<(LocalParked, bool, bool)> = Vec::new();

        {
            let mut map = self.shard(worker_id).map.lock();
            if let Some(stack) = map.get_mut(key) {
                let passes: [Option<[u8; 32]>; 2] = [wanted_guc_digest, None];
                let pass_count = if wanted_guc_digest.is_some() { 2 } else { 1 };

                'passes: for wanted in &passes[..pass_count] {
                    let mut idx = stack.len();
                    while idx > 0 {
                        idx -= 1;
                        let candidate = &stack[idx];
                        if candidate.owner_worker != worker_id {
                            continue;
                        }
                        if let Some(w) = wanted {
                            if candidate.conn.settings.guc_digest != *w {
                                continue;
                            }
                        }
                        if plain_only && candidate.conn.stream.is_tls() {
                            continue;
                        }

                        let mut entry = stack.remove(idx);
                        if entry.conn.expired(max_lifetime) {
                            discarded.push((entry, true, false));
                            continue;
                        }
                        if !probe || probe_alive(&mut entry.conn.stream) {
                            selected = Some(entry.conn);
                            break 'passes;
                        }
                        discarded.push((entry, false, true));
                    }
                }
            }
        }

        for (entry, expired, stale) in discarded {
            drop(entry);
            on_evict(expired, stale);
        }
        selected
    }

    /// Reap idle/lifetime-expired entries belonging to `worker_id`'s shard,
    /// dropping closed connections outside the mutex.
    pub(crate) fn reap_for_worker(
        &self,
        worker_id: usize,
        idle_ttl: Option<Duration>,
        max_lifetime: Option<Duration>,
        keep_newest: usize,
    ) -> (usize, usize) {
        if idle_ttl.is_none() && max_lifetime.is_none() {
            return (0, 0);
        }
        let mut idle_closed = 0usize;
        let mut expired = 0usize;
        let mut discarded = Vec::new();

        {
            let mut map = self.shard(worker_id).map.lock();
            for stack in map.values_mut() {
                let floor_from = stack.len().saturating_sub(keep_newest);
                let old_stack = std::mem::take(stack);
                for (idx, p) in old_stack.into_iter().enumerate() {
                    if p.owner_worker != worker_id {
                        stack.push(p);
                        continue;
                    }
                    let kept_by_floor = idx >= floor_from;
                    if p.conn.expired(max_lifetime) {
                        expired += 1;
                        discarded.push(p);
                        continue;
                    }
                    let idle_expired = idle_ttl.is_some_and(|ttl| p.parked_at.elapsed() >= ttl);
                    if !idle_expired || kept_by_floor {
                        stack.push(p);
                    } else {
                        idle_closed += 1;
                        discarded.push(p);
                    }
                }
            }
        }

        drop(discarded);
        (idle_closed, expired)
    }

    /// Drain every idle connection held in `worker_id`'s shard on worker exit.
    pub(crate) fn drain_for_worker(&self, worker_id: usize) -> usize {
        let removed_stacks: Vec<Vec<LocalParked>> = {
            let mut map = self.shard(worker_id).map.lock();
            let mut drained = Vec::new();
            for stack in map.values_mut() {
                if stack.iter().any(|p| p.owner_worker == worker_id) {
                    let old_stack = std::mem::take(stack);
                    let mut remove_vec = Vec::new();
                    for p in old_stack {
                        if p.owner_worker == worker_id {
                            remove_vec.push(p);
                        } else {
                            stack.push(p);
                        }
                    }
                    if !remove_vec.is_empty() {
                        drained.push(remove_vec);
                    }
                }
            }
            map.retain(|_, v| !v.is_empty());
            drained
        };
        let closed: usize = removed_stacks.iter().map(Vec::len).sum();
        drop(removed_stacks);
        closed
    }

    /// Evict the oldest parked connection whose pool key matches `matches`,
    /// starting at `start_worker % MAX_WORKER_SHARDS` and probing every shard.
    pub(crate) fn evict_one_where(
        &self,
        start_worker: usize,
        matches: impl Fn(&str) -> bool,
    ) -> bool {
        let start = start_worker % MAX_WORKER_SHARDS;
        for offset in 0..MAX_WORKER_SHARDS {
            let shard_idx = (start + offset) % MAX_WORKER_SHARDS;
            let evicted = {
                let mut map = self.shards[shard_idx].map.lock();
                let mut found = None;
                for (key, stack) in map.iter_mut() {
                    if matches(key) && !stack.is_empty() {
                        found = Some(stack.remove(0));
                        break;
                    }
                }
                found
            };
            if let Some(entry) = evicted {
                // Drop outside the lock so NodeSlot permit release never
                // contends on the shard mutex.
                drop(entry);
                return true;
            }
        }
        false
    }

    /// Evict every parked connection across all shards whose pool key matches `matches`.
    pub(crate) fn evict_all_where(&self, matches: impl Fn(&str) -> bool) -> usize {
        let mut evicted = Vec::new();
        for shard in self.shards.iter() {
            let mut map = shard.map.lock();
            for (key, stack) in map.iter_mut() {
                if matches(key) && !stack.is_empty() {
                    evicted.push(std::mem::take(stack));
                }
            }
        }
        let closed: usize = evicted.iter().map(Vec::len).sum();
        drop(evicted);
        closed
    }

    pub(crate) fn count_for_key(&self, key: &str) -> usize {
        self.shards
            .iter()
            .map(|shard| shard.map.lock().get(key).map_or(0, Vec::len))
            .sum()
    }

    pub(crate) fn count_where(&self, matches: impl Fn(&str) -> bool) -> usize {
        self.shards
            .iter()
            .map(|shard| {
                shard
                    .map
                    .lock()
                    .iter()
                    .filter(|(k, _)| matches(k))
                    .map(|(_, v)| v.len())
                    .sum::<usize>()
            })
            .sum()
    }
}
