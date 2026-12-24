//! Shared-nothing thread-per-core worker topology, CPU affinity, and live
//! least-loaded worker dispatch accounting (`[runtime]`).

use std::cell::Cell;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;

use serde::Serialize;

/// Cache-line-padded load counters for one `thread_per_core` worker.
#[repr(align(64))]
pub struct WorkerLoadSlot {
    pub active: AtomicUsize,
    pub dispatched: AtomicU64,
}

impl WorkerLoadSlot {
    fn new() -> Self {
        Self {
            active: AtomicUsize::new(0),
            dispatched: AtomicU64::new(0),
        }
    }
}

/// Shared per-worker active and total dispatched connection counters used by
/// the least-loaded acceptor and `GET /api/runtime`.
pub struct WorkerLoadTracker {
    slots: Box<[WorkerLoadSlot]>,
    rr_cursor: AtomicUsize,
}

impl WorkerLoadTracker {
    /// Allocate load slots for `workers` threads (clamped to at least 1).
    pub fn new(workers: usize) -> Arc<Self> {
        let count = workers.max(1);
        let mut slots = Vec::with_capacity(count);
        for _ in 0..count {
            slots.push(WorkerLoadSlot::new());
        }
        Arc::new(Self {
            slots: slots.into_boxed_slice(),
            rr_cursor: AtomicUsize::new(0),
        })
    }

    /// Number of tracked workers.
    #[inline]
    pub fn worker_count(&self) -> usize {
        self.slots.len()
    }

    /// Choose the worker with the lowest active connection count (round-robin
    /// tie-breaking) and atomically reserve one active slot on it before the
    /// connection is sent across the worker channel.
    pub fn reserve_least_loaded(&self) -> usize {
        let n = self.slots.len();
        let start = self.rr_cursor.load(Ordering::Relaxed) % n;
        let mut best = start;
        let mut best_active = self.slots[start].active.load(Ordering::Relaxed);
        for offset in 1..n {
            let idx = (start + offset) % n;
            let active = self.slots[idx].active.load(Ordering::Relaxed);
            if active < best_active {
                best = idx;
                best_active = active;
            }
        }
        self.rr_cursor.store((best + 1) % n, Ordering::Relaxed);
        self.slots[best].active.fetch_add(1, Ordering::Relaxed);
        self.slots[best].dispatched.fetch_add(1, Ordering::Relaxed);
        best
    }

    /// Release one previously reserved active slot on `worker_id`.
    #[inline]
    pub fn release(&self, worker_id: usize) {
        if let Some(slot) = self.slots.get(worker_id) {
            slot.active.fetch_sub(1, Ordering::Relaxed);
        }
    }

    /// Snapshot `(active_connections, dispatched_connections)` per worker.
    pub fn snapshot(&self) -> (Vec<usize>, Vec<u64>) {
        let mut active = Vec::with_capacity(self.slots.len());
        let mut dispatched = Vec::with_capacity(self.slots.len());
        for slot in self.slots.iter() {
            active.push(slot.active.load(Ordering::Relaxed));
            dispatched.push(slot.dispatched.load(Ordering::Relaxed));
        }
        (active, dispatched)
    }
}

/// Live runtime execution status surfaced on `GET /api/runtime`.
#[derive(Debug, Clone, Serialize)]
pub struct RuntimeStatus {
    pub mode: &'static str,
    pub configured_driver: &'static str,
    pub active_driver: &'static str,
    pub dispatch_policy: &'static str,
    pub listen_address: String,
    pub workers: usize,
    pub pin_cores: bool,
    pub pinned_cores: Vec<usize>,
    pub worker_active_connections: Vec<usize>,
    pub worker_dispatched_connections: Vec<u64>,
}

/// Stored metadata + optional live tracker for `GET /api/runtime`.
#[derive(Clone)]
pub struct RuntimeInfoState {
    pub status: RuntimeStatus,
    pub load_tracker: Option<Arc<WorkerLoadTracker>>,
}

impl RuntimeInfoState {
    /// Materialize a fresh `RuntimeStatus` populated with current per-worker counts.
    pub fn snapshot(&self) -> RuntimeStatus {
        let mut out = self.status.clone();
        if let Some(tracker) = &self.load_tracker {
            let (active, dispatched) = tracker.snapshot();
            out.worker_active_connections = active;
            out.worker_dispatched_connections = dispatched;
        }
        out
    }
}

#[derive(Clone, Copy)]
struct WorkerCtx {
    worker_id: usize,
    num_workers: usize,
}

static TPC_WORKERS_ACTIVE: AtomicUsize = AtomicUsize::new(0);

thread_local! {
    static WORKER_CTX: Cell<Option<WorkerCtx>> = const { Cell::new(None) };
}

/// Global fast-path flag: `false` in default `work_stealing` mode so hot paths
/// skip TLS access and worker-shard lookups with a single relaxed load.
#[inline(always)]
pub fn tpc_active() -> bool {
    TPC_WORKERS_ACTIVE.load(Ordering::Relaxed) != 0
}

/// RAII guard restoring the thread-local worker context on exit.
pub struct WorkerContextGuard {
    prev: Option<WorkerCtx>,
}

impl Drop for WorkerContextGuard {
    fn drop(&mut self) {
        let prev = self.prev;
        WORKER_CTX.with(|cell| cell.set(prev));
        TPC_WORKERS_ACTIVE.fetch_sub(1, Ordering::Relaxed);
    }
}

/// Bind the current OS thread's worker context metadata until the returned guard
/// is dropped.
pub fn enter_worker_context(worker_id: usize, num_workers: usize) -> WorkerContextGuard {
    let next = WorkerCtx {
        worker_id,
        num_workers: num_workers.max(1),
    };
    let prev = WORKER_CTX.with(|cell| {
        let prev = cell.get();
        cell.set(Some(next));
        prev
    });
    TPC_WORKERS_ACTIVE.fetch_add(1, Ordering::Release);
    WorkerContextGuard { prev }
}

#[inline(never)]
fn worker_id_tls() -> Option<usize> {
    WORKER_CTX.with(|cell| cell.get().map(|c| c.worker_id))
}

#[inline(never)]
fn num_workers_tls() -> usize {
    WORKER_CTX.with(|cell| cell.get().map_or(1, |c| c.num_workers))
}

#[inline(never)]
fn is_tpc_worker_tls() -> bool {
    WORKER_CTX.with(|cell| cell.get().is_some())
}

/// Return the zero-based worker ID if running inside a `thread_per_core` worker.
#[inline]
pub fn worker_id() -> Option<usize> {
    if !tpc_active() {
        return None;
    }
    worker_id_tls()
}

/// Return the number of worker threads in the current TPC runtime (1 outside TPC).
#[inline]
pub fn num_workers() -> usize {
    if !tpc_active() {
        return 1;
    }
    num_workers_tls()
}

/// Return `true` when executing on a `thread_per_core` worker thread.
#[inline]
pub fn is_tpc_worker() -> bool {
    if !tpc_active() {
        return false;
    }
    is_tpc_worker_tls()
}

/// Resolve effective worker count (`0` means auto-detect allowed CPUs).
pub fn resolve_worker_count(configured: usize) -> usize {
    if configured > 0 {
        return configured;
    }
    let allowed = allowed_cpus_physical_first();
    if !allowed.is_empty() {
        return allowed.len();
    }
    std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(1)
        .max(1)
}

/// Select `workers` CPU IDs from the process's current affinity mask, preferring
/// the primary thread of each physical core before SMT siblings.
pub fn select_worker_cpus(workers: usize) -> Vec<usize> {
    let allowed = allowed_cpus_physical_first();
    if allowed.is_empty() {
        let fallback = resolve_worker_count(workers);
        return (0..workers).map(|i| i % fallback.max(1)).collect();
    }
    (0..workers).map(|i| allowed[i % allowed.len()]).collect()
}

/// Return allowed CPU indices ordered physical-core-first (best-effort sysfs topology
/// on Linux, falling back to ascending CPU IDs).
pub fn allowed_cpus_physical_first() -> Vec<usize> {
    let allowed = query_affinity_cpus();
    #[cfg(target_os = "linux")]
    {
        order_physical_cores_first(&allowed)
    }
    #[cfg(not(target_os = "linux"))]
    {
        allowed
    }
}

fn query_affinity_cpus() -> Vec<usize> {
    #[cfg(target_os = "linux")]
    {
        if let Ok(set) = rustix::thread::sched_getaffinity(None) {
            let mut cpus = Vec::new();
            for cpu in 0..rustix::thread::CpuSet::MAX_CPU {
                if set.is_set(cpu) {
                    cpus.push(cpu);
                }
            }
            if !cpus.is_empty() {
                return cpus;
            }
        }
    }
    let count = std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(1)
        .max(1);
    (0..count).collect()
}

#[cfg(target_os = "linux")]
fn order_physical_cores_first(allowed: &[usize]) -> Vec<usize> {
    use std::collections::{BTreeMap, BTreeSet};

    let allowed_set: BTreeSet<usize> = allowed.iter().copied().collect();
    let mut sibling_groups: BTreeMap<usize, Vec<usize>> = BTreeMap::new();

    for &cpu in allowed {
        let path = format!("/sys/devices/system/cpu/cpu{cpu}/topology/thread_siblings_list");
        let leader = std::fs::read_to_string(&path)
            .ok()
            .and_then(|raw| {
                let mut members = Vec::new();
                for part in raw.trim().split(',') {
                    if let Some((a, b)) = part.split_once('-') {
                        if let (Ok(lo), Ok(hi)) = (a.parse::<usize>(), b.parse::<usize>()) {
                            for id in lo..=hi {
                                if allowed_set.contains(&id) {
                                    members.push(id);
                                }
                            }
                        }
                    } else if let Ok(id) = part.parse::<usize>() {
                        if allowed_set.contains(&id) {
                            members.push(id);
                        }
                    }
                }
                members.into_iter().min()
            })
            .unwrap_or(cpu);
        sibling_groups.entry(leader).or_default().push(cpu);
    }

    for group in sibling_groups.values_mut() {
        group.sort_unstable();
    }

    let mut ordered = Vec::with_capacity(allowed.len());
    let mut pass = 0usize;
    while ordered.len() < allowed.len() {
        let mut pushed_any = false;
        for group in sibling_groups.values() {
            if let Some(&cpu) = group.get(pass) {
                ordered.push(cpu);
                pushed_any = true;
            }
        }
        if !pushed_any {
            break;
        }
        pass += 1;
    }
    ordered
}

/// Pin the current OS thread to a single CPU core (`sched_setaffinity`).
pub fn pin_current_thread(cpu: usize) -> std::io::Result<()> {
    #[cfg(target_os = "linux")]
    {
        if cpu >= rustix::thread::CpuSet::MAX_CPU {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                format!("CPU index {cpu} exceeds CpuSet::MAX_CPU"),
            ));
        }
        let mut set = rustix::thread::CpuSet::new();
        set.set(cpu);
        rustix::thread::sched_setaffinity(None, &set).map_err(std::io::Error::from)
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = cpu;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn worker_context_restores_on_drop() {
        assert!(!is_tpc_worker());
        assert_eq!(worker_id(), None);
        assert_eq!(num_workers(), 1);
        {
            let _g = enter_worker_context(2, 4);
            assert!(is_tpc_worker());
            assert_eq!(worker_id(), Some(2));
            assert_eq!(num_workers(), 4);
        }
        assert!(!is_tpc_worker());
        assert_eq!(worker_id(), None);
    }

    #[test]
    fn select_worker_cpus_non_empty() {
        let cpus = select_worker_cpus(4);
        assert_eq!(cpus.len(), 4);
    }

    #[test]
    fn least_loaded_balances_burst_and_reuses_released_slots() {
        let tracker = WorkerLoadTracker::new(4);
        let picked: Vec<usize> = (0..16).map(|_| tracker.reserve_least_loaded()).collect();
        let (active, dispatched) = tracker.snapshot();
        assert_eq!(active, vec![4, 4, 4, 4]);
        assert_eq!(dispatched, vec![4, 4, 4, 4]);
        assert_eq!(picked.len(), 16);

        // Drain two connections from worker 2; next two connects must target worker 2.
        tracker.release(2);
        tracker.release(2);
        assert_eq!(tracker.reserve_least_loaded(), 2);
        assert_eq!(tracker.reserve_least_loaded(), 2);
        let (active, dispatched) = tracker.snapshot();
        assert_eq!(active, vec![4, 4, 4, 4]);
        assert_eq!(dispatched, vec![4, 4, 6, 4]);
    }
}
