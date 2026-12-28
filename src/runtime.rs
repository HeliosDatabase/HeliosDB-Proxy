//! Thread-per-core worker topology, CPU affinity, and live least-loaded
//! worker dispatch accounting (`[runtime]`).

use std::cell::Cell;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;

use serde::Serialize;

use crate::config::{IoDriver, PoolingMode, ProxyConfig, RuntimeConfig, RuntimeMode};
use crate::{ProxyError, Result};

/// Cache-line-padded load counters for one `thread_per_core` worker.
#[repr(align(64))]
pub struct WorkerLoadSlot {
    pub active: AtomicUsize,
    pub dispatched: AtomicU64,
    /// The worker's event loop has ended: it is given no more connections.
    retired: AtomicBool,
}

impl WorkerLoadSlot {
    fn new() -> Self {
        Self {
            active: AtomicUsize::new(0),
            dispatched: AtomicU64::new(0),
            retired: AtomicBool::new(false),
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

    /// Choose the worker with the fewest active connections (by turns when
    /// several have as few) and reserve one active slot on it before the
    /// connection is sent to it. `None` once every worker is retired.
    pub fn reserve_least_loaded(&self) -> Option<usize> {
        let n = self.slots.len();
        let start = self.rr_cursor.load(Ordering::Relaxed) % n;
        let best = (0..n)
            .map(|offset| (start + offset) % n)
            .filter(|&idx| !self.slots[idx].retired.load(Ordering::Relaxed))
            .min_by_key(|&idx| self.slots[idx].active.load(Ordering::Relaxed))?;
        self.rr_cursor.store((best + 1) % n, Ordering::Relaxed);
        self.slots[best].active.fetch_add(1, Ordering::Relaxed);
        self.slots[best].dispatched.fetch_add(1, Ordering::Relaxed);
        Some(best)
    }

    /// Stop choosing `worker_id`: its event loop has ended.
    pub fn retire(&self, worker_id: usize) {
        if let Some(slot) = self.slots.get(worker_id) {
            slot.retired.store(true, Ordering::Relaxed);
        }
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

/// Global fast-path flag: `false` when running in `work_stealing` mode so hot
/// paths skip TLS access and worker-shard lookups with a single relaxed load.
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

/// Resolve the effective worker count. `0` means as many as the process may
/// run at once: the CPUs of its affinity mask, or fewer under a cgroup CPU
/// quota (a container CPU limit), as the default runtime counts them.
pub fn resolve_worker_count(configured: usize) -> usize {
    if configured > 0 {
        return configured;
    }
    std::thread::available_parallelism().map_or(1, |n| n.get())
}

/// How many workers `[runtime]` starts, and the CPU of each when they are
/// pinned (none: they are not). A CPU quota says how much CPU time the
/// process gets, not which CPUs: with `workers = 0` under a quota below the
/// affinity mask the workers stay unpinned, because every process of the
/// host that is limited this way would choose the same first CPUs.
pub fn plan_workers(configured: usize, pin_cores: bool) -> (usize, Vec<usize>) {
    let workers = resolve_worker_count(configured);
    let cpus = if pin_cores {
        select_worker_cpus(workers)
    } else {
        Vec::new()
    };
    let allowed = query_affinity_cpus().len();
    if !cpus.is_empty() && quota_limited(configured, workers, allowed) {
        tracing::info!(
            workers,
            allowed_cpus = allowed,
            "[runtime] a CPU quota allows fewer workers than CPUs: they are not pinned (set `workers` to pin them)"
        );
        return (workers, Vec::new());
    }
    (workers, cpus)
}

/// Whether a CPU quota, not the configuration, keeps the `workers` below the
/// `allowed` CPUs.
fn quota_limited(configured: usize, workers: usize, allowed: usize) -> bool {
    configured == 0 && workers < allowed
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

/// The CPUs a thread was allowed to run on before it was pinned.
#[derive(Clone, Copy)]
pub(crate) struct CpuAffinity(#[cfg(target_os = "linux")] rustix::thread::CpuSet);

impl CpuAffinity {
    /// The current thread's CPUs; `None` where they cannot be read.
    pub(crate) fn current() -> Option<Self> {
        #[cfg(target_os = "linux")]
        return rustix::thread::sched_getaffinity(None).ok().map(Self);
        #[cfg(not(target_os = "linux"))]
        None
    }

    /// Let the current thread run on these CPUs again. A new thread inherits
    /// the single CPU of the pinned thread that starts it.
    pub(crate) fn restore(&self) {
        #[cfg(target_os = "linux")]
        if let Err(e) = rustix::thread::sched_setaffinity(None, &self.0) {
            tracing::debug!(error = %e, "could not restore a thread's CPU affinity");
        }
    }
}

/// Pin the current OS thread to a single CPU core (`sched_setaffinity`). An
/// error where the platform has no such call.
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
        Err(std::io::ErrorKind::Unsupported.into())
    }
}

/// Where the effective runtime worker thread count came from (Row 16).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum WorkerCountSource {
    /// Explicit `[runtime] workers` / `--runtime-workers` value (`> 0`).
    ConfigRuntimeWorkers,
    /// Inherited `TOKIO_WORKER_THREADS` environment variable (`workers = 0`).
    EnvTokioWorkerThreads,
    /// Automatic CPU / cgroup-quota detection (`std::thread::available_parallelism`).
    AvailableParallelism,
}

impl WorkerCountSource {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::ConfigRuntimeWorkers => "config_runtime_workers",
            Self::EnvTokioWorkerThreads => "env_tokio_worker_threads",
            Self::AvailableParallelism => "available_parallelism",
        }
    }
}

/// Resolved worker plan for either `work_stealing` or `thread_per_core` mode
/// (Row 16).
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct RuntimeWorkerPlan {
    pub mode: RuntimeMode,
    pub configured_workers: usize,
    pub effective_workers: usize,
    pub source: WorkerCountSource,
    pub pin_cores: bool,
    pub pinned_cores: Vec<usize>,
}

/// Resolve effective worker count and its source for any runtime mode.
///
/// Precedence:
/// 1. Explicit `configured` (`[runtime] workers` / `--runtime-workers`) when `> 0`.
/// 2. Valid positive `TOKIO_WORKER_THREADS` override (`tokio_env`) when `configured == 0`.
/// 3. `std::thread::available_parallelism()` (cgroup-quota-aware on Linux).
pub fn resolve_worker_count_with_env(
    configured: usize,
    tokio_env: Option<&str>,
) -> (usize, WorkerCountSource) {
    if configured > 0 {
        return (configured, WorkerCountSource::ConfigRuntimeWorkers);
    }
    if let Some(n) = tokio_env
        .map(str::trim)
        .and_then(|s| s.parse::<usize>().ok())
        .filter(|&n| n > 0 && n <= RuntimeConfig::MAX_WORKERS)
    {
        return (n, WorkerCountSource::EnvTokioWorkerThreads);
    }
    let auto = std::thread::available_parallelism().map_or(1, |n| n.get());
    (auto, WorkerCountSource::AvailableParallelism)
}

/// Plan the exact worker count, source, and CPU pinning layout for `rt_cfg`
/// across both `work_stealing` and `thread_per_core` modes.
pub fn plan_runtime(rt_cfg: &RuntimeConfig) -> RuntimeWorkerPlan {
    let tokio_env = std::env::var("TOKIO_WORKER_THREADS").ok();
    plan_runtime_with_env(rt_cfg, tokio_env.as_deref())
}

/// Deterministic counterpart of [`plan_runtime`] taking an explicit
/// `TOKIO_WORKER_THREADS` value.
pub fn plan_runtime_with_env(rt_cfg: &RuntimeConfig, tokio_env: Option<&str>) -> RuntimeWorkerPlan {
    match rt_cfg.mode {
        RuntimeMode::WorkStealing => {
            let (effective_workers, source) =
                resolve_worker_count_with_env(rt_cfg.workers, tokio_env);
            RuntimeWorkerPlan {
                mode: RuntimeMode::WorkStealing,
                configured_workers: rt_cfg.workers,
                effective_workers,
                source,
                pin_cores: false,
                pinned_cores: Vec::new(),
            }
        }
        RuntimeMode::ThreadPerCore => {
            let (effective_workers, source) =
                resolve_worker_count_with_env(rt_cfg.workers, tokio_env);
            let (_, pinned_cores) =
                if rt_cfg.workers > 0 || source == WorkerCountSource::EnvTokioWorkerThreads {
                    plan_workers(effective_workers, rt_cfg.pin_cores)
                } else {
                    plan_workers(0, rt_cfg.pin_cores)
                };
            RuntimeWorkerPlan {
                mode: RuntimeMode::ThreadPerCore,
                configured_workers: rt_cfg.workers,
                effective_workers,
                source,
                pin_cores: rt_cfg.pin_cores,
                pinned_cores,
            }
        }
    }
}

/// Build the daemon's Tokio runtime honoring `[runtime] workers` in BOTH
/// `work_stealing` and `thread_per_core` modes (Row 16).
///
/// - In `work_stealing` mode, configures exact `worker_threads(plan.effective_workers)`.
/// - In `thread_per_core` mode, configures a lean coordinator runtime (capped
///   at `2.min(effective_workers)` unless `TOKIO_WORKER_THREADS` is explicitly
///   set) so the coordinator does not oversubscribe the dedicated pinned
///   per-core workers spawned by `TpcRuntime`.
pub fn build_tokio_runtime(
    rt_cfg: &RuntimeConfig,
) -> std::io::Result<(tokio::runtime::Runtime, RuntimeWorkerPlan)> {
    rt_cfg
        .validate()
        .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidInput, e.to_string()))?;
    let plan = plan_runtime(rt_cfg);
    let mut builder = tokio::runtime::Builder::new_multi_thread();
    builder.enable_all();
    match rt_cfg.mode {
        RuntimeMode::WorkStealing => {
            builder.worker_threads(plan.effective_workers);
        }
        RuntimeMode::ThreadPerCore => {
            let coord_workers = std::env::var("TOKIO_WORKER_THREADS")
                .ok()
                .and_then(|v| v.trim().parse::<usize>().ok())
                .filter(|&n| n > 0 && n <= RuntimeConfig::MAX_WORKERS)
                .unwrap_or_else(|| plan.effective_workers.clamp(1, 2));
            builder.worker_threads(coord_workers);
        }
    }
    let rt = builder.build()?;
    Ok((rt, plan))
}

/// Host platform facts used to validate `[runtime]` compatibility (Row 33).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RuntimePlatform {
    pub is_linux: bool,
    pub affinity_cpus: usize,
    pub available_parallelism: usize,
}

impl RuntimePlatform {
    /// Detect the current host's OS, CPU affinity mask width, and cgroup-aware
    /// parallelism.
    pub fn detect() -> Self {
        Self {
            is_linux: cfg!(target_os = "linux"),
            affinity_cpus: query_affinity_cpus().len().max(1),
            available_parallelism: std::thread::available_parallelism()
                .map_or(1, |n| n.get())
                .max(1),
        }
    }
}

/// Severity of a [`RuntimeDiagnostic`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum RuntimeDiagnosticSeverity {
    Warning,
    Error,
}

/// Machine-readable diagnostic codes for the 6 configurations that fail or
/// degrade silently under `[runtime] mode = "thread_per_core"` (Row 33).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum RuntimeCompatCode {
    /// Non-Linux platform requesting `driver = "epoll"` (Error) or
    /// `pin_cores = true` (Warning: `sched_setaffinity` unavailable).
    TpcNonLinuxPlatform,
    /// `pin_cores = true` with `workers > affinity_cpus` (modulo wraparound
    /// pinning multiple workers to the same core) or container CPU quota below
    /// affinity mask silently disabling pinning.
    TpcPinOversubscribedOrQuota,
    /// Pooling mismatch: `mode = "session"` (no per-worker idle pool sharding
    /// and no hot-session rebalancing) or pooled `max_pool_size < workers`
    /// forcing cross-worker socket stealing on checkout.
    TpcPoolShardingMismatch,
    /// Outbound backend TLS in pooled `thread_per_core` mode with multiple
    /// workers (cross-worker TLS socket stealing duplicates FDs and re-registers
    /// epoll reactors).
    TpcBackendTlsCrossWorker,
    /// Synchronous WASM plugins (`[plugins] enabled = true`) executing on a
    /// single-threaded `LocalSet` worker, stalling all co-resident sessions on
    /// that core.
    TpcBlockingWasmPlugins,
    /// Coordinator-hosted HTTP/GraphQL/MCP gateways or cross-core
    /// sharding/INSERT-batching enabled alongside `thread_per_core`.
    TpcCoordinatorGatewaysOrSharding,
}

impl RuntimeCompatCode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::TpcNonLinuxPlatform => "TPC_NON_LINUX_PLATFORM",
            Self::TpcPinOversubscribedOrQuota => "TPC_PIN_OVERSUBSCRIBED_OR_QUOTA",
            Self::TpcPoolShardingMismatch => "TPC_POOL_SHARDING_MISMATCH",
            Self::TpcBackendTlsCrossWorker => "TPC_BACKEND_TLS_CROSS_WORKER",
            Self::TpcBlockingWasmPlugins => "TPC_BLOCKING_WASM_PLUGINS",
            Self::TpcCoordinatorGatewaysOrSharding => "TPC_COORDINATOR_GATEWAYS_OR_SHARDING",
        }
    }
}

/// One actionable startup compatibility diagnostic for `[runtime]`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct RuntimeDiagnostic {
    pub code: RuntimeCompatCode,
    pub severity: RuntimeDiagnosticSeverity,
    pub setting: &'static str,
    pub message: String,
    pub remediation: String,
}

/// Complete compatibility audit report for a [`ProxyConfig`] under `[runtime]`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct RuntimeCompatibilityReport {
    pub diagnostics: Vec<RuntimeDiagnostic>,
}

impl RuntimeCompatibilityReport {
    /// True when no compatibility warnings or errors were found.
    pub fn is_clean(&self) -> bool {
        self.diagnostics.is_empty()
    }

    /// True when at least one hard `Error` diagnostic is present.
    pub fn has_errors(&self) -> bool {
        self.diagnostics
            .iter()
            .any(|d| d.severity == RuntimeDiagnosticSeverity::Error)
    }

    /// Iterate over hard `Error` diagnostics.
    pub fn errors(&self) -> impl Iterator<Item = &RuntimeDiagnostic> {
        self.diagnostics
            .iter()
            .filter(|d| d.severity == RuntimeDiagnosticSeverity::Error)
    }

    /// Iterate over `Warning` diagnostics.
    pub fn warnings(&self) -> impl Iterator<Item = &RuntimeDiagnostic> {
        self.diagnostics
            .iter()
            .filter(|d| d.severity == RuntimeDiagnosticSeverity::Warning)
    }

    /// True when `code` appears anywhere in this report.
    pub fn contains(&self, code: RuntimeCompatCode) -> bool {
        self.diagnostics.iter().any(|d| d.code == code)
    }

    /// Emit structured `tracing::error!` / `tracing::warn!` startup messages
    /// for every diagnostic in the report.
    pub fn emit_logs(&self) {
        for d in &self.diagnostics {
            match d.severity {
                RuntimeDiagnosticSeverity::Error => tracing::error!(
                    code = d.code.as_str(),
                    setting = d.setting,
                    remediation = %d.remediation,
                    "[runtime] {}",
                    d.message
                ),
                RuntimeDiagnosticSeverity::Warning => tracing::warn!(
                    code = d.code.as_str(),
                    setting = d.setting,
                    remediation = %d.remediation,
                    "[runtime] {}",
                    d.message
                ),
            }
        }
    }

    /// Return `Err(ProxyError::Config)` if any hard `Error` diagnostic exists.
    pub fn check(&self) -> Result<()> {
        self.check_strict(false)
    }

    /// Return `Err(ProxyError::Config)` if any `Error` diagnostic exists, or
    /// when `strict` is `true`, if any `Warning` diagnostic exists as well.
    pub fn check_strict(&self, strict: bool) -> Result<()> {
        let failing: Vec<String> = self
            .diagnostics
            .iter()
            .filter(|d| strict || d.severity == RuntimeDiagnosticSeverity::Error)
            .map(|d| {
                format!(
                    "[{}] {}: {} ({})",
                    d.code.as_str(),
                    d.setting,
                    d.message,
                    d.remediation
                )
            })
            .collect();
        if failing.is_empty() {
            Ok(())
        } else {
            Err(ProxyError::Config(format!(
                "runtime compatibility check failed: {}",
                failing.join("; ")
            )))
        }
    }
}

/// Audit `config` against the current host platform for configurations that
/// fail or degrade silently under `[runtime] mode = "thread_per_core"` (Row 33).
pub fn validate_runtime_compatibility(config: &ProxyConfig) -> RuntimeCompatibilityReport {
    validate_runtime_compatibility_for_platform(config, RuntimePlatform::detect())
}

/// Deterministic counterpart of [`validate_runtime_compatibility`] accepting an
/// explicit [`RuntimePlatform`] so every platform/quota scenario can be verified
/// in tests on any OS.
pub fn validate_runtime_compatibility_for_platform(
    config: &ProxyConfig,
    platform: RuntimePlatform,
) -> RuntimeCompatibilityReport {
    let mut diagnostics = Vec::new();
    let rt = &config.runtime;

    if rt.mode != RuntimeMode::ThreadPerCore {
        return RuntimeCompatibilityReport { diagnostics };
    }

    let effective_workers = if rt.workers > 0 {
        rt.workers
    } else {
        platform.available_parallelism.max(1)
    };

    // 1. Non-Linux platform requesting Linux-only epoll driver or core pinning.
    if !platform.is_linux {
        if rt.driver == IoDriver::Epoll {
            diagnostics.push(RuntimeDiagnostic {
                code: RuntimeCompatCode::TpcNonLinuxPlatform,
                severity: RuntimeDiagnosticSeverity::Error,
                setting: "runtime.driver",
                message: "runtime.driver = \"epoll\" is Linux-only and unavailable on this platform"
                    .to_string(),
                remediation: "Set runtime.driver = \"auto\" (uses kqueue on macOS/BSD) or switch to runtime.mode = \"work_stealing\""
                    .to_string(),
            });
        }
        if rt.pin_cores {
            diagnostics.push(RuntimeDiagnostic {
                code: RuntimeCompatCode::TpcNonLinuxPlatform,
                severity: RuntimeDiagnosticSeverity::Warning,
                setting: "runtime.pin_cores",
                message: "runtime.pin_cores = true requires Linux sched_setaffinity and will run unpinned on this OS"
                    .to_string(),
                remediation: "Set runtime.pin_cores = false on non-Linux hosts to avoid silent fallback"
                    .to_string(),
            });
        }
    }

    // 2. Oversubscribed CPU core pinning or cgroup CPU quota silently disabling pinning.
    if platform.is_linux && rt.pin_cores {
        if effective_workers > platform.affinity_cpus {
            diagnostics.push(RuntimeDiagnostic {
                code: RuntimeCompatCode::TpcPinOversubscribedOrQuota,
                severity: RuntimeDiagnosticSeverity::Warning,
                setting: "runtime.workers",
                message: format!(
                    "runtime.workers = {effective_workers} exceeds allowed affinity CPUs ({}); \
                     pin_cores = true will wrap and pin multiple single-threaded workers onto the same core",
                    platform.affinity_cpus
                ),
                remediation: format!(
                    "Lower runtime.workers to <= {} or set runtime.pin_cores = false",
                    platform.affinity_cpus
                ),
            });
        } else if quota_limited(rt.workers, effective_workers, platform.affinity_cpus) {
            diagnostics.push(RuntimeDiagnostic {
                code: RuntimeCompatCode::TpcPinOversubscribedOrQuota,
                severity: RuntimeDiagnosticSeverity::Warning,
                setting: "runtime.pin_cores",
                message: format!(
                    "container CPU quota limits automatic workers to {effective_workers} below {} affinity CPUs; \
                     pin_cores = true is automatically disabled to avoid container core pile-up",
                    platform.affinity_cpus
                ),
                remediation: "Set an explicit runtime.workers count with dedicated CPU sets, or set runtime.pin_cores = false"
                    .to_string(),
            });
        }
    }

    // 3. Pooling mode / pool size mismatch with per-worker idle pool sharding.
    if config.pool_mode.mode == PoolingMode::Session && effective_workers > 1 {
        diagnostics.push(RuntimeDiagnostic {
            code: RuntimeCompatCode::TpcPoolShardingMismatch,
            severity: RuntimeDiagnosticSeverity::Warning,
            setting: "pool_mode.mode",
            message: "pool_mode.mode = \"session\" does not use per-worker idle pool sharding and keeps long-lived sessions pinned to their initial worker without rebalancing"
                .to_string(),
            remediation: "Use pool_mode.mode = \"transaction\" to benefit from worker-local pool sharding, or runtime.mode = \"work_stealing\" for skewed long-lived sessions"
                .to_string(),
        });
    } else if config.pool_mode.pooled()
        && config.pool_mode.max_pool_size > 0
        && (config.pool_mode.max_pool_size as usize) < effective_workers
    {
        diagnostics.push(RuntimeDiagnostic {
            code: RuntimeCompatCode::TpcPoolShardingMismatch,
            severity: RuntimeDiagnosticSeverity::Warning,
            setting: "pool_mode.max_pool_size",
            message: format!(
                "pool_mode.max_pool_size ({}) is smaller than thread_per_core workers ({effective_workers}); \
                 workers will frequently steal idle sockets across shards and pay cross-reactor re-registration overhead",
                config.pool_mode.max_pool_size
            ),
            remediation: format!(
                "Raise pool_mode.max_pool_size to at least {effective_workers} (preferably >= {}) or lower runtime.workers",
                effective_workers.saturating_mul(2)
            ),
        });
    }

    // 4. Outbound backend TLS with pooled multi-worker thread_per_core.
    if config.pool_mode.pooled()
        && effective_workers > 1
        && config.backend_tls_mode() != crate::backend::TlsMode::Disable
    {
        diagnostics.push(RuntimeDiagnostic {
            code: RuntimeCompatCode::TpcBackendTlsCrossWorker,
            severity: RuntimeDiagnosticSeverity::Warning,
            setting: "tls.backend_tls_mode",
            message: "outbound backend TLS under pooled thread_per_core clones the underlying socket descriptor and re-registers reactors whenever a worker leases a connection parked on another shard"
                .to_string(),
            remediation: "Keep pool_mode.max_pool_size >= 2 * runtime.workers to maximize same-worker cache locality, or use runtime.mode = \"work_stealing\" under high cross-identity TLS churn"
                .to_string(),
        });
    }

    // 5. Synchronous WASM plugins on single-threaded LocalSet workers.
    if config.plugins.enabled {
        diagnostics.push(RuntimeDiagnostic {
            code: RuntimeCompatCode::TpcBlockingWasmPlugins,
            severity: RuntimeDiagnosticSeverity::Warning,
            setting: "plugins.enabled",
            message: "WASM plugin hooks execute synchronously on each single-threaded thread_per_core LocalSet worker, stalling all co-resident sessions on that core during hook execution"
                .to_string(),
            remediation: "Keep plugin fuel/timeout limits tight or use runtime.mode = \"work_stealing\" for CPU-intensive WASM plugins"
                .to_string(),
        });
    }

    // 6. Coordinator-hosted gateways or cross-core sharding/batch coordination.
    let mut coord_features = Vec::new();
    if config.http_gateway.enabled {
        coord_features.push("http_gateway");
    }
    if config.graphql_gateway.enabled {
        coord_features.push("graphql_gateway");
    }
    if config.mcp.enabled {
        coord_features.push("mcp");
    }
    if config.sharding.enabled {
        coord_features.push("sharding");
    }
    if config.batch.enabled {
        coord_features.push("batch");
    }
    if !coord_features.is_empty() {
        diagnostics.push(RuntimeDiagnostic {
            code: RuntimeCompatCode::TpcCoordinatorGatewaysOrSharding,
            severity: RuntimeDiagnosticSeverity::Warning,
            setting: "runtime.mode",
            message: format!(
                "enabled subsystem(s) [{}] run on the coordinator work-stealing runtime or require cross-core coordination outside single-threaded thread_per_core locality",
                coord_features.join(", ")
            ),
            remediation: "Reserve CPU headroom (runtime.workers < available CPUs) or use runtime.mode = \"work_stealing\" when gateways, scatter sharding, or INSERT coalescing dominate traffic"
                .to_string(),
        });
    }

    RuntimeCompatibilityReport { diagnostics }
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

    /// Two containers on one host, each limited to 2 of its 64 CPUs, must not
    /// both pin their workers to the first two.
    #[test]
    fn workers_that_a_quota_limits_are_not_pinned() {
        assert!(quota_limited(0, 2, 64));
        assert!(!quota_limited(0, 64, 64));
        assert!(!quota_limited(2, 2, 64), "asked for");
        assert_eq!(plan_workers(3, true).1.len(), 3);
        assert_eq!(plan_workers(3, false), (3, Vec::new()));
        let (workers, cpus) = plan_workers(0, true);
        assert_eq!(workers, resolve_worker_count(0));
        assert!(cpus.is_empty() || cpus.len() == workers);
    }

    #[test]
    fn least_loaded_balances_burst_and_reuses_released_slots() {
        let tracker = WorkerLoadTracker::new(4);
        let picked: Vec<usize> = (0..16)
            .filter_map(|_| tracker.reserve_least_loaded())
            .collect();
        let (active, dispatched) = tracker.snapshot();
        assert_eq!(active, vec![4, 4, 4, 4]);
        assert_eq!(dispatched, vec![4, 4, 4, 4]);
        assert_eq!(picked.len(), 16);

        // Drain two connections from worker 2; next two connects must target worker 2.
        tracker.release(2);
        tracker.release(2);
        assert_eq!(tracker.reserve_least_loaded(), Some(2));
        assert_eq!(tracker.reserve_least_loaded(), Some(2));
        let (active, dispatched) = tracker.snapshot();
        assert_eq!(active, vec![4, 4, 4, 4]);
        assert_eq!(dispatched, vec![4, 4, 6, 4]);
    }

    /// A worker whose loop ended has the fewest connections: it must not be
    /// given every new one.
    #[test]
    fn a_retired_worker_is_never_chosen() {
        let tracker = WorkerLoadTracker::new(3);
        for _ in 0..6 {
            tracker.reserve_least_loaded();
        }
        tracker.release(1);
        tracker.release(1);
        tracker.retire(1);
        for _ in 0..4 {
            assert_ne!(tracker.reserve_least_loaded(), Some(1));
        }
        assert_eq!(tracker.snapshot().0, vec![4, 0, 4]);
        tracker.retire(0);
        tracker.retire(2);
        assert_eq!(tracker.reserve_least_loaded(), None);
    }

    /// `workers = 0` starts what the process may run at once, which a
    /// container CPU quota can put below the CPUs of its affinity mask.
    #[test]
    fn automatic_worker_count_follows_available_parallelism() {
        let available = std::thread::available_parallelism().unwrap().get();
        assert_eq!(resolve_worker_count(0), available);
        assert_eq!(resolve_worker_count(3), 3);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn affinity_is_restored_after_pinning() {
        std::thread::spawn(|| {
            let before = query_affinity_cpus();
            let all = CpuAffinity::current().unwrap();
            pin_current_thread(before[0]).unwrap();
            assert_eq!(query_affinity_cpus(), vec![before[0]]);
            // A thread started here would inherit the one CPU.
            std::thread::spawn(move || {
                assert_eq!(query_affinity_cpus().len(), 1);
                all.restore();
                assert_eq!(query_affinity_cpus(), before);
            })
            .join()
            .unwrap();
        })
        .join()
        .unwrap();
    }
}
