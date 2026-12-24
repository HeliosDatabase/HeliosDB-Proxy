//! Thread-per-core `epoll` worker runtime, least-loaded socket dispatch, and
//! thread-local batched data-plane metric accumulators.

use std::cell::Cell;
use std::net::SocketAddr;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;

use tokio::net::TcpStream;
use tokio::sync::{broadcast, mpsc, watch};

use super::metrics::ServerMetrics;
use super::{ProxyServer, ServerState};
use crate::config::RuntimeConfig;
use crate::runtime::WorkerLoadTracker;
use crate::{ProxyError, Result};

const BATCH_QUERY_FLUSH_THRESHOLD: u64 = 64;
const BATCH_BYTE_FLUSH_THRESHOLD: u64 = 64 * 1024;
const ACCEPT_BATCH_LIMIT: usize = 64;

#[derive(Default)]
struct LocalMetricsBatch {
    queries_processed: Cell<u64>,
    bytes_received: Cell<u64>,
    bytes_sent: Cell<u64>,
}

thread_local! {
    static LOCAL_METRICS: LocalMetricsBatch = const { LocalMetricsBatch {
        queries_processed: Cell::new(0),
        bytes_received: Cell::new(0),
        bytes_sent: Cell::new(0),
    }};
}

/// Record `n` incoming client bytes, batching in TLS on `thread_per_core` workers.
#[inline(always)]
pub(crate) fn record_bytes_received(metrics: &ServerMetrics, n: u64) {
    if crate::runtime::tpc_active() {
        record_bytes_received_tpc(metrics, n);
    } else {
        metrics.bytes_received.fetch_add(n, Ordering::Relaxed);
    }
}

#[inline(never)]
fn record_bytes_received_tpc(metrics: &ServerMetrics, n: u64) {
    if n == 0 {
        return;
    }
    if !crate::runtime::is_tpc_worker() {
        metrics.bytes_received.fetch_add(n, Ordering::Relaxed);
        return;
    }
    LOCAL_METRICS.with(|m| {
        let next = m.bytes_received.get().saturating_add(n);
        if next >= BATCH_BYTE_FLUSH_THRESHOLD {
            m.bytes_received.set(0);
            metrics.bytes_received.fetch_add(next, Ordering::Relaxed);
        } else {
            m.bytes_received.set(next);
        }
    });
}

/// Record `n` outgoing client bytes, batching in TLS on `thread_per_core` workers.
#[inline(always)]
pub(crate) fn record_bytes_sent(metrics: &ServerMetrics, n: u64) {
    if crate::runtime::tpc_active() {
        record_bytes_sent_tpc(metrics, n);
    } else {
        metrics.bytes_sent.fetch_add(n, Ordering::Relaxed);
    }
}

#[inline(never)]
fn record_bytes_sent_tpc(metrics: &ServerMetrics, n: u64) {
    if n == 0 {
        return;
    }
    if !crate::runtime::is_tpc_worker() {
        metrics.bytes_sent.fetch_add(n, Ordering::Relaxed);
        return;
    }
    LOCAL_METRICS.with(|m| {
        let next = m.bytes_sent.get().saturating_add(n);
        if next >= BATCH_BYTE_FLUSH_THRESHOLD {
            m.bytes_sent.set(0);
            metrics.bytes_sent.fetch_add(next, Ordering::Relaxed);
        } else {
            m.bytes_sent.set(next);
        }
    });
}

/// Record one completed query, flushing batched counters periodically.
#[inline(always)]
pub(crate) fn record_query_completed(metrics: &ServerMetrics) {
    if crate::runtime::tpc_active() {
        record_query_completed_tpc(metrics);
    } else {
        metrics.queries_processed.fetch_add(1, Ordering::Relaxed);
    }
}

#[inline(never)]
fn record_query_completed_tpc(metrics: &ServerMetrics) {
    if !crate::runtime::is_tpc_worker() {
        metrics.queries_processed.fetch_add(1, Ordering::Relaxed);
        return;
    }
    LOCAL_METRICS.with(|m| {
        let q = m.queries_processed.get().saturating_add(1);
        if q >= BATCH_QUERY_FLUSH_THRESHOLD {
            flush_batch(m, metrics, q);
        } else {
            m.queries_processed.set(q);
        }
    });
}

/// Flush any buffered thread-local metrics to the shared `ServerMetrics` atomics.
pub(crate) fn flush_to(metrics: &ServerMetrics) {
    LOCAL_METRICS.with(|m| {
        let q = m.queries_processed.get();
        flush_batch(m, metrics, q);
    });
}

#[inline]
fn flush_batch(m: &LocalMetricsBatch, metrics: &ServerMetrics, q: u64) {
    m.queries_processed.set(0);
    let rx = m.bytes_received.replace(0);
    let tx = m.bytes_sent.replace(0);
    if q > 0 {
        metrics.queries_processed.fetch_add(q, Ordering::Relaxed);
    }
    if rx > 0 {
        metrics.bytes_received.fetch_add(rx, Ordering::Relaxed);
    }
    if tx > 0 {
        metrics.bytes_sent.fetch_add(tx, Ordering::Relaxed);
    }
}

/// Coordinator lifecycle broadcast to shared-nothing `thread_per_core` workers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum WorkerPhase {
    Running,
    Draining,
    Exit,
}

struct AcceptedConn {
    stream: std::net::TcpStream,
    addr: SocketAddr,
}

struct WorkerConnGuard {
    load_tracker: Arc<WorkerLoadTracker>,
    worker_id: usize,
}

impl Drop for WorkerConnGuard {
    fn drop(&mut self) {
        self.load_tracker.release(self.worker_id);
    }
}

pub(super) struct TpcDispatcher {
    load_tracker: Arc<WorkerLoadTracker>,
    senders: Vec<mpsc::UnboundedSender<AcceptedConn>>,
}

impl TpcDispatcher {
    fn dispatch(&self, stream: std::net::TcpStream, addr: SocketAddr) -> bool {
        let _ = stream.set_nonblocking(true);
        let _ = stream.set_nodelay(true);
        let worker_id = self.load_tracker.reserve_least_loaded();
        if self.senders[worker_id]
            .send(AcceptedConn { stream, addr })
            .is_err()
        {
            self.load_tracker.release(worker_id);
            tracing::warn!(worker_id, client = %addr, "TPC worker channel closed before dispatch");
            return false;
        }
        true
    }
}

pub(super) struct TpcAcceptor {
    listener: Option<tokio::net::TcpListener>,
    dispatcher: Arc<TpcDispatcher>,
}

impl TpcAcceptor {
    fn new(std_listener: std::net::TcpListener, dispatcher: Arc<TpcDispatcher>) -> Result<Self> {
        let listener = tokio::net::TcpListener::from_std(std_listener)
            .map_err(|e| ProxyError::Network(format!("from_std listener: {e}")))?;
        Ok(Self {
            listener: Some(listener),
            dispatcher,
        })
    }

    /// Accept the next client socket, detach it from the coordinator reactor
    /// via `into_std()`, and dispatch it to the least-loaded `LocalSet` worker
    /// so every steady-state `recv`/`send` registers solely on that worker's
    /// pinned-core epoll instance.
    pub(super) async fn accept_and_dispatch(&self) {
        let Some(listener) = self.listener.as_ref() else {
            std::future::pending::<()>().await;
            return;
        };
        match listener.accept().await {
            Ok((stream, addr)) => match stream.into_std() {
                Ok(std_stream) => {
                    self.dispatcher.dispatch(std_stream, addr);
                }
                Err(e) => {
                    tracing::error!(error = %e, "TcpStream::into_std failed");
                }
            },
            Err(e) => {
                tracing::error!(error = %e, "Accept error");
            }
        }
    }

    pub(super) fn close(&mut self) {
        drop(self.listener.take());
    }
}

/// Owned handle to a running `thread_per_core` (`epoll`) worker pool.
pub(super) struct TpcRuntime {
    pub(super) acceptor: TpcAcceptor,
    pub(super) load_tracker: Arc<WorkerLoadTracker>,
    phase_tx: watch::Sender<WorkerPhase>,
    handles: Vec<std::thread::JoinHandle<()>>,
}

impl TpcRuntime {
    /// Spawn `workers` pinned single-threaded `LocalSet` workers backed by a
    /// single `SO_REUSEPORT` listener and least-loaded dispatch.
    pub(super) fn spawn(
        std_listener: std::net::TcpListener,
        workers: usize,
        cpus: &[usize],
        rt_cfg: RuntimeConfig,
        state: Arc<ServerState>,
        shutdown_tx: broadcast::Sender<()>,
    ) -> Result<Self> {
        let num_workers = workers.max(1);
        let load_tracker = WorkerLoadTracker::new(num_workers);
        let (phase_tx, phase_rx) = watch::channel(WorkerPhase::Running);
        let mut senders = Vec::with_capacity(num_workers);
        let mut handles = Vec::with_capacity(num_workers);

        for worker_id in 0..num_workers {
            let (tx, rx) = mpsc::unbounded_channel();
            senders.push(tx);

            let cpu_opt = cpus.get(worker_id).copied();
            let rt_cfg = rt_cfg.clone();
            let state = Arc::clone(&state);
            let shutdown_tx = shutdown_tx.clone();
            let phase_rx = phase_rx.clone();
            let load_tracker = Arc::clone(&load_tracker);

            let handle = std::thread::Builder::new()
                .name(format!("helios-w{worker_id}"))
                .spawn(move || {
                    if let Some(cpu) = cpu_opt {
                        if let Err(e) = crate::runtime::pin_current_thread(cpu) {
                            tracing::warn!(worker_id, cpu, error = %e, "sched_setaffinity failed");
                        }
                    }
                    let _ctx_guard = crate::runtime::enter_worker_context(worker_id, num_workers);
                    run_epoll_worker(
                        worker_id,
                        rx,
                        load_tracker,
                        rt_cfg,
                        state,
                        shutdown_tx,
                        phase_rx,
                    );
                })
                .map_err(|e| {
                    ProxyError::Internal(format!("failed spawning worker thread {worker_id}: {e}"))
                })?;
            handles.push(handle);
        }

        let dispatcher = Arc::new(TpcDispatcher {
            load_tracker: Arc::clone(&load_tracker),
            senders,
        });
        let acceptor = TpcAcceptor::new(std_listener, dispatcher)?;

        Ok(Self {
            acceptor,
            load_tracker,
            phase_tx,
            handles,
        })
    }

    /// Close the listener so no new sockets enter the accept queue and notify
    /// workers to drain any already-dispatched sockets.
    pub(super) fn begin_drain(&mut self) {
        self.acceptor.close();
        let _ = self.phase_tx.send(WorkerPhase::Draining);
    }

    /// Stop worker loops, flush TLS metrics, drain worker-local idle pools, and
    /// join every worker thread.
    pub(super) async fn shutdown(self) {
        let _ = self.phase_tx.send(WorkerPhase::Exit);
        let handles = self.handles;
        if !handles.is_empty() {
            let _ = tokio::task::spawn_blocking(move || {
                for h in handles {
                    let _ = h.join();
                }
            })
            .await;
        }
    }
}

fn spawn_accepted_local(
    worker_id: usize,
    conn: AcceptedConn,
    load_tracker: &Arc<WorkerLoadTracker>,
    state: &Arc<ServerState>,
    shutdown_tx: &broadcast::Sender<()>,
) {
    let guard = WorkerConnGuard {
        load_tracker: Arc::clone(load_tracker),
        worker_id,
    };
    let stream = match TcpStream::from_std(conn.stream) {
        Ok(s) => s,
        Err(e) => {
            tracing::error!(worker_id, client = %conn.addr, error = %e, "TcpStream::from_std failed");
            return;
        }
    };
    state
        .metrics
        .connections_accepted
        .fetch_add(1, Ordering::Relaxed);
    let st = Arc::clone(state);
    let cfg = state.live_config.load_full();
    let stx = shutdown_tx.clone();
    let addr = conn.addr;
    tokio::task::spawn_local(async move {
        let _load_guard = guard;
        if let Err(e) = ProxyServer::handle_client(stream, addr, st, cfg, stx).await {
            tracing::error!("Client handler error: {}", e);
        }
    });
}

fn drain_queued(
    worker_id: usize,
    rx: &mut mpsc::UnboundedReceiver<AcceptedConn>,
    load_tracker: &Arc<WorkerLoadTracker>,
    state: &Arc<ServerState>,
    shutdown_tx: &broadcast::Sender<()>,
    limit: usize,
) {
    for _ in 0..limit {
        match rx.try_recv() {
            Ok(conn) => spawn_accepted_local(worker_id, conn, load_tracker, state, shutdown_tx),
            Err(_) => break,
        }
    }
}

fn run_epoll_worker(
    worker_id: usize,
    mut rx: mpsc::UnboundedReceiver<AcceptedConn>,
    load_tracker: Arc<WorkerLoadTracker>,
    rt_cfg: RuntimeConfig,
    state: Arc<ServerState>,
    shutdown_tx: broadcast::Sender<()>,
    mut phase_rx: watch::Receiver<WorkerPhase>,
) {
    let rt = match tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
    {
        Ok(rt) => rt,
        Err(e) => {
            tracing::error!(worker_id, error = %e, "failed to build current_thread epoll runtime");
            return;
        }
    };
    let local = tokio::task::LocalSet::new();
    local.block_on(&rt, async move {
        let mut flush_iv =
            tokio::time::interval(Duration::from_millis(rt_cfg.metrics_flush_interval_ms));
        flush_iv.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let mut ticks = 0u64;

        loop {
            tokio::select! {
                biased;
                changed = phase_rx.changed() => {
                    let phase = *phase_rx.borrow();
                    if changed.is_err() || phase == WorkerPhase::Exit {
                        break;
                    }
                    if phase == WorkerPhase::Draining {
                        drain_queued(
                            worker_id,
                            &mut rx,
                            &load_tracker,
                            &state,
                            &shutdown_tx,
                            usize::MAX,
                        );
                    }
                }
                incoming = rx.recv() => {
                    match incoming {
                        Some(conn) => {
                            spawn_accepted_local(
                                worker_id,
                                conn,
                                &load_tracker,
                                &state,
                                &shutdown_tx,
                            );
                            drain_queued(
                                worker_id,
                                &mut rx,
                                &load_tracker,
                                &state,
                                &shutdown_tx,
                                ACCEPT_BATCH_LIMIT - 1,
                            );
                        }
                        None => break,
                    }
                }
                _ = flush_iv.tick() => {
                    ticks = ticks.wrapping_add(1);
                    reap_and_flush_worker(&state, ticks);
                }
            }
        }

        drain_worker_exit(&state);
    });
}

fn reap_and_flush_worker(state: &ServerState, tick_count: u64) {
    flush_to(&state.metrics);
    #[cfg(feature = "pool-modes")]
    if tick_count % 50 == 0 {
        if let Some(pool) = state.backend_pool.as_ref() {
            let cfg = state.live_config.load();
            let idle_ttl = (cfg.pool_mode.idle_timeout_secs > 0)
                .then(|| Duration::from_secs(cfg.pool_mode.idle_timeout_secs));
            let max_lifetime = (cfg.pool_mode.max_lifetime_secs > 0)
                .then(|| Duration::from_secs(cfg.pool_mode.max_lifetime_secs));
            let keep_newest = cfg.pool_mode.min_idle;
            pool.reap_local_for_worker(idle_ttl, max_lifetime, keep_newest as usize);
        }
    }
    #[cfg(not(feature = "pool-modes"))]
    let _ = tick_count;
}

fn drain_worker_exit(state: &ServerState) {
    flush_to(&state.metrics);
    #[cfg(feature = "pool-modes")]
    if let Some(pool) = state.backend_pool.as_ref() {
        pool.drain_local_for_worker();
    }
}
