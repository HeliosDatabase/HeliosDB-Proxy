//! Thread-per-core worker runtime, least-loaded socket dispatch, and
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

/// Coordinator lifecycle broadcast to the `thread_per_core` workers.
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
    /// Send an accepted socket to the least loaded worker. A worker whose
    /// event loop has ended takes none: it is retired, and the next one is
    /// tried, so that the socket is not dropped with it.
    fn dispatch(&self, stream: std::net::TcpStream, addr: SocketAddr) {
        let _ = stream.set_nonblocking(true);
        let _ = stream.set_nodelay(true);
        let mut conn = AcceptedConn { stream, addr };
        while let Some(worker_id) = self.load_tracker.reserve_least_loaded() {
            match self.senders[worker_id].send(conn) {
                Ok(()) => return,
                Err(mpsc::error::SendError(back)) => {
                    self.load_tracker.release(worker_id);
                    self.load_tracker.retire(worker_id);
                    tracing::error!(
                        worker_id,
                        "a worker has stopped; new connections go to the other workers"
                    );
                    conn = back;
                }
            }
        }
        tracing::error!(client = %addr, "no worker is running; closing the connection");
    }
}

pub(super) struct TpcAcceptor {
    listener: Option<tokio::net::TcpListener>,
    dispatcher: Arc<TpcDispatcher>,
    accept_errors: crate::accept::AcceptErrors,
}

impl TpcAcceptor {
    fn new(std_listener: std::net::TcpListener, dispatcher: Arc<TpcDispatcher>) -> Result<Self> {
        let listener = tokio::net::TcpListener::from_std(std_listener)
            .map_err(|e| ProxyError::Network(format!("from_std listener: {e}")))?;
        Ok(Self {
            listener: Some(listener),
            dispatcher,
            accept_errors: crate::accept::AcceptErrors::new("PG wire"),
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
            Err(e) => self.accept_errors.settle(&e).await,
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
    /// The CPU of each worker that is pinned to one, in worker order.
    pub(super) pinned_cores: Vec<usize>,
    phase_tx: watch::Sender<WorkerPhase>,
    handles: Vec<std::thread::JoinHandle<()>>,
}

impl TpcRuntime {
    /// Start `workers` single-threaded workers behind one `SO_REUSEPORT`
    /// listener, each pinned to its CPU of `cpus` (none: not pinned). Returns
    /// once every worker's event loop is there; an error when one is not.
    pub(super) fn spawn(
        std_listener: std::net::TcpListener,
        workers: usize,
        cpus: &[usize],
        rt_cfg: &RuntimeConfig,
        state: Arc<ServerState>,
        shutdown_tx: broadcast::Sender<()>,
    ) -> Result<Self> {
        let live_cfg = state.live_config.load_full();
        let compat = crate::runtime::validate_runtime_compatibility(&live_cfg);
        compat.emit_logs();
        compat.check()?;

        let num_workers = workers.max(1);
        #[cfg(feature = "pool-modes")]
        if let Some(pool) = state.backend_pool.as_ref() {
            pool.shard_by_worker(num_workers);
        }
        let load_tracker = WorkerLoadTracker::new(num_workers);
        let (phase_tx, phase_rx) = watch::channel(WorkerPhase::Running);
        let (ready_tx, ready_rx) = std::sync::mpsc::channel();
        let mut senders = Vec::with_capacity(num_workers);
        let mut handles = Vec::with_capacity(num_workers);

        for worker_id in 0..num_workers {
            let (tx, rx) = mpsc::unbounded_channel();
            senders.push(tx);

            let cpu = cpus.get(worker_id).copied();
            let ready_tx = ready_tx.clone();
            let worker = Worker {
                id: worker_id,
                rx,
                load_tracker: Arc::clone(&load_tracker),
                flush_interval: Duration::from_millis(rt_cfg.metrics_flush_interval_ms),
                state: Arc::clone(&state),
                shutdown_tx: shutdown_tx.clone(),
                phase_rx: phase_rx.clone(),
            };

            let handle = std::thread::Builder::new()
                .name(format!("helios-w{worker_id}"))
                .spawn(move || {
                    let (rt, pinned) = match start_worker(cpu) {
                        Ok((rt, pinned)) => (Some(rt), Ok(pinned)),
                        Err(e) => (None, Err(e)),
                    };
                    let _ = ready_tx.send((worker_id, pinned));
                    drop(ready_tx);
                    let Some(rt) = rt else { return };
                    let _ctx_guard = crate::runtime::enter_worker_context(worker_id, num_workers);
                    worker.run(rt);
                })
                .map_err(|e| {
                    ProxyError::Internal(format!("failed spawning worker thread {worker_id}: {e}"))
                })?;
            handles.push(handle);
        }
        drop(ready_tx);

        // An early return drops `senders`, which ends the workers that did
        // start.
        let mut pinned: Vec<(usize, usize)> = Vec::new();
        for _ in 0..num_workers {
            match ready_rx.recv() {
                Ok((worker_id, Ok(cpu))) => pinned.extend(cpu.map(|cpu| (worker_id, cpu))),
                Ok((worker_id, Err(e))) => {
                    return Err(ProxyError::Internal(format!(
                        "worker {worker_id} could not start its event loop: {e}"
                    )))
                }
                Err(_) => {
                    return Err(ProxyError::Internal(
                        "a worker ended before its event loop started".to_string(),
                    ))
                }
            }
        }
        pinned.sort_unstable();
        let pinned_cores: Vec<usize> = pinned.into_iter().map(|(_, cpu)| cpu).collect();
        if !cpus.is_empty() && pinned_cores.len() < num_workers {
            tracing::warn!(
                pinned = pinned_cores.len(),
                workers = num_workers,
                "[runtime] pin_cores: not every worker could be pinned to a CPU (unsupported platform, or sched_setaffinity refused)"
            );
        }

        let dispatcher = Arc::new(TpcDispatcher {
            load_tracker: Arc::clone(&load_tracker),
            senders,
        });
        let acceptor = TpcAcceptor::new(std_listener, dispatcher)?;

        Ok(Self {
            acceptor,
            load_tracker,
            pinned_cores,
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

/// Pin the current thread to `cpu` and build its event loop. Returns the loop
/// and the CPU the thread is pinned to (`None`: none asked for, or refused,
/// which only costs locality).
fn start_worker(cpu: Option<usize>) -> std::io::Result<(tokio::runtime::Runtime, Option<usize>)> {
    let mut builder = tokio::runtime::Builder::new_current_thread();
    builder.enable_all();
    let affinity = cpu.and_then(|_| crate::runtime::CpuAffinity::current());
    let pinned = cpu.filter(|&cpu| match crate::runtime::pin_current_thread(cpu) {
        Ok(()) => true,
        Err(e) => {
            tracing::debug!(cpu, error = %e, "worker not pinned");
            false
        }
    });
    if let Some(affinity) = affinity {
        // The loop's blocking threads (file reads, compression) would inherit
        // the worker's one CPU and compete with it there.
        builder.on_thread_start(move || affinity.restore());
    }
    Ok((builder.build()?, pinned))
}

/// What one worker thread serves its connections with.
struct Worker {
    id: usize,
    rx: mpsc::UnboundedReceiver<AcceptedConn>,
    load_tracker: Arc<WorkerLoadTracker>,
    flush_interval: Duration,
    state: Arc<ServerState>,
    shutdown_tx: broadcast::Sender<()>,
    phase_rx: watch::Receiver<WorkerPhase>,
}

impl Worker {
    /// Serve the connections dispatched to this worker until the server exits.
    fn run(self, rt: tokio::runtime::Runtime) {
        tokio::task::LocalSet::new().block_on(&rt, self.serve());
        // A name lookup still running on a blocking thread cannot be stopped,
        // and nothing waits for its answer any more: neither does the exit.
        rt.shutdown_background();
    }

    async fn serve(self) {
        let Worker {
            id: worker_id,
            mut rx,
            load_tracker,
            flush_interval,
            state,
            shutdown_tx,
            mut phase_rx,
        } = self;
        let mut flush_iv = tokio::time::interval(flush_interval);
        flush_iv.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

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
                _ = flush_iv.tick() => flush_to(&state.metrics),
            }
        }

        flush_to(&state.metrics);
        #[cfg(feature = "pool-modes")]
        if let Some(pool) = state.backend_pool.as_ref() {
            pool.drain_worker(worker_id);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn dispatcher(workers: usize) -> (TpcDispatcher, Vec<mpsc::UnboundedReceiver<AcceptedConn>>) {
        let (senders, receivers) = (0..workers).map(|_| mpsc::unbounded_channel()).unzip();
        let load_tracker = WorkerLoadTracker::new(workers);
        let dispatcher = TpcDispatcher {
            load_tracker,
            senders,
        };
        (dispatcher, receivers)
    }

    /// A client is not lost because the worker chosen for it is gone, and the
    /// gone worker, which has the fewest connections, is not chosen again.
    #[test]
    fn a_stopped_worker_costs_no_client() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let (dispatcher, mut receivers) = dispatcher(2);
        drop(receivers.remove(0));
        for _ in 0..5 {
            let client = std::net::TcpStream::connect(addr).unwrap();
            dispatcher.dispatch(client, addr);
        }
        let mut served = 0;
        while receivers[0].try_recv().is_ok() {
            served += 1;
        }
        assert_eq!(served, 5);
        assert_eq!(dispatcher.load_tracker.snapshot().0, vec![0, 5]);
    }

    /// Work a pinned worker hands to its blocking threads may run on every CPU
    /// the process has.
    #[cfg(target_os = "linux")]
    #[test]
    fn blocking_threads_of_a_pinned_worker_are_not_pinned() {
        std::thread::spawn(|| {
            let all = crate::runtime::allowed_cpus_physical_first();
            let (rt, pinned) = start_worker(Some(all[0])).unwrap();
            assert_eq!(pinned, Some(all[0]));
            rt.block_on(async {
                let blocking =
                    tokio::task::spawn_blocking(crate::runtime::allowed_cpus_physical_first)
                        .await
                        .unwrap();
                assert_eq!(blocking, all);
                // The event loop itself stays where it was put.
                assert_eq!(crate::runtime::allowed_cpus_physical_first(), [all[0]]);
            });
        })
        .join()
        .unwrap();
    }
}
