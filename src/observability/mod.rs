//! Opt-in OpenTelemetry OTLP/HTTP JSON tracing and W3C `traceparent`
//! propagation (`--features observability`, `[observability]`).
//!
//! Each HTTP `/sql`, GraphQL and MCP gateway request has one span
//! ([`layer::RequestSpan`]), exported in batches by [`otlp::OtlpExporter`].
//!
//! Spans are recorded directly, not through `tracing`. A `tracing` layer sees
//! only the spans the log filter lets through, so `--log-level warn` would end
//! the export; and a subscriber with a second layer that wants what the filter
//! refuses makes `tracing` ask about a disabled callsite each time it is
//! reached, where it otherwise caches `Interest::never` once.
//!
//! No new Cargo dependencies: built over the existing `reqwest` (rustls-tls)
//! and `serde_json` crates. With `[observability] enabled = false` (the
//! default) a request costs one atomic load, and no exporter task is spawned.

pub mod layer;
pub mod otlp;
pub mod traceparent;

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use parking_lot::RwLock;

use crate::config::ObservabilityConfig;
use layer::{ClientSpan, RequestSpan, Tracer};
use otlp::OtlpExporter;

/// Maximum distinct node or shard labels tracked before folding into `"_other"`.
const MAX_TIMING_LABELS: usize = 256;

/// Overflow bucket label used once `MAX_TIMING_LABELS` distinct labels exist.
const OTHER_TIMING_LABEL: &str = "_other";

/// Per-node or per-shard statement timing counters.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, serde::Serialize)]
pub struct StatementTiming {
    pub count: u64,
    pub errors: u64,
    pub duration_micros_total: u64,
}

/// Bounded-cardinality registry of per-node and per-shard statement timings.
#[derive(Debug, Default)]
pub struct TimingRegistry {
    nodes: RwLock<BTreeMap<String, StatementTiming>>,
    shards: RwLock<BTreeMap<String, StatementTiming>>,
}

impl TimingRegistry {
    /// Create an empty registry.
    pub fn new() -> Self {
        Self::default()
    }

    fn record_into(
        map: &RwLock<BTreeMap<String, StatementTiming>>,
        label: &str,
        duration: Duration,
        is_error: bool,
    ) {
        if label.is_empty() {
            return;
        }
        let micros = u64::try_from(duration.as_micros()).unwrap_or(u64::MAX);
        // Fast path: existing label updates under write lock without cloning `label`.
        let mut guard = map.write();
        if let Some(entry) = guard.get_mut(label) {
            entry.count = entry.count.saturating_add(1);
            entry.duration_micros_total = entry.duration_micros_total.saturating_add(micros);
            if is_error {
                entry.errors = entry.errors.saturating_add(1);
            }
            return;
        }
        let key = if guard.len() >= MAX_TIMING_LABELS {
            OTHER_TIMING_LABEL.to_string()
        } else {
            label.to_string()
        };
        let entry = guard.entry(key).or_default();
        entry.count = entry.count.saturating_add(1);
        entry.duration_micros_total = entry.duration_micros_total.saturating_add(micros);
        if is_error {
            entry.errors = entry.errors.saturating_add(1);
        }
    }

    /// Record one statement timing against a backend node label.
    pub fn record_node(&self, node: &str, duration: Duration, is_error: bool) {
        Self::record_into(&self.nodes, node, duration, is_error);
    }

    /// Record one statement timing against a shard label.
    pub fn record_shard(&self, shard: &str, duration: Duration, is_error: bool) {
        Self::record_into(&self.shards, shard, duration, is_error);
    }

    /// Snapshot per-node and per-shard timings.
    pub fn snapshot(
        &self,
    ) -> (
        BTreeMap<String, StatementTiming>,
        BTreeMap<String, StatementTiming>,
    ) {
        (self.nodes.read().clone(), self.shards.read().clone())
    }
}

/// The process-wide tracer, set at startup when tracing is enabled.
static TRACER: OnceLock<Tracer> = OnceLock::new();

/// Whether PG-wire client/shard spans (`pg.query`, `pg.scatter`) are enabled
/// (`[observability] trace_pg_wire = true`, default `false`).
static PG_WIRE_TRACING_ENABLED: AtomicBool = AtomicBool::new(false);

/// Lazily initialized per-node/per-shard timing registry.
static TIMINGS: OnceLock<TimingRegistry> = OnceLock::new();

/// Record statement timing for `node` (allocates nothing once the label is known).
#[inline]
pub fn record_node_timing(node: &str, duration: Duration, is_error: bool) {
    TIMINGS
        .get_or_init(TimingRegistry::new)
        .record_node(node, duration, is_error);
}

/// Record statement timing for `shard` (allocates nothing once the label is known).
#[inline]
pub fn record_shard_timing(shard: &str, duration: Duration, is_error: bool) {
    TIMINGS
        .get_or_init(TimingRegistry::new)
        .record_shard(shard, duration, is_error);
}

/// Snapshot current per-node and per-shard statement timings.
pub fn timing_snapshot() -> (
    BTreeMap<String, StatementTiming>,
    BTreeMap<String, StatementTiming>,
) {
    TIMINGS
        .get()
        .map(TimingRegistry::snapshot)
        .unwrap_or_default()
}

/// Snapshot exposed on `GET /metrics` and `/metrics/prometheus`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
pub struct ObservabilityStats {
    pub enabled: bool,
    pub propagate_traceparent: bool,
    pub endpoint_configured: bool,
    pub exported_spans: u64,
    pub dropped_spans: u64,
    pub export_failures: u64,
    pub queued_spans: usize,
}

/// Start tracing by validated config; a no-op when `cfg.enabled` is `false`.
/// Must be called inside a Tokio runtime, which runs the export task.
pub fn install_config(cfg: &ObservabilityConfig) -> crate::Result<()> {
    PG_WIRE_TRACING_ENABLED.store(cfg.enabled && cfg.trace_pg_wire, Ordering::Relaxed);
    if cfg.enabled && TRACER.get().is_none() {
        let _ = TRACER.set(start(cfg)?);
    }
    Ok(())
}

/// Enable or disable PG-wire client/shard span emission (`[observability] trace_pg_wire`).
#[inline]
pub fn set_pg_wire_tracing_enabled(enabled: bool) {
    PG_WIRE_TRACING_ENABLED.store(enabled, Ordering::Relaxed);
}

/// Start the exporter, and log whether spans will leave the process.
fn start(cfg: &ObservabilityConfig) -> crate::Result<Tracer> {
    let exporter = Arc::new(OtlpExporter::new(cfg)?);
    exporter.spawn_background();
    match exporter.endpoint() {
        Some(endpoint) => {
            tracing::info!(
                target: "helios::observability",
                service = %cfg.service_name,
                propagate_traceparent = cfg.propagate_traceparent,
                sample_ratio = cfg.sample_ratio,
                "observability tracing active"
            );
            if endpoint.path() == "/" {
                tracing::warn!(
                    target: "helios::observability",
                    "observability.otlp_endpoint has no path and is used as given; \
                     OTLP/HTTP collectors usually take traces at /v1/traces"
                );
            }
        }
        None => tracing::warn!(
            target: "helios::observability",
            "observability.enabled = true but observability.otlp_endpoint is not set: \
             no trace spans are exported"
        ),
    }
    Ok(Tracer::new(exporter, cfg))
}

/// Export the spans still queued at exit, within one `export_timeout_ms`.
pub async fn shutdown() {
    if let Some(tracer) = TRACER.get() {
        tracer.exporter().shutdown().await;
    }
}

/// Start the span `name` of a gateway request that arrived with the HTTP
/// header lines `headers`; `None` while tracing is off.
#[inline]
pub fn request_span(name: &'static str, headers: &[String]) -> Option<RequestSpan> {
    #[cfg(test)]
    if let Some(span) =
        TEST_TRACER.with_borrow(|t| t.as_ref().map(|t| t.request_span(name, headers)))
    {
        return Some(span);
    }
    TRACER.get().map(|t| t.request_span(name, headers))
}

/// Whether OTLP tracing is currently active (single cheap check, zero allocations).
#[inline]
pub fn is_tracing_active() -> bool {
    #[cfg(test)]
    if TEST_TRACER.with_borrow(|t| t.is_some()) {
        return true;
    }
    TRACER.get().is_some()
}

/// Whether PG-wire client/shard span emission is active (requires both
/// `[observability] enabled = true` and `trace_pg_wire = true`).
#[inline]
pub fn is_pg_wire_tracing_active() -> bool {
    #[cfg(test)]
    if let Some(enabled) = TEST_PG_WIRE_ENABLED.with_borrow(|v| *v) {
        return is_tracing_active() && enabled;
    }
    TRACER.get().is_some() && PG_WIRE_TRACING_ENABLED.load(Ordering::Relaxed)
}

/// Start a PG-wire client span for a statement routed to `node` (and optional
/// `shard`). Zero-allocation `None` fast-path when tracing or `trace_pg_wire` is off.
#[inline]
pub fn pg_client_span(
    operation: &'static str,
    sql: &str,
    node: &str,
    shard: Option<&str>,
) -> Option<ClientSpan> {
    if !is_pg_wire_tracing_active() {
        return None;
    }
    #[cfg(test)]
    if let Some(span) = TEST_TRACER.with_borrow(|t| {
        t.as_ref()
            .map(|t| t.pg_client_span(operation, sql, node, shard))
    }) {
        return Some(span);
    }
    TRACER
        .get()
        .map(|t| t.pg_client_span(operation, sql, node, shard))
}

/// Snapshot current observability runtime counters.
pub fn metrics_snapshot() -> ObservabilityStats {
    let tracer = TRACER.get();
    let stats = tracer.map(|t| t.exporter().stats()).unwrap_or_default();
    ObservabilityStats {
        enabled: tracer.is_some(),
        propagate_traceparent: tracer.is_some_and(Tracer::propagates),
        endpoint_configured: stats.endpoint_configured,
        exported_spans: stats.exported_spans,
        dropped_spans: stats.dropped_spans,
        export_failures: stats.export_failures,
        queued_spans: stats.queued_spans,
    }
}

/// Append observability counters to a Prometheus text exposition buffer.
pub fn write_prometheus(out: &mut String) {
    use std::fmt::Write as _;
    let s = metrics_snapshot();
    let _ = writeln!(
        out,
        "# HELP heliosdb_proxy_observability_enabled Whether opt-in OTLP observability tracing is enabled\n\
         # TYPE heliosdb_proxy_observability_enabled gauge\n\
         heliosdb_proxy_observability_enabled {}\n\
         # HELP heliosdb_proxy_otlp_exported_spans_total Total spans exported via OTLP/HTTP JSON\n\
         # TYPE heliosdb_proxy_otlp_exported_spans_total counter\n\
         heliosdb_proxy_otlp_exported_spans_total {}\n\
         # HELP heliosdb_proxy_otlp_dropped_spans_total Total sampled spans not exported: queue full, export failed, rejected by the collector, or left over at shutdown\n\
         # TYPE heliosdb_proxy_otlp_dropped_spans_total counter\n\
         heliosdb_proxy_otlp_dropped_spans_total {}\n\
         # HELP heliosdb_proxy_otlp_export_failures_total Total failed OTLP/HTTP JSON batch exports\n\
         # TYPE heliosdb_proxy_otlp_export_failures_total counter\n\
         heliosdb_proxy_otlp_export_failures_total {}\n\
         # HELP heliosdb_proxy_otlp_queued_spans Current spans waiting in the OTLP export queue\n\
         # TYPE heliosdb_proxy_otlp_queued_spans gauge\n\
         heliosdb_proxy_otlp_queued_spans {}",
        u8::from(s.enabled),
        s.exported_spans,
        s.dropped_spans,
        s.export_failures,
        s.queued_spans
    );
    let (nodes, shards) = timing_snapshot();
    if !nodes.is_empty() {
        let _ = writeln!(
            out,
            "# HELP heliosdb_proxy_node_statements_total Total statements timed per backend node\n\
             # TYPE heliosdb_proxy_node_statements_total counter\n\
             # HELP heliosdb_proxy_node_statement_duration_micros_total Total statement duration in microseconds per backend node\n\
             # TYPE heliosdb_proxy_node_statement_duration_micros_total counter\n\
             # HELP heliosdb_proxy_node_statement_errors_total Total failed statements timed per backend node\n\
             # TYPE heliosdb_proxy_node_statement_errors_total counter"
        );
        for (node, t) in &nodes {
            let escaped = escape_prom_label(node);
            let _ = writeln!(
                out,
                "heliosdb_proxy_node_statements_total{{node=\"{escaped}\"}} {}\n\
                 heliosdb_proxy_node_statement_duration_micros_total{{node=\"{escaped}\"}} {}\n\
                 heliosdb_proxy_node_statement_errors_total{{node=\"{escaped}\"}} {}",
                t.count, t.duration_micros_total, t.errors
            );
        }
    }
    if !shards.is_empty() {
        let _ = writeln!(
            out,
            "# HELP heliosdb_proxy_shard_statements_total Total statements timed per shard\n\
             # TYPE heliosdb_proxy_shard_statements_total counter\n\
             # HELP heliosdb_proxy_shard_statement_duration_micros_total Total statement duration in microseconds per shard\n\
             # TYPE heliosdb_proxy_shard_statement_duration_micros_total counter\n\
             # HELP heliosdb_proxy_shard_statement_errors_total Total failed statements timed per shard\n\
             # TYPE heliosdb_proxy_shard_statement_errors_total counter"
        );
        for (shard, t) in &shards {
            let escaped = escape_prom_label(shard);
            let _ = writeln!(
                out,
                "heliosdb_proxy_shard_statements_total{{shard=\"{escaped}\"}} {}\n\
                 heliosdb_proxy_shard_statement_duration_micros_total{{shard=\"{escaped}\"}} {}\n\
                 heliosdb_proxy_shard_statement_errors_total{{shard=\"{escaped}\"}} {}",
                t.count, t.duration_micros_total, t.errors
            );
        }
    }
}

fn escape_prom_label(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for ch in s.chars() {
        match ch {
            '\\' => out.push_str("\\\\"),
            '"' => out.push_str("\\\""),
            '\n' => out.push_str("\\n"),
            _ => out.push(ch),
        }
    }
    out
}

/// A tracer for the gateways that run on this test's thread. Its spans stay in
/// the queue: nothing exports them.
#[cfg(test)]
pub(crate) struct TestTracing {
    exporter: Arc<OtlpExporter>,
}

#[cfg(test)]
thread_local! {
    static TEST_TRACER: std::cell::RefCell<Option<Tracer>> =
        const { std::cell::RefCell::new(None) };
    static TEST_PG_WIRE_ENABLED: std::cell::RefCell<Option<bool>> =
        const { std::cell::RefCell::new(None) };
}

#[cfg(test)]
impl TestTracing {
    pub(crate) fn start(sample_ratio: f64, propagate_traceparent: bool) -> Self {
        Self::start_with_pg_wire(sample_ratio, propagate_traceparent, true)
    }

    pub(crate) fn start_with_pg_wire(
        sample_ratio: f64,
        propagate_traceparent: bool,
        trace_pg_wire: bool,
    ) -> Self {
        let cfg = ObservabilityConfig {
            enabled: true,
            otlp_endpoint: Some("http://127.0.0.1/v1/traces".to_string()),
            sample_ratio,
            propagate_traceparent,
            trace_pg_wire,
            ..Default::default()
        };
        let exporter = Arc::new(OtlpExporter::new(&cfg).unwrap());
        TEST_TRACER.set(Some(Tracer::new(Arc::clone(&exporter), &cfg)));
        TEST_PG_WIRE_ENABLED.set(Some(trace_pg_wire));
        Self { exporter }
    }

    /// A span of this tracer.
    pub(crate) fn span(&self, headers: &[String]) -> RequestSpan {
        request_span("http_gateway.sql", headers).expect("tracing is on")
    }

    /// A PG-wire client span of this tracer.
    pub(crate) fn pg_span(
        &self,
        operation: &'static str,
        sql: &str,
        node: &str,
        shard: Option<&str>,
    ) -> ClientSpan {
        pg_client_span(operation, sql, node, shard).expect("tracing is on")
    }

    /// Take the spans recorded so far.
    pub(crate) fn spans(&self) -> Vec<otlp::SpanRecord> {
        self.exporter.drain_batch()
    }
}

#[cfg(test)]
impl Drop for TestTracing {
    fn drop(&mut self) {
        TEST_TRACER.set(None);
        TEST_PG_WIRE_ENABLED.set(None);
    }
}

/// The log lines this module's exporter writes on this thread (tests).
#[cfg(test)]
#[derive(Clone, Default)]
pub(crate) struct CapturedLog(Arc<parking_lot::Mutex<Vec<u8>>>);

#[cfg(test)]
impl CapturedLog {
    /// Capture until the guard is dropped, at every level.
    pub(crate) fn start() -> (Self, (tracing::Dispatch, tracing::subscriber::DefaultGuard)) {
        // While a process has one subscriber, `tracing` asks only the thread
        // that reaches a callsite first whether it is wanted, so another test
        // could switch it off for this one. With two, it asks both.
        let silent = tracing::Dispatch::new(tracing::subscriber::NoSubscriber::default());
        let log = Self::default();
        let writer = log.clone();
        let subscriber = tracing_subscriber::fmt()
            .with_max_level(tracing::Level::TRACE)
            .with_ansi(false)
            .with_writer(move || writer.clone())
            .finish();
        let guard = tracing::subscriber::set_default(subscriber);
        (log, (silent, guard))
    }

    /// The lines written so far, without other crates' own.
    pub(crate) fn lines(&self) -> Vec<String> {
        String::from_utf8_lossy(&self.0.lock())
            .lines()
            .filter(|line| line.contains("helios::observability"))
            .map(str::to_string)
            .collect()
    }
}

#[cfg(test)]
impl std::io::Write for CapturedLog {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn disabled_by_default_has_clean_stats() {
        assert!(!metrics_snapshot().enabled);
        assert!(request_span("http_gateway.sql", &[]).is_none());
        assert!(pg_client_span("pg.query", "SELECT 1", "127.0.0.1:5432", None).is_none());
        let mut out = String::new();
        write_prometheus(&mut out);
        assert!(out.contains("heliosdb_proxy_otlp_exported_spans_total"));
        assert!(out.contains("heliosdb_proxy_otlp_dropped_spans_total"));
        assert!(out.contains("heliosdb_proxy_otlp_export_failures_total"));
        assert!(out.contains("heliosdb_proxy_otlp_queued_spans"));
    }

    #[test]
    fn timing_registry_tracks_per_node_shard_and_bounds_cardinality() {
        let reg = TimingRegistry::new();
        reg.record_node("n1:5432", Duration::from_micros(120), false);
        reg.record_node("n1:5432", Duration::from_micros(80), true);
        reg.record_shard("s0", Duration::from_micros(45), false);
        for i in 0..(MAX_TIMING_LABELS + 10) {
            reg.record_node(
                &format!("ephemeral-{i}:5432"),
                Duration::from_micros(1),
                false,
            );
        }
        let (nodes, shards) = reg.snapshot();
        assert_eq!(nodes["n1:5432"].count, 2);
        assert_eq!(nodes["n1:5432"].errors, 1);
        assert_eq!(nodes["n1:5432"].duration_micros_total, 200);
        assert_eq!(shards["s0"].count, 1);
        assert_eq!(shards["s0"].duration_micros_total, 45);
        assert_eq!(nodes.len(), MAX_TIMING_LABELS + 1);
        assert_eq!(nodes[OTHER_TIMING_LABEL].count, 11);
    }

    #[test]
    fn disabled_install_is_noop() {
        let cfg = ObservabilityConfig::default();
        assert!(!cfg.enabled);
        assert!(install_config(&cfg).is_ok());
        assert!(!metrics_snapshot().enabled);
    }

    /// Enabled, but with nowhere to send spans (or to an address collectors do
    /// not usually take them at): said once, at warn level.
    #[tokio::test]
    async fn start_warns_when_spans_would_not_arrive() {
        for (endpoint, levels, text) in [
            (None, &["WARN"][..], "otlp_endpoint is not set"),
            (
                Some("http://127.0.0.1:4318"),
                &["INFO", "WARN"][..],
                "/v1/traces",
            ),
            (
                Some("http://127.0.0.1:4318/v1/traces"),
                &["INFO"][..],
                "observability tracing active",
            ),
        ] {
            let cfg = ObservabilityConfig {
                enabled: true,
                otlp_endpoint: endpoint.map(str::to_string),
                ..Default::default()
            };
            let (log, _guard) = CapturedLog::start();
            start(&cfg).unwrap();
            let lines = log.lines();
            assert_eq!(lines.len(), levels.len(), "{endpoint:?}: {lines:?}");
            for (line, level) in lines.iter().zip(levels) {
                assert!(line.contains(level), "{endpoint:?}: {line}");
            }
            assert!(lines[lines.len() - 1].contains(text), "{lines:?}");
        }
    }
}
