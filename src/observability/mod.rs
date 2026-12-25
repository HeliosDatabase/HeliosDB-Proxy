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

use std::sync::{Arc, OnceLock};

use crate::config::ObservabilityConfig;
use layer::{RequestSpan, Tracer};
use otlp::OtlpExporter;

/// The process-wide tracer, set at startup when tracing is enabled.
static TRACER: OnceLock<Tracer> = OnceLock::new();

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
    if cfg.enabled && TRACER.get().is_none() {
        let _ = TRACER.set(start(cfg)?);
    }
    Ok(())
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
}

#[cfg(test)]
impl TestTracing {
    pub(crate) fn start(sample_ratio: f64, propagate_traceparent: bool) -> Self {
        let cfg = ObservabilityConfig {
            enabled: true,
            otlp_endpoint: Some("http://127.0.0.1/v1/traces".to_string()),
            sample_ratio,
            propagate_traceparent,
            ..Default::default()
        };
        let exporter = Arc::new(OtlpExporter::new(&cfg).unwrap());
        TEST_TRACER.set(Some(Tracer::new(Arc::clone(&exporter), &cfg)));
        Self { exporter }
    }

    /// A span of this tracer.
    pub(crate) fn span(&self, headers: &[String]) -> RequestSpan {
        request_span("http_gateway.sql", headers).expect("tracing is on")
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
        let mut out = String::new();
        write_prometheus(&mut out);
        assert!(out.contains("heliosdb_proxy_otlp_exported_spans_total"));
        assert!(out.contains("heliosdb_proxy_otlp_dropped_spans_total"));
        assert!(out.contains("heliosdb_proxy_otlp_export_failures_total"));
        assert!(out.contains("heliosdb_proxy_otlp_queued_spans"));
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
