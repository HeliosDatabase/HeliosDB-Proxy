//! Opt-in OpenTelemetry OTLP/HTTP JSON tracing and W3C `traceparent`
//! propagation (`--features observability`, `[observability]`).
//!
//! Zero new Cargo dependencies: built over the existing `reqwest` (rustls-tls),
//! `serde_json`, `tracing`, and `tracing-subscriber` crates. When
//! `[observability] enabled = false` (the default), every hot-path check is a
//! single relaxed atomic load and no exporter task is spawned.

pub mod layer;
pub mod otlp;
pub mod traceparent;

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};

use crate::config::ObservabilityConfig;
use layer::OtlpTracingLayer;
use otlp::{ExporterStats, OtlpExporter};
use traceparent::TraceContext;

/// Process-wide observability runtime handle.
struct Runtime {
    exporter: Arc<OtlpExporter>,
    layer: OtlpTracingLayer,
}

static ENABLED: AtomicBool = AtomicBool::new(false);
static PROPAGATE_TRACEPARENT: AtomicBool = AtomicBool::new(false);
static LAYER: OnceLock<OtlpTracingLayer> = OnceLock::new();
static RUNTIME: OnceLock<Runtime> = OnceLock::new();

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

/// Return the shared dormant/active [`OtlpTracingLayer`] to register once on
/// the process `tracing_subscriber` registry.
pub fn global_layer() -> OtlpTracingLayer {
    LAYER.get_or_init(OtlpTracingLayer::new).clone()
}

/// Fast-path check for whether `[observability] enabled = true` is active.
#[inline]
pub fn is_enabled() -> bool {
    ENABLED.load(Ordering::Relaxed)
}

/// Fast-path check for whether W3C `traceparent` extraction/echo is active.
#[inline]
pub fn propagates_traceparent() -> bool {
    ENABLED.load(Ordering::Relaxed) && PROPAGATE_TRACEPARENT.load(Ordering::Relaxed)
}

/// Activate the OTLP/HTTP JSON exporter and tracing layer from validated config.
///
/// No-op when `cfg.enabled` is `false`. Must be called inside a Tokio runtime
/// so the periodic batch flush task can be spawned when an endpoint is set.
pub fn install_config(cfg: &ObservabilityConfig) -> crate::Result<()> {
    if !cfg.enabled {
        return Ok(());
    }
    let exporter = Arc::new(
        OtlpExporter::new(cfg)
            .map_err(|e| crate::ProxyError::Config(format!("observability init failed: {e}")))?,
    );
    let layer = global_layer();
    layer.activate(Arc::clone(&exporter), cfg.sample_ratio);
    let _ = exporter.spawn_background();
    PROPAGATE_TRACEPARENT.store(cfg.propagate_traceparent, Ordering::Release);
    let _ = RUNTIME.set(Runtime { exporter, layer });
    ENABLED.store(true, Ordering::Release);
    tracing::info!(
        target: "helios::observability",
        service = %cfg.service_name,
        endpoint_configured = cfg.otlp_endpoint.is_some(),
        propagate_traceparent = cfg.propagate_traceparent,
        sample_ratio = cfg.sample_ratio,
        "observability tracing active"
    );
    Ok(())
}

/// Flush pending spans on graceful shutdown.
pub async fn shutdown() {
    if let Some(rt) = RUNTIME.get() {
        rt.exporter.shutdown().await;
    }
}

/// Extract inbound W3C `traceparent` (HTTP header first, then optional SQL
/// comment) and return `(inbound_header_for_span, outbound_traceparent_header)`
/// when observability trace propagation is enabled.
///
/// Returns `None` immediately (single relaxed load) when disabled.
pub fn prepare_gateway_trace(headers: &[String], sql: Option<&str>) -> Option<(String, String)> {
    if !propagates_traceparent() {
        return None;
    }
    let inbound = TraceContext::extract_from_http_headers(headers)
        .or_else(|| sql.and_then(TraceContext::extract_from_sql))
        .unwrap_or_else(|| TraceContext::new_root(true));
    let response_tp = inbound.child(None).to_header_value();
    Some((inbound.to_header_value(), response_tp))
}

/// Format an extra HTTP response header block (`traceparent: ...\r\n`) from a
/// prepared outbound W3C traceparent value.
#[inline]
pub fn traceparent_response_header(tp: Option<&str>) -> String {
    match tp {
        Some(v) => format!("traceparent: {v}\r\n"),
        None => String::new(),
    }
}

/// Snapshot current observability runtime counters.
pub fn metrics_snapshot() -> ObservabilityStats {
    let stats = RUNTIME
        .get()
        .map(|rt| rt.exporter.stats())
        .unwrap_or(ExporterStats {
            endpoint_configured: false,
            exported_spans: 0,
            dropped_spans: 0,
            export_failures: 0,
            queued_spans: 0,
        });
    ObservabilityStats {
        enabled: is_enabled(),
        propagate_traceparent: propagates_traceparent(),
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
         # HELP heliosdb_proxy_otlp_dropped_spans_total Total spans dropped because the export queue was full\n\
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

/// Whether the global tracing layer has been activated (for diagnostics/tests).
pub fn layer_is_active() -> bool {
    RUNTIME.get().is_some_and(|rt| rt.layer.is_active())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn disabled_by_default_has_clean_stats() {
        let s = metrics_snapshot();
        assert_eq!(s.enabled, is_enabled());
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
    }
}
