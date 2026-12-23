//! `tracing_subscriber::Layer` forwarding spans to [`OtlpExporter`].
//!
//! When disabled (default), [`OtlpTracingLayer::enabled`] returns `false` on a
//! single relaxed atomic load so the tracing hot path performs zero span
//! allocation, zero field visitation, and zero locking.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};

use tracing::field::{Field, Visit};
use tracing::span::{Attributes, Id, Record};
use tracing::{Level, Subscriber};
use tracing_subscriber::layer::Context;
use tracing_subscriber::registry::LookupSpan;
use tracing_subscriber::Layer;

use super::otlp::{
    unix_time_nanos, AttributeValue, OtlpExporter, SpanKind, SpanRecord, StatusCode,
};
use super::traceparent::TraceContext;

/// Per-span state stored inside `tracing_subscriber`'s span extensions.
struct SpanState {
    trace_id: [u8; 16],
    span_id: [u8; 8],
    parent_span_id: Option<[u8; 8]>,
    sampled: bool,
    start_time_unix_nano: u64,
    attributes: Vec<(String, AttributeValue)>,
    status_code: StatusCode,
    status_message: Option<String>,
}

/// Active exporter configuration installed at startup (at most once).
struct ActiveExporter {
    exporter: Arc<OtlpExporter>,
    sample_threshold: u64,
}

/// Dynamic `tracing-subscriber` layer that stays inert until activated by
/// [`OtlpTracingLayer::activate`].
#[derive(Clone, Default)]
pub struct OtlpTracingLayer {
    active: Arc<AtomicBool>,
    state: Arc<OnceLock<ActiveExporter>>,
}

impl OtlpTracingLayer {
    /// Create a dormant layer with zero hot-path overhead.
    pub fn new() -> Self {
        Self::default()
    }

    /// Create an already-activated layer (useful in scoped unit tests).
    pub fn with_exporter(exporter: Arc<OtlpExporter>, sample_ratio: f64) -> Self {
        let layer = Self::new();
        layer.activate(exporter, sample_ratio);
        layer
    }

    /// Install the exporter and enable span capture. Idempotent after first call.
    pub fn activate(&self, exporter: Arc<OtlpExporter>, sample_ratio: f64) {
        let threshold = ratio_to_threshold(sample_ratio);
        let _ = self.state.set(ActiveExporter {
            exporter,
            sample_threshold: threshold,
        });
        self.active.store(true, Ordering::Release);
    }

    /// Whether span capture is currently active.
    #[inline]
    pub fn is_active(&self) -> bool {
        self.active.load(Ordering::Relaxed)
    }
}

/// Map `sample_ratio` in `[0.0, 1.0]` to a deterministic `u64` cutoff.
fn ratio_to_threshold(ratio: f64) -> u64 {
    if !ratio.is_finite() || ratio <= 0.0 {
        0
    } else if ratio >= 1.0 {
        u64::MAX
    } else {
        (ratio * (u64::MAX as f64)) as u64
    }
}

/// Deterministically decide head sampling from a 16-byte `trace_id`.
fn should_sample(trace_id: &[u8; 16], threshold: u64) -> bool {
    if threshold == u64::MAX {
        return true;
    }
    if threshold == 0 {
        return false;
    }
    let mut hi = [0u8; 8];
    hi.copy_from_slice(&trace_id[..8]);
    u64::from_be_bytes(hi) <= threshold
}

struct FieldVisitor<'a> {
    traceparent: &'a mut Option<TraceContext>,
    attrs: &'a mut Vec<(String, AttributeValue)>,
    status_code: &'a mut StatusCode,
    status_message: &'a mut Option<String>,
}

impl FieldVisitor<'_> {
    fn record_error_if_named(&mut self, name: &str, msg: &str) {
        if name == "error" || name == "otel.status_message" {
            *self.status_code = StatusCode::Error;
            *self.status_message = Some(msg.to_string());
        }
    }
}

impl Visit for FieldVisitor<'_> {
    fn record_str(&mut self, field: &Field, value: &str) {
        let name = field.name();
        if name == "traceparent" {
            if let Some(ctx) = TraceContext::parse(value) {
                *self.traceparent = Some(ctx);
            }
            return;
        }
        self.record_error_if_named(name, value);
        self.attrs
            .push((name.to_string(), AttributeValue::String(value.to_string())));
    }

    fn record_i64(&mut self, field: &Field, value: i64) {
        self.attrs
            .push((field.name().to_string(), AttributeValue::Int(value)));
    }

    fn record_u64(&mut self, field: &Field, value: u64) {
        let v = i64::try_from(value)
            .map(AttributeValue::Int)
            .unwrap_or_else(|_| AttributeValue::String(value.to_string()));
        self.attrs.push((field.name().to_string(), v));
    }

    fn record_f64(&mut self, field: &Field, value: f64) {
        self.attrs
            .push((field.name().to_string(), AttributeValue::Double(value)));
    }

    fn record_bool(&mut self, field: &Field, value: bool) {
        self.attrs
            .push((field.name().to_string(), AttributeValue::Bool(value)));
    }

    fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
        let name = field.name();
        let rendered = format!("{value:?}");
        if name == "traceparent" {
            let trimmed = rendered.trim_matches('"');
            if let Some(ctx) = TraceContext::parse(trimmed) {
                *self.traceparent = Some(ctx);
            }
            return;
        }
        self.record_error_if_named(name, &rendered);
        self.attrs
            .push((name.to_string(), AttributeValue::String(rendered)));
    }
}

impl<S> Layer<S> for OtlpTracingLayer
where
    S: Subscriber + for<'lookup> LookupSpan<'lookup>,
{
    fn on_new_span(&self, attrs: &Attributes<'_>, id: &Id, ctx: Context<'_, S>) {
        if !self.is_active() {
            return;
        }
        let Some(active) = self.state.get() else {
            return;
        };
        let Some(span) = ctx.span(id) else {
            return;
        };

        let mut inbound_tp = None;
        let mut attributes = Vec::new();
        let mut status_code = if *attrs.metadata().level() == Level::ERROR {
            StatusCode::Error
        } else {
            StatusCode::Unset
        };
        let mut status_message = None;
        let mut visitor = FieldVisitor {
            traceparent: &mut inbound_tp,
            attrs: &mut attributes,
            status_code: &mut status_code,
            status_message: &mut status_message,
        };
        attrs.record(&mut visitor);

        let (trace_id, span_id, parent_span_id, sampled) = if let Some(tp) = inbound_tp {
            let child = tp.child(None);
            let s = tp.is_sampled() || should_sample(&tp.trace_id, active.sample_threshold);
            (tp.trace_id, child.parent_id, Some(tp.parent_id), s)
        } else if let Some(parent_ext) = span.parent().and_then(|p| {
            p.extensions()
                .get::<SpanState>()
                .map(|ps| (ps.trace_id, ps.span_id, ps.sampled))
        }) {
            let root = TraceContext {
                version: 0,
                trace_id: parent_ext.0,
                parent_id: parent_ext.1,
                trace_flags: u8::from(parent_ext.2),
            };
            let child = root.child(None);
            (
                parent_ext.0,
                child.parent_id,
                Some(parent_ext.1),
                parent_ext.2,
            )
        } else {
            let root = TraceContext::new_root(false);
            let s = should_sample(&root.trace_id, active.sample_threshold);
            (root.trace_id, root.parent_id, None, s)
        };

        if !sampled {
            // Avoid retaining attribute allocations for unsampled spans.
            attributes.clear();
        }

        span.extensions_mut().insert(SpanState {
            trace_id,
            span_id,
            parent_span_id,
            sampled,
            start_time_unix_nano: unix_time_nanos(),
            attributes,
            status_code,
            status_message,
        });
    }

    fn on_record(&self, id: &Id, values: &Record<'_>, ctx: Context<'_, S>) {
        if !self.is_active() {
            return;
        }
        let Some(span) = ctx.span(id) else {
            return;
        };
        let mut exts = span.extensions_mut();
        let Some(state) = exts.get_mut::<SpanState>() else {
            return;
        };
        let mut inbound_tp = None;
        let mut visitor = FieldVisitor {
            traceparent: &mut inbound_tp,
            attrs: &mut state.attributes,
            status_code: &mut state.status_code,
            status_message: &mut state.status_message,
        };
        values.record(&mut visitor);
        if let Some(tp) = inbound_tp {
            state.trace_id = tp.trace_id;
            state.parent_span_id = Some(tp.parent_id);
        }
        if !state.sampled {
            state.attributes.clear();
        }
    }

    fn on_close(&self, id: Id, ctx: Context<'_, S>) {
        if !self.is_active() {
            return;
        }
        let Some(active) = self.state.get() else {
            return;
        };
        let Some(span) = ctx.span(&id) else {
            return;
        };
        let Some(state) = span.extensions_mut().remove::<SpanState>() else {
            return;
        };
        if !state.sampled {
            return;
        }
        let name = span.name().to_string();
        let kind = if name.starts_with("http_gateway.")
            || name.starts_with("graphql_gateway.")
            || name.starts_with("mcp.")
        {
            SpanKind::Server
        } else {
            SpanKind::Internal
        };
        active.exporter.enqueue(SpanRecord {
            trace_id: state.trace_id,
            span_id: state.span_id,
            parent_span_id: state.parent_span_id,
            name,
            kind,
            start_time_unix_nano: state.start_time_unix_nano,
            end_time_unix_nano: unix_time_nanos().max(state.start_time_unix_nano),
            attributes: state.attributes,
            status_code: state.status_code,
            status_message: state.status_message,
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::ObservabilityConfig;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;
    use tracing_subscriber::layer::SubscriberExt;

    #[tokio::test]
    async fn layer_links_child_span_to_inbound_traceparent() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut buf = vec![0u8; 16 * 1024];
            let mut data = Vec::new();
            loop {
                let n = sock.read(&mut buf).await.unwrap();
                if n == 0 {
                    break;
                }
                data.extend_from_slice(&buf[..n]);
                if let Some(pos) = data.windows(4).position(|w| w == b"\r\n\r\n") {
                    let head = String::from_utf8_lossy(&data[..pos]);
                    let len = head
                        .lines()
                        .find_map(|l| {
                            let (k, v) = l.split_once(':')?;
                            k.eq_ignore_ascii_case("content-length")
                                .then(|| v.trim().parse::<usize>().ok())
                                .flatten()
                        })
                        .unwrap_or(0);
                    if data.len() >= pos + 4 + len {
                        sock.write_all(
                            b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}",
                        )
                        .await
                        .unwrap();
                        return String::from_utf8(data[pos + 4..pos + 4 + len].to_vec()).unwrap();
                    }
                }
            }
            panic!("incomplete request");
        });

        let cfg = ObservabilityConfig {
            enabled: true,
            otlp_endpoint: Some(format!("http://{addr}/v1/traces")),
            sample_ratio: 1.0,
            max_queue_size: 16,
            max_batch_size: 16,
            export_interval_ms: 50,
            export_timeout_ms: 2000,
            ..Default::default()
        };
        let exporter = Arc::new(OtlpExporter::new(&cfg).unwrap());
        let layer = OtlpTracingLayer::with_exporter(Arc::clone(&exporter), 1.0);
        let subscriber = tracing_subscriber::registry().with(layer);

        let inbound = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";
        tracing::subscriber::with_default(subscriber, || {
            let parent =
                tracing::info_span!("http_gateway.sql", traceparent = inbound, tenant = "acme");
            let _pg = parent.enter();
            let child = tracing::info_span!("backend.query", rows = 3_i64);
            let _cg = child.enter();
        });

        exporter.flush_all().await;
        let body = server.await.unwrap();
        let json: serde_json::Value = serde_json::from_str(&body).unwrap();
        let spans = json["resourceSpans"][0]["scopeSpans"][0]["spans"]
            .as_array()
            .unwrap();
        assert_eq!(spans.len(), 2);
        let child = spans.iter().find(|s| s["name"] == "backend.query").unwrap();
        let parent = spans
            .iter()
            .find(|s| s["name"] == "http_gateway.sql")
            .unwrap();
        assert_eq!(parent["traceId"], "4bf92f3577b34da6a3ce929d0e0e4736");
        assert_eq!(parent["parentSpanId"], "00f067aa0ba902b7");
        assert_eq!(parent["kind"], 2);
        assert_eq!(child["traceId"], "4bf92f3577b34da6a3ce929d0e0e4736");
        assert_eq!(child["parentSpanId"], parent["spanId"]);
    }
}
