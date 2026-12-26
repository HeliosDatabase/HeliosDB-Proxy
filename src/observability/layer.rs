//! The layer between the gateways and the [`OtlpExporter`]: a [`Tracer`] starts
//! one [`RequestSpan`] per gateway request, which exports itself when it ends.

use std::borrow::Cow;
use std::sync::Arc;
use std::time::Instant;

use super::otlp::{
    unix_time_nanos, AttributeValue, OtlpExporter, SpanKind, SpanRecord, StatusCode,
};
use super::traceparent::TraceContext;
use crate::config::ObservabilityConfig;

/// Starts request spans: where they go, and which of them are exported.
#[derive(Debug)]
pub struct Tracer {
    exporter: Arc<OtlpExporter>,
    sample_threshold: u64,
    propagate: bool,
}

impl Tracer {
    /// A tracer that hands its spans to `exporter`, by `cfg`'s `sample_ratio`
    /// and `propagate_traceparent`.
    pub fn new(exporter: Arc<OtlpExporter>, cfg: &ObservabilityConfig) -> Self {
        Self {
            exporter,
            sample_threshold: ratio_to_threshold(cfg.sample_ratio),
            propagate: cfg.propagate_traceparent,
        }
    }

    /// The exporter the spans go to.
    pub fn exporter(&self) -> &OtlpExporter {
        &self.exporter
    }

    /// Whether inbound trace contexts are read and the span's is sent back.
    pub fn propagates(&self) -> bool {
        self.propagate
    }

    /// Start the span of a request that arrived with these HTTP header lines.
    ///
    /// Without an inbound `traceparent` the span is a root, and `sample_ratio`
    /// decides whether it is exported. With one it is a child of the caller's
    /// span, and the caller's sampled flag decides.
    pub fn request_span(&self, name: &'static str, headers: &[String]) -> RequestSpan {
        let mut context = TraceContext::new_root(false);
        context.trace_flags = should_sample(&context.trace_id, self.sample_threshold).into();
        let mut span = RequestSpan {
            exporter: Arc::clone(&self.exporter),
            propagate: self.propagate,
            name,
            context,
            parent_span_id: None,
            start_time_unix_nano: unix_time_nanos(),
            started: Instant::now(),
            attributes: Vec::new(),
            http_status: None,
            error: None,
        };
        if self.propagate {
            if let Some(caller) = TraceContext::extract_from_http_headers(headers) {
                span.join(&caller);
            }
        }
        span
    }

    /// Start a PostgreSQL-wire client span for a statement routed to `node`
    /// (and optional `shard`). Joins a `traceparent` SQL comment when
    /// propagation is enabled.
    pub fn pg_client_span(
        &self,
        operation: &'static str,
        sql: &str,
        node: &str,
        shard: Option<&str>,
    ) -> ClientSpan {
        let mut context = TraceContext::new_root(false);
        context.trace_flags = should_sample(&context.trace_id, self.sample_threshold).into();
        let mut parent_span_id = None;
        if self.propagate {
            if let Some(caller) = TraceContext::extract_from_sql(sql) {
                context = caller.child(None);
                parent_span_id = Some(caller.parent_id);
            }
        }
        let mut attributes = Vec::with_capacity(if shard.is_some() { 3 } else { 2 });
        if context.is_sampled() {
            attributes.push((
                "db.system".to_string(),
                AttributeValue::String("postgresql".to_string()),
            ));
            attributes.push((
                "db.node".to_string(),
                AttributeValue::String(node.to_string()),
            ));
            if let Some(s) = shard {
                attributes.push((
                    "db.shard".to_string(),
                    AttributeValue::String(s.to_string()),
                ));
            }
        }
        ClientSpan {
            exporter: Arc::clone(&self.exporter),
            propagate: self.propagate,
            name: operation,
            kind: SpanKind::Client,
            context,
            parent_span_id,
            start_time_unix_nano: unix_time_nanos(),
            started: Instant::now(),
            node: (!node.is_empty()).then(|| node.to_string()),
            shard: shard.filter(|s| !s.is_empty()).map(str::to_string),
            attributes,
            error: None,
            ok: false,
            record_timing: true,
        }
    }
}

/// The span of one gateway request. It ends, and is exported if it is sampled,
/// when it is dropped.
#[derive(Debug)]
pub struct RequestSpan {
    exporter: Arc<OtlpExporter>,
    propagate: bool,
    name: &'static str,
    /// This span's trace id, span id (`parent_id`) and sampled flag.
    context: TraceContext,
    parent_span_id: Option<[u8; 8]>,
    start_time_unix_nano: u64,
    /// Measures the duration, which a step of the wall clock must not change.
    started: Instant,
    attributes: Vec<(String, AttributeValue)>,
    http_status: Option<u16>,
    error: Option<String>,
}

impl RequestSpan {
    /// Become a child of `caller`'s span, exported if the caller says so.
    fn join(&mut self, caller: &TraceContext) {
        self.context = caller.child(None);
        self.parent_span_id = Some(caller.parent_id);
    }

    /// Join the trace a `traceparent` comment in `sql` names, unless a header
    /// named one already.
    pub fn join_sql_comment(&mut self, sql: &str) {
        if self.propagate && self.parent_span_id.is_none() {
            if let Some(caller) = TraceContext::extract_from_sql(sql) {
                self.join(&caller);
            }
        }
    }

    /// Add a text attribute.
    pub fn set_attribute(&mut self, key: &str, value: &str) {
        self.attributes
            .push((key.to_string(), AttributeValue::String(value.to_string())));
    }

    /// Mark the request as failed. `what` leaves the process with the span, so
    /// it must not quote the statement, its values or a backend's message.
    pub fn fail(&mut self, what: impl Into<String>) {
        self.error = Some(what.into());
    }

    /// End the span without exporting it.
    pub fn discard(mut self) {
        self.context.trace_flags = 0;
    }

    /// This span as a `traceparent` value; `None` when none is to be sent.
    pub fn traceparent(&self) -> Option<String> {
        self.propagate.then(|| self.context.to_header_value())
    }

    /// Spawn a child span under this request span (for example, one per backend
    /// node or shard touched while fulfilling a gateway request).
    pub fn child_span(&self, name: &'static str, kind: SpanKind) -> ClientSpan {
        ClientSpan {
            exporter: Arc::clone(&self.exporter),
            propagate: self.propagate,
            name,
            kind,
            context: self.context.child(None),
            parent_span_id: Some(self.context.parent_id),
            start_time_unix_nano: unix_time_nanos(),
            started: Instant::now(),
            node: None,
            shard: None,
            attributes: Vec::new(),
            error: None,
            ok: false,
            record_timing: true,
        }
    }

    /// Note the HTTP status the request is answered with. Returns the header
    /// lines `extra` of that response with this span as their `traceparent`.
    pub fn answer<'h>(&mut self, status: u16, extra: &'h str) -> Cow<'h, str> {
        self.http_status = Some(status);
        let Some(traceparent) = self.traceparent() else {
            return Cow::Borrowed(extra);
        };
        // An OADS hook adds a `traceparent` of its own; a response has one.
        let mut headers: String = extra
            .split_inclusive("\r\n")
            .filter(|line| {
                !line
                    .split_once(':')
                    .is_some_and(|(name, _)| name.trim().eq_ignore_ascii_case("traceparent"))
            })
            .collect();
        headers.push_str(&format!("traceparent: {traceparent}\r\n"));
        Cow::Owned(headers)
    }
}

impl Drop for RequestSpan {
    fn drop(&mut self) {
        if !self.context.is_sampled() {
            return;
        }
        let mut attributes = std::mem::take(&mut self.attributes);
        let mut error = self.error.take();
        match self.http_status {
            Some(status) => {
                attributes.push((
                    "http.response.status_code".to_string(),
                    AttributeValue::Int(status.into()),
                ));
                if status >= 500 && error.is_none() {
                    error = Some(format!("HTTP {status}"));
                }
            }
            // The client left before its request was whole, or the request was
            // cut off with the process.
            None => {
                error.get_or_insert_with(|| "no response sent".to_string());
            }
        }
        let elapsed = u64::try_from(self.started.elapsed().as_nanos()).unwrap_or(u64::MAX);
        self.exporter.enqueue(SpanRecord {
            trace_id: self.context.trace_id,
            span_id: self.context.parent_id,
            parent_span_id: self.parent_span_id,
            name: self.name.to_string(),
            kind: SpanKind::Server,
            start_time_unix_nano: self.start_time_unix_nano,
            end_time_unix_nano: self.start_time_unix_nano.saturating_add(elapsed),
            attributes,
            status_code: if error.is_some() {
                StatusCode::Error
            } else {
                StatusCode::Unset
            },
            status_message: error,
        });
    }
}

/// Client or internal child span representing a PostgreSQL-wire statement or
/// individual shard leg of a scatter query.
///
/// Records elapsed duration into per-node/per-shard timing counters and, when
/// sampled, enqueues an OTLP span record on drop.
#[derive(Debug)]
pub struct ClientSpan {
    exporter: Arc<OtlpExporter>,
    propagate: bool,
    name: &'static str,
    kind: SpanKind,
    context: TraceContext,
    parent_span_id: Option<[u8; 8]>,
    start_time_unix_nano: u64,
    started: Instant,
    node: Option<String>,
    shard: Option<String>,
    attributes: Vec<(String, AttributeValue)>,
    error: Option<String>,
    ok: bool,
    record_timing: bool,
}

impl ClientSpan {
    /// Add a text attribute (no-op allocation when the span is unsampled).
    pub fn set_attribute(&mut self, key: &str, value: &str) {
        if self.context.is_sampled() {
            self.attributes
                .push((key.to_string(), AttributeValue::String(value.to_string())));
        }
    }

    /// Add an integer attribute (no-op when the span is unsampled).
    pub fn set_int_attribute(&mut self, key: &str, value: i64) {
        if self.context.is_sampled() {
            self.attributes
                .push((key.to_string(), AttributeValue::Int(value)));
        }
    }

    /// Attach or update the backend node label for both timing and span export.
    pub fn set_node(&mut self, node: &str) {
        self.node = (!node.is_empty()).then(|| node.to_string());
        if self.context.is_sampled() && !node.is_empty() {
            self.attributes.push((
                "db.node".to_string(),
                AttributeValue::String(node.to_string()),
            ));
        }
    }

    /// Attach or update the shard label for both timing and span export.
    pub fn set_shard(&mut self, shard: &str) {
        self.shard = (!shard.is_empty()).then(|| shard.to_string());
        if self.context.is_sampled() && !shard.is_empty() {
            self.attributes.push((
                "db.shard".to_string(),
                AttributeValue::String(shard.to_string()),
            ));
        }
    }

    /// Mark the statement or shard leg as succeeded (`StatusCode::Ok`).
    pub fn ok(&mut self) {
        self.ok = true;
    }

    /// Mark the statement or shard leg as failed without quoting raw SQL or values.
    pub fn fail(&mut self, what: impl Into<String>) {
        self.error = Some(what.into());
        self.ok = false;
    }

    /// This span formatted as a W3C `traceparent` header value, if propagating.
    pub fn traceparent(&self) -> Option<String> {
        self.propagate.then(|| self.context.to_header_value())
    }

    /// Spawn a child span for one shard leg of a scatter/fan-out query.
    pub fn child_shard(&self, shard: &str, node: &str) -> ClientSpan {
        let mut attributes = Vec::new();
        if self.context.is_sampled() {
            attributes.reserve(3);
            attributes.push((
                "db.system".to_string(),
                AttributeValue::String("postgresql".to_string()),
            ));
            attributes.push((
                "db.shard".to_string(),
                AttributeValue::String(shard.to_string()),
            ));
            attributes.push((
                "db.node".to_string(),
                AttributeValue::String(node.to_string()),
            ));
        }
        ClientSpan {
            exporter: Arc::clone(&self.exporter),
            propagate: self.propagate,
            name: "pg.shard.query",
            kind: SpanKind::Client,
            context: self.context.child(None),
            parent_span_id: Some(self.context.parent_id),
            start_time_unix_nano: unix_time_nanos(),
            started: Instant::now(),
            node: (!node.is_empty()).then(|| node.to_string()),
            shard: (!shard.is_empty()).then(|| shard.to_string()),
            attributes,
            error: None,
            ok: false,
            record_timing: self.record_timing,
        }
    }

    /// End the span without exporting it or recording timing.
    pub fn discard(mut self) {
        self.context.trace_flags = 0;
        self.record_timing = false;
    }
}

impl Drop for ClientSpan {
    fn drop(&mut self) {
        let duration = self.started.elapsed();
        let is_error = self.error.is_some();
        if self.record_timing {
            if let Some(node) = self.node.as_deref() {
                super::record_node_timing(node, duration, is_error);
            }
            if let Some(shard) = self.shard.as_deref() {
                super::record_shard_timing(shard, duration, is_error);
            }
        }
        if !self.context.is_sampled() {
            return;
        }
        let elapsed = u64::try_from(duration.as_nanos()).unwrap_or(u64::MAX);
        let status_code = if is_error {
            StatusCode::Error
        } else if self.ok {
            StatusCode::Ok
        } else {
            StatusCode::Unset
        };
        self.exporter.enqueue(SpanRecord {
            trace_id: self.context.trace_id,
            span_id: self.context.parent_id,
            parent_span_id: self.parent_span_id,
            name: self.name.to_string(),
            kind: self.kind,
            start_time_unix_nano: self.start_time_unix_nano,
            end_time_unix_nano: self.start_time_unix_nano.saturating_add(elapsed),
            attributes: std::mem::take(&mut self.attributes),
            status_code,
            status_message: self.error.take(),
        });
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::observability::traceparent::encode_hex;
    use crate::observability::TestTracing;

    const TRACE: &str = "4bf92f3577b34da6a3ce929d0e0e4736";

    /// A request's header lines with the trace context `00-<TRACE>-…-<flags>`.
    fn inbound(flags: &str) -> Vec<String> {
        vec![
            "Host: proxy".to_string(),
            format!("traceparent: 00-{TRACE}-00f067aa0ba902b7-{flags}"),
        ]
    }

    #[test]
    fn layer_links_child_span_to_inbound_traceparent() {
        // Ratio 0: only the caller's flag can export the span.
        let tracing = TestTracing::start(0.0, true);
        let mut span = tracing.span(&inbound("01"));
        let sent = span.answer(200, "").into_owned();
        drop(span);
        let spans = tracing.spans();
        assert_eq!(spans.len(), 1);
        let (trace_id, span_id) = (spans[0].trace_id, spans[0].span_id);
        assert_eq!(encode_hex(&trace_id), TRACE);
        assert_eq!(
            spans[0].parent_span_id,
            Some([0x00, 0xf0, 0x67, 0xaa, 0x0b, 0xa9, 0x02, 0xb7])
        );
        // The response names this very span.
        let context = TraceContext::extract_from_http_headers(&[sent]).unwrap();
        assert_eq!((context.trace_id, context.parent_id), (trace_id, span_id));
        assert!(context.is_sampled());

        // Flag 00: not exported, whatever the ratio says.
        let tracing = TestTracing::start(1.0, true);
        let mut span = tracing.span(&inbound("00"));
        assert!(span.answer(200, "").ends_with("-00\r\n"));
        drop(span);
        assert!(tracing.spans().is_empty());
    }

    #[test]
    fn sample_ratio_alone_decides_for_a_root_span() {
        for (ratio, exported) in [(0.0, 0), (1.0, 1)] {
            let tracing = TestTracing::start(ratio, true);
            let mut span = tracing.span(&[]);
            let flags = if exported == 1 { "-01\r\n" } else { "-00\r\n" };
            assert!(span.answer(200, "").ends_with(flags), "ratio {ratio}");
            drop(span);
            let spans = tracing.spans();
            assert_eq!(spans.len(), exported, "ratio {ratio}");
            assert!(spans.iter().all(|s| s.parent_span_id.is_none()));
        }
        // A share in between splits the trace ids at the cutoff.
        let half = ratio_to_threshold(0.5);
        assert!(should_sample(&[0x10; 16], half));
        assert!(!should_sample(&[0xf0; 16], half));
    }

    #[test]
    fn an_answer_has_one_traceparent_header() {
        let tracing = TestTracing::start(1.0, true);
        let hook = "X-Digest: d\r\nTraceparent: 00-aa-bb-01\r\nX-Last: 1\r\n";
        let sent = tracing.span(&[]).answer(200, hook).into_owned();
        assert!(sent.starts_with("X-Digest: d\r\nX-Last: 1\r\ntraceparent: 00-"));
        assert_eq!(sent.to_ascii_lowercase().matches("traceparent:").count(), 1);

        // Without propagation the hook's header is not ours to replace.
        let tracing = TestTracing::start(1.0, false);
        assert_eq!(tracing.span(&inbound("01")).answer(200, hook), hook);
        assert_eq!(tracing.spans()[0].parent_span_id, None);
    }

    #[test]
    fn a_span_without_a_response_is_an_error() {
        let tracing = TestTracing::start(1.0, true);
        drop(tracing.span(&[]));
        let spans = tracing.spans();
        assert_eq!(spans[0].status_code, StatusCode::Error);
        assert_eq!(spans[0].status_message.as_deref(), Some("no response sent"));
        assert!(spans[0].end_time_unix_nano >= spans[0].start_time_unix_nano);

        tracing.span(&[]).discard();
        assert!(tracing.spans().is_empty());
    }

    #[test]
    fn a_server_error_fails_the_span_and_a_refusal_does_not() {
        let tracing = TestTracing::start(1.0, true);
        for (status, failure) in [(503, Some("HTTP 503")), (404, None)] {
            tracing.span(&[]).answer(status, "");
            let spans = tracing.spans();
            assert_eq!(spans[0].status_message.as_deref(), failure);
            let is_error = spans[0].status_code == StatusCode::Error;
            assert_eq!(is_error, failure.is_some());
        }
    }

    #[test]
    fn scatter_query_emits_one_parent_and_n_child_client_spans() {
        let tracing = TestTracing::start(1.0, true);
        let sql =
            format!("/*traceparent=00-{TRACE}-00f067aa0ba902b7-01*/ SELECT count(*) FROM orders");
        let mut parent = tracing.pg_span("pg.scatter", &sql, "obs-test-coord:5432", None);
        for (idx, (shard, node)) in [
            ("obs-s0", "obs-shard-0:5432"),
            ("obs-s1", "obs-shard-1:5432"),
            ("obs-s2", "obs-shard-2:5432"),
        ]
        .into_iter()
        .enumerate()
        {
            let mut child = parent.child_shard(shard, node);
            if idx == 2 {
                child.fail("shard timeout");
            } else {
                child.ok();
            }
            drop(child);
        }
        parent.ok();
        drop(parent);

        let spans = tracing.spans();
        assert_eq!(
            spans.len(),
            4,
            "expected 1 parent + 3 child spans: {spans:?}"
        );
        let p = spans
            .iter()
            .find(|s| s.name == "pg.scatter")
            .expect("parent span missing");
        assert_eq!(encode_hex(&p.trace_id), TRACE);
        assert_eq!(
            p.parent_span_id,
            Some([0x00, 0xf0, 0x67, 0xaa, 0x0b, 0xa9, 0x02, 0xb7])
        );
        assert_eq!(p.kind, SpanKind::Client);

        let children: Vec<_> = spans
            .iter()
            .filter(|s| s.name == "pg.shard.query")
            .collect();
        assert_eq!(children.len(), 3);
        let mut seen_ids = std::collections::BTreeSet::new();
        for ch in children {
            assert_eq!(ch.trace_id, p.trace_id);
            assert_eq!(ch.parent_span_id, Some(p.span_id));
            assert_eq!(ch.kind, SpanKind::Client);
            assert_ne!(ch.span_id, p.span_id);
            assert!(seen_ids.insert(ch.span_id), "duplicate child span_id");
            assert!(ch.attributes.iter().any(|(k, _)| k == "db.shard"));
            assert!(ch.attributes.iter().any(|(k, _)| k == "db.node"));
        }
        assert!(spans.iter().any(|s| s.status_code == StatusCode::Error
            && s.status_message.as_deref() == Some("shard timeout")));

        let (nodes, shards) = crate::observability::timing_snapshot();
        assert!(nodes.get("obs-shard-0:5432").is_some_and(|t| t.count >= 1));
        assert!(nodes.get("obs-shard-2:5432").is_some_and(|t| t.errors >= 1));
        assert!(shards.get("obs-s1").is_some_and(|t| t.count >= 1));
    }

    #[test]
    fn unsampled_client_span_drops_without_export() {
        let tracing = TestTracing::start(0.0, true);
        let sql = format!("/*traceparent=00-{TRACE}-00f067aa0ba902b7-00*/ SELECT 1");
        let parent = tracing.pg_span("pg.query", &sql, "obs-unsampled:5432", None);
        let child = parent.child_shard("obs-su", "obs-shard-u:5432");
        drop(child);
        drop(parent);
        assert!(tracing.spans().is_empty());
    }
}
