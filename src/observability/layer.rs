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
}
