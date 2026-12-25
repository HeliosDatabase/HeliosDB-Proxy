//! Pure-Rust OTLP/HTTP JSON (`application/json`) span exporter.
//!
//! Uses the existing `reqwest` (rustls-tls) and `serde_json` dependencies so
//! the `observability` feature adds zero protobuf/gRPC crates and zero new
//! transitive licenses or advisories.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use parking_lot::Mutex;
use serde_json::{json, Value};
use tokio::sync::Notify;
use tokio::task::JoinHandle;

use super::traceparent::encode_hex;
use crate::config::ObservabilityConfig;

/// OTLP `Span.SpanKind` numeric values per OpenTelemetry spec v1.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum SpanKind {
    Internal = 1,
    Server = 2,
    Client = 3,
}

/// OTLP `Status.StatusCode` numeric values per OpenTelemetry spec v1.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum StatusCode {
    Unset = 0,
    Ok = 1,
    Error = 2,
}

/// Scalar attribute value encoded into OTLP JSON `AnyValue`.
#[derive(Debug, Clone, PartialEq)]
pub enum AttributeValue {
    String(String),
    Int(i64),
    Double(f64),
    Bool(bool),
}

impl AttributeValue {
    fn to_otlp_json(&self) -> Value {
        match self {
            AttributeValue::String(s) => json!({ "stringValue": s }),
            AttributeValue::Int(i) => json!({ "intValue": i.to_string() }),
            AttributeValue::Double(d) => json!({ "doubleValue": d }),
            AttributeValue::Bool(b) => json!({ "boolValue": b }),
        }
    }
}

/// Completed span queued for OTLP/HTTP JSON export.
#[derive(Debug, Clone)]
pub struct SpanRecord {
    pub trace_id: [u8; 16],
    pub span_id: [u8; 8],
    pub parent_span_id: Option<[u8; 8]>,
    pub name: String,
    pub kind: SpanKind,
    pub start_time_unix_nano: u64,
    pub end_time_unix_nano: u64,
    pub attributes: Vec<(String, AttributeValue)>,
    pub status_code: StatusCode,
    pub status_message: Option<String>,
}

/// Current wall-clock timestamp in Unix nanoseconds.
pub fn unix_time_nanos() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .ok()
        .and_then(|d| u64::try_from(d.as_nanos()).ok())
        .unwrap_or(0)
}

/// Encode a batch of spans into an OTLP `ExportTraceServiceRequest` JSON body.
pub fn encode_export_request(
    service_name: &str,
    deployment_environment: Option<&str>,
    spans: &[SpanRecord],
) -> Value {
    let mut resource_attrs = vec![json!({
        "key": "service.name",
        "value": { "stringValue": service_name }
    })];
    resource_attrs.push(json!({
        "key": "service.version",
        "value": { "stringValue": crate::VERSION }
    }));
    if let Some(env) = deployment_environment.filter(|s| !s.is_empty()) {
        resource_attrs.push(json!({
            "key": "deployment.environment",
            "value": { "stringValue": env }
        }));
    }

    let otlp_spans: Vec<Value> = spans
        .iter()
        .map(|s| {
            let mut obj = serde_json::Map::new();
            obj.insert("traceId".into(), Value::String(encode_hex(&s.trace_id)));
            obj.insert("spanId".into(), Value::String(encode_hex(&s.span_id)));
            if let Some(parent) = s.parent_span_id {
                obj.insert("parentSpanId".into(), Value::String(encode_hex(&parent)));
            }
            obj.insert("name".into(), Value::String(s.name.clone()));
            obj.insert("kind".into(), json!(s.kind as u8));
            obj.insert(
                "startTimeUnixNano".into(),
                Value::String(s.start_time_unix_nano.to_string()),
            );
            obj.insert(
                "endTimeUnixNano".into(),
                Value::String(s.end_time_unix_nano.to_string()),
            );
            if !s.attributes.is_empty() {
                let attrs: Vec<Value> = s
                    .attributes
                    .iter()
                    .map(|(k, v)| {
                        json!({
                            "key": k,
                            "value": v.to_otlp_json()
                        })
                    })
                    .collect();
                obj.insert("attributes".into(), Value::Array(attrs));
            }
            let mut status = serde_json::Map::new();
            status.insert("code".into(), json!(s.status_code as u8));
            if let Some(msg) = s.status_message.as_deref() {
                status.insert("message".into(), Value::String(msg.to_string()));
            }
            obj.insert("status".into(), Value::Object(status));
            Value::Object(obj)
        })
        .collect();

    json!({
        "resourceSpans": [{
            "resource": { "attributes": resource_attrs },
            "scopeSpans": [{
                "scope": {
                    "name": "heliosdb-proxy",
                    "version": crate::VERSION
                },
                "spans": otlp_spans
            }]
        }]
    })
}

/// Snapshot of exporter counters for `/metrics` and `/metrics/prometheus`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, serde::Serialize)]
pub struct ExporterStats {
    pub endpoint_configured: bool,
    pub exported_spans: u64,
    pub dropped_spans: u64,
    pub export_failures: u64,
    pub queued_spans: usize,
}

/// Bounded, non-blocking batching OTLP/HTTP JSON exporter.
pub struct OtlpExporter {
    /// Where spans go; `None` without an `otlp_endpoint`.
    collector: Option<(reqwest::Client, reqwest::Url)>,
    service_name: String,
    deployment_environment: Option<String>,
    max_queue_size: usize,
    max_batch_size: usize,
    export_interval: Duration,
    export_timeout: Duration,
    queue: Mutex<VecDeque<SpanRecord>>,
    notify: Notify,
    /// Set and read under the queue lock: nothing is queued after it.
    shutdown: AtomicBool,
    /// The background task, until [`Self::shutdown`] ends it.
    worker: Mutex<Option<JoinHandle<()>>>,
    /// Whether the last export went wrong, which has been logged then.
    failing: AtomicBool,
    exported_spans: AtomicU64,
    dropped_spans: AtomicU64,
    export_failures: AtomicU64,
}

impl std::fmt::Debug for OtlpExporter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OtlpExporter")
            .field("endpoint_configured", &self.collector.is_some())
            .field("service_name", &self.service_name)
            .field("max_queue_size", &self.max_queue_size)
            .field("max_batch_size", &self.max_batch_size)
            .field("queued_spans", &self.queue.lock().len())
            .finish()
    }
}

impl OtlpExporter {
    /// Construct a new exporter from validated `[observability]` config.
    pub fn new(cfg: &ObservabilityConfig) -> crate::Result<Self> {
        let export_timeout = Duration::from_millis(cfg.export_timeout_ms.max(1));
        let collector = match cfg.collector_url()? {
            Some(url) => {
                let client = reqwest::Client::builder()
                    .timeout(export_timeout)
                    // A redirect would take the configured headers, API keys
                    // included, to another host, and drop the spans.
                    .redirect(reqwest::redirect::Policy::none())
                    .default_headers(cfg.collector_headers()?)
                    .build()
                    .map_err(|e| {
                        crate::ProxyError::Config(format!("failed to build OTLP HTTP client: {e}"))
                    })?;
                Some((client, url))
            }
            None => None,
        };
        Ok(Self {
            collector,
            service_name: cfg.service_name.clone(),
            deployment_environment: cfg.deployment_environment.clone(),
            max_queue_size: cfg.max_queue_size.max(1),
            max_batch_size: cfg.max_batch_size.max(1),
            export_interval: Duration::from_millis(cfg.export_interval_ms.max(1)),
            export_timeout,
            queue: Mutex::new(VecDeque::new()),
            notify: Notify::new(),
            shutdown: AtomicBool::new(false),
            worker: Mutex::new(None),
            failing: AtomicBool::new(false),
            exported_spans: AtomicU64::new(0),
            dropped_spans: AtomicU64::new(0),
            export_failures: AtomicU64::new(0),
        })
    }

    /// The configured OTLP/HTTP endpoint.
    pub fn endpoint(&self) -> Option<&reqwest::Url> {
        self.collector.as_ref().map(|(_, url)| url)
    }

    /// Non-blocking enqueue. A span that finds the queue full, or closed by
    /// [`Self::shutdown`], only adds to `dropped_spans`.
    pub fn enqueue(&self, span: SpanRecord) {
        if self.collector.is_none() {
            return;
        }
        let should_notify = {
            let mut q = self.queue.lock();
            if q.len() >= self.max_queue_size || self.shutdown.load(Ordering::Relaxed) {
                self.dropped_spans.fetch_add(1, Ordering::Relaxed);
                return;
            }
            q.push_back(span);
            q.len() >= self.max_batch_size
        };
        if should_notify {
            self.notify.notify_one();
        }
    }

    /// Snapshot current exporter counters.
    pub fn stats(&self) -> ExporterStats {
        ExporterStats {
            endpoint_configured: self.collector.is_some(),
            exported_spans: self.exported_spans.load(Ordering::Relaxed),
            dropped_spans: self.dropped_spans.load(Ordering::Relaxed),
            export_failures: self.export_failures.load(Ordering::Relaxed),
            queued_spans: self.queue.lock().len(),
        }
    }

    /// Spawn the background periodic batch exporter when an endpoint is set.
    pub fn spawn_background(self: &Arc<Self>) {
        if self.collector.is_some() {
            let exporter = Arc::clone(self);
            let worker = tokio::spawn(async move { exporter.run_loop().await });
            *self.worker.lock() = Some(worker);
        }
    }

    /// Let the background task send the batch it is at and what is queued, and
    /// end it. All of that has one `export_timeout_ms`; the spans that are left
    /// after it are dropped.
    pub async fn shutdown(&self) {
        let dropped_before = self.dropped_spans.load(Ordering::Relaxed);
        {
            let _queue = self.queue.lock();
            self.shutdown.store(true, Ordering::Release);
        }
        // Also reaches a task that is exporting: it does not wait again.
        self.notify.notify_one();
        let worker = self.worker.lock().take();
        if let Some(mut worker) = worker {
            let ended = tokio::time::timeout(self.export_timeout, &mut worker).await;
            if ended.is_err() {
                worker.abort();
                // Until the spans of the batch it was at are counted.
                let _ = worker.await;
            }
        }
        let left = self.queue.lock().drain(..).count() as u64;
        self.dropped_spans.fetch_add(left, Ordering::Relaxed);
        let lost = self.dropped_spans.load(Ordering::Relaxed) - dropped_before;
        if lost > 0 {
            tracing::warn!(
                target: "helios::observability",
                spans = lost,
                "trace spans lost at shutdown: the collector did not take them in time"
            );
        }
    }

    /// Drain and POST all currently queued spans in batches.
    pub async fn flush_all(&self) {
        loop {
            let batch = self.drain_batch();
            if batch.is_empty() {
                break;
            }
            self.post_batch(&batch).await;
        }
    }

    async fn run_loop(&self) {
        let mut ticker = tokio::time::interval(self.export_interval);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            tokio::select! {
                _ = ticker.tick() => {}
                _ = self.notify.notified() => {}
            }
            // Read before the flush, so that the last flush finds every span.
            let last = self.shutdown.load(Ordering::Acquire);
            self.flush_all().await;
            if last {
                break;
            }
        }
    }

    pub(super) fn drain_batch(&self) -> Vec<SpanRecord> {
        let mut q = self.queue.lock();
        let n = q.len().min(self.max_batch_size);
        q.drain(..n).collect()
    }

    async fn post_batch(&self, batch: &[SpanRecord]) {
        let Some((client, endpoint)) = &self.collector else {
            return;
        };
        let spans = batch.len() as u64;
        let mut lost = LostSpans {
            count: spans,
            dropped: &self.dropped_spans,
        };
        let payload = encode_export_request(
            &self.service_name,
            self.deployment_environment.as_deref(),
            batch,
        );
        let trouble = match client.post(endpoint.clone()).json(&payload).send().await {
            Ok(resp) if resp.status().is_success() => {
                lost.count = rejected_spans(resp).await.min(spans);
                self.exported_spans
                    .fetch_add(spans - lost.count, Ordering::Relaxed);
                (lost.count > 0)
                    .then(|| format!("the collector rejected {} of {spans} spans", lost.count))
            }
            Ok(resp) => {
                self.export_failures.fetch_add(1, Ordering::Relaxed);
                let status = resp.status();
                Some(if status.is_redirection() {
                    format!("HTTP {status}, and redirects are not followed")
                } else {
                    format!("HTTP {status}")
                })
            }
            Err(err) => {
                self.export_failures.fetch_add(1, Ordering::Relaxed);
                Some(with_causes(err))
            }
        };
        self.note_outcome(trouble);
    }

    /// Log when exports start to go wrong and when they work again; a collector
    /// that stays away must not fill the log.
    fn note_outcome(&self, trouble: Option<String>) {
        let was_failing = self.failing.swap(trouble.is_some(), Ordering::Relaxed);
        match trouble {
            Some(reason) if was_failing => tracing::debug!(
                target: "helios::observability",
                %reason,
                "OTLP trace export failed again"
            ),
            Some(reason) => tracing::warn!(
                target: "helios::observability",
                %reason,
                "OTLP trace export failed, its spans are lost; \
                 until it works again, further failures are logged at debug level"
            ),
            None if was_failing => tracing::info!(
                target: "helios::observability",
                "OTLP trace export works again"
            ),
            None => {}
        }
    }
}

/// The spans of a batch that the collector has not taken: all of them until it
/// answers. Counted as dropped at the end, also when the export is cut off.
struct LostSpans<'a> {
    count: u64,
    dropped: &'a AtomicU64,
}

impl Drop for LostSpans<'_> {
    fn drop(&mut self) {
        self.dropped.fetch_add(self.count, Ordering::Relaxed);
    }
}

/// How many spans the collector refused in a reply with a success status
/// (`partialSuccess`).
async fn rejected_spans(mut resp: reqwest::Response) -> u64 {
    /// An OTLP reply is a counter and a message; anything longer is not one.
    const MAX_REPLY_BYTES: usize = 64 * 1024;
    let mut body = Vec::new();
    while let Ok(Some(chunk)) = resp.chunk().await {
        body.extend_from_slice(&chunk);
        if body.len() > MAX_REPLY_BYTES {
            return 0;
        }
    }
    let reply: Value = serde_json::from_slice(&body).unwrap_or_default();
    // Protobuf's JSON form writes 64-bit numbers as strings.
    let rejected = &reply["partialSuccess"]["rejectedSpans"];
    rejected
        .as_u64()
        .or_else(|| rejected.as_str()?.parse().ok())
        .unwrap_or(0)
}

/// `err` and its causes, which name the actual problem, without the URL: it can
/// contain credentials.
fn with_causes(err: reqwest::Error) -> String {
    let err = err.without_url();
    let mut text = err.to_string();
    let mut cause = std::error::Error::source(&err);
    while let Some(e) = cause {
        text.push_str(&format!(": {e}"));
        cause = e.source();
    }
    text
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::observability::CapturedLog;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    #[test]
    fn encodes_otlp_json_schema() {
        let span = SpanRecord {
            trace_id: [0x11; 16],
            span_id: [0x22; 8],
            parent_span_id: Some([0x33; 8]),
            name: "http_gateway.sql".to_string(),
            kind: SpanKind::Server,
            start_time_unix_nano: 1_000,
            end_time_unix_nano: 2_500,
            attributes: vec![
                (
                    "db.system".into(),
                    AttributeValue::String("postgresql".into()),
                ),
                ("db.rows".into(), AttributeValue::Int(42)),
                ("cache.hit".into(), AttributeValue::Bool(true)),
            ],
            status_code: StatusCode::Ok,
            status_message: None,
        };
        let body = encode_export_request("heliosdb-proxy", Some("staging"), &[span]);
        let rs = &body["resourceSpans"][0];
        assert_eq!(rs["resource"]["attributes"][0]["key"], "service.name");
        assert_eq!(
            rs["resource"]["attributes"][0]["value"]["stringValue"],
            "heliosdb-proxy"
        );
        let s = &rs["scopeSpans"][0]["spans"][0];
        assert_eq!(s["traceId"], "11".repeat(16));
        assert_eq!(s["spanId"], "22".repeat(8));
        assert_eq!(s["parentSpanId"], "33".repeat(8));
        assert_eq!(s["startTimeUnixNano"], "1000");
        assert_eq!(s["endTimeUnixNano"], "2500");
        assert_eq!(s["attributes"][1]["value"]["intValue"], "42");
        assert_eq!(s["status"]["code"], 1);
    }

    /// Accept one connection, read its request and answer it with `reply`.
    /// Returns the head and the body of the request.
    async fn answer(listener: &TcpListener, reply: &str) -> (String, String) {
        let (mut sock, _) = listener.accept().await.unwrap();
        let mut buf = vec![0u8; 16 * 1024];
        let mut collected = Vec::new();
        loop {
            let n = sock.read(&mut buf).await.unwrap();
            assert!(n > 0, "incomplete HTTP request");
            collected.extend_from_slice(&buf[..n]);
            if let Some(pos) = collected.windows(4).position(|w| w == b"\r\n\r\n") {
                let head = String::from_utf8_lossy(&collected[..pos]);
                let len = head
                    .lines()
                    .find_map(|l| {
                        let (k, v) = l.split_once(':')?;
                        k.eq_ignore_ascii_case("content-length")
                            .then(|| v.trim().parse::<usize>().ok())
                            .flatten()
                    })
                    .unwrap_or(0);
                if collected.len() >= pos + 4 + len {
                    sock.write_all(reply.as_bytes()).await.unwrap();
                    let body = collected[pos + 4..pos + 4 + len].to_vec();
                    return (head.into_owned(), String::from_utf8(body).unwrap());
                }
            }
        }
    }

    const OK: &str = "HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}";

    /// Settings for a collector at `addr`, one span per batch.
    fn config(addr: std::net::SocketAddr) -> ObservabilityConfig {
        ObservabilityConfig {
            enabled: true,
            otlp_endpoint: Some(format!("http://{addr}/v1/traces")),
            max_batch_size: 1,
            // Not reached on a slow host.
            export_timeout_ms: 60_000,
            ..Default::default()
        }
    }

    fn make_span(name: &str) -> SpanRecord {
        SpanRecord {
            trace_id: [0xaa; 16],
            span_id: [0xbb; 8],
            parent_span_id: None,
            name: name.to_string(),
            kind: SpanKind::Server,
            start_time_unix_nano: 10,
            end_time_unix_nano: 20,
            attributes: Vec::new(),
            status_code: StatusCode::Ok,
            status_message: None,
        }
    }

    #[tokio::test]
    async fn exporter_posts_otlp_json_and_tracks_drops() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut cfg = config(listener.local_addr().unwrap());
        cfg.max_queue_size = 1;
        cfg.headers.insert("x-test-hdr".into(), "ok".into());
        let exporter = OtlpExporter::new(&cfg).unwrap();
        exporter.enqueue(make_span("first"));
        exporter.enqueue(make_span("dropped"));
        let ((), (head, body)) = tokio::join!(exporter.flush_all(), answer(&listener, OK));

        let stats = exporter.stats();
        assert_eq!(stats.exported_spans, 1);
        assert_eq!(stats.dropped_spans, 1);
        assert_eq!(stats.export_failures, 0);
        assert_eq!(stats.queued_spans, 0);

        assert!(head.contains("POST /v1/traces HTTP/1.1"));
        let head = head.to_ascii_lowercase();
        assert!(head.contains("x-test-hdr: ok"));
        assert!(head.contains("content-type: application/json"));
        let json: Value = serde_json::from_str(&body).unwrap();
        assert_eq!(
            json["resourceSpans"][0]["scopeSpans"][0]["spans"][0]["name"],
            "first"
        );
    }

    #[tokio::test]
    async fn a_redirect_is_not_followed() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let elsewhere = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        elsewhere.set_nonblocking(true).unwrap();
        let reply = format!(
            "HTTP/1.1 302 Found\r\nLocation: http://{}/login\r\n\
             Content-Length: 0\r\nConnection: close\r\n\r\n",
            elsewhere.local_addr().unwrap()
        );
        let exporter = OtlpExporter::new(&config(listener.local_addr().unwrap())).unwrap();
        exporter.enqueue(make_span("lost"));
        tokio::join!(exporter.flush_all(), answer(&listener, &reply));

        assert!(elsewhere.accept().is_err(), "a connection was made");
        let stats = exporter.stats();
        assert_eq!(stats.exported_spans, 0);
        assert_eq!(stats.dropped_spans, 1);
        assert_eq!(stats.export_failures, 1);
    }

    #[tokio::test]
    async fn failures_and_recovery_are_logged_once_and_lost_spans_counted() {
        const FAILED: &str = "HTTP/1.1 503 Service Unavailable\r\n\
                              Content-Length: 0\r\nConnection: close\r\n\r\n";
        const REJECTED: &str = "HTTP/1.1 200 OK\r\nConnection: close\r\n\r\n\
                                {\"partialSuccess\":{\"rejectedSpans\":\"1\"}}";
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut cfg = config(listener.local_addr().unwrap());
        cfg.headers.insert("x-api-key".into(), "hunter2".into());
        let exporter = OtlpExporter::new(&cfg).unwrap();

        let (log, _guard) = CapturedLog::start();
        for reply in [FAILED, FAILED, OK, REJECTED] {
            exporter.enqueue(make_span("one"));
            tokio::join!(exporter.flush_all(), answer(&listener, reply));
        }
        let lines = log.lines();
        assert_eq!(lines.len(), 4, "{lines:?}");
        for (line, (level, text)) in lines.iter().zip([
            ("WARN", "HTTP 503"),
            ("DEBUG", "HTTP 503"),
            ("INFO", "works again"),
            ("WARN", "rejected 1 of 1 spans"),
        ]) {
            assert!(line.contains(level) && line.contains(text), "{line}");
            assert!(!line.contains("hunter2"), "{line}");
        }
        let stats = exporter.stats();
        assert_eq!(stats.exported_spans, 1);
        assert_eq!(stats.dropped_spans, 3);
        assert_eq!(stats.export_failures, 2);
    }

    #[tokio::test]
    async fn an_unreachable_collector_is_logged_with_its_cause_but_no_url() {
        // Bound, so nobody else gets the port, but not listening.
        let socket = tokio::net::TcpSocket::new_v4().unwrap();
        socket.bind("127.0.0.1:0".parse().unwrap()).unwrap();
        let addr = socket.local_addr().unwrap();
        let mut cfg = config(addr);
        cfg.otlp_endpoint = Some(format!("http://user:hunter2@{addr}/v1/traces"));
        let exporter = OtlpExporter::new(&cfg).unwrap();
        let (log, _guard) = CapturedLog::start();
        exporter.enqueue(make_span("lost"));
        exporter.flush_all().await;
        let lines = log.lines();
        assert_eq!(lines.len(), 1, "{lines:?}");
        assert!(lines[0].contains("refused"), "{}", lines[0]);
        assert!(!lines[0].contains("hunter2"), "{}", lines[0]);
    }

    #[tokio::test]
    async fn shutdown_waits_for_the_batch_in_progress() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let cfg = config(listener.local_addr().unwrap());
        let exporter = Arc::new(OtlpExporter::new(&cfg).unwrap());
        exporter.spawn_background();
        exporter.enqueue(make_span("in progress"));
        while exporter.stats().queued_spans > 0 {
            tokio::task::yield_now().await;
        }
        let (stats, _) = tokio::join!(
            async {
                exporter.shutdown().await;
                exporter.stats()
            },
            async {
                // The collector answers only once the shutdown has begun.
                while !exporter.shutdown.load(Ordering::Acquire) {
                    tokio::task::yield_now().await;
                }
                answer(&listener, OK).await
            }
        );
        assert_eq!(stats.exported_spans, 1);
        assert_eq!(stats.dropped_spans, 0);
        // A span that ends after the shutdown is counted, not queued.
        exporter.enqueue(make_span("late"));
        assert_eq!(exporter.stats().dropped_spans, 1);
        assert_eq!(exporter.stats().queued_spans, 0);
    }

    #[tokio::test(start_paused = true)]
    async fn shutdown_gives_a_dead_collector_one_timeout() {
        // The kernel accepts the connections; nobody answers them.
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let cfg = config(listener.local_addr().unwrap());
        let exporter = Arc::new(OtlpExporter::new(&cfg).unwrap());
        exporter.spawn_background();
        for _ in 0..4 {
            exporter.enqueue(make_span("lost"));
        }
        let begun = tokio::time::Instant::now();
        exporter.shutdown().await;
        assert!(begun.elapsed() < 2 * exporter.export_timeout);
        let stats = exporter.stats();
        assert_eq!(stats.exported_spans, 0);
        assert_eq!(stats.dropped_spans, 4);
        assert_eq!(stats.queued_spans, 0);
    }
}
