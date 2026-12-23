//! Pure-Rust OTLP/HTTP JSON (`application/json`) span exporter.
//!
//! Uses the existing `reqwest` (rustls-tls) and `serde_json` dependencies so
//! the `observability` feature adds zero protobuf/gRPC crates and zero new
//! transitive licenses or advisories.

use std::collections::{BTreeMap, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use parking_lot::Mutex;
use serde_json::{json, Value};
use tokio::sync::Notify;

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
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
pub struct ExporterStats {
    pub endpoint_configured: bool,
    pub exported_spans: u64,
    pub dropped_spans: u64,
    pub export_failures: u64,
    pub queued_spans: usize,
}

/// Bounded, non-blocking batching OTLP/HTTP JSON exporter.
pub struct OtlpExporter {
    endpoint: Option<String>,
    service_name: String,
    deployment_environment: Option<String>,
    max_queue_size: usize,
    max_batch_size: usize,
    export_interval: Duration,
    headers: BTreeMap<String, String>,
    client: Option<reqwest::Client>,
    queue: Mutex<VecDeque<SpanRecord>>,
    notify: Notify,
    shutdown: AtomicBool,
    exported_spans: AtomicU64,
    dropped_spans: AtomicU64,
    export_failures: AtomicU64,
}

impl std::fmt::Debug for OtlpExporter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OtlpExporter")
            .field("endpoint_configured", &self.endpoint.is_some())
            .field("service_name", &self.service_name)
            .field("max_queue_size", &self.max_queue_size)
            .field("max_batch_size", &self.max_batch_size)
            .field("queued_spans", &self.queue.lock().len())
            .finish()
    }
}

impl OtlpExporter {
    /// Construct a new exporter from validated `[observability]` config.
    pub fn new(cfg: &ObservabilityConfig) -> Result<Self, String> {
        let endpoint = cfg
            .otlp_endpoint
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToOwned::to_owned);
        let client = if endpoint.is_some() {
            Some(
                reqwest::Client::builder()
                    .timeout(Duration::from_millis(cfg.export_timeout_ms.max(1)))
                    .build()
                    .map_err(|e| format!("failed to build OTLP HTTP client: {e}"))?,
            )
        } else {
            None
        };
        Ok(Self {
            endpoint,
            service_name: cfg.service_name.clone(),
            deployment_environment: cfg.deployment_environment.clone(),
            max_queue_size: cfg.max_queue_size.max(1),
            max_batch_size: cfg.max_batch_size.max(1),
            export_interval: Duration::from_millis(cfg.export_interval_ms.max(1)),
            headers: cfg.headers.clone(),
            client,
            queue: Mutex::new(VecDeque::new()),
            notify: Notify::new(),
            shutdown: AtomicBool::new(false),
            exported_spans: AtomicU64::new(0),
            dropped_spans: AtomicU64::new(0),
            export_failures: AtomicU64::new(0),
        })
    }

    /// Whether a remote OTLP HTTP endpoint is configured.
    #[inline]
    pub fn has_endpoint(&self) -> bool {
        self.endpoint.is_some()
    }

    /// Non-blocking enqueue; drops newest span and increments `dropped_spans`
    /// if the queue is at capacity.
    pub fn enqueue(&self, span: SpanRecord) {
        if self.endpoint.is_none() || self.shutdown.load(Ordering::Relaxed) {
            return;
        }
        let should_notify = {
            let mut q = self.queue.lock();
            if q.len() >= self.max_queue_size {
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
            endpoint_configured: self.endpoint.is_some(),
            exported_spans: self.exported_spans.load(Ordering::Relaxed),
            dropped_spans: self.dropped_spans.load(Ordering::Relaxed),
            export_failures: self.export_failures.load(Ordering::Relaxed),
            queued_spans: self.queue.lock().len(),
        }
    }

    /// Spawn the background periodic batch exporter when an endpoint is set.
    pub fn spawn_background(self: &Arc<Self>) -> Option<tokio::task::JoinHandle<()>> {
        self.endpoint.as_ref()?;
        let exporter = Arc::clone(self);
        Some(tokio::spawn(async move {
            exporter.run_loop().await;
        }))
    }

    /// Mark shutdown and flush all queued spans.
    pub async fn shutdown(&self) {
        self.shutdown.store(true, Ordering::Release);
        self.notify.notify_waiters();
        self.flush_all().await;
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
            self.flush_all().await;
            if self.shutdown.load(Ordering::Acquire) {
                break;
            }
        }
    }

    fn drain_batch(&self) -> Vec<SpanRecord> {
        let mut q = self.queue.lock();
        let n = q.len().min(self.max_batch_size);
        q.drain(..n).collect()
    }

    async fn post_batch(&self, batch: &[SpanRecord]) {
        let (Some(client), Some(endpoint)) = (self.client.as_ref(), self.endpoint.as_deref())
        else {
            return;
        };
        let payload = encode_export_request(
            &self.service_name,
            self.deployment_environment.as_deref(),
            batch,
        );
        let mut req = client
            .post(endpoint)
            .header(reqwest::header::CONTENT_TYPE, "application/json")
            .json(&payload);
        for (k, v) in &self.headers {
            req = req.header(k.as_str(), v.as_str());
        }
        match req.send().await {
            Ok(resp) if resp.status().is_success() => {
                self.exported_spans
                    .fetch_add(batch.len() as u64, Ordering::Relaxed);
            }
            Ok(resp) => {
                self.export_failures.fetch_add(1, Ordering::Relaxed);
                tracing::debug!(
                    target: "helios::observability",
                    status = %resp.status(),
                    spans = batch.len(),
                    "OTLP HTTP/JSON export returned non-success status"
                );
            }
            Err(err) => {
                self.export_failures.fetch_add(1, Ordering::Relaxed);
                tracing::debug!(
                    target: "helios::observability",
                    error = %err,
                    spans = batch.len(),
                    "OTLP HTTP/JSON export failed"
                );
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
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

    #[tokio::test]
    async fn exporter_posts_otlp_json_and_tracks_drops() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut buf = vec![0u8; 16 * 1024];
            let mut collected = Vec::new();
            loop {
                let n = sock.read(&mut buf).await.unwrap();
                if n == 0 {
                    break;
                }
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
                        sock.write_all(
                            b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}",
                        )
                        .await
                        .unwrap();
                        let body = collected[pos + 4..pos + 4 + len].to_vec();
                        return (head.into_owned(), String::from_utf8(body).unwrap());
                    }
                }
            }
            panic!("incomplete HTTP request");
        });

        let mut cfg = ObservabilityConfig {
            enabled: true,
            otlp_endpoint: Some(format!("http://{addr}/v1/traces")),
            service_name: "proxy-test".to_string(),
            max_queue_size: 1,
            max_batch_size: 1,
            export_interval_ms: 50,
            export_timeout_ms: 2000,
            ..Default::default()
        };
        cfg.headers.insert("x-test-hdr".into(), "ok".into());
        let exporter = OtlpExporter::new(&cfg).unwrap();
        let make_span = |name: &str| SpanRecord {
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
        };
        exporter.enqueue(make_span("first"));
        exporter.enqueue(make_span("dropped"));
        exporter.flush_all().await;

        let stats = exporter.stats();
        assert_eq!(stats.exported_spans, 1);
        assert_eq!(stats.dropped_spans, 1);
        assert_eq!(stats.export_failures, 0);
        assert_eq!(stats.queued_spans, 0);

        let (head, body) = server.await.unwrap();
        assert!(head.contains("POST /v1/traces HTTP/1.1"));
        assert!(head.to_ascii_lowercase().contains("x-test-hdr: ok"));
        let json: Value = serde_json::from_str(&body).unwrap();
        assert_eq!(
            json["resourceSpans"][0]["scopeSpans"][0]["spans"][0]["name"],
            "first"
        );
    }
}
