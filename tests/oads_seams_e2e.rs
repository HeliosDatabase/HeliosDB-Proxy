#![cfg(feature = "oads")]
//! End-to-end verification of Open Agent Data Standards (OADS) Phases A/B/C hook seams
//! against an in-process mock PostgreSQL backend and a live `ProxyServer`.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use heliosdb_proxy::backend::{tls::default_client_config, BackendClient, BackendConfig, TlsMode};
use heliosdb_proxy::config::{NodeConfig, NodeRole, ProxyConfig};
use heliosdb_proxy::oads::{
    OadsAgentWasmHook, OadsAuthLeaseHook, OadsBudgetHook, OadsBudgetReservation,
    OadsCausalTraceHook, OadsColumnDef, OadsColumnMeta, OadsContractRewriteHook, OadsFuture,
    OadsHttpHook, OadsMcpHook, OadsMcpToolDef, OadsMcpToolResult, OadsMeshEvent,
    OadsMeshSemanticHook, OadsPreQueryAction, OadsQueryHook, OadsRefusal, OadsRegistry,
    OadsRequestContext, OadsResponseHook, OadsResponseSummary, OadsRowAction, OadsSemCacheHit,
    OadsSemCacheHook, OadsSessionAttributes, OadsShadowCutHook, OadsShadowParityEvent,
    OadsStartupAction, OadsStartupContext, OadsSyntheticResult, OadsTraceSpan, OadsWasmPolicy,
};
use heliosdb_proxy::server::ProxyServer;
use heliosdb_proxy::shadow_execute::{shadow_execute_with_oads, ShadowBudget};
use heliosdb_proxy::upgrade_orchestrator::{PlanRequest, UpgradeOrchestrator};
use serde_json::{json, Value};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

const TEST_TIMEOUT: Duration = Duration::from_secs(10);

fn free_addr() -> SocketAddr {
    let std_listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind ephemeral port");
    let addr = std_listener.local_addr().expect("local_addr");
    drop(std_listener);
    addr
}

fn wire_frame(tag: u8, body: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(5 + body.len());
    out.push(tag);
    out.extend_from_slice(&((body.len() + 4) as u32).to_be_bytes());
    out.extend_from_slice(body);
    out
}

fn row_desc_frame(cols: &[&str]) -> Vec<u8> {
    let mut body = Vec::new();
    body.extend_from_slice(&(cols.len() as u16).to_be_bytes());
    for col in cols {
        body.extend_from_slice(col.as_bytes());
        body.push(0);
        body.extend_from_slice(&0i32.to_be_bytes());
        body.extend_from_slice(&0i16.to_be_bytes());
        body.extend_from_slice(&25u32.to_be_bytes()); // TEXTOID
        body.extend_from_slice(&(-1i16).to_be_bytes());
        body.extend_from_slice(&(-1i32).to_be_bytes());
        body.extend_from_slice(&0i16.to_be_bytes());
    }
    wire_frame(b'T', &body)
}

fn data_row_frame(cells: &[Option<&str>]) -> Vec<u8> {
    let mut body = Vec::new();
    body.extend_from_slice(&(cells.len() as u16).to_be_bytes());
    for cell in cells {
        match cell {
            None => body.extend_from_slice(&(-1i32).to_be_bytes()),
            Some(s) => {
                body.extend_from_slice(&(s.len() as i32).to_be_bytes());
                body.extend_from_slice(s.as_bytes());
            }
        }
    }
    wire_frame(b'D', &body)
}

fn command_complete_frame(tag: &str) -> Vec<u8> {
    let mut body = tag.as_bytes().to_vec();
    body.push(0);
    wire_frame(b'C', &body)
}

fn ready_frame(status: u8) -> Vec<u8> {
    vec![b'Z', 0, 0, 0, 5, status]
}

#[derive(Default)]
struct MockBackendState {
    startup_params: Mutex<Vec<HashMap<String, String>>>,
    received_queries: Mutex<Vec<(String, String)>>, // (database, sql)
}

struct MockPgBackend {
    addr: SocketAddr,
    state: Arc<MockBackendState>,
}

impl MockPgBackend {
    async fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind mock pg");
        let addr = listener.local_addr().expect("mock pg addr");
        let state = Arc::new(MockBackendState::default());
        let accept_state = Arc::clone(&state);
        tokio::spawn(async move {
            while let Ok((sock, _)) = listener.accept().await {
                tokio::spawn(Self::serve(sock, Arc::clone(&accept_state)));
            }
        });
        Self { addr, state }
    }

    async fn serve(mut sock: TcpStream, state: Arc<MockBackendState>) {
        let mut params = HashMap::new();
        loop {
            let Ok(len) = sock.read_u32().await else {
                return;
            };
            if len < 8 {
                return;
            }
            let mut body = vec![0u8; len as usize - 4];
            if sock.read_exact(&mut body).await.is_err() {
                return;
            }
            let code = u32::from_be_bytes([body[0], body[1], body[2], body[3]]);
            if code == 80877103 {
                // SSLRequest -> decline SSL.
                if sock.write_all(b"N").await.is_err() {
                    return;
                }
                continue;
            }
            let mut pos = 4usize;
            while pos < body.len() {
                let Some(k_nul) = body[pos..].iter().position(|&b| b == 0) else {
                    break;
                };
                if k_nul == 0 {
                    break;
                }
                let key = String::from_utf8_lossy(&body[pos..pos + k_nul]).into_owned();
                pos += k_nul + 1;
                let Some(v_nul) = body[pos..].iter().position(|&b| b == 0) else {
                    break;
                };
                let val = String::from_utf8_lossy(&body[pos..pos + v_nul]).into_owned();
                pos += v_nul + 1;
                params.insert(key, val);
            }
            break;
        }
        let db = params
            .get("database")
            .cloned()
            .unwrap_or_else(|| "postgres".into());
        state.startup_params.lock().unwrap().push(params);

        // Trust auth OK + ParameterStatus + ReadyForQuery.
        let mut startup_ok = wire_frame(b'R', &0u32.to_be_bytes());
        let mut ps = b"server_version\0".to_vec();
        ps.extend_from_slice(b"18.4\0");
        startup_ok.extend_from_slice(&wire_frame(b'S', &ps));
        startup_ok.extend_from_slice(&ready_frame(b'I'));
        if sock.write_all(&startup_ok).await.is_err() {
            return;
        }

        let mut prepared: HashMap<String, String> = HashMap::new();
        let mut unnamed_sql = String::new();
        let mut pending_ext_reply = Vec::new();
        while let Ok(tag) = sock.read_u8().await {
            let Ok(len) = sock.read_u32().await else {
                return;
            };
            if len < 4 {
                return;
            }
            let mut payload = vec![0u8; len as usize - 4];
            if sock.read_exact(&mut payload).await.is_err() {
                return;
            }
            match tag {
                b'Q' => {
                    let end = payload
                        .iter()
                        .position(|&b| b == 0)
                        .unwrap_or(payload.len());
                    let sql = String::from_utf8_lossy(&payload[..end]).into_owned();
                    state
                        .received_queries
                        .lock()
                        .unwrap()
                        .push((db.clone(), sql.clone()));
                    let mut resp = Self::answer_sql(&db, &sql, true, true);
                    resp.extend_from_slice(&ready_frame(b'I'));
                    if sock.write_all(&resp).await.is_err() {
                        return;
                    }
                }
                b'P' => {
                    let mut parts = payload.split(|&b| b == 0);
                    let name = String::from_utf8_lossy(parts.next().unwrap_or(&[])).into_owned();
                    let sql = String::from_utf8_lossy(parts.next().unwrap_or(&[])).into_owned();
                    if name.is_empty() {
                        unnamed_sql = sql;
                    } else {
                        prepared.insert(name, sql);
                    }
                    pending_ext_reply.extend_from_slice(&wire_frame(b'1', &[]));
                }
                b'D' => {
                    let kind = payload.first().copied().unwrap_or(b'S');
                    if kind == b'S' {
                        pending_ext_reply.extend_from_slice(&wire_frame(b't', &[0, 0]));
                    }
                    let sql = if kind == b'S' {
                        let name_bytes = payload.get(1..).unwrap_or(&[]);
                        let end = name_bytes
                            .iter()
                            .position(|&b| b == 0)
                            .unwrap_or(name_bytes.len());
                        let name = String::from_utf8_lossy(&name_bytes[..end]);
                        if name.is_empty() {
                            unnamed_sql.clone()
                        } else {
                            prepared.get(name.as_ref()).cloned().unwrap_or_default()
                        }
                    } else {
                        unnamed_sql.clone()
                    };
                    let (cols, _) = Self::rows_for(&db, &sql);
                    if cols.is_empty() {
                        pending_ext_reply.extend_from_slice(&wire_frame(b'n', &[]));
                    } else {
                        pending_ext_reply.extend_from_slice(&row_desc_frame(&cols));
                    }
                }
                b'B' => {
                    let mut parts = payload.split(|&b| b == 0);
                    let _portal = parts.next();
                    let stmt_name =
                        String::from_utf8_lossy(parts.next().unwrap_or(&[])).into_owned();
                    if !stmt_name.is_empty() {
                        if let Some(s) = prepared.get(&stmt_name) {
                            unnamed_sql = s.clone();
                        }
                    }
                    pending_ext_reply.extend_from_slice(&wire_frame(b'2', &[]));
                }
                b'E' => {
                    let sql = unnamed_sql.clone();
                    state
                        .received_queries
                        .lock()
                        .unwrap()
                        .push((db.clone(), sql.clone()));
                    pending_ext_reply.extend_from_slice(&Self::answer_sql(&db, &sql, false, true));
                }
                b'H' => {
                    if sock.write_all(&pending_ext_reply).await.is_err() {
                        return;
                    }
                    pending_ext_reply.clear();
                }
                b'S' => {
                    pending_ext_reply.extend_from_slice(&ready_frame(b'I'));
                    if sock.write_all(&pending_ext_reply).await.is_err() {
                        return;
                    }
                    pending_ext_reply.clear();
                }
                b'C' => {
                    pending_ext_reply.extend_from_slice(&wire_frame(b'3', &[]));
                }
                b'X' => return,
                _ => {}
            }
        }
    }

    fn rows_for(db: &str, sql: &str) -> (Vec<&'static str>, Vec<Vec<Option<&'static str>>>) {
        let lower = sql.to_ascii_lowercase();
        if lower.contains("from users_v2") {
            (
                vec!["id", "email", "secret"],
                vec![
                    vec![Some("1"), Some("alice@v2.example"), Some("s3cr3t")],
                    vec![Some("2"), Some("DROP_ME"), Some("hidden")],
                ],
            )
        } else if lower.contains("from docs") {
            (
                vec!["id", "body"],
                vec![vec![Some("10"), Some("untrusted rag chunk")]],
            )
        } else if lower.contains("from users") {
            (
                vec!["id", "email", "secret"],
                vec![
                    vec![Some("1"), Some("alice@v1.example"), Some("top-secret")],
                    vec![Some("2"), Some("DROP_ME"), Some("hidden")],
                ],
            )
        } else if lower.contains("from items") {
            (
                vec!["id", "db"],
                vec![vec![
                    Some("42"),
                    Some(if db.contains("feature") {
                        "feature"
                    } else {
                        "main"
                    }),
                ]],
            )
        } else if lower.contains("pg_is_in_recovery") {
            (vec!["pg_is_in_recovery"], vec![vec![Some("f")]])
        } else if lower.starts_with("select") {
            (vec!["ok"], vec![vec![Some("1")]])
        } else {
            (vec![], vec![])
        }
    }

    fn answer_sql(db: &str, sql: &str, include_desc: bool, include_rows: bool) -> Vec<u8> {
        let upper = sql.trim_start().to_ascii_uppercase();
        if upper.starts_with("INSERT") || upper.starts_with("UPDATE") || upper.starts_with("DELETE")
        {
            return command_complete_frame("UPDATE 1");
        }
        let (cols, rows) = Self::rows_for(db, sql);
        if cols.is_empty() {
            return command_complete_frame("SELECT 0");
        }
        let mut out = Vec::new();
        if include_desc {
            out.extend_from_slice(&row_desc_frame(&cols));
        }
        if include_rows {
            for r in &rows {
                out.extend_from_slice(&data_row_frame(r));
            }
            out.extend_from_slice(&command_complete_frame(&format!("SELECT {}", rows.len())));
        }
        out
    }
}

struct PgWireClient {
    sock: TcpStream,
}

impl PgWireClient {
    async fn connect(addr: SocketAddr, params: &[(&str, &str)]) -> Result<Self, String> {
        let mut sock = TcpStream::connect(addr)
            .await
            .map_err(|e| format!("connect: {e}"))?;
        let mut body = Vec::new();
        body.extend_from_slice(&196608u32.to_be_bytes());
        for (k, v) in params {
            body.extend_from_slice(k.as_bytes());
            body.push(0);
            body.extend_from_slice(v.as_bytes());
            body.push(0);
        }
        body.push(0);
        let len = (body.len() + 4) as u32;
        sock.write_all(&len.to_be_bytes()).await.unwrap();
        sock.write_all(&body).await.unwrap();
        loop {
            let tag = sock
                .read_u8()
                .await
                .map_err(|e| format!("read startup tag: {e}"))?;
            let flen = sock
                .read_u32()
                .await
                .map_err(|e| format!("read startup len: {e}"))?;
            let mut payload = vec![0u8; flen as usize - 4];
            sock.read_exact(&mut payload)
                .await
                .map_err(|e| format!("read startup payload: {e}"))?;
            match tag {
                b'Z' => return Ok(Self { sock }),
                b'E' => return Err(String::from_utf8_lossy(&payload).into_owned()),
                _ => {}
            }
        }
    }

    async fn read_until_ready(&mut self) -> Vec<(u8, Vec<u8>)> {
        let mut frames = Vec::new();
        loop {
            let tag = self.sock.read_u8().await.expect("read tag");
            let flen = self.sock.read_u32().await.expect("read len");
            let mut payload = vec![0u8; flen as usize - 4];
            self.sock
                .read_exact(&mut payload)
                .await
                .expect("read payload");
            frames.push((tag, payload));
            if tag == b'Z' {
                break;
            }
        }
        frames
    }

    async fn simple_query(&mut self, sql: &str) -> Vec<(u8, Vec<u8>)> {
        let mut body = sql.as_bytes().to_vec();
        body.push(0);
        let frame = wire_frame(b'Q', &body);
        self.sock.write_all(&frame).await.expect("write Q");
        self.read_until_ready().await
    }

    async fn send_raw(&mut self, bytes: &[u8]) -> Vec<(u8, Vec<u8>)> {
        self.sock.write_all(bytes).await.expect("write ext");
        self.read_until_ready().await
    }
}

fn parse_frame_rows(frames: &[(u8, Vec<u8>)]) -> Vec<Vec<Option<String>>> {
    let mut rows = Vec::new();
    for (tag, payload) in frames {
        if *tag != b'D' || payload.len() < 2 {
            continue;
        }
        let count = u16::from_be_bytes([payload[0], payload[1]]) as usize;
        let mut pos = 2usize;
        let mut row = Vec::with_capacity(count);
        for _ in 0..count {
            let len = i32::from_be_bytes([
                payload[pos],
                payload[pos + 1],
                payload[pos + 2],
                payload[pos + 3],
            ]);
            pos += 4;
            if len < 0 {
                row.push(None);
            } else {
                let u = len as usize;
                row.push(Some(
                    String::from_utf8_lossy(&payload[pos..pos + u]).into_owned(),
                ));
                pos += u;
            }
        }
        rows.push(row);
    }
    rows
}

fn find_error_sqlstate(frames: &[(u8, Vec<u8>)]) -> Option<String> {
    for (tag, payload) in frames {
        if *tag != b'E' {
            continue;
        }
        let mut pos = 0usize;
        while pos < payload.len() && payload[pos] != 0 {
            let field = payload[pos];
            pos += 1;
            let end = payload[pos..].iter().position(|&b| b == 0)? + pos;
            if field == b'C' {
                return Some(String::from_utf8_lossy(&payload[pos..end]).into_owned());
            }
            pos = end + 1;
        }
    }
    None
}

async fn send_http(
    addr: SocketAddr,
    method: &str,
    path: &str,
    headers: &[(&str, &str)],
    body: &str,
) -> (u16, HashMap<String, String>, String) {
    let mut sock = TcpStream::connect(addr).await.expect("connect http");
    let mut req = format!(
        "{method} {path} HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n",
        body.len()
    );
    for (k, v) in headers {
        req.push_str(&format!("{k}: {v}\r\n"));
    }
    req.push_str("\r\n");
    req.push_str(body);
    sock.write_all(req.as_bytes()).await.expect("write http");
    let mut raw = Vec::new();
    sock.read_to_end(&mut raw).await.expect("read http");
    let text = String::from_utf8_lossy(&raw).into_owned();
    let (head, resp_body) = text.split_once("\r\n\r\n").expect("http split");
    let mut lines = head.lines();
    let status_line = lines.next().expect("status line");
    let status: u16 = status_line
        .split_whitespace()
        .nth(1)
        .expect("status code")
        .parse()
        .expect("parse status");
    let mut out_headers = HashMap::new();
    for line in lines {
        if let Some((k, v)) = line.split_once(':') {
            out_headers.insert(k.trim().to_ascii_lowercase(), v.trim().to_string());
        }
    }
    (status, out_headers, resp_body.to_string())
}

// ── Combined Phases A/B/C Test Hook Suite ────────────────────────────────────

struct CombinedOadsHook {
    synth_calls: AtomicU32,
    lease_expired: AtomicBool,
    budget_remaining: AtomicU64,
    spans_ended: AtomicU32,
    parity_events: Mutex<Vec<OadsShadowParityEvent>>,
    mesh_events: Mutex<Vec<OadsMeshEvent>>,
    cutover_allow: AtomicBool,
    semcache: Mutex<Option<OadsSyntheticResult>>,
}

impl CombinedOadsHook {
    fn new(budget: u64) -> Self {
        Self {
            synth_calls: AtomicU32::new(0),
            lease_expired: AtomicBool::new(false),
            budget_remaining: AtomicU64::new(budget),
            spans_ended: AtomicU32::new(0),
            parity_events: Mutex::new(Vec::new()),
            mesh_events: Mutex::new(Vec::new()),
            cutover_allow: AtomicBool::new(true),
            semcache: Mutex::new(None),
        }
    }
}

impl OadsAuthLeaseHook for CombinedOadsHook {
    fn on_startup<'a>(
        &'a self,
        startup: &'a OadsStartupContext,
    ) -> OadsFuture<'a, OadsStartupAction> {
        Box::pin(async move {
            if let Some(lease) = startup.oads_params.get("oads.lease") {
                if !lease.starts_with("dl1.") {
                    return OadsStartupAction::Deny(OadsRefusal::new(
                        "DL001",
                        "invalid DataLease token prefix",
                        403,
                    ));
                }
                return OadsStartupAction::Allow(OadsSessionAttributes {
                    lease_id: Some(lease.clone()),
                    lease_expires_at_unix: u64::MAX,
                    ..OadsSessionAttributes::default()
                });
            }
            OadsStartupAction::Allow(OadsSessionAttributes::default())
        })
    }

    fn check_lease(&self, _ctx: &OadsRequestContext) -> Result<(), Box<OadsRefusal>> {
        if self.lease_expired.load(Ordering::Acquire) {
            Err(Box::new(OadsRefusal::new(
                "DL001",
                "DataLease expired mid-session",
                403,
            )))
        } else {
            Ok(())
        }
    }
}

impl OadsContractRewriteHook for CombinedOadsHook {
    fn rewrite_for_contract<'a>(
        &'a self,
        _ctx: &'a OadsRequestContext,
        sql: &'a str,
        schema_version: Option<&'a str>,
    ) -> OadsFuture<'a, Result<Option<String>, OadsRefusal>> {
        Box::pin(async move {
            match schema_version {
                Some("v0-deprecated") => Err(OadsRefusal::new(
                    "CS001",
                    "schema contract v0-deprecated is retired",
                    409,
                )),
                Some("v2")
                    if sql.to_ascii_lowercase().contains("from users")
                        && !sql.to_ascii_lowercase().contains("from users_v2") =>
                {
                    Ok(Some(sql.replace("users", "users_v2")))
                }
                _ => Ok(None),
            }
        })
    }
}

impl OadsAgentWasmHook for CombinedOadsHook {
    fn policy_for(&self, _ctx: &OadsRequestContext, plugin_name: &str) -> OadsWasmPolicy {
        OadsWasmPolicy {
            max_fuel: if plugin_name == "strict" {
                50_000
            } else {
                500_000
            },
            max_memory_bytes: 8 * 1024 * 1024,
            allow_taint_clear: false,
            allowed_capabilities: vec!["kv_read".into()],
        }
    }
}

impl OadsBudgetHook for CombinedOadsHook {
    fn check_budget<'a>(
        &'a self,
        _ctx: &'a OadsRequestContext,
        _sql: &'a str,
        estimated_cost: u64,
    ) -> OadsFuture<'a, Result<OadsBudgetReservation, OadsRefusal>> {
        Box::pin(async move {
            let cur = self.budget_remaining.load(Ordering::Acquire);
            if cur < estimated_cost {
                return Err(OadsRefusal::new("BS001", "budget exhausted", 429)
                    .with_header("X-OADS-Budget-Remaining", cur.to_string()));
            }
            let next = cur - estimated_cost;
            self.budget_remaining.store(next, Ordering::Release);
            Ok(OadsBudgetReservation {
                id: "resv-1".into(),
                estimated_cost,
                remaining_budget: next,
                extra_headers: vec![("X-OADS-Budget-Remaining".into(), next.to_string())],
            })
        })
    }
}

impl OadsCausalTraceHook for CombinedOadsHook {
    fn on_span_start(&self, ctx: &OadsRequestContext, _sql: &str) -> OadsTraceSpan {
        let parent = ctx
            .header("traceparent")
            .map(str::to_string)
            .or_else(|| ctx.session.traceparent.read().clone());
        OadsTraceSpan {
            trace_id: "trace-oads-1".into(),
            span_id: "span-1".into(),
            parent_span_id: parent,
        }
    }

    fn on_span_end(
        &self,
        _ctx: &OadsRequestContext,
        _span: OadsTraceSpan,
        lsn: u64,
        _rows: u64,
        _error: Option<&str>,
    ) -> Vec<(String, String)> {
        self.spans_ended.fetch_add(1, Ordering::Release);
        vec![("X-Causal-LSN".into(), lsn.to_string())]
    }
}

impl OadsSemCacheHook for CombinedOadsHook {
    fn lookup<'a>(
        &'a self,
        _ctx: &'a OadsRequestContext,
        sql: &'a str,
    ) -> OadsFuture<'a, Option<OadsSemCacheHit>> {
        Box::pin(async move {
            if !sql.to_ascii_lowercase().contains("select semcache_probe") {
                return None;
            }
            let guard = self.semcache.lock().unwrap();
            guard.clone().map(|result| OadsSemCacheHit {
                result,
                similarity: 0.9925,
                cache_key: "sc-key-1".into(),
            })
        })
    }

    fn invalidate_tables(&self, tables: &[String]) {
        if tables
            .iter()
            .any(|t| t.eq_ignore_ascii_case("semcache_probe"))
        {
            *self.semcache.lock().unwrap() = None;
        }
    }
}

impl OadsQueryHook for CombinedOadsHook {
    fn pre_query<'a>(
        &'a self,
        ctx: &'a OadsRequestContext,
        sql: &'a str,
    ) -> OadsFuture<'a, OadsPreQueryAction> {
        Box::pin(async move {
            let trimmed = sql.trim().trim_end_matches(';');
            if trimmed.eq_ignore_ascii_case("SELECT oads_synth") {
                let n = self.synth_calls.fetch_add(1, Ordering::AcqRel) + 1;
                return OadsPreQueryAction::Reply(
                    OadsSyntheticResult::single_text("call_n", n.to_string(), "SELECT 1")
                        .with_header("X-OADS-Synth", "yes"),
                );
            }
            if trimmed.eq_ignore_ascii_case("SELECT oads_refuse") {
                return OadsPreQueryAction::Refuse(
                    OadsRefusal::new("OA001", "blocked by query hook", 403)
                        .with_header("X-OADS-Refused", "true"),
                );
            }
            if trimmed.eq_ignore_ascii_case("SELECT oads_rewrite") {
                return OadsPreQueryAction::Rewrite("SELECT * FROM users".into());
            }
            if trimmed.eq_ignore_ascii_case("SELECT * FROM items") {
                return OadsPreQueryAction::RouteBranch("feature".into());
            }
            if trimmed
                .to_ascii_uppercase()
                .starts_with("INSERT INTO PROTECTED")
                && (ctx.session.taint_mask.load(Ordering::Acquire) & 0x0002) != 0
            {
                return OadsPreQueryAction::Refuse(OadsRefusal::new(
                    "TT001",
                    "tainted session write blocked",
                    403,
                ));
            }
            OadsPreQueryAction::Forward
        })
    }
}

impl OadsResponseHook for CombinedOadsHook {
    fn on_data_row(
        &self,
        ctx: &OadsRequestContext,
        tables: &[String],
        columns: &[OadsColumnMeta],
        row: &[Option<Vec<u8>>],
    ) -> OadsRowAction {
        if tables.iter().any(|t| t.eq_ignore_ascii_case("docs")) {
            ctx.session.join_taint_mask(0x0002);
        }
        // Drop rows tagged DROP_ME.
        if row
            .iter()
            .flatten()
            .any(|cell| cell.as_slice() == b"DROP_ME")
        {
            return OadsRowAction::Drop;
        }
        // GhostBranch / PII masking on `secret`.
        if let Some(idx) = columns.iter().position(|c| c.name == "secret") {
            let mut next = row.to_vec();
            next[idx] = Some(b"[MASKED]".to_vec());
            return OadsRowAction::Transform(next);
        }
        OadsRowAction::Keep
    }

    fn on_response_complete(&self, _ctx: &OadsRequestContext, _summary: &OadsResponseSummary) {}
}

impl OadsHttpHook for CombinedOadsHook {
    fn before_request<'a>(
        &'a self,
        ctx: &'a OadsRequestContext,
    ) -> OadsFuture<'a, Result<Vec<(String, String)>, OadsRefusal>> {
        Box::pin(async move {
            if let Some(tp) = ctx.header("traceparent") {
                *ctx.session.traceparent.write() = Some(tp.to_string());
            }
            Ok(vec![("X-OADS-Http".into(), "active".into())])
        })
    }

    fn after_response(&self, _ctx: &OadsRequestContext, status: u16) -> Vec<(String, String)> {
        vec![("X-OADS-Status".into(), status.to_string())]
    }
}

impl OadsMcpHook for CombinedOadsHook {
    fn extra_tools(&self) -> Vec<OadsMcpToolDef> {
        vec![OadsMcpToolDef {
            name: "oads_echo".into(),
            description: "Echo input for OADS MCP seam testing.".into(),
            input_schema: json!({
                "type": "object",
                "properties": { "msg": { "type": "string" } },
                "required": ["msg"]
            }),
        }]
    }

    fn before_tool_call<'a>(
        &'a self,
        _ctx: &'a OadsRequestContext,
        tool_name: &'a str,
        _args: &'a Value,
    ) -> OadsFuture<'a, Result<(), OadsRefusal>> {
        Box::pin(async move {
            if tool_name == "forbidden_tool" {
                Err(OadsRefusal::new("OA002", "tool forbidden", 403))
            } else {
                Ok(())
            }
        })
    }

    fn call_tool<'a>(
        &'a self,
        _ctx: &'a OadsRequestContext,
        tool_name: &'a str,
        args: &'a Value,
    ) -> OadsFuture<'a, Option<Result<OadsMcpToolResult, OadsRefusal>>> {
        Box::pin(async move {
            if tool_name != "oads_echo" {
                return None;
            }
            let msg = args
                .get("msg")
                .and_then(Value::as_str)
                .unwrap_or("empty")
                .to_string();
            Some(Ok(OadsMcpToolResult {
                text: format!("echo:{msg}"),
                structured_content: Some(json!({ "echo": msg })),
                extra_headers: vec![("X-OADS-Tool".into(), "oads_echo".into())],
            }))
        })
    }
}

impl OadsShadowCutHook for CombinedOadsHook {
    fn on_shadow_parity(&self, event: &OadsShadowParityEvent) {
        self.parity_events.lock().unwrap().push(event.clone());
    }

    fn approve_cutover(
        &self,
        _job_id: uuid::Uuid,
        _from_addr: &str,
        _to_addr: &str,
        _validated_rows: u64,
    ) -> Result<(), Box<OadsRefusal>> {
        if self.cutover_allow.load(Ordering::Acquire) {
            Ok(())
        } else {
            Err(Box::new(OadsRefusal::new(
                "SC001",
                "parity gate denied cutover",
                409,
            )))
        }
    }
}

impl OadsMeshSemanticHook for CombinedOadsHook {
    fn on_mesh_event(&self, event: &OadsMeshEvent) {
        self.mesh_events.lock().unwrap().push(event.clone());
    }

    fn rewrite_semantic<'a>(
        &'a self,
        _ctx: &'a OadsRequestContext,
        sql: &'a str,
    ) -> OadsFuture<'a, Result<Option<String>, OadsRefusal>> {
        Box::pin(async move {
            if sql.trim().eq_ignore_ascii_case("ASK active users") {
                Ok(Some("SELECT * FROM users".into()))
            } else {
                Ok(None)
            }
        })
    }
}

#[tokio::test]
async fn oads_phases_a_b_c_seams_end_to_end() {
    let backend = MockPgBackend::start().await;
    let mirror_backend = MockPgBackend::start().await;
    let proxy_addr = free_addr();
    let http_addr = free_addr();
    let mcp_addr = free_addr();

    let hook = Arc::new(CombinedOadsHook::new(500));
    *hook.semcache.lock().unwrap() = Some(OadsSyntheticResult {
        columns: vec![OadsColumnDef::text("cached")],
        rows: vec![vec![Some("yes".into())]],
        command_tag: "SELECT 1".into(),
        extra_headers: Vec::new(),
    });

    let registry = OadsRegistry::builder()
        .with_auth_lease_hook(Arc::clone(&hook) as Arc<dyn OadsAuthLeaseHook>)
        .with_contract_rewrite_hook(Arc::clone(&hook) as Arc<dyn OadsContractRewriteHook>)
        .with_agent_wasm_hook(Arc::clone(&hook) as Arc<dyn OadsAgentWasmHook>)
        .with_budget_hook(Arc::clone(&hook) as Arc<dyn OadsBudgetHook>)
        .with_causal_trace_hook(Arc::clone(&hook) as Arc<dyn OadsCausalTraceHook>)
        .with_sem_cache_hook(Arc::clone(&hook) as Arc<dyn OadsSemCacheHook>)
        .with_query_hook(Arc::clone(&hook) as Arc<dyn OadsQueryHook>)
        .with_response_hook(Arc::clone(&hook) as Arc<dyn OadsResponseHook>)
        .with_http_hook(Arc::clone(&hook) as Arc<dyn OadsHttpHook>)
        .with_mcp_hook(Arc::clone(&hook) as Arc<dyn OadsMcpHook>)
        .with_shadow_cut_hook(Arc::clone(&hook) as Arc<dyn OadsShadowCutHook>)
        .with_mesh_semantic_hook(Arc::clone(&hook) as Arc<dyn OadsMeshSemanticHook>)
        .build();

    let mut cfg = ProxyConfig {
        listen_address: proxy_addr.to_string(),
        admin_address: free_addr().to_string(),
        ..ProxyConfig::default()
    };
    let mut primary = NodeConfig::new("127.0.0.1", backend.addr.port());
    primary.role = NodeRole::Primary;
    primary.weight = 1;
    primary.enabled = true;
    primary.name = Some("primary".into());
    cfg.nodes = vec![primary];
    cfg.oads.enabled = true;
    cfg.branch.route_enabled = true;
    cfg.http_gateway.enabled = true;
    cfg.http_gateway.listen_address = http_addr.to_string();
    cfg.http_gateway.backend_host = "127.0.0.1".into();
    cfg.http_gateway.backend_port = backend.addr.port();
    cfg.http_gateway.backend_user = "postgres".into();
    cfg.http_gateway.backend_database = Some("main".into());
    cfg.mcp.enabled = true;
    cfg.mcp.listen_address = mcp_addr.to_string();
    cfg.mcp.backend_host = "127.0.0.1".into();
    cfg.mcp.backend_port = backend.addr.port();
    cfg.mcp.backend_user = "postgres".into();
    cfg.mcp.backend_database = Some("main".into());
    cfg.mcp.read_only = false;
    cfg.mirror.enabled = true;
    cfg.mirror.sample_rate = 1.0;
    cfg.mirror.writes_only = true;
    cfg.mirror.backend_host = "127.0.0.1".into();
    cfg.mirror.backend_port = mirror_backend.addr.port();
    cfg.mirror.backend_user = "postgres".into();

    let server = Arc::new(
        ProxyServer::new(cfg)
            .expect("build proxy")
            .with_oads_registry(Arc::clone(&registry)),
    );
    let run_server = Arc::clone(&server);
    let server_task = tokio::spawn(async move {
        let _ = run_server.run().await;
    });

    tokio::time::sleep(Duration::from_millis(150)).await;

    // 1. Phase B DataLease startup denial (`DL001`) + valid lease acceptance & param stripping.
    let denied = PgWireClient::connect(
        proxy_addr,
        &[
            ("user", "postgres"),
            ("database", "main"),
            ("oads.lease", "bad-token"),
        ],
    )
    .await;
    let denied_err = match denied {
        Ok(_) => panic!("expected DL001 startup denial"),
        Err(e) => e,
    };
    assert!(
        denied_err.contains("DL001"),
        "unexpected error: {denied_err}"
    );

    let mut client = PgWireClient::connect(
        proxy_addr,
        &[
            ("user", "postgres"),
            ("database", "main"),
            ("oads.lease", "dl1.session-ok"),
            ("oads.actor_role", "analyst"),
        ],
    )
    .await
    .expect("valid lease connects");

    // 2. Phase A Simple Query: Reply, Refuse, Rewrite, RouteBranch, and outbound DataRow hooks.
    let synth = client.simple_query("SELECT oads_synth").await;
    assert_eq!(parse_frame_rows(&synth), vec![vec![Some("1".into())]]);
    assert_eq!(hook.synth_calls.load(Ordering::Acquire), 1);

    let refused = client.simple_query("SELECT oads_refuse").await;
    assert_eq!(find_error_sqlstate(&refused).as_deref(), Some("OA001"));

    let rewritten = client.simple_query("SELECT oads_rewrite").await;
    assert_eq!(
        parse_frame_rows(&rewritten),
        vec![vec![
            Some("1".into()),
            Some("alice@v1.example".into()),
            Some("[MASKED]".into()),
        ]]
    );

    // Ensure startup `oads.*` params never leaked to the mock backend.
    for p in backend.state.startup_params.lock().unwrap().iter() {
        assert!(
            p.keys().all(|k| !k.starts_with("oads.")),
            "oads.* leaked to backend: {p:?}"
        );
    }

    // Read-only `oads.trust_envelope` GUC cannot be lowered.
    let guc_refuse = client
        .simple_query("SET oads.trust_envelope = '0x0000'")
        .await;
    assert_eq!(find_error_sqlstate(&guc_refuse).as_deref(), Some("TT001"));

    // Phase B ContractSQL rewrite & CS001 refusal.
    let set_v2 = client.simple_query("SET oads.schema_version = 'v2'").await;
    assert!(find_error_sqlstate(&set_v2).is_none());
    let v2_rows = client.simple_query("SELECT * FROM users").await;
    assert_eq!(
        parse_frame_rows(&v2_rows),
        vec![vec![
            Some("1".into()),
            Some("alice@v2.example".into()),
            Some("[MASKED]".into()),
        ]]
    );
    let _ = client
        .simple_query("SET oads.schema_version = 'v0-deprecated'")
        .await;
    let cs_err = client.simple_query("SELECT * FROM users").await;
    assert_eq!(find_error_sqlstate(&cs_err).as_deref(), Some("CS001"));
    let _ = client.simple_query("SET oads.schema_version = ''").await;

    // Phase C SemanticSQL rewrite.
    let sem_rows = client.simple_query("ASK active users").await;
    assert_eq!(
        parse_frame_rows(&sem_rows),
        vec![vec![
            Some("1".into()),
            Some("alice@v1.example".into()),
            Some("[MASKED]".into()),
        ]]
    );

    // Phase A RouteBranch moves session to `feature` branch DB.
    let branch_rows = client.simple_query("SELECT * FROM items").await;
    assert_eq!(
        parse_frame_rows(&branch_rows),
        vec![vec![Some("42".into()), Some("feature".into())]]
    );

    // 3. Phase A Extended Protocol: prepare-only cycle then execute cycle must NOT double-run hook!
    let mut parse_cycle = wire_frame(b'P', b"s0\0SELECT oads_synth\0\0\0");
    parse_cycle.extend_from_slice(&wire_frame(b'D', b"Ss0\0"));
    parse_cycle.extend_from_slice(&wire_frame(b'S', &[]));
    let c1 = client.send_raw(&parse_cycle).await;
    let tags1: Vec<u8> = c1.iter().map(|(t, _)| *t).collect();
    assert_eq!(tags1, vec![b'1', b't', b'T', b'Z']);
    assert_eq!(hook.synth_calls.load(Ordering::Acquire), 2);

    let mut exec_cycle = wire_frame(b'B', b"\0s0\0\0\0\0\0\0\0");
    exec_cycle.extend_from_slice(&wire_frame(b'E', b"\0\0\0\0\0"));
    exec_cycle.extend_from_slice(&wire_frame(b'S', &[]));
    let c2 = client.send_raw(&exec_cycle).await;
    let tags2: Vec<u8> = c2.iter().map(|(t, _)| *t).collect();
    assert_eq!(tags2, vec![b'2', b'D', b'C', b'Z']);
    assert_eq!(parse_frame_rows(&c2), vec![vec![Some("2".into())]]);
    // Still 2: prepare-only synthetic reply was stashed and consumed without re-running pre_query!
    assert_eq!(hook.synth_calls.load(Ordering::Acquire), 2);

    // Extended Protocol Parse+Describe then Bind+Execute must retain RowDescription columns for masking.
    let mut users_parse = wire_frame(b'P', b"s_users\0SELECT * FROM users\0\0\0");
    users_parse.extend_from_slice(&wire_frame(b'D', b"Ss_users\0"));
    users_parse.extend_from_slice(&wire_frame(b'S', &[]));
    let up = client.send_raw(&users_parse).await;
    assert!(
        up.iter().any(|(t, _)| *t == b'T'),
        "expected RowDescription on prepare"
    );

    let mut users_exec = wire_frame(b'B', b"\0s_users\0\0\0\0\0\0\0");
    users_exec.extend_from_slice(&wire_frame(b'E', b"\0\0\0\0\0"));
    users_exec.extend_from_slice(&wire_frame(b'S', &[]));
    let ue = client.send_raw(&users_exec).await;
    assert_eq!(
        parse_frame_rows(&ue),
        vec![vec![
            Some("1".into()),
            Some("alice@v1.example".into()),
            Some("[MASKED]".into()),
        ]],
        "ue tags={:?} frames={:?}",
        ue.iter().map(|(t, _)| *t as char).collect::<Vec<_>>(),
        ue.iter()
            .map(|(t, p)| (*t as char, String::from_utf8_lossy(p).into_owned()))
            .collect::<Vec<_>>()
    );

    // Combined Parse+Bind+Execute+Sync refusal.
    let mut combined_refuse = wire_frame(b'P', b"\0SELECT oads_refuse\0\0\0");
    combined_refuse.extend_from_slice(&wire_frame(b'B', b"\0\0\0\0\0\0\0\0"));
    combined_refuse.extend_from_slice(&wire_frame(b'E', b"\0\0\0\0\0"));
    combined_refuse.extend_from_slice(&wire_frame(b'S', &[]));
    let cr = client.send_raw(&combined_refuse).await;
    assert_eq!(find_error_sqlstate(&cr).as_deref(), Some("OA001"));

    // Read untrusted `docs` -> monotonic taint blocks subsequent write to `protected`!
    let _ = client.simple_query("SELECT * FROM docs").await;
    let taint_err = client
        .simple_query("INSERT INTO protected VALUES (1)")
        .await;
    assert_eq!(find_error_sqlstate(&taint_err).as_deref(), Some("TT001"));

    // Phase B SemCacheWire hit + invalidation on write.
    let sc_hit = client.simple_query("SELECT semcache_probe").await;
    assert_eq!(parse_frame_rows(&sc_hit), vec![vec![Some("yes".into())]]);
    let _ = client
        .simple_query("INSERT INTO semcache_probe VALUES (1)")
        .await;
    assert!(hook.semcache.lock().unwrap().is_none());

    // Phase B mid-session lease expiry.
    hook.lease_expired.store(true, Ordering::Release);
    let lease_err = client.simple_query("SELECT 1").await;
    assert_eq!(find_error_sqlstate(&lease_err).as_deref(), Some("DL001"));
    hook.lease_expired.store(false, Ordering::Release);

    // 4. Phase A/B/C HTTP `/sql` gateway.
    let (status, hdrs, body) = send_http(
        http_addr,
        "POST",
        "/sql",
        &[(
            "traceparent",
            "00-11111111111111111111111111111111-2222222222222222-01",
        )],
        r#"{"query":"SELECT oads_synth"}"#,
    )
    .await;
    assert_eq!(status, 200, "http body: {body}");
    assert_eq!(hdrs.get("x-oads-http").map(String::as_str), Some("active"));
    assert_eq!(hdrs.get("x-oads-synth").map(String::as_str), Some("yes"));
    assert!(hdrs.contains_key("x-oads-budget-remaining"));
    assert_eq!(
        hdrs.get("x-causal-trace-id").map(String::as_str),
        Some("trace-oads-1")
    );

    // HTTP `/sql` row transformation (GhostBranch masking & row drop).
    let (status, _, body) = send_http(
        http_addr,
        "POST",
        "/sql",
        &[],
        r#"{"query":"SELECT * FROM users"}"#,
    )
    .await;
    assert_eq!(status, 200);
    let json_body: Value = serde_json::from_str(&body).expect("json");
    assert_eq!(json_body["rows"].as_array().unwrap().len(), 1);
    assert_eq!(json_body["rows"][0]["secret"], "[MASKED]");

    // HTTP `/sql` BudgetSQL canonical BS001 429 refusal.
    hook.budget_remaining.store(0, Ordering::Release);
    let (status, hdrs, body) = send_http(
        http_addr,
        "POST",
        "/sql",
        &[],
        r#"{"query":"SELECT oads_synth"}"#,
    )
    .await;
    assert_eq!(status, 429, "expected 429, got {status}: {body}");
    assert!(body.contains("BS001"), "body: {body}");
    assert_eq!(
        hdrs.get("x-oads-budget-remaining").map(String::as_str),
        Some("0")
    );
    hook.budget_remaining.store(500, Ordering::Release);

    // 5. Phase A MCP gateway: tools/list, before_tool_call refusal, custom tool call.
    let (status, _, list_body) = send_http(
        mcp_addr,
        "POST",
        "/mcp",
        &[],
        r#"{"jsonrpc":"2.0","id":1,"method":"tools/list","params":{}}"#,
    )
    .await;
    assert_eq!(status, 200, "mcp list: {list_body}");
    let list_json: Value = serde_json::from_str(&list_body).expect("mcp list json");
    assert!(
        list_json["result"]["tools"]
            .as_array()
            .unwrap()
            .iter()
            .any(|t| t["name"] == "oads_echo"),
        "expected oads_echo in tools/list: {list_body}"
    );

    let (status, hdrs, call_body) = send_http(
        mcp_addr,
        "POST",
        "/mcp",
        &[],
        r#"{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"oads_echo","arguments":{"msg":"hello"}}}"#,
    )
    .await;
    assert_eq!(status, 200, "mcp call: {call_body}");
    assert!(call_body.contains("echo:hello"), "body: {call_body}");
    assert_eq!(
        hdrs.get("x-oads-tool").map(String::as_str),
        Some("oads_echo")
    );

    let (_, _, deny_body) = send_http(
        mcp_addr,
        "POST",
        "/mcp",
        &[],
        r#"{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"forbidden_tool","arguments":{}}}"#,
    )
    .await;
    assert!(deny_body.contains("OA002"), "expected OA002: {deny_body}");

    // 6. Phase B AgentWasm policy descriptor.
    let sample_ctx = Arc::new(heliosdb_proxy::oads::OadsSessionState::new(
        "s",
        "127.0.0.1",
    ))
    .request_context(heliosdb_proxy::oads::OadsProtocol::PgSimple, HashMap::new());
    assert_eq!(
        registry.agent_wasm_policy(&sample_ctx, "strict").max_fuel,
        50_000
    );

    // 7. Phase C ShadowCut parity event + UpgradeOrchestrator approval/refusal.
    let backend_cfg = BackendConfig {
        host: "127.0.0.1".into(),
        port: backend.addr.port(),
        user: "postgres".into(),
        password: None,
        database: Some("main".into()),
        application_name: Some("oads-test".into()),
        tls_mode: TlsMode::Disable,
        connect_timeout: Duration::from_secs(3),
        query_timeout: Duration::from_secs(3),
        tls_config: default_client_config(),
    };
    let mut primary_client = BackendClient::connect(&backend_cfg)
        .await
        .expect("primary connect");
    let (_, report) = shadow_execute_with_oads(
        &mut primary_client,
        &backend_cfg,
        "SELECT * FROM items",
        &[],
        ShadowBudget::default(),
        Some(&registry),
    )
    .await
    .expect("shadow_execute_with_oads");
    assert!(report.both_succeeded);
    assert_eq!(hook.parity_events.lock().unwrap().len(), 1);
    primary_client.close().await;

    let switchover = Arc::new(heliosdb_proxy::switchover_buffer::SwitchoverBuffer::new(
        heliosdb_proxy::switchover_buffer::BufferConfig::default(),
    ));
    let orch = UpgradeOrchestrator::new(switchover, backend_cfg.clone());
    orch.set_oads_registry(Some(Arc::clone(&registry)));
    let job_id = orch
        .start(PlanRequest {
            from_version: 17,
            to_version: 18,
            from_address: format!("127.0.0.1:{}", backend.addr.port()),
            to_address: format!("127.0.0.1:{}", mirror_backend.addr.port()),
        })
        .expect("start job");
    assert!(registry
        .approve_cutover(job_id, "127.0.0.1:1", "127.0.0.1:2", 10)
        .is_ok());
    hook.cutover_allow.store(false, Ordering::Release);
    assert_eq!(
        registry
            .approve_cutover(job_id, "127.0.0.1:1", "127.0.0.1:2", 10)
            .unwrap_err()
            .sqlstate,
        "SC001"
    );

    // 8. Phase C MeshSync mirror event notification (wait briefly for background mirror worker).
    tokio::time::timeout(TEST_TIMEOUT, async {
        loop {
            if !hook.mesh_events.lock().unwrap().is_empty() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("mirror mesh event arrived");
    assert!(hook.spans_ended.load(Ordering::Acquire) > 0);

    server.shutdown();
    let _ = tokio::time::timeout(Duration::from_secs(2), server_task).await;
}

#[tokio::test]
async fn oads_builtin_conformance_bundle_serves_all_v1_routes() {
    let backend = MockPgBackend::start().await;
    let pg_addr = free_addr();
    let http_addr = free_addr();
    let admin_addr = free_addr();

    let mut cfg = ProxyConfig {
        listen_address: pg_addr.to_string(),
        admin_address: admin_addr.to_string(),
        ..ProxyConfig::default()
    };
    cfg.http_gateway.enabled = true;
    cfg.http_gateway.listen_address = http_addr.to_string();
    cfg.http_gateway.backend_host = "127.0.0.1".into();
    cfg.http_gateway.backend_port = backend.addr.port();
    cfg.http_gateway.backend_user = "postgres".into();
    cfg.http_gateway.backend_database = Some("main".into());
    let mut primary = NodeConfig::new("127.0.0.1", backend.addr.port());
    primary.role = NodeRole::Primary;
    primary.weight = 1;
    primary.enabled = true;
    primary.name = Some("primary".into());
    cfg.nodes = vec![primary];
    cfg.oads.enabled = true;

    let server = Arc::new(ProxyServer::new(cfg).expect("build proxy with oads.enabled=true"));
    assert!(
        server.oads_registry().is_some(),
        "oads.enabled=true must auto-attach builtin conformance bundle"
    );
    let server_run = Arc::clone(&server);
    let server_task = tokio::spawn(async move {
        let _ = server_run.run().await;
    });
    tokio::time::sleep(Duration::from_millis(150)).await;

    let (st, _, body) = send_http(http_addr, "GET", "/v1/oads/standards", &[], "").await;
    assert_eq!(st, 200, "catalog: {body}");
    assert!(
        body.contains("OADS-020"),
        "catalog missing OADS-020: {body}"
    );

    let (st, _, body) = send_http(
        http_addr,
        "POST",
        "/v1/proposals",
        &[],
        r#"{"name":"tck_prop_1","ttl_secs":300,"guards":[]}"#,
    )
    .await;
    assert_eq!(st, 201, "create proposal: {body}");
    let (st, _, body) = send_http(
        http_addr,
        "POST",
        "/v1/proposals/tck_prop_1/prove",
        &[],
        "{}",
    )
    .await;
    assert_eq!(st, 200, "prove: {body}");
    assert!(body.contains("sha256:"), "prove missing sha256: {body}");
    let (st, _, body) = send_http(
        http_addr,
        "POST",
        "/v1/proposals/tck_prop_1/revert",
        &[],
        "{}",
    )
    .await;
    assert_eq!(st, 200, "revert: {body}");

    // The built-in engine evaluates no guard: it says so, issues no receipt,
    // and the proposal cannot be promoted. An unknown proposal is SX001.
    let guarded = r#"{"name":"tck_prop_2","guards":["SELECT false"]}"#;
    let (st, _, body) = send_http(http_addr, "POST", "/v1/proposals", &[], guarded).await;
    assert_eq!(st, 201, "create a guarded proposal: {body}");
    for (path, expect_status, expect_sqlstate) in [
        ("/v1/proposals/tck_prop_2/prove", 501u16, "0A000"),
        ("/v1/proposals/tck_prop_2/promote", 409, "ST003"),
        ("/v1/proposals/tck_none/prove", 404, "SX001"),
    ] {
        let (st, _, body) = send_http(http_addr, "POST", path, &[], "{}").await;
        assert_eq!(st, expect_status, "{path}: {body}");
        assert!(body.contains(expect_sqlstate), "{path}: {body}");
        assert!(!body.contains("sha256:"), "{path}: {body}");
    }

    let (st, _, body) = send_http(
        http_addr,
        "POST",
        "/v1/trusttags/policies",
        &[],
        r#"{"name":"tck_deny_web","mask":8,"protected_tables":["tck_protected"]}"#,
    )
    .await;
    assert_eq!(st, 201, "policy: {body}");
    let (st, _, body) = send_http(
        http_addr,
        "POST",
        "/v1/trusttags/check",
        &[],
        r#"{"session_mask":8,"table":"tck_protected"}"#,
    )
    .await;
    assert_eq!(st, 403, "trusttags check: {body}");
    assert!(body.contains("TT001"), "trusttags missing TT001: {body}");

    for (path, payload, expect_status, expect_substr) in [
        (
            "/v1/ghostbranch/branches",
            r#"{"name":"tck_ghost","parent":"main","masks":[{"table":"users","column":"email","kind":"SYNTHETIC"}]}"#,
            201u16,
            "tck_ghost",
        ),
        (
            "/v1/semcache/put",
            r#"{"role":"agent","tenant_id":"t1","query":"hello","response":"world"}"#,
            200,
            "cached",
        ),
        (
            "/v1/contractsql/contracts",
            r#"{"name":"tck_c","version":1,"table":"orders","required_columns":["id"]}"#,
            201,
            "tck_c",
        ),
        (
            "/v1/datalease/leases",
            r#"{"lease_id":"tck_l1","principal":"agent","tables":["orders"],"max_rows":50,"ttl_secs":60}"#,
            201,
            "tck_l1",
        ),
        (
            "/v1/causaltrace/record",
            r#"{"trace_id":"tck_t1","branch":"main","sql":"SELECT 1"}"#,
            200,
            "sha256:",
        ),
        (
            "/v1/budgetsql/evaluate",
            r#"{"max_latency_ms":50,"max_rows_scanned":10,"estimated_rows":100,"allow_approximate":false}"#,
            429,
            "BS001",
        ),
        (
            "/v1/budgetsql/evaluate",
            r#"{"max_latency_ms":50,"max_rows_scanned":10,"estimated_rows":100,"allow_approximate":false,"mode":"ap2"}"#,
            402,
            "BS001",
        ),
        (
            "/v1/shadowcut/cuts",
            r#"{"cut_id":"tck_cut","primary_branch":"main","shadow_branch":"main"}"#,
            201,
            "tck_cut",
        ),
    ] {
        let (st, _, body) = send_http(http_addr, "POST", path, &[], payload).await;
        assert_eq!(st, expect_status, "{path}: {body}");
        assert!(
            body.contains(expect_substr),
            "{path} missing {expect_substr}: {body}"
        );
    }

    server.shutdown();
    let _ = tokio::time::timeout(Duration::from_secs(2), server_task).await;
}
