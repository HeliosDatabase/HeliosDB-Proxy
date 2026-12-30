//! End-to-end integration tests for `[commit_outcome]` (Row 37).
//!
//! Covers:
//! 1. Simple `COMMIT` after-commit cut -> synthesized `COMMIT`, 0 `08007`, exact row & metrics.
//! 2. Simple `COMMIT` before-commit cut -> transparent replay, exact row & metrics.
//! 3. Extended `COMMIT` (`Parse+Bind+Execute+Sync` and pre-prepared `Bind+Execute+Sync`)
//!    for both after-commit and before-commit cuts -> exact wire framing, 0 `08007`.
//! 4. Committed non-local `SET` GUC inside an after-commit cut tx is preserved on the
//!    replacement primary.
//! 5. Non-replayable tx before-commit cut -> `40001` with `ReadyForQuery('I')` (not `08007`,
//!    not stuck in `'E'`), next statement runs cleanly.
//! 6. `BEGIN READ ONLY; SELECT 1; COMMIT;` -> zero stamp inserts.
//! 7. Disabled by default (`commit_outcome.enabled = false`) -> zero extra SQL, `COMMIT` cut
//!    returns `08007`.
//! 8. Config validation rejects invalid table identifiers and `retention_secs < 60`.
//! 9. `#[ignore]` live PostgreSQL 18.4 test behind a TCP fault-injecting shim.

#![forbid(unsafe_code)]

use std::collections::{HashMap, HashSet};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::{Duration, Instant};

use bytes::{BufMut, BytesMut};
use heliosdb_proxy::config::{PoolingMode, ProxyConfig, TrMode};
use heliosdb_proxy::server::ProxyServer;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::oneshot;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum CutMode {
    None,
    AfterCommit,
    BeforeCommit,
}

#[derive(Default)]
struct MockDb {
    rows: HashSet<String>,
    tokens: HashSet<String>,
    gucs: HashMap<String, String>,
    stamp_inserts: usize,
    cut_once: Option<CutMode>,
    cuts_fired: usize,
}

struct MockPg {
    addr: SocketAddr,
    stop: oneshot::Sender<()>,
}

fn wire(tag: u8, body: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(5 + body.len());
    out.push(tag);
    out.extend_from_slice(&((body.len() + 4) as u32).to_be_bytes());
    out.extend_from_slice(body);
    out
}

fn pg_command_complete(tag: &str) -> Vec<u8> {
    let mut b = Vec::with_capacity(tag.len() + 1);
    b.extend_from_slice(tag.as_bytes());
    b.push(0);
    wire(b'C', &b)
}

fn pg_rfq(status: u8) -> Vec<u8> {
    wire(b'Z', &[status])
}

fn pg_error(code: &str, msg: &str) -> Vec<u8> {
    let mut b = Vec::new();
    b.push(b'S');
    b.extend_from_slice(b"ERROR\0");
    b.push(b'C');
    b.extend_from_slice(code.as_bytes());
    b.push(0);
    b.push(b'M');
    b.extend_from_slice(msg.as_bytes());
    b.push(0);
    b.push(0);
    wire(b'E', &b)
}

fn pg_one_row(col: &str, val: &str) -> Vec<u8> {
    let mut out = Vec::new();
    let mut td = BytesMut::new();
    td.put_u16(1);
    td.extend_from_slice(col.as_bytes());
    td.put_u8(0);
    td.put_u32(0);
    td.put_u16(0);
    td.put_u32(25);
    td.put_i16(-1);
    td.put_i32(-1);
    td.put_u16(0);
    out.extend_from_slice(&wire(b'T', &td));
    let mut dr = BytesMut::new();
    dr.put_u16(1);
    dr.put_i32(val.len() as i32);
    dr.extend_from_slice(val.as_bytes());
    out.extend_from_slice(&wire(b'D', &dr));
    out
}

fn pg_startup(user: &str, db: &str) -> Vec<u8> {
    let mut body = Vec::new();
    body.extend_from_slice(&196_608u32.to_be_bytes());
    body.extend_from_slice(b"user\0");
    body.extend_from_slice(user.as_bytes());
    body.push(0);
    body.extend_from_slice(b"database\0");
    body.extend_from_slice(db.as_bytes());
    body.push(0);
    body.push(0);
    let mut out = Vec::with_capacity(4 + body.len());
    out.extend_from_slice(&((4 + body.len()) as u32).to_be_bytes());
    out.extend_from_slice(&body);
    out
}

fn pg_query(sql: &str) -> Vec<u8> {
    let mut b = Vec::with_capacity(sql.len() + 1);
    b.extend_from_slice(sql.as_bytes());
    b.push(0);
    wire(b'Q', &b)
}

fn pg_parse(name: &str, sql: &str) -> Vec<u8> {
    let mut b = Vec::new();
    b.extend_from_slice(name.as_bytes());
    b.push(0);
    b.extend_from_slice(sql.as_bytes());
    b.push(0);
    b.extend_from_slice(&0u16.to_be_bytes());
    wire(b'P', &b)
}

fn pg_bind(portal: &str, stmt: &str) -> Vec<u8> {
    let mut b = Vec::new();
    b.extend_from_slice(portal.as_bytes());
    b.push(0);
    b.extend_from_slice(stmt.as_bytes());
    b.push(0);
    b.extend_from_slice(&0u16.to_be_bytes());
    b.extend_from_slice(&0u16.to_be_bytes());
    b.extend_from_slice(&0u16.to_be_bytes());
    wire(b'B', &b)
}

fn pg_describe_stmt(stmt: &str) -> Vec<u8> {
    let mut b = Vec::new();
    b.push(b'S');
    b.extend_from_slice(stmt.as_bytes());
    b.push(0);
    wire(b'D', &b)
}

fn pg_execute(portal: &str) -> Vec<u8> {
    let mut b = Vec::new();
    b.extend_from_slice(portal.as_bytes());
    b.push(0);
    b.extend_from_slice(&0u32.to_be_bytes());
    wire(b'E', &b)
}

fn pg_sync() -> Vec<u8> {
    wire(b'S', &[])
}

fn cstr(data: &[u8]) -> Option<(&str, usize)> {
    let nul = data.iter().position(|&b| b == 0)?;
    Some((std::str::from_utf8(&data[..nul]).ok()?, nul + 1))
}

fn extract_quoted_value(sql: &str) -> Option<String> {
    let start = sql.find('\'')?;
    let rest = &sql[start + 1..];
    let end = rest.find('\'')?;
    Some(rest[..end].to_string())
}

impl MockPg {
    async fn start(db: Arc<StdMutex<MockDb>>) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (tx, mut rx) = oneshot::channel();
        let db_task = Arc::clone(&db);
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = &mut rx => break,
                    accepted = listener.accept() => {
                        let Ok((sock, _)) = accepted else { break };
                        let _ = sock.set_nodelay(true);
                        let db = Arc::clone(&db_task);
                        tokio::spawn(async move {
                            let _ = serve_mock_conn(sock, db).await;
                        });
                    }
                }
            }
        });
        Self { addr, stop: tx }
    }
}

async fn read_frame(sock: &mut TcpStream) -> Option<(u8, Vec<u8>)> {
    let mut hdr = [0u8; 5];
    sock.read_exact(&mut hdr).await.ok()?;
    let tag = hdr[0];
    let len = u32::from_be_bytes([hdr[1], hdr[2], hdr[3], hdr[4]]) as usize;
    if len < 4 {
        return None;
    }
    let mut body = vec![0u8; len - 4];
    sock.read_exact(&mut body).await.ok()?;
    Some((tag, body))
}

struct ConnState {
    in_tx: bool,
    pending_rows: Vec<String>,
    pending_tokens: Vec<String>,
    pending_gucs: Vec<(String, String)>,
    session_gucs: HashMap<String, String>,
    stmts: HashMap<String, String>,
    portals: HashMap<String, String>,
}

impl ConnState {
    fn new() -> Self {
        Self {
            in_tx: false,
            pending_rows: Vec::new(),
            pending_tokens: Vec::new(),
            pending_gucs: Vec::new(),
            session_gucs: HashMap::new(),
            stmts: HashMap::new(),
            portals: HashMap::new(),
        }
    }

    /// Returns `None` to simulate an abrupt TCP disconnect.
    fn exec_sql(&mut self, raw: &str, db: &Arc<StdMutex<MockDb>>) -> Option<(Vec<u8>, bool)> {
        let sql = raw.trim().trim_end_matches(';').trim();
        let upper = sql.to_ascii_uppercase();
        if upper.is_empty() {
            return Some((Vec::new(), false));
        }
        if upper.starts_with("CREATE TABLE") {
            return Some((pg_command_complete("CREATE TABLE"), false));
        }
        if upper == "RESET ALL" {
            self.session_gucs.clear();
            return Some((pg_command_complete("RESET"), false));
        }
        if upper == "BEGIN" || upper.starts_with("BEGIN ") {
            self.in_tx = true;
            self.pending_rows.clear();
            self.pending_tokens.clear();
            self.pending_gucs.clear();
            return Some((pg_command_complete("BEGIN"), false));
        }
        if upper == "ROLLBACK" || upper == "ABORT" {
            self.in_tx = false;
            self.pending_rows.clear();
            self.pending_tokens.clear();
            self.pending_gucs.clear();
            return Some((pg_command_complete("ROLLBACK"), false));
        }
        if upper == "COMMIT" || upper == "END" {
            let cut = {
                let mut g = db.lock().unwrap();
                let c = g.cut_once.take().unwrap_or(CutMode::None);
                if c != CutMode::None {
                    g.cuts_fired += 1;
                }
                match c {
                    CutMode::None => {
                        for r in self.pending_rows.drain(..) {
                            g.rows.insert(r);
                        }
                        for t in self.pending_tokens.drain(..) {
                            g.tokens.insert(t);
                        }
                        for (k, v) in self.pending_gucs.drain(..) {
                            self.session_gucs.insert(k.clone(), v.clone());
                            g.gucs.insert(k, v);
                        }
                    }
                    CutMode::AfterCommit => {
                        for r in self.pending_rows.drain(..) {
                            g.rows.insert(r);
                        }
                        for t in self.pending_tokens.drain(..) {
                            g.tokens.insert(t);
                        }
                        for (k, v) in self.pending_gucs.drain(..) {
                            g.gucs.insert(k, v);
                        }
                    }
                    CutMode::BeforeCommit => {
                        self.pending_rows.clear();
                        self.pending_tokens.clear();
                        self.pending_gucs.clear();
                    }
                }
                c
            };
            self.in_tx = false;
            if cut != CutMode::None {
                return None;
            }
            return Some((pg_command_complete("COMMIT"), false));
        }
        if upper.contains("HELIOS_COMMIT_OUTCOMES") && upper.starts_with("INSERT ") {
            let tok = extract_quoted_value(sql).unwrap_or_default();
            db.lock().unwrap().stamp_inserts += 1;
            if self.in_tx {
                self.pending_tokens.push(tok);
            } else {
                db.lock().unwrap().tokens.insert(tok);
            }
            return Some((pg_command_complete("INSERT 0 1"), false));
        }
        if upper.contains("HELIOS_COMMIT_OUTCOMES") && upper.starts_with("SELECT ") {
            let tok = extract_quoted_value(sql).unwrap_or_default();
            let exists = db.lock().unwrap().tokens.contains(&tok);
            let mut out = Vec::new();
            if exists {
                out.extend_from_slice(&pg_one_row("?column?", "1"));
                out.extend_from_slice(&pg_command_complete("SELECT 1"));
            } else {
                out.extend_from_slice(&pg_command_complete("SELECT 0"));
            }
            return Some((out, false));
        }
        if upper.starts_with("INSERT INTO ITEMS") {
            let id = extract_quoted_value(sql).unwrap_or_default();
            if self.in_tx {
                self.pending_rows.push(id);
            } else {
                db.lock().unwrap().rows.insert(id);
            }
            return Some((pg_command_complete("INSERT 0 1"), false));
        }
        if upper.starts_with("SET APP.K") {
            let val = extract_quoted_value(sql).unwrap_or_default();
            if self.in_tx {
                self.pending_gucs.push(("app.k".to_string(), val));
            } else {
                self.session_gucs.insert("app.k".to_string(), val);
            }
            return Some((pg_command_complete("SET"), false));
        }
        if upper == "SHOW APP.K" {
            let v = self
                .session_gucs
                .get("app.k")
                .cloned()
                .unwrap_or_else(|| "unset".to_string());
            let mut out = pg_one_row("app.k", &v);
            out.extend_from_slice(&pg_command_complete("SHOW"));
            return Some((out, false));
        }
        if upper.starts_with("SELECT RANDOM()") {
            let mut out = pg_one_row("random", "0.42");
            out.extend_from_slice(&pg_command_complete("SELECT 1"));
            return Some((out, false));
        }
        if upper.starts_with("SELECT 1") {
            let mut out = pg_one_row("?column?", "1");
            out.extend_from_slice(&pg_command_complete("SELECT 1"));
            return Some((out, false));
        }
        Some((pg_error("42601", &format!("mock unsupported: {sql}")), true))
    }
}

async fn serve_mock_conn(mut sock: TcpStream, db: Arc<StdMutex<MockDb>>) -> std::io::Result<()> {
    // Handle optional SSLRequest + startup packet.
    loop {
        let mut len_buf = [0u8; 4];
        sock.read_exact(&mut len_buf).await?;
        let len = u32::from_be_bytes(len_buf) as usize;
        let mut body = vec![0u8; len - 4];
        sock.read_exact(&mut body).await?;
        if len == 8 && body == 80_877_103u32.to_be_bytes() {
            sock.write_all(b"N").await?;
            continue;
        }
        break;
    }
    let mut hello = wire(b'R', &0u32.to_be_bytes());
    hello.extend_from_slice(&pg_rfq(b'I'));
    sock.write_all(&hello).await?;

    let mut st = ConnState::new();
    let mut skip_to_sync = false;
    while let Some((tag, body)) = read_frame(&mut sock).await {
        match tag {
            b'X' => break,
            b'Q' => {
                st.stmts.remove("");
                let sql = cstr(&body).map(|(s, _)| s).unwrap_or("");
                let Some((mut resp, _err)) = st.exec_sql(sql, &db) else {
                    break;
                };
                resp.extend_from_slice(&pg_rfq(if st.in_tx { b'T' } else { b'I' }));
                sock.write_all(&resp).await?;
            }
            b'P' => {
                if skip_to_sync {
                    continue;
                }
                let Some((name, n1)) = cstr(&body) else { break };
                let Some((sql, _)) = cstr(&body[n1..]) else {
                    break;
                };
                st.stmts.insert(name.to_string(), sql.to_string());
                sock.write_all(&wire(b'1', &[])).await?;
            }
            b'B' => {
                if skip_to_sync {
                    continue;
                }
                let Some((portal, n1)) = cstr(&body) else {
                    break;
                };
                let Some((stmt, _)) = cstr(&body[n1..]) else {
                    break;
                };
                if let Some(sql) = st.stmts.get(stmt).cloned() {
                    st.portals.insert(portal.to_string(), sql);
                    sock.write_all(&wire(b'2', &[])).await?;
                } else {
                    skip_to_sync = true;
                    sock.write_all(&pg_error("26000", "missing stmt")).await?;
                }
            }
            b'D' => {
                if skip_to_sync {
                    continue;
                }
                if body.first() == Some(&b'S') {
                    let mut out = wire(b't', &0u16.to_be_bytes());
                    out.extend_from_slice(&wire(b'n', &[]));
                    sock.write_all(&out).await?;
                } else {
                    sock.write_all(&wire(b'n', &[])).await?;
                }
            }
            b'C' => {
                if skip_to_sync {
                    continue;
                }
                sock.write_all(&wire(b'3', &[])).await?;
            }
            b'E' => {
                if skip_to_sync {
                    continue;
                }
                let Some((portal, _)) = cstr(&body) else {
                    break;
                };
                let sql = st.portals.get(portal).cloned().unwrap_or_default();
                let Some((resp, err)) = st.exec_sql(&sql, &db) else {
                    break;
                };
                if err {
                    skip_to_sync = true;
                }
                sock.write_all(&resp).await?;
            }
            b'S' => {
                skip_to_sync = false;
                sock.write_all(&pg_rfq(if st.in_tx { b'T' } else { b'I' }))
                    .await?;
            }
            _ => {}
        }
    }
    Ok(())
}

struct PgClient {
    sock: TcpStream,
    buf: BytesMut,
}

impl PgClient {
    async fn connect(addr: &str) -> Self {
        let mut sock = TcpStream::connect(addr).await.unwrap();
        let _ = sock.set_nodelay(true);
        sock.write_all(&pg_startup("app", "db")).await.unwrap();
        let mut c = Self {
            sock,
            buf: BytesMut::with_capacity(4096),
        };
        let _ = c.read_until_rfq().await;
        c
    }

    async fn exchange(&mut self, bytes: &[u8]) -> (Vec<(u8, Vec<u8>)>, u8) {
        self.sock.write_all(bytes).await.unwrap();
        self.read_until_rfq().await
    }

    async fn read_until_rfq(&mut self) -> (Vec<(u8, Vec<u8>)>, u8) {
        let mut frames = Vec::new();
        loop {
            while self.buf.len() >= 5 {
                let tag = self.buf[0];
                let len = u32::from_be_bytes([self.buf[1], self.buf[2], self.buf[3], self.buf[4]])
                    as usize;
                if self.buf.len() < 1 + len {
                    break;
                }
                let frame = self.buf.split_to(1 + len);
                let body = frame[5..].to_vec();
                if tag == b'Z' {
                    let st = body.first().copied().unwrap_or(b'I');
                    frames.push((tag, body));
                    return (frames, st);
                }
                frames.push((tag, body));
            }
            let n = self.sock.read_buf(&mut self.buf).await.unwrap();
            assert!(n > 0, "proxy closed client connection unexpectedly");
        }
    }
}

fn error_code(frames: &[(u8, Vec<u8>)]) -> Option<String> {
    frames.iter().find(|(t, _)| *t == b'E').and_then(|(_, b)| {
        let mut i = 0usize;
        while i < b.len() && b[i] != 0 {
            let ftype = b[i];
            i += 1;
            let end = b[i..].iter().position(|&c| c == 0)? + i;
            if ftype == b'C' {
                return Some(String::from_utf8_lossy(&b[i..end]).into_owned());
            }
            i = end + 1;
        }
        None
    })
}

fn data_row_val(frames: &[(u8, Vec<u8>)]) -> Option<String> {
    frames.iter().find(|(t, _)| *t == b'D').and_then(|(_, b)| {
        if b.len() < 6 {
            return None;
        }
        let len = i32::from_be_bytes([b[2], b[3], b[4], b[5]]) as usize;
        Some(String::from_utf8_lossy(&b[6..6 + len]).into_owned())
    })
}

fn free_port() -> u16 {
    let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    l.local_addr().unwrap().port()
}

async fn wait_listen(admin_addr: &str) -> String {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if let Ok(mut s) = TcpStream::connect(admin_addr).await {
            let req = format!(
                "GET /api/runtime HTTP/1.1\r\nHost: {admin_addr}\r\nConnection: close\r\n\r\n"
            );
            let _ = s.write_all(req.as_bytes()).await;
            let mut resp = String::new();
            let _ = s.read_to_string(&mut resp).await;
            if let Some((_, body)) = resp.split_once("\r\n\r\n") {
                if let Ok(v) = serde_json::from_str::<serde_json::Value>(body) {
                    if let Some(addr) = v["listen_address"].as_str() {
                        if !addr.is_empty() && !addr.ends_with(":0") {
                            return addr.to_string();
                        }
                    }
                }
            }
        }
        assert!(Instant::now() < deadline, "proxy failed to start listening");
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

async fn scrape_metrics(admin_addr: &str) -> String {
    let mut s = TcpStream::connect(admin_addr).await.unwrap();
    let req = format!(
        "GET /metrics/prometheus HTTP/1.1\r\nHost: {admin_addr}\r\nConnection: close\r\n\r\n"
    );
    s.write_all(req.as_bytes()).await.unwrap();
    let mut resp = String::new();
    s.read_to_string(&mut resp).await.unwrap();
    resp
}

fn metric_val(prom: &str, name: &str) -> u64 {
    prom.lines()
        .find_map(|l| {
            l.strip_prefix(name)
                .and_then(|r| r.trim().parse::<u64>().ok())
        })
        .unwrap_or(0)
}

async fn wait_metric_eq(admin_addr: &str, name: &str, expected: u64) {
    let deadline = Instant::now() + Duration::from_secs(3);
    loop {
        let prom = scrape_metrics(admin_addr).await;
        let got = metric_val(&prom, name);
        if got == expected {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for {name} == {expected} (last={got})"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

async fn start_proxy_with_two_primaries(
    db: Arc<StdMutex<MockDb>>,
    enabled: bool,
    max_replay_stmts: usize,
) -> (
    String,
    String,
    Arc<ProxyServer>,
    tokio::task::JoinHandle<heliosdb_proxy::Result<()>>,
    MockPg,
    MockPg,
) {
    let p1 = MockPg::start(Arc::clone(&db)).await;
    let p2 = MockPg::start(Arc::clone(&db)).await;
    let admin_addr = format!("127.0.0.1:{}", free_port());
    let mut cfg = ProxyConfig {
        listen_address: "127.0.0.1:0".to_string(),
        admin_address: admin_addr.clone(),
        admin_allow_insecure: true,
        tr_enabled: true,
        tr_mode: TrMode::Transaction,
        write_timeout_secs: 5,
        ..Default::default()
    };
    cfg.commit_outcome.enabled = enabled;
    cfg.commit_outcome.prune_interval_secs = 0;
    cfg.pool_mode.mode = PoolingMode::Session;
    cfg.health.check_interval_secs = 60;
    cfg.circuit_breaker.enabled = false;
    cfg.limits.tr_max_replay_statements = max_replay_stmts;
    cfg.add_node(&p1.addr.to_string(), "primary").unwrap();
    cfg.add_node(&p2.addr.to_string(), "primary").unwrap();
    cfg.validate().unwrap();

    let srv = Arc::new(ProxyServer::new(cfg).unwrap());
    let run = Arc::clone(&srv);
    let task = tokio::spawn(async move { run.run().await });
    let listen = wait_listen(&admin_addr).await;
    (listen, admin_addr, srv, task, p1, p2)
}

#[test]
fn rejects_invalid_commit_outcome_config() {
    let mut cfg = ProxyConfig::default();
    cfg.add_node("127.0.0.1:5432", "primary").unwrap();
    cfg.commit_outcome.enabled = true;
    cfg.commit_outcome.table = "public.t; DROP TABLE x".to_string();
    assert!(cfg.validate().is_err());

    cfg.commit_outcome.table = "public.helios_commit_outcomes".to_string();
    cfg.commit_outcome.retention_secs = 10;
    assert!(cfg.validate().is_err());

    cfg.commit_outcome.retention_secs = 60;
    assert!(cfg.validate().is_ok());
}

#[tokio::test]
async fn simple_commit_after_cut_synthesizes_commit_and_preserves_guc() {
    let db = Arc::new(StdMutex::new(MockDb::default()));
    let (listen, admin, srv, task, p1, p2) =
        start_proxy_with_two_primaries(Arc::clone(&db), true, 100).await;
    let mut c = PgClient::connect(&listen).await;

    let (f, st) = c.exchange(&pg_query("BEGIN")).await;
    assert_eq!((error_code(&f), st), (None, b'T'));
    let (f, st) = c.exchange(&pg_query("SET app.k = 'after_cut'")).await;
    assert_eq!((error_code(&f), st), (None, b'T'));
    let (f, st) = c
        .exchange(&pg_query("INSERT INTO items VALUES ('r1')"))
        .await;
    assert_eq!((error_code(&f), st), (None, b'T'));

    db.lock().unwrap().cut_once = Some(CutMode::AfterCommit);
    let (f, st) = c.exchange(&pg_query("COMMIT")).await;
    assert_eq!(error_code(&f), None, "must not return 08007");
    assert_eq!(st, b'I');
    assert!(db.lock().unwrap().rows.contains("r1"));

    // Committed non-local SET must survive on the replacement primary.
    let (f, st) = c.exchange(&pg_query("SHOW app.k")).await;
    assert_eq!((error_code(&f), st), (None, b'I'));
    assert_eq!(data_row_val(&f).as_deref(), Some("after_cut"));

    wait_metric_eq(
        &admin,
        "heliosdb_proxy_tr_commit_outcome_resolved_committed_total",
        1,
    )
    .await;
    wait_metric_eq(&admin, "heliosdb_proxy_tr_unknown_outcome_errors_total", 0).await;

    drop(c);
    srv.shutdown();
    let _ = tokio::time::timeout(Duration::from_secs(5), task).await;
    let _ = p1.stop.send(());
    let _ = p2.stop.send(());
}

#[tokio::test]
async fn simple_commit_before_cut_replays_once() {
    let db = Arc::new(StdMutex::new(MockDb::default()));
    let (listen, admin, srv, task, p1, p2) =
        start_proxy_with_two_primaries(Arc::clone(&db), true, 100).await;
    let mut c = PgClient::connect(&listen).await;

    let (_, st) = c.exchange(&pg_query("BEGIN")).await;
    assert_eq!(st, b'T');
    let (_, st) = c
        .exchange(&pg_query("INSERT INTO items VALUES ('r2')"))
        .await;
    assert_eq!(st, b'T');

    db.lock().unwrap().cut_once = Some(CutMode::BeforeCommit);
    let (f, st) = c.exchange(&pg_query("COMMIT")).await;
    assert_eq!((error_code(&f), st), (None, b'I'));
    assert!(db.lock().unwrap().rows.contains("r2"));

    wait_metric_eq(
        &admin,
        "heliosdb_proxy_tr_commit_outcome_resolved_aborted_total",
        1,
    )
    .await;
    wait_metric_eq(&admin, "heliosdb_proxy_tr_commit_outcome_replayed_total", 1).await;
    wait_metric_eq(&admin, "heliosdb_proxy_tr_unknown_outcome_errors_total", 0).await;

    drop(c);
    srv.shutdown();
    let _ = tokio::time::timeout(Duration::from_secs(5), task).await;
    let _ = p1.stop.send(());
    let _ = p2.stop.send(());
}

#[tokio::test]
async fn extended_commit_after_and_before_cuts_preserve_wire_framing() {
    // After-commit cut with Parse + Describe('S') + Bind + Execute + Sync.
    {
        let db = Arc::new(StdMutex::new(MockDb::default()));
        let (listen, admin, srv, task, p1, p2) =
            start_proxy_with_two_primaries(Arc::clone(&db), true, 100).await;
        let mut c = PgClient::connect(&listen).await;

        assert_eq!(c.exchange(&pg_query("BEGIN")).await.1, b'T');
        assert_eq!(
            c.exchange(&pg_query("INSERT INTO items VALUES ('ext_after')"))
                .await
                .1,
            b'T'
        );
        let mut batch = pg_parse("", "COMMIT");
        batch.extend_from_slice(&pg_describe_stmt(""));
        batch.extend_from_slice(&pg_bind("", ""));
        batch.extend_from_slice(&pg_execute(""));
        batch.extend_from_slice(&pg_sync());

        db.lock().unwrap().cut_once = Some(CutMode::AfterCommit);
        let (f, st) = c.exchange(&batch).await;
        assert_eq!((error_code(&f), st), (None, b'I'));
        let tags: Vec<u8> = f.iter().map(|(t, _)| *t).collect();
        assert_eq!(tags, vec![b'1', b't', b'n', b'2', b'C', b'Z']);
        assert!(db.lock().unwrap().rows.contains("ext_after"));
        wait_metric_eq(
            &admin,
            "heliosdb_proxy_tr_commit_outcome_resolved_committed_total",
            1,
        )
        .await;

        drop(c);
        srv.shutdown();
        let _ = tokio::time::timeout(Duration::from_secs(5), task).await;
        let _ = p1.stop.send(());
        let _ = p2.stop.send(());
    }

    // Before-commit cut using a pre-prepared named COMMIT statement.
    {
        let db = Arc::new(StdMutex::new(MockDb::default()));
        let (listen, admin, srv, task, p1, p2) =
            start_proxy_with_two_primaries(Arc::clone(&db), true, 100).await;
        let mut c = PgClient::connect(&listen).await;

        let mut prep = pg_parse("do_commit", "COMMIT");
        prep.extend_from_slice(&pg_sync());
        assert_eq!(c.exchange(&prep).await.1, b'I');

        assert_eq!(c.exchange(&pg_query("BEGIN")).await.1, b'T');
        assert_eq!(
            c.exchange(&pg_query("INSERT INTO items VALUES ('ext_before')"))
                .await
                .1,
            b'T'
        );
        let mut exec = pg_bind("", "do_commit");
        exec.extend_from_slice(&pg_execute(""));
        exec.extend_from_slice(&pg_sync());

        db.lock().unwrap().cut_once = Some(CutMode::BeforeCommit);
        let (f, st) = c.exchange(&exec).await;
        assert_eq!((error_code(&f), st), (None, b'I'));
        assert!(db.lock().unwrap().rows.contains("ext_before"));
        wait_metric_eq(
            &admin,
            "heliosdb_proxy_tr_commit_outcome_resolved_aborted_total",
            1,
        )
        .await;
        wait_metric_eq(&admin, "heliosdb_proxy_tr_commit_outcome_replayed_total", 1).await;

        drop(c);
        srv.shutdown();
        let _ = tokio::time::timeout(Duration::from_secs(5), task).await;
        let _ = p1.stop.send(());
        let _ = p2.stop.send(());
    }
}

#[tokio::test]
async fn non_replayable_tx_before_commit_cut_returns_40001_idle() {
    let db = Arc::new(StdMutex::new(MockDb::default()));
    let (listen, admin, srv, task, p1, p2) =
        start_proxy_with_two_primaries(Arc::clone(&db), true, 1).await;
    let mut c = PgClient::connect(&listen).await;

    assert_eq!(c.exchange(&pg_query("BEGIN")).await.1, b'T');
    assert_eq!(
        c.exchange(&pg_query("INSERT INTO items VALUES ('nr1')"))
            .await
            .1,
        b'T'
    );
    assert_eq!(c.exchange(&pg_query("SELECT random()")).await.1, b'T');

    db.lock().unwrap().cut_once = Some(CutMode::BeforeCommit);
    let (f, st) = c.exchange(&pg_query("COMMIT")).await;
    assert_eq!(error_code(&f).as_deref(), Some("40001"));
    assert_eq!(st, b'I', "must end transaction cleanly as idle, not 'E'");
    assert!(!db.lock().unwrap().rows.contains("nr1"));

    // Next statement runs cleanly without needing a ROLLBACK.
    let (f, st) = c.exchange(&pg_query("SELECT 1")).await;
    assert_eq!((error_code(&f), st), (None, b'I'));

    wait_metric_eq(
        &admin,
        "heliosdb_proxy_tr_commit_outcome_resolved_aborted_total",
        1,
    )
    .await;
    wait_metric_eq(&admin, "heliosdb_proxy_tr_unknown_outcome_errors_total", 0).await;

    drop(c);
    srv.shutdown();
    let _ = tokio::time::timeout(Duration::from_secs(5), task).await;
    let _ = p1.stop.send(());
    let _ = p2.stop.send(());
}

#[tokio::test]
async fn read_only_tx_skips_stamp_insert() {
    let db = Arc::new(StdMutex::new(MockDb::default()));
    let (listen, _admin, srv, task, p1, p2) =
        start_proxy_with_two_primaries(Arc::clone(&db), true, 100).await;
    let mut c = PgClient::connect(&listen).await;

    assert_eq!(c.exchange(&pg_query("BEGIN READ ONLY")).await.1, b'T');
    assert_eq!(c.exchange(&pg_query("SELECT 1")).await.1, b'T');
    assert_eq!(c.exchange(&pg_query("COMMIT")).await.1, b'I');
    assert_eq!(db.lock().unwrap().stamp_inserts, 0);

    drop(c);
    srv.shutdown();
    let _ = tokio::time::timeout(Duration::from_secs(5), task).await;
    let _ = p1.stop.send(());
    let _ = p2.stop.send(());
}

#[tokio::test]
async fn disabled_by_default_returns_08007_with_zero_extra_sql() {
    let db = Arc::new(StdMutex::new(MockDb::default()));
    let (listen, admin, srv, task, p1, p2) =
        start_proxy_with_two_primaries(Arc::clone(&db), false, 100).await;
    let mut c = PgClient::connect(&listen).await;

    assert_eq!(c.exchange(&pg_query("BEGIN")).await.1, b'T');
    assert_eq!(
        c.exchange(&pg_query("INSERT INTO items VALUES ('off1')"))
            .await
            .1,
        b'T'
    );
    db.lock().unwrap().cut_once = Some(CutMode::AfterCommit);
    let (f, _st) = c.exchange(&pg_query("COMMIT")).await;
    assert_eq!(error_code(&f).as_deref(), Some("08007"));
    assert_eq!(db.lock().unwrap().stamp_inserts, 0);

    wait_metric_eq(&admin, "heliosdb_proxy_tr_unknown_outcome_errors_total", 1).await;

    drop(c);
    srv.shutdown();
    let _ = tokio::time::timeout(Duration::from_secs(5), task).await;
    let _ = p1.stop.send(());
    let _ = p2.stop.send(());
}

/// Live PostgreSQL 18.4 test behind a TCP fault-injecting shim.
///
/// Run with:
/// `HELIOS_TEST_PG_HOST=127.0.0.1 HELIOS_TEST_PG_PORT=5432 HELIOS_TEST_PG_USER=postgres HELIOS_TEST_PG_DB=postgres cargo test --locked --features all-features --test commit_outcome_token live_pg_commit_outcome_cuts_zero_08007 -- --ignored --nocapture`
#[tokio::test]
#[ignore = "requires live PostgreSQL 18.4 via HELIOS_TEST_PG_HOST/PORT/USER/DB"]
async fn live_pg_commit_outcome_cuts_zero_08007() {
    let pg_host = std::env::var("HELIOS_TEST_PG_HOST").unwrap_or_else(|_| "127.0.0.1".into());
    let pg_port: u16 = std::env::var("HELIOS_TEST_PG_PORT")
        .unwrap_or_else(|_| "5432".into())
        .parse()
        .unwrap();
    let pg_user = std::env::var("HELIOS_TEST_PG_USER").unwrap_or_else(|_| "postgres".into());
    let pg_db = std::env::var("HELIOS_TEST_PG_DB").unwrap_or_else(|_| "postgres".into());
    let pg_addr = format!("{pg_host}:{pg_port}");

    // Setup clean table directly against PostgreSQL.
    {
        let mut s = TcpStream::connect(&pg_addr).await.unwrap();
        s.write_all(&pg_startup(&pg_user, &pg_db)).await.unwrap();
        let mut c = PgClient {
            sock: s,
            buf: BytesMut::with_capacity(4096),
        };
        let _ = c.read_until_rfq().await;
        let (f, _) = c
            .exchange(&pg_query(
                "DROP TABLE IF EXISTS co_live_items; CREATE TABLE co_live_items (id TEXT PRIMARY KEY)",
            ))
            .await;
        assert_eq!(error_code(&f), None, "{f:?}");
        let (f, _) = c
            .exchange(&pg_query(
                "DROP TABLE IF EXISTS public.helios_commit_outcomes",
            ))
            .await;
        assert_eq!(error_code(&f), None, "{f:?}");
    }

    // Fault-injecting TCP shim: drops backend->proxy right after PG sends CommandComplete("COMMIT"),
    // or drops client->backend right when Proxy sends Query("COMMIT").
    let drop_after_commit = Arc::new(AtomicBool::new(false));
    let drop_before_commit = Arc::new(AtomicBool::new(false));
    let cuts = Arc::new(AtomicUsize::new(0));
    let shim_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let shim_addr = shim_listener.local_addr().unwrap();
    let (shim_stop, mut shim_rx) = oneshot::channel();
    {
        let pg_addr = pg_addr.clone();
        let dac = Arc::clone(&drop_after_commit);
        let dbc = Arc::clone(&drop_before_commit);
        let cuts = Arc::clone(&cuts);
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = &mut shim_rx => break,
                    acc = shim_listener.accept() => {
                        let Ok((client, _)) = acc else { break };
                        let Ok(server) = TcpStream::connect(&pg_addr).await else { continue };
                        let (mut cr, mut cw) = client.into_split();
                        let (mut sr, mut sw) = server.into_split();
                        let dac = Arc::clone(&dac);
                        let dbc = Arc::clone(&dbc);
                        let cuts_c2s = Arc::clone(&cuts);
                        let c2s = tokio::spawn(async move {
                            let mut buf = vec![0u8; 8192];
                            loop {
                                let n = match cr.read(&mut buf).await {
                                    Ok(0) | Err(_) => break,
                                    Ok(n) => n,
                                };
                                let slice = &buf[..n];
                                if slice.windows(7).any(|w| w.eq_ignore_ascii_case(b"COMMIT\0"))
                                    && dbc.swap(false, Ordering::SeqCst)
                                {
                                    cuts_c2s.fetch_add(1, Ordering::SeqCst);
                                    break;
                                }
                                if sw.write_all(slice).await.is_err() {
                                    break;
                                }
                            }
                        });
                        let cuts_s2c = Arc::clone(&cuts);
                        let s2c = tokio::spawn(async move {
                            let mut buf = vec![0u8; 8192];
                            loop {
                                let n = match sr.read(&mut buf).await {
                                    Ok(0) | Err(_) => break,
                                    Ok(n) => n,
                                };
                                let slice = &buf[..n];
                                if slice.windows(7).any(|w| w == b"COMMIT\0")
                                    && dac.swap(false, Ordering::SeqCst)
                                {
                                    cuts_s2c.fetch_add(1, Ordering::SeqCst);
                                    break;
                                }
                                if cw.write_all(slice).await.is_err() {
                                    break;
                                }
                            }
                        });
                        let _ = tokio::join!(c2s, s2c);
                    }
                }
            }
        });
    }

    // Two nodes: shim_addr (fault-injected) and direct pg_addr (healthy failover target).
    let admin_addr = format!("127.0.0.1:{}", free_port());
    let mut cfg = ProxyConfig {
        listen_address: "127.0.0.1:0".to_string(),
        admin_address: admin_addr.clone(),
        admin_allow_insecure: true,
        tr_enabled: true,
        tr_mode: TrMode::Transaction,
        write_timeout_secs: 5,
        ..Default::default()
    };
    cfg.commit_outcome.enabled = true;
    cfg.commit_outcome.prune_interval_secs = 0;
    cfg.pool_mode.mode = PoolingMode::Session;
    cfg.health.check_interval_secs = 60;
    cfg.circuit_breaker.enabled = false;
    cfg.add_node(&shim_addr.to_string(), "primary").unwrap();
    cfg.add_node(&pg_addr, "primary").unwrap();
    cfg.validate().unwrap();

    let srv = Arc::new(ProxyServer::new(cfg).unwrap());
    let run = Arc::clone(&srv);
    let task = tokio::spawn(async move { run.run().await });
    let listen = wait_listen(&admin_addr).await;

    // Case 1: real PG commits, shim drops CommandComplete("COMMIT") before Proxy reads it.
    let mut c = PgClient {
        sock: TcpStream::connect(&listen).await.unwrap(),
        buf: BytesMut::with_capacity(4096),
    };
    c.sock
        .write_all(&pg_startup(&pg_user, &pg_db))
        .await
        .unwrap();
    let _ = c.read_until_rfq().await;
    assert_eq!(c.exchange(&pg_query("BEGIN")).await.1, b'T');
    assert_eq!(
        c.exchange(&pg_query("INSERT INTO co_live_items VALUES ('pg_after')"))
            .await
            .1,
        b'T'
    );
    drop_after_commit.store(true, Ordering::SeqCst);
    let (f, st) = c.exchange(&pg_query("COMMIT")).await;
    assert_eq!(
        (error_code(&f), st),
        (None, b'I'),
        "after-commit cut: {f:?}"
    );
    drop(c);

    // Case 2: restart proxy on shim first for before-commit cut.
    srv.shutdown();
    let _ = tokio::time::timeout(Duration::from_secs(5), task).await;

    let admin_addr2 = format!("127.0.0.1:{}", free_port());
    let mut cfg2 = ProxyConfig {
        listen_address: "127.0.0.1:0".to_string(),
        admin_address: admin_addr2.clone(),
        admin_allow_insecure: true,
        tr_enabled: true,
        tr_mode: TrMode::Transaction,
        write_timeout_secs: 5,
        ..Default::default()
    };
    cfg2.commit_outcome.enabled = true;
    cfg2.commit_outcome.prune_interval_secs = 0;
    cfg2.pool_mode.mode = PoolingMode::Session;
    cfg2.health.check_interval_secs = 60;
    cfg2.circuit_breaker.enabled = false;
    cfg2.add_node(&shim_addr.to_string(), "primary").unwrap();
    cfg2.add_node(&pg_addr, "primary").unwrap();
    cfg2.validate().unwrap();
    let srv2 = Arc::new(ProxyServer::new(cfg2).unwrap());
    let run2 = Arc::clone(&srv2);
    let task2 = tokio::spawn(async move { run2.run().await });
    let listen2 = wait_listen(&admin_addr2).await;

    let mut c2 = PgClient {
        sock: TcpStream::connect(&listen2).await.unwrap(),
        buf: BytesMut::with_capacity(4096),
    };
    c2.sock
        .write_all(&pg_startup(&pg_user, &pg_db))
        .await
        .unwrap();
    let _ = c2.read_until_rfq().await;
    assert_eq!(c2.exchange(&pg_query("BEGIN")).await.1, b'T');
    assert_eq!(
        c2.exchange(&pg_query("INSERT INTO co_live_items VALUES ('pg_before')"))
            .await
            .1,
        b'T'
    );
    drop_before_commit.store(true, Ordering::SeqCst);
    let (f, st) = c2.exchange(&pg_query("COMMIT")).await;
    assert_eq!(
        (error_code(&f), st),
        (None, b'I'),
        "before-commit cut: {f:?}"
    );
    wait_metric_eq(
        &admin_addr2,
        "heliosdb_proxy_tr_unknown_outcome_errors_total",
        0,
    )
    .await;
    drop(c2);
    srv2.shutdown();
    let _ = tokio::time::timeout(Duration::from_secs(5), task2).await;
    let _ = shim_stop.send(());

    assert_eq!(cuts.load(Ordering::SeqCst), 2);

    // Verify exact 2 rows in live PostgreSQL.
    let mut s = TcpStream::connect(&pg_addr).await.unwrap();
    s.write_all(&pg_startup(&pg_user, &pg_db)).await.unwrap();
    let mut vc = PgClient {
        sock: s,
        buf: BytesMut::with_capacity(4096),
    };
    let _ = vc.read_until_rfq().await;
    let (f, _) = vc
        .exchange(&pg_query("SELECT count(*)::text FROM co_live_items"))
        .await;
    assert_eq!(data_row_val(&f).as_deref(), Some("2"));
}
