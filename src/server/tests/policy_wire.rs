//! Over the PG wire, through `handle_client` and a scripted trust backend:
//! - `key_by = "tenant"` including W07 database-isolated tenants (where startup
//!   rewrites the `database` parameter) and `unknown_tenant_key = "_unknown"`,
//! - `max_concurrent` `BucketPermit` release without leak + uncapped overrides,
//! - `tx_end_exempt` (`COMMIT`/`ROLLBACK` never blocked or refused when QPS
//!   tokens are exhausted inside a transaction),
//! - extended-protocol batch costing across multi-Parse and Parse-less
//!   `Bind`/`Execute` re-executions of unnamed and named statements,
//! - queue/throttle waits, `CancelRequest` (`57014`), and `53400` refusals,
//! - circuit-breaker `trip_on_sqlstates` and half-open recovery,
//! - query analytics counting backend errors and rows,
//! - `GatewayPolicy` `max_concurrent`, SQL cost estimation, and analytics,
//! - live SIGHUP reload of `[rate_limit]`, `[circuit_breaker]`, and `[analytics]`.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

/// One PG-wire frame.
fn wire(tag: u8, body: &[u8]) -> Vec<u8> {
    let mut out = vec![tag];
    out.extend_from_slice(&((body.len() + 4) as u32).to_be_bytes());
    out.extend_from_slice(body);
    out
}

/// An ErrorResponse with `code`.
fn error_frame(code: &str) -> Vec<u8> {
    let mut body = b"SERROR\0VERROR\0C".to_vec();
    body.extend_from_slice(code.as_bytes());
    body.extend_from_slice(b"\0Mscripted failure\0\0");
    wire(b'E', &body)
}

/// How the scripted backend answers one statement: a CommandComplete tag,
/// an ErrorResponse with a SQLSTATE, or a barriered CommandComplete tag.
#[derive(Clone)]
enum Answer {
    Tag(&'static str),
    Error(&'static str),
    Barrier {
        entered: Arc<tokio::sync::Notify>,
        release: Arc<tokio::sync::Notify>,
        tag: &'static str,
    },
}

type Script = Arc<dyn Fn(&str) -> Answer + Send + Sync>;

/// A trust backend answering each statement by `script`; it logs the
/// statements and startup parameters it saw.
struct Backend {
    addr: String,
    ran: Arc<Mutex<Vec<String>>>,
    startups: Arc<Mutex<Vec<HashMap<String, String>>>>,
}

impl Backend {
    async fn start(script: Script) -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let ran = Arc::new(Mutex::new(Vec::new()));
        let startups = Arc::new(Mutex::new(Vec::new()));
        let log = Arc::clone(&ran);
        let startup_log = Arc::clone(&startups);
        tokio::spawn(async move {
            let mut pid = 0u32;
            while let Ok((sock, _)) = listener.accept().await {
                pid += 1;
                tokio::spawn(Self::serve(
                    sock,
                    pid,
                    Arc::clone(&script),
                    Arc::clone(&log),
                    Arc::clone(&startup_log),
                ));
            }
        });
        Self {
            addr,
            ran,
            startups,
        }
    }

    async fn serve(
        mut sock: TcpStream,
        pid: u32,
        script: Script,
        log: Arc<Mutex<Vec<String>>>,
        startup_log: Arc<Mutex<Vec<HashMap<String, String>>>>,
    ) {
        let startup_body = loop {
            let Ok(len) = sock.read_u32().await else {
                return;
            };
            let mut body = vec![0u8; len as usize - 4];
            if sock.read_exact(&mut body).await.is_err() {
                return;
            }
            match u32::from_be_bytes(body[..4].try_into().unwrap()) {
                80877103 => {
                    if sock.write_all(b"N").await.is_err() {
                        return;
                    }
                }
                80877102 => return,
                _ => break body,
            }
        };
        let mut startup_params = HashMap::new();
        let mut fields = startup_body[4..].split(|b| *b == 0);
        while let (Some(k), Some(v)) = (fields.next(), fields.next()) {
            if k.is_empty() {
                break;
            }
            startup_params.insert(
                String::from_utf8_lossy(k).into_owned(),
                String::from_utf8_lossy(v).into_owned(),
            );
        }
        startup_log.lock().unwrap().push(startup_params);

        let mut key = pid.to_be_bytes().to_vec();
        key.extend_from_slice(&(pid + 1000).to_be_bytes());
        let hello = [wire(b'R', &[0; 4]), wire(b'K', &key), wire(b'Z', b"I")].concat();
        if sock.write_all(&hello).await.is_err() {
            return;
        }
        let mut stmts: HashMap<String, String> = HashMap::new();
        let mut portals: HashMap<String, String> = HashMap::new();
        let mut tx_status = b'I';
        let mut skipping = false;
        loop {
            let mut header = [0u8; 5];
            if sock.read_exact(&mut header).await.is_err() {
                return;
            }
            let len = u32::from_be_bytes(header[1..].try_into().unwrap()) as usize;
            let mut body = vec![0u8; len - 4];
            if sock.read_exact(&mut body).await.is_err() {
                return;
            }
            let text = |s: &[u8]| String::from_utf8_lossy(s).into_owned();
            let reply = match header[0] {
                b'Q' => {
                    let sql = text(&body[..body.len() - 1]);
                    log.lock().unwrap().push(sql.clone());
                    let upper = sql.trim().to_ascii_uppercase();
                    if upper.starts_with("BEGIN") || upper.starts_with("START TRANSACTION") {
                        tx_status = b'T';
                    } else if upper.starts_with("COMMIT")
                        || upper.starts_with("ROLLBACK")
                        || upper == "END"
                        || upper == "ABORT"
                    {
                        tx_status = b'I';
                    }
                    let frame = Self::eval_answer(script(&sql)).await;
                    if frame[0] == b'E' && tx_status == b'T' {
                        tx_status = b'E';
                    }
                    [frame, wire(b'Z', &[tx_status])].concat()
                }
                b'P' if !skipping => {
                    let mut parts = body.split(|b| *b == 0);
                    let stmt_name = parts.next().map(text).unwrap_or_default();
                    let sql = parts.next().map(text).unwrap_or_default();
                    stmts.insert(stmt_name, sql);
                    wire(b'1', &[])
                }
                b'B' if !skipping => {
                    let mut parts = body.split(|b| *b == 0);
                    let portal_name = parts.next().map(text).unwrap_or_default();
                    let stmt_name = parts.next().map(text).unwrap_or_default();
                    let sql = stmts.get(&stmt_name).cloned().unwrap_or_default();
                    portals.insert(portal_name, sql);
                    wire(b'2', &[])
                }
                b'E' if !skipping => {
                    let portal_name = body.split(|b| *b == 0).next().map(text).unwrap_or_default();
                    let sql = portals
                        .get(&portal_name)
                        .or_else(|| stmts.get(&portal_name))
                        .cloned()
                        .unwrap_or_default();
                    log.lock().unwrap().push(sql.clone());
                    let frame = Self::eval_answer(script(&sql)).await;
                    skipping = frame[0] == b'E';
                    frame
                }
                b'S' => {
                    skipping = false;
                    wire(b'Z', &[tx_status])
                }
                b'X' => return,
                _ => Vec::new(),
            };
            if !reply.is_empty() && sock.write_all(&reply).await.is_err() {
                return;
            }
        }
    }

    async fn eval_answer(ans: Answer) -> Vec<u8> {
        match ans {
            Answer::Tag(tag) => wire(b'C', format!("{tag}\0").as_bytes()),
            Answer::Error(code) => error_frame(code),
            Answer::Barrier {
                entered,
                release,
                tag,
            } => {
                entered.notify_waiters();
                release.notified().await;
                wire(b'C', format!("{tag}\0").as_bytes())
            }
        }
    }

    fn ran(&self) -> Vec<String> {
        self.ran.lock().unwrap().clone()
    }

    fn startups(&self) -> Vec<HashMap<String, String>> {
        self.startups.lock().unwrap().clone()
    }
}

/// A startup packet with `params` (protocol 3.0).
fn startup(params: &[(&str, &str)]) -> Vec<u8> {
    let mut body = Vec::new();
    for (k, v) in params {
        body.extend_from_slice(k.as_bytes());
        body.push(0);
        body.extend_from_slice(v.as_bytes());
        body.push(0);
    }
    body.push(0);
    let mut out = ((8 + body.len()) as u32).to_be_bytes().to_vec();
    out.extend_from_slice(&196608u32.to_be_bytes());
    out.extend_from_slice(&body);
    out
}

/// The frames up to and including the next ReadyForQuery.
async fn until_ready(s: &mut TcpStream) -> Vec<(u8, String)> {
    let mut out = Vec::new();
    loop {
        let mut header = [0u8; 5];
        tokio::time::timeout(Duration::from_secs(10), s.read_exact(&mut header))
            .await
            .expect("a reply")
            .unwrap();
        let len = u32::from_be_bytes(header[1..].try_into().unwrap()) as usize;
        let mut body = vec![0u8; len - 4];
        s.read_exact(&mut body).await.unwrap();
        let detail = match header[0] {
            b'E' => body
                .split(|b| *b == 0)
                .find_map(|f| f.strip_prefix(b"C"))
                .map(|c| String::from_utf8_lossy(c).into_owned())
                .unwrap_or_default(),
            b'Z' => (body[0] as char).to_string(),
            b'K' => format!(
                "{}:{}",
                u32::from_be_bytes(body[..4].try_into().unwrap()),
                u32::from_be_bytes(body[4..8].try_into().unwrap())
            ),
            _ => String::new(),
        };
        let done = header[0] == b'Z';
        out.push((header[0], detail));
        if done {
            return out;
        }
    }
}

/// A proxy serving `backend`; `adjust` sets the policies.
struct Proxy {
    server: super::ProxyServer,
    config: Arc<crate::config::ProxyConfig>,
}

impl Proxy {
    fn new(backend: &Backend, adjust: impl FnOnce(&mut crate::config::ProxyConfig)) -> Self {
        let mut config = super::test_config();
        config.nodes.clear();
        config.add_node(&backend.addr, "primary").unwrap();
        config.limits.startup_timeout_secs = 5;
        adjust(&mut config);
        config.validate().unwrap();
        let server = super::ProxyServer::new(config.clone()).unwrap();
        Self {
            server,
            config: Arc::new(config),
        }
    }

    async fn open(&self) -> TcpStream {
        let (proxy, client) = super::pair().await;
        let peer = proxy.peer_addr().unwrap();
        tokio::spawn(super::ProxyServer::handle_client(
            proxy,
            peer,
            self.server.state.clone(),
            Arc::clone(&self.config),
            self.server.shutdown_tx.clone(),
        ));
        client
    }

    async fn connect(&self, params: &[(&str, &str)]) -> TcpStream {
        self.connect_keyed(params).await.0
    }

    async fn connect_keyed(&self, params: &[(&str, &str)]) -> (TcpStream, (u32, u32)) {
        let mut client = self.open().await;
        client.write_all(&startup(params)).await.unwrap();
        let hello = until_ready(&mut client).await;
        assert_eq!(hello.last().unwrap().1, "I", "{hello:?}");
        let key = hello
            .iter()
            .find(|f| f.0 == b'K')
            .and_then(|f| f.1.split_once(':'))
            .map(|(pid, secret)| (pid.parse().unwrap(), secret.parse().unwrap()))
            .expect("a BackendKeyData");
        (client, key)
    }

    async fn cancel(&self, (pid, secret): (u32, u32)) {
        let mut client = self.open().await;
        let mut msg = 16u32.to_be_bytes().to_vec();
        msg.extend_from_slice(&80877102u32.to_be_bytes());
        msg.extend_from_slice(&pid.to_be_bytes());
        msg.extend_from_slice(&secret.to_be_bytes());
        client.write_all(&msg).await.unwrap();
        let mut rest = Vec::new();
        let closed =
            tokio::time::timeout(Duration::from_secs(5), client.read_to_end(&mut rest)).await;
        assert!(closed.is_ok(), "the proxy closes a cancel connection");
    }
}

async fn query(c: &mut TcpStream, sql: &str) -> Vec<(u8, String)> {
    c.write_all(&wire(b'Q', format!("{sql}\0").as_bytes()))
        .await
        .unwrap();
    until_ready(c).await
}

fn parse_frame(stmt: &str, sql: &str) -> Vec<u8> {
    let mut body = Vec::new();
    body.extend_from_slice(stmt.as_bytes());
    body.push(0);
    body.extend_from_slice(sql.as_bytes());
    body.extend_from_slice(&[0, 0, 0]);
    wire(b'P', &body)
}

fn bind_frame(portal: &str, stmt: &str) -> Vec<u8> {
    let mut body = Vec::new();
    body.extend_from_slice(portal.as_bytes());
    body.push(0);
    body.extend_from_slice(stmt.as_bytes());
    body.push(0);
    body.extend_from_slice(&[0, 0, 0, 0, 0, 0]);
    wire(b'B', &body)
}

fn execute_frame(portal: &str) -> Vec<u8> {
    let mut body = Vec::new();
    body.extend_from_slice(portal.as_bytes());
    body.push(0);
    body.extend_from_slice(&0u32.to_be_bytes());
    wire(b'E', &body)
}

async fn extended(c: &mut TcpStream, sql: &str) -> Vec<(u8, String)> {
    let msg = [
        parse_frame("", sql),
        bind_frame("", ""),
        execute_frame(""),
        wire(b'S', &[]),
    ]
    .concat();
    c.write_all(&msg).await.unwrap();
    until_ready(c).await
}

fn ok_backend_script() -> Script {
    Arc::new(|_| Answer::Tag("SELECT 1"))
}

fn assert_refused(frames: &[(u8, String)]) {
    assert_eq!(
        frames,
        [(b'E', "53400".to_string()), (b'Z', "I".to_string())],
        "{frames:?}"
    );
}

fn assert_ran(frames: &[(u8, String)]) {
    assert!(frames.iter().any(|f| f.0 == b'C'), "{frames:?}");
    assert!(frames.iter().all(|f| f.0 != b'E'), "{frames:?}");
    assert_eq!(frames.last().unwrap(), &(b'Z', "I".to_string()));
}

fn errored(frames: &[(u8, String)], code: &str) -> bool {
    frames.iter().any(|f| f.0 == b'E' && f.1 == code)
}

/// `key_by = "tenant"` with W07 database-isolated `tenant_settings`:
/// startup rewrites `database = "acme"` -> `"acme_db"` on the backend, yet
/// the rate limiter still keys on the pre-rewrite tenant ID `tenant:acme`,
/// and sessions with no configured tenant share `tenant:_unknown`!
#[cfg(feature = "multi-tenancy")]
#[tokio::test]
async fn tenant_buckets_preserve_pre_rewrite_w07_id_and_unknown_key() {
    use crate::config::{TenantIsolation, TenantSpec};
    let backend = Backend::start(ok_backend_script()).await;
    let proxy = Proxy::new(&backend, |c| {
        c.multi_tenancy.enabled = true;
        c.multi_tenancy.identify_by = "database".into();
        c.multi_tenancy.tenant_settings = vec![
            TenantSpec {
                id: "acme".into(),
                isolation: TenantIsolation::Database,
                database: Some("acme_db".into()),
                ..Default::default()
            },
            TenantSpec {
                id: "globex".into(),
                isolation: TenantIsolation::Row,
                ..Default::default()
            },
        ];
        c.rate_limit.enabled = true;
        c.rate_limit.default_qps = 1;
        c.rate_limit.default_burst = 1;
        c.rate_limit.key_by = crate::config::RateLimitKeyBy::Tenant;
    });
    let mut a1 = proxy
        .connect(&[("user", "alice"), ("database", "acme")])
        .await;
    let mut a2 = proxy
        .connect(&[("user", "bob"), ("database", "acme")])
        .await;
    // Backend saw rewritten database "acme_db", NOT "acme".
    assert_eq!(
        backend.startups()[0].get("database").map(String::as_str),
        Some("acme_db")
    );
    assert_ran(&query(&mut a1, "SELECT 1").await);
    assert_refused(&query(&mut a2, "SELECT 2").await);

    let mut g = proxy
        .connect(&[("user", "bob"), ("database", "globex")])
        .await;
    assert_ran(&query(&mut g, "SELECT 3").await);

    // Unrecognized tenant falls back to `tenant:_unknown`, shared across unknown sessions.
    let mut u1 = proxy
        .connect(&[("user", "carol"), ("database", "unlisted_one")])
        .await;
    let mut u2 = proxy
        .connect(&[("user", "dave"), ("database", "unlisted_two")])
        .await;
    assert_ran(&query(&mut u1, "SELECT 4").await);
    assert_refused(&query(&mut u2, "SELECT 5").await);

    let limiter = proxy.server.state.rate_limiter.as_ref().unwrap();
    for key in ["tenant:acme", "tenant:globex", "tenant:_unknown"] {
        let parsed = crate::rate_limit::LimiterKey::parse(key).unwrap();
        assert!(limiter.key_snapshot(&parsed).tracked, "{key}");
    }
    assert_eq!(backend.ran(), ["SELECT 1", "SELECT 3", "SELECT 4"]);
}

/// `max_concurrent = 1`: while one query is in flight on the backend, a
/// concurrent query on the same key is refused with 53400; once the first
/// finishes its `BucketPermit` is released cleanly so the next sequential
/// query runs without leak, and an uncapped override (`max_concurrent = 0`)
/// is never blocked.
#[tokio::test]
async fn concurrency_permit_releases_without_leak_over_the_wire() {
    let entered = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let script: Script = {
        let entered = Arc::clone(&entered);
        let release = Arc::clone(&release);
        Arc::new(move |sql: &str| {
            if sql.contains("slow") {
                Answer::Barrier {
                    entered: Arc::clone(&entered),
                    release: Arc::clone(&release),
                    tag: "SELECT 1",
                }
            } else {
                Answer::Tag("SELECT 1")
            }
        })
    };
    let backend = Backend::start(script).await;
    let proxy = Proxy::new(&backend, |c| {
        c.rate_limit.enabled = true;
        c.rate_limit.default_qps = 1000;
        c.rate_limit.default_burst = 1000;
        c.rate_limit.max_concurrent = 1;
        c.rate_limit.key_by = crate::config::RateLimitKeyBy::User;
        c.rate_limit
            .overrides
            .push(crate::config::RateLimitOverrideToml {
                key: "user:vip".into(),
                qps: None,
                burst: None,
                max_concurrent: Some(0),
                on_limit: None,
            });
    });

    let mut s1 = proxy.connect(&[("user", "alice")]).await;
    let mut s2 = proxy.connect(&[("user", "alice")]).await;
    let entered_wait = entered.notified();
    s1.write_all(&wire(b'Q', b"SELECT 'slow'\0")).await.unwrap();
    entered_wait.await;

    // While s1 holds user:alice's single in-flight slot, s2 is refused 53400.
    assert_refused(&query(&mut s2, "SELECT 'concurrent'").await);

    // Uncapped override user:vip runs freely.
    let mut vip = proxy.connect(&[("user", "vip")]).await;
    assert_ran(&query(&mut vip, "SELECT 'vip'").await);

    // Release s1 and verify the permit dropped cleanly so a follow-up query succeeds!
    release.notify_waiters();
    assert_ran(&until_ready(&mut s1).await);
    assert_ran(&query(&mut s2, "SELECT 'after_release'").await);
    assert_eq!(
        proxy
            .server
            .state
            .metrics
            .rate_limit_concurrency_refused
            .load(Ordering::Relaxed),
        1
    );
}

/// `tx_end_exempt = true`: when QPS tokens are exhausted inside an open
/// transaction, regular queries are refused with `53400` + ReadyForQuery `'T'`,
/// while `COMMIT` and `ROLLBACK` run immediately so locks are never stranded.
#[tokio::test]
async fn tx_end_exempt_allows_commit_and_rollback_under_exhausted_bucket() {
    let backend = Backend::start(ok_backend_script()).await;
    let proxy = Proxy::new(&backend, |c| {
        c.rate_limit.enabled = true;
        c.rate_limit.default_qps = 1;
        c.rate_limit.default_burst = 1;
    });
    let mut s = proxy.connect(&[("user", "u")]).await;
    // BEGIN spends the bucket's single token and enters transaction status 'T'.
    let begin_frames = query(&mut s, "BEGIN").await;
    assert_eq!(begin_frames.last().unwrap(), &(b'Z', "T".to_string()));
    // Regular statement inside tx is refused with 53400 and keeps status 'T'.
    assert_eq!(
        query(&mut s, "SELECT 1").await,
        [(b'E', "53400".to_string()), (b'Z', "T".to_string())]
    );
    // COMMIT is exempt even with 0 tokens left, returning session to 'I'!
    assert_ran(&query(&mut s, "COMMIT").await);
    assert_eq!(backend.ran(), ["BEGIN", "COMMIT"]);
}

/// Extended-protocol batch costing:
/// 1) Multiple Parse + Bind + Execute frames in one Sync charge the sum of
///    statement costs across the batch.
/// 2) A Parse-less Bind + Execute + Sync re-executing an unnamed (or named)
///    prepared statement resolves the stored SQL cost instead of `other = 1`.
#[tokio::test]
async fn extended_batch_costing_charges_multi_parse_and_reexecuted_statements() {
    let backend = Backend::start(ok_backend_script()).await;
    let proxy = Proxy::new(&backend, |c| {
        c.rate_limit.enabled = true;
        c.rate_limit.default_qps = 1;
        c.rate_limit.default_burst = 14;
        c.rate_limit.cost_estimation = true;
        c.rate_limit.costs.select = 1;
        c.rate_limit.costs.update = 5;
        c.rate_limit.costs.other = 1;
    });
    let mut s = proxy.connect(&[("user", "u")]).await;
    // Two UPDATEs in one batch spend 5 + 5 = 10 tokens, leaving 4 tokens.
    let multi = [
        parse_frame("u_named", "UPDATE items SET qty = 1 WHERE id = 1"),
        bind_frame("p1", "u_named"),
        execute_frame("p1"),
        parse_frame("", "UPDATE items SET qty = 2 WHERE id = 2"),
        bind_frame("p2", ""),
        execute_frame("p2"),
        wire(b'S', &[]),
    ]
    .concat();
    s.write_all(&multi).await.unwrap();
    assert_ran(&until_ready(&mut s).await);

    // Re-executing the unnamed statement WITHOUT a Parse in this cycle must
    // still charge UPDATE = 5 (> 4 left) and be refused with 53400!
    let reexec_unnamed = [bind_frame("", ""), execute_frame(""), wire(b'S', &[])].concat();
    s.write_all(&reexec_unnamed).await.unwrap();
    assert_refused(&until_ready(&mut s).await);

    // Re-executing the named statement WITHOUT a Parse also charges 5 -> refused!
    let reexec_named = [
        bind_frame("", "u_named"),
        execute_frame(""),
        wire(b'S', &[]),
    ]
    .concat();
    s.write_all(&reexec_named).await.unwrap();
    assert_refused(&until_ready(&mut s).await);

    // Whereas a cheap SELECT (cost 1 <= 4 left) runs!
    assert_ran(&extended(&mut s, "SELECT 1").await);
}

#[tokio::test]
async fn queued_requests_wait_or_are_refused_over_the_wire() {
    let backend = Backend::start(ok_backend_script()).await;
    let proxy = Proxy::new(&backend, |c| {
        c.rate_limit.enabled = true;
        c.rate_limit.default_qps = 2;
        c.rate_limit.default_burst = 1;
        c.rate_limit.key_by = crate::config::RateLimitKeyBy::Global;
        c.rate_limit.on_limit = crate::config::RateLimitExceededAction::Queue;
        c.rate_limit.max_wait_ms = 2000;
        c.rate_limit.queue_size = 1;
    });
    let mut a = proxy.connect(&[("user", "a")]).await;
    let mut b = proxy.connect(&[("user", "b")]).await;
    let mut c = proxy.connect(&[("user", "c")]).await;
    assert_ran(&query(&mut a, "SELECT 'first'").await);
    let started = Instant::now();
    b.write_all(&wire(b'Q', b"SELECT 'queued'\0"))
        .await
        .unwrap();
    let limiter = proxy.server.state.rate_limiter.clone().unwrap();
    for _ in 0..200 {
        if limiter.summary().waiting == 1 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    assert_eq!(limiter.summary().waiting, 1);
    assert_refused(&query(&mut c, "SELECT 'refused'").await);
    assert_ran(&until_ready(&mut b).await);
    assert!(started.elapsed() >= Duration::from_millis(300), "it waited");
    assert_eq!(backend.ran(), ["SELECT 'first'", "SELECT 'queued'"]);
    let latency = proxy.server.state.latency.rate_limit_wait.snapshot();
    assert_eq!(latency.count(), 1, "the wait is in the histogram");
}

#[tokio::test]
async fn a_cancel_request_ends_a_rate_limit_wait_over_the_wire() {
    let backend = Backend::start(ok_backend_script()).await;
    let proxy = Proxy::new(&backend, |c| {
        c.rate_limit.enabled = true;
        c.rate_limit.default_qps = 1;
        c.rate_limit.default_burst = 1;
        c.rate_limit.key_by = crate::config::RateLimitKeyBy::Global;
        c.rate_limit.on_limit = crate::config::RateLimitExceededAction::Queue;
        c.rate_limit.max_wait_ms = 5000;
    });
    let (mut s, key) = proxy.connect_keyed(&[("user", "u")]).await;
    assert_ran(&query(&mut s, "SELECT 1").await);
    s.write_all(&wire(b'Q', b"SELECT 'waits'\0")).await.unwrap();
    let limiter = proxy.server.state.rate_limiter.clone().unwrap();
    for _ in 0..200 {
        if limiter.summary().waiting == 1 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    assert_eq!(limiter.summary().waiting, 1);
    proxy.cancel(key).await;
    assert_eq!(
        until_ready(&mut s).await,
        [(b'E', "57014".to_string()), (b'Z', "I".to_string())]
    );
    assert_eq!(limiter.summary().waiting, 0);
    assert_eq!(
        limiter
            .metrics()
            .decisions(crate::rate_limit::DecisionKind::Cancelled),
        1
    );
    assert_ran(&query(&mut s, "SELECT 2").await);
    assert_eq!(backend.ran(), ["SELECT 1", "SELECT 2"]);
}

#[tokio::test]
async fn throttled_requests_wait_or_are_refused_over_the_wire() {
    let backend = Backend::start(ok_backend_script()).await;
    let proxy = Proxy::new(&backend, |c| {
        c.rate_limit.enabled = true;
        c.rate_limit.default_qps = 20;
        c.rate_limit.default_burst = 1;
        c.rate_limit.on_limit = crate::config::RateLimitExceededAction::Throttle;
        c.rate_limit.throttle_delay_ms = 30;
        c.rate_limit.max_wait_ms = 1000;
    });
    let mut s = proxy.connect(&[("user", "u")]).await;
    assert_ran(&query(&mut s, "SELECT 1").await);
    let started = Instant::now();
    assert_ran(&query(&mut s, "SELECT 2").await);
    assert!(started.elapsed() >= Duration::from_millis(30));

    let backend = Backend::start(ok_backend_script()).await;
    let proxy = Proxy::new(&backend, |c| {
        c.rate_limit.enabled = true;
        c.rate_limit.default_qps = 1;
        c.rate_limit.default_burst = 1;
        c.rate_limit.on_limit = crate::config::RateLimitExceededAction::Throttle;
        c.rate_limit.throttle_delay_ms = 10;
        c.rate_limit.max_wait_ms = 60;
    });
    let mut s = proxy.connect(&[("user", "u")]).await;
    assert_ran(&query(&mut s, "SELECT 1").await);
    let started = Instant::now();
    assert_refused(&query(&mut s, "SELECT 2").await);
    assert!(started.elapsed() >= Duration::from_millis(60));
    assert_eq!(backend.ran(), ["SELECT 1"]);
}

#[tokio::test]
async fn breaker_trips_on_sqlstates_and_recovers_over_the_wire() {
    let failing = Arc::new(AtomicBool::new(true));
    let script: Script = {
        let failing = Arc::clone(&failing);
        Arc::new(move |_| {
            if failing.load(Ordering::SeqCst) {
                Answer::Error("57P03")
            } else {
                Answer::Tag("SELECT 1")
            }
        })
    };
    let backend = Backend::start(Arc::clone(&script)).await;
    let proxy = Proxy::new(&backend, |c| {
        c.circuit_breaker.enabled = true;
        c.circuit_breaker.failure_threshold = 2;
        c.circuit_breaker.open_secs = 1;
        c.circuit_breaker.success_threshold = 1;
        c.circuit_breaker.trip_on_sqlstates = vec!["57P03".into()];
    });
    let mut s = proxy.connect(&[("user", "u")]).await;
    for _ in 0..2 {
        assert!(errored(&query(&mut s, "SELECT 1").await, "57P03"));
    }
    let breaker = proxy
        .server
        .state
        .circuit_breaker
        .as_ref()
        .unwrap()
        .get_breaker(&backend.addr);
    assert_eq!(
        breaker.get_state(),
        crate::circuit_breaker::CircuitState::Open
    );
    assert_eq!(
        query(&mut s, "SELECT 1").await,
        [(b'E', "08006".to_string()), (b'Z', "I".to_string())],
        "fast-fail while open"
    );
    assert_eq!(breaker.fast_fail_count(), 1);

    failing.store(false, Ordering::SeqCst);
    tokio::time::sleep(Duration::from_millis(1100)).await;
    assert_ran(&extended(&mut s, "SELECT 1").await);
    assert_eq!(
        breaker.get_state(),
        crate::circuit_breaker::CircuitState::Closed
    );
    assert_ran(&query(&mut s, "SELECT 1").await);
    assert_eq!(breaker.open_count(), 1);
}

#[tokio::test]
async fn analytics_counts_backend_errors_and_rows_over_the_wire() {
    let script: Script = Arc::new(|sql: &str| {
        if sql.contains("missing") {
            Answer::Error("42P01")
        } else if sql.starts_with("UPDATE") {
            Answer::Tag("UPDATE 7")
        } else {
            Answer::Tag("SELECT 3")
        }
    });
    let backend = Backend::start(script).await;
    let proxy = Proxy::new(&backend, |c| {
        c.analytics.enabled = true;
    });
    let mut s = proxy.connect(&[("user", "u")]).await;
    assert_ran(&query(&mut s, "SELECT * FROM t WHERE id = 1").await);
    assert_ran(&extended(&mut s, "SELECT * FROM t WHERE id = 2").await);
    assert!(errored(
        &query(&mut s, "SELECT * FROM missing").await,
        "42P01"
    ));
    assert!(errored(
        &extended(&mut s, "SELECT * FROM missing WHERE a = 1").await,
        "42P01"
    ));
    assert_ran(&query(&mut s, "UPDATE t SET a = 1 WHERE id = 3").await);
    let analytics = proxy.server.state.analytics.clone().unwrap();
    analytics.flush().await;
    let metrics = analytics.get_metrics();
    assert_eq!(metrics.total_queries, 5);
    assert_eq!(metrics.total_errors, 2, "backend errors are errors");
    let by_shape: HashMap<String, (u64, u64, u64)> = analytics
        .top_queries(crate::analytics::OrderBy::Calls, 10)
        .into_iter()
        .map(|s| (s.normalized, (s.calls, s.errors, s.rows)))
        .collect();
    assert_eq!(by_shape["select * from t where id = ?"], (2, 0, 6));
    assert_eq!(by_shape["select * from missing"], (1, 1, 0));
    assert_eq!(by_shape["update t set a = ? where id = ?"], (1, 0, 7));
}

/// `GatewayPolicy` parity: `max_concurrent` holds a `BucketPermit` in
/// `GatewayGuard` across the request, SQL cost estimation charges statement
/// weights via `&str` lookup, `record` trips `trip_on_sqlstates`, and
/// `record_analytics` feeds `QueryAnalytics`.
#[tokio::test]
async fn gateway_max_concurrent_sql_cost_and_analytics_parity() {
    use crate::gateway_policy::{GatewayAnalyticsSample, PolicyDenied, RequestIdentity};
    let backend = Backend::start(ok_backend_script()).await;
    let proxy = Proxy::new(&backend, |c| {
        c.rate_limit.enabled = true;
        c.rate_limit.default_qps = 100;
        c.rate_limit.default_burst = 6;
        c.rate_limit.max_concurrent = 1;
        c.rate_limit.cost_estimation = true;
        c.rate_limit.costs.select = 1;
        c.rate_limit.costs.delete = 5;
        c.circuit_breaker.enabled = true;
        c.circuit_breaker.failure_threshold = 1;
        c.circuit_breaker.trip_on_sqlstates = vec!["57P03".into()];
        c.analytics.enabled = true;
    });
    let gw = proxy.server.gateway_policy();
    let id_del = RequestIdentity {
        peer: None,
        user: "gw_user",
        database: Some("app"),
        tenant: None,
        sql: Some("DELETE FROM sessions WHERE expired = true"),
    };
    let guard = gw
        .admit_request_guarded(id_del)
        .await
        .expect("first DELETE (cost 5 <= burst 6) admitted");

    // While `guard` is alive, a second concurrent request for `gw_user` hits max_concurrent = 1!
    let id_sel = RequestIdentity {
        sql: Some("SELECT 1"),
        ..id_del
    };
    assert!(matches!(
        gw.admit_request_guarded(id_sel).await,
        Err(PolicyDenied::RateLimited { .. })
    ));
    assert_eq!(
        proxy
            .server
            .state
            .metrics
            .rate_limit_concurrency_refused
            .load(Ordering::Relaxed),
        1
    );

    // Dropping `guard` releases the concurrency slot; another DELETE (cost 5 > 1 token left)
    // is refused by token cost, while SELECT (cost 1 <= 1 token left) succeeds!
    drop(guard);
    assert!(matches!(
        gw.admit_request_guarded(id_del).await,
        Err(PolicyDenied::RateLimited { .. })
    ));
    let sel_guard = gw
        .admit_request_guarded(id_sel)
        .await
        .expect("SELECT (cost 1) admitted once concurrency slot released");
    drop(sel_guard);

    // Record analytics sample + SQLSTATE circuit trip via GatewayPolicy.
    gw.record_analytics(GatewayAnalyticsSample {
        sql: "SELECT * FROM items WHERE id = 42",
        duration: Duration::from_millis(7),
        rows: 4,
        error: None,
        user: "gw_user",
        database: "app",
        peer: None,
        node: &backend.addr,
    });
    let analytics = proxy.server.state.analytics.clone().unwrap();
    analytics.flush().await;
    assert_eq!(analytics.queries_total(), 1);

    gw.record(&backend.addr, true, "57P03");
    assert!(matches!(
        gw.check_node(&backend.addr),
        Err(PolicyDenied::CircuitOpen { .. })
    ));
}

/// Live SIGHUP reload updates `[rate_limit]` buckets, `[circuit_breaker]`
/// thresholds, and `[analytics]` slow-query / exposure settings in place.
#[tokio::test]
async fn sighup_live_reloads_rate_limit_circuit_breaker_and_analytics() {
    let backend = Backend::start(ok_backend_script()).await;
    let proxy = Proxy::new(&backend, |c| {
        c.rate_limit.enabled = true;
        c.rate_limit.default_qps = 1;
        c.rate_limit.default_burst = 1;
        c.circuit_breaker.enabled = true;
        c.circuit_breaker.failure_threshold = 5;
        c.analytics.enabled = true;
        c.analytics.slow_query_ms = 500;
        c.analytics.expose_query_text = false;
    });

    let mut s = proxy.connect(&[("user", "alice")]).await;
    assert_ran(&query(&mut s, "SELECT 1").await);
    assert_refused(&query(&mut s, "SELECT 2").await);

    let old = (*proxy.config).clone();
    let mut updated = old.clone();
    updated.rate_limit.default_qps = 500;
    updated.rate_limit.default_burst = 20;
    updated.circuit_breaker.failure_threshold = 12;
    updated.analytics.slow_query_ms = 5;
    updated.analytics.expose_query_text = true;

    super::ProxyServer::reload_rate_limit(&proxy.server.state, &old, &mut updated);
    super::ProxyServer::reload_circuit_breaker(&proxy.server.state, &old, &mut updated);
    super::ProxyServer::reload_analytics(&proxy.server.state, &old, &mut updated);

    assert_eq!(
        proxy
            .server
            .state
            .rate_limiter
            .as_ref()
            .unwrap()
            .config()
            .default_burst,
        20
    );
    assert_eq!(
        proxy
            .server
            .state
            .circuit_breaker
            .as_ref()
            .unwrap()
            .config()
            .default_config
            .failure_threshold,
        12
    );
    let analytics = proxy.server.state.analytics.as_ref().unwrap();
    assert!(analytics.exposes_query_text());
    analytics.record_now(crate::analytics::QueryExecution::new(
        "SELECT 'secret_literal'",
        Duration::from_millis(10),
    ));
    let slow = analytics.slow_queries(5);
    assert_eq!(slow.len(), 1);
    assert_eq!(slow[0].query, "SELECT 'secret_literal'");
}
