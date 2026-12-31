//! Row 14 regression and zero-leak tests for `[pool_mode] reset_on_owner_change = true`.
//!
//! Covers:
//! 1. Default config safety (`reset_on_owner_change = false`).
//! 2. Same-owner `P_0` reuse under `PoolingMode::Transaction` against a strict
//!    PostgreSQL-faithful mock that rejects duplicate named `Parse` with `42P05`:
//!    - exact signature match skips redundant `Parse` on Row 13 re-prepare (0 resets, 0 `42P05`);
//!    - explicit client `Parse("P_0", ...)` (e.g. `pgbench -M prepared`) prepends
//!      pipelined `Close(S, "P_0")` ahead of `Parse` (0 resets, 0 `42P05`);
//!    - signature mismatch (SQL text or parameter OIDs) prepends pipelined
//!      `Close(S, "P_0")` + `Parse` (0 resets, 0 `42P05`, correct result);
//!    - simple `DEALLOCATE P_0` / `DISCARD ALL` clears persisted tracking cleanly;
//!    - `Flush`-terminated extended batch and owner-change pending reset stay clean.
//! 3. 100,000-statement dual-identity zero-leak verification across two distinct
//!    users/GUCs/roles sharing a single connection pool entry (`ConnectionOwnerState`,
//!    `PooledPreparedState`, `PoolOwnerKey`, and `owner_key_digest`) plus live
//!    end-to-end TCP verification across two distinct GUC/role identities sharing
//!    one backend socket and two distinct users sharing `max_connections = 1`.

#![forbid(unsafe_code)]
#![cfg(feature = "pool-modes")]

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::{Duration, Instant};

use bytes::{BufMut, Bytes, BytesMut};
use heliosdb_proxy::config::{PoolingMode, ProxyConfig};
use heliosdb_proxy::pool::{ConnectionOwnerState, PoolOwnerKey, PooledPreparedState};
use heliosdb_proxy::server::ProxyServer;
use sha2::{Digest, Sha256};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::oneshot;

fn wire(tag: u8, body: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(5 + body.len());
    out.push(tag);
    out.extend_from_slice(&((body.len() + 4) as u32).to_be_bytes());
    out.extend_from_slice(body);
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

fn pg_parse(name: &str, sql: &str, param_oids: &[u32]) -> Vec<u8> {
    let mut body = Vec::new();
    body.extend_from_slice(name.as_bytes());
    body.push(0);
    body.extend_from_slice(sql.as_bytes());
    body.push(0);
    body.extend_from_slice(&(param_oids.len() as u16).to_be_bytes());
    for oid in param_oids {
        body.extend_from_slice(&oid.to_be_bytes());
    }
    wire(b'P', &body)
}

fn pg_bind(name: &str) -> Vec<u8> {
    let mut body = Vec::new();
    body.push(0); // unnamed portal
    body.extend_from_slice(name.as_bytes());
    body.push(0);
    body.extend_from_slice(&0u16.to_be_bytes());
    body.extend_from_slice(&0u16.to_be_bytes());
    body.extend_from_slice(&0u16.to_be_bytes());
    wire(b'B', &body)
}

fn pg_execute() -> Vec<u8> {
    let mut body = Vec::new();
    body.push(0);
    body.extend_from_slice(&0u32.to_be_bytes());
    wire(b'E', &body)
}

fn pg_close_stmt(name: &str) -> Vec<u8> {
    let mut body = Vec::with_capacity(name.len() + 2);
    body.push(b'S');
    body.extend_from_slice(name.as_bytes());
    body.push(0);
    wire(b'C', &body)
}

fn pg_flush() -> Vec<u8> {
    wire(b'H', &[])
}

fn pg_sync() -> Vec<u8> {
    wire(b'S', &[])
}

fn pg_query(sql: &str) -> Vec<u8> {
    let mut body = Vec::with_capacity(sql.len() + 1);
    body.extend_from_slice(sql.as_bytes());
    body.push(0);
    wire(b'Q', &body)
}

fn encode_text_row(col: &str, val: &str) -> Vec<u8> {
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

    let mut dr = BytesMut::new();
    dr.put_u16(1);
    dr.put_i32(val.len() as i32);
    dr.extend_from_slice(val.as_bytes());

    [wire(b'T', &td), wire(b'D', &dr), wire(b'C', b"SELECT 1\0")].concat()
}

fn parse_data_row_text(frames: &[(u8, Vec<u8>)]) -> Option<String> {
    for (tag, body) in frames {
        if *tag == b'D' && body.len() >= 6 {
            let len = i32::from_be_bytes(body[2..6].try_into().unwrap());
            if len >= 0 && body.len() >= 6 + len as usize {
                return Some(String::from_utf8_lossy(&body[6..6 + len as usize]).into_owned());
            }
        }
    }
    None
}

fn error_code(frames: &[(u8, Vec<u8>)]) -> Option<String> {
    for (tag, body) in frames {
        if *tag == b'E' {
            let mut pos = 0;
            while pos < body.len() && body[pos] != 0 {
                let field = body[pos];
                pos += 1;
                let end = body[pos..]
                    .iter()
                    .position(|&b| b == 0)
                    .unwrap_or(body.len() - pos);
                let val = String::from_utf8_lossy(&body[pos..pos + end]).into_owned();
                pos += end + 1;
                if field == b'C' {
                    return Some(val);
                }
            }
        }
    }
    None
}

#[derive(Default)]
struct StrictMockStats {
    dials: AtomicUsize,
    discard_alls: AtomicUsize,
    reset_roles: AtomicUsize,
    reset_sess_auths: AtomicUsize,
    parses: AtomicUsize,
    closes: AtomicUsize,
    binds: AtomicUsize,
    err_42p05: AtomicUsize,
    err_26000: AtomicUsize,
    seen_tags: StdMutex<Vec<u8>>,
}

struct StrictMockPg {
    addr: SocketAddr,
    stats: Arc<StrictMockStats>,
    stop: oneshot::Sender<()>,
}

impl StrictMockPg {
    async fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let stats = Arc::new(StrictMockStats::default());
        let accept_stats = Arc::clone(&stats);
        let (stop, mut stop_rx) = oneshot::channel::<()>();

        tokio::spawn(async move {
            let mut next_conn = 0u32;
            loop {
                tokio::select! {
                    _ = &mut stop_rx => break,
                    accepted = listener.accept() => {
                        let Ok((sock, _)) = accepted else { break; };
                        let _ = sock.set_nodelay(true);
                        next_conn += 1;
                        tokio::spawn(Self::serve(sock, next_conn, Arc::clone(&accept_stats)));
                    }
                }
            }
        });

        Self { addr, stats, stop }
    }

    fn clear_counters(&self) {
        self.stats.discard_alls.store(0, Ordering::Release);
        self.stats.reset_roles.store(0, Ordering::Release);
        self.stats.reset_sess_auths.store(0, Ordering::Release);
        self.stats.parses.store(0, Ordering::Release);
        self.stats.closes.store(0, Ordering::Release);
        self.stats.binds.store(0, Ordering::Release);
        self.stats.err_42p05.store(0, Ordering::Release);
        self.stats.err_26000.store(0, Ordering::Release);
        self.stats.seen_tags.lock().unwrap().clear();
    }

    async fn serve(mut sock: TcpStream, conn_id: u32, stats: Arc<StrictMockStats>) {
        let startup_user = loop {
            let Ok(len) = sock.read_u32().await else {
                return;
            };
            let mut body = vec![0u8; len as usize - 4];
            if sock.read_exact(&mut body).await.is_err() {
                return;
            }
            if body.len() >= 4 && u32::from_be_bytes(body[..4].try_into().unwrap()) == 80877103 {
                if sock.write_all(b"N").await.is_err() {
                    return;
                }
                continue;
            }
            let mut user = String::new();
            let mut pos = 4;
            while pos < body.len() && body[pos] != 0 {
                let k_end = body[pos..].iter().position(|&b| b == 0).unwrap_or(0);
                let k = String::from_utf8_lossy(&body[pos..pos + k_end]).into_owned();
                pos += k_end + 1;
                let v_end = body[pos..].iter().position(|&b| b == 0).unwrap_or(0);
                let v = String::from_utf8_lossy(&body[pos..pos + v_end]).into_owned();
                pos += v_end + 1;
                if k == "user" {
                    user = v;
                }
            }
            break user;
        };
        if startup_user != "healthprobe" {
            stats.dials.fetch_add(1, Ordering::AcqRel);
        }

        let mut key = conn_id.to_be_bytes().to_vec();
        key.extend_from_slice(&(conn_id + 5000).to_be_bytes());
        let hello = [
            wire(b'R', &[0, 0, 0, 0]),
            wire(b'K', &key),
            wire(b'Z', b"I"),
        ]
        .concat();
        if sock.write_all(&hello).await.is_err() {
            return;
        }

        let mut prepared: HashMap<String, (String, Vec<u32>)> = HashMap::new();
        let mut bound: Option<(String, Vec<u32>)> = None;
        let mut guc_owner = String::from("default");
        let mut active_role = startup_user.clone();
        let mut errored_until_sync = false;
        let mut in_tx = false;
        let mut reply = Vec::new();

        let apply_simple = |sql: &str,
                            prepared: &mut HashMap<String, (String, Vec<u32>)>,
                            bound: &mut Option<(String, Vec<u32>)>,
                            guc_owner: &mut String,
                            active_role: &mut String,
                            in_tx: &mut bool,
                            startup_user: &str,
                            stats: &StrictMockStats|
         -> Vec<u8> {
            let mut out = Vec::new();
            for raw in sql.split(';') {
                let stmt = raw.trim();
                if stmt.is_empty() {
                    continue;
                }
                let upper = stmt.to_ascii_uppercase();
                if upper == "BEGIN" {
                    *in_tx = true;
                    out.extend(wire(b'C', b"BEGIN\0"));
                } else if upper == "COMMIT" || upper == "END" {
                    *in_tx = false;
                    out.extend(wire(b'C', b"COMMIT\0"));
                } else if upper == "ROLLBACK" {
                    *in_tx = false;
                    out.extend(wire(b'C', b"ROLLBACK\0"));
                } else if upper == "RESET SESSION AUTHORIZATION" {
                    stats.reset_sess_auths.fetch_add(1, Ordering::AcqRel);
                    *active_role = startup_user.to_string();
                    out.extend(wire(b'C', b"RESET\0"));
                } else if upper == "RESET ROLE" {
                    stats.reset_roles.fetch_add(1, Ordering::AcqRel);
                    *active_role = startup_user.to_string();
                    out.extend(wire(b'C', b"RESET\0"));
                } else if upper == "DISCARD ALL" {
                    if *in_tx {
                        out.extend(wire(
                            b'E',
                            b"SERROR\0C25001\0MDISCARD ALL cannot run inside a transaction block\0\0",
                        ));
                    } else {
                        stats.discard_alls.fetch_add(1, Ordering::AcqRel);
                        prepared.clear();
                        *bound = None;
                        *guc_owner = "default".to_string();
                        *active_role = startup_user.to_string();
                        out.extend(wire(b'C', b"DISCARD ALL\0"));
                    }
                } else if upper == "DEALLOCATE ALL" {
                    prepared.clear();
                    out.extend(wire(b'C', b"DEALLOCATE ALL\0"));
                } else if let Some(rest) = upper.strip_prefix("DEALLOCATE ") {
                    let target_name = stmt[stmt.len() - rest.len()..].trim();
                    let target_name = target_name
                        .strip_prefix("PREPARE ")
                        .or_else(|| target_name.strip_prefix("prepare "))
                        .unwrap_or(target_name)
                        .trim();
                    let folded = if let Some(inner) = target_name
                        .strip_prefix('"')
                        .and_then(|s| s.strip_suffix('"'))
                    {
                        inner.replace("\"\"", "\"")
                    } else {
                        target_name.to_ascii_lowercase()
                    };
                    prepared.remove(&folded);
                    out.extend(wire(b'C', b"DEALLOCATE\0"));
                } else if upper.starts_with("SET APP.OWNER") {
                    if let Some(eq) = stmt.find('=') {
                        *guc_owner = stmt[eq + 1..].trim().trim_matches('\'').to_string();
                    }
                    out.extend(wire(b'C', b"SET\0"));
                } else if upper.starts_with("SET ROLE") {
                    let role = stmt["SET ROLE".len()..].trim().trim_matches('\'');
                    *active_role = role.to_string();
                    out.extend(wire(b'C', b"SET\0"));
                } else if upper.starts_with("SELECT") {
                    let val = format!(
                        "user={startup_user}|role={active_role}|guc={guc_owner}|sql={stmt}|prepared={}",
                        prepared.len()
                    );
                    out.extend(encode_text_row("val", &val));
                } else {
                    out.extend(wire(b'C', b"OK\0"));
                }
            }
            out
        };

        loop {
            let mut hdr = [0u8; 5];
            if sock.read_exact(&mut hdr).await.is_err() {
                return;
            }
            let len = u32::from_be_bytes(hdr[1..].try_into().unwrap()) as usize;
            let mut body = vec![0u8; len - 4];
            if sock.read_exact(&mut body).await.is_err() {
                return;
            }
            let tag = hdr[0];
            stats.seen_tags.lock().unwrap().push(tag);
            match tag {
                b'X' => return,
                b'Q' => {
                    let sql = String::from_utf8_lossy(&body[..body.len().saturating_sub(1)]);
                    let out = apply_simple(
                        &sql,
                        &mut prepared,
                        &mut bound,
                        &mut guc_owner,
                        &mut active_role,
                        &mut in_tx,
                        &startup_user,
                        &stats,
                    );
                    reply.extend(out);
                    reply.extend(wire(b'Z', if in_tx { b"T" } else { b"I" }));
                    if sock.write_all(&reply).await.is_err() {
                        return;
                    }
                    reply.clear();
                }
                b'P' => {
                    if errored_until_sync {
                        continue;
                    }
                    stats.parses.fetch_add(1, Ordering::AcqRel);
                    let name_end = body.iter().position(|&b| b == 0).unwrap_or(0);
                    let name = String::from_utf8_lossy(&body[..name_end]).into_owned();
                    let rest = &body[name_end + 1..];
                    let sql_end = rest.iter().position(|&b| b == 0).unwrap_or(rest.len());
                    let sql = String::from_utf8_lossy(&rest[..sql_end]).into_owned();
                    let mut oid_pos = sql_end + 1;
                    let nparams = if oid_pos + 2 <= rest.len() {
                        u16::from_be_bytes(rest[oid_pos..oid_pos + 2].try_into().unwrap()) as usize
                    } else {
                        0
                    };
                    oid_pos += 2;
                    let mut oids = Vec::with_capacity(nparams);
                    for _ in 0..nparams {
                        if oid_pos + 4 <= rest.len() {
                            oids.push(u32::from_be_bytes(
                                rest[oid_pos..oid_pos + 4].try_into().unwrap(),
                            ));
                            oid_pos += 4;
                        }
                    }
                    // Strict PostgreSQL semantics: named Parse fails with 42P05 if already defined.
                    if !name.is_empty() && prepared.contains_key(&name) {
                        stats.err_42p05.fetch_add(1, Ordering::AcqRel);
                        let msg = format!(
                            "SERROR\0C42P05\0Mprepared statement \"{name}\" already exists\0\0"
                        );
                        reply.extend(wire(b'E', msg.as_bytes()));
                        errored_until_sync = true;
                    } else {
                        if !name.is_empty() {
                            prepared.insert(name, (sql, oids));
                        } else {
                            prepared.insert(String::new(), (sql, oids));
                        }
                        reply.extend(wire(b'1', &[]));
                    }
                }
                b'B' => {
                    if errored_until_sync {
                        continue;
                    }
                    stats.binds.fetch_add(1, Ordering::AcqRel);
                    let p_end = body.iter().position(|&b| b == 0).unwrap_or(0);
                    let rest = &body[p_end + 1..];
                    let s_end = rest.iter().position(|&b| b == 0).unwrap_or(rest.len());
                    let stmt = String::from_utf8_lossy(&rest[..s_end]).into_owned();
                    if let Some(entry) = prepared.get(&stmt).cloned() {
                        bound = Some(entry);
                        reply.extend(wire(b'2', &[]));
                    } else {
                        stats.err_26000.fetch_add(1, Ordering::AcqRel);
                        let msg = format!(
                            "SERROR\0C26000\0Mprepared statement \"{stmt}\" does not exist\0\0"
                        );
                        reply.extend(wire(b'E', msg.as_bytes()));
                        errored_until_sync = true;
                    }
                }
                b'E' => {
                    if errored_until_sync {
                        continue;
                    }
                    if let Some((sql, oids)) = bound.clone() {
                        let out = if sql.trim_start().to_ascii_uppercase().starts_with("SELECT") {
                            let val = format!(
                                "user={startup_user}|role={active_role}|guc={guc_owner}|sql={sql}|oids={oids:?}"
                            );
                            encode_text_row("val", &val)
                        } else {
                            apply_simple(
                                &sql,
                                &mut prepared,
                                &mut bound,
                                &mut guc_owner,
                                &mut active_role,
                                &mut in_tx,
                                &startup_user,
                                &stats,
                            )
                        };
                        reply.extend(out);
                    } else {
                        reply.extend(wire(b'C', b"SELECT 0\0"));
                    }
                }
                b'C' => {
                    if errored_until_sync {
                        continue;
                    }
                    stats.closes.fetch_add(1, Ordering::AcqRel);
                    if body.first() == Some(&b'S') {
                        let end = body[1..].iter().position(|&b| b == 0).unwrap_or(0);
                        let name = String::from_utf8_lossy(&body[1..1 + end]).into_owned();
                        prepared.remove(&name);
                    }
                    reply.extend(wire(b'3', &[]));
                }
                b'H' => {
                    if sock.write_all(&reply).await.is_err() {
                        return;
                    }
                    reply.clear();
                }
                b'S' => {
                    errored_until_sync = false;
                    reply.extend(wire(b'Z', if in_tx { b"T" } else { b"I" }));
                    if sock.write_all(&reply).await.is_err() {
                        return;
                    }
                    reply.clear();
                }
                _ => {}
            }
        }
    }
}

fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

async fn wait_listen(admin_addr: &str) -> String {
    let url = format!("http://{admin_addr}/api/runtime");
    let client = reqwest::Client::new();
    let deadline = Instant::now() + Duration::from_secs(10);
    while Instant::now() < deadline {
        if let Ok(resp) = client.get(&url).send().await {
            if let Ok(v) = resp.json::<serde_json::Value>().await {
                if let Some(addr) = v["listen_address"].as_str().filter(|s| !s.is_empty()) {
                    return addr.to_string();
                }
            }
        }
        tokio::time::sleep(Duration::from_millis(15)).await;
    }
    panic!("proxy admin {admin_addr} never became ready");
}

async fn start_proxy_opts(
    pg_addr: SocketAddr,
    max_conns: usize,
    reset_on_owner_change: bool,
    multiplex_session_settings: bool,
    deferred_backend_checkout: bool,
) -> (
    Arc<ProxyServer>,
    tokio::task::JoinHandle<heliosdb_proxy::Result<()>>,
    String,
) {
    let admin_addr = format!("127.0.0.1:{}", free_port());
    let mut cfg = ProxyConfig {
        listen_address: "127.0.0.1:0".into(),
        admin_address: admin_addr.clone(),
        tr_enabled: false,
        ..Default::default()
    };
    cfg.pool.max_connections = max_conns;
    cfg.pool.test_on_acquire = false;
    cfg.pool_mode.mode = PoolingMode::Transaction;
    cfg.pool_mode.max_pool_size = max_conns as u32;
    cfg.pool_mode.reset_on_owner_change = reset_on_owner_change;
    cfg.pool_mode.multiplex_session_settings = multiplex_session_settings;
    cfg.pool_mode.deferred_backend_checkout = deferred_backend_checkout;
    cfg.pool_mode.skip_clean_reset = false;
    cfg.pool_mode.acquire_timeout_secs = 15;
    cfg.limits.backend_slot_wait_ms = 15_000;
    cfg.health.check_interval_secs = 60;
    cfg.add_node(&pg_addr.to_string(), "primary").unwrap();
    cfg.validate().unwrap();

    let server = Arc::new(ProxyServer::new(cfg).unwrap());
    let run = Arc::clone(&server);
    let task = tokio::spawn(async move { run.run().await });
    let listen = wait_listen(&admin_addr).await;
    (server, task, listen)
}

async fn start_proxy_with_multiplex(
    pg_addr: SocketAddr,
    max_conns: usize,
    reset_on_owner_change: bool,
    multiplex_session_settings: bool,
) -> (
    Arc<ProxyServer>,
    tokio::task::JoinHandle<heliosdb_proxy::Result<()>>,
    String,
) {
    start_proxy_opts(
        pg_addr,
        max_conns,
        reset_on_owner_change,
        multiplex_session_settings,
        false,
    )
    .await
}

struct RawPgClient {
    sock: TcpStream,
}

impl RawPgClient {
    async fn connect(addr: &str, user: &str, db: &str) -> Self {
        let mut sock = TcpStream::connect(addr).await.unwrap();
        sock.set_nodelay(true).unwrap();
        sock.write_all(&pg_startup(user, db)).await.unwrap();
        let mut c = Self { sock };
        let frames = c.read_until_rfq().await;
        assert_eq!(frames.last().map(|(t, _)| *t), Some(b'Z'));
        c
    }

    async fn read_frame(&mut self) -> (u8, Vec<u8>) {
        let mut hdr = [0u8; 5];
        self.sock.read_exact(&mut hdr).await.unwrap();
        let len = u32::from_be_bytes(hdr[1..].try_into().unwrap()) as usize;
        let mut body = vec![0u8; len - 4];
        self.sock.read_exact(&mut body).await.unwrap();
        (hdr[0], body)
    }

    async fn read_until_rfq(&mut self) -> Vec<(u8, Vec<u8>)> {
        let mut out = Vec::new();
        loop {
            let f = self.read_frame().await;
            let done = f.0 == b'Z';
            out.push(f);
            if done {
                return out;
            }
        }
    }

    async fn exchange(&mut self, bytes: &[u8]) -> Vec<(u8, Vec<u8>)> {
        self.sock.write_all(bytes).await.unwrap();
        self.read_until_rfq().await
    }
}

#[test]
fn reset_on_owner_change_default_is_false() {
    let cfg = ProxyConfig::default();
    assert!(!cfg.pool_mode.reset_on_owner_change);
    let omitted: ProxyConfig = toml::from_str(
        r#"
listen_address = "127.0.0.1:6432"
[pool_mode]
mode = "transaction"
"#,
    )
    .unwrap();
    assert!(!omitted.pool_mode.reset_on_owner_change);
    let explicit_true: ProxyConfig = toml::from_str(
        r#"
listen_address = "127.0.0.1:6432"
[pool_mode]
mode = "transaction"
reset_on_owner_change = true
"#,
    )
    .unwrap();
    assert!(explicit_true.pool_mode.reset_on_owner_change);
}

#[tokio::test]
async fn same_owner_p0_reuse_and_signature_mismatch_no_42p05() {
    let pg = StrictMockPg::start().await;
    let (server, task, listen) = start_proxy_opts(pg.addr, 1, true, false, true).await;

    let mut c1 = RawPgClient::connect(&listen, "alice", "app").await;

    // 1. Initial Parse("P_0", "SELECT 'v1'", [23]) + Bind + Execute + Sync.
    let f = c1
        .exchange(
            &[
                pg_parse("P_0", "SELECT 'v1'", &[23]),
                pg_bind("P_0"),
                pg_execute(),
                pg_sync(),
            ]
            .concat(),
        )
        .await;
    assert_eq!(error_code(&f), None, "initial P_0 failed: {f:?}");
    let row = parse_data_row_text(&f).unwrap();
    assert!(row.contains("sql=SELECT 'v1'") && row.contains("oids=[23]"));
    pg.clear_counters();

    // 2. Row 13 same-owner reuse via Bind("P_0") without Parse: exact signature
    // match must skip DISCARD ALL AND skip redundant Parse!
    let f = c1
        .exchange(&[pg_bind("P_0"), pg_execute(), pg_sync()].concat())
        .await;
    assert_eq!(error_code(&f), None, "same-owner Bind P_0 failed: {f:?}");
    let row = parse_data_row_text(&f).unwrap();
    assert!(row.contains("sql=SELECT 'v1'") && row.contains("oids=[23]"));
    assert_eq!(pg.stats.discard_alls.load(Ordering::Acquire), 0);
    assert_eq!(pg.stats.parses.load(Ordering::Acquire), 0);
    assert_eq!(pg.stats.closes.load(Ordering::Acquire), 0);
    assert_eq!(pg.stats.err_42p05.load(Ordering::Acquire), 0);
    assert_eq!(pg.stats.err_26000.load(Ordering::Acquire), 0);

    // 3. pgbench -M prepared style: same-owner explicit Parse("P_0", "SELECT 'v1'", [23])
    // across transaction-pool reuse. Must prepend pipelined Close(S, "P_0") ahead
    // of Parse so strict PG never returns 42P05, while still skipping DISCARD ALL!
    pg.clear_counters();
    let f = c1
        .exchange(
            &[
                pg_parse("P_0", "SELECT 'v1'", &[23]),
                pg_bind("P_0"),
                pg_execute(),
                pg_sync(),
            ]
            .concat(),
        )
        .await;
    assert_eq!(error_code(&f), None, "explicit re-Parse P_0 failed: {f:?}");
    let tags: Vec<u8> = f.iter().map(|(t, _)| *t).collect();
    assert_eq!(tags, b"12TDCZ", "hidden CloseComplete must be stripped");
    assert_eq!(pg.stats.discard_alls.load(Ordering::Acquire), 0);
    assert_eq!(pg.stats.closes.load(Ordering::Acquire), 1);
    assert_eq!(pg.stats.parses.load(Ordering::Acquire), 1);
    assert_eq!(pg.stats.err_42p05.load(Ordering::Acquire), 0);
    let seen = pg.stats.seen_tags.lock().unwrap().clone();
    assert_eq!(seen, b"CPBES", "expected pipelined Close before Parse");

    // 4. Second same-owner client (`c2`) sends explicit Parse("P_0", "SELECT 'v2'", [23]),
    // then `c1` binds its own registered "P_0" ("SELECT 'v1'", [23]) — signature mismatch
    // on `Bind("P_0")` must emit pipelined Close(S, "P_0") + Parse("P_0", "SELECT 'v1'").
    let mut c2 = RawPgClient::connect(&listen, "alice", "app").await;
    pg.clear_counters();
    let f2 = c2
        .exchange(
            &[
                pg_parse("P_0", "SELECT 'v2'", &[23]),
                pg_bind("P_0"),
                pg_execute(),
                pg_sync(),
            ]
            .concat(),
        )
        .await;
    assert_eq!(error_code(&f2), None, "c2 Parse P_0 failed: {f2:?}");
    assert!(parse_data_row_text(&f2)
        .unwrap()
        .contains("sql=SELECT 'v2'"));
    assert_eq!(pg.stats.discard_alls.load(Ordering::Acquire), 0);
    assert_eq!(pg.stats.err_42p05.load(Ordering::Acquire), 0);

    // Now c1 binds P_0 whose registry holds "SELECT 'v1'" while backend holds "SELECT 'v2'".
    pg.clear_counters();
    let f1 = c1
        .exchange(&[pg_bind("P_0"), pg_execute(), pg_sync()].concat())
        .await;
    assert_eq!(error_code(&f1), None, "c1 sig-mismatch Bind failed: {f1:?}");
    assert!(
        parse_data_row_text(&f1)
            .unwrap()
            .contains("sql=SELECT 'v1'"),
        "c1 must observe its own SQL, not c2's stale P_0"
    );
    assert_eq!(pg.stats.discard_alls.load(Ordering::Acquire), 0);
    assert_eq!(pg.stats.closes.load(Ordering::Acquire), 1);
    assert_eq!(pg.stats.parses.load(Ordering::Acquire), 1);
    assert_eq!(pg.stats.err_42p05.load(Ordering::Acquire), 0);

    // 5. Same SQL text, DIFFERENT parameter OID ([20] vs [23]): must Close + re-Parse.
    pg.clear_counters();
    let f2 = c2
        .exchange(
            &[
                pg_parse("P_0", "SELECT 'v1'", &[20]),
                pg_bind("P_0"),
                pg_execute(),
                pg_sync(),
            ]
            .concat(),
        )
        .await;
    assert_eq!(error_code(&f2), None);
    assert!(parse_data_row_text(&f2).unwrap().contains("oids=[20]"));
    assert_eq!(pg.stats.err_42p05.load(Ordering::Acquire), 0);

    pg.clear_counters();
    let f1 = c1
        .exchange(&[pg_bind("P_0"), pg_execute(), pg_sync()].concat())
        .await;
    assert_eq!(error_code(&f1), None);
    assert!(
        parse_data_row_text(&f1).unwrap().contains("oids=[23]"),
        "param OID mismatch must trigger Close + re-Parse"
    );
    assert_eq!(pg.stats.closes.load(Ordering::Acquire), 1);
    assert_eq!(pg.stats.parses.load(Ordering::Acquire), 1);
    assert_eq!(pg.stats.err_42p05.load(Ordering::Acquire), 0);

    // 6. Simple DEALLOCATE "P_0" (quoted to preserve case, matching PostgreSQL)
    // clears server-side tracking so the next explicit Parse("P_0") needs no
    // Close and produces 0 42P05 errors.
    let d = c1.exchange(&pg_query("DEALLOCATE \"P_0\"")).await;
    assert_eq!(error_code(&d), None);
    pg.clear_counters();
    let f1 = c1
        .exchange(
            &[
                pg_parse("P_0", "SELECT 'after-dealloc'", &[23]),
                pg_bind("P_0"),
                pg_execute(),
                pg_sync(),
            ]
            .concat(),
        )
        .await;
    assert_eq!(error_code(&f1), None);
    assert!(parse_data_row_text(&f1).unwrap().contains("after-dealloc"));
    assert_eq!(pg.stats.closes.load(Ordering::Acquire), 0);
    assert_eq!(pg.stats.err_42p05.load(Ordering::Acquire), 0);

    // 7. Flush-terminated explicit Parse("P_0") also avoids 42P05.
    pg.clear_counters();
    c1.sock
        .write_all(&[pg_parse("P_0", "SELECT 'flushed'", &[23]), pg_flush()].concat())
        .await
        .unwrap();
    let parse_reply = c1.read_frame().await;
    assert_eq!(
        parse_reply.0, b'1',
        "flushed re-Parse P_0 failed: {parse_reply:?}"
    );
    let done_reply = c1
        .exchange(&[pg_bind("P_0"), pg_execute(), pg_sync()].concat())
        .await;
    assert_eq!(
        error_code(&done_reply),
        None,
        "flushed Bind/Exec failed: seen={:?} closes={} parses={} err_26000={} done_reply={done_reply:?}",
        pg.stats.seen_tags.lock().unwrap().iter().map(|&b| b as char).collect::<String>(),
        pg.stats.closes.load(Ordering::Acquire),
        pg.stats.parses.load(Ordering::Acquire),
        pg.stats.err_26000.load(Ordering::Acquire),
    );
    assert!(parse_data_row_text(&done_reply)
        .unwrap()
        .contains("flushed"));
    assert_eq!(pg.stats.err_42p05.load(Ordering::Acquire), 0);

    // 8. Client Close(S, "P_0") before Parse("P_0") does not emit a duplicate Close.
    pg.clear_counters();
    let f1 = c1
        .exchange(
            &[
                pg_close_stmt("P_0"),
                pg_parse("P_0", "SELECT 'replaced'", &[23]),
                pg_bind("P_0"),
                pg_execute(),
                pg_sync(),
            ]
            .concat(),
        )
        .await;
    assert_eq!(error_code(&f1), None);
    assert_eq!(pg.stats.closes.load(Ordering::Acquire), 1);
    assert_eq!(pg.stats.err_42p05.load(Ordering::Acquire), 0);

    // 9. DISCARD ALL via simple query clears tracking cleanly.
    let disc = c1.exchange(&pg_query("DISCARD ALL")).await;
    assert_eq!(error_code(&disc), None);
    pg.clear_counters();
    let f1 = c1
        .exchange(
            &[
                pg_parse("P_0", "SELECT 'post-discard'", &[23]),
                pg_bind("P_0"),
                pg_execute(),
                pg_sync(),
            ]
            .concat(),
        )
        .await;
    assert_eq!(error_code(&f1), None);
    assert_eq!(pg.stats.closes.load(Ordering::Acquire), 0);
    assert_eq!(pg.stats.err_42p05.load(Ordering::Acquire), 0);

    // Passthrough logins dial once per client (c1 + c2 = 2); zero extra dials
    // occur across all 9 same-owner reuse / mismatch / deallocate / flush cases.
    assert_eq!(pg.stats.dials.load(Ordering::Acquire), 2);

    drop(c1);
    drop(c2);
    server.shutdown();
    let _ = tokio::time::timeout(Duration::from_secs(5), task).await;
    let _ = pg.stop.send(());
}

fn digest_of(tag: &[u8]) -> [u8; 32] {
    Sha256::digest(tag).into()
}

#[tokio::test]
async fn dual_identity_100k_statements_zero_leak_across_users_gucs_and_roles() {
    const TOTAL_STMTS: usize = 100_000;

    let owner_a = PoolOwnerKey::from_startup_vars(
        "alice",
        "app",
        Some("role_a".to_string()),
        Some("tenant_alpha".to_string()),
        &HashMap::from([("search_path".to_string(), "alpha".to_string())]),
        None,
    )
    .with_guc_state(digest_of(b"app.owner=alpha"), true);

    let owner_b = PoolOwnerKey::from_startup_vars(
        "bob",
        "app",
        Some("role_b".to_string()),
        Some("tenant_beta".to_string()),
        &HashMap::from([("search_path".to_string(), "beta".to_string())]),
        None,
    )
    .with_guc_state(digest_of(b"app.owner=beta"), true);

    assert_ne!(owner_a, owner_b);

    let sig_a = Bytes::from_static(b"SELECT 'alpha'\0\x00\x01\x00\x00\x00\x17");
    let sig_b = Bytes::from_static(b"SELECT 'beta'\0\x00\x01\x00\x00\x00\x14");

    // 1. 100,000-statement state-machine simulation over ConnectionOwnerState +
    // PooledPreparedState mirroring exact server-side prepared statements, GUCs,
    // and active roles across two distinct users/GUCs/roles.
    let mut owner_state = ConnectionOwnerState::new();
    let mut server_prepared: HashMap<String, Bytes> = HashMap::new();
    let mut server_user: Option<&'static str> = None;
    let mut server_guc: Option<&'static str> = None;
    let mut server_role: Option<&'static str> = None;

    let mut same_owner_turns = 0usize;
    let mut owner_change_turns = 0usize;
    let mut resets = 0usize;
    let mut closes = 0usize;
    let mut parses = 0usize;
    let mut prev_label: Option<&'static str> = None;

    for step in 0..TOTAL_STMTS {
        let is_a = if step % 10 < 4 {
            true
        } else if step % 10 < 8 {
            false
        } else {
            step % 2 == 0
        };
        let (label, owner, guc, role, sig) = if is_a {
            ("alice", &owner_a, "alpha", "role_a", &sig_a)
        } else {
            ("bob", &owner_b, "beta", "role_b", &sig_b)
        };

        let same_owner = owner_state.last_owner().is_some() && !owner_state.owner_changed(owner);
        if owner_state.needs_reset_for(owner) {
            // Owner-change reset: RESET SESSION AUTHORIZATION; RESET ROLE; DISCARD ALL.
            let ps = owner_state.prepared_state();
            assert!(
                ps.is_some_and(|p| p.role_changed),
                "role_changed flag must survive pool park/handoff at step {step}"
            );
            resets += 1;
            server_prepared.clear();
            server_user = None;
            server_guc = None;
            server_role = None;
            owner_state.mark_reset_complete(Some(owner.clone()));
            assert!(owner_state.prepared_state().is_none());
        } else if !same_owner {
            owner_state.mark_owner(owner.clone());
        }

        // Assert zero cross-identity leak before executing.
        if let Some(u) = server_user {
            assert_eq!(u, label, "user leak at step {step}");
        }
        if let Some(g) = server_guc {
            assert_eq!(g, guc, "GUC leak at step {step}");
        }
        if let Some(r) = server_role {
            assert_eq!(r, role, "role leak at step {step}");
        }

        let mut prepared = owner_state
            .take_prepared_state()
            .unwrap_or_else(|| Box::new(PooledPreparedState::default()));

        // Alternate between explicit Parse("P_0") (pgbench -M prepared) and
        // Bind("P_0") reuse (Row 13) every step.
        let explicit_parse = step % 3 == 0;
        if explicit_parse {
            if prepared.statements.contains_key("P_0") {
                closes += 1;
                assert!(server_prepared.remove("P_0").is_some());
            }
            assert!(
                !server_prepared.contains_key("P_0"),
                "42P05 duplicate P_0 at step {step}"
            );
            parses += 1;
            server_prepared.insert("P_0".to_string(), sig.clone());
            prepared.statements.insert("P_0".to_string(), sig.clone());
        } else if prepared.statements.get("P_0") != Some(sig) {
            if prepared.statements.contains_key("P_0") {
                closes += 1;
                server_prepared.remove("P_0");
            }
            assert!(
                !server_prepared.contains_key("P_0"),
                "42P05 duplicate P_0 on re-prepare at step {step}"
            );
            parses += 1;
            server_prepared.insert("P_0".to_string(), sig.clone());
            prepared.statements.insert("P_0".to_string(), sig.clone());
        }

        assert_eq!(
            server_prepared.get("P_0"),
            Some(sig),
            "prepared signature leak at step {step}"
        );

        server_user = Some(label);
        server_guc = Some(guc);
        server_role = Some(role);

        prepared.dirty = true;
        prepared.non_guc_dirty = false;
        prepared.role_changed = owner.has_role_change;
        owner_state.mark_dirty();
        owner_state.set_prepared_state(Some(prepared));

        if let Some(prev) = prev_label {
            if prev == label {
                same_owner_turns += 1;
            } else {
                owner_change_turns += 1;
            }
        }
        prev_label = Some(label);
    }

    assert_eq!(same_owner_turns + owner_change_turns + 1, TOTAL_STMTS);
    assert_eq!(
        resets, owner_change_turns,
        "every owner change resets exactly once; every same-owner turn skips reset"
    );
    assert!(same_owner_turns > 50_000 && owner_change_turns > 30_000);
    assert!(closes > 0 && parses > resets);

    // 2. Live end-to-end TCP verification through ProxyServer with
    // `reset_on_owner_change = true`, `multiplex_session_settings = true`, and
    // `max_connections = 1`: two distinct GUC + role identities sharing ONE
    // backend socket (`alice` with `app.owner=alpha, SET ROLE role_a` vs `alice`
    // with `app.owner=beta, SET ROLE role_b`), proving zero GUC/role/P_0 leaks
    // and zero 42P05 errors, plus a distinct user (`bob`) round-trip.
    let pg = StrictMockPg::start().await;
    let (server, task, listen) = start_proxy_with_multiplex(pg.addr, 1, true, true).await;

    // Establish distinct GUC + role state on `id_a` first so its startup
    // backend socket returns to the pool (`max_connections = 1`) before `id_b` connects.
    let mut id_a = RawPgClient::connect(&listen, "alice", "app").await;
    assert_eq!(
        error_code(&id_a.exchange(&pg_query("SET app.owner = 'alpha'")).await),
        None
    );
    assert_eq!(
        error_code(&id_a.exchange(&pg_query("SET ROLE role_a")).await),
        None
    );
    let mut id_b = RawPgClient::connect(&listen, "alice", "app").await;
    assert_eq!(
        error_code(&id_b.exchange(&pg_query("SET app.owner = 'beta'")).await),
        None
    );
    assert_eq!(
        error_code(&id_b.exchange(&pg_query("SET ROLE role_b")).await),
        None
    );

    pg.clear_counters();
    let dials_before_loop = pg.stats.dials.load(Ordering::Acquire);
    let mut expected_switches = 0usize;
    let mut last_owner = None;
    for step in 0..200usize {
        let is_a = (step / 2) % 2 == 0;
        let cur = if is_a { "a" } else { "b" };
        if last_owner.is_some_and(|p| p != cur) {
            expected_switches += 1;
        }
        last_owner = Some(cur);

        let (client, want_guc, want_role, sql) = if is_a {
            (&mut id_a, "guc=alpha", "role=role_a", "SELECT 'alpha_stmt'")
        } else {
            (&mut id_b, "guc=beta", "role=role_b", "SELECT 'beta_stmt'")
        };
        let frames = if step % 2 == 0 {
            client
                .exchange(
                    &[
                        pg_parse("P_0", sql, &[23]),
                        pg_bind("P_0"),
                        pg_execute(),
                        pg_sync(),
                    ]
                    .concat(),
                )
                .await
        } else {
            client
                .exchange(&[pg_bind("P_0"), pg_execute(), pg_sync()].concat())
                .await
        };
        assert_eq!(error_code(&frames), None, "step {step} failed: {frames:?}");
        let row = parse_data_row_text(&frames).unwrap();
        assert!(row.contains(want_guc), "GUC leak at step {step}: {row}");
        assert!(row.contains(want_role), "role leak at step {step}: {row}");
        assert!(row.contains(sql), "P_0 leak at step {step}: {row}");
    }

    assert_eq!(pg.stats.err_42p05.load(Ordering::Acquire), 0);
    assert_eq!(pg.stats.err_26000.load(Ordering::Acquire), 0);
    assert_eq!(
        pg.stats.dials.load(Ordering::Acquire),
        dials_before_loop,
        "200 interleaved dual-identity statements must reuse the single pooled backend socket"
    );
    assert!(
        pg.stats.discard_alls.load(Ordering::Acquire) >= expected_switches,
        "expected >= {expected_switches} DISCARD ALL on owner switches, got {}",
        pg.stats.discard_alls.load(Ordering::Acquire)
    );
    assert!(
        pg.stats.reset_roles.load(Ordering::Acquire) >= expected_switches
            && pg.stats.reset_sess_auths.load(Ordering::Acquire) >= expected_switches,
        "role-changing owner switches must emit RESET SESSION AUTHORIZATION; RESET ROLE"
    );

    // Distinct user (`bob`) also executes cleanly under the same cap = 1.
    let mut bob = RawPgClient::connect(&listen, "bob", "app").await;
    let bf = bob
        .exchange(
            &[
                pg_parse("P_0", "SELECT 'bob_stmt'", &[23]),
                pg_bind("P_0"),
                pg_execute(),
                pg_sync(),
            ]
            .concat(),
        )
        .await;
    assert_eq!(error_code(&bf), None);
    let brow = parse_data_row_text(&bf).unwrap();
    assert!(brow.contains("user=bob") && brow.contains("role=bob") && brow.contains("bob_stmt"));
    assert_eq!(pg.stats.err_42p05.load(Ordering::Acquire), 0);

    // Also verify default `multiplex_session_settings = false` with
    // `reset_on_owner_change = true`: role/GUC state set by `a` never leaks
    // to a default-state `b` session reusing the EXACT same backend socket
    // (`deferred_backend_checkout = true`, `max_connections = 1`, `dials == 1`).
    {
        let pg_plain = StrictMockPg::start().await;
        let admin_addr = format!("127.0.0.1:{}", free_port());
        let mut cfg = ProxyConfig {
            listen_address: "127.0.0.1:0".into(),
            admin_address: admin_addr.clone(),
            tr_enabled: false,
            ..Default::default()
        };
        cfg.pool.max_connections = 1;
        cfg.pool.test_on_acquire = false;
        cfg.pool_mode.mode = PoolingMode::Transaction;
        cfg.pool_mode.max_pool_size = 1;
        cfg.pool_mode.reset_on_owner_change = true;
        cfg.pool_mode.multiplex_session_settings = false;
        cfg.pool_mode.deferred_backend_checkout = true;
        cfg.pool_mode.skip_clean_reset = false;
        cfg.pool_mode.acquire_timeout_secs = 15;
        cfg.limits.backend_slot_wait_ms = 15_000;
        cfg.health.check_interval_secs = 60;
        cfg.add_node(&pg_plain.addr.to_string(), "primary").unwrap();
        cfg.validate().unwrap();
        let srv_plain = Arc::new(ProxyServer::new(cfg).unwrap());
        let run_plain = Arc::clone(&srv_plain);
        let task_plain = tokio::spawn(async move { run_plain.run().await });
        let listen_plain = wait_listen(&admin_addr).await;

        let mut a = RawPgClient::connect(&listen_plain, "alice", "app").await;
        let mut b = RawPgClient::connect(&listen_plain, "alice", "app").await;
        assert_eq!(
            error_code(&a.exchange(&pg_query("SET app.owner = 'secret_a'")).await),
            None
        );
        assert_eq!(
            error_code(&a.exchange(&pg_query("SET ROLE secret_role")).await),
            None
        );
        let dials_before_b = pg_plain.stats.dials.load(Ordering::Acquire);
        pg_plain.clear_counters();
        let bf = b
            .exchange(
                &[
                    pg_parse("P_0", "SELECT 'plain_b'", &[23]),
                    pg_bind("P_0"),
                    pg_execute(),
                    pg_sync(),
                ]
                .concat(),
            )
            .await;
        assert_eq!(error_code(&bf), None);
        let brow = parse_data_row_text(&bf).unwrap();
        assert!(
            brow.contains("guc=default") && brow.contains("role=alice"),
            "state leaked to default session when multiplex_session_settings=false: {brow}"
        );
        assert_eq!(pg_plain.stats.dials.load(Ordering::Acquire), dials_before_b);
        assert_eq!(pg_plain.stats.err_42p05.load(Ordering::Acquire), 0);
        assert!(pg_plain.stats.discard_alls.load(Ordering::Acquire) >= 1);
        assert!(pg_plain.stats.reset_roles.load(Ordering::Acquire) >= 1);
        assert!(pg_plain.stats.reset_sess_auths.load(Ordering::Acquire) >= 1);
        drop(a);
        drop(b);
        srv_plain.shutdown();
        let _ = tokio::time::timeout(Duration::from_secs(5), task_plain).await;
        let _ = pg_plain.stop.send(());
    }

    drop(id_a);
    drop(id_b);
    drop(bob);
    server.shutdown();
    let _ = tokio::time::timeout(Duration::from_secs(5), task).await;
    let _ = pg.stop.send(());
}

/// Stateful mock backend for same-owner non-GUC and session advisory lock
/// regression tests: tracks `temp_tables`, `listens`, `locks`, `held_cursors`,
/// `app_k`, transaction status (`I`/`T`), and `DISCARD ALL` count on a single
/// pooled backend socket.
struct StateMockPg {
    addr: SocketAddr,
    discard_alls: Arc<AtomicUsize>,
    dials: Arc<AtomicUsize>,
    stop: oneshot::Sender<()>,
}

impl StateMockPg {
    async fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let discard_alls = Arc::new(AtomicUsize::new(0));
        let dials = Arc::new(AtomicUsize::new(0));
        let (stop, mut stop_rx) = oneshot::channel::<()>();

        let d_clone = Arc::clone(&discard_alls);
        let n_clone = Arc::clone(&dials);
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = &mut stop_rx => break,
                    res = listener.accept() => {
                        let Ok((sock, _)) = res else { break; };
                        let _ = sock.set_nodelay(true);
                        let da = Arc::clone(&d_clone);
                        let nl = Arc::clone(&n_clone);
                        tokio::spawn(async move { Self::serve(sock, da, nl).await; });
                    }
                }
            }
        });

        Self {
            addr,
            discard_alls,
            dials,
            stop,
        }
    }

    async fn serve(mut sock: TcpStream, discard_alls: Arc<AtomicUsize>, dials: Arc<AtomicUsize>) {
        let mut startup_user = String::new();
        loop {
            let mut hdr = [0u8; 8];
            if sock.read_exact(&mut hdr).await.is_err() {
                return;
            }
            let len = u32::from_be_bytes(hdr[0..4].try_into().unwrap()) as usize;
            let code = u32::from_be_bytes(hdr[4..8].try_into().unwrap());
            if code == 80877103 {
                let _ = sock.write_all(b"N").await;
                continue;
            }
            let mut body = vec![0u8; len.saturating_sub(8)];
            if sock.read_exact(&mut body).await.is_err() {
                return;
            }
            let mut pos = 0;
            while pos < body.len() && body[pos] != 0 {
                let ke = body[pos..].iter().position(|&b| b == 0).unwrap_or(0);
                let k = String::from_utf8_lossy(&body[pos..pos + ke]).into_owned();
                pos += ke + 1;
                let ve = body[pos..].iter().position(|&b| b == 0).unwrap_or(0);
                let v = String::from_utf8_lossy(&body[pos..pos + ve]).into_owned();
                pos += ve + 1;
                if k == "user" {
                    startup_user = v;
                }
            }
            break;
        }
        if startup_user != "healthprobe" {
            dials.fetch_add(1, Ordering::AcqRel);
        }
        let hello = [
            wire(b'R', &[0, 0, 0, 0]),
            wire(b'K', &[0, 0, 0, 1, 0, 0, 0, 2]),
            wire(b'Z', b"I"),
        ]
        .concat();
        if sock.write_all(&hello).await.is_err() {
            return;
        }

        #[derive(Default)]
        struct S {
            temp_tables: Vec<String>,
            listens: Vec<String>,
            locks: Vec<String>,
            held_cursors: Vec<String>,
            app_k: String,
            tx_status: u8,
            prepared: HashMap<String, String>,
            bound_sql: String,
        }
        impl S {
            fn exec(&mut self, sql: &str, discard_alls: &AtomicUsize) -> Vec<u8> {
                let mut out = Vec::new();
                for raw in sql.split(';') {
                    let s = raw.trim();
                    if s.is_empty() {
                        continue;
                    }
                    let u = s.to_ascii_uppercase();
                    if u == "BEGIN" || u == "BEGIN TRANSACTION" {
                        self.tx_status = b'T';
                        out.extend(wire(b'C', b"BEGIN\0"));
                    } else if u == "COMMIT" || u == "END" {
                        self.tx_status = b'I';
                        out.extend(wire(b'C', b"COMMIT\0"));
                    } else if u == "DISCARD ALL" {
                        discard_alls.fetch_add(1, Ordering::AcqRel);
                        self.temp_tables.clear();
                        self.listens.clear();
                        self.locks.clear();
                        self.held_cursors.clear();
                        self.app_k = "unset".to_string();
                        self.prepared.clear();
                        self.bound_sql.clear();
                        out.extend(wire(b'C', b"DISCARD ALL\0"));
                    } else if u == "RESET SESSION AUTHORIZATION" || u == "RESET ROLE" {
                        out.extend(wire(b'C', b"RESET\0"));
                    } else if u.starts_with("CREATE TEMP TABLE ") {
                        let rest = s["CREATE TEMP TABLE ".len()..].trim();
                        let name = rest.split(['(', ' ']).next().unwrap_or("").to_string();
                        self.temp_tables.push(name);
                        out.extend(wire(b'C', b"CREATE TABLE\0"));
                    } else if u.starts_with("INSERT INTO ") {
                        out.extend(wire(b'C', b"INSERT 0 1\0"));
                    } else if u.starts_with("LISTEN ") {
                        self.listens.push(s["LISTEN ".len()..].trim().to_string());
                        out.extend(wire(b'C', b"LISTEN\0"));
                    } else if u.contains("PG_ADVISORY_LOCK(") {
                        self.locks.push(s.to_string());
                        out.extend(encode_text_row("pg_advisory_lock", ""));
                    } else if u.contains("PG_ADVISORY_UNLOCK_ALL()") {
                        self.locks.clear();
                        out.extend(encode_text_row("pg_advisory_unlock_all", ""));
                    } else if u.starts_with("DECLARE ") && u.contains("WITH HOLD") {
                        let name = s["DECLARE ".len()..]
                            .split_whitespace()
                            .next()
                            .unwrap_or("")
                            .to_string();
                        self.held_cursors.push(name);
                        out.extend(wire(b'C', b"DECLARE CURSOR\0"));
                    } else if u.contains("SET_CONFIG(") {
                        self.app_k = "v".to_string();
                        out.extend(encode_text_row("set_config", "v"));
                    } else if u.contains("FN_OPAQUE_X(") {
                        self.app_k = "v".to_string();
                        out.extend(encode_text_row("fn_opaque_x", "ok"));
                    } else if u.starts_with("SET ") {
                        self.app_k = "v".to_string();
                        out.extend(wire(b'C', b"SET\0"));
                    } else if u.starts_with("SELECT") {
                        let snap = format!(
                            "temps={}|listens={}|locks={}|cursors={}|app_k={}",
                            self.temp_tables.join(","),
                            self.listens.join(","),
                            self.locks.len(),
                            self.held_cursors.join(","),
                            self.app_k,
                        );
                        out.extend(encode_text_row("snap", &snap));
                    } else {
                        out.extend(wire(b'C', b"OK\0"));
                    }
                }
                out
            }
        }
        let mut st = S {
            app_k: String::from("unset"),
            tx_status: b'I',
            ..Default::default()
        };

        let mut reply = Vec::new();
        loop {
            let mut hdr = [0u8; 5];
            if sock.read_exact(&mut hdr).await.is_err() {
                return;
            }
            let len = u32::from_be_bytes(hdr[1..].try_into().unwrap()) as usize;
            let mut body = vec![0u8; len - 4];
            if sock.read_exact(&mut body).await.is_err() {
                return;
            }
            match hdr[0] {
                b'X' => return,
                b'Q' => {
                    let sql = String::from_utf8_lossy(&body[..body.len().saturating_sub(1)]);
                    let out = st.exec(&sql, &discard_alls);
                    let z = wire(b'Z', &[st.tx_status]);
                    if sock.write_all(&[out, z].concat()).await.is_err() {
                        return;
                    }
                }
                b'P' => {
                    let ne = body.iter().position(|&b| b == 0).unwrap_or(0);
                    let name = String::from_utf8_lossy(&body[..ne]).into_owned();
                    let qe = body[ne + 1..].iter().position(|&b| b == 0).unwrap_or(0);
                    let sql = String::from_utf8_lossy(&body[ne + 1..ne + 1 + qe]).into_owned();
                    st.prepared.insert(name, sql);
                    reply.extend(wire(b'1', &[]));
                }
                b'B' => {
                    let pe = body.iter().position(|&b| b == 0).unwrap_or(0);
                    let se = body[pe + 1..].iter().position(|&b| b == 0).unwrap_or(0);
                    let name = String::from_utf8_lossy(&body[pe + 1..pe + 1 + se]).into_owned();
                    st.bound_sql = st.prepared.get(&name).cloned().unwrap_or_default();
                    reply.extend(wire(b'2', &[]));
                }
                b'E' => {
                    let sql = st.bound_sql.clone();
                    reply.extend(st.exec(&sql, &discard_alls));
                }
                b'C' => {
                    if body.first() == Some(&b'S') && body.len() > 1 {
                        let name = String::from_utf8_lossy(&body[1..body.len() - 1]).into_owned();
                        st.prepared.remove(&name);
                    }
                    reply.extend(wire(b'3', &[]));
                }
                b'H' => {
                    if sock.write_all(&reply).await.is_err() {
                        return;
                    }
                    reply.clear();
                }
                b'S' => {
                    reply.extend(wire(b'Z', &[st.tx_status]));
                    if sock.write_all(&reply).await.is_err() {
                        return;
                    }
                    reply.clear();
                }
                _ => {}
            }
        }
    }
}

fn ext_exec(sql: &str) -> Vec<u8> {
    [pg_parse("", sql, &[]), pg_bind(""), pg_execute(), pg_sync()].concat()
}

#[tokio::test]
async fn same_owner_non_guc_and_lock_state_resets_before_next_borrower() {
    let pg = StateMockPg::start().await;
    let admin_addr = format!("127.0.0.1:{}", free_port());
    let mut cfg = ProxyConfig {
        listen_address: "127.0.0.1:0".to_string(),
        admin_address: admin_addr.clone(),
        admin_allow_insecure: true,
        tr_enabled: false,
        ..Default::default()
    };
    cfg.pool.max_connections = 1;
    cfg.pool.test_on_acquire = false;
    cfg.pool_mode.mode = PoolingMode::Transaction;
    cfg.pool_mode.max_pool_size = 1;
    // Opt into deferred owner-change reset (`reset_on_owner_change = true`).
    cfg.pool_mode.reset_on_owner_change = true;
    cfg.pool_mode.multiplex_session_settings = false;
    cfg.pool_mode.deferred_backend_checkout = true;
    cfg.pool_mode.skip_clean_reset = false;
    cfg.pool_mode.acquire_timeout_secs = 15;
    cfg.limits.backend_slot_wait_ms = 15_000;
    cfg.health.check_interval_secs = 60;
    cfg.add_node(&pg.addr.to_string(), "primary").unwrap();
    cfg.validate().unwrap();

    let srv = Arc::new(ProxyServer::new(cfg).unwrap());
    let run = Arc::clone(&srv);
    let task = tokio::spawn(async move { run.run().await });
    let listen = wait_listen(&admin_addr).await;

    let mut c1 = RawPgClient::connect(&listen, "alice", "app").await;
    let mut c2 = RawPgClient::connect(&listen, "alice", "app").await;
    let dials_after_connect = pg.dials.load(Ordering::Acquire);

    let clean_snap = "temps=|listens=|locks=0|cursors=|app_k=unset";

    // Clean same-owner reuse must still skip DISCARD ALL (0 resets).
    assert_eq!(error_code(&c1.exchange(&pg_query("SELECT 1")).await), None);
    let before_clean = pg.discard_alls.load(Ordering::Acquire);
    let f = c2.exchange(&pg_query("SELECT 1")).await;
    assert_eq!(parse_data_row_text(&f).as_deref(), Some(clean_snap));
    assert_eq!(pg.discard_alls.load(Ordering::Acquire), before_clean);

    // Every non-GUC / lock / set_config state class on BOTH simple and extended protocol
    // must trigger a fail-closed DISCARD ALL before Client 2's statement.
    let cases = [
        (
            "temp_table_simple",
            pg_query("CREATE TEMP TABLE tmp_a(id int)"),
        ),
        (
            "temp_table_ext",
            ext_exec("CREATE TEMP TABLE tmp_a(id int)"),
        ),
        ("listen_simple", pg_query("LISTEN ch_a")),
        ("listen_ext", ext_exec("LISTEN ch_a")),
        (
            "advisory_lock_simple",
            pg_query("SELECT pg_advisory_lock(42)"),
        ),
        ("advisory_lock_ext", ext_exec("SELECT pg_advisory_lock(42)")),
        (
            "with_hold_cursor_simple",
            pg_query("DECLARE c_hold CURSOR WITH HOLD FOR SELECT 1"),
        ),
        (
            "with_hold_cursor_ext",
            ext_exec("DECLARE c_hold CURSOR WITH HOLD FOR SELECT 1"),
        ),
        (
            "set_config_simple",
            pg_query("SELECT set_config('app.k', 'v', false)"),
        ),
        (
            "set_config_ext",
            ext_exec("SELECT set_config('app.k', 'v', false)"),
        ),
        ("opaque_udf_simple", pg_query("SELECT fn_opaque_x('v')")),
        (
            "opaque_udf_ext",
            [
                pg_parse("P_OPAQUE", "SELECT fn_opaque_x($1)", &[]),
                pg_bind("P_OPAQUE"),
                pg_execute(),
                pg_sync(),
            ]
            .concat(),
        ),
    ];
    for (label, stmt) in cases {
        let before = pg.discard_alls.load(Ordering::Acquire);
        assert_eq!(error_code(&c1.exchange(&stmt).await), None, "{label} c1");
        let f2 = c2.exchange(&pg_query("SELECT 1")).await;
        assert_eq!(error_code(&f2), None, "{label} c2");
        assert_eq!(
            parse_data_row_text(&f2).as_deref(),
            Some(clean_snap),
            "{label} leaked state to same-owner c2"
        );
        assert!(
            pg.discard_alls.load(Ordering::Acquire) > before,
            "{label} did not trigger DISCARD ALL before same-owner c2"
        );
    }

    // Two-batch Flush flow: Batch 1 parses unnamed `fn_opaque_x($1)` + Flush;
    // Batch 2 runs Bind("") + Execute + Close('S', "") + Sync. The prior
    // unnamed Parse must still be visible to `note_extended_owner_dirty_cold`
    // so `DISCARD ALL` runs before same-owner `c2`.
    let before_flush_opaque = pg.discard_alls.load(Ordering::Acquire);
    let batch1 = [pg_parse("", "SELECT fn_opaque_x($1)", &[]), pg_flush()].concat();
    c1.sock.write_all(&batch1).await.unwrap();
    let f1 = c1.read_frame().await;
    assert_eq!(f1.0, b'1', "expected ParseComplete on Flush batch");
    let batch2 = [pg_bind(""), pg_execute(), pg_close_stmt(""), pg_sync()].concat();
    let r2 = c1.exchange(&batch2).await;
    assert_eq!(error_code(&r2), None, "flush opaque batch2 failed: {r2:?}");
    let f2 = c2.exchange(&pg_query("SELECT 1")).await;
    assert_eq!(error_code(&f2), None, "c2 after flush opaque");
    assert_eq!(
        parse_data_row_text(&f2).as_deref(),
        Some(clean_snap),
        "flush opaque UDF + same-batch Close leaked state to same-owner c2"
    );
    assert!(
        pg.discard_alls.load(Ordering::Acquire) > before_flush_opaque,
        "flush opaque UDF + same-batch Close did not trigger DISCARD ALL before c2"
    );

    // Inside Client 1's own explicit transaction, `tmp_b` MUST survive across
    // statements (no mid-lease DISCARD ALL), and MUST reset before Client 2.
    let before_tx = pg.discard_alls.load(Ordering::Acquire);
    assert_eq!(error_code(&c1.exchange(&pg_query("BEGIN")).await), None);
    assert_eq!(
        error_code(
            &c1.exchange(&pg_query("CREATE TEMP TABLE tmp_b(id int)"))
                .await
        ),
        None
    );
    assert_eq!(
        error_code(&c1.exchange(&ext_exec("INSERT INTO tmp_b VALUES (1)")).await),
        None
    );
    let mid = c1.exchange(&ext_exec("SELECT * FROM tmp_b")).await;
    assert_eq!(
        parse_data_row_text(&mid).as_deref(),
        Some("temps=tmp_b|listens=|locks=0|cursors=|app_k=unset"),
        "temp table dropped mid-transaction"
    );
    assert_eq!(pg.discard_alls.load(Ordering::Acquire), before_tx);
    assert_eq!(error_code(&c1.exchange(&pg_query("COMMIT")).await), None);

    let after_tx = c2.exchange(&pg_query("SELECT 1")).await;
    assert_eq!(parse_data_row_text(&after_tx).as_deref(), Some(clean_snap));
    assert!(pg.discard_alls.load(Ordering::Acquire) > before_tx);
    assert_eq!(pg.dials.load(Ordering::Acquire), dials_after_connect);

    drop(c1);
    drop(c2);
    srv.shutdown();
    let _ = tokio::time::timeout(Duration::from_secs(5), task).await;
    let _ = pg.stop.send(());
}

#[tokio::test]
async fn session_mode_ignores_reset_on_owner_change() {
    let pg = StateMockPg::start().await;
    let admin_addr = format!("127.0.0.1:{}", free_port());
    let mut cfg = ProxyConfig {
        listen_address: "127.0.0.1:0".to_string(),
        admin_address: admin_addr.clone(),
        admin_allow_insecure: true,
        tr_enabled: false,
        ..Default::default()
    };
    cfg.pool.max_connections = 2;
    cfg.pool.test_on_acquire = false;
    cfg.pool_mode.mode = PoolingMode::Session;
    cfg.pool_mode.reset_on_owner_change = true;
    cfg.health.check_interval_secs = 60;
    cfg.add_node(&pg.addr.to_string(), "primary").unwrap();
    cfg.validate().unwrap();

    let srv = Arc::new(ProxyServer::new(cfg).unwrap());
    let run = Arc::clone(&srv);
    let task = tokio::spawn(async move { run.run().await });
    let listen = wait_listen(&admin_addr).await;

    let mut c1 = RawPgClient::connect(&listen, "alice", "app").await;
    assert_eq!(
        error_code(&c1.exchange(&pg_query("SET app.k = 'v'")).await),
        None
    );
    assert_eq!(
        error_code(
            &c1.exchange(&pg_query("CREATE TEMP TABLE tmp_s(id int)"))
                .await
        ),
        None
    );
    let f = c1.exchange(&ext_exec("SELECT 1")).await;
    assert_eq!(
        parse_data_row_text(&f).as_deref(),
        Some("temps=tmp_s|listens=|locks=0|cursors=|app_k=v"),
        "session mode must never reset a client's own SET or temp table"
    );
    assert_eq!(pg.discard_alls.load(Ordering::Acquire), 0);

    drop(c1);
    srv.shutdown();
    let _ = tokio::time::timeout(Duration::from_secs(5), task).await;
    let _ = pg.stop.send(());
}

#[tokio::test]
async fn same_owner_resets_before_unnamed_statement_can_leak() {
    let pg = StrictMockPg::start().await;
    let admin_addr = format!("127.0.0.1:{}", free_port());
    let mut cfg = ProxyConfig {
        listen_address: "127.0.0.1:0".to_string(),
        admin_address: admin_addr.clone(),
        admin_allow_insecure: true,
        tr_enabled: false,
        ..Default::default()
    };
    cfg.pool.max_connections = 1;
    cfg.pool.test_on_acquire = false;
    cfg.pool_mode.mode = PoolingMode::Transaction;
    cfg.pool_mode.max_pool_size = 1;
    // Opt into deferred owner-change reset (`reset_on_owner_change = true`).
    cfg.pool_mode.reset_on_owner_change = true;
    cfg.pool_mode.multiplex_session_settings = false;
    cfg.pool_mode.deferred_backend_checkout = true;
    cfg.pool_mode.skip_clean_reset = false;
    cfg.pool_mode.acquire_timeout_secs = 15;
    cfg.limits.backend_slot_wait_ms = 15_000;
    cfg.health.check_interval_secs = 60;
    cfg.add_node(&pg.addr.to_string(), "primary").unwrap();
    cfg.validate().unwrap();

    let srv = Arc::new(ProxyServer::new(cfg).unwrap());
    let run = Arc::clone(&srv);
    let task = tokio::spawn(async move { run.run().await });
    let listen = wait_listen(&admin_addr).await;

    let mut c1 = RawPgClient::connect(&listen, "alice", "app").await;
    let mut c2 = RawPgClient::connect(&listen, "alice", "app").await;
    let dials_after_connect = pg.stats.dials.load(Ordering::Acquire);

    // Session A prepares, binds, and executes an unnamed statement, then parks.
    let cycle_a = [
        pg_parse("", "DELETE FROM items WHERE id = $1", &[23]),
        pg_bind(""),
        pg_execute(),
        pg_sync(),
    ]
    .concat();
    assert_eq!(error_code(&c1.exchange(&cycle_a).await), None);

    // Wait briefly for release/park onto the shared idle pool (`max_connections = 1`).
    tokio::time::sleep(Duration::from_millis(50)).await;

    // Session B (exact same user/db/GUCs) attempts Bind("") without Parse("").
    // Fail-closed same-owner reset must clear Session A's unnamed statement so
    // PostgreSQL returns SQLSTATE 26000.
    let bind_b = [pg_bind(""), pg_execute(), pg_sync()].concat();
    let reply_b = c2.exchange(&bind_b).await;
    assert_eq!(
        error_code(&reply_b).as_deref(),
        Some("26000"),
        "expected SQLSTATE 26000 so unnamed statement cannot leak across same-owner sessions"
    );
    assert!(
        pg.stats.discard_alls.load(Ordering::Acquire) >= 1,
        "expected DISCARD ALL before same-owner checkout of unnamed statement"
    );
    assert_eq!(pg.stats.dials.load(Ordering::Acquire), dials_after_connect);

    drop(c1);
    drop(c2);
    srv.shutdown();
    let _ = tokio::time::timeout(Duration::from_secs(5), task).await;
    let _ = pg.stop.send(());
}

#[tokio::test]
async fn same_owner_parse_and_reprepare_inside_begin_zero_42p05() {
    let pg = StrictMockPg::start().await;
    let admin_addr = format!("127.0.0.1:{}", free_port());
    let mut cfg = ProxyConfig {
        listen_address: "127.0.0.1:0".to_string(),
        admin_address: admin_addr.clone(),
        admin_allow_insecure: true,
        tr_enabled: false,
        ..Default::default()
    };
    cfg.pool.max_connections = 1;
    cfg.pool.test_on_acquire = false;
    cfg.pool_mode.mode = PoolingMode::Transaction;
    cfg.pool_mode.max_pool_size = 1;
    // Opt into deferred owner-change reset (`reset_on_owner_change = true`).
    cfg.pool_mode.reset_on_owner_change = true;
    cfg.pool_mode.multiplex_session_settings = false;
    cfg.pool_mode.deferred_backend_checkout = true;
    cfg.pool_mode.skip_clean_reset = false;
    cfg.pool_mode.acquire_timeout_secs = 15;
    cfg.limits.backend_slot_wait_ms = 15_000;
    cfg.health.check_interval_secs = 60;
    cfg.add_node(&pg.addr.to_string(), "primary").unwrap();
    cfg.validate().unwrap();

    let srv = Arc::new(ProxyServer::new(cfg).unwrap());
    let run = Arc::clone(&srv);
    let task = tokio::spawn(async move { run.run().await });
    let listen = wait_listen(&admin_addr).await;

    let mut c1 = RawPgClient::connect(&listen, "alice", "app").await;
    let mut c2 = RawPgClient::connect(&listen, "alice", "app").await;
    let mut c3 = RawPgClient::connect(&listen, "alice", "app").await;
    let mut c4 = RawPgClient::connect(&listen, "alice", "app").await;
    let dials_after_connect = pg.stats.dials.load(Ordering::Acquire);

    let parse_bind_exec_p1 = |sql: &str| {
        [
            pg_parse("P_1", sql, &[]),
            pg_bind("P_1"),
            pg_execute(),
            pg_sync(),
        ]
        .concat()
    };
    let bind_exec_p1 = || [pg_bind("P_1"), pg_execute(), pg_sync()].concat();

    // Pre-register P_1 on c3 ("SELECT 1") and c4 ("SELECT 2") before c1/c2 run.
    assert_eq!(
        error_code(&c3.exchange(&parse_bind_exec_p1("SELECT 1")).await),
        None
    );
    assert_eq!(
        error_code(&c4.exchange(&parse_bind_exec_p1("SELECT 2")).await),
        None
    );
    tokio::time::sleep(Duration::from_millis(50)).await;
    pg.clear_counters();

    // c1 parses and runs P_1 = "SELECT 1" inside BEGIN ... COMMIT.
    assert_eq!(error_code(&c1.exchange(&pg_query("BEGIN;")).await), None);
    let r1 = c1.exchange(&parse_bind_exec_p1("SELECT 1")).await;
    assert_eq!(error_code(&r1), None, "c1 parse inside BEGIN failed");
    assert!(parse_data_row_text(&r1)
        .as_deref()
        .is_some_and(|s| s.contains("sql=SELECT 1")));
    assert_eq!(error_code(&c1.exchange(&pg_query("COMMIT;")).await), None);
    tokio::time::sleep(Duration::from_millis(50)).await;

    // c2 (same owner, never parsed P_1) parses P_1 = "SELECT 1" inside BEGIN on
    // the reused socket. Must prepend Close(S, "P_1") so strict PG returns no 42P05
    // and no DISCARD ALL runs.
    let closes_before_c2 = pg.stats.closes.load(Ordering::Acquire);
    assert_eq!(error_code(&c2.exchange(&pg_query("BEGIN;")).await), None);
    let r2 = c2.exchange(&parse_bind_exec_p1("SELECT 1")).await;
    assert_eq!(error_code(&r2), None, "c2 parse inside BEGIN failed");
    assert!(parse_data_row_text(&r2)
        .as_deref()
        .is_some_and(|s| s.contains("sql=SELECT 1")));
    assert_eq!(error_code(&c2.exchange(&pg_query("COMMIT;")).await), None);
    assert_eq!(pg.stats.err_42p05.load(Ordering::Acquire), 0);
    assert_eq!(pg.stats.discard_alls.load(Ordering::Acquire), 0);
    assert!(
        pg.stats.closes.load(Ordering::Acquire) > closes_before_c2,
        "expected Close(S, P_1) before c2 Parse inside BEGIN"
    );
    tokio::time::sleep(Duration::from_millis(50)).await;

    // Part A: c3 re-executes P_1 = "SELECT 1" via reprepare inside BEGIN.
    // Because c2's Parse inside BEGIN recorded prepared_sigs["P_1"], exact match
    // skips redundant Close/Parse.
    let parses_before_c3 = pg.stats.parses.load(Ordering::Acquire);
    let closes_before_c3 = pg.stats.closes.load(Ordering::Acquire);
    assert_eq!(error_code(&c3.exchange(&pg_query("BEGIN;")).await), None);
    let r3 = c3.exchange(&bind_exec_p1()).await;
    assert_eq!(error_code(&r3), None, "c3 reprepare inside BEGIN failed");
    assert!(parse_data_row_text(&r3)
        .as_deref()
        .is_some_and(|s| s.contains("sql=SELECT 1")));
    assert_eq!(error_code(&c3.exchange(&pg_query("COMMIT;")).await), None);
    assert_eq!(
        pg.stats.parses.load(Ordering::Acquire),
        parses_before_c3,
        "exact signature match from c2 BEGIN parse should skip redundant Parse"
    );
    assert_eq!(
        pg.stats.closes.load(Ordering::Acquire),
        closes_before_c3,
        "exact signature match from c2 BEGIN parse should skip Close"
    );
    assert_eq!(pg.stats.err_42p05.load(Ordering::Acquire), 0);
    assert_eq!(pg.stats.discard_alls.load(Ordering::Acquire), 0);
    tokio::time::sleep(Duration::from_millis(50)).await;

    // Part B: c4 re-executes P_1 = "SELECT 2" via reprepare inside BEGIN while
    // the parked socket holds P_1 = "SELECT 1". Must detect signature mismatch,
    // prepend Close(S, P_1) + Parse("SELECT 2"), return SELECT 2, zero 42P05/resets.
    let parses_before_c4 = pg.stats.parses.load(Ordering::Acquire);
    let closes_before_c4 = pg.stats.closes.load(Ordering::Acquire);
    assert_eq!(error_code(&c4.exchange(&pg_query("BEGIN;")).await), None);
    let r4 = c4.exchange(&bind_exec_p1()).await;
    assert_eq!(error_code(&r4), None, "c4 reprepare inside BEGIN failed");
    assert!(
        parse_data_row_text(&r4)
            .as_deref()
            .is_some_and(|s| s.contains("sql=SELECT 2")),
        "expected SELECT 2 from c4 reprepare, got {r4:?}"
    );
    assert_eq!(error_code(&c4.exchange(&pg_query("COMMIT;")).await), None);
    assert!(pg.stats.closes.load(Ordering::Acquire) > closes_before_c4);
    assert!(pg.stats.parses.load(Ordering::Acquire) > parses_before_c4);
    assert_eq!(pg.stats.err_42p05.load(Ordering::Acquire), 0);
    assert_eq!(pg.stats.discard_alls.load(Ordering::Acquire), 0);
    assert_eq!(pg.stats.dials.load(Ordering::Acquire), dials_after_connect);

    drop(c1);
    drop(c2);
    drop(c3);
    drop(c4);
    srv.shutdown();
    let _ = tokio::time::timeout(Duration::from_secs(5), task).await;
    let _ = pg.stop.send(());
}

#[tokio::test]
async fn skip_clean_reset_and_multiplex_reset_on_opaque_udfs_keep_plain_sql_fast() {
    for (skip_clean_reset, multiplex_session_settings, label) in [
        (true, false, "skip_clean_reset"),
        (false, true, "multiplex_session_settings"),
    ] {
        let pg = StrictMockPg::start().await;
        let admin_addr = format!("127.0.0.1:{}", free_port());
        let mut cfg = ProxyConfig {
            listen_address: "127.0.0.1:0".to_string(),
            admin_address: admin_addr.clone(),
            admin_allow_insecure: true,
            tr_enabled: false,
            ..Default::default()
        };
        cfg.pool.max_connections = 1;
        cfg.pool.test_on_acquire = false;
        cfg.pool_mode.mode = PoolingMode::Transaction;
        cfg.pool_mode.max_pool_size = 1;
        cfg.pool_mode.reset_on_owner_change = false;
        cfg.pool_mode.skip_clean_reset = skip_clean_reset;
        cfg.pool_mode.multiplex_session_settings = multiplex_session_settings;
        cfg.pool_mode.acquire_timeout_secs = 15;
        cfg.limits.backend_slot_wait_ms = 15_000;
        cfg.health.check_interval_secs = 60;
        cfg.add_node(&pg.addr.to_string(), "primary").unwrap();
        cfg.validate().unwrap();

        let srv = Arc::new(ProxyServer::new(cfg).unwrap());
        let run = Arc::clone(&srv);
        let task = tokio::spawn(async move { run.run().await });
        let listen = wait_listen(&admin_addr).await;

        let mut c1 = RawPgClient::connect(&listen, "alice", "app").await;
        let _ = c1.exchange(&pg_query("SELECT 1")).await;
        pg.clear_counters();

        // 1. Plain pgbench-shaped SELECT / INSERT / UPDATE under skip_clean_reset skips DISCARD ALL.
        if skip_clean_reset {
            for sql in [
                "SELECT abalance FROM pgbench_accounts WHERE aid = 1",
                "UPDATE pgbench_accounts SET abalance = abalance + 1 WHERE aid = 1",
                "INSERT INTO pgbench_history (tid, bid, aid, delta, mtime) VALUES (1, 1, 1, 1, CURRENT_TIMESTAMP)",
            ] {
                let r = c1.exchange(&pg_query(sql)).await;
                assert_eq!(error_code(&r), None, "{label} plain sql failed: {sql}");
            }
            assert_eq!(
                pg.stats.discard_alls.load(Ordering::Acquire),
                0,
                "{label} must skip DISCARD ALL for plain pgbench DML"
            );
        }

        // 2. Simple opaque UDF forces DISCARD ALL (and role reset).
        let r = c1.exchange(&pg_query("SELECT fn_opaque_x('a')")).await;
        assert_eq!(error_code(&r), None, "{label} simple opaque UDF failed");
        let mut saw_discard = false;
        for _ in 0..50 {
            if pg.stats.discard_alls.load(Ordering::Acquire) >= 1 {
                saw_discard = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(
            saw_discard,
            "{label} must run DISCARD ALL after simple opaque UDF"
        );
        // Role reset only runs when the connection is deferred-reset on reuse or
        // reset_query is not DISCARD ALL (DISCARD ALL already resets role on PG).
        pg.clear_counters();

        // 3. Extended unnamed opaque UDF with same-batch Close forces DISCARD ALL.
        let batch1 = [pg_parse("", "SELECT fn_opaque_x($1)", &[]), pg_flush()].concat();
        c1.sock.write_all(&batch1).await.unwrap();
        let f1 = c1.read_frame().await;
        assert_eq!(f1.0, b'1', "{label} expected ParseComplete on Flush batch");
        let r2 = c1
            .exchange(&[pg_bind(""), pg_execute(), pg_close_stmt(""), pg_sync()].concat())
            .await;
        assert_eq!(error_code(&r2), None, "{label} extended batch2 failed");
        let mut saw_ext_discard = false;
        for _ in 0..50 {
            if pg.stats.discard_alls.load(Ordering::Acquire) >= 1 {
                saw_ext_discard = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(
            saw_ext_discard,
            "{label} must run DISCARD ALL after extended opaque UDF"
        );

        drop(c1);
        srv.shutdown();
        let _ = tokio::time::timeout(Duration::from_secs(5), task).await;
        let _ = pg.stop.send(());
    }
}
