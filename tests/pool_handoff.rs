//! Integration & deterministic mock verification tests for HeliosProxy v3.6.0
//! Wave 2 Pool lane:
//! - Row 15: Direct connection handoff to waiting sessions instead of closing
//!   and re-dialing (zero new dials after warm-up for limit=4 with 5/8/16
//!   clients; >= 2x throughput vs close-and-reopen baseline at 64 clients on 16
//!   connections with cross-identity fairness and strict identity isolation).
//! - Row 14 (pool side): Owner-change connection reset tracking on pooled
//!   entries with zero cross-owner false negatives.
//! - Row 18 (pool side): 1,000 idle deferred sessions staying within
//!   `max_pool_size` backend connections, with fast first-statement checkout
//!   and clean release on idle.

#![forbid(unsafe_code)]
#![cfg(feature = "pool-modes")]

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use bytes::{BufMut, BytesMut};
use heliosdb_proxy::config::{PoolingMode, ProxyConfig};
use heliosdb_proxy::node_slots::NodeSlots;
use heliosdb_proxy::pool::{
    pool_key, BackendIdlePool, ConnectionOwnerState, LeaseOptions, PoolOwnerKey, PooledBackendConn,
};
use heliosdb_proxy::protocol::{
    CommandComplete, Message, MessageType, ProtocolCodec, QueryMessage, StartupMessage,
    TransactionStatus,
};
use heliosdb_proxy::server::ProxyServer;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{oneshot, Barrier};
use tokio_postgres::NoTls;
use uuid::Uuid;

fn plain_local_addr(stream: &heliosdb_proxy::backend::Stream) -> std::net::SocketAddr {
    match stream {
        heliosdb_proxy::backend::Stream::Plain(s) => s.local_addr().unwrap(),
        heliosdb_proxy::backend::Stream::Tls(_) => panic!("expected plain stream in test"),
    }
}

fn build_param_status(name: &str, val: &str) -> Vec<u8> {
    let mut p = BytesMut::new();
    p.extend_from_slice(name.as_bytes());
    p.put_u8(0);
    p.extend_from_slice(val.as_bytes());
    p.put_u8(0);
    Message::new(MessageType::ParameterStatus, p)
        .encode()
        .to_vec()
}

fn build_auth_ok_and_rfq(pid: u32) -> Vec<u8> {
    let mut out = BytesMut::new();
    let mut auth_payload = BytesMut::new();
    auth_payload.put_u32(0); // AuthenticationOk
    out.extend_from_slice(&Message::new(MessageType::AuthRequest, auth_payload).encode());
    out.extend_from_slice(&build_param_status("server_version", "18.4"));
    out.extend_from_slice(&build_param_status("client_encoding", "UTF8"));
    let mut key_payload = BytesMut::new();
    key_payload.put_u32(pid);
    key_payload.put_u32(pid.wrapping_mul(2654435761));
    out.extend_from_slice(&Message::new(MessageType::BackendKeyData, key_payload).encode());
    let mut rfq = BytesMut::new();
    rfq.put_u8(TransactionStatus::Idle.to_byte());
    out.extend_from_slice(&Message::new(MessageType::ReadyForQuery, rfq).encode());
    out.to_vec()
}

fn build_text_select_reply(col: &str, val: &str) -> Vec<u8> {
    let mut out = BytesMut::new();
    let mut td = BytesMut::new();
    td.put_u16(1);
    td.extend_from_slice(col.as_bytes());
    td.put_u8(0);
    td.put_u32(0);
    td.put_u16(0);
    td.put_u32(25); // TEXTOID
    td.put_i16(-1);
    td.put_i32(-1);
    td.put_u16(0); // text format
    out.extend_from_slice(&Message::new(MessageType::RowDescription, td).encode());

    let mut dr = BytesMut::new();
    dr.put_u16(1);
    dr.put_i32(val.len() as i32);
    dr.extend_from_slice(val.as_bytes());
    out.extend_from_slice(&Message::new(MessageType::DataRow, dr).encode());
    out.extend_from_slice(
        &CommandComplete {
            tag: "SELECT 1".into(),
        }
        .encode()
        .encode(),
    );
    out.to_vec()
}

fn build_command_complete(tag: &str) -> Vec<u8> {
    CommandComplete {
        tag: tag.to_string(),
    }
    .encode()
    .encode()
    .to_vec()
}

fn build_rfq(status: TransactionStatus) -> Vec<u8> {
    let mut rfq = BytesMut::new();
    rfq.put_u8(status.to_byte());
    Message::new(MessageType::ReadyForQuery, rfq)
        .encode()
        .to_vec()
}

struct MockPgStats {
    total_dials: AtomicUsize,
    active_conns: AtomicUsize,
    peak_conns: AtomicUsize,
    queries_served: AtomicUsize,
    resets_seen: AtomicUsize,
}

impl MockPgStats {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            total_dials: AtomicUsize::new(0),
            active_conns: AtomicUsize::new(0),
            peak_conns: AtomicUsize::new(0),
            queries_served: AtomicUsize::new(0),
            resets_seen: AtomicUsize::new(0),
        })
    }
}

struct PeerEntry {
    probe: std::net::TcpStream,
    alive: Arc<AtomicBool>,
}

struct ActiveConnGuard {
    stats: Arc<MockPgStats>,
    alive: Arc<AtomicBool>,
}

impl ActiveConnGuard {
    fn enter(
        stats: Arc<MockPgStats>,
        peers: &Mutex<Vec<PeerEntry>>,
        probe: std::net::TcpStream,
    ) -> Self {
        let mut list = peers.lock().unwrap();
        list.retain(|p| {
            if !p.alive.load(Ordering::Acquire) {
                return false;
            }
            if peer_already_closed(&p.probe) {
                if p.alive.swap(false, Ordering::AcqRel) {
                    stats.active_conns.fetch_sub(1, Ordering::AcqRel);
                }
                return false;
            }
            true
        });
        let alive = Arc::new(AtomicBool::new(true));
        let cur = stats.active_conns.fetch_add(1, Ordering::AcqRel) + 1;
        stats.peak_conns.fetch_max(cur, Ordering::Relaxed);
        list.push(PeerEntry {
            probe,
            alive: Arc::clone(&alive),
        });
        Self { stats, alive }
    }
}

impl Drop for ActiveConnGuard {
    fn drop(&mut self) {
        if self.alive.swap(false, Ordering::AcqRel) {
            self.stats.active_conns.fetch_sub(1, Ordering::AcqRel);
        }
    }
}

fn peer_already_closed(probe: &std::net::TcpStream) -> bool {
    let mut b = [0u8; 5];
    match probe.peek(&mut b) {
        Ok(0) => true,
        Ok(n) if n >= 5 && b == [b'X', 0, 0, 0, 4] => true,
        Ok(_) => false,
        Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock => false,
        Err(_) => true,
    }
}

/// Deterministic mock PostgreSQL server:
/// - Tracks total client startup dials (`total_dials`), live active connections
///   (`active_conns`), and peak concurrency (`peak_conns`).
/// - Applies optional deterministic `startup_delay` (simulating TCP/TLS/SCRAM
///   backend login cost) and `query_delay` (ensuring concurrent requests truly
///   overlap on the bounded connection pool).
/// - Replies to `SELECT ...` with the backend connection's authenticated
///   `"{user}@{database}"` identity so tests can prove strict identity
///   isolation on every single query.
async fn start_mock_pg(
    startup_delay: Duration,
    query_delay: Duration,
) -> (u16, Arc<MockPgStats>, oneshot::Sender<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let stats = MockPgStats::new();
    let stats_bg = Arc::clone(&stats);
    let peers: Arc<Mutex<Vec<PeerEntry>>> = Arc::new(Mutex::new(Vec::new()));
    let peers_bg = Arc::clone(&peers);
    let next_pid = Arc::new(AtomicUsize::new(100));
    let (stop_tx, mut stop_rx) = oneshot::channel::<()>();

    tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = &mut stop_rx => break,
                accepted = listener.accept() => {
                    let Ok((tokio_stream, _)) = accepted else { break; };
                    let Ok(std_stream) = tokio_stream.into_std() else { continue; };
                    if std_stream.set_nonblocking(true).is_err() { continue; }
                    let Ok(probe) = std_stream.try_clone() else { continue; };
                    let Ok(mut stream) = TcpStream::from_std(std_stream) else { continue; };
                    let _ = stream.set_nodelay(true);
                    let stats = Arc::clone(&stats_bg);
                    let peers = Arc::clone(&peers_bg);
                    let pid = next_pid.fetch_add(1, Ordering::Relaxed) as u32;
                    tokio::spawn(async move {
                        let codec = ProtocolCodec::new();
                        let mut buf = BytesMut::with_capacity(4096);
                        let mut tmp = [0u8; 4096];

                        let (conn_identity, is_client_conn) = loop {
                            match codec.decode_startup(&mut buf) {
                                Ok(Some(StartupMessage::SSLRequest)) => {
                                    if stream.write_all(b"N").await.is_err() {
                                        return;
                                    }
                                }
                                Ok(Some(StartupMessage::Startup { params, .. })) => {
                                    let user = params
                                        .get("user")
                                        .cloned()
                                        .unwrap_or_default();
                                    let db = params
                                        .get("database")
                                        .cloned()
                                        .unwrap_or_else(|| user.clone());
                                    let is_client = user != "healthprobe";
                                    if is_client {
                                        if !startup_delay.is_zero() {
                                            tokio::time::sleep(startup_delay).await;
                                        }
                                        stats.total_dials.fetch_add(1, Ordering::AcqRel);
                                    }
                                    let ident = format!("{user}@{db}");
                                    if stream.write_all(&build_auth_ok_and_rfq(pid)).await.is_err() {
                                        return;
                                    }
                                    break (ident, is_client);
                                }
                                Ok(Some(StartupMessage::CancelRequest { .. })) => return,
                                Ok(None) => {
                                    let Ok(n) = stream.read(&mut tmp).await else { return; };
                                    if n == 0 {
                                        return;
                                    }
                                    buf.extend_from_slice(&tmp[..n]);
                                }
                                Err(_) => return,
                            }
                        };

                        let _active_guard = if is_client_conn {
                            Some(ActiveConnGuard::enter(Arc::clone(&stats), &peers, probe))
                        } else {
                            drop(probe);
                            None
                        };
                        let mut status = TransactionStatus::Idle;
                        let mut owner_tag = "clean".to_string();

                        loop {
                            let msg = loop {
                                match codec.decode_message(&mut buf) {
                                    Ok(Some(m)) => break m,
                                    Ok(None) => {
                                        let Ok(n) = stream.read(&mut tmp).await else { return; };
                                        if n == 0 {
                                            return;
                                        }
                                        buf.extend_from_slice(&tmp[..n]);
                                    }
                                    Err(_) => return,
                                }
                            };

                            match msg.msg_type {
                                MessageType::Terminate => return,
                                MessageType::Query => {
                                    let sql = QueryMessage::parse(msg.payload)
                                        .map(|q| q.query)
                                        .unwrap_or_default();
                                    let upper = sql.trim().to_ascii_uppercase();
                                    let mut reply = Vec::new();
                                    if upper == "BEGIN" {
                                        status = TransactionStatus::InTransaction;
                                        reply.extend_from_slice(&build_command_complete("BEGIN"));
                                    } else if upper == "COMMIT" {
                                        status = TransactionStatus::Idle;
                                        reply.extend_from_slice(&build_command_complete("COMMIT"));
                                    } else if upper == "ROLLBACK" {
                                        status = TransactionStatus::Idle;
                                        reply.extend_from_slice(&build_command_complete("ROLLBACK"));
                                    } else if upper.starts_with("DISCARD")
                                        || upper.starts_with("RESET")
                                        || upper.starts_with("DEALLOCATE")
                                    {
                                        owner_tag.clear();
                                        owner_tag.push_str("clean");
                                        if is_client_conn {
                                            stats.resets_seen.fetch_add(1, Ordering::Relaxed);
                                        }
                                        reply.extend_from_slice(&build_command_complete("DISCARD ALL"));
                                    } else if upper.starts_with("SET APP.OWNER") {
                                        if let Some((_, rhs)) = sql.split_once('=') {
                                            owner_tag = rhs
                                                .trim()
                                                .trim_end_matches(';')
                                                .trim()
                                                .trim_matches('\'')
                                                .to_string();
                                        }
                                        reply.extend_from_slice(&build_command_complete("SET"));
                                    } else if upper.contains("CURRENT_SETTING('APP.OWNER')") {
                                        if is_client_conn {
                                            stats.queries_served.fetch_add(1, Ordering::Relaxed);
                                        }
                                        reply.extend_from_slice(&build_text_select_reply(
                                            "owner_tag",
                                            &owner_tag,
                                        ));
                                    } else {
                                        if is_client_conn && !query_delay.is_zero() {
                                            tokio::time::sleep(query_delay).await;
                                        }
                                        if is_client_conn {
                                            stats.queries_served.fetch_add(1, Ordering::Relaxed);
                                        }
                                        reply.extend_from_slice(&build_text_select_reply(
                                            "ident",
                                            &conn_identity,
                                        ));
                                    }
                                    reply.extend_from_slice(&build_rfq(status));
                                    if stream.write_all(&reply).await.is_err() {
                                        return;
                                    }
                                }
                                _ => {}
                            }
                        }
                    });
                }
            }
        }
    });

    (port, stats, stop_tx)
}

fn free_loopback_port() -> u16 {
    static NEXT_OFFSET: AtomicUsize = AtomicUsize::new(0);
    // Stay strictly below Linux's default ephemeral range (32768..60999) so
    // SO_REUSEPORT admin listeners can never collide with concurrent
    // `127.0.0.1:0` listeners or outbound client sockets in the same netns.
    const BASE: usize = 18_000;
    const SPAN: usize = 13_000; // 18_000..30_999
    let seed = ((std::process::id() as usize).wrapping_mul(131)) % SPAN;
    for _ in 0..SPAN {
        let off = NEXT_OFFSET.fetch_add(1, Ordering::Relaxed);
        let port = (BASE + ((seed + off) % SPAN)) as u16;
        if std::net::TcpListener::bind(("127.0.0.1", port)).is_ok() {
            return port;
        }
    }
    panic!("no free loopback port in {BASE}..{}", BASE + SPAN);
}

async fn wait_proxy_listen_addr(admin_addr: &str) -> String {
    let url = format!("http://{admin_addr}/api/runtime");
    let client = reqwest::Client::new();
    let deadline = Instant::now() + Duration::from_secs(10);
    while Instant::now() < deadline {
        if let Ok(resp) = client.get(&url).send().await {
            if resp.status().is_success() {
                if let Ok(v) = resp.json::<serde_json::Value>().await {
                    if let Some(addr) = v["listen_address"].as_str().filter(|s| !s.is_empty()) {
                        return addr.to_string();
                    }
                }
            }
        }
        tokio::time::sleep(Duration::from_millis(15)).await;
    }
    panic!("proxy admin {admin_addr} never reported a listen_address");
}

async fn start_proxy(
    pg_port: u16,
    max_connections: usize,
    max_pool_size: u32,
    skip_clean_reset: bool,
) -> (
    Arc<ProxyServer>,
    tokio::task::JoinHandle<heliosdb_proxy::Result<()>>,
    String,
    String,
) {
    let admin_port = free_loopback_port();
    let admin_addr = format!("127.0.0.1:{admin_port}");
    let mut cfg = ProxyConfig {
        listen_address: "127.0.0.1:0".into(),
        admin_address: admin_addr.clone(),
        tr_enabled: false,
        ..Default::default()
    };
    cfg.pool.max_connections = max_connections;
    cfg.pool_mode.mode = PoolingMode::Transaction;
    cfg.pool_mode.max_pool_size = max_pool_size;
    cfg.pool_mode.skip_clean_reset = skip_clean_reset;
    cfg.pool_mode.acquire_timeout_secs = 15;
    cfg.limits.backend_slot_wait_ms = 15_000;
    cfg.limits.max_concurrent_reconnects_per_node = 0;
    cfg.health.check_interval_secs = 60;
    cfg.add_node(&format!("127.0.0.1:{pg_port}"), "primary")
        .unwrap();
    cfg.validate().unwrap();

    let server = Arc::new(ProxyServer::new(cfg).unwrap());
    let run_server = Arc::clone(&server);
    let task = tokio::spawn(async move { run_server.run().await });
    let listen_addr = wait_proxy_listen_addr(&admin_addr).await;
    (server, task, listen_addr, admin_addr)
}

async fn connect_client(listen_addr: &str, user: &str, db: &str) -> tokio_postgres::Client {
    let (host, port) = listen_addr.rsplit_once(':').unwrap();
    let dsn = format!("host={host} port={port} user={user} dbname={db}");
    let (client, conn) = tokio_postgres::connect(&dsn, NoTls).await.unwrap();
    tokio::spawn(async move {
        let _ = conn.await;
    });
    client
}

async fn fetch_ident(client: &tokio_postgres::Client) -> String {
    let msgs = client.simple_query("SELECT 1").await.unwrap();
    for m in msgs {
        if let tokio_postgres::SimpleQueryMessage::Row(row) = m {
            return row.get(0).unwrap_or_default().to_string();
        }
    }
    panic!("expected a data row from mock PG");
}

/// Row 15 gate #1:
/// With `max_connections = 4`, across 5, 8, and 16 concurrent clients:
/// **0 new backend connections opened after warm-up**, and concurrent backend
/// connections never exceed the limit of 4.
#[tokio::test]
async fn limit_4_with_5_8_and_16_clients_opens_zero_new_backend_conns_after_warmup() {
    for &skip_clean_reset in &[false, true] {
        for &num_clients in &[5usize, 8, 16] {
            let (pg_port, stats, stop_pg) =
                start_mock_pg(Duration::ZERO, Duration::from_millis(1)).await;
            let (server, task, listen_addr, admin_addr) =
                start_proxy(pg_port, 4, 4, skip_clean_reset).await;

            // Connect all clients and run one warmup query each so every client
            // is logged in and its startup socket has returned to the pool.
            let mut clients = Vec::with_capacity(num_clients);
            for _ in 0..num_clients {
                let c = Arc::new(connect_client(&listen_addr, "alice", "appdb").await);
                assert_eq!(fetch_ident(&c).await, "alice@appdb");
                clients.push(c);
            }

            // Warm all 4 pooled backend slots concurrently so all 4 sockets are
            // open and parked in the pool before the measurement window starts.
            {
                let warm_barrier = Arc::new(Barrier::new(4));
                let mut warm_handles = Vec::with_capacity(4);
                for c in clients.iter().take(4) {
                    let c = Arc::clone(c);
                    let b = Arc::clone(&warm_barrier);
                    warm_handles.push(tokio::spawn(async move {
                        c.simple_query("BEGIN").await.unwrap();
                        b.wait().await;
                        assert_eq!(fetch_ident(&c).await, "alice@appdb");
                        c.simple_query("COMMIT").await.unwrap();
                    }));
                }
                for h in warm_handles {
                    h.await.unwrap();
                }
            }

            // Wait until all 4 warm connections have been parked idle.
            let deadline = Instant::now() + Duration::from_secs(5);
            while Instant::now() < deadline {
                let v: serde_json::Value = reqwest::get(format!("http://{admin_addr}/metrics"))
                    .await
                    .unwrap()
                    .json()
                    .await
                    .unwrap();
                if v["backend_pool"]["idle"].as_u64() == Some(4) {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }

            let dials_after_warmup = stats.total_dials.load(Ordering::Acquire);
            assert!(
                stats.peak_conns.load(Ordering::Acquire) <= 4,
                "peak backend conns exceeded limit 4 during warmup"
            );

            // Run all `num_clients` concurrently over the 4 backend connections.
            let queries_per_client = 20usize;
            let start_barrier = Arc::new(Barrier::new(num_clients));
            let mut handles = Vec::with_capacity(num_clients);
            for client in clients {
                let barrier = Arc::clone(&start_barrier);
                handles.push(tokio::spawn(async move {
                    barrier.wait().await;
                    for _ in 0..queries_per_client {
                        assert_eq!(fetch_ident(&client).await, "alice@appdb");
                    }
                    client
                }));
            }

            let mut done_clients = Vec::with_capacity(num_clients);
            for h in handles {
                done_clients.push(h.await.unwrap());
            }

            let dials_after_load = stats.total_dials.load(Ordering::Acquire);
            assert_eq!(
                dials_after_load,
                dials_after_warmup,
                "expected 0 new backend connections after warm-up (clients={num_clients}, skip_clean_reset={skip_clean_reset}, before={dials_after_warmup}, after={dials_after_load})"
            );
            assert!(
                stats.peak_conns.load(Ordering::Acquire) <= 4,
                "peak backend conns exceeded cap 4 (clients={num_clients}, peak={})",
                stats.peak_conns.load(Ordering::Acquire)
            );

            let metrics: serde_json::Value = reqwest::get(format!("http://{admin_addr}/metrics"))
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
            assert!(
                metrics["backend_pool"]["handed_over"].as_u64().unwrap_or(0) > 0,
                "expected direct handoffs under contention (clients={num_clients}): {metrics}"
            );

            drop(done_clients);
            server.shutdown();
            tokio::time::timeout(Duration::from_secs(5), task)
                .await
                .expect("proxy shutdown timeout")
                .unwrap()
                .unwrap();
            let _ = stop_pg.send(());
        }
    }
}

/// Close-and-reopen baseline helper modeling pre-Row-15 behavior through the
/// exact same `ProxyServer` and mock PG backend (`max_connections = 16`,
/// `PoolingMode::Session`): when 64 concurrent clients share 16 backend slots,
/// each released connection closes so the next waiting client acquires the
/// freed slot and dials + authenticates a fresh backend connection.
async fn run_close_and_reopen_baseline(
    pg_port: u16,
    slot_limit: usize,
    identities: &[(&str, &str)],
    clients_per_identity: usize,
    queries_per_client: usize,
) -> Duration {
    let admin_port = free_loopback_port();
    let admin_addr = format!("127.0.0.1:{admin_port}");
    let mut cfg = ProxyConfig {
        listen_address: "127.0.0.1:0".into(),
        admin_address: admin_addr.clone(),
        tr_enabled: false,
        ..Default::default()
    };
    cfg.pool.max_connections = slot_limit;
    cfg.pool_mode.mode = PoolingMode::Session;
    cfg.limits.backend_slot_wait_ms = 15_000;
    cfg.limits.max_concurrent_reconnects_per_node = 0;
    cfg.health.check_interval_secs = 60;
    cfg.add_node(&format!("127.0.0.1:{pg_port}"), "primary")
        .unwrap();
    cfg.validate().unwrap();

    let server = Arc::new(ProxyServer::new(cfg).unwrap());
    let run_server = Arc::clone(&server);
    let task = tokio::spawn(async move { run_server.run().await });
    let listen_addr = wait_proxy_listen_addr(&admin_addr).await;

    let total_clients = identities.len() * clients_per_identity;
    let barrier = Arc::new(Barrier::new(total_clients));
    let started = Arc::new(parking_lot::Mutex::new(None::<Instant>));

    let mut handles = Vec::with_capacity(total_clients);
    for &(user, db) in identities {
        for _ in 0..clients_per_identity {
            let barrier = Arc::clone(&barrier);
            let listen_addr = listen_addr.clone();
            let user = user.to_string();
            let db = db.to_string();
            let started = Arc::clone(&started);
            handles.push(tokio::spawn(async move {
                let (host, port) = listen_addr.rsplit_once(':').unwrap();
                let dsn = format!("host={host} port={port} user={user} dbname={db}");
                let expected = format!("{user}@{db}");
                barrier.wait().await;
                {
                    let mut s = started.lock();
                    if s.is_none() {
                        *s = Some(Instant::now());
                    }
                }
                for _ in 0..queries_per_client {
                    let (client, conn) = tokio_postgres::connect(&dsn, NoTls).await.unwrap();
                    let conn_task = tokio::spawn(async move {
                        let _ = conn.await;
                    });
                    assert_eq!(fetch_ident(&client).await, expected);
                    drop(client);
                    let _ = conn_task.await;
                }
            }));
        }
    }
    for h in handles {
        h.await.unwrap();
    }
    let elapsed = started.lock().expect("started").elapsed();
    server.shutdown();
    tokio::time::timeout(Duration::from_secs(5), task)
        .await
        .expect("baseline proxy shutdown timeout")
        .unwrap()
        .unwrap();
    elapsed
}

/// Row 15 gate #2:
/// 64 concurrent clients sharing 16 backend connections across 4 distinct
/// client identities:
/// - >= 2x throughput vs the close-and-reopen baseline on the same mock backend
/// - Strict identity isolation (every client sees only its own `(user, db)`)
/// - Fairness across all 4 distinct identities (no identity starved).
#[tokio::test]
async fn sixty_four_clients_sharing_16_conns_achieves_2x_throughput_and_identity_fairness() {
    let identities = [
        ("alice", "db_a"),
        ("bob", "db_b"),
        ("carol", "db_c"),
        ("dave", "db_d"),
    ];
    let clients_per_identity = 16usize; // 4 * 16 = 64 concurrent clients
    let total_clients = identities.len() * clients_per_identity;
    let queries_per_client = 16usize; // 1,024 total queries
    let total_queries = total_clients * queries_per_client;

    // Realistic backend login cost (5ms: PG backend fork + TLS/SCRAM startup)
    // vs fast query execution (0.2ms).
    let startup_delay = Duration::from_millis(5);
    let query_delay = Duration::from_micros(200);

    // 1. Measure close-and-reopen baseline on mock PG.
    let (base_pg_port, base_stats, stop_base_pg) = start_mock_pg(startup_delay, query_delay).await;
    let baseline_elapsed = run_close_and_reopen_baseline(
        base_pg_port,
        16,
        &identities,
        clients_per_identity,
        queries_per_client,
    )
    .await;
    let baseline_dials = base_stats.total_dials.load(Ordering::Acquire);
    assert_eq!(baseline_dials, total_queries);
    let _ = stop_base_pg.send(());

    // 2. Measure Row 15 direct-handoff proxy on identical mock PG.
    let (pg_port, stats, stop_pg) = start_mock_pg(startup_delay, query_delay).await;
    let (server, task, listen_addr, admin_addr) = start_proxy(pg_port, 16, 16, true).await;

    // Connect all 64 clients across the 4 identities and complete initial login.
    let mut clients: Vec<(usize, String, Arc<tokio_postgres::Client>)> =
        Vec::with_capacity(total_clients);
    for (ident_idx, &(user, db)) in identities.iter().enumerate() {
        let expected = format!("{user}@{db}");
        for _ in 0..clients_per_identity {
            let c = Arc::new(connect_client(&listen_addr, user, db).await);
            assert_eq!(fetch_ident(&c).await, expected);
            clients.push((ident_idx, expected.clone(), c));
        }
    }

    // Warm 4 connections per identity (16 total) so every identity starts active.
    {
        let warm_barrier = Arc::new(Barrier::new(16));
        let mut warm_handles = Vec::with_capacity(16);
        for ident_idx in 0..identities.len() {
            for slot in 0..4 {
                let idx = ident_idx * clients_per_identity + slot;
                let b = Arc::clone(&warm_barrier);
                let expected = clients[idx].1.clone();
                let c = Arc::clone(&clients[idx].2);
                warm_handles.push(tokio::spawn(async move {
                    c.simple_query("BEGIN").await.unwrap();
                    b.wait().await;
                    assert_eq!(fetch_ident(&c).await, expected);
                    c.simple_query("COMMIT").await.unwrap();
                }));
            }
        }
        for h in warm_handles {
            h.await.unwrap();
        }
    }

    // Wait until all 16 warmed connections have settled back into the idle pool.
    let warm_deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < warm_deadline {
        let v: serde_json::Value = reqwest::get(format!("http://{admin_addr}/metrics"))
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        if v["backend_pool"]["idle"].as_u64() == Some(16) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    let dials_before = stats.total_dials.load(Ordering::Acquire);
    let per_identity_completed: Vec<Arc<AtomicUsize>> = (0..identities.len())
        .map(|_| Arc::new(AtomicUsize::new(0)))
        .collect();
    let barrier = Arc::new(Barrier::new(total_clients));
    let started = Arc::new(parking_lot::Mutex::new(None::<Instant>));

    let mut handles = Vec::with_capacity(total_clients);
    for (ident_idx, expected, client) in clients {
        let b = Arc::clone(&barrier);
        let s = Arc::clone(&started);
        let done_counter = Arc::clone(&per_identity_completed[ident_idx]);
        handles.push(tokio::spawn(async move {
            b.wait().await;
            {
                let mut guard = s.lock();
                if guard.is_none() {
                    *guard = Some(Instant::now());
                }
            }
            for _ in 0..queries_per_client {
                let got = fetch_ident(&client).await;
                assert_eq!(
                    got, expected,
                    "cross-identity leak: client expected {expected} but backend answered {got}"
                );
                done_counter.fetch_add(1, Ordering::Relaxed);
            }
            (ident_idx, client)
        }));
    }

    let mut finished_clients = Vec::with_capacity(total_clients);
    for h in handles {
        finished_clients.push(h.await.unwrap());
    }
    let handoff_elapsed = started.lock().expect("started").elapsed();
    let dials_during = stats.total_dials.load(Ordering::Acquire) - dials_before;

    let baseline_qps = total_queries as f64 / baseline_elapsed.as_secs_f64();
    let handoff_qps = total_queries as f64 / handoff_elapsed.as_secs_f64();
    let speedup = handoff_qps / baseline_qps;

    assert!(
        stats.peak_conns.load(Ordering::Acquire) <= 16,
        "peak backend connections exceeded cap 16: {}",
        stats.peak_conns.load(Ordering::Acquire)
    );
    for (idx, counter) in per_identity_completed.iter().enumerate() {
        assert_eq!(
            counter.load(Ordering::Relaxed),
            clients_per_identity * queries_per_client,
            "identity {idx} did not complete all queries"
        );
    }
    assert!(
        dials_during < total_queries / 4,
        "direct handoff should avoid close-and-reopen churn (dials_during={dials_during}, total_queries={total_queries})"
    );
    assert!(
        speedup >= 2.0,
        "expected >= 2.0x throughput vs close-and-reopen baseline, got {speedup:.2}x (handoff={handoff_qps:.1} qps in {handoff_elapsed:?}, baseline={baseline_qps:.1} qps in {baseline_elapsed:?}, dials_during={dials_during})"
    );

    drop(finished_clients);
    server.shutdown();
    tokio::time::timeout(Duration::from_secs(5), task)
        .await
        .expect("proxy shutdown timeout")
        .unwrap()
        .unwrap();
    let _ = stop_pg.send(());
}

/// Row 15 anti-starvation proof:
/// Under skewed contention (`max_connections = 2`, 8 heavy `alice` clients + 2
/// `bob` clients), `bob` is never starved by `alice`'s compatible handoffs and
/// strict identity isolation holds on every query.
#[tokio::test]
async fn cross_identity_fairness_prevents_starvation_under_skewed_load() {
    let (pg_port, stats, stop_pg) =
        start_mock_pg(Duration::from_millis(1), Duration::from_millis(2)).await;
    let (server, task, listen_addr, _admin_addr) = start_proxy(pg_port, 2, 2, true).await;

    let mut alice_clients = Vec::with_capacity(8);
    for _ in 0..8 {
        let c = connect_client(&listen_addr, "alice", "db_a").await;
        assert_eq!(fetch_ident(&c).await, "alice@db_a");
        alice_clients.push(c);
    }
    let mut bob_clients = Vec::with_capacity(2);
    for _ in 0..2 {
        let c = connect_client(&listen_addr, "bob", "db_b").await;
        assert_eq!(fetch_ident(&c).await, "bob@db_b");
        bob_clients.push(c);
    }

    let barrier = Arc::new(Barrier::new(10));
    let mut handles = Vec::new();
    for c in alice_clients {
        let b = Arc::clone(&barrier);
        handles.push(tokio::spawn(async move {
            b.wait().await;
            for _ in 0..25 {
                assert_eq!(fetch_ident(&c).await, "alice@db_a");
            }
            c
        }));
    }
    for c in bob_clients {
        let b = Arc::clone(&barrier);
        handles.push(tokio::spawn(async move {
            b.wait().await;
            for _ in 0..10 {
                assert_eq!(fetch_ident(&c).await, "bob@db_b");
            }
            c
        }));
    }

    let mut done = Vec::new();
    for h in handles {
        done.push(
            tokio::time::timeout(Duration::from_secs(15), h)
                .await
                .expect("client starved waiting for a slot")
                .unwrap(),
        );
    }
    assert!(stats.peak_conns.load(Ordering::Acquire) <= 2);

    drop(done);
    server.shutdown();
    tokio::time::timeout(Duration::from_secs(5), task)
        .await
        .expect("proxy shutdown timeout")
        .unwrap()
        .unwrap();
    let _ = stop_pg.send(());
}

/// Row 14 (pool side):
/// Verify `BackendIdlePool` owner-aware checkout prefers the same owner (zero
/// reset needed) and flags `owner_changed` / `needs_reset_for` with zero false
/// negatives across user, database, role, tenant, startup options, GUC digest,
/// role-change flag, and distinct session IDs.
#[tokio::test]
async fn pool_owner_tracking_prefers_same_owner_and_detects_every_owner_change() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let mut server_halves = Vec::new();

    let make_conn = || async {
        let (c, accepted) = tokio::join!(TcpStream::connect(addr), listener.accept());
        (c.unwrap(), accepted.unwrap().0)
    };

    let pool = BackendIdlePool::new(4, 32);
    let key = pool_key("127.0.0.1:5432", "alice", "appdb");

    let vars_utc = HashMap::from([
        ("user".to_string(), "alice".to_string()),
        ("database".to_string(), "appdb".to_string()),
        ("TimeZone".to_string(), "UTC".to_string()),
    ]);
    let owner_a = PoolOwnerKey::from_startup_vars(
        "alice",
        "appdb",
        Some("app_rw".to_string()),
        Some("acme".to_string()),
        &vars_utc,
        Some(Uuid::from_u128(1)),
    );
    let owner_b = PoolOwnerKey::from_startup_vars(
        "alice",
        "appdb",
        Some("app_rw".to_string()),
        Some("acme".to_string()),
        &vars_utc,
        Some(Uuid::from_u128(2)),
    );

    let (c1, s1) = make_conn().await;
    let c1_local = c1.local_addr().unwrap();
    server_halves.push(s1);
    let mut state_a = ConnectionOwnerState::with_owner(owner_a.clone());
    state_a.mark_dirty();
    assert!(pool.checkin_backend_with_owner(&key, PooledBackendConn::fresh(c1), 4, state_a));

    let (c2, s2) = make_conn().await;
    let c2_local = c2.local_addr().unwrap();
    server_halves.push(s2);
    let mut state_b = ConnectionOwnerState::with_owner(owner_b.clone());
    state_b.mark_dirty();
    assert!(pool.checkin_backend_with_owner(&key, PooledBackendConn::fresh(c2), 4, state_b));

    // Even though `c2` (owner_b) is newest on the stack, checking out for
    // `owner_a` MUST pick `c1` so `owner_changed == false` and reset is skipped.
    let lease_a = pool
        .checkout_backend_for_owner(&key, LeaseOptions::PROBED, None, &owner_a)
        .expect("expected owner_a connection");
    assert_eq!(plain_local_addr(&lease_a.conn.stream), c1_local);
    assert!(!lease_a.owner_changed(&owner_a));
    assert!(!lease_a.needs_reset_for(&owner_a));

    // Checking out remaining `c2` (owned by `owner_b`) for `owner_a` MUST report
    // `owner_changed == true` and `needs_reset_for == true`.
    let mut lease_cross = pool
        .checkout_backend_for_owner(&key, LeaseOptions::PROBED, None, &owner_a)
        .expect("expected remaining connection");
    assert_eq!(plain_local_addr(&lease_cross.conn.stream), c2_local);
    assert!(lease_cross.owner_changed(&owner_a));
    assert!(lease_cross.needs_reset_for(&owner_a));

    // After executing the batched reset and marking complete, `owner_a` owns it
    // cleanly and `owner_b` will see `owner_changed == true`.
    lease_cross.mark_reset_complete(Some(owner_a.clone()));
    assert!(!lease_cross.owner_changed(&owner_a));
    assert!(!lease_cross.needs_reset_for(&owner_a));
    assert!(lease_cross.owner_changed(&owner_b));

    // Exhaustive cross-owner dimension check on the live lease.
    lease_cross.mark_dirty();
    let mut vars_ny = vars_utc.clone();
    vars_ny.insert("TimeZone".to_string(), "America/New_York".to_string());
    let variants = [
        PoolOwnerKey::from_startup_vars(
            "bob",
            "appdb",
            Some("app_rw".into()),
            Some("acme".into()),
            &vars_utc,
            Some(Uuid::from_u128(1)),
        ),
        PoolOwnerKey::from_startup_vars(
            "alice",
            "otherdb",
            Some("app_rw".into()),
            Some("acme".into()),
            &vars_utc,
            Some(Uuid::from_u128(1)),
        ),
        PoolOwnerKey::from_startup_vars(
            "alice",
            "appdb",
            Some("app_ro".into()),
            Some("acme".into()),
            &vars_utc,
            Some(Uuid::from_u128(1)),
        ),
        PoolOwnerKey::from_startup_vars(
            "alice",
            "appdb",
            Some("app_rw".into()),
            Some("globex".into()),
            &vars_utc,
            Some(Uuid::from_u128(1)),
        ),
        PoolOwnerKey::from_startup_vars(
            "alice",
            "appdb",
            Some("app_rw".into()),
            Some("acme".into()),
            &vars_ny,
            Some(Uuid::from_u128(1)),
        ),
        owner_a.clone().with_guc_state([9u8; 32], false),
        owner_a.clone().with_guc_state([0u8; 32], true),
        owner_b.clone(),
    ];
    for variant in &variants {
        assert!(
            lease_cross.owner_changed(variant),
            "false negative for owner variant {variant:?}"
        );
        assert!(
            lease_cross.needs_reset_for(variant),
            "missed required reset for owner variant {variant:?}"
        );
    }
    drop(server_halves);
}

/// Row 18 (pool side):
/// 1,000 idle logical sessions stay within `max_pool_size` backend connections:
/// - Step 2 (deferred login): 1,000 logical sessions hold 0 backend sockets
///   while idle, then 64 sessions lazily check out and share <= `max_pool_size`
///   backend connections cleanly.
/// - Step 1 (immediate startup release): 1,000 logins releasing startup sockets
///   back to the pool cap open backend connections at `max_pool_size`.
#[tokio::test]
async fn thousand_idle_sessions_stay_within_max_pool_size_backend_connections() {
    const MAX_POOL_SIZE: usize = 8;
    const IDLE_SESSIONS: usize = 1_000;

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let backend_addr = listener.local_addr().unwrap();
    let node_str = backend_addr.to_string();

    let live_backend_sockets = Arc::new(AtomicUsize::new(0));
    let peak_backend_sockets = Arc::new(AtomicUsize::new(0));
    let live_bg = Arc::clone(&live_backend_sockets);
    let peak_bg = Arc::clone(&peak_backend_sockets);
    let (stop_tx, mut stop_rx) = oneshot::channel::<()>();

    tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = &mut stop_rx => break,
                accepted = listener.accept() => {
                    let Ok((mut sock, _)) = accepted else { break; };
                    let live = Arc::clone(&live_bg);
                    let peak = Arc::clone(&peak_bg);
                    tokio::spawn(async move {
                        let cur = live.fetch_add(1, Ordering::AcqRel) + 1;
                        peak.fetch_max(cur, Ordering::Relaxed);
                        let mut buf = [0u8; 64];
                        loop {
                            match sock.read(&mut buf).await {
                                Ok(0) | Err(_) => break,
                                Ok(n) => {
                                    if sock.write_all(&buf[..n]).await.is_err() {
                                        break;
                                    }
                                }
                            }
                        }
                        live.fetch_sub(1, Ordering::AcqRel);
                    });
                }
            }
        }
    });

    let mut cfg = ProxyConfig::default();
    cfg.pool.max_connections = MAX_POOL_SIZE;
    cfg.add_node(&node_str, "primary").unwrap();
    let node_slots = Arc::new(NodeSlots::from_config(&cfg));
    let pool = Arc::new(BackendIdlePool::new(MAX_POOL_SIZE, MAX_POOL_SIZE * 2));
    let key = pool_key(&node_str, "alice", "appdb");

    // Step 2: Admit 1,000 idle logical sessions with 0 backend sockets opened.
    let mut guards = Vec::with_capacity(IDLE_SESSIONS);
    for _ in 0..IDLE_SESSIONS {
        guards.push(pool.admit_deferred_session(&node_str));
    }
    assert_eq!(pool.deferred_stats().logical_sessions, IDLE_SESSIONS);
    assert_eq!(
        pool.deferred_stats().deferred_logins_total,
        IDLE_SESSIONS as u64
    );
    assert_eq!(node_slots.open(&node_str), 0);
    assert_eq!(pool.idle_count(), 0);
    assert_eq!(live_backend_sockets.load(Ordering::Acquire), 0);

    // Wake 64 of the 1,000 sessions to run a first statement lazily (checking
    // out from pool or dialing within `MAX_POOL_SIZE`, then returning on idle).
    let wake_count = 64usize;
    let wake_barrier = Arc::new(Barrier::new(wake_count));
    let mut tasks = Vec::with_capacity(wake_count);
    for g in guards.iter().take(wake_count) {
        let pool = Arc::clone(&pool);
        let node_slots = Arc::clone(&node_slots);
        let key = key.clone();
        let node_str = node_str.clone();
        let b = Arc::clone(&wake_barrier);
        assert!(!g.has_checked_out());
        let first = g.mark_statement_checkout();
        assert!(first);
        tasks.push(tokio::spawn(async move {
            b.wait().await;
            let mut conn = match pool.checkout_backend_with(&key, LeaseOptions::PROBED) {
                Some(c) => c,
                None => {
                    let (slot, _) = node_slots
                        .acquire(&node_str, Duration::from_secs(5), || {
                            pool.evict_one_idle_for_node(&node_str)
                        })
                        .await
                        .unwrap();
                    let stream = TcpStream::connect(backend_addr).await.unwrap();
                    let mut p = PooledBackendConn::fresh(stream);
                    p.slot = slot;
                    p
                }
            };
            // Prove the checked-out backend socket works.
            conn.stream.write_all(b"ping").await.unwrap();
            let mut resp = [0u8; 4];
            conn.stream.read_exact(&mut resp).await.unwrap();
            assert_eq!(&resp, b"ping");
            // Release back to pool on idle, or yield slot if another session is
            // already waiting on `node_slots`.
            if node_slots.has_waiters(&node_str) {
                drop(conn);
            } else {
                let _ = pool.checkin_backend_capped(&key, conn, MAX_POOL_SIZE);
                if node_slots.has_waiters(&node_str) {
                    let _ = pool.evict_one_idle_for_node(&node_str);
                }
            }
        }));
    }
    for t in tasks {
        t.await.unwrap();
    }

    assert_eq!(pool.deferred_stats().logical_sessions, IDLE_SESSIONS);
    assert_eq!(
        pool.deferred_stats().lazy_checkouts_total,
        wake_count as u64
    );
    assert!(
        node_slots.open(&node_str) <= MAX_POOL_SIZE,
        "open slots {} exceeded max_pool_size {}",
        node_slots.open(&node_str),
        MAX_POOL_SIZE
    );
    assert!(
        pool.idle_count() <= MAX_POOL_SIZE,
        "idle count {} exceeded max_pool_size {}",
        pool.idle_count(),
        MAX_POOL_SIZE
    );
    assert!(
        peak_backend_sockets.load(Ordering::Acquire) <= MAX_POOL_SIZE,
        "peak backend sockets {} exceeded max_pool_size {}",
        peak_backend_sockets.load(Ordering::Acquire),
        MAX_POOL_SIZE
    );

    // Step 1: Simulate 1,000 sequential startup logins releasing their startup
    // sockets immediately to the pool — excess sockets above `MAX_POOL_SIZE`
    // are shed so open backend connections stay <= `MAX_POOL_SIZE`.
    let pool_step1 = BackendIdlePool::new(MAX_POOL_SIZE, MAX_POOL_SIZE * 2);
    let slots_step1 = NodeSlots::from_config(&cfg);
    let mut step1_guards = Vec::with_capacity(IDLE_SESSIONS);
    for _ in 0..IDLE_SESSIONS {
        let (slot, _) = slots_step1
            .acquire(&node_str, Duration::from_secs(5), || {
                pool_step1.evict_one_idle_for_node(&node_str)
            })
            .await
            .unwrap();
        let stream = TcpStream::connect(backend_addr).await.unwrap();
        let mut p = PooledBackendConn::fresh(stream);
        p.slot = slot;
        let _ = pool_step1.checkin_backend_capped(&key, p, MAX_POOL_SIZE);
        pool_step1.note_startup_release();
        step1_guards.push(pool_step1.admit_deferred_session(&node_str));
    }
    assert_eq!(pool_step1.deferred_stats().logical_sessions, IDLE_SESSIONS);
    assert_eq!(
        pool_step1.deferred_stats().startup_releases_total,
        IDLE_SESSIONS as u64
    );
    assert!(
        slots_step1.open(&node_str) <= MAX_POOL_SIZE,
        "Step 1 open slots {} exceeded max_pool_size {}",
        slots_step1.open(&node_str),
        MAX_POOL_SIZE
    );
    assert!(
        pool_step1.idle_count() <= MAX_POOL_SIZE,
        "Step 1 idle pool {} exceeded max_pool_size {}",
        pool_step1.idle_count(),
        MAX_POOL_SIZE
    );

    // Closing all 1,000 sessions resets logical session accounting to 0.
    drop(guards);
    drop(step1_guards);
    assert_eq!(pool.deferred_stats().logical_sessions, 0);
    assert_eq!(pool.deferred_stats().peak_logical_sessions, IDLE_SESSIONS);
    assert_eq!(pool_step1.deferred_stats().logical_sessions, 0);
    let _ = stop_tx.send(());
}

/// Row 15 tenant-capped gate:
/// With `[multi_tenancy]` `pool_max_connections = 2` (and node `max_connections = 0`),
/// 6 concurrent clients of tenant `acme` open **0 new backend connections after warm-up**,
/// never exceed the tenant cap of 2, never hang/timeout, and maintain strict isolation
/// when a second tenant (`globex`) runs concurrently.
#[cfg(feature = "multi-tenancy")]
#[tokio::test]
async fn tenant_capped_handoff_zero_new_dials_fairness_and_bounds() {
    use heliosdb_proxy::config::TenantSpec;

    let (pg_port, stats, stop_pg) = start_mock_pg(Duration::ZERO, Duration::from_millis(1)).await;
    let admin_port = free_loopback_port();
    let admin_addr = format!("127.0.0.1:{admin_port}");
    let mut cfg = ProxyConfig {
        listen_address: "127.0.0.1:0".into(),
        admin_address: admin_addr.clone(),
        tr_enabled: false,
        ..Default::default()
    };
    cfg.pool.max_connections = 0;
    cfg.pool_mode.mode = PoolingMode::Transaction;
    cfg.pool_mode.max_pool_size = 8;
    cfg.pool_mode.skip_clean_reset = false;
    cfg.pool_mode.acquire_timeout_secs = 10;
    cfg.limits.backend_slot_wait_ms = 10_000;
    cfg.limits.max_concurrent_reconnects_per_node = 0;
    cfg.health.check_interval_secs = 60;
    cfg.multi_tenancy.enabled = true;
    cfg.multi_tenancy.identify_by = "user".into();
    cfg.multi_tenancy.tenant_settings = vec![
        TenantSpec {
            id: "acme".into(),
            pool_max_connections: Some(2),
            pool_max_idle: Some(2),
            ..Default::default()
        },
        TenantSpec {
            id: "globex".into(),
            pool_max_connections: Some(2),
            pool_max_idle: Some(2),
            ..Default::default()
        },
    ];
    cfg.add_node(&format!("127.0.0.1:{pg_port}"), "primary")
        .unwrap();
    cfg.validate().unwrap();

    let server = Arc::new(ProxyServer::new(cfg).unwrap());
    let run_server = Arc::clone(&server);
    let task = tokio::spawn(async move { run_server.run().await });
    let listen_addr = wait_proxy_listen_addr(&admin_addr).await;

    let mut acme_clients = Vec::with_capacity(6);
    for _ in 0..6 {
        let c = Arc::new(connect_client(&listen_addr, "acme", "appdb").await);
        assert_eq!(fetch_ident(&c).await, "acme@appdb");
        acme_clients.push(c);
    }

    // Warm both of acme's 2 tenant-capped connections concurrently.
    {
        let wb = Arc::new(Barrier::new(2));
        let mut wh = Vec::with_capacity(2);
        for c in acme_clients.iter().take(2) {
            let c = Arc::clone(c);
            let b = Arc::clone(&wb);
            wh.push(tokio::spawn(async move {
                c.simple_query("BEGIN").await.unwrap();
                b.wait().await;
                assert_eq!(fetch_ident(&c).await, "acme@appdb");
                c.simple_query("COMMIT").await.unwrap();
            }));
        }
        for h in wh {
            h.await.unwrap();
        }
    }

    let deadline = Instant::now() + Duration::from_secs(5);
    let mut warmed_idle = None;
    while Instant::now() < deadline {
        let v: serde_json::Value = reqwest::get(format!("http://{admin_addr}/metrics"))
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        warmed_idle = v["backend_pool"]["idle"].as_u64();
        if warmed_idle == Some(2) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(
        warmed_idle,
        Some(2),
        "expected both acme connections parked idle before measurement window"
    );

    let dials_before = stats.total_dials.load(Ordering::Acquire);
    assert!(
        stats.peak_conns.load(Ordering::Acquire) <= 2,
        "acme warmup exceeded tenant cap 2"
    );

    let barrier = Arc::new(Barrier::new(6));
    let mut handles = Vec::with_capacity(6);
    for c in acme_clients {
        let b = Arc::clone(&barrier);
        handles.push(tokio::spawn(async move {
            b.wait().await;
            for _ in 0..20 {
                assert_eq!(fetch_ident(&c).await, "acme@appdb");
            }
            c
        }));
    }
    let mut done = Vec::with_capacity(6);
    for h in handles {
        done.push(
            tokio::time::timeout(Duration::from_secs(10), h)
                .await
                .expect("tenant-capped waiter hung or timed out")
                .unwrap(),
        );
    }

    let dials_after = stats.total_dials.load(Ordering::Acquire);
    assert_eq!(
        dials_after, dials_before,
        "expected 0 new backend dials under tenant cap after warmup (before={dials_before}, after={dials_after})"
    );
    assert!(
        stats.peak_conns.load(Ordering::Acquire) <= 2,
        "acme peak conns exceeded tenant cap 2: {}",
        stats.peak_conns.load(Ordering::Acquire)
    );

    // Now run globex concurrently alongside acme: total peak <= 4 (2 + 2) and strict isolation.
    let mut globex_clients = Vec::with_capacity(4);
    for _ in 0..4 {
        let c = Arc::new(connect_client(&listen_addr, "globex", "appdb").await);
        assert_eq!(fetch_ident(&c).await, "globex@appdb");
        globex_clients.push(c);
    }
    let b2 = Arc::new(Barrier::new(done.len() + globex_clients.len()));
    let mut h2 = Vec::new();
    for c in done {
        let b = Arc::clone(&b2);
        h2.push(tokio::spawn(async move {
            b.wait().await;
            for _ in 0..10 {
                assert_eq!(fetch_ident(&c).await, "acme@appdb");
            }
            c
        }));
    }
    for c in globex_clients {
        let b = Arc::clone(&b2);
        h2.push(tokio::spawn(async move {
            b.wait().await;
            for _ in 0..10 {
                assert_eq!(fetch_ident(&c).await, "globex@appdb");
            }
            c
        }));
    }
    let mut all_done = Vec::new();
    for h in h2 {
        all_done.push(
            tokio::time::timeout(Duration::from_secs(10), h)
                .await
                .expect("cross-tenant waiter hung")
                .unwrap(),
        );
    }
    assert!(
        stats.peak_conns.load(Ordering::Acquire) <= 4,
        "combined peak conns exceeded 2+2=4: {}",
        stats.peak_conns.load(Ordering::Acquire)
    );

    drop(all_done);
    server.shutdown();
    tokio::time::timeout(Duration::from_secs(5), task)
        .await
        .expect("proxy shutdown timeout")
        .unwrap()
        .unwrap();
    let _ = stop_pg.send(());
}

/// Cross-owner handoff reset safety:
/// Under `max_connections = 2` with both `reset_on_owner_change = false` and
/// `reset_on_owner_change = true`, multiple distinct client sessions sharing
/// the same `(user, db)` pool key mutate `app.owner` inside transactions; every
/// cross-owner handoff MUST reset the backend socket so no session ever observes
/// another session's `app.owner` state, with zero hangs and `peak_conns <= 2`.
#[tokio::test]
async fn cross_owner_handoff_never_leaks_without_reset() {
    for &reset_on_owner_change in &[false, true] {
        let (pg_port, stats, stop_pg) =
            start_mock_pg(Duration::ZERO, Duration::from_millis(1)).await;
        let admin_port = free_loopback_port();
        let admin_addr = format!("127.0.0.1:{admin_port}");
        let mut cfg = ProxyConfig {
            listen_address: "127.0.0.1:0".into(),
            admin_address: admin_addr.clone(),
            tr_enabled: false,
            ..Default::default()
        };
        cfg.pool.max_connections = 2;
        cfg.pool_mode.mode = PoolingMode::Transaction;
        cfg.pool_mode.max_pool_size = 2;
        cfg.pool_mode.skip_clean_reset = false;
        cfg.pool_mode.reset_on_owner_change = reset_on_owner_change;
        cfg.pool_mode.acquire_timeout_secs = 10;
        cfg.limits.backend_slot_wait_ms = 10_000;
        cfg.limits.max_concurrent_reconnects_per_node = 0;
        cfg.health.check_interval_secs = 60;
        cfg.add_node(&format!("127.0.0.1:{pg_port}"), "primary")
            .unwrap();
        cfg.validate().unwrap();

        let server = Arc::new(ProxyServer::new(cfg).unwrap());
        let run_server = Arc::clone(&server);
        let task = tokio::spawn(async move { run_server.run().await });
        let listen_addr = wait_proxy_listen_addr(&admin_addr).await;

        let mut clients = Vec::with_capacity(6);
        for i in 0..6 {
            let c = Arc::new(connect_client(&listen_addr, "alice", "appdb").await);
            assert_eq!(fetch_ident(&c).await, "alice@appdb");
            clients.push((i, c));
        }

        let barrier = Arc::new(Barrier::new(6));
        let mut handles = Vec::with_capacity(6);
        for (idx, c) in clients {
            let b = Arc::clone(&barrier);
            handles.push(tokio::spawn(async move {
                let my_tag = format!("owner_{idx}");
                b.wait().await;
                for _ in 0..15 {
                    c.simple_query("BEGIN").await.unwrap();
                    let rows = c
                        .simple_query("SELECT current_setting('app.owner')")
                        .await
                        .unwrap();
                    let mut seen = String::new();
                    for m in rows {
                        if let tokio_postgres::SimpleQueryMessage::Row(r) = m {
                            seen = r.get(0).unwrap_or_default().to_string();
                        }
                    }
                    assert!(
                        seen == "clean" || seen == my_tag,
                        "cross-owner state leak under reset_on_owner_change={reset_on_owner_change}: session {my_tag} observed {seen:?}"
                    );
                    c.simple_query(&format!("SET app.owner = '{my_tag}'"))
                        .await
                        .unwrap();
                    c.simple_query("COMMIT").await.unwrap();
                }
                c
            }));
        }

        let mut done = Vec::with_capacity(6);
        for h in handles {
            done.push(
                tokio::time::timeout(Duration::from_secs(10), h)
                    .await
                    .expect("cross-owner handoff waiter hung")
                    .unwrap(),
            );
        }
        assert!(
            stats.peak_conns.load(Ordering::Acquire) <= 2,
            "peak conns exceeded cap 2 under reset_on_owner_change={reset_on_owner_change}"
        );
        assert!(
            stats.resets_seen.load(Ordering::Acquire) > 0,
            "expected DISCARD ALL resets across cross-owner handoffs (reset_on_owner_change={reset_on_owner_change})"
        );

        drop(done);
        server.shutdown();
        tokio::time::timeout(Duration::from_secs(5), task)
            .await
            .expect("proxy shutdown timeout")
            .unwrap()
            .unwrap();
        let _ = stop_pg.send(());
    }
}
