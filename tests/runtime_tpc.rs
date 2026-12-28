//! Integration tests for `[runtime] mode = "thread_per_core"` (`epoll` only)
//! with least-loaded worker dispatch.

#![forbid(unsafe_code)]

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use bytes::{BufMut, BytesMut};
use heliosdb_proxy::config::{IoDriver, PoolingMode, ProxyConfig, RuntimeMode};
use heliosdb_proxy::protocol::{
    CommandComplete, Message, MessageType, ParseMessage, ProtocolCodec, QueryMessage,
    StartupMessage, TransactionStatus,
};
use heliosdb_proxy::server::ProxyServer;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio_postgres::NoTls;

fn build_auth_ok_and_rfq() -> Vec<u8> {
    let mut out = BytesMut::new();
    let mut auth_payload = BytesMut::new();
    auth_payload.put_u32(0); // AuthenticationOk
    out.extend_from_slice(&Message::new(MessageType::AuthRequest, auth_payload).encode());
    out.extend_from_slice(&build_param_status("server_version", "18.4"));
    out.extend_from_slice(&build_param_status("client_encoding", "UTF8"));
    let mut rfq = BytesMut::new();
    rfq.put_u8(TransactionStatus::Idle.to_byte());
    out.extend_from_slice(&Message::new(MessageType::ReadyForQuery, rfq).encode());
    out.to_vec()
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

fn build_int4_select_reply(col: &str, val: i32, fmt: i16, include_row_desc: bool) -> Vec<u8> {
    let mut out = BytesMut::new();
    if include_row_desc {
        let mut td = BytesMut::new();
        td.put_u16(1);
        td.extend_from_slice(col.as_bytes());
        td.put_u8(0);
        td.put_u32(0);
        td.put_u16(0);
        td.put_u32(23); // INT4OID
        td.put_i16(4);
        td.put_i32(-1);
        td.put_u16(fmt as u16);
        out.extend_from_slice(&Message::new(MessageType::RowDescription, td).encode());
    }

    let mut dr = BytesMut::new();
    dr.put_u16(1);
    if fmt == 1 {
        dr.put_i32(4);
        dr.put_i32(val);
    } else {
        let txt = val.to_string();
        dr.put_i32(txt.len() as i32);
        dr.extend_from_slice(txt.as_bytes());
    }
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

/// The database the test clients use. The proxy's own health checks use
/// another one, so that logins to it are those of the clients.
const CLIENT_DB: &str = "benchdb";

/// A PostgreSQL look-alike. Returns its port, the number of logins to
/// [`CLIENT_DB`] so far, and what stops it. With `password`, those logins must
/// present it.
async fn start_mock_pg_backend(
    password: Option<&'static str>,
) -> (u16, Arc<AtomicUsize>, tokio::sync::oneshot::Sender<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let client_logins = Arc::new(AtomicUsize::new(0));
    let logins = Arc::clone(&client_logins);
    let (stop_tx, mut stop_rx) = tokio::sync::oneshot::channel::<()>();

    tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = &mut stop_rx => break,
                res = listener.accept() => {
                    let Ok((mut stream, _)) = res else { break; };
                    let logins = Arc::clone(&logins);
                    tokio::spawn(async move {
                        let codec = ProtocolCodec::new();
                        let mut buf = BytesMut::with_capacity(4096);
                        let mut tmp = [0u8; 4096];

                        let mut status = TransactionStatus::Idle;
                        let mut asked_password;

                        loop {
                            match codec.decode_startup(&mut buf) {
                                Ok(Some(StartupMessage::SSLRequest)) => {
                                    if stream.write_all(b"N").await.is_err() { return; }
                                }
                                Ok(Some(StartupMessage::Startup { params, .. })) => {
                                    let of_client = params.get("database").is_some_and(|db| db == CLIENT_DB);
                                    asked_password = of_client && password.is_some();
                                    let reply = if asked_password {
                                        let mut ask = BytesMut::new();
                                        ask.put_u32(3); // AuthenticationCleartextPassword
                                        Message::new(MessageType::AuthRequest, ask).encode().to_vec()
                                    } else {
                                        build_auth_ok_and_rfq()
                                    };
                                    if stream.write_all(&reply).await.is_err() { return; }
                                    if of_client && !asked_password {
                                        logins.fetch_add(1, Ordering::Relaxed);
                                    }
                                    break;
                                }
                                Ok(Some(StartupMessage::CancelRequest { .. })) => return,
                                Ok(None) => {
                                    let Ok(n) = stream.read(&mut tmp).await else { return; };
                                    if n == 0 { return; }
                                    buf.extend_from_slice(&tmp[..n]);
                                }
                                Err(_) => return,
                            }
                        }

                        let mut reply_buf = Vec::new();
                        loop {
                            let msg = loop {
                                match codec.decode_message(&mut buf) {
                                    Ok(Some(m)) => break m,
                                    Ok(None) => {
                                        let Ok(n) = stream.read(&mut tmp).await else { return; };
                                        if n == 0 { return; }
                                        buf.extend_from_slice(&tmp[..n]);
                                    }
                                    Err(_) => return,
                                }
                            };

                            if asked_password {
                                asked_password = false;
                                let given = msg.payload.strip_suffix(b"\0");
                                if msg.msg_type != MessageType::Password
                                    || given != password.map(str::as_bytes)
                                {
                                    return;
                                }
                                logins.fetch_add(1, Ordering::Relaxed);
                                if stream.write_all(&build_auth_ok_and_rfq()).await.is_err() { return; }
                                continue;
                            }

                            match msg.msg_type {
                                MessageType::Terminate => return,
                                MessageType::Query => {
                                    let sql = QueryMessage::parse(msg.payload)
                                        .map(|q| q.query)
                                        .unwrap_or_default();
                                    let upper = sql.trim().to_ascii_uppercase();
                                    match upper.as_str() {
                                        "BEGIN" => status = TransactionStatus::InTransaction,
                                        "COMMIT" => status = TransactionStatus::Idle,
                                        _ => {}
                                    }
                                    let mut out = if ["DISCARD", "RESET", "BEGIN", "COMMIT"]
                                        .iter()
                                        .any(|verb| upper.starts_with(verb))
                                    {
                                        CommandComplete { tag: upper }.encode().encode().to_vec()
                                    } else {
                                        build_int4_select_reply("val", 42, 0, true)
                                    };
                                    let mut rfq = BytesMut::new();
                                    rfq.put_u8(status.to_byte());
                                    out.extend_from_slice(&Message::new(MessageType::ReadyForQuery, rfq).encode());
                                    if stream.write_all(&out).await.is_err() { return; }
                                }
                                MessageType::Parse => {
                                    let _ = ParseMessage::parse(msg.payload);
                                    reply_buf.extend_from_slice(&Message::empty(MessageType::ParseComplete).encode());
                                }
                                MessageType::Bind => {
                                    reply_buf.extend_from_slice(&Message::empty(MessageType::BindComplete).encode());
                                }
                                MessageType::Describe => {
                                    let mut pd = BytesMut::new();
                                    pd.put_u16(0);
                                    reply_buf.extend_from_slice(&Message::new(MessageType::ParameterDescription, pd).encode());
                                    let mut td = BytesMut::new();
                                    td.put_u16(1);
                                    td.extend_from_slice(b"val\0");
                                    td.put_u32(0);
                                    td.put_u16(0);
                                    td.put_u32(23);
                                    td.put_i16(4);
                                    td.put_i32(-1);
                                    td.put_u16(0);
                                    reply_buf.extend_from_slice(&Message::new(MessageType::RowDescription, td).encode());
                                }
                                MessageType::Execute => {
                                    reply_buf.extend_from_slice(&build_int4_select_reply("val", 7, 1, false));
                                }
                                MessageType::Close => {
                                    reply_buf.extend_from_slice(&Message::empty(MessageType::CloseComplete).encode());
                                }
                                MessageType::Flush if !reply_buf.is_empty() => {
                                    if stream.write_all(&reply_buf).await.is_err() {
                                        return;
                                    }
                                    reply_buf.clear();
                                }
                                MessageType::Sync => {
                                    let mut rfq = BytesMut::new();
                                    rfq.put_u8(status.to_byte());
                                    reply_buf.extend_from_slice(&Message::new(MessageType::ReadyForQuery, rfq).encode());
                                    if stream.write_all(&reply_buf).await.is_err() { return; }
                                    reply_buf.clear();
                                }
                                _ => {}
                            }
                        }
                    });
                }
            }
        }
    });
    (port, client_logins, stop_tx)
}

/// What Tokio drives sockets with on this platform.
const DRIVER: &str = if cfg!(target_os = "linux") {
    "epoll"
} else {
    "kqueue"
};

/// The first number called `key` anywhere in `value`.
fn find_number(value: &serde_json::Value, key: &str) -> Option<u64> {
    match value {
        serde_json::Value::Object(map) => map
            .get(key)
            .and_then(|v| v.as_u64())
            .or_else(|| map.values().find_map(|v| find_number(v, key))),
        serde_json::Value::Array(items) => items.iter().find_map(|v| find_number(v, key)),
        _ => None,
    }
}

fn free_loopback_port() -> u16 {
    let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    l.local_addr().unwrap().port()
}

async fn wait_runtime_json(admin_addr: &str) -> serde_json::Value {
    let url = format!("http://{admin_addr}/api/runtime");
    let client = reqwest::Client::new();
    for _ in 0..80 {
        if let Ok(resp) = client.get(&url).send().await {
            if resp.status().is_success() {
                if let Ok(v) = resp.json::<serde_json::Value>().await {
                    return v;
                }
            }
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    panic!("timed out waiting for {url}");
}

async fn wait_idle_pool_at_least(admin_addr: &str, min_idle: u64) {
    let url = format!("http://{admin_addr}/metrics");
    let client = reqwest::Client::new();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    loop {
        if let Ok(resp) = client.get(&url).send().await {
            if resp.status().is_success() {
                if let Ok(v) = resp.json::<serde_json::Value>().await {
                    if v["backend_pool"]["idle"].as_u64().unwrap_or(0) >= min_idle {
                        return;
                    }
                }
            }
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for backend_pool.idle >= {min_idle} at {url}"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

#[test]
fn runtime_config_defaults_to_thread_per_core_and_rejects_io_uring() {
    let cfg = ProxyConfig::default();
    assert_eq!(cfg.runtime.mode, RuntimeMode::ThreadPerCore);
    assert!(!cfg.runtime.pin_cores);
    assert_eq!(cfg.runtime.driver, IoDriver::Auto);
    assert_eq!(cfg.runtime.metrics_flush_interval_ms, 100);

    let ws: ProxyConfig = toml::from_str(
        r#"
[[nodes]]
host = "127.0.0.1:5432"
role = "primary"

[runtime]
mode = "work_stealing"
"#,
    )
    .expect("explicit work_stealing opt-out must deserialize");
    assert_eq!(ws.runtime.mode, RuntimeMode::WorkStealing);

    let mut invalid = ProxyConfig::default();
    invalid.add_node("127.0.0.1:5432", "primary").unwrap();
    invalid.runtime.metrics_flush_interval_ms = 0;
    assert!(invalid.validate().is_err());

    let parsed: Result<ProxyConfig, _> = toml::from_str(
        r#"
[[nodes]]
host = "127.0.0.1:5432"
role = "primary"

[runtime]
mode = "thread_per_core"
driver = "io_uring"
"#,
    );
    assert!(
        parsed.is_err(),
        "removed io_uring driver must not deserialize"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tpc_epoll_routes_queries_and_shuts_down_cleanly() {
    let (pg_port, _logins, stop_pg) = start_mock_pg_backend(None).await;
    let admin_port = free_loopback_port();
    let admin_addr = format!("127.0.0.1:{admin_port}");

    let mut cfg = ProxyConfig {
        listen_address: "127.0.0.1:0".into(),
        admin_address: admin_addr.clone(),
        tr_enabled: false,
        ..Default::default()
    };
    cfg.pool.max_connections = 32;
    cfg.pool_mode.mode = PoolingMode::Transaction;
    cfg.pool_mode.max_pool_size = 16;
    cfg.runtime.mode = RuntimeMode::ThreadPerCore;
    cfg.runtime.workers = 2;
    cfg.runtime.pin_cores = false;
    cfg.runtime.driver = IoDriver::Epoll;
    cfg.add_node(&format!("127.0.0.1:{pg_port}"), "primary")
        .unwrap();
    cfg.validate().unwrap();

    let server = Arc::new(ProxyServer::new(cfg).unwrap());
    let server_run = Arc::clone(&server);
    let task = tokio::spawn(async move { server_run.run().await });

    let rt_json = wait_runtime_json(&admin_addr).await;
    assert_eq!(rt_json["mode"], "thread_per_core");
    assert_eq!(rt_json["active_driver"], DRIVER);
    assert_eq!(rt_json["dispatch_policy"], "least_loaded");
    assert_eq!(rt_json["workers"], 2);
    let listen_addr = rt_json["listen_address"].as_str().unwrap().to_string();
    let (host, port_str) = listen_addr.rsplit_once(':').unwrap();

    let mut client_futs = Vec::new();
    for cid in 0..8usize {
        let dsn = format!("host={host} port={port_str} user=postgres dbname=benchdb");
        client_futs.push(tokio::spawn(async move {
            let (client, conn) = tokio_postgres::connect(&dsn, NoTls).await.unwrap();
            let conn_task = tokio::spawn(async move {
                let _ = conn.await;
            });
            for iter in 0..5 {
                let rows = client.simple_query("SELECT 42").await.unwrap();
                assert!(!rows.is_empty(), "cid {cid} iter {iter}");
            }
            let stmt = client.prepare("SELECT 7").await.unwrap();
            let r = client.query_one(&stmt, &[]).await.unwrap();
            let v: i32 = r.get(0);
            assert_eq!(v, 7);
            drop(client);
            let _ = conn_task.await;
        }));
    }
    for f in client_futs {
        f.await.unwrap();
    }

    // Every worker hands its counts over within a flush interval: 8 clients
    // ran 5 simple statements and a prepared one each.
    let mut counted = 0;
    for _ in 0..200 {
        let metrics: serde_json::Value = reqwest::get(format!("http://{admin_addr}/metrics"))
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        counted = find_number(&metrics, "queries_processed").expect("queries_processed");
        if counted >= 8 * 6 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(counted >= 8 * 6, "queries_processed = {counted}");

    server.shutdown();
    tokio::time::timeout(Duration::from_secs(5), task)
        .await
        .expect("server shutdown timeout")
        .unwrap()
        .unwrap();
    let _ = stop_pg.send(());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tpc_least_loaded_distributes_concurrent_connections_evenly() {
    let (pg_port, _logins, stop_pg) = start_mock_pg_backend(None).await;
    let admin_port = free_loopback_port();
    let admin_addr = format!("127.0.0.1:{admin_port}");

    let mut cfg = ProxyConfig {
        listen_address: "127.0.0.1:0".into(),
        admin_address: admin_addr.clone(),
        tr_enabled: false,
        ..Default::default()
    };
    cfg.pool.max_connections = 64;
    cfg.pool_mode.mode = PoolingMode::Transaction;
    cfg.pool_mode.max_pool_size = 32;
    cfg.runtime.mode = RuntimeMode::ThreadPerCore;
    cfg.runtime.workers = 4;
    cfg.runtime.pin_cores = false;
    cfg.runtime.driver = IoDriver::Auto;
    cfg.add_node(&format!("127.0.0.1:{pg_port}"), "primary")
        .unwrap();
    cfg.validate().unwrap();

    let server = Arc::new(ProxyServer::new(cfg).unwrap());
    let server_run = Arc::clone(&server);
    let task = tokio::spawn(async move { server_run.run().await });

    let rt_json = wait_runtime_json(&admin_addr).await;
    assert_eq!(rt_json["active_driver"], DRIVER);
    assert_eq!(rt_json["dispatch_policy"], "least_loaded");
    let listen_addr = rt_json["listen_address"].as_str().unwrap().to_string();
    let (host, port_str) = listen_addr.rsplit_once(':').unwrap();

    // Hold 16 concurrent client sessions open at once across 4 workers.
    let mut sessions = Vec::with_capacity(16);
    for _ in 0..16 {
        let dsn = format!("host={host} port={port_str} user=postgres dbname=benchdb");
        let (client, conn) = tokio_postgres::connect(&dsn, NoTls).await.unwrap();
        let conn_task = tokio::spawn(async move {
            let _ = conn.await;
        });
        let rows = client.simple_query("SELECT 42").await.unwrap();
        assert!(!rows.is_empty());
        sessions.push((client, conn_task));
    }

    let live_json = wait_runtime_json(&admin_addr).await;
    assert_eq!(
        live_json["worker_active_connections"],
        serde_json::json!([4, 4, 4, 4])
    );
    assert_eq!(
        live_json["worker_dispatched_connections"],
        serde_json::json!([4, 4, 4, 4])
    );

    drop(sessions);
    server.shutdown();
    tokio::time::timeout(Duration::from_secs(5), task)
        .await
        .expect("server shutdown timeout")
        .unwrap()
        .unwrap();
    let _ = stop_pg.send(());
}

/// The backend wants a password the proxy does not hold, so the connections
/// the clients logged in on are the only ones it can use. A client must get
/// one of them whichever worker it was released on: here one session holds a
/// connection in a transaction, and the third client, which shares a worker
/// with one of the other two, needs the one that is left.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tpc_clients_share_the_idle_connections_of_all_workers() {
    for (mode, tr_enabled) in [
        (RuntimeMode::ThreadPerCore, false),
        (RuntimeMode::ThreadPerCore, true),
        (RuntimeMode::WorkStealing, true),
    ] {
        clients_share_the_idle_connections(mode, tr_enabled).await;
    }
}

async fn clients_share_the_idle_connections(mode: RuntimeMode, tr_enabled: bool) {
    let (pg_port, logins, stop_pg) = start_mock_pg_backend(Some("s3cret")).await;
    let admin_port = free_loopback_port();
    let admin_addr = format!("127.0.0.1:{admin_port}");

    let mut cfg = ProxyConfig {
        listen_address: "127.0.0.1:0".into(),
        admin_address: admin_addr.clone(),
        tr_enabled,
        ..Default::default()
    };
    cfg.pool_mode.mode = PoolingMode::Transaction;
    cfg.pool_mode.max_pool_size = 2;
    cfg.runtime.mode = mode;
    cfg.runtime.workers = 2;
    cfg.runtime.pin_cores = false;
    cfg.add_node(&format!("127.0.0.1:{pg_port}"), "primary")
        .unwrap();
    cfg.validate().unwrap();

    let server = Arc::new(ProxyServer::new(cfg).unwrap());
    let server_run = Arc::clone(&server);
    let task = tokio::spawn(async move { server_run.run().await });
    let rt_json = wait_runtime_json(&admin_addr).await;
    let listen_addr = rt_json["listen_address"].as_str().unwrap().to_string();
    let (host, port) = listen_addr.rsplit_once(':').unwrap();

    let mut clients = Vec::new();
    for _ in 0..3 {
        let dsn =
            format!("host={host} port={port} user=postgres dbname={CLIENT_DB} password=s3cret");
        let (client, conn) = tokio_postgres::connect(&dsn, NoTls).await.unwrap();
        tokio::spawn(async move {
            let _ = conn.await;
        });
        // Released to the pool once it has served a statement.
        client.simple_query("SELECT 42").await.unwrap();
        clients.push(client);
    }
    wait_idle_pool_at_least(&admin_addr, 2).await;
    let active = &wait_runtime_json(&admin_addr).await["worker_active_connections"];
    let workers = active.as_array().unwrap().len();
    assert_eq!(
        workers,
        [0, 2][usize::from(mode == RuntimeMode::ThreadPerCore)]
    );
    assert_eq!(logins.load(Ordering::Relaxed), 3, "one login per client");

    for holder in 0..2 {
        clients[holder].simple_query("BEGIN").await.unwrap();
        for _ in 0..3 {
            wait_idle_pool_at_least(&admin_addr, 1).await;
            clients[2]
                .simple_query("SELECT 42")
                .await
                .unwrap_or_else(|e| panic!("while client {holder} holds a connection: {e:?}"));
        }
        clients[holder].simple_query("COMMIT").await.unwrap();
        wait_idle_pool_at_least(&admin_addr, 2).await;
    }
    assert_eq!(logins.load(Ordering::Relaxed), 3, "no further logins");

    // With both connections taken the third client cannot be served before
    // one of them is released. That is no fault of the backend: it stays in
    // rotation for the other clients.
    for holder in &clients[..2] {
        holder.simple_query("BEGIN").await.unwrap();
    }
    let third = clients[2].simple_query("SELECT 42");
    if tr_enabled {
        let release = async {
            tokio::time::sleep(Duration::from_millis(300)).await;
            clients[1].simple_query("COMMIT").await.unwrap();
        };
        let (served, ()) = tokio::join!(third, release);
        served.expect("nothing of it had run: it waits for a connection");
    } else {
        let refused = third.await.unwrap_err();
        let reason = refused.as_db_error().expect("an error reply").message();
        assert!(reason.contains("no credential"), "{reason}");
    }
    let nodes: serde_json::Value = reqwest::get(format!("http://{admin_addr}/nodes"))
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(nodes[0]["healthy"], true, "{nodes}");
    for holder in &clients[..2] {
        holder.simple_query("COMMIT").await.unwrap();
        holder.simple_query("SELECT 42").await.unwrap();
    }

    drop(clients);
    server.shutdown();
    tokio::time::timeout(Duration::from_secs(5), task)
        .await
        .expect("server shutdown timeout")
        .unwrap()
        .unwrap();
    let _ = stop_pg.send(());
}
