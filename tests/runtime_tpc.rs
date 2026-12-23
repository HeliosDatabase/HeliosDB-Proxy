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

async fn start_mock_pg_backend() -> (u16, Arc<AtomicUsize>, tokio::sync::oneshot::Sender<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let backend_conns = Arc::new(AtomicUsize::new(0));
    let conns_clone = Arc::clone(&backend_conns);
    let (stop_tx, mut stop_rx) = tokio::sync::oneshot::channel::<()>();

    tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = &mut stop_rx => break,
                res = listener.accept() => {
                    let Ok((mut stream, _)) = res else { break; };
                    conns_clone.fetch_add(1, Ordering::Relaxed);
                    tokio::spawn(async move {
                        let codec = ProtocolCodec::new();
                        let mut buf = BytesMut::with_capacity(4096);
                        let mut tmp = [0u8; 4096];

                        loop {
                            match codec.decode_startup(&mut buf) {
                                Ok(Some(StartupMessage::SSLRequest)) => {
                                    if stream.write_all(b"N").await.is_err() { return; }
                                }
                                Ok(Some(StartupMessage::Startup { .. })) => {
                                    if stream.write_all(&build_auth_ok_and_rfq()).await.is_err() { return; }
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

                            match msg.msg_type {
                                MessageType::Terminate => return,
                                MessageType::Query => {
                                    let sql = QueryMessage::parse(msg.payload)
                                        .map(|q| q.query)
                                        .unwrap_or_default();
                                    let upper = sql.trim().to_ascii_uppercase();
                                    let mut out = if upper.starts_with("DISCARD") || upper.starts_with("RESET") {
                                        CommandComplete { tag: upper }.encode().encode().to_vec()
                                    } else {
                                        build_int4_select_reply("val", 42, 0, true)
                                    };
                                    let mut rfq = BytesMut::new();
                                    rfq.put_u8(TransactionStatus::Idle.to_byte());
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
                                    rfq.put_u8(TransactionStatus::Idle.to_byte());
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
    (port, backend_conns, stop_tx)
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

#[test]
fn runtime_config_defaults_to_work_stealing_and_rejects_io_uring() {
    let cfg = ProxyConfig::default();
    assert_eq!(cfg.runtime.mode, RuntimeMode::WorkStealing);
    assert_eq!(cfg.runtime.driver, IoDriver::Auto);
    assert_eq!(cfg.runtime.metrics_flush_interval_ms, 100);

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
    let (pg_port, _backend_conns, stop_pg) = start_mock_pg_backend().await;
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
    assert_eq!(rt_json["active_driver"], "epoll");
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

    let stats_text = reqwest::get(format!("http://{admin_addr}/metrics"))
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(stats_text.contains("queries_processed"), "{stats_text}");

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
    let (pg_port, _backend_conns, stop_pg) = start_mock_pg_backend().await;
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
    assert_eq!(rt_json["active_driver"], "epoll");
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
