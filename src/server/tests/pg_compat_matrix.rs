//! Compatibility matrix unit and wire-mock tests covering all 8 PostgreSQL-compatible
//! database profiles:
//!   1. PostgreSQL 14–18 (Protocol v3.2, variable 32B cancel keys, GSSENCRequest, v3.2->v3.0 fallback, uuidv7)
//!   2. HeliosDB-Nano / Lite / Full (`hdb_*` capture + stripping, `HD001`-`HD003` circuit exemption)
//!   3. CockroachDB (multi-writer routing, 4-col `SHOW ALL`, startup SERIALIZABLE, `SET CLUSTER`, `USE`, stats-free/u64 catalog)
//!   4. YugabyteDB (`yb_*` exclusions, LSN `UnsupportedTracker` suppression)
//!   5. Citus (`role = "coordinator"` multi-writer, `citus_*` exclusions)
//!   6. AWS Aurora / Limitless (`role = "router"`, `aurora_*`, `pg_last_xact_replay_timestamp()` lag fallback)
//!   7. Neon / PgBouncer / Supavisor (`tls_sni`, case-insensitive `options` identity, `DISCARD ALL` -> `RESET ALL; DEALLOCATE ALL`)
//!   8. Generic 2-column `SHOW ALL` PG-wire engines (`(variable, value)`, partial catalog survival)

use super::scripted_pg::{startup_bytes_with_params, wire};
use super::*;
#[cfg(any(feature = "schema-routing", feature = "graphql-gateway"))]
use crate::catalog::{discover_catalog, CatalogParts, CatalogScope, RelationKinds};
#[cfg(any(feature = "query-cache", feature = "edge-proxy"))]
use crate::catalog::{resolve_relation_dependencies, RESOLVER_COLUMNS, RESOLVER_TAG};
use crate::config::{NodeRole, ProxyConfig, Strategy};
use crate::protocol::{
    build_negotiate_protocol_version_frame, parse_shard_error_frame, CancelKeyData, ProtocolCodec,
    StartupPacket, PG_GSSENC_REQUEST_CODE, PG_PROTOCOL_V3_0, PG_PROTOCOL_V3_2,
};
use crate::routing_snapshot::{Authority, NodeFacts, RoutingSnapshot};
#[cfg(any(
    feature = "query-cache",
    feature = "edge-proxy",
    feature = "wasm-plugins"
))]
use crate::sql_text::{names_system_catalog, VolatileScan};
use std::sync::atomic::AtomicUsize;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

#[cfg(any(
    feature = "pool-modes",
    feature = "schema-routing",
    feature = "graphql-gateway"
))]
async fn read_simple_query(p: &mut TcpStream) -> String {
    let mut hdr = [0u8; 5];
    p.read_exact(&mut hdr).await.unwrap();
    let len = u32::from_be_bytes(hdr[1..].try_into().unwrap()) as usize;
    let mut body = vec![0u8; len - 4];
    p.read_exact(&mut body).await.unwrap();
    String::from_utf8_lossy(&body[..body.len() - 1]).into_owned()
}

fn startup_packet_bytes(version: u32, params: &[(&str, &str)]) -> Vec<u8> {
    let mut body = Vec::new();
    body.extend_from_slice(&version.to_be_bytes());
    for &(k, v) in params {
        body.extend_from_slice(k.as_bytes());
        body.push(0);
        body.extend_from_slice(v.as_bytes());
        body.push(0);
    }
    body.push(0);
    let mut pkt = ((body.len() + 4) as u32).to_be_bytes().to_vec();
    pkt.extend_from_slice(&body);
    pkt
}

fn param_status_frame(name: &str, value: &str) -> Vec<u8> {
    let mut body = Vec::with_capacity(name.len() + value.len() + 2);
    body.extend_from_slice(name.as_bytes());
    body.push(0);
    body.extend_from_slice(value.as_bytes());
    body.push(0);
    wire(b'S', &body)
}

fn error_frame(sqlstate: &str, msg: &str) -> Vec<u8> {
    let mut body = Vec::new();
    body.extend_from_slice(b"SERROR\0C");
    body.extend_from_slice(sqlstate.as_bytes());
    body.extend_from_slice(b"\0M");
    body.extend_from_slice(msg.as_bytes());
    body.extend_from_slice(b"\0\0");
    wire(b'E', &body)
}

fn single_text_result(col: &str, val: Option<&str>, ready: u8) -> Vec<u8> {
    let mut rd = 1i16.to_be_bytes().to_vec();
    rd.extend_from_slice(col.as_bytes());
    rd.push(0);
    rd.extend_from_slice(&0i32.to_be_bytes());
    rd.extend_from_slice(&0i16.to_be_bytes());
    rd.extend_from_slice(&25i32.to_be_bytes());
    rd.extend_from_slice(&(-1i16).to_be_bytes());
    rd.extend_from_slice(&(-1i32).to_be_bytes());
    rd.extend_from_slice(&0i16.to_be_bytes());

    let mut out = wire(b'T', &rd);
    if let Some(v) = val {
        let mut dr = 1i16.to_be_bytes().to_vec();
        dr.extend_from_slice(&(v.len() as i32).to_be_bytes());
        dr.extend_from_slice(v.as_bytes());
        out.extend_from_slice(&wire(b'D', &dr));
        out.extend_from_slice(&wire(b'C', b"SELECT 1\0"));
    } else {
        let mut dr = 1i16.to_be_bytes().to_vec();
        dr.extend_from_slice(&(-1i32).to_be_bytes());
        out.extend_from_slice(&wire(b'D', &dr));
        out.extend_from_slice(&wire(b'C', b"SELECT 1\0"));
    }
    out.extend_from_slice(&wire(b'Z', &[ready]));
    out
}

#[cfg(any(
    feature = "schema-routing",
    feature = "graphql-gateway",
    feature = "query-cache",
    feature = "edge-proxy"
))]
fn text_rows_frames(cols: &[(&str, u32)], rows: &[Vec<Option<&str>>], tag: &[u8]) -> Vec<u8> {
    let mut rd = (cols.len() as i16).to_be_bytes().to_vec();
    for &(name, oid) in cols {
        rd.extend_from_slice(name.as_bytes());
        rd.push(0);
        rd.extend_from_slice(&0i32.to_be_bytes());
        rd.extend_from_slice(&0i16.to_be_bytes());
        rd.extend_from_slice(&oid.to_be_bytes());
        rd.extend_from_slice(&(-1i16).to_be_bytes());
        rd.extend_from_slice(&(-1i32).to_be_bytes());
        rd.extend_from_slice(&0i16.to_be_bytes());
    }
    let mut out = wire(b'T', &rd);
    for r in rows {
        let mut dr = (r.len() as i16).to_be_bytes().to_vec();
        for cell in r {
            match cell {
                Some(s) => {
                    dr.extend_from_slice(&(s.len() as i32).to_be_bytes());
                    dr.extend_from_slice(s.as_bytes());
                }
                None => dr.extend_from_slice(&(-1i32).to_be_bytes()),
            }
        }
        out.extend_from_slice(&wire(b'D', &dr));
    }
    out.extend_from_slice(&wire(b'C', tag));
    out
}

// =========================================================================
// 1. PostgreSQL 18 (Protocol v3.2, 32B cancel key, GSSENCRequest, v3.2->v3.0)
// =========================================================================

#[tokio::test]
async fn pg18_v32_gssenc_cancel_and_auto_downgrade() {
    // 1a. Proxy answers GSSENCRequest with 'N', completes PG v3.2 startup, forwards
    //     32-byte BackendKeyData, routes a 32-byte CancelRequest, and forwards query.
    let cancel_seen = Arc::new(tokio::sync::Notify::new());
    let cancel_seen_srv = Arc::clone(&cancel_seen);
    let secret_32 = [0x5Au8; 32];
    let backend_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let backend_addr = backend_listener.local_addr().unwrap();

    tokio::spawn(async move {
        let mut accepted = 0u32;
        while let Ok((mut sock, _)) = backend_listener.accept().await {
            accepted += 1;
            let notify = Arc::clone(&cancel_seen_srv);
            tokio::spawn(async move {
                let mut len_buf = [0u8; 4];
                if sock.read_exact(&mut len_buf).await.is_err() {
                    return;
                }
                let len = u32::from_be_bytes(len_buf) as usize;
                let mut body = vec![0u8; len - 4];
                sock.read_exact(&mut body).await.unwrap();
                let mut full = bytes::BytesMut::from(&len_buf[..]);
                full.extend_from_slice(&body);
                match ProtocolCodec::new()
                    .decode_startup_packet(&mut full)
                    .unwrap()
                    .unwrap()
                {
                    StartupPacket::CancelRequest(key) => {
                        assert_eq!(key.pid, 4242);
                        assert_eq!(key.secret.to_vec(), secret_32);
                        notify.notify_one();
                        return;
                    }
                    StartupPacket::Startup {
                        protocol_version,
                        params,
                    } => {
                        assert_eq!(protocol_version, PG_PROTOCOL_V3_2);
                        assert!(params.contains_key("_pq_.custom"));
                    }
                    other => panic!("unexpected startup packet on backend #{accepted}: {other:?}"),
                }
                let mut k_body = 4242u32.to_be_bytes().to_vec();
                k_body.extend_from_slice(&secret_32);
                let mut hello =
                    build_negotiate_protocol_version_frame(PG_PROTOCOL_V3_2, &["_pq_.custom"]);
                hello.extend_from_slice(&wire(b'R', &[0, 0, 0, 0]));
                hello.extend_from_slice(&param_status_frame("server_version", "18.4"));
                hello.extend_from_slice(&wire(b'K', &k_body));
                hello.extend_from_slice(&wire(b'Z', b"I"));
                sock.write_all(&hello).await.unwrap();

                let mut hdr = [0u8; 5];
                if sock.read_exact(&mut hdr).await.is_ok() && hdr[0] == b'Q' {
                    let qlen = u32::from_be_bytes(hdr[1..].try_into().unwrap()) as usize;
                    let mut qbody = vec![0u8; qlen - 4];
                    sock.read_exact(&mut qbody).await.unwrap();
                    sock.write_all(&single_text_result("id", Some("ok"), b'I'))
                        .await
                        .unwrap();
                }
            });
        }
    });

    let mut cfg = test_config();
    cfg.nodes.clear();
    cfg.add_node(&backend_addr.to_string(), "primary").unwrap();
    cfg.pool.backend_protocol_version = "3.2".to_string();
    let server = ProxyServer::new(cfg.clone()).unwrap();

    // Client sends GSSENCRequest -> receives 'N' -> sends v3.2 Startup -> gets NegotiateProtocolVersion + K(32B).
    let (proxy_s, mut client_s) = pair().await;
    let peer = proxy_s.peer_addr().unwrap();
    let _task = tokio::spawn(ProxyServer::handle_client(
        proxy_s,
        peer,
        server.state.clone(),
        Arc::new(cfg.clone()),
        server.shutdown_tx.clone(),
    ));
    let mut gss = 8u32.to_be_bytes().to_vec();
    gss.extend_from_slice(&PG_GSSENC_REQUEST_CODE.to_be_bytes());
    client_s.write_all(&gss).await.unwrap();
    let mut gss_reply = [0u8; 1];
    client_s.read_exact(&mut gss_reply).await.unwrap();
    assert_eq!(&gss_reply, b"N");

    client_s
        .write_all(&startup_packet_bytes(
            PG_PROTOCOL_V3_2,
            &[("user", "app"), ("database", "app"), ("_pq_.custom", "1")],
        ))
        .await
        .unwrap();

    let mut saw_negotiate = false;
    let mut relayed_key: Option<CancelKeyData> = None;
    loop {
        let mut hdr = [0u8; 5];
        client_s.read_exact(&mut hdr).await.unwrap();
        let len = u32::from_be_bytes(hdr[1..].try_into().unwrap()) as usize;
        let mut body = vec![0u8; len - 4];
        client_s.read_exact(&mut body).await.unwrap();
        match hdr[0] {
            b'v' => saw_negotiate = true,
            b'K' => relayed_key = CancelKeyData::parse_backend_key_data(&body),
            b'Z' => break,
            _ => {}
        }
    }
    assert!(saw_negotiate);
    let key = relayed_key.expect("32-byte cancel key relayed");
    assert_eq!(key.pid, 4242);
    assert_eq!(key.secret.to_vec(), secret_32);

    // Send a 32-byte CancelRequest over a second client socket to proxy.
    let (proxy_cancel, mut cancel_client) = pair().await;
    let cancel_peer = proxy_cancel.peer_addr().unwrap();
    let _cancel_task = tokio::spawn(ProxyServer::handle_client(
        proxy_cancel,
        cancel_peer,
        server.state.clone(),
        Arc::new(cfg.clone()),
        server.shutdown_tx.clone(),
    ));
    let mut cancel_pkt = ((4 + 4 + 4 + 32) as u32).to_be_bytes().to_vec();
    cancel_pkt.extend_from_slice(&80877102u32.to_be_bytes());
    cancel_pkt.extend_from_slice(&key.pid.to_be_bytes());
    cancel_pkt.extend_from_slice(&key.secret.to_vec());
    cancel_client.write_all(&cancel_pkt).await.unwrap();
    tokio::time::timeout(Duration::from_secs(3), cancel_seen.notified())
        .await
        .expect("32-byte cancel request reached backend");

    // 1b. Automatic v3.2 -> v3.0 downgrade when backend returns 0A000 for v3.2 startup.
    let v30_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let v30_addr = v30_listener.local_addr().unwrap();
    let versions_seen = Arc::new(std::sync::Mutex::new(Vec::new()));
    let versions_seen_srv = Arc::clone(&versions_seen);
    tokio::spawn(async move {
        while let Ok((mut sock, _)) = v30_listener.accept().await {
            let log = Arc::clone(&versions_seen_srv);
            tokio::spawn(async move {
                let mut len_buf = [0u8; 4];
                if sock.read_exact(&mut len_buf).await.is_err() {
                    return;
                }
                let len = u32::from_be_bytes(len_buf) as usize;
                let mut body = vec![0u8; len - 4];
                sock.read_exact(&mut body).await.unwrap();
                let ver = u32::from_be_bytes(body[..4].try_into().unwrap());
                log.lock().unwrap().push(ver);
                if ver == PG_PROTOCOL_V3_2 {
                    sock.write_all(&error_frame("0A000", "unsupported frontend protocol 3.2"))
                        .await
                        .unwrap();
                    return;
                }
                let hello = [
                    wire(b'R', &[0, 0, 0, 0]),
                    wire(b'K', &[0, 0, 0, 7, 0, 0, 0, 9]),
                    wire(b'Z', b"I"),
                ]
                .concat();
                sock.write_all(&hello).await.unwrap();
            });
        }
    });
    let mut cfg_downgrade = test_config();
    cfg_downgrade.nodes.clear();
    cfg_downgrade
        .add_node(&v30_addr.to_string(), "primary")
        .unwrap();
    cfg_downgrade.pool.backend_protocol_version = "3.2".to_string();
    let server_dg = ProxyServer::new(cfg_downgrade.clone()).unwrap();
    let (proxy_dg, mut client_dg) = pair().await;
    let peer_dg = proxy_dg.peer_addr().unwrap();
    let _task_dg = tokio::spawn(ProxyServer::handle_client(
        proxy_dg,
        peer_dg,
        server_dg.state.clone(),
        Arc::new(cfg_downgrade.clone()),
        server_dg.shutdown_tx.clone(),
    ));
    client_dg
        .write_all(&startup_packet_bytes(
            PG_PROTOCOL_V3_2,
            &[("user", "app"), ("database", "app")],
        ))
        .await
        .unwrap();
    loop {
        let mut hdr = [0u8; 5];
        client_dg.read_exact(&mut hdr).await.unwrap();
        let len = u32::from_be_bytes(hdr[1..].try_into().unwrap()) as usize;
        let mut body = vec![0u8; len - 4];
        client_dg.read_exact(&mut body).await.unwrap();
        if hdr[0] == b'Z' {
            assert_eq!(body, b"I");
            break;
        }
    }
    let recorded = versions_seen.lock().unwrap().clone();
    assert_eq!(recorded, vec![PG_PROTOCOL_V3_2, PG_PROTOCOL_V3_0]);

    // 1c. PG 18 uuid functions are treated as volatile and bypass result caches.
    #[cfg(any(
        feature = "query-cache",
        feature = "edge-proxy",
        feature = "wasm-plugins"
    ))]
    {
        assert!(VolatileScan::builtin().refuses("SELECT uuidv7()"));
        assert!(VolatileScan::builtin().refuses("SELECT UUIDV4()"));
    }
}

// =========================================================================
// 2. HeliosDB (`hdb_*` capture, client filter, `HD001`-`HD003` circuit exempt)
// =========================================================================

#[tokio::test]
async fn heliosdb_hdb_params_and_hd001_shard_errors() {
    let backend = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let baddr = backend.local_addr().unwrap();
    tokio::spawn(async move {
        while let Ok((mut sock, _)) = backend.accept().await {
            tokio::spawn(async move {
                let mut len_buf = [0u8; 4];
                if sock.read_exact(&mut len_buf).await.is_err() {
                    return;
                }
                let len = u32::from_be_bytes(len_buf) as usize;
                let mut body = vec![0u8; len - 4];
                sock.read_exact(&mut body).await.unwrap();
                let mut hello = wire(b'R', &[0, 0, 0, 0]);
                hello.extend_from_slice(&param_status_frame(
                    "server_version",
                    "16.0 (HeliosDB Nano 5.0.0)",
                ));
                hello.extend_from_slice(&param_status_frame("hdb_shard_id", "shard-03"));
                hello.extend_from_slice(&param_status_frame("hdb_shard_epoch", "19"));
                hello.extend_from_slice(&param_status_frame("hdb_node_id", "nano-a"));
                hello.extend_from_slice(&wire(b'Z', b"I"));
                sock.write_all(&hello).await.unwrap();

                let mut hdr = [0u8; 5];
                while sock.read_exact(&mut hdr).await.is_ok() {
                    if hdr[0] == b'X' {
                        break;
                    }
                    let qlen = u32::from_be_bytes(hdr[1..].try_into().unwrap()) as usize;
                    let mut qbody = vec![0u8; qlen - 4];
                    sock.read_exact(&mut qbody).await.unwrap();
                    let mut resp = error_frame("HD001", "stale shard epoch 19");
                    resp.extend_from_slice(&wire(b'Z', b"I"));
                    sock.write_all(&resp).await.unwrap();
                }
            });
        }
    });

    // 2a. forward_hdb_params = false strips hdb_* from client but captures them into shard_nodes,
    //     and HD001 increments shard_routing_errors without tripping circuit breaker.
    let mut cfg = test_config();
    cfg.nodes.clear();
    cfg.add_node(&baddr.to_string(), "primary").unwrap();
    cfg.pool.forward_hdb_params = false;
    #[cfg(feature = "circuit-breaker")]
    {
        cfg.circuit_breaker.enabled = true;
        cfg.circuit_breaker.failure_threshold = 1;
        cfg.circuit_breaker.trip_on_sqlstates = vec!["HD001".to_string(), "XX000".to_string()];
    }
    let server = ProxyServer::new(cfg.clone()).unwrap();

    let (proxy_s, mut client_s) = pair().await;
    let peer = proxy_s.peer_addr().unwrap();
    let _task = tokio::spawn(ProxyServer::handle_client(
        proxy_s,
        peer,
        server.state.clone(),
        Arc::new(cfg.clone()),
        server.shutdown_tx.clone(),
    ));
    client_s
        .write_all(&startup_bytes_with_params(&[
            ("user", "app"),
            ("database", "app"),
        ]))
        .await
        .unwrap();
    let mut relayed_params = Vec::new();
    loop {
        let mut hdr = [0u8; 5];
        client_s.read_exact(&mut hdr).await.unwrap();
        let len = u32::from_be_bytes(hdr[1..].try_into().unwrap()) as usize;
        let mut body = vec![0u8; len - 4];
        client_s.read_exact(&mut body).await.unwrap();
        if hdr[0] == b'S' {
            let name_end = body.iter().position(|&b| b == 0).unwrap();
            relayed_params.push(String::from_utf8_lossy(&body[..name_end]).into_owned());
        }
        if hdr[0] == b'Z' {
            break;
        }
    }
    assert!(relayed_params.iter().any(|p| p == "server_version"));
    assert!(
        !relayed_params.iter().any(|p| p.starts_with("hdb_")),
        "hdb_* must be stripped when forward_hdb_params = false: {relayed_params:?}"
    );

    let ident = server
        .state
        .metrics
        .policy
        .shard_nodes
        .get(&baddr.to_string())
        .expect("shard identity recorded");
    assert_eq!(ident.shard_id.as_deref(), Some("shard-03"));
    assert_eq!(ident.shard_epoch.as_deref(), Some("19"));
    assert_eq!(ident.node_id.as_deref(), Some("nano-a"));
    assert_eq!(
        ident.server_version.as_deref(),
        Some("16.0 (HeliosDB Nano 5.0.0)")
    );
    drop(ident);

    // Query returning HD001 increments shard_routing_errors and keeps circuit closed.
    let q = crate::protocol::QueryMessage {
        query: "SELECT 1".to_string(),
    }
    .encode();
    client_s.write_all(&q.encode()).await.unwrap();
    loop {
        let mut hdr = [0u8; 5];
        client_s.read_exact(&mut hdr).await.unwrap();
        let len = u32::from_be_bytes(hdr[1..].try_into().unwrap()) as usize;
        let mut body = vec![0u8; len - 4];
        client_s.read_exact(&mut body).await.unwrap();
        if hdr[0] == b'Z' {
            break;
        }
    }
    assert_eq!(
        server
            .state
            .metrics
            .policy
            .shard_routing_errors
            .load(Ordering::Relaxed),
        1
    );
    #[cfg(feature = "circuit-breaker")]
    {
        assert!(!ProxyServer::circuit_is_open(
            &server.state,
            &baddr.to_string()
        ));
        let sess = ClientSession::new_for_test();
        ProxyServer::response_note_start(&sess);
        ProxyServer::note_error_frame(&sess, &error_frame("HD002", "routing movement"));
        let note = ProxyServer::response_note_take(&sess);
        ProxyServer::circuit_record_response(&server.state, &baddr.to_string(), &note);
        assert!(
            !ProxyServer::circuit_is_open(&server.state, &baddr.to_string()),
            "HD002 must never trip circuit breaker even when listed in trip_on_sqlstates"
        );
    }

    #[cfg(any(
        feature = "query-cache",
        feature = "edge-proxy",
        feature = "wasm-plugins"
    ))]
    assert!(names_system_catalog(b"SELECT * FROM hdb_shards"));
    assert!(parse_shard_error_frame(&error_frame("HD003", "moved")).is_some());

    // 2b. forward_hdb_params = true relays hdb_* ParameterStatus frames intact.
    let mut cfg_fwd = cfg;
    cfg_fwd.pool.forward_hdb_params = true;
    let server_fwd = ProxyServer::new(cfg_fwd.clone()).unwrap();
    let (proxy_s2, mut client_s2) = pair().await;
    let peer2 = proxy_s2.peer_addr().unwrap();
    let _task2 = tokio::spawn(ProxyServer::handle_client(
        proxy_s2,
        peer2,
        server_fwd.state.clone(),
        Arc::new(cfg_fwd.clone()),
        server_fwd.shutdown_tx.clone(),
    ));
    client_s2
        .write_all(&startup_bytes_with_params(&[
            ("user", "app"),
            ("database", "app"),
        ]))
        .await
        .unwrap();
    let mut relayed_fwd = Vec::new();
    loop {
        let mut hdr = [0u8; 5];
        client_s2.read_exact(&mut hdr).await.unwrap();
        let len = u32::from_be_bytes(hdr[1..].try_into().unwrap()) as usize;
        let mut body = vec![0u8; len - 4];
        client_s2.read_exact(&mut body).await.unwrap();
        if hdr[0] == b'S' {
            let name_end = body.iter().position(|&b| b == 0).unwrap();
            relayed_fwd.push(String::from_utf8_lossy(&body[..name_end]).into_owned());
        }
        if hdr[0] == b'Z' {
            break;
        }
    }
    assert!(relayed_fwd.iter().any(|p| p == "hdb_shard_id"));
}

// =========================================================================
// 3. CockroachDB (multi-writer, 4-col SHOW ALL, SERIALIZABLE, SET CLUSTER, USE, catalog)
// =========================================================================

#[tokio::test]
async fn cockroachdb_multi_writer_session_and_catalog_compat() {
    // 3a. Multi-writer TOML + RoundRobin write distribution + snapshot + home_moved stability.
    let toml_cfg = r#"
listen_address = "127.0.0.1:0"
[topology]
multi_writer = true
[load_balancer]
read_strategy = "least_connections"
write_strategy = "round_robin"
[[nodes]]
host = "127.0.0.1"
port = 26257
role = "multi_writer"
[[nodes]]
host = "127.0.0.2"
port = 26257
role = "multi_writer"
"#;
    let cfg: ProxyConfig = toml::from_str(toml_cfg).unwrap();
    assert!(cfg.is_multi_writer());
    assert_eq!(cfg.effective_write_strategy(), Strategy::RoundRobin);
    assert!(cfg
        .nodes
        .iter()
        .all(|n| n.role == NodeRole::Primary && n.multi_writer));
    let server = ProxyServer::new(cfg.clone()).unwrap();
    let p1 = ProxyServer::pick_multi_writer_node(&server.state, &cfg).unwrap();
    let p2 = ProxyServer::pick_multi_writer_node(&server.state, &cfg).unwrap();
    assert_ne!(p1, p2, "multi-writer round_robin should rotate writers");

    let now = std::time::Instant::now();
    let facts = vec![
        NodeFacts {
            address: "127.0.0.1:26257",
            role: NodeRole::Primary,
            enabled: true,
            healthy: true,
            weight: 100,
            latency_ms: 1.0,
            lag_bytes: None,
            primary_lsn: None,
            replay_lsn: None,
        },
        NodeFacts {
            address: "127.0.0.2:26257",
            role: NodeRole::Primary,
            enabled: true,
            healthy: true,
            weight: 100,
            latency_ms: 1.5,
            lag_bytes: None,
            primary_lsn: None,
            replay_lsn: None,
        },
    ];
    let writers = vec!["127.0.0.1:26257".to_string(), "127.0.0.2:26257".to_string()];
    let snap = RoutingSnapshot::build_multi_writer(
        &facts,
        Authority::Provider {
            leader: Some("127.0.0.1:26257"),
            epoch: 3,
            lease: Some(Duration::from_secs(10)),
        },
        Some(&writers),
        now,
    );
    assert!(snap.multi_writer);
    assert_eq!(
        snap.write_targets(now),
        vec!["127.0.0.1:26257", "127.0.0.2:26257"]
    );

    // 3b. Startup crdb_version + SERIALIZABLE isolation: allows standby reads on CRDB
    //     while blocking hot-standby offload on standard PG, and marks snapshot sensitive.
    let session = ClientSession::new_for_test();
    ProxyServer::note_session_parameter_status(
        &session,
        &param_status_frame("default_transaction_isolation", "serializable"),
    );
    let tr = super::tr::TrSession::new(crate::config::TrMode::Transaction);
    assert!(ProxyServer::standby_blocked_by_serializable(&session, &tr));
    assert!(ProxyServer::tr_session_snapshot_sensitive(
        &session,
        "SELECT * FROM accounts",
        &tr.gucs
    ));
    ProxyServer::note_session_parameter_status(
        &session,
        &param_status_frame("crdb_version", "CockroachDB CCL v24.1.0"),
    );
    assert!(!ProxyServer::standby_blocked_by_serializable(&session, &tr));

    // 3c. SET CLUSTER SETTING & USE <db> classification.
    assert!(ProxyServer::is_write_query(
        "SET CLUSTER SETTING kv.closed_timestamp.target_duration = '1s'"
    ));
    assert_eq!(
        ProxyServer::tr_session_level(
            "SET CLUSTER SETTING kv.closed_timestamp.target_duration = '1s'"
        ),
        Some(false)
    );
    assert!(ProxyServer::is_write_query("USE analytics"));
    assert_eq!(
        ProxyServer::tr_bound(b"USE analytics"),
        crate::server::Bound::Untracked
    );
    assert_eq!(
        super::session_bound::text_effect("USE analytics").sets,
        super::session_bound::SETTINGS
    );

    // 3d. CockroachDB 4-column SHOW ALL (`variable, value, setting_type, description` w/ NULLs).
    #[cfg(any(feature = "query-cache", feature = "edge-proxy"))]
    {
        let crdb_show = [text_rows_frames(
            &[
                ("variable", 25),
                ("value", 25),
                ("setting_type", 25),
                ("description", 25),
            ],
            &[
                vec![Some("client_encoding"), Some("utf8"), Some("s"), None],
                vec![
                    Some("crdb_version"),
                    Some("CockroachDB v24.1"),
                    Some("s"),
                    Some("CockroachDB version"),
                ],
                vec![Some("DateStyle"), Some("ISO"), Some("s"), None],
                vec![Some("search_path"), Some("public"), Some("s"), None],
                vec![
                    Some("standard_conforming_strings"),
                    Some("on"),
                    Some("s"),
                    None,
                ],
                vec![Some("TimeZone"), Some("UTC"), Some("s"), None],
            ],
            b"SHOW ALL\0",
        )]
        .concat();
        assert!(
            super::cache_scope::prove_show_all_for_test(&crdb_show, &[7u8; 32], "crdb:26257")
                .is_some(),
            "4-column CockroachDB SHOW ALL should prove cache scope"
        );
    }

    // 3e. Temporal queries, unique_rowid(), and crdb_internal catalog exclusion.
    #[cfg(any(
        feature = "query-cache",
        feature = "edge-proxy",
        feature = "wasm-plugins"
    ))]
    {
        assert!(VolatileScan::builtin().refuses("SELECT * FROM kv AS   OF\nSYSTEM\tTIME '-10s'"));
        assert!(VolatileScan::builtin().refuses("SELECT unique_rowid()"));
        assert!(names_system_catalog(b"SELECT * FROM crdb_internal.tables"));
        assert!(!VolatileScan::builtin().refuses("SELECT system_id FROM accounts"));
    }

    // 3f. Stats-free discover_catalog fallback + generate_subscripts FK + u64 OID in deps.
    #[cfg(any(feature = "schema-routing", feature = "graphql-gateway"))]
    {
        let (c_stream, mut peer) = pair().await;
        let mut client = crate::backend::BackendClient::from_tcp_for_test(c_stream);
        let srv = tokio::spawn(async move {
            let q0 = read_simple_query(&mut peer).await;
            assert!(q0.contains("REPEATABLE READ"));
            peer.write_all(&[wire(b'C', b"BEGIN\0"), wire(b'Z', b"T")].concat())
                .await
                .unwrap();

            let q1 = read_simple_query(&mut peer).await;
            assert!(q1.contains("pg_stat_all_tables"));
            peer.write_all(
                &[
                    error_frame(
                        "42P01",
                        "relation \"pg_catalog.pg_stat_all_tables\" does not exist",
                    ),
                    wire(b'Z', b"E"),
                ]
                .concat(),
            )
            .await
            .unwrap();

            let q_rb = read_simple_query(&mut peer).await;
            assert_eq!(q_rb, "ROLLBACK");
            peer.write_all(&[wire(b'C', b"ROLLBACK\0"), wire(b'Z', b"I")].concat())
                .await
                .unwrap();

            let q_b2 = read_simple_query(&mut peer).await;
            assert!(q_b2.contains("REPEATABLE READ"));
            peer.write_all(&[wire(b'C', b"BEGIN\0"), wire(b'Z', b"T")].concat())
                .await
                .unwrap();

            let q1_retry = read_simple_query(&mut peer).await;
            assert!(!q1_retry.contains("pg_stat_all_tables"));
            assert!(q1_retry.contains("crdb_internal"));
            let mut r1 = text_rows_frames(
                &[
                    ("oid", 25),
                    ("nspname", 25),
                    ("relname", 25),
                    ("relkind", 25),
                    ("est_rows", 25),
                    ("seq_scans", 25),
                    ("idx_scans", 25),
                    ("writes", 25),
                ],
                &[vec![
                    Some("104"),
                    Some("public"),
                    Some("orders"),
                    Some("r"),
                    Some("0"),
                    Some("0"),
                    Some("0"),
                    Some("0"),
                ]],
                b"SELECT 1\0",
            );
            r1.extend_from_slice(&wire(b'Z', b"T"));
            peer.write_all(&r1).await.unwrap();

            let q_fk = read_simple_query(&mut peer).await;
            assert!(q_fk.contains("generate_subscripts(con.conkey, 1)"));
            let mut r_fk = text_rows_frames(
                &[
                    ("oid", 25),
                    ("conname", 25),
                    ("ord", 25),
                    ("attname", 25),
                    ("ref_nspname", 25),
                    ("ref_relname", 25),
                    ("ref_attname", 25),
                ],
                &[],
                b"SELECT 0\0",
            );
            r_fk.extend_from_slice(&wire(b'Z', b"T"));
            peer.write_all(&r_fk).await.unwrap();

            let q_commit = read_simple_query(&mut peer).await;
            assert_eq!(q_commit, "COMMIT");
            peer.write_all(&[wire(b'C', b"COMMIT\0"), wire(b'Z', b"I")].concat())
                .await
                .unwrap();
        });
        let snap = discover_catalog(
            &mut client,
            CatalogScope::Schemas(&[]),
            RelationKinds::Stored,
            CatalogParts {
                columns: false,
                indexes: false,
                foreign_keys: true,
            },
            16,
        )
        .await
        .expect("stats-free fallback succeeds");
        srv.await.unwrap();
        assert_eq!(snap.tables.len(), 1);
        assert_eq!(snap.tables[0].name, "orders");
    }

    // 3g. 64-bit OID + schema-based filter in catalog::deps.
    #[cfg(any(feature = "query-cache", feature = "edge-proxy"))]
    {
        let (c_dep, mut p_dep) = pair().await;
        let mut dep_client = crate::backend::BackendClient::from_tcp_for_test(c_dep);
        tokio::spawn(async move {
            let mut hdr = [0u8; 5];
            p_dep.read_exact(&mut hdr).await.unwrap();
            let len = u32::from_be_bytes(hdr[1..].try_into().unwrap()) as usize;
            let mut body = vec![0u8; len - 4];
            p_dep.read_exact(&mut body).await.unwrap();
            let sql = String::from_utf8_lossy(&body[..body.len() - 1]);
            assert!(sql.starts_with(RESOLVER_TAG));
            assert!(sql.contains("crdb_internal"));
            assert!(!sql.contains("c.oid < "));
            let cols: Vec<(&str, u32)> = RESOLVER_COLUMNS.to_vec();
            let mut out = text_rows_frames(
                &cols,
                &[vec![
                    Some("1"),
                    Some("orders"),
                    Some("900000000000000001"), // > u32::MAX (CockroachDB u64 OID)
                    Some("r"),
                    Some("f"),
                    Some("{orders}"),
                    None,
                ]],
                b"SELECT 1\0",
            );
            out.extend_from_slice(&wire(b'Z', b"I"));
            p_dep.write_all(&out).await.unwrap();
        });
        let deps = resolve_relation_dependencies(&mut dep_client, &["orders".to_string()])
            .await
            .expect("u64 OID parses cleanly");
        assert_eq!(&*deps[0].deps, &["orders"]);
    }
}

// =========================================================================
// 4–6. YugabyteDB, Citus, and AWS Aurora / Limitless
// =========================================================================

#[tokio::test]
async fn yugabyte_citus_and_aurora_compat_and_lag_fallbacks() {
    // Catalog & volatile exclusions across YugabyteDB, Citus, Aurora.
    #[cfg(any(
        feature = "query-cache",
        feature = "edge-proxy",
        feature = "wasm-plugins"
    ))]
    {
        assert!(names_system_catalog(b"SELECT * FROM yb_catalog.tables"));
        assert!(VolatileScan::builtin().refuses("SELECT yb_server_region()"));
        assert!(names_system_catalog(b"SELECT * FROM citus_shards"));
        assert!(names_system_catalog(
            b"SELECT * FROM aurora_stat_activity()"
        ));
        assert!(VolatileScan::builtin().refuses("SELECT aurora_replica_status()"));
    }

    // Coordinator and router roles deserialize to NodeRole::Primary + multi_writer = true.
    let citus_toml = r#"
listen_address = "127.0.0.1:0"
[[nodes]]
host = "c0.citus.internal"
role = "coordinator"
[[nodes]]
host = "c1.citus.internal"
role = "coordinator"
"#;
    let citus_cfg: ProxyConfig = toml::from_str(citus_toml).unwrap();
    assert!(citus_cfg.is_multi_writer());
    assert!(citus_cfg
        .nodes
        .iter()
        .all(|n| n.role == NodeRole::Primary && n.multi_writer));

    let aurora_toml = r#"
listen_address = "127.0.0.1:0"
[[nodes]]
host = "r0.limitless.amazonaws.com"
role = "router"
[[nodes]]
host = "r1.limitless.amazonaws.com"
role = "router"
"#;
    let aurora_cfg: ProxyConfig = toml::from_str(aurora_toml).unwrap();
    assert!(aurora_cfg.is_multi_writer());
    assert_eq!(aurora_cfg.nodes[0].role, NodeRole::Primary);

    // 4a. LSN UnsupportedTracker suppression (YugabyteDB) & Aurora replay timestamp lag fallback.
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let lsn_queries = Arc::new(AtomicUsize::new(0));
    let ts_queries = Arc::new(AtomicUsize::new(0));
    let lsn_q = Arc::clone(&lsn_queries);
    let ts_q = Arc::clone(&ts_queries);
    tokio::spawn(async move {
        while let Ok((mut sock, _)) = listener.accept().await {
            let lsn_q = Arc::clone(&lsn_q);
            let ts_q = Arc::clone(&ts_q);
            tokio::spawn(async move {
                let mut len_buf = [0u8; 4];
                if sock.read_exact(&mut len_buf).await.is_err() {
                    return;
                }
                let len = u32::from_be_bytes(len_buf) as usize;
                let mut body = vec![0u8; len - 4];
                sock.read_exact(&mut body).await.unwrap();
                sock.write_all(&[wire(b'R', &[0, 0, 0, 0]), wire(b'Z', b"I")].concat())
                    .await
                    .unwrap();

                let mut hdr = [0u8; 5];
                while sock.read_exact(&mut hdr).await.is_ok() {
                    if hdr[0] == b'X' {
                        break;
                    }
                    let qlen = u32::from_be_bytes(hdr[1..].try_into().unwrap()) as usize;
                    let mut qbody = vec![0u8; qlen - 4];
                    sock.read_exact(&mut qbody).await.unwrap();
                    let sql = String::from_utf8_lossy(&qbody[..qbody.len() - 1]);
                    if sql == "SELECT 1" {
                        sock.write_all(&single_text_result("?column?", Some("1"), b'I'))
                            .await
                            .unwrap();
                    } else if sql.contains("pg_last_xact_replay_timestamp")
                        && sql.contains("EXTRACT(EPOCH")
                    {
                        ts_q.fetch_add(1, Ordering::Relaxed);
                        sock.write_all(&single_text_result("ms", Some("37"), b'I'))
                            .await
                            .unwrap();
                    } else if sql.contains("pg_last_wal_replay_lsn")
                        || sql.contains("pg_current_wal_lsn")
                    {
                        lsn_q.fetch_add(1, Ordering::Relaxed);
                        let mut err = error_frame("42883", "function does not exist");
                        err.extend_from_slice(&wire(b'Z', b"I"));
                        sock.write_all(&err).await.unwrap();
                    }
                }
            });
        }
    });

    let cfg = test_config();
    let server = ProxyServer::new(cfg).unwrap();
    let health_cfg = crate::config::HealthConfig {
        user: Some("probe".into()),
        ..Default::default()
    };

    // First standby probe fails pg_last_wal_replay_lsn (42883), records lsn_unsupported,
    // and falls back to pg_last_xact_replay_timestamp() reporting 37 ms lag.
    let s1 = ProxyServer::check_node_query_with_tls(
        &health_cfg,
        &addr.to_string(),
        true,
        true,
        None,
        Some(&server.state.metrics.policy),
        Duration::from_secs(2),
        crate::backend::TlsMode::Disable,
        crate::backend::tls::default_client_config(),
        None,
    )
    .await
    .unwrap();
    assert_eq!(s1.replay_lag_ms, Some(37));
    assert!(s1.primary_lsn.is_none());
    let lsn_count_after_first = lsn_queries.load(Ordering::Relaxed);
    assert!(lsn_count_after_first >= 1);

    // Second probe skips pg_current_wal_lsn & pg_last_wal_replay_lsn completely due to tracker!
    let s2 = ProxyServer::check_node_query_with_tls(
        &health_cfg,
        &addr.to_string(),
        true,
        true,
        None,
        Some(&server.state.metrics.policy),
        Duration::from_secs(2),
        crate::backend::TlsMode::Disable,
        crate::backend::tls::default_client_config(),
        None,
    )
    .await
    .unwrap();
    assert_eq!(s2.replay_lag_ms, Some(37));
    assert_eq!(
        lsn_queries.load(Ordering::Relaxed),
        lsn_count_after_first,
        "LSN probes must be suppressed after 42883"
    );
    assert_eq!(ts_queries.load(Ordering::Relaxed), 2);
}

// =========================================================================
// 7–8. Neon/PgBouncer/Supavisor & Generic 2-column SHOW ALL PG-wire engines
// =========================================================================

#[tokio::test]
async fn neon_poolers_sni_options_reset_fallback_and_2col_show_all() {
    // 7a. Explicit per-node tls_sni parsing & case-insensitive `options` pool key identity.
    let neon_toml = r#"
listen_address = "127.0.0.1:0"
[tls]
backend_tls_mode = "require"
[[nodes]]
host = "198.51.100.10"
port = 5432
role = "primary"
tls_sni = "ep-cool-leaf.us-east-2.aws.neon.tech"
"#;
    let cfg: ProxyConfig = toml::from_str(neon_toml).unwrap();
    assert_eq!(
        cfg.node_tls_sni("198.51.100.10:5432"),
        Some("ep-cool-leaf.us-east-2.aws.neon.tech")
    );
    assert!(cfg.validate().is_ok());

    let bad_sni: ProxyConfig = toml::from_str(
        "listen_address = \"127.0.0.1:0\"\n[[nodes]]\nhost = \"h\"\nrole = \"primary\"\ntls_sni = \"   \"\n",
    )
    .unwrap();
    assert!(bad_sni.validate().is_err());

    #[cfg(feature = "pool-modes")]
    {
        let sess_lower = ClientSession::new_for_test();
        sess_lower.variables.write().await.extend([
            ("user".into(), "app".into()),
            ("database".into(), "app".into()),
            ("options".into(), "-c statement_timeout=5000".into()),
        ]);
        let sess_mixed = ClientSession::new_for_test();
        sess_mixed.variables.write().await.extend([
            ("user".into(), "app".into()),
            ("database".into(), "app".into()),
            ("Options".into(), "-c statement_timeout=5000".into()),
        ]);
        let k1 = ProxyServer::pool_key_for("n:5432", &sess_lower).await;
        let k2 = ProxyServer::pool_key_for("n:5432", &sess_mixed).await;
        assert_eq!(
            k1, k2,
            "the names of startup parameters are case-insensitive"
        );
    }

    // 7b. DISCARD ALL (0A000) -> automatic fallback to `RESET ALL; DEALLOCATE ALL` returning Ok(true).
    #[cfg(feature = "pool-modes")]
    {
        let (mut client_stream, mut peer) = pair().await;
        let srv = tokio::spawn(async move {
            assert_eq!(read_simple_query(&mut peer).await, "DISCARD ALL");
            let mut err = error_frame("0A000", "DISCARD ALL not supported in transaction pool");
            err.extend_from_slice(&wire(b'Z', b"I"));
            peer.write_all(&err).await.unwrap();

            assert_eq!(
                read_simple_query(&mut peer).await,
                "RESET ALL; DEALLOCATE ALL"
            );
            let mut ok = wire(b'C', b"RESET\0");
            ok.extend_from_slice(&wire(b'C', b"DEALLOCATE ALL\0"));
            ok.extend_from_slice(&wire(b'Z', b"I"));
            peer.write_all(&ok).await.unwrap();
        });
        let reported = ProxyServer::reset_backend(
            &mut client_stream,
            "DISCARD ALL",
            Duration::from_secs(2),
            1 << 20,
        )
        .await
        .expect("reset fallback succeeds");
        srv.await.unwrap();
        assert!(
            reported,
            "fallback reset must return true so baseline settings are not falsely assumed"
        );
    }

    // 8a. 2-column `(variable, value)` SHOW ALL with `SELECT 6\0` succeeds, while
    //     standard 3-column PG missing `row_security` continues to fail closed.
    #[cfg(any(feature = "query-cache", feature = "edge-proxy"))]
    {
        let two_col = text_rows_frames(
            &[("variable", 25), ("value", 25)],
            &[
                vec![Some("client_encoding"), Some("UTF8")],
                vec![Some("DateStyle"), Some("ISO, MDY")],
                vec![Some("search_path"), Some("public")],
                vec![Some("server_version"), Some("16.0")],
                vec![Some("standard_conforming_strings"), Some("on")],
                vec![Some("TimeZone"), Some("UTC")],
            ],
            b"SELECT 6\0",
        );
        assert!(
            super::cache_scope::prove_show_all_for_test(&two_col, &[1u8; 32], "eng:5432").is_some(),
            "2-column (variable, value) SHOW ALL should verify scope"
        );

        let pg_partial_missing_rls = text_rows_frames(
            &[("name", 25), ("setting", 25), ("description", 25)],
            &[
                vec![Some("client_encoding"), Some("UTF8"), Some("")],
                vec![Some("DateStyle"), Some("ISO"), Some("")],
                vec![Some("search_path"), Some("public"), Some("")],
                vec![Some("server_version"), Some("16.0"), Some("")],
                vec![Some("standard_conforming_strings"), Some("on"), Some("")],
                vec![Some("TimeZone"), Some("UTC"), Some("")],
            ],
            b"SHOW\0",
        );
        assert!(
            super::cache_scope::prove_show_all_for_test(
                &pg_partial_missing_rls,
                &[1u8; 32],
                "pg:5432"
            )
            .is_none(),
            "3-column PG reply without row_security must remain rejected"
        );
    }

    // 8b. Partial catalog survival: `indexes` returns 42P01, yet discovered tables + columns survive.
    #[cfg(any(feature = "schema-routing", feature = "graphql-gateway"))]
    {
        let (c_cat, mut p_cat) = pair().await;
        let mut cat_client = crate::backend::BackendClient::from_tcp_for_test(c_cat);
        let srv_cat = tokio::spawn(async move {
            assert!(read_simple_query(&mut p_cat)
                .await
                .contains("REPEATABLE READ"));
            p_cat
                .write_all(&[wire(b'C', b"BEGIN\0"), wire(b'Z', b"T")].concat())
                .await
                .unwrap();

            let _q1 = read_simple_query(&mut p_cat).await;
            let mut t_resp = text_rows_frames(
                &[
                    ("oid", 25),
                    ("nspname", 25),
                    ("relname", 25),
                    ("relkind", 25),
                    ("est_rows", 25),
                    ("seq_scans", 25),
                    ("idx_scans", 25),
                    ("writes", 25),
                ],
                &[vec![
                    Some("16384"),
                    Some("public"),
                    Some("users"),
                    Some("r"),
                    Some("10"),
                    Some("1"),
                    Some("0"),
                    Some("0"),
                ]],
                b"SELECT 1\0",
            );
            t_resp.extend_from_slice(&wire(b'Z', b"T"));
            p_cat.write_all(&t_resp).await.unwrap();

            let _q2 = read_simple_query(&mut p_cat).await;
            let mut c_resp = text_rows_frames(
                &[
                    ("oid", 25),
                    ("attname", 25),
                    ("data_type", 25),
                    ("not_null", 25),
                    ("has_default", 25),
                    ("primary_key", 25),
                ],
                &[vec![
                    Some("16384"),
                    Some("id"),
                    Some("bigint"),
                    Some("t"),
                    Some("f"),
                    Some("t"),
                ]],
                b"SELECT 1\0",
            );
            c_resp.extend_from_slice(&wire(b'Z', b"T"));
            p_cat.write_all(&c_resp).await.unwrap();

            let _q3 = read_simple_query(&mut p_cat).await;
            p_cat
                .write_all(
                    &[
                        error_frame("42P01", "relation \"pg_catalog.pg_am\" does not exist"),
                        wire(b'Z', b"E"),
                    ]
                    .concat(),
                )
                .await
                .unwrap();

            assert_eq!(read_simple_query(&mut p_cat).await, "ROLLBACK");
            p_cat
                .write_all(&[wire(b'C', b"ROLLBACK\0"), wire(b'Z', b"I")].concat())
                .await
                .unwrap();

            let _q4 = read_simple_query(&mut p_cat).await;
            let mut fk_resp = text_rows_frames(
                &[
                    ("oid", 25),
                    ("conname", 25),
                    ("ord", 25),
                    ("attname", 25),
                    ("ref_nspname", 25),
                    ("ref_relname", 25),
                    ("ref_attname", 25),
                ],
                &[],
                b"SELECT 0\0",
            );
            fk_resp.extend_from_slice(&wire(b'Z', b"I"));
            p_cat.write_all(&fk_resp).await.unwrap();
        });
        let snap = discover_catalog(
            &mut cat_client,
            CatalogScope::Schemas(&[]),
            RelationKinds::Stored,
            CatalogParts::ALL,
            16,
        )
        .await
        .expect("partial catalog survival succeeds");
        srv_cat.await.unwrap();
        assert_eq!(snap.tables.len(), 1);
        assert_eq!(snap.tables[0].columns.len(), 1);
        assert_eq!(snap.tables[0].columns[0].name, "id");
    }
}

#[tokio::test]
async fn xx000_discard_all_fallback_and_startup_options_canonicalization() {
    let mut params = std::collections::HashMap::new();
    params.insert("user".into(), "app".into());
    params.insert("database".into(), "app".into());
    params.insert("OPTIONS".into(), "-c work_mem=16MB".into());
    let wire_bytes = ProxyServer::build_startup_message_with_version(196_608, &params, true);
    assert!(
        wire_bytes[8..].windows(8).any(|w| w == b"options\0")
            && !wire_bytes[8..].windows(8).any(|w| w == b"OPTIONS\0"),
        "uppercase OPTIONS must be canonicalized to lowercase options for PG/PgBouncer"
    );

    #[cfg(feature = "pool-modes")]
    {
        let (c, mut peer) = pair().await;
        let mut client_stream = crate::backend::Stream::Plain(c);
        tokio::spawn(async move {
            let mut buf = [0u8; 256];
            let _ = tokio::io::AsyncReadExt::read(&mut peer, &mut buf)
                .await
                .unwrap();
            let err =
                b"SERROR\0CXX000\0MStatement not yet supported: Discard { object_type: ALL }\0\0";
            let mut f = vec![b'E'];
            f.extend_from_slice(&((err.len() + 4) as u32).to_be_bytes());
            f.extend_from_slice(err);
            f.extend_from_slice(&wire(b'Z', b"I"));
            tokio::io::AsyncWriteExt::write_all(&mut peer, &f)
                .await
                .unwrap();

            let _ = tokio::io::AsyncReadExt::read(&mut peer, &mut buf)
                .await
                .unwrap();
            let mut ok = wire(b'C', b"OK 0\0");
            ok.extend_from_slice(&wire(b'C', b"OK 0\0"));
            ok.extend_from_slice(&wire(b'Z', b"I"));
            tokio::io::AsyncWriteExt::write_all(&mut peer, &ok)
                .await
                .unwrap();
        });
        let reported = ProxyServer::reset_backend(
            &mut client_stream,
            "DISCARD ALL",
            std::time::Duration::from_secs(2),
            1 << 20,
        )
        .await
        .expect("XX000 DISCARD ALL should fall back to RESET ALL; DEALLOCATE ALL");
        assert!(reported);
    }
}

#[tokio::test]
async fn heliosdb_lite_abandoned_tx_sends_rollback_before_close() {
    let rollback_seen = Arc::new(tokio::sync::Notify::new());
    let rollback_seen_srv = Arc::clone(&rollback_seen);
    let queries = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
    let queries_srv = Arc::clone(&queries);

    let backend_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let backend_addr = backend_listener.local_addr().unwrap();
    tokio::spawn(async move {
        if let Ok((mut sock, _)) = backend_listener.accept().await {
            let mut len_buf = [0u8; 4];
            sock.read_exact(&mut len_buf).await.unwrap();
            let len = u32::from_be_bytes(len_buf) as usize;
            let mut body = vec![0u8; len - 4];
            sock.read_exact(&mut body).await.unwrap();

            let mut hello = wire(b'R', &[0, 0, 0, 0]);
            hello.extend_from_slice(&param_status_frame(
                "server_version",
                "17.0 (HeliosDB-Lite 2.0)",
            ));
            hello.extend_from_slice(&wire(b'Z', b"I"));
            sock.write_all(&hello).await.unwrap();

            loop {
                let mut hdr = [0u8; 5];
                if sock.read_exact(&mut hdr).await.is_err() {
                    break;
                }
                let qlen = u32::from_be_bytes(hdr[1..].try_into().unwrap()) as usize;
                let mut qbody = vec![0u8; qlen - 4];
                sock.read_exact(&mut qbody).await.unwrap();
                if hdr[0] == b'Q' {
                    let sql = String::from_utf8_lossy(&qbody[..qbody.len() - 1]).into_owned();
                    queries_srv.lock().unwrap().push(sql.clone());
                    if sql == "BEGIN" {
                        let mut resp = wire(b'C', b"BEGIN\0");
                        resp.extend_from_slice(&wire(b'Z', b"T"));
                        sock.write_all(&resp).await.unwrap();
                    } else if sql == "ROLLBACK" {
                        let mut resp = wire(b'C', b"ROLLBACK\0");
                        resp.extend_from_slice(&wire(b'Z', b"I"));
                        sock.write_all(&resp).await.unwrap();
                        rollback_seen_srv.notify_one();
                        break;
                    }
                }
            }
        }
    });

    let mut cfg = test_config();
    cfg.nodes.clear();
    cfg.add_node(&backend_addr.to_string(), "primary").unwrap();
    let server = ProxyServer::new(cfg.clone()).unwrap();

    let (proxy_s, mut client_s) = pair().await;
    let peer = proxy_s.peer_addr().unwrap();
    let task = tokio::spawn(ProxyServer::handle_client(
        proxy_s,
        peer,
        server.state.clone(),
        Arc::new(cfg),
        server.shutdown_tx.clone(),
    ));

    client_s
        .write_all(&startup_packet_bytes(
            PG_PROTOCOL_V3_0,
            &[("user", "app"), ("database", "app")],
        ))
        .await
        .unwrap();
    loop {
        let mut hdr = [0u8; 5];
        client_s.read_exact(&mut hdr).await.unwrap();
        let len = u32::from_be_bytes(hdr[1..].try_into().unwrap()) as usize;
        let mut body = vec![0u8; len - 4];
        client_s.read_exact(&mut body).await.unwrap();
        if hdr[0] == b'Z' {
            break;
        }
    }

    let mut q = wire(b'Q', b"BEGIN\0");
    client_s.write_all(&q).await.unwrap();
    q.clear();
    loop {
        let mut hdr = [0u8; 5];
        client_s.read_exact(&mut hdr).await.unwrap();
        let len = u32::from_be_bytes(hdr[1..].try_into().unwrap()) as usize;
        let mut body = vec![0u8; len - 4];
        client_s.read_exact(&mut body).await.unwrap();
        if hdr[0] == b'Z' {
            assert_eq!(body, b"T");
            break;
        }
    }

    // Abruptly disconnect client mid-transaction without ROLLBACK/COMMIT.
    drop(client_s);
    tokio::time::timeout(Duration::from_secs(3), rollback_seen.notified())
        .await
        .expect("HeliosDB-Lite abandoned transaction should emit ROLLBACK before backend close");
    let _ = tokio::time::timeout(Duration::from_secs(3), task)
        .await
        .expect("handle_client task finishes after disconnect");
    assert_eq!(
        *queries.lock().unwrap(),
        vec!["BEGIN".to_string(), "ROLLBACK".to_string()]
    );
}
