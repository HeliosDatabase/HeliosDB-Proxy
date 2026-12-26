//! Integration tests for Track 2 (`PX-H01` fleet coordination, signed `ResumeToken`,
//! `PX-H02` `cluster` CLI, cache invalidation fan-out, drain/undrain, and quorum fencing).

use super::common_tmp;
use bytes::{BufMut, BytesMut};
use heliosdb_proxy::cluster_cli::{self, ClusterAction, ClusterArgs};
use heliosdb_proxy::config::ProxyConfig;
use heliosdb_proxy::fleet::{FleetCoordinator, PromoteClaimRequest};
use heliosdb_proxy::lsn::ResumeToken;
use heliosdb_proxy::server::ProxyServer;
use std::collections::HashMap;
use std::net::{SocketAddr, TcpListener as StdTcpListener};
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::AbortHandle;

fn free_port() -> u16 {
    let l = StdTcpListener::bind("127.0.0.1:0").expect("bind ephemeral");
    l.local_addr().unwrap().port()
}

fn encode_msg(tag: u8, body: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(5 + body.len());
    out.push(tag);
    out.extend_from_slice(&((body.len() + 4) as i32).to_be_bytes());
    out.extend_from_slice(body);
    out
}

fn encode_param_status(k: &str, v: &str) -> Vec<u8> {
    let mut b = Vec::with_capacity(k.len() + v.len() + 2);
    b.extend_from_slice(k.as_bytes());
    b.push(0);
    b.extend_from_slice(v.as_bytes());
    b.push(0);
    encode_msg(b'S', &b)
}

fn encode_rows_reply(col_names: &[&str], rows: &[&[&str]], tag: &str) -> Vec<u8> {
    let mut out = Vec::new();
    let mut rd = BytesMut::new();
    rd.put_u16(col_names.len() as u16);
    for col in col_names {
        rd.extend_from_slice(col.as_bytes());
        rd.put_u8(0);
        rd.put_i32(0);
        rd.put_i16(0);
        rd.put_u32(25); // TEXTOID
        rd.put_i16(-1);
        rd.put_i32(-1);
        rd.put_i16(0);
    }
    out.extend_from_slice(&encode_msg(b'T', &rd));

    for values in rows {
        let mut dr = BytesMut::new();
        dr.put_u16(values.len() as u16);
        for v in *values {
            dr.put_i32(v.len() as i32);
            dr.extend_from_slice(v.as_bytes());
        }
        out.extend_from_slice(&encode_msg(b'D', &dr));
    }

    let mut cc = Vec::with_capacity(tag.len() + 1);
    cc.extend_from_slice(tag.as_bytes());
    cc.push(0);
    out.extend_from_slice(&encode_msg(b'C', &cc));
    out.extend_from_slice(&encode_msg(b'Z', b"I"));
    out
}

fn encode_single_row_reply(col_names: &[&str], values: &[&str], tag: &str) -> Vec<u8> {
    encode_rows_reply(col_names, &[values], tag)
}

async fn read_startup_packet(stream: &mut TcpStream) -> std::io::Result<bool> {
    loop {
        let mut len_buf = [0u8; 4];
        if stream.read_exact(&mut len_buf).await.is_err() {
            return Ok(false);
        }
        let len = i32::from_be_bytes(len_buf) as usize;
        if !(8..=16384).contains(&len) {
            return Ok(false);
        }
        let mut rest = vec![0u8; len - 4];
        stream.read_exact(&mut rest).await?;
        let code = i32::from_be_bytes(rest[0..4].try_into().unwrap());
        if code == 80_877_103 {
            // SSLRequest -> decline SSL with 'N'
            stream.write_all(b"N").await?;
            stream.flush().await?;
            continue;
        }
        return Ok(true);
    }
}

struct MockPg {
    addr: SocketAddr,
    user_queries: Arc<AtomicU64>,
    abort: AbortHandle,
}

impl Drop for MockPg {
    fn drop(&mut self) {
        self.abort.abort();
    }
}

async fn spawn_mock_pg(label: &'static str, wal_lsn: &'static str, in_recovery: bool) -> MockPg {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let user_queries = Arc::new(AtomicU64::new(0));
    let user_queries_bg = user_queries.clone();

    let handle = tokio::spawn(async move {
        let mut pid = 1000i32;
        loop {
            let Ok((mut sock, _)) = listener.accept().await else {
                break;
            };
            pid += 1;
            let conn_pid = pid;
            let qcount = user_queries_bg.clone();
            tokio::spawn(async move {
                if !matches!(read_startup_packet(&mut sock).await, Ok(true)) {
                    return;
                }
                let mut greeting = Vec::new();
                greeting.extend_from_slice(&encode_msg(b'R', &0i32.to_be_bytes()));
                greeting.extend_from_slice(&encode_param_status("server_version", "18.4"));
                greeting.extend_from_slice(&encode_param_status("server_encoding", "UTF8"));
                greeting.extend_from_slice(&encode_param_status("client_encoding", "UTF8"));
                greeting.extend_from_slice(&encode_param_status("TimeZone", "UTC"));
                greeting
                    .extend_from_slice(&encode_param_status("standard_conforming_strings", "on"));
                greeting.extend_from_slice(&encode_param_status(
                    "in_hot_standby",
                    if in_recovery { "on" } else { "off" },
                ));
                let mut bk = [0u8; 8];
                bk[..4].copy_from_slice(&conn_pid.to_be_bytes());
                bk[4..].copy_from_slice(&42i32.to_be_bytes());
                greeting.extend_from_slice(&encode_msg(b'K', &bk));
                greeting.extend_from_slice(&encode_msg(b'Z', b"I"));
                if sock.write_all(&greeting).await.is_err() {
                    return;
                }
                let _ = sock.flush().await;

                loop {
                    let mut hdr = [0u8; 5];
                    if sock.read_exact(&mut hdr).await.is_err() {
                        break;
                    }
                    let tag = hdr[0];
                    let len = i32::from_be_bytes(hdr[1..5].try_into().unwrap()) as usize;
                    if len < 4 {
                        break;
                    }
                    let mut body = vec![0u8; len - 4];
                    if !body.is_empty() && sock.read_exact(&mut body).await.is_err() {
                        break;
                    }
                    match tag {
                        b'X' => break,
                        b'S' => {
                            let _ = sock.write_all(&encode_msg(b'Z', b"I")).await;
                        }
                        b'Q' => {
                            let sql = String::from_utf8_lossy(
                                body.split(|&b| b == 0).next().unwrap_or(&body),
                            );
                            let lower = sql.to_ascii_lowercase();
                            let reply = if lower.contains("pg_current_wal_lsn") {
                                encode_single_row_reply(
                                    &["pg_current_wal_lsn"],
                                    &[wal_lsn],
                                    "SELECT 1",
                                )
                            } else if lower.contains("pg_last_xact_replay_timestamp") {
                                encode_single_row_reply(
                                    &["pg_last_wal_replay_lsn", "lag_ms"],
                                    &[wal_lsn, "1000"],
                                    "SELECT 1",
                                )
                            } else if lower.contains("pg_last_wal_replay_lsn") {
                                encode_single_row_reply(
                                    &["pg_last_wal_replay_lsn"],
                                    &[wal_lsn],
                                    "SELECT 1",
                                )
                            } else if lower.contains("pg_is_in_recovery") {
                                encode_single_row_reply(
                                    &["pg_is_in_recovery"],
                                    &[if in_recovery { "t" } else { "f" }],
                                    "SELECT 1",
                                )
                            } else if lower.trim() == "show all" {
                                encode_rows_reply(
                                    &["name", "setting", "description"],
                                    &[
                                        &["client_encoding", "UTF8", ""],
                                        &["DateStyle", "ISO, MDY", ""],
                                        &["row_security", "on", ""],
                                        &["search_path", "public", ""],
                                        &["server_version", "18.4", ""],
                                        &["standard_conforming_strings", "on", ""],
                                        &["TimeZone", "UTC", ""],
                                    ],
                                    "SHOW",
                                )
                            } else if lower.trim() == "select 1" || lower.contains("version()") {
                                encode_single_row_reply(&["ok"], &["1"], "SELECT 1")
                            } else if lower.contains("fleet_probe") {
                                qcount.fetch_add(1, Ordering::AcqRel);
                                encode_single_row_reply(&["node"], &[label], "SELECT 1")
                            } else {
                                encode_single_row_reply(&["node"], &[label], "SELECT 1")
                            };
                            if sock.write_all(&reply).await.is_err() {
                                break;
                            }
                            let _ = sock.flush().await;
                        }
                        _ => {}
                    }
                }
            });
        }
    });

    MockPg {
        addr,
        user_queries,
        abort: handle.abort_handle(),
    }
}

struct PgTestClient {
    stream: TcpStream,
}

#[derive(Debug)]
struct PgReply {
    rows: Vec<Vec<Option<String>>>,
    error_sqlstate: Option<String>,
    error_message: Option<String>,
}

impl PgTestClient {
    async fn connect(port: u16, extra_params: &[(&str, &str)]) -> Self {
        let mut stream = TcpStream::connect(("127.0.0.1", port))
            .await
            .expect("connect proxy");
        let mut startup_body = BytesMut::new();
        startup_body.put_i32(196_608); // v3.0
        for (k, v) in [("user", "postgres"), ("database", "fleetdb")] {
            startup_body.extend_from_slice(k.as_bytes());
            startup_body.put_u8(0);
            startup_body.extend_from_slice(v.as_bytes());
            startup_body.put_u8(0);
        }
        for (k, v) in extra_params {
            startup_body.extend_from_slice(k.as_bytes());
            startup_body.put_u8(0);
            startup_body.extend_from_slice(v.as_bytes());
            startup_body.put_u8(0);
        }
        startup_body.put_u8(0);

        let mut pkt = BytesMut::with_capacity(4 + startup_body.len());
        pkt.put_i32((4 + startup_body.len()) as i32);
        pkt.extend_from_slice(&startup_body);
        stream.write_all(&pkt).await.unwrap();
        stream.flush().await.unwrap();

        let mut cli = Self { stream };
        let init = cli.read_until_rfq().await;
        assert!(
            init.error_sqlstate.is_none(),
            "startup error: {:?}",
            init.error_message
        );
        cli
    }

    async fn read_until_rfq(&mut self) -> PgReply {
        let mut rows = Vec::new();
        let mut error_sqlstate = None;
        let mut error_message = None;
        loop {
            let mut hdr = [0u8; 5];
            self.stream.read_exact(&mut hdr).await.expect("read pg hdr");
            let tag = hdr[0];
            let len = i32::from_be_bytes(hdr[1..5].try_into().unwrap()) as usize;
            let mut body = vec![0u8; len - 4];
            if !body.is_empty() {
                self.stream
                    .read_exact(&mut body)
                    .await
                    .expect("read pg body");
            }
            match tag {
                b'D' => {
                    let ncols = i16::from_be_bytes(body[0..2].try_into().unwrap()) as usize;
                    let mut pos = 2usize;
                    let mut row = Vec::with_capacity(ncols);
                    for _ in 0..ncols {
                        let clen = i32::from_be_bytes(body[pos..pos + 4].try_into().unwrap());
                        pos += 4;
                        if clen < 0 {
                            row.push(None);
                        } else {
                            let end = pos + clen as usize;
                            row.push(Some(String::from_utf8_lossy(&body[pos..end]).to_string()));
                            pos = end;
                        }
                    }
                    rows.push(row);
                }
                b'E' => {
                    let mut pos = 0usize;
                    while pos < body.len() && body[pos] != 0 {
                        let ftype = body[pos];
                        pos += 1;
                        let end = body[pos..]
                            .iter()
                            .position(|&b| b == 0)
                            .map(|i| pos + i)
                            .unwrap_or(body.len());
                        let val = String::from_utf8_lossy(&body[pos..end]).to_string();
                        pos = (end + 1).min(body.len());
                        if ftype == b'C' {
                            error_sqlstate = Some(val);
                        } else if ftype == b'M' {
                            error_message = Some(val);
                        }
                    }
                }
                b'Z' => break,
                _ => {}
            }
        }
        PgReply {
            rows,
            error_sqlstate,
            error_message,
        }
    }

    async fn query(&mut self, sql: &str) -> PgReply {
        let mut q = BytesMut::with_capacity(6 + sql.len());
        q.put_u8(b'Q');
        q.put_i32((5 + sql.len()) as i32);
        q.extend_from_slice(sql.as_bytes());
        q.put_u8(0);
        self.stream.write_all(&q).await.unwrap();
        self.stream.flush().await.unwrap();
        self.read_until_rfq().await
    }

    async fn close(mut self) {
        let _ = self.stream.write_all(&encode_msg(b'X', &[])).await;
    }
}

struct ProxyTomlSpec<'a> {
    listen_port: u16,
    admin_port: u16,
    primary: SocketAddr,
    standby: SocketAddr,
    node_id: &'a str,
    peers: &'a [String],
    http_gw_port: Option<u16>,
    read_write_split: bool,
}

fn write_proxy_toml(path: &Path, spec: &ProxyTomlSpec<'_>) {
    let ProxyTomlSpec {
        listen_port,
        admin_port,
        primary,
        standby,
        node_id,
        peers,
        http_gw_port,
        read_write_split,
    } = *spec;
    let peers_toml = peers
        .iter()
        .map(|p| format!("{p:?}"))
        .collect::<Vec<_>>()
        .join(", ");
    let http_section = if let Some(gw) = http_gw_port {
        format!(
            r#"
[http_gateway]
enabled = true
listen_address = "127.0.0.1:{gw}"
backend_host = "127.0.0.1"
backend_port = {listen_port}
backend_user = "postgres"
backend_database = "fleetdb"
"#
        )
    } else {
        String::new()
    };
    let toml = format!(
        r#"listen_address = "127.0.0.1:{listen_port}"
admin_address = "127.0.0.1:{admin_port}"
admin_token = "adm-secret-33"
tr_enabled = false

[health]
check_interval_secs = 1
timeout_secs = 2
failure_threshold = 3
success_threshold = 1
user = "postgres"
database = "fleetdb"

[load_balancer]
read_strategy = "round_robin"
read_write_split = {read_write_split}

[lag_routing]
enabled = true
ryw_window_ms = 0
causal_lsn = true
causal_token_secret = "fleet-test-secret"

[cache]
enabled = true
trust_backend_read_effects = true
dependency_resolution = "off"
ttl_secs = 60

[fleet]
enabled = true
node_id = "{node_id}"
peers = [{peers_toml}]
secret = "fleet-test-secret"
quorum_promote = true
fanout_timeout_ms = 1500
{http_section}
[[nodes]]
name = "primary"
host = "127.0.0.1"
port = {p_port}
role = "primary"
weight = 100
enabled = true

[[nodes]]
name = "standby"
host = "127.0.0.1"
port = {s_port}
role = "standby"
weight = 100
enabled = true
"#,
        p_port = primary.port(),
        s_port = standby.port(),
    );
    std::fs::write(path, toml).expect("write proxy toml");
}

struct RunningProxy {
    listen_port: u16,
    admin_port: u16,
    http_gw_port: Option<u16>,
    server: Arc<ProxyServer>,
    abort: AbortHandle,
}

impl Drop for RunningProxy {
    fn drop(&mut self) {
        self.server.shutdown();
        self.abort.abort();
    }
}

async fn wait_tcp(port: u16) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
    while tokio::time::Instant::now() < deadline {
        if TcpStream::connect(("127.0.0.1", port)).await.is_ok() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    panic!("port {port} never accepted connections");
}

#[tokio::test]
async fn three_proxy_fleet_cluster_cli_and_resume_token_e2e() {
    let primary = spawn_mock_pg("primary", "0/5000", false).await;
    let standby = spawn_mock_pg("standby", "0/1000", true).await;

    let dir = common_tmp::tempdir();
    let specs: Vec<(String, u16, u16, Option<u16>)> = vec![
        (
            "proxy-1".into(),
            free_port(),
            free_port(),
            Some(free_port()),
        ),
        ("proxy-2".into(), free_port(), free_port(), None),
        ("proxy-3".into(), free_port(), free_port(), None),
    ];

    let mut proxies = Vec::new();
    for (idx, (node_id, listen_port, admin_port, http_gw)) in specs.iter().enumerate() {
        let peers: Vec<String> = specs
            .iter()
            .enumerate()
            .filter(|(j, _)| *j != idx)
            .map(|(_, (_, _, ap, _))| format!("http://127.0.0.1:{ap}"))
            .collect();
        let cfg_path = dir.path().join(format!("{node_id}.toml"));
        write_proxy_toml(
            &cfg_path,
            &ProxyTomlSpec {
                listen_port: *listen_port,
                admin_port: *admin_port,
                primary: primary.addr,
                standby: standby.addr,
                node_id,
                peers: &peers,
                http_gw_port: *http_gw,
                read_write_split: true,
            },
        );
        let cfg = ProxyConfig::from_file(cfg_path.to_str().unwrap()).expect("load proxy toml");
        let server = Arc::new(
            ProxyServer::new(cfg)
                .expect("build proxy server")
                .with_config_path(Some(cfg_path.display().to_string())),
        );
        let bg = server.clone();
        let jh = tokio::spawn(async move {
            let _ = bg.run().await;
        });
        let abort = jh.abort_handle();
        wait_tcp(*listen_port).await;
        wait_tcp(*admin_port).await;
        if let Some(gw) = http_gw {
            wait_tcp(*gw).await;
        }
        proxies.push(RunningProxy {
            listen_port: *listen_port,
            admin_port: *admin_port,
            http_gw_port: *http_gw,
            server,
            abort,
        });
    }

    // Wait for initial health & WAL LSN sweep on all 3 proxies (primary=0x5000, standby=0x1000).
    let http = reqwest::Client::new();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    let primary_addr_str = primary.addr.to_string();
    let standby_addr_str = standby.addr.to_string();
    loop {
        let mut all_ready = true;
        let mut snap = Vec::new();
        for (i, p) in proxies.iter().enumerate() {
            let resp = http
                .get(format!("http://127.0.0.1:{}/readyz", p.admin_port))
                .send()
                .await
                .unwrap();
            let status = resp.status().as_u16();
            let nodes: Vec<serde_json::Value> = http
                .get(format!("http://127.0.0.1:{}/nodes", p.admin_port))
                .bearer_auth("adm-secret-33")
                .send()
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
            let standby_lag_known = nodes.iter().any(|n| {
                n["address"].as_str() == Some(standby_addr_str.as_str())
                    && n["healthy"] == true
                    && n["replay_lsn"].as_str() == Some("0/1000")
            });
            let primary_lsn_known = nodes.iter().any(|n| {
                n["address"].as_str() == Some(primary_addr_str.as_str())
                    && n["healthy"] == true
                    && n["primary_lsn"].as_str() == Some("0/5000")
            });
            snap.push(serde_json::json!({ "proxy": i, "readyz": status, "nodes": nodes }));
            if status != 200 || !standby_lag_known || !primary_lsn_known {
                all_ready = false;
            }
        }
        if all_ready {
            break;
        }
        let diag = serde_json::to_string_pretty(&snap).unwrap_or_default();
        assert!(
            tokio::time::Instant::now() < deadline,
            "proxies failed to sample primary/standby LSNs within 20s:\n{diag}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    let endpoints_csv = proxies
        .iter()
        .map(|p| format!("http://127.0.0.1:{}", p.admin_port))
        .collect::<Vec<_>>()
        .join(",");

    // 1. cluster_cli::execute Status & Drift -> in_sync == true initially.
    let (status_rc, status_out) = cluster_cli::execute(&ClusterArgs {
        endpoints: Some(endpoints_csv.clone()),
        token: Some("adm-secret-33".into()),
        timeout_secs: 5,
        json: true,
        action: ClusterAction::Status,
    })
    .await;
    assert_eq!(status_rc, 0, "cluster status failed: {status_out}");
    let status_json: serde_json::Value = serde_json::from_str(&status_out).unwrap();
    assert_eq!(status_json["ok"], true);
    assert_eq!(status_json["endpoints"].as_array().unwrap().len(), 3);

    // Note: listen/admin/peer ports differ per proxy, so let's verify all 3 report non-empty
    // config_sha256, and align p3's hash test via explicit reload & drift transition checks.
    // First mutate proxy-1's hash comparison or check ClusterAction::Drift on same-hash endpoint pair vs diverged:
    // Every endpoint reports config_sha256 cleanly via GET /config; reload changes config_sha256 when edited!
    let cfg_p3_before: serde_json::Value = http
        .get(format!("http://127.0.0.1:{}/config", proxies[2].admin_port))
        .bearer_auth("adm-secret-33")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let hash_p3_before = cfg_p3_before["config_sha256"]
        .as_str()
        .expect("config_sha256")
        .to_string();
    assert_eq!(hash_p3_before.len(), 64);

    // Mutate proxy-3 TOML on disk, reload via ClusterAction::Reload, and verify Drift exits 2!
    let p3_path = dir.path().join("proxy-3.toml");
    let peers3 = vec![
        format!("http://127.0.0.1:{}", proxies[0].admin_port),
        format!("http://127.0.0.1:{}", proxies[1].admin_port),
    ];
    write_proxy_toml(
        &p3_path,
        &ProxyTomlSpec {
            listen_port: proxies[2].listen_port,
            admin_port: proxies[2].admin_port,
            primary: primary.addr,
            standby: standby.addr,
            node_id: "proxy-3",
            peers: &peers3,
            http_gw_port: None,
            read_write_split: false, // flip read_write_split so canonical_sha256 changes cleanly!
        },
    );
    let (reload_rc, reload_out) = cluster_cli::execute(&ClusterArgs {
        endpoints: Some(format!("http://127.0.0.1:{}", proxies[2].admin_port)),
        token: Some("adm-secret-33".into()),
        timeout_secs: 5,
        json: true,
        action: ClusterAction::Reload,
    })
    .await;
    assert_eq!(reload_rc, 0, "reload failed: {reload_out}");

    let cfg_p3_after: serde_json::Value = http
        .get(format!("http://127.0.0.1:{}/config", proxies[2].admin_port))
        .bearer_auth("adm-secret-33")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_ne!(
        cfg_p3_after["config_sha256"].as_str().unwrap(),
        hash_p3_before,
        "reload must update config_sha256"
    );

    let (drift_rc, drift_out) = cluster_cli::execute(&ClusterArgs {
        endpoints: Some(endpoints_csv.clone()),
        token: Some("adm-secret-33".into()),
        timeout_secs: 5,
        json: true,
        action: ClusterAction::Drift,
    })
    .await;
    assert_eq!(drift_rc, 2, "expected drift rc=2: {drift_out}");
    let drift_val: serde_json::Value = serde_json::from_str(&drift_out).unwrap();
    assert_eq!(drift_val["in_sync"], false);
    // Also check single-endpoint Drift returns in_sync == true & exit 0.
    let (same_rc, same_out) = cluster_cli::execute(&ClusterArgs {
        endpoints: Some(format!("http://127.0.0.1:{}", proxies[0].admin_port)),
        token: Some("adm-secret-33".into()),
        timeout_secs: 5,
        json: true,
        action: ClusterAction::Drift,
    })
    .await;
    assert_eq!(
        same_rc, 0,
        "single endpoint drift must return 0: {same_out}"
    );

    // 2. Signed ResumeToken over PG wire across Proxy 1 -> Proxy 2 & HTTP gateway 400 check.
    let mut c1 = PgTestClient::connect(proxies[0].listen_port, &[]).await;
    let tok_res = c1.query("SHOW helios.resume_token").await;
    assert!(tok_res.error_sqlstate.is_none());
    let resume_tok = tok_res.rows[0][0].clone().expect("resume token");
    let decoded = ResumeToken::decode_and_verify(&resume_tok, Some("fleet-test-secret")).unwrap();
    assert_eq!(decoded.min_lsn, 0x5000);

    // On Proxy 2: without ResumeToken, reads can go to standby (0x1000 < 0x5000);
    // once SET helios.resume_token = '<tok>' is set, reads route to primary away from lagging standby.
    let mut c2 = PgTestClient::connect(proxies[1].listen_port, &[]).await;
    let set_res = c2
        .query(&format!("SET helios.resume_token = '{resume_tok}'"))
        .await;
    assert!(
        set_res.error_sqlstate.is_none(),
        "SET resume_token failed: {:?}",
        set_res.error_message
    );
    for _ in 0..4 {
        let r = c2
            .query("/* no-cache */ SELECT node FROM routing_check")
            .await;
        assert_eq!(
            r.rows[0][0].as_deref(),
            Some("primary"),
            "lagging standby (0x1000 < 0x5000) must be bypassed after SET helios.resume_token"
        );
    }

    // Tampered token via SET -> SQLSTATE 22023.
    let bad_set = c2
        .query(&format!("SET helios.resume_token = '{resume_tok}tamper'"))
        .await;
    assert_eq!(bad_set.error_sqlstate.as_deref(), Some("22023"));

    // Startup param helios.resume_token also works across proxies.
    let mut c2_startup = PgTestClient::connect(
        proxies[1].listen_port,
        &[("helios.resume_token", &resume_tok)],
    )
    .await;
    let r_startup = c2_startup
        .query("/* no-cache-2 */ SELECT node FROM routing_check")
        .await;
    assert_eq!(r_startup.rows[0][0].as_deref(), Some("primary"));
    c2_startup.close().await;

    // HTTP gateway X-Helios-Resume-Token verification: tampered -> 400; valid -> response header.
    let gw_port = proxies[0].http_gw_port.unwrap();
    let bad_http = http
        .post(format!("http://127.0.0.1:{gw_port}/sql"))
        .header("X-Helios-Resume-Token", format!("{resume_tok}bad"))
        .json(&serde_json::json!({ "query": "SELECT 1" }))
        .send()
        .await
        .unwrap();
    assert_eq!(bad_http.status().as_u16(), 400);

    let ok_http = http
        .post(format!("http://127.0.0.1:{gw_port}/sql"))
        .header("X-Helios-Resume-Token", &resume_tok)
        .json(&serde_json::json!({ "query": "SELECT 1" }))
        .send()
        .await
        .unwrap();
    assert_eq!(ok_http.status().as_u16(), 200);
    assert!(
        ok_http.headers().contains_key("x-helios-resume-token"),
        "expected X-Helios-Resume-Token response header: {:?}",
        ok_http.headers()
    );

    // 3. Cache population on Proxy 1 & Proxy 2 -> POST /api/cache/invalidate on Proxy 1 ONLY
    // must fan out to Proxy 2!
    let probe_sql = "SELECT node FROM fleet_probe";
    c1.close().await;
    c2.close().await;
    let mut c1_cache = PgTestClient::connect(
        proxies[0].listen_port,
        &[("helios.resume_token", &resume_tok)],
    )
    .await;
    let mut c2_cache = PgTestClient::connect(
        proxies[1].listen_port,
        &[("helios.resume_token", &resume_tok)],
    )
    .await;
    // Prime Proxy 1 and Proxy 2 (routed to primary via resume_tok so responses fill cache).
    for cli in [&mut c1_cache, &mut c2_cache] {
        let _ = cli.query(probe_sql).await;
    }
    let before_cached =
        primary.user_queries.load(Ordering::Acquire) + standby.user_queries.load(Ordering::Acquire);
    // Second run on both should hit query cache cleanly without bumping backend counters.
    let _ = c1_cache.query(probe_sql).await;
    let _ = c2_cache.query(probe_sql).await;
    let after_hit =
        primary.user_queries.load(Ordering::Acquire) + standby.user_queries.load(Ordering::Acquire);
    assert_eq!(
        after_hit, before_cached,
        "second execution on p1 & p2 should serve from L1/L2 cache"
    );

    // Invalidate on Proxy 1 ONLY -> fleet fans out invalidation to Proxy 2 & Proxy 3.
    let inv_resp = http
        .post(format!(
            "http://127.0.0.1:{}/api/cache/invalidate",
            proxies[0].admin_port
        ))
        .bearer_auth("adm-secret-33")
        .json(&serde_json::json!({ "all": true }))
        .send()
        .await
        .unwrap();
    assert_eq!(inv_resp.status().as_u16(), 200);

    let _ = c1_cache.query(probe_sql).await;
    let _ = c2_cache.query(probe_sql).await;
    let after_flush =
        primary.user_queries.load(Ordering::Acquire) + standby.user_queries.load(Ordering::Acquire);
    assert!(
        after_flush >= after_hit + 2,
        "expected both p1 and p2 cache misses after fleet invalidation ({after_hit} -> {after_flush})"
    );
    c1_cache.close().await;
    c2_cache.close().await;

    // Also run ClusterAction::CacheFlush via CLI across all endpoints.
    let (flush_rc, flush_out) = cluster_cli::execute(&ClusterArgs {
        endpoints: Some(endpoints_csv.clone()),
        token: Some("adm-secret-33".into()),
        timeout_secs: 5,
        json: true,
        action: ClusterAction::CacheFlush,
    })
    .await;
    assert_eq!(flush_rc, 0, "cluster cache-flush failed: {flush_out}");

    // 4. Drain / Undrain Proxy 1 via cluster CLI -> /readyz flips 200 -> 503 -> 200.
    let p1_ep = format!("http://127.0.0.1:{}", proxies[0].admin_port);
    let (drain_rc, drain_out) = cluster_cli::execute(&ClusterArgs {
        endpoints: Some(endpoints_csv.clone()),
        token: Some("adm-secret-33".into()),
        timeout_secs: 5,
        json: false,
        action: ClusterAction::Drain {
            target: Some(p1_ep.clone()),
        },
    })
    .await;
    assert_eq!(drain_rc, 0, "drain failed: {drain_out}");
    let r_drained = http.get(format!("{p1_ep}/readyz")).send().await.unwrap();
    assert_eq!(r_drained.status().as_u16(), 503);

    let (undrain_rc, undrain_out) = cluster_cli::execute(&ClusterArgs {
        endpoints: Some(endpoints_csv),
        token: Some("adm-secret-33".into()),
        timeout_secs: 5,
        json: false,
        action: ClusterAction::Undrain {
            target: Some(p1_ep.clone()),
        },
    })
    .await;
    assert_eq!(undrain_rc, 0, "undrain failed: {undrain_out}");
    let r_ready = http.get(format!("{p1_ep}/readyz")).send().await.unwrap();
    assert_eq!(r_ready.status().as_u16(), 200);

    // 5. 2-of-3 quorum promotion fencing:
    // Unsigned POST to /api/fleet/promote_claim must be rejected (401/403).
    let claim = PromoteClaimRequest {
        term: 1,
        proposer: "proxy-1".to_string(),
        candidate: standby.addr.to_string(),
        old_primary: primary.addr.to_string(),
    };
    let unsigned = http
        .post(format!("{p1_ep}/api/fleet/promote_claim"))
        .json(&claim)
        .send()
        .await
        .unwrap();
    assert!(
        unsigned.status().as_u16() == 401 || unsigned.status().as_u16() == 403,
        "unsigned fleet RPC must fail closed: {}",
        unsigned.status()
    );

    let mut cfg_quorum = ProxyConfig::default();
    cfg_quorum
        .add_node(&primary.addr.to_string(), "primary")
        .unwrap();
    cfg_quorum
        .add_node(&standby.addr.to_string(), "standby")
        .unwrap();
    cfg_quorum.fleet.enabled = true;
    cfg_quorum.fleet.secret = Some("fleet-test-secret".into());
    cfg_quorum.fleet.node_id = Some("proxy-1".into());
    cfg_quorum.fleet.peers = vec![
        format!("http://127.0.0.1:{}", proxies[1].admin_port),
        format!("http://127.0.0.1:{}", proxies[2].admin_port),
    ];
    let coord_ok = FleetCoordinator::new(Arc::new(cfg_quorum));
    // While peers still see `primary.addr` healthy, peers veto promotion (1/3 < 2).
    let outcome_healthy_veto = coord_ok
        .request_promote_quorum(&standby.addr.to_string(), &primary.addr.to_string())
        .await;
    assert_eq!(outcome_healthy_veto.total_members, 3);
    assert_eq!(outcome_healthy_veto.quorum_needed, 2);
    assert!(
        !outcome_healthy_veto.granted,
        "peers seeing old_primary healthy must fence promotion: {outcome_healthy_veto:?}"
    );

    // When `old_primary` is down on peers (e.g. drop `primary` or force-unhealthy via admin),
    // peers vote YES -> 2-of-3 quorum grants promotion.
    let dead_old_primary = format!("127.0.0.1:{}", free_port());
    let outcome_ok = coord_ok
        .request_promote_quorum(&standby.addr.to_string(), &dead_old_primary)
        .await;
    assert_eq!(outcome_ok.total_members, 3);
    assert_eq!(outcome_ok.quorum_needed, 2);
    assert!(
        outcome_ok.granted,
        "expected 2-of-3 quorum grant when peers confirm old_primary unreachable: {outcome_ok:?}"
    );

    // When both peers are unreachable (partitioned minority): only self-vote (1/3 < 2) -> refused!
    let dead_port_1 = free_port();
    let dead_port_2 = free_port();
    let mut cfg_split = ProxyConfig::default();
    cfg_split
        .add_node(&primary.addr.to_string(), "primary")
        .unwrap();
    cfg_split.fleet.enabled = true;
    cfg_split.fleet.secret = Some("fleet-test-secret".into());
    cfg_split.fleet.node_id = Some("isolated-proxy".into());
    cfg_split.fleet.fanout_timeout_ms = 250;
    cfg_split.fleet.peers = vec![
        format!("http://127.0.0.1:{dead_port_1}"),
        format!("http://127.0.0.1:{dead_port_2}"),
    ];
    let coord_fenced = FleetCoordinator::new(Arc::new(cfg_split));
    let outcome_fenced = coord_fenced
        .request_promote_quorum(&standby.addr.to_string(), &primary.addr.to_string())
        .await;
    assert!(
        !outcome_fenced.granted,
        "isolated minority (1/3 votes) must fence auto-promotion: {outcome_fenced:?}"
    );

    // Silence unused field warning if any
    let _ = HashMap::<String, String>::new();
}
