//! Startup resolution tests for `[sharding]` hash tables configured with
//! `family = "auto"`:
//! 1. Offline fail-closed tests: missing credentials, conflicting shard types,
//!    and unsupported column OIDs cause `ProxyServer::run` / startup resolution
//!    to refuse startup with an actionable error.
//! 2. `#[ignore]` live PostgreSQL 18.4 2-shard test (`HELIOS_SHARD_AUTO_PG_URLS`).
//! 3. `#[ignore]` live HeliosDB-Nano 5.5.0 2-shard test (`HELIOS_SHARD_AUTO_NANO_URLS`).

#![forbid(unsafe_code)]

#[path = "common_tmp.rs"]
mod common_tmp;

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use bytes::{BufMut, BytesMut};
use heliosdb_proxy::backend::tls::default_client_config;
use heliosdb_proxy::backend::TlsMode;
use heliosdb_proxy::config::{
    KeyFamily, ShardFunction, ShardGroupConfig, ShardKeyColumn, ShardedTableConfig, ShardingConfig,
    TableShardClass,
};
use heliosdb_proxy::sharding::hash::{hdb_slot_v1, KeyDatum};
use heliosdb_proxy::sharding::resolve_key_families_from_shards;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::oneshot;

fn pg_wire(tag: u8, body: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(5 + body.len());
    out.push(tag);
    out.extend_from_slice(&((body.len() + 4) as u32).to_be_bytes());
    out.extend_from_slice(body);
    out
}

fn pg_param_status(k: &str, v: &str) -> Vec<u8> {
    let mut b = Vec::new();
    b.extend_from_slice(k.as_bytes());
    b.push(0);
    b.extend_from_slice(v.as_bytes());
    b.push(0);
    pg_wire(b'S', &b)
}

fn pg_row_desc(col: &str, oid: u32) -> Vec<u8> {
    let mut b = BytesMut::new();
    b.put_u16(1);
    b.extend_from_slice(col.as_bytes());
    b.put_u8(0);
    b.put_u32(0); // table oid
    b.put_i16(1); // attr num
    b.put_u32(oid);
    b.put_i16(-1);
    b.put_i32(-1);
    b.put_i16(0);
    pg_wire(b'T', &b)
}

fn pg_cmd_complete(tag: &str) -> Vec<u8> {
    let mut b = tag.as_bytes().to_vec();
    b.push(0);
    pg_wire(b'C', &b)
}

fn pg_rfq(status: u8) -> Vec<u8> {
    pg_wire(b'Z', &[status])
}

async fn spawn_mock_pg_oid_server(
    server_version: &'static str,
    col_oid: u32,
) -> (SocketAddr, oneshot::Sender<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (stop_tx, mut stop_rx) = oneshot::channel::<()>();
    tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = &mut stop_rx => break,
                res = listener.accept() => {
                    let Ok((mut sock, _)) = res else { break };
                    tokio::spawn(async move {
                        let mut len_buf = [0u8; 4];
                        if sock.read_exact(&mut len_buf).await.is_err() { return; }
                        let len = u32::from_be_bytes(len_buf) as usize;
                        if len < 4 { return; }
                        let mut rest = vec![0u8; len - 4];
                        if sock.read_exact(&mut rest).await.is_err() { return; }
                        // Decline SSLRequest if sent.
                        if len == 8 && rest == 80877103u32.to_be_bytes() {
                            let _ = sock.write_all(b"N").await;
                            if sock.read_exact(&mut len_buf).await.is_err() { return; }
                            let len2 = u32::from_be_bytes(len_buf) as usize;
                            if len2 < 4 { return; }
                            let mut rest2 = vec![0u8; len2 - 4];
                            if sock.read_exact(&mut rest2).await.is_err() { return; }
                        }
                        let _ = sock.write_all(&pg_wire(b'R', &0u32.to_be_bytes())).await;
                        let _ = sock.write_all(&pg_param_status("server_version", server_version)).await;
                        let _ = sock.write_all(&pg_rfq(b'I')).await;
                        let mut hdr = [0u8; 5];
                        while sock.read_exact(&mut hdr).await.is_ok() {
                            let tag = hdr[0];
                            let mlen = u32::from_be_bytes([hdr[1], hdr[2], hdr[3], hdr[4]]) as usize;
                            let mut body = vec![0u8; mlen.saturating_sub(4)];
                            if !body.is_empty() && sock.read_exact(&mut body).await.is_err() {
                                break;
                            }
                            if tag == b'X' { break; }
                            if tag == b'Q' {
                                let _ = sock.write_all(&pg_row_desc("k", col_oid)).await;
                                let _ = sock.write_all(&pg_cmd_complete("SELECT 0")).await;
                                let _ = sock.write_all(&pg_rfq(b'I')).await;
                            }
                        }
                    });
                }
            }
        }
    });
    (addr, stop_tx)
}

fn auto_cfg(addrs: &[SocketAddr]) -> ShardingConfig {
    ShardingConfig {
        enabled: true,
        default_function: ShardFunction::HdbSlotV1,
        shards: addrs
            .iter()
            .enumerate()
            .map(|(i, a)| ShardGroupConfig {
                id: format!("s{i}"),
                primary: a.to_string(),
                slot_ranges: if i == 0 {
                    vec![(0, 8191)]
                } else {
                    vec![(8192, 16383)]
                },
                ..Default::default()
            })
            .collect(),
        tables: vec![ShardedTableConfig {
            name: "t_auto".into(),
            class: TableShardClass::Sharded,
            key_columns: vec![ShardKeyColumn {
                name: "k".into(),
                family: KeyFamily::Auto,
            }],
            ..Default::default()
        }],
        ..Default::default()
    }
}

#[tokio::test]
async fn resolve_key_families_fails_closed_without_credentials() {
    let (s0, stop0) = spawn_mock_pg_oid_server("18.4", 25).await;
    let cfg = auto_cfg(&[s0]);
    let err = resolve_key_families_from_shards(
        &cfg,
        None,
        "",
        None,
        Some("postgres"),
        TlsMode::Disable,
        default_client_config(),
        |_| None,
        Duration::from_secs(2),
    )
    .await
    .expect_err("empty user must fail closed");
    assert!(err.contains("t_auto.k"), "error must name column: {err}");
    assert!(
        err.contains("credentials"),
        "error must explain missing credentials: {err}"
    );
    let _ = stop0.send(());
}

#[tokio::test]
async fn resolve_key_families_fails_closed_on_shard_conflict_and_unknown_oid() {
    let (s0, stop0) = spawn_mock_pg_oid_server("18.4", 25).await; // text
    let (s1, stop1) = spawn_mock_pg_oid_server("18.4", 23).await; // int4
    let cfg_conflict = auto_cfg(&[s0, s1]);
    let err = resolve_key_families_from_shards(
        &cfg_conflict,
        None,
        "postgres",
        None,
        Some("postgres"),
        TlsMode::Disable,
        default_client_config(),
        |_| None,
        Duration::from_secs(2),
    )
    .await
    .expect_err("conflicting shard key families must fail closed");
    assert!(
        err.contains("conflicting shard key type"),
        "unexpected err: {err}"
    );
    let _ = stop0.send(());
    let _ = stop1.send(());

    let (su, stopu) = spawn_mock_pg_oid_server("18.4", 3802).await; // jsonb (unsupported)
    let cfg_unknown = auto_cfg(&[su]);
    let err_u = resolve_key_families_from_shards(
        &cfg_unknown,
        None,
        "postgres",
        None,
        Some("postgres"),
        TlsMode::Disable,
        default_client_config(),
        |_| None,
        Duration::from_secs(2),
    )
    .await
    .expect_err("unsupported OID must fail closed");
    assert!(err_u.contains("3802"), "unexpected err: {err_u}");
    let _ = stopu.send(());
}

#[cfg(unix)]
async fn run_live_two_shard_auto_family_check(env_var: &str, is_nano: bool) {
    use heliosdb_proxy::config::ProxyConfig;
    use heliosdb_proxy::server::ProxyServer;
    use tokio::net::TcpStream;

    let raw = std::env::var(env_var).unwrap_or_else(|_| panic!("{env_var} must be set"));
    let urls: Vec<&str> = raw.split(',').map(str::trim).collect();
    assert_eq!(urls.len(), 2, "{env_var} must provide exactly 2 shard URLs");
    let parse = |u: &str| -> (String, String, u16) {
        let rest = u
            .strip_prefix("postgres://")
            .or_else(|| u.strip_prefix("postgresql://"))
            .expect("postgres:// URL");
        let (user, hp) = rest.split_once('@').expect("user@host:port");
        let (host, port) = hp.rsplit_once(':').expect("host:port");
        (user.to_string(), host.to_string(), port.parse().unwrap())
    };
    let (user, h0, p0) = parse(urls[0]);
    let (_, h1, p1) = parse(urls[1]);
    let a0 = format!("{h0}:{p0}");
    let a1 = format!("{h1}:{p1}");

    let ddl_text = if is_nano {
        "CREATE TABLE IF NOT EXISTS t_auto_text (k text PRIMARY KEY, v int) SHARD KEY (k)"
    } else {
        "CREATE TABLE IF NOT EXISTS t_auto_text (k text PRIMARY KEY, v int)"
    };
    let ddl_int = if is_nano {
        "CREATE TABLE IF NOT EXISTS t_auto_int (k int PRIMARY KEY, v int) SHARD KEY (k)"
    } else {
        "CREATE TABLE IF NOT EXISTS t_auto_int (k int PRIMARY KEY, v int)"
    };

    // Prepare both shards cleanly via BackendClient.
    let mut shard_clients = Vec::new();
    for (host, port) in [(&h0, p0), (&h1, p1)] {
        let bcfg = heliosdb_proxy::backend::BackendConfig {
            host: host.clone(),
            port,
            user: user.clone(),
            password: None,
            database: Some("postgres".into()),
            application_name: Some("auto-family-setup".into()),
            tls_mode: TlsMode::Disable,
            connect_timeout: Duration::from_secs(5),
            query_timeout: Duration::from_secs(5),
            tls_config: default_client_config(),
        };
        let mut c = heliosdb_proxy::backend::BackendClient::connect(&bcfg)
            .await
            .expect("connect shard");
        let _ = c.simple_query("DROP TABLE IF EXISTS t_auto_text").await;
        let _ = c.simple_query("DROP TABLE IF EXISTS t_auto_int").await;
        c.simple_query(ddl_text).await.expect("create t_auto_text");
        c.simple_query(ddl_int).await.expect("create t_auto_int");
        shard_clients.push(c);
    }

    // Reserve a free port for the proxy.
    let proxy_port = {
        let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        l.local_addr().unwrap().port()
    };
    let tmp = common_tmp::tempdir();
    let cfg_path = tmp.path().join("proxy.toml");
    let cfg_text = format!(
        r#"listen_address = "127.0.0.1:{proxy_port}"
admin_address = "127.0.0.1:0"
tr_mode = "none"

[health]
check_interval_secs = 60
user = "{user}"
database = "postgres"

[[nodes]]
host = "{h0}"
port = {p0}
role = "primary"

[[nodes]]
host = "{h1}"
port = {p1}
role = "primary"

[sharding]
enabled = true
default_function = "hdb_slot_v1"
hash_mode = "strict_v2"
two_phase_commit = false

[[sharding.shards]]
id = "s0"
primary = "{a0}"
slot_ranges = [[0, 8191]]

[[sharding.shards]]
id = "s1"
primary = "{a1}"
slot_ranges = [[8192, 16383]]

[[sharding.tables]]
name = "t_auto_text"
class = "sharded"
key_columns = [{{ name = "k", family = "auto" }}]

[[sharding.tables]]
name = "t_auto_int"
class = "sharded"
key_columns = [{{ name = "k", family = "auto" }}]
"#
    );
    std::fs::write(&cfg_path, &cfg_text).unwrap();
    let pcfg = ProxyConfig::from_file(cfg_path.to_str().unwrap()).unwrap();
    let server = Arc::new(ProxyServer::new(pcfg).expect("ProxyServer::new"));
    let srv_run = server.clone();
    let srv_task = tokio::spawn(async move { srv_run.run().await });

    // Wait for proxy listener to accept connections.
    let mut ready = false;
    for _ in 0..100 {
        if TcpStream::connect(("127.0.0.1", proxy_port)).await.is_ok() {
            ready = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(ready, "proxy failed to bind on port {proxy_port}");

    // Helper: send startup + simple query OR extended Parse/Bind/Execute/Sync.
    async fn pg_connect(port: u16, user: &str) -> TcpStream {
        let mut s = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
        let mut payload = BytesMut::new();
        payload.put_u32(196608);
        payload.extend_from_slice(b"user\0");
        payload.extend_from_slice(user.as_bytes());
        payload.put_u8(0);
        payload.extend_from_slice(b"database\0postgres\0\0");
        let len = (payload.len() + 4) as u32;
        s.write_all(&len.to_be_bytes()).await.unwrap();
        s.write_all(&payload).await.unwrap();
        loop {
            let mut h = [0u8; 5];
            s.read_exact(&mut h).await.unwrap();
            let l = u32::from_be_bytes([h[1], h[2], h[3], h[4]]) as usize;
            let mut b = vec![0u8; l - 4];
            if !b.is_empty() {
                s.read_exact(&mut b).await.unwrap();
            }
            if h[0] == b'Z' {
                break;
            }
            assert_ne!(h[0], b'E', "startup error: {}", String::from_utf8_lossy(&b));
        }
        s
    }

    async fn read_until_rfq(s: &mut TcpStream) -> Vec<Vec<u8>> {
        let mut rows = Vec::new();
        loop {
            let mut h = [0u8; 5];
            s.read_exact(&mut h).await.unwrap();
            let l = u32::from_be_bytes([h[1], h[2], h[3], h[4]]) as usize;
            let mut b = vec![0u8; l - 4];
            if !b.is_empty() {
                s.read_exact(&mut b).await.unwrap();
            }
            match h[0] {
                b'D' => rows.push(b),
                b'E' => panic!("unexpected PG error: {}", String::from_utf8_lossy(&b)),
                b'Z' => break,
                _ => {}
            }
        }
        rows
    }

    async fn simple_rows(s: &mut TcpStream, sql: &str) -> Vec<Vec<u8>> {
        let mut b = sql.as_bytes().to_vec();
        b.push(0);
        s.write_all(&pg_wire(b'Q', &b)).await.unwrap();
        read_until_rfq(s).await
    }

    async fn ext_one_param(
        s: &mut TcpStream,
        sql: &str,
        oid: u32,
        format: i16,
        bytes: &[u8],
    ) -> Vec<Vec<u8>> {
        let mut p = BytesMut::new();
        p.put_u8(0); // unnamed stmt
        p.extend_from_slice(sql.as_bytes());
        p.put_u8(0);
        p.put_u16(1);
        p.put_u32(oid);
        let mut b = BytesMut::new();
        b.put_u8(0); // unnamed portal
        b.put_u8(0); // unnamed stmt
        b.put_u16(1);
        b.put_i16(format);
        b.put_u16(1);
        b.put_i32(bytes.len() as i32);
        b.extend_from_slice(bytes);
        b.put_u16(1);
        b.put_i16(0); // text result
        let mut e = BytesMut::new();
        e.put_u8(0);
        e.put_i32(0);
        let mut frame = Vec::new();
        frame.extend_from_slice(&pg_wire(b'P', &p));
        frame.extend_from_slice(&pg_wire(b'B', &b));
        frame.extend_from_slice(&pg_wire(b'E', &e));
        frame.extend_from_slice(&pg_wire(b'S', &[]));
        s.write_all(&frame).await.unwrap();
        read_until_rfq(s).await
    }

    let mut client = pg_connect(proxy_port, &user).await;

    // 1. Insert '42' into t_auto_text via binary OID 25 parameter.
    let _ = ext_one_param(
        &mut client,
        "INSERT INTO t_auto_text (k, v) VALUES ($1, 100)",
        25,
        1,
        b"42",
    )
    .await;

    // 2. Read back '42' via literal, text bind, binary OID 25, and binary OID 1043!
    assert_eq!(
        simple_rows(&mut client, "SELECT v FROM t_auto_text WHERE k = '42'")
            .await
            .len(),
        1
    );
    assert_eq!(
        ext_one_param(
            &mut client,
            "SELECT v FROM t_auto_text WHERE k = $1",
            25,
            0,
            b"42"
        )
        .await
        .len(),
        1
    );
    assert_eq!(
        ext_one_param(
            &mut client,
            "SELECT v FROM t_auto_text WHERE k = $1",
            25,
            1,
            b"42"
        )
        .await
        .len(),
        1
    );
    assert_eq!(
        ext_one_param(
            &mut client,
            "SELECT v FROM t_auto_text WHERE k = $1",
            1043,
            1,
            b"42"
        )
        .await
        .len(),
        1
    );

    // 3. Insert 42 into t_auto_int via literal, read back via binary OID 23.
    let _ = simple_rows(
        &mut client,
        "INSERT INTO t_auto_int (k, v) VALUES (42, 200)",
    )
    .await;
    assert_eq!(
        ext_one_param(
            &mut client,
            "SELECT v FROM t_auto_int WHERE k = $1",
            23,
            1,
            &42i32.to_be_bytes()
        )
        .await
        .len(),
        1
    );

    // 4. Verify physical shard placement directly on raw shards.
    let (_, text_slot) = hdb_slot_v1(&[KeyDatum::Text {
        value: "42".into(),
        char_trimmed: false,
    }])
    .unwrap();
    let (_, int_slot) = hdb_slot_v1(&[KeyDatum::Int8(42)]).unwrap();
    let expect_text_shard = usize::from(text_slot >= 8192);
    let expect_int_shard = usize::from(int_slot >= 8192);
    assert_ne!(expect_text_shard, expect_int_shard);
    for (idx, sc) in shard_clients.iter_mut().enumerate() {
        let rt = sc
            .simple_query("SELECT count(*) FROM t_auto_text WHERE k = '42'")
            .await
            .unwrap();
        let cnt_t = rt.rows[0][0].as_str().unwrap().parse::<u64>().unwrap();
        assert_eq!(cnt_t, u64::from(idx == expect_text_shard));

        let ri = sc
            .simple_query("SELECT count(*) FROM t_auto_int WHERE k = 42")
            .await
            .unwrap();
        let cnt_i = ri.rows[0][0].as_str().unwrap().parse::<u64>().unwrap();
        assert_eq!(cnt_i, u64::from(idx == expect_int_shard));
    }

    // 5. Run `heliosdb-proxy shard migrate-hash --live --json` and verify '42' in t_auto_text
    //    is flagged while integer 42 in t_auto_int is not!
    let out = std::process::Command::new(env!("CARGO_BIN_EXE_heliosdb-proxy"))
        .args([
            "shard",
            "--json",
            "migrate-hash",
            "-c",
            cfg_path.to_str().unwrap(),
            "--live",
            "--user",
            &user,
            "--database",
            "postgres",
            "--tls-mode",
            "disable",
        ])
        .output()
        .expect("run heliosdb-proxy shard migrate-hash");
    assert_eq!(
        out.status.code(),
        Some(2),
        "stdout={} stderr={}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    let json_bytes = if out.stdout.is_empty() {
        &out.stderr
    } else {
        &out.stdout
    };
    let report: serde_json::Value = serde_json::from_slice(json_bytes).unwrap();
    let entries = report["entries"].as_array().unwrap();
    assert!(
        entries
            .iter()
            .any(|e| e["table"] == "t_auto_text" && e["key"] == "42" && e["moved"] == true),
        "expected t_auto_text '42' move in report: {report}"
    );
    assert!(
        !entries.iter().any(|e| e["table"] == "t_auto_int"),
        "t_auto_int must not be flagged: {report}"
    );

    srv_task.abort();
    for mut c in shard_clients {
        let _ = c.simple_query("DROP TABLE IF EXISTS t_auto_text").await;
        let _ = c.simple_query("DROP TABLE IF EXISTS t_auto_int").await;
        c.close().await;
    }
}

#[tokio::test]
#[ignore = "requires HELIOS_SHARD_AUTO_PG_URLS pointing at two PostgreSQL 18.4 shards"]
async fn live_pg_two_shard_auto_family_single_slot_and_migrate_hash() {
    run_live_two_shard_auto_family_check("HELIOS_SHARD_AUTO_PG_URLS", false).await;
}

#[tokio::test]
#[ignore = "requires HELIOS_SHARD_AUTO_NANO_URLS pointing at two HeliosDB-Nano 5.5.0 shards"]
async fn live_nano_two_shard_auto_family_single_slot_and_migrate_hash() {
    run_live_two_shard_auto_family_check("HELIOS_SHARD_AUTO_NANO_URLS", true).await;
}
