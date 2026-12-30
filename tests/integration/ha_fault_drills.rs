//! Deterministic rootless HA fault drills (`PX-S05`).
//!
//! Covers three controlled fault injections without privileged netns/iptables:
//! 1. User-space TCP blackhole relay between proxy and primary.
//! 2. Backend process freeze (`SIGSTOP` / `SIGCONT`) with automatic failover.
//! 3. External HTTP witness `503 -> 200` fencing `[auto_promote]`.

use heliosdb_proxy::config::{
    AutoPromoteConfig, HealthConfig, LoadBalancerConfig, NodeConfig, NodeRole, PromoteMethod,
    ProxyConfig, TopologyConfig, TopologyProviderKind,
};
use heliosdb_proxy::server::ProxyServer;
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::AbortHandle;

struct ChildGuard {
    pid: u32,
    child: Option<Child>,
}

impl ChildGuard {
    fn new(child: Child) -> Self {
        let pid = child.id();
        Self {
            pid,
            child: Some(child),
        }
    }

    fn stop(&self) {
        let _ = Command::new("kill")
            .args(["-STOP", &self.pid.to_string()])
            .status();
    }

    fn cont(&self) {
        let _ = Command::new("kill")
            .args(["-CONT", &self.pid.to_string()])
            .status();
    }
}

impl Drop for ChildGuard {
    fn drop(&mut self) {
        self.cont();
        if let Some(mut child) = self.child.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

struct TaskGuard {
    abort: AbortHandle,
}

impl Drop for TaskGuard {
    fn drop(&mut self) {
        self.abort.abort();
    }
}

fn free_port() -> u16 {
    super::unique_free_port()
}

fn pg_frame(tag: u8, body: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(5 + body.len());
    out.push(tag);
    out.extend_from_slice(&((body.len() + 4) as u32).to_be_bytes());
    out.extend_from_slice(body);
    out
}

fn pg_single_row(col: &str, val: &str) -> Vec<u8> {
    let mut row_desc = Vec::new();
    row_desc.extend_from_slice(&1u16.to_be_bytes());
    row_desc.extend_from_slice(col.as_bytes());
    row_desc.push(0);
    row_desc.extend_from_slice(&0u32.to_be_bytes()); // table oid
    row_desc.extend_from_slice(&0u16.to_be_bytes()); // col attr
    row_desc.extend_from_slice(&25u32.to_be_bytes()); // TEXTOID
    row_desc.extend_from_slice(&(-1i16).to_be_bytes());
    row_desc.extend_from_slice(&(-1i32).to_be_bytes());
    row_desc.extend_from_slice(&0u16.to_be_bytes()); // text format

    let mut data_row = Vec::new();
    data_row.extend_from_slice(&1u16.to_be_bytes());
    data_row.extend_from_slice(&(val.len() as i32).to_be_bytes());
    data_row.extend_from_slice(val.as_bytes());

    let mut out = Vec::new();
    out.extend_from_slice(&pg_frame(b'T', &row_desc));
    out.extend_from_slice(&pg_frame(b'D', &data_row));
    out.extend_from_slice(&pg_frame(b'C', b"SELECT 1\0"));
    out.extend_from_slice(&pg_frame(b'Z', b"I"));
    out
}

async fn handle_mock_pg_conn(mut sock: TcpStream, in_recovery: Arc<AtomicBool>, label: String) {
    // Handle optional SSLRequest before StartupMessage.
    loop {
        let mut len_buf = [0u8; 4];
        if sock.read_exact(&mut len_buf).await.is_err() {
            return;
        }
        let len = u32::from_be_bytes(len_buf) as usize;
        if !(8..=65536).contains(&len) {
            return;
        }
        let mut body = vec![0u8; len - 4];
        if sock.read_exact(&mut body).await.is_err() {
            return;
        }
        if len == 8 && body == [0x04, 0xd2, 0x16, 0x2f] {
            if sock.write_all(b"N").await.is_err() {
                return;
            }
            continue;
        }
        break;
    }

    let mut init = Vec::new();
    init.extend_from_slice(&pg_frame(b'R', &0u32.to_be_bytes()));
    init.extend_from_slice(&pg_frame(b'S', b"server_version\x0018.4\0"));
    init.extend_from_slice(&pg_frame(b'Z', b"I"));
    if sock.write_all(&init).await.is_err() {
        return;
    }

    loop {
        let mut hdr = [0u8; 5];
        if sock.read_exact(&mut hdr).await.is_err() {
            return;
        }
        let tag = hdr[0];
        let len = u32::from_be_bytes([hdr[1], hdr[2], hdr[3], hdr[4]]) as usize;
        if !(4..=1024 * 1024).contains(&len) {
            return;
        }
        let mut body = vec![0u8; len - 4];
        if sock.read_exact(&mut body).await.is_err() {
            return;
        }
        match tag {
            b'X' => return,
            b'Q' => {
                let sql = String::from_utf8_lossy(&body[..body.len().saturating_sub(1)])
                    .to_ascii_lowercase();
                let reply = if sql.contains("pg_is_in_recovery") {
                    let val = if in_recovery.load(Ordering::Relaxed) {
                        "t"
                    } else {
                        "f"
                    };
                    pg_single_row("pg_is_in_recovery", val)
                } else if sql.contains("pg_last_wal_replay_lsn") {
                    pg_single_row("pg_last_wal_replay_lsn", "0/1000000")
                } else if sql.contains("pg_control_checkpoint") {
                    pg_single_row("timeline_id", "1")
                } else if sql.contains("pg_promote") {
                    in_recovery.store(false, Ordering::Relaxed);
                    pg_single_row("pg_promote", "t")
                } else if sql.contains("role") {
                    let tag_val = if in_recovery.load(Ordering::Relaxed) {
                        format!("{label}_ro")
                    } else {
                        format!("{label}_rw")
                    };
                    pg_single_row("role", &tag_val)
                } else {
                    pg_single_row("?column?", "1")
                };
                if sock.write_all(&reply).await.is_err() {
                    return;
                }
            }
            _ => {
                if sock.write_all(&pg_frame(b'Z', b"I")).await.is_err() {
                    return;
                }
            }
        }
    }
}

async fn spawn_mock_pg(
    in_recovery: Arc<AtomicBool>,
    stopped: Arc<AtomicBool>,
    label: &str,
) -> (u16, TaskGuard) {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind mock pg");
    let port = listener.local_addr().expect("mock pg addr").port();
    let label = label.to_string();
    let jh = tokio::spawn(async move {
        loop {
            let Ok((sock, _)) = listener.accept().await else {
                break;
            };
            if stopped.load(Ordering::Relaxed) {
                drop(sock);
                continue;
            }
            let rec = in_recovery.clone();
            let lbl = label.clone();
            tokio::spawn(async move {
                handle_mock_pg_conn(sock, rec, lbl).await;
            });
        }
    });
    (
        port,
        TaskGuard {
            abort: jh.abort_handle(),
        },
    )
}

async fn pg_simple_query_scalar(addr: &str, sql: &str) -> Result<String, String> {
    let mut sock = tokio::time::timeout(Duration::from_secs(2), TcpStream::connect(addr))
        .await
        .map_err(|_| "connect timeout".to_string())?
        .map_err(|e| format!("connect: {e}"))?;

    let mut params = b"user\0postgres\0database\0postgres\0\0".to_vec();
    let mut startup = Vec::with_capacity(8 + params.len());
    startup.extend_from_slice(&((8 + params.len()) as u32).to_be_bytes());
    startup.extend_from_slice(&196_608u32.to_be_bytes());
    startup.append(&mut params);
    sock.write_all(&startup)
        .await
        .map_err(|e| format!("write startup: {e}"))?;

    // Wait for initial ReadyForQuery.
    loop {
        let mut hdr = [0u8; 5];
        tokio::time::timeout(Duration::from_secs(2), sock.read_exact(&mut hdr))
            .await
            .map_err(|_| "startup read timeout".to_string())?
            .map_err(|e| format!("startup read: {e}"))?;
        let len = u32::from_be_bytes([hdr[1], hdr[2], hdr[3], hdr[4]]) as usize;
        let mut body = vec![0u8; len.saturating_sub(4)];
        if !body.is_empty() {
            sock.read_exact(&mut body)
                .await
                .map_err(|e| format!("startup body: {e}"))?;
        }
        if hdr[0] == b'E' {
            return Err(format!("startup error: {}", String::from_utf8_lossy(&body)));
        }
        if hdr[0] == b'Z' {
            break;
        }
    }

    let mut q_body = sql.as_bytes().to_vec();
    q_body.push(0);
    sock.write_all(&pg_frame(b'Q', &q_body))
        .await
        .map_err(|e| format!("write query: {e}"))?;

    let mut out = None;
    loop {
        let mut hdr = [0u8; 5];
        tokio::time::timeout(Duration::from_secs(2), sock.read_exact(&mut hdr))
            .await
            .map_err(|_| "query read timeout".to_string())?
            .map_err(|e| format!("query read: {e}"))?;
        let len = u32::from_be_bytes([hdr[1], hdr[2], hdr[3], hdr[4]]) as usize;
        let mut body = vec![0u8; len.saturating_sub(4)];
        if !body.is_empty() {
            sock.read_exact(&mut body)
                .await
                .map_err(|e| format!("query body: {e}"))?;
        }
        match hdr[0] {
            b'D' if body.len() >= 6 => {
                let col_len = i32::from_be_bytes([body[2], body[3], body[4], body[5]]);
                if col_len >= 0 && body.len() >= 6 + col_len as usize {
                    out = Some(String::from_utf8_lossy(&body[6..6 + col_len as usize]).to_string());
                }
            }
            b'E' => {
                return Err(format!("query error: {}", String::from_utf8_lossy(&body)));
            }
            b'Z' => break,
            _ => {}
        }
    }
    let _ = sock.write_all(&pg_frame(b'X', &[])).await;
    out.ok_or_else(|| "no data row returned".to_string())
}

fn ha_test_config(
    proxy_port: u16,
    admin_port: u16,
    primary_port: u16,
    standby_port: u16,
    fence_command: Vec<String>,
    state_path: std::path::PathBuf,
) -> ProxyConfig {
    let mut p = NodeConfig::new("127.0.0.1", primary_port);
    p.role = NodeRole::Primary;
    p.weight = 100;
    p.enabled = true;
    p.name = Some("p1".into());

    let mut s = NodeConfig::new("127.0.0.1", standby_port);
    s.role = NodeRole::Standby;
    s.weight = 100;
    s.enabled = true;
    s.name = Some("s1".into());

    ProxyConfig {
        listen_address: format!("127.0.0.1:{proxy_port}"),
        admin_address: format!("127.0.0.1:{admin_port}"),
        tr_enabled: false,
        nodes: vec![p, s],
        load_balancer: LoadBalancerConfig {
            read_write_split: false,
            ..Default::default()
        },
        health: HealthConfig {
            check_interval_secs: 1,
            check_timeout_secs: 1,
            failure_threshold: 1,
            success_threshold: 1,
            check_query: "SELECT 1".into(),
            user: Some("postgres".into()),
            password: None,
            database: Some("postgres".into()),
        },
        topology: TopologyConfig {
            provider: TopologyProviderKind::Postgres,
            user: "postgres".into(),
            database: "postgres".into(),
            poll_interval_secs: 1,
            ..Default::default()
        },
        auto_promote: AutoPromoteConfig {
            enabled: true,
            down_after_secs: 1,
            check_interval_secs: 1,
            max_lag_bytes: 16 * 1024 * 1024,
            allow_unknown_lag: true,
            cooldown_secs: 1,
            max_attempts: 10,
            promote_timeout_secs: 3,
            method: PromoteMethod::PgPromote,
            fence_command,
            fence_timeout_secs: 2,
            state_path: Some(state_path),
            ..Default::default()
        },
        ..Default::default()
    }
}

async fn start_ha_proxy(cfg: ProxyConfig) -> (String, String, TaskGuard) {
    let proxy_addr = cfg.listen_address.clone();
    let admin_addr = cfg.admin_address.clone();
    let server = ProxyServer::new(cfg).expect("build ha proxy");
    let jh = tokio::spawn(async move {
        let _ = server.run().await;
    });
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let p_ok = TcpStream::connect(&proxy_addr).await.is_ok();
        let a_ok = TcpStream::connect(&admin_addr).await.is_ok();
        if p_ok && a_ok {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "proxy failed to bind {proxy_addr} / {admin_addr}"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    (
        proxy_addr,
        admin_addr,
        TaskGuard {
            abort: jh.abort_handle(),
        },
    )
}

#[tokio::test]
async fn drill_tcp_blackhole_relay_promotes_standby() {
    let p_rec = Arc::new(AtomicBool::new(false));
    let s_rec = Arc::new(AtomicBool::new(true));
    let (p_backend_port, _p_guard) =
        spawn_mock_pg(p_rec, Arc::new(AtomicBool::new(false)), "n1").await;
    let (s_port, _s_guard) =
        spawn_mock_pg(s_rec.clone(), Arc::new(AtomicBool::new(false)), "n2").await;

    // User-space TCP blackhole relay in front of primary: accepts TCP and stalls
    // indefinitely once `blackhole` flips to true.
    let blackhole = Arc::new(AtomicBool::new(false));
    let relay_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let relay_port = relay_listener.local_addr().unwrap().port();
    let bh_flag = blackhole.clone();
    let relay_jh = tokio::spawn(async move {
        loop {
            let Ok((mut client, _)) = relay_listener.accept().await else {
                break;
            };
            if bh_flag.load(Ordering::Relaxed) {
                // Hold the accepted socket open silently to simulate an L3 packet blackhole.
                tokio::spawn(async move {
                    let _keep = client;
                    tokio::time::sleep(Duration::from_secs(30)).await;
                });
                continue;
            }
            let Ok(mut server) = TcpStream::connect(("127.0.0.1", p_backend_port)).await else {
                continue;
            };
            let bh_conn = bh_flag.clone();
            tokio::spawn(async move {
                let mut buf_c = [0u8; 4096];
                let mut buf_s = [0u8; 4096];
                loop {
                    if bh_conn.load(Ordering::Relaxed) {
                        tokio::time::sleep(Duration::from_secs(30)).await;
                        break;
                    }
                    tokio::select! {
                        n = client.read(&mut buf_c) => match n {
                            Ok(0) | Err(_) => break,
                            Ok(k) => if server.write_all(&buf_c[..k]).await.is_err() { break; }
                        },
                        n = server.read(&mut buf_s) => match n {
                            Ok(0) | Err(_) => break,
                            Ok(k) => if client.write_all(&buf_s[..k]).await.is_err() { break; }
                        },
                    }
                }
            });
        }
    });
    let _relay_guard = TaskGuard {
        abort: relay_jh.abort_handle(),
    };

    let state_dir = super::common_tmp::tempdir();
    let cfg = ha_test_config(
        free_port(),
        free_port(),
        relay_port,
        s_port,
        Vec::new(),
        state_dir.path().join("promote-votes.json"),
    );
    let (proxy_addr, _admin_addr, _proxy_guard) = start_ha_proxy(cfg).await;

    // Wait for initial primary discovery and query routing.
    let mut initial = String::new();
    for _ in 0..40 {
        if let Ok(v) = pg_simple_query_scalar(&proxy_addr, "SELECT role").await {
            initial = v;
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert_eq!(initial, "n1_rw", "initial traffic must hit primary n1");

    // Trigger TCP blackhole and wait for auto_promote + topology switch.
    blackhole.store(true, Ordering::Relaxed);
    let mut promoted_reply = String::new();
    for _ in 0..100 {
        if let Ok(v) = pg_simple_query_scalar(&proxy_addr, "SELECT role").await {
            if v == "n2_rw" {
                promoted_reply = v;
                break;
            }
        }
        tokio::time::sleep(Duration::from_millis(150)).await;
    }
    assert_eq!(
        promoted_reply, "n2_rw",
        "proxy must fail over writes to promoted standby n2 after primary blackhole"
    );
    assert!(!s_rec.load(Ordering::Relaxed));
}

#[tokio::test]
async fn drill_sigstop_paused_backend_fails_over() {
    let s_rec = Arc::new(AtomicBool::new(true));
    let (s_port, _s_guard) =
        spawn_mock_pg(s_rec.clone(), Arc::new(AtomicBool::new(false)), "n2").await;

    // Lightweight Python child serving PG wire so SIGSTOP freezes the entire process.
    let py_srv = r#"
import socket, struct, sys

def frame(tag, body):
    return bytes([ord(tag)]) + struct.pack('!I', len(body) + 4) + body

def single_row(col, val):
    rd = struct.pack('!H', 1) + col.encode() + b'\0' + struct.pack('!IHIhih', 0, 0, 25, -1, -1, 0)
    vb = val.encode()
    dr = struct.pack('!Hi', 1, len(vb)) + vb
    return frame('T', rd) + frame('D', dr) + frame('C', b'SELECT 1\0') + frame('Z', b'I')

srv = socket.socket()
srv.bind(('127.0.0.1', 0))
srv.listen(64)
print(srv.getsockname()[1], flush=True)

while True:
    c, _ = srv.accept()
    try:
        while True:
            lb = c.recv(4)
            if len(lb) < 4: break
            l = struct.unpack('!I', lb)[0]
            body = c.recv(l - 4)
            if l == 8 and body == b'\x04\xd2\x16/':
                c.sendall(b'N')
                continue
            break
        c.sendall(frame('R', b'\0\0\0\0') + frame('S', b'server_version\x0018.4\x00') + frame('Z', b'I'))
        while True:
            hdr = c.recv(5)
            if len(hdr) < 5: break
            tag = chr(hdr[0])
            l = struct.unpack('!I', hdr[1:])[0]
            body = b''
            while len(body) < l - 4:
                chunk = c.recv((l - 4) - len(body))
                if not chunk: break
                body += chunk
            if tag == 'X': break
            if tag == 'Q':
                sql = body[:-1].decode('utf-8', 'ignore').lower()
                if 'pg_is_in_recovery' in sql:
                    c.sendall(single_row('pg_is_in_recovery', 'f'))
                elif 'pg_control_checkpoint' in sql:
                    c.sendall(single_row('timeline_id', '1'))
                elif 'role' in sql:
                    c.sendall(single_row('role', 'py_p_rw'))
                else:
                    c.sendall(single_row('?column?', '1'))
    except Exception:
        pass
    finally:
        c.close()
"#;
    let mut child = Command::new("python3")
        .args(["-u", "-c", py_srv])
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn python mock pg");
    let stdout = child.stdout.take().expect("piped stdout");
    let child_guard = ChildGuard::new(child);

    let mut line = String::new();
    let mut reader = BufReader::new(tokio::process::ChildStdout::from_std(stdout).unwrap());
    reader.read_line(&mut line).await.unwrap();
    let py_port: u16 = line.trim().parse().expect("parse python port");

    let state_dir = super::common_tmp::tempdir();
    let cfg = ha_test_config(
        free_port(),
        free_port(),
        py_port,
        s_port,
        Vec::new(),
        state_dir.path().join("promote-votes.json"),
    );
    let (proxy_addr, _admin_addr, _proxy_guard) = start_ha_proxy(cfg).await;

    let mut initial = String::new();
    for _ in 0..40 {
        if let Ok(v) = pg_simple_query_scalar(&proxy_addr, "SELECT role").await {
            initial = v;
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert_eq!(initial, "py_p_rw");

    child_guard.stop();

    let mut promoted_reply = String::new();
    for _ in 0..100 {
        if let Ok(v) = pg_simple_query_scalar(&proxy_addr, "SELECT role").await {
            if v == "n2_rw" {
                promoted_reply = v;
                break;
            }
        }
        tokio::time::sleep(Duration::from_millis(150)).await;
    }
    assert_eq!(
        promoted_reply, "n2_rw",
        "proxy must fail over to n2 when primary process is frozen via SIGSTOP"
    );
    assert!(!s_rec.load(Ordering::Relaxed));
}

#[tokio::test]
async fn drill_http_witness_503_fences_until_200_allows_promotion() {
    let witness_ok = Arc::new(AtomicBool::new(false));
    let witness_flag = witness_ok.clone();
    let witness_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let witness_addr = witness_listener.local_addr().unwrap();
    let witness_jh = tokio::spawn(async move {
        loop {
            let Ok((mut sock, _)) = witness_listener.accept().await else {
                break;
            };
            let ok = witness_flag.load(Ordering::Relaxed);
            tokio::spawn(async move {
                let mut buf = [0u8; 512];
                let _ = sock.read(&mut buf).await;
                let (code, body) = if ok {
                    ("200 OK", r#"{"quorum":true}"#)
                } else {
                    ("503 Service Unavailable", r#"{"quorum":false}"#)
                };
                let resp = format!(
                    "HTTP/1.1 {code}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = sock.write_all(resp.as_bytes()).await;
            });
        }
    });
    let _witness_guard = TaskGuard {
        abort: witness_jh.abort_handle(),
    };

    let p_rec = Arc::new(AtomicBool::new(false));
    let s_rec = Arc::new(AtomicBool::new(true));
    let p_stopped = Arc::new(AtomicBool::new(false));
    let (p_port, _p_guard) = spawn_mock_pg(p_rec, p_stopped.clone(), "n1").await;
    let (s_port, _s_guard) =
        spawn_mock_pg(s_rec.clone(), Arc::new(AtomicBool::new(false)), "n2").await;

    let fence_cmd = vec![
        "python3".to_string(),
        "-c".to_string(),
        format!(
            "import urllib.request; r=urllib.request.urlopen('http://{witness_addr}/quorum', timeout=2); assert r.status==200"
        ),
    ];
    let state_dir = super::common_tmp::tempdir();
    let cfg = ha_test_config(
        free_port(),
        free_port(),
        p_port,
        s_port,
        fence_cmd,
        state_dir.path().join("promote-votes.json"),
    );
    let (_proxy_addr, admin_addr, _proxy_guard) = start_ha_proxy(cfg).await;

    // Wait for initial primary detection, then fail primary cleanly.
    tokio::time::sleep(Duration::from_secs(2)).await;
    p_stopped.store(true, Ordering::Relaxed);

    let client = reqwest::Client::new();
    let history_url = format!("http://{admin_addr}/api/promotion/history");

    // Witness returns 503: auto_promote must record a fenced refusal and NOT promote n2.
    let t_start = std::time::Instant::now();
    let mut saw_fenced = false;
    let mut last_status = String::new();
    let mut last_history = String::new();
    let promo_url = format!("http://{admin_addr}/api/promotion");
    for _ in 0..80 {
        if let Ok(resp) = client.get(&history_url).send().await {
            if let Ok(json) = resp.json::<serde_json::Value>().await {
                last_history = json.to_string();
                if let Some(arr) = json["history"].as_array() {
                    if arr.iter().any(|e| e["fenced"] == true) {
                        saw_fenced = true;
                        break;
                    }
                }
            }
        }
        if let Ok(resp) = client.get(&promo_url).send().await {
            if let Ok(txt) = resp.text().await {
                last_status = txt;
            }
        }
        tokio::time::sleep(Duration::from_millis(150)).await;
    }
    assert!(
        saw_fenced,
        "witness 503 must fence promotion attempt (elapsed={:?}, s_rec={}, status={}, history={})",
        t_start.elapsed(),
        s_rec.load(Ordering::Relaxed),
        last_status,
        last_history
    );
    assert!(
        s_rec.load(Ordering::Relaxed),
        "standby must remain in recovery while fenced (status={}, history={})",
        last_status,
        last_history
    );

    // Release witness (200 OK): next attempt must succeed and promote n2.
    witness_ok.store(true, Ordering::Relaxed);
    let t2_start = std::time::Instant::now();
    let mut saw_promoted = false;
    for _ in 0..80 {
        if let Ok(resp) = client.get(&history_url).send().await {
            if let Ok(json) = resp.json::<serde_json::Value>().await {
                last_history = json.to_string();
                if let Some(arr) = json["history"].as_array() {
                    if arr.iter().any(|e| e["outcome"] == "promoted") {
                        saw_promoted = true;
                        break;
                    }
                }
            }
        }
        if let Ok(resp) = client.get(&promo_url).send().await {
            if let Ok(txt) = resp.text().await {
                last_status = txt;
            }
        }
        tokio::time::sleep(Duration::from_millis(150)).await;
    }
    assert!(
        saw_promoted,
        "witness 200 must unblock promotion and record promoted outcome (elapsed={:?}, s_rec={}, status={}, history={})",
        t2_start.elapsed(),
        s_rec.load(Ordering::Relaxed),
        last_status,
        last_history
    );
    assert!(!s_rec.load(Ordering::Relaxed));
}
