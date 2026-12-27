//! Sharding integration tests: per-shard replication groups, monotonic
//! timeline fencing, fixed home shard for unlisted objects, and standby read
//! isolation without cross-shard bleed.

#![forbid(unsafe_code)]

use heliosdb_proxy::config::{
    KeyFamily, PoolingMode, ProxyConfig, ShardGroupConfig, ShardKeyColumn, ShardedTableConfig,
    ShardingConfig, TableShardClass,
};
use heliosdb_proxy::server::ProxyServer;
use heliosdb_proxy::sharding::{ShardMemberProbe, ShardPollOutcome, ShardReplicationConfig};
use parking_lot::Mutex;
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio_postgres::NoTls;

/// Shared state of a single mock PostgreSQL node belonging to one shard.
struct MockNodeState {
    in_recovery: AtomicBool,
    timeline: AtomicU64,
    alive: AtomicBool,
    /// Committed writes recorded on this node (`items` keys).
    writes: Mutex<Vec<i64>>,
    /// Unlisted `settings` table rows stored on this node.
    settings: Mutex<HashMap<String, String>>,
    /// Sequence value (`ids`) stored on this node.
    seq_val: AtomicU64,
    /// Advisory locks currently held by active session IDs on this node.
    advisory_locks: Mutex<HashMap<i64, u64>>,
    /// Count of user `SELECT` statements received (excluding health/probe queries).
    user_reads: AtomicU64,
    /// Optional peer standby to mirror committed writes while acting as primary.
    mirror_peer: Mutex<Option<Arc<MockNodeState>>>,
}

impl MockNodeState {
    fn new(in_recovery: bool, timeline: u64) -> Arc<Self> {
        Arc::new(Self {
            in_recovery: AtomicBool::new(in_recovery),
            timeline: AtomicU64::new(timeline),
            alive: AtomicBool::new(true),
            writes: Mutex::new(Vec::new()),
            settings: Mutex::new(HashMap::new()),
            seq_val: AtomicU64::new(0),
            advisory_locks: Mutex::new(HashMap::new()),
            user_reads: AtomicU64::new(0),
            mirror_peer: Mutex::new(None),
        })
    }

    fn set_mirror_peer(&self, peer: Option<Arc<MockNodeState>>) {
        *self.mirror_peer.lock() = peer;
    }
}

fn encode_rows(cols: &[(&str, u32)], rows: &[Vec<Option<String>>], tag: &str, rfq: u8) -> Vec<u8> {
    let mut out = Vec::new();
    let mut rd = Vec::new();
    rd.extend_from_slice(&(cols.len() as i16).to_be_bytes());
    for (name, oid) in cols {
        rd.extend_from_slice(name.as_bytes());
        rd.push(0);
        rd.extend_from_slice(&0i32.to_be_bytes());
        rd.extend_from_slice(&0i16.to_be_bytes());
        rd.extend_from_slice(&oid.to_be_bytes());
        rd.extend_from_slice(&(-1i16).to_be_bytes());
        rd.extend_from_slice(&(-1i32).to_be_bytes());
        rd.extend_from_slice(&0i16.to_be_bytes());
    }
    out.push(b'T');
    out.extend_from_slice(&((rd.len() + 4) as i32).to_be_bytes());
    out.extend_from_slice(&rd);
    for r in rows {
        let mut dr = Vec::new();
        dr.extend_from_slice(&(r.len() as i16).to_be_bytes());
        for cell in r {
            match cell {
                None => dr.extend_from_slice(&(-1i32).to_be_bytes()),
                Some(s) => {
                    dr.extend_from_slice(&(s.len() as i32).to_be_bytes());
                    dr.extend_from_slice(s.as_bytes());
                }
            }
        }
        out.push(b'D');
        out.extend_from_slice(&((dr.len() + 4) as i32).to_be_bytes());
        out.extend_from_slice(&dr);
    }
    let full_tag = format!("{tag}\0");
    out.push(b'C');
    out.extend_from_slice(&((full_tag.len() + 4) as i32).to_be_bytes());
    out.extend_from_slice(full_tag.as_bytes());
    out.extend_from_slice(&[b'Z', 0, 0, 0, 5, rfq]);
    out
}

fn encode_cmd(tag: &str, rfq: u8) -> Vec<u8> {
    let full_tag = format!("{tag}\0");
    let mut out = Vec::with_capacity(full_tag.len() + 12);
    out.push(b'C');
    out.extend_from_slice(&((full_tag.len() + 4) as i32).to_be_bytes());
    out.extend_from_slice(full_tag.as_bytes());
    out.extend_from_slice(&[b'Z', 0, 0, 0, 5, rfq]);
    out
}

fn encode_err(code: &str, msg: &str, rfq: u8) -> Vec<u8> {
    let mut body = Vec::new();
    body.extend_from_slice(b"SERROR\0VERROR\0C");
    body.extend_from_slice(code.as_bytes());
    body.push(0);
    body.push(b'M');
    body.extend_from_slice(msg.as_bytes());
    body.push(0);
    body.push(0);
    let mut out = Vec::with_capacity(body.len() + 12);
    out.push(b'E');
    out.extend_from_slice(&((body.len() + 4) as i32).to_be_bytes());
    out.extend_from_slice(&body);
    out.extend_from_slice(&[b'Z', 0, 0, 0, 5, rfq]);
    out
}

fn extract_int_after(sql: &str, needle: &str) -> Option<i64> {
    let idx = sql.find(needle)?;
    let tail = sql[idx + needle.len()..].trim_start();
    let digits: String = tail
        .chars()
        .take_while(|c| c.is_ascii_digit() || *c == '-')
        .collect();
    digits.parse().ok()
}

fn extract_quoted_values(sql: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut chars = sql.chars().peekable();
    while let Some(c) = chars.next() {
        if c == '\'' {
            let mut val = String::new();
            while let Some(nc) = chars.next() {
                if nc == '\'' {
                    if chars.peek() == Some(&'\'') {
                        chars.next();
                        val.push('\'');
                    } else {
                        break;
                    }
                } else {
                    val.push(nc);
                }
            }
            out.push(val);
        }
    }
    out
}

async fn spawn_mock_node(state: Arc<MockNodeState>) -> (String, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let conn_seq = Arc::new(AtomicU64::new(1));
    let handle = tokio::spawn(async move {
        loop {
            let Ok((mut sock, _)) = listener.accept().await else {
                break;
            };
            if !state.alive.load(Ordering::Acquire) {
                drop(sock);
                continue;
            }
            let st = Arc::clone(&state);
            let sid = conn_seq.fetch_add(1, Ordering::Relaxed);
            tokio::spawn(async move {
                // Startup handshake.
                loop {
                    let mut len_buf = [0u8; 4];
                    if sock.read_exact(&mut len_buf).await.is_err() {
                        return;
                    }
                    let len = u32::from_be_bytes(len_buf) as usize;
                    let mut body = vec![0u8; len.saturating_sub(4)];
                    if sock.read_exact(&mut body).await.is_err() {
                        return;
                    }
                    if len == 8 && body == 80877103u32.to_be_bytes() {
                        if sock.write_all(b"N").await.is_err() {
                            return;
                        }
                        continue;
                    }
                    break;
                }
                if sock
                    .write_all(b"R\0\0\0\x08\0\0\0\0Z\0\0\0\x05I")
                    .await
                    .is_err()
                {
                    return;
                }

                let mut in_tx = false;
                let mut held_xact_locks: HashSet<i64> = HashSet::new();

                loop {
                    let mut hdr = [0u8; 5];
                    if sock.read_exact(&mut hdr).await.is_err() {
                        break;
                    }
                    let mlen = u32::from_be_bytes(hdr[1..5].try_into().unwrap()) as usize;
                    let mut mbuf = vec![0u8; mlen.saturating_sub(4)];
                    if !mbuf.is_empty() && sock.read_exact(&mut mbuf).await.is_err() {
                        break;
                    }
                    if !st.alive.load(Ordering::Acquire) {
                        break;
                    }
                    if hdr[0] == b'X' {
                        break;
                    }
                    if hdr[0] != b'Q' {
                        continue;
                    }
                    let sql =
                        String::from_utf8_lossy(mbuf.split(|&b| b == 0).next().unwrap_or(&mbuf))
                            .trim()
                            .trim_end_matches(';')
                            .to_string();
                    let upper = sql.to_ascii_uppercase();
                    let rfq = if in_tx { b'T' } else { b'I' };

                    let reply = if upper == "SELECT 1" {
                        encode_rows(
                            &[("?column?", 23)],
                            &[vec![Some("1".into())]],
                            "SELECT 1",
                            rfq,
                        )
                    } else if upper.contains("PG_IS_IN_RECOVERY") {
                        let rec = st.in_recovery.load(Ordering::Acquire);
                        encode_rows(
                            &[("pg_is_in_recovery", 16)],
                            &[vec![Some(if rec { "t" } else { "f" }.into())]],
                            "SELECT 1",
                            rfq,
                        )
                    } else if upper.contains("PG_CONTROL_CHECKPOINT") {
                        let tl = st.timeline.load(Ordering::Acquire);
                        encode_rows(
                            &[("timeline_id", 20)],
                            &[vec![Some(tl.to_string())]],
                            "SELECT 1",
                            rfq,
                        )
                    } else if upper == "BEGIN" || upper.starts_with("BEGIN ") {
                        in_tx = true;
                        encode_cmd("BEGIN", b'T')
                    } else if upper == "COMMIT" || upper == "ROLLBACK" {
                        in_tx = false;
                        if !held_xact_locks.is_empty() {
                            let mut locks = st.advisory_locks.lock();
                            for key in held_xact_locks.drain() {
                                if locks.get(&key) == Some(&sid) {
                                    locks.remove(&key);
                                }
                            }
                        }
                        encode_cmd(&upper, b'I')
                    } else if upper.starts_with("INSERT INTO ITEMS") {
                        if st.in_recovery.load(Ordering::Acquire) {
                            encode_err(
                                "25006",
                                "cannot execute INSERT in a read-only transaction",
                                rfq,
                            )
                        } else {
                            // VALUES (shard_key, write_seq)
                            let seq_id = upper
                                .split("VALUES")
                                .nth(1)
                                .and_then(|v| v.split(',').nth(1))
                                .and_then(|part| {
                                    part.trim().trim_end_matches(')').trim().parse::<i64>().ok()
                                })
                                .unwrap_or(0);
                            if !st.alive.load(Ordering::Acquire) {
                                break;
                            }
                            st.writes.lock().push(seq_id);
                            if let Some(peer) = st.mirror_peer.lock().clone() {
                                if peer.alive.load(Ordering::Acquire)
                                    && peer.in_recovery.load(Ordering::Acquire)
                                {
                                    peer.writes.lock().push(seq_id);
                                }
                            }
                            encode_cmd("INSERT 0 1", rfq)
                        }
                    } else if upper.starts_with("INSERT INTO SETTINGS") {
                        if st.in_recovery.load(Ordering::Acquire) {
                            encode_err(
                                "25006",
                                "cannot execute INSERT in a read-only transaction",
                                rfq,
                            )
                        } else {
                            let vals = extract_quoted_values(&sql);
                            if vals.len() >= 2 {
                                st.settings.lock().insert(vals[0].clone(), vals[1].clone());
                                if let Some(peer) = st.mirror_peer.lock().clone() {
                                    if peer.alive.load(Ordering::Acquire)
                                        && peer.in_recovery.load(Ordering::Acquire)
                                    {
                                        peer.settings
                                            .lock()
                                            .insert(vals[0].clone(), vals[1].clone());
                                    }
                                }
                            }
                            encode_cmd("INSERT 0 1", rfq)
                        }
                    } else if upper.contains("FROM SETTINGS") {
                        st.user_reads.fetch_add(1, Ordering::Relaxed);
                        let vals = extract_quoted_values(&sql);
                        let rows = if let Some(k) = vals.first() {
                            match st.settings.lock().get(k).cloned() {
                                Some(v) => vec![vec![Some(v)]],
                                None => Vec::new(),
                            }
                        } else {
                            Vec::new()
                        };
                        let tag = format!("SELECT {}", rows.len());
                        encode_rows(&[("v", 25)], &rows, &tag, rfq)
                    } else if upper.contains("NEXTVAL(") {
                        if st.in_recovery.load(Ordering::Acquire) {
                            encode_err(
                                "25006",
                                "cannot execute nextval() in a read-only transaction",
                                rfq,
                            )
                        } else {
                            let next = st.seq_val.fetch_add(1, Ordering::AcqRel) + 1;
                            if let Some(peer) = st.mirror_peer.lock().clone() {
                                if peer.alive.load(Ordering::Acquire)
                                    && peer.in_recovery.load(Ordering::Acquire)
                                {
                                    peer.seq_val.store(next, Ordering::Release);
                                }
                            }
                            encode_rows(
                                &[("nextval", 20)],
                                &[vec![Some(next.to_string())]],
                                "SELECT 1",
                                rfq,
                            )
                        }
                    } else if upper.contains("CURRVAL(") {
                        let cur = st.seq_val.load(Ordering::Acquire);
                        encode_rows(
                            &[("currval", 20)],
                            &[vec![Some(cur.to_string())]],
                            "SELECT 1",
                            rfq,
                        )
                    } else if upper.contains("SETVAL(") {
                        if st.in_recovery.load(Ordering::Acquire) {
                            encode_err(
                                "25006",
                                "cannot execute setval() in a read-only transaction",
                                rfq,
                            )
                        } else {
                            let new_v = sql
                                .split(',')
                                .nth(1)
                                .and_then(|p| p.trim().trim_end_matches(')').parse::<u64>().ok())
                                .unwrap_or(1);
                            st.seq_val.store(new_v, Ordering::Release);
                            if let Some(peer) = st.mirror_peer.lock().clone() {
                                if peer.alive.load(Ordering::Acquire)
                                    && peer.in_recovery.load(Ordering::Acquire)
                                {
                                    peer.seq_val.store(new_v, Ordering::Release);
                                }
                            }
                            encode_rows(
                                &[("setval", 20)],
                                &[vec![Some(new_v.to_string())]],
                                "SELECT 1",
                                rfq,
                            )
                        }
                    } else if upper.contains("PG_TRY_ADVISORY_XACT_LOCK(") {
                        if st.in_recovery.load(Ordering::Acquire) {
                            encode_err("25006", "cannot acquire advisory lock on standby", rfq)
                        } else {
                            let key = extract_int_after(&upper, "PG_TRY_ADVISORY_XACT_LOCK(")
                                .unwrap_or(0);
                            let acquired = {
                                let mut locks = st.advisory_locks.lock();
                                match locks.get(&key) {
                                    Some(&owner) if owner != sid => false,
                                    _ => {
                                        locks.insert(key, sid);
                                        true
                                    }
                                }
                            };
                            if acquired && in_tx {
                                held_xact_locks.insert(key);
                            }
                            encode_rows(
                                &[("pg_try_advisory_xact_lock", 16)],
                                &[vec![Some(if acquired { "t" } else { "f" }.into())]],
                                "SELECT 1",
                                rfq,
                            )
                        }
                    } else if upper.contains("FROM ITEMS") {
                        st.user_reads.fetch_add(1, Ordering::Relaxed);
                        let id = extract_int_after(&upper, "ID =").unwrap_or(0);
                        encode_rows(
                            &[("id", 20)],
                            &[vec![Some(id.to_string())]],
                            "SELECT 1",
                            rfq,
                        )
                    } else {
                        encode_cmd("OK", rfq)
                    };

                    if sock.write_all(&reply).await.is_err() {
                        break;
                    }
                }

                // Release any held advisory locks if the connection drops.
                if !held_xact_locks.is_empty() {
                    let mut locks = st.advisory_locks.lock();
                    for key in held_xact_locks {
                        if locks.get(&key) == Some(&sid) {
                            locks.remove(&key);
                        }
                    }
                }
            });
        }
    });
    (addr, handle)
}

async fn wait_proxy_listen_addr(admin_addr: &str) -> String {
    let url = format!("http://{admin_addr}/api/runtime");
    for _ in 0..200 {
        if let Ok(resp) = reqwest::get(&url).await {
            if let Ok(v) = resp.json::<serde_json::Value>().await {
                if let Some(addr) = v["listen_address"].as_str() {
                    if !addr.ends_with(":0") {
                        return addr.to_string();
                    }
                }
            }
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("proxy did not publish listen_address at {url}");
}

fn free_loopback_port() -> u16 {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    listener.local_addr().unwrap().port()
}

/// Row 11 end-to-end integration test:
/// - 2 shards (`s0`, `s1`) with 1 standby each (`s0_r`, `s1_r`)
/// - Standby reads stay strictly inside each shard (zero cross-shard bleed)
/// - Promote `s0`'s standby under concurrent write load -> every acknowledged write
///   is present exactly once on the surviving primary, stale old primary rejected
/// - Unlisted tables (`settings`), sequences (`nextval`/`currval`/`setval`), and
///   advisory locks (`pg_try_advisory_xact_lock`) remain deterministically pinned
///   to the fixed home shard (`s0`) even when interleaved with queries on `s1`, and
///   follow `s0`'s promoted primary cleanly.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn row11_per_shard_promotion_under_load_and_fixed_home_shard() {
    let s0_p = MockNodeState::new(false, 1);
    let s0_r = MockNodeState::new(true, 1);
    let s1_p = MockNodeState::new(false, 1);
    let s1_r = MockNodeState::new(true, 1);
    s0_p.set_mirror_peer(Some(Arc::clone(&s0_r)));
    s1_p.set_mirror_peer(Some(Arc::clone(&s1_r)));

    let (addr_s0_p, h0p) = spawn_mock_node(Arc::clone(&s0_p)).await;
    let (addr_s0_r, h0r) = spawn_mock_node(Arc::clone(&s0_r)).await;
    let (addr_s1_p, h1p) = spawn_mock_node(Arc::clone(&s1_p)).await;
    let (addr_s1_r, h1r) = spawn_mock_node(Arc::clone(&s1_r)).await;

    let admin_addr = format!("127.0.0.1:{}", free_loopback_port());
    let mut cfg = ProxyConfig {
        listen_address: "127.0.0.1:0".into(),
        admin_address: admin_addr.clone(),
        tr_enabled: false,
        sharding: ShardingConfig {
            enabled: true,
            two_phase_commit: false,
            shards: vec![
                ShardGroupConfig {
                    id: "s0".into(),
                    primary: addr_s0_p.clone(),
                    replicas: vec![addr_s0_r.clone()],
                    slot_ranges: vec![(0, 8191)],
                    ..Default::default()
                },
                ShardGroupConfig {
                    id: "s1".into(),
                    primary: addr_s1_p.clone(),
                    replicas: vec![addr_s1_r.clone()],
                    slot_ranges: vec![(8192, 16383)],
                    ..Default::default()
                },
            ],
            tables: vec![ShardedTableConfig {
                name: "items".into(),
                class: TableShardClass::Sharded,
                key_columns: vec![ShardKeyColumn {
                    name: "id".into(),
                    family: KeyFamily::Integer,
                }],
                ..Default::default()
            }],
            ..Default::default()
        },
        ..Default::default()
    };
    cfg.load_balancer.read_write_split = true;
    cfg.pool_mode.mode = PoolingMode::Session;
    cfg.health.check_interval_secs = 60;
    cfg.add_node(&addr_s0_p, "primary").unwrap();
    cfg.add_node(&addr_s0_r, "replica").unwrap();
    cfg.add_node(&addr_s1_p, "primary").unwrap();
    cfg.add_node(&addr_s1_r, "replica").unwrap();
    cfg.validate().unwrap();

    let server = Arc::new(ProxyServer::new(cfg).unwrap());
    // Configure fast per-shard replication polling for the test.
    let sharding = server.sharding_runtime().expect("sharding enabled");
    sharding.replication.set_config(ShardReplicationConfig {
        poll_interval_ms: 40,
        probe_timeout_ms: 500,
        fail_closed_on_conflict: true,
        auto_follow_promotion: true,
    });

    let server_run = Arc::clone(&server);
    let srv_task = tokio::spawn(async move { server_run.run().await });
    let listen_addr = wait_proxy_listen_addr(&admin_addr).await;
    let (host, port_str) = listen_addr.rsplit_once(':').unwrap();
    let dsn = format!("host={host} port={port_str} user=postgres dbname=postgres");

    // 1. Verify per-shard standby read routing without cross-shard bleed.
    // Key 42 -> slot 8039 (s0); key 9223372036854775807 -> slot 14168 (s1).
    let (c_read, conn_read) = tokio_postgres::connect(&dsn, NoTls).await.unwrap();
    let conn_read_task = tokio::spawn(async move {
        let _ = conn_read.await;
    });
    for _ in 0..5 {
        c_read
            .simple_query("SELECT id FROM items WHERE id = 42")
            .await
            .unwrap();
    }
    assert!(s0_r.user_reads.load(Ordering::Relaxed) >= 5);
    assert_eq!(
        s1_r.user_reads.load(Ordering::Relaxed),
        0,
        "s0 reads must never bleed onto s1 standby"
    );
    for _ in 0..5 {
        c_read
            .simple_query("SELECT id FROM items WHERE id = 9223372036854775807")
            .await
            .unwrap();
    }
    assert!(s1_r.user_reads.load(Ordering::Relaxed) >= 5);

    // 2. Verify unlisted table, sequences, and advisory locks stay pinned to home shard (s0)
    //    even after the session touches s1!
    c_read
        .simple_query("SELECT id FROM items WHERE id = 9223372036854775807")
        .await
        .unwrap();
    c_read
        .simple_query("INSERT INTO settings (k, v) VALUES ('mode', 'home-pinned')")
        .await
        .unwrap();
    c_read
        .simple_query("SELECT id FROM items WHERE id = 9223372036854775807")
        .await
        .unwrap();
    let msgs = c_read
        .simple_query("SELECT v FROM settings WHERE k = 'mode'")
        .await
        .unwrap();
    let got_setting = msgs.iter().find_map(|m| match m {
        tokio_postgres::SimpleQueryMessage::Row(r) => r.get(0).map(str::to_string),
        _ => None,
    });
    assert_eq!(got_setting.as_deref(), Some("home-pinned"));
    assert!(
        s1_p.settings.lock().is_empty(),
        "unlisted table must never write to non-home shard s1"
    );

    // Sequence nextval/currval/setval pinned to home shard s0.
    let mut seq_vals = Vec::new();
    for step in 0..3 {
        let target_key = if step % 2 == 0 {
            "42"
        } else {
            "9223372036854775807"
        };
        c_read
            .simple_query(&format!("SELECT id FROM items WHERE id = {target_key}"))
            .await
            .unwrap();
        let rows = c_read.simple_query("SELECT nextval('ids')").await.unwrap();
        let v = rows
            .iter()
            .find_map(|m| match m {
                tokio_postgres::SimpleQueryMessage::Row(r) => r.get(0)?.parse::<u64>().ok(),
                _ => None,
            })
            .unwrap();
        seq_vals.push(v);
    }
    assert_eq!(seq_vals, vec![1, 2, 3]);
    assert_eq!(
        s1_p.seq_val.load(Ordering::Acquire),
        0,
        "sequence calls must never touch non-home shard s1"
    );

    // Advisory lock contention across two sessions touching different shards (s0 vs s1).
    let (c_lock1, conn_l1) = tokio_postgres::connect(&dsn, NoTls).await.unwrap();
    let t_l1 = tokio::spawn(async move {
        let _ = conn_l1.await;
    });
    let (c_lock2, conn_l2) = tokio_postgres::connect(&dsn, NoTls).await.unwrap();
    let t_l2 = tokio::spawn(async move {
        let _ = conn_l2.await;
    });
    c_lock1.simple_query("BEGIN").await.unwrap();
    c_lock1
        .simple_query("SELECT id FROM items WHERE id = 42")
        .await
        .unwrap();
    let l1 = c_lock1
        .simple_query("SELECT pg_try_advisory_xact_lock(7)")
        .await
        .unwrap();
    let got_l1 = l1.iter().find_map(|m| match m {
        tokio_postgres::SimpleQueryMessage::Row(r) => r.get(0).map(str::to_string),
        _ => None,
    });
    assert_eq!(got_l1.as_deref(), Some("t"));

    c_lock2.simple_query("BEGIN").await.unwrap();
    c_lock2
        .simple_query("SELECT id FROM items WHERE id = 9223372036854775807")
        .await
        .unwrap();
    let l2 = c_lock2
        .simple_query("SELECT pg_try_advisory_xact_lock(7)")
        .await
        .unwrap();
    let got_l2 = l2.iter().find_map(|m| match m {
        tokio_postgres::SimpleQueryMessage::Row(r) => r.get(0).map(str::to_string),
        _ => None,
    });
    assert_eq!(
        got_l2.as_deref(),
        Some("f"),
        "second session on s1 must contend on home shard s0 advisory lock"
    );
    c_lock1.simple_query("COMMIT").await.unwrap();
    c_lock2.simple_query("COMMIT").await.unwrap();
    drop(c_lock1);
    drop(c_lock2);
    let _ = t_l1.await;
    let _ = t_l2.await;

    // 3. Promote s0's standby (s0_r) to timeline 2 under concurrent write load on BOTH shards!
    let acked_s0 = Arc::new(Mutex::new(Vec::<i64>::new()));
    let acked_s1 = Arc::new(Mutex::new(Vec::<i64>::new()));
    let stop_load = Arc::new(AtomicBool::new(false));

    let dsn_w0 = dsn.clone();
    let acked_s0_bg = Arc::clone(&acked_s0);
    let stop_w0 = Arc::clone(&stop_load);
    let writer_s0 = tokio::spawn(async move {
        let mut seq = 1i64;
        while !stop_w0.load(Ordering::Acquire) || acked_s0_bg.lock().len() < 20 {
            let Ok((client, conn)) = tokio_postgres::connect(&dsn_w0, NoTls).await else {
                tokio::time::sleep(Duration::from_millis(15)).await;
                continue;
            };
            let ct = tokio::spawn(async move {
                let _ = conn.await;
            });
            while !stop_w0.load(Ordering::Acquire) || acked_s0_bg.lock().len() < 20 {
                let id_seq = seq;
                seq += 1;
                match client
                    .simple_query(&format!(
                        "INSERT INTO items (id, amt) VALUES (42, {id_seq})"
                    ))
                    .await
                {
                    Ok(_) => acked_s0_bg.lock().push(id_seq),
                    Err(_) => break,
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            drop(client);
            let _ = ct.await;
            if stop_w0.load(Ordering::Acquire) && acked_s0_bg.lock().len() >= 20 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
    });

    let dsn_w1 = dsn.clone();
    let acked_s1_bg = Arc::clone(&acked_s1);
    let stop_w1 = Arc::clone(&stop_load);
    let writer_s1 = tokio::spawn(async move {
        let (client, conn) = tokio_postgres::connect(&dsn_w1, NoTls).await.unwrap();
        let ct = tokio::spawn(async move {
            let _ = conn.await;
        });
        let mut seq = 10_000i64;
        while !stop_w1.load(Ordering::Acquire) {
            let id_seq = seq;
            seq += 1;
            client
                .simple_query(&format!(
                    "INSERT INTO items (id, amt) VALUES (9223372036854775807, {id_seq})"
                ))
                .await
                .expect("s1 writes must never fail during s0 promotion");
            acked_s1_bg.lock().push(id_seq);
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        drop(client);
        let _ = ct.await;
    });

    // Wait for initial pre-promotion writes on both shards.
    for _ in 0..100 {
        if acked_s0.lock().len() >= 5 && acked_s1.lock().len() >= 5 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(15)).await;
    }
    assert!(acked_s0.lock().len() >= 5);
    assert!(acked_s1.lock().len() >= 5);

    // Crash s0_p and promote s0_r on timeline 2!
    s0_p.alive.store(false, Ordering::Release);
    s0_p.set_mirror_peer(None);
    s0_r.in_recovery.store(false, Ordering::Release);
    s0_r.timeline.store(2, Ordering::Release);

    // Wait for ProxyServer's per-shard replication monitor to promote s0 -> s0_r.
    let mut promoted = false;
    for _ in 0..150 {
        let snap = sharding.map.snapshot();
        if snap.shards[0].primary == addr_s0_r {
            promoted = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(promoted, "s0 did not follow standby promotion to s0_r");
    assert_eq!(
        sharding.map.snapshot().shards[1].primary,
        addr_s1_p,
        "s1 primary must remain unchanged"
    );

    // Let post-promotion writes land on s0_r and s1_p.
    let pre_count = acked_s0.lock().len();
    for _ in 0..150 {
        if acked_s0.lock().len() >= pre_count + 10 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(
        acked_s0.lock().len() >= pre_count + 10,
        "post-promotion writes did not resume on promoted s0_r"
    );

    stop_load.store(true, Ordering::Release);
    writer_s0.await.unwrap();
    writer_s1.await.unwrap();

    // Every acknowledged write on BOTH shards must be present EXACTLY ONCE!
    let final_s0_rows = s0_r.writes.lock().clone();
    let mut s0_counts: HashMap<i64, usize> = HashMap::new();
    for w in &final_s0_rows {
        *s0_counts.entry(*w).or_default() += 1;
    }
    for acked in acked_s0.lock().iter() {
        assert_eq!(
            s0_counts.get(acked).copied().unwrap_or(0),
            1,
            "acknowledged s0 write {acked} must exist exactly once on promoted s0_r"
        );
    }

    let final_s1_rows = s1_p.writes.lock().clone();
    let mut s1_counts: HashMap<i64, usize> = HashMap::new();
    for w in &final_s1_rows {
        *s1_counts.entry(*w).or_default() += 1;
    }
    for acked in acked_s1.lock().iter() {
        assert_eq!(
            s1_counts.get(acked).copied().unwrap_or(0),
            1,
            "acknowledged s1 write {acked} must exist exactly once on s1_p"
        );
    }

    // 4. Verify stale old primary (s0_p) waking back up on timeline 1 is rejected by the fence.
    let stale_outcome = sharding
        .replication
        .apply_shard_probes(
            "s0",
            &[
                ShardMemberProbe::primary(&addr_s0_p, Some(1)),
                ShardMemberProbe::unreachable(&addr_s0_r),
            ],
            &sharding.map,
        )
        .unwrap();
    assert!(matches!(
        stale_outcome,
        ShardPollOutcome::RejectedStale { .. }
    ));
    assert_eq!(sharding.map.snapshot().shards[0].primary, addr_s0_r);

    // Re-confirm s0_r healthy on timeline 2 and verify unlisted objects follow promoted s0_r.
    let _ = sharding
        .replication
        .apply_shard_probes(
            "s0",
            &[
                ShardMemberProbe::unreachable(&addr_s0_p),
                ShardMemberProbe::primary(&addr_s0_r, Some(2)),
            ],
            &sharding.map,
        )
        .unwrap();
    let (c_post, conn_post) = tokio_postgres::connect(&dsn, NoTls).await.unwrap();
    let t_post = tokio::spawn(async move {
        let _ = conn_post.await;
    });
    c_post
        .simple_query("SELECT id FROM items WHERE id = 9223372036854775807")
        .await
        .unwrap();
    let next_seq = c_post.simple_query("SELECT nextval('ids')").await.unwrap();
    let got_seq = next_seq
        .iter()
        .find_map(|m| match m {
            tokio_postgres::SimpleQueryMessage::Row(r) => r.get(0)?.parse::<u64>().ok(),
            _ => None,
        })
        .unwrap();
    assert_eq!(
        got_seq, 4,
        "sequence must continue monotonically on promoted home shard primary s0_r"
    );
    assert_eq!(s1_p.seq_val.load(Ordering::Acquire), 0);

    drop(c_read);
    drop(c_post);
    let _ = conn_read_task.await;
    let _ = t_post.await;
    server.shutdown();
    tokio::time::timeout(Duration::from_secs(5), srv_task)
        .await
        .expect("server shutdown timeout")
        .unwrap()
        .unwrap();
    h0p.abort();
    h0r.abort();
    h1p.abort();
    h1r.abort();
}
