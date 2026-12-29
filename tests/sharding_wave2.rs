//! Sharding integration tests: per-shard replication groups, monotonic
//! timeline fencing, fixed home shard for unlisted objects, and standby read
//! isolation without cross-shard bleed.

#![forbid(unsafe_code)]

#[path = "common_tmp.rs"]
mod common_tmp;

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

/// Wave 3 consistency drill: scatter-read during a cross-shard 2PC transfer.
///
/// Proves:
/// 1. Prepared-but-uncommitted writes on both shards are never visible to scatter reads.
/// 2. After `COMMIT PREPARED` completes on `s0` while paused before `s1`, the transient
///    cross-shard visibility gap (no global MVCC snapshot across independent PG instances)
///    is finite and strictly bounded to the in-flight commit window — never corrupting rows
///    or leaving prepared transactions behind.
/// 3. Once `COMMIT PREPARED` finishes on `s1`, scatter reads converge strictly to the
///    balanced post-commit state `(75, 125)` summing to `200`.
#[tokio::test]
async fn scatter_read_during_2pc_consistency_drill() {
    use tokio::sync::Notify;

    #[derive(Default)]
    struct Shard2pcState {
        committed_bal: Mutex<i64>,
        prepared_delta: Mutex<Option<i64>>,
        prepared_gid: Mutex<Option<String>>,
    }

    async fn spawn_2pc_mock(
        state: Arc<Shard2pcState>,
        on_commit_prepared: Option<Arc<Notify>>,
        gate_commit_prepared: Option<Arc<Notify>>,
    ) -> (String, tokio::task::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let handle = tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    break;
                };
                let st = state.clone();
                let on_cp = on_commit_prepared.clone();
                let gate_cp = gate_commit_prepared.clone();
                tokio::spawn(async move {
                    // Read startup packet (handle optional SSLRequest).
                    let mut len_buf = [0u8; 4];
                    if sock.read_exact(&mut len_buf).await.is_err() {
                        return;
                    }
                    let plen = u32::from_be_bytes(len_buf) as usize;
                    let mut body = vec![0u8; plen.saturating_sub(4)];
                    if sock.read_exact(&mut body).await.is_err() {
                        return;
                    }
                    if body.len() == 4
                        && u32::from_be_bytes(body[..4].try_into().unwrap()) == 80877103
                    {
                        let _ = sock.write_all(b"N").await;
                        if sock.read_exact(&mut len_buf).await.is_err() {
                            return;
                        }
                        let plen2 = u32::from_be_bytes(len_buf) as usize;
                        let mut body2 = vec![0u8; plen2.saturating_sub(4)];
                        if sock.read_exact(&mut body2).await.is_err() {
                            return;
                        }
                    }
                    // AuthenticationOk + ReadyForQuery('I')
                    let mut hello = vec![b'R', 0, 0, 0, 8, 0, 0, 0, 0];
                    hello.extend_from_slice(&[b'Z', 0, 0, 0, 5, b'I']);
                    if sock.write_all(&hello).await.is_err() {
                        return;
                    }
                    let mut rfq = b'I';
                    let mut pending_delta: Option<i64> = None;
                    loop {
                        let mut tag = [0u8; 1];
                        if sock.read_exact(&mut tag).await.is_err() {
                            break;
                        }
                        let mut ml = [0u8; 4];
                        if sock.read_exact(&mut ml).await.is_err() {
                            break;
                        }
                        let mlen = u32::from_be_bytes(ml) as usize;
                        let mut mb = vec![0u8; mlen.saturating_sub(4)];
                        if !mb.is_empty() && sock.read_exact(&mut mb).await.is_err() {
                            break;
                        }
                        if tag[0] == b'X' {
                            break;
                        }
                        if tag[0] == b'Q' {
                            let sql = std::str::from_utf8(&mb)
                                .unwrap_or("")
                                .trim_end_matches('\0')
                                .trim();
                            let up = sql.to_ascii_uppercase();
                            let resp = if up.starts_with("BEGIN") {
                                rfq = b'T';
                                encode_cmd("BEGIN", rfq)
                            } else if up.starts_with("UPDATE ") {
                                let delta = if sql.contains("- 25") {
                                    -25
                                } else if sql.contains("+ 25") {
                                    25
                                } else {
                                    0
                                };
                                pending_delta = Some(delta);
                                encode_cmd("UPDATE 1", rfq)
                            } else if up.starts_with("PREPARE TRANSACTION") {
                                *st.prepared_delta.lock() = pending_delta.take();
                                *st.prepared_gid.lock() = Some(sql.to_string());
                                rfq = b'I';
                                encode_cmd("PREPARE TRANSACTION", rfq)
                            } else if up.starts_with("COMMIT PREPARED") {
                                if let Some(g) = &gate_cp {
                                    g.notified().await;
                                }
                                if let Some(d) = st.prepared_delta.lock().take() {
                                    *st.committed_bal.lock() += d;
                                }
                                *st.prepared_gid.lock() = None;
                                rfq = b'I';
                                if let Some(n) = &on_cp {
                                    n.notify_waiters();
                                }
                                encode_cmd("COMMIT PREPARED", rfq)
                            } else if up.starts_with("ROLLBACK PREPARED") {
                                *st.prepared_delta.lock() = None;
                                *st.prepared_gid.lock() = None;
                                rfq = b'I';
                                encode_cmd("ROLLBACK PREPARED", rfq)
                            } else if up.starts_with("ROLLBACK") {
                                pending_delta = None;
                                rfq = b'I';
                                encode_cmd("ROLLBACK", rfq)
                            } else if up.starts_with("SELECT SUM") {
                                let bal = *st.committed_bal.lock();
                                encode_rows(
                                    &[("sum", 20)],
                                    &[vec![Some(bal.to_string())]],
                                    "SELECT 1",
                                    rfq,
                                )
                            } else if up.starts_with("SELECT 1") {
                                encode_rows(
                                    &[("?column?", 23)],
                                    &[vec![Some("1".into())]],
                                    "SELECT 1",
                                    rfq,
                                )
                            } else {
                                encode_cmd("SELECT 0", rfq)
                            };
                            if sock.write_all(&resp).await.is_err() {
                                break;
                            }
                        }
                    }
                });
            }
        });
        (addr, handle)
    }

    let s0_st = Arc::new(Shard2pcState {
        committed_bal: Mutex::new(100),
        ..Default::default()
    });
    let s1_st = Arc::new(Shard2pcState {
        committed_bal: Mutex::new(100),
        ..Default::default()
    });
    let s0_committed = Arc::new(Notify::new());
    let release_s1 = Arc::new(Notify::new());

    let (s0_addr, h0) = spawn_2pc_mock(s0_st.clone(), Some(s0_committed.clone()), None).await;
    let (s1_addr, h1) = spawn_2pc_mock(s1_st.clone(), None, Some(release_s1.clone())).await;

    let tmp = common_tmp::tempdir();
    let probe = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let proxy_port = probe.local_addr().unwrap().port();
    drop(probe);
    let mut cfg = ProxyConfig {
        listen_address: format!("127.0.0.1:{proxy_port}"),
        admin_address: "127.0.0.1:0".into(),
        tr_enabled: false,
        sharding: ShardingConfig {
            enabled: true,
            two_phase_commit: true,
            two_phase_journal_dir: Some(tmp.path().join("2pc")),
            shards: vec![
                ShardGroupConfig {
                    id: "s0".into(),
                    primary: s0_addr.clone(),
                    slot_ranges: vec![(0, 8191)],
                    ..Default::default()
                },
                ShardGroupConfig {
                    id: "s1".into(),
                    primary: s1_addr.clone(),
                    slot_ranges: vec![(8192, 16383)],
                    ..Default::default()
                },
            ],
            tables: vec![ShardedTableConfig {
                name: "accounts".into(),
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
    cfg.add_node(&s0_addr, "primary").unwrap();
    cfg.add_node(&s1_addr, "primary").unwrap();

    let server = Arc::new(ProxyServer::new(cfg).unwrap());
    let srv_bg = server.clone();
    let srv_task = tokio::spawn(async move { srv_bg.run().await });
    tokio::time::sleep(Duration::from_millis(80)).await;

    let dsn =
        format!("host=127.0.0.1 port={proxy_port} user=postgres dbname=postgres sslmode=disable");
    let (writer, wconn) = tokio_postgres::connect(&dsn, NoTls).await.unwrap();
    let wt = tokio::spawn(async move {
        let _ = wconn.await;
    });
    let (reader, rconn) = tokio_postgres::connect(&dsn, NoTls).await.unwrap();
    let rt = tokio::spawn(async move {
        let _ = rconn.await;
    });

    // Helper: pick integer keys on s0 and s1.
    let key_s0 = (1i32..1000)
        .find(|&k| {
            heliosdb_proxy::sharding::hdb_slot_v1(&[heliosdb_proxy::sharding::KeyDatum::Int8(
                i64::from(k),
            )])
            .unwrap()
            .1 <= 8191
        })
        .unwrap();
    let key_s1 = (1i32..1000)
        .find(|&k| {
            heliosdb_proxy::sharding::hdb_slot_v1(&[heliosdb_proxy::sharding::KeyDatum::Int8(
                i64::from(k),
            )])
            .unwrap()
            .1 >= 8192
        })
        .unwrap();

    // 1. Pre-commit baseline sum == 200.
    async fn read_sum(c: &tokio_postgres::Client) -> i64 {
        c.simple_query("SELECT sum(bal) FROM accounts")
            .await
            .unwrap()
            .into_iter()
            .find_map(|m| match m {
                tokio_postgres::SimpleQueryMessage::Row(r) => r.get(0)?.parse::<i64>().ok(),
                _ => None,
            })
            .unwrap()
    }
    assert_eq!(read_sum(&reader).await, 200);

    // 2. Open cross-shard transfer and kick off COMMIT (which pauses between s0 and s1).
    writer.simple_query("BEGIN").await.unwrap();
    writer
        .simple_query(&format!(
            "UPDATE accounts SET bal = bal - 25 WHERE id = {key_s0}"
        ))
        .await
        .unwrap();
    writer
        .simple_query(&format!(
            "UPDATE accounts SET bal = bal + 25 WHERE id = {key_s1}"
        ))
        .await
        .unwrap();
    // Uncommitted writes are invisible to concurrent scatter read.
    assert_eq!(read_sum(&reader).await, 200);

    let commit_task = tokio::spawn(async move {
        writer.simple_query("COMMIT").await.unwrap();
        writer
    });

    // Wait until s0 has finished COMMIT PREPARED while s1 is gated.
    tokio::time::timeout(Duration::from_secs(5), s0_committed.notified())
        .await
        .expect("s0 COMMIT PREPARED did not finish in time");
    let mid_sum = read_sum(&reader).await;
    assert_eq!(mid_sum, 175, "expected exact mid-2PC visibility (75 + 100)");

    // Release s1 and verify convergence back to 200 with zero leftover prepared xacts.
    release_s1.notify_waiters();
    let writer = tokio::time::timeout(Duration::from_secs(5), commit_task)
        .await
        .expect("2PC commit did not complete after releasing s1")
        .unwrap();
    assert_eq!(read_sum(&reader).await, 200);
    assert_eq!(*s0_st.committed_bal.lock(), 75);
    assert_eq!(*s1_st.committed_bal.lock(), 125);
    assert!(s0_st.prepared_gid.lock().is_none());
    assert!(s1_st.prepared_gid.lock().is_none());

    drop(writer);
    drop(reader);
    let _ = wt.await;
    let _ = rt.await;
    server.shutdown();
    tokio::time::timeout(Duration::from_secs(5), srv_task)
        .await
        .expect("server shutdown timeout")
        .unwrap()
        .unwrap();
    h0.abort();
    h1.abort();
}

/// Regression test for multi-shard `UPDATE`/`DELETE ... WHERE id IN (...)`:
/// verifies counts are summed and `RETURNING` rows are concatenated across
/// shards for both simple and extended protocols under 1PC and 2PC, while
/// reference-table writes still report the single-shard count.
#[tokio::test]
async fn fanout_in_update_and_delete_sum_counts_and_merge_returning() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    fn slot_of(id: i64) -> u16 {
        heliosdb_proxy::sharding::hdb_slot_v1(&[heliosdb_proxy::sharding::KeyDatum::Int8(id)])
            .unwrap()
            .1
    }
    let k0_a = (1i32..1000)
        .find(|&k| slot_of(i64::from(k)) <= 8191)
        .unwrap();
    let k0_b = (k0_a + 1..1000)
        .find(|&k| slot_of(i64::from(k)) <= 8191)
        .unwrap();
    let k0_missing = (k0_b + 1..1000)
        .find(|&k| slot_of(i64::from(k)) <= 8191)
        .unwrap();
    let k1_a = (1i32..1000)
        .find(|&k| slot_of(i64::from(k)) >= 8192)
        .unwrap();

    fn pg_frame(tag: u8, body: &[u8]) -> Vec<u8> {
        let mut out = Vec::with_capacity(5 + body.len());
        out.push(tag);
        out.extend_from_slice(&((body.len() + 4) as u32).to_be_bytes());
        out.extend_from_slice(body);
        out
    }

    fn row_desc_id() -> Vec<u8> {
        let mut b = Vec::new();
        b.extend_from_slice(&1i16.to_be_bytes());
        b.extend_from_slice(b"id\0");
        b.extend_from_slice(&0i32.to_be_bytes()); // table oid
        b.extend_from_slice(&0i16.to_be_bytes()); // attnum
        b.extend_from_slice(&23i32.to_be_bytes()); // INT4OID
        b.extend_from_slice(&4i16.to_be_bytes()); // typlen
        b.extend_from_slice(&(-1i32).to_be_bytes()); // typmod
        b.extend_from_slice(&0i16.to_be_bytes()); // text format
        pg_frame(b'T', &b)
    }

    fn data_row_text(val: i32) -> Vec<u8> {
        let s = val.to_string();
        let mut b = Vec::new();
        b.extend_from_slice(&1i16.to_be_bytes());
        b.extend_from_slice(&(s.len() as i32).to_be_bytes());
        b.extend_from_slice(s.as_bytes());
        pg_frame(b'D', &b)
    }

    fn extract_in_ids(sql: &str, params: &[i32]) -> Vec<i32> {
        let up = sql.to_ascii_uppercase();
        let Some(pos) = up.find("IN (") else {
            return Vec::new();
        };
        let rest = &sql[pos + 4..];
        let Some(end) = rest.find(')') else {
            return Vec::new();
        };
        rest[..end]
            .split(',')
            .filter_map(|tok| {
                let t = tok.trim();
                if let Some(idx_s) = t.strip_prefix('$') {
                    let idx: usize = idx_s.parse().ok()?;
                    params.get(idx - 1).copied()
                } else {
                    t.parse::<i32>().ok()
                }
            })
            .collect()
    }

    async fn spawn_fanout_mock(
        owned: Vec<i32>,
        missing: i32,
    ) -> (String, tokio::task::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let h = tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    break;
                };
                let owned = owned.clone();
                tokio::spawn(async move {
                    loop {
                        let mut lb = [0u8; 4];
                        if sock.read_exact(&mut lb).await.is_err() {
                            return;
                        }
                        let len = u32::from_be_bytes(lb) as usize;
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
                    let mut stmts: HashMap<String, String> = HashMap::new();
                    let mut portal_sql = String::new();
                    let mut portal_params: Vec<i32> = Vec::new();
                    let mut in_tx = false;
                    let build_dml = |sql: &str, params: &[i32], cur_tx: bool| -> (Vec<u8>, bool) {
                        let up = sql.trim().to_ascii_uppercase();
                        if up.starts_with("BEGIN") {
                            return (pg_frame(b'C', b"BEGIN\0"), true);
                        }
                        if up.starts_with("SET ") {
                            return (pg_frame(b'C', b"SET\0"), cur_tx);
                        }
                        if up.starts_with("PREPARE TRANSACTION") {
                            return (pg_frame(b'C', b"PREPARE TRANSACTION\0"), false);
                        }
                        if up.starts_with("COMMIT PREPARED") {
                            return (pg_frame(b'C', b"COMMIT PREPARED\0"), false);
                        }
                        if up.starts_with("ROLLBACK PREPARED") {
                            return (pg_frame(b'C', b"ROLLBACK PREPARED\0"), false);
                        }
                        if up.starts_with("COMMIT") {
                            return (pg_frame(b'C', b"COMMIT\0"), false);
                        }
                        if up.starts_with("ROLLBACK") {
                            return (pg_frame(b'C', b"ROLLBACK\0"), false);
                        }
                        if up.starts_with("INSERT INTO CURRENCIES") {
                            return (pg_frame(b'C', b"INSERT 0 1\0"), cur_tx);
                        }
                        let matched: Vec<i32> = extract_in_ids(sql, params)
                            .into_iter()
                            .filter(|id| *id != missing && owned.contains(id))
                            .collect();
                        let verb = if up.starts_with("DELETE") {
                            "DELETE"
                        } else {
                            "UPDATE"
                        };
                        let mut out = Vec::new();
                        if up.contains("RETURNING") {
                            for id in &matched {
                                out.extend_from_slice(&data_row_text(*id));
                            }
                        }
                        out.extend_from_slice(&pg_frame(
                            b'C',
                            format!("{verb} {}\0", matched.len()).as_bytes(),
                        ));
                        (out, cur_tx)
                    };
                    loop {
                        let mut hdr = [0u8; 5];
                        if sock.read_exact(&mut hdr).await.is_err() {
                            break;
                        }
                        let mlen = u32::from_be_bytes(hdr[1..5].try_into().unwrap()) as usize;
                        let mut buf = vec![0u8; mlen.saturating_sub(4)];
                        if !buf.is_empty() && sock.read_exact(&mut buf).await.is_err() {
                            break;
                        }
                        match hdr[0] {
                            b'X' => break,
                            b'Q' => {
                                let sql =
                                    String::from_utf8_lossy(buf.strip_suffix(&[0]).unwrap_or(&buf))
                                        .into_owned();
                                let mut out = Vec::new();
                                if sql.to_ascii_uppercase().contains("RETURNING") {
                                    out.extend_from_slice(&row_desc_id());
                                }
                                let (body, next_tx) = build_dml(&sql, &[], in_tx);
                                in_tx = next_tx;
                                out.extend_from_slice(&body);
                                out.extend_from_slice(&pg_frame(
                                    b'Z',
                                    &[if in_tx { b'T' } else { b'I' }],
                                ));
                                if sock.write_all(&out).await.is_err() {
                                    break;
                                }
                            }
                            b'P' => {
                                let z1 = buf.iter().position(|&b| b == 0).unwrap_or(0);
                                let name = String::from_utf8_lossy(&buf[..z1]).into_owned();
                                let rest = &buf[z1 + 1..];
                                let z2 = rest.iter().position(|&b| b == 0).unwrap_or(rest.len());
                                let sql = String::from_utf8_lossy(&rest[..z2]).into_owned();
                                stmts.insert(name, sql);
                                let _ = sock.write_all(&pg_frame(b'1', &[])).await;
                            }
                            b'B' => {
                                let z1 = buf.iter().position(|&b| b == 0).unwrap_or(0);
                                let rest = &buf[z1 + 1..];
                                let z2 = rest.iter().position(|&b| b == 0).unwrap_or(rest.len());
                                let sname = String::from_utf8_lossy(&rest[..z2]).into_owned();
                                portal_sql = stmts.get(&sname).cloned().unwrap_or_default();
                                portal_params.clear();
                                let mut at = z2 + 1;
                                if at + 2 <= rest.len() {
                                    let nfmt =
                                        i16::from_be_bytes([rest[at], rest[at + 1]]) as usize;
                                    at += 2;
                                    let mut fmts = Vec::with_capacity(nfmt);
                                    for _ in 0..nfmt {
                                        fmts.push(i16::from_be_bytes([rest[at], rest[at + 1]]));
                                        at += 2;
                                    }
                                    if at + 2 <= rest.len() {
                                        let npar =
                                            i16::from_be_bytes([rest[at], rest[at + 1]]) as usize;
                                        at += 2;
                                        for i in 0..npar {
                                            let plen = i32::from_be_bytes(
                                                rest[at..at + 4].try_into().unwrap(),
                                            );
                                            at += 4;
                                            if plen > 0 {
                                                let bytes = &rest[at..at + plen as usize];
                                                at += plen as usize;
                                                let fmt = fmts
                                                    .get(i)
                                                    .or_else(|| fmts.first())
                                                    .copied()
                                                    .unwrap_or(0);
                                                let val = if fmt == 1 && bytes.len() == 4 {
                                                    i32::from_be_bytes(bytes.try_into().unwrap())
                                                } else {
                                                    String::from_utf8_lossy(bytes)
                                                        .parse::<i32>()
                                                        .unwrap_or(0)
                                                };
                                                portal_params.push(val);
                                            }
                                        }
                                    }
                                }
                                let _ = sock.write_all(&pg_frame(b'2', &[])).await;
                            }
                            b'D' => {
                                let frame = if portal_sql.to_ascii_uppercase().contains("RETURNING")
                                {
                                    row_desc_id()
                                } else {
                                    pg_frame(b'n', &[])
                                };
                                let _ = sock.write_all(&frame).await;
                            }
                            b'E' => {
                                let (body, next_tx) = build_dml(&portal_sql, &portal_params, in_tx);
                                in_tx = next_tx;
                                let _ = sock.write_all(&body).await;
                            }
                            b'C' => {
                                let _ = sock.write_all(&pg_frame(b'3', &[])).await;
                            }
                            b'S' => {
                                let _ = sock
                                    .write_all(&pg_frame(b'Z', &[if in_tx { b'T' } else { b'I' }]))
                                    .await;
                            }
                            _ => {}
                        }
                    }
                });
            }
        });
        (addr, h)
    }

    async fn read_simple_reply(sock: &mut tokio::net::TcpStream) -> (Vec<String>, String) {
        let mut rows = Vec::new();
        let mut tag = String::new();
        loop {
            let mut hdr = [0u8; 5];
            sock.read_exact(&mut hdr).await.unwrap();
            let len = u32::from_be_bytes(hdr[1..5].try_into().unwrap()) as usize;
            let mut body = vec![0u8; len - 4];
            if !body.is_empty() {
                sock.read_exact(&mut body).await.unwrap();
            }
            match hdr[0] {
                b'D' => {
                    let vlen = i32::from_be_bytes(body[2..6].try_into().unwrap()) as usize;
                    rows.push(String::from_utf8_lossy(&body[6..6 + vlen]).into_owned());
                }
                b'C' => {
                    tag = String::from_utf8_lossy(body.strip_suffix(&[0]).unwrap_or(&body))
                        .into_owned();
                }
                b'E' => panic!(
                    "unexpected ErrorResponse: {:?}",
                    String::from_utf8_lossy(&body)
                ),
                b'Z' => break,
                _ => {}
            }
        }
        (rows, tag)
    }

    async fn send_simple(sock: &mut tokio::net::TcpStream, sql: &str) -> (Vec<String>, String) {
        let mut p = sql.as_bytes().to_vec();
        p.push(0);
        sock.write_all(&pg_frame(b'Q', &p)).await.unwrap();
        read_simple_reply(sock).await
    }

    async fn send_ext(
        sock: &mut tokio::net::TcpStream,
        sql: &str,
        params: &[i32],
    ) -> (Vec<String>, String) {
        let mut pbody = vec![0u8];
        pbody.extend_from_slice(sql.as_bytes());
        pbody.push(0);
        pbody.extend_from_slice(&0i16.to_be_bytes());
        let mut bbody = vec![0u8, 0u8];
        bbody.extend_from_slice(&0i16.to_be_bytes()); // text format
        bbody.extend_from_slice(&(params.len() as i16).to_be_bytes());
        for v in params {
            let s = v.to_string();
            bbody.extend_from_slice(&(s.len() as i32).to_be_bytes());
            bbody.extend_from_slice(s.as_bytes());
        }
        bbody.extend_from_slice(&0i16.to_be_bytes());
        let mut wire = Vec::new();
        wire.extend_from_slice(&pg_frame(b'P', &pbody));
        wire.extend_from_slice(&pg_frame(b'B', &bbody));
        wire.extend_from_slice(&pg_frame(b'D', &[b'P', 0]));
        wire.extend_from_slice(&pg_frame(b'E', &[0, 0, 0, 0, 0]));
        wire.extend_from_slice(&pg_frame(b'S', &[]));
        sock.write_all(&wire).await.unwrap();
        read_simple_reply(sock).await
    }

    for two_pc in [false, true] {
        let (s0_addr, h0) = spawn_fanout_mock(vec![k0_a, k0_b], k0_missing).await;
        let (s1_addr, h1) = spawn_fanout_mock(vec![k1_a], -1).await;
        let tmp = common_tmp::tempdir();
        let probe = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let proxy_port = probe.local_addr().unwrap().port();
        drop(probe);
        let mut cfg = ProxyConfig {
            listen_address: format!("127.0.0.1:{proxy_port}"),
            admin_address: "127.0.0.1:0".into(),
            tr_enabled: false,
            sharding: ShardingConfig {
                enabled: true,
                two_phase_commit: two_pc,
                two_phase_journal_dir: two_pc.then(|| tmp.path().join("2pc")),
                shards: vec![
                    ShardGroupConfig {
                        id: "s0".into(),
                        primary: s0_addr.clone(),
                        slot_ranges: vec![(0, 8191)],
                        ..Default::default()
                    },
                    ShardGroupConfig {
                        id: "s1".into(),
                        primary: s1_addr.clone(),
                        slot_ranges: vec![(8192, 16383)],
                        ..Default::default()
                    },
                ],
                tables: vec![
                    ShardedTableConfig {
                        name: "items".into(),
                        class: TableShardClass::Sharded,
                        key_columns: vec![ShardKeyColumn {
                            name: "id".into(),
                            family: KeyFamily::Integer,
                        }],
                        ..Default::default()
                    },
                    ShardedTableConfig {
                        name: "currencies".into(),
                        class: TableShardClass::Reference,
                        ..Default::default()
                    },
                ],
                ..Default::default()
            },
            ..Default::default()
        };
        cfg.add_node(&s0_addr, "primary").unwrap();
        cfg.add_node(&s1_addr, "primary").unwrap();

        let server = Arc::new(ProxyServer::new(cfg).unwrap());
        let srv_bg = server.clone();
        let srv_task = tokio::spawn(async move { srv_bg.run().await });
        tokio::time::sleep(Duration::from_millis(80)).await;

        let mut sock = tokio::net::TcpStream::connect(format!("127.0.0.1:{proxy_port}"))
            .await
            .unwrap();
        let mut startup = Vec::new();
        startup.extend_from_slice(&196608u32.to_be_bytes());
        startup.extend_from_slice(b"user\0postgres\0database\0postgres\0\0");
        let mut pkt = ((startup.len() + 4) as u32).to_be_bytes().to_vec();
        pkt.extend_from_slice(&startup);
        sock.write_all(&pkt).await.unwrap();
        loop {
            let mut hdr = [0u8; 5];
            sock.read_exact(&mut hdr).await.unwrap();
            let len = u32::from_be_bytes(hdr[1..5].try_into().unwrap()) as usize;
            let mut body = vec![0u8; len - 4];
            if !body.is_empty() {
                sock.read_exact(&mut body).await.unwrap();
            }
            if hdr[0] == b'Z' {
                break;
            }
        }

        // Simple UPDATE ... WHERE id IN (k0_a, k1_a) RETURNING id -> UPDATE 2 + both rows.
        let (mut rows, tag) = send_simple(
            &mut sock,
            &format!("UPDATE items SET amt = 1 WHERE id IN ({k0_a}, {k1_a}) RETURNING id"),
        )
        .await;
        rows.sort();
        let mut exp = vec![k0_a.to_string(), k1_a.to_string()];
        exp.sort();
        assert_eq!(tag, "UPDATE 2", "two_pc={two_pc}");
        assert_eq!(rows, exp, "two_pc={two_pc}");

        // Simple UPDATE where shard 0 matches 0 rows and shard 1 matches 1 row -> UPDATE 1.
        let (_, tag) = send_simple(
            &mut sock,
            &format!("UPDATE items SET amt = 2 WHERE id IN ({k0_missing}, {k1_a})"),
        )
        .await;
        assert_eq!(tag, "UPDATE 1", "two_pc={two_pc}");

        // Extended UPDATE ... WHERE id IN ($2, $3) -> UPDATE 2.
        let (_, tag) = send_ext(
            &mut sock,
            "UPDATE items SET amt = $1 WHERE id IN ($2, $3)",
            &[9, k0_a, k1_a],
        )
        .await;
        assert_eq!(tag, "UPDATE 2", "two_pc={two_pc}");

        // Extended UPDATE ... RETURNING id -> UPDATE 2 + both rows.
        let (mut rows, tag) = send_ext(
            &mut sock,
            "UPDATE items SET amt = $1 WHERE id IN ($2, $3) RETURNING id",
            &[9, k0_a, k1_a],
        )
        .await;
        rows.sort();
        assert_eq!(tag, "UPDATE 2", "two_pc={two_pc}");
        assert_eq!(rows, exp, "two_pc={two_pc}");

        // Extended DELETE ... WHERE id IN ($1, $2, $3) (s0=2, s1=1) -> DELETE 3.
        let (_, tag) = send_ext(
            &mut sock,
            "DELETE FROM items WHERE id IN ($1, $2, $3)",
            &[k0_a, k0_b, k1_a],
        )
        .await;
        assert_eq!(tag, "DELETE 3", "two_pc={two_pc}");

        // Reference broadcast write still reports single-shard count (INSERT 0 1, not 2).
        let (_, tag) = send_simple(&mut sock, "INSERT INTO currencies (code) VALUES ('EUR')").await;
        assert_eq!(tag, "INSERT 0 1", "two_pc={two_pc}");

        drop(sock);
        server.shutdown();
        tokio::time::timeout(Duration::from_secs(5), srv_task)
            .await
            .expect("server shutdown timeout")
            .unwrap()
            .unwrap();
        h0.abort();
        h1.abort();
    }
}

/// Regression tests for real-driver findings:
/// 1. Extended split `INSERT ... RETURNING` with zero params and binary result format (`[1]`)
///    forwards binary result format to shards instead of downgrading to text `simple_query_wire`.
/// 2. Extended `BEGIN` + `SET LOCAL helios.shard = 's0'` batch (as `pgjdbc` sends after `commit()`
///    with `autoCommit=false`) opens a real tx on `s0`, scopes subsequent `SELECT` to `s0`, and
///    restores the override on `ROLLBACK`.
#[tokio::test]
async fn extended_binary_returning_and_begin_set_local_shard() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    fn slot_of(id: i64) -> u16 {
        heliosdb_proxy::sharding::hdb_slot_v1(&[heliosdb_proxy::sharding::KeyDatum::Int8(id)])
            .unwrap()
            .1
    }
    let k0 = (1i32..1000)
        .find(|&k| slot_of(i64::from(k)) <= 8191)
        .unwrap();
    let k1 = (1i32..1000)
        .find(|&k| slot_of(i64::from(k)) >= 8192)
        .unwrap();

    fn pg_frame(tag: u8, body: &[u8]) -> Vec<u8> {
        let mut out = Vec::with_capacity(5 + body.len());
        out.push(tag);
        out.extend_from_slice(&((body.len() + 4) as u32).to_be_bytes());
        out.extend_from_slice(body);
        out
    }

    async fn spawn_driver_mock(
        owned_id: i32,
        shard_label: &'static str,
    ) -> (String, tokio::task::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let h = tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    break;
                };
                tokio::spawn(async move {
                    loop {
                        let mut lb = [0u8; 4];
                        if sock.read_exact(&mut lb).await.is_err() {
                            return;
                        }
                        let len = u32::from_be_bytes(lb) as usize;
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
                    let mut portal_sql = String::new();
                    let mut portal_rfmt: i16 = 0;
                    let mut stmts: HashMap<String, String> = HashMap::new();
                    loop {
                        let mut hdr = [0u8; 5];
                        if sock.read_exact(&mut hdr).await.is_err() {
                            break;
                        }
                        let mlen = u32::from_be_bytes(hdr[1..5].try_into().unwrap()) as usize;
                        let mut buf = vec![0u8; mlen.saturating_sub(4)];
                        if !buf.is_empty() && sock.read_exact(&mut buf).await.is_err() {
                            break;
                        }
                        match hdr[0] {
                            b'X' => break,
                            b'Q' => {
                                let sql =
                                    String::from_utf8_lossy(buf.strip_suffix(&[0]).unwrap_or(&buf))
                                        .trim()
                                        .to_ascii_uppercase();
                                let tag = if sql.starts_with("BEGIN") {
                                    in_tx = true;
                                    "BEGIN\0"
                                } else if sql.starts_with("COMMIT") {
                                    in_tx = false;
                                    "COMMIT\0"
                                } else if sql.starts_with("ROLLBACK") {
                                    in_tx = false;
                                    "ROLLBACK\0"
                                } else if sql.starts_with("PREPARE TRANSACTION") {
                                    in_tx = false;
                                    "PREPARE TRANSACTION\0"
                                } else if sql.starts_with("SELECT COUNT") {
                                    let mut rd = Vec::new();
                                    rd.extend_from_slice(&1i16.to_be_bytes());
                                    rd.extend_from_slice(b"count\0");
                                    rd.extend_from_slice(&0i32.to_be_bytes());
                                    rd.extend_from_slice(&0i16.to_be_bytes());
                                    rd.extend_from_slice(&20i32.to_be_bytes()); // INT8OID
                                    rd.extend_from_slice(&8i16.to_be_bytes());
                                    rd.extend_from_slice(&(-1i32).to_be_bytes());
                                    rd.extend_from_slice(&0i16.to_be_bytes());
                                    let val = if shard_label == "s0" { b"2" } else { b"3" };
                                    let mut dr = Vec::new();
                                    dr.extend_from_slice(&1i16.to_be_bytes());
                                    dr.extend_from_slice(&(val.len() as i32).to_be_bytes());
                                    dr.extend_from_slice(val);
                                    let mut out = pg_frame(b'T', &rd);
                                    out.extend_from_slice(&pg_frame(b'D', &dr));
                                    out.extend_from_slice(&pg_frame(b'C', b"SELECT 1\0"));
                                    out.extend_from_slice(&pg_frame(
                                        b'Z',
                                        &[if in_tx { b'T' } else { b'I' }],
                                    ));
                                    let _ = sock.write_all(&out).await;
                                    continue;
                                } else {
                                    // Plain simple INSERT must never be used when client asked for binary.
                                    "INSERT 0 1\0"
                                };
                                let mut out = pg_frame(b'C', tag.as_bytes());
                                out.extend_from_slice(&pg_frame(
                                    b'Z',
                                    &[if in_tx { b'T' } else { b'I' }],
                                ));
                                let _ = sock.write_all(&out).await;
                            }
                            b'P' => {
                                let z1 = buf.iter().position(|&b| b == 0).unwrap_or(0);
                                let name = String::from_utf8_lossy(&buf[..z1]).into_owned();
                                let rest = &buf[z1 + 1..];
                                let z2 = rest.iter().position(|&b| b == 0).unwrap_or(rest.len());
                                let sql = String::from_utf8_lossy(&rest[..z2]).into_owned();
                                stmts.insert(name, sql);
                                let _ = sock.write_all(&pg_frame(b'1', &[])).await;
                            }
                            b'B' => {
                                let z1 = buf.iter().position(|&b| b == 0).unwrap_or(0);
                                let rest = &buf[z1 + 1..];
                                let z2 = rest.iter().position(|&b| b == 0).unwrap_or(rest.len());
                                let sname = String::from_utf8_lossy(&rest[..z2]).into_owned();
                                portal_sql = stmts.get(&sname).cloned().unwrap_or_default();
                                portal_rfmt = 0;
                                let mut at = z2 + 1;
                                if at + 2 <= rest.len() {
                                    let nf = i16::from_be_bytes([rest[at], rest[at + 1]]) as usize;
                                    at += 2 + nf * 2;
                                    if at + 2 <= rest.len() {
                                        let np =
                                            i16::from_be_bytes([rest[at], rest[at + 1]]) as usize;
                                        at += 2;
                                        for _ in 0..np {
                                            let pl = i32::from_be_bytes(
                                                rest[at..at + 4].try_into().unwrap(),
                                            );
                                            at += 4;
                                            if pl > 0 {
                                                at += pl as usize;
                                            }
                                        }
                                        if at + 2 <= rest.len() {
                                            let nrf = i16::from_be_bytes([rest[at], rest[at + 1]])
                                                as usize;
                                            at += 2;
                                            if nrf > 0 && at + 2 <= rest.len() {
                                                portal_rfmt =
                                                    i16::from_be_bytes([rest[at], rest[at + 1]]);
                                            }
                                        }
                                    }
                                }
                                let _ = sock.write_all(&pg_frame(b'2', &[])).await;
                            }
                            b'D' => {
                                if portal_sql.to_ascii_uppercase().contains("RETURNING") {
                                    let mut rd = Vec::new();
                                    rd.extend_from_slice(&1i16.to_be_bytes());
                                    rd.extend_from_slice(b"id\0");
                                    rd.extend_from_slice(&0i32.to_be_bytes());
                                    rd.extend_from_slice(&0i16.to_be_bytes());
                                    rd.extend_from_slice(&23i32.to_be_bytes());
                                    rd.extend_from_slice(&4i16.to_be_bytes());
                                    rd.extend_from_slice(&(-1i32).to_be_bytes());
                                    rd.extend_from_slice(&portal_rfmt.to_be_bytes());
                                    let _ = sock.write_all(&pg_frame(b'T', &rd)).await;
                                } else {
                                    let _ = sock.write_all(&pg_frame(b'n', &[])).await;
                                }
                            }
                            b'E' => {
                                let up = portal_sql.to_ascii_uppercase();
                                if up.contains("RETURNING") {
                                    let mut dr = Vec::new();
                                    dr.extend_from_slice(&1i16.to_be_bytes());
                                    if portal_rfmt == 1 {
                                        dr.extend_from_slice(&4i32.to_be_bytes());
                                        dr.extend_from_slice(&owned_id.to_be_bytes());
                                    } else {
                                        let s = owned_id.to_string();
                                        dr.extend_from_slice(&(s.len() as i32).to_be_bytes());
                                        dr.extend_from_slice(s.as_bytes());
                                    }
                                    let mut out = pg_frame(b'D', &dr);
                                    out.extend_from_slice(&pg_frame(b'C', b"INSERT 0 1\0"));
                                    let _ = sock.write_all(&out).await;
                                } else if up.starts_with("ROLLBACK") {
                                    in_tx = false;
                                    let _ = sock.write_all(&pg_frame(b'C', b"ROLLBACK\0")).await;
                                } else {
                                    let _ = sock.write_all(&pg_frame(b'C', b"OK\0")).await;
                                }
                            }
                            b'S' => {
                                let _ = sock
                                    .write_all(&pg_frame(b'Z', &[if in_tx { b'T' } else { b'I' }]))
                                    .await;
                            }
                            _ => {}
                        }
                    }
                });
            }
        });
        (addr, h)
    }

    let (s0_addr, h0) = spawn_driver_mock(k0, "s0").await;
    let (s1_addr, h1) = spawn_driver_mock(k1, "s1").await;
    let probe = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let proxy_port = probe.local_addr().unwrap().port();
    drop(probe);
    let mut cfg = ProxyConfig {
        listen_address: format!("127.0.0.1:{proxy_port}"),
        admin_address: "127.0.0.1:0".into(),
        tr_enabled: false,
        sharding: ShardingConfig {
            enabled: true,
            two_phase_commit: false,
            shards: vec![
                ShardGroupConfig {
                    id: "s0".into(),
                    primary: s0_addr.clone(),
                    slot_ranges: vec![(0, 8191)],
                    ..Default::default()
                },
                ShardGroupConfig {
                    id: "s1".into(),
                    primary: s1_addr.clone(),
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
    cfg.add_node(&s0_addr, "primary").unwrap();
    cfg.add_node(&s1_addr, "primary").unwrap();

    let server = Arc::new(ProxyServer::new(cfg).unwrap());
    let srv_bg = server.clone();
    let srv_task = tokio::spawn(async move { srv_bg.run().await });
    tokio::time::sleep(Duration::from_millis(80)).await;

    let mut sock = tokio::net::TcpStream::connect(format!("127.0.0.1:{proxy_port}"))
        .await
        .unwrap();
    let mut startup = Vec::new();
    startup.extend_from_slice(&196608u32.to_be_bytes());
    startup.extend_from_slice(b"user\0postgres\0database\0postgres\0\0");
    let mut pkt = ((startup.len() + 4) as u32).to_be_bytes().to_vec();
    pkt.extend_from_slice(&startup);
    sock.write_all(&pkt).await.unwrap();
    loop {
        let mut hdr = [0u8; 5];
        sock.read_exact(&mut hdr).await.unwrap();
        let len = u32::from_be_bytes(hdr[1..5].try_into().unwrap()) as usize;
        let mut body = vec![0u8; len - 4];
        if !body.is_empty() {
            sock.read_exact(&mut body).await.unwrap();
        }
        if hdr[0] == b'Z' {
            break;
        }
    }

    // 1. asyncpg-style parameterless split INSERT ... RETURNING with binary result format [1].
    let sql = format!("INSERT INTO items (id, amt) VALUES ({k0}, 1), ({k1}, 2) RETURNING id");
    let mut pbody = vec![0u8];
    pbody.extend_from_slice(sql.as_bytes());
    pbody.push(0);
    pbody.extend_from_slice(&0i16.to_be_bytes());
    let mut bbody = vec![0u8, 0u8];
    bbody.extend_from_slice(&0i16.to_be_bytes()); // 0 param formats
    bbody.extend_from_slice(&0i16.to_be_bytes()); // 0 params
    bbody.extend_from_slice(&1i16.to_be_bytes()); // 1 result format
    bbody.extend_from_slice(&1i16.to_be_bytes()); // binary!
    let mut wire = Vec::new();
    wire.extend_from_slice(&pg_frame(b'P', &pbody));
    wire.extend_from_slice(&pg_frame(b'B', &bbody));
    wire.extend_from_slice(&pg_frame(b'D', &[b'P', 0]));
    wire.extend_from_slice(&pg_frame(b'E', &[0, 0, 0, 0, 0]));
    wire.extend_from_slice(&pg_frame(b'S', &[]));
    sock.write_all(&wire).await.unwrap();

    let mut ids = Vec::new();
    let mut saw_binary_rd = false;
    loop {
        let mut hdr = [0u8; 5];
        sock.read_exact(&mut hdr).await.unwrap();
        let len = u32::from_be_bytes(hdr[1..5].try_into().unwrap()) as usize;
        let mut body = vec![0u8; len - 4];
        if !body.is_empty() {
            sock.read_exact(&mut body).await.unwrap();
        }
        match hdr[0] {
            b'T' => {
                let fmt = i16::from_be_bytes(body[body.len() - 2..].try_into().unwrap());
                assert_eq!(fmt, 1, "RowDescription must preserve binary format");
                saw_binary_rd = true;
            }
            b'D' => {
                let vlen = i32::from_be_bytes(body[2..6].try_into().unwrap());
                assert_eq!(vlen, 4, "binary int4 payload must be 4 bytes");
                ids.push(i32::from_be_bytes(body[6..10].try_into().unwrap()));
            }
            b'E' => panic!(
                "unexpected ErrorResponse: {:?}",
                String::from_utf8_lossy(&body)
            ),
            b'Z' => break,
            _ => {}
        }
    }
    ids.sort();
    let mut exp_ids = vec![k0, k1];
    exp_ids.sort();
    assert!(saw_binary_rd);
    assert_eq!(ids, exp_ids);

    // 2. pgjdbc-style extended batch: BEGIN + SET LOCAL helios.shard = 's0' -> SELECT -> ROLLBACK.
    let mut batch = Vec::new();
    for stmt in [
        b"BEGIN\0".as_slice(),
        b"SET LOCAL helios.shard = 's0'\0".as_slice(),
    ] {
        let mut pb = vec![0u8];
        pb.extend_from_slice(stmt);
        pb.extend_from_slice(&0i16.to_be_bytes());
        batch.extend_from_slice(&pg_frame(b'P', &pb));
        batch.extend_from_slice(&pg_frame(b'B', &[0, 0, 0, 0, 0, 0, 0, 0]));
        batch.extend_from_slice(&pg_frame(b'E', &[0, 0, 0, 0, 0]));
    }
    batch.extend_from_slice(&pg_frame(b'S', &[]));
    sock.write_all(&batch).await.unwrap();
    let mut tags = Vec::new();
    loop {
        let mut hdr = [0u8; 5];
        sock.read_exact(&mut hdr).await.unwrap();
        let len = u32::from_be_bytes(hdr[1..5].try_into().unwrap()) as usize;
        let mut body = vec![0u8; len - 4];
        if !body.is_empty() {
            sock.read_exact(&mut body).await.unwrap();
        }
        match hdr[0] {
            b'C' => tags.push(
                String::from_utf8_lossy(body.strip_suffix(&[0]).unwrap_or(&body)).into_owned(),
            ),
            b'E' => panic!(
                "unexpected ErrorResponse: {:?}",
                String::from_utf8_lossy(&body)
            ),
            b'Z' => {
                assert_eq!(body, b"T", "BEGIN + SET LOCAL must leave session in tx");
                break;
            }
            _ => {}
        }
    }
    assert_eq!(tags, vec!["BEGIN", "SET"]);

    // SELECT count(*) FROM items must hit ONLY s0 (returns "2", not "5"!).
    let q = b"SELECT count(*) FROM items\0";
    sock.write_all(&pg_frame(b'Q', q)).await.unwrap();
    let mut count_val = String::new();
    loop {
        let mut hdr = [0u8; 5];
        sock.read_exact(&mut hdr).await.unwrap();
        let len = u32::from_be_bytes(hdr[1..5].try_into().unwrap()) as usize;
        let mut body = vec![0u8; len - 4];
        if !body.is_empty() {
            sock.read_exact(&mut body).await.unwrap();
        }
        match hdr[0] {
            b'D' => {
                let vlen = i32::from_be_bytes(body[2..6].try_into().unwrap()) as usize;
                count_val = String::from_utf8_lossy(&body[6..6 + vlen]).into_owned();
            }
            b'E' => panic!(
                "unexpected ErrorResponse: {:?}",
                String::from_utf8_lossy(&body)
            ),
            b'Z' => break,
            _ => {}
        }
    }
    assert_eq!(count_val, "2");

    // ROLLBACK ends tx and clears SET LOCAL helios.shard override.
    sock.write_all(&pg_frame(b'Q', b"ROLLBACK\0"))
        .await
        .unwrap();
    loop {
        let mut hdr = [0u8; 5];
        sock.read_exact(&mut hdr).await.unwrap();
        let len = u32::from_be_bytes(hdr[1..5].try_into().unwrap()) as usize;
        let mut body = vec![0u8; len - 4];
        if !body.is_empty() {
            sock.read_exact(&mut body).await.unwrap();
        }
        if hdr[0] == b'Z' {
            assert_eq!(body, b"I");
            break;
        }
    }
    // After ROLLBACK, SELECT count(*) FROM items scatters again (2 + 3 = 5).
    sock.write_all(&pg_frame(b'Q', q)).await.unwrap();
    let mut after_count = String::new();
    loop {
        let mut hdr = [0u8; 5];
        sock.read_exact(&mut hdr).await.unwrap();
        let len = u32::from_be_bytes(hdr[1..5].try_into().unwrap()) as usize;
        let mut body = vec![0u8; len - 4];
        if !body.is_empty() {
            sock.read_exact(&mut body).await.unwrap();
        }
        match hdr[0] {
            b'D' => {
                let vlen = i32::from_be_bytes(body[2..6].try_into().unwrap()) as usize;
                after_count = String::from_utf8_lossy(&body[6..6 + vlen]).into_owned();
            }
            b'E' => panic!(
                "unexpected ErrorResponse: {:?}",
                String::from_utf8_lossy(&body)
            ),
            b'Z' => break,
            _ => {}
        }
    }
    assert_eq!(
        after_count, "5",
        "ROLLBACK must clear SET LOCAL helios.shard"
    );
    drop(sock);
    server.shutdown();
    tokio::time::timeout(Duration::from_secs(5), srv_task)
        .await
        .expect("server shutdown timeout")
        .unwrap()
        .unwrap();
    h0.abort();
    h1.abort();
}

/// Regression tests for real-driver binary `COPY` findings:
/// 1. Reference binary `COPY` (`asyncpg` style) already carries the `-1` EOF trailer; the proxy
///    must forward it verbatim without appending a second `\xff\xff` trailer (both autocommit and
///    inside an explicit transaction).
/// 2. Sharded binary `COPY` (`pgx/v5` style) ending cleanly at a tuple boundary without `\xff\xff`
///    must succeed and emit a valid header + tuple + single `\xff\xff` trailer per shard.
#[tokio::test]
async fn binary_copy_reference_no_dup_trailer_and_sharded_without_trailer() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    const SIG: &[u8] = b"PGCOPY\n\xff\r\n\0";

    fn slot_of(id: i64) -> u16 {
        heliosdb_proxy::sharding::hdb_slot_v1(&[heliosdb_proxy::sharding::KeyDatum::Int8(id)])
            .unwrap()
            .1
    }
    let k0 = (1i32..1000)
        .find(|&k| slot_of(i64::from(k)) <= 8191)
        .unwrap();
    let k1 = (1i32..1000)
        .find(|&k| slot_of(i64::from(k)) >= 8192)
        .unwrap();

    fn pg_frame(tag: u8, body: &[u8]) -> Vec<u8> {
        let mut out = Vec::with_capacity(5 + body.len());
        out.push(tag);
        out.extend_from_slice(&((body.len() + 4) as u32).to_be_bytes());
        out.extend_from_slice(body);
        out
    }

    fn validate_binary_copy(stream: &[u8]) -> Result<usize, &'static str> {
        if stream.len() < 19 || &stream[..11] != SIG {
            return Err("invalid binary COPY signature");
        }
        let ext = u32::from_be_bytes(stream[15..19].try_into().unwrap()) as usize;
        let mut pos = 19 + ext;
        let mut rows = 0usize;
        let mut saw_eof = false;
        while pos < stream.len() {
            if saw_eof {
                return Err("received copy data after EOF marker");
            }
            if pos + 2 > stream.len() {
                return Err("truncated tuple header");
            }
            let nf = i16::from_be_bytes([stream[pos], stream[pos + 1]]);
            pos += 2;
            if nf == -1 {
                saw_eof = true;
                continue;
            }
            for _ in 0..nf {
                let fl = i32::from_be_bytes(stream[pos..pos + 4].try_into().unwrap());
                pos += 4;
                if fl > 0 {
                    pos += fl as usize;
                }
            }
            rows += 1;
        }
        if !saw_eof {
            return Err("missing EOF trailer");
        }
        Ok(rows)
    }

    async fn spawn_copy_mock() -> (String, tokio::task::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let h = tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    break;
                };
                tokio::spawn(async move {
                    loop {
                        let mut lb = [0u8; 4];
                        if sock.read_exact(&mut lb).await.is_err() {
                            return;
                        }
                        let len = u32::from_be_bytes(lb) as usize;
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
                    let mut in_copy = false;
                    let mut copy_bytes: Vec<u8> = Vec::new();
                    loop {
                        let mut hdr = [0u8; 5];
                        if sock.read_exact(&mut hdr).await.is_err() {
                            break;
                        }
                        let mlen = u32::from_be_bytes(hdr[1..5].try_into().unwrap()) as usize;
                        let mut buf = vec![0u8; mlen.saturating_sub(4)];
                        if !buf.is_empty() && sock.read_exact(&mut buf).await.is_err() {
                            break;
                        }
                        match hdr[0] {
                            b'X' => break,
                            b'd' if in_copy => copy_bytes.extend_from_slice(&buf),
                            b'c' if in_copy => {
                                in_copy = false;
                                let resp = match validate_binary_copy(&copy_bytes) {
                                    Ok(n) => pg_frame(b'C', format!("COPY {n}\0").as_bytes()),
                                    Err(msg) => {
                                        let mut e = Vec::new();
                                        e.extend_from_slice(b"SERROR\0VERROR\0C22P04\0M");
                                        e.extend_from_slice(msg.as_bytes());
                                        e.extend_from_slice(b"\0\0");
                                        pg_frame(b'E', &e)
                                    }
                                };
                                copy_bytes.clear();
                                let mut out = resp;
                                out.extend_from_slice(&pg_frame(
                                    b'Z',
                                    &[if in_tx { b'T' } else { b'I' }],
                                ));
                                if sock.write_all(&out).await.is_err() {
                                    break;
                                }
                            }
                            b'f' if in_copy => {
                                in_copy = false;
                                copy_bytes.clear();
                                let mut out =
                                    pg_frame(b'E', b"SERROR\0VERROR\0C57014\0Maborted\0\0");
                                out.extend_from_slice(&pg_frame(
                                    b'Z',
                                    &[if in_tx { b'T' } else { b'I' }],
                                ));
                                let _ = sock.write_all(&out).await;
                            }
                            b'Q' => {
                                let sql =
                                    String::from_utf8_lossy(buf.strip_suffix(&[0]).unwrap_or(&buf))
                                        .trim()
                                        .to_ascii_uppercase();
                                if sql.starts_with("COPY ") {
                                    in_copy = true;
                                    copy_bytes.clear();
                                    let mut g = vec![1u8]; // binary copy format
                                    g.extend_from_slice(&1i16.to_be_bytes());
                                    g.extend_from_slice(&1i16.to_be_bytes());
                                    let _ = sock.write_all(&pg_frame(b'G', &g)).await;
                                    continue;
                                }
                                let tag = if sql.starts_with("BEGIN") {
                                    in_tx = true;
                                    "BEGIN\0"
                                } else if sql.starts_with("COMMIT") {
                                    in_tx = false;
                                    "COMMIT\0"
                                } else if sql.starts_with("ROLLBACK") {
                                    in_tx = false;
                                    "ROLLBACK\0"
                                } else if sql.starts_with("SET ") {
                                    "SET\0"
                                } else {
                                    "OK\0"
                                };
                                let mut out = pg_frame(b'C', tag.as_bytes());
                                out.extend_from_slice(&pg_frame(
                                    b'Z',
                                    &[if in_tx { b'T' } else { b'I' }],
                                ));
                                let _ = sock.write_all(&out).await;
                            }
                            _ => {}
                        }
                    }
                });
            }
        });
        (addr, h)
    }

    fn make_bin_stream(ids: &[i32], with_trailer: bool) -> Vec<u8> {
        let mut p = Vec::new();
        p.extend_from_slice(SIG);
        p.extend_from_slice(&0u32.to_be_bytes());
        p.extend_from_slice(&0u32.to_be_bytes());
        for id in ids {
            p.extend_from_slice(&1i16.to_be_bytes());
            p.extend_from_slice(&4i32.to_be_bytes());
            p.extend_from_slice(&id.to_be_bytes());
        }
        if with_trailer {
            p.extend_from_slice(&(-1i16).to_be_bytes());
        }
        p
    }

    async fn run_copy(sock: &mut tokio::net::TcpStream, sql: &str, payload: &[u8]) -> String {
        let mut q = sql.as_bytes().to_vec();
        q.push(0);
        sock.write_all(&pg_frame(b'Q', &q)).await.unwrap();
        let mut hdr = [0u8; 5];
        sock.read_exact(&mut hdr).await.unwrap();
        assert_eq!(hdr[0], b'G', "expected CopyInResponse");
        let glen = u32::from_be_bytes(hdr[1..5].try_into().unwrap()) as usize;
        let mut gbody = vec![0u8; glen - 4];
        sock.read_exact(&mut gbody).await.unwrap();
        sock.write_all(&pg_frame(b'd', payload)).await.unwrap();
        sock.write_all(&pg_frame(b'c', &[])).await.unwrap();
        let mut tag = String::new();
        loop {
            sock.read_exact(&mut hdr).await.unwrap();
            let len = u32::from_be_bytes(hdr[1..5].try_into().unwrap()) as usize;
            let mut body = vec![0u8; len - 4];
            if !body.is_empty() {
                sock.read_exact(&mut body).await.unwrap();
            }
            match hdr[0] {
                b'C' => {
                    tag = String::from_utf8_lossy(body.strip_suffix(&[0]).unwrap_or(&body))
                        .into_owned();
                }
                b'E' => panic!(
                    "unexpected ErrorResponse: {:?}",
                    String::from_utf8_lossy(&body)
                ),
                b'Z' => break,
                _ => {}
            }
        }
        tag
    }

    let (s0_addr, h0) = spawn_copy_mock().await;
    let (s1_addr, h1) = spawn_copy_mock().await;
    let probe = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let proxy_port = probe.local_addr().unwrap().port();
    drop(probe);
    let mut cfg = ProxyConfig {
        listen_address: format!("127.0.0.1:{proxy_port}"),
        admin_address: "127.0.0.1:0".into(),
        tr_enabled: false,
        sharding: ShardingConfig {
            enabled: true,
            two_phase_commit: false,
            shards: vec![
                ShardGroupConfig {
                    id: "s0".into(),
                    primary: s0_addr.clone(),
                    slot_ranges: vec![(0, 8191)],
                    ..Default::default()
                },
                ShardGroupConfig {
                    id: "s1".into(),
                    primary: s1_addr.clone(),
                    slot_ranges: vec![(8192, 16383)],
                    ..Default::default()
                },
            ],
            tables: vec![
                ShardedTableConfig {
                    name: "items".into(),
                    class: TableShardClass::Sharded,
                    key_columns: vec![ShardKeyColumn {
                        name: "id".into(),
                        family: KeyFamily::Integer,
                    }],
                    ..Default::default()
                },
                ShardedTableConfig {
                    name: "kinds".into(),
                    class: TableShardClass::Reference,
                    ..Default::default()
                },
            ],
            ..Default::default()
        },
        ..Default::default()
    };
    cfg.add_node(&s0_addr, "primary").unwrap();
    cfg.add_node(&s1_addr, "primary").unwrap();

    let server = Arc::new(ProxyServer::new(cfg).unwrap());
    let srv_bg = server.clone();
    let srv_task = tokio::spawn(async move { srv_bg.run().await });
    tokio::time::sleep(Duration::from_millis(80)).await;

    let mut sock = tokio::net::TcpStream::connect(format!("127.0.0.1:{proxy_port}"))
        .await
        .unwrap();
    let mut startup = Vec::new();
    startup.extend_from_slice(&196608u32.to_be_bytes());
    startup.extend_from_slice(b"user\0postgres\0database\0postgres\0\0");
    let mut pkt = ((startup.len() + 4) as u32).to_be_bytes().to_vec();
    pkt.extend_from_slice(&startup);
    sock.write_all(&pkt).await.unwrap();
    loop {
        let mut hdr = [0u8; 5];
        sock.read_exact(&mut hdr).await.unwrap();
        let len = u32::from_be_bytes(hdr[1..5].try_into().unwrap()) as usize;
        let mut body = vec![0u8; len - 4];
        if !body.is_empty() {
            sock.read_exact(&mut body).await.unwrap();
        }
        if hdr[0] == b'Z' {
            break;
        }
    }

    // 1. Autocommit sharded binary COPY without `-1` trailer (`pgx/v5` style).
    let sharded_tag = run_copy(
        &mut sock,
        "COPY items (id) FROM STDIN WITH (FORMAT binary)",
        &make_bin_stream(&[k0, k1], false),
    )
    .await;
    assert_eq!(sharded_tag, "COPY 2");

    // 2. Autocommit reference binary COPY WITH `-1` trailer (`asyncpg` style).
    let ref_auto_tag = run_copy(
        &mut sock,
        "COPY kinds (id) FROM STDIN WITH (FORMAT binary)",
        &make_bin_stream(&[2], true),
    )
    .await;
    assert_eq!(ref_auto_tag, "COPY 1");

    // 3. Explicit-tx reference binary COPY WITH `-1` trailer (covers InTx path too).
    sock.write_all(&pg_frame(b'Q', b"BEGIN\0")).await.unwrap();
    loop {
        let mut hdr = [0u8; 5];
        sock.read_exact(&mut hdr).await.unwrap();
        let len = u32::from_be_bytes(hdr[1..5].try_into().unwrap()) as usize;
        let mut body = vec![0u8; len - 4];
        if !body.is_empty() {
            sock.read_exact(&mut body).await.unwrap();
        }
        if hdr[0] == b'Z' {
            break;
        }
    }
    let ref_tx_tag = run_copy(
        &mut sock,
        "COPY kinds (id) FROM STDIN WITH (FORMAT binary)",
        &make_bin_stream(&[3], true),
    )
    .await;
    assert_eq!(ref_tx_tag, "COPY 1");
    sock.write_all(&pg_frame(b'Q', b"ROLLBACK\0"))
        .await
        .unwrap();
    loop {
        let mut hdr = [0u8; 5];
        sock.read_exact(&mut hdr).await.unwrap();
        let len = u32::from_be_bytes(hdr[1..5].try_into().unwrap()) as usize;
        let mut body = vec![0u8; len - 4];
        if !body.is_empty() {
            sock.read_exact(&mut body).await.unwrap();
        }
        if hdr[0] == b'Z' {
            break;
        }
    }

    drop(sock);
    server.shutdown();
    tokio::time::timeout(Duration::from_secs(5), srv_task)
        .await
        .expect("server shutdown timeout")
        .unwrap()
        .unwrap();
    h0.abort();
    h1.abort();
}
