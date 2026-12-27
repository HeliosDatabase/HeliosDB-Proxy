//! Integration tests for Row 28: HMAC-SHA256 authenticated, replay-protected
//! cache invalidation stream replacing the legacy unauthenticated TCP peer mesh.
//!
//! Proves:
//! 1. 10,000 random write/read pairs across 2 proxy `QueryCache` instances over
//!    real TCP loopback yield **0 stale rows** while actively serving cache hits
//!    on untouched tables.
//! 2. Unauthenticated connections, raw legacy mesh frames, wrong-secret HMACs,
//!    1-bit tampered payloads, stale/future timestamps, duplicate nonces, and
//!    stale sequence replays are all rejected fail-closed.
//! 3. Reconnecting peers catch up missed invalidations in order when inside
//!    the bounded history buffer, or trigger a full cache generation bump when
//!    history rolled past them, the sender restarted (new epoch), or a sequence
//!    gap occurred — yielding 0 stale rows on reconnect.

#![forbid(unsafe_code)]
#![cfg(all(feature = "query-cache", feature = "distribcache"))]

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use heliosdb_proxy::cache::{CacheConfig, CacheContext, CacheLookup, QueryCache};
use heliosdb_proxy::distribcache::{
    FrameKind, FramePayload, InvalidationStream, InvalidationStreamConfig, SignedFrame,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

struct SplitMix64(u64);

impl SplitMix64 {
    fn new(seed: u64) -> Self {
        Self(seed)
    }

    fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    fn gen_range(&mut self, upper: usize) -> usize {
        (self.next_u64() as usize) % upper
    }
}

fn cache_cfg_for_peer(
    node_id: &str,
    secret: Option<&str>,
    peers: Vec<SocketAddr>,
    history_len: usize,
) -> CacheConfig {
    let mut cfg = CacheConfig {
        enabled: true,
        peer_mesh_enabled: true,
        peer_mesh_peers: peers.into_iter().map(|a| a.to_string()).collect(),
        invalidation_stream_secret: secret.map(ToOwned::to_owned),
        invalidation_stream_node_id: Some(node_id.to_string()),
        invalidation_stream_history_len: history_len,
        invalidation_stream_max_skew_secs: 60,
        invalidation_stream_ack_timeout: Duration::from_secs(5),
        ..Default::default()
    };
    cfg.l1.enabled = true;
    cfg.l2.enabled = true;
    cfg
}

fn unix_now_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

/// Row 28 verification gate: 10,000 random write and read pairs over two
/// proxy cache instances connected via the authenticated invalidation stream
/// produce **0 stale rows** while serving real cache hits.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ten_thousand_random_write_read_pairs_zero_stale_rows() {
    let secret = "row28-integration-hmac-secret-v1";
    let listener_a = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr_a = listener_a.local_addr().unwrap();
    let listener_b = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr_b = listener_b.local_addr().unwrap();

    let cache_a = Arc::new(QueryCache::new(cache_cfg_for_peer(
        "proxy-a",
        Some(secret),
        vec![addr_b],
        16_384,
    )));
    let cache_b = Arc::new(QueryCache::new(cache_cfg_for_peer(
        "proxy-b",
        Some(secret),
        vec![addr_a],
        16_384,
    )));

    let srv_a = tokio::spawn(Arc::clone(cache_a.peer_mesh().unwrap()).serve_on(listener_a));
    let srv_b = tokio::spawn(Arc::clone(cache_b.peer_mesh().unwrap()).serve_on(listener_b));

    let ctx_a = CacheContext {
        connection_id: Some(101),
        ..Default::default()
    };
    let ctx_b = CacheContext {
        connection_id: Some(202),
        ..Default::default()
    };

    const NUM_TABLES: usize = 16;
    const ROWS_PER_TABLE: usize = 2;
    let tables: Vec<String> = (0..NUM_TABLES).map(|i| format!("items_{i}")).collect();
    let mut truth: HashMap<(usize, usize), u64> = HashMap::new();
    for t in 0..NUM_TABLES {
        for r in 0..ROWS_PER_TABLE {
            truth.insert((t, r), 0);
        }
    }

    // Warm both caches so both start with populated entries across all tables.
    for table in &tables {
        for r in 0..ROWS_PER_TABLE {
            let sql = format!("SELECT val FROM {} WHERE id = {}", table, r);
            let payload = Bytes::from(0u64.to_be_bytes().to_vec());
            cache_a
                .put(&sql, &ctx_a, payload.clone(), 1, Duration::from_secs(300))
                .await;
            cache_b
                .put(&sql, &ctx_b, payload, 1, Duration::from_secs(300))
                .await;
        }
    }

    let mut rng = SplitMix64::new(0x524f_5732_385f_3130);
    let mut stale_rows: u64 = 0;
    let mut cache_hits: u64 = 0;
    let mut cache_misses: u64 = 0;

    for step in 1..=10_000u64 {
        let write_on_a = rng.gen_range(2) == 0;
        let (writer, reader, reader_ctx) = if write_on_a {
            (&cache_a, &cache_b, &ctx_b)
        } else {
            (&cache_b, &cache_a, &ctx_a)
        };

        // 0.2% of writes simulate unknown-scope DDL (`invalidate_all`),
        // 10% update two tables together, rest update a single table/row.
        let op_kind = rng.gen_range(500);
        let written_table = rng.gen_range(NUM_TABLES);
        let written_row = rng.gen_range(ROWS_PER_TABLE);

        if op_kind == 0 {
            // DDL / unknown-scope mutation bumps every row's truth version.
            for v in truth.values_mut() {
                *v = step;
            }
            let report = writer.invalidate_all_and_sync().await;
            assert!(
                report.is_complete(),
                "step {step}: invalidate_all delivery failed: {report:?}"
            );
        } else if op_kind <= 50 {
            let second_table = (written_table + 1) % NUM_TABLES;
            *truth.get_mut(&(written_table, written_row)).unwrap() = step;
            *truth.get_mut(&(second_table, written_row)).unwrap() = step;
            let report = writer
                .mark_written_and_sync(&[
                    tables[written_table].clone(),
                    tables[second_table].clone(),
                ])
                .await;
            assert!(
                report.is_complete(),
                "step {step}: multi-table invalidation delivery failed: {report:?}"
            );
        } else {
            *truth.get_mut(&(written_table, written_row)).unwrap() = step;
            let report = writer
                .mark_written_and_sync(&[tables[written_table].clone()])
                .await;
            assert!(
                report.is_complete(),
                "step {step}: table invalidation delivery failed: {report:?}"
            );
        }

        // Read pair: 70% read the just-written row on the OTHER proxy (proving
        // invalidation freshness), 30% read a random table/row on the OTHER
        // proxy (proving untouched tables still hit the cache without stale data).
        let (read_t, read_r) = if rng.gen_range(10) < 7 {
            (written_table, written_row)
        } else {
            (rng.gen_range(NUM_TABLES), rng.gen_range(ROWS_PER_TABLE))
        };
        let expected_ver = truth[&(read_t, read_r)];
        let read_sql = format!("SELECT val FROM {} WHERE id = {}", tables[read_t], read_r);

        match reader.get(&read_sql, reader_ctx).await {
            CacheLookup::Hit { result, .. } => {
                cache_hits += 1;
                let got_ver = u64::from_be_bytes(result.data[..8].try_into().unwrap());
                if got_ver != expected_ver {
                    stale_rows += 1;
                }
            }
            CacheLookup::Miss => {
                cache_misses += 1;
                let fresh = Bytes::from(expected_ver.to_be_bytes().to_vec());
                reader
                    .put(&read_sql, reader_ctx, fresh, 1, Duration::from_secs(300))
                    .await;
            }
        }
    }

    assert_eq!(
        stale_rows, 0,
        "must observe 0 stale rows across 10,000 pairs"
    );
    assert!(
        cache_hits > 500,
        "expected active cache hits on untouched tables, got {cache_hits}"
    );
    assert!(
        cache_misses > 5_000,
        "expected invalidation-induced misses on written rows, got {cache_misses}"
    );

    let stats_a = cache_a.invalidation_stream().unwrap().stats();
    let stats_b = cache_b.invalidation_stream().unwrap().stats();
    assert_eq!(stats_a.events_published + stats_b.events_published, 10_000);
    assert_eq!(stats_a.events_applied + stats_b.events_applied, 10_000);
    assert_eq!(stats_a.rejected_auth + stats_b.rejected_auth, 0);
    assert_eq!(stats_a.rejected_replay + stats_b.rejected_replay, 0);
    assert_eq!(stats_a.delivery_failures + stats_b.delivery_failures, 0);

    srv_a.abort();
    srv_b.abort();
}

/// Fail-closed security verification: unauthenticated listeners, raw legacy TCP
/// mesh payloads, wrong secrets, tampered bytes, stale timestamps, duplicate
/// nonces, and stale sequence numbers are all rejected without touching cache
/// generations.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rejects_unauthenticated_tampered_stale_and_replayed_frames() {
    // 1. Listener without a secret refuses inbound connections fail-closed.
    let unauth_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let unauth_addr = unauth_listener.local_addr().unwrap();
    let unauth_cache = Arc::new(QueryCache::new(cache_cfg_for_peer(
        "unauth-node",
        None,
        Vec::new(),
        128,
    )));
    let unauth_srv =
        tokio::spawn(Arc::clone(unauth_cache.peer_mesh().unwrap()).serve_on(unauth_listener));
    let ctx = CacheContext::default();
    let sql = "SELECT v FROM accounts WHERE id = 1";
    unauth_cache
        .put(
            sql,
            &ctx,
            Bytes::from_static(b"v1"),
            1,
            Duration::from_secs(60),
        )
        .await;
    {
        let mut s = TcpStream::connect(unauth_addr).await.unwrap();
        // Send legacy unauthenticated InvalidateTable frame: [9][len][table]
        let mut legacy = vec![9u8];
        legacy.extend_from_slice(&(8u32).to_le_bytes());
        legacy.extend_from_slice(b"accounts");
        let _ = s.write_all(&legacy).await;
        let mut resp = [0u8; 8];
        let n = s.read(&mut resp).await.unwrap_or(0);
        assert_eq!(n, 0, "unauthenticated listener must close without ack");
    }
    tokio::time::sleep(Duration::from_millis(30)).await;
    assert!(matches!(
        unauth_cache.get(sql, &ctx).await,
        CacheLookup::Hit { .. }
    ));
    assert!(
        unauth_cache
            .invalidation_stream()
            .unwrap()
            .stats()
            .rejected_unauthenticated
            >= 1
    );
    unauth_srv.abort();

    // 2. Authenticated listener rejects raw/wrong-secret/tampered/expired/replayed frames.
    let secret = "row28-security-secret";
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let cache = Arc::new(QueryCache::new(cache_cfg_for_peer(
        "victim-node",
        Some(secret),
        Vec::new(),
        128,
    )));
    let srv = tokio::spawn(Arc::clone(cache.peer_mesh().unwrap()).serve_on(listener));
    let stream_ref = cache.invalidation_stream().unwrap();

    cache
        .put(
            sql,
            &ctx,
            Bytes::from_static(b"fresh"),
            1,
            Duration::from_secs(60),
        )
        .await;

    // 2a. Raw legacy mesh frame -> rejected_malformed
    {
        let mut s = TcpStream::connect(addr).await.unwrap();
        let mut legacy = vec![9u8];
        legacy.extend_from_slice(&(8u32).to_le_bytes());
        legacy.extend_from_slice(b"accounts");
        s.write_all(&legacy).await.unwrap();
        let mut buf = [0u8; 8];
        assert_eq!(s.read(&mut buf).await.unwrap_or(0), 0);
    }

    // 2b. Wrong HMAC secret -> rejected_auth
    {
        let frame = SignedFrame::new(
            FrameKind::InvalidateTables,
            1,
            99,
            "attacker",
            &FramePayload::Tables(vec!["accounts".into()]),
        )
        .unwrap();
        let raw = frame.encode_signed(b"wrong-secret").unwrap();
        let mut s = TcpStream::connect(addr).await.unwrap();
        s.write_all(&raw).await.unwrap();
        let mut buf = [0u8; 8];
        assert_eq!(s.read(&mut buf).await.unwrap_or(0), 0);
    }

    // 2c. 1-bit tampered payload -> rejected_auth
    {
        let frame = SignedFrame::new(
            FrameKind::InvalidateTables,
            1,
            99,
            "attacker",
            &FramePayload::Tables(vec!["accounts".into()]),
        )
        .unwrap();
        let mut raw = frame.encode_signed(secret.as_bytes()).unwrap();
        let idx = raw.len() - 40;
        raw[idx] ^= 0x80;
        let mut s = TcpStream::connect(addr).await.unwrap();
        s.write_all(&raw).await.unwrap();
        let mut buf = [0u8; 8];
        assert_eq!(s.read(&mut buf).await.unwrap_or(0), 0);
    }

    // 2d. Stale timestamp (>60s old) signed with valid secret -> rejected_stale_timestamp
    {
        let mut frame = SignedFrame::new(
            FrameKind::InvalidateTables,
            1,
            99,
            "peer-x",
            &FramePayload::Tables(vec!["accounts".into()]),
        )
        .unwrap();
        frame.timestamp_secs = unix_now_secs().saturating_sub(300);
        let raw = frame.encode_signed(secret.as_bytes()).unwrap();
        let mut s = TcpStream::connect(addr).await.unwrap();
        s.write_all(&raw).await.unwrap();
        let mut buf = [0u8; 8];
        assert_eq!(s.read(&mut buf).await.unwrap_or(0), 0);
    }

    // 2e. Future timestamp (>60s ahead) signed with valid secret -> rejected_stale_timestamp
    {
        let mut frame = SignedFrame::new(
            FrameKind::InvalidateTables,
            1,
            99,
            "peer-x",
            &FramePayload::Tables(vec!["accounts".into()]),
        )
        .unwrap();
        frame.timestamp_secs = unix_now_secs() + 300;
        let raw = frame.encode_signed(secret.as_bytes()).unwrap();
        let mut s = TcpStream::connect(addr).await.unwrap();
        s.write_all(&raw).await.unwrap();
        let mut buf = [0u8; 8];
        assert_eq!(s.read(&mut buf).await.unwrap_or(0), 0);
    }

    tokio::time::sleep(Duration::from_millis(40)).await;
    assert!(
        matches!(cache.get(sql, &ctx).await, CacheLookup::Hit { .. }),
        "none of the rejected frames may invalidate cached entries"
    );

    // 2f. Send one legitimate signed frame (seq=1, epoch=777), capture bytes,
    // verify it DOES invalidate, re-populate cache, then replay exact bytes AND
    // replay with a fresh nonce at stale seq=1 -> both must be rejected_replay!
    let legit = SignedFrame::new(
        FrameKind::InvalidateTables,
        1,
        777,
        "peer-legit",
        &FramePayload::Tables(vec!["accounts".into()]),
    )
    .unwrap();
    let legit_wire = legit.encode_signed(secret.as_bytes()).unwrap();
    {
        let mut s = TcpStream::connect(addr).await.unwrap();
        s.write_all(&legit_wire).await.unwrap();
        let ack = SignedFrame::read_and_verify(&mut s, secret.as_bytes(), unix_now_secs(), 60)
            .await
            .unwrap();
        assert_eq!(ack.kind, FrameKind::Ack);
    }
    assert!(matches!(cache.get(sql, &ctx).await, CacheLookup::Miss));

    // Re-populate cache after legitimate invalidation.
    cache
        .put(
            sql,
            &ctx,
            Bytes::from_static(b"fresh-2"),
            1,
            Duration::from_secs(60),
        )
        .await;

    // Replay exact captured bytes (duplicate nonce + stale seq) -> rejected!
    {
        let mut s = TcpStream::connect(addr).await.unwrap();
        s.write_all(&legit_wire).await.unwrap();
        let mut buf = [0u8; 8];
        assert_eq!(s.read(&mut buf).await.unwrap_or(0), 0);
    }

    // Re-signed with fresh nonce but stale seq=1 on same (sender, epoch) -> rejected!
    {
        let stale_seq = SignedFrame::new(
            FrameKind::InvalidateTables,
            1,
            777,
            "peer-legit",
            &FramePayload::Tables(vec!["accounts".into()]),
        )
        .unwrap();
        let wire = stale_seq.encode_signed(secret.as_bytes()).unwrap();
        let mut s = TcpStream::connect(addr).await.unwrap();
        s.write_all(&wire).await.unwrap();
        let mut buf = [0u8; 8];
        assert_eq!(s.read(&mut buf).await.unwrap_or(0), 0);
    }

    tokio::time::sleep(Duration::from_millis(40)).await;
    assert!(
        matches!(cache.get(sql, &ctx).await, CacheLookup::Hit { .. }),
        "replayed frames must not invalidate freshly cached entries"
    );

    let st = stream_ref.stats();
    assert_eq!(st.events_applied, 1);
    assert_eq!(st.rejected_malformed, 1);
    assert_eq!(st.rejected_auth, 2);
    assert_eq!(st.rejected_stale_timestamp, 2);
    assert_eq!(st.rejected_replay, 2);

    srv.abort();
}

/// Reconnecting peer catches up missed invalidations within history buffer
/// without flushing untouched tables, and triggers a full cache generation bump
/// when history rolled past it or sender epoch changed -> 0 stale rows.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn reconnect_catchup_and_full_generation_bump_zero_stale_rows() {
    let secret = "row28-reconnect-secret";
    let ctx = CacheContext::default();

    // Case A: Catch-up within history window.
    let listener_a = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr_a = listener_a.local_addr().unwrap();
    let cache_a = Arc::new(QueryCache::new(cache_cfg_for_peer(
        "sender-a",
        Some(secret),
        Vec::new(),
        64,
    )));
    let srv_a = tokio::spawn(Arc::clone(cache_a.peer_mesh().unwrap()).serve_on(listener_a));

    let cache_b = Arc::new(QueryCache::new(cache_cfg_for_peer(
        "receiver-b",
        Some(secret),
        vec![addr_a],
        64,
    )));
    let stream_b = cache_b.invalidation_stream().unwrap();

    // Populate cache_b with `dirty_0..10` and `untouched`.
    for i in 0..10 {
        let sql = format!("SELECT v FROM dirty_{i} WHERE id = 1");
        cache_b
            .put(
                &sql,
                &ctx,
                Bytes::from_static(b"old"),
                1,
                Duration::from_secs(300),
            )
            .await;
    }
    let untouched_sql = "SELECT v FROM untouched WHERE id = 1";
    cache_b
        .put(
            untouched_sql,
            &ctx,
            Bytes::from_static(b"keep"),
            1,
            Duration::from_secs(300),
        )
        .await;

    // Sender A publishes 10 writes while Receiver B was disconnected.
    for i in 0..10 {
        cache_a.mark_written(&[format!("dirty_{i}")]);
    }
    let outcome = stream_b
        .catch_up_from(addr_a, Some("sender-a"))
        .await
        .unwrap();
    assert!(!outcome.full_reset);
    assert_eq!(outcome.events_replayed, 10);
    assert_eq!(outcome.synced_seq, 10);

    // Every written table is invalidated; untouched table stays hot.
    for i in 0..10 {
        let sql = format!("SELECT v FROM dirty_{i} WHERE id = 1");
        assert!(
            matches!(cache_b.get(&sql, &ctx).await, CacheLookup::Miss),
            "dirty_{i} must be invalidated after catch-up"
        );
    }
    assert!(
        matches!(
            cache_b.get(untouched_sql, &ctx).await,
            CacheLookup::Hit { .. }
        ),
        "untouched table should remain cached during clean history catch-up"
    );

    // Case B: History buffer overflow forces FullReset (global generation bump).
    for i in 0..80 {
        cache_a.mark_written(&[format!("overflow_{i}")]);
    }
    let overflow_outcome = stream_b
        .catch_up_from(addr_a, Some("sender-a"))
        .await
        .unwrap();
    assert!(
        overflow_outcome.full_reset,
        "falling behind bounded history must trigger FullReset"
    );
    assert_eq!(overflow_outcome.synced_seq, 90);
    assert!(
        matches!(cache_b.get(untouched_sql, &ctx).await, CacheLookup::Miss),
        "FullReset must bump global cache generation so 0 stale rows survive"
    );
    srv_a.abort();

    // Case C: Sender restarts (new epoch) -> receiver detects epoch change and
    // triggers full generation bump on reconnect.
    let listener_a2 = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr_a2 = listener_a2.local_addr().unwrap();
    let restarted_a = Arc::new(InvalidationStream::new(InvalidationStreamConfig {
        node_id: "sender-a".to_string(),
        secret: Some(secret.to_string()),
        history_len: 64,
        ..Default::default()
    }));
    let srv_a2 = tokio::spawn(Arc::clone(&restarted_a).serve_on(listener_a2));

    cache_b
        .put(
            untouched_sql,
            &ctx,
            Bytes::from_static(b"before-restart"),
            1,
            Duration::from_secs(300),
        )
        .await;
    restarted_a.record_event(heliosdb_proxy::distribcache::InvalidationScope::Tables(
        vec!["other_table".into()],
    ));
    let restart_outcome = stream_b
        .catch_up_from(addr_a2, Some("sender-a"))
        .await
        .unwrap();
    assert!(
        restart_outcome.full_reset,
        "sender restart (new epoch) must trigger FullReset on receiver"
    );
    assert!(
        matches!(cache_b.get(untouched_sql, &ctx).await, CacheLookup::Miss),
        "epoch change must bump global generation"
    );
    srv_a2.abort();
}
