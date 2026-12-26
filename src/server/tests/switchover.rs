//! Switchover hold gate tests (`PX-W05` Part A): PG-wire fast path, complete
//! write classification (CTEs, `MERGE`, `CALL`, `DO`, `LOCK TABLE`, `FOR UPDATE`,
//! multi-statement), `HoldScope` S4 shard-range support, Gateway Parity,
//! routing-view wake-ups, reason hierarchy, and admin endpoints.
use super::scripted_pg::*;
use super::*;
use crate::switchover_buffer::{BufferState, HoldReason, HoldScope, ReleaseCause};

fn two_primaries(
    a: SocketAddr,
    b: SocketAddr,
    tweak: impl FnOnce(&mut ProxyConfig),
) -> ProxyConfig {
    let mut config = single_node_config(a);
    config.add_node(&b.to_string(), "primary").unwrap();
    tweak(&mut config);
    config
}

fn set_health(state: &Arc<ServerState>, addr: SocketAddr, healthy: bool) {
    let mut map = (*state.health.load_full()).clone();
    map.get_mut(&addr.to_string())
        .expect("a configured node")
        .healthy = healthy;
    state.health.store(Arc::new(map));
    ProxyServer::publish_routing(state);
}

fn gate(server: &ProxyServer) -> &crate::switchover_buffer::SwitchoverBuffer {
    &server.state.switchover.gate
}

async fn held_requests(server: &ProxyServer, n: usize) {
    let gate = server.state.switchover.gate.clone();
    until("requests to be held", move || {
        gate.stats().held_requests == n
    })
    .await;
}

#[tokio::test]
async fn a_held_write_never_reaches_the_old_primary() {
    let old = ScriptedPg::start().await;
    let new = ScriptedPg::start().await;
    let config = two_primaries(old.addr, new.addr, |c| c.switchover.release_jitter_ms = 0);
    let server = ProxyServer::new(config.clone()).unwrap();
    let mut c = PgClient::connect(&server, &config).await;
    assert!(gate(&server).begin_hold(HoldReason::Manual).is_some());
    c.send("INSERT INTO public.events (id) VALUES (1)").await;
    held_requests(&server, 1).await;
    c.quiet(Duration::from_millis(100)).await;
    set_health(&server.state, old.addr, false);
    let reply = c.reply().await;
    assert_eq!(tag_of(&reply).as_deref(), Some("INSERT 0 1"), "{reply:?}");
    assert_eq!(old.count("INSERT"), 0, "{:?}", old.queries());
    assert_eq!(new.count("INSERT INTO public.events (id) VALUES (1)"), 1);
    assert_eq!(gate(&server).state(), BufferState::Passthrough);
    let stats = gate(&server).stats();
    assert_eq!(stats.held_total, 1);
    assert_eq!(stats.held_requests, 0);
    assert_eq!(gate(&server).hold_histogram().count(), 1);
}

/// Complete write classification defect fix: CTE writes, `MERGE`, `CALL`, `DO`,
/// `LOCK TABLE`, `SELECT ... FOR UPDATE`, and multi-statement `SELECT 1; INSERT ...`
/// are ALL held during a switchover hold, while pure single-statement reads pass!
#[tokio::test]
async fn cte_merge_call_lock_and_multistatement_writes_are_held_while_pure_reads_pass() {
    let backend = ScriptedPg::start().await;
    let mut config = single_node_config(backend.addr);
    config.switchover.release_jitter_ms = 0;
    let server = ProxyServer::new(config.clone()).unwrap();

    for sql in [
        "WITH d AS (DELETE FROM items WHERE id = 1 RETURNING id) SELECT * FROM d",
        "MERGE INTO items t USING src s ON t.id = s.id WHEN MATCHED THEN DELETE",
        "CALL process_daily_batch()",
        "DO $$ BEGIN PERFORM 1; END $$",
        "LOCK TABLE items IN EXCLUSIVE MODE",
        "SELECT * FROM items WHERE id = 1 FOR UPDATE",
        "SELECT 1; INSERT INTO items VALUES (2)",
    ] {
        let mut writer = PgClient::connect(&server, &config).await;
        let mut reader = PgClient::connect(&server, &config).await;
        gate(&server).begin_hold(HoldReason::Manual);

        // Pure single-statement SELECT and pure read CTE pass immediately!
        assert_eq!(
            tag_of(&reader.query("SELECT 1").await).as_deref(),
            Some("SELECT 1"),
            "pure SELECT must not wait during hold"
        );
        assert_eq!(
            tag_of(
                &reader
                    .query("WITH r AS (SELECT 1 AS x) SELECT x FROM r")
                    .await
            )
            .as_deref(),
            Some("SELECT 1"),
            "pure read CTE must not wait during hold"
        );

        writer.send(sql).await;
        held_requests(&server, 1).await;
        writer.quiet(Duration::from_millis(40)).await;
        gate(&server).release();
        let reply = writer.reply().await;
        assert_eq!(ready_status(&reply), b'I', "failed for {sql}");
    }
}

/// Gateway Parity defect fix: `GatewayPolicy::await_switchover` pauses write
/// queries across HTTP `/sql`, GraphQL mutations, and MCP writes while letting
/// pure reads pass (unless `hold_reads = true`).
#[tokio::test]
async fn gateway_policy_holds_writes_and_passes_pure_reads() {
    let mut config = test_config();
    config.switchover.release_jitter_ms = 0;
    let server = ProxyServer::new(config).unwrap();
    let policy = server.gateway_policy();

    gate(&server).begin_hold(HoldReason::Manual);

    // Pure read passes immediately without incrementing held_total.
    assert!(policy
        .await_switchover(
            "SELECT id FROM items WHERE id = 1",
            false,
            Duration::from_secs(5)
        )
        .await
        .is_ok());
    assert_eq!(gate(&server).stats().held_total, 0);

    // CTE write pauses until released!
    let p2 = policy.clone();
    let handle = tokio::spawn(async move {
        p2.await_switchover(
            "WITH u AS (UPDATE items SET v = 2) SELECT 1",
            false,
            Duration::from_secs(5),
        )
        .await
    });
    held_requests(&server, 1).await;
    assert!(!handle.is_finished());
    gate(&server).release();
    assert!(handle.await.unwrap().is_ok());
    assert_eq!(gate(&server).stats().held_total, 1);
}

#[tokio::test]
async fn transactions_and_reads_are_not_held() {
    let backend = ScriptedPg::start().await;
    let config = single_node_config(backend.addr);
    let server = ProxyServer::new(config.clone()).unwrap();
    let mut c = PgClient::connect(&server, &config).await;
    assert_eq!(ready_status(&c.query("BEGIN").await), b'T');
    gate(&server).begin_hold(HoldReason::Manual);
    let started = std::time::Instant::now();
    let reply = c.query("INSERT INTO public.events (id) VALUES (1)").await;
    assert_eq!(tag_of(&reply).as_deref(), Some("INSERT 0 1"));
    assert_eq!(ready_status(&reply), b'T');
    assert_eq!(ready_status(&c.query("COMMIT").await), b'I');
    assert_eq!(
        tag_of(&c.query("SELECT 1").await).as_deref(),
        Some("SELECT 1")
    );
    assert!(started.elapsed() < Duration::from_secs(2), "nothing waited");
    assert_eq!(gate(&server).stats().held_total, 0);
    gate(&server).release();

    let config = single_node_config(backend.addr);
    let mut held_reads = config.clone();
    held_reads.switchover.hold_reads = true;
    let server = ProxyServer::new(held_reads.clone()).unwrap();
    let mut c = PgClient::connect(&server, &held_reads).await;
    gate(&server).begin_hold(HoldReason::Manual);
    c.send("SELECT 1").await;
    held_requests(&server, 1).await;
    gate(&server).release();
    assert_eq!(tag_of(&c.reply().await).as_deref(), Some("SELECT 1"));
}

#[tokio::test]
async fn a_hold_that_outlasts_the_write_timeout_answers_an_error() {
    let backend = ScriptedPg::start().await;
    let config = {
        let mut c = single_node_config(backend.addr);
        c.write_timeout_secs = 1;
        c.switchover.max_hold_ms = 60_000;
        c
    };
    let server = ProxyServer::new(config.clone()).unwrap();
    let mut c = PgClient::connect(&server, &config).await;
    gate(&server).begin_hold(HoldReason::Manual);
    let started = std::time::Instant::now();
    let reply = c.query("INSERT INTO public.events (id) VALUES (1)").await;
    assert!(started.elapsed() >= Duration::from_secs(1));
    assert_eq!(sqlstate_of(&reply).as_deref(), Some("57P03"), "{reply:?}");
    assert_eq!(ready_status(&reply), b'I');
    assert_eq!(backend.count("INSERT"), 0);
    assert_eq!(gate(&server).stats().hold_timeouts, 1);
    gate(&server).release();
    let reply = c.query("INSERT INTO public.events (id) VALUES (2)").await;
    assert_eq!(tag_of(&reply).as_deref(), Some("INSERT 0 1"));
}

#[tokio::test]
async fn a_full_hold_refuses_the_next_request() {
    let backend = ScriptedPg::start().await;
    let config = {
        let mut c = single_node_config(backend.addr);
        c.switchover.max_held_requests = 1;
        c
    };
    let server = ProxyServer::new(config.clone()).unwrap();
    let mut first = PgClient::connect(&server, &config).await;
    let mut second = PgClient::connect(&server, &config).await;
    gate(&server).begin_hold(HoldReason::Manual);
    first
        .send("INSERT INTO public.events (id) VALUES (1)")
        .await;
    held_requests(&server, 1).await;
    let reply = second
        .query("INSERT INTO public.events (id) VALUES (2)")
        .await;
    assert_eq!(sqlstate_of(&reply).as_deref(), Some("53400"), "{reply:?}");
    assert_eq!(ready_status(&reply), b'I');
    assert_eq!(gate(&server).stats().hold_refused, 1);
    gate(&server).release();
    assert_eq!(tag_of(&first.reply().await).as_deref(), Some("INSERT 0 1"));
    assert_eq!(backend.count("VALUES (2)"), 0);
}

#[tokio::test]
async fn a_forgotten_hold_ends_at_max_hold() {
    let backend = ScriptedPg::start().await;
    let config = {
        let mut c = single_node_config(backend.addr);
        c.switchover.max_hold_ms = 300;
        c
    };
    let server = ProxyServer::new(config.clone()).unwrap();
    let mut c = PgClient::connect(&server, &config).await;
    gate(&server).begin_hold(HoldReason::Manual);
    let started = std::time::Instant::now();
    let reply = c.query("INSERT INTO public.events (id) VALUES (1)").await;
    assert!(started.elapsed() >= Duration::from_millis(300));
    assert_eq!(tag_of(&reply).as_deref(), Some("INSERT 0 1"));
    assert_eq!(gate(&server).stats().forced_releases, 1);
    assert_eq!(gate(&server).state(), BufferState::Passthrough);
}

#[test]
fn publications_begin_and_end_holds_with_reason_hierarchy() {
    let a: SocketAddr = "127.0.0.1:1".parse().unwrap();
    let b: SocketAddr = "127.0.0.1:2".parse().unwrap();
    let config = two_primaries(a, b, |c| c.switchover.auto_hold_on_leader_loss = true);
    let server = ProxyServer::new(config).unwrap();
    let state = &server.state;
    set_health(state, a, false);
    set_health(state, b, false);
    assert!(gate(&server).is_buffering(), "the leader was lost");
    assert_eq!(
        gate(&server).hold_status().reason,
        Some(HoldReason::LeaderLost)
    );
    // Promotion upgrades LeaderLost; Cutover upgrades Promotion; Manual upgrades Cutover!
    let _ = gate(&server).begin_hold(HoldReason::Promotion);
    assert_eq!(
        gate(&server).hold_status().reason,
        Some(HoldReason::Promotion)
    );
    let _ = gate(&server).begin_hold(HoldReason::Cutover);
    assert_eq!(
        gate(&server).hold_status().reason,
        Some(HoldReason::Cutover)
    );
    let _ = gate(&server).begin_hold(HoldReason::Manual);
    assert_eq!(gate(&server).hold_status().reason, Some(HoldReason::Manual));

    // `b` was the leader when the cluster lost all primaries (`a` went down
    // first, moving leadership to `b`, then `b` went down). Bringing `b` back
    // restores the same leader (`LeaderRestored`), which must NOT end a Manual hold.
    set_health(state, b, true);
    assert!(
        gate(&server).is_buffering(),
        "the same leader back keeps a manual hold"
    );
    set_health(state, b, false);
    set_health(state, a, true);
    assert!(!gate(&server).is_buffering(), "a move ends any hold");
}

#[tokio::test]
async fn a_primary_change_event_releases_the_hold() {
    let mut config = ProxyConfig::default();
    config.add_node("pg-a:5432", "primary").unwrap();
    config.add_node("pg-b:5432", "standby").unwrap();
    let mut server = ProxyServer::new(config).unwrap();
    let tracker = Arc::new(PrimaryTracker::new_standalone());
    {
        let state = Arc::get_mut(&mut server.state).expect("fresh server state is unshared");
        state.authoritative_topology = true;
        state.primary_tracker = tracker.clone();
        state.routing = Arc::new(crate::routing_snapshot::RoutingView::new(true));
    }
    tracker.set_primary(uuid::Uuid::new_v4(), "pg-a:5432".to_string());
    ProxyServer::publish_routing(&server.state);
    let refresher = server.spawn_routing_refresher().expect("authoritative");
    tokio::task::yield_now().await;
    gate(&server).begin_hold(HoldReason::Manual);
    let view = server.state.routing.clone();
    tracker.clear_primary();
    until("the loss to be published", {
        let view = view.clone();
        move || view.load().leader.is_none()
    })
    .await;
    tracker.set_primary(uuid::Uuid::new_v4(), "pg-a:5432".to_string());
    until("the same leader to be published again", {
        let view = view.clone();
        move || view.load().leader.as_deref() == Some("pg-a:5432")
    })
    .await;
    assert!(
        gate(&server).is_buffering(),
        "the same leader back keeps a manual hold"
    );
    tracker.set_primary(uuid::Uuid::new_v4(), "pg-b:5432".to_string());
    let g = server.state.switchover.gate.clone();
    until("the hold to end", move || !g.is_buffering()).await;
    assert_eq!(
        server.state.routing.load().leader.as_deref(),
        Some("pg-b:5432"),
        "the new leader was published first"
    );
    refresher.abort();
}

#[tokio::test(start_paused = true)]
async fn a_publication_wakes_a_session_waiting_for_a_primary() {
    let a: SocketAddr = "127.0.0.1:1".parse().unwrap();
    let mut config = single_node_config(a);
    config.switchover.reconnect_backoff_base_ms = 60_000;
    config.switchover.reconnect_backoff_cap_ms = 60_000;
    config.switchover.release_jitter_ms = 0;
    let server = ProxyServer::new(config.clone()).unwrap();
    set_health(&server.state, a, false);
    let state = server.state.clone();
    let waiter = tokio::spawn(async move {
        let session = make_test_session();
        let started = tokio::time::Instant::now();
        let deadline = started + Duration::from_secs(3600);
        let node = ProxyServer::select_primary_until(&session, &state, &config, deadline).await;
        (node, started.elapsed())
    });
    for _ in 0..10 {
        tokio::task::yield_now().await;
    }
    set_health(&server.state, a, true);
    let (node, waited) = waiter.await.unwrap();
    assert_eq!(node.unwrap(), a.to_string());
    assert!(
        waited < Duration::from_secs(1),
        "woken by the publication, not the 60 s backoff: {waited:?}"
    );
}

#[test]
fn the_reconnect_backoff_follows_its_keys() {
    use super::super::switchover::Switchover;
    for attempt in 0..12u32 {
        let window_ms = (100u64 << attempt.min(5)).min(2_000);
        for seed in 0..50u64 {
            let d = Switchover::jittered_backoff(100, 2_000, attempt, seed);
            assert!(d >= Duration::from_millis(1), "{attempt}: {d:?}");
            assert!(d <= Duration::from_millis(window_ms), "{attempt}: {d:?}");
        }
    }
    for attempt in 0..70u32 {
        let d = Switchover::jittered_backoff(10, 40, attempt, 7);
        assert!(d <= Duration::from_millis(40), "{attempt}: {d:?}");
    }
}

#[test]
fn the_extended_gate_classifies_batches() {
    let frame = |tag: u8, body: &[u8]| super::scripted_pg::wire(tag, body);
    let parse = |name: &str, sql: &str| {
        frame(
            b'P',
            &[name.as_bytes(), b"\0", sql.as_bytes(), b"\0\0\0"].concat(),
        )
    };
    let bind = |stmt: &str| frame(b'B', &[b"\0", stmt.as_bytes(), b"\0\0\0\0\0\0\0"].concat());
    let exec = frame(b'E', b"\0\0\0\0\0");
    let mut registry: HashMap<String, bytes::Bytes> = HashMap::new();
    registry.insert("r".into(), parse("r", "SELECT 1").into());
    registry.insert("w".into(), parse("w", "UPDATE t SET a = 1").into());
    registry.insert(
        "cte_w".into(),
        parse("cte_w", "WITH d AS (DELETE FROM t) SELECT 1").into(),
    );
    let may = |batch: Vec<u8>, held: Option<&[u8]>, registry: &HashMap<String, bytes::Bytes>| {
        ProxyServer::gate_batch_may_write(&batch, held, registry)
    };
    let read = [parse("", "SELECT 1"), bind(""), exec.clone()].concat();
    assert!(!may(read, None, &registry));
    let write = [
        parse("", "/* c */ INSERT INTO t VALUES (1)"),
        bind(""),
        exec.clone(),
    ]
    .concat();
    assert!(may(write, None, &registry));
    assert!(!may([bind("r"), exec.clone()].concat(), None, &registry));
    assert!(may([bind("w"), exec.clone()].concat(), None, &registry));
    assert!(may([bind("cte_w"), exec.clone()].concat(), None, &registry));
    assert!(may(
        [bind("unknown"), exec.clone()].concat(),
        None,
        &registry
    ));
    assert!(may([bind(""), exec.clone()].concat(), None, &registry));
    let held = parse("", "SELECT 2");
    assert!(!may(
        [bind(""), exec.clone()].concat(),
        Some(held.as_slice()),
        &registry
    ));
}

#[tokio::test]
async fn recovery_waits_for_the_hold() {
    let server = ProxyServer::new(test_config()).unwrap();
    gate(&server).begin_hold(HoldReason::Manual);
    let state = server.state.clone();
    let waiter = tokio::spawn(async move {
        ProxyServer::await_switchover(&state, tokio::time::Instant::now() + TEST_TIMEOUT).await;
    });
    held_requests(&server, 1).await;
    assert!(!waiter.is_finished());
    gate(&server).release_for(ReleaseCause::PrimaryChanged);
    tokio::time::timeout(TEST_TIMEOUT, waiter)
        .await
        .expect("released")
        .unwrap();
}

async fn admin(
    method: &str,
    path: &str,
    body: Option<&str>,
    state: &Arc<crate::admin::AdminState>,
) -> (u16, serde_json::Value) {
    crate::admin::AdminServer::route_request(method, path, body, state)
        .await
        .unwrap()
}

#[tokio::test]
async fn the_switchover_endpoint_holds_scoped_and_releases() {
    let state = Arc::new(crate::admin::AdminState::new());
    let (status, _) = admin("GET", "/api/switchover", None, &state).await;
    assert_eq!(status, 503, "no gate attached");
    let server = ProxyServer::new(test_config()).unwrap();
    state
        .with_switchover(server.state.switchover.gate.clone())
        .await;
    let (status, body) = admin("GET", "/api/switchover", None, &state).await;
    assert_eq!(status, 200);
    assert_eq!(body["state"], "passthrough");
    assert_eq!(body["max_hold_ms"], 5_000);
    assert_eq!(body["max_held_requests"], 10_000);

    // S4-ready HoldScope::ShardRange via admin API
    let (status, body) = admin(
        "POST",
        "/api/switchover",
        Some(
            r#"{"action":"hold","scope":{"type":"shard_range","shard_id":"s2","start_slot":4096,"end_slot":8191}}"#,
        ),
        &state,
    )
    .await;
    assert_eq!(status, 200);
    assert_eq!(body["state"], "holding");
    assert_eq!(body["scope"]["type"], "shard_range");
    assert_eq!(body["scope"]["shard_id"], "s2");
    assert_eq!(
        server.state.switchover.gate.hold_status().scope,
        Some(HoldScope::ShardRange {
            shard_id: "s2".into(),
            start_slot: 4096,
            end_slot: 8191
        })
    );

    let (_, prom) = admin("GET", "/metrics/prometheus", None, &state).await;
    let text = prom["text"].as_str().unwrap();
    for metric in [
        "heliosdb_proxy_switchover_state 1",
        "heliosdb_proxy_switchover_held 0",
        "heliosdb_proxy_switchover_held_total 0",
        "heliosdb_proxy_switchover_hold_timeouts_total 0",
        "heliosdb_proxy_switchover_hold_refused_total 0",
        "heliosdb_proxy_switchover_forced_releases_total 0",
        "heliosdb_proxy_switchover_hold_seconds_count 0",
    ] {
        assert!(text.contains(metric), "{metric} missing");
    }
    let (_, json) = admin("GET", "/metrics", None, &state).await;
    assert_eq!(json["switchover"]["state"], "holding");
    let (status, body) = admin(
        "POST",
        "/api/switchover",
        Some(r#"{"action":"release"}"#),
        &state,
    )
    .await;
    assert_eq!(status, 200);
    assert_eq!(
        (body["state"].as_str(), body["changed"].as_bool()),
        (Some("passthrough"), Some(true))
    );
}

#[tokio::test]
async fn the_batch_metrics_are_exported() {
    let state = Arc::new(crate::admin::AdminState::new());
    let coalescer = Arc::new(crate::batch::Coalescer::new(crate::batch::CoalesceConfig {
        enabled: true,
        tables: vec![crate::batch::TableName::parse("public.events").unwrap()],
        ..Default::default()
    }));
    state.with_batch(coalescer).await;
    let (_, prom) = admin("GET", "/metrics/prometheus", None, &state).await;
    let text = prom["text"].as_str().unwrap();
    for metric in [
        "heliosdb_proxy_batch_flushes_total{trigger=\"timer\"} 0",
        "heliosdb_proxy_batch_flushes_total{trigger=\"drain\"} 0",
        "heliosdb_proxy_batch_members_total 0",
        "heliosdb_proxy_batch_committed_total 0",
        "heliosdb_proxy_batch_coalesced_total 0",
        "heliosdb_proxy_batch_fallbacks_total{reason=\"row_count\"} 0",
        "heliosdb_proxy_batch_unknown_outcome_total 0",
        "heliosdb_proxy_batch_wait_seconds_count 0",
    ] {
        assert!(text.contains(metric), "{metric} missing");
    }
    let (_, json) = admin("GET", "/metrics", None, &state).await;
    assert_eq!(json["batch"]["fallbacks"]["single"], 0);
    assert_eq!(json["batch"]["open_batches"], 0);
}

fn migration(
    metrics: Arc<crate::mirror::MirrorMetrics>,
) -> (
    crate::admin::MigrationInfo,
    Arc<arc_swap::ArcSwap<Option<Arc<crate::mirror::CutoverTarget>>>>,
) {
    let cutover = Arc::new(arc_swap::ArcSwap::from_pointee(None));
    let info = crate::admin::MigrationInfo {
        target: "mirror:5432".into(),
        writes_only: true,
        metrics,
        config: crate::config::MirrorConfig::default(),
        cutover: cutover.clone(),
        cutover_target: crate::mirror::CutoverTarget {
            addr: "mirror:5432".into(),
            user: "app".into(),
            password: None,
            database: None,
        },
        mirror: None,
    };
    (info, cutover)
}

/// After a cutover the statements themselves go to the target. Mirroring them
/// as well would run each write there twice.
#[tokio::test]
async fn a_write_after_the_cutover_is_not_mirrored() {
    let (primary, target) = (ScriptedPg::start().await, ScriptedPg::start().await);
    let mut config = single_node_config(primary.addr);
    config.mirror.enabled = true;
    // Where the mirror itself connects does not matter here.
    config.mirror.backend_host = "127.0.0.1".into();
    config.mirror.backend_port = 1;
    let server = ProxyServer::new(config.clone()).unwrap();
    let offered = || {
        let metrics = &server.state.mirror.as_ref().unwrap().metrics;
        metrics.enqueued.load(Ordering::Relaxed)
    };
    let write = "INSERT INTO public.events (id) VALUES (1)";
    let mut client = PgClient::connect(&server, &config).await;
    client.query(write).await;
    assert_eq!((primary.count(write), offered()), (1, 1));

    let promoted = crate::mirror::CutoverTarget {
        addr: target.addr.to_string(),
        user: "app".into(),
        password: None,
        database: None,
    };
    server
        .state
        .cutover
        .store(Arc::new(Some(Arc::new(promoted))));
    let mut client = PgClient::connect(&server, &config).await;
    client.query(write).await;
    assert_eq!((target.count(write), offered()), (1, 1));
}

#[tokio::test]
async fn a_cutover_holds_writes_until_the_mirror_catches_up_and_expires_cleanly() {
    let metrics = Arc::new(crate::mirror::MirrorMetrics::default());
    metrics.enqueued.store(1, Ordering::Relaxed);
    let (info, cutover) = migration(metrics.clone());
    let state = Arc::new(crate::admin::AdminState::new());
    state.with_migration(info).await;
    let server = ProxyServer::new(test_config()).unwrap();
    let gate = server.state.switchover.gate.clone();
    state.with_switchover(gate.clone()).await;

    let (status, _) = admin("POST", "/api/migration/cutover?hold_ms=soon", None, &state).await;
    assert_eq!(status, 400);

    // Expiry case first: mirror does not catch up within 80ms -> 409, hold released.
    let (status, body) = admin(
        "POST",
        "/api/migration/cutover",
        Some(r#"{"hold_ms": 80}"#),
        &state,
    )
    .await;
    assert_eq!(status, 409, "{body}");
    assert!(cutover.load().is_none());
    assert!(!gate.is_buffering());

    // Catch-up case: mirror catches up while held -> 200, cutover promoted, hold released.
    let request = {
        let state = state.clone();
        tokio::spawn(async move {
            admin("POST", "/api/migration/cutover?hold_ms=4000", None, &state).await
        })
    };
    {
        let gate = gate.clone();
        until("the cutover to hold writes", move || gate.is_buffering()).await;
    }
    assert_eq!(gate.hold_status().reason, Some(HoldReason::Cutover));
    metrics.mirrored.store(1, Ordering::Relaxed);
    metrics.progress.notify_waiters();
    let (status, body) = tokio::time::timeout(TEST_TIMEOUT, request)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["promoted_to"], "mirror:5432");
    assert!(cutover.load().is_some());
    assert!(!gate.is_buffering());
}

#[tokio::test]
async fn cutover_marks_mirror_flipped_and_rollback_returns_post_flip_retained() {
    let mirror = crate::mirror::spawn(crate::config::MirrorConfig {
        enabled: true,
        backend_host: "127.0.0.1".into(),
        backend_port: 1,
        backend_user: "postgres".into(),
        sample_rate: 1.0,
        writes_only: true,
        queue_size: 16,
        ..crate::config::MirrorConfig::default()
    });
    let cutover = Arc::new(arc_swap::ArcSwap::from_pointee(None));
    let info = crate::admin::MigrationInfo {
        target: mirror.target().to_string(),
        writes_only: mirror.writes_only(),
        metrics: mirror.metrics.clone(),
        config: crate::config::MirrorConfig::default(),
        cutover: cutover.clone(),
        cutover_target: crate::mirror::CutoverTarget {
            addr: "mirror:5432".into(),
            user: "app".into(),
            password: None,
            database: None,
        },
        mirror: Some(mirror.clone()),
    };

    let state = Arc::new(crate::admin::AdminState::new());
    state.with_migration(info).await;
    let server = ProxyServer::new(test_config()).unwrap();
    state
        .with_planned_move_barrier(server.state.switchover.barrier.clone())
        .await;

    assert!(!mirror.is_flipped());
    let (status, body) = admin("POST", "/api/migration/cutover", None, &state).await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["flip_epoch"], 1);
    assert!(mirror.is_flipped());
    assert_eq!(mirror.flip_epoch(), 1);
    assert!(cutover.load().is_some());

    // Post-flip writes are retained for rollback reconciliation without re-executing.
    assert!(!mirror.offer_gateway_write(
        "INSERT INTO t (v) VALUES ($1)",
        vec![Some("post_flip_1".into())],
        None,
    ));
    assert!(!mirror.offer_gateway_write(
        "INSERT INTO t (v) VALUES ($1)",
        vec![Some("post_flip_2".into())],
        None,
    ));

    let (status, st_body) = admin("GET", "/api/migration/status", None, &state).await;
    assert_eq!(status, 200, "{st_body}");
    assert_eq!(st_body["flipped"], true);
    assert_eq!(st_body["flip_epoch"], 1);
    assert_eq!(st_body["post_flip_retained"], 2);

    // Rollback clears cutover & flip and exposes the reconciled post-flip count.
    let (status, rb_body) = admin("POST", "/api/migration/cutover/rollback", None, &state).await;
    assert_eq!(status, 200, "{rb_body}");
    assert_eq!(rb_body["rolled_back"], true);
    assert_eq!(rb_body["post_flip_retained"], 2);
    assert!(!mirror.is_flipped());
    assert!(cutover.load().is_none());
}

#[tokio::test]
async fn planned_move_barrier_coordinates_admin_switchover_cutover_and_upgrade() {
    use crate::upgrade_orchestrator::PlannedMoveKind;

    let metrics = Arc::new(crate::mirror::MirrorMetrics::default());
    let (info, _cutover) = migration(metrics);
    let server = ProxyServer::new(test_config()).unwrap();
    let barrier = server.state.switchover.barrier.clone();
    let gate = server.state.switchover.gate.clone();

    let state = Arc::new(crate::admin::AdminState::new());
    state.with_migration(info).await;
    state.with_planned_move_barrier(barrier.clone()).await;
    state
        .with_upgrade_orchestrator(server.state.upgrade_orchestrator.clone())
        .await;

    // 1. Active Upgrade barrier on the shared orchestrator blocks migration cutover with 409.
    let mut upg = server
        .state
        .upgrade_orchestrator
        .barrier()
        .try_begin(PlannedMoveKind::Upgrade, HoldScope::Global)
        .unwrap();
    assert_eq!(barrier.active_move(), Some(PlannedMoveKind::Upgrade));

    let (status, body) = admin("POST", "/api/migration/cutover?hold_ms=500", None, &state).await;
    assert_eq!(status, 409, "{body}");
    assert_eq!(body["active_move"], "upgrade");

    // 2. Operator manual switchover escalates the active Upgrade barrier to HoldReason::Manual;
    //    when the upgrade finishes, the Manual hold stays active until operator releases it.
    let (status, body) = admin(
        "POST",
        "/api/switchover",
        Some(r#"{"action":"hold"}"#),
        &state,
    )
    .await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["reason"], "manual");
    assert_eq!(gate.hold_status().reason, Some(HoldReason::Manual));
    assert!(!upg.release());
    assert!(gate.is_buffering());

    let (status, body) = admin(
        "POST",
        "/api/switchover",
        Some(r#"{"action":"release"}"#),
        &state,
    )
    .await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["state"], "passthrough");
    assert!(!gate.is_buffering());

    // 3. Operator manual switchover hold records PlannedMoveKind::Switchover (HoldReason::Manual),
    //    blocking a concurrent held cutover until released.
    let (status, body) = admin(
        "POST",
        "/api/switchover",
        Some(r#"{"action":"hold"}"#),
        &state,
    )
    .await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["reason"], "manual");
    assert_eq!(barrier.active_move(), Some(PlannedMoveKind::Switchover));

    let (status, body) = admin("POST", "/api/migration/cutover?hold_ms=500", None, &state).await;
    assert_eq!(status, 409, "{body}");
    assert_eq!(body["active_move"], "switchover");

    let (status, _) = admin(
        "POST",
        "/api/switchover",
        Some(r#"{"action":"release"}"#),
        &state,
    )
    .await;
    assert_eq!(status, 200);
    assert!(!gate.is_buffering());

    let (status, body) = admin("POST", "/api/migration/cutover?hold_ms=500", None, &state).await;
    assert_eq!(status, 200, "{body}");
    assert!(!gate.is_buffering());
}
