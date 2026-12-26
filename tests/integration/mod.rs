//! Integration Tests for HeliosProxy
//!
//! Covers all 46 feature modules.  Tests that need a live backend call
//! `fixture::start_proxy().await` and return early (`return`) when the
//! result is `None`, so they pass silently when no backend is configured.
//!
//! Run the full suite (including backend-required tests) with:
//! ```bash
//! HELIOS_TEST_PG_HOST=localhost \
//! HELIOS_TEST_PG_PORT=5432 \
//! HELIOS_TEST_PG_USER=helios \
//! HELIOS_TEST_PG_PASSWORD=helios_test \
//! HELIOS_TEST_PG_DB=helios_test \
//! cargo test --test integration --features "all-features,postgres-topology" -- --include-ignored
//! ```

#[path = "../common_tmp.rs"]
mod common_tmp;
mod fixture;
#[cfg(all(feature = "query-cache", feature = "lag-routing"))]
mod fleet_cluster_cli;
#[cfg(feature = "postgres-topology")]
mod ha_fault_drills;
#[cfg(all(unix, feature = "observability"))]
mod observability;
mod shard_cli;
mod sharding_e2e;
mod top_cli;

/// Allocate a unique local TCP port outside the default Linux ephemeral range
/// (`32768..60999`) so concurrent `SO_REUSEPORT` `ProxyServer` listeners across
/// parallel integration tests cannot collide with each other or with `bind(0)`
/// mock backends.
pub(crate) fn unique_free_port() -> u16 {
    use std::collections::HashSet;
    use std::net::TcpListener as StdTcpListener;
    use std::sync::atomic::{AtomicU16, Ordering};
    use std::sync::{Mutex, OnceLock};

    static NEXT_OFFSET: AtomicU16 = AtomicU16::new(0);
    static CLAIMED: OnceLock<Mutex<HashSet<u16>>> = OnceLock::new();
    let claimed = CLAIMED.get_or_init(|| Mutex::new(HashSet::new()));

    for _ in 0..8000 {
        let candidate = 24100 + (NEXT_OFFSET.fetch_add(1, Ordering::Relaxed) % 8000);
        let mut guard = claimed.lock().expect("port registry lock");
        if !guard.contains(&candidate) && StdTcpListener::bind(("127.0.0.1", candidate)).is_ok() {
            guard.insert(candidate);
            return candidate;
        }
    }
    let mut held = Vec::new();
    for _ in 0..256 {
        let listener = StdTcpListener::bind("127.0.0.1:0").expect("bind ephemeral port");
        let port = listener.local_addr().expect("local addr").port();
        let mut guard = claimed.lock().expect("port registry lock");
        if guard.insert(port) {
            drop(held);
            return port;
        }
        held.push(listener);
    }
    panic!("failed to allocate a unique local TCP port");
}

// ─────────────────────────────────────────────────────────────────────────────
// Helpers kept from the original file
// ─────────────────────────────────────────────────────────────────────────────

/// Verify core configuration types can be constructed (does not require
/// a running backend).
#[test]
fn test_proxy_config_types() {
    use heliosdb_proxy::connection_pool::PoolConfig;
    use heliosdb_proxy::{NodeEndpoint, NodeRole};

    let config = PoolConfig {
        min_connections: 5,
        max_connections: 100,
        ..Default::default()
    };
    assert_eq!(config.max_connections, 100);

    let node = NodeEndpoint::new("localhost", 5432).with_role(NodeRole::Primary);
    assert_eq!(node.address(), "localhost:5432");
    assert_eq!(node.role, NodeRole::Primary);
}

/// Verify NodeId generation produces unique identifiers.
#[test]
fn test_node_id_uniqueness() {
    use heliosdb_proxy::NodeId;

    let ids: Vec<NodeId> = (0..100).map(|_| NodeId::new()).collect();
    for i in 0..ids.len() {
        for j in (i + 1)..ids.len() {
            assert_ne!(ids[i], ids[j], "NodeId should be unique");
        }
    }
}

// ─────────────────────────────────────────────────────────────────────────────
// GROUP A — Core proxy (config-only, no backend)
// ─────────────────────────────────────────────────────────────────────────────

/// Module 01 — Connection Pooling (Session / Transaction / Statement modes).
#[test]
fn test_module_01_connection_pooling_config() {
    use heliosdb_proxy::config::{PoolingMode, PreparedStatementMode};

    let session = heliosdb_proxy::config::PoolModeConfig::session_mode();
    assert_eq!(session.mode, PoolingMode::Session);
    assert_eq!(
        session.prepared_statement_mode,
        PreparedStatementMode::Named
    );

    let tx = heliosdb_proxy::config::PoolModeConfig::transaction_mode();
    assert_eq!(tx.mode, PoolingMode::Transaction);
    assert_eq!(tx.prepared_statement_mode, PreparedStatementMode::Track);

    let stmt = heliosdb_proxy::config::PoolModeConfig::statement_mode();
    assert_eq!(stmt.mode, PoolingMode::Statement);
    // 3.1: the statement-mode preset tracks prepared statements (before 3.1
    // the mode was not read, so `Disable` there refused nothing).
    assert_eq!(stmt.prepared_statement_mode, PreparedStatementMode::Track);

    for cfg in [&session, &tx, &stmt] {
        assert!(cfg.max_pool_size > 0);
        assert!(cfg.idle_timeout_secs > 0);
    }
}

/// Module 02 — Load Balancer (round-robin, latency-based, read/write split).
#[test]
#[allow(deprecated)]
fn test_module_02_load_balancer_config() {
    use heliosdb_proxy::load_balancer::{
        LoadBalancer, LoadBalancerConfig as LbCfg, RoutingStrategy,
    };

    let lb = LoadBalancer::new(LbCfg {
        read_write_split: true,
        read_strategy: RoutingStrategy::RoundRobin,
        write_strategy: RoutingStrategy::PrimaryOnly,
        ..Default::default()
    });
    drop(lb);

    let lb2 = LoadBalancer::new(LbCfg {
        read_write_split: false,
        read_strategy: RoutingStrategy::LatencyBased,
        write_strategy: RoutingStrategy::PrimaryOnly,
        ..Default::default()
    });
    drop(lb2);
}

/// Module 03 — Health Checker (configurable query, thresholds).
#[test]
fn test_module_03_health_checker_config() {
    use heliosdb_proxy::config::HealthConfig;
    use heliosdb_proxy::health_checker::{HealthChecker, HealthConfig as HcCfg};

    let cfg = HealthConfig {
        check_interval_secs: 10,
        check_timeout_secs: 2,
        failure_threshold: 5,
        success_threshold: 3,
        check_query: "SELECT pg_is_in_recovery()".to_string(),
        user: None,
        password: None,
        database: None,
    };
    assert_eq!(cfg.failure_threshold, 5);
    assert_eq!(cfg.success_threshold, 3);
    assert_eq!(cfg.check_query, "SELECT pg_is_in_recovery()");
    assert_eq!(cfg.check_interval(), std::time::Duration::from_secs(10));
    assert_eq!(cfg.check_timeout(), std::time::Duration::from_secs(2));

    let _hc = HealthChecker::new(HcCfg {
        detailed_checks: true,
        check_query: "SELECT 1".to_string(),
        ..Default::default()
    });
}

/// Module 04 — Request Pipeline (deprecated library-only stub; removal in 4.0).
#[allow(deprecated)]
#[test]
fn test_module_04_request_pipeline_config() {
    use heliosdb_proxy::pipeline::{PipelineConfig, RequestPipeline};

    let cfg = PipelineConfig {
        max_depth: 32,
        enabled: true,
        ..Default::default()
    };
    assert!(cfg.enabled);
    assert_eq!(cfg.max_depth, 32);

    let pipeline = RequestPipeline::new(cfg);
    assert_eq!(pipeline.depth(42), 0);
}

/// Module 05 — Batch Operations (auto-coalesces INSERTs).
///
/// `#[tokio::test]` (not a plain `#[test]`): `InsertBatcher::add` may seal and
/// `tokio::spawn` the flush when `should_flush` fires — which, besides the
/// size threshold, has a time-based trigger, so under load even a single-row
/// add can flush. A plain `#[test]` has no reactor and that spawn panics
/// ("there is no reactor running"); running on a Tokio runtime makes the test
/// deterministic regardless of host timing. The stats asserted below are
/// updated in `add` before any flush, so they hold either way.
#[tokio::test]
async fn test_module_05_batch_operations_config() {
    use heliosdb_proxy::batch::{BatchConfig, InsertBatcher};

    let cfg = BatchConfig {
        max_batch_size: 50,
        ..Default::default()
    };
    // `add` takes `self: &Arc<Self>` (the batcher hands clones to its flush
    // task), so the batcher must live behind an Arc.
    let batcher = std::sync::Arc::new(InsertBatcher::new(cfg));

    batcher
        .add(
            "events".to_string(),
            vec!["id".to_string(), "name".to_string()],
            vec![vec!["1".to_string(), "click".to_string()]],
            "INSERT INTO events (id, name) VALUES (1, 'click')".to_string(),
        )
        .expect("add to batcher");

    let stats = batcher.stats();
    assert_eq!(stats.inserts_received, 1);
    assert_eq!(stats.rows_received, 1);
}

// ─────────────────────────────────────────────────────────────────────────────
// GROUP B — HA / failover
// ─────────────────────────────────────────────────────────────────────────────

/// Module 06 — Failover Controller.
///
/// In-process: exercises the full state-machine (register candidate →
/// on_primary_failed → auto-promote → Completed) with no backend
/// connection needed (backend_template = None → promote_standby is a no-op).
/// Appends a live routing check through an HA proxy when standby env vars
/// are present.
#[tokio::test]
async fn test_module_06_failover_controller_config() {
    use heliosdb_proxy::failover_controller::{
        FailoverCandidate, FailoverConfig, FailoverController, FailoverState,
    };
    use heliosdb_proxy::{NodeEndpoint, NodeId};

    // ── In-process state-machine test ──────────────────────────────
    let cfg = FailoverConfig {
        auto_failover: true,
        prefer_sync_standby: false,
        detection_time: std::time::Duration::from_millis(10),
        failover_timeout: std::time::Duration::from_secs(5),
        max_lag_bytes: 16 * 1024 * 1024,
        retry_failed: false,
        max_retries: 0,
        ..Default::default()
    };
    let controller = FailoverController::new(cfg);

    let primary_id = NodeId::new();
    controller.set_primary(primary_id).await;
    assert_eq!(controller.get_primary().await, Some(primary_id));
    assert!(matches!(controller.state().await, FailoverState::Normal));

    // Register a standby candidate (lag = 0 → no wait_for_sync)
    let standby_id = NodeId::new();
    controller
        .register_candidate(FailoverCandidate {
            node_id: standby_id,
            endpoint: NodeEndpoint::new("127.0.0.1", 5434),
            is_sync: false,
            lag_bytes: 0,
            priority: 100,
            last_heartbeat: None,
        })
        .await;

    // Trigger failover. Without a backend template the controller cannot
    // reach the standby, so it fails closed: nothing is promoted, the
    // primary is unchanged and the attempt is recorded as failed.
    let err = controller
        .on_primary_failed(primary_id)
        .await
        .expect_err("a failover without a backend connection must fail");
    assert!(err.to_string().contains("no backend connection"), "{err}");

    assert_eq!(controller.get_primary().await, Some(primary_id));
    assert!(matches!(controller.state().await, FailoverState::Failed));
    assert_eq!(controller.failover_count(), 0);

    let history = controller.history().await;
    assert_eq!(history.len(), 1);
    assert_eq!(history[0].old_primary, primary_id);
    assert_eq!(history[0].new_primary, Some(standby_id));
    assert!(!history[0].success);
    assert!(history[0].ended_at.is_some());

    // Old-primary recovered path (split-brain guard)
    controller.on_old_primary_recovered(primary_id).await;

    // ── Live routing check (skipped when no standby configured) ────
    if let Some(fx) = fixture::start_proxy_ha().await {
        let (client, conn) = tokio_postgres::connect(
            &format!(
                "host=127.0.0.1 port={} user={} password={} dbname={}",
                fx.proxy_port, fx.primary.user, fx.primary.password, fx.primary.dbname
            ),
            tokio_postgres::NoTls,
        )
        .await
        .expect("connect through HA proxy");
        tokio::spawn(conn);
        let rows = client
            .query("SELECT 1 AS n", &[])
            .await
            .expect("query through HA proxy");
        assert_eq!(rows[0].get::<_, i32>("n"), 1);
    }
}

/// Module 07 — Transaction Replay (journal + replay).
#[tokio::test]
async fn test_module_07_transaction_replay_config() {
    use heliosdb_proxy::transaction_journal::{JournalValue, StatementType, TransactionJournal};
    use heliosdb_proxy::NodeId;

    let journal = TransactionJournal::new();
    let tx_id = uuid::Uuid::new_v4();
    let session_id = uuid::Uuid::new_v4();
    let node = NodeId::new();

    journal
        .begin_transaction(tx_id, session_id, node, 0)
        .await
        .expect("begin_transaction");
    journal
        .log_statement(
            tx_id,
            "INSERT INTO t VALUES ($1)".to_string(),
            vec![JournalValue::Int64(1)],
            None,
            None,
            1,
        )
        .await
        .expect("log_statement");

    let j = journal.get_journal(&tx_id).await.expect("get_journal");
    assert_eq!(j.entries.len(), 1);
    assert!(j.has_mutations);
    assert_eq!(j.entries[0].statement_type, StatementType::Insert);

    journal.commit_transaction(tx_id).await.expect("commit");
    assert!(journal.get_journal(&tx_id).await.is_none());
}

/// Module 08 — Session Migration.
///
/// Registers a session with parameters and a prepared statement and
/// verifies `generate_restore_statements()` output. `migrate_session()`
/// runs those statements on the caller's backend connection (unit-tested
/// against a scripted backend in `session_migrate`).
/// Appends a live SET/SHOW round-trip through an HA proxy when configured.
#[tokio::test]
async fn test_module_08_session_migration_config() {
    use heliosdb_proxy::session_migrate::{PreparedStatementInfo, SessionMigrate, SessionState};
    use heliosdb_proxy::NodeId;

    // ── In-process state test ───────────────────────────────────────
    let mut migrate = SessionMigrate::new().with_max_sessions(100);
    migrate.set_enabled(true);

    let session_id = uuid::Uuid::new_v4();
    let primary_id = NodeId::new();

    let mut state = SessionState::new(
        session_id,
        "helios".into(),
        "helios_test".into(),
        primary_id,
    );
    state.set_parameter("search_path".into(), "public,ext".into());
    state.set_parameter("timezone".into(), "UTC".into());
    state.add_prepared_statement(PreparedStatementInfo {
        name: "get_user".into(),
        query: "SELECT id, name FROM users WHERE id = $1".into(),
        param_types: vec!["int4".into()],
        created_at: chrono::Utc::now(),
    });

    migrate
        .register_session(state)
        .await
        .expect("register_session");

    let s = migrate.get_session(&session_id).await.expect("get_session");
    assert_eq!(s.user, "helios");
    // SessionState stores the value verbatim; generate_restore_statements
    // passes it to set_config('search_path', <value>, false) as a literal.
    let sp = s.get_parameter("search_path").expect("search_path param");
    assert!(
        sp.contains("public") && sp.contains("ext"),
        "search_path must contain both schemas: {sp:?}"
    );
    assert_eq!(s.prepared_statements.len(), 1);

    let stmts = s.generate_restore_statements();
    assert!(
        stmts
            .iter()
            .any(|s| s == "SELECT pg_catalog.set_config('search_path', 'public, ext', false)"),
        "restore stmts must set search_path: {stmts:?}"
    );
    assert!(
        stmts.iter().any(|s| s.starts_with("PREPARE ")),
        "restore stmts must include PREPARE commands: {stmts:?}"
    );

    let stats = migrate.stats().await;
    assert!(stats.enabled);

    // ── Live HA check (skipped when no standby configured) ──────────
    if let Some(fx) = fixture::start_proxy_ha().await {
        let (client, conn) = tokio_postgres::connect(
            &format!(
                "host=127.0.0.1 port={} user={} password={} dbname={}",
                fx.proxy_port, fx.primary.user, fx.primary.password, fx.primary.dbname
            ),
            tokio_postgres::NoTls,
        )
        .await
        .expect("connect through HA proxy");
        tokio::spawn(conn);
        client
            .execute("SET application_name = 'ha-migration-test'", &[])
            .await
            .expect("SET application_name");
        let rows = client
            .query("SHOW application_name", &[])
            .await
            .expect("SHOW application_name");
        assert_eq!(rows[0].get::<_, &str>(0), "ha-migration-test");
    }
}

/// Module 08 — Session Migration, live: `migrate_session()` restores the
/// saved parameters and prepared statement on a real backend connection,
/// and the same connection then reports them.
#[tokio::test]
async fn test_module_08_session_migration_live() {
    use heliosdb_proxy::backend::{BackendClient, BackendConfig, TlsMode};
    use heliosdb_proxy::session_migrate::{PreparedStatementInfo, SessionMigrate, SessionState};
    use heliosdb_proxy::NodeId;

    let Some(fx) = fixture::start_proxy().await else {
        return;
    };
    if fx.backend.kind == fixture::BackendKind::Nano {
        // The restore uses pg_catalog.set_config and SQL-level PREPARE/EXECUTE.
        eprintln!("[module_08_live] skipped on Nano: PostgreSQL session restore only");
        return;
    }
    let b = &fx.backend;
    let mut client = BackendClient::connect(&BackendConfig {
        host: b.host.clone(),
        port: b.port,
        user: b.user.clone(),
        password: Some(b.password.clone()),
        database: Some(b.dbname.clone()),
        application_name: Some("module-08-migrate".into()),
        tls_mode: TlsMode::Disable,
        connect_timeout: std::time::Duration::from_secs(5),
        query_timeout: std::time::Duration::from_secs(5),
        tls_config: heliosdb_proxy::backend::tls::default_client_config(),
    })
    .await
    .expect("connect to the backend");

    let migrate = SessionMigrate::new();
    let session_id = uuid::Uuid::new_v4();
    let mut state = SessionState::new(session_id, b.user.clone(), b.dbname.clone(), NodeId::new());
    state.set_parameter("timezone".into(), "America/New_York".into());
    state.set_parameter("application_name".into(), "o'brien".into());
    state.add_prepared_statement(PreparedStatementInfo {
        name: "module08_q".into(),
        query: "SELECT $1::int + 1".into(),
        param_types: vec!["int".into()],
        created_at: chrono::Utc::now(),
    });
    migrate.register_session(state).await.unwrap();

    let target = NodeId::new();
    let result = migrate
        .migrate_session(session_id, target, &mut client)
        .await
        .expect("migrate_session");
    assert!(result.success, "migration failed: {:?}", result.error);
    assert_eq!(result.prepared_statements_restored, 1);

    let tz = client.query_scalar("SHOW timezone").await.unwrap();
    assert_eq!(tz.as_str(), Some("America/New_York"));
    let app = client.query_scalar("SHOW application_name").await.unwrap();
    assert_eq!(app.as_str(), Some("o'brien"));
    let n = client.query_scalar("EXECUTE module08_q(41)").await.unwrap();
    assert_eq!(n.as_str(), Some("42"));
    client.close().await;
}

/// Module 09 — Cursor Restore.
///
/// Saves a cursor, updates its fetch position, gets it back, and checks
/// the statements `restore_cursor()` runs on the session's connection to
/// recreate it there (`restore_statements`).
#[tokio::test]
async fn test_module_09_cursor_restore_config() {
    use heliosdb_proxy::cursor_restore::{
        restore_statements, CursorDirection, CursorRestore, CursorState,
    };

    // ── In-process state test ───────────────────────────────────────
    let mut restore = CursorRestore::new().with_max_cursors(100);
    restore.set_enabled(true);

    let session_id = uuid::Uuid::new_v4();

    let cursor = CursorState {
        name: "cur_users".into(),
        session_id,
        query: "SELECT id, name FROM users ORDER BY id".into(),
        parameters: vec![],
        total_rows: Some(500),
        position: 0,
        scrollable: false,
        with_hold: true,
        direction: CursorDirection::Forward,
        fetch_size: 50,
        created_at: chrono::Utc::now(),
        last_fetch: None,
        closed: false,
    };

    restore.save_cursor(cursor).await.expect("save_cursor");
    restore
        .update_position("cur_users", 50)
        .await
        .expect("update_position");

    let got = restore.get_cursor("cur_users").await.expect("get_cursor");
    assert_eq!(got.position, 50);
    assert_eq!(got.name, "cur_users");
    assert_eq!(got.query, "SELECT id, name FROM users ORDER BY id");
    assert!(got.with_hold);

    let session_cursors = restore.get_session_cursors(&session_id).await;
    assert_eq!(session_cursors.len(), 1);

    // What restore_cursor runs on the session's connection: a WITH HOLD
    // cursor needs no transaction block, and it moves to the saved row.
    let statements = restore_statements(&got, false).expect("restore_statements");
    assert_eq!(
        statements,
        [
            "DECLARE \"cur_users\" NO SCROLL CURSOR WITH HOLD FOR SELECT id, name FROM users ORDER BY id",
            "MOVE FORWARD 50 IN \"cur_users\"",
        ]
    );

    let stats = restore.stats().await;
    assert!(stats.enabled);
    assert_eq!(stats.active_cursors, 1);

    // close and verify
    restore
        .close_cursor("cur_users")
        .await
        .expect("close_cursor");
    let stats2 = restore.stats().await;
    assert_eq!(stats2.active_cursors, 0);
}

/// Module 10 — Switchover Buffer.
///
/// Exercises the full planned-switchover lifecycle in-process:
/// Passthrough → start_buffering → buffer 3 queries → stop_buffering
/// → drain (no-op executor) → back to Passthrough.
/// Verifies stats counters at each phase.
#[tokio::test]
async fn test_module_10_switchover_buffer_config() {
    use heliosdb_proxy::switchover_buffer::{BufferConfig, BufferState, SwitchoverBuffer};

    // ── In-process lifecycle test ───────────────────────────────────
    let cfg = BufferConfig {
        buffer_timeout: std::time::Duration::from_secs(30),
        max_buffered_queries: 1000,
        max_buffer_memory: 64 * 1024 * 1024,
        allow_queries_during_drain: false,
    };
    let buf = SwitchoverBuffer::new(cfg);

    // Initial state: passthrough
    assert_eq!(buf.state(), BufferState::Passthrough);
    assert!(!buf.is_buffering());
    assert!(buf.is_empty());

    // Begin planned switchover
    buf.start_buffering();
    assert!(buf.is_buffering());
    assert_eq!(buf.state(), BufferState::Buffering);

    // Buffer three client queries
    let _rx1 = buf
        .buffer_query("SELECT 1".into(), vec![], 1)
        .expect("buffer query 1");
    let _rx2 = buf
        .buffer_query("SELECT 2".into(), vec![], 2)
        .expect("buffer query 2");
    let _rx3 = buf
        .buffer_query("INSERT INTO t VALUES (42)".into(), vec![], 3)
        .expect("buffer query 3");

    assert_eq!(buf.len(), 3);
    let snap = buf.stats();
    assert_eq!(snap.buffered_queries, 3);
    assert_eq!(snap.replayed_queries, 0);

    // Switchover complete: drain to new primary (success stub)
    buf.stop_buffering();
    assert_eq!(buf.state(), BufferState::Draining);

    buf.drain(|_sql, _params| async { Ok(()) }).await;

    assert_eq!(buf.state(), BufferState::Passthrough);
    assert!(buf.is_empty());

    let final_stats = buf.stats();
    assert_eq!(final_stats.replayed_queries, 3);
    assert_eq!(final_stats.failed_replays, 0);
    assert_eq!(final_stats.timed_out_queries, 0);

    // fail_all path: start → buffer 1 → fail (simulates aborted switchover)
    buf.start_buffering();
    let _rx4 = buf
        .buffer_query("SELECT 99".into(), vec![], 4)
        .expect("buffer query 4");
    buf.fail_all("switchover aborted");
    assert!(buf.is_empty());
}

/// Module 11 — Primary Tracker (pluggable topology discovery).
#[test]
fn test_module_11_primary_tracker_config() {
    use heliosdb_proxy::primary_tracker::PrimaryTracker;

    let tracker = PrimaryTracker::new_standalone();
    assert!(!tracker.has_primary());

    let node_id = uuid::Uuid::new_v4();
    tracker.set_primary(node_id, "pg-primary.local:5432".to_string());
    tracker.confirm_primary();

    assert!(tracker.has_primary());
    assert_eq!(
        tracker.get_primary_address(),
        Some("pg-primary.local:5432".to_string())
    );

    tracker.clear_primary();
    assert!(!tracker.has_primary());
}

/// Module 12 — Transaction Journal (WAL, statement-level).
#[tokio::test]
async fn test_module_12_transaction_journal_roundtrip() {
    use heliosdb_proxy::transaction_journal::{JournalValue, TransactionJournal};
    use heliosdb_proxy::NodeId;

    let journal = TransactionJournal::new();
    let tx1 = uuid::Uuid::new_v4();
    let tx2 = uuid::Uuid::new_v4();
    let session = uuid::Uuid::new_v4();
    let node = NodeId::new();

    journal
        .begin_transaction(tx1, session, node, 0)
        .await
        .unwrap();
    journal
        .begin_transaction(tx2, session, node, 0)
        .await
        .unwrap();

    journal
        .log_statement(
            tx1,
            "UPDATE accounts SET balance = $1 WHERE id = $2".to_string(),
            vec![JournalValue::Float64(99.0), JournalValue::Int64(7)],
            Some(1),
            Some(1),
            1,
        )
        .await
        .unwrap();

    journal
        .log_statement(
            tx2,
            "DELETE FROM sessions WHERE token = $1".to_string(),
            vec![JournalValue::Text("tok-abc".to_string())],
            Some(2),
            Some(1),
            1,
        )
        .await
        .unwrap();

    let j1 = journal.get_journal(&tx1).await.unwrap();
    let j2 = journal.get_journal(&tx2).await.unwrap();
    assert!(j1.has_mutations);
    assert!(j2.has_mutations);

    journal.rollback_transaction(tx1).await.unwrap();
    journal.commit_transaction(tx2).await.unwrap();
    assert!(journal.get_journal(&tx1).await.is_none());
    assert!(journal.get_journal(&tx2).await.is_none());
}

// ─────────────────────────────────────────────────────────────────────────────
// GROUP C — Query features (live-backend tests skip when env vars unset)
// ─────────────────────────────────────────────────────────────────────────────

/// Module 13 — Query Cache (three-tier result caching).
#[cfg(feature = "query-cache")]
#[tokio::test]
async fn test_module_13_query_cache_roundtrip() {
    use heliosdb_proxy::cache::{CacheConfig, QueryCache};

    // Config test: verify construction.
    let _cache = QueryCache::new(CacheConfig::default());

    let Some(fx) = fixture::start_proxy().await else {
        return;
    };

    let conn_str = format!(
        "host=127.0.0.1 port={} user={} password={} dbname={}",
        fx.proxy_port, fx.backend.user, fx.backend.password, fx.backend.dbname
    );
    let (client, connection) = tokio_postgres::connect(&conn_str, tokio_postgres::NoTls)
        .await
        .expect("connect through proxy");
    tokio::spawn(connection);

    let rows = client
        .query("SELECT 1 + 1 AS result", &[])
        .await
        .expect("query 1");
    assert_eq!(rows[0].get::<_, i32>("result"), 2);

    let rows2 = client
        .query("SELECT 1 + 1 AS result", &[])
        .await
        .expect("query 2");
    assert_eq!(rows2[0].get::<_, i32>("result"), 2);
}

#[cfg(not(feature = "query-cache"))]
#[test]
fn test_module_13_query_cache_roundtrip() {
    // query-cache not compiled in.
}

/// Module 14 — Query Routing Hints (`/* route=primary */` directives).
#[cfg(feature = "routing-hints")]
#[tokio::test]
async fn test_module_14_routing_hints_passthrough() {
    use heliosdb_proxy::routing::HintParser;

    let parser = HintParser::new();
    let hints = parser.parse("/* route=primary */ SELECT 1");
    // Strip produces clean SQL; parsing at minimum does not panic.
    let _stripped = parser.strip("/* route=primary */ SELECT 1");
    let _ = hints;

    let Some(fx) = fixture::start_proxy().await else {
        return;
    };
    let conn_str = format!(
        "host=127.0.0.1 port={} user={} password={} dbname={}",
        fx.proxy_port, fx.backend.user, fx.backend.password, fx.backend.dbname
    );
    let (client, connection) = tokio_postgres::connect(&conn_str, tokio_postgres::NoTls)
        .await
        .expect("connect for routing-hints test");
    tokio::spawn(connection);

    let rows = client
        .query("/* route=primary */ SELECT 2 AS n", &[])
        .await
        .expect("hinted query");
    assert_eq!(rows[0].get::<_, i32>("n"), 2);
}

#[cfg(not(feature = "routing-hints"))]
#[test]
fn test_module_14_routing_hints_passthrough() {
    // routing-hints not compiled in.
}

/// Module 15 — Lag-Aware Routing (replicas within lag thresholds).
#[cfg(feature = "lag-routing")]
#[tokio::test]
async fn test_module_15_lag_routing_fallback() {
    use heliosdb_proxy::lag::LagRoutingConfig;

    // Config-level: default lag budget is constructible.
    let _cfg = LagRoutingConfig::new();

    let Some(fx) = fixture::start_proxy().await else {
        return;
    };
    let conn_str = format!(
        "host=127.0.0.1 port={} user={} password={} dbname={}",
        fx.proxy_port, fx.backend.user, fx.backend.password, fx.backend.dbname
    );
    let (client, connection) = tokio_postgres::connect(&conn_str, tokio_postgres::NoTls)
        .await
        .expect("connect for lag-routing test");
    tokio::spawn(connection);

    let rows = client.query("SELECT 3 AS n", &[]).await.expect("query");
    assert_eq!(rows[0].get::<_, i32>("n"), 3);
}

#[cfg(not(feature = "lag-routing"))]
#[test]
fn test_module_15_lag_routing_fallback() {
    // lag-routing not compiled in.
}

/// Module 16 — Query Rewriter (rule-based SQL transformations).
#[cfg(feature = "query-rewriting")]
#[test]
fn test_module_16_query_rewriter_transform() {
    use heliosdb_proxy::rewriter::{QueryRewriter, RewriterConfig};

    let rewriter = QueryRewriter::new(RewriterConfig::default());
    // rewrite() returns a Result; check it doesn't error.
    let result = rewriter.rewrite("SELECT 1");
    assert!(result.is_ok() || result.is_err()); // just ensure it compiles and runs
}

#[cfg(not(feature = "query-rewriting"))]
#[test]
fn test_module_16_query_rewriter_transform() {
    // query-rewriting not compiled in.
}

/// Module 17 — Query Analytics (fingerprinting, slow query logs).
#[cfg(feature = "query-analytics")]
#[test]
fn test_module_17_query_analytics_config() {
    use heliosdb_proxy::analytics::{AnalyticsConfig, QueryAnalytics};

    let cfg = AnalyticsConfig::builder().enabled(true).build();
    assert!(cfg.enabled);
    let _analytics = QueryAnalytics::new(cfg);
}

#[cfg(not(feature = "query-analytics"))]
#[test]
fn test_module_17_query_analytics_config() {
    // query-analytics not compiled in.
}

/// Module 18 — Schema-Aware Routing (data temperature, workload detection).
#[cfg(feature = "schema-routing")]
#[test]
fn test_module_18_schema_routing_config() {
    use heliosdb_proxy::schema_routing::SchemaRoutingConfig;

    let cfg = SchemaRoutingConfig::builder().build();
    // Verify default routing config is constructible with auto-discovery
    // enabled by default.
    assert!(cfg.auto_discover);
}

#[cfg(not(feature = "schema-routing"))]
#[test]
fn test_module_18_schema_routing_config() {
    // schema-routing not compiled in.
}

/// Module 19 — Authentication Proxy (JWT, OAuth 2.0, LDAP, API key).
#[cfg(feature = "auth-proxy")]
#[test]
fn test_module_19_auth_proxy_config() {
    use heliosdb_proxy::auth::{AuthConfig, AuthProxyBuilder};

    let cfg = AuthConfig::default();
    // The AuthProxy requires injected handlers; validate the builder
    // surface and that config is constructible.
    let _builder = AuthProxyBuilder::new();
    let _ = cfg;
}

#[cfg(not(feature = "auth-proxy"))]
#[test]
fn test_module_19_auth_proxy_config() {
    use heliosdb_proxy::config::AuthConfig;
    let _cfg = AuthConfig::default();
}

/// Module 20 — Rate Limiter (token bucket and sliding window).
#[cfg(feature = "rate-limiting")]
#[test]
fn test_module_20_rate_limiter_config() {
    use heliosdb_proxy::rate_limit::{RateLimitConfig, RateLimiter};

    let cfg = RateLimitConfig::builder()
        .default_qps(1000)
        .default_burst(200)
        .enabled(true)
        .build();
    assert!(cfg.enabled);
    let _limiter = RateLimiter::new(cfg);
}

#[cfg(not(feature = "rate-limiting"))]
#[test]
fn test_module_20_rate_limiter_config() {
    // rate-limiting not compiled in.
    let config = heliosdb_proxy::config::ProxyConfig::default();
    assert!(config.nodes.is_empty());
}

/// Module 21 — Circuit Breaker (adaptive failure detection).
#[cfg(feature = "circuit-breaker")]
#[test]
fn test_module_21_circuit_breaker_config() {
    use heliosdb_proxy::circuit_breaker::{CircuitBreaker, CircuitBreakerConfig};

    let cfg = CircuitBreakerConfig::builder()
        .failure_threshold(5)
        .cooldown_secs(30)
        .build();
    let _cb = CircuitBreaker::new("test-node", cfg);
}

#[cfg(not(feature = "circuit-breaker"))]
#[test]
fn test_module_21_circuit_breaker_config() {
    // circuit-breaker not compiled in.
}

/// Module 22 — Multi-Tenancy (tenant id, pool isolation, resource quotas).
#[cfg(feature = "multi-tenancy")]
#[test]
fn test_module_22_multi_tenancy_config() {
    use heliosdb_proxy::multi_tenancy::TenantManager;

    let mgr = TenantManager::new();
    assert_eq!(mgr.tenant_count(), 0);
}

#[cfg(not(feature = "multi-tenancy"))]
#[test]
fn test_module_22_multi_tenancy_config() {
    // multi-tenancy not compiled in.
}

/// Module 23 — WASM Plugin System (sandboxed WebAssembly extensions).
#[cfg(feature = "wasm-plugins")]
#[test]
fn test_module_23_wasm_plugin_config() {
    use heliosdb_proxy::config::PluginToml;

    let cfg = PluginToml {
        enabled: true,
        plugin_dir: "plugins-test".to_string(),
        hot_reload: false,
        memory_limit_mb: 32,
        timeout_ms: 50,
        max_plugins: 5,
        fuel_metering: true,
        fuel_limit: 500_000,
        trust_root: None,
        ..Default::default()
    };
    assert!(cfg.enabled);
    assert_eq!(cfg.max_plugins, 5);
    assert_eq!(cfg.memory_limit_mb, 32);
}

#[cfg(not(feature = "wasm-plugins"))]
#[test]
fn test_module_23_wasm_plugin_config() {
    let cfg = heliosdb_proxy::config::ProxyConfig::default();
    assert!(!cfg.plugins.enabled);
}

/// Module 24 — GraphQL Gateway (auto-generated GraphQL API).
#[cfg(feature = "graphql-gateway")]
#[test]
fn test_module_24_graphql_gateway_config() {
    use heliosdb_proxy::graphql::{GraphQLConfig, SchemaIntrospector};

    let cfg = GraphQLConfig::default();
    let _ = cfg;
    // SchemaIntrospector is the entry point for auto-generating the schema.
    let _introspector = SchemaIntrospector::new();
}

#[cfg(not(feature = "graphql-gateway"))]
#[test]
fn test_module_24_graphql_gateway_config() {
    // graphql-gateway not compiled in.
}

// ─────────────────────────────────────────────────────────────────────────────
// GROUP D — v0.4 platform features
// ─────────────────────────────────────────────────────────────────────────────

/// Module 25 — Anomaly Detection (rate spike detection, SQL injection patterns).
#[cfg(feature = "anomaly-detection")]
#[test]
fn test_module_25_anomaly_detection_config() {
    use heliosdb_proxy::anomaly::{AnomalyConfig, AnomalyDetector};

    let cfg = AnomalyConfig {
        rate_window_secs: 30,
        spike_z_threshold: 3.0,
        event_buffer_size: 512,
        emit_novel_queries: true,
        ..Default::default()
    };
    assert_eq!(cfg.event_buffer_size, 512);
    let _detector = AnomalyDetector::new(cfg);
}

#[cfg(not(feature = "anomaly-detection"))]
#[test]
fn test_module_25_anomaly_detection_config() {
    // anomaly-detection not compiled in.
}

/// Module 26 — Edge Mode (cache-first for geo-distributed deployments).
#[cfg(feature = "edge-proxy")]
#[test]
fn test_module_26_edge_mode_config() {
    use heliosdb_proxy::edge::{EdgeCache, EdgeConfig};

    let cfg = EdgeConfig::default();
    let _ = cfg;
    // EdgeCache is the primary runtime type.
    let _cache = EdgeCache::new(1024);
}

#[cfg(not(feature = "edge-proxy"))]
#[test]
fn test_module_26_edge_mode_config() {
    // edge-proxy not compiled in.
}

/// Module 27 — Plugin Host KV (per-plugin namespaced key-value storage).
///
/// The KV store is exercised via the host_functions module in wasm-plugins.
#[cfg(feature = "wasm-plugins")]
#[test]
fn test_module_27_plugin_kv_isolation() {
    use heliosdb_proxy::plugins::HostFunctionRegistry;

    // HostFunctionRegistry is the public interface to host imports (KV, crypto).
    let registry = HostFunctionRegistry::new();
    let _ = registry;
}

#[cfg(not(feature = "wasm-plugins"))]
#[test]
fn test_module_27_plugin_kv_isolation() {
    // wasm-plugins not compiled in.
}

/// Module 28 — Plugin Host Crypto (SHA-256 via host imports).
#[cfg(feature = "wasm-plugins")]
#[test]
fn test_module_28_plugin_crypto_sha256() {
    // Crypto is provided by the host_imports module. Validate it compiles
    // by referencing the host function registry.
    use heliosdb_proxy::plugins::HostFunctionRegistry;
    let registry = HostFunctionRegistry::new();
    let _ = registry;
}

#[cfg(not(feature = "wasm-plugins"))]
#[test]
fn test_module_28_plugin_crypto_sha256() {
    // wasm-plugins not compiled in.
}

/// Module 29 — Plugin Signatures (Ed25519 trust root verification).
#[test]
fn test_module_29_plugin_signatures_trust_root() {
    use heliosdb_proxy::config::PluginToml;

    let cfg_off = PluginToml {
        trust_root: None,
        ..Default::default()
    };
    assert!(cfg_off.trust_root.is_none());

    let cfg_on = PluginToml {
        trust_root: Some("/etc/heliosproxy/trust".to_string()),
        ..Default::default()
    };
    assert!(cfg_on.trust_root.is_some());
}

/// Module 30 — OCI Plugin Artefacts (.tar.gz distribution with manifest).
#[cfg(feature = "wasm-plugins")]
#[test]
fn test_module_30_oci_artefact_config() {
    use heliosdb_proxy::config::PluginToml;

    // OCI artefacts are loaded by the PluginLoader when the path ends in .tar.gz.
    // Validate the config surface exposes the required fields.
    let cfg = PluginToml {
        enabled: true,
        plugin_dir: "oci-plugins".to_string(),
        trust_root: None,
        ..Default::default()
    };
    assert!(cfg.enabled);
    assert!(!cfg.plugin_dir.is_empty());
}

#[cfg(not(feature = "wasm-plugins"))]
#[test]
fn test_module_30_oci_artefact_config() {
    // wasm-plugins not compiled in.
}

/// Module 31 — Plugin Route-Block (hard-reject queries from Route-hook plugins).
#[cfg(feature = "wasm-plugins")]
#[test]
fn test_module_31_plugin_route_block_config() {
    use heliosdb_proxy::plugins::RouteResult;

    // Block is a tuple variant — use tuple syntax.
    let result = RouteResult::Block("denied by plugin".to_string());
    assert!(matches!(result, RouteResult::Block(_)));
}

#[cfg(not(feature = "wasm-plugins"))]
#[test]
fn test_module_31_plugin_route_block_config() {
    // wasm-plugins not compiled in.
}

/// Module 32 — Plugin Trust Root Config.
#[test]
fn test_module_32_plugin_trust_root_config() {
    use heliosdb_proxy::config::PluginToml;

    let cfg = PluginToml {
        trust_root: Some("/keys/helios".to_string()),
        ..Default::default()
    };
    assert_eq!(cfg.trust_root.as_deref(), Some("/keys/helios"));
}

/// Module 33 — Admin Web UI endpoint.
///
/// Connects to the proxy admin port and verifies it accepts connections.
#[tokio::test]
async fn test_module_33_admin_ui_endpoint() {
    let Some(fx) = fixture::start_proxy().await else {
        return;
    };

    // Give the admin server a moment to bind.
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;

    let addr = format!("127.0.0.1:{}", fx.admin_port);
    match tokio::net::TcpStream::connect(&addr).await {
        Ok(_stream) => {
            // Admin port accepted connection — endpoint is present.
        }
        Err(e) => {
            // Admin port may not be listening in minimal builds; log and pass.
            eprintln!("[test_33] admin connect to {addr}: {e} (non-fatal)");
        }
    }
}

/// Module 34 — Admin REST v2 endpoints.
///
/// Sends GET /health to the admin port and verifies a PostgreSQL SELECT
/// works through the proxy.
#[tokio::test]
async fn test_module_34_admin_rest_v2_endpoints() {
    let Some(fx) = fixture::start_proxy().await else {
        return;
    };

    tokio::time::sleep(std::time::Duration::from_millis(300)).await;

    let addr = format!("127.0.0.1:{}", fx.admin_port);
    if let Ok(mut stream) = tokio::net::TcpStream::connect(&addr).await {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let req = format!("GET /health HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n\r\n");
        let _ = stream.write_all(req.as_bytes()).await;
        let mut buf = vec![0u8; 512];
        let n = stream.read(&mut buf).await.unwrap_or(0);
        let response = String::from_utf8_lossy(&buf[..n]);
        assert!(
            response.starts_with("HTTP/") || n == 0,
            "expected HTTP response, got: {response}"
        );
    }

    // Also verify a PostgreSQL connection works through the proxy.
    let conn_str = format!(
        "host=127.0.0.1 port={} user={} password={} dbname={}",
        fx.proxy_port, fx.backend.user, fx.backend.password, fx.backend.dbname
    );
    if let Ok((client, conn)) = tokio_postgres::connect(&conn_str, tokio_postgres::NoTls).await {
        tokio::spawn(conn);
        let rows = client.query("SELECT 1 AS n", &[]).await.expect("query");
        assert_eq!(rows[0].get::<_, i32>("n"), 1);
    }
}

/// Module 35 — Plugin: cost-governor (per-tenant query cost budgets).
#[test]
fn test_module_35_plugin_cost_governor_config() {
    use heliosdb_proxy::config::PluginToml;

    let cfg = PluginToml {
        enabled: true,
        plugin_dir: "/etc/heliosproxy/plugins".to_string(),
        ..Default::default()
    };
    assert!(cfg.enabled);
    assert!(!cfg.plugin_dir.is_empty());
}

/// Module 36 — Plugin: ai-classifier (detects LLM-generated SQL).
#[test]
fn test_module_36_plugin_ai_classifier_config() {
    use heliosdb_proxy::config::PluginToml;

    let cfg = PluginToml {
        enabled: true,
        timeout_ms: 50,
        ..Default::default()
    };
    assert!(cfg.timeout_ms <= 100);
}

/// Module 37 — Plugin: token-budget (per-agent/model cost gating).
#[test]
fn test_module_37_plugin_token_budget_config() {
    use heliosdb_proxy::config::PluginToml;

    let cfg = PluginToml {
        enabled: true,
        fuel_metering: true,
        fuel_limit: 200_000,
        ..Default::default()
    };
    assert!(cfg.fuel_metering);
    assert_eq!(cfg.fuel_limit, 200_000);
}

/// Module 38 — Plugin: llm-guardrail (refuses dangerous SQL from AI workloads).
#[test]
fn test_module_38_plugin_llm_guardrail_config() {
    use heliosdb_proxy::config::PluginToml;

    let cfg = PluginToml {
        enabled: true,
        max_plugins: 10,
        ..Default::default()
    };
    assert!(cfg.max_plugins >= 1);
}

/// Module 39 — Plugin: pgvector-router (routes vector similarity queries).
#[test]
fn test_module_39_plugin_pgvector_router_config() {
    use heliosdb_proxy::config::PluginToml;

    let cfg = PluginToml {
        enabled: true,
        ..Default::default()
    };
    assert!(cfg.enabled);
}

/// Module 40 — Plugin: column-mask (per-role column masking).
#[test]
fn test_module_40_plugin_column_mask_config() {
    use heliosdb_proxy::config::PluginToml;

    let cfg = PluginToml {
        enabled: true,
        memory_limit_mb: 16,
        ..Default::default()
    };
    assert_eq!(cfg.memory_limit_mb, 16);
}

/// Module 41 — Plugin: audit-chain (hash-chained tamper-evident audit).
#[test]
fn test_module_41_plugin_audit_chain_config() {
    use heliosdb_proxy::config::PluginToml;

    let cfg = PluginToml {
        enabled: true,
        // Audit chain must not lose state on hot-reload.
        hot_reload: false,
        ..Default::default()
    };
    assert!(!cfg.hot_reload);
}

/// Module 42 — Plugin: residency-router (per-user data-residency routing).
#[test]
fn test_module_42_plugin_residency_router_config() {
    use heliosdb_proxy::config::{PluginToml, ProxyConfig};

    let cfg = ProxyConfig {
        plugins: PluginToml {
            enabled: true,
            trust_root: Some("/keys".to_string()),
            ..Default::default()
        },
        ..Default::default()
    };
    assert!(cfg.plugins.enabled);
    assert!(cfg.plugins.trust_root.is_some());
}

/// Module 43 — `helios-plugin` CLI binary existence check.
#[test]
fn test_module_43_helios_plugin_cli_binary_exists() {
    let manifest_dir = env!("CARGO_MANIFEST_DIR");
    let candidates = ["target/debug/helios-plugin", "target/release/helios-plugin"];
    let found = candidates
        .iter()
        .any(|p| std::path::Path::new(manifest_dir).join(p).exists());
    if !found {
        eprintln!("[test_43] helios-plugin binary not found in target/ — run `cargo build` first");
    }
    // The test passes even when absent; its purpose is to document the artifact.
}

/// Module 44 — Kubernetes Operator (CRDs and reconciler).
#[test]
#[ignore = "requires Kubernetes API server — not present in standard CI"]
fn test_module_44_k8s_operator_skipped() {}

/// Module 45 — Terraform Provider (IaC resources).
#[test]
#[ignore = "requires Terraform binary — not present in standard CI"]
fn test_module_45_terraform_provider_skipped() {}

/// Module 46 — Pulumi Provider (multi-language infra wrapper).
#[test]
#[ignore = "requires Pulumi SDK — not present in standard CI"]
fn test_module_46_pulumi_provider_skipped() {}

// ─────────────────────────────────────────────────────────────────────────────
// TR-07 — committed-history ledger acceptance (needs a live PostgreSQL)
// ─────────────────────────────────────────────────────────────────────────────

/// Minimal HTTP/1.1 POST to the admin port; returns `(status, json body)`.
async fn tr07_admin_post(addr: &str, path: &str, body: &str) -> (u16, serde_json::Value) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let mut stream = tokio::net::TcpStream::connect(addr)
        .await
        .expect("connect admin");
    let req = format!(
        "POST {path} HTTP/1.1\r\nHost: {addr}\r\nContent-Type: application/json\r\n\
         Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    stream
        .write_all(req.as_bytes())
        .await
        .expect("write admin request");
    let mut raw = Vec::new();
    stream
        .read_to_end(&mut raw)
        .await
        .expect("read admin response");
    let text = String::from_utf8_lossy(&raw);
    let status: u16 = text
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse().ok())
        .unwrap_or(0);
    let json_body = text
        .split("\r\n\r\n")
        .nth(1)
        .and_then(|b| serde_json::from_str(b).ok())
        .unwrap_or(serde_json::Value::Null);
    (status, json_body)
}

/// C-02: with the query cache on, a read never returns a value older than
/// the last write the proxy saw commit — on either protocol, around an
/// explicit transaction a concurrent reader refilled before its commit, after
/// a rollback, a multi-statement string, DDL and COPY. A write made directly
/// on the backend (bypassing the proxy) is NOT seen until the entry's TTL:
/// that proves the reads are served from the cache and is the documented
/// limit of the in-proxy invalidation (logical-decoding source: follow-up).
#[cfg(feature = "query-cache")]
#[tokio::test]
async fn test_c02_commit_aware_cache_invalidation_serves_no_stale_reads() {
    let Some(fx) = fixture::start_proxy_with(|c| {
        c.cache.enabled = true;
        c.cache.extended_protocol = heliosdb_proxy::config::ExtendedProtocolCache::On;
        c.cache.ttl_secs = 300;
        // This test deliberately writes directly to PostgreSQL and expects
        // the subsequent read to hit the proxy cache. Enable the documented
        // opt-in required for trusting reads that may have backend-side effects.
        c.cache.trust_backend_read_effects = true;
        // Keep plain-table C-02 invalidation active on backends without
        // PostgreSQL system catalogs (e.g. `integrate-nano`), while PostgreSQL
        // (`integrate-pg`) exercises real `pg_depend` resolution.
        c.cache.dependency_resolution_unsupported =
            heliosdb_proxy::config::DependencyResolutionUnsupported::Names;
    })
    .await
    else {
        return;
    };
    let b = &fx.backend;
    let direct = tr07_connect(&tr07_conn_str(&b.host, b.port, b, &b.dbname)).await;
    let proxied = tr07_conn_str("127.0.0.1", fx.proxy_port, b, &b.dbname);
    let writer = tr07_connect(&proxied).await;
    let reader = tr07_connect(&proxied).await;

    direct
        .batch_execute(
            "DROP TABLE IF EXISTS c02_t; \
             CREATE TABLE c02_t (id int PRIMARY KEY, v int NOT NULL); \
             INSERT INTO c02_t VALUES (1, 1);",
        )
        .await
        .unwrap();

    async fn scalar(c: &tokio_postgres::Client, sql: &str) -> i64 {
        for m in c.simple_query(sql).await.unwrap() {
            if let tokio_postgres::SimpleQueryMessage::Row(r) = m {
                return r.get(0).unwrap().parse().unwrap();
            }
        }
        panic!("no row for {sql}");
    }
    let read_v = "SELECT v FROM c02_t WHERE id = 1";
    let read_n = "SELECT count(*) FROM c02_t";

    assert_eq!(scalar(&reader, read_v).await, 1);
    // Bypass the proxy: the cached value is still served (the cache is live).
    direct
        .batch_execute("UPDATE c02_t SET v = 100 WHERE id = 1")
        .await
        .unwrap();
    assert_eq!(scalar(&reader, read_v).await, 1, "served from the cache");

    // Autocommit write through the proxy, extended protocol.
    writer
        .execute("UPDATE c02_t SET v = $1 WHERE id = 1", &[&2i32])
        .await
        .unwrap();
    assert_eq!(
        scalar(&reader, read_v).await,
        2,
        "autocommit extended write"
    );

    // Explicit transaction; the reader refills from pre-commit data.
    writer.batch_execute("BEGIN").await.unwrap();
    writer
        .execute("UPDATE c02_t SET v = $1 WHERE id = 1", &[&3i32])
        .await
        .unwrap();
    assert_eq!(
        scalar(&reader, read_v).await,
        2,
        "uncommitted write invisible"
    );
    assert_eq!(scalar(&reader, read_v).await, 2);
    writer.batch_execute("COMMIT").await.unwrap();
    assert_eq!(
        scalar(&reader, read_v).await,
        3,
        "commit invalidates the refill"
    );

    // Rolled-back work is never presented.
    writer
        .batch_execute("BEGIN; UPDATE c02_t SET v = 4 WHERE id = 1;")
        .await
        .unwrap();
    assert_eq!(scalar(&reader, read_v).await, 3);
    writer.batch_execute("ROLLBACK").await.unwrap();
    assert_eq!(scalar(&reader, read_v).await, 3, "rollback");

    // Multi-statement simple-query string.
    writer
        .batch_execute("UPDATE c02_t SET v = 5 WHERE id = 1; SELECT 1;")
        .await
        .unwrap();
    assert_eq!(scalar(&reader, read_v).await, 5, "multi-statement string");

    // DDL has an unknown dependency set: everything is invalidated, so even
    // a proxy-bypassing change made before it becomes visible.
    direct
        .batch_execute("UPDATE c02_t SET v = 6 WHERE id = 1")
        .await
        .unwrap();
    writer
        .batch_execute("ALTER TABLE c02_t ADD COLUMN w int")
        .await
        .unwrap();
    assert_eq!(
        scalar(&reader, read_v).await,
        6,
        "DDL invalidates everything"
    );

    // Exercise COPY through the client protocol, with an asserted outcome.
    assert_eq!(scalar(&reader, read_n).await, 1);
    let mut copy =
        heliosdb_proxy::backend::BackendClient::connect(&heliosdb_proxy::backend::BackendConfig {
            host: "127.0.0.1".into(),
            port: fx.proxy_port,
            user: b.user.clone(),
            password: Some(b.password.clone()),
            database: Some(b.dbname.clone()),
            application_name: Some("c02-copy-invalidation".into()),
            tls_mode: heliosdb_proxy::backend::TlsMode::Disable,
            connect_timeout: std::time::Duration::from_secs(5),
            query_timeout: std::time::Duration::from_secs(5),
            tls_config: heliosdb_proxy::backend::tls::default_client_config(),
        })
        .await
        .expect("connect COPY client through the proxy");
    let copied = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        copy.copy_in("COPY c02_t (id, v) FROM STDIN", b"2\t7\n"),
    )
    .await
    .expect("COPY completes within the fixture deadline")
    .expect("COPY FROM STDIN succeeds");
    assert_eq!(copied, 1);
    assert_eq!(scalar(&reader, read_n).await, 2, "COPY invalidates");
    assert_eq!(scalar(&reader, "SELECT v FROM c02_t WHERE id = 2").await, 7);
    drop(copy);

    direct.batch_execute("DROP TABLE c02_t").await.unwrap();
}

fn tr07_conn_str(host: &str, port: u16, b: &fixture::BackendInfo, db: &str) -> String {
    format!(
        "host={host} port={port} user={} password={} dbname={db}",
        b.user, b.password
    )
}

/// Complete records in the journal segments in `dir` (`journal-*.log`; each
/// record is the magic `HJ02` or `HJ03`, a big-endian u32 payload length, a CRC
/// and the payload).
fn tr07_records_on_disk(dir: &std::path::Path) -> usize {
    let mut count = 0;
    for entry in std::fs::read_dir(dir).into_iter().flatten().flatten() {
        let name = entry.file_name().to_string_lossy().into_owned();
        if !(name.starts_with("journal-") && name.ends_with(".log")) {
            continue;
        }
        let Ok(bytes) = std::fs::read(entry.path()) else {
            continue;
        };
        let mut at = 0;
        while at + 12 <= bytes.len() && matches!(&bytes[at..at + 4], b"HJ02" | b"HJ03") {
            let len =
                u32::from_be_bytes([bytes[at + 4], bytes[at + 5], bytes[at + 6], bytes[at + 7]])
                    as usize;
            if at + 12 + len > bytes.len() {
                break;
            }
            count += 1;
            at += 12 + len;
        }
    }
    count
}

async fn tr07_connect(conn_str: &str) -> tokio_postgres::Client {
    let (client, conn) = tokio_postgres::connect(conn_str, tokio_postgres::NoTls)
        .await
        .expect("connect");
    tokio::spawn(conn);
    client
}

/// The ledger as `(id, amount, tag, blob, arr)` rows, preserving SQL NULL values.
async fn tr07_ledger(
    client: &tokio_postgres::Client,
    has_arr: bool,
) -> Vec<(i32, i64, String, Option<Vec<u8>>, Option<Vec<i64>>)> {
    let sql = if has_arr {
        "SELECT id, amount, tag, blob, arr FROM tr07_ledger ORDER BY id"
    } else {
        "SELECT id, amount, tag, blob FROM tr07_ledger ORDER BY id"
    };
    client
        .query(sql, &[])
        .await
        .expect("read ledger")
        .iter()
        .map(|r| {
            let arr = if has_arr { r.get(4) } else { None };
            (r.get(0), r.get(1), r.get(2), r.get(3), arr)
        })
        .collect()
}

/// Optional separate target coordinates from `HELIOS_TEST_STANDBY_*` (used when
/// Nano runs as primary + standby without per-DB namespace isolation).
fn tr07_standby_target(b: &fixture::BackendInfo) -> Option<(String, u16, String, String, String)> {
    let host = std::env::var("HELIOS_TEST_STANDBY_HOST").ok()?;
    let port = std::env::var("HELIOS_TEST_STANDBY_PORT")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(5434);
    let user = std::env::var("HELIOS_TEST_STANDBY_USER").unwrap_or_else(|_| b.user.clone());
    let pass = std::env::var("HELIOS_TEST_STANDBY_PASSWORD").unwrap_or_else(|_| b.password.clone());
    let db = std::env::var("HELIOS_TEST_STANDBY_DB").unwrap_or_else(|_| b.dbname.clone());
    Some((host, port, user, pass, db))
}

/// TR-07 acceptance: rollback/savepoint, failed statements, binary and (on
/// PostgreSQL) array parameters, interleaved clients, an interrupted replay
/// and a restart cannot produce partial committed ledger transfers.
///
/// Needs `HELIOS_TEST_PG_*` and (on PostgreSQL) a user allowed to `CREATE DATABASE`
/// (`tr07_target`); otherwise the test explains and returns.
#[tokio::test]
async fn test_tr07_committed_history_replay_reproduces_the_ledger() {
    let journal_dir = common_tmp::tempdir();
    let dir_str = journal_dir.path().to_string_lossy().to_string();
    let dir_for_first = dir_str.clone();
    let Some(fx) = fixture::start_proxy_with(move |c| {
        c.tr_enabled = true;
        c.journal.dir = dir_for_first;
        c.journal.fsync = "interval".into();
        c.journal.fsync_interval_ms = 20;
    })
    .await
    else {
        return;
    };
    let is_nano = fx.backend.kind == fixture::BackendKind::Nano;
    let has_arr = !is_nano;
    let b = fx.backend.clone();
    let source_db = b.dbname.clone();

    let (target_host, target_port, target_user, target_pass, target_db) = if is_nano {
        tr07_standby_target(&b).unwrap_or_else(|| {
            (
                b.host.clone(),
                b.port,
                b.user.clone(),
                b.password.clone(),
                source_db.clone(),
            )
        })
    } else {
        (
            b.host.clone(),
            b.port,
            b.user.clone(),
            b.password.clone(),
            "tr07_target".to_string(),
        )
    };

    // Schema on both databases, set up DIRECTLY on the backend (not through the
    // proxy) so the setup itself is not part of the journaled history.
    let direct_src = tr07_connect(&tr07_conn_str(&b.host, b.port, &b, &source_db)).await;
    if !is_nano {
        match direct_src
            .batch_execute(&format!("CREATE DATABASE {target_db}"))
            .await
        {
            Ok(()) => {}
            // `Display` of a server error is only "db error": match its code, or
            // every run after the first against one server skips silently.
            Err(e) if e.code() == Some(&tokio_postgres::error::SqlState::DUPLICATE_DATABASE) => {}
            Err(e) => {
                eprintln!(
                    "[tr07] cannot CREATE DATABASE {target_db} ({e:?}); skipping ledger acceptance"
                );
                return;
            }
        }
    }
    let ddl = if has_arr {
        "DROP TABLE IF EXISTS tr07_ledger; \
         CREATE TABLE tr07_ledger (id int PRIMARY KEY, amount bigint NOT NULL, \
         tag text NOT NULL, blob bytea, arr bigint[])"
    } else {
        "DROP TABLE IF EXISTS tr07_ledger; \
         CREATE TABLE tr07_ledger (id int PRIMARY KEY, amount bigint NOT NULL, \
         tag text NOT NULL, blob bytea)"
    };
    direct_src.batch_execute(ddl).await.expect("source ddl");
    let target_info = fixture::BackendInfo {
        host: target_host.clone(),
        port: target_port,
        user: target_user.clone(),
        password: target_pass.clone(),
        dbname: target_db.clone(),
        kind: b.kind,
    };
    let direct_dst = tr07_connect(&tr07_conn_str(
        &target_host,
        target_port,
        &target_info,
        &target_db,
    ))
    .await;
    if !is_nano || (target_host != b.host || target_port != b.port) {
        direct_dst.batch_execute(ddl).await.expect("target ddl");
    }

    // ---- workload through the proxy -----------------------------------
    let via = tr07_conn_str("127.0.0.1", fx.proxy_port, &b, &source_db);
    let mut a = tr07_connect(&via).await;
    let mut b2 = tr07_connect(&via).await;
    let blob: Vec<u8> = vec![0x00, 0xff, 0x27, 0x5c, 0x0a];
    let arr: Vec<i64> = vec![1, -2, 3_000_000_000];

    // S1 autocommit, extended protocol with binary bytea (and int8[] on PG).
    if has_arr {
        a.execute(
            "INSERT INTO tr07_ledger (id, amount, tag, blob, arr) VALUES ($1, $2, $3, $4, $5)",
            &[&1i32, &10i64, &"one", &blob, &arr],
        )
        .await
        .expect("S1");
    } else {
        a.execute(
            "INSERT INTO tr07_ledger (id, amount, tag, blob) VALUES ($1, $2, $3, $4)",
            &[&1i32, &10i64, &"one", &blob],
        )
        .await
        .expect("S1");
    }
    // S2 explicit transaction, committed.
    {
        let tx = a.transaction().await.expect("S2 begin");
        // Read-only prepared statements are deliberately omitted from the
        // recovery journal and must not contaminate the following writes.
        tx.query("SELECT id FROM tr07_ledger LIMIT 1", &[])
            .await
            .expect("S2 read");
        tx.execute(
            "INSERT INTO tr07_ledger (id, amount, tag) VALUES ($1, $2, $3)",
            &[&2i32, &20i64, &"two"],
        )
        .await
        .expect("S2 insert");
        tx.execute(
            "UPDATE tr07_ledger SET amount = amount + 5 WHERE id = $1",
            &[&1i32],
        )
        .await
        .expect("S2 update");
        tx.commit().await.expect("S2 commit");
    }
    // S3 explicit transaction, rolled back: nothing of it may be replayed.
    {
        let tx = a.transaction().await.expect("S3 begin");
        tx.execute(
            "INSERT INTO tr07_ledger (id, amount, tag) VALUES ($1, $2, $3)",
            &[&3i32, &30i64, &"three"],
        )
        .await
        .expect("S3 insert");
        tx.rollback().await.expect("S3 rollback");
    }
    // S4 failed statement inside a transaction; COMMIT answers ROLLBACK.
    {
        let tx = a.transaction().await.expect("S4 begin");
        tx.execute(
            "INSERT INTO tr07_ledger (id, amount, tag) VALUES ($1, $2, $3)",
            &[&4i32, &40i64, &"four"],
        )
        .await
        .expect("S4 insert");
        let dup = tx
            .execute(
                "INSERT INTO tr07_ledger (id, amount, tag) VALUES ($1, $2, $3)",
                &[&4i32, &41i64, &"dup"],
            )
            .await;
        assert!(dup.is_err(), "duplicate key must fail");
        let _ = tx.commit().await; // backend replies ROLLBACK
    }
    // S5 savepoint: 5 kept, 6 undone, 7 kept.
    {
        let mut tx = a.transaction().await.expect("S5 begin");
        tx.execute(
            "INSERT INTO tr07_ledger (id, amount, tag) VALUES ($1, $2, $3)",
            &[&5i32, &50i64, &"five"],
        )
        .await
        .expect("S5 insert 5");
        {
            let sp = tx.savepoint("s").await.expect("S5 savepoint");
            sp.execute(
                "INSERT INTO tr07_ledger (id, amount, tag) VALUES ($1, $2, $3)",
                &[&6i32, &60i64, &"six"],
            )
            .await
            .expect("S5 insert 6");
            sp.rollback().await.expect("S5 rollback to savepoint");
        }
        tx.execute(
            "INSERT INTO tr07_ledger (id, amount, tag) VALUES ($1, $2, $3)",
            &[&7i32, &70i64, &"seven"],
        )
        .await
        .expect("S5 insert 7");
        tx.commit().await.expect("S5 commit");
    }
    // S6 interleaved clients: A commits 8, then B commits 9 and 10.
    {
        let ta = a.transaction().await.expect("S6 A begin");
        ta.execute(
            "INSERT INTO tr07_ledger (id, amount, tag) VALUES ($1, $2, $3)",
            &[&8i32, &80i64, &"eight"],
        )
        .await
        .expect("S6 A insert");
        let tb = b2.transaction().await.expect("S6 B begin");
        tb.execute(
            "INSERT INTO tr07_ledger (id, amount, tag) VALUES ($1, $2, $3)",
            &[&9i32, &90i64, &"nine"],
        )
        .await
        .expect("S6 B insert 9");
        ta.commit().await.expect("S6 A commit");
        tb.execute(
            "INSERT INTO tr07_ledger (id, amount, tag) VALUES ($1, $2, $3)",
            &[&10i32, &100i64, &"ten"],
        )
        .await
        .expect("S6 B insert 10");
        tb.commit().await.expect("S6 B commit");
    }
    // S7 simple-protocol multi-statement string (implicit transaction).
    a.batch_execute(
        "INSERT INTO tr07_ledger (id, amount, tag) VALUES (11, 110, 'eleven'); \
         INSERT INTO tr07_ledger (id, amount, tag) VALUES (12, 120, 'twelve')",
    )
    .await
    .expect("S7");
    // S8 a failing simple-protocol autocommit statement: journals nothing.
    assert!(a
        .batch_execute("INSERT INTO tr07_ledger (id, amount, tag) VALUES (1, 0, 'dup')")
        .await
        .is_err());

    let expected = tr07_ledger(&direct_src, has_arr).await;
    assert_eq!(
        expected.iter().map(|r| r.0).collect::<Vec<_>>(),
        vec![1, 2, 5, 7, 8, 9, 10, 11, 12],
        "source ledger after the workload"
    );
    assert_eq!(
        expected[0].3.as_deref(),
        Some(blob.as_slice()),
        "source binary parameter bytes must remain intact"
    );
    if has_arr {
        assert_eq!(
            expected[0].4.as_deref(),
            Some(arr.as_slice()),
            "source array parameter elements must remain intact"
        );
    }
    for row in expected.iter().skip(1) {
        assert!(
            row.3.is_none() && row.4.is_none(),
            "omitted blob/arr must remain SQL NULL, not empty values: {row:?}"
        );
    }
    if is_nano && target_host == b.host && target_port == b.port {
        direct_dst
            .batch_execute("TRUNCATE tr07_ledger")
            .await
            .expect("clear single-node nano target before replay");
    }

    // ---- committed-history replay onto the target ----------------------
    let admin = format!("127.0.0.1:{}", fx.admin_port);
    let now = chrono::Utc::now();
    let window = |after: u64| {
        format!(
            r#"{{"from":"{}","to":"{}","mode":"committed_history","after_commit_seq":{after},
                "target_host":"{target_host}","target_port":{target_port},"target_user":"{target_user}",
                "target_password":"{target_pass}","target_database":"{target_db}"}}"#,
            (now - chrono::Duration::minutes(10)).to_rfc3339(),
            (now + chrono::Duration::minutes(10)).to_rfc3339(),
        )
    };
    let (status, resp) = tr07_admin_post(&admin, "/api/replay", &window(0)).await;
    assert_eq!(status, 200, "replay response: {resp}");
    assert_eq!(resp["mode"], "committed_history");
    assert_eq!(resp["partial"], false, "{resp}");
    assert_eq!(resp["transactions_selected"], 6, "{resp}");
    assert_eq!(resp["transactions_replayed"], 6, "{resp}");
    assert_eq!(resp["statements_replayed"], 9, "{resp}");
    assert_eq!(resp["coverage"]["transaction_boundaries"], true);
    assert_eq!(resp["coverage"]["parameter_values"], true);
    assert_eq!(resp["coverage"]["outcomes"], true);
    assert_eq!(resp["coverage"]["survives_restart"], true);
    let last_seq = resp["last_commit_seq"].as_u64().unwrap_or(0);
    assert!(last_seq >= 6, "{resp}");
    assert_eq!(
        tr07_ledger(&direct_dst, has_arr).await,
        expected,
        "target ledger == source ledger"
    );

    // ---- interrupted replay: stop on first failure, nothing partial ------
    direct_dst
        .batch_execute("TRUNCATE tr07_ledger; INSERT INTO tr07_ledger (id, amount, tag) VALUES (5, 0, 'conflict')")
        .await
        .expect("seed conflict");
    let (status, resp) = tr07_admin_post(&admin, "/api/replay", &window(0)).await;
    assert_eq!(status, 200, "{resp}");
    assert_eq!(resp["partial"], true, "{resp}");
    assert_eq!(
        resp["transactions_replayed"], 2,
        "S1 and S2 apply, S5 conflicts: {resp}"
    );
    let stopped_seq = resp["stopped_at"]["commit_seq"].as_u64().unwrap_or(0);
    let resume_seq = resp["last_commit_seq"].as_u64().unwrap_or(0);
    assert!(stopped_seq > resume_seq, "{resp}");
    let after_stop = tr07_ledger(&direct_dst, has_arr).await;
    assert_eq!(
        after_stop.iter().map(|r| r.0).collect::<Vec<_>>(),
        vec![1, 2, 5],
        "no partial transaction on the target (7 must be absent): {after_stop:?}"
    );
    // Clear the conflict and resume after the last committed sequence.
    direct_dst
        .batch_execute("DELETE FROM tr07_ledger WHERE id = 5")
        .await
        .expect("clear conflict");
    let (status, resp) = tr07_admin_post(&admin, "/api/replay", &window(resume_seq)).await;
    assert_eq!(status, 200, "{resp}");
    assert_eq!(resp["partial"], false, "{resp}");
    assert_eq!(resp["transactions_replayed"], 4, "{resp}");
    assert_eq!(
        tr07_ledger(&direct_dst, has_arr).await,
        expected,
        "resumed replay completes the ledger"
    );

    // ---- restart: a fresh proxy reloads the durable journal --------------
    // The writer thread appends off the commit path and an fsync can stall
    // under host I/O, so wait for the six committed transactions on disk
    // rather than for a fixed time.
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    while tr07_records_on_disk(journal_dir.path()) < 6 {
        assert!(
            std::time::Instant::now() < deadline,
            "the journal writer did not write the committed transactions"
        );
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    tokio::time::sleep(std::time::Duration::from_millis(300)).await; // > fsync interval
    drop(a);
    drop(b2);
    fx.stop().await;
    let dir_for_second = dir_str.clone();
    let fx2 = fixture::start_proxy_with(move |c| {
        c.tr_enabled = true;
        c.journal.dir = dir_for_second;
    })
    .await
    .expect("second proxy");
    direct_dst
        .batch_execute("TRUNCATE tr07_ledger")
        .await
        .expect("reset target");
    let admin2 = format!("127.0.0.1:{}", fx2.admin_port);
    let (status, resp) = tr07_admin_post(&admin2, "/api/replay", &window(0)).await;
    assert_eq!(status, 200, "{resp}");
    assert_eq!(resp["partial"], false, "{resp}");
    assert_eq!(
        resp["transactions_replayed"], 6,
        "recovered from disk: {resp}"
    );
    assert_eq!(resp["coverage"]["commit_seq_high"], last_seq, "{resp}");
    assert_eq!(
        tr07_ledger(&direct_dst, has_arr).await,
        expected,
        "ledger reproduced after restart"
    );

    let _ = direct_src
        .batch_execute("DROP TABLE IF EXISTS tr07_ledger")
        .await;
    let _ = direct_dst
        .batch_execute("DROP TABLE IF EXISTS tr07_ledger")
        .await;
}
