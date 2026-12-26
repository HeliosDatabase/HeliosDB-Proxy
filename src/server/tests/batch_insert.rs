//! Tenant-safe autocommit `INSERT` coalescing wire tests (`PX-W05` Part B):
//! multi-row coalescing, error/row-count fallback, `08007` unknown commit
//! outcome, shutdown drain flush, `PX-W07` multi-tenant isolation, 256-bit
//! SHA-256 session-settings isolation, and circuit-breaker leader accounting.
use super::scripted_pg::*;
use super::*;
use crate::batch::{CoalescerStats, FallbackReason, FlushTrigger};

fn batch_config(backend: SocketAddr, tweak: impl FnOnce(&mut ProxyConfig)) -> ProxyConfig {
    let mut config = single_node_config(backend);
    config.batch.enabled = true;
    config.batch.tables = vec!["public.events".into()];
    config.batch.max_rows = 3;
    config.batch.max_wait_ms = 5_000;
    tweak(&mut config);
    config
}

async fn three_clients(server: &ProxyServer, config: &ProxyConfig) -> Vec<PgClient> {
    let mut clients = Vec::new();
    for _ in 0..3 {
        clients.push(PgClient::connect(server, config).await);
    }
    clients
}

fn stats(server: &ProxyServer) -> CoalescerStats {
    server.state.batcher.as_ref().expect("batching on").stats()
}

#[tokio::test]
async fn concurrent_inserts_run_as_one_combined_insert() {
    let backend = ScriptedPg::start().await;
    let config = batch_config(backend.addr, |_| {});
    let server = ProxyServer::new(config.clone()).unwrap();
    let mut clients = three_clients(&server, &config).await;
    for (i, c) in clients.iter_mut().enumerate() {
        c.send(&format!(
            "INSERT INTO public.events (id, v) VALUES ({i}, 'row {i}')"
        ))
        .await;
    }
    for c in &mut clients {
        let reply = c.reply().await;
        assert_eq!(tag_of(&reply).as_deref(), Some("INSERT 0 1"), "{reply:?}");
        assert_eq!(ready_status(&reply), b'I');
        assert_eq!(sqlstate_of(&reply), None);
    }
    let queries = backend.queries();
    let combined: Vec<&String> = queries.iter().filter(|q| q.starts_with("BEGIN;")).collect();
    assert_eq!(combined.len(), 1, "{queries:?}");
    let combined = combined[0];
    assert!(
        combined.starts_with("BEGIN;INSERT INTO \"public\".\"events\" (\"id\", \"v\") VALUES "),
        "{combined}"
    );
    for i in 0..3 {
        assert!(
            combined.contains(&format!("({i}, 'row {i}')")),
            "{combined}"
        );
    }
    assert_eq!(backend.count("COMMIT"), 1);
    assert_eq!(
        queries.iter().filter(|q| q.starts_with("INSERT")).count(),
        0,
        "{queries:?}"
    );
    let s = stats(&server);
    assert_eq!(s.committed, 1);
    assert_eq!(s.coalesced, 3);
    assert_eq!(s.members, 3);
    assert_eq!(s.flushes[FlushTrigger::Rows as usize], 1);
    let again = clients[0].query("SELECT 1").await;
    assert_eq!(ready_status(&again), b'I');
}

/// `PX-W07` Tenant Isolation: concurrent INSERTs from Tenant A (`acme`) and
/// Tenant B (`globex`) NEVER share a coalesced batch, even with identical
/// `(node, user, database, table, columns)`!
#[cfg(feature = "multi-tenancy")]
#[tokio::test]
async fn multi_tenant_inserts_never_share_a_coalesced_batch() {
    let backend = ScriptedPg::start().await;
    let config = batch_config(backend.addr, |c| {
        c.batch.max_rows = 2;
        c.batch.max_wait_ms = 80;
        c.multi_tenancy.enabled = true;
        c.multi_tenancy.identify_by = "tenant_id".into();
        c.multi_tenancy.tenants = vec!["acme".into(), "globex".into()];
    });
    let server = ProxyServer::new(config.clone()).unwrap();
    let mut acme1 = PgClient::connect_with_params(
        &server,
        &config,
        &[("user", "app"), ("database", "app"), ("tenant_id", "acme")],
    )
    .await;
    let mut globex1 = PgClient::connect_with_params(
        &server,
        &config,
        &[
            ("user", "app"),
            ("database", "app"),
            ("tenant_id", "globex"),
        ],
    )
    .await;
    let mut acme2 = PgClient::connect_with_params(
        &server,
        &config,
        &[("user", "app"), ("database", "app"), ("tenant_id", "acme")],
    )
    .await;
    let mut globex2 = PgClient::connect_with_params(
        &server,
        &config,
        &[
            ("user", "app"),
            ("database", "app"),
            ("tenant_id", "globex"),
        ],
    )
    .await;

    // Interleave acme1 + globex1 + acme2 + globex2: acme1+acme2 coalesce into
    // one batch, globex1+globex2 coalesce into a separate batch — never mixed!
    acme1
        .send("INSERT INTO public.events (id, v) VALUES (1, 'acme-1')")
        .await;
    globex1
        .send("INSERT INTO public.events (id, v) VALUES (2, 'globex-1')")
        .await;
    acme2
        .send("INSERT INTO public.events (id, v) VALUES (3, 'acme-2')")
        .await;
    globex2
        .send("INSERT INTO public.events (id, v) VALUES (4, 'globex-2')")
        .await;

    for c in [&mut acme1, &mut globex1, &mut acme2, &mut globex2] {
        let r = c.reply().await;
        assert_eq!(tag_of(&r).as_deref(), Some("INSERT 0 1"));
    }

    let queries = backend.queries();
    let combined: Vec<&String> = queries.iter().filter(|q| q.starts_with("BEGIN;")).collect();
    assert_eq!(
        combined.len(),
        2,
        "expected 2 tenant-isolated batches: {queries:?}"
    );
    for batch_sql in combined {
        let has_acme = batch_sql.contains("acme-");
        let has_globex = batch_sql.contains("globex-");
        assert!(
            has_acme ^ has_globex,
            "tenant rows mixed in a single coalesced INSERT: {batch_sql}"
        );
    }
}

/// 256-bit SHA-256 settings digest isolation: sessions with distinct session
/// `SET`s (`TimeZone`) never coalesce together.
#[tokio::test]
async fn distinct_session_gucs_never_share_a_coalesced_batch() {
    let backend = ScriptedPg::start().await;
    let config = batch_config(backend.addr, |c| {
        c.batch.max_rows = 2;
        c.batch.max_wait_ms = 60;
    });
    let server = ProxyServer::new(config.clone()).unwrap();
    let mut a = PgClient::connect(&server, &config).await;
    let mut b = PgClient::connect(&server, &config).await;
    assert_eq!(
        tag_of(&a.query("SET TimeZone = 'UTC'").await).as_deref(),
        Some("SET")
    );
    assert_eq!(
        tag_of(&b.query("SET TimeZone = 'America/New_York'").await).as_deref(),
        Some("SET")
    );
    backend.clear_log();

    a.send("INSERT INTO public.events (id) VALUES (10)").await;
    b.send("INSERT INTO public.events (id) VALUES (20)").await;
    assert_eq!(tag_of(&a.reply().await).as_deref(), Some("INSERT 0 1"));
    assert_eq!(tag_of(&b.reply().await).as_deref(), Some("INSERT 0 1"));
    assert_eq!(
        backend.count("BEGIN;INSERT"),
        0,
        "distinct TimeZone sessions must not share a batch: {:?}",
        backend.queries()
    );
}

#[tokio::test]
async fn a_bad_row_fails_only_its_own_client() {
    let backend = ScriptedPg::start().await;
    let config = batch_config(backend.addr, |_| {});
    let server = ProxyServer::new(config.clone()).unwrap();
    let mut clients = three_clients(&server, &config).await;
    let values = ["'ok 0'", "'bad'", "'ok 2'"];
    for (c, v) in clients.iter_mut().zip(values) {
        c.send(&format!("INSERT INTO public.events (v) VALUES ({v})"))
            .await;
    }
    for (c, v) in clients.iter_mut().zip(values) {
        let reply = c.reply().await;
        assert_eq!(ready_status(&reply), b'I');
        if v == "'bad'" {
            assert_eq!(sqlstate_of(&reply).as_deref(), Some("23505"), "{reply:?}");
        } else {
            assert_eq!(tag_of(&reply).as_deref(), Some("INSERT 0 1"), "{reply:?}");
        }
    }
    assert_eq!(backend.count("BEGIN;INSERT"), 1);
    assert_eq!(backend.count("ROLLBACK"), 1);
    assert_eq!(backend.count("COMMIT"), 0);
    for v in values {
        assert_eq!(
            backend.count(&format!("INSERT INTO public.events (v) VALUES ({v})")),
            1
        );
    }
    let s = stats(&server);
    assert_eq!(s.committed, 0);
    assert_eq!(s.fallbacks[FallbackReason::Error as usize], 3);
}

#[tokio::test]
async fn a_row_count_mismatch_falls_back() {
    let backend = ScriptedPg::start().await;
    backend.ctl.short_count.store(true, Ordering::Relaxed);
    let config = batch_config(backend.addr, |_| {});
    let server = ProxyServer::new(config.clone()).unwrap();
    let mut clients = three_clients(&server, &config).await;
    for (i, c) in clients.iter_mut().enumerate() {
        c.send(&format!("INSERT INTO public.events (id) VALUES ({i})"))
            .await;
    }
    for c in &mut clients {
        let reply = c.reply().await;
        assert_eq!(tag_of(&reply).as_deref(), Some("INSERT 0 1"), "{reply:?}");
    }
    assert_eq!(backend.count("ROLLBACK"), 1);
    assert_eq!(backend.count("COMMIT"), 0);
    assert_eq!(
        backend
            .queries()
            .iter()
            .filter(|q| q.starts_with("INSERT INTO public.events"))
            .count(),
        3
    );
    assert_eq!(
        stats(&server).fallbacks[FallbackReason::RowCount as usize],
        3
    );
}

#[tokio::test]
async fn inserts_inside_a_transaction_are_never_batched() {
    let backend = ScriptedPg::start().await;
    let config = batch_config(backend.addr, |_| {});
    let server = ProxyServer::new(config.clone()).unwrap();
    let mut c = PgClient::connect(&server, &config).await;
    assert_eq!(ready_status(&c.query("BEGIN").await), b'T');
    let started = std::time::Instant::now();
    let reply = c.query("INSERT INTO public.events (id) VALUES (1)").await;
    assert!(started.elapsed() < Duration::from_secs(2), "it waited");
    assert_eq!(tag_of(&reply).as_deref(), Some("INSERT 0 1"));
    assert_eq!(ready_status(&reply), b'T');
    assert_eq!(ready_status(&c.query("COMMIT").await), b'I');
    assert_eq!(
        backend.count("INSERT INTO public.events (id) VALUES (1)"),
        1
    );
    assert_eq!(stats(&server).members, 0);
}

#[tokio::test]
async fn a_lone_insert_is_flushed_by_its_timer() {
    let backend = ScriptedPg::start().await;
    let config = batch_config(backend.addr, |c| {
        c.batch.max_rows = 100;
        c.batch.max_wait_ms = 50;
    });
    let server = ProxyServer::new(config.clone()).unwrap();
    let mut c = PgClient::connect(&server, &config).await;
    let started = std::time::Instant::now();
    let reply = c.query("INSERT INTO public.events (id) VALUES (7)").await;
    assert!(started.elapsed() >= Duration::from_millis(50));
    assert_eq!(tag_of(&reply).as_deref(), Some("INSERT 0 1"));
    assert_eq!(backend.count("BEGIN"), 0);
    assert_eq!(
        backend.count("INSERT INTO public.events (id) VALUES (7)"),
        1
    );
    let s = stats(&server);
    assert_eq!(s.flushes[FlushTrigger::Timer as usize], 1);
    assert_eq!(s.fallbacks[FallbackReason::Single as usize], 1);
}

#[tokio::test]
async fn different_shapes_are_never_merged() {
    let backend = ScriptedPg::start().await;
    let config = batch_config(backend.addr, |c| {
        c.batch.max_rows = 2;
        c.batch.max_wait_ms = 500;
    });
    let server = ProxyServer::new(config.clone()).unwrap();
    let mut a = PgClient::connect(&server, &config).await;
    let mut b = PgClient::connect(&server, &config).await;
    a.send("INSERT INTO public.events (id, v) VALUES (1, 'a')")
        .await;
    b.send("INSERT INTO public.events (v, id) VALUES ('b', 2)")
        .await;
    assert_eq!(tag_of(&a.reply().await).as_deref(), Some("INSERT 0 1"));
    assert_eq!(tag_of(&b.reply().await).as_deref(), Some("INSERT 0 1"));
    assert_eq!(backend.count("BEGIN"), 0, "{:?}", backend.queries());
    let started = std::time::Instant::now();
    a.query("INSERT INTO public.other (id) VALUES (1)").await;
    a.query("INSERT INTO public.events (id) VALUES (1) RETURNING id")
        .await;
    assert!(started.elapsed() < Duration::from_millis(400), "it waited");
    let s = stats(&server);
    assert_eq!(s.members, 2);
    assert_eq!(s.fallbacks[FallbackReason::Single as usize], 2);
}

#[tokio::test]
async fn an_unknown_commit_outcome_answers_08007_and_retries_nothing() {
    let backend = ScriptedPg::start().await;
    backend.ctl.drop_on_commit.store(true, Ordering::Relaxed);
    let config = batch_config(backend.addr, |c| {
        c.write_timeout_secs = 1;
    });
    let server = ProxyServer::new(config.clone()).unwrap();
    let mut clients = three_clients(&server, &config).await;
    for (i, c) in clients.iter_mut().enumerate() {
        c.send(&format!("INSERT INTO public.events (id) VALUES ({i})"))
            .await;
    }
    for c in &mut clients {
        let reply = c.reply().await;
        assert_eq!(sqlstate_of(&reply).as_deref(), Some("08007"), "{reply:?}");
    }
    assert_eq!(backend.count("BEGIN;INSERT"), 1);
    assert_eq!(backend.count("COMMIT"), 1);
    assert_eq!(
        backend
            .queries()
            .iter()
            .filter(|q| q.starts_with("INSERT"))
            .count(),
        0,
        "nothing was retried: {:?}",
        backend.queries()
    );
    assert_eq!(stats(&server).unknown_outcome, 3);
}

#[tokio::test]
async fn the_drain_flushes_an_open_batch() {
    let backend = ScriptedPg::start().await;
    let config = batch_config(backend.addr, |c| {
        c.batch.max_rows = 100;
        c.batch.max_wait_ms = 60_000;
    });
    let server = ProxyServer::new(config.clone()).unwrap();
    let mut c = PgClient::connect(&server, &config).await;
    c.send("INSERT INTO public.events (id) VALUES (9)").await;
    let batcher = server.state.batcher.clone().unwrap();
    until("the batch to open", || batcher.open_batches() == 1).await;
    let started = std::time::Instant::now();
    ProxyServer::begin_drain(&server.state);
    let reply = c.reply().await;
    assert!(started.elapsed() < Duration::from_secs(5));
    assert_eq!(tag_of(&reply).as_deref(), Some("INSERT 0 1"));
    assert_eq!(batcher.stats().flushes[FlushTrigger::Drain as usize], 1);
    assert_eq!(batcher.open_batches(), 0);
}

#[test]
fn batch_eligibility_requires_tracked_known_settings() {
    let mut tr = TrSession::new(crate::config::TrMode::None);
    let insert = Some("INSERT INTO public.events (id) VALUES (1)");
    assert!(!ProxyServer::batch_eligible_of(&tr, true, insert));
    tr.track_gucs = true;
    assert!(ProxyServer::batch_eligible_of(&tr, true, insert));
    assert!(!ProxyServer::batch_eligible_of(&tr, false, insert));
    assert!(!ProxyServer::batch_eligible_of(&tr, true, Some("SELECT 1")));
    tr.gucs_unknown = true;
    assert!(!ProxyServer::batch_eligible_of(&tr, true, insert));
    tr.gucs_unknown = false;
    tr.guc_cap_hit = true;
    assert!(!ProxyServer::batch_eligible_of(&tr, true, insert));
}
