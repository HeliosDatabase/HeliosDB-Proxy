//! Differentiator `D1` (`PX-S02` Causal LSN Read-Your-Writes & Cross-Proxy
//! Causal Tokens) and Differentiator `D2` (Transaction-Mode Session GUC & RLS
//! Context Multiplexing over `max_connections = 1`) end-to-end tests.
use super::scripted_pg::*;
use super::*;
use crate::config::StandbyReads;

fn set_cluster_lsns(
    server: &ProxyServer,
    primary: &str,
    primary_lsn: Option<u64>,
    standbys: &[(&str, Option<u64>)],
) {
    let mut map = (*server.state.health.load_full()).clone();
    if let Some(nh) = map.get_mut(primary) {
        nh.primary_lsn = primary_lsn;
    }
    for &(addr, r_lsn) in standbys {
        if let Some(nh) = map.get_mut(addr) {
            nh.replay_lsn = r_lsn;
            nh.replication_lag_bytes = primary_lsn.zip(r_lsn).map(|(p, r)| p.saturating_sub(r));
        }
    }
    if let Some(p) = primary_lsn {
        server
            .state
            .latest_primary_lsn
            .fetch_max(p, Ordering::AcqRel);
    }
    server.state.health.store(Arc::new(map));
    ProxyServer::publish_routing(&server.state);
}

/// `D1`: When a session writes on the primary (`primary_lsn = 0/2000`),
/// 1) A standby with `replay_lsn >= 0/2000` serves reads **immediately** even
///    while inside a 60-second `read_your_writes_ms` / `ryw_window_ms`!
/// 2) A standby with `replay_lsn < 0/2000` is **excluded even AFTER
///    `read_your_writes_ms` / `ryw_window_ms` expires**, routing reads to the
///    primary until `replay_lsn` catches up!
#[tokio::test]
async fn d1_causal_lsn_allows_caught_up_standby_immediately_and_excludes_lagging_past_window() {
    let primary = ScriptedPg::start().await;
    let standby = ScriptedPg::start().await;

    let mut cfg = test_config();
    cfg.nodes.clear();
    cfg.add_node(&primary.addr.to_string(), "primary").unwrap();
    cfg.add_node(&standby.addr.to_string(), "standby").unwrap();
    cfg.load_balancer.standby_reads = StandbyReads::Async;
    // Huge 60-second RYW window — causal LSN must bypass the wait as soon as
    // `standby.replay_lsn >= required_min_lsn`!
    cfg.load_balancer.read_your_writes_ms = 60_000;
    #[cfg(feature = "lag-routing")]
    {
        cfg.lag_routing.enabled = true;
        cfg.lag_routing.ryw_window_ms = 60_000;
        cfg.lag_routing.causal_lsn = true;
    }

    let server = ProxyServer::new(cfg.clone()).unwrap();
    let p_addr = primary.addr.to_string();
    let s_addr = standby.addr.to_string();

    // Primary at LSN 0x2000, standby already caught up at 0x2000.
    set_cluster_lsns(&server, &p_addr, Some(0x2000), &[(&s_addr, Some(0x2000))]);

    let mut client = PgClient::connect(&server, &cfg).await;
    // Execute write on primary -> advances session.required_min_lsn to 0x2000.
    assert_eq!(
        tag_of(&client.query("INSERT INTO items VALUES (1)").await).as_deref(),
        Some("INSERT 0 1")
    );
    assert_eq!(primary.count("INSERT INTO items VALUES (1)"), 1);

    // Immediate read (0ms elapsed, well inside 60s RYW window!): standby has
    // replay_lsn = 0x2000 >= 0x2000, so it serves the read immediately!
    assert_eq!(
        tag_of(&client.query("SELECT id FROM items WHERE id = 1").await).as_deref(),
        Some("SELECT 1")
    );
    assert_eq!(
        standby.count("SELECT id FROM items WHERE id = 1"),
        1,
        "caught-up standby must serve read immediately without waiting 60s RYW window"
    );

    // Now test the converse: short 1ms RYW window, primary advances to 0x5000,
    // standby lags at 0x4000, and 15ms elapses (past the 1ms time window!).
    let mut short_cfg = cfg.clone();
    short_cfg.load_balancer.read_your_writes_ms = 1;
    #[cfg(feature = "lag-routing")]
    {
        short_cfg.lag_routing.ryw_window_ms = 1;
    }
    let server2 = ProxyServer::new(short_cfg.clone()).unwrap();
    set_cluster_lsns(&server2, &p_addr, Some(0x5000), &[(&s_addr, Some(0x4000))]);
    primary.clear_log();
    standby.clear_log();

    let mut client2 = PgClient::connect(&server2, &short_cfg).await;
    assert_eq!(
        tag_of(&client2.query("INSERT INTO items VALUES (2)").await).as_deref(),
        Some("INSERT 0 1")
    );
    tokio::time::sleep(Duration::from_millis(15)).await;

    // Even AFTER the 1ms RYW timer expired, standby (0x4000 < 0x5000) MUST be
    // excluded so the client never observes stale state!
    assert_eq!(
        tag_of(&client2.query("SELECT id FROM items WHERE id = 2").await).as_deref(),
        Some("SELECT 1")
    );
    assert_eq!(
        standby.count("SELECT id FROM items WHERE id = 2"),
        0,
        "lagging standby must be excluded even after ryw_window_ms expires"
    );
    assert_eq!(
        primary.count("SELECT id FROM items WHERE id = 2"),
        1,
        "primary must serve read while standby replay_lsn < required_min_lsn"
    );

    // Once standby catches up to 0x5000, the very next read routes to standby!
    set_cluster_lsns(&server2, &p_addr, Some(0x5000), &[(&s_addr, Some(0x5000))]);
    assert_eq!(
        tag_of(&client2.query("SELECT id FROM items WHERE id = 2").await).as_deref(),
        Some("SELECT 1")
    );
    assert_eq!(standby.count("SELECT id FROM items WHERE id = 2"), 1);
}

/// `D1`: Cross-proxy causal tokens via `/*helios:min_lsn=0/16B3748*/` SQL hint,
/// `SET helios.min_lsn = '0/16B3748'` session GUC, and gateway `X-Helios-Min-LSN`
/// / `X-Helios-Commit-LSN` headers.
#[tokio::test]
async fn d1_cross_proxy_sql_hint_session_set_and_gateway_causal_headers() {
    let primary = ScriptedPg::start().await;
    let standby_lag = ScriptedPg::start().await;
    let standby_ok = ScriptedPg::start().await;

    let mut cfg = test_config();
    cfg.nodes.clear();
    cfg.add_node(&primary.addr.to_string(), "primary").unwrap();
    cfg.add_node(&standby_lag.addr.to_string(), "standby")
        .unwrap();
    cfg.add_node(&standby_ok.addr.to_string(), "standby")
        .unwrap();
    cfg.load_balancer.standby_reads = StandbyReads::Async;
    cfg.routing_hints.enabled = true;
    cfg.lag_routing.causal_token_secret = Some("s3cr3t-key".into());

    let server = ProxyServer::new(cfg.clone()).unwrap();
    let p_addr = primary.addr.to_string();
    let lag_addr = standby_lag.addr.to_string();
    let ok_addr = standby_ok.addr.to_string();

    let target_lsn = crate::lsn::parse_pg_lsn("0/16B3748").unwrap();
    set_cluster_lsns(
        &server,
        &p_addr,
        Some(target_lsn + 0x100),
        &[
            (&lag_addr, Some(target_lsn - 1)),
            (&ok_addr, Some(target_lsn + 0x10)),
        ],
    );

    // 1. Session setting `SET helios.min_lsn = '0/16B3748'` routes fresh client's
    //    reads away from `standby_lag` onto `standby_ok`!
    let mut c_set = PgClient::connect(&server, &cfg).await;
    assert_eq!(
        tag_of(&c_set.query("SET helios.min_lsn = '0/16B3748'").await).as_deref(),
        Some("SET")
    );
    for _ in 0..4 {
        assert_eq!(
            tag_of(&c_set.query("SELECT id FROM items").await).as_deref(),
            Some("SELECT 1")
        );
    }
    assert_eq!(
        standby_lag.count("SELECT id FROM items"),
        0,
        "lagging standby must never receive reads after SET helios.min_lsn"
    );
    assert_eq!(standby_ok.count("SELECT id FROM items"), 4);

    // 2. SQL comment hint `/*helios:min_lsn=0/16B3748*/` on a brand-new session!
    #[cfg(feature = "routing-hints")]
    {
        standby_ok.clear_log();
        let mut c_hint = PgClient::connect(&server, &cfg).await;
        for _ in 0..4 {
            assert_eq!(
                tag_of(
                    &c_hint
                        .query("/*helios:min_lsn=0/16B3748*/ SELECT name FROM items")
                        .await
                )
                .as_deref(),
                Some("SELECT 1")
            );
        }
        assert_eq!(standby_lag.count("SELECT name FROM items"), 0);
        assert_eq!(standby_ok.count("SELECT name FROM items"), 4);

        // Standalone signed `/*helios:resume_token=...*/` SQL comment hint (sole hint)
        // must strip cleanly, enforce causal LSN routing, and fail closed on tampering.
        standby_lag.clear_log();
        standby_ok.clear_log();
        let solo_tok = crate::lsn::ResumeToken::new(target_lsn + 0x08, "appdb".into())
            .encode(Some("s3cr3t-key"));
        for _ in 0..2 {
            assert_eq!(
                tag_of(
                    &c_hint
                        .query(&format!(
                            "/*helios:resume_token={solo_tok}*/ SELECT title FROM items"
                        ))
                        .await
                )
                .as_deref(),
                Some("SELECT 1")
            );
        }
        assert_eq!(standby_lag.count("SELECT title FROM items"), 0);
        assert_eq!(standby_ok.count("SELECT title FROM items"), 2);
        assert!(
            tag_of(
                &c_hint
                    .query(&format!(
                        "/*helios:resume_token={solo_tok}bad*/ SELECT title FROM items"
                    ))
                    .await
            )
            .is_none(),
            "tampered standalone resume_token hint must fail closed"
        );
    }

    // 3. Gateway headers: `X-Helios-Commit-LSN` + HMAC-verified `X-Helios-Min-LSN`!
    let policy = server.gateway_policy();
    let commit_hdr = policy
        .commit_lsn_header_value()
        .expect("primary LSN watermark is known");
    assert!(
        commit_hdr
            .split_once('.')
            .is_some_and(|(lsn_part, mac_part)| lsn_part == "0/16B3848" && mac_part.len() == 64),
        "configured causal_token_secret must HMAC-sign X-Helios-Commit-LSN: {commit_hdr}"
    );
    assert_eq!(
        policy
            .request_min_lsn(|h| (h == crate::gateway_policy::MIN_LSN_HEADER).then_some(&commit_hdr))
            .unwrap(),
        Some(target_lsn + 0x100)
    );
    let resume_tok =
        crate::lsn::ResumeToken::new(target_lsn + 0x100, "appdb".into()).encode(Some("s3cr3t-key"));
    assert_eq!(
        policy
            .request_min_lsn(|h| {
                (h == crate::gateway_policy::RESUME_TOKEN_HEADER).then_some(resume_tok.as_str())
            })
            .unwrap(),
        Some(target_lsn + 0x100)
    );
    assert!(
        policy
            .request_min_lsn(|h| {
                (h == crate::gateway_policy::MIN_LSN_HEADER).then_some(
                    "0/16B3848.0000000000000000000000000000000000000000000000000000000000000000",
                )
            })
            .is_err(),
        "forged HMAC must be rejected"
    );
    assert!(
        policy
            .request_min_lsn(|h| (h == crate::gateway_policy::MIN_LSN_HEADER).then_some("0/16B3748"))
            .is_err(),
        "unsigned header must be rejected when causal_token_secret is set"
    );
    assert!(
        policy
            .request_min_lsn(
                |h| (h == crate::gateway_policy::MIN_LSN_HEADER).then_some("not-an-lsn")
            )
            .is_err(),
        "malformed header must be rejected with 400"
    );
}

/// `D2`: Transaction-Mode Session GUC & RLS Context Multiplexing ("Zero Pooling Tax").
///
/// Two concurrent clients (`acme` and `globex`) plus a third same-tenant client
/// (`acme2`) multiplex over **1 single backend connection** (`max_connections = 1`,
/// `mode = "transaction"`):
/// - Each client sets `SET app.current_tenant = 'acme'` vs `'globex'` (and `SET TIME ZONE`).
/// - Across interleaved autocommit queries and `BEGIN`..`COMMIT` transactions,
///   every client observes its exact `current_setting('app.current_tenant')`
///   without leaking or connection pinning!
/// - Back-to-back checkouts by the same tenant (and across `acme` -> `acme2`)
///   reuse the parked connection with **0 `RESET ALL`, 0 `DISCARD ALL`, and 0 `SET` RTTs**!
#[cfg(feature = "pool-modes")]
#[tokio::test]
async fn d2_transaction_mode_guc_rls_multiplexing_over_single_backend_connection() {
    let backend = ScriptedPg::start().await;
    backend.ctl.max_conns.store(1, Ordering::Release);

    let mut cfg = single_node_config(backend.addr);
    cfg.pool.max_connections = 1;
    cfg.pool_mode.mode = crate::config::PoolingMode::Transaction;
    cfg.pool_mode.multiplex_session_settings = true;

    let server = ProxyServer::new(cfg.clone()).unwrap();
    let pool = server
        .state
        .backend_pool
        .clone()
        .expect("transaction pooling active");

    // Connect Client A ('acme') and set its RLS tenant GUC; it parks the 1 backend slot!
    let mut acme = PgClient::connect(&server, &cfg).await;
    assert_eq!(
        tag_of(&acme.query("SET app.current_tenant = 'acme'").await).as_deref(),
        Some("SET")
    );
    until("acme's connection parked", || pool.idle_count() == 1).await;

    // Connect Client B ('globex') under strict `max_connections = 1` and set 'globex'.
    let mut globex = PgClient::connect(&server, &cfg).await;
    assert_eq!(
        tag_of(&globex.query("SET app.current_tenant = 'globex'").await).as_deref(),
        Some("SET")
    );
    until("globex's connection parked", || pool.idle_count() == 1).await;

    // Connect Client A2 (second 'acme' worker) and set identical 'acme' GUC!
    let mut acme2 = PgClient::connect(&server, &cfg).await;
    assert_eq!(
        tag_of(&acme2.query("SET app.current_tenant = 'acme'").await).as_deref(),
        Some("SET")
    );
    until("acme2's connection parked", || pool.idle_count() == 1).await;

    let accepted_after_handshakes = backend.ctl.accepted.load(Ordering::Acquire);
    backend.clear_log();

    // 1. `acme` runs an explicit transaction RIGHT AFTER `acme2` parked `H('acme')`:
    //    `checkout_conn_matching` finds exact `guc_digest` match -> ZERO `RESET`/`SET`!
    assert_eq!(ready_status(&acme.query("BEGIN").await), b'T');
    let r = acme
        .query("SELECT current_setting('app.current_tenant')")
        .await;
    assert_eq!(first_row_text(&r).as_deref(), Some("acme"));
    assert_eq!(ready_status(&acme.query("COMMIT").await), b'I');
    until("connection re-parked", || pool.idle_count() == 1).await;

    assert_eq!(
        backend.count("RESET"),
        0,
        "matching tenant checkout must send 0 RESET queries: {:?}",
        backend.queries()
    );
    assert_eq!(
        backend.count("DISCARD"),
        0,
        "matching tenant park must send 0 DISCARD queries: {:?}",
        backend.queries()
    );
    assert_eq!(
        backend.count("SET app.current_tenant"),
        0,
        "matching tenant checkout must send 0 SET queries: {:?}",
        backend.queries()
    );

    // 2. Interleave `globex` -> `acme` -> `globex` -> `acme2` -> `acme` over that
    //    ONE single backend connection!
    for round in 0..3 {
        // globex explicit transaction
        assert_eq!(ready_status(&globex.query("BEGIN").await), b'T');
        let rg = globex
            .query("SELECT current_setting('app.current_tenant')")
            .await;
        assert_eq!(
            first_row_text(&rg).as_deref(),
            Some("globex"),
            "round {round}: globex must see 'globex'"
        );
        assert_eq!(ready_status(&globex.query("COMMIT").await), b'I');

        // globex second back-to-back autocommit read (0 RESET / 0 SET!)
        backend.clear_log();
        let rg2 = globex
            .query("SELECT current_setting('app.current_tenant')")
            .await;
        assert_eq!(first_row_text(&rg2).as_deref(), Some("globex"));
        assert_eq!(
            backend.count("SET app.current_tenant"),
            0,
            "back-to-back globex tx must pay 0 SET RTTs"
        );

        // acme autocommit read + acme2 transaction (acme switches from globex, then acme2 pays 0 RTTs!)
        let ra = acme
            .query("SELECT current_setting('app.current_tenant')")
            .await;
        assert_eq!(
            first_row_text(&ra).as_deref(),
            Some("acme"),
            "round {round}: acme must see 'acme'"
        );
        until("acme parked", || pool.idle_count() == 1).await;

        backend.clear_log();
        assert_eq!(ready_status(&acme2.query("BEGIN").await), b'T');
        let ra2 = acme2
            .query("SELECT current_setting('app.current_tenant')")
            .await;
        assert_eq!(
            first_row_text(&ra2).as_deref(),
            Some("acme"),
            "round {round}: acme2 must reuse acme's parked GUC context"
        );
        assert_eq!(ready_status(&acme2.query("COMMIT").await), b'I');
        assert_eq!(
            backend.count("SET app.current_tenant"),
            0,
            "acme2 reusing acme's parked connection must pay 0 SET RTTs"
        );
    }

    // 3. Verify a rolled-back `SET` inside a transaction does NOT leak into the session or pool!
    assert_eq!(ready_status(&acme.query("BEGIN").await), b'T');
    assert_eq!(
        tag_of(&acme.query("SET app.current_tenant = 'intruder'").await).as_deref(),
        Some("SET")
    );
    assert_eq!(ready_status(&acme.query("ROLLBACK").await), b'I');
    let after_rb = acme
        .query("SELECT current_setting('app.current_tenant')")
        .await;
    assert_eq!(
        first_row_text(&after_rb).as_deref(),
        Some("acme"),
        "rolled-back transactional SET must never pollute session or pooled GUC state"
    );

    // Zero additional TCP connections were ever opened during all interleaved multiplexing!
    assert_eq!(
        backend.ctl.accepted.load(Ordering::Acquire),
        accepted_after_handshakes,
        "all interleaved transactions must multiplex over the single pooled connection"
    );
}
