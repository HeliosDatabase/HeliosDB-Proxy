//! Forced routing targets (a `node=` hint, a route plugin's node, schema
//! routing's analytics node) resolve only to configured nodes: an address a
//! client supplies is refused (42704) and never dialed.
use super::*;

#[cfg(feature = "routing-hints")]
#[tokio::test]
async fn a_hint_naming_an_unconfigured_address_is_refused_not_dialed() {
    // A listener nobody configured: the proxy must never connect to it.
    let stranger = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let stranger_addr = stranger.local_addr().unwrap().to_string();
    let standby = FakeBackend::start(None).await;
    let standby_addr = standby.addr.to_string();
    let h = Harness::new(0, None, |c| {
        c.routing_hints.enabled = true;
        c.add_node(&standby_addr, "standby").unwrap();
        c.nodes.last_mut().unwrap().name = Some("pg-standby".into());
    })
    .await;
    let mut a = h.connect("acme").await;

    let hinted = format!("/*helios:node={stranger_addr}*/ select 1");
    assert_refused(&a.query(&hinted).await, "42704", "not a configured node");
    a.send(&[cycle(&hinted), sync()].concat()).await;
    assert_refused(&a.until_ready().await, "42704", "not a configured node");
    let dialed = tokio::time::timeout(Duration::from_millis(200), stranger.accept()).await;
    assert!(
        dialed.is_err(),
        "the proxy connected to an unconfigured address"
    );

    // A configured node, by name, is routed to.
    assert_served(&a.query("/*helios:node=pg-standby*/ select 2").await, b'I');
    assert!(
        standby.log().iter().any(|s| s.tag == b'Q'),
        "{:?}",
        standby.log()
    );
}

/// When the node a prepared statement names fails, the statement is executed
/// again on the replacement the recovery chose: its text does not send it
/// back to the node that failed.
#[cfg(feature = "routing-hints")]
#[tokio::test]
async fn a_failover_does_not_follow_the_hint_of_an_earlier_prepared_statement() {
    let named = FakeBackend::start(None).await;
    let named_addr = named.addr.to_string();
    let h = Harness::new(0, None, |c| {
        c.tr_mode = crate::config::TrMode::Session;
        c.routing_hints.enabled = true;
        c.add_node(&named_addr, "standby").unwrap();
    })
    .await;
    let mut a = h.connect("acme").await;
    let executed = |backend: &FakeBackend| {
        let log = backend.log();
        log.iter().filter(|s| s.tag == b'E').count()
    };

    let hinted = format!("/*helios:node={named_addr}*/ select 'x'");
    a.send(&[parse("s", &hinted), bind("s"), execute(), sync()].concat())
        .await;
    assert_served(&a.until_ready().await, b'I');
    assert_eq!((executed(&h.backend), executed(&named)), (0, 1));

    let session = named.log().last().unwrap().conn;
    named.kill(session);
    tokio::time::sleep(Duration::from_millis(100)).await;
    a.send(&[bind("s"), execute(), sync()].concat()).await;
    assert_served(&a.until_ready().await, b'I');
    assert_eq!((executed(&h.backend), executed(&named)), (1, 1));
}

/// A standby that wants a password the proxy does not hold (pass-through
/// authentication) is up, so it stays in service. A read that a hint places
/// there runs on the primary instead, also with read offload off.
#[cfg(feature = "routing-hints")]
#[tokio::test]
async fn a_placed_read_goes_home_when_its_node_refuses_the_login() {
    let vector = FakeBackend::start(None).await;
    vector.ctl.asks_password.store(true, Ordering::Relaxed);
    let addr = vector.addr.to_string();
    let h = Harness::new(0, None, |c| {
        c.routing_hints.enabled = true;
        c.load_balancer.standby_reads = crate::config::StandbyReads::Primary;
        c.add_node(&addr, "standby").unwrap();
        c.nodes.last_mut().unwrap().tags = vec!["vector".into()];
    })
    .await;
    let hinted = "/*helios:route=vector*/ select 1";
    for extended in [false, true] {
        let mut a = h.connect("acme").await;
        let before = vector.startup_params().len();
        for _ in 0..2 {
            if extended {
                a.send(&[cycle(hinted), sync()].concat()).await;
                assert_served(&a.until_ready().await, b'I');
            } else {
                assert_served(&a.query(hinted).await, b'I');
            }
        }
        let asked = vector.startup_params().len() - before;
        assert_eq!(asked, 1, "the refusal is remembered");
        h.state.offload_refusals.clear();
        assert!(h.state.health.load()[&addr].healthy);
    }
}

#[cfg(feature = "schema-routing")]
#[test]
fn an_unknown_analytics_node_is_a_startup_error() {
    let mut c = test_config();
    c.schema_routing.enabled = true;
    c.schema_routing.analytics_node = "nowhere:5432".into();
    let err = c.validate().unwrap_err().to_string();
    assert!(err.contains("analytics_node"), "{err}");
}

/// A standby at its `max_connections` is up. A read goes to the primary at
/// once instead of waiting `[pool] acquire_timeout_secs` for the standby.
#[tokio::test]
async fn a_read_for_a_full_standby_runs_on_the_primary_at_once() {
    let standby = FakeBackend::start(None).await;
    *standby.ctl.refuse_login.lock().unwrap() = Some("53300");
    let addr = standby.addr.to_string();
    let h = Harness::new(0, None, |c| {
        c.load_balancer.read_write_split = true;
        c.pool.acquire_timeout_secs = 30;
        c.add_node(&addr, "standby").unwrap();
    })
    .await;
    let mut a = h.connect("acme").await;
    let started = std::time::Instant::now();
    assert_served(&a.query("select 1").await, b'I');
    a.send(&[cycle("select 2"), sync()].concat()).await;
    assert_served(&a.until_ready().await, b'I');
    assert!(started.elapsed() < Duration::from_secs(10));
    assert!(!standby.startup_params().is_empty(), "it was asked");
    assert!(h.state.health.load()[&addr].healthy);
}

/// `vector_fallback = "refuse"` holds as well when the vector node does not
/// accept the session's connection.
#[cfg(feature = "routing-hints")]
#[tokio::test]
async fn a_refused_vector_node_refuses_the_read_if_so_configured() {
    let vector = FakeBackend::start(None).await;
    vector.ctl.asks_password.store(true, Ordering::Relaxed);
    let addr = vector.addr.to_string();
    let h = Harness::new(0, None, |c| {
        c.routing_hints.enabled = true;
        c.routing_hints.vector_fallback = crate::config::VectorFallback::Refuse;
        c.add_node(&addr, "standby").unwrap();
        c.nodes.last_mut().unwrap().tags = vec!["vector".into()];
    })
    .await;
    let hinted = "/*helios:route=vector*/ select 1";
    let mut a = h.connect("acme").await;
    for _ in 0..2 {
        let refused = a.query(hinted).await;
        assert_eq!(tags(&refused), b"EZ");
        assert_eq!(sqlstate(&refused[0]), "57P03");
        a.send(&[cycle(hinted), sync()].concat()).await;
        let refused = a.until_ready().await;
        assert_eq!(tags(&refused), b"EZ");
        assert_eq!(sqlstate(&refused[0]), "57P03");
    }
    assert_served(&a.query("select 1").await, b'I');
    assert!(h.backend.log().iter().all(|s| s.text != hinted));
}
