//! What a session keeps while its connections come from the pool: the
//! settings its client asked for at startup, and the reach of its client's
//! CancelRequests.
use super::pool_keys::{eventually, pooled, until_idle};
use super::*;
use crate::protocol::CancelKeyData;

/// A startup packet for "acme" on database "shop" with one more parameter.
fn startup_with_setting(name: &str, value: &str) -> Vec<u8> {
    let mut out = startup_bytes_db("acme", "shop");
    out.pop();
    for part in [name, value] {
        out.extend_from_slice(part.as_bytes());
        out.push(0);
    }
    out.push(0);
    let len = (out.len() as u32).to_be_bytes();
    out[..4].copy_from_slice(&len);
    out
}

/// The connection the backend received `sql` on.
fn ran_on(backend: &FakeBackend, sql: &str) -> u32 {
    let log = backend.log();
    let seen = log.iter().find(|s| s.tag == b'Q' && s.text == sql);
    seen.unwrap_or_else(|| panic!("{sql} was not run")).conn
}

/// The connections the backend was asked to cancel, by the key it gave them.
fn cancelled(backend: &FakeBackend) -> Vec<u32> {
    let log = backend.log();
    let cancels = log.iter().filter(|s| s.tag == b'!');
    cancels
        .map(|s| {
            let key: Vec<u32> = s.text.split(' ').skip(1).flat_map(str::parse).collect();
            assert_eq!(key[1], key[0] + 1000, "{}", s.text);
            key[0]
        })
        .collect()
}

/// `DISCARD ALL` restores the settings a connection was started with, so
/// clients of one user and database that asked for different ones never run
/// on each other's connections, whichever setting it is. Those that asked
/// for the same share them, also when they spell its name differently.
#[tokio::test]
async fn sessions_share_connections_only_with_equal_startup_settings() {
    for name in [
        "search_path",
        "role",
        "default_transaction_read_only",
        "app.tenant",
        "TimeZone",
    ] {
        let h = Harness::new(0, None, pooled).await;
        let mut a = h.connect_with(startup_with_setting(name, "one")).await;
        let mut b = h.connect_with(startup_with_setting(name, "two")).await;
        let other_case = name.to_ascii_uppercase();
        let mut c = h
            .connect_with(startup_with_setting(&other_case, "one"))
            .await;
        let mut shared = false;
        for round in 0..3 {
            for (client, setting) in [(&mut a, "one"), (&mut b, "two"), (&mut c, "one")] {
                let first = client.key.0;
                let sql = format!("select '{setting}', {round}, {first}");
                assert_served(&client.query(&sql).await, b'I');
                let conn = ran_on(&h.backend, &sql);
                let started = &h.backend.startup_params()[conn as usize - 1];
                let has = started
                    .iter()
                    .any(|(k, v)| k.eq_ignore_ascii_case(name) && v == setting);
                assert!(has, "{sql} ran on a connection started with {started:?}");
                shared |= conn != first;
            }
        }
        assert!(shared, "{name}: equal settings share connections");
    }
}

/// `application_name` changes no result: clients that differ in it alone
/// share connections.
#[tokio::test]
async fn application_names_do_not_keep_connections_apart() {
    let session = |params: &'static [(&'static str, &'static str)]| {
        let session = ClientSession::new_for_test();
        let vars = params.iter().map(|(k, v)| (k.to_string(), v.to_string()));
        session.variables.try_write().unwrap().extend(vars);
        session
    };
    let base = session(&[("user", "acme"), ("database", "shop")]);
    let named = session(&[
        ("user", "acme"),
        ("database", "shop"),
        ("application_name", "billing"),
        ("_pq_.extension", "x"),
    ]);
    let one = session(&[
        ("user", "acme"),
        ("database", "shop"),
        ("search_path", "a"),
        ("extra_float_digits", "b"),
    ]);
    let swapped = session(&[
        ("user", "acme"),
        ("database", "shop"),
        ("search_path", "b"),
        ("extra_float_digits", "a"),
    ]);
    let key = |s: &Arc<ClientSession>| {
        let s = Arc::clone(s);
        async move { ProxyServer::pool_key_for("n:5432", &s).await }
    };
    let plain = crate::pool::pool_key("n:5432", "acme", "shop");
    assert_eq!(key(&base).await, plain);
    assert_eq!(key(&named).await, plain);
    assert_ne!(key(&one).await, plain);
    assert_ne!(key(&one).await, key(&swapped).await);
}

/// A cancel stops the statement of the client that sent it, on the pooled
/// connection that runs it, and not that of the client which now uses the
/// connection its session started on.
#[tokio::test]
async fn a_cancel_reaches_the_connection_its_client_runs_on() {
    let h = Harness::new(0, None, pooled).await;
    let mut a = h.connect("acme").await;
    let mut b = h.connect("acme").await;
    // The connection parked last is leased first: a gets b's, and b a's.
    assert_served(&a.query("select 1").await, b'I');
    until_idle(&h, 1).await;
    assert_served(&b.query("select 2").await, b'I');
    until_idle(&h, 2).await;
    h.hold_permit(&mut a, "select 'slow a'").await;
    h.hold_permit(&mut b, "select 'slow b'").await;
    let on_a = ran_on(&h.backend, "select 'slow a'");
    let on_b = ran_on(&h.backend, "select 'slow b'");
    assert_eq!((on_a, on_b), (b.key.0, a.key.0));

    h.cancel(a.key).await;
    assert_eq!(cancelled(&h.backend), [on_a]);
    h.cancel(b.key).await;
    assert_eq!(cancelled(&h.backend), [on_a, on_b]);

    // Taken by the backend, a cancel does not cost the connection.
    h.backend.release_slow();
    h.backend.release_slow();
    assert_served(&a.until_ready().await, b'I');
    assert_served(&b.until_ready().await, b'I');
    until_idle(&h, 2).await;
}

/// The cancel of a client whose session runs nothing stops nobody, although
/// another client runs a statement on the connection that session started on.
#[tokio::test]
async fn a_cancel_of_an_idle_session_stops_nobody() {
    let h = Harness::new(0, None, pooled).await;
    let mut a = h.connect("acme").await;
    let mut b = h.connect("acme").await;
    assert_served(&b.query("select 1").await, b'I');
    until_idle(&h, 1).await;
    assert_served(&a.query("select 2").await, b'I');
    until_idle(&h, 2).await;
    h.hold_permit(&mut b, "select 'slow b'").await;
    assert_eq!(ran_on(&h.backend, "select 'slow b'"), a.key.0);
    h.cancel(a.key).await;
    assert_eq!(cancelled(&h.backend), [0u32; 0]);
    h.cancel(b.key).await;
    assert_eq!(cancelled(&h.backend), [a.key.0]);
    h.backend.release_slow();
    assert_served(&b.until_ready().await, b'I');
}

/// A cancel its backend has not confirmed may still arrive there: the
/// connection is closed, not reset and given to the next session.
#[tokio::test]
async fn an_unconfirmed_cancel_costs_the_connection() {
    let h = Harness::new(0, None, |c| {
        pooled(c);
        c.limits.backend_cancel_timeout_ms = 200;
    })
    .await;
    h.backend.ctl.stall_cancels.store(true, Ordering::Relaxed);
    let mut a = h.connect("acme").await;
    h.hold_permit(&mut a, "select 'slow'").await;
    tokio::join!(h.cancel(a.key), async {
        h.until_backend_cancels(1).await;
        h.backend.release_slow();
        assert_served(&a.until_ready().await, b'I');
    });
    assert_served(&a.query("select 2").await, b'I');
    let first: Vec<_> = h.backend.frames_of(a.key.0);
    let texts: Vec<&str> = first.iter().map(|s| s.text.as_str()).collect();
    assert_eq!(texts, ["select 'slow'"]);
    assert_ne!(ran_on(&h.backend, "select 2"), a.key.0);
}

/// A read on a standby is cancelled there, with the key that standby gave
/// its connection, in session pooling too.
#[cfg(feature = "routing-hints")]
#[tokio::test]
async fn a_cancel_reaches_a_read_on_a_standby() {
    let standby = FakeBackend::start(None).await;
    let addr = standby.addr.to_string();
    let h = Harness::new(0, None, |c| {
        c.multi_tenancy.enabled = false;
        c.routing_hints.enabled = true;
        c.add_node(&addr, "standby").unwrap();
    })
    .await;
    // So that the two servers' keys differ.
    let _other = h.connect("acme").await;
    let mut a = h.connect("acme").await;
    let read = "select 'slow'";
    a.send(&query(&format!("/*helios:node={addr}*/ {read}")))
        .await;
    eventually("the read on the standby", || standby.saw_query(read)).await;
    let conn = ran_on(&standby, read);
    assert_ne!(conn, a.key.0);
    h.cancel(a.key).await;
    assert_eq!(cancelled(&standby), [conn]);
    standby.release_slow();
    assert_served(&a.until_ready().await, b'I');
}

/// `[limits] max_cancel_keys`: a full map drops the oldest key of a session
/// that has ended, and only without one that of a live session.
#[tokio::test]
async fn keys_of_ended_sessions_make_room_first() {
    let mut config = test_config();
    config.limits.max_cancel_keys = 2;
    let server = ProxyServer::new(config).unwrap();
    let key = |pid: u32| CancelKeyData::from_legacy(pid, pid + 1000);
    let register = |pid: u32| {
        let session = ClientSession::new_for_test();
        ProxyServer::register_cancel_key(&server.state, key(pid), &session);
        session
    };
    let known = || [1, 2, 3, 4].map(|pid| server.state.cancel_map.contains_key(&key(pid)));
    let _first = register(1);
    drop(register(2));
    let _third = register(3);
    assert_eq!(known(), [true, false, true, false]);
    let _fourth = register(4);
    assert_eq!(known(), [false, false, true, true]);
}
