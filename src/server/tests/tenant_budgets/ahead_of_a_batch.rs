//! What the proxy does on a backend connection before a batch: it prepares
//! the session's statements the connection lacks. What the backend answers to
//! that is answered to the client as PostgreSQL would answer the batch.
use super::pool_keys::pooled;
use super::*;

/// Bind and Execute of the named statement `name`.
fn run(name: &str) -> Vec<u8> {
    [bind(name), execute()].concat()
}

/// A session that prepared `name`; with transaction pooling its connection
/// was then reset, so the next one it gets lacks the statement.
async fn prepared(h: &Harness, name: &str, sql: &str) -> Client {
    let mut client = h.connect("acme").await;
    client.send(&[parse(name, sql), sync()].concat()).await;
    assert_served(&client.until_ready().await, b'I');
    client
}

fn refuse(h: &Harness, sql: Option<&'static str>) {
    *h.backend.ctl.refuse_parse.lock().unwrap() = sql;
}

fn parses(h: &Harness, sql: &str) -> usize {
    let log = h.backend.log();
    log.iter()
        .filter(|s| s.tag == b'P' && s.text == sql)
        .count()
}

fn pooled_eager_reset(c: &mut ProxyConfig) {
    pooled(c);
    c.pool_mode.reset_on_owner_change = false;
}

#[tokio::test]
async fn a_notice_reaches_the_client_and_the_batch_runs() {
    let h = Harness::new(0, None, pooled_eager_reset).await;
    let mut a = prepared(&h, "s1", "select noticed").await;
    for _ in 0..2 {
        a.send(&[run("s1"), sync()].concat()).await;
        assert_eq!(tags(&a.until_ready().await), b"N2CZ");
    }
    assert_eq!(parses(&h, "select noticed"), 3);
}

/// The table is gone: PostgreSQL fails the Bind and the session goes on.
#[tokio::test]
async fn a_refusal_answers_the_batch() {
    let h = Harness::new(0, None, pooled_eager_reset).await;
    let mut a = prepared(&h, "s1", "select 1 from gone").await;
    refuse(&h, Some("gone"));
    for _ in 0..2 {
        a.send(&[run("s1"), sync()].concat()).await;
        let frames = a.until_ready().await;
        assert_eq!(tags(&frames), b"EZ");
        assert_eq!(sqlstate(&frames[0]), "42P01");
    }
    assert_served(&a.query("select 1").await, b'I');
    // A Parse of the same batch was skipped with it.
    let both = [
        parse("", "select 2"),
        bind(""),
        execute(),
        run("s1"),
        sync(),
    ]
    .concat();
    a.send(&both).await;
    assert_eq!(tags(&a.until_ready().await), b"EZ");
    refuse(&h, None);
    a.send(&both).await;
    assert_eq!(tags(&a.until_ready().await), b"12C2CZ");
}

/// In a cycle a Flush left open the error comes alone, and all that follows
/// it is skipped up to the Sync, statements this connection lacks included.
#[tokio::test]
async fn a_refusal_in_an_open_cycle_waits_for_its_sync() {
    let h = Harness::new(0, None, pooled_eager_reset).await;
    let mut a = prepared(&h, "s1", "select 1 from gone").await;
    a.send(&[parse("s2", "select 2"), sync()].concat()).await;
    assert_served(&a.until_ready().await, b'I');
    refuse(&h, Some("gone"));

    a.send(&[run("s1"), flush()].concat()).await;
    assert_eq!(tags(&a.frames(1).await), b"E");
    a.send(&[run("s2"), sync()].concat()).await;
    assert_eq!(tags(&a.until_ready().await), b"Z");

    a.send(&[cycle("select 3"), flush()].concat()).await;
    assert_eq!(tags(&a.frames(3).await), b"12C");
    a.send(&[run("s1"), sync()].concat()).await;
    assert_eq!(tags(&a.until_ready().await), b"EZ");

    a.send(&[cycle("select 3"), flush()].concat()).await;
    assert_eq!(tags(&a.frames(3).await), b"12C");
    a.send(&[run("s2"), sync()].concat()).await;
    assert_eq!(tags(&a.until_ready().await), b"2CZ");
}

/// A Parse waits for its table's lock like any statement: when it takes too
/// long that client is told, the statement is cancelled, and the node still
/// serves the others.
#[tokio::test]
async fn a_parse_that_waits_for_a_lock_is_no_node_fault() {
    let h = Harness::new(0, None, |c| {
        pooled_eager_reset(c);
        c.limits.reprepare_timeout_secs = 1;
    })
    .await;
    let mut a = prepared(&h, "s1", "select 1 from locked").await;
    let mut b = h.connect("acme").await;
    h.backend.ctl.hold_parses.store(true, Ordering::Relaxed);
    a.send(&[run("s1"), sync()].concat()).await;
    let frames = a.until_ready().await;
    assert_eq!(tags(&frames), b"EZ");
    assert_eq!(sqlstate(&frames[0]), "57P01");
    assert_served(&b.query("select 2").await, b'I');
    h.until_backend_cancels(1).await;
    let health = h.state.health.load();
    let node = &health[&h.backend.addr.to_string()];
    assert!(node.healthy && node.failure_count == 0, "{node:?}");
    h.backend.ctl.hold_parses.store(false, Ordering::Relaxed);
    a.send(&[run("s1"), sync()].concat()).await;
    assert_eq!(tags(&a.until_ready().await), b"2CZ");
}

/// The proxy answers a repeated unnamed Parse itself while the connection
/// holds that statement. After an error it may hold none, or another one.
#[tokio::test]
async fn an_unnamed_parse_is_sent_again_after_an_error() {
    let h = Harness::new(0, None, |c| c.multi_tenancy.enabled = false).await;
    let mut a = h.connect("acme").await;
    let gone = [cycle("select 1 from gone"), sync()].concat();
    refuse(&h, Some("gone"));
    a.send(&gone).await;
    assert_eq!(tags(&a.until_ready().await), b"EZ");
    refuse(&h, None);
    a.send(&gone).await;
    assert_eq!(tags(&a.until_ready().await), b"12CZ");
    assert_eq!(parses(&h, "select 1 from gone"), 2);

    // The backend skipped `select 2` behind an error: it still holds the
    // statement before it.
    a.send(&[cycle("select violates"), flush()].concat()).await;
    assert_eq!(tags(&a.frames(3).await), b"12E");
    let next = [cycle("select 2"), sync()].concat();
    a.send(&next).await;
    assert_eq!(tags(&a.until_ready().await), b"Z");
    a.send(&next).await;
    assert_eq!(tags(&a.until_ready().await), b"12CZ");
}

/// PostgreSQL turns `'today'` into a date when it parses the statement, so a
/// repeated Parse is sent; that of `now()`, which runs each time, is not.
#[tokio::test]
async fn a_statement_that_names_a_moment_is_parsed_each_time() {
    let h = Harness::new(0, None, |_| {}).await;
    let mut a = h.connect("acme").await;
    for (sql, sent) in [("select date 'today'", 2), ("select now()", 1)] {
        for _ in 0..2 {
            a.send(&[cycle(sql), sync()].concat()).await;
            assert_eq!(tags(&a.until_ready().await), b"12CZ");
        }
        assert_eq!(parses(&h, sql), sent, "{sql}");
    }
}

/// Committed autocommit extended writes with text params are mirrored via
/// `offer_extended_write`; writes the mirror cannot take (binary-format bound
/// params or multi-statement `BEGIN; ...; COMMIT`) keep `migration_ready`
/// false, while reads do not.
#[tokio::test]
async fn a_write_the_mirror_did_not_take_is_counted() {
    let target = FakeBackend::start(None).await;
    let port = target.addr.port();
    let h = Harness::new(0, None, |c| {
        c.mirror.enabled = true;
        c.mirror.backend_host = "127.0.0.1".into();
        c.mirror.backend_port = port;
    })
    .await;
    let unmirrored = || h.state.mirror.as_ref().unwrap().status().unmirrored;
    let mut a = h.connect("acme").await;
    a.send(&[cycle("select 1"), sync()].concat()).await;
    assert_served(&a.until_ready().await, b'I');
    assert_served(&a.query("insert into t values (1)").await, b'I');
    assert_eq!(unmirrored(), 0);
    // Autocommit extended write without binary params is mirrored.
    a.send(&[cycle("insert into t values (2)"), sync()].concat())
        .await;
    assert_served(&a.until_ready().await, b'I');
    assert_eq!(unmirrored(), 0);
    // Binary-format extended write cannot be safely mirrored as text.
    let mut bin_bind = [cstring(""), cstring("")].concat();
    bin_bind.extend_from_slice(&1u16.to_be_bytes()); // 1 parameter format code
    bin_bind.extend_from_slice(&1u16.to_be_bytes()); // binary format
    bin_bind.extend_from_slice(&1u16.to_be_bytes()); // 1 parameter value
    bin_bind.extend_from_slice(&4u32.to_be_bytes());
    bin_bind.extend_from_slice(&[0, 0, 0, 2]);
    bin_bind.extend_from_slice(&0u16.to_be_bytes()); // default result formats
    let bin_write = [
        parse("", "insert into t values ($1)"),
        wire(b'B', &bin_bind),
        execute(),
        sync(),
    ]
    .concat();
    a.send(&bin_write).await;
    assert_served(&a.until_ready().await, b'I');
    assert_eq!(unmirrored(), 1);
    // The first word of a statement decides whether the mirror takes it.
    let whole = "/* app */ BEGIN; insert into t values (3); COMMIT";
    assert_served(&a.query(whole).await, b'I');
    assert_eq!(unmirrored(), 2);
    let status = h.state.mirror.as_ref().unwrap().status();
    assert!(!status.migration_ready);
}
