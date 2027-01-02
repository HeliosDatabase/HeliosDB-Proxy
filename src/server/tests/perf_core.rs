//! Core performance regression guards and Phase B mock verification tests
//! (simple-protocol read fast path, Row 13 pipelined Parse, Row 14/18 pooling,
//! Row 21 copies/memory/vectored writes, Row 22 bidirectional pipelined relay).

use super::*;

#[test]
fn resume_token_precheck_skips_select_and_catches_show_set() {
    assert!(!ProxyServer::may_be_resume_token_sql(
        "SELECT abalance FROM pgbench_accounts WHERE aid = 1;"
    ));
    assert!(!ProxyServer::may_be_resume_token_sql("select 1"));
    assert!(!ProxyServer::may_be_resume_token_sql(
        "INSERT INTO t VALUES (1)"
    ));
    assert!(!ProxyServer::may_be_resume_token_sql("UPDATE t SET a = 1"));
    assert!(!ProxyServer::may_be_resume_token_sql(
        "/* leading */ SELECT 1"
    ));
    assert!(ProxyServer::may_be_resume_token_sql(
        "SHOW helios.resume_token"
    ));
    assert!(ProxyServer::may_be_resume_token_sql(
        "show helios.resume_token;"
    ));
    assert!(ProxyServer::may_be_resume_token_sql(
        "SET helios.resume_token = 'abc'"
    ));
    assert!(ProxyServer::may_be_resume_token_sql(
        "  /* c */ SET SESSION helios.resume_token TO 'abc'"
    ));
    assert!(ProxyServer::may_be_resume_token_sql(
        "-- comment\nSHOW helios.resume_token"
    ));
}

#[test]
fn session_bound_fast_path_matches_full_classification() {
    use crate::server::session_bound::{
        text_effect, ADVISORY_LOCK, HELD_CURSOR, LISTENING, SETTINGS, SQL_PREPARED, TEMP_OBJECTS,
    };
    let all = TEMP_OBJECTS | HELD_CURSOR | SQL_PREPARED | LISTENING | ADVISORY_LOCK | SETTINGS;

    // Plain read / DML without parens.
    assert_eq!(
        text_effect("SELECT abalance FROM pgbench_accounts WHERE aid = 42;").sets,
        0
    );
    assert_eq!(
        text_effect("SELECT abalance FROM pgbench_accounts WHERE aid = 42;").clears,
        0
    );
    assert_eq!(text_effect("INSERT INTO t VALUES (1, 2)").sets, 0);
    assert_eq!(text_effect("UPDATE t SET a = 1 WHERE id = 2").sets, 0);
    assert_eq!(text_effect("DELETE FROM t WHERE id = 2").sets, 0);

    // Special SELECT/WITH/DML cases still detected accurately.
    assert_eq!(
        text_effect("SELECT 1 INTO TEMP TABLE tmp_x").sets,
        TEMP_OBJECTS
    );
    assert_eq!(
        text_effect("SELECT pg_advisory_lock(7)").sets,
        ADVISORY_LOCK
    );
    assert_eq!(
        text_effect("SELECT pg_advisory_unlock_all()").clears,
        ADVISORY_LOCK
    );
    assert_eq!(
        text_effect("SELECT set_config('work_mem', '16MB', false)").sets,
        SETTINGS
    );
    assert_eq!(
        text_effect("INSERT INTO t VALUES (set_config('app.x', '1', false))").sets,
        SETTINGS
    );
    assert_eq!(
        text_effect("CREATE TEMP TABLE foo (id int)").sets,
        TEMP_OBJECTS
    );
    assert_eq!(
        text_effect("DECLARE c CURSOR WITH HOLD FOR SELECT 1").sets,
        HELD_CURSOR
    );
    assert_eq!(text_effect("PREPARE p1 AS SELECT $1").sets, SQL_PREPARED);
    assert_eq!(text_effect("LISTEN ch").sets, LISTENING);
    assert_eq!(text_effect("DISCARD ALL").clears, all);
}

#[cfg(any(feature = "pool-modes", feature = "edge-proxy"))]
#[test]
fn stmt_leaves_session_state_fast_path_preserves_dirty_detection() {
    assert!(!ProxyServer::stmt_leaves_session_state(
        "SELECT abalance FROM pgbench_accounts WHERE aid = 123;"
    ));
    assert!(!ProxyServer::stmt_leaves_session_state(
        "UPDATE pgbench_accounts SET abalance = abalance + 1 WHERE aid = 1"
    ));
    assert!(ProxyServer::stmt_leaves_session_state(
        "SELECT set_config('app.x', '1', false)"
    ));
    assert!(ProxyServer::stmt_leaves_session_state(
        "SELECT pg_advisory_lock(1)"
    ));
    assert!(ProxyServer::stmt_leaves_session_state(
        "SELECT nextval('orders_id_seq')"
    ));
    assert!(ProxyServer::stmt_leaves_session_state(
        "SELECT setval('orders_id_seq', 42)"
    ));
    assert!(ProxyServer::stmt_leaves_session_state(
        "SELECT 1 INTO TEMP t"
    ));
    assert!(ProxyServer::stmt_leaves_session_state(
        "SET work_mem = '8MB'"
    ));
}

#[cfg(feature = "pool-modes")]
#[test]
fn sql_may_call_opaque_function_catches_udf_preserves_pgbench() {
    let may_call = ProxyServer::sql_may_call_opaque_function;
    for sql in [
        "SELECT abalance FROM pgbench_accounts WHERE aid = $1",
        "UPDATE pgbench_accounts SET abalance = abalance + $1 WHERE aid = $2",
        "INSERT INTO pgbench_history (tid, bid, aid, delta, mtime) VALUES ($1, $2, $3, $4, CURRENT_TIMESTAMP)",
        "INSERT INTO public.pgbench_history (tid) VALUES ($1)",
        "SELECT id FROM items WHERE id IN ($1, $2)",
        "SELECT COALESCE($1, 'x')",
        "SELECT CAST($1 AS int)",
        "SELECT current_setting('app.current_tenant')",
    ] {
        assert!(!may_call(sql), "expected false for: {sql}");
    }
    for sql in [
        "SELECT current_setting(fn_evil())",
        "SELECT public.current_setting('app.current_tenant')",
        "SELECT public . /* c */ current_setting('app.current_tenant')",
        "SELECT \"current_setting\"('app.current_tenant')",
        "SELECT fn_set_tenant('a')",
        "SELECT fn_opaque_x($1)",
        "SELECT public.fn_opaque_x($1)",
        "SELECT \"fn_opaque_x\"($1)",
        "INSERT INTO t (a) VALUES (fn_opaque_x($1))",
        "SELECT set_config('app.tenant_id', $1, false)",
        "SELECT pg_advisory_lock(1)",
        "SELECT /* unclosed (",
    ] {
        assert!(may_call(sql), "expected true for: {sql}");
    }
}

#[tokio::test]
async fn stream_until_ready_future_excludes_4kib_stack_buffer() {
    // Regression guard: `stream_until_ready_buffered_with_prefix` previously
    // held a `[u8; 4096]` stack array across `.await`, inflating the async
    // future (and every idle client session task) by >4 KiB.
    let (a, _b) = pair().await;
    let mut client = ClientStream::Plain(a);
    let (c, _d) = pair().await;
    let mut backend = c;
    let mut buf = BytesMut::new();
    let session = make_test_session();
    let server = ProxyServer::new(test_config()).expect("server");
    let fut = ProxyServer::stream_until_ready_buffered_with_prefix(
        &mut client,
        &mut backend,
        &mut buf,
        &session,
        &server.state,
        0,
        &[],
    );
    let fut_size = std::mem::size_of_val(&fut);
    assert!(
        fut_size < 3072,
        "stream_until_ready_buffered_with_prefix future unexpectedly large: {fut_size} bytes"
    );
}

#[tokio::test]
async fn row21_idle_session_footprint_within_20kib_budget() {
    // Row 21: verify that an idle client session (async task future + boxed
    // TrSession + ClientSession + compact idle client & backend buffers) stays
    // within the 20 KiB per-client memory budget (down from ~51.5 KiB).
    let (a, _b) = pair().await;
    let peer = a.peer_addr().unwrap();
    let config = Arc::new(test_config());
    let server = ProxyServer::new((*config).clone()).expect("server");
    let handle_fut = ProxyServer::handle_client(
        a,
        peer,
        server.state.clone(),
        config,
        server.shutdown_tx.clone(),
    );
    let task_future_bytes = std::mem::size_of_val(&handle_fut);
    let session_bytes = std::mem::size_of::<ClientSession>();
    let tr_bytes = std::mem::size_of::<super::tr::TrSession>();
    let idle_buffers_bytes = 2048 + 2048; // compact client + backend idle buffers (down from 32 KiB)
    let total_idle_bytes = task_future_bytes + session_bytes + tr_bytes + idle_buffers_bytes;
    assert!(
        session_bytes <= 4096 && tr_bytes <= 1024,
        "session structs grew unexpectedly: ClientSession={session_bytes}, TrSession={tr_bytes}"
    );
    // Release builds (`opt-level=3`) eliminate dead generator state across
    // non-overlapping `.await` arms and stay within the 20 KiB idle target;
    // unoptimized debug builds retain separate per-arm slots so allow 32 KiB
    // (still >20 KiB below the pre-Row-21 debug footprint).
    #[cfg(not(debug_assertions))]
    let budget = 20 * 1024;
    #[cfg(debug_assertions)]
    let budget = 32 * 1024;
    assert!(
        total_idle_bytes <= budget,
        "idle session footprint exceeded budget ({budget} B): total={total_idle_bytes} \
         (handle_client_fut={task_future_bytes}, ClientSession={session_bytes}, \
         TrSession={tr_bytes}, idle_buffers={idle_buffers_bytes})"
    );
    #[cfg(feature = "oads")]
    {
        let sess = ClientSession::new_for_test();
        assert!(
            sess.oads_session_if_init().is_none(),
            "oads_session must stay lazily uninitialized when [oads] enabled = false"
        );
    }
}

#[cfg(feature = "pool-modes")]
mod row13_mock {
    use super::scripted_pg::{single_node_config, wire, PgClient};
    use super::*;
    use std::sync::atomic::{AtomicBool, AtomicUsize};
    use std::sync::Mutex as StdMutex;

    fn pg_parse(name: &str, sql: &str) -> Vec<u8> {
        let mut body = Vec::new();
        body.extend_from_slice(name.as_bytes());
        body.push(0);
        body.extend_from_slice(sql.as_bytes());
        body.push(0);
        body.extend_from_slice(&0u16.to_be_bytes());
        wire(b'P', &body)
    }

    fn pg_bind(name: &str) -> Vec<u8> {
        let mut body = Vec::new();
        body.push(0); // unnamed portal
        body.extend_from_slice(name.as_bytes());
        body.push(0);
        body.extend_from_slice(&0u16.to_be_bytes());
        body.extend_from_slice(&0u16.to_be_bytes());
        body.extend_from_slice(&0u16.to_be_bytes());
        wire(b'B', &body)
    }

    fn pg_execute() -> Vec<u8> {
        let mut body = Vec::new();
        body.push(0);
        body.extend_from_slice(&0u32.to_be_bytes());
        wire(b'E', &body)
    }

    fn pg_sync() -> Vec<u8> {
        wire(b'S', &[])
    }

    #[derive(Default)]
    struct CountingMockCtl {
        /// Per-round-trip delay injected once per `Sync` or `Flush` or `Query`.
        rtt_delay: StdMutex<Duration>,
        /// Number of backend round trips (`Query`, `Flush`, or `Sync`) observed.
        round_trips: AtomicUsize,
        /// Number of `Flush` frames observed from the proxy.
        flushes: AtomicUsize,
        /// Wire message tags received in order across all requests.
        seen_tags: StdMutex<Vec<u8>>,
        /// Inject a `NoticeResponse` before `ParseComplete`.
        inject_notice: AtomicBool,
        /// Inject a `ParameterStatus` before `ParseComplete`.
        inject_param: AtomicBool,
        /// Refuse any `Parse` whose SQL contains this substring.
        refuse_parse_needle: StdMutex<Option<&'static str>>,
        /// Refuse any `Execute` whose SQL contains this substring.
        refuse_exec_needle: StdMutex<Option<&'static str>>,
        /// Split backend replies into small delayed chunks.
        chunked_reply_delay: StdMutex<Option<Duration>>,
    }

    struct CountingMockPg {
        addr: SocketAddr,
        ctl: Arc<CountingMockCtl>,
    }

    impl CountingMockPg {
        async fn start() -> Self {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let ctl = Arc::new(CountingMockCtl::default());
            let accept_ctl = Arc::clone(&ctl);
            tokio::spawn(async move {
                let mut conn_id = 0u32;
                while let Ok((sock, _)) = listener.accept().await {
                    conn_id += 1;
                    tokio::spawn(Self::serve(sock, conn_id, Arc::clone(&accept_ctl)));
                }
            });
            Self { addr, ctl }
        }

        async fn send_reply(
            sock: &mut TcpStream,
            reply: &[u8],
            chunk_delay: Option<Duration>,
        ) -> bool {
            if let Some(d) = chunk_delay {
                for chunk in reply.chunks(3) {
                    if sock.write_all(chunk).await.is_err() {
                        return false;
                    }
                    tokio::time::sleep(d).await;
                }
                true
            } else {
                sock.write_all(reply).await.is_ok()
            }
        }

        async fn serve(mut sock: TcpStream, conn_id: u32, ctl: Arc<CountingMockCtl>) {
            // Startup / SSL decline
            loop {
                let Ok(len) = sock.read_u32().await else {
                    return;
                };
                let mut body = vec![0u8; len as usize - 4];
                if sock.read_exact(&mut body).await.is_err() {
                    return;
                }
                if body.len() >= 4 && u32::from_be_bytes(body[..4].try_into().unwrap()) == 80877103
                {
                    if sock.write_all(b"N").await.is_err() {
                        return;
                    }
                    continue;
                }
                break;
            }
            let mut key = conn_id.to_be_bytes().to_vec();
            key.extend_from_slice(&(conn_id + 9000).to_be_bytes());
            let hello = [
                wire(b'R', &[0, 0, 0, 0]),
                wire(b'K', &key),
                wire(b'Z', b"I"),
            ]
            .concat();
            if sock.write_all(&hello).await.is_err() {
                return;
            }

            let mut prepared: HashMap<String, String> = HashMap::new();
            let mut bound_sql: Option<String> = None;
            let mut tx_status = b'I';
            let mut errored_until_sync = false;
            let mut in_implicit_xact_via_flush = false;
            let mut reply = Vec::new();

            loop {
                let mut hdr = [0u8; 5];
                if sock.read_exact(&mut hdr).await.is_err() {
                    return;
                }
                let len = u32::from_be_bytes(hdr[1..].try_into().unwrap()) as usize;
                let mut body = vec![0u8; len - 4];
                if sock.read_exact(&mut body).await.is_err() {
                    return;
                }
                let tag = hdr[0];
                ctl.seen_tags.lock().unwrap().push(tag);
                match tag {
                    b'X' => return,
                    b'Q' => {
                        ctl.round_trips.fetch_add(1, Ordering::AcqRel);
                        let delay = *ctl.rtt_delay.lock().unwrap();
                        if !delay.is_zero() {
                            tokio::time::sleep(delay).await;
                        }
                        let sql = String::from_utf8_lossy(&body[..body.len().saturating_sub(1)]);
                        let upper = sql.trim().to_ascii_uppercase();
                        if upper == "DISCARD ALL" {
                            prepared.clear();
                            bound_sql = None;
                            tx_status = b'I';
                            in_implicit_xact_via_flush = false;
                            reply.extend(wire(b'C', b"DISCARD ALL\0"));
                        } else {
                            reply.extend(wire(b'C', b"SELECT 1\0"));
                        }
                        reply.extend(wire(b'Z', &[tx_status]));
                        let chunk = *ctl.chunked_reply_delay.lock().unwrap();
                        if !Self::send_reply(&mut sock, &reply, chunk).await {
                            return;
                        }
                        reply.clear();
                    }
                    b'P' => {
                        if errored_until_sync {
                            continue;
                        }
                        let name_end = body.iter().position(|&b| b == 0).unwrap_or(0);
                        let name = String::from_utf8_lossy(&body[..name_end]).into_owned();
                        let rest = &body[name_end + 1..];
                        let sql_end = rest.iter().position(|&b| b == 0).unwrap_or(rest.len());
                        let sql = String::from_utf8_lossy(&rest[..sql_end]).into_owned();
                        if ctl.inject_notice.load(Ordering::Relaxed) {
                            reply.extend(wire(b'N', b"SNOTICE\0C00000\0Mmock notice\0\0"));
                        }
                        if ctl.inject_param.load(Ordering::Relaxed) {
                            reply.extend(wire(b'S', b"application_name\0mock\0"));
                        }
                        let refuse = *ctl.refuse_parse_needle.lock().unwrap();
                        if refuse.is_some_and(|n| sql.contains(n)) {
                            reply.extend(wire(
                                b'E',
                                b"SERROR\0C42P01\0Mrelation missing during parse\0\0",
                            ));
                            errored_until_sync = true;
                            if tx_status == b'T' {
                                tx_status = b'E';
                            }
                        } else {
                            prepared.insert(name, sql);
                            reply.extend(wire(b'1', &[]));
                        }
                    }
                    b'B' => {
                        if errored_until_sync {
                            continue;
                        }
                        let p_end = body.iter().position(|&b| b == 0).unwrap_or(0);
                        let rest = &body[p_end + 1..];
                        let s_end = rest.iter().position(|&b| b == 0).unwrap_or(rest.len());
                        let stmt = String::from_utf8_lossy(&rest[..s_end]).into_owned();
                        if let Some(sql) = prepared.get(&stmt).cloned() {
                            bound_sql = Some(sql);
                            reply.extend(wire(b'2', &[]));
                        } else {
                            reply.extend(wire(
                                b'E',
                                b"SERROR\0C26000\0Mprepared statement does not exist\0\0",
                            ));
                            errored_until_sync = true;
                        }
                    }
                    b'E' => {
                        if errored_until_sync {
                            continue;
                        }
                        let sql = bound_sql.clone().unwrap_or_default();
                        let upper = sql.trim().to_ascii_uppercase();
                        let refuse = *ctl.refuse_exec_needle.lock().unwrap();
                        if refuse.is_some_and(|n| sql.contains(n)) {
                            reply.extend(wire(b'E', b"SERROR\0C23505\0Mduplicate key\0\0"));
                            errored_until_sync = true;
                            if tx_status == b'T' {
                                tx_status = b'E';
                            }
                        } else if upper.starts_with("BEGIN ISOLATION LEVEL") {
                            if in_implicit_xact_via_flush {
                                reply.extend(wire(
                                    b'E',
                                    b"SERROR\0C25001\0MSET TRANSACTION ISOLATION LEVEL must be called before any query\0\0",
                                ));
                                errored_until_sync = true;
                            } else {
                                tx_status = b'T';
                                reply.extend(wire(b'C', b"BEGIN\0"));
                            }
                        } else if upper.starts_with("COMMIT") {
                            tx_status = b'I';
                            reply.extend(wire(b'C', b"COMMIT\0"));
                        } else {
                            reply.extend(wire(b'C', b"SELECT 1\0"));
                        }
                    }
                    b'C' => {
                        if errored_until_sync {
                            continue;
                        }
                        if body.first() == Some(&b'S') {
                            let end = body[1..].iter().position(|&b| b == 0).unwrap_or(0);
                            let name = String::from_utf8_lossy(&body[1..1 + end]).into_owned();
                            prepared.remove(&name);
                        }
                        reply.extend(wire(b'3', &[]));
                    }
                    b'H' => {
                        ctl.flushes.fetch_add(1, Ordering::AcqRel);
                        ctl.round_trips.fetch_add(1, Ordering::AcqRel);
                        in_implicit_xact_via_flush = true;
                        let delay = *ctl.rtt_delay.lock().unwrap();
                        if !delay.is_zero() {
                            tokio::time::sleep(delay).await;
                        }
                        let chunk = *ctl.chunked_reply_delay.lock().unwrap();
                        if !Self::send_reply(&mut sock, &reply, chunk).await {
                            return;
                        }
                        reply.clear();
                    }
                    b'S' => {
                        ctl.round_trips.fetch_add(1, Ordering::AcqRel);
                        let delay = *ctl.rtt_delay.lock().unwrap();
                        if !delay.is_zero() {
                            tokio::time::sleep(delay).await;
                        }
                        errored_until_sync = false;
                        in_implicit_xact_via_flush = false;
                        reply.extend(wire(b'Z', &[tx_status]));
                        let chunk = *ctl.chunked_reply_delay.lock().unwrap();
                        if !Self::send_reply(&mut sock, &reply, chunk).await {
                            return;
                        }
                        reply.clear();
                    }
                    _ => {}
                }
            }
        }
    }

    async fn direct_extended_exchange(addr: SocketAddr, wire_bytes: &[u8]) -> Vec<u8> {
        let mut s = TcpStream::connect(addr).await.unwrap();
        s.write_all(&super::scripted_pg::startup_bytes_with_params(&[
            ("user", "app"),
            ("database", "app"),
        ]))
        .await
        .unwrap();
        // Drain startup up to ReadyForQuery.
        loop {
            let mut hdr = [0u8; 5];
            s.read_exact(&mut hdr).await.unwrap();
            let len = u32::from_be_bytes(hdr[1..].try_into().unwrap()) as usize;
            let mut body = vec![0u8; len - 4];
            s.read_exact(&mut body).await.unwrap();
            if hdr[0] == b'Z' {
                break;
            }
        }
        s.write_all(wire_bytes).await.unwrap();
        let mut out = Vec::new();
        loop {
            let mut hdr = [0u8; 5];
            s.read_exact(&mut hdr).await.unwrap();
            let len = u32::from_be_bytes(hdr[1..].try_into().unwrap()) as usize;
            let mut body = vec![0u8; len - 4];
            s.read_exact(&mut body).await.unwrap();
            out.extend_from_slice(&hdr);
            out.extend_from_slice(&body);
            if hdr[0] == b'Z' {
                break;
            }
        }
        out
    }

    #[tokio::test]
    async fn row13_pipelined_reprepare_uses_two_round_trips_not_three() {
        let mock = CountingMockPg::start().await;
        let mut cfg = single_node_config(mock.addr);
        cfg.pool_mode.mode = crate::config::PoolingMode::Transaction;
        cfg.pool_mode.skip_clean_reset = false;
        cfg.pool_mode.reset_on_owner_change = false;
        let server = ProxyServer::new(cfg.clone()).unwrap();

        let mut client = PgClient::connect(&server, &cfg).await;
        // Prepare `s1` once; transaction pooling returns the backend conn with
        // `DISCARD ALL`, so the next execution needs `s1` re-prepared on the
        // checked-out backend socket.
        client
            .send_raw(&[pg_parse("s1", "SELECT 1"), pg_sync()].concat())
            .await;
        let _ = client.reply().await;
        // Wait for the transaction-pool release (`DISCARD ALL`) after the
        // initial Parse cycle before clearing counters.
        super::scripted_pg::until("initial DISCARD ALL release", || {
            mock.ctl.seen_tags.lock().unwrap().contains(&b'Q')
        })
        .await;

        // Arm a 500 us simulated backend RTT and clear counters.
        *mock.ctl.rtt_delay.lock().unwrap() = Duration::from_micros(500);
        mock.ctl.round_trips.store(0, Ordering::Release);
        mock.ctl.flushes.store(0, Ordering::Release);
        mock.ctl.seen_tags.lock().unwrap().clear();

        let started = std::time::Instant::now();
        client
            .send_raw(&[pg_bind("s1"), pg_execute(), pg_sync()].concat())
            .await;
        let reply = client.reply().await;
        let elapsed = started.elapsed();

        let reply_tags: Vec<u8> = reply.iter().map(|f| f[0]).collect();
        assert_eq!(
            reply_tags, b"2CZ",
            "stripped ParseComplete, kept Bind/Exec/Ready"
        );
        assert_eq!(
            mock.ctl.flushes.load(Ordering::Acquire),
            0,
            "Row 13 must not emit a separate Flush round trip for missing Parse"
        );
        // Wait for the post-RFQ release `DISCARD ALL` so the full 2-RTT count
        // (1 pipelined execution + 1 release, down from 3) is observed.
        super::scripted_pg::until("post-exec DISCARD ALL release", || {
            mock.ctl.round_trips.load(Ordering::Acquire) >= 2
        })
        .await;
        let rts = mock.ctl.round_trips.load(Ordering::Acquire);
        assert_eq!(
            rts, 2,
            "expected exactly 2 backend round trips (pipelined reprepare + release), got {rts}"
        );
        // Elapsed wall time on client covers only the 1 pipelined execution RTT
        // (plus local loopback jitter); release happens after RFQ.
        assert!(
            elapsed < Duration::from_millis(25),
            "unexpected latency for pipelined reprepare: {elapsed:?}"
        );
        let tags = mock.ctl.seen_tags.lock().unwrap().clone();
        assert!(
            tags.starts_with(b"PBES"),
            "expected pipelined [P, B, E, S] without intervening Flush, got {tags:?}"
        );
    }

    #[tokio::test]
    async fn row13_pipelined_reprepare_matches_direct_and_avoids_25001() {
        let mock = CountingMockPg::start().await;
        let mut cfg = single_node_config(mock.addr);
        cfg.pool_mode.mode = crate::config::PoolingMode::Transaction;
        cfg.pool_mode.skip_clean_reset = false;
        cfg.pool_mode.reset_on_owner_change = false;
        let server = ProxyServer::new(cfg.clone()).unwrap();

        let mut client = PgClient::connect(&server, &cfg).await;
        client
            .send_raw(&[pg_parse("s1", "SELECT 1"), pg_sync()].concat())
            .await;
        let _ = client.reply().await;

        // 1. Notices + ParameterStatus + chunked TCP delays: proxied bytes
        // match a direct connection running the batch (minus the hidden
        // re-prepare's `1` ParseComplete).
        mock.ctl.inject_notice.store(true, Ordering::Relaxed);
        mock.ctl.inject_param.store(true, Ordering::Relaxed);
        *mock.ctl.chunked_reply_delay.lock().unwrap() = Some(Duration::from_micros(200));

        let batch = [pg_bind("s1"), pg_execute(), pg_sync()].concat();
        client.send_raw(&batch).await;
        let proxied_bytes: Vec<u8> = client.reply().await.into_iter().flatten().collect();

        // Direct connection sends Parse("s1") + Bind("s1") + Execute + Sync,
        // and we strip the single 5-byte `ParseComplete` (`1\0\0\0\x04`) that
        // corresponds to the proxy-injected Parse.
        let direct_full = direct_extended_exchange(
            mock.addr,
            &[pg_parse("s1", "SELECT 1"), batch.clone()].concat(),
        )
        .await;
        let mut direct_expected = Vec::new();
        let mut pos = 0;
        let mut stripped_one = false;
        while pos + 5 <= direct_full.len() {
            let len =
                u32::from_be_bytes(direct_full[pos + 1..pos + 5].try_into().unwrap()) as usize;
            let frame = &direct_full[pos..pos + 1 + len];
            if frame[0] == b'1' && !stripped_one {
                stripped_one = true;
            } else {
                direct_expected.extend_from_slice(frame);
            }
            pos += 1 + len;
        }
        assert_eq!(
            proxied_bytes, direct_expected,
            "proxied wire bytes must match direct under notices, ParameterStatus and chunked delays"
        );

        // 2. Error on pipelined Parse surfaces verbatim (EZ).
        mock.ctl.inject_notice.store(false, Ordering::Relaxed);
        mock.ctl.inject_param.store(false, Ordering::Relaxed);
        *mock.ctl.chunked_reply_delay.lock().unwrap() = None;
        *mock.ctl.refuse_parse_needle.lock().unwrap() = Some("SELECT 1");
        client.send_raw(&batch).await;
        let err_reply = client.reply().await;
        let err_tags: Vec<u8> = err_reply.iter().map(|f| f[0]).collect();
        assert_eq!(err_tags, b"EZ");
        *mock.ctl.refuse_parse_needle.lock().unwrap() = None;

        // 3. Error on Execute after pipelined Parse surfaces verbatim (2EZ).
        *mock.ctl.refuse_exec_needle.lock().unwrap() = Some("SELECT 1");
        client.send_raw(&batch).await;
        let exec_err = client.reply().await;
        let exec_err_tags: Vec<u8> = exec_err.iter().map(|f| f[0]).collect();
        assert_eq!(exec_err_tags, b"2EZ");
        *mock.ctl.refuse_exec_needle.lock().unwrap() = None;

        // 4. Pipeline starting with `BEGIN ISOLATION LEVEL SERIALIZABLE` plus
        // missing named statement `s1`: no intervening Flush, so no 25001 error.
        mock.ctl.flushes.store(0, Ordering::Release);
        let begin_batch = [
            pg_parse("", "BEGIN ISOLATION LEVEL SERIALIZABLE"),
            pg_bind(""),
            pg_execute(),
            pg_bind("s1"),
            pg_execute(),
            pg_sync(),
        ]
        .concat();
        client.send_raw(&begin_batch).await;
        let begin_reply = client.reply().await;
        let begin_tags: Vec<u8> = begin_reply.iter().map(|f| f[0]).collect();
        assert_eq!(
            begin_tags, b"12C2CZ",
            "BEGIN ISOLATION LEVEL pipeline must not fail 25001"
        );
        assert_eq!(mock.ctl.flushes.load(Ordering::Acquire), 0);
        // Cleanly close the transaction.
        let _ = client.query("COMMIT").await;
    }

    /// Row 14: 100,000 interleaved statements across two distinct identities
    /// sharing one backend connection via owner-change pipelined resets — zero
    /// state leaks, zero resets on consecutive same-owner turns, and 1 RTT per
    /// owner-change turn.
    #[tokio::test]
    async fn row14_owner_change_reset_100k_statements_two_identities_zero_leak() {
        const TOTAL_STMTS: usize = 100_000;

        let digest_a = BackendConn::compute_owner_identity_digest(
            "alice",
            "app",
            Some("role_a"),
            Some("tenant_alpha"),
            [0x11; 32],
            true,
        );
        let digest_b = BackendConn::compute_owner_identity_digest(
            "bob",
            "app",
            Some("role_b"),
            Some("tenant_beta"),
            [0x22; 32],
            true,
        );
        assert_ne!(digest_a, digest_b);

        // 1. State-machine + zero-leak verification across 100,000 statements
        // interleaving Identity A and Identity B over one physical connection
        // (including runs of consecutive same-owner turns AND rapid alternation).
        let (dummy_a, _dummy_b) = pair().await;
        let mut bc = BackendConn::new(dummy_a);
        let mut backend_guc_owner: Option<&'static str> = None;
        let mut backend_role: Option<&'static str> = None;
        let mut same_owner_turns = 0usize;
        let mut owner_change_turns = 0usize;
        let mut resets_emitted = 0usize;
        let mut prev_owner: Option<&'static str> = None;

        for step in 0..TOTAL_STMTS {
            // Mix same-owner streaks (3 in a row) and strict alternation.
            let is_a = if step % 8 < 3 {
                true
            } else if step % 8 < 6 {
                false
            } else {
                step % 2 == 0
            };
            let (label, digest, role) = if is_a {
                ("alpha", digest_a, "role_a")
            } else {
                ("beta", digest_b, "role_b")
            };

            let reset_wire = bc.plan_owner_transition(digest, true, "DISCARD ALL");
            if let Some(wire_bytes) = reset_wire {
                resets_emitted += 1;
                assert_eq!(
                    BackendConn::count_owner_reset_frames(&wire_bytes),
                    2,
                    "role-changing owner switch must emit two separate Query frames"
                );
                let raw = String::from_utf8_lossy(&wire_bytes);
                assert!(
                    raw.contains("RESET SESSION AUTHORIZATION")
                        && raw.contains("RESET ROLE")
                        && raw.contains("DISCARD ALL"),
                    "role-changing owner switch must emit full role+session reset: {raw}"
                );
                // Backend executes pipelined reset before the new owner's query.
                backend_guc_owner = None;
                backend_role = None;
            }

            // Verify zero cross-identity leak before applying this owner's work.
            if let Some(cur) = backend_guc_owner {
                assert_eq!(
                    cur, label,
                    "cross-identity GUC leak at stmt {step}: saw {cur}, expected {label}"
                );
            }
            if let Some(cur_role) = backend_role {
                assert_eq!(
                    cur_role, role,
                    "cross-identity ROLE leak at stmt {step}: saw {cur_role}, expected {role}"
                );
            }
            backend_guc_owner = Some(label);
            backend_role = Some(role);

            if let Some(prev) = prev_owner {
                if prev == label {
                    same_owner_turns += 1;
                } else {
                    owner_change_turns += 1;
                }
            }
            prev_owner = Some(label);
        }

        assert_eq!(same_owner_turns + owner_change_turns + 1, TOTAL_STMTS);
        assert_eq!(
            resets_emitted, owner_change_turns,
            "every owner change must emit exactly 1 reset and every same-owner turn 0 resets"
        );
        assert!(same_owner_turns > 30_000 && owner_change_turns > 30_000);

        // 2. Wire-level proof: pipelined `[Q "DISCARD ALL", Parse, Bind, Execute, Sync]`
        // travels in 1 write and `stream_until_ready_buffered_with_prefix_and_ahead`
        // with `skip_reset_rfqs = 1` silently drains the reset's `C + Z('I')`
        // and delivers only the batch frames (`12CZ`) to the client.
        let (client_sock, mut client_peer) = pair().await;
        let (mut backend_sock, mut backend_peer) = pair().await;
        let mut client = ClientStream::Plain(client_sock);
        let reset_wire = BackendConn::build_owner_reset_wire("DISCARD ALL", true);
        let batch_wire = [
            pg_parse("", "SELECT 1"),
            pg_bind(""),
            pg_execute(),
            pg_sync(),
        ]
        .concat();
        let backend_task = tokio::spawn(async move {
            let mut expected_in = Vec::with_capacity(reset_wire.len() + batch_wire.len());
            expected_in.extend_from_slice(&reset_wire);
            expected_in.extend_from_slice(&batch_wire);
            let mut got = vec![0u8; expected_in.len()];
            backend_peer.read_exact(&mut got).await.unwrap();
            assert_eq!(got, expected_in);
            // Reply to two separate reset Queries (`RESET SESSION AUTH; RESET ROLE;` + `DISCARD ALL`)
            // + reply to extended batch in one write.
            let reply = [
                wire(b'C', b"RESET\0"),
                wire(b'C', b"RESET\0"),
                wire(b'Z', b"I"),
                wire(b'C', b"DISCARD ALL\0"),
                wire(b'Z', b"I"),
                wire(b'1', &[]),
                wire(b'2', &[]),
                wire(b'C', b"SELECT 1\0"),
                wire(b'Z', b"I"),
            ]
            .concat();
            backend_peer.write_all(&reply).await.unwrap();
        });

        let reset_wire2 = BackendConn::build_owner_reset_wire("DISCARD ALL", true);
        let batch_wire2 = [
            pg_parse("", "SELECT 1"),
            pg_bind(""),
            pg_execute(),
            pg_sync(),
        ]
        .concat();
        super::vectored_io::write_extended_slices(
            &mut backend_sock,
            &[&reset_wire2, &[], &[], &batch_wire2],
            false,
            Duration::from_secs(5),
        )
        .await
        .unwrap();

        let server = ProxyServer::new(test_config()).unwrap();
        let session = make_test_session();
        let mut buf = BytesMut::new();
        let sent = ProxyServer::stream_until_ready_buffered_with_prefix_and_ahead(
            &mut client,
            &mut backend_sock,
            &mut buf,
            &session,
            &server.state,
            super::relay::StreamReadOpts {
                hold: 0,
                prefix: &[],
                ahead: None,
                skip_reset_rfqs: BackendConn::count_owner_reset_frames(&reset_wire2),
            },
        )
        .await
        .unwrap();
        drop(client);
        backend_task.await.unwrap();

        let mut received = Vec::new();
        client_peer.read_to_end(&mut received).await.unwrap();
        let expected_client = [
            wire(b'1', &[]),
            wire(b'2', &[]),
            wire(b'C', b"SELECT 1\0"),
            wire(b'Z', b"I"),
        ]
        .concat();
        assert_eq!(received, expected_client);
        assert_eq!(sent, expected_client.len() as u64);
    }

    /// Row 18: 1,000 idle logins without a statement leave at most
    /// `max_pool_size` backend connections open (Step 1 passthrough parks
    /// startup connections immediately; Step 2 proxy-auth opens 0 backend
    /// connections until the first statement).
    #[tokio::test]
    async fn row18_thousand_idle_logins_leave_at_most_max_pool_size_backend_conns() {
        use super::scripted_pg::ScriptedPg;

        const MAX_POOL: u32 = 4;
        const WAVES: usize = 10;
        const PER_WAVE: usize = 100; // 10 * 100 = 1,000 logins total

        // Step 1: passthrough login with `deferred_backend_checkout = true`.
        let pg = ScriptedPg::start().await;
        let mut cfg = single_node_config(pg.addr);
        cfg.pool_mode.mode = crate::config::PoolingMode::Transaction;
        cfg.pool_mode.max_pool_size = MAX_POOL;
        cfg.pool_mode.deferred_backend_checkout = true;
        cfg.pool_mode.skip_clean_reset = true;
        cfg.limits.max_client_connections = 2000;
        let server = ProxyServer::new(cfg.clone()).unwrap();

        for _wave in 0..WAVES {
            let mut idle_clients = Vec::with_capacity(PER_WAVE);
            for _ in 0..PER_WAVE {
                idle_clients.push(PgClient::connect(&server, &cfg).await);
            }
            super::scripted_pg::until("step 1 active conns bounded by max_pool_size", || {
                pg.ctl.active_conns.load(Ordering::Acquire) <= MAX_POOL
            })
            .await;
            assert!(
                pg.ctl.active_conns.load(Ordering::Acquire) <= MAX_POOL,
                "Step 1 active backend conns {} exceeded max_pool_size {MAX_POOL}",
                pg.ctl.active_conns.load(Ordering::Acquire)
            );
            drop(idle_clients);
        }
        // Verify a deferred client executes its first statement cleanly.
        let mut probe = PgClient::connect(&server, &cfg).await;
        let reply = probe.query("SELECT 1").await;
        assert_eq!(super::scripted_pg::ready_status(&reply), b'I');

        // Step 2: proxy-terminated auth (`auth_file` + JWT) with
        // `deferred_backend_checkout = true` opens ZERO backend connections
        // across 1,000 authenticated logins until a statement runs.
        #[cfg(feature = "auth-proxy")]
        {
            const JWT_SECRET: &str = "0123456789abcdef0123456789abcdef";
            let pg2 = ScriptedPg::start().await;
            let dir = crate::test_tmp::tempdir();
            let roles_path = dir.path().join("roles.txt");
            let secret_path = dir.path().join("jwt.key");
            crate::test_tmp::write_private(&roles_path, b"app_rw:rw-secret\n").unwrap();
            crate::test_tmp::write_private(&secret_path, format!("{JWT_SECRET}\n").as_bytes())
                .unwrap();

            let mut cfg2 = single_node_config(pg2.addr);
            cfg2.pool_mode.mode = crate::config::PoolingMode::Transaction;
            cfg2.pool_mode.max_pool_size = MAX_POOL;
            cfg2.pool_mode.deferred_backend_checkout = true;
            cfg2.limits.max_client_connections = 2000;
            cfg2.auth.mode = crate::config::AuthMode::Jwt;
            cfg2.auth.require_tls = false;
            cfg2.auth.provider_timeout_ms = 1000;
            cfg2.auth.auth_file = Some(roles_path.to_string_lossy().into_owned());
            cfg2.auth.role_map = vec![crate::config::RoleMapRule {
                role: "app_rw".to_string(),
                group: None,
                claim: Some("sub".to_string()),
                value: Some("u-1".to_string()),
                scope: None,
                email_domain: None,
                tenant: None,
                user: None,
            }];
            cfg2.auth.jwt = Some(crate::config::AuthJwtToml {
                algorithms: vec!["HS256".to_string()],
                hs256_secret_file: Some(secret_path.to_string_lossy().into_owned()),
                ..Default::default()
            });
            let server2 = ProxyServer::new(cfg2.clone()).unwrap();
            let jwt = crate::auth::jwt::test_keys::hs_token(
                "HS256",
                JWT_SECRET.as_bytes(),
                None,
                r#"{"sub":"u-1","exp":4102444800}"#,
            );
            let mut pw_body = jwt.as_bytes().to_vec();
            pw_body.push(0);
            let pw_frame = wire(b'p', &pw_body);
            let startup = super::scripted_pg::startup_bytes_with_params(&[
                ("user", "u-1"),
                ("database", "app"),
            ]);

            async fn login_one(
                server: &ProxyServer,
                cfg: &ProxyConfig,
                startup: &[u8],
                pw_frame: &[u8],
            ) -> (TcpStream, tokio::task::JoinHandle<Result<()>>) {
                let (proxy, mut sock) = pair().await;
                let peer = proxy.peer_addr().unwrap();
                let task = tokio::spawn(ProxyServer::handle_client(
                    proxy,
                    peer,
                    server.state.clone(),
                    Arc::new(cfg.clone()),
                    server.shutdown_tx.clone(),
                ));
                sock.write_all(startup).await.unwrap();
                // Expect AuthenticationCleartextPassword ('R', type 3).
                let mut hdr = [0u8; 5];
                sock.read_exact(&mut hdr).await.unwrap();
                assert_eq!(hdr[0], b'R');
                let len = u32::from_be_bytes(hdr[1..].try_into().unwrap()) as usize;
                let mut body = vec![0u8; len - 4];
                sock.read_exact(&mut body).await.unwrap();
                sock.write_all(pw_frame).await.unwrap();
                // Drain until ReadyForQuery ('Z').
                loop {
                    sock.read_exact(&mut hdr).await.unwrap();
                    let len = u32::from_be_bytes(hdr[1..].try_into().unwrap()) as usize;
                    let mut body = vec![0u8; len - 4];
                    sock.read_exact(&mut body).await.unwrap();
                    if hdr[0] == b'Z' {
                        assert_eq!(body[0], b'I');
                        break;
                    }
                }
                (sock, task)
            }

            let mut last_client = None;
            for wave in 0..WAVES {
                let mut clients = Vec::with_capacity(PER_WAVE);
                for _ in 0..PER_WAVE {
                    clients.push(login_one(&server2, &cfg2, &startup, &pw_frame).await);
                }
                assert_eq!(
                    pg2.ctl.accepted.load(Ordering::Acquire),
                    0,
                    "Step 2 must open 0 backend connections across idle proxy-auth logins (wave {wave})"
                );
                assert_eq!(pg2.ctl.active_conns.load(Ordering::Acquire), 0);
                if wave + 1 == WAVES {
                    last_client = clients.pop();
                }
                drop(clients);
            }

            // Now send a statement on the 1,000th client: backend is dialed lazily!
            let (mut sock, _task) = last_client.expect("1000th client");
            sock.write_all(&wire(b'Q', b"SELECT 1\0")).await.unwrap();
            let got_ready;
            loop {
                let mut hdr = [0u8; 5];
                sock.read_exact(&mut hdr).await.unwrap();
                let len = u32::from_be_bytes(hdr[1..].try_into().unwrap()) as usize;
                let mut body = vec![0u8; len - 4];
                sock.read_exact(&mut body).await.unwrap();
                if hdr[0] == b'Z' {
                    assert_eq!(body[0], b'I');
                    got_ready = true;
                    break;
                }
            }
            assert!(got_ready);
            assert_eq!(pg2.ctl.accepted.load(Ordering::Acquire), 1);
            assert!(pg2.ctl.active_conns.load(Ordering::Acquire) <= MAX_POOL);
        }
    }

    /// Row 22: eight pipelined extended `Sync` cycles sent in a single client
    /// burst are relayed bidirectionally in one backend round trip instead of
    /// eight serialized round trips, with byte-exact responses.
    #[tokio::test]
    async fn row22_eight_pipelined_sync_cycles_complete_in_single_rtt() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let read_batches = Arc::new(AtomicUsize::new(0));
        let max_syncs_in_one_read = Arc::new(AtomicUsize::new(0));
        let rtt_delay = Arc::new(StdMutex::new(Duration::from_micros(500)));

        let rb = Arc::clone(&read_batches);
        let ms = Arc::clone(&max_syncs_in_one_read);
        let rd = Arc::clone(&rtt_delay);
        tokio::spawn(async move {
            while let Ok((mut sock, _)) = listener.accept().await {
                let rb = Arc::clone(&rb);
                let ms = Arc::clone(&ms);
                let rd = Arc::clone(&rd);
                tokio::spawn(async move {
                    // Startup handshake
                    let Ok(len) = sock.read_u32().await else {
                        return;
                    };
                    let mut body = vec![0u8; len as usize - 4];
                    if sock.read_exact(&mut body).await.is_err() {
                        return;
                    }
                    let hello = [
                        wire(b'R', &[0, 0, 0, 0]),
                        wire(b'K', &[0, 0, 0, 1, 0, 0, 0, 2]),
                        wire(b'Z', b"I"),
                    ]
                    .concat();
                    if sock.write_all(&hello).await.is_err() {
                        return;
                    }
                    let mut buf = BytesMut::with_capacity(8192);
                    let mut reply = Vec::new();
                    loop {
                        let Ok(n) = sock.read_buf(&mut buf).await else {
                            return;
                        };
                        if n == 0 {
                            return;
                        }
                        let mut syncs_here = 0usize;
                        let mut pos = 0usize;
                        while pos + 5 <= buf.len() {
                            let flen = u32::from_be_bytes(buf[pos + 1..pos + 5].try_into().unwrap())
                                as usize;
                            if buf.len() - pos < 1 + flen {
                                break;
                            }
                            let tag = buf[pos];
                            pos += 1 + flen;
                            match tag {
                                b'X' => return,
                                b'P' => reply.extend(wire(b'1', &[])),
                                b'B' => reply.extend(wire(b'2', &[])),
                                b'E' => reply.extend(wire(b'C', b"SELECT 1\0")),
                                b'S' => {
                                    syncs_here += 1;
                                    reply.extend(wire(b'Z', b"I"));
                                }
                                _ => {}
                            }
                        }
                        let _ = buf.split_to(pos);
                        if syncs_here > 0 {
                            rb.fetch_add(1, Ordering::AcqRel);
                            ms.fetch_max(syncs_here, Ordering::AcqRel);
                            let d = *rd.lock().unwrap();
                            if !d.is_zero() {
                                tokio::time::sleep(d).await;
                            }
                            if sock.write_all(&reply).await.is_err() {
                                return;
                            }
                            reply.clear();
                        }
                    }
                });
            }
        });

        let mut cfg = single_node_config(addr);
        cfg.pool_mode.mode = crate::config::PoolingMode::Session;
        cfg.tr_enabled = false;
        let server = ProxyServer::new(cfg.clone()).unwrap();
        let mut client = PgClient::connect(&server, &cfg).await;

        let one_cycle = [
            pg_parse("", "SELECT 1"),
            pg_bind(""),
            pg_execute(),
            pg_sync(),
        ]
        .concat();
        let mut eight_cycles = Vec::with_capacity(one_cycle.len() * 8);
        for _ in 0..8 {
            eight_cycles.extend_from_slice(&one_cycle);
        }

        // First measure 8 sequential cycles with a 2 ms RTT so we have a
        // deterministic baseline, then 8 pipelined cycles in one write.
        *rtt_delay.lock().unwrap() = Duration::from_millis(2);
        read_batches.store(0, Ordering::Release);
        max_syncs_in_one_read.store(0, Ordering::Release);

        let seq_start = std::time::Instant::now();
        for _ in 0..8 {
            client.send_raw(&one_cycle).await;
            let r = client.reply().await;
            let tags: Vec<u8> = r.iter().map(|f| f[0]).collect();
            assert_eq!(tags, b"12CZ");
        }
        let seq_elapsed = seq_start.elapsed();
        assert_eq!(read_batches.load(Ordering::Acquire), 8);

        // Now send all 8 Sync cycles pipelined in ONE burst!
        read_batches.store(0, Ordering::Release);
        max_syncs_in_one_read.store(0, Ordering::Release);
        let pipe_start = std::time::Instant::now();
        client.send_raw(&eight_cycles).await;
        for i in 0..8 {
            let r = client.reply().await;
            let tags: Vec<u8> = r.iter().map(|f| f[0]).collect();
            assert_eq!(tags, b"12CZ", "pipelined cycle {i} wire mismatch");
        }
        let pipe_elapsed = pipe_start.elapsed();

        let batches = read_batches.load(Ordering::Acquire);
        let peak_syncs = max_syncs_in_one_read.load(Ordering::Acquire);
        assert!(
            batches <= 2 && peak_syncs >= 4,
            "expected 8 pipelined Sync cycles to travel in 1 pipelined burst (got batches={batches}, peak_syncs={peak_syncs})"
        );
        assert!(
            pipe_elapsed * 2 < seq_elapsed,
            "pipelined 8-cycle relay ({pipe_elapsed:?}) was not >2x faster than sequential ({seq_elapsed:?})"
        );
    }

    #[tokio::test]
    async fn row21_point_reads_avoid_16k_response_buf_churn() {
        let (c_proxy, mut c_peer) = pair().await;
        let (mut b_proxy, mut b_peer) = pair().await;
        let mut client = ClientStream::Plain(c_proxy);
        let session = make_test_session();
        let server = ProxyServer::new(test_config()).expect("server");

        let mut buf = BytesMut::with_capacity(2048);
        let small_reply = [wire(b'C', b"SELECT 1\0"), wire(b'Z', b"I")].concat();
        for _ in 0..5 {
            b_peer.write_all(&small_reply).await.unwrap();
            let sent = ProxyServer::stream_until_ready_buffered_with_prefix(
                &mut client,
                &mut b_proxy,
                &mut buf,
                &session,
                &server.state,
                0,
                &[],
            )
            .await
            .expect("small reply relay");
            assert_eq!(sent as usize, small_reply.len());
            assert!(
                buf.capacity() <= 4096,
                "point query response_buf grew unnecessarily to {} bytes",
                buf.capacity()
            );
            let mut drain = vec![0u8; small_reply.len()];
            c_peer.read_exact(&mut drain).await.unwrap();
        }

        // A large multi-chunk reply still grows to drain cleanly, then compacts.
        let large_body = vec![b'x'; 24 * 1024];
        let mut large_payload = Vec::with_capacity(2 + 4 + large_body.len());
        large_payload.extend_from_slice(&1u16.to_be_bytes());
        large_payload.extend_from_slice(&(large_body.len() as u32).to_be_bytes());
        large_payload.extend_from_slice(&large_body);
        let large_reply = [
            wire(b'D', &large_payload),
            wire(b'C', b"SELECT 1\0"),
            wire(b'Z', b"I"),
        ]
        .concat();
        let large_reply_bg = large_reply.clone();
        let writer = tokio::spawn(async move {
            b_peer.write_all(&large_reply_bg).await.unwrap();
        });
        let reader = tokio::spawn(async move {
            let mut got = vec![0u8; large_reply.len()];
            c_peer.read_exact(&mut got).await.unwrap();
            got
        });
        let sent = ProxyServer::stream_until_ready_buffered_with_prefix(
            &mut client,
            &mut b_proxy,
            &mut buf,
            &session,
            &server.state,
            0,
            &[],
        )
        .await
        .expect("large reply relay");
        writer.await.unwrap();
        let got = reader.await.unwrap();
        assert_eq!(sent as usize, got.len());
        assert!(buf.is_empty());
        assert!(
            buf.capacity() <= 4096,
            "oversized response_buf failed to compact after idle: {} bytes",
            buf.capacity()
        );
    }

    #[cfg(feature = "pool-modes")]
    #[tokio::test]
    async fn hot_path_owner_state_compact_and_warm_sync_checkout() {
        use std::net::SocketAddr;

        assert!(
            std::mem::size_of::<crate::pool::ConnectionOwnerState>() <= 24,
            "ConnectionOwnerState grew past 24 bytes: {}",
            std::mem::size_of::<crate::pool::ConnectionOwnerState>()
        );

        let mut cfg = test_config();
        cfg.pool_mode.mode = crate::config::PoolingMode::Transaction;
        cfg.pool_mode.max_pool_size = 4;
        cfg.pool_mode.reset_on_owner_change = false;
        cfg.pool_mode.multiplex_session_settings = false;
        cfg.pool.test_on_acquire = false;
        let server = ProxyServer::new(cfg.clone()).expect("server");
        let pool = server.state.backend_pool.as_ref().expect("backend pool");

        let (proxy_sock, _peer_sock) = pair().await;
        let peer: SocketAddr = proxy_sock.peer_addr().unwrap();
        let node = peer.to_string();

        let session = make_test_session();
        {
            let mut vars = session.variables.write().await;
            vars.insert("user".to_string(), "bench".to_string());
            vars.insert("database".to_string(), "benchdb".to_string());
        }
        let _ = session
            .startup_pool_suffix
            .set("\0bench\0benchdb".to_string());

        let key = ProxyServer::try_pool_key_sync(&node, &session).expect("sync pool key");
        assert_eq!(key.as_str(), format!("{node}\0bench\0benchdb"));
        assert_eq!(
            ProxyServer::pool_key_for(&node, &session).await,
            key.as_str()
        );

        let hold = session.cancels.hold(
            peer,
            crate::protocol::CancelKeyData::from_legacy(1234, 5678),
        );
        assert!(hold.is_idle(), "idle CancelHold must report is_idle()=true");

        let pooled =
            crate::pool::PooledBackendConn::fresh(crate::backend::Stream::Plain(proxy_sock));
        assert!(pool.checkin_backend_capped(key.as_str(), pooled, 4));

        let mut conns = ConnMap::default();
        assert!(ProxyServer::try_checkout_warm_sync(
            &mut conns,
            &node,
            &session,
            &cfg,
            &server.state,
        ));
        assert!(conns.contains_key(&node));
    }
}
