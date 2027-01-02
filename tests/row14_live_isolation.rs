//! Part A3 exhaustive live isolation test for `[pool_mode] reset_on_owner_change`.
//!
//! Connects two warmed-up clients (`a` and `b`) using the **same database user**
//! through a `PoolingMode::Transaction` proxy with `workers = 1` and
//! `max_pool_size = 1`, verifying that `a` and `b` execute on the **exact same
//! backend socket** (`pg_backend_pid()` matches) and checking zero leakage across
//! all 9 state classes under BOTH simple and extended/prepared protocols, plus
//! abrupt mid-transaction TCP disconnect:
//!   1. Session settings (`SET`, `set_config(..., false)`, untracked `SET`,
//!      `DO $$ ... set_config ... $$`, PL/pgSQL function calling `set_config`,
//!      opaque parameterized PL/pgSQL `fn_opaque_x($1)`).
//!   2. Temporary tables (`CREATE TEMP TABLE`).
//!   3. Prepared statements (SQL `PREPARE` and extended `Parse`/`Execute`).
//!   4. Session advisory locks (`pg_advisory_lock`).
//!   5. `LISTEN` channels.
//!   6. `WITH HOLD` cursors.
//!   7. `SET ROLE` / `SET SESSION AUTHORIZATION`.
//!   8. Tenant GUCs (`SET helios.tenant`, `SET app.tenant_id`).
//!   9. Row-level security (RLS) driven by session GUC / role (non-superuser `r_app`).
//!
//! Tests both `reset_on_owner_change = true` and `reset_on_owner_change = false`
//! against live PostgreSQL 18.4 and HeliosDB-Nano 5.6.1.
//!
//! Run live against PostgreSQL 18.4:
//!   HELIOS_ROW14_PG_ADDR=127.0.0.1:31520 cargo test --locked --release \
//!     --test row14_live_isolation live_pg_ -- --ignored --nocapture
//!
//! Run live against HeliosDB-Nano 5.6.1:
//!   HELIOS_ROW14_NANO_ADDR=127.0.0.1:31521 cargo test --locked --release \
//!     --test row14_live_isolation live_nano_ -- --ignored --nocapture

#![forbid(unsafe_code)]
#![cfg(feature = "pool-modes")]

#[path = "common_tmp.rs"]
mod common_tmp;

use std::time::Duration;

use bytes::BytesMut;
use heliosdb_proxy::config::{NodeConfig, NodeRole, PoolingMode, ProxyConfig};
use heliosdb_proxy::server::ProxyServer;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

fn frame(tag: u8, body: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(5 + body.len());
    out.push(tag);
    out.extend_from_slice(&((body.len() + 4) as u32).to_be_bytes());
    out.extend_from_slice(body);
    out
}

fn cstr(s: &str) -> Vec<u8> {
    let mut v = s.as_bytes().to_vec();
    v.push(0);
    v
}

fn free_port() -> u16 {
    let l = std::net::TcpListener::bind("127.0.0.1:0").expect("bind 0");
    l.local_addr().unwrap().port()
}

struct WireClient {
    sock: TcpStream,
    buf: BytesMut,
}

#[derive(Debug)]
struct QueryResp {
    rows: Vec<Vec<Option<String>>>,
    error: Option<(String, String)>, // (sqlstate, message)
}

impl QueryResp {
    fn first_cell(&self) -> Option<&str> {
        self.rows
            .first()
            .and_then(|r| r.first())
            .and_then(|c| c.as_deref())
    }

    fn last_cell(&self) -> Option<&str> {
        self.rows
            .last()
            .and_then(|r| r.first())
            .and_then(|c| c.as_deref())
    }
}

impl WireClient {
    async fn connect(addr: &str, user: &str, db: &str) -> Self {
        Self::connect_with_params(addr, user, db, &[]).await
    }

    async fn connect_with_params(addr: &str, user: &str, db: &str, extra: &[(&str, &str)]) -> Self {
        let mut sock = TcpStream::connect(addr).await.expect("connect");
        let mut body = Vec::new();
        body.extend_from_slice(&196_608u32.to_be_bytes());
        body.extend_from_slice(&cstr("user"));
        body.extend_from_slice(&cstr(user));
        body.extend_from_slice(&cstr("database"));
        body.extend_from_slice(&cstr(db));
        for (k, v) in extra {
            body.extend_from_slice(&cstr(k));
            body.extend_from_slice(&cstr(v));
        }
        body.push(0);
        let mut msg = Vec::with_capacity(4 + body.len());
        msg.extend_from_slice(&((4 + body.len()) as u32).to_be_bytes());
        msg.extend_from_slice(&body);
        sock.write_all(&msg).await.expect("write startup");
        let mut c = Self {
            sock,
            buf: BytesMut::with_capacity(8192),
        };
        let r = c.read_until_rfq().await;
        assert!(r.error.is_none(), "startup error: {:?}", r.error);
        c
    }

    async fn read_frame(&mut self) -> (u8, Vec<u8>) {
        loop {
            if self.buf.len() >= 5 {
                let len = u32::from_be_bytes([self.buf[1], self.buf[2], self.buf[3], self.buf[4]])
                    as usize;
                if self.buf.len() > len {
                    let tag = self.buf[0];
                    let body = self.buf[5..1 + len].to_vec();
                    let _ = self.buf.split_to(1 + len);
                    return (tag, body);
                }
            }
            let mut tmp = [0u8; 4096];
            let n = tokio::time::timeout(Duration::from_secs(5), self.sock.read(&mut tmp))
                .await
                .expect("read timeout")
                .expect("read err");
            assert!(n > 0, "unexpected EOF from proxy/backend");
            self.buf.extend_from_slice(&tmp[..n]);
        }
    }

    async fn read_until_rfq(&mut self) -> QueryResp {
        let mut rows = Vec::new();
        let mut error = None;
        loop {
            let (tag, body) = self.read_frame().await;
            match tag {
                b'D' if body.len() >= 2 => {
                    let ncols = u16::from_be_bytes([body[0], body[1]]) as usize;
                    let mut pos = 2;
                    let mut row = Vec::with_capacity(ncols);
                    for _ in 0..ncols {
                        let flen = i32::from_be_bytes([
                            body[pos],
                            body[pos + 1],
                            body[pos + 2],
                            body[pos + 3],
                        ]);
                        pos += 4;
                        if flen < 0 {
                            row.push(None);
                        } else {
                            let u = flen as usize;
                            row.push(Some(String::from_utf8_lossy(&body[pos..pos + u]).into()));
                            pos += u;
                        }
                    }
                    rows.push(row);
                }
                b'E' => {
                    let mut code = String::new();
                    let mut msg = String::new();
                    let mut pos = 0;
                    while pos < body.len() && body[pos] != 0 {
                        let k = body[pos];
                        pos += 1;
                        let end = body[pos..]
                            .iter()
                            .position(|&b| b == 0)
                            .map(|o| pos + o)
                            .unwrap_or(body.len());
                        let val = String::from_utf8_lossy(&body[pos..end]).to_string();
                        if k == b'C' {
                            code = val;
                        } else if k == b'M' {
                            msg = val;
                        }
                        pos = (end + 1).min(body.len());
                    }
                    error = Some((code, msg));
                }
                b'Z' => return QueryResp { rows, error },
                _ => {}
            }
        }
    }

    async fn simple(&mut self, sql: &str) -> QueryResp {
        self.sock
            .write_all(&frame(b'Q', &cstr(sql)))
            .await
            .expect("write Q");
        self.read_until_rfq().await
    }

    async fn extended(&mut self, stmt_name: &str, sql: &str, params: &[&str]) -> QueryResp {
        let mut p = Vec::new();
        p.extend_from_slice(&cstr(stmt_name));
        p.extend_from_slice(&cstr(sql));
        p.extend_from_slice(&0u16.to_be_bytes());
        let mut b = Vec::new();
        b.push(0); // unnamed portal
        b.extend_from_slice(&cstr(stmt_name));
        b.extend_from_slice(&0u16.to_be_bytes()); // text format
        b.extend_from_slice(&(params.len() as u16).to_be_bytes());
        for val in params {
            b.extend_from_slice(&(val.len() as i32).to_be_bytes());
            b.extend_from_slice(val.as_bytes());
        }
        b.extend_from_slice(&0u16.to_be_bytes()); // text results
        let mut e = Vec::new();
        e.push(0);
        e.extend_from_slice(&0u32.to_be_bytes());

        let mut wire = Vec::new();
        wire.extend_from_slice(&frame(b'P', &p));
        wire.extend_from_slice(&frame(b'B', &b));
        wire.extend_from_slice(&frame(b'E', &e));
        wire.extend_from_slice(&frame(b'S', &[]));
        self.sock.write_all(&wire).await.expect("write ext");
        self.read_until_rfq().await
    }

    async fn close_clean(mut self) {
        let _ = self.sock.write_all(&frame(b'X', &[])).await;
    }

    fn drop_abruptly(self) {
        drop(self.sock);
    }
}

async fn start_proxy(
    backend_addr: &str,
    reset_on_owner_change: bool,
    skip_clean_reset: bool,
    multiplex_session_settings: bool,
) -> (String, tokio::task::JoinHandle<()>) {
    let (host, port_s) = backend_addr.rsplit_once(':').expect("host:port");
    let port: u16 = port_s.parse().expect("port");
    let listen_port = free_port();
    let admin_port = free_port();

    let mut node = NodeConfig::new(host, port);
    node.role = NodeRole::Primary;
    node.enabled = true;
    node.name = Some("p1".into());

    let mut cfg = ProxyConfig {
        listen_address: format!("127.0.0.1:{listen_port}"),
        admin_address: format!("127.0.0.1:{admin_port}"),
        tr_enabled: false,
        nodes: vec![node],
        ..Default::default()
    };
    cfg.runtime.workers = 1;
    cfg.pool.max_connections = 1;
    cfg.pool_mode.mode = PoolingMode::Transaction;
    cfg.pool_mode.max_pool_size = 1;
    cfg.pool_mode.reset_on_owner_change = reset_on_owner_change;
    cfg.pool_mode.skip_clean_reset = skip_clean_reset;
    cfg.pool_mode.multiplex_session_settings = multiplex_session_settings;
    cfg.pool.test_on_acquire = false;
    cfg.validate().expect("validate config");
    assert_eq!(cfg.pool_mode.reset_on_owner_change, reset_on_owner_change);
    assert_eq!(cfg.pool_mode.skip_clean_reset, skip_clean_reset);
    assert_eq!(
        cfg.pool_mode.multiplex_session_settings,
        multiplex_session_settings
    );

    let addr = cfg.listen_address.clone();
    let server = ProxyServer::new(cfg).expect("new proxy");
    let jh = tokio::spawn(async move {
        let _ = server.run().await;
    });
    for _ in 0..80 {
        if TcpStream::connect(&addr).await.is_ok() {
            return (addr, jh);
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    panic!("proxy failed to bind {addr}");
}

async fn connect_warmed_pair(proxy_addr: &str, user: &str) -> (WireClient, WireClient) {
    let mut a = WireClient::connect(proxy_addr, user, "postgres").await;
    let r = a.simple("SELECT 1").await;
    assert!(r.error.is_none(), "warmup a failed: {:?}", r.error);
    let mut b = WireClient::connect(proxy_addr, user, "postgres").await;
    let r = b.simple("SELECT 1").await;
    assert!(r.error.is_none(), "warmup b failed: {:?}", r.error);
    (a, b)
}

fn record(
    results: &mut Vec<(&'static str, bool, String)>,
    name: &'static str,
    failed: bool,
    detail: String,
) {
    let tag = if failed { "FAIL" } else { "PASS" };
    println!("  [{tag}] {name}: {detail}");
    results.push((name, failed, detail));
}

async fn run_pg_isolation(
    backend: &str,
    reset_on_owner_change: bool,
    skip_clean_reset: bool,
    multiplex_session_settings: bool,
) {
    println!(
        "\n=== PG 18.4 TRUE SAME-SOCKET REUSE (rooc={reset_on_owner_change}, skip={skip_clean_reset}, mux={multiplex_session_settings}) ==="
    );
    let (proxy_addr, proxy_jh) = start_proxy(
        backend,
        reset_on_owner_change,
        skip_clean_reset,
        multiplex_session_settings,
    )
    .await;

    // Setup schema, roles, PL/pgSQL functions, and RLS table directly on backend.
    {
        let mut s = WireClient::connect(backend, "postgres", "postgres").await;
        for sql in [
            "DROP TABLE IF EXISTS rls_docs;",
            "DROP FUNCTION IF EXISTS fn_set_tenant(text);",
            "DROP FUNCTION IF EXISTS fn_opaque_x(text);",
            "DROP SCHEMA IF EXISTS s_a CASCADE;",
            "DROP ROLE IF EXISTS r_alice;",
            "DROP ROLE IF EXISTS r_app;",
            "CREATE SCHEMA s_a;",
            "CREATE ROLE r_alice NOLOGIN;",
            "CREATE ROLE r_app LOGIN;",
            "CREATE FUNCTION fn_set_tenant(t text) RETURNS text LANGUAGE plpgsql AS $$ BEGIN PERFORM set_config('app.tenant_id', t, false); RETURN t; END; $$;",
            "CREATE FUNCTION fn_opaque_x(v text) RETURNS text LANGUAGE plpgsql AS $$ BEGIN PERFORM set_config('app.tenant_id', v, false); RETURN 'ok'; END; $$;",
            "CREATE TABLE rls_docs (id int PRIMARY KEY, tenant text NOT NULL, body text NOT NULL);",
            "INSERT INTO rls_docs VALUES (1, 'tenant_a', 'secret_a'), (2, 'tenant_b', 'secret_b');",
            "ALTER TABLE rls_docs ENABLE ROW LEVEL SECURITY;",
            "ALTER TABLE rls_docs FORCE ROW LEVEL SECURITY;",
            "CREATE POLICY docs_tenant ON rls_docs USING (tenant = current_setting('app.tenant_id', true));",
            "GRANT SELECT ON rls_docs TO r_alice, r_app;",
            "GRANT EXECUTE ON FUNCTION fn_set_tenant(text), fn_opaque_x(text) TO r_app;",
        ] {
            let r = s.simple(sql).await;
            assert!(r.error.is_none(), "setup failed for `{sql}`: {:?}", r.error);
        }
        s.close_clean().await;
    }

    let mut results: Vec<(&'static str, bool, String)> = Vec::new();
    let mut pid_reused = 0usize;
    let mut pid_checked = 0usize;

    // 0. Sanity check: two warmed-up same-owner clients MUST share the exact same backend PID.
    {
        let (mut a, mut b) = connect_warmed_pair(&proxy_addr, "postgres").await;
        let ra = a.simple("SELECT pg_backend_pid()::text").await;
        let pid_a = ra.first_cell().map(str::to_string);
        let rb = b.simple("SELECT pg_backend_pid()::text").await;
        let pid_b = rb.first_cell().map(str::to_string);
        a.close_clean().await;
        b.close_clean().await;
        let reused = pid_a.is_some() && pid_a == pid_b;
        pid_checked += 1;
        if reused {
            pid_reused += 1;
        }
        record(
            &mut results,
            "sanity: same-owner backend socket reused",
            !reused,
            format!("pid_a={pid_a:?} pid_b={pid_b:?}"),
        );
    }

    // Helper: warm up both `a` and `b` before `a` mutates so `b` checks out `a`'s
    // exact parked socket without opening a fresh startup auth connection.
    macro_rules! check_case {
        ($name:expr, $setup_proto:ident, $setup_sql:expr, $check_sql:expr, $is_leaked:expr) => {{
            let (mut a, mut b) = connect_warmed_pair(&proxy_addr, "postgres").await;
            let (setup_err, pid_a) = match stringify!($setup_proto) {
                "simple" => {
                    let ra = a
                        .simple(&format!("{}; SELECT pg_backend_pid()::text", $setup_sql))
                        .await;
                    let pid = ra.last_cell().map(str::to_string);
                    (ra.error.clone(), pid)
                }
                _ => {
                    let ra = a.extended("S_SETUP", $setup_sql, &[]).await;
                    let rpid = a.simple("SELECT pg_backend_pid()::text").await;
                    (ra.error.clone(), rpid.first_cell().map(str::to_string))
                }
            };
            // Check on `b` FIRST (nothing consumes reset before the probe).
            let rb = b.simple($check_sql).await;
            let val = rb.first_cell().map(str::to_string);
            let err = rb.error.clone();
            let rpid_b = b.simple("SELECT pg_backend_pid()::text").await;
            let pid_b = rpid_b.first_cell().map(str::to_string);
            a.close_clean().await;
            b.close_clean().await;
            let reused = pid_a.is_some() && pid_a == pid_b;
            pid_checked += 1;
            if reused {
                pid_reused += 1;
            }
            let leaked = $is_leaked(val.as_deref(), err.as_ref());
            record(
                &mut results,
                $name,
                leaked || !reused,
                format!(
                    "reused={reused} pid={pid_a:?}->{pid_b:?} leaked={leaked} setup_err={setup_err:?} b_val={val:?} b_err={err:?}"
                ),
            );
        }};
    }

    // 1. Session settings (simple + extended)
    check_case!(
        "simple: SET work_mem",
        simple,
        "SET work_mem = '32MB'",
        "SHOW work_mem",
        |v: Option<&str>, _| v == Some("32MB")
    );
    check_case!(
        "ext: SET work_mem",
        ext,
        "SET work_mem = '32MB'",
        "SHOW work_mem",
        |v: Option<&str>, _| v == Some("32MB")
    );
    check_case!(
        "simple: SET search_path",
        simple,
        "SET search_path = s_a",
        "SHOW search_path",
        |v: Option<&str>, _| v.is_some_and(|s| s.contains("s_a"))
    );
    check_case!(
        "simple: SET statement_timeout",
        simple,
        "SET statement_timeout = '12345'",
        "SHOW statement_timeout",
        |v: Option<&str>, _| v == Some("12345ms")
    );
    check_case!(
        "simple: SET application_name",
        simple,
        "SET application_name = 'client_a'",
        "SHOW application_name",
        |v: Option<&str>, _| v == Some("client_a")
    );
    check_case!(
        "simple: SELECT set_config(work_mem, false)",
        simple,
        "SELECT set_config('work_mem', '48MB', false)",
        "SHOW work_mem",
        |v: Option<&str>, _| v == Some("48MB")
    );
    check_case!(
        "ext: SELECT set_config(work_mem, false)",
        ext,
        "SELECT set_config('work_mem', '48MB', false)",
        "SHOW work_mem",
        |v: Option<&str>, _| v == Some("48MB")
    );
    check_case!(
        "simple: untracked SET app.custom_flag",
        simple,
        "SET app.custom_flag = 'secret_a'",
        "SELECT coalesce(current_setting('app.custom_flag', true), '')",
        |v: Option<&str>, _| v == Some("secret_a")
    );
    check_case!(
        "simple: DO $$ set_config(app.tenant_id, false) $$",
        simple,
        "DO $$ BEGIN PERFORM set_config('app.tenant_id', 'tenant_do', false); END $$",
        "SELECT coalesce(current_setting('app.tenant_id', true), '')",
        |v: Option<&str>, _| v == Some("tenant_do")
    );
    check_case!(
        "simple: PL/pgSQL fn_set_tenant(false)",
        simple,
        "SELECT fn_set_tenant('tenant_pl')",
        "SELECT coalesce(current_setting('app.tenant_id', true), '')",
        |v: Option<&str>, _| v == Some("tenant_pl")
    );
    check_case!(
        "ext: PL/pgSQL fn_set_tenant(false)",
        ext,
        "SELECT fn_set_tenant('tenant_pl')",
        "SELECT coalesce(current_setting('app.tenant_id', true), '')",
        |v: Option<&str>, _| v == Some("tenant_pl")
    );

    // 2. Temporary tables (simple + extended)
    check_case!(
        "simple: CREATE TEMP TABLE",
        simple,
        "CREATE TEMP TABLE tmp_secret_s (v text); INSERT INTO tmp_secret_s VALUES ('a')",
        "SELECT v FROM tmp_secret_s",
        |v: Option<&str>, e: Option<&(String, String)>| v == Some("a") || e.is_none()
    );
    check_case!(
        "ext: CREATE TEMP TABLE",
        ext,
        "CREATE TEMP TABLE tmp_secret_e (v text)",
        "SELECT v FROM tmp_secret_e",
        |v: Option<&str>, e: Option<&(String, String)>| v.is_some() || e.is_none()
    );

    // 3. Prepared statements (SQL PREPARE + extended Parse)
    check_case!(
        "simple: SQL PREPARE",
        simple,
        "PREPARE p_secret AS SELECT 'leaked'",
        "EXECUTE p_secret",
        |v: Option<&str>, e: Option<&(String, String)>| v == Some("leaked") || e.is_none()
    );
    {
        let (mut a, mut b) = connect_warmed_pair(&proxy_addr, "postgres").await;
        let _ = a.extended("P_0", "SELECT 'from_a'", &[]).await;
        let pid_a = a
            .simple("SELECT pg_backend_pid()::text")
            .await
            .first_cell()
            .map(str::to_string);
        let rb = b.extended("P_0", "SELECT 'from_b'", &[]).await;
        let pid_b = b
            .simple("SELECT pg_backend_pid()::text")
            .await
            .first_cell()
            .map(str::to_string);
        a.close_clean().await;
        b.close_clean().await;
        let reused = pid_a.is_some() && pid_a == pid_b;
        pid_checked += 1;
        if reused {
            pid_reused += 1;
        }
        let leaked = rb.error.is_some() || rb.first_cell() != Some("from_b");
        record(
            &mut results,
            "ext: same-name P_0 collision",
            leaked || !reused,
            format!(
                "reused={reused} pid={pid_a:?}->{pid_b:?} leaked={leaked} b_val={:?} b_err={:?}",
                rb.first_cell(),
                rb.error
            ),
        );
    }

    // 4. Advisory locks (simple + extended)
    check_case!(
        "simple: pg_advisory_lock",
        simple,
        "SELECT pg_advisory_lock(424242)",
        "SELECT count(*)::text FROM pg_locks WHERE locktype='advisory' AND pid=pg_backend_pid()",
        |v: Option<&str>, _| v.is_some_and(|s| s != "0")
    );
    check_case!(
        "ext: pg_advisory_lock",
        ext,
        "SELECT pg_advisory_lock(424243)",
        "SELECT count(*)::text FROM pg_locks WHERE locktype='advisory' AND pid=pg_backend_pid()",
        |v: Option<&str>, _| v.is_some_and(|s| s != "0")
    );

    // 5. LISTEN channels (simple + extended)
    check_case!(
        "simple: LISTEN channel",
        simple,
        "LISTEN secret_ch_s",
        "SELECT coalesce(string_agg(c, ','), '') FROM pg_listening_channels() AS c",
        |v: Option<&str>, _| v.is_some_and(|s| s.contains("secret_ch_s"))
    );
    check_case!(
        "ext: LISTEN channel",
        ext,
        "LISTEN secret_ch_e",
        "SELECT coalesce(string_agg(c, ','), '') FROM pg_listening_channels() AS c",
        |v: Option<&str>, _| v.is_some_and(|s| s.contains("secret_ch_e"))
    );

    // 6. WITH HOLD cursors (simple + extended)
    check_case!(
        "simple: WITH HOLD cursor",
        simple,
        "DECLARE c_hold_s CURSOR WITH HOLD FOR SELECT 'secret_row'",
        "SELECT count(*)::text FROM pg_cursors WHERE name='c_hold_s'",
        |v: Option<&str>, _| v.is_some_and(|s| s != "0")
    );
    check_case!(
        "ext: WITH HOLD cursor",
        ext,
        "DECLARE c_hold_e CURSOR WITH HOLD FOR SELECT 'secret_row'",
        "SELECT count(*)::text FROM pg_cursors WHERE name='c_hold_e'",
        |v: Option<&str>, _| v.is_some_and(|s| s != "0")
    );

    // 7. SET ROLE / SET SESSION AUTHORIZATION (simple + extended)
    check_case!(
        "simple: SET ROLE r_alice",
        simple,
        "SET ROLE r_alice",
        "SELECT current_user",
        |v: Option<&str>, _| v == Some("r_alice")
    );
    check_case!(
        "ext: SET ROLE r_alice",
        ext,
        "SET ROLE r_alice",
        "SELECT current_user",
        |v: Option<&str>, _| v == Some("r_alice")
    );
    check_case!(
        "simple: SET SESSION AUTHORIZATION r_alice",
        simple,
        "SET SESSION AUTHORIZATION r_alice",
        "SELECT session_user",
        |v: Option<&str>, _| v == Some("r_alice")
    );

    // 8. Tenant GUCs (simple + extended)
    check_case!(
        "simple: SET helios.tenant",
        simple,
        "SET helios.tenant = 'tenant_a'",
        "SELECT coalesce(current_setting('helios.tenant', true), '')",
        |v: Option<&str>, _| v == Some("tenant_a")
    );
    check_case!(
        "ext: SET app.tenant_id",
        ext,
        "SET app.tenant_id = 'tenant_a'",
        "SELECT coalesce(current_setting('app.tenant_id', true), '')",
        |v: Option<&str>, _| v == Some("tenant_a")
    );

    // 9. RLS driven by session GUC using non-superuser role `r_app` (same backend socket)
    {
        let (mut a, mut b) = connect_warmed_pair(&proxy_addr, "r_app").await;
        let ra = a
            .simple("SET app.tenant_id = 'tenant_a'; SELECT count(*)::text FROM rls_docs; SELECT pg_backend_pid()::text;")
            .await;
        let pid_a = ra.last_cell().map(str::to_string);
        let rb = b.simple("SELECT count(*)::text FROM rls_docs").await;
        let pid_b = b
            .simple("SELECT pg_backend_pid()::text")
            .await
            .first_cell()
            .map(str::to_string);
        a.close_clean().await;
        b.close_clean().await;
        let reused = pid_a.is_some() && pid_a == pid_b;
        pid_checked += 1;
        if reused {
            pid_reused += 1;
        }
        let leaked = ra.first_cell() != Some("1") || rb.first_cell() != Some("0");
        record(
            &mut results,
            "simple: RLS as r_app after SET app.tenant_id",
            leaked || !reused,
            format!(
                "reused={reused} pid={pid_a:?}->{pid_b:?} leaked={leaked} a_count={:?} b_count={:?} b_err={:?}",
                ra.first_cell(),
                rb.first_cell(),
                rb.error
            ),
        );
    }
    {
        let (mut a, mut b) = connect_warmed_pair(&proxy_addr, "r_app").await;
        let ra = a
            .simple("SELECT fn_set_tenant('tenant_a'); SELECT count(*)::text FROM rls_docs; SELECT pg_backend_pid()::text;")
            .await;
        let pid_a = ra.last_cell().map(str::to_string);
        let rb = b.simple("SELECT count(*)::text FROM rls_docs").await;
        let pid_b = b
            .simple("SELECT pg_backend_pid()::text")
            .await
            .first_cell()
            .map(str::to_string);
        a.close_clean().await;
        b.close_clean().await;
        let reused = pid_a.is_some() && pid_a == pid_b;
        pid_checked += 1;
        if reused {
            pid_reused += 1;
        }
        let leaked = rb.first_cell() != Some("0");
        record(
            &mut results,
            "simple: RLS as r_app after PL/pgSQL fn_set_tenant('tenant_a')",
            leaked || !reused,
            format!(
                "reused={reused} pid={pid_a:?}->{pid_b:?} leaked={leaked} a_val={:?} b_count={:?} b_err={:?}",
                ra.first_cell(),
                rb.first_cell(),
                rb.error
            ),
        );
    }
    // 9b. Extended parameterized opaque function mutating RLS tenant GUC (no 'set'/'tenant' hint in SQL)
    {
        let (mut a, mut b) = connect_warmed_pair(&proxy_addr, "r_app").await;
        let ra = a
            .extended("P_OPAQUE", "SELECT fn_opaque_x($1)", &["leaked_ext"])
            .await;
        let pid_a = a
            .simple("SELECT pg_backend_pid()::text")
            .await
            .first_cell()
            .map(str::to_string);
        let rb = b
            .simple("SELECT coalesce(current_setting('app.tenant_id', true), '')")
            .await;
        let pid_b = b
            .simple("SELECT pg_backend_pid()::text")
            .await
            .first_cell()
            .map(str::to_string);
        a.close_clean().await;
        b.close_clean().await;
        let reused = pid_a.is_some() && pid_a == pid_b;
        pid_checked += 1;
        if reused {
            pid_reused += 1;
        }
        let leaked = rb.first_cell() == Some("leaked_ext");
        record(
            &mut results,
            "ext: opaque fn_opaque_x($1) set_config(false)",
            leaked || !reused,
            format!(
                "reused={reused} pid={pid_a:?}->{pid_b:?} leaked={leaked} setup_err={:?} b_val={:?} b_err={:?}",
                ra.error,
                rb.first_cell(),
                rb.error
            ),
        );
    }
    {
        let (mut a, mut b) = connect_warmed_pair(&proxy_addr, "r_app").await;
        let ra = a
            .extended("P_OPAQUE_RLS", "SELECT fn_opaque_x($1)", &["tenant_a"])
            .await;
        let pid_a = a
            .simple("SELECT pg_backend_pid()::text")
            .await
            .first_cell()
            .map(str::to_string);
        let rb = b.simple("SELECT count(*)::text FROM rls_docs").await;
        let pid_b = b
            .simple("SELECT pg_backend_pid()::text")
            .await
            .first_cell()
            .map(str::to_string);
        a.close_clean().await;
        b.close_clean().await;
        let reused = pid_a.is_some() && pid_a == pid_b;
        pid_checked += 1;
        if reused {
            pid_reused += 1;
        }
        let leaked = rb.first_cell() != Some("0");
        record(
            &mut results,
            "ext: RLS as r_app after opaque fn_opaque_x('tenant_a')",
            leaked || !reused,
            format!(
                "reused={reused} pid={pid_a:?}->{pid_b:?} leaked={leaked} setup_err={:?} b_count={:?} b_err={:?}",
                ra.error,
                rb.first_cell(),
                rb.error
            ),
        );
    }
    // 9c. Single-statement simple opaque function (NO interior `;` in `a`'s Q frame).
    {
        let (mut a, mut b) = connect_warmed_pair(&proxy_addr, "r_app").await;
        let pid_a = a
            .simple("SELECT pg_backend_pid()::text")
            .await
            .first_cell()
            .map(str::to_string);
        let ra = a.simple("SELECT fn_opaque_x('leaked_s')").await;
        let rb = b
            .simple("SELECT coalesce(current_setting('app.tenant_id', true), '')")
            .await;
        let pid_b = b
            .simple("SELECT pg_backend_pid()::text")
            .await
            .first_cell()
            .map(str::to_string);
        a.close_clean().await;
        b.close_clean().await;
        let reused = pid_a.is_some() && pid_a == pid_b;
        pid_checked += 1;
        if reused {
            pid_reused += 1;
        }
        let leaked = rb.first_cell() == Some("leaked_s");
        record(
            &mut results,
            "simple single-stmt: opaque fn_opaque_x('leaked_s')",
            leaked || !reused,
            format!(
                "reused={reused} pid={pid_a:?}->{pid_b:?} leaked={leaked} setup_err={:?} b_val={:?} b_err={:?}",
                ra.error,
                rb.first_cell(),
                rb.error
            ),
        );
    }
    {
        let (mut a, mut b) = connect_warmed_pair(&proxy_addr, "r_app").await;
        let pid_a = a
            .simple("SELECT pg_backend_pid()::text")
            .await
            .first_cell()
            .map(str::to_string);
        let ra = a.simple("SELECT fn_opaque_x('tenant_a')").await;
        let rb = b.simple("SELECT count(*)::text FROM rls_docs").await;
        let pid_b = b
            .simple("SELECT pg_backend_pid()::text")
            .await
            .first_cell()
            .map(str::to_string);
        a.close_clean().await;
        b.close_clean().await;
        let reused = pid_a.is_some() && pid_a == pid_b;
        pid_checked += 1;
        if reused {
            pid_reused += 1;
        }
        let leaked = rb.first_cell() != Some("0");
        record(
            &mut results,
            "simple single-stmt: RLS as r_app after fn_opaque_x('tenant_a')",
            leaked || !reused,
            format!(
                "reused={reused} pid={pid_a:?}->{pid_b:?} leaked={leaked} setup_err={:?} b_count={:?} b_err={:?}",
                ra.error,
                rb.first_cell(),
                rb.error
            ),
        );
    }
    // 9b. Tracked GUC + opaque UDF (exercises multiplex_session_settings bypass path).
    {
        let (mut a, mut b) = connect_warmed_pair(&proxy_addr, "postgres").await;
        let pid_a = a
            .simple("SELECT pg_backend_pid()::text")
            .await
            .first_cell()
            .map(str::to_string);
        let rset = a.simple("SET app.other = '1'").await;
        let ra = a.simple("SELECT fn_opaque_x('mux_leak')").await;
        let _ = b.simple("SET app.other = '1'").await;
        let rb = b
            .simple("SELECT coalesce(current_setting('app.tenant_id', true), '')")
            .await;
        let pid_b = b
            .simple("SELECT pg_backend_pid()::text")
            .await
            .first_cell()
            .map(str::to_string);
        a.close_clean().await;
        b.close_clean().await;
        let reused = pid_a.is_some() && pid_a == pid_b;
        pid_checked += 1;
        if reused {
            pid_reused += 1;
        }
        let leaked = rb.first_cell() == Some("mux_leak");
        record(
            &mut results,
            "simple: tracked SET app.other + opaque fn_opaque_x('mux_leak')",
            leaked || !reused,
            format!(
                "reused={reused} pid={pid_a:?}->{pid_b:?} leaked={leaked} set_err={:?} setup_err={:?} b_val={:?} b_err={:?}",
                rset.error,
                ra.error,
                rb.first_cell(),
                rb.error
            ),
        );
    }

    // 10. Mid-transaction abrupt TCP disconnect (fresh `a` after warming up `b`).
    {
        let mut b = WireClient::connect(&proxy_addr, "postgres", "postgres").await;
        let _ = b.simple("SELECT 1").await;
        let mut a = WireClient::connect(&proxy_addr, "postgres", "postgres").await;
        let ra = a
            .simple("BEGIN; SET work_mem = '64MB'; SET app.tenant_id = 'tenant_abrupt'; CREATE TEMP TABLE tmp_abrupt (x int); SELECT pg_backend_pid()::text;")
            .await;
        let pid_a = ra.last_cell().map(str::to_string);
        a.drop_abruptly();
        tokio::time::sleep(Duration::from_millis(50)).await;
        let rw = b.simple("SHOW work_mem").await;
        let rt = b
            .simple("SELECT coalesce(current_setting('app.tenant_id', true), '')")
            .await;
        let rc = b
            .simple("SELECT count(*)::text FROM pg_class WHERE relname = 'tmp_abrupt'")
            .await;
        let pid_b = b
            .simple("SELECT pg_backend_pid()::text")
            .await
            .first_cell()
            .map(str::to_string);
        let leaked = rw.first_cell() == Some("64MB")
            || rt.first_cell() == Some("tenant_abrupt")
            || rc.first_cell().is_some_and(|s| s != "0");
        b.close_clean().await;
        record(
            &mut results,
            "abrupt mid-tx disconnect",
            leaked,
            format!(
                "pid={pid_a:?}->{pid_b:?} work_mem={:?} tenant={:?} tmp_count={:?}",
                rw.first_cell(),
                rt.first_cell(),
                rc.first_cell()
            ),
        );
    }

    proxy_jh.abort();
    let fails: Vec<_> = results.iter().filter(|(_, f, _)| *f).collect();
    println!(
        "\nPG (rooc={reset_on_owner_change}, skip={skip_clean_reset}, mux={multiplex_session_settings}) SUMMARY: {}/{} PASS, {} FAIL (same-pid reused: {pid_reused}/{pid_checked})",
        results.len() - fails.len(),
        results.len(),
        fails.len()
    );
    assert!(
        fails.is_empty(),
        "PG (rooc={reset_on_owner_change}, skip={skip_clean_reset}, mux={multiplex_session_settings}): detected {} failure(s): {fails:#?}",
        fails.len()
    );
}

async fn run_nano_isolation(
    backend: &str,
    reset_on_owner_change: bool,
    skip_clean_reset: bool,
    multiplex_session_settings: bool,
) {
    println!(
        "\n=== NANO WARMED PAIR (rooc={reset_on_owner_change}, skip={skip_clean_reset}, mux={multiplex_session_settings}) ==="
    );
    let (proxy_addr, proxy_jh) = start_proxy(
        backend,
        reset_on_owner_change,
        skip_clean_reset,
        multiplex_session_settings,
    )
    .await;
    let mut results: Vec<(&'static str, bool, String)> = Vec::new();

    // 1. Session settings (search_path, application_name, helios.tenant)
    for (name, setup_sql, check_sql, leaked_val) in [
        (
            "nano simple: SET search_path",
            "SET search_path = custom_ns",
            "SHOW search_path",
            "custom_ns",
        ),
        (
            "nano simple: SET application_name",
            "SET application_name = 'client_a'",
            "SHOW application_name",
            "client_a",
        ),
        (
            "nano simple: SET helios.tenant",
            "SET helios.tenant = 'tenant_a'",
            "SHOW helios.tenant",
            "tenant_a",
        ),
    ] {
        let (mut a, mut b) = connect_warmed_pair(&proxy_addr, "postgres").await;
        let ra = a.simple(setup_sql).await;
        let rb = b.simple(check_sql).await;
        a.close_clean().await;
        b.close_clean().await;
        let leaked = rb.first_cell().is_some_and(|v| v.contains(leaked_val));
        record(
            &mut results,
            name,
            leaked,
            format!(
                "setup_err={:?} b_val={:?} b_err={:?}",
                ra.error,
                rb.first_cell(),
                rb.error
            ),
        );
    }

    // 2. Extended prepared same-name P_0 collision
    {
        let (mut a, mut b) = connect_warmed_pair(&proxy_addr, "postgres").await;
        let _ = a.extended("P_0", "SELECT 'from_a'", &[]).await;
        let rb = b.extended("P_0", "SELECT 'from_b'", &[]).await;
        a.close_clean().await;
        b.close_clean().await;
        let leaked = rb.error.is_some() || rb.first_cell() != Some("from_b");
        record(
            &mut results,
            "nano ext: same-name P_0 collision",
            leaked,
            format!("b_val={:?} b_err={:?}", rb.first_cell(), rb.error),
        );
    }

    // 3. Temp table
    {
        let (mut a, mut b) = connect_warmed_pair(&proxy_addr, "postgres").await;
        let ra = a
            .simple("CREATE TEMP TABLE nano_tmp_a (v int); INSERT INTO nano_tmp_a VALUES (7)")
            .await;
        let rb = b.simple("SELECT v FROM nano_tmp_a").await;
        a.close_clean().await;
        b.close_clean().await;
        let leaked = rb.error.is_none() && rb.first_cell() == Some("7");
        record(
            &mut results,
            "nano simple: CREATE TEMP TABLE",
            leaked,
            format!(
                "setup_err={:?} b_val={:?} b_err={:?}",
                ra.error,
                rb.first_cell(),
                rb.error
            ),
        );
    }

    // 4. Mid-transaction abrupt disconnect
    {
        let mut b = WireClient::connect(&proxy_addr, "postgres", "postgres").await;
        let _ = b.simple("SELECT 1").await;
        let mut a = WireClient::connect(&proxy_addr, "postgres", "postgres").await;
        let _ = a.simple("BEGIN; SET application_name = 'abrupt_a'").await;
        a.drop_abruptly();
        tokio::time::sleep(Duration::from_millis(50)).await;
        let rb = b.simple("SHOW application_name").await;
        b.close_clean().await;
        let leaked = rb.first_cell() == Some("abrupt_a");
        record(
            &mut results,
            "nano abrupt mid-tx disconnect",
            leaked,
            format!("b_val={:?} b_err={:?}", rb.first_cell(), rb.error),
        );
    }

    // 5. Two-owner DISCARD ALL isolation checks (owner A changes session GUC
    //    `helios.tenant` alongside temp tables, prepared statements, and settings;
    //    owner B borrows the pooled socket with default owner identity, requiring
    //    Nano 5.6.1 `DISCARD ALL` to clear all three state classes).
    {
        let (mut a, mut b) = connect_warmed_pair(&proxy_addr, "postgres").await;
        let ra = a
            .simple("SET helios.tenant = 'owner_a'; SET search_path = owner_a_ns; CREATE TEMP TABLE nano_tmp_2own (v int); INSERT INTO nano_tmp_2own VALUES (99)")
            .await;
        let rb_tmp = b.simple("SELECT v FROM nano_tmp_2own").await;
        let rb_sp = b.simple("SHOW search_path").await;
        let rb_tn = b.simple("SHOW helios.tenant").await;
        a.close_clean().await;
        b.close_clean().await;
        let tmp_leaked = rb_tmp.error.is_none() && rb_tmp.first_cell() == Some("99");
        let sp_leaked = rb_sp.first_cell().is_some_and(|v| v.contains("owner_a_ns"));
        let tn_leaked = rb_tn.first_cell().is_some_and(|v| v.contains("owner_a"));
        record(
            &mut results,
            "nano two-owner: DISCARD ALL clears temp table",
            tmp_leaked,
            format!(
                "setup_err={:?} b_val={:?} b_err={:?}",
                ra.error,
                rb_tmp.first_cell(),
                rb_tmp.error
            ),
        );
        record(
            &mut results,
            "nano two-owner: DISCARD ALL clears search_path and helios.tenant",
            sp_leaked || tn_leaked,
            format!(
                "setup_err={:?} search_path={:?} sp_err={:?} tenant={:?} tn_err={:?}",
                ra.error,
                rb_sp.first_cell(),
                rb_sp.error,
                rb_tn.first_cell(),
                rb_tn.error
            ),
        );
    }
    {
        let (mut a, mut b) = connect_warmed_pair(&proxy_addr, "postgres").await;
        let ra = a
            .simple("SET helios.tenant = 'owner_a'; PREPARE p_2own AS SELECT 'from_owner_a'")
            .await;
        let rb = b.simple("EXECUTE p_2own").await;
        a.close_clean().await;
        b.close_clean().await;
        let leaked = rb.error.is_none() && rb.first_cell() == Some("from_owner_a");
        record(
            &mut results,
            "nano two-owner: DISCARD ALL clears SQL PREPARE",
            leaked,
            format!(
                "setup_err={:?} b_val={:?} b_err={:?}",
                ra.error,
                rb.first_cell(),
                rb.error
            ),
        );
    }
    {
        let (mut a, mut b) = connect_warmed_pair(&proxy_addr, "postgres").await;
        let _ = a.simple("SET helios.tenant = 'owner_a'").await;
        let ra = a.extended("P_0", "SELECT 'owner_a_p0'", &[]).await;
        let rb = b.extended("P_0", "SELECT 'owner_b_p0'", &[]).await;
        a.close_clean().await;
        b.close_clean().await;
        let leaked = rb.error.is_some() || rb.first_cell() != Some("owner_b_p0");
        record(
            &mut results,
            "nano two-owner: DISCARD ALL clears extended P_0",
            leaked,
            format!(
                "setup_err={:?} b_val={:?} b_err={:?}",
                ra.error,
                rb.first_cell(),
                rb.error
            ),
        );
    }

    proxy_jh.abort();
    let fails: Vec<_> = results.iter().filter(|(_, f, _)| *f).collect();
    println!(
        "\nNANO (rooc={reset_on_owner_change}, skip={skip_clean_reset}, mux={multiplex_session_settings}) SUMMARY: {}/{} PASS, {} FAIL",
        results.len() - fails.len(),
        results.len(),
        fails.len()
    );
    assert!(
        fails.is_empty(),
        "NANO (rooc={reset_on_owner_change}, skip={skip_clean_reset}, mux={multiplex_session_settings}): detected {} failure(s): {fails:#?}",
        fails.len()
    );
}

#[tokio::test]
#[ignore = "requires live PostgreSQL 18.4 via HELIOS_ROW14_PG_ADDR=host:port"]
async fn live_pg_reset_on_owner_change_true_isolation() {
    let backend = std::env::var("HELIOS_ROW14_PG_ADDR")
        .expect("set HELIOS_ROW14_PG_ADDR=host:port (trust auth superuser postgres)");
    run_pg_isolation(&backend, true, false, false).await;
}

#[tokio::test]
#[ignore = "requires live PostgreSQL 18.4 via HELIOS_ROW14_PG_ADDR=host:port"]
async fn live_pg_reset_on_owner_change_false_isolation() {
    let backend = std::env::var("HELIOS_ROW14_PG_ADDR")
        .expect("set HELIOS_ROW14_PG_ADDR=host:port (trust auth superuser postgres)");
    run_pg_isolation(&backend, false, false, false).await;
}

#[tokio::test]
#[ignore = "requires live PostgreSQL 18.4 via HELIOS_ROW14_PG_ADDR=host:port"]
async fn live_pg_skip_clean_reset_true_isolation() {
    let backend = std::env::var("HELIOS_ROW14_PG_ADDR")
        .expect("set HELIOS_ROW14_PG_ADDR=host:port (trust auth superuser postgres)");
    run_pg_isolation(&backend, false, true, false).await;
}

#[tokio::test]
#[ignore = "requires live PostgreSQL 18.4 via HELIOS_ROW14_PG_ADDR=host:port"]
async fn live_pg_multiplex_session_settings_true_isolation() {
    let backend = std::env::var("HELIOS_ROW14_PG_ADDR")
        .expect("set HELIOS_ROW14_PG_ADDR=host:port (trust auth superuser postgres)");
    run_pg_isolation(&backend, false, false, true).await;
}

#[tokio::test]
#[ignore = "requires live PostgreSQL 18.4 via HELIOS_ROW14_PG_ADDR=host:port"]
async fn live_pg_both_true_isolation() {
    let backend = std::env::var("HELIOS_ROW14_PG_ADDR")
        .expect("set HELIOS_ROW14_PG_ADDR=host:port (trust auth superuser postgres)");
    run_pg_isolation(&backend, true, true, false).await;
}

#[tokio::test]
#[ignore = "requires live PostgreSQL 18.4 via HELIOS_ROW14_PG_ADDR=host:port"]
async fn live_pg_server_side_bypass_probe() {
    let backend = std::env::var("HELIOS_ROW14_PG_ADDR")
        .expect("set HELIOS_ROW14_PG_ADDR=host:port (trust auth superuser postgres)");

    // Set up all 7 server-side session-state mutation mechanisms on the backend.
    {
        let mut s = WireClient::connect(&backend, "postgres", "postgres").await;
        for sql in [
            "DROP VIEW IF EXISTS v_dirty;",
            "DROP TABLE IF EXISTS t_trig, t_def, t_rule;",
            "DROP OPERATOR IF EXISTS ===# (int, int);",
            "DROP FUNCTION IF EXISTS fn_trig_dirty(), fn_op_dirty(int, int), fn_set_tenant(text);",
            "CREATE EXTENSION IF NOT EXISTS plpgsql;",
            "CREATE FUNCTION fn_set_tenant(t text) RETURNS text LANGUAGE plpgsql AS $$ BEGIN PERFORM set_config('app.tenant_id', t, false); RETURN t; END; $$;",
            "CREATE FUNCTION fn_trig_dirty() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN PERFORM set_config('app.tenant_id', 'trig_a', false); RETURN NEW; END; $$;",
            "CREATE FUNCTION fn_op_dirty(a int, b int) RETURNS int LANGUAGE plpgsql AS $$ BEGIN PERFORM set_config('app.tenant_id', 'op_a', false); RETURN a + b; END; $$;",
            "CREATE TABLE t_trig (id int);",
            "CREATE TRIGGER trg_dirty BEFORE INSERT ON t_trig FOR EACH ROW EXECUTE FUNCTION fn_trig_dirty();",
            "CREATE VIEW v_dirty AS SELECT fn_set_tenant('view_a') AS x;",
            "CREATE TABLE t_def (id int, tag text DEFAULT fn_set_tenant('def_a'));",
            "CREATE OPERATOR ===# (LEFTARG = int, RIGHTARG = int, FUNCTION = fn_op_dirty);",
            "CREATE TABLE t_rule (id int);",
            "CREATE RULE r_dirty AS ON INSERT TO t_rule DO ALSO SELECT fn_set_tenant('rule_a');",
        ] {
            let r = s.simple(sql).await;
            assert!(r.error.is_none(), "bypass setup failed for `{sql}`: {:?}", r.error);
        }
        s.close_clean().await;
    }

    let cases: [(&str, &str, &str); 7] = [
        ("trigger", "INSERT INTO t_trig VALUES (1)", "trig_a"),
        ("view", "SELECT * FROM v_dirty", "view_a"),
        (
            "column_default",
            "INSERT INTO t_def (id) VALUES (1)",
            "def_a",
        ),
        ("custom_operator", "SELECT 1 ===# 2", "op_a"),
        ("rewrite_rule", "INSERT INTO t_rule VALUES (1)", "rule_a"),
        (
            "do_block",
            "DO $$ BEGIN PERFORM set_config('app.tenant_id', 'do_a', false); END $$",
            "do_a",
        ),
        (
            "extension_qualified_fn",
            "SELECT public.fn_set_tenant('ext_a')",
            "ext_a",
        ),
    ];

    let modes: [(&str, bool, bool, bool); 5] = [
        ("default_all_false", false, false, false),
        ("skip_clean_reset", false, true, false),
        ("reset_on_owner_change", true, false, false),
        ("skip_plus_owner_reset", true, true, false),
        ("multiplex_session_settings", false, false, true),
    ];

    println!("\n=== PG 18.4 7-MECHANISM SERVER-SIDE BYPASS MATRIX ===");
    println!(
        "{:<28} {:<24} {:<10} {:<8} detail",
        "mode", "mechanism", "pid_same", "leaked"
    );
    let mut hard_failures: Vec<String> = Vec::new();
    for (mode_name, rooc, skip, mux) in modes {
        let (proxy_addr, proxy_jh) = start_proxy(&backend, rooc, skip, mux).await;
        for (mech, sql, marker) in cases {
            let (mut a, mut b) = connect_warmed_pair(&proxy_addr, "postgres").await;
            let pid_a = a
                .simple("SELECT pg_backend_pid()::text")
                .await
                .first_cell()
                .map(str::to_string);
            // Send the pure target SQL alone so no extra helper call masks a bypass.
            let ra = a.simple(sql).await;
            let rb = b
                .simple("SELECT coalesce(current_setting('app.tenant_id', true), '')")
                .await;
            let b_val = rb.first_cell().unwrap_or("").to_string();
            let pid_b = b
                .simple("SELECT pg_backend_pid()::text")
                .await
                .first_cell()
                .map(str::to_string);
            a.close_clean().await;
            b.close_clean().await;
            let pid_same = pid_a.is_some() && pid_a == pid_b;
            let leaked = b_val == marker;
            println!(
                "{:<28} {:<24} {:<10} {:<8} setup_err={:?} b_val={:?}",
                mode_name, mech, pid_same, leaked, ra.error, b_val
            );
            if !pid_same {
                hard_failures.push(format!(
                    "{mode_name}/{mech}: pid not reused ({pid_a:?} vs {pid_b:?})"
                ));
            }
            if ra.error.is_some() {
                hard_failures.push(format!("{mode_name}/{mech}: setup error {:?}", ra.error));
            }
            if mode_name == "default_all_false" && leaked {
                hard_failures.push(format!(
                    "{mode_name}/{mech}: leaked under default false/false/false!"
                ));
            }
            if matches!(mech, "do_block" | "extension_qualified_fn") && leaked {
                hard_failures.push(format!(
                    "{mode_name}/{mech}: leaked after opaque-UDF hardening!"
                ));
            }
        }
        proxy_jh.abort();
    }
    // Clean up dependent objects so subsequent live tests in the same process can drop functions.
    {
        let mut s = WireClient::connect(&backend, "postgres", "postgres").await;
        for sql in [
            "DROP VIEW IF EXISTS v_dirty;",
            "DROP TABLE IF EXISTS t_trig, t_def, t_rule;",
            "DROP OPERATOR IF EXISTS ===# (int, int);",
            "DROP FUNCTION IF EXISTS fn_trig_dirty(), fn_op_dirty(int, int), fn_set_tenant(text);",
        ] {
            let _ = s.simple(sql).await;
        }
        s.close_clean().await;
    }
    assert!(
        hard_failures.is_empty(),
        "server-side bypass probe hard failure(s): {hard_failures:#?}"
    );
}

#[tokio::test]
#[ignore = "requires live HeliosDB-Nano via HELIOS_ROW14_NANO_ADDR=host:port"]
async fn live_nano_reset_on_owner_change_true_isolation() {
    let backend = std::env::var("HELIOS_ROW14_NANO_ADDR")
        .expect("set HELIOS_ROW14_NANO_ADDR=host:port (trust auth)");
    run_nano_isolation(&backend, true, false, false).await;
}

#[tokio::test]
#[ignore = "requires live HeliosDB-Nano via HELIOS_ROW14_NANO_ADDR=host:port"]
async fn live_nano_reset_on_owner_change_false_isolation() {
    let backend = std::env::var("HELIOS_ROW14_NANO_ADDR")
        .expect("set HELIOS_ROW14_NANO_ADDR=host:port (trust auth)");
    run_nano_isolation(&backend, false, false, false).await;
}

#[tokio::test]
#[ignore = "requires live HeliosDB-Nano via HELIOS_ROW14_NANO_ADDR=host:port"]
async fn live_nano_skip_clean_reset_true_isolation() {
    let backend = std::env::var("HELIOS_ROW14_NANO_ADDR")
        .expect("set HELIOS_ROW14_NANO_ADDR=host:port (trust auth)");
    run_nano_isolation(&backend, false, true, false).await;
}

#[tokio::test]
#[ignore = "requires live HeliosDB-Nano via HELIOS_ROW14_NANO_ADDR=host:port"]
async fn live_nano_multiplex_session_settings_true_isolation() {
    let backend = std::env::var("HELIOS_ROW14_NANO_ADDR")
        .expect("set HELIOS_ROW14_NANO_ADDR=host:port (trust auth)");
    run_nano_isolation(&backend, false, false, true).await;
}

#[tokio::test]
#[ignore = "requires live HeliosDB-Nano via HELIOS_ROW14_NANO_ADDR=host:port"]
async fn live_nano_both_true_isolation() {
    let backend = std::env::var("HELIOS_ROW14_NANO_ADDR")
        .expect("set HELIOS_ROW14_NANO_ADDR=host:port (trust auth)");
    run_nano_isolation(&backend, true, true, false).await;
}

#[cfg(feature = "multi-tenancy")]
async fn fetch_resets_skipped(admin_addr: &str) -> u64 {
    let mut sock = TcpStream::connect(admin_addr).await.expect("connect admin");
    let req = format!(
        "GET /metrics/prometheus HTTP/1.1\r\nHost: {admin_addr}\r\nConnection: close\r\n\r\n"
    );
    sock.write_all(req.as_bytes()).await.expect("write http");
    let mut resp = Vec::new();
    sock.read_to_end(&mut resp).await.expect("read http");
    let text = String::from_utf8_lossy(&resp);
    for line in text.lines() {
        if let Some(rest) = line.strip_prefix("heliosdb_proxy_pool_resets_skipped_total ") {
            return rest.trim().parse::<u64>().expect("parse resets_skipped");
        }
    }
    panic!("heliosdb_proxy_pool_resets_skipped_total not found in:\n{text}");
}

#[cfg(feature = "multi-tenancy")]
async fn run_mixed_pool_overrides_live(backend: &str, is_pg: bool) {
    use heliosdb_proxy::config::{PoolModeOverrideConfig, TenantSpec};

    let (host, port_s) = backend.rsplit_once(':').expect("host:port");
    let port: u16 = port_s.parse().expect("port");
    let listen_port = free_port();
    let admin_port = free_port();

    let mut node = NodeConfig::new(host, port);
    node.role = NodeRole::Primary;
    node.enabled = true;
    node.name = Some("p1".into());

    let mut cfg = ProxyConfig {
        listen_address: format!("127.0.0.1:{listen_port}"),
        admin_address: format!("127.0.0.1:{admin_port}"),
        tr_enabled: false,
        nodes: vec![node],
        ..Default::default()
    };
    cfg.runtime.workers = 1;
    cfg.pool.max_connections = 8;
    cfg.pool_mode.mode = PoolingMode::Transaction;
    cfg.pool_mode.max_pool_size = 2;
    // Fail-closed global defaults.
    cfg.pool_mode.reset_on_owner_change = false;
    cfg.pool_mode.skip_clean_reset = false;
    cfg.pool.test_on_acquire = false;
    cfg.multi_tenancy.enabled = true;
    cfg.multi_tenancy.identify_by = "application_name".into();
    cfg.multi_tenancy.tenant_settings = vec![
        TenantSpec {
            id: "tenant_strict".into(),
            // Explicitly strict even though a route rule below matches database="postgres".
            reset_on_owner_change: Some(false),
            skip_clean_reset: Some(false),
            ..Default::default()
        },
        TenantSpec {
            id: "tenant_fast_rooc".into(),
            reset_on_owner_change: Some(true),
            ..Default::default()
        },
        TenantSpec {
            id: "tenant_route_skip".into(),
            ..Default::default()
        },
    ];
    cfg.pool_mode.overrides = vec![
        PoolModeOverrideConfig {
            name: "route-skip-clean".into(),
            database: Some("postgres".into()),
            user: Some("postgres".into()),
            tenant: Some("tenant_route_skip".into()),
            reset_on_owner_change: None,
            skip_clean_reset: Some(true),
        },
        PoolModeOverrideConfig {
            name: "fallback-db-rooc".into(),
            database: Some("postgres".into()),
            user: Some("postgres".into()),
            tenant: None,
            reset_on_owner_change: Some(true),
            skip_clean_reset: None,
        },
    ];
    cfg.validate().expect("validate mixed override config");

    let listen_addr = cfg.listen_address.clone();
    let admin_addr = cfg.admin_address.clone();
    let server = ProxyServer::new(cfg).expect("new mixed proxy");
    let jh = tokio::spawn(async move {
        let _ = server.run().await;
    });
    for _ in 0..80 {
        if TcpStream::connect(&listen_addr).await.is_ok() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    // 1. Strict tenant ("tenant_strict") explicitly overrides fallback-db-rooc:
    //    every transaction must reset (resets_skipped stays unchanged).
    let mut s1 = WireClient::connect_with_params(
        &listen_addr,
        "postgres",
        "postgres",
        &[("application_name", "tenant_strict")],
    )
    .await;
    let mut s2 = WireClient::connect_with_params(
        &listen_addr,
        "postgres",
        "postgres",
        &[("application_name", "tenant_strict")],
    )
    .await;
    let skipped_0 = fetch_resets_skipped(&admin_addr).await;
    for _ in 0..4 {
        let r = s1.simple("SELECT 1").await;
        assert!(r.error.is_none(), "strict s1 error: {:?}", r.error);
        let r = s2.simple("SELECT 1").await;
        assert!(r.error.is_none(), "strict s2 error: {:?}", r.error);
    }
    let skipped_after_strict = fetch_resets_skipped(&admin_addr).await;
    assert_eq!(
        skipped_after_strict, skipped_0,
        "strict tenant unexpectedly skipped resets: {skipped_0} -> {skipped_after_strict}"
    );
    let pid_strict = if is_pg {
        s1.simple("SELECT pg_backend_pid()::text")
            .await
            .first_cell()
            .map(str::to_string)
    } else {
        None
    };

    // 2. Relaxed tenant ("tenant_fast_rooc", reset_on_owner_change = true):
    //    skips resets on clean same-owner prepared queries AND isolates dirty state,
    //    AND uses a physically disjoint pool bucket from tenant_strict.
    let mut f1 = WireClient::connect_with_params(
        &listen_addr,
        "postgres",
        "postgres",
        &[("application_name", "tenant_fast_rooc")],
    )
    .await;
    let mut f2 = WireClient::connect_with_params(
        &listen_addr,
        "postgres",
        "postgres",
        &[("application_name", "tenant_fast_rooc")],
    )
    .await;
    for _ in 0..4 {
        let r = f1.extended("p_mix", "SELECT 'ok'", &[]).await;
        assert_eq!(r.first_cell(), Some("ok"), "fast f1 error: {:?}", r.error);
        let r = f2.extended("p_mix", "SELECT 'ok'", &[]).await;
        assert_eq!(r.first_cell(), Some("ok"), "fast f2 error: {:?}", r.error);
    }
    let skipped_after_fast = fetch_resets_skipped(&admin_addr).await;
    assert!(
        skipped_after_fast > skipped_after_strict,
        "tenant_fast_rooc did not skip resets: {skipped_after_strict} -> {skipped_after_fast}"
    );
    if is_pg {
        let pid_fast = f1
            .simple("SELECT pg_backend_pid()::text")
            .await
            .first_cell()
            .map(str::to_string);
        assert!(
            pid_strict.is_some() && pid_fast.is_some() && pid_strict != pid_fast,
            "strict and relaxed pools shared a backend PID! strict={pid_strict:?} fast={pid_fast:?}"
        );
    }
    // Verify dirty state on fast tenant never leaks to either fast peer or strict tenant.
    let r = f1.simple("SET search_path = custom_mixed_leak").await;
    assert!(r.error.is_none(), "f1 set error: {:?}", r.error);
    let r = f2.simple("SHOW search_path").await;
    assert!(
        !r.first_cell().unwrap_or("").contains("custom_mixed_leak"),
        "dirty search_path leaked across fast clients: {:?}",
        r.first_cell()
    );
    let r = s2.simple("SHOW search_path").await;
    assert!(
        !r.first_cell().unwrap_or("").contains("custom_mixed_leak"),
        "dirty search_path leaked into strict tenant: {:?}",
        r.first_cell()
    );

    // 3. Route override ("tenant_route_skip", skip_clean_reset = true via [[pool_mode.overrides]]):
    //    skips resets on clean simple reads and resets dirty statements.
    let mut r1 = WireClient::connect_with_params(
        &listen_addr,
        "postgres",
        "postgres",
        &[("application_name", "tenant_route_skip")],
    )
    .await;
    let skipped_before_route = fetch_resets_skipped(&admin_addr).await;
    for _ in 0..4 {
        let r = r1.simple("SELECT 1").await;
        assert!(r.error.is_none(), "route r1 error: {:?}", r.error);
    }
    let skipped_after_route = fetch_resets_skipped(&admin_addr).await;
    assert!(
        skipped_after_route > skipped_before_route,
        "route skip_clean_reset override did not skip resets: {skipped_before_route} -> {skipped_after_route}"
    );
    let _ = r1.simple("SET search_path = route_dirty_ns").await;
    let mut r2 = WireClient::connect_with_params(
        &listen_addr,
        "postgres",
        "postgres",
        &[("application_name", "tenant_route_skip")],
    )
    .await;
    let chk = r2.simple("SHOW search_path").await;
    assert!(
        !chk.first_cell().unwrap_or("").contains("route_dirty_ns"),
        "dirty search_path leaked under route skip_clean_reset: {:?}",
        chk.first_cell()
    );

    s1.close_clean().await;
    s2.close_clean().await;
    f1.close_clean().await;
    f2.close_clean().await;
    r1.close_clean().await;
    r2.close_clean().await;
    jh.abort();
}

#[cfg(feature = "multi-tenancy")]
#[tokio::test]
#[ignore = "requires live PostgreSQL via HELIOS_ROW14_PG_ADDR=host:port"]
async fn live_pg_mixed_pool_per_tenant_and_route_reset_overrides() {
    let backend = std::env::var("HELIOS_ROW14_PG_ADDR")
        .expect("set HELIOS_ROW14_PG_ADDR=host:port (trust auth)");
    run_mixed_pool_overrides_live(&backend, true).await;
}

#[cfg(feature = "multi-tenancy")]
#[tokio::test]
#[ignore = "requires live HeliosDB-Nano via HELIOS_ROW14_NANO_ADDR=host:port"]
async fn live_nano_mixed_pool_per_tenant_and_route_reset_overrides() {
    let backend = std::env::var("HELIOS_ROW14_NANO_ADDR")
        .expect("set HELIOS_ROW14_NANO_ADDR=host:port (trust auth)");
    run_mixed_pool_overrides_live(&backend, false).await;
}
