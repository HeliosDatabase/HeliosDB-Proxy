//! SDK-73: startup `options` lifting (`helios.tenant`, `helios.min_lsn`,
//! `helios.resume_token`, plain aliases `tenant`/`min_lsn`/`resume_token`,
//! and `[multi_tenancy] identify_by`) and startup `helios.min_lsn` validation.

use super::scripted_pg::*;
use super::*;
use crate::config::StandbyReads;
use std::sync::Mutex as StdMutex;

fn parse_startup_params(body: &[u8]) -> HashMap<String, String> {
    let mut out = HashMap::new();
    // Skip 4-byte protocol version.
    let mut rest = body.get(4..).unwrap_or(&[]);
    while !rest.is_empty() && rest[0] != 0 {
        let Some(k_end) = rest.iter().position(|&b| b == 0) else {
            break;
        };
        let key = String::from_utf8_lossy(&rest[..k_end]).into_owned();
        rest = &rest[k_end + 1..];
        let Some(v_end) = rest.iter().position(|&b| b == 0) else {
            break;
        };
        let val = String::from_utf8_lossy(&rest[..v_end]).into_owned();
        rest = &rest[v_end + 1..];
        out.insert(key, val);
    }
    out
}

/// Minimal scripted PG backend that records every received `StartupMessage`
/// parameter map as well as every simple `Query` text.
struct InspectingPg {
    addr: SocketAddr,
    startups: Arc<StdMutex<Vec<HashMap<String, String>>>>,
    queries: Arc<StdMutex<Vec<String>>>,
}

impl InspectingPg {
    async fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let startups = Arc::new(StdMutex::new(Vec::new()));
        let queries = Arc::new(StdMutex::new(Vec::new()));
        let startups_loop = Arc::clone(&startups);
        let queries_loop = Arc::clone(&queries);
        tokio::spawn(async move {
            while let Ok((mut sock, _)) = listener.accept().await {
                let startups = Arc::clone(&startups_loop);
                let queries = Arc::clone(&queries_loop);
                tokio::spawn(async move {
                    let startup_body = loop {
                        let Ok(len) = sock.read_u32().await else {
                            return;
                        };
                        let mut body = vec![0u8; (len as usize).saturating_sub(4)];
                        if sock.read_exact(&mut body).await.is_err() {
                            return;
                        }
                        if body.len() >= 4
                            && u32::from_be_bytes(body[..4].try_into().unwrap()) == 80_877_103
                        {
                            if sock.write_all(b"N").await.is_err() {
                                return;
                            }
                            continue;
                        }
                        break body;
                    };
                    startups
                        .lock()
                        .unwrap()
                        .push(parse_startup_params(&startup_body));

                    let hello = [
                        wire(b'R', &[0, 0, 0, 0]),
                        wire(b'K', &[0, 0, 0, 1, 0, 0, 0, 2]),
                        wire(b'Z', b"I"),
                    ]
                    .concat();
                    if sock.write_all(&hello).await.is_err() {
                        return;
                    }
                    loop {
                        let mut header = [0u8; 5];
                        if sock.read_exact(&mut header).await.is_err() {
                            return;
                        }
                        let len = u32::from_be_bytes(header[1..].try_into().unwrap()) as usize;
                        let mut body = vec![0u8; len.saturating_sub(4)];
                        if sock.read_exact(&mut body).await.is_err() {
                            return;
                        }
                        match header[0] {
                            b'X' => return,
                            b'Q' => {
                                let sql =
                                    String::from_utf8_lossy(&body[..body.len().saturating_sub(1)])
                                        .into_owned();
                                queries.lock().unwrap().push(sql);
                                let mut reply = wire(b'C', b"SELECT 1\0");
                                reply.extend_from_slice(&wire(b'Z', b"I"));
                                if sock.write_all(&reply).await.is_err() {
                                    return;
                                }
                            }
                            _ => {}
                        }
                    }
                });
            }
        });
        Self {
            addr,
            startups,
            queries,
        }
    }

    fn startups(&self) -> Vec<HashMap<String, String>> {
        self.startups.lock().unwrap().clone()
    }

    fn queries(&self) -> Vec<String> {
        self.queries.lock().unwrap().clone()
    }
}

async fn read_startup_error(
    server: &ProxyServer,
    config: &ProxyConfig,
    params: &[(&str, &str)],
) -> (String, String) {
    let (proxy, mut s) = pair().await;
    let peer = proxy.peer_addr().unwrap();
    let task = tokio::spawn(ProxyServer::handle_client(
        proxy,
        peer,
        server.state.clone(),
        Arc::new(config.clone()),
        server.shutdown_tx.clone(),
    ));
    s.write_all(&startup_bytes_with_params(params))
        .await
        .unwrap();
    let frame = tokio::time::timeout(TEST_TIMEOUT, async {
        let mut header = [0u8; 5];
        s.read_exact(&mut header).await.unwrap();
        let len = u32::from_be_bytes(header[1..].try_into().unwrap()) as usize;
        let mut out = header.to_vec();
        out.resize(len + 1, 0);
        s.read_exact(&mut out[5..]).await.unwrap();
        out
    })
    .await
    .expect("expected startup ErrorResponse frame");
    assert_eq!(frame[0], b'E', "expected ErrorResponse, got {frame:?}");
    let _ = tokio::time::timeout(TEST_TIMEOUT, task).await;
    ProxyServer::error_response_fields(&frame)
}

#[test]
fn lift_startup_options_handles_forms_escapes_aliases_and_precedence() {
    let mut cfg = test_config();
    cfg.multi_tenancy.enabled = true;
    cfg.multi_tenancy.identify_by = "application_name".into();

    // 1. `-c x=y`, `-cx=y`, `--x=y`, plain aliases, backslash escapes, and
    //    re-encoding of kept words with spaces/backslashes.
    let mut params: HashMap<String, String> = [
        ("user", "app"),
        (
            "options",
            r"-c work_mem=4MB -c tenant=acme\ corp -cmin_lsn=0/16B3748 --resume_token=tok=1 -c search_path=a\\b -c application_name=my\ app -c note=hello\ world",
        ),
    ]
    .into_iter()
    .map(|(k, v)| (k.to_string(), v.to_string()))
    .collect();

    ProxyServer::lift_startup_options(&mut params, &cfg);

    assert_eq!(
        params.get("helios.tenant").map(String::as_str),
        Some("acme corp")
    );
    assert_eq!(
        params.get("helios.min_lsn").map(String::as_str),
        Some("0/16B3748")
    );
    assert_eq!(
        params.get("helios.resume_token").map(String::as_str),
        Some("tok=1")
    );
    assert_eq!(
        params.get("application_name").map(String::as_str),
        Some("my app")
    );
    assert!(!params.contains_key("tenant"));
    assert!(!params.contains_key("min_lsn"));
    assert!(!params.contains_key("resume_token"));

    let remaining = params
        .get("options")
        .expect("non-lifted options must remain");
    assert!(!remaining.contains("tenant"), "{remaining}");
    assert!(!remaining.contains("min_lsn"), "{remaining}");
    assert!(!remaining.contains("resume_token"), "{remaining}");
    assert!(!remaining.contains("application_name"), "{remaining}");
    assert_eq!(
        ProxyServer::options_settings(remaining),
        vec![
            ("work_mem".to_string(), "4MB".to_string()),
            ("search_path".to_string(), r"a\b".to_string()),
            ("note".to_string(), "hello world".to_string()),
        ]
    );

    // Idempotent when called again.
    let snapshot = params.clone();
    ProxyServer::lift_startup_options(&mut params, &cfg);
    assert_eq!(params, snapshot);

    // 2. Drops `options` completely when every setting was lifted.
    let mut only_lifted: HashMap<String, String> = [
        ("user", "app"),
        ("options", "-c helios.tenant=acme --min_lsn=0/10"),
    ]
    .into_iter()
    .map(|(k, v)| (k.to_string(), v.to_string()))
    .collect();
    ProxyServer::lift_startup_options(&mut only_lifted, &cfg);
    assert_eq!(
        only_lifted.get("helios.tenant").map(String::as_str),
        Some("acme")
    );
    assert_eq!(
        only_lifted.get("helios.min_lsn").map(String::as_str),
        Some("0/10")
    );
    assert!(
        !only_lifted.contains_key("options"),
        "empty options must be dropped: {only_lifted:?}"
    );

    // 3. Precedence (PostgreSQL last-wins): value in `options` overrides top-level,
    //    and a later setting in `options` overrides an earlier one (including
    //    between plain alias and `helios.*` form).
    let mut prec: HashMap<String, String> = [
        ("user", "app"),
        ("helios.tenant", "top-level"),
        ("helios.min_lsn", "0/1"),
        (
            "options",
            "-c helios.tenant=first -c tenant=second --helios.min_lsn=0/2 -cmin_lsn=0/3",
        ),
    ]
    .into_iter()
    .map(|(k, v)| (k.to_string(), v.to_string()))
    .collect();
    ProxyServer::lift_startup_options(&mut prec, &cfg);
    assert_eq!(
        prec.get("helios.tenant").map(String::as_str),
        Some("second")
    );
    assert_eq!(prec.get("helios.min_lsn").map(String::as_str), Some("0/3"));
    assert!(!prec.contains_key("options"));

    // 4. `identify_by = "user"` or `"database"` is NEVER lifted from `options`
    //    (cannot override protocol login user/database via `-c`).
    cfg.multi_tenancy.identify_by = "user".into();
    let mut guarded: HashMap<String, String> =
        [("user", "real_user"), ("options", "-c user=spoofed")]
            .into_iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();
    ProxyServer::lift_startup_options(&mut guarded, &cfg);
    assert_eq!(guarded.get("user").map(String::as_str), Some("real_user"));
    assert_eq!(
        guarded.get("options").map(String::as_str),
        Some("-c user=spoofed")
    );
}

#[test]
fn parse_startup_causal_lsn_rejects_malformed_min_lsn_and_resume_token() {
    let valid_tok = crate::lsn::ResumeToken::new(0x3000, "app".into()).encode(Some("k"));
    let ok_params: HashMap<String, String> = [
        ("helios.min_lsn", "0/2000"),
        ("helios.resume_token", valid_tok.as_str()),
    ]
    .into_iter()
    .map(|(k, v)| (k.to_string(), v.to_string()))
    .collect();
    assert_eq!(
        ProxyServer::parse_startup_causal_lsn(&ok_params, Some("k")),
        Ok(Some(0x3000))
    );

    let zero_params: HashMap<String, String> = [("helios.min_lsn".into(), "0/0".into())].into();
    assert_eq!(
        ProxyServer::parse_startup_causal_lsn(&zero_params, None),
        Ok(None)
    );

    for bad in ["", "garbage", "0/123456789", "-1", "1/2/3"] {
        let p: HashMap<String, String> = [("helios.min_lsn".into(), bad.into())].into();
        let err = ProxyServer::parse_startup_causal_lsn(&p, None)
            .expect_err("malformed helios.min_lsn must be rejected");
        assert!(err.contains("helios.min_lsn"), "{bad}: {err}");
    }

    let bad_tok: HashMap<String, String> =
        [("helios.resume_token".into(), "not-a-token".into())].into();
    let err = ProxyServer::parse_startup_causal_lsn(&bad_tok, Some("k"))
        .expect_err("malformed helios.resume_token must be rejected");
    assert!(err.contains("helios.resume_token"), "{err}");
}

/// Wire-level SDK-73 proof:
/// 1) `options=-c helios.tenant=acme` pins the tenant (client cap enforced and
///    row filter applied), drops empty `options`, and forwards `helios.tenant=acme`.
/// 2) `options=-c tenant=acme -c work_mem=4MB` lifts the plain alias so plain
///    `tenant` never reaches the backend inside `options`.
/// 3) `options=-c min_lsn=garbage` and `-c resume_token=garbage` are refused at
///    startup with SQLSTATE `22023` before touching the backend.
#[tokio::test]
async fn wire_startup_options_pins_tenant_strips_plain_aliases_and_refuses_bad_min_lsn() {
    let backend = InspectingPg::start().await;

    let mut cfg = single_node_config(backend.addr);
    cfg.multi_tenancy.enabled = true;
    cfg.multi_tenancy.identify_by = "helios.tenant".into();
    cfg.multi_tenancy.tenants = vec!["acme".into(), "beta".into()];
    cfg.multi_tenancy.max_clients_per_tenant = 1;
    #[cfg(feature = "multi-tenancy")]
    {
        cfg.multi_tenancy.tenant_tables = vec!["orders".into()];
        cfg.multi_tenancy.tenant_column = "tenant_id".into();
    }

    let server = ProxyServer::new(cfg.clone()).unwrap();

    // 1. Connect with `options = "-c helios.tenant=acme"` -> pins tenant `acme`,
    //    drops empty `options`, enforces tenant cap and row filter.
    let mut acme_client = PgClient::connect_with_params(
        &server,
        &cfg,
        &[
            ("user", "app"),
            ("database", "app"),
            ("options", "-c helios.tenant=acme"),
        ],
    )
    .await;

    let startups = backend.startups();
    assert_eq!(startups.len(), 1);
    assert_eq!(
        startups[0].get("helios.tenant").map(String::as_str),
        Some("acme")
    );
    assert!(
        !startups[0].contains_key("options"),
        "empty options must be dropped before forwarding to backend: {:?}",
        startups[0]
    );

    // Second session for the same tenant via plain alias `-c tenant=acme` hits
    // the tenant's `max_clients_per_tenant = 1` cap -> proves lift ran BEFORE
    // tenant admission for both `helios.tenant` and plain `tenant`!
    #[cfg(feature = "multi-tenancy")]
    {
        let (code, msg) = read_startup_error(
            &server,
            &cfg,
            &[
                ("user", "app"),
                ("database", "app"),
                ("options", "-c tenant=acme"),
            ],
        )
        .await;
        assert_eq!(
            code, "53300",
            "expected tenant cap refusal, got {code}: {msg}"
        );
        assert!(msg.contains("acme"), "{msg}");
    }

    // Query from pinned `acme` session reaches the backend and gets row-level
    // tenant isolation when `multi-tenancy` is compiled in.
    assert_eq!(
        tag_of(&acme_client.query("SELECT id FROM orders").await).as_deref(),
        Some("SELECT 1")
    );
    let qs = backend.queries();
    let last = qs.last().expect("query forwarded");
    assert!(last.contains("orders"), "expected query on orders: {last}");
    #[cfg(feature = "multi-tenancy")]
    assert!(
        last.to_lowercase().contains("tenant_id") && last.contains("acme"),
        "expected row filter for tenant acme, got: {last}"
    );

    // 2. Connect as `beta` using plain alias `-c tenant=beta -c work_mem=4MB`:
    //    plain `tenant` is stripped from `options` and lifted to `helios.tenant`,
    //    while `-c work_mem=4MB` stays in `options`.
    let _beta_client = PgClient::connect_with_params(
        &server,
        &cfg,
        &[
            ("user", "app"),
            ("database", "app"),
            ("options", "-c tenant=beta -c work_mem=4MB"),
        ],
    )
    .await;
    let startups = backend.startups();
    assert_eq!(startups.len(), 2);
    assert_eq!(
        startups[1].get("helios.tenant").map(String::as_str),
        Some("beta")
    );
    assert!(!startups[1].contains_key("tenant"));
    assert_eq!(
        startups[1].get("options").map(String::as_str),
        Some("-c work_mem=4MB")
    );

    // 3. Invalid `min_lsn` in `options` (`-c min_lsn=garbage`) is refused at
    //    startup with SQLSTATE `22023` and NEVER dials the backend.
    drop(acme_client);
    let conns_before = backend.startups().len();
    let (code, msg) = read_startup_error(
        &server,
        &cfg,
        &[
            ("user", "app"),
            ("database", "app"),
            ("options", "-c min_lsn=garbage"),
        ],
    )
    .await;
    assert_eq!(code, "22023", "bad min_lsn must fail with 22023: {msg}");
    assert!(msg.contains("helios.min_lsn"), "{msg}");
    assert_eq!(
        backend.startups().len(),
        conns_before,
        "bad min_lsn must be refused before dialing backend"
    );

    // Also refuse invalid `resume_token` in `options`.
    let (code, msg) = read_startup_error(
        &server,
        &cfg,
        &[
            ("user", "app"),
            ("database", "app"),
            ("options", "--resume_token=not-a-valid-token"),
        ],
    )
    .await;
    assert_eq!(
        code, "22023",
        "bad resume_token must fail with 22023: {msg}"
    );
    assert!(msg.contains("helios.resume_token"), "{msg}");
    assert_eq!(backend.startups().len(), conns_before);
}

/// Wire-level SDK-73 proof that a valid `-c min_lsn=0/2000` in `options`
/// enforces causal LSN routing identically to `SET helios.min_lsn`.
#[tokio::test]
async fn wire_startup_options_min_lsn_enforces_causal_standby_routing() {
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

    let server = ProxyServer::new(cfg.clone()).unwrap();
    let p_addr = primary.addr.to_string();
    let lag_addr = standby_lag.addr.to_string();
    let ok_addr = standby_ok.addr.to_string();

    {
        let mut map = (*server.state.health.load_full()).clone();
        if let Some(nh) = map.get_mut(&p_addr) {
            nh.primary_lsn = Some(0x3000);
        }
        if let Some(nh) = map.get_mut(&lag_addr) {
            nh.replay_lsn = Some(0x1000);
            nh.replication_lag_bytes = Some(0x2000);
        }
        if let Some(nh) = map.get_mut(&ok_addr) {
            nh.replay_lsn = Some(0x2500);
            nh.replication_lag_bytes = Some(0x500);
        }
        server
            .state
            .latest_primary_lsn
            .fetch_max(0x3000, Ordering::AcqRel);
        server.state.health.store(Arc::new(map));
        ProxyServer::publish_routing(&server.state);
    }

    let mut client = PgClient::connect_with_params(
        &server,
        &cfg,
        &[
            ("user", "app"),
            ("database", "app"),
            ("options", "-c min_lsn=0/2000"),
        ],
    )
    .await;

    for _ in 0..4 {
        assert_eq!(
            tag_of(&client.query("SELECT id FROM items").await).as_deref(),
            Some("SELECT 1")
        );
    }
    assert_eq!(
        standby_lag.count("SELECT id FROM items"),
        0,
        "lagging standby (0x1000 < 0x2000) must not serve reads"
    );
    assert_eq!(
        standby_ok.count("SELECT id FROM items"),
        4,
        "caught-up standby (0x2500 >= 0x2000) must serve reads"
    );
}
