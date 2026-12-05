//! Integration tests for `heliosdb-proxy shard` CLI (`PX-W09`):
//! - Live multi-proxy `status`, `skew`, `advisor` (`--apply`), `what-if --live`,
//!   `apply`, and S4 `handover begin|complete` signaling with atomic `proxy.toml` sync.
//! - Live PostgreSQL 18.4 `shard discover` + `shard init --from-db` (`#[ignore]`).

use super::common_tmp;
use heliosdb_proxy::config::ProxyConfig;
use heliosdb_proxy::server::ProxyServer;
use heliosdb_proxy::shard_cli::{
    self, AddTableArgs, AdvisorArgs, ApplyArgs, DiscoverArgs, HandoverArgs, HandoverOp, InitArgs,
    KeylessWriteCli, ShardAction, ShardArgs, ShardFunctionCli, WhatIfArgs,
};
use serde_json::Value;
use std::net::TcpListener as StdTcpListener;
use std::sync::atomic::{AtomicU16, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

fn free_port() -> u16 {
    static NEXT_PORT: AtomicU16 = AtomicU16::new(28100);
    for _ in 0..2000 {
        let p = NEXT_PORT.fetch_add(1, Ordering::Relaxed);
        let candidate = if p >= 30500 { 28100 + (p % 2400) } else { p };
        if StdTcpListener::bind(("127.0.0.1", candidate)).is_ok() {
            return candidate;
        }
    }
    let l = StdTcpListener::bind("127.0.0.1:0").expect("bind ephemeral");
    l.local_addr().unwrap().port()
}

fn cli_args(endpoints: Option<String>, action: ShardAction) -> ShardArgs {
    ShardArgs {
        admin: "http://127.0.0.1:9090".into(),
        endpoints,
        token: None,
        timeout_secs: 5,
        json: true,
        action,
    }
}

async fn wait_admin_ready(admin_port: u16) {
    let client = reqwest::Client::new();
    let url = format!("http://127.0.0.1:{admin_port}/api/sharding/status");
    for _ in 0..100 {
        if let Ok(resp) = client.get(&url).send().await {
            if resp.status().is_success() {
                return;
            }
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("admin API on port {admin_port} did not become ready");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn live_multi_proxy_shard_cli_apply_advisor_what_if_and_handover() {
    let dir = common_tmp::tempdir();
    let cfg_path = dir.path().join("proxy.toml");
    let queries_path = dir.path().join("workload.sql");

    // Create validated config via `shard init` with two mock backend ports.
    let b0 = free_port();
    let b1 = free_port();
    let (code, _) = shard_cli::execute(&cli_args(
        None,
        ShardAction::Init(InitArgs {
            nodes: vec![format!("127.0.0.1:{b0}"), format!("127.0.0.1:{b1}")],
            tables: vec!["orders:tenant_id:text@orders_g".into()],
            reference: vec!["currencies".into()],
            local: vec![],
            from_db: None,
            schema: vec![],
            shard_key: None,
            reference_max_rows: 1000,
            function: ShardFunctionCli::HdbSlotV1,
            keyless_write: KeylessWriteCli::Refuse,
            two_phase_commit: true,
            journal_dir: None,
            listen: format!("127.0.0.1:{}", free_port()),
            admin_listen: format!("127.0.0.1:{}", free_port()),
            out: cfg_path.clone(),
            in_place: false,
            force: false,
            dry_run: false,
        }),
    ))
    .await;
    assert_eq!(code, 0);

    // Boot two live ProxyServers using the generated sharding config.
    let mut guards = Vec::new();
    let mut endpoints = Vec::new();
    for _ in 0..2 {
        let lp = free_port();
        let ap = free_port();
        let mut cfg = ProxyConfig::from_file(&cfg_path.to_string_lossy()).unwrap();
        cfg.listen_address = format!("127.0.0.1:{lp}");
        cfg.admin_address = format!("127.0.0.1:{ap}");
        cfg.admin_token = None;
        cfg.health.check_interval_secs = 3600;
        let server = Arc::new(ProxyServer::new(cfg).unwrap());
        let bg = server.clone();
        let handle = tokio::spawn(async move {
            let _ = bg.run().await;
        });
        guards.push(handle.abort_handle());
        for _ in 0..80 {
            if TcpStream::connect(("127.0.0.1", ap)).await.is_ok() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        wait_admin_ready(ap).await;
        endpoints.push(format!("http://127.0.0.1:{ap}"));
    }
    let eps_csv = endpoints.join(",");

    // 1. Live `shard status` and `shard skew`.
    let (code, status_out) =
        shard_cli::execute(&cli_args(Some(eps_csv.clone()), ShardAction::Status)).await;
    assert_eq!(code, 0, "{status_out}");
    let status_json: Value = serde_json::from_str(&status_out).unwrap();
    assert_eq!(status_json["ok"], true);
    assert_eq!(status_json["endpoints"][0]["body"]["table_count"], 2);

    let (code, skew_out) =
        shard_cli::execute(&cli_args(Some(eps_csv.clone()), ShardAction::Skew)).await;
    assert_eq!(code, 0, "{skew_out}");
    let skew_json: Value = serde_json::from_str(&skew_out).unwrap();
    assert_eq!(skew_json["ok"], true);

    // 2. Add a table and push live via `shard apply`.
    let (code, add_out) = shard_cli::execute(&cli_args(
        None,
        ShardAction::AddTable(AddTableArgs {
            config: cfg_path.clone(),
            spec: "invoices:tenant_id:text@orders_g".into(),
            class: None,
            function: None,
            colocation: None,
            keyless_write: None,
            residency_column: None,
            replace: false,
            push: false,
        }),
    ))
    .await;
    assert_eq!(code, 0, "{add_out}");

    let (code, apply_out) = shard_cli::execute(&cli_args(
        Some(eps_csv.clone()),
        ShardAction::Apply(ApplyArgs {
            config: cfg_path.clone(),
        }),
    ))
    .await;
    assert_eq!(code, 0, "{apply_out}");

    let (code, status2_out) =
        shard_cli::execute(&cli_args(Some(eps_csv.clone()), ShardAction::Status)).await;
    assert_eq!(code, 0);
    let status2_json: Value = serde_json::from_str(&status2_out).unwrap();
    assert_eq!(status2_json["endpoints"][0]["body"]["table_count"], 3);
    assert_eq!(status2_json["endpoints"][1]["body"]["table_count"], 3);

    // 3. Read live advisor endpoint AND verify `shard advisor --apply` via local mock advisor HTTP endpoint.
    let (code, live_adv_out) = shard_cli::execute(&cli_args(
        Some(endpoints[0].clone()),
        ShardAction::Advisor(AdvisorArgs {
            apply: false,
            config: None,
            min_ratio: 0.8,
            min_hits: 1,
            dry_run: false,
        }),
    ))
    .await;
    assert_eq!(code, 0, "{live_adv_out}");

    let mock_listener = TcpListener::bind(("127.0.0.1", free_port())).await.unwrap();
    let mock_port = mock_listener.local_addr().unwrap().port();
    let mock_handle = tokio::spawn(async move {
        if let Ok((mut sock, _)) = mock_listener.accept().await {
            let mut buf = [0u8; 2048];
            let _ = sock.read(&mut buf).await;
            let body = serde_json::json!({
                "total_queries": 5,
                "fanout_queries": 0,
                "refused_queries": 0,
                "candidate_keys": [{
                    "table": "order_items",
                    "column": "order_id",
                    "single_shard_hits": 5,
                    "total_hits": 5,
                    "single_shard_ratio": 1.0
                }],
                "colocation_recommendations": [{
                    "table_a": "orders",
                    "table_b": "order_items",
                    "co_occurrences": 5
                }],
                "hot_keys": [],
                "reason_breakdown": {}
            })
            .to_string();
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                body.len(),
                body
            );
            let _ = sock.write_all(resp.as_bytes()).await;
        }
    });
    guards.push(mock_handle.abort_handle());

    let (code, adv_out) = shard_cli::execute(&cli_args(
        Some(format!("http://127.0.0.1:{mock_port}")),
        ShardAction::Advisor(AdvisorArgs {
            apply: true,
            config: Some(cfg_path.clone()),
            min_ratio: 0.8,
            min_hits: 1,
            dry_run: false,
        }),
    ))
    .await;
    assert_eq!(code, 0, "{adv_out}");
    let adv_cfg = ProxyConfig::from_file(&cfg_path.to_string_lossy()).unwrap();
    let items_tbl = adv_cfg
        .sharding
        .tables
        .iter()
        .find(|t| t.name == "order_items")
        .expect("advisor added order_items");
    assert_eq!(items_tbl.colocation_group.as_deref(), Some("orders_g"));

    // 4. Live `what-if --live`.
    std::fs::write(
        &queries_path,
        "SELECT * FROM orders WHERE tenant_id = 'acme'\nSELECT * FROM orders\n",
    )
    .unwrap();
    let (code, wif_out) = shard_cli::execute(&cli_args(
        Some(endpoints[0].clone()),
        ShardAction::WhatIf(WhatIfArgs {
            config: cfg_path.clone(),
            queries: queries_path,
            live: true,
        }),
    ))
    .await;
    assert_eq!(code, 0, "{wif_out}");
    let wif_json: Value = serde_json::from_str(&wif_out).unwrap();
    assert_eq!(wif_json["endpoints"][0]["body"]["single_shard"], 1);

    // 5. S4 handover signaling (`begin` + `complete`) with local config sync.
    let (code, hb_out) = shard_cli::execute(&cli_args(
        Some(eps_csv.clone()),
        ShardAction::Handover(HandoverArgs {
            op: HandoverOp::Begin {
                shard: "s0".into(),
                slots: "0..1023".into(),
            },
        }),
    ))
    .await;
    assert_eq!(code, 0, "{hb_out}");

    let (code, hc_out) = shard_cli::execute(&cli_args(
        Some(eps_csv.clone()),
        ShardAction::Handover(HandoverArgs {
            op: HandoverOp::Complete {
                from: "s0".into(),
                to: "s1".into(),
                slots: "0..1023".into(),
                config: Some(cfg_path.clone()),
            },
        }),
    ))
    .await;
    assert_eq!(code, 0, "{hc_out}");

    let moved_cfg = ProxyConfig::from_file(&cfg_path.to_string_lossy()).unwrap();
    assert_eq!(moved_cfg.sharding.shards[0].slot_ranges, vec![(1024, 8191)]);
    assert_eq!(
        moved_cfg.sharding.shards[1].slot_ranges,
        vec![(0, 1023), (8192, 16383)]
    );

    for g in guards {
        g.abort();
    }
}

#[tokio::test]
#[ignore = "requires live PostgreSQL backend"]
async fn live_postgres_shard_discover_and_init_from_db() {
    use heliosdb_proxy::backend::{BackendClient, BackendConfig, TlsMode};

    if std::env::var("HELIOS_TEST_BACKEND")
        .map(|v| v.eq_ignore_ascii_case("nano"))
        .unwrap_or(false)
    {
        eprintln!(
            "[shard_cli] skipped on Nano: pg_catalog shard discovery targets PostgreSQL catalogs"
        );
        return;
    }

    let host = std::env::var("HELIOS_TEST_PG_HOST").unwrap_or_else(|_| "127.0.0.1".into());
    let port_str = std::env::var("HELIOS_TEST_PG_PORT").unwrap_or_else(|_| "25433".into());
    let port_num: u16 = port_str.parse().unwrap_or(25433);
    let user = std::env::var("HELIOS_TEST_PG_USER").unwrap_or_else(|_| "bench".into());
    let pass = std::env::var("HELIOS_TEST_PG_PASSWORD").unwrap_or_else(|_| "benchpass".into());
    let db = std::env::var("HELIOS_TEST_PG_DB").unwrap_or_else(|_| "benchdb".into());
    let url = format!("postgres://{user}:{pass}@{host}:{port_str}/{db}?sslmode=disable");

    // Ensure at least one user table exists (CI PostgreSQL starts with an empty database).
    let mut setup_client = BackendClient::connect(&BackendConfig {
        host: host.clone(),
        port: port_num,
        user: user.clone(),
        password: Some(pass.clone()),
        database: Some(db.clone()),
        application_name: Some("shard-cli-test".into()),
        tls_mode: TlsMode::Disable,
        connect_timeout: Duration::from_secs(5),
        query_timeout: Duration::from_secs(5),
        tls_config: heliosdb_proxy::backend::tls::default_client_config(),
    })
    .await
    .expect("connect to PostgreSQL for shard_cli test setup");
    setup_client
        .simple_query(
            "CREATE TABLE IF NOT EXISTS _shard_cli_probe \
             (id BIGINT PRIMARY KEY, tenant_id BIGINT NOT NULL, payload TEXT)",
        )
        .await
        .expect("create _shard_cli_probe");

    let (code, disc_out) = shard_cli::execute(&cli_args(
        None,
        ShardAction::Discover(DiscoverArgs {
            from_db: url.clone(),
            schema: vec!["public".into()],
            shard_key: None,
            reference_max_rows: 1000,
            function: ShardFunctionCli::PgHash,
        }),
    ))
    .await;
    assert_eq!(code, 0, "{disc_out}");
    let disc_json: Value = serde_json::from_str(&disc_out).unwrap();
    assert_eq!(disc_json["ok"], true);
    let table_count = disc_json["report"]["table_count"].as_u64().unwrap_or(0);
    assert!(table_count >= 1, "expected at least one table in {db}");

    let dir = common_tmp::tempdir();
    let cfg_path = dir.path().join("discovered.toml");
    let (code, init_out) = shard_cli::execute(&cli_args(
        None,
        ShardAction::Init(InitArgs {
            nodes: vec![format!("{host}:{port_str}"), "127.0.0.1:25434".into()],
            tables: vec![],
            reference: vec![],
            local: vec![],
            from_db: Some(url),
            schema: vec!["public".into()],
            shard_key: None,
            reference_max_rows: 1000,
            function: ShardFunctionCli::PgHash,
            keyless_write: KeylessWriteCli::Refuse,
            two_phase_commit: true,
            journal_dir: None,
            listen: "127.0.0.1:0".into(),
            admin_listen: "127.0.0.1:0".into(),
            out: cfg_path.clone(),
            in_place: false,
            force: false,
            dry_run: false,
        }),
    ))
    .await;
    let _ = setup_client
        .simple_query("DROP TABLE IF EXISTS _shard_cli_probe")
        .await;
    assert_eq!(code, 0, "{init_out}");
    let loaded = ProxyConfig::from_file(&cfg_path.to_string_lossy()).unwrap();
    assert!(loaded.ignored_keys.is_empty());
    assert!(loaded.sharding.enabled);
}
