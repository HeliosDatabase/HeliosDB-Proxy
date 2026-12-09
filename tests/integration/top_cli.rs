//! Integration tests for `heliosdb-proxy top`, `GET /api/db/vitals`,
//! `GET/POST /api/admin/tune`, and `POST /api/admin/tune/undo`.

use super::common_tmp;
use heliosdb_proxy::config::ProxyConfig;
use heliosdb_proxy::server::ProxyServer;
use heliosdb_proxy::top::canvas::ViewTab;
use heliosdb_proxy::top::poller::Poller;
use heliosdb_proxy::top::{self, TopArgs};
use serde_json::json;
use std::net::TcpListener as StdTcpListener;
use std::sync::atomic::{AtomicU16, Ordering};
use std::sync::Arc;
use std::time::Duration;

fn free_port() -> u16 {
    static NEXT_PORT: AtomicU16 = AtomicU16::new(30600);
    for _ in 0..2000 {
        let p = NEXT_PORT.fetch_add(1, Ordering::Relaxed);
        let candidate = if p >= 32500 { 30600 + (p % 1900) } else { p };
        if StdTcpListener::bind(("127.0.0.1", candidate)).is_ok() {
            return candidate;
        }
    }
    let l = StdTcpListener::bind("127.0.0.1:0").expect("bind ephemeral");
    l.local_addr().unwrap().port()
}

async fn wait_admin_health(admin_port: u16) {
    let client = reqwest::Client::new();
    let url = format!("http://127.0.0.1:{admin_port}/healthz");
    for _ in 0..100 {
        if let Ok(r) = client.get(&url).send().await {
            if r.status().is_success() {
                return;
            }
        }
        tokio::time::sleep(Duration::from_millis(40)).await;
    }
    panic!("admin server on port {admin_port} did not come up");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn multi_proxy_top_poller_tune_persist_undo_and_rbac() {
    let dir = common_tmp::tempdir();
    let backend_port = free_port();
    let mut admins = Vec::new();
    let mut cfg_paths = Vec::new();
    let mut handles = Vec::new();

    for i in 0..2 {
        let listen_port = free_port();
        let admin_port = free_port();
        let cfg_path = dir.path().join(format!("proxy-{i}.toml"));
        let toml_text = format!(
            r#"
listen_address = "127.0.0.1:{listen_port}"
admin_address = "127.0.0.1:{admin_port}"
admin_token = "top-tok-123"
tr_enabled = true

[[nodes]]
host = "127.0.0.1"
port = {backend_port}
role = "primary"

[load_balancer]
read_strategy = "round_robin"
read_write_split = true

[lag_routing]
enabled = false
max_lag_bytes = 8388608
causal_token_secret = "keep-this-secret-intact"

[fleet]
enabled = false
node_id = "proxy-{i}"

[admin.db_vitals]
enabled = true
cache_ttl_ms = 500
query_timeout_ms = 500
password = "vitals-secret-never-lost"
"#
        );
        std::fs::write(&cfg_path, toml_text).unwrap();
        let cfg = ProxyConfig::from_file(cfg_path.to_str().unwrap()).expect("valid config");
        let server = Arc::new(
            ProxyServer::new(cfg)
                .expect("proxy server")
                .with_config_path(Some(cfg_path.display().to_string())),
        );
        let bg = server.clone();
        let jh = tokio::spawn(async move {
            let _ = bg.run().await;
        });
        wait_admin_health(admin_port).await;
        admins.push(format!("http://127.0.0.1:{admin_port}"));
        cfg_paths.push(cfg_path);
        handles.push((server, jh));
    }

    let client = reqwest::Client::new();

    // 1. RBAC enforcement on new endpoints
    let unauth_tune = client
        .get(format!("{}/api/admin/tune", admins[0]))
        .send()
        .await
        .unwrap();
    assert_eq!(unauth_tune.status().as_u16(), 401);
    let unauth_vitals = client
        .get(format!("{}/api/db/vitals", admins[0]))
        .send()
        .await
        .unwrap();
    assert_eq!(unauth_vitals.status().as_u16(), 401);

    // 2. Authorized /api/admin/tune and /api/db/vitals (gracefully reports unreachable mock backend)
    let vitals_resp = client
        .get(format!("{}/api/db/vitals", admins[0]))
        .bearer_auth("top-tok-123")
        .send()
        .await
        .unwrap();
    assert_eq!(vitals_resp.status().as_u16(), 200);
    let vitals_json: serde_json::Value = vitals_resp.json().await.unwrap();
    assert_eq!(vitals_json["enabled"], true);
    assert_eq!(vitals_json["cluster"]["nodes_total"], 1);
    assert_eq!(vitals_json["cluster"]["nodes_reachable"], 0);

    // 3. Ephemeral tune (Enter semantics) updates RAM + sha256 without touching disk
    let orig_disk = std::fs::read_to_string(&cfg_paths[0]).unwrap();
    let eph_resp = client
        .post(format!("{}/api/admin/tune", admins[0]))
        .bearer_auth("top-tok-123")
        .json(&json!({
            "read_strategy": "least_connections",
            "write_timeout_secs": 42,
            "persist": false
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(eph_resp.status().as_u16(), 200);
    let eph_json: serde_json::Value = eph_resp.json().await.unwrap();
    assert_eq!(eph_json["persisted"], false);
    assert_eq!(eph_json["current"]["read_strategy"], "least_connections");
    assert_eq!(eph_json["current"]["write_timeout_secs"], 42);
    assert_eq!(std::fs::read_to_string(&cfg_paths[0]).unwrap(), orig_disk);

    // 4. Persisted tune (Ctrl+S semantics) writes proxy.toml while keeping skipped secrets
    let persist_resp = client
        .post(format!("{}/api/admin/tune", admins[0]))
        .bearer_auth("top-tok-123")
        .json(&json!({
            "max_lag_bytes": 16777216u64,
            "persist": true
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(persist_resp.status().as_u16(), 200);
    let after_disk = std::fs::read_to_string(&cfg_paths[0]).unwrap();
    assert!(after_disk.contains("16777216"));
    assert!(after_disk.contains("keep-this-secret-intact"));
    assert!(after_disk.contains("vitals-secret-never-lost"));

    // Undo restores the TOML file (before persisted change)
    let undo_resp = client
        .post(format!("{}/api/admin/tune/undo", admins[0]))
        .bearer_auth("top-tok-123")
        .send()
        .await
        .unwrap();
    assert_eq!(undo_resp.status().as_u16(), 200);
    assert_eq!(std::fs::read_to_string(&cfg_paths[0]).unwrap(), orig_disk);

    // 5. Cluster Poller + `heliosdb-proxy top --once` across both proxies
    let eps_csv = admins.join(",");
    let mut poller = Poller::new(
        admins.clone(),
        Some("top-tok-123".into()),
        Duration::from_secs(2),
        &[],
        false,
    )
    .unwrap();
    let frame = poller.poll_once(ViewTab::ClusterShards, None).await;
    assert_eq!(frame.proxies.len(), 2);
    assert!(frame.proxies.iter().all(|p| p.reachable));
    assert!(
        !frame.config_in_sync,
        "proxy-0 was tuned ephemerally relative to proxy-1"
    );

    let exit_ascii = top::run_cli(TopArgs {
        admin: admins[0].clone(),
        endpoints: Some(eps_csv.clone()),
        token: Some("top-tok-123".into()),
        interval_ms: 500,
        timeout_ms: 2000,
        db_urls: vec![],
        no_db_vitals: false,
        ascii: true,
        once: true,
        json: false,
        view: 1,
        tab: None,
        width: Some(120),
        height: Some(36),
        history_secs: 60,
    })
    .await;
    assert_eq!(exit_ascii, 0);

    let exit_json = top::run_cli(TopArgs {
        admin: admins[0].clone(),
        endpoints: Some(eps_csv),
        token: Some("top-tok-123".into()),
        interval_ms: 500,
        timeout_ms: 2000,
        db_urls: vec![],
        no_db_vitals: false,
        ascii: true,
        once: true,
        json: true,
        view: 2,
        tab: None,
        width: Some(120),
        height: Some(36),
        history_secs: 60,
    })
    .await;
    assert_eq!(exit_json, 0);

    for (server, jh) in handles {
        server.shutdown();
        jh.abort();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires live PostgreSQL backend (HELIOS_TEST_PG_HOST/PORT/USER/PASSWORD/DB)"]
async fn live_postgres_db_vitals_and_top_once() {
    let host = std::env::var("HELIOS_TEST_PG_HOST").unwrap_or_else(|_| "127.0.0.1".into());
    let port: u16 = std::env::var("HELIOS_TEST_PG_PORT")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(5432);
    let user = std::env::var("HELIOS_TEST_PG_USER").unwrap_or_else(|_| "postgres".into());
    let pass = std::env::var("HELIOS_TEST_PG_PASSWORD").ok();
    let db = std::env::var("HELIOS_TEST_PG_DB").unwrap_or_else(|_| "postgres".into());

    let dir = common_tmp::tempdir();
    let cfg_path = dir.path().join("proxy.toml");
    let listen_port = free_port();
    let admin_port = free_port();
    let pass_line = pass
        .as_deref()
        .map(|p| format!("password = \"{p}\"\n"))
        .unwrap_or_default();
    let toml_text = format!(
        r#"
listen_address = "127.0.0.1:{listen_port}"
admin_address = "127.0.0.1:{admin_port}"

[[nodes]]
host = "{host}"
port = {port}
role = "primary"

[admin.db_vitals]
user = "{user}"
database = "{db}"
{pass_line}
"#
    );
    std::fs::write(&cfg_path, toml_text).unwrap();
    let cfg = ProxyConfig::from_file(cfg_path.to_str().unwrap()).unwrap();
    let server = Arc::new(
        ProxyServer::new(cfg)
            .unwrap()
            .with_config_path(Some(cfg_path.display().to_string())),
    );
    let bg = server.clone();
    let jh = tokio::spawn(async move {
        let _ = bg.run().await;
    });
    wait_admin_health(admin_port).await;

    let admin_url = format!("http://127.0.0.1:{admin_port}");
    let code = top::run_cli(TopArgs {
        admin: admin_url,
        endpoints: None,
        token: None,
        interval_ms: 500,
        timeout_ms: 2500,
        db_urls: vec![],
        no_db_vitals: false,
        ascii: false,
        once: true,
        json: false,
        view: 1,
        tab: None,
        width: Some(120),
        height: Some(36),
        history_secs: 60,
    })
    .await;
    assert_eq!(code, 0);

    server.shutdown();
    jh.abort();
}
