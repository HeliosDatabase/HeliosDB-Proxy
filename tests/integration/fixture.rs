//! Test fixture: spawns a ProxyServer in-process and waits for it to accept connections.
//!
//! `start_proxy()` — single-node proxy; returns `None` when `HELIOS_TEST_PG_HOST` unset.
//! `start_proxy_ha()` — two-node (primary + standby) proxy; also needs `HELIOS_TEST_STANDBY_HOST`.

use heliosdb_proxy::config::{LoadBalancerConfig, NodeConfig, NodeRole, ProxyConfig, Strategy};
use heliosdb_proxy::server::ProxyServer;
use std::sync::Arc;
use std::time::Duration;
use tokio::task::{AbortHandle, JoinHandle};

/// Which backend database engine is being proxied.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[allow(dead_code)]
pub enum BackendKind {
    Postgres,
    Nano,
}

/// Connection coordinates for the backend (read from env vars).
#[derive(Debug, Clone)]
pub struct BackendInfo {
    pub host: String,
    pub port: u16,
    pub user: String,
    pub password: String,
    pub dbname: String,
    #[allow(dead_code)]
    pub kind: BackendKind,
}

/// Connection coordinates for the standby backend (read from HELIOS_TEST_STANDBY_* env vars).
#[derive(Debug, Clone)]
#[allow(dead_code)]
pub struct StandbyInfo {
    pub host: String,
    pub port: u16,
    pub user: String,
    pub password: String,
    pub dbname: String,
}

/// A running proxy instance scoped to one test.
///
/// Call [`Self::stop`] for deterministic shutdown (releasing durable journal
/// locks before a subsequent proxy reopens the same directory), or drop it to
/// signal shutdown and abort the background task.
pub struct ProxyFixture {
    pub proxy_port: u16,
    pub admin_port: u16,
    pub backend: BackendInfo,
    server: Arc<ProxyServer>,
    jh: Option<JoinHandle<()>>,
}

impl ProxyFixture {
    /// Signal graceful shutdown and wait for the server task to finish so
    /// durable journal locks are released before a restart test opens the same
    /// directory.
    pub async fn stop(mut self) {
        self.server.shutdown();
        if let Some(jh) = self.jh.take() {
            let abort = jh.abort_handle();
            if tokio::time::timeout(Duration::from_secs(5), jh)
                .await
                .is_err()
            {
                abort.abort();
            }
        }
    }
}

impl Drop for ProxyFixture {
    fn drop(&mut self) {
        self.server.shutdown();
        if let Some(jh) = self.jh.take() {
            jh.abort();
        }
    }
}

/// A running two-node (primary + standby) proxy instance.
#[allow(dead_code)]
pub struct HaFixture {
    pub proxy_port: u16,
    pub admin_port: u16,
    pub primary: BackendInfo,
    pub standby: StandbyInfo,
    abort: AbortHandle,
}

impl Drop for HaFixture {
    fn drop(&mut self) {
        self.abort.abort();
    }
}

/// Pick a unique local TCP port outside the Linux ephemeral range so parallel
/// `SO_REUSEPORT` integration fixtures cannot collide.
fn pick_free_port() -> u16 {
    super::unique_free_port()
}

/// Read standby coordinates from HELIOS_TEST_STANDBY_* env vars.
fn read_standby_info() -> Option<StandbyInfo> {
    let host = require_or_skip("HELIOS_TEST_STANDBY_HOST")?;
    let port: u16 = std::env::var("HELIOS_TEST_STANDBY_PORT")
        .unwrap_or_else(|_| "5434".into())
        .parse()
        .expect("HELIOS_TEST_STANDBY_PORT must be a u16");
    let user = std::env::var("HELIOS_TEST_STANDBY_USER")
        .or_else(|_| std::env::var("HELIOS_TEST_PG_USER"))
        .unwrap_or_else(|_| "postgres".into());
    let password = std::env::var("HELIOS_TEST_STANDBY_PASSWORD")
        .or_else(|_| std::env::var("HELIOS_TEST_PG_PASSWORD"))
        .unwrap_or_default();
    let dbname = std::env::var("HELIOS_TEST_STANDBY_DB")
        .or_else(|_| std::env::var("HELIOS_TEST_PG_DB"))
        .unwrap_or_else(|_| "postgres".into());
    Some(StandbyInfo {
        host,
        port,
        user,
        password,
        dbname,
    })
}

/// Read backend info from environment variables.
///
/// With `HELIOS_REQUIRE_LIVE=1` a missing backend variable is a hard failure
/// instead of a silent skip, so a job that claims to run live validation
/// cannot pass by skipping everything (V-01).
fn require_or_skip(name: &str) -> Option<String> {
    match std::env::var(name) {
        Ok(v) => Some(v),
        Err(_) => {
            if std::env::var("HELIOS_REQUIRE_LIVE").is_ok() {
                panic!("HELIOS_REQUIRE_LIVE is set but {name} is unset: live test cannot run");
            }
            None
        }
    }
}

fn read_backend_info() -> Option<BackendInfo> {
    let host = require_or_skip("HELIOS_TEST_PG_HOST")?;
    let port: u16 = std::env::var("HELIOS_TEST_PG_PORT")
        .unwrap_or_else(|_| "5432".into())
        .parse()
        .expect("HELIOS_TEST_PG_PORT must be a u16");
    let user = std::env::var("HELIOS_TEST_PG_USER").unwrap_or_else(|_| "postgres".into());
    let password = std::env::var("HELIOS_TEST_PG_PASSWORD").unwrap_or_default();
    let dbname = std::env::var("HELIOS_TEST_PG_DB").unwrap_or_else(|_| "postgres".into());
    let kind = match std::env::var("HELIOS_TEST_BACKEND")
        .unwrap_or_else(|_| "postgres".into())
        .as_str()
    {
        "nano" => BackendKind::Nano,
        _ => BackendKind::Postgres,
    };
    Some(BackendInfo {
        host,
        port,
        user,
        password,
        dbname,
        kind,
    })
}

/// Report an unavailable fixture, failing required-live runs instead of skipping.
fn fixture_failure<T>(message: &str) -> Option<T> {
    eprintln!("{message}");
    assert!(
        std::env::var("HELIOS_REQUIRE_LIVE").is_err(),
        "HELIOS_REQUIRE_LIVE is set: {message}"
    );
    None
}

/// Wait cooperatively so a server spawned on this same runtime can start.
async fn wait_for_tcp(addr: &str, timeout: Duration) -> bool {
    let parsed: std::net::SocketAddr = addr.parse().expect("parse socket addr");
    tokio::time::timeout(timeout, async {
        loop {
            if matches!(
                tokio::time::timeout(
                    Duration::from_millis(100),
                    tokio::net::TcpStream::connect(parsed),
                )
                .await,
                Ok(Ok(_))
            ) {
                return;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .is_ok()
}

/// Apply optional `HELIOS_TEST_RUNTIME_MODE` (`thread_per_core` | `work_stealing`)
/// and `HELIOS_TEST_RUNTIME_WORKERS` (`usize`) overrides so integration tests
/// can exercise both runtime schedulers without duplicating test binaries.
fn apply_runtime_env_overrides(config: &mut ProxyConfig) {
    if let Ok(mode) = std::env::var("HELIOS_TEST_RUNTIME_MODE") {
        match mode.trim().to_ascii_lowercase().as_str() {
            "thread_per_core" | "thread-per-core" => {
                config.runtime.mode = heliosdb_proxy::config::RuntimeMode::ThreadPerCore;
            }
            "work_stealing" | "work-stealing" => {
                config.runtime.mode = heliosdb_proxy::config::RuntimeMode::WorkStealing;
            }
            _ => {}
        }
    }
    if let Ok(raw) = std::env::var("HELIOS_TEST_RUNTIME_WORKERS") {
        if let Ok(workers) = raw.trim().parse::<usize>() {
            config.runtime.workers = workers;
        }
    }
}

/// Spawn a proxy and wait for it to become ready.
///
/// Returns `None` if `HELIOS_TEST_PG_HOST` is not set.
pub async fn start_proxy() -> Option<ProxyFixture> {
    start_proxy_with(|_| {}).await
}

/// `start_proxy` with a hook to adjust the config before the server is built
/// (e.g. enable Transaction Replay, point `[journal] dir` at a temp dir).
#[allow(dead_code)]
pub async fn start_proxy_with(customize: impl FnOnce(&mut ProxyConfig)) -> Option<ProxyFixture> {
    let backend = read_backend_info()?;

    let proxy_port = pick_free_port();
    let admin_port = pick_free_port();

    // NodeConfig carries a private address cache, so it can only be built
    // cross-crate via `NodeConfig::new()` + field assignment, not a full
    // struct literal.
    let mut primary_node = NodeConfig::new(backend.host.clone(), backend.port);
    primary_node.http_port = 8080;
    primary_node.role = NodeRole::Primary;
    primary_node.weight = 100;
    primary_node.enabled = true;
    primary_node.name = Some("test-primary".to_string());

    let config = ProxyConfig {
        listen_address: format!("127.0.0.1:{}", proxy_port),
        admin_address: format!("127.0.0.1:{}", admin_port),
        tr_enabled: false,
        nodes: vec![primary_node],
        load_balancer: LoadBalancerConfig {
            read_strategy: Strategy::RoundRobin,
            read_write_split: false,
            ..Default::default()
        },
        // Disable optional subsystems that need real configuration
        ..Default::default()
    };
    let mut config = config;
    config.runtime.workers = 2;
    apply_runtime_env_overrides(&mut config);
    customize(&mut config);

    let server = match ProxyServer::new(config) {
        Ok(s) => Arc::new(s),
        Err(e) => {
            return fixture_failure(&format!("[fixture] ProxyServer::new failed: {e}"));
        }
    };

    let bg = Arc::clone(&server);
    let jh = tokio::task::spawn(async move {
        if let Err(e) = bg.run().await {
            eprintln!("[fixture] proxy run error: {e}");
        }
    });

    // Wait up to 5 s for the proxy port to accept connections.
    let proxy_addr = format!("127.0.0.1:{}", proxy_port);
    if !wait_for_tcp(&proxy_addr, Duration::from_secs(5)).await {
        server.shutdown();
        jh.abort();
        let _ = jh.await;
        return fixture_failure(&format!(
            "[fixture] proxy did not start in time on {proxy_addr}"
        ));
    }

    Some(ProxyFixture {
        proxy_port,
        admin_port,
        backend,
        server,
        jh: Some(jh),
    })
}

/// Spawn a two-node (primary + standby) proxy and wait for it to become ready.
///
/// Returns `None` if either `HELIOS_TEST_PG_HOST` or `HELIOS_TEST_STANDBY_HOST` is unset.
pub async fn start_proxy_ha() -> Option<HaFixture> {
    let primary = read_backend_info()?;
    let standby = read_standby_info()?;

    let proxy_port = pick_free_port();
    let admin_port = pick_free_port();

    // NodeConfig carries a private address cache, so it can only be built
    // cross-crate via `NodeConfig::new()` + field assignment, not a full
    // struct literal.
    let mut primary_node = NodeConfig::new(primary.host.clone(), primary.port);
    primary_node.http_port = 8080;
    primary_node.role = NodeRole::Primary;
    primary_node.weight = 100;
    primary_node.enabled = true;
    primary_node.name = Some("test-primary".to_string());

    let mut standby_node = NodeConfig::new(standby.host.clone(), standby.port);
    standby_node.http_port = 8081;
    standby_node.role = NodeRole::Standby;
    standby_node.weight = 100;
    standby_node.enabled = true;
    standby_node.name = Some("test-standby".to_string());

    let mut config = ProxyConfig {
        listen_address: format!("127.0.0.1:{}", proxy_port),
        admin_address: format!("127.0.0.1:{}", admin_port),
        tr_enabled: false,
        nodes: vec![primary_node, standby_node],
        load_balancer: LoadBalancerConfig {
            read_strategy: Strategy::RoundRobin,
            read_write_split: true,
            ..Default::default()
        },
        ..Default::default()
    };
    apply_runtime_env_overrides(&mut config);

    let server = match ProxyServer::new(config) {
        Ok(s) => s,
        Err(e) => {
            return fixture_failure(&format!("[fixture-ha] ProxyServer::new failed: {e}"));
        }
    };

    let jh = tokio::task::spawn(async move {
        if let Err(e) = server.run().await {
            eprintln!("[fixture-ha] proxy run error: {e}");
        }
    });
    let abort = jh.abort_handle();

    let proxy_addr = format!("127.0.0.1:{}", proxy_port);
    if !wait_for_tcp(&proxy_addr, Duration::from_secs(5)).await {
        abort.abort();
        let _ = jh.await;
        return fixture_failure(&format!(
            "[fixture-ha] HA proxy did not start in time on {proxy_addr}"
        ));
    }

    Some(HaFixture {
        proxy_port,
        admin_port,
        primary,
        standby,
        abort,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(flavor = "current_thread")]
    async fn readiness_yields_to_current_thread_server() {
        let (addr_tx, addr_rx) = tokio::sync::oneshot::channel();
        let server = tokio::spawn(async move {
            tokio::task::yield_now().await;
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
                .await
                .expect("bind test server");
            let addr = listener.local_addr().expect("read bound addr").to_string();
            let _ = addr_tx.send(addr);
            listener.accept().await.expect("accept readiness probe");
        });

        let addr = addr_rx.await.expect("receive bound addr");
        let ready = wait_for_tcp(&addr, Duration::from_secs(2)).await;
        if !ready {
            server.abort();
        }
        assert!(ready, "readiness polling must let the spawned server run");
        server.await.expect("readiness server completed");
    }
}
