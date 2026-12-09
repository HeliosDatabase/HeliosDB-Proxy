//! On-demand underlying database vitals collector (`GET /api/db/vitals`).
//!
//! Passive: opens zero backend connections unless polled. Concurrent callers
//! coalesce behind a single-flight mutex and share a TTL-bounded cached
//! snapshot (`[admin.db_vitals] cache_ttl_ms`) so multiple `heliosdb-proxy top`
//! sessions never stampede the backend database.

use super::AdminState;
use crate::backend::{tls, BackendClient, BackendConfig, TlsMode};
use crate::config::{NodeRole, ProxyConfig};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::Mutex;
use tokio::task::JoinSet;

/// Single-flight TTL cache + monotonic counter baseline for `GET /api/db/vitals`.
pub struct DbVitalsCache {
    inner: Mutex<DbVitalsInner>,
}

struct DbVitalsInner {
    last_snapshot: Option<(Instant, DbVitalsResponse)>,
    prev: HashMap<String, PrevNodeCounters>,
}

impl Default for DbVitalsCache {
    fn default() -> Self {
        Self::new()
    }
}

impl DbVitalsCache {
    pub fn new() -> Self {
        Self {
            inner: Mutex::new(DbVitalsInner {
                last_snapshot: None,
                prev: HashMap::new(),
            }),
        }
    }

    /// Clear any cached snapshot (e.g. after config reload/tune).
    pub async fn invalidate(&self) {
        self.inner.lock().await.last_snapshot = None;
    }

    /// Return a cached snapshot if younger than `[admin.db_vitals] cache_ttl_ms`,
    /// otherwise probe every unique enabled backend node once under the mutex.
    pub async fn get_or_refresh(&self, state: &Arc<AdminState>) -> (u16, serde_json::Value) {
        let config = match state.proxy_config.read().await.clone() {
            Some(c) => c,
            None => {
                return (
                    200,
                    serde_json::to_value(DbVitalsResponse::disabled())
                        .unwrap_or_else(|_| serde_json::json!({ "enabled": false })),
                )
            }
        };
        if !config.admin.db_vitals.enabled {
            return (
                503,
                serde_json::json!({ "enabled": false, "error": "[admin.db_vitals] enabled = false" }),
            );
        }

        let ttl = Duration::from_millis(config.admin.db_vitals.cache_ttl_ms.max(100));
        let mut guard = self.inner.lock().await;
        if let Some((at, ref cached)) = guard.last_snapshot {
            if at.elapsed() < ttl {
                let mut resp = cached.clone();
                resp.cached = true;
                return match serde_json::to_value(resp) {
                    Ok(v) => (200, v),
                    Err(e) => (500, serde_json::json!({ "error": e.to_string() })),
                };
            }
        }

        let nodes_to_probe = collect_probe_targets(&config);
        let timeout = Duration::from_millis(config.admin.db_vitals.query_timeout_ms.max(100));
        let (user, password, database) = resolve_vitals_credentials(&config);
        let tls_mode = if config.tls.is_some() {
            config.backend_tls_mode()
        } else {
            TlsMode::Disable
        };
        let tls_config = tls::client_config_with_ca(config.backend_ca_path())
            .unwrap_or_else(|_| tls::default_client_config());
        let expose_sql = config.analytics.expose_query_text;

        let mut join_set = JoinSet::new();
        for (addr, role) in nodes_to_probe {
            let Some((host, port)) = split_host_port(&addr) else {
                continue;
            };
            let cfg = BackendConfig {
                host,
                port,
                user: user.clone(),
                password: password.clone(),
                database: database.clone(),
                application_name: Some("heliosdb-proxy-vitals".to_string()),
                tls_mode,
                connect_timeout: timeout,
                query_timeout: timeout,
                tls_config: tls_config.clone(),
            };
            join_set.spawn(async move { probe_node_vitals(&addr, &role, &cfg, expose_sql).await });
        }

        let mut raw_nodes = Vec::new();
        while let Some(res) = join_set.join_next().await {
            if let Ok(node) = res {
                raw_nodes.push(node);
            }
        }
        raw_nodes.sort_by(|a, b| a.address.cmp(&b.address));

        let now = Instant::now();
        let nodes: Vec<NodeDbVitals> = raw_nodes
            .into_iter()
            .map(|raw| apply_node_rates(raw, now, &mut guard.prev))
            .collect();

        let resp = build_response(nodes, config.admin.db_vitals.cache_ttl_ms, false);
        guard.last_snapshot = Some((now, resp.clone()));
        match serde_json::to_value(resp) {
            Ok(v) => (200, v),
            Err(e) => (500, serde_json::json!({ "error": e.to_string() })),
        }
    }
}

/// Previous monotonic counter reading for deriving per-second database TPS / I/O rates.
#[derive(Debug, Clone)]
pub struct PrevNodeCounters {
    pub sampled_at: Instant,
    pub xact_commit: u64,
    pub xact_rollback: u64,
    pub tup_read: u64,
    pub tup_written: u64,
    pub blks_read: u64,
    pub blks_hit: u64,
    pub last_commit_tps: f64,
    pub last_rollback_tps: f64,
    pub last_tup_read_per_sec: f64,
    pub last_tup_write_per_sec: f64,
    pub last_blks_read_per_sec: f64,
    pub last_blks_hit_per_sec: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct DbSessionInfo {
    pub pid: i64,
    pub user: String,
    pub database: String,
    pub state: String,
    pub wait_event_type: Option<String>,
    pub wait_event: Option<String>,
    pub age_ms: u64,
    pub blocking_pids: Vec<i64>,
    pub query: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct DbReplicaInfo {
    pub application_name: String,
    pub client_addr: String,
    pub state: String,
    pub sync_state: String,
    pub sent_lsn: Option<String>,
    pub replay_lsn: Option<String>,
    pub replay_lag_ms: i64,
    pub lag_bytes: i64,
}

#[derive(Debug, Clone, Default)]
pub struct RawNodeDbVitals {
    pub address: String,
    pub configured_role: String,
    pub reachable: bool,
    pub server_version: Option<String>,
    pub in_recovery: Option<bool>,
    pub wal_lsn: Option<String>,
    pub xact_commit: Option<u64>,
    pub xact_rollback: Option<u64>,
    pub blks_read: Option<u64>,
    pub blks_hit: Option<u64>,
    pub tup_read: Option<u64>,
    pub tup_written: Option<u64>,
    pub deadlocks: Option<u64>,
    pub temp_bytes: Option<u64>,
    pub numbackends: Option<u64>,
    pub active_sessions: u64,
    pub idle_sessions: u64,
    pub idle_in_tx_sessions: u64,
    pub lock_waiting_sessions: u64,
    pub io_waiting_sessions: u64,
    pub max_query_age_ms: u64,
    pub sessions: Vec<DbSessionInfo>,
    pub replications: Vec<DbReplicaInfo>,
    pub standby_lag_ms: Option<i64>,
    pub standby_lag_bytes: Option<i64>,
    pub checkpoints_timed: Option<u64>,
    pub checkpoints_req: Option<u64>,
    pub checkpoint_write_ms: Option<u64>,
    pub probe_latency_ms: f64,
    pub error: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct NodeDbVitals {
    pub address: String,
    pub configured_role: String,
    pub reachable: bool,
    pub server_version: Option<String>,
    pub in_recovery: Option<bool>,
    pub wal_lsn: Option<String>,
    pub commit_tps: Option<f64>,
    pub rollback_tps: Option<f64>,
    pub tup_read_per_sec: Option<f64>,
    pub tup_write_per_sec: Option<f64>,
    #[serde(default)]
    pub blks_read_per_sec: Option<f64>,
    #[serde(default)]
    pub blks_hit_per_sec: Option<f64>,
    #[serde(default)]
    pub top_wait_event: Option<String>,
    pub buffer_hit_ratio: Option<f64>,
    pub xact_commit_total: Option<u64>,
    pub xact_rollback_total: Option<u64>,
    pub blks_read_total: Option<u64>,
    pub blks_hit_total: Option<u64>,
    pub deadlocks_total: Option<u64>,
    pub temp_bytes_total: Option<u64>,
    pub numbackends: Option<u64>,
    pub active_sessions: u64,
    pub idle_sessions: u64,
    pub idle_in_tx_sessions: u64,
    pub lock_waiting_sessions: u64,
    pub io_waiting_sessions: u64,
    pub max_query_age_ms: u64,
    pub sessions: Vec<DbSessionInfo>,
    pub replications: Vec<DbReplicaInfo>,
    pub standby_lag_ms: Option<i64>,
    pub standby_lag_bytes: Option<i64>,
    pub checkpoints_timed_total: Option<u64>,
    pub checkpoints_req_total: Option<u64>,
    pub checkpoint_write_ms_total: Option<u64>,
    pub probe_latency_ms: f64,
    pub error: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct ClusterDbVitals {
    pub nodes_total: usize,
    pub nodes_reachable: usize,
    pub commit_tps: f64,
    pub rollback_tps: f64,
    pub total_tps: f64,
    pub tup_read_per_sec: f64,
    pub tup_write_per_sec: f64,
    #[serde(default)]
    pub blks_read_per_sec: f64,
    #[serde(default)]
    pub blks_hit_per_sec: f64,
    #[serde(default)]
    pub top_wait_event: Option<String>,
    pub buffer_hit_ratio: Option<f64>,
    pub active_sessions: u64,
    pub idle_sessions: u64,
    pub idle_in_tx_sessions: u64,
    pub lock_waiting_sessions: u64,
    pub io_waiting_sessions: u64,
    pub max_query_age_ms: u64,
    pub max_replica_lag_bytes: i64,
    pub max_replica_lag_ms: i64,
    pub deadlocks_total: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DbVitalsResponse {
    pub enabled: bool,
    pub generated_at: String,
    pub cached: bool,
    pub cache_ttl_ms: u64,
    pub cluster: ClusterDbVitals,
    pub nodes: Vec<NodeDbVitals>,
}

impl DbVitalsResponse {
    fn disabled() -> Self {
        Self {
            enabled: false,
            generated_at: chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true),
            cached: false,
            cache_ttl_ms: 0,
            cluster: ClusterDbVitals::default(),
            nodes: Vec::new(),
        }
    }
}

/// Resolve read-only probe credentials with `[admin.db_vitals]` taking precedence
/// over `[health]`, `[topology]`, `[schema_routing]`, and `[http_gateway]`.
pub fn resolve_vitals_credentials(
    config: &ProxyConfig,
) -> (String, Option<String>, Option<String>) {
    let dv = &config.admin.db_vitals;
    let pick = |opt: &Option<String>| -> Option<String> {
        opt.as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
    };
    let pick_str = |s: &str| -> Option<String> {
        let t = s.trim();
        (!t.is_empty()).then(|| t.to_string())
    };

    let (user, password) = if let Some(u) = pick(&dv.user) {
        (
            u,
            pick(&dv.password)
                .or_else(|| pick(&config.health.password))
                .or_else(|| pick(&config.topology.password)),
        )
    } else if let Some(u) = pick(&config.health.user) {
        (
            u,
            pick(&dv.password)
                .or_else(|| pick(&config.health.password))
                .or_else(|| pick(&config.topology.password)),
        )
    } else if (config.topology.user.trim() != "postgres"
        || pick(&config.topology.password).is_some())
        && !config.topology.user.trim().is_empty()
    {
        (
            config.topology.user.trim().to_string(),
            pick(&dv.password)
                .or_else(|| pick(&config.topology.password))
                .or_else(|| pick(&config.health.password)),
        )
    } else if let Some(u) = pick(&config.schema_routing.discovery_user) {
        (
            u,
            pick(&dv.password).or_else(|| pick(&config.schema_routing.discovery_password)),
        )
    } else if (config.http_gateway.backend_user.trim() != "postgres"
        || pick(&config.http_gateway.backend_password).is_some())
        && !config.http_gateway.backend_user.trim().is_empty()
    {
        (
            config.http_gateway.backend_user.trim().to_string(),
            pick(&dv.password).or_else(|| pick(&config.http_gateway.backend_password)),
        )
    } else {
        (
            pick_str(&config.topology.user).unwrap_or_else(|| "postgres".to_string()),
            pick(&dv.password)
                .or_else(|| pick(&config.health.password))
                .or_else(|| pick(&config.topology.password)),
        )
    };

    let database = pick(&dv.database)
        .or_else(|| pick(&config.health.database))
        .or_else(|| pick_str(&config.topology.database))
        .or_else(|| pick(&config.schema_routing.discovery_database))
        .or_else(|| pick(&config.http_gateway.backend_database))
        .or_else(|| Some("postgres".to_string()));

    (user, password, database)
}

fn collect_probe_targets(config: &ProxyConfig) -> Vec<(String, String)> {
    let mut seen = BTreeSet::new();
    let mut out = Vec::new();
    for node in &config.nodes {
        if !node.enabled {
            continue;
        }
        let addr = node.address().to_string();
        if seen.insert(addr.clone()) {
            let role = match node.role {
                NodeRole::Primary => "primary",
                NodeRole::Standby => "standby",
                NodeRole::ReadReplica => "replica",
            };
            out.push((addr, role.to_string()));
        }
    }
    if config.sharding.enabled {
        for s in &config.sharding.shards {
            let pri = s.primary.trim().to_string();
            if !pri.is_empty() && seen.insert(pri.clone()) {
                out.push((pri, format!("shard:{}:primary", s.id)));
            }
            for rep in &s.replicas {
                let r = rep.trim().to_string();
                if !r.is_empty() && seen.insert(r.clone()) {
                    out.push((r, format!("shard:{}:replica", s.id)));
                }
            }
        }
    }
    out
}

fn split_host_port(addr: &str) -> Option<(String, u16)> {
    let (h, p) = addr.trim().rsplit_once(':')?;
    let port: u16 = p.parse().ok()?;
    let host = h.trim_matches(['[', ']']).to_string();
    (!host.is_empty()).then_some((host, port))
}

/// Parse a `postgres://[user[:password]@]host[:port][/database]` URL for CLI `--db-url`.
pub fn parse_postgres_url(raw: &str) -> std::result::Result<(String, BackendConfig), String> {
    let trimmed = raw.trim();
    let rest = trimmed
        .strip_prefix("postgres://")
        .or_else(|| trimmed.strip_prefix("postgresql://"))
        .ok_or_else(|| {
            format!("invalid db-url {trimmed:?}: expected postgres:// or postgresql://")
        })?;

    let (before_query, query) = rest.split_once('?').unwrap_or((rest, ""));
    let (authority, path_db) = before_query.split_once('/').unwrap_or((before_query, ""));
    let (creds_opt, hostport) = match authority.rsplit_once('@') {
        Some((c, hp)) => (Some(c), hp),
        None => (None, authority),
    };

    let (user, password) = match creds_opt {
        Some(c) => match c.split_once(':') {
            Some((u, p)) => (
                if u.is_empty() {
                    "postgres".to_string()
                } else {
                    u.to_string()
                },
                Some(p.to_string()),
            ),
            None => (
                if c.is_empty() {
                    "postgres".to_string()
                } else {
                    c.to_string()
                },
                None,
            ),
        },
        None => ("postgres".to_string(), None),
    };

    let (host, port) = if let Some(after_bracket) = hostport.strip_prefix('[') {
        let (h, p_part) = after_bracket
            .split_once(']')
            .ok_or_else(|| format!("invalid IPv6 host in db-url {trimmed:?}"))?;
        let port = p_part
            .strip_prefix(':')
            .filter(|s| !s.is_empty())
            .map(|s| s.parse::<u16>())
            .transpose()
            .map_err(|_| format!("invalid port in db-url {trimmed:?}"))?
            .unwrap_or(5432);
        (h.to_string(), port)
    } else if let Some((h, p)) = hostport.rsplit_once(':') {
        let port: u16 = p
            .parse()
            .map_err(|_| format!("invalid port {p:?} in db-url {trimmed:?}"))?;
        (h.to_string(), port)
    } else {
        (hostport.to_string(), 5432)
    };

    if host.is_empty() {
        return Err(format!("missing host in db-url {trimmed:?}"));
    }

    let database = (!path_db.trim().is_empty())
        .then(|| path_db.trim().to_string())
        .or_else(|| Some("postgres".to_string()));

    let mut tls_mode = TlsMode::Prefer;
    for pair in query.split('&') {
        if let Some((k, v)) = pair.split_once('=') {
            if k.eq_ignore_ascii_case("sslmode") {
                tls_mode = match v.to_ascii_lowercase().as_str() {
                    "disable" => TlsMode::Disable,
                    "require" | "verify-ca" | "verify-full" => TlsMode::Require,
                    _ => TlsMode::Prefer,
                };
            }
        }
    }

    let addr = if host.contains(':') {
        format!("[{host}]:{port}")
    } else {
        format!("{host}:{port}")
    };
    let cfg = BackendConfig {
        host,
        port,
        user,
        password,
        database,
        application_name: Some("heliosdb-proxy-top".to_string()),
        tls_mode,
        connect_timeout: Duration::from_millis(1500),
        query_timeout: Duration::from_millis(1500),
        tls_config: tls::default_client_config(),
    };
    Ok((addr, cfg))
}

/// Probe a single PostgreSQL-wire backend node for database engine internals.
/// Tolerates unsupported PG catalog views cleanly (e.g. HeliosDB-Nano/Lite or
/// restricted roles) so partial vitals still return with `reachable = true`.
pub async fn probe_node_vitals(
    address: &str,
    configured_role: &str,
    cfg: &BackendConfig,
    expose_sql: bool,
) -> RawNodeDbVitals {
    let started = Instant::now();
    let mut out = RawNodeDbVitals {
        address: address.to_string(),
        configured_role: configured_role.to_string(),
        ..Default::default()
    };

    let mut client = match BackendClient::connect(cfg).await {
        Ok(c) => c,
        Err(e) => {
            out.probe_latency_ms = started.elapsed().as_secs_f64() * 1000.0;
            out.error = Some(e.to_string());
            return out;
        }
    };

    out.reachable = true;
    out.server_version = client.server_parameters.get("server_version").cloned();

    // 1. Recovery role & current/replay WAL LSN
    if let Ok(res) = client
        .simple_query(
            "SELECT pg_is_in_recovery(), \
             CASE WHEN pg_is_in_recovery() \
                  THEN pg_last_wal_replay_lsn()::text \
                  ELSE pg_current_wal_lsn()::text \
             END",
        )
        .await
    {
        if let Some(row) = res.rows.first() {
            if let Some(v) = row.first() {
                out.in_recovery = v.as_bool("in_recovery").ok().flatten();
            }
            if let Some(v) = row.get(1) {
                out.wal_lsn = v.as_str().map(str::to_string);
            }
        }
    }

    // 2. pg_stat_database aggregate counters
    if let Ok(res) = client
        .simple_query(
            "SELECT COALESCE(SUM(xact_commit),0)::bigint, \
             COALESCE(SUM(xact_rollback),0)::bigint, \
             COALESCE(SUM(blks_read),0)::bigint, \
             COALESCE(SUM(blks_hit),0)::bigint, \
             COALESCE(SUM(tup_returned + tup_fetched),0)::bigint, \
             COALESCE(SUM(tup_inserted + tup_updated + tup_deleted),0)::bigint, \
             COALESCE(SUM(deadlocks),0)::bigint, \
             COALESCE(SUM(temp_bytes),0)::bigint, \
             COALESCE(SUM(numbackends),0)::bigint \
             FROM pg_stat_database WHERE datname IS NOT NULL AND datname NOT IN ('template0', 'template1')",
        )
        .await
    {
        if let Some(row) = res.rows.first() {
            let u = |idx: usize| -> Option<u64> {
                row.get(idx)
                    .and_then(|v| v.as_i64("stat").ok().flatten())
                    .map(|n| n.max(0) as u64)
            };
            out.xact_commit = u(0);
            out.xact_rollback = u(1);
            out.blks_read = u(2);
            out.blks_hit = u(3);
            out.tup_read = u(4);
            out.tup_written = u(5);
            out.deadlocks = u(6);
            out.temp_bytes = u(7);
            out.numbackends = u(8);
        }
    }

    // 3. pg_stat_activity state summary + top active/waiting/blocked backends
    let activity_summary = client
        .simple_query(
            "SELECT \
             COUNT(*) FILTER (WHERE state = 'active')::bigint, \
             COUNT(*) FILTER (WHERE state = 'idle')::bigint, \
             COUNT(*) FILTER (WHERE state LIKE 'idle in transaction%')::bigint, \
             COUNT(*) FILTER (WHERE wait_event_type IN ('Lock', 'LWLock'))::bigint, \
             COUNT(*) FILTER (WHERE wait_event_type = 'IO')::bigint, \
             COALESCE(MAX(EXTRACT(EPOCH FROM (clock_timestamp() - query_start)) * 1000) FILTER (WHERE state = 'active'), 0)::bigint \
             FROM pg_stat_activity \
             WHERE pid <> pg_backend_pid() \
               AND backend_type = 'client backend' \
               AND COALESCE(application_name, '') NOT IN ('heliosdb-proxy-vitals', 'heliosdb-proxy-top')",
        )
        .await;

    if let Ok(res) = activity_summary {
        if let Some(row) = res.rows.first() {
            let u = |idx: usize| -> u64 {
                row.get(idx)
                    .and_then(|v| v.as_i64("act").ok().flatten())
                    .unwrap_or(0)
                    .max(0) as u64
            };
            out.active_sessions = u(0);
            out.idle_sessions = u(1);
            out.idle_in_tx_sessions = u(2);
            out.lock_waiting_sessions = u(3);
            out.io_waiting_sessions = u(4);
            out.max_query_age_ms = u(5);
        }

        if let Ok(res) = client
            .simple_query(
                "SELECT pid::bigint, COALESCE(usename,''), COALESCE(datname,''), COALESCE(state,''), \
                 COALESCE(wait_event_type,''), COALESCE(wait_event,''), \
                 GREATEST(0, (EXTRACT(EPOCH FROM (clock_timestamp() - COALESCE(query_start, state_change))) * 1000))::bigint, \
                 array_to_string(pg_blocking_pids(pid), ','), \
                 LEFT(COALESCE(query,''), 160) \
                 FROM pg_stat_activity \
                 WHERE pid <> pg_backend_pid() \
                   AND backend_type = 'client backend' \
                   AND state <> 'idle' \
                   AND COALESCE(application_name, '') NOT IN ('heliosdb-proxy-vitals', 'heliosdb-proxy-top') \
                 ORDER BY cardinality(pg_blocking_pids(pid)) DESC, query_start ASC NULLS LAST \
                 LIMIT 15",
            )
            .await
        {
            for row in &res.rows {
                let s = |idx: usize| -> String {
                    row.get(idx)
                        .and_then(|v| v.as_str())
                        .unwrap_or("")
                        .to_string()
                };
                let pid = row
                    .first()
                    .and_then(|v| v.as_i64("pid").ok().flatten())
                    .unwrap_or(0);
                let age_ms = row
                    .get(6)
                    .and_then(|v| v.as_i64("age_ms").ok().flatten())
                    .unwrap_or(0)
                    .max(0) as u64;
                let blockers = s(7)
                    .split(',')
                    .filter_map(|p| p.trim().parse::<i64>().ok())
                    .collect();
                let raw_q = s(8);
                let query = if raw_q.is_empty() {
                    None
                } else if expose_sql {
                    Some(raw_q)
                } else {
                    Some("<redacted: analytics.expose_query_text=false>".to_string())
                };
                let wet = s(4);
                let we = s(5);
                out.sessions.push(DbSessionInfo {
                    pid,
                    user: s(1),
                    database: s(2),
                    state: s(3),
                    wait_event_type: (!wet.is_empty()).then_some(wet),
                    wait_event: (!we.is_empty()).then_some(we),
                    age_ms,
                    blocking_pids: blockers,
                    query,
                });
            }
        }
    } else if let Ok(res) = client
        .simple_query(
            "SELECT COALESCE(state,''), COALESCE(usename,''), COALESCE(datname,''), \
             COALESCE(pid,0)::bigint, LEFT(COALESCE(query,''), 160) \
             FROM pg_stat_activity LIMIT 64",
        )
        .await
    {
        for row in &res.rows {
            let s = |idx: usize| -> String {
                row.get(idx)
                    .and_then(|v| v.as_str())
                    .unwrap_or("")
                    .to_string()
            };
            let state = s(0);
            let raw_q = s(4);
            if raw_q.contains("pg_stat_")
                || raw_q.contains("pg_is_in_recovery")
                || raw_q.contains("pg_current_wal_lsn")
            {
                continue;
            }
            if state.eq_ignore_ascii_case("active") {
                out.active_sessions = out.active_sessions.saturating_add(1);
            } else if state.eq_ignore_ascii_case("idle") {
                out.idle_sessions = out.idle_sessions.saturating_add(1);
            } else if state
                .to_ascii_lowercase()
                .starts_with("idle in transaction")
            {
                out.idle_in_tx_sessions = out.idle_in_tx_sessions.saturating_add(1);
            }
            if !state.eq_ignore_ascii_case("idle") && out.sessions.len() < 15 {
                let pid = row
                    .get(3)
                    .and_then(|v| v.as_i64("pid").ok().flatten())
                    .unwrap_or(0);
                let query = if raw_q.is_empty() {
                    None
                } else if expose_sql {
                    Some(raw_q)
                } else {
                    Some("<redacted: analytics.expose_query_text=false>".to_string())
                };
                out.sessions.push(DbSessionInfo {
                    pid,
                    user: s(1),
                    database: s(2),
                    state,
                    wait_event_type: None,
                    wait_event: None,
                    age_ms: 0,
                    blocking_pids: Vec::new(),
                    query,
                });
            }
        }
    }

    // 4. Replication status (primary -> pg_stat_replication, standby -> receive/replay gap)
    if out.in_recovery == Some(true) {
        if let Ok(res) = client
            .simple_query(
                "SELECT CASE WHEN pg_last_wal_receive_lsn() = pg_last_wal_replay_lsn() THEN 0 \
                 ELSE GREATEST(0, COALESCE((EXTRACT(EPOCH FROM (now() - pg_last_xact_replay_timestamp())) * 1000)::bigint, 0)) END, \
                 COALESCE(pg_wal_lsn_diff(pg_last_wal_receive_lsn(), pg_last_wal_replay_lsn())::bigint, 0)",
            )
            .await
        {
            if let Some(row) = res.rows.first() {
                out.standby_lag_ms = row.first().and_then(|v| v.as_i64("lag_ms").ok().flatten());
                out.standby_lag_bytes = row
                    .get(1)
                    .and_then(|v| v.as_i64("lag_bytes").ok().flatten());
            }
        }
    } else if out.in_recovery == Some(false) {
        if let Ok(res) = client
            .simple_query(
                "SELECT COALESCE(application_name,''), COALESCE(client_addr::text,''), \
                 COALESCE(state,''), COALESCE(sync_state,''), \
                 sent_lsn::text, replay_lsn::text, \
                 COALESCE((EXTRACT(EPOCH FROM replay_lag) * 1000)::bigint, 0), \
                 COALESCE(pg_wal_lsn_diff(pg_current_wal_lsn(), replay_lsn)::bigint, 0) \
                 FROM pg_stat_replication LIMIT 16",
            )
            .await
        {
            for row in &res.rows {
                let s = |idx: usize| -> String {
                    row.get(idx)
                        .and_then(|v| v.as_str())
                        .unwrap_or("")
                        .to_string()
                };
                out.replications.push(DbReplicaInfo {
                    application_name: s(0),
                    client_addr: s(1),
                    state: s(2),
                    sync_state: s(3),
                    sent_lsn: row.get(4).and_then(|v| v.as_str()).map(str::to_string),
                    replay_lsn: row.get(5).and_then(|v| v.as_str()).map(str::to_string),
                    replay_lag_ms: row
                        .get(6)
                        .and_then(|v| v.as_i64("replay_lag_ms").ok().flatten())
                        .unwrap_or(0),
                    lag_bytes: row
                        .get(7)
                        .and_then(|v| v.as_i64("lag_bytes").ok().flatten())
                        .unwrap_or(0),
                });
            }
        }
    }

    // 5. Checkpointer / bgwriter stats (PG 17+ `pg_stat_checkpointer` -> PG <=16 fallback)
    let ckpt = match client
        .simple_query(
            "SELECT COALESCE(num_timed,0)::bigint, COALESCE(num_requested,0)::bigint, ROUND(COALESCE(write_time,0))::bigint FROM pg_stat_checkpointer",
        )
        .await
    {
        Ok(r) => Ok(r),
        Err(_) => {
            client
                .simple_query(
                    "SELECT COALESCE(checkpoints_timed,0)::bigint, COALESCE(checkpoints_req,0)::bigint, ROUND(COALESCE(checkpoint_write_time,0))::bigint FROM pg_stat_bgwriter",
                )
                .await
        }
    };
    if let Ok(res) = ckpt {
        if let Some(row) = res.rows.first() {
            let u = |idx: usize| -> Option<u64> {
                row.get(idx)
                    .and_then(|v| v.as_i64("ckpt").ok().flatten())
                    .map(|n| n.max(0) as u64)
            };
            out.checkpoints_timed = u(0);
            out.checkpoints_req = u(1);
            out.checkpoint_write_ms = u(2);
        }
    }

    client.close().await;
    out.probe_latency_ms = started.elapsed().as_secs_f64() * 1000.0;
    out
}

/// Compute the most common non-idle wait event across database sessions.
fn compute_top_wait_event<'a, I>(sessions: I) -> Option<String>
where
    I: Iterator<Item = &'a DbSessionInfo>,
{
    let mut primary_counts: HashMap<String, usize> = HashMap::new();
    let mut fallback_counts: HashMap<String, usize> = HashMap::new();
    for s in sessions {
        let Some(ref wet) = s.wait_event_type else {
            continue;
        };
        if wet.is_empty() || wet == "Activity" {
            continue;
        }
        let label = match &s.wait_event {
            Some(we) if !we.is_empty() => format!("{wet}:{we}"),
            _ => wet.clone(),
        };
        if label == "Client:ClientRead" {
            *fallback_counts.entry(label).or_insert(0) += 1;
        } else {
            *primary_counts.entry(label).or_insert(0) += 1;
        }
    }
    let pick = |counts: HashMap<String, usize>| -> Option<String> {
        counts
            .into_iter()
            .max_by(|a, b| a.1.cmp(&b.1).then_with(|| b.0.cmp(&a.0)))
            .map(|(ev, cnt)| format!("{ev} ({cnt})"))
    };
    pick(primary_counts).or_else(|| pick(fallback_counts))
}

/// Fold raw monotonic DB counters against `prev` to compute live per-second rates.
pub fn apply_node_rates(
    raw: RawNodeDbVitals,
    now: Instant,
    prev: &mut HashMap<String, PrevNodeCounters>,
) -> NodeDbVitals {
    let buffer_hit_ratio = match (raw.blks_hit, raw.blks_read) {
        (Some(hit), Some(read)) if hit + read > 0 => Some(hit as f64 / (hit + read) as f64),
        _ => None,
    };
    let top_wait_event = compute_top_wait_event(raw.sessions.iter());

    let (
        commit_tps,
        rollback_tps,
        tup_read_per_sec,
        tup_write_per_sec,
        blks_read_per_sec,
        blks_hit_per_sec,
    ) = if let (Some(c), Some(r), Some(tr), Some(tw)) = (
        raw.xact_commit,
        raw.xact_rollback,
        raw.tup_read,
        raw.tup_written,
    ) {
        let br = raw.blks_read.unwrap_or(0);
        let bh = raw.blks_hit.unwrap_or(0);
        let computed = if let Some(p) = prev.get(&raw.address) {
            let dt = now.saturating_duration_since(p.sampled_at).as_secs_f64();
            if dt >= 0.05 && c >= p.xact_commit && r >= p.xact_rollback {
                let ct = c.saturating_sub(p.xact_commit) as f64 / dt;
                let rt = r.saturating_sub(p.xact_rollback) as f64 / dt;
                let trs = tr.saturating_sub(p.tup_read) as f64 / dt;
                let tws = tw.saturating_sub(p.tup_written) as f64 / dt;
                let brs = if br >= p.blks_read {
                    br.saturating_sub(p.blks_read) as f64 / dt
                } else {
                    0.0
                };
                let bhs = if bh >= p.blks_hit {
                    bh.saturating_sub(p.blks_hit) as f64 / dt
                } else {
                    0.0
                };
                (
                    Some(ct),
                    Some(rt),
                    Some(trs),
                    Some(tws),
                    raw.blks_read.map(|_| brs),
                    raw.blks_hit.map(|_| bhs),
                )
            } else {
                (
                    Some(p.last_commit_tps),
                    Some(p.last_rollback_tps),
                    Some(p.last_tup_read_per_sec),
                    Some(p.last_tup_write_per_sec),
                    raw.blks_read.map(|_| p.last_blks_read_per_sec),
                    raw.blks_hit.map(|_| p.last_blks_hit_per_sec),
                )
            }
        } else {
            (None, None, None, None, None, None)
        };
        prev.insert(
            raw.address.clone(),
            PrevNodeCounters {
                sampled_at: now,
                xact_commit: c,
                xact_rollback: r,
                tup_read: tr,
                tup_written: tw,
                blks_read: br,
                blks_hit: bh,
                last_commit_tps: computed.0.unwrap_or(0.0),
                last_rollback_tps: computed.1.unwrap_or(0.0),
                last_tup_read_per_sec: computed.2.unwrap_or(0.0),
                last_tup_write_per_sec: computed.3.unwrap_or(0.0),
                last_blks_read_per_sec: computed.4.unwrap_or(0.0),
                last_blks_hit_per_sec: computed.5.unwrap_or(0.0),
            },
        );
        computed
    } else if let (Some(bh), Some(br)) = (raw.blks_hit, raw.blks_read) {
        let computed = if let Some(p) = prev.get(&raw.address) {
            let dt = now.saturating_duration_since(p.sampled_at).as_secs_f64();
            if dt >= 0.05 && bh >= p.blks_hit && br >= p.blks_read {
                let brs = br.saturating_sub(p.blks_read) as f64 / dt;
                let bhs = bh.saturating_sub(p.blks_hit) as f64 / dt;
                (Some(brs), Some(bhs))
            } else {
                (
                    Some(p.last_blks_read_per_sec),
                    Some(p.last_blks_hit_per_sec),
                )
            }
        } else {
            (None, None)
        };
        prev.insert(
            raw.address.clone(),
            PrevNodeCounters {
                sampled_at: now,
                xact_commit: raw.xact_commit.unwrap_or(0),
                xact_rollback: raw.xact_rollback.unwrap_or(0),
                tup_read: raw.tup_read.unwrap_or(0),
                tup_written: raw.tup_written.unwrap_or(0),
                blks_read: br,
                blks_hit: bh,
                last_commit_tps: 0.0,
                last_rollback_tps: 0.0,
                last_tup_read_per_sec: 0.0,
                last_tup_write_per_sec: 0.0,
                last_blks_read_per_sec: computed.0.unwrap_or(0.0),
                last_blks_hit_per_sec: computed.1.unwrap_or(0.0),
            },
        );
        (None, None, None, None, computed.0, computed.1)
    } else {
        (None, None, None, None, None, None)
    };

    NodeDbVitals {
        address: raw.address,
        configured_role: raw.configured_role,
        reachable: raw.reachable,
        server_version: raw.server_version,
        in_recovery: raw.in_recovery,
        wal_lsn: raw.wal_lsn,
        commit_tps,
        rollback_tps,
        tup_read_per_sec,
        tup_write_per_sec,
        blks_read_per_sec,
        blks_hit_per_sec,
        top_wait_event,
        buffer_hit_ratio,
        xact_commit_total: raw.xact_commit,
        xact_rollback_total: raw.xact_rollback,
        blks_read_total: raw.blks_read,
        blks_hit_total: raw.blks_hit,
        deadlocks_total: raw.deadlocks,
        temp_bytes_total: raw.temp_bytes,
        numbackends: raw.numbackends,
        active_sessions: raw.active_sessions,
        idle_sessions: raw.idle_sessions,
        idle_in_tx_sessions: raw.idle_in_tx_sessions,
        lock_waiting_sessions: raw.lock_waiting_sessions,
        io_waiting_sessions: raw.io_waiting_sessions,
        max_query_age_ms: raw.max_query_age_ms,
        sessions: raw.sessions,
        replications: raw.replications,
        standby_lag_ms: raw.standby_lag_ms,
        standby_lag_bytes: raw.standby_lag_bytes,
        checkpoints_timed_total: raw.checkpoints_timed,
        checkpoints_req_total: raw.checkpoints_req,
        checkpoint_write_ms_total: raw.checkpoint_write_ms,
        probe_latency_ms: raw.probe_latency_ms,
        error: raw.error,
    }
}

/// Build the aggregate cluster DB vitals envelope from per-node snapshots.
pub fn build_response(
    nodes: Vec<NodeDbVitals>,
    cache_ttl_ms: u64,
    cached: bool,
) -> DbVitalsResponse {
    let mut cluster = ClusterDbVitals {
        nodes_total: nodes.len(),
        nodes_reachable: nodes.iter().filter(|n| n.reachable).count(),
        ..Default::default()
    };

    let mut total_hits = 0u64;
    let mut total_reads = 0u64;
    for n in &nodes {
        cluster.commit_tps += n.commit_tps.unwrap_or(0.0);
        cluster.rollback_tps += n.rollback_tps.unwrap_or(0.0);
        cluster.tup_read_per_sec += n.tup_read_per_sec.unwrap_or(0.0);
        cluster.tup_write_per_sec += n.tup_write_per_sec.unwrap_or(0.0);
        cluster.blks_read_per_sec += n.blks_read_per_sec.unwrap_or(0.0);
        cluster.blks_hit_per_sec += n.blks_hit_per_sec.unwrap_or(0.0);
        total_hits = total_hits.saturating_add(n.blks_hit_total.unwrap_or(0));
        total_reads = total_reads.saturating_add(n.blks_read_total.unwrap_or(0));
        cluster.active_sessions += n.active_sessions;
        cluster.idle_sessions += n.idle_sessions;
        cluster.idle_in_tx_sessions += n.idle_in_tx_sessions;
        cluster.lock_waiting_sessions += n.lock_waiting_sessions;
        cluster.io_waiting_sessions += n.io_waiting_sessions;
        cluster.max_query_age_ms = cluster.max_query_age_ms.max(n.max_query_age_ms);
        cluster.deadlocks_total = cluster
            .deadlocks_total
            .saturating_add(n.deadlocks_total.unwrap_or(0));

        if let Some(lag_b) = n.standby_lag_bytes {
            cluster.max_replica_lag_bytes = cluster.max_replica_lag_bytes.max(lag_b);
        }
        if let Some(lag_ms) = n.standby_lag_ms {
            cluster.max_replica_lag_ms = cluster.max_replica_lag_ms.max(lag_ms);
        }
        for r in &n.replications {
            cluster.max_replica_lag_bytes = cluster.max_replica_lag_bytes.max(r.lag_bytes);
            cluster.max_replica_lag_ms = cluster.max_replica_lag_ms.max(r.replay_lag_ms);
        }
    }
    cluster.total_tps = cluster.commit_tps + cluster.rollback_tps;
    cluster.top_wait_event = compute_top_wait_event(nodes.iter().flat_map(|n| n.sessions.iter()))
        .or_else(|| nodes.iter().find_map(|n| n.top_wait_event.clone()));
    if total_hits + total_reads > 0 {
        cluster.buffer_hit_ratio = Some(total_hits as f64 / (total_hits + total_reads) as f64);
    }

    DbVitalsResponse {
        enabled: true,
        generated_at: chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true),
        cached,
        cache_ttl_ms,
        cluster,
        nodes,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn credential_fallback_prefers_db_vitals_then_health_then_topology() {
        let mut cfg = ProxyConfig::default();
        let (u, p, db) = resolve_vitals_credentials(&cfg);
        assert_eq!(u, "postgres");
        assert!(p.is_none());
        assert_eq!(db.as_deref(), Some("postgres"));

        cfg.health.user = Some("health_u".into());
        cfg.health.password = Some("health_p".into());
        cfg.health.database = Some("appdb".into());
        let (u, p, db) = resolve_vitals_credentials(&cfg);
        assert_eq!(u, "health_u");
        assert_eq!(p.as_deref(), Some("health_p"));
        assert_eq!(db.as_deref(), Some("appdb"));

        cfg.admin.db_vitals.user = Some("mon_u".into());
        cfg.admin.db_vitals.password = Some("mon_p".into());
        let (u, p, db) = resolve_vitals_credentials(&cfg);
        assert_eq!(u, "mon_u");
        assert_eq!(p.as_deref(), Some("mon_p"));
        assert_eq!(db.as_deref(), Some("appdb"));
    }

    #[test]
    fn rate_derivation_and_buffer_hit_ratio_compute_cleanly() {
        let mut prev = HashMap::new();
        let t0 = Instant::now();
        let raw1 = RawNodeDbVitals {
            address: "127.0.0.1:5432".into(),
            configured_role: "primary".into(),
            reachable: true,
            xact_commit: Some(1_000),
            xact_rollback: Some(10),
            blks_hit: Some(990),
            blks_read: Some(10),
            tup_read: Some(10_000),
            tup_written: Some(2_000),
            ..Default::default()
        };
        let n1 = apply_node_rates(raw1, t0, &mut prev);
        assert!(n1.commit_tps.is_none());
        assert!((n1.buffer_hit_ratio.unwrap() - 0.99).abs() < 1e-6);

        let raw2 = RawNodeDbVitals {
            address: "127.0.0.1:5432".into(),
            configured_role: "primary".into(),
            reachable: true,
            xact_commit: Some(1_500),
            xact_rollback: Some(15),
            blks_hit: Some(1980),
            blks_read: Some(20),
            tup_read: Some(12_000),
            tup_written: Some(2_500),
            ..Default::default()
        };
        let t1 = t0 + Duration::from_secs(2);
        let n2 = apply_node_rates(raw2, t1, &mut prev);
        assert!((n2.commit_tps.unwrap() - 250.0).abs() < 1e-3);
        assert!((n2.rollback_tps.unwrap() - 2.5).abs() < 1e-3);
        assert!((n2.tup_read_per_sec.unwrap() - 1000.0).abs() < 1e-3);
        assert!((n2.tup_write_per_sec.unwrap() - 250.0).abs() < 1e-3);
        assert!((n2.blks_hit_per_sec.unwrap() - 495.0).abs() < 1e-3);
        assert!((n2.blks_read_per_sec.unwrap() - 5.0).abs() < 1e-3);
    }

    #[test]
    fn autocommit_block_rates_and_top_wait_event_compute_correctly() {
        let mut prev = HashMap::new();
        let t0 = Instant::now();
        let raw1 = RawNodeDbVitals {
            address: "nano-shard-0:5432".into(),
            configured_role: "primary".into(),
            reachable: true,
            xact_commit: Some(0),
            xact_rollback: Some(0),
            blks_hit: Some(1_000),
            blks_read: Some(0),
            tup_read: Some(5_000),
            tup_written: Some(100),
            ..Default::default()
        };
        let _ = apply_node_rates(raw1, t0, &mut prev);

        let raw2 = RawNodeDbVitals {
            address: "nano-shard-0:5432".into(),
            configured_role: "primary".into(),
            reachable: true,
            xact_commit: Some(0),
            xact_rollback: Some(0),
            blks_hit: Some(4_000),
            blks_read: Some(0),
            tup_read: Some(15_000),
            tup_written: Some(300),
            sessions: vec![
                DbSessionInfo {
                    pid: 101,
                    wait_event_type: Some("LWLock".into()),
                    wait_event: Some("WALWrite".into()),
                    ..Default::default()
                },
                DbSessionInfo {
                    pid: 102,
                    wait_event_type: Some("LWLock".into()),
                    wait_event: Some("WALWrite".into()),
                    ..Default::default()
                },
                DbSessionInfo {
                    pid: 103,
                    wait_event_type: Some("Client".into()),
                    wait_event: Some("ClientRead".into()),
                    ..Default::default()
                },
            ],
            ..Default::default()
        };
        let n2 = apply_node_rates(raw2, t0 + Duration::from_secs(2), &mut prev);
        assert_eq!(n2.commit_tps, Some(0.0));
        assert!((n2.blks_hit_per_sec.unwrap() - 1500.0).abs() < 1e-3);
        assert_eq!(n2.top_wait_event.as_deref(), Some("LWLock:WALWrite (2)"));
        let env = build_response(vec![n2], 1000, false);
        assert!((env.cluster.blks_hit_per_sec - 1500.0).abs() < 1e-3);
        assert_eq!(
            env.cluster.top_wait_event.as_deref(),
            Some("LWLock:WALWrite (2)")
        );
    }

    #[test]
    fn parse_postgres_url_handles_creds_ipv6_and_sslmode() {
        let (addr, cfg) =
            parse_postgres_url("postgres://alice:s3cr3t@db.internal:5433/prod?sslmode=require")
                .unwrap();
        assert_eq!(addr, "db.internal:5433");
        assert_eq!(cfg.user, "alice");
        assert_eq!(cfg.password.as_deref(), Some("s3cr3t"));
        assert_eq!(cfg.database.as_deref(), Some("prod"));
        assert_eq!(cfg.tls_mode, TlsMode::Require);

        let (v6_addr, v6_cfg) = parse_postgres_url("postgresql://[::1]/app").unwrap();
        assert_eq!(v6_addr, "[::1]:5432");
        assert_eq!(v6_cfg.user, "postgres");
        assert_eq!(v6_cfg.database.as_deref(), Some("app"));
    }

    #[tokio::test]
    async fn db_vitals_cache_honors_disabled_and_single_flight_ttl() {
        let mut cfg = ProxyConfig::default();
        cfg.admin.db_vitals.enabled = false;
        let state = Arc::new(AdminState::from_initial_config(&cfg));
        let (status, body) = state.db_vitals_cache.get_or_refresh(&state).await;
        assert_eq!(status, 503);
        assert_eq!(body["enabled"], false);

        // Pre-populate cache cleanly and verify concurrent reads hit cached snapshot within TTL.
        cfg.admin.db_vitals.enabled = true;
        cfg.admin.db_vitals.cache_ttl_ms = 5_000;
        let state2 = Arc::new(AdminState::from_initial_config(&cfg));
        {
            let mut g = state2.db_vitals_cache.inner.lock().await;
            g.last_snapshot = Some((Instant::now(), build_response(Vec::new(), 5_000, false)));
        }
        let (s2, b2) = state2.db_vitals_cache.get_or_refresh(&state2).await;
        assert_eq!(s2, 200);
        assert_eq!(b2["cached"], true);
    }
}
