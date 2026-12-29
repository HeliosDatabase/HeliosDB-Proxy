//! Admin API
//!
//! REST API for proxy management, monitoring, and configuration.
//! Includes HTTP SQL API for transparent write routing (TWR) and load balancing.

#[cfg(feature = "anomaly-detection")]
use crate::anomaly::AnomalyDetector;
use crate::config::{NodeConfig, NodeRole, ProxyConfig};
#[cfg(feature = "edge-proxy")]
use crate::edge::{EdgeCache, EdgeRegistry, InvalidationEvent};
use crate::node_overrides::{NodeControl, NodeOverride, OverrideKind};
#[cfg(feature = "wasm-plugins")]
use crate::plugins::PluginManager;
use crate::replay::{CommittedHistoryRequest, ReplayEngine, TimeTravelRequest};
use crate::server::{NodeHealth, ServerMetricsSnapshot};
use crate::{ProxyError, Result};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;
use tokio::sync::{broadcast, RwLock};

/// Static admin UI (vanilla HTML + JS). Compiled into the binary via
/// `include_str!` so deployments are a single binary — no extra file
/// serving or asset bundling. Served at `GET /` and `GET /ui`.
const ADMIN_UI_HTML: &str = include_str!("admin_ui.html");

/// On-demand underlying database vitals collector (`GET /api/db/vitals`).
pub mod db_vitals;
/// Policy endpoints (`/api/rate_limit`, `/api/circuit`, `/api/analytics/*`) and
/// their Prometheus series.
mod policies;
/// `GET /api/stats` (schema_version 1) for external pollers.
mod stats;
/// Per-tenant runtime rate-limit, cache-tier, and quota endpoints (`SUP-113`/`118`/`120`).
mod tenants;
/// Live hot-tuning endpoints (`GET/POST /api/admin/tune`, `POST /api/admin/tune/undo`).
pub mod tune;

/// Admin API server
/// Constant-time string comparison (admin token check).
fn constant_time_eq_str(a: &str, b: &str) -> bool {
    let (a, b) = (a.as_bytes(), b.as_bytes());
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for i in 0..a.len() {
        diff |= a[i] ^ b[i];
    }
    diff == 0
}

pub struct AdminServer {
    /// Listen address
    listen_address: String,
    /// Shared state with proxy
    state: Arc<AdminState>,
    /// Shutdown channel
    shutdown_tx: broadcast::Sender<()>,
    /// Shared daemon shutdown/handoff drain (`SIGUSR2`, `SIGTERM`, `SIGINT`).
    drain: crate::gateway_drain::GatewayDrain,
}

/// Wire-level HTTP response returned by [`AdminServer::dispatch_request`].
#[derive(Debug)]
pub(crate) enum AdminResponse {
    Json(u16, serde_json::Value),
    Text {
        status: u16,
        content_type: &'static str,
        body: String,
    },
    Html(u16, &'static str),
}

/// Shared live cutover override switch type alias.
pub type CutoverSwitch = Arc<arc_swap::ArcSwap<Option<Arc<crate::mirror::CutoverTarget>>>>;
/// Drain callback wired from `ProxyServer` (`POST /api/admin/{drain,undrain}`).
pub type DrainControlFn = Arc<dyn Fn(bool) + Send + Sync>;
/// Live reload callback wired from `ProxyServer` (`POST /api/admin/reload`).
pub type ReloadControlFn = Arc<
    dyn Fn() -> std::pin::Pin<
            Box<
                dyn std::future::Future<Output = std::result::Result<(bool, String), String>>
                    + Send,
            >,
        > + Send
        + Sync,
>;
/// Live hot-tune callback wired from `ProxyServer` (`POST /api/admin/tune`).
pub type TuneControlFn = Arc<
    dyn Fn(
            ProxyConfig,
        ) -> std::pin::Pin<
            Box<
                dyn std::future::Future<Output = std::result::Result<(bool, String), String>>
                    + Send,
            >,
        > + Send
        + Sync,
>;

/// Shared admin state
pub struct AdminState {
    /// Node health status
    pub node_health: RwLock<HashMap<String, NodeHealth>>,
    /// Server metrics
    pub metrics: RwLock<ServerMetricsSnapshot>,
    session_policy: RwLock<Option<Arc<crate::server::SessionPolicyCounters>>>,
    /// Active sessions count
    pub active_sessions: RwLock<u64>,
    /// Configuration (read-only)
    pub config_snapshot: RwLock<ConfigSnapshot>,
    /// Full proxy config (for SQL routing)
    pub proxy_config: RwLock<Option<ProxyConfig>>,
    /// Round-robin counter for read load balancing
    read_lb_counter: AtomicUsize,
    /// Registered command handlers
    commands: RwLock<HashMap<String, CommandHandler>>,
    /// Deprecated since 3.1: a connection pool manager the data path never
    /// used. Nothing reads it; `GET /pools` reports the data-path pool and
    /// the real per-node connections.
    #[cfg(feature = "pool-modes")]
    #[deprecated(
        since = "3.1.0",
        note = "unused; `GET /pools` reports the data-path pool"
    )]
    pub pool_manager: RwLock<Option<Arc<crate::pool::ConnectionPoolManager>>>,
    /// Circuit-breaker manager. Attached at startup; `/api/circuit` reports
    /// each node's live circuit state (closed / open / half-open).
    #[cfg(feature = "circuit-breaker")]
    pub circuit_breaker: RwLock<Option<Arc<crate::circuit_breaker::CircuitBreakerManager>>>,
    /// Rate limiter. Attached at startup when `[rate_limit] enabled`;
    /// `/api/rate_limit` reports live buckets, queue depth, and decisions.
    #[cfg(feature = "rate-limiting")]
    pub rate_limiter: RwLock<Option<Arc<crate::rate_limit::RateLimiter>>>,
    /// Time-travel replay engine. Optional so test fixtures don't have
    /// to wire a backend template; production startup attaches it via
    /// `with_replay_engine`. Endpoint returns 503 when missing.
    pub replay_engine: RwLock<Option<Arc<ReplayEngine>>>,
    /// Concurrency cap on `POST /api/replay` so parallel operator replay calls
    /// cannot monopolize admin worker tasks or target connections.
    replay_semaphore: tokio::sync::Semaphore,
    /// Authoritative primary tracker (H-01). Attached at startup; when
    /// present, `/topology` reports the provider's leader and epoch instead
    /// of re-deriving a primary from configured roles.
    pub primary_tracker: RwLock<Option<Arc<crate::primary_tracker::PrimaryTracker>>>,
    /// The daemon's published routing view (H-01 step 3). Attached at
    /// startup; `/topology` then reports the write leader and read set the
    /// data path routes by, from the same snapshot.
    pub routing: RwLock<Option<Arc<crate::routing_snapshot::RoutingView>>>,
    /// The switchover hold gate (`[switchover]`), for `GET`/`POST
    /// /api/switchover`, a cutover's `hold_ms`, `/metrics`, and `/api/stats`.
    pub switchover: RwLock<Option<Arc<crate::switchover_buffer::SwitchoverBuffer>>>,
    /// Shared planned-move barrier unifying `POST /api/switchover`,
    /// `POST /api/migration/cutover`, and `UpgradeOrchestrator` cutovers.
    pub planned_move_barrier: RwLock<Option<crate::upgrade_orchestrator::PlannedMoveBarrier>>,
    /// Active operator `POST /api/switchover` (`HoldReason::Manual`) ticket so
    /// manual holds participate in [`PlannedMoveBarrier`] conflict detection
    /// and escalation until released.
    manual_switchover_ticket:
        parking_lot::Mutex<Option<crate::upgrade_orchestrator::BarrierTicket>>,
    /// The INSERT coalescer (`[batch]`), for `/metrics` and `/api/stats`.
    pub batch: RwLock<Option<Arc<crate::batch::Coalescer>>>,
    /// P-03 latency histograms and replay-refusal counters (shared with the
    /// data path). Attached at startup; `/metrics` and
    /// `/metrics/prometheus` then include them.
    pub latency: RwLock<Option<Arc<crate::metrics_hist::ProxyLatency>>>,
    /// Per-reason standby offload refusal counters (Row 34).
    pub(crate) offload_refusal_counters: RwLock<Option<Arc<crate::server::OffloadRefusalCounters>>>,
    /// Per-reason Transaction Replay refusal detail counters (Row 34).
    pub(crate) tr_refusal_counters: RwLock<Option<Arc<crate::server::TrRefusalCounters>>>,
    /// The gateway idle pools (H-06), for their per-gateway counters on
    /// `/metrics`. Attached at startup.
    pub gateway_pools: RwLock<Option<Arc<crate::gateway_pool::GatewayPools>>>,
    /// Per-node backend connection caps (H-05), for `/metrics`.
    pub node_slots: RwLock<Option<Arc<crate::node_slots::NodeSlots>>>,
    /// Per-tenant client caps (H-05), for `/metrics`.
    pub tenant_slots: RwLock<Option<Arc<crate::tenant_slots::TenantSlots>>>,
    /// Per-tenant runtime cache-tier controls (`SUP-113`).
    pub tenant_controls: RwLock<Option<Arc<crate::tenant_controls::TenantRuntimeControls>>>,
    /// Per-tenant statement latency histograms (`SUP-115`), for `/metrics`,
    /// `/api/stats`, and `/metrics/prometheus`.
    pub tenant_latency: RwLock<Option<Arc<crate::metrics_hist::TenantLatency>>>,
    /// The query-result cache, for its counters and retained bytes on
    /// `/metrics` (P-03). Attached at startup when `[cache] enabled`.
    #[cfg(feature = "query-cache")]
    pub query_cache: RwLock<Option<Arc<crate::cache::QueryCache>>>,
    /// The MCP gateway's tool-result cache, for `/metrics` and `GET` /
    /// `POST /api/mcp/cache[/clear]`. Attached at startup when `[mcp]
    /// tool_cache_enabled`.
    #[cfg(feature = "query-cache")]
    pub mcp_cache: RwLock<Option<Arc<crate::mcp_cache::McpToolCache>>>,
    /// Schema routing (`[schema_routing] enabled`), for
    /// `/api/schema_routing`, `/api/schema_routing/{tables,analyze,refresh}`
    /// (and hyphenated aliases), `/metrics`, and `/api/stats`.
    #[cfg(feature = "schema-routing")]
    pub schema_routing: RwLock<Option<Arc<crate::schema_routing::SchemaRoutingService>>>,
    /// Live `[auto_promote]` status for `GET /api/promotion`.
    pub promoter: RwLock<Option<Arc<parking_lot::Mutex<crate::auto_promote::PromoterStatus>>>>,
    /// WASM plugin manager. None when the proxy started without
    /// plugins (or with a different feature set). `/plugins`
    /// endpoint returns 503 when missing; UI panel says "no plugin
    /// manager attached".
    #[cfg(feature = "wasm-plugins")]
    pub plugin_manager: RwLock<Option<Arc<PluginManager>>>,
    /// Chaos-mode overrides: per-node-address marker that the chaos
    /// system (POST /api/chaos) has forced this node to a particular
    /// state. Lets the UI distinguish "operationally disabled" from
    /// "chaos-injected fault" and lets `Reset` restore everything.
    pub chaos_overrides: RwLock<HashMap<String, ChaosOverride>>,
    /// The server's node-eligibility control (Sprinter b251750f1d54).
    /// Attached by the daemon at startup; `/nodes/{addr}/enable|disable`
    /// and `/api/chaos` then change health and routing, not only this
    /// display copy.
    pub node_control: RwLock<Option<Arc<dyn NodeControl>>>,
    /// Anomaly detector — same Arc the server populates from the
    /// query path. /api/anomalies polls this for the recent-events
    /// ring buffer.
    #[cfg(feature = "anomaly-detection")]
    pub anomaly_detector: RwLock<Option<Arc<AnomalyDetector>>>,
    /// Query-analytics engine — same Arc the server records on from the query
    /// path. `/api/analytics` reads top queries + slow-query log from it.
    #[cfg(feature = "query-analytics")]
    pub analytics: RwLock<Option<Arc<crate::analytics::QueryAnalytics>>>,
    /// Edge proxy cache + registry. Cache surfaces stats; registry
    /// is the home-side fanout for invalidations.
    #[cfg(feature = "edge-proxy")]
    pub edge_cache: RwLock<Option<Arc<EdgeCache>>>,
    #[cfg(feature = "edge-proxy")]
    pub edge_registry: RwLock<Option<Arc<EdgeRegistry>>>,
    /// Bearer token required on admin requests (except liveness probes).
    /// `None` = open. Set once at startup from `config.admin_token`.
    pub auth_token: RwLock<Option<String>>,
    /// Traffic-mirror / migration info for `/api/migration/status`. `Some`
    /// when `[mirror] enabled`.
    pub migration: RwLock<Option<MigrationInfo>>,
    /// Branch-database config for `/api/branch`. `Some` when `[branch]
    /// enabled`.
    pub branch: RwLock<Option<crate::config::BranchConfig>>,
    /// Live daemon route/cache/policy explainer for `POST /api/route/explain` (`D3`).
    pub route_explainer: RwLock<Option<Arc<dyn crate::server::explain_helios::RouteExplainer>>>,
    /// The data-path idle backend pool (`[pool_mode] mode = "transaction"`
    /// or `"statement"`), for its existing counters on `/api/stats`.
    /// Attached at startup; `None` in session mode.
    #[cfg(feature = "pool-modes")]
    pub backend_pool: RwLock<Option<Arc<crate::pool::BackendIdlePool>>>,
    /// Zero-downtime major-version upgrade orchestrator (`PX-W11`).
    pub upgrade_orchestrator: RwLock<Option<Arc<crate::upgrade_orchestrator::UpgradeOrchestrator>>>,
    /// Proxy-wide cutover override shared with `/api/migration/cutover` &
    /// `/api/upgrade/{id}/tick`.
    pub cutover: RwLock<Option<CutoverSwitch>>,
    /// Multi-proxy fleet coordinator (`PX-H01`).
    pub fleet: RwLock<Option<Arc<crate::fleet::FleetCoordinator>>>,
    /// Intelligent sharding coordinator (`PX-W09`).
    pub sharding: RwLock<Option<Arc<crate::sharding::ShardRuntime>>>,
    /// Callback toggling server-wide drain mode (`POST /api/admin/{drain,undrain}`).
    pub drain_control: RwLock<Option<DrainControlFn>>,
    /// Callback running disk config reload (`POST /api/admin/reload`).
    pub reload_control: RwLock<Option<ReloadControlFn>>,
    /// Callback applying live in-memory config patches (`POST /api/admin/tune`).
    pub tune_control: RwLock<Option<TuneControlFn>>,
    /// Config file path attached when daemon started with `-c/--config`.
    pub config_path: RwLock<Option<std::path::PathBuf>>,
    /// Single-flight TTL cache for `GET /api/db/vitals`.
    pub db_vitals_cache: db_vitals::DbVitalsCache,
    /// Bounded undo stack for live `POST /api/admin/tune` patches.
    pub tune_history: tune::TuneHistory,
    /// When this state was created (daemon startup): `/api/stats`
    /// `uptime_secs`.
    started_at: std::time::Instant,
    /// Live runtime scheduler/driver state reported by `GET /api/runtime`.
    pub runtime_info: RwLock<Option<crate::runtime::RuntimeInfoState>>,
}

/// What the admin API needs to report migration status, without owning the
/// mirror worker.
#[derive(Clone)]
pub struct MigrationInfo {
    pub target: String,
    pub writes_only: bool,
    pub metrics: Arc<crate::mirror::MirrorMetrics>,
    /// Mirror config (source + target) for snapshot bootstrap.
    pub config: crate::config::MirrorConfig,
    /// The proxy's cutover switch and the target to promote to.
    pub cutover: CutoverSwitch,
    pub cutover_target: crate::mirror::CutoverTarget,
    /// Live mirror handle for cutover flip/rollback epoch and post-flip retention.
    pub mirror: Option<crate::mirror::MirrorHandle>,
}

/// Chaos override applied to a single node. Today only the
/// `ForceUnhealthy` flavour is implemented — `inject_query_delay`
/// is the natural follow-up but wants per-query interception that
/// lives in the server message loop, not here.
#[derive(Debug, Clone, Serialize)]
pub struct ChaosOverride {
    /// Wall-clock when the override was applied (RFC 3339).
    pub since: String,
    /// "force_unhealthy" | "delay_ms"
    pub kind: String,
    /// Free-form description shown in admin UI.
    pub note: String,
}

/// Command handler type
type CommandHandler = Arc<dyn Fn(&[&str]) -> Result<String> + Send + Sync>;

/// Configuration snapshot for admin API
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ConfigSnapshot {
    pub listen_address: String,
    pub admin_address: String,
    pub tr_enabled: bool,
    pub tr_mode: String,
    pub pool_min_connections: usize,
    pub pool_max_connections: usize,
    pub nodes: Vec<NodeSnapshot>,
    /// Keys the loaded config file carried that the proxy does not know
    /// (each warned at load; refused under `strict_config`). Follows a
    /// SIGHUP reload. Empty when the config came from CLI flags.
    #[serde(default)]
    pub ignored_config_keys: Vec<String>,
    /// Canonical SHA-256 fingerprint of this config for fleet drift detection.
    #[serde(default)]
    pub config_sha256: String,
}

/// Node configuration snapshot
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NodeSnapshot {
    pub address: String,
    pub role: String,
    pub weight: u32,
    pub enabled: bool,
}

impl AdminServer {
    /// Create a new admin server
    pub fn new(listen_address: String, state: Arc<AdminState>) -> Self {
        let (shutdown_tx, _) = broadcast::channel(1);

        Self {
            listen_address,
            state,
            shutdown_tx,
            drain: crate::gateway_drain::GatewayDrain::new(),
        }
    }

    /// Take part in the daemon's shutdown/handoff drain: keep serving probes
    /// and `/metrics` throughout the drain window while terminating long-lived
    /// `/api/edge/subscribe` SSE streams cleanly when draining begins.
    pub fn with_drain(mut self, drain: crate::gateway_drain::GatewayDrain) -> Self {
        self.drain = drain;
        self
    }

    /// True if `path_only` (query string already stripped) is a liveness or
    /// readiness health-probe endpoint.
    #[inline]
    fn is_probe_path(path_only: &str) -> bool {
        matches!(
            path_only,
            "/health" | "/healthz" | "/livez" | "/readyz" | "/health/live" | "/health/ready"
        )
    }

    /// Run the admin server
    pub async fn run(&self) -> Result<()> {
        // SO_REUSEPORT like the client listener, so a binary handoff can re-bind
        // the admin address concurrently while the old process drains (Batch H).
        let listener = crate::server::bind_reuseport(&self.listen_address)?;

        tracing::info!(
            "Admin API listening on {} (SO_REUSEPORT)",
            self.listen_address
        );

        let mut shutdown_rx = self.shutdown_tx.subscribe();
        // Bound concurrent general admin connections while keeping dedicated
        // fast-lane capacity (`RESERVED_PROBE_CONNS`) exclusively for health
        // probes (`/health`, `/healthz`, `/livez`, `/readyz`, `/health/live`,
        // `/health/ready`) so slow `/api/replay` or SSE streams can never
        // starve orchestrator liveness/readiness checks (PX-S03).
        let conn_limit = std::sync::Arc::new(tokio::sync::Semaphore::new(Self::MAX_ADMIN_CONNS));
        let probe_limit =
            std::sync::Arc::new(tokio::sync::Semaphore::new(Self::RESERVED_PROBE_CONNS));
        let drain = self.drain.clone();
        let accept_errors = crate::accept::AcceptErrors::new("admin");

        loop {
            tokio::select! {
                biased;
                _ = shutdown_rx.recv() => {
                    tracing::info!("Admin server shutting down");
                    break;
                }
                accept_result = listener.accept() => {
                    match accept_result {
                        Ok((stream, addr)) => {
                            let (permit, probe_only) = match conn_limit.clone().try_acquire_owned() {
                                Ok(p) => (p, false),
                                Err(_) => match probe_limit.clone().try_acquire_owned() {
                                    Ok(p) => (p, true),
                                    Err(_) => {
                                        tracing::warn!(%addr, "admin connection and probe limits reached; dropping");
                                        drop(stream);
                                        continue;
                                    }
                                },
                            };
                            let drain_for_conn = drain.clone();
                            let state = self.state.clone();
                            tokio::spawn(async move {
                                let _permit = permit; // released when the connection ends
                                if let Err(e) = Self::handle_connection_inner(
                                    stream,
                                    addr,
                                    state,
                                    probe_only,
                                    Some(drain_for_conn),
                                )
                                .await
                                {
                                    tracing::error!("Admin connection error: {}", e);
                                }
                            });
                        }
                        Err(e) => accept_errors.settle(&e).await,
                    }
                }
            }
        }

        Ok(())
    }

    /// Max concurrent general admin connections; excess fall back to the
    /// probe-only fast lane (`RESERVED_PROBE_CONNS`).
    const MAX_ADMIN_CONNS: usize = 256;
    /// Dedicated capacity reserved exclusively for health/readiness probes when
    /// `MAX_ADMIN_CONNS` is saturated (PX-S03).
    const RESERVED_PROBE_CONNS: usize = 64;
    /// Overall deadline for reading one admin request (request line + headers + body).
    const ADMIN_READ_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(15);
    /// Bounded deadline for writing one HTTP response on the admin port.
    const ADMIN_WRITE_TIMEOUT: std::time::Duration = crate::http_util::HTTP_WRITE_TIMEOUT;
    /// Bound on every SSE write+flush (preamble, event frame,
    /// heartbeat), mirroring the data path's CLIENT_WRITE_TIMEOUT
    /// convention: a subscriber that stops reading must be reaped, not
    /// pin its admin task + connection permit forever. Comfortably
    /// above one 15s heartbeat interval.
    #[cfg(feature = "edge-proxy")]
    const ADMIN_SSE_WRITE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);
    /// Max number of header lines accepted per admin request.
    const MAX_ADMIN_HEADERS: usize = 100;
    /// Max total bytes of the header section.
    const MAX_ADMIN_HEADER_BYTES: usize = 64 * 1024;
    /// Max admin request body. Admin payloads (config fragments, replay windows)
    /// are small; this bounds the `vec![0u8; content_length]` allocation.
    const MAX_ADMIN_BODY_BYTES: usize = 8 * 1024 * 1024;

    /// Handle an admin connection
    #[cfg(test)]
    pub(crate) async fn handle_connection(
        stream: TcpStream,
        addr: SocketAddr,
        state: Arc<AdminState>,
    ) -> Result<()> {
        Self::handle_connection_inner(stream, addr, state, false, None).await
    }

    async fn handle_connection_inner(
        mut stream: TcpStream,
        addr: SocketAddr,
        state: Arc<AdminState>,
        probe_only: bool,
        drain_ctx: Option<crate::gateway_drain::GatewayDrain>,
    ) -> Result<()> {
        tracing::debug!("Admin connection from {}", addr);

        let (reader, mut writer) = stream.split();
        let mut reader = BufReader::new(reader);
        let mut line = String::new();

        // One single deadline bounds the entire request-read phase (request
        // line + all headers + optional body) so slow-loris dribbling across
        // 100 header lines cannot multiply the timeout 100x.
        let read_deadline = tokio::time::Instant::now() + Self::ADMIN_READ_TIMEOUT;

        // Read HTTP request headers
        let mut headers = Vec::new();
        let mut content_length: usize = 0;
        let mut header_bytes: usize = 0;

        loop {
            line.clear();
            let bytes_read =
                match tokio::time::timeout_at(read_deadline, reader.read_line(&mut line)).await {
                    Ok(r) => r.map_err(|e| ProxyError::Network(format!("Read error: {}", e)))?,
                    Err(_) => return Ok(()), // read deadline expired — drop the connection
                };

            if bytes_read == 0 || line == "\r\n" || line == "\n" {
                break;
            }

            // Bound header size + count so a client streaming header lines
            // forever cannot grow memory without limit (unauthenticated DoS).
            header_bytes += bytes_read;
            if headers.len() >= Self::MAX_ADMIN_HEADERS
                || header_bytes > Self::MAX_ADMIN_HEADER_BYTES
            {
                Self::send_response(
                    &mut writer,
                    431,
                    "Request Header Fields Too Large",
                    "header section too large",
                )
                .await?;
                return Ok(());
            }

            // Parse Content-Length header
            let trimmed = line.trim();
            if trimmed.to_ascii_lowercase().starts_with("content-length:") {
                if let Some(len_str) = trimmed.split(':').nth(1) {
                    content_length = len_str.trim().parse().unwrap_or(0);
                }
            }
            headers.push(trimmed.to_string());
        }

        if headers.is_empty() {
            return Ok(());
        }

        // Parse request line before body checks so probe-only fast-lane
        // rejections happen immediately.
        let request_line = &headers[0];
        let parts: Vec<&str> = request_line.split_whitespace().collect();

        if parts.len() < 2 {
            Self::send_response(&mut writer, 400, "Bad Request", "Invalid request line").await?;
            return Ok(());
        }

        let method = parts[0];
        let path = parts[1];
        let path_only = path.split('?').next().unwrap_or(path);

        // Reserved probe fast-lane: when `MAX_ADMIN_CONNS` is full, only GET
        // health/readiness probes may use the reserved probe permits; any
        // other route gets an immediate 503 JSON rejection.
        if probe_only && !(method == "GET" && Self::is_probe_path(path_only)) {
            Self::send_json_response(
                &mut writer,
                503,
                &serde_json::json!({ "error": "admin connection limit reached" }),
            )
            .await?;
            return Ok(());
        }

        // Reject an oversized declared body BEFORE allocating for it: the old
        // `vec![0u8; content_length]` would zero-fill an attacker-chosen size
        // (e.g. `Content-Length: 99999999999`) and OOM the whole process on the
        // default-open admin port.
        if content_length > Self::MAX_ADMIN_BODY_BYTES {
            Self::send_response(
                &mut writer,
                413,
                "Payload Too Large",
                "request body exceeds admin size limit",
            )
            .await?;
            return Ok(());
        }

        // Bearer-token gate. Liveness and readiness probes (`/health`,
        // `/health/live`, `/health/ready` and their z-suffixed aliases) stay
        // open so orchestrators can health-check without the token; the static
        // dashboard shell (`/`, `/ui`) also stays open so operators can load
        // the UI without first knowing the token. Everything else is rejected
        // with 401 JSON unless `Authorization: Bearer <token>` matches.
        let mut fleet_hmac_candidate = false;
        let mut bearer_ok = false;
        {
            let required = state.auth_token.read().await.clone();
            let has_fleet_sig = method == "POST"
                && matches!(
                    path_only,
                    "/api/fleet/promote_claim"
                        | "/api/fleet/invalidate"
                        | "/api/fleet/session_handoff"
                )
                && headers.iter().any(|h| {
                    h.split_once(':').is_some_and(|(k, _)| {
                        k.trim()
                            .eq_ignore_ascii_case(crate::fleet::FLEET_SIGNATURE_HEADER)
                    })
                });
            if let Some(token) = required {
                let is_open = method == "GET"
                    && (Self::is_probe_path(path_only)
                        || matches!(path_only, "/" | "/ui" | "/ui/"));
                bearer_ok = Self::admin_authorized(&headers, &token);
                if !is_open && !bearer_ok {
                    if has_fleet_sig {
                        fleet_hmac_candidate = true;
                    } else {
                        Self::send_json_response(
                            &mut writer,
                            401,
                            &serde_json::json!({ "error": "missing or invalid admin bearer token" }),
                        )
                        .await?;
                        return Ok(());
                    }
                }
            } else if has_fleet_sig {
                fleet_hmac_candidate = true;
            }
        }

        // Long-lived SSE subscription for edge invalidations (T3.2, H5).
        // Intercepted here — before the one-shot `dispatch_request` — because
        // one-shot writers frame with `Content-Length` + `Connection: close`.
        #[cfg(feature = "edge-proxy")]
        if method == "GET" && path_only == "/api/edge/subscribe" {
            let params = parse_query_params(path);
            let edge_id = params.get("edge_id").map(String::as_str).unwrap_or("");
            if edge_id.is_empty() {
                Self::send_json_response(
                    &mut writer,
                    400,
                    &serde_json::json!({ "error": "edge_id query parameter is required" }),
                )
                .await?;
                return Ok(());
            }
            let region = params.get("region").map(String::as_str).unwrap_or("");
            let base_url = params.get("base_url").map(String::as_str).unwrap_or("");
            let cursor = params.get("last_event_id").map(String::as_str);
            // Pass the drain handle so `drain.close()` ends long-lived SSE
            // streams cleanly on shutdown/handoff.
            return Self::handle_edge_subscribe(
                &mut writer,
                &state,
                edge_id,
                region,
                base_url,
                cursor,
                drain_ctx.as_ref(),
            )
            .await;
        }
        #[cfg(not(feature = "edge-proxy"))]
        let _ = &drain_ctx;

        // Read request body for POST/PUT requests under the same whole-request deadline.
        let body = if content_length > 0 && (method == "POST" || method == "PUT") {
            let mut body_buf = vec![0u8; content_length];
            match tokio::time::timeout_at(read_deadline, reader.read_exact(&mut body_buf)).await {
                Ok(r) => {
                    r.map_err(|e| ProxyError::Network(format!("Body read error: {}", e)))?;
                }
                Err(_) => return Ok(()), // body read deadline expired — drop the connection
            }
            Some(String::from_utf8_lossy(&body_buf).to_string())
        } else {
            None
        };

        if method == "POST"
            && matches!(
                path_only,
                "/api/fleet/promote_claim" | "/api/fleet/invalidate" | "/api/fleet/session_handoff"
            )
            && !bearer_ok
        {
            let fleet_guard = state.fleet.read().await.clone();
            let has_secret = fleet_guard.as_ref().and_then(|f| f.secret()).is_some();
            if fleet_hmac_candidate || has_secret {
                let raw_bytes = body.as_deref().unwrap_or("").as_bytes();
                let verified = match fleet_guard.as_ref() {
                    Some(f) => f.verify_request(method, path_only, raw_bytes, &headers),
                    None => Err("fleet coordinator not attached"),
                };
                if let Err(msg) = verified {
                    Self::send_json_response(
                        &mut writer,
                        401,
                        &serde_json::json!({ "error": msg }),
                    )
                    .await?;
                    return Ok(());
                }
            }
        }

        match Self::dispatch_request(method, path, body.as_deref(), &state).await {
            Ok(AdminResponse::Json(status, body)) => {
                Self::send_json_response(&mut writer, status, &body).await?;
            }
            Ok(AdminResponse::Text {
                status,
                content_type,
                body,
            }) => {
                Self::send_text_response(&mut writer, status, content_type, &body).await?;
            }
            Ok(AdminResponse::Html(status, html)) => {
                Self::send_html_response(&mut writer, status, html).await?;
            }
            Err(e) => {
                let error = ErrorResponse {
                    error: e.to_string(),
                };
                Self::send_json_response(&mut writer, 500, &error).await?;
            }
        }

        Ok(())
    }

    /// True if the request carries `Authorization: Bearer <token>` matching
    /// the configured admin token (constant-time compare).
    fn admin_authorized(headers: &[String], token: &str) -> bool {
        let expected = format!("Bearer {}", token);
        for h in headers {
            let mut sp = h.splitn(2, ':');
            let name = sp.next().unwrap_or("").trim();
            if name.eq_ignore_ascii_case("authorization") {
                let value = sp.next().unwrap_or("").trim();
                return constant_time_eq_str(value, &expected);
            }
        }
        false
    }

    /// Serve a text/html HTTP response. Used by the admin UI route.
    async fn send_html_response(
        writer: &mut tokio::net::tcp::WriteHalf<'_>,
        status: u16,
        html: &str,
    ) -> Result<()> {
        let status_text = crate::http_util::reason_phrase(status);
        let head = format!(
            "HTTP/1.1 {} {}\r\nContent-Type: text/html; charset=utf-8\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
            status,
            status_text,
            html.len(),
        );
        tokio::time::timeout(Self::ADMIN_WRITE_TIMEOUT, async {
            writer.write_all(head.as_bytes()).await?;
            writer.write_all(html.as_bytes()).await
        })
        .await
        .map_err(|_| ProxyError::Network("Write timeout".to_string()))?
        .map_err(|e| ProxyError::Network(format!("Write error: {}", e)))?;
        Ok(())
    }

    /// Serve a plain-text HTTP response with an explicit `Content-Type`
    /// (e.g. Prometheus text exposition `text/plain; version=0.0.4; charset=utf-8`).
    async fn send_text_response(
        writer: &mut tokio::net::tcp::WriteHalf<'_>,
        status: u16,
        content_type: &str,
        body: &str,
    ) -> Result<()> {
        let status_text = crate::http_util::reason_phrase(status);
        let head = format!(
            "HTTP/1.1 {} {}\r\nContent-Type: {}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
            status,
            status_text,
            content_type,
            body.len(),
        );
        tokio::time::timeout(Self::ADMIN_WRITE_TIMEOUT, async {
            writer.write_all(head.as_bytes()).await?;
            writer.write_all(body.as_bytes()).await
        })
        .await
        .map_err(|_| ProxyError::Network("Write timeout".to_string()))?
        .map_err(|e| ProxyError::Network(format!("Write error: {}", e)))?;
        Ok(())
    }

    /// Dispatch a wire-level HTTP request to its [`AdminResponse`] (Owner
    /// Decision A2): `GET /metrics/prometheus` serves raw Prometheus text
    /// exposition (`text/plain; version=0.0.4; charset=utf-8`) by default, and
    /// JSON `{"text": ...}` when `?format=json` is requested.
    pub(crate) async fn dispatch_request(
        method: &str,
        path: &str,
        body: Option<&str>,
        state: &Arc<AdminState>,
    ) -> Result<AdminResponse> {
        let path_only = path.split('?').next().unwrap_or(path);
        if method == "GET" && (path_only == "/" || path_only == "/ui" || path_only == "/ui/") {
            return Ok(AdminResponse::Html(200, ADMIN_UI_HTML));
        }
        if method == "GET" && path_only == "/metrics/prometheus" {
            let prometheus = Self::build_prometheus_metrics(state).await;
            let wants_json = parse_query_params(path)
                .get("format")
                .is_some_and(|fmt| fmt.eq_ignore_ascii_case("json"));
            if wants_json {
                return Ok(AdminResponse::Json(
                    200,
                    serde_json::json!({ "text": prometheus }),
                ));
            }
            return Ok(AdminResponse::Text {
                status: 200,
                content_type: "text/plain; version=0.0.4; charset=utf-8",
                body: prometheus,
            });
        }
        let (status, json) = Self::route_request(method, path, body, state).await?;
        Ok(AdminResponse::Json(status, json))
    }

    /// Route a request to the appropriate handler (crate-visible so the
    /// daemon's own tests can drive an endpoint against a live state).
    pub(crate) async fn route_request(
        method: &str,
        path: &str,
        body: Option<&str>,
        state: &Arc<AdminState>,
    ) -> Result<(u16, serde_json::Value)> {
        match (method, path) {
            // SQL API - Execute SQL with TWR (Transparent Write Routing)
            ("POST", "/api/sql") => Self::handle_sql_request(body, state).await,

            // Health endpoints (z-suffixed aliases are token-exempt probe paths)
            ("GET", "/health") | ("GET", "/healthz") => {
                let health = HealthResponse {
                    status: "ok",
                    ignored_config_keys: state
                        .config_snapshot
                        .read()
                        .await
                        .ignored_config_keys
                        .len(),
                };
                Ok((200, serde_json::to_value(health)?))
            }
            ("GET", "/health/ready") | ("GET", "/readyz") => {
                // A draining process has closed its listener: not ready,
                // whatever its nodes' health.
                let draining = state
                    .session_policy
                    .read()
                    .await
                    .as_ref()
                    .is_some_and(|p| p.draining.load(Ordering::Relaxed));
                let ready = !draining && Self::check_readiness(state).await;
                let response = ReadinessResponse {
                    ready,
                    message: if ready {
                        "Proxy is ready"
                    } else if draining {
                        "Proxy is draining"
                    } else {
                        "Proxy is not ready"
                    },
                };
                let status = if ready { 200 } else { 503 };
                Ok((status, serde_json::to_value(response)?))
            }
            ("GET", "/health/live") | ("GET", "/livez") => {
                let response = LivenessResponse { alive: true };
                Ok((200, serde_json::to_value(response)?))
            }

            // Metrics
            ("GET", "/metrics") => {
                let metrics = state.metrics.read().await.clone();
                let mut body = serde_json::to_value(MetricsResponse::from(metrics))?;
                if let Some(map) = body.as_object_mut() {
                    let policy = state.session_policy.read().await;
                    map.insert(
                        "copy_input_timeouts".into(),
                        policy
                            .as_ref()
                            .map_or(0, |p| p.copy_input_timeouts.load(Ordering::Relaxed))
                            .into(),
                    );
                    map.insert(
                        "query_cache_context_bypassed".into(),
                        policy
                            .as_ref()
                            .map_or(0, |p| {
                                p.query_cache_context_bypassed.load(Ordering::Relaxed)
                            })
                            .into(),
                    );
                    map.insert(
                        "shard_routing_errors".into(),
                        policy
                            .as_ref()
                            .map_or(0, |p| p.shard_routing_errors.load(Ordering::Relaxed))
                            .into(),
                    );
                    map.insert(
                        "sessions_drained".into(),
                        policy
                            .as_ref()
                            .map_or(0, |p| p.sessions_drained.load(Ordering::Relaxed))
                            .into(),
                    );
                    map.insert(
                        "draining".into(),
                        policy
                            .as_ref()
                            .is_some_and(|p| p.draining.load(Ordering::Relaxed))
                            .into(),
                    );
                    let auth_snap = policy
                        .as_ref()
                        .map(|p| p.auth.snapshot())
                        .unwrap_or_default();
                    map.insert(
                        "auth".into(),
                        serde_json::json!({
                            "attempts": auth_snap.attempts,
                            "successes": auth_snap.successes,
                            "rejections": auth_snap.rejections,
                            "refused": auth_snap.refused,
                            "cache_hits": auth_snap.cache_hits,
                            "provider_errors": auth_snap.provider_errors,
                            "tls_required": auth_snap.tls_required,
                            "protocol_errors": auth_snap.protocol_errors,
                            "jwks_refreshes": auth_snap.jwks_refreshes,
                            "jwks_refresh_failures": auth_snap.jwks_refresh_failures,
                            "api_key_reloads": auth_snap.api_key_reloads,
                            "api_key_reload_failures": auth_snap.api_key_reload_failures,
                        }),
                    );
                    if let Some(l) = state.latency.read().await.as_ref() {
                        map.insert("latency".into(), l.to_json());
                    }
                    if let Some(c) = state.offload_refusal_counters.read().await.as_ref() {
                        map.insert("standby_offload_refusals".into(), c.to_json());
                    }
                    if let Some(c) = state.tr_refusal_counters.read().await.as_ref() {
                        map.insert("tr_refusal_details".into(), c.to_json());
                    }
                    if let Some(gate) = state.switchover.read().await.as_ref() {
                        map.insert("switchover".into(), Self::switchover_json(gate));
                    }
                    if let Some(batch) = state.batch.read().await.as_ref() {
                        map.insert("batch".into(), Self::batch_json(batch));
                    }
                    if let Some(s) = state.node_slots.read().await.as_ref() {
                        map.insert("node_slots".into(), serde_json::to_value(s.stats())?);
                        if let Some(r) = s.reconnect_stats() {
                            map.insert("reconnect_slots".into(), serde_json::to_value(r)?);
                        }
                        if let Some(r) = s.replay_stats() {
                            map.insert("replay_slots".into(), serde_json::to_value(r)?);
                        }
                    }
                    #[cfg(feature = "pool-modes")]
                    if let Some(p) = state.backend_pool.read().await.as_ref() {
                        map.insert("backend_pool".into(), Self::backend_pool_json(p));
                    }
                    if let Some(s) = state.tenant_slots.read().await.as_ref() {
                        let tenant_pools = s.pool_stats();
                        if !tenant_pools.is_empty() {
                            map.insert("tenant_pools".into(), serde_json::to_value(tenant_pools)?);
                        }
                        if !s.is_empty() {
                            map.insert("tenant_slots".into(), serde_json::to_value(s.stats())?);
                        }
                        if s.has_budgets() {
                            map.insert(
                                "tenant_budgets".into(),
                                serde_json::to_value(s.budget_stats())?,
                            );
                        }
                    }
                    if let Some(tl) = state.tenant_latency.read().await.as_ref() {
                        map.insert("tenant_latency".into(), tl.to_json());
                    }
                    if let Some(p) = state.gateway_pools.read().await.as_ref() {
                        let pools: serde_json::Map<String, serde_json::Value> = p
                            .labelled()
                            .iter()
                            .map(|(gw, pool)| {
                                (
                                    gw.to_string(),
                                    serde_json::json!({
                                        "reuses": pool.reuse_count(),
                                        "discards": pool.discard_count(),
                                        "misses": pool.miss_count(),
                                        "idle": pool.idle_count(),
                                    }),
                                )
                            })
                            .collect();
                        map.insert("gateway_pools".into(), pools.into());
                    }
                    map.insert("gateway_cache".into(), crate::gateway_cache::stats_json());
                    #[cfg(feature = "query-cache")]
                    if let Some(c) = state.query_cache.read().await.as_ref() {
                        map.insert("query_cache".into(), Self::query_cache_json(c));
                    }
                    #[cfg(feature = "observability")]
                    map.insert(
                        "observability".into(),
                        serde_json::to_value(crate::observability::metrics_snapshot())?,
                    );
                    #[cfg(any(feature = "query-cache", feature = "edge-proxy"))]
                    map.insert(
                        "cache_dependencies".into(),
                        crate::server::dependency_stats_json(),
                    );
                    #[cfg(feature = "query-cache")]
                    if let Some(c) = state.mcp_cache.read().await.as_ref() {
                        map.insert("mcp_cache".into(), c.stats_json());
                    }
                    map.insert("mcp_memory".into(), crate::mcp_memory::stats_json());
                    if let Some(p) = policy.as_ref() {
                        map.insert("routing_placement".into(), p.placement.to_json());
                    }
                    #[cfg(feature = "schema-routing")]
                    if let Some(s) = state.schema_routing.read().await.as_ref() {
                        map.insert("schema_routing".into(), s.stats_json());
                    }
                    #[cfg(feature = "edge-proxy")]
                    if let Some(e) = state.edge_cache.read().await.as_ref() {
                        let s = e.stats();
                        map.insert(
                            "edge_cache".into(),
                            serde_json::json!({
                                "retained_bytes": e.retained_bytes(),
                                "gap_flushes": s.gap_flushes,
                            }),
                        );
                    }
                }
                Ok((200, body))
            }
            ("GET", p) if p == "/metrics/prometheus" || p.starts_with("/metrics/prometheus?") => {
                let prometheus = Self::build_prometheus_metrics(state).await;
                Ok((200, serde_json::json!({ "text": prometheus })))
            }

            // Node management
            ("GET", "/nodes") => {
                let overrides = Self::node_overrides(state).await;
                let health = state.node_health.read().await;
                let nodes: Vec<NodeHealthResponse> = health
                    .values()
                    .map(|h| NodeHealthResponse::from(h.clone()).with_override(&overrides))
                    .collect();
                Ok((200, serde_json::to_value(nodes)?))
            }
            ("GET", path) if path.starts_with("/nodes/") => {
                let node_addr = path.trim_start_matches("/nodes/");
                let overrides = Self::node_overrides(state).await;
                let health = state.node_health.read().await;
                match health.get(node_addr) {
                    Some(h) => Ok((
                        200,
                        serde_json::to_value(
                            NodeHealthResponse::from(h.clone()).with_override(&overrides),
                        )?,
                    )),
                    None => Ok((404, serde_json::json!({ "error": "Node not found" }))),
                }
            }
            // Enable clears any override on the node (an operational disable
            // or a chaos fault); disable holds it out of routing.
            ("POST", path) if path.starts_with("/nodes/") && path.ends_with("/enable") => {
                let node_addr = path
                    .trim_start_matches("/nodes/")
                    .trim_end_matches("/enable");
                if let Err(e) = Self::apply_node_override(state, node_addr, None).await {
                    return Ok((404, serde_json::json!({ "error": e.to_string() })));
                }
                state.chaos_overrides.write().await.remove(node_addr);
                Ok((200, serde_json::json!({ "status": "enabled" })))
            }
            ("POST", path) if path.starts_with("/nodes/") && path.ends_with("/disable") => {
                let node_addr = path
                    .trim_start_matches("/nodes/")
                    .trim_end_matches("/disable");
                let held = NodeOverride::now(
                    OverrideKind::Disabled,
                    "disabled via POST /nodes/{addr}/disable",
                );
                if let Err(e) = Self::apply_node_override(state, node_addr, Some(held)).await {
                    return Ok((404, serde_json::json!({ "error": e.to_string() })));
                }
                Ok((200, serde_json::json!({ "status": "disabled" })))
            }

            // Topology — joins config (role) with node_health (healthy)
            // so external controllers (operator, ops dashboards) can
            // populate `currentPrimary` / `healthyNodes` /
            // `unhealthyNodes` in one round-trip. Designed for
            // poll-friendly use; never blocks.
            ("GET", "/topology") => {
                let topo = Self::compute_topology(state).await;
                Ok((200, serde_json::to_value(topo)?))
            }

            #[cfg(feature = "schema-routing")]
            (
                "GET",
                "/api/schema_routing"
                | "/api/schema_routing/tables"
                | "/api/schema-routing"
                | "/api/schema-routing/tables",
            ) => Self::handle_schema_routing(state, |s| Ok((200, s.tables_json()))).await,
            #[cfg(feature = "schema-routing")]
            ("POST", "/api/schema_routing/analyze" | "/api/schema-routing/analyze") => {
                let sql = body
                    .and_then(|b| serde_json::from_str::<serde_json::Value>(b).ok())
                    .and_then(|v| v.get("sql").and_then(|s| s.as_str()).map(str::to_string));
                match sql {
                    Some(sql) => {
                        Self::handle_schema_routing(state, |s| Ok((200, s.analyze_json(&sql))))
                            .await
                    }
                    None => Ok((
                        400,
                        serde_json::json!({ "error": "body must be {\"sql\": \"...\"}" }),
                    )),
                }
            }
            #[cfg(feature = "schema-routing")]
            ("POST", "/api/schema_routing/refresh" | "/api/schema-routing/refresh") => {
                Self::handle_schema_routing_refresh(state).await
            }
            #[cfg(not(feature = "schema-routing"))]
            (
                "GET",
                "/api/schema_routing"
                | "/api/schema_routing/tables"
                | "/api/schema-routing"
                | "/api/schema-routing/tables",
            )
            | ("POST", "/api/schema_routing/analyze" | "/api/schema-routing/analyze")
            | ("POST", "/api/schema_routing/refresh" | "/api/schema-routing/refresh") => Ok((
                503,
                serde_json::json!({ "error": "schema-routing feature not compiled in" }),
            )),

            // Differentiator D3 — in-proxy route, cache & policy diagnostic without
            // touching any backend socket (`POST /api/route/explain`).
            ("POST", "/api/route/explain") => Self::handle_route_explain(state, body).await,

            // Time-travel replay — replays a journal window against a
            // target backend (typically a staging DB). Body shape is
            // `ReplayRequestBody` below.
            ("POST", "/api/replay") => {
                if !state.config_snapshot.read().await.tr_enabled {
                    return Ok((
                        503,
                        serde_json::json!({
                            "error": "transaction replay disabled (tr_enabled = false)"
                        }),
                    ));
                }
                let _replay_permit = match state.replay_semaphore.try_acquire() {
                    Ok(permit) => permit,
                    Err(_) => {
                        return Ok((
                            429,
                            serde_json::json!({
                                "error": "too many concurrent /api/replay requests"
                            }),
                        ));
                    }
                };
                let started = std::time::Instant::now();
                let result = Self::handle_replay_request(body, state).await;
                if let Some(l) = state.latency.read().await.as_ref() {
                    l.operator_replay.record(started.elapsed());
                }
                result
            }

            // Shadow execution (T3.4) — runs a query against a source
            // backend AND a shadow backend, diffs the result. Used for
            // major-version upgrade validation, schema-migration
            // canaries, replica-drift detection. Body is
            // `ShadowRequestBody`.
            ("POST", "/api/shadow") => Self::handle_shadow_request(body).await,

            // Loaded WASM plugins — name, version, hooks, state,
            // invocation count. Returns 503 when no plugin manager
            // is attached (proxy started without --features
            // wasm-plugins or with plugins disabled in config).
            ("GET", "/plugins") => Self::handle_plugins_list(state).await,
            // Every file of the plugin directory and its state (loaded,
            // stale after a failed new version, shadowed, failed, pending).
            ("GET", "/plugins/files") => Self::handle_plugin_files(state).await,
            // Rescan the plugin directory now (as a SIGHUP does) and report
            // what changed.
            ("POST", "/plugins/reload") => Self::handle_plugins_reload(state).await,

            // Anomaly detector recent-events feed (T3.1). Optional
            // ?limit query string clamps the response size; default
            // is 100 events newest-first.
            #[cfg(feature = "anomaly-detection")]
            ("GET", p) if p == "/anomalies" || p.starts_with("/anomalies?") => {
                Self::handle_anomalies_list(p, state).await
            }
            #[cfg(not(feature = "anomaly-detection"))]
            ("GET", p) if p == "/anomalies" || p.starts_with("/anomalies?") => Ok((
                503,
                serde_json::json!({ "error": "anomaly-detection feature not compiled in" }),
            )),

            // Query analytics: top queries, slow-query log, patterns, and intents.
            #[cfg(feature = "query-analytics")]
            ("GET", p)
                if p == "/api/analytics"
                    || p == "/analytics"
                    || p.starts_with("/api/analytics?")
                    || p.starts_with("/analytics?")
                    || p.starts_with("/api/analytics/")
                    || p.starts_with("/analytics/") =>
            {
                Self::handle_analytics_route(p, state).await
            }
            #[cfg(not(feature = "query-analytics"))]
            ("GET", p)
                if p == "/api/analytics"
                    || p == "/analytics"
                    || p.starts_with("/api/analytics?")
                    || p.starts_with("/analytics?")
                    || p.starts_with("/api/analytics/")
                    || p.starts_with("/analytics/") =>
            {
                Ok((
                    503,
                    serde_json::json!({ "error": "query-analytics feature not compiled in" }),
                ))
            }

            // Rate limiter summary and per-key snapshot (`?key=user:alice`).
            #[cfg(feature = "rate-limiting")]
            ("GET", p) if p == "/api/rate_limit" || p.starts_with("/api/rate_limit?") => {
                Self::handle_rate_limit(p, state).await
            }
            #[cfg(not(feature = "rate-limiting"))]
            ("GET", p) if p == "/api/rate_limit" || p.starts_with("/api/rate_limit?") => Ok((
                503,
                serde_json::json!({ "error": "rate-limiting feature not compiled in" }),
            )),

            // MCP tool-result cache: totals and per-owner usage, and a clear
            // after writes the proxy did not see.
            #[cfg(feature = "query-cache")]
            ("GET", "/api/mcp/cache") => Self::handle_mcp_cache(state).await,
            #[cfg(feature = "query-cache")]
            ("POST", "/api/mcp/cache/clear") => Self::handle_mcp_cache_clear(body, state).await,
            #[cfg(not(feature = "query-cache"))]
            ("GET", "/api/mcp/cache") | ("POST", "/api/mcp/cache/clear") => Ok((
                503,
                serde_json::json!({ "error": "query-cache feature not compiled in" }),
            )),

            // Query-cache heatmap: per-table counters over the window, plus
            // recommendations naming real [cache] keys.
            #[cfg(feature = "query-cache")]
            ("GET", p) if p == "/api/cache/heatmap" || p.starts_with("/api/cache/heatmap?") => {
                Self::handle_cache_heatmap(state).await
            }
            #[cfg(feature = "query-cache")]
            ("POST", "/api/cache/warm") => Self::handle_cache_warm(body, state).await,
            #[cfg(not(feature = "query-cache"))]
            ("GET", p) if p == "/api/cache/heatmap" || p.starts_with("/api/cache/heatmap?") => {
                Ok((
                    503,
                    serde_json::json!({ "error": "query-cache feature not compiled in" }),
                ))
            }
            #[cfg(not(feature = "query-cache"))]
            ("POST", "/api/cache/warm") => Ok((
                503,
                serde_json::json!({ "error": "query-cache feature not compiled in" }),
            )),
            ("POST", "/api/cache/invalidate") => Self::handle_cache_invalidate(body, state).await,
            ("POST", "/api/cache/flush") => Self::handle_cache_invalidate(None, state).await,

            // Fleet coordination & live admin lifecycle (`PX-H01` / `PX-H02`).
            ("GET", "/api/fleet/status") => Self::handle_fleet_status(state).await,
            ("POST", "/api/fleet/promote_claim") => {
                Self::handle_fleet_promote_claim(body, state).await
            }
            ("POST", "/api/fleet/invalidate") => Self::handle_fleet_invalidate(body, state).await,
            ("POST", "/api/fleet/session_handoff") => {
                Self::handle_fleet_session_handoff(body, state).await
            }
            ("POST", "/api/admin/drain") => Self::handle_admin_drain(true, state).await,
            ("POST", "/api/admin/undrain") => Self::handle_admin_drain(false, state).await,
            ("POST", "/api/admin/reload") => Self::handle_admin_reload(state).await,
            ("GET", "/api/admin/tune") => Ok(tune::handle_tune_get(state).await),
            ("POST", "/api/admin/tune") => Ok(tune::handle_tune_post(body, state).await),
            ("POST", "/api/admin/tune/undo") => Ok(tune::handle_tune_undo(state).await),
            (m, p)
                if matches!(m, "GET" | "POST" | "PUT")
                    && (p == "/api/tenants"
                        || p.starts_with("/api/tenants/")
                        || p.starts_with("/api/tenants?")
                        || p == "/api/admin/tenants"
                        || p.starts_with("/api/admin/tenants/")
                        || p.starts_with("/api/admin/tenants?")) =>
            {
                Ok(tenants::handle_tenant_request(m, p, body, state).await)
            }
            ("GET", p) if p == "/api/db/vitals" || p.starts_with("/api/db/vitals?") => {
                Ok(state.db_vitals_cache.get_or_refresh(state).await)
            }

            // Intelligent sharding (`PX-W09` `S1`–`S5`).
            ("GET", "/api/sharding/status") => Self::handle_sharding_status(state).await,
            ("POST", "/api/sharding/map") => Self::handle_sharding_map_update(body, state).await,
            ("GET", "/api/sharding/skew") => Self::handle_sharding_skew(state).await,
            ("GET", "/api/sharding/advisor") => Self::handle_sharding_advisor(state).await,
            ("POST", "/api/sharding/what_if") => Self::handle_sharding_what_if(body, state).await,

            // Edge mode (T3.2). Stats panel for the home; the home's
            // registered edges + cache stats; and a manual
            // invalidation endpoint for ops drills. (The live SSE
            // stream, `GET /api/edge/subscribe`, never reaches this
            // dispatch — `handle_connection` intercepts it first,
            // since the one-shot JSON writers here can't hold a
            // stream open.)
            #[cfg(feature = "edge-proxy")]
            ("GET", "/api/edge") => Self::handle_edge_status(state).await,
            #[cfg(feature = "edge-proxy")]
            ("POST", "/api/edge/register") => Self::handle_edge_register(body, state).await,
            #[cfg(feature = "edge-proxy")]
            ("POST", "/api/edge/invalidate") => Self::handle_edge_invalidate(body, state).await,
            #[cfg(not(feature = "edge-proxy"))]
            ("GET", "/api/edge")
            | ("POST", "/api/edge/register")
            | ("POST", "/api/edge/invalidate") => Ok((
                503,
                serde_json::json!({ "error": "edge-proxy feature not compiled in" }),
            )),
            // Without the feature the subscribe intercept above is compiled
            // out, so the SSE path falls through to here: same 503 as its
            // sibling edge routes (query string included in the match).
            #[cfg(not(feature = "edge-proxy"))]
            ("GET", p) if p == "/api/edge/subscribe" || p.starts_with("/api/edge/subscribe?") => {
                Ok((
                    503,
                    serde_json::json!({ "error": "edge-proxy feature not compiled in" }),
                ))
            }

            // Chaos engineering — controlled fault injection for HA
            // testing. Body is `ChaosRequestBody`; supported actions
            // are `force_unhealthy` / `restore` / `reset`.
            ("POST", "/api/chaos") => Self::handle_chaos_request(body, state).await,
            // Read current overrides so the UI can show "what's
            // currently broken on purpose".
            ("GET", "/api/chaos") => {
                let overrides = state.chaos_overrides.read().await.clone();
                Ok((200, serde_json::to_value(overrides)?))
            }

            // Live per-node circuit-breaker state and operator actions (`open` /
            // `close` / `reset`).
            #[cfg(feature = "circuit-breaker")]
            ("GET", "/api/circuit") => Self::handle_circuit_status(state).await,
            #[cfg(feature = "circuit-breaker")]
            ("POST", "/api/circuit") => Self::handle_circuit_action(body, state).await,
            #[cfg(not(feature = "circuit-breaker"))]
            ("GET", "/api/circuit") | ("POST", "/api/circuit") => Ok((
                503,
                serde_json::json!({ "error": "circuit-breaker feature not enabled" }),
            )),

            // Switchover hold gate (`PX-W05`): inspect status, hold, or release.
            ("GET", "/api/switchover") => Self::handle_switchover(None, state).await,
            ("POST", "/api/switchover") => Self::handle_switchover(Some(body), state).await,

            // Automatic-promotion status (`[auto_promote]`); `enabled:false`
            // when the feature is off.
            ("GET", "/api/promotion") => {
                let st = match state.promoter.read().await.as_ref() {
                    Some(p) => p.lock().clone(),
                    None => Default::default(),
                };
                Ok((200, serde_json::to_value(st)?))
            }
            ("GET", "/api/promotion/candidates") => Self::handle_promotion_candidates(state).await,
            ("GET", "/api/promotion/history") => Self::handle_promotion_history(state).await,

            // Zero-downtime PostgreSQL major-version upgrade orchestrator (`PX-W11`).
            ("GET", "/api/upgrade") => Self::handle_upgrade_list(state).await,
            ("POST", "/api/upgrade/start") => Self::handle_upgrade_start(body, state).await,
            ("GET", p) if p.starts_with("/api/upgrade/") => {
                Self::handle_upgrade_get(p, state).await
            }
            ("POST", p) if p.starts_with("/api/upgrade/") && p.ends_with("/tick") => {
                Self::handle_upgrade_tick(p, state).await
            }
            ("POST", p) if p.starts_with("/api/upgrade/") && p.ends_with("/cancel") => {
                Self::handle_upgrade_cancel(p, body, state).await
            }

            // Migration / traffic-mirror status
            ("GET", "/api/migration/status") | ("GET", "/migration/status") => {
                match state.migration.read().await.as_ref() {
                    Some(info) => {
                        let st =
                            crate::mirror::status(&info.target, info.writes_only, &info.metrics);
                        let mut v = serde_json::to_value(st)?;
                        let cut = info.cutover.load_full().is_some();
                        v["cutover_active"] = serde_json::json!(cut);
                        if let Some(mirror) = info.mirror.as_ref() {
                            v["flipped"] = serde_json::json!(mirror.is_flipped());
                            v["flip_epoch"] = serde_json::json!(mirror.flip_epoch());
                            v["post_flip_retained"] =
                                serde_json::json!(mirror.retained_post_flip().len());
                        }
                        Ok((200, v))
                    }
                    None => Ok((
                        503,
                        serde_json::json!({ "error": "traffic mirroring not enabled" }),
                    )),
                }
            }

            // Promote the mirror target to primary: new connections route there.
            // With `hold_ms`, writes are held at the switchover gate while the
            // mirror catches up (capped at `[switchover] max_hold_ms`).
            ("POST", p)
                if matches!(
                    p.split('?').next(),
                    Some("/api/migration/cutover" | "/migration/cutover")
                ) =>
            {
                Self::handle_cutover(p, body, state).await
            }

            // Roll a cutover back to the original primary.
            ("POST", "/api/migration/cutover/rollback")
            | ("POST", "/migration/cutover/rollback") => {
                let info = state.migration.read().await.clone();
                let Some(info) = info else {
                    return Ok((
                        503,
                        serde_json::json!({ "error": "traffic mirroring not enabled" }),
                    ));
                };
                info.cutover.store(Arc::new(None));
                let post_flip_retained = if let Some(mirror) = info.mirror.as_ref() {
                    let retained = mirror.rollback_flip();
                    let count = retained.len();
                    tracing::warn!(
                        target = %info.cutover_target.addr,
                        post_flip_retained = count,
                        "migration cutover rolled back; retained post-flip transactions returned for reconciliation"
                    );
                    count
                } else {
                    0
                };
                Ok((
                    200,
                    serde_json::json!({
                        "ok": true,
                        "rolled_back": true,
                        "post_flip_retained": post_flip_retained,
                    }),
                ))
            }

            // Snapshot-bootstrap named tables from the source into the mirror.
            ("POST", "/api/migration/snapshot") | ("POST", "/migration/snapshot") => {
                let info = state.migration.read().await.clone();
                let Some(info) = info else {
                    return Ok((
                        503,
                        serde_json::json!({ "error": "traffic mirroring not enabled" }),
                    ));
                };
                let body = body.unwrap_or("{}");
                let req: serde_json::Value = serde_json::from_str(body)
                    .map_err(|e| ProxyError::Internal(format!("invalid JSON: {}", e)))?;
                let tables: Vec<String> = req
                    .get("tables")
                    .and_then(|t| t.as_array())
                    .map(|a| {
                        a.iter()
                            .filter_map(|v| v.as_str().map(String::from))
                            .collect()
                    })
                    .unwrap_or_default();
                if tables.is_empty() {
                    return Ok((
                        400,
                        serde_json::json!({ "error": "provide a non-empty 'tables' array" }),
                    ));
                }
                match crate::mirror::snapshot_tables(&info.config, &tables).await {
                    Ok(rep) => {
                        let total: u64 = rep.iter().map(|t| t.copied).sum();
                        Ok((
                            200,
                            serde_json::json!({ "ok": true, "tables": rep, "rows_copied": total }),
                        ))
                    }
                    Err(e) => Ok((500, serde_json::json!({ "ok": false, "error": e }))),
                }
            }

            // Branch databases: list / create / drop.
            ("GET", p) if p == "/api/branch" || p == "/branch" || p.starts_with("/api/branch?") => {
                let cfg = state.branch.read().await.clone();
                let Some(cfg) = cfg else {
                    return Ok((
                        503,
                        serde_json::json!({ "error": "branch databases not enabled" }),
                    ));
                };
                match crate::branch::list(&cfg).await {
                    Ok(branches) => Ok((200, serde_json::json!({ "branches": branches }))),
                    Err(e) => Ok((500, serde_json::json!({ "error": e }))),
                }
            }
            ("POST", p) if p == "/api/branch" || p == "/branch" => {
                let cfg = state.branch.read().await.clone();
                let Some(cfg) = cfg else {
                    return Ok((
                        503,
                        serde_json::json!({ "error": "branch databases not enabled" }),
                    ));
                };
                let req: serde_json::Value = serde_json::from_str(body.unwrap_or("{}"))
                    .map_err(|e| ProxyError::Internal(format!("invalid JSON: {}", e)))?;
                let name = req.get("name").and_then(|v| v.as_str()).unwrap_or("");
                if name.is_empty() {
                    return Ok((400, serde_json::json!({ "error": "provide 'name'" })));
                }
                let base = req.get("base").and_then(|v| v.as_str());
                match crate::branch::create(&cfg, name, base).await {
                    Ok(()) => Ok((
                        200,
                        serde_json::json!({ "ok": true, "branch": name,
                        "base": base.unwrap_or(&cfg.base_database) }),
                    )),
                    Err(e) => Ok((500, serde_json::json!({ "ok": false, "error": e }))),
                }
            }
            ("DELETE", p) if p.starts_with("/api/branch") || p.starts_with("/branch") => {
                let cfg = state.branch.read().await.clone();
                let Some(cfg) = cfg else {
                    return Ok((
                        503,
                        serde_json::json!({ "error": "branch databases not enabled" }),
                    ));
                };
                let name = p.find("name=").map(|i| &p[i + 5..]).unwrap_or("");
                if name.is_empty() {
                    return Ok((
                        400,
                        serde_json::json!({ "error": "provide ?name=<branch>" }),
                    ));
                }
                match crate::branch::drop(&cfg, name).await {
                    Ok(()) => Ok((200, serde_json::json!({ "ok": true, "dropped": name }))),
                    Err(e) => Ok((500, serde_json::json!({ "ok": false, "error": e }))),
                }
            }

            // Configuration
            ("GET", "/config") => {
                let config = state.config_snapshot.read().await.clone();
                Ok((200, serde_json::to_value(config)?))
            }

            // Sessions
            ("GET", "/sessions") => {
                let count = *state.active_sessions.read().await;
                let response = SessionsResponse {
                    active_sessions: count,
                };
                Ok((200, serde_json::to_value(response)?))
            }

            // Pools
            ("GET", "/pools") => {
                let pools = Self::get_pool_stats(state).await;
                Ok((200, serde_json::to_value(pools)?))
            }

            // Version
            ("GET", "/version") => {
                let response = VersionResponse {
                    version: crate::VERSION.to_string(),
                    build_time: env!("CARGO_PKG_VERSION").to_string(),
                };
                Ok((200, serde_json::to_value(response)?))
            }

            // One versioned stats document for external pollers (HeliosDB-Lite's
            // proxy system views): schema_version 1, every section always
            // present (docs/admin-api.md, tests/fixtures/api-stats-v1.schema.json).
            ("GET", p) if p == "/api/stats" || p.starts_with("/api/stats?") => {
                Ok((200, serde_json::to_value(stats::build(state).await)?))
            }

            // Capabilities manifest (D-05): per-subsystem compiled/enabled/
            // wired state, so an operator can see what this binary and config
            // actually provide.
            ("GET", "/capabilities") | ("GET", "/api/capabilities") => {
                let cfg = state.proxy_config.read().await;
                match cfg.as_ref() {
                    Some(c) => Ok((
                        200,
                        serde_json::json!({
                            "strict_config": c.strict_config,
                            "capabilities": crate::capabilities::manifest(c),
                        }),
                    )),
                    None => Ok((503, serde_json::json!({ "error": "config not attached" }))),
                }
            }

            // Runtime execution mode, worker count, CPU pinning, active I/O driver,
            // and live least-loaded per-worker connection counts.
            ("GET", "/runtime") | ("GET", "/api/runtime") => {
                if let Some(info) = state.runtime_info.read().await.clone() {
                    Ok((200, serde_json::to_value(info.snapshot())?))
                } else {
                    let cfg = state.proxy_config.read().await;
                    let runtime = cfg.as_ref().map(|c| c.runtime.clone()).unwrap_or_default();
                    let (active_driver, dispatch_policy) = match runtime.mode {
                        crate::config::RuntimeMode::WorkStealing => {
                            ("tokio_work_stealing", "work_stealing")
                        }
                        crate::config::RuntimeMode::ThreadPerCore => ("epoll", "least_loaded"),
                    };
                    let status = crate::runtime::RuntimeStatus {
                        mode: runtime.mode.as_str(),
                        configured_driver: runtime.driver.as_str(),
                        active_driver,
                        dispatch_policy,
                        listen_address: cfg
                            .as_ref()
                            .map(|c| c.listen_address.clone())
                            .unwrap_or_default(),
                        workers: crate::runtime::resolve_worker_count(runtime.workers),
                        pin_cores: runtime.pin_cores,
                        pinned_cores: Vec::new(),
                        worker_active_connections: Vec::new(),
                        worker_dispatched_connections: Vec::new(),
                    };
                    Ok((200, serde_json::to_value(status)?))
                }
            }

            // Plugin KV — runtime configuration of loaded plugins.
            // Prefix-guard arm: placed AFTER every exact-path match so it
            // can never shadow one. `/admin/kv/` is a unique prefix no
            // exact route uses, so ordering only matters relative to the
            // 404 catch-all below.
            #[cfg(feature = "wasm-plugins")]
            (m, p) if p.starts_with("/admin/kv/") => Self::handle_kv(m, p, body, state).await,
            #[cfg(not(feature = "wasm-plugins"))]
            (_m, p) if p.starts_with("/admin/kv/") => Ok((
                501,
                serde_json::json!({ "error": "proxy built without the wasm-plugins feature" }),
            )),

            // Not found
            _ => Ok((404, serde_json::json!({ "error": "Not found" }))),
        }
    }

    /// Handle SQL execution request with TWR (Transparent Write Routing)
    async fn handle_sql_request(
        body: Option<&str>,
        state: &Arc<AdminState>,
    ) -> Result<(u16, serde_json::Value)> {
        // Parse request body
        let body = body.ok_or_else(|| ProxyError::Internal("Missing request body".to_string()))?;
        let request: SqlRequest = serde_json::from_str(body)
            .map_err(|e| ProxyError::Internal(format!("Invalid JSON: {}", e)))?;

        let sql = request.query.trim();
        if sql.is_empty() {
            return Ok((400, serde_json::json!({ "error": "Empty query" })));
        }

        // Classify query as read or write
        let is_write = Self::is_write_query(sql);
        let query_type = if is_write { "write" } else { "read" };

        // Get proxy config
        let proxy_config = state.proxy_config.read().await;
        let config = proxy_config
            .as_ref()
            .ok_or_else(|| ProxyError::Internal("Proxy config not initialized".to_string()))?;

        // Get node health
        let health = state.node_health.read().await;

        // Select target node based on query type
        let target_node = if is_write {
            // Write queries always go to primary / active writer
            Self::select_primary_node(config, &health, state)?
        } else {
            // Read queries can go to any healthy node with load balancing
            Self::select_read_node(config, &health, state)?
        };

        let target_address = format!("{}:{}", target_node.host, target_node.port);
        // Use HTTP port from node config (defaults to 8080)
        let http_port = target_node.http_port;
        let http_url = format!("http://{}:{}/api/sql", target_node.host, http_port);

        tracing::debug!(
            "Routing {} query to {} ({})",
            query_type,
            target_address,
            match target_node.role {
                NodeRole::Primary => "primary",
                NodeRole::Standby => "standby",
                NodeRole::ReadReplica => "replica",
            }
        );

        // Forward request to backend node
        let result = Self::forward_sql_request(&http_url, sql).await?;

        // Return result with routing metadata
        let response = SqlResponse {
            query_type: query_type.to_string(),
            routed_to: target_address,
            node_role: format!("{:?}", target_node.role).to_lowercase(),
            result,
        };

        Ok((200, serde_json::to_value(response)?))
    }

    /// Determine if a query is a write operation
    fn is_write_query(sql: &str) -> bool {
        let upper = sql.trim().to_uppercase();

        // Write operations
        if upper.starts_with("INSERT")
            || upper.starts_with("UPDATE")
            || upper.starts_with("DELETE")
            || upper.starts_with("CREATE")
            || upper.starts_with("ALTER")
            || upper.starts_with("DROP")
            || upper.starts_with("TRUNCATE")
            || upper.starts_with("GRANT")
            || upper.starts_with("REVOKE")
            || upper.starts_with("VACUUM")
            || upper.starts_with("REINDEX")
            || upper.starts_with("MERGE")
            || upper.starts_with("UPSERT")
        {
            return true;
        }

        // Transaction control that might contain writes
        if upper.starts_with("BEGIN")
            || upper.starts_with("COMMIT")
            || upper.starts_with("ROLLBACK")
            || upper.starts_with("SAVEPOINT")
        {
            // Transaction control goes to primary for safety
            return true;
        }

        // Read operations
        false
    }

    /// Select primary node for write queries
    fn select_primary_node<'a>(
        config: &'a ProxyConfig,
        health: &HashMap<String, NodeHealth>,
        state: &AdminState,
    ) -> Result<&'a NodeConfig> {
        if config.is_multi_writer() {
            let writers: Vec<&NodeConfig> = config
                .nodes
                .iter()
                .filter(|n| {
                    n.role == NodeRole::Primary
                        && n.enabled
                        && health.get(n.address()).map(|h| h.healthy).unwrap_or(false)
                })
                .collect();
            if writers.is_empty() {
                return Err(ProxyError::Internal(
                    "No healthy primary node available".to_string(),
                ));
            }
            let counter = state.read_lb_counter.fetch_add(1, Ordering::Relaxed);
            return Ok(writers[counter % writers.len()]);
        }
        config
            .nodes
            .iter()
            .find(|n| {
                n.role == NodeRole::Primary
                    && n.enabled
                    && health.get(n.address()).map(|h| h.healthy).unwrap_or(false)
            })
            .ok_or_else(|| ProxyError::Internal("No healthy primary node available".to_string()))
    }

    /// Select node for read queries with load balancing
    fn select_read_node<'a>(
        config: &'a ProxyConfig,
        health: &HashMap<String, NodeHealth>,
        state: &AdminState,
    ) -> Result<&'a NodeConfig> {
        // Get all healthy nodes (primary, standby, or replica)
        let healthy_nodes: Vec<&NodeConfig> = config
            .nodes
            .iter()
            .filter(|n| n.enabled && health.get(n.address()).map(|h| h.healthy).unwrap_or(false))
            .collect();

        if healthy_nodes.is_empty() {
            return Err(ProxyError::Internal(
                "No healthy nodes available".to_string(),
            ));
        }

        // If read/write splitting is enabled and there are standbys, prefer them
        if config.load_balancer.read_write_split {
            let read_nodes: Vec<&NodeConfig> = healthy_nodes
                .iter()
                .filter(|n| n.role == NodeRole::Standby || n.role == NodeRole::ReadReplica)
                .copied()
                .collect();

            if !read_nodes.is_empty() {
                // Round-robin across read nodes
                let counter = state.read_lb_counter.fetch_add(1, Ordering::Relaxed);
                let index = counter % read_nodes.len();
                return Ok(read_nodes[index]);
            }
        }

        // Fall back to round-robin across all healthy nodes
        let counter = state.read_lb_counter.fetch_add(1, Ordering::Relaxed);
        let index = counter % healthy_nodes.len();
        Ok(healthy_nodes[index])
    }

    /// Cap a backend-declared response `Content-Length` before it is used to
    /// size an allocation. A hostile or buggy backend answering
    /// `Content-Length: 99999999999` would otherwise make the admin task
    /// zero-fill a peer-chosen buffer and OOM the process. Mirrors the 413 the
    /// inbound admin path returns for an oversized request body, reusing the
    /// same `MAX_ADMIN_BODY_BYTES` cap. Pure, so it is unit-testable.
    fn check_forward_body_len(content_length: usize) -> Result<usize> {
        if content_length > Self::MAX_ADMIN_BODY_BYTES {
            return Err(ProxyError::Network(format!(
                "413 Payload Too Large: backend response Content-Length {} exceeds admin limit {}",
                content_length,
                Self::MAX_ADMIN_BODY_BYTES
            )));
        }
        Ok(content_length)
    }

    /// Forward SQL request to backend node's HTTP API
    async fn forward_sql_request(url: &str, sql: &str) -> Result<serde_json::Value> {
        // Build HTTP request
        let request_body = serde_json::json!({ "query": sql });
        let body_bytes = serde_json::to_vec(&request_body)
            .map_err(|e| ProxyError::Internal(format!("JSON serialization error: {}", e)))?;

        // Parse URL
        let url_parts: Vec<&str> = url.trim_start_matches("http://").splitn(2, '/').collect();
        if url_parts.is_empty() {
            return Err(ProxyError::Internal("Invalid URL".to_string()));
        }

        let host_port = url_parts[0];
        let path = if url_parts.len() > 1 {
            format!("/{}", url_parts[1])
        } else {
            "/".to_string()
        };

        // One deadline covers connect + request write + response head + response
        // body. Every one of these steps used to be unbounded in time, so a
        // backend that accepted the connection and then stalled pinned this
        // admin task (and its connection permit) forever.
        let deadline = tokio::time::Instant::now() + Self::ADMIN_READ_TIMEOUT;

        // Connect to backend
        let stream = tokio::time::timeout_at(deadline, TcpStream::connect(host_port))
            .await
            .map_err(|_| ProxyError::Network(format!("Timed out connecting to {}", host_port)))?
            .map_err(|e| {
                ProxyError::Network(format!("Failed to connect to {}: {}", host_port, e))
            })?;

        let (reader, mut writer) = stream.into_split();
        let mut reader = BufReader::new(reader);

        // Send HTTP request
        let request = format!(
            "POST {} HTTP/1.1\r\nHost: {}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
            path,
            host_port,
            body_bytes.len()
        );

        tokio::time::timeout_at(deadline, writer.write_all(request.as_bytes()))
            .await
            .map_err(|_| ProxyError::Network("Request write timeout".to_string()))?
            .map_err(|e| ProxyError::Network(format!("Write error: {}", e)))?;
        tokio::time::timeout_at(deadline, writer.write_all(&body_bytes))
            .await
            .map_err(|_| ProxyError::Network("Request body write timeout".to_string()))?
            .map_err(|e| ProxyError::Network(format!("Write body error: {}", e)))?;

        // Read the response head (status line + headers) under the same bounds
        // the inbound admin path enforces: header count and header bytes are
        // capped and the read is deadline-bounded. `read_head` discards the
        // start line, which is what this call site already did with the status
        // line.
        let head = crate::http_util::read_head(&mut reader, deadline).await?;

        // Reject an oversized declared Content-Length BEFORE it sizes an
        // allocation, then read the body under the same deadline.
        let content_length = Self::check_forward_body_len(head.content_length)?;
        let body_buf = crate::http_util::read_body(&mut reader, content_length, deadline).await?;

        let response_body = String::from_utf8_lossy(&body_buf);

        // Parse JSON response
        serde_json::from_str(&response_body).map_err(|e| {
            ProxyError::Internal(format!(
                "Invalid JSON response: {} - body: {}",
                e, response_body
            ))
        })
    }

    /// Build the full Prometheus text exposition body for `state`.
    async fn build_prometheus_metrics(state: &Arc<AdminState>) -> String {
        let metrics = state.metrics.read().await.clone();
        let mut prometheus = Self::format_prometheus_metrics(&metrics);
        {
            use std::fmt::Write as _;
            let policy = state.session_policy.read().await;
            let auth_snap = policy
                .as_ref()
                .map(|p| p.auth.snapshot())
                .unwrap_or_default();
            for (name, help, value) in [
                (
                    "heliosdb_proxy_copy_input_timeouts_total",
                    "Sessions terminated because client COPY input stalled",
                    policy
                        .as_ref()
                        .map_or(0, |p| p.copy_input_timeouts.load(Ordering::Relaxed)),
                ),
                (
                    "heliosdb_proxy_query_cache_context_bypassed_total",
                    "Read candidates bypassed after session context became unprovable",
                    policy.as_ref().map_or(0, |p| {
                        p.query_cache_context_bypassed.load(Ordering::Relaxed)
                    }),
                ),
                (
                    "heliosdb_proxy_shard_routing_errors_total",
                    "Distributed shard routing errors (HD001/HD002/HD003) relayed without marking backend down",
                    policy
                        .as_ref()
                        .map_or(0, |p| p.shard_routing_errors.load(Ordering::Relaxed)),
                ),
                (
                    "heliosdb_proxy_sessions_drained_total",
                    "Sessions ended by the shutdown drain once nothing of them was in flight",
                    policy
                        .as_ref()
                        .map_or(0, |p| p.sessions_drained.load(Ordering::Relaxed)),
                ),
                (
                    "heliosdb_proxy_auth_attempts_total",
                    "Authentication attempts processed by the zero-trust auth proxy",
                    auth_snap.attempts,
                ),
                (
                    "heliosdb_proxy_auth_successes_total",
                    "Authentication attempts that verified identity and granted a backend role",
                    auth_snap.successes,
                ),
                (
                    "heliosdb_proxy_auth_rejections_total",
                    "Authentication attempts rejected due to invalid credentials",
                    auth_snap.rejections,
                ),
                (
                    "heliosdb_proxy_auth_refused_total",
                    "Authentication attempts refused by policy, role_map, or tenant_binding",
                    auth_snap.refused,
                ),
                (
                    "heliosdb_proxy_auth_cache_hits_total",
                    "Authentication verifications served from the SHA-256 digest cache",
                    auth_snap.cache_hits,
                ),
                (
                    "heliosdb_proxy_auth_provider_errors_total",
                    "Authentication attempts failed because the upstream provider was unavailable",
                    auth_snap.provider_errors,
                ),
                (
                    "heliosdb_proxy_auth_tls_required_total",
                    "Authentication attempts refused because client TLS was required",
                    auth_snap.tls_required,
                ),
                (
                    "heliosdb_proxy_auth_protocol_errors_total",
                    "Authentication attempts aborted due to wire protocol violations",
                    auth_snap.protocol_errors,
                ),
                (
                    "heliosdb_proxy_auth_jwks_refreshes_total",
                    "Successful JWKS endpoint refreshes",
                    auth_snap.jwks_refreshes,
                ),
                (
                    "heliosdb_proxy_auth_jwks_refresh_failures_total",
                    "Failed JWKS endpoint refresh attempts",
                    auth_snap.jwks_refresh_failures,
                ),
                (
                    "heliosdb_proxy_auth_api_key_reloads_total",
                    "Successful API key store reloads",
                    auth_snap.api_key_reloads,
                ),
                (
                    "heliosdb_proxy_auth_api_key_reload_failures_total",
                    "Failed API key store reload attempts",
                    auth_snap.api_key_reload_failures,
                ),
            ] {
                let _ = writeln!(
                    prometheus,
                    "# HELP {name} {help}\n# TYPE {name} counter\n{name} {value}"
                );
            }
        }
        Self::push_config_prometheus(
            &mut prometheus,
            state.config_snapshot.read().await.ignored_config_keys.len(),
        );
        if let Some(t) = state.primary_tracker.read().await.as_ref() {
            if t.has_provider() {
                Self::push_topology_prometheus(&mut prometheus, t.provider_conflicts_total());
            }
        }
        #[cfg(feature = "rate-limiting")]
        if let Some(limiter) = state.rate_limiter.read().await.as_ref() {
            Self::push_rate_limit_prometheus(&mut prometheus, limiter);
        }
        #[cfg(feature = "circuit-breaker")]
        if let Some(cb) = state.circuit_breaker.read().await.clone() {
            Self::push_circuit_prometheus(&mut prometheus, state, &cb).await;
        }
        #[cfg(feature = "query-analytics")]
        if let Some(a) = state.analytics.read().await.as_ref() {
            Self::push_analytics_prometheus(&mut prometheus, a.dropped_total());
            Self::push_analytics_series_prometheus(&mut prometheus, a);
        }
        if let Some(l) = state.latency.read().await.as_ref() {
            l.write_prometheus(&mut prometheus);
        }
        if let Some(c) = state.offload_refusal_counters.read().await.as_ref() {
            c.write_prometheus(&mut prometheus);
        }
        if let Some(c) = state.tr_refusal_counters.read().await.as_ref() {
            c.write_prometheus(&mut prometheus);
        }
        #[cfg(feature = "observability")]
        crate::observability::write_prometheus(&mut prometheus);
        if let Some(p) = state.gateway_pools.read().await.as_ref() {
            Self::push_gateway_pool_prometheus(&mut prometheus, p);
        }
        Self::push_mcp_prometheus(&mut prometheus);
        crate::gateway_cache::write_prometheus(&mut prometheus);
        Self::push_gateway_result_refusals_prometheus(&mut prometheus);
        if let Some(p) = state.session_policy.read().await.as_ref() {
            p.placement.write_prometheus(&mut prometheus);
        }
        #[cfg(feature = "schema-routing")]
        if let Some(s) = state.schema_routing.read().await.as_ref() {
            s.write_prometheus(&mut prometheus);
        }
        if let Some(gate) = state.switchover.read().await.as_ref() {
            Self::push_switchover_prometheus(&mut prometheus, gate);
        }
        if let Some(batch) = state.batch.read().await.as_ref() {
            Self::push_batch_prometheus(&mut prometheus, batch);
        }
        if let Some(s) = state.node_slots.read().await.as_ref() {
            Self::push_node_slots_prometheus(&mut prometheus, &s.stats());
            if let Some(r) = s.reconnect_stats() {
                Self::push_reconnect_slots_prometheus(&mut prometheus, &r);
            }
        }
        if let Some(s) = state.tenant_slots.read().await.as_ref() {
            Self::push_tenant_slots_prometheus(&mut prometheus, &s.stats());
            Self::push_tenant_budgets_prometheus(&mut prometheus, &s.budget_stats());
            Self::push_tenant_pools_prometheus(&mut prometheus, &s.pool_stats());
        }
        if let Some(tl) = state.tenant_latency.read().await.as_ref() {
            tl.write_prometheus(&mut prometheus);
        }
        #[cfg(feature = "pool-modes")]
        if let Some(p) = state.backend_pool.read().await.as_ref() {
            Self::push_backend_pool_prometheus(&mut prometheus, p);
        }
        #[cfg(feature = "query-cache")]
        if let Some(c) = state.query_cache.read().await.as_ref() {
            Self::push_query_cache_prometheus(&mut prometheus, c);
        }
        #[cfg(any(feature = "query-cache", feature = "edge-proxy"))]
        crate::server::write_dependency_prometheus(&mut prometheus);
        #[cfg(feature = "query-cache")]
        if let Some(c) = state.mcp_cache.read().await.as_ref() {
            c.write_prometheus(&mut prometheus);
        }
        #[cfg(feature = "edge-proxy")]
        if let Some(e) = state.edge_cache.read().await.as_ref() {
            Self::push_edge_cache_prometheus(
                &mut prometheus,
                e.retained_bytes() as u64,
                e.stats().gap_flushes,
            );
        }
        if let Some(sh) = state.sharding.read().await.as_ref() {
            sh.format_prometheus(&mut prometheus);
        }
        prometheus
    }

    /// Check if proxy is ready to accept traffic: requires at least one
    /// healthy writable primary consistent with `/topology`'s leader view
    /// (never reporting `200` when only a read-only standby is healthy).
    async fn check_readiness(state: &Arc<AdminState>) -> bool {
        let health = state.node_health.read().await;
        if let Some(view) = state.routing.read().await.as_ref() {
            let snapshot = view.load();
            return snapshot
                .write_leader(std::time::Instant::now())
                .is_some_and(|leader| health.get(leader).map(|h| h.healthy).unwrap_or(true));
        }
        if let Some(tracker) = state.primary_tracker.read().await.as_ref() {
            if tracker.has_provider() || tracker.has_primary() {
                return tracker.authority_valid()
                    && tracker.get_primary().is_some_and(|info| {
                        health
                            .get(&info.address)
                            .map(|h| h.healthy)
                            .unwrap_or(false)
                    });
            }
        }
        let cfg = state.config_snapshot.read().await;
        cfg.nodes.iter().any(|n| {
            n.enabled
                && n.role.eq_ignore_ascii_case("primary")
                && health.get(&n.address).map(|h| h.healthy).unwrap_or(false)
        })
    }

    /// Apply an override to `node_addr` (or clear it with `None`): through
    /// the server's control when one is attached, so the change reaches
    /// health and routing before this returns, and always on the admin
    /// display copy. Without a control (library use) only the copy changes.
    async fn apply_node_override(
        state: &Arc<AdminState>,
        node_addr: &str,
        override_: Option<NodeOverride>,
    ) -> Result<()> {
        let control = state.node_control.read().await.clone();
        let (healthy, validated) = match control {
            Some(control) => (control.set_override(node_addr, override_)?, true),
            None => (override_.is_none(), false),
        };
        let mut health = state.node_health.write().await;
        match health.get_mut(node_addr) {
            Some(node_health) => node_health.healthy = healthy,
            // The server validated the node; its copy here may lag one sync.
            None if validated => {}
            None => return Err(ProxyError::Config(format!("Node not found: {}", node_addr))),
        }
        Ok(())
    }

    /// The server's current node overrides (empty without a control).
    async fn node_overrides(state: &Arc<AdminState>) -> HashMap<String, NodeOverride> {
        match state.node_control.read().await.as_ref() {
            Some(control) => control.overrides(),
            None => HashMap::new(),
        }
    }

    /// `GET /pools`: per node, the backend connections this proxy holds
    /// (in use and parked, from the node slots), the parked ones (the
    /// data-path pool, transaction / statement pooling), the sessions
    /// waiting for a slot, and the connections opened and closed since
    /// startup. Every node the proxy knows is listed, sorted.
    async fn get_pool_stats(state: &Arc<AdminState>) -> Vec<PoolStatsResponse> {
        let Some(slots) = state.node_slots.read().await.clone() else {
            return Vec::new();
        };
        #[cfg(feature = "pool-modes")]
        let pool = state.backend_pool.read().await.clone();
        slots
            .conn_stats()
            .into_iter()
            .map(|n| {
                #[cfg(feature = "pool-modes")]
                let idle = pool.as_ref().map_or(0, |p| p.idle_count_for_node(&n.node));
                #[cfg(not(feature = "pool-modes"))]
                let idle = 0;
                PoolStatsResponse {
                    active_connections: n.open.saturating_sub(idle) as u64,
                    idle_connections: idle as u64,
                    pending_requests: n.waiting as u64,
                    total_connections_created: n.opened,
                    total_connections_closed: n.opened.saturating_sub(n.open as u64),
                    max_connections: n.limit.map(|l| l as u64),
                    node: n.node,
                }
            })
            .collect()
    }

    /// Handle `POST /api/replay`. Body is a JSON `ReplayRequestBody`.
    /// Returns 503 when no replay engine is attached, 400 on a malformed
    /// body, inverted window or unknown `mode`, and 200 with the replay
    /// summary on success.
    async fn handle_replay_request(
        body: Option<&str>,
        state: &Arc<AdminState>,
    ) -> Result<(u16, serde_json::Value)> {
        let raw =
            body.ok_or_else(|| ProxyError::Internal("replay: empty request body".to_string()))?;
        let req: ReplayRequestBody = match serde_json::from_str(raw) {
            Ok(r) => r,
            Err(e) => {
                return Ok((
                    400,
                    serde_json::json!({ "error": format!("invalid body: {}", e) }),
                ));
            }
        };
        // Resolve the mode before anything else so a caller is never handed
        // a weaker replay than the one they asked for (TR-07).
        let committed = match req.mode.as_deref() {
            None | Some("time_window") => false,
            Some("committed_history") => true,
            Some(other) => {
                return Ok((
                    400,
                    serde_json::json!({
                        "error": format!(
                            "unknown replay mode {:?}: implemented modes are \"time_window\" \
                             (best-effort statement text in timestamp order) and \
                             \"committed_history\" (committed transactions in commit order, \
                             stop on first failure)",
                            other
                        ),
                    }),
                ));
            }
        };
        let engine = match state.replay_engine.read().await.clone() {
            Some(e) => e,
            None => {
                return Ok((
                    503,
                    serde_json::json!({ "error": "replay engine not attached" }),
                ));
            }
        };
        let result = if committed {
            let ch = CommittedHistoryRequest {
                from: req.from,
                to: req.to,
                after_commit_seq: req.after_commit_seq,
                target_host: req.target_host,
                target_port: req.target_port,
                target_user: req.target_user,
                target_password: req.target_password,
                target_database: req.target_database,
            };
            engine
                .replay_committed(&ch)
                .await
                .and_then(|s| serde_json::to_value(s).map_err(Into::into))
        } else {
            let tt = TimeTravelRequest {
                from: req.from,
                to: req.to,
                target_host: req.target_host,
                target_port: req.target_port,
                target_user: req.target_user,
                target_password: req.target_password,
                target_database: req.target_database,
            };
            engine
                .replay_window(&tt)
                .await
                .and_then(|s| serde_json::to_value(s).map_err(Into::into))
        };
        match result {
            Ok(mut resp) => {
                // Attach the journal's retained size and its structural
                // coverage so every summary states exactly what backed it
                // (TR-07).
                if let Some(obj) = resp.as_object_mut() {
                    obj.insert(
                        "coverage".to_string(),
                        serde_json::to_value(engine.journal_coverage().await)?,
                    );
                }
                Ok((200, resp))
            }
            Err(e) => Ok((
                500,
                serde_json::json!({ "error": format!("replay failed: {}", e) }),
            )),
        }
    }

    /// `GET /api/edge` — surfaces edge-mode state: cache stats +
    /// the list of registered edges (when running in home mode).
    #[cfg(feature = "edge-proxy")]
    async fn handle_edge_status(state: &Arc<AdminState>) -> Result<(u16, serde_json::Value)> {
        let cache_stats = state.edge_cache.read().await.clone().map(|c| c.stats());
        let edges = match state.edge_registry.read().await.clone() {
            Some(r) => r.list(),
            None => Vec::new(),
        };
        Ok((
            200,
            serde_json::json!({
                "cache":          cache_stats,
                "registered":     edges,
                "edge_count":     edges.len(),
            }),
        ))
    }

    /// `POST /api/edge/register` — ack-only compatibility path. Body
    /// shape: `{"edge_id":"e1","region":"us-east","base_url":"https://e1"}`.
    /// Returns 201 with the assigned slot, 503 when registry full.
    /// The live invalidation stream is `GET /api/edge/subscribe`, which
    /// registers AND holds the receiver open for the connection's
    /// lifetime — edges should use that instead of this endpoint.
    #[cfg(feature = "edge-proxy")]
    async fn handle_edge_register(
        body: Option<&str>,
        state: &Arc<AdminState>,
    ) -> Result<(u16, serde_json::Value)> {
        let raw =
            body.ok_or_else(|| ProxyError::Internal("edge register: empty body".to_string()))?;
        let req: EdgeRegisterBody = match serde_json::from_str(raw) {
            Ok(r) => r,
            Err(e) => {
                return Ok((
                    400,
                    serde_json::json!({ "error": format!("invalid body: {}", e) }),
                ));
            }
        };
        let registry = match state.edge_registry.read().await.clone() {
            Some(r) => r,
            None => {
                return Ok((
                    503,
                    serde_json::json!({ "error": "edge registry not attached" }),
                ));
            }
        };
        let now = chrono::Utc::now().to_rfc3339();
        match registry.register(&req.edge_id, &req.region, &req.base_url, &now) {
            Ok(_rx) => {
                // Receiver intentionally dropped (H5 resolved): this
                // JSON endpoint only acknowledges. The live stream is
                // `GET /api/edge/subscribe`, whose handler holds the
                // receiver for the connection's lifetime. An edge that
                // registers here without subscribing is pruned on the
                // next broadcast.
                Ok((
                    201,
                    serde_json::json!({
                        "edge_id":  req.edge_id,
                        "region":   req.region,
                        "base_url": req.base_url,
                        "registered_at": now,
                    }),
                ))
            }
            Err(e) => Ok((503, serde_json::json!({ "error": e.to_string() }))),
        }
    }

    /// `GET /api/edge/subscribe?edge_id=..&region=..&base_url=..` — the
    /// live invalidation stream (SSE). Registers the edge, then holds
    /// the registry receiver open for the connection's lifetime,
    /// forwarding every `InvalidationEvent` as an SSE `invalidate`
    /// frame with a `: keepalive` heartbeat every 15s in between.
    /// Resolves H5: the receiver lives exactly as long as the
    /// subscriber's connection; returning drops it, and the next
    /// broadcast prunes the dead sender.
    ///
    /// Writes to the raw write half — the SSE response is unframed
    /// (no Content-Length) and stays open until the edge disconnects
    /// or the registry evicts the subscription. Auth was already
    /// enforced by `handle_connection`'s bearer gate.
    #[cfg(feature = "edge-proxy")]
    async fn handle_edge_subscribe(
        writer: &mut tokio::net::tcp::WriteHalf<'_>,
        state: &Arc<AdminState>,
        edge_id: &str,
        region: &str,
        base_url: &str,
        cursor: Option<&str>,
        drain: Option<&crate::gateway_drain::GatewayDrain>,
    ) -> Result<()> {
        let registry = match state.edge_registry.read().await.clone() {
            Some(r) => r,
            None => {
                Self::send_json_response(
                    writer,
                    503,
                    &serde_json::json!({ "error": "edge registry not attached" }),
                )
                .await?;
                return Ok(());
            }
        };
        let now = chrono::Utc::now().to_rfc3339();
        let (mut rx, resume) = match registry.register_at(edge_id, region, base_url, &now, cursor) {
            Ok(v) => v,
            // CapacityExceeded — same 503 shape as the JSON register path.
            Err(e) => {
                Self::send_json_response(
                    writer,
                    503,
                    &serde_json::json!({ "error": e.to_string() }),
                )
                .await?;
                return Ok(());
            }
        };

        // SSE preamble, straight onto the socket. Every SSE write is
        // bounded by ADMIN_SSE_WRITE_TIMEOUT: a subscriber that stops
        // reading (zero-window peer) must not pin this task — and its
        // MAX_ADMIN_CONNS permit — forever. The 15s heartbeat
        // guarantees a write attempt on every connection, so a wedged
        // subscriber is reaped within one beat + the timeout,
        // releasing both the permit and the receiver.
        if !Self::write_sse(
            writer,
            b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nCache-Control: no-cache\r\nConnection: keep-alive\r\n\r\n",
        )
        .await
        {
            return Ok(());
        }

        // C-03 resume marker: a comment frame so pre-C-03 edges ignore
        // it, carrying whether the home replayed the missed tail.
        let boot = registry.boot_id();
        let marker = match resume {
            crate::edge::Resume::Warm { replayed, upto } => {
                format!(": resume warm boot={boot} upto={upto} replayed={replayed}\n\n")
            }
            crate::edge::Resume::Gap { upto } => {
                format!(": resume gap boot={boot} upto={upto}\n\n")
            }
        };
        if !Self::write_sse(writer, marker.as_bytes()).await {
            return Ok(());
        }

        // Hello frame: an invalidate event carrying the home's
        // per-boot epoch and current version. The edge (a) detects a
        // home restart immediately instead of at the first post-restart
        // write, (b) re-syncs its observed-home clock, and (c) — on a
        // GAP resume (or pre-C-03 edge) — flushes entries cached while
        // it was disconnected (empty table set = wildcard), closing the
        // missed-event window on reconnect. A WARM resume replays the
        // missed events instead, so the hello carries version 0 (epoch
        // check only, no wildcard drop).
        if let Some(cache) = state.edge_cache.read().await.clone() {
            let warm = matches!(resume, crate::edge::Resume::Warm { .. });
            let hello = InvalidationEvent {
                seq: 0,
                up_to_version: if warm { 0 } else { cache.current_version() },
                tables: Vec::new(),
                committed_at: now.clone(),
                epoch: cache.epoch(),
            };
            let json = serde_json::to_string(&hello)
                .map_err(|e| ProxyError::Internal(format!("JSON error: {}", e)))?;
            let frame = format!("event: invalidate\ndata: {}\n\n", json);
            if !Self::write_sse(writer, frame.as_bytes()).await {
                return Ok(());
            }
        }

        tracing::info!(edge_id, region, "edge subscribed to invalidation stream");

        let mut heartbeat = tokio::time::interval(std::time::Duration::from_secs(15));
        // The first interval tick completes immediately — consume it so
        // heartbeats start 15s after the preamble, not on top of it.
        heartbeat.tick().await;

        loop {
            tokio::select! {
                () = async {
                    match drain {
                        Some(d) => d.closed().await,
                        None => std::future::pending().await,
                    }
                } => {
                    tracing::debug!(edge_id, "admin draining; closing edge SSE stream");
                    return Ok(());
                }
                ev = rx.recv() => {
                    match ev {
                        Some(ev) => {
                            // `to_string` is single-line, per the SSE
                            // framing contract (exactly one `data:` line).
                            let json = serde_json::to_string(&ev)
                                .map_err(|e| ProxyError::Internal(format!("JSON error: {}", e)))?;
                            let frame = if ev.seq > 0 {
                                format!("event: invalidate\nid: {}\ndata: {}\n\n", ev.seq, json)
                            } else {
                                format!("event: invalidate\ndata: {}\n\n", json)
                            };
                            if !Self::write_sse(writer, frame.as_bytes()).await {
                                // Edge gone (or wedged past the write
                                // timeout). Returning drops `rx`; the
                                // next broadcast prunes the sender.
                                tracing::debug!(edge_id, "edge SSE write failed; closing stream");
                                return Ok(());
                            }
                        }
                        // Sender side gone: the registry evicted this
                        // subscription (prune_stale, unregister, or a
                        // re-register under the same edge_id replaced it).
                        None => {
                            tracing::debug!(edge_id, "edge subscription evicted by registry");
                            return Ok(());
                        }
                    }
                }
                _ = heartbeat.tick() => {
                    // Comment-only keepalive — detects a dead client via
                    // the write error/timeout long before TCP keepalive
                    // would.
                    if !Self::write_sse(writer, b": keepalive\n\n").await {
                        tracing::debug!(edge_id, "edge SSE heartbeat failed; closing stream");
                        return Ok(());
                    }
                    // A delivered heartbeat proves the edge is reading:
                    // refresh registry liveness so a write-idle home
                    // never GC-prunes healthy subscribers (prune_stale
                    // stays as the backstop for wedged/dead peers).
                    registry.touch(edge_id, &chrono::Utc::now().to_rfc3339());
                }
            }
        }
    }

    /// One timeout-bounded SSE write+flush. `false` = the connection
    /// is dead or wedged (treat exactly like a write error and close).
    #[cfg(feature = "edge-proxy")]
    async fn write_sse(writer: &mut tokio::net::tcp::WriteHalf<'_>, bytes: &[u8]) -> bool {
        let write = async {
            writer.write_all(bytes).await?;
            writer.flush().await
        };
        matches!(
            tokio::time::timeout(Self::ADMIN_SSE_WRITE_TIMEOUT, write).await,
            Ok(Ok(()))
        )
    }

    /// `POST /api/edge/invalidate` — manual invalidation for ops
    /// drills. The proxy normally fans out invalidations
    /// automatically on writes; this endpoint is for "I just ran
    /// a migration outside the proxy, please drop caches".
    /// Body: `{"tables":["users"],"up_to_version":null}` — null
    /// version means "use the cache's current version" (drop all).
    #[cfg(feature = "edge-proxy")]
    async fn handle_edge_invalidate(
        body: Option<&str>,
        state: &Arc<AdminState>,
    ) -> Result<(u16, serde_json::Value)> {
        let raw =
            body.ok_or_else(|| ProxyError::Internal("edge invalidate: empty body".to_string()))?;
        let req: EdgeInvalidateBody = match serde_json::from_str(raw) {
            Ok(r) => r,
            Err(e) => {
                return Ok((
                    400,
                    serde_json::json!({ "error": format!("invalid body: {}", e) }),
                ));
            }
        };
        let cache = match state.edge_cache.read().await.clone() {
            Some(c) => c,
            None => {
                return Ok((
                    503,
                    serde_json::json!({ "error": "edge cache not attached" }),
                ));
            }
        };
        let registry = match state.edge_registry.read().await.clone() {
            Some(r) => r,
            None => {
                return Ok((
                    503,
                    serde_json::json!({ "error": "edge registry not attached" }),
                ));
            }
        };
        // Null version = "use the cache's current version": strictly
        // greater than every stamp this process has minted, so the
        // sweep covers all live entries (a fetch_add mint would also
        // burn a version for nothing). An explicit version is CLAMPED to the
        // current clock: a value above it would, once applied on the edges via
        // observe_home_version, push their observed-home counter past anything
        // the home will mint for a long time, so every subsequent real
        // invalidation (a smaller version) would sweep nothing — a permanent
        // fleet-wide poison from one oversized admin request.
        let version = req
            .up_to_version
            .map(|v| v.min(cache.current_version()))
            .unwrap_or_else(|| cache.current_version());
        // Local cache invalidation (home-side cache, if any).
        let dropped_local = cache.invalidate(version, &req.tables);
        // Fan out to every registered edge.
        let ev = InvalidationEvent {
            seq: 0,
            up_to_version: version,
            tables: req.tables.clone(),
            committed_at: chrono::Utc::now().to_rfc3339(),
            epoch: cache.epoch(),
        };
        let (sent, pruned) = registry.broadcast(ev).await;
        Ok((
            200,
            serde_json::json!({
                "version":         version,
                "tables":          req.tables,
                "dropped_local":   dropped_local,
                "edges_notified":  sent,
                "edges_pruned":    pruned,
            }),
        ))
    }

    /// Handle `GET /anomalies`. Returns the anomaly detector's
    /// recent-events ring buffer as JSON. Optional `?limit=N`
    /// query string clamps the response size (default 100, max 1024).
    /// Returns 503 when the detector hasn't been attached.
    #[cfg(feature = "anomaly-detection")]
    async fn handle_anomalies_list(
        path: &str,
        state: &Arc<AdminState>,
    ) -> Result<(u16, serde_json::Value)> {
        let limit = parse_limit_query(path, 100, 1024);
        let det = match state.anomaly_detector.read().await.clone() {
            Some(d) => d,
            None => {
                return Ok((
                    503,
                    serde_json::json!({ "error": "anomaly detector not attached" }),
                ));
            }
        };
        let events = det.recent_events(limit);
        Ok((
            200,
            serde_json::json!({
                "count":     events.len(),
                "limit":     limit,
                "events":    events,
                "buffer_total": det.event_count(),
            }),
        ))
    }

    /// `GET /api/switchover` (`body` `None`): the hold's state. `POST` with
    /// `{"action": "hold"}` (optionally `"scope"`) begins a hold; `{"action": "release"}`
    /// ends the active one. Both answer the state after the action.
    async fn handle_switchover(
        body: Option<Option<&str>>,
        state: &Arc<AdminState>,
    ) -> Result<(u16, serde_json::Value)> {
        let Some(gate) = state.switchover.read().await.clone() else {
            return Ok((
                503,
                serde_json::json!({ "error": "switchover gate not attached" }),
            ));
        };
        let barrier = state
            .planned_move_barrier
            .read()
            .await
            .clone()
            .unwrap_or_else(|| crate::upgrade_orchestrator::PlannedMoveBarrier::new(gate.clone()));
        let mut changed = None;
        if let Some(body) = body {
            let req: serde_json::Value = match serde_json::from_str(body.unwrap_or("{}")) {
                Ok(v) => v,
                Err(e) => {
                    return Ok((
                        400,
                        serde_json::json!({ "error": format!("invalid JSON: {e}") }),
                    ))
                }
            };
            changed = Some(match req.get("action").and_then(|a| a.as_str()) {
                Some("hold") => {
                    let scope = match req.get("scope") {
                        None | Some(serde_json::Value::Null) => {
                            crate::switchover_buffer::HoldScope::Global
                        }
                        Some(v) => match serde_json::from_value(v.clone()) {
                            Ok(s) => s,
                            Err(e) => {
                                return Ok((
                                    400,
                                    serde_json::json!({ "error": format!("invalid scope: {e}") }),
                                ))
                            }
                        },
                    };
                    let mut slot = state.manual_switchover_ticket.lock();
                    if barrier.active_move()
                        != Some(crate::upgrade_orchestrator::PlannedMoveKind::Switchover)
                    {
                        *slot = None;
                    }
                    match barrier.try_begin(
                        crate::upgrade_orchestrator::PlannedMoveKind::Switchover,
                        scope.clone(),
                    ) {
                        Ok(ticket) => {
                            let started = ticket.generation().is_some();
                            *slot = Some(ticket);
                            started
                        }
                        Err(conflict)
                            if conflict.active
                                == crate::upgrade_orchestrator::PlannedMoveKind::Switchover =>
                        {
                            gate.begin_hold_scoped(
                                crate::switchover_buffer::HoldReason::Manual,
                                scope,
                            )
                            .is_some()
                        }
                        Err(conflict) => {
                            return Ok((
                                409,
                                serde_json::json!({
                                    "error": conflict.to_string(),
                                    "active_move": conflict.active.as_str(),
                                }),
                            ));
                        }
                    }
                }
                Some("release") => {
                    let released_ticket = state
                        .manual_switchover_ticket
                        .lock()
                        .take()
                        .is_some_and(|mut t| t.release());
                    released_ticket || gate.release()
                }
                _ => {
                    return Ok((
                        400,
                        serde_json::json!({ "error": "action must be \"hold\" or \"release\"" }),
                    ))
                }
            });
        }
        let mut status = Self::switchover_json(&gate);
        if let (Some(changed), Some(map)) = (changed, status.as_object_mut()) {
            map.insert("changed".into(), changed.into());
        }
        Ok((200, status))
    }

    /// The switchover gate as `GET /api/switchover` and `/metrics` report it.
    pub(crate) fn switchover_json(
        gate: &crate::switchover_buffer::SwitchoverBuffer,
    ) -> serde_json::Value {
        let hold = gate.hold_status();
        let stats = gate.stats();
        serde_json::json!({
            "state": hold.state.as_str(),
            "reason": hold.reason.map(|r| r.as_str()),
            "scope": hold.scope,
            "held_for_ms": hold.held_for.map(|d| d.as_millis() as u64),
            "held_requests": hold.held_requests,
            "max_hold_ms": gate.config().buffer_timeout.as_millis() as u64,
            "max_held_requests": gate.config().max_buffered_queries,
            "holds_total": stats.buffering_sessions,
            "held_total": stats.held_total,
            "hold_timeouts_total": stats.hold_timeouts,
            "hold_refused_total": stats.hold_refused,
            "forced_releases_total": stats.forced_releases,
        })
    }

    /// `POST /api/migration/cutover[?force=true&hold_ms=N]` (or JSON body).
    async fn handle_cutover(
        path: &str,
        body: Option<&str>,
        state: &Arc<AdminState>,
    ) -> Result<(u16, serde_json::Value)> {
        let info = state.migration.read().await.clone();
        let Some(info) = info else {
            return Ok((
                503,
                serde_json::json!({ "error": "traffic mirroring not enabled" }),
            ));
        };
        let params = parse_query_params(path);
        let json: serde_json::Value = body
            .and_then(|b| serde_json::from_str(b).ok())
            .unwrap_or(serde_json::Value::Null);
        let force = params.get("force").is_some_and(|v| v == "true")
            || json.get("force").and_then(|v| v.as_bool()) == Some(true);
        let hold_ms = match params.get("hold_ms") {
            Some(v) => match v.parse::<u64>() {
                Ok(ms) => ms,
                Err(_) => {
                    return Ok((
                        400,
                        serde_json::json!({ "error": "hold_ms must be a whole number of milliseconds" }),
                    ))
                }
            },
            None => match json.get("hold_ms") {
                None | Some(serde_json::Value::Null) => 0,
                Some(v) => match v.as_u64() {
                    Some(ms) => ms,
                    None => {
                        return Ok((
                            400,
                            serde_json::json!({ "error": "hold_ms must be a whole number of milliseconds" }),
                        ))
                    }
                },
            },
        };
        let barrier = match state.planned_move_barrier.read().await.clone() {
            Some(b) => Some(b),
            None => state
                .switchover
                .read()
                .await
                .clone()
                .map(crate::upgrade_orchestrator::PlannedMoveBarrier::new),
        };
        let hold = match barrier {
            Some(barrier) if hold_ms > 0 => {
                let wait = std::time::Duration::from_millis(hold_ms)
                    .min(barrier.gate().config().buffer_timeout);
                let ticket = match barrier.try_begin(
                    crate::upgrade_orchestrator::PlannedMoveKind::Cutover,
                    crate::switchover_buffer::HoldScope::Global,
                ) {
                    Ok(ticket) => ticket,
                    Err(conflict) => {
                        return Ok((
                            409,
                            serde_json::json!({
                                "ok": false,
                                "error": conflict.to_string(),
                                "active_move": conflict.active.as_str(),
                            }),
                        ));
                    }
                };
                Some((ticket, wait))
            }
            Some(barrier) => {
                if let Some(active) = barrier.active_move() {
                    if matches!(
                        active,
                        crate::upgrade_orchestrator::PlannedMoveKind::Cutover
                            | crate::upgrade_orchestrator::PlannedMoveKind::Upgrade
                    ) {
                        let conflict = crate::upgrade_orchestrator::BarrierConflict {
                            active,
                            requested: crate::upgrade_orchestrator::PlannedMoveKind::Cutover,
                        };
                        return Ok((
                            409,
                            serde_json::json!({
                                "ok": false,
                                "error": conflict.to_string(),
                                "active_move": conflict.active.as_str(),
                            }),
                        ));
                    }
                }
                None
            }
            None => None,
        };
        let started = tokio::time::Instant::now();
        let ready =
            || crate::mirror::status(&info.target, info.writes_only, &info.metrics).migration_ready;
        if let Some((_, wait)) = hold.as_ref() {
            let deadline = started + *wait;
            loop {
                let progress = info.metrics.progress.notified();
                tokio::pin!(progress);
                progress.as_mut().enable();
                if force || ready() || tokio::time::Instant::now() >= deadline {
                    break;
                }
                tokio::select! {
                    _ = progress => {}
                    _ = tokio::time::sleep_until(deadline) => {}
                }
            }
        }
        let st = crate::mirror::status(&info.target, info.writes_only, &info.metrics);
        let flip = st.migration_ready || force;
        let mut flip_epoch = None;
        if flip {
            info.cutover
                .store(Arc::new(Some(Arc::new(info.cutover_target.clone()))));
            if let Some(mirror) = info.mirror.as_ref() {
                let epoch = mirror.mark_flipped();
                flip_epoch = Some(epoch);
                tracing::warn!(
                    target = %info.cutover_target.addr,
                    flip_epoch = epoch,
                    "migration cutover: new connections now route to the promoted target"
                );
            } else {
                tracing::warn!(
                    target = %info.cutover_target.addr,
                    "migration cutover: new connections now route to the promoted target"
                );
            }
        }
        let held_ms = hold.as_ref().map(|_| started.elapsed().as_millis() as u64);
        if let Some((mut ticket, _)) = hold {
            let _ = ticket.release();
        }
        if !flip {
            return Ok((
                409,
                serde_json::json!({
                    "ok": false,
                    "error": "not migration_ready (backlog, dropped or failed statements, or writes the mirror did not take); pass force=true to override",
                    "status": st,
                    "held_ms": held_ms,
                }),
            ));
        }
        let mut resp = serde_json::json!({
            "ok": true,
            "promoted_to": info.cutover_target.addr,
            "held_ms": held_ms,
        });
        if let Some(epoch) = flip_epoch {
            resp["flip_epoch"] = serde_json::json!(epoch);
        }
        Ok((200, resp))
    }

    /// `GET /api/promotion/candidates`: ranked promotion candidates for `[auto_promote]`.
    async fn handle_promotion_candidates(
        state: &Arc<AdminState>,
    ) -> Result<(u16, serde_json::Value)> {
        let st = match state.promoter.read().await.as_ref() {
            Some(p) => p.lock().clone(),
            None => Default::default(),
        };
        Ok((
            200,
            serde_json::json!({
                "enabled": st.enabled,
                "candidates": st.candidates,
            }),
        ))
    }

    /// `GET /api/promotion/history`: bounded recent promotion outcomes for `[auto_promote]`.
    async fn handle_promotion_history(state: &Arc<AdminState>) -> Result<(u16, serde_json::Value)> {
        let st = match state.promoter.read().await.as_ref() {
            Some(p) => p.lock().clone(),
            None => Default::default(),
        };
        Ok((
            200,
            serde_json::json!({
                "enabled": st.enabled,
                "history": st.history,
            }),
        ))
    }

    fn parse_upgrade_job_id(path: &str, suffix: Option<&str>) -> Option<uuid::Uuid> {
        let path_only = path.split('?').next().unwrap_or(path);
        let rest = path_only.strip_prefix("/api/upgrade/")?;
        let raw = match suffix {
            Some(sfx) => rest.strip_suffix(sfx)?,
            None => rest,
        };
        if raw.contains('/') || raw.is_empty() {
            return None;
        }
        uuid::Uuid::parse_str(raw).ok()
    }

    /// `GET /api/upgrade`: list all known major-version upgrade jobs (`PX-W11`).
    async fn handle_upgrade_list(state: &Arc<AdminState>) -> Result<(u16, serde_json::Value)> {
        let jobs = match state.upgrade_orchestrator.read().await.as_ref() {
            Some(orch) => orch.list(),
            None => Vec::new(),
        };
        Ok((200, serde_json::json!({ "jobs": jobs })))
    }

    /// `POST /api/upgrade/start`: create a pending major-version upgrade job.
    async fn handle_upgrade_start(
        body: Option<&str>,
        state: &Arc<AdminState>,
    ) -> Result<(u16, serde_json::Value)> {
        let Some(orch) = state.upgrade_orchestrator.read().await.clone() else {
            return Ok((
                503,
                serde_json::json!({ "error": "upgrade orchestrator not attached" }),
            ));
        };
        let mut req: crate::upgrade_orchestrator::PlanRequest =
            match serde_json::from_str(body.unwrap_or("")) {
                Ok(r) => r,
                Err(e) => {
                    return Ok((
                        400,
                        serde_json::json!({ "error": format!("invalid upgrade request: {e}") }),
                    ));
                }
            };
        if req.from_address.trim().is_empty() {
            let routing_primary = state
                .routing
                .read()
                .await
                .as_ref()
                .and_then(|rv| rv.load().leader.clone());
            let cfg_primary = state
                .proxy_config
                .read()
                .await
                .as_ref()
                .and_then(|c| c.primary_node().map(|n| n.address().to_string()));
            if let Some(addr) = routing_primary.or(cfg_primary) {
                req.from_address = addr;
            }
        }
        let id = match orch.start(req) {
            Ok(id) => id,
            Err(e) => {
                return Ok((400, serde_json::json!({ "error": e.to_string() })));
            }
        };
        let job = orch.get(id);
        Ok((200, serde_json::json!({ "id": id, "job": job })))
    }

    /// `GET /api/upgrade/{id}`: fetch one upgrade job snapshot.
    async fn handle_upgrade_get(
        path: &str,
        state: &Arc<AdminState>,
    ) -> Result<(u16, serde_json::Value)> {
        let Some(orch) = state.upgrade_orchestrator.read().await.clone() else {
            return Ok((
                503,
                serde_json::json!({ "error": "upgrade orchestrator not attached" }),
            ));
        };
        let Some(id) = Self::parse_upgrade_job_id(path, None) else {
            return Ok((
                400,
                serde_json::json!({ "error": "invalid upgrade job id" }),
            ));
        };
        match orch.get(id) {
            Some(job) => Ok((200, serde_json::to_value(job)?)),
            None => Ok((404, serde_json::json!({ "error": "upgrade job not found" }))),
        }
    }

    /// `POST /api/upgrade/{id}/tick`: advance one step of the upgrade state machine.
    async fn handle_upgrade_tick(
        path: &str,
        state: &Arc<AdminState>,
    ) -> Result<(u16, serde_json::Value)> {
        let Some(orch) = state.upgrade_orchestrator.read().await.clone() else {
            return Ok((
                503,
                serde_json::json!({ "error": "upgrade orchestrator not attached" }),
            ));
        };
        let Some(id) = Self::parse_upgrade_job_id(path, Some("/tick")) else {
            return Ok((
                400,
                serde_json::json!({ "error": "invalid upgrade job id" }),
            ));
        };
        let Some(pre_job) = orch.get(id) else {
            return Ok((404, serde_json::json!({ "error": "upgrade job not found" })));
        };
        let retiring = pre_job.state == crate::upgrade_orchestrator::UpgradeState::Draining;
        let mut flipped_mirror = false;
        if retiring {
            let tmpl = orch.backend_template();
            if let Some(cutover) = state.cutover.read().await.as_ref() {
                cutover.store(Arc::new(Some(Arc::new(crate::mirror::CutoverTarget {
                    addr: pre_job.to_address.clone(),
                    user: tmpl.user.clone(),
                    password: tmpl.password.clone(),
                    database: tmpl.database.clone(),
                }))));
            }
            if let Some(mirror) = state
                .migration
                .read()
                .await
                .as_ref()
                .and_then(|info| info.mirror.as_ref())
            {
                let flip_epoch = mirror.mark_flipped();
                flipped_mirror = true;
                tracing::info!(
                    job = %id,
                    target = %pre_job.to_address,
                    flip_epoch,
                    "upgrade cutover: mirror marked flipped"
                );
            }
            if let Some(nc) = state.node_control.read().await.as_ref() {
                if let Err(e) = nc.promote_primary(&pre_job.to_address) {
                    tracing::warn!(target = %pre_job.to_address, error = %e, "upgrade cutover pre-promotion failed");
                }
            }
        }
        let job = match orch.tick(id).await {
            Ok(job) => job,
            Err(e) => {
                if retiring {
                    if let Some(cutover) = state.cutover.read().await.as_ref() {
                        cutover.store(Arc::new(None));
                    }
                    if flipped_mirror {
                        if let Some(mirror) = state
                            .migration
                            .read()
                            .await
                            .as_ref()
                            .and_then(|info| info.mirror.as_ref())
                        {
                            let retained = mirror.rollback_flip();
                            tracing::warn!(
                                job = %id,
                                post_flip_retained = retained.len(),
                                "upgrade cutover rolled back; retained post-flip transactions returned for reconciliation"
                            );
                        }
                    }
                    if let Some(nc) = state.node_control.read().await.as_ref() {
                        let _ = nc.promote_primary(&pre_job.from_address);
                    }
                }
                return Err(e);
            }
        };
        if retiring && job.state != crate::upgrade_orchestrator::UpgradeState::Complete {
            if let Some(cutover) = state.cutover.read().await.as_ref() {
                cutover.store(Arc::new(None));
            }
            if flipped_mirror {
                if let Some(mirror) = state
                    .migration
                    .read()
                    .await
                    .as_ref()
                    .and_then(|info| info.mirror.as_ref())
                {
                    let retained = mirror.rollback_flip();
                    tracing::warn!(
                        job = %id,
                        post_flip_retained = retained.len(),
                        "upgrade cutover did not complete; mirror flip rolled back"
                    );
                }
            }
            if let Some(nc) = state.node_control.read().await.as_ref() {
                let _ = nc.promote_primary(&pre_job.from_address);
            }
        }
        if !retiring && job.state == crate::upgrade_orchestrator::UpgradeState::Complete {
            let tmpl = orch.backend_template();
            if let Some(cutover) = state.cutover.read().await.as_ref() {
                cutover.store(Arc::new(Some(Arc::new(crate::mirror::CutoverTarget {
                    addr: job.to_address.clone(),
                    user: tmpl.user.clone(),
                    password: tmpl.password.clone(),
                    database: tmpl.database.clone(),
                }))));
            }
            if let Some(mirror) = state
                .migration
                .read()
                .await
                .as_ref()
                .and_then(|info| info.mirror.as_ref())
            {
                let flip_epoch = mirror.mark_flipped();
                tracing::info!(
                    job = %id,
                    target = %job.to_address,
                    flip_epoch,
                    "upgrade completed: mirror marked flipped"
                );
            }
            if let Some(nc) = state.node_control.read().await.as_ref() {
                if let Err(e) = nc.promote_primary(&job.to_address) {
                    tracing::warn!(target = %job.to_address, error = %e, "upgrade completed but live primary promotion failed");
                }
            }
        }
        Ok((200, serde_json::to_value(job)?))
    }

    /// `POST /api/upgrade/{id}/cancel`: abort an in-progress upgrade and fail safe.
    async fn handle_upgrade_cancel(
        path: &str,
        body: Option<&str>,
        state: &Arc<AdminState>,
    ) -> Result<(u16, serde_json::Value)> {
        let Some(orch) = state.upgrade_orchestrator.read().await.clone() else {
            return Ok((
                503,
                serde_json::json!({ "error": "upgrade orchestrator not attached" }),
            ));
        };
        let Some(id) = Self::parse_upgrade_job_id(path, Some("/cancel")) else {
            return Ok((
                400,
                serde_json::json!({ "error": "invalid upgrade job id" }),
            ));
        };
        if orch.get(id).is_none() {
            return Ok((404, serde_json::json!({ "error": "upgrade job not found" })));
        }
        let raw_body = body.unwrap_or("");
        let reason_owned = if raw_body.trim().is_empty() {
            None
        } else {
            serde_json::from_str::<serde_json::Value>(raw_body)
                .ok()
                .and_then(|v| v.get("reason").and_then(|r| r.as_str()).map(str::to_string))
        };
        let reason = reason_owned.as_deref().unwrap_or("operator requested");
        match orch.cancel(id, reason) {
            Ok(job) => Ok((200, serde_json::to_value(job)?)),
            Err(e) => Ok((409, serde_json::json!({ "error": e.to_string() }))),
        }
    }

    /// Handle `POST /api/shadow`. Body is a JSON `ShadowRequestBody`.
    /// Connects to both source and shadow backends, runs the SQL on
    /// each, returns a `ShadowExecuteReport` with the diff.
    ///
    /// Status codes:
    ///   200 — both sides ran (report carries pass/fail details)
    ///   400 — malformed body
    ///   500 — source connect failure (shadow connect failures end up
    ///         in the report rather than the HTTP status)
    async fn handle_shadow_request(body: Option<&str>) -> Result<(u16, serde_json::Value)> {
        use crate::backend::{
            tls::default_client_config, BackendClient, BackendConfig, ParamValue, TlsMode,
        };
        use crate::shadow_execute::shadow_execute;

        let raw =
            body.ok_or_else(|| ProxyError::Internal("shadow: empty request body".to_string()))?;
        let req: ShadowRequestBody = match serde_json::from_str(raw) {
            Ok(r) => r,
            Err(e) => {
                return Ok((
                    400,
                    serde_json::json!({ "error": format!("invalid body: {}", e) }),
                ));
            }
        };

        // Build the two configs from the request. TLS off + 5s
        // connect / 30s query timeouts mirror the replay defaults.
        let mk_cfg = |host: String,
                      port: u16,
                      user: Option<String>,
                      password: Option<String>,
                      database: Option<String>| BackendConfig {
            host,
            port,
            user: user.unwrap_or_else(|| "postgres".into()),
            password,
            database,
            application_name: Some("heliosdb-proxy-shadow".into()),
            tls_mode: TlsMode::Disable,
            connect_timeout: std::time::Duration::from_secs(5),
            query_timeout: std::time::Duration::from_secs(30),
            tls_config: default_client_config(),
        };
        let source_cfg = mk_cfg(
            req.source_host,
            req.source_port,
            req.source_user,
            req.source_password,
            req.source_database,
        );
        let shadow_cfg = mk_cfg(
            req.shadow_host,
            req.shadow_port,
            req.shadow_user,
            req.shadow_password,
            req.shadow_database,
        );

        // Connect to source. Connect failure here is a real HTTP
        // error since we can't even attempt the diff; shadow connect
        // failures land inside the report as `shadow_error`.
        let mut source = match BackendClient::connect(&source_cfg).await {
            Ok(c) => c,
            Err(e) => {
                return Ok((
                    500,
                    serde_json::json!({ "error": format!("source connect: {}", e) }),
                ));
            }
        };

        let params: Vec<ParamValue> = req
            .params
            .unwrap_or_default()
            .into_iter()
            .map(ParamValue::Text)
            .collect();

        let outcome = shadow_execute(
            &mut source,
            &shadow_cfg,
            &req.sql,
            &params,
            crate::shadow_execute::ShadowBudget {
                max_rows: req.max_rows.max(1),
                max_bytes: req.max_bytes.max(1),
            },
        )
        .await;
        source.close().await;

        match outcome {
            Ok((_qr, report)) => Ok((
                200,
                serde_json::json!({
                    "sql":                report.sql,
                    "both_succeeded":     report.both_succeeded,
                    "row_count_match":    report.row_count_match,
                    "row_hash_match":     report.row_hash_match,
                    "primary_elapsed_us": report.primary_elapsed_us,
                    "shadow_elapsed_us":  report.shadow_elapsed_us,
                    "primary_error":      report.primary_error,
                    "shadow_error":       report.shadow_error,
                    "budget_exceeded":    report.budget_exceeded,
                    "is_clean":           report.is_clean(),
                }),
            )),
            Err(e) => Ok((
                500,
                serde_json::json!({ "error": format!("shadow execute: {}", e) }),
            )),
        }
    }

    /// Handle `POST /api/chaos`. Body is a JSON `ChaosRequestBody`.
    ///
    /// Supported actions (intentionally narrow — the goal is "test
    /// the failover machinery without external chaos tooling", not
    /// "ship a kitchen-sink fault injector"):
    ///
    ///   force_unhealthy { target_node }  — flip the node's health flag
    ///                                      to false; the failover
    ///                                      controller observes this and
    ///                                      reroutes traffic.
    ///   restore         { target_node }  — flip the node's health flag
    ///                                      back to true and clear the
    ///                                      override entry.
    ///   reset                            — restore every overridden
    ///                                      node in one call.
    async fn handle_chaos_request(
        body: Option<&str>,
        state: &Arc<AdminState>,
    ) -> Result<(u16, serde_json::Value)> {
        let raw =
            body.ok_or_else(|| ProxyError::Internal("chaos: empty request body".to_string()))?;
        let action: ChaosAction = match serde_json::from_str(raw) {
            Ok(a) => a,
            Err(e) => {
                return Ok((
                    400,
                    serde_json::json!({ "error": format!("invalid body: {}", e) }),
                ));
            }
        };
        match action {
            ChaosAction::ForceUnhealthy { target_node } => {
                let fault = NodeOverride::now(
                    OverrideKind::ForceUnhealthy,
                    "forced unhealthy via chaos endpoint",
                );
                if let Err(e) = Self::apply_node_override(state, &target_node, Some(fault)).await {
                    return Ok((404, serde_json::json!({ "error": e.to_string() })));
                }
                state.chaos_overrides.write().await.insert(
                    target_node.clone(),
                    ChaosOverride {
                        since: chrono::Utc::now().to_rfc3339(),
                        kind: "force_unhealthy".to_string(),
                        note: "forced unhealthy via chaos endpoint".to_string(),
                    },
                );
                Ok((
                    200,
                    serde_json::json!({
                        "applied":     "force_unhealthy",
                        "target_node": target_node,
                    }),
                ))
            }
            ChaosAction::Restore { target_node } => {
                if let Err(e) = Self::apply_node_override(state, &target_node, None).await {
                    return Ok((404, serde_json::json!({ "error": e.to_string() })));
                }
                state.chaos_overrides.write().await.remove(&target_node);
                Ok((
                    200,
                    serde_json::json!({
                        "restored":    target_node,
                    }),
                ))
            }
            ChaosAction::Reset => {
                // Every chaos fault the server holds (plus any this copy
                // still lists); an operational disable is left alone.
                let mut overrides: Vec<String> = Self::node_overrides(state)
                    .await
                    .into_iter()
                    .filter(|(_, o)| o.kind == OverrideKind::ForceUnhealthy)
                    .map(|(addr, _)| addr)
                    .collect();
                for addr in state.chaos_overrides.read().await.keys() {
                    if !overrides.contains(addr) {
                        overrides.push(addr.clone());
                    }
                }
                overrides.sort();
                let mut restored = Vec::with_capacity(overrides.len());
                for addr in overrides {
                    let _ = Self::apply_node_override(state, &addr, None).await;
                    restored.push(addr);
                }
                state.chaos_overrides.write().await.clear();
                Ok((
                    200,
                    serde_json::json!({
                        "reset":      true,
                        "restored":   restored,
                    }),
                ))
            }
        }
    }

    /// Handle `GET /plugins`. Returns 503 when no plugin manager is
    /// attached, 200 with `Vec<PluginListEntry>` otherwise. Building
    /// the response in admin.rs (rather than serialising
    /// `plugins::PluginInfo` directly) keeps the plugins module
    /// independent of serde — only the wire shape lives here.
    #[cfg(feature = "wasm-plugins")]
    async fn handle_plugins_list(state: &Arc<AdminState>) -> Result<(u16, serde_json::Value)> {
        let pm = match state.plugin_manager.read().await.clone() {
            Some(p) => p,
            None => {
                return Ok((
                    503,
                    serde_json::json!({ "error": "plugin manager not attached" }),
                ));
            }
        };
        let plugins: Vec<PluginListEntry> = pm
            .list_plugins()
            .into_iter()
            .map(|info| {
                let loaded = pm.plugin(&info.name);
                PluginListEntry {
                    path: loaded
                        .as_ref()
                        .map(|p| p.path.display().to_string())
                        .unwrap_or_default(),
                    sha256: loaded
                        .as_ref()
                        .map(|p| p.wasm_sha256().to_string())
                        .unwrap_or_default(),
                    name: info.name,
                    version: info.version,
                    description: info.description,
                    hooks: info
                        .hooks
                        .iter()
                        .map(|h| h.export_name().to_string())
                        .collect(),
                    state: format!("{:?}", info.state),
                    invocations: info.stats.total_calls,
                    errors: info.stats.error_count,
                }
            })
            .collect();
        Ok((200, serde_json::to_value(plugins)?))
    }

    #[cfg(not(feature = "wasm-plugins"))]
    async fn handle_plugins_list(_state: &Arc<AdminState>) -> Result<(u16, serde_json::Value)> {
        Ok((
            503,
            serde_json::json!({ "error": "wasm-plugins feature not compiled in" }),
        ))
    }

    /// Handle `GET /plugins/files`: every file of the plugin directory with
    /// its state, as of the latest rescan. 503 without a plugin manager.
    #[cfg(feature = "wasm-plugins")]
    async fn handle_plugin_files(state: &Arc<AdminState>) -> Result<(u16, serde_json::Value)> {
        use crate::plugins::PluginFileState;
        let Some(pm) = state.plugin_manager.read().await.clone() else {
            return Ok((
                503,
                serde_json::json!({ "error": "plugin manager not attached" }),
            ));
        };
        let files: Vec<serde_json::Value> = pm
            .files()
            .into_iter()
            .map(|f| {
                let path = f.path.display().to_string();
                match f.state {
                    PluginFileState::Loaded { name } => {
                        serde_json::json!({ "path": path, "state": "loaded", "plugin": name })
                    }
                    PluginFileState::Stale { name, error } => serde_json::json!({
                        "path": path, "state": "stale", "plugin": name, "error": error
                    }),
                    PluginFileState::Shadowed { name, by } => serde_json::json!({
                        "path": path, "state": "shadowed", "plugin": name,
                        "provided_by": by.display().to_string()
                    }),
                    PluginFileState::Failed { error } => {
                        serde_json::json!({ "path": path, "state": "failed", "error": error })
                    }
                    PluginFileState::Pending => {
                        serde_json::json!({ "path": path, "state": "pending" })
                    }
                }
            })
            .collect();
        Ok((200, serde_json::Value::Array(files)))
    }

    #[cfg(not(feature = "wasm-plugins"))]
    async fn handle_plugin_files(_state: &Arc<AdminState>) -> Result<(u16, serde_json::Value)> {
        Ok((
            503,
            serde_json::json!({ "error": "wasm-plugins feature not compiled in" }),
        ))
    }

    /// Handle `POST /plugins/reload`: rescan the plugin directory now (every
    /// change counts as settled) and report what changed. 503 without a
    /// plugin manager.
    #[cfg(feature = "wasm-plugins")]
    async fn handle_plugins_reload(state: &Arc<AdminState>) -> Result<(u16, serde_json::Value)> {
        let Some(pm) = state.plugin_manager.read().await.clone() else {
            return Ok((
                503,
                serde_json::json!({ "error": "plugin manager not attached" }),
            ));
        };
        let report = match tokio::task::spawn_blocking(move || pm.rescan(true)).await {
            Ok(report) => report,
            Err(e) => {
                return Ok((
                    500,
                    serde_json::json!({ "error": format!("rescan failed: {e}") }),
                ))
            }
        };
        let failed: Vec<serde_json::Value> = report
            .failed
            .iter()
            .map(|(path, error)| {
                serde_json::json!({ "path": path.display().to_string(), "error": error })
            })
            .collect();
        if let Some(fleet) = state.fleet.read().await.clone() {
            let _ = fleet
                .fanout_invalidate(&crate::fleet::FleetInvalidatePayload {
                    tables: Vec::new(),
                    flush_all: false,
                    reload_plugins: true,
                })
                .await;
        }
        Ok((
            200,
            serde_json::json!({
                "loaded": report.loaded,
                "updated": report.updated,
                "unloaded": report.unloaded,
                "failed": failed,
            }),
        ))
    }

    #[cfg(not(feature = "wasm-plugins"))]
    async fn handle_plugins_reload(_state: &Arc<AdminState>) -> Result<(u16, serde_json::Value)> {
        Ok((
            503,
            serde_json::json!({ "error": "wasm-plugins feature not compiled in" }),
        ))
    }

    /// Handle `/admin/kv/<plugin>/<key>` — read, write, delete, and
    /// list a loaded plugin's runtime KV state (the same store the
    /// plugin reads through its `kv_get` import).
    ///
    /// Path shapes:
    /// - `GET    /admin/kv/<plugin>/<key>`  → `{"plugin","key","value"}` or 404
    /// - `GET    /admin/kv/<plugin>/`       → `{"plugin","keys":[...]}` (trailing slash lists;
    ///   an optional `?prefix=` filters the listing)
    /// - `PUT    /admin/kv/<plugin>/<key>`  → 200 `{"ok":true}` or 413 on a cap breach
    /// - `DELETE /admin/kv/<plugin>/<key>`  → 200 `{"ok":true}` (idempotent)
    ///
    /// The `<key>` segment may itself contain `/`. Any query string is
    /// stripped before the plugin/key split, so `?…` never leaks into a
    /// key or plugin name — a corollary is that a key CONTAINING `?`
    /// (which a plugin can create through `kv_set`) is NOT addressable
    /// via GET/DELETE here: the strip eats everything from the first
    /// `?`, and path segments are not percent-decoded, so `%3F` does not
    /// reach it either. Such a key still shows up in the trailing-slash
    /// listing but cannot be read or deleted over this surface (keys
    /// should avoid `?`). PUT bodies arrive as `Option<&str>` — the
    /// admin request body is decoded with `String::from_utf8_lossy`, so
    /// values are UTF-8 text; a caller storing binary must base64-encode
    /// it first. An oversized body is rejected 413 before it is copied.
    /// Returns 503 when no plugin manager is attached, 400 on a
    /// malformed path or an empty `<plugin>` segment, and 405 on an
    /// unsupported method.
    #[cfg(feature = "wasm-plugins")]
    async fn handle_kv(
        method: &str,
        path: &str,
        body: Option<&str>,
        state: &Arc<AdminState>,
    ) -> Result<(u16, serde_json::Value)> {
        use serde_json::json;
        // Shape: /admin/kv/<plugin>/<key...>   key may itself contain '/'
        //        /admin/kv/<plugin>/           trailing slash = list keys
        //
        // Strip any query string BEFORE slicing off the plugin/key, so a
        // query never leaks into a segment: `PUT /admin/kv/p/k?x=1` must
        // store key `k` (not `k?x=1`), and `GET /admin/kv/p/?prefix=…`
        // must LIST (key is empty) rather than GET a key named `?prefix=…`.
        // The optional `?prefix=` param filters the list response
        // (percent-decoded, so `prefix=budget%2F` matches `budget/`).
        let list_prefix = parse_query_params(path)
            .remove("prefix")
            .unwrap_or_default();
        let path = path.split('?').next().unwrap_or(path);
        let rest = &path["/admin/kv/".len()..];
        let Some((plugin, key)) = rest.split_once('/') else {
            return Ok((400, json!({ "error": "expected /admin/kv/<plugin>/<key>" })));
        };
        // An empty <plugin> segment (`/admin/kv//k`) can never be read
        // by a real plugin (plugin names are non-empty), so it would be
        // write-only garbage feeding namespace growth — reject it.
        if plugin.is_empty() {
            return Ok((400, json!({ "error": "empty plugin name" })));
        }
        let pm = state.plugin_manager.read().await.clone();
        let Some(pm) = pm else {
            return Ok((503, json!({ "error": "plugin runtime not enabled" })));
        };
        let kv = pm.kv();
        match (method, key.is_empty()) {
            ("GET", true) => Ok((
                200,
                json!({ "plugin": plugin, "keys": kv.list_keys(plugin, list_prefix.as_bytes()) }),
            )),
            ("GET", false) => match kv.get(plugin, key.as_bytes()) {
                Some(v) => Ok((
                    200,
                    json!({ "plugin": plugin, "key": key, "value": String::from_utf8_lossy(&v) }),
                )),
                None => Ok((404, json!({ "error": "key not found" }))),
            },
            ("PUT", false) => {
                // Fast-reject an oversized body BEFORE copying it into an
                // owned Vec. `set` enforces the same cap, but this avoids
                // materialising a value we would only discard (the body
                // has already been read+lossy-decoded upstream; this at
                // least skips the extra allocation).
                let body_bytes = body.unwrap_or("").as_bytes();
                let cap = kv.max_value_bytes();
                if cap != 0 && body_bytes.len() > cap {
                    return Ok((413, json!({ "error": "kv_max_value_bytes exceeded" })));
                }
                if kv.set(plugin, key.as_bytes().to_vec(), body_bytes.to_vec()) {
                    Ok((200, json!({ "ok": true })))
                } else {
                    Ok((
                        413,
                        json!({
                            "error": "kv_max_value_bytes, kv_max_keys_per_plugin, kv_max_plugins, or kv_max_total_bytes exceeded"
                        }),
                    ))
                }
            }
            ("DELETE", false) => {
                kv.delete(plugin, key.as_bytes());
                Ok((200, json!({ "ok": true })))
            }
            _ => Ok((405, json!({ "error": "method not allowed" }))),
        }
    }

    /// Compute the joined topology view used by `/topology`.
    ///
    /// `currentPrimary` is the address of the first node whose role
    /// is "primary" and whose health entry is `healthy = true`. None
    /// is the legitimate answer when failover is in progress.
    async fn compute_topology(state: &Arc<AdminState>) -> TopologyResponse {
        let health = state.node_health.read().await;
        let cfg = state.config_snapshot.read().await;

        // H-01: when an authoritative tracker is attached, its leader is the
        // answer; the configured-role scan is only the static-provider
        // fallback.
        let tracker = state.primary_tracker.read().await;
        let mut current_primary: Option<String> = None;
        let mut authoritative = None;
        let mut conflicting_primaries_total = None;
        let mut members = None;
        if let Some(ref t) = *tracker {
            if t.has_provider() {
                conflicting_primaries_total = Some(t.provider_conflicts_total());
                let reported = t.provider_members();
                if !reported.is_empty() {
                    members = Some(
                        reported
                            .into_iter()
                            .map(|m| TopologyMemberJson {
                                name: m.name,
                                address: m.address,
                                role: m.role,
                                state: m.state,
                                lag_bytes: m.lag_bytes,
                            })
                            .collect(),
                    );
                }
            }
            if let Some(info) = t.get_primary() {
                current_primary = Some(info.address.clone());
                authoritative = Some(AuthoritativeTopology {
                    address: info.address,
                    epoch: info.epoch,
                    timeline: t.provider_leader_timeline(),
                    confirmed: info.is_confirmed,
                    valid: t.authority_valid(),
                    lease_remaining_ms: t.lease_remaining().map(|d| d.as_millis() as u64),
                });
            }
        }

        // H-01 step 3: the published routing snapshot is what the data path
        // routes by; when attached it names the primary.
        let routing = state.routing.read().await.as_ref().map(|view| {
            let snapshot = view.load();
            let now = std::time::Instant::now();
            RoutingTopology {
                epoch: snapshot.epoch,
                authoritative: snapshot.authoritative,
                multi_writer: snapshot.multi_writer,
                leader: snapshot.write_leader(now).map(str::to_string),
                writers: snapshot
                    .active_writers(now)
                    .iter()
                    .map(|w| RoutingReplica {
                        address: w.address.clone(),
                        weight: w.weight,
                        latency_ms: w.latency_ms,
                        lag_bytes: w.lag_bytes,
                    })
                    .collect(),
                leader_valid_ms: snapshot
                    .leader_valid_until
                    .map(|until| until.saturating_duration_since(now).as_millis() as u64),
                replicas: snapshot
                    .replicas
                    .iter()
                    .map(|r| RoutingReplica {
                        address: r.address.clone(),
                        weight: r.weight,
                        latency_ms: r.latency_ms,
                        lag_bytes: r.lag_bytes,
                    })
                    .collect(),
                age_ms: now.saturating_duration_since(snapshot.taken_at).as_millis() as u64,
                leader_changes_total: view.leader_changes_total(),
                evicted_idle_total: view.evicted_idle_total(),
            }
        });
        if let Some(r) = &routing {
            current_primary = r.leader.clone();
        }
        let last_failover_at = state
            .routing
            .read()
            .await
            .as_ref()
            .and_then(|view| view.last_leader_change())
            .map(|at| at.to_rfc3339_opts(chrono::SecondsFormat::Millis, true));

        if current_primary.is_none() && routing.is_none() {
            for n in &cfg.nodes {
                if n.role.eq_ignore_ascii_case("primary") {
                    let healthy = health.get(&n.address).map(|h| h.healthy).unwrap_or(false);
                    if healthy {
                        current_primary = Some(n.address.clone());
                        break;
                    }
                }
            }
        }

        let healthy_nodes = health.values().filter(|h| h.healthy).count() as u32;
        let unhealthy_nodes = health.values().filter(|h| !h.healthy).count() as u32;
        let total_nodes = cfg.nodes.len() as u32;
        let shard_nodes = state.session_policy.read().await.as_ref().and_then(|p| {
            if p.shard_nodes.is_empty() {
                None
            } else {
                let mut out = std::collections::BTreeMap::new();
                for entry in p.shard_nodes.iter() {
                    out.insert(entry.key().clone(), entry.value().clone());
                }
                Some(out)
            }
        });

        let sharding = state
            .sharding
            .read()
            .await
            .as_ref()
            .map(|sh| sh.map.status_json());

        TopologyResponse {
            current_primary,
            healthy_nodes,
            unhealthy_nodes,
            total_nodes,
            last_failover_at,
            authoritative,
            conflicting_primaries_total,
            routing,
            members,
            shard_nodes,
            sharding,
        }
    }

    /// Append the topology provider's counters (H-01) to a Prometheus body.
    /// Only emitted when a provider backs the tracker: a static topology
    /// has no provider to disagree with itself.
    /// Unknown keys the loaded config carried (ab502f27cbe2): a gauge so a
    /// monitor sees a typo'd key without reading the startup log.
    fn push_config_prometheus(output: &mut String, ignored_keys: usize) {
        output.push_str(
            "# HELP heliosdb_proxy_config_ignored_keys Keys in the loaded config file that the proxy does not know (warned and ignored; see GET /config).\n",
        );
        output.push_str("# TYPE heliosdb_proxy_config_ignored_keys gauge\n");
        output.push_str(&format!(
            "heliosdb_proxy_config_ignored_keys {}\n",
            ignored_keys
        ));
    }

    fn push_topology_prometheus(output: &mut String, conflicting_primaries_total: u64) {
        output.push_str(
            "# HELP heliosdb_proxy_topology_conflicting_primaries_total Provider polls that found more than one node claiming write authority\n",
        );
        output.push_str("# TYPE heliosdb_proxy_topology_conflicting_primaries_total counter\n");
        output.push_str(&format!(
            "heliosdb_proxy_topology_conflicting_primaries_total {conflicting_primaries_total}\n"
        ));
    }

    /// Append the per-node connection caps (H-05), labelled by the configured
    /// node address (a bounded label set). Absent when no node is capped.
    fn push_node_slots_prometheus(output: &mut String, stats: &[crate::node_slots::NodeSlotStats]) {
        use std::fmt::Write as _;
        if stats.is_empty() {
            return;
        }
        for (name, kind, help, value) in [
            (
                "heliosdb_proxy_node_backend_connections",
                "gauge",
                "Backend connections held (in use or parked) to a capped node",
                (|s: &crate::node_slots::NodeSlotStats| s.in_use as u64)
                    as fn(&crate::node_slots::NodeSlotStats) -> u64,
            ),
            (
                "heliosdb_proxy_node_backend_connection_limit",
                "gauge",
                "The node's [[nodes]] max_connections",
                |s| s.limit as u64,
            ),
            (
                "heliosdb_proxy_node_backend_slot_waits_total",
                "counter",
                "New backend connections that had to wait for a slot",
                |s| s.waits,
            ),
            (
                "heliosdb_proxy_node_backend_slot_refusals_total",
                "counter",
                "New backend connections refused (53300) at the node's cap",
                |s| s.refusals,
            ),
        ] {
            let _ = writeln!(output, "# HELP {name} {help}\n# TYPE {name} {kind}");
            for s in stats {
                let _ = writeln!(output, "{name}{{node=\"{}\"}} {}", s.node, value(s));
            }
        }
    }

    /// Append the reconnect limit (H-05). Absent when it is off.
    fn push_reconnect_slots_prometheus(output: &mut String, r: &crate::node_slots::ReconnectStats) {
        use std::fmt::Write as _;
        for (name, kind, help, value) in [
            (
                "heliosdb_proxy_backend_reconnects_in_progress",
                "gauge",
                "Backend connections being opened on a session's behalf now (all nodes)",
                r.in_progress as u64,
            ),
            (
                "heliosdb_proxy_backend_reconnects_peak",
                "gauge",
                "Most backend connections being opened at once to one node since startup",
                r.peak_per_node as u64,
            ),
            (
                "heliosdb_proxy_backend_reconnect_limit",
                "gauge",
                "[limits] max_concurrent_reconnects_per_node",
                r.limit_per_node as u64,
            ),
            (
                "heliosdb_proxy_backend_reconnect_waits_total",
                "counter",
                "Connections that waited for a reconnect permit",
                r.waits,
            ),
            (
                "heliosdb_proxy_backend_reconnect_refusals_total",
                "counter",
                "Requests refused (53300) waiting for a reconnect permit",
                r.refusals,
            ),
        ] {
            let _ = writeln!(
                output,
                "# HELP {name} {help}\n# TYPE {name} {kind}\n{name} {value}"
            );
        }
    }

    /// Append the per-tenant client caps (H-05), labelled by tenant id (the
    /// configured tenants only, so a bounded label set; escaped per the
    /// Prometheus text format). Absent when no tenant is capped.
    fn push_tenant_slots_prometheus(
        output: &mut String,
        stats: &[crate::tenant_slots::TenantSlotStats],
    ) {
        use std::fmt::Write as _;
        if stats.is_empty() {
            return;
        }
        for (name, kind, help, value) in [
            (
                "heliosdb_proxy_tenant_clients",
                "gauge",
                "Client sessions a capped tenant holds on this proxy",
                (|s: &crate::tenant_slots::TenantSlotStats| s.in_use as u64)
                    as fn(&crate::tenant_slots::TenantSlotStats) -> u64,
            ),
            (
                "heliosdb_proxy_tenant_client_limit",
                "gauge",
                "The tenant's client cap ([multi_tenancy] max_clients_per_tenant / tenant_max_clients)",
                |s| s.limit as u64,
            ),
            (
                "heliosdb_proxy_tenant_admission_queue_depth",
                "gauge",
                "Client connections of the tenant waiting for one of its slots now",
                |s| s.waiting as u64,
            ),
            (
                "heliosdb_proxy_tenant_admission_waits_total",
                "counter",
                "Client connections of the tenant that had to wait at its cap",
                |s| s.waits,
            ),
            (
                "heliosdb_proxy_tenant_admission_refusals_total",
                "counter",
                "Client connections of the tenant refused (53300) at its cap",
                |s| s.refusals,
            ),
        ] {
            let _ = writeln!(output, "# HELP {name} {help}\n# TYPE {name} {kind}");
            for s in stats {
                let tenant = Self::tenant_label(&s.tenant);
                let _ = writeln!(output, "{name}{{tenant=\"{tenant}\"}} {}", value(s));
            }
        }
    }

    /// A tenant id as a Prometheus label value (text-format escaping).
    fn tenant_label(tenant: &str) -> String {
        tenant
            .replace('\\', "\\\\")
            .replace('"', "\\\"")
            .replace('\n', "\\n")
    }

    #[cfg(feature = "schema-routing")]
    async fn handle_schema_routing(
        state: &Arc<AdminState>,
        f: impl FnOnce(&crate::schema_routing::SchemaRoutingService) -> Result<(u16, serde_json::Value)>,
    ) -> Result<(u16, serde_json::Value)> {
        let guard = state.schema_routing.read().await;
        match guard.as_ref() {
            Some(service) => f(service),
            None => Ok((
                503,
                serde_json::json!({
                    "error": "schema routing is not enabled ([schema_routing] enabled = false)"
                }),
            )),
        }
    }

    #[cfg(feature = "schema-routing")]
    async fn handle_schema_routing_refresh(
        state: &Arc<AdminState>,
    ) -> Result<(u16, serde_json::Value)> {
        let Some(service) = state.schema_routing.read().await.clone() else {
            return Ok((
                503,
                serde_json::json!({
                    "error": "schema routing is not enabled ([schema_routing] enabled = false)"
                }),
            ));
        };
        if let Some(reason) = service.discovery_disabled_reason() {
            return Ok((
                409,
                serde_json::json!({
                    "error": "schema routing discovery is disabled",
                    "reason": reason,
                }),
            ));
        }
        let wait = service.discovery_timeout() + std::time::Duration::from_secs(2);
        match service.refresh_and_wait(wait).await {
            Some(status) => {
                let code = if status.last_error.is_some() {
                    502
                } else {
                    200
                };
                Ok((code, serde_json::to_value(status)?))
            }
            None => Ok((
                504,
                serde_json::json!({ "error": "schema routing discovery timed out" }),
            )),
        }
    }

    /// `POST /api/route/explain` (`D3`): synthesize an in-proxy route, rate-limit,
    /// tenant-isolation and cacheability diagnostic without touching any backend socket.
    async fn handle_route_explain(
        state: &Arc<AdminState>,
        body: Option<&str>,
    ) -> Result<(u16, serde_json::Value)> {
        let parsed: serde_json::Value = match body {
            Some(raw) if !raw.trim().is_empty() => match serde_json::from_str(raw) {
                Ok(v) => v,
                Err(e) => {
                    return Ok((
                        400,
                        serde_json::json!({ "error": format!("invalid JSON body: {e}") }),
                    ));
                }
            },
            _ => {
                return Ok((
                    400,
                    serde_json::json!({ "error": "body must be JSON with non-empty \"sql\"" }),
                ));
            }
        };
        let raw_sql = parsed
            .get("sql")
            .or_else(|| parsed.get("query"))
            .and_then(|v| v.as_str())
            .map(str::trim)
            .unwrap_or("");
        if raw_sql.is_empty() {
            return Ok((
                400,
                serde_json::json!({ "error": "body must carry non-empty \"sql\"" }),
            ));
        }
        let inner_sql: std::borrow::Cow<'_, str> =
            match crate::server::explain_helios::parse_explain_helios(raw_sql) {
                Some((_fmt, inner)) => inner,
                None => std::borrow::Cow::Borrowed(raw_sql),
            };
        let tenant = parsed.get("tenant").and_then(|v| v.as_str());
        let user = parsed.get("user").and_then(|v| v.as_str());
        let database = parsed.get("database").and_then(|v| v.as_str());
        let in_transaction = parsed
            .get("in_transaction")
            .and_then(|v| v.as_bool())
            .unwrap_or(false);
        let min_lsn = match parsed.get("min_lsn") {
            None | Some(serde_json::Value::Null) => None,
            Some(serde_json::Value::Number(n)) => n.as_u64(),
            Some(serde_json::Value::String(s)) => match crate::lsn::parse_pg_lsn(s) {
                Some(v) => Some(v),
                None => {
                    return Ok((
                        400,
                        serde_json::json!({ "error": format!("invalid min_lsn {s:?}") }),
                    ));
                }
            },
            _ => {
                return Ok((
                    400,
                    serde_json::json!({ "error": "\"min_lsn\" must be a u64 or PG LSN string" }),
                ));
            }
        };

        if let Some(explainer) = state.route_explainer.read().await.clone() {
            let redact_sql = !explainer.exposes_query_text();
            let req = crate::server::explain_helios::ExplainRequest {
                sql: inner_sql.as_ref(),
                tenant,
                user,
                database,
                min_lsn,
                in_transaction,
                redact_sql,
            };
            let report = explainer.explain_route(&req);
            return Ok((200, report.to_json()));
        }

        // Fallback when AdminServer runs standalone in tests without a daemon ServerState.
        let cfg_guard = state.proxy_config.read().await;
        let expose_query_text = cfg_guard
            .as_ref()
            .is_some_and(|c| c.analytics.expose_query_text);
        let cache_enabled = cfg_guard.as_ref().is_some_and(|c| c.cache.enabled);
        let trust_read_effects = cfg_guard
            .as_ref()
            .is_some_and(|c| c.cache.trust_backend_read_effects);
        let snap = state.config_snapshot.read().await;
        let fallback_node = snap
            .nodes
            .iter()
            .find(|n| n.enabled && n.role.eq_ignore_ascii_case("primary"))
            .or_else(|| snap.nodes.iter().find(|n| n.enabled))
            .map(|n| n.address.clone())
            .unwrap_or_else(|| "127.0.0.1:5432".to_string());
        drop(snap);
        drop(cfg_guard);

        let gw_tenant = tenant.map(|t| crate::gateway_policy::GatewayTenant(t.into()));
        let report = crate::server::explain_helios::explain_for_gateway(
            inner_sql.as_ref(),
            &fallback_node,
            gw_tenant.as_ref(),
            &crate::gateway_policy::GatewayPolicy::default(),
            cache_enabled,
            trust_read_effects,
            !expose_query_text,
        );
        Ok((200, report.to_json()))
    }

    /// The data-path pool's counters as JSON (`/metrics`).
    #[cfg(feature = "pool-modes")]
    fn backend_pool_json(p: &crate::pool::BackendIdlePool) -> serde_json::Value {
        serde_json::json!({
            "idle": p.idle_count(),
            "reuses": p.reuses(),
            "parked": p.parked(),
            "over_capacity": p.over_capacity(),
            "stale_evicted": p.stale_evicted(),
            "reaped": p.reaped(),
            "lifetime_expired": p.lifetime_expired(),
            "acquire_timeouts": p.acquire_timeouts(),
            "stale_lease_redials": p.stale_lease_redials(),
            "topped_up": p.topped_up(),
            "topup_failures": p.topup_failures(),
            "handed_over": p.handed_over(),
        })
    }

    /// The data-path pool (transaction / statement pooling, W02).
    #[cfg(feature = "pool-modes")]
    fn push_backend_pool_prometheus(output: &mut String, p: &crate::pool::BackendIdlePool) {
        use std::fmt::Write as _;
        let _ = writeln!(
            output,
            "# HELP heliosdb_proxy_pool_idle_connections Backend connections parked in the data-path pool\n\
             # TYPE heliosdb_proxy_pool_idle_connections gauge\n\
             heliosdb_proxy_pool_idle_connections {}",
            p.idle_count()
        );
        for (name, help, value) in [
            (
                "heliosdb_proxy_pool_reuses_total",
                "Checkouts that reused a parked backend connection",
                p.reuses(),
            ),
            (
                "heliosdb_proxy_pool_lifetime_expired_total",
                "Pooled backend connections closed for outliving the max lifetime",
                p.lifetime_expired(),
            ),
            (
                "heliosdb_proxy_pool_acquire_timeouts_total",
                "Requests refused with 53300 at [pool_mode] acquire_timeout_secs",
                p.acquire_timeouts(),
            ),
            (
                "heliosdb_proxy_pool_stale_lease_redials_total",
                "Connections leased without the liveness probe that refused their first write and were redialed",
                p.stale_lease_redials(),
            ),
            (
                "heliosdb_proxy_pool_topped_up_total",
                "Backend connections opened ahead of use (min_idle, min_connections)",
                p.topped_up(),
            ),
            (
                "heliosdb_proxy_pool_topup_failures_total",
                "Ahead-of-use backend dials that failed",
                p.topup_failures(),
            ),
            (
                "heliosdb_proxy_pool_handed_over_total",
                "Released backend connections closed instead of parked so a session waiting for their node's or tenant's slot got it",
                p.handed_over(),
            ),
        ] {
            let _ = writeln!(
                output,
                "# HELP {name} {help}\n# TYPE {name} counter\n{name} {value}"
            );
        }
    }

    /// Per tenant with pool settings of its own (W07).
    fn push_tenant_pools_prometheus(
        output: &mut String,
        stats: &[crate::tenant_slots::TenantPoolStats],
    ) {
        use std::fmt::Write as _;
        if stats.is_empty() {
            return;
        }
        type Field = fn(&crate::tenant_slots::TenantPoolStats) -> Option<u64>;
        let series: [(&str, &str, &str, Field); 6] = [
            (
                "heliosdb_proxy_tenant_pool_limit",
                "gauge",
                "The tenant's pool_max_connections",
                |s| s.limit.map(|l| l as u64),
            ),
            (
                "heliosdb_proxy_tenant_pool_in_use",
                "gauge",
                "Backend connections (in use and parked) holding the tenant's slots",
                |s| s.in_use.map(|n| n as u64),
            ),
            (
                "heliosdb_proxy_tenant_pool_waits_total",
                "counter",
                "Backend connections of the tenant that waited for a slot",
                |s| Some(s.waits),
            ),
            (
                "heliosdb_proxy_tenant_pool_refusals_total",
                "counter",
                "Requests of the tenant refused with 53300 at its pool_max_connections",
                |s| Some(s.refusals),
            ),
            (
                "heliosdb_proxy_tenant_pool_dials_total",
                "counter",
                "Backend connections opened for the tenant's sessions",
                |s| Some(s.dials),
            ),
            (
                "heliosdb_proxy_tenant_pool_checkouts_total",
                "counter",
                "Parked backend connections the tenant's sessions borrowed",
                |s| Some(s.checkouts),
            ),
        ];
        for (name, kind, help, field) in series {
            let _ = writeln!(output, "# HELP {name} {help}\n# TYPE {name} {kind}");
            for s in stats {
                if let Some(value) = field(s) {
                    let tenant = Self::tenant_label(&s.tenant);
                    let _ = writeln!(output, "{name}{{tenant=\"{tenant}\"}} {value}");
                }
            }
        }
    }

    /// Append the per-tenant request budgets (ac858d61400b), labelled by
    /// tenant id like the client caps: the active-query series for tenants
    /// with an active-query cap, the replay series for tenants with a
    /// replay-byte budget. Absent when no tenant has either.
    fn push_tenant_budgets_prometheus(
        output: &mut String,
        stats: &[crate::tenant_slots::TenantBudgetStats],
    ) {
        use std::fmt::Write as _;
        type Value = fn(&crate::tenant_slots::TenantBudgetStats) -> u64;
        let queries: Vec<_> = stats.iter().filter(|s| s.query_limit > 0).collect();
        let replay: Vec<_> = stats.iter().filter(|s| s.replay_byte_limit > 0).collect();
        let journal: Vec<_> = stats.iter().filter(|s| s.journal_byte_limit > 0).collect();
        let query_series: [(&str, &str, &str, Value); 9] = [
            (
                "heliosdb_proxy_tenant_active_queries",
                "gauge",
                "Active-query permits the tenant holds now (requests in progress, open transactions)",
                |s| s.queries_active as u64,
            ),
            (
                "heliosdb_proxy_tenant_active_query_limit",
                "gauge",
                "The tenant's active-query cap ([multi_tenancy] max_active_queries_per_tenant / tenant_max_active_queries)",
                |s| s.query_limit as u64,
            ),
            (
                "heliosdb_proxy_tenant_active_queries_idle",
                "gauge",
                "Permit holders of the tenant idle now (in a transaction, holding session-level advisory locks, or behind a plugin-blocked Query that left an extended cycle open)",
                |s| s.queries_idle as u64,
            ),
            (
                "heliosdb_proxy_tenant_query_queue_depth",
                "gauge",
                "Requests of the tenant waiting for an active-query permit now",
                |s| s.queries_waiting as u64,
            ),
            (
                "heliosdb_proxy_tenant_queries_admitted_total",
                "counter",
                "Requests of the tenant that took an active-query permit",
                |s| s.queries_admitted,
            ),
            (
                "heliosdb_proxy_tenant_query_waits_total",
                "counter",
                "Requests of the tenant that had to wait at its active-query cap",
                |s| s.query_waits,
            ),
            (
                "heliosdb_proxy_tenant_query_refusals_total",
                "counter",
                "Requests of the tenant refused (53300) at its active-query cap",
                |s| s.query_refusals,
            ),
            (
                "heliosdb_proxy_tenant_query_wait_cancels_total",
                "counter",
                "Active-query waits of the tenant ended by a CancelRequest or a client disconnect",
                |s| s.query_wait_cancels,
            ),
            (
                "heliosdb_proxy_tenant_idle_permit_timeouts_total",
                "counter",
                "Sessions of the tenant terminated idle while holding a permit ([multi_tenancy] idle_permit_timeout_ms)",
                |s| s.idle_permit_timeouts,
            ),
        ];
        let replay_series: [(&str, &str, &str, Value); 3] = [
            (
                "heliosdb_proxy_tenant_replay_bytes",
                "gauge",
                "Transaction-replay bytes the tenant's sessions hold now",
                |s| s.replay_bytes as u64,
            ),
            (
                "heliosdb_proxy_tenant_replay_byte_limit",
                "gauge",
                "The tenant's replay-byte budget ([multi_tenancy] max_replay_bytes_per_tenant / tenant_max_replay_bytes)",
                |s| s.replay_byte_limit as u64,
            ),
            (
                "heliosdb_proxy_tenant_replay_budget_refusals_total",
                "counter",
                "Transactions of the tenant marked non-replayable by its replay-byte budget",
                |s| s.replay_refusals,
            ),
        ];
        let journal_series: [(&str, &str, &str, Value); 3] = [
            (
                "heliosdb_proxy_tenant_journal_bytes",
                "gauge",
                "Recovery-journal bytes reserved by the tenant now",
                |s| s.journal_bytes as u64,
            ),
            (
                "heliosdb_proxy_tenant_journal_byte_limit",
                "gauge",
                "The tenant's recovery-journal byte budget",
                |s| s.journal_byte_limit as u64,
            ),
            (
                "heliosdb_proxy_tenant_journal_budget_refusals_total",
                "counter",
                "Recovery-journal reservations refused by the tenant byte budget",
                |s| s.journal_refusals,
            ),
        ];
        for (rows, series) in [
            (&queries, &query_series[..]),
            (&replay, &replay_series[..]),
            (&journal, &journal_series[..]),
        ] {
            if rows.is_empty() {
                continue;
            }
            for (name, kind, help, value) in series {
                let _ = writeln!(output, "# HELP {name} {help}\n# TYPE {name} {kind}");
                for s in rows {
                    let tenant = Self::tenant_label(&s.tenant);
                    let _ = writeln!(output, "{name}{{tenant=\"{tenant}\"}} {}", value(s));
                }
            }
        }
    }

    /// Append the HTTP and GraphQL gateways' result-cap refusals
    /// (`[http_gateway]` / `[graphql_gateway]` `max_result_rows` /
    /// `max_result_bytes`), by gateway, to a Prometheus body.
    fn push_gateway_result_refusals_prometheus(output: &mut String) {
        use crate::gateway_policy::{results_refused_total, ResultGateway};
        use std::fmt::Write as _;
        let _ = writeln!(
            output,
            "# HELP heliosdb_proxy_gateway_results_refused_total Gateway requests refused because their result passed a result cap ([http_gateway] / [graphql_gateway] max_result_rows or max_result_bytes)"
        );
        let _ = writeln!(
            output,
            "# TYPE heliosdb_proxy_gateway_results_refused_total counter"
        );
        for gateway in [ResultGateway::Http, ResultGateway::Graphql] {
            let _ = writeln!(
                output,
                "heliosdb_proxy_gateway_results_refused_total{{gateway=\"{}\"}} {}",
                gateway.label(),
                results_refused_total(gateway)
            );
        }
    }

    fn push_switchover_prometheus(
        output: &mut String,
        gate: &crate::switchover_buffer::SwitchoverBuffer,
    ) {
        use std::fmt::Write as _;
        let hold = gate.hold_status();
        let stats = gate.stats();
        for (name, kind, help, value) in [
            (
                "heliosdb_proxy_switchover_state",
                "gauge",
                "Switchover hold gate: 0 open, 1 holding, 2 draining",
                u64::from(hold.state.gauge()),
            ),
            (
                "heliosdb_proxy_switchover_held",
                "gauge",
                "Requests waiting at the switchover hold gate",
                hold.held_requests as u64,
            ),
            (
                "heliosdb_proxy_switchover_held_total",
                "counter",
                "Requests held at the switchover gate since start",
                stats.held_total,
            ),
            (
                "heliosdb_proxy_switchover_hold_timeouts_total",
                "counter",
                "Held requests answered 57P03 because the hold outlasted write_timeout_secs",
                stats.hold_timeouts,
            ),
            (
                "heliosdb_proxy_switchover_hold_refused_total",
                "counter",
                "Requests refused (53400) because max_held_requests were held",
                stats.hold_refused,
            ),
            (
                "heliosdb_proxy_switchover_forced_releases_total",
                "counter",
                "Holds ended because they reached max_hold_ms",
                stats.forced_releases,
            ),
        ] {
            let _ = writeln!(
                output,
                "# HELP {name} {help}\n# TYPE {name} {kind}\n{name} {value}"
            );
        }
        gate.hold_histogram().write_prometheus(
            output,
            "heliosdb_proxy_switchover_hold_seconds",
            "How long requests waited at the switchover hold gate",
        );
    }

    pub(crate) fn batch_json(batch: &crate::batch::Coalescer) -> serde_json::Value {
        use crate::batch::{FallbackReason, FlushTrigger};
        let stats = batch.stats();
        let flushes: serde_json::Map<String, serde_json::Value> = FlushTrigger::ALL
            .iter()
            .map(|t| (t.label().to_string(), stats.flushes[*t as usize].into()))
            .collect();
        let fallbacks: serde_json::Map<String, serde_json::Value> = FallbackReason::ALL
            .iter()
            .map(|r| (r.label().to_string(), stats.fallbacks[*r as usize].into()))
            .collect();
        serde_json::json!({
            "open_batches": batch.open_batches(),
            "flushes": flushes,
            "members": stats.members,
            "committed": stats.committed,
            "coalesced": stats.coalesced,
            "fallbacks": fallbacks,
            "unknown_outcome": stats.unknown_outcome,
        })
    }

    fn push_batch_prometheus(output: &mut String, batch: &crate::batch::Coalescer) {
        use crate::batch::{FallbackReason, FlushTrigger};
        use std::fmt::Write as _;
        let stats = batch.stats();
        let _ = writeln!(
            output,
            "# HELP heliosdb_proxy_batch_flushes_total INSERT batches sealed, by what sealed them\n\
             # TYPE heliosdb_proxy_batch_flushes_total counter"
        );
        for t in FlushTrigger::ALL {
            let _ = writeln!(
                output,
                "heliosdb_proxy_batch_flushes_total{{trigger=\"{}\"}} {}",
                t.label(),
                stats.flushes[t as usize]
            );
        }
        for (name, help, value) in [
            (
                "heliosdb_proxy_batch_members_total",
                "INSERT statements that joined a batch",
                stats.members,
            ),
            (
                "heliosdb_proxy_batch_committed_total",
                "Combined INSERTs that committed",
                stats.committed,
            ),
            (
                "heliosdb_proxy_batch_coalesced_total",
                "INSERT statements whose rows committed in a combined INSERT",
                stats.coalesced,
            ),
            (
                "heliosdb_proxy_batch_unknown_outcome_total",
                "INSERT statements answered 08007: their batch's COMMIT outcome was unknown",
                stats.unknown_outcome,
            ),
        ] {
            let _ = writeln!(
                output,
                "# HELP {name} {help}\n# TYPE {name} counter\n{name} {value}"
            );
        }
        let _ = writeln!(
            output,
            "# HELP heliosdb_proxy_batch_fallbacks_total INSERT statements run alone after joining a batch, by reason\n\
             # TYPE heliosdb_proxy_batch_fallbacks_total counter"
        );
        for r in FallbackReason::ALL {
            let _ = writeln!(
                output,
                "heliosdb_proxy_batch_fallbacks_total{{reason=\"{}\"}} {}",
                r.label(),
                stats.fallbacks[r as usize]
            );
        }
        batch.wait_histogram().write_prometheus(
            output,
            "heliosdb_proxy_batch_wait_seconds",
            "How long INSERT statements waited for their batch to be sealed",
        );
    }

    /// Append the MCP gateway's result-cap counter (`[mcp] max_result_rows` /
    /// `max_result_bytes`) to a Prometheus body.
    fn push_mcp_prometheus(output: &mut String) {
        use std::fmt::Write as _;
        let _ = writeln!(
            output,
            "# HELP heliosdb_proxy_mcp_results_truncated_total MCP tool results cut by [mcp] max_result_rows or max_result_bytes"
        );
        let _ = writeln!(
            output,
            "# TYPE heliosdb_proxy_mcp_results_truncated_total counter"
        );
        let _ = writeln!(
            output,
            "heliosdb_proxy_mcp_results_truncated_total {}",
            crate::mcp::results_truncated_total()
        );
        crate::mcp_memory::write_prometheus(output);
        #[cfg(feature = "query-cache")]
        Self::push_gateway_write_prometheus(output);
    }

    /// Append the gateways' write-invalidation counters (C-02 for the HTTP,
    /// MCP and GraphQL gateways, Sprinter 6a0c6c34d27a), labelled by gateway.
    #[cfg(feature = "query-cache")]
    fn push_gateway_write_prometheus(output: &mut String) {
        use std::fmt::Write as _;
        let name = "heliosdb_proxy_cache_gateway_write_invalidations_total";
        let _ = writeln!(
            output,
            "# HELP {name} Statements through a gateway that retired cached reads (a write)\n\
             # TYPE {name} counter"
        );
        for gateway in crate::gateway_policy::GatewayKind::ALL {
            let _ = writeln!(
                output,
                "{name}{{gateway=\"{}\"}} {}",
                gateway.as_str(),
                crate::cache::generations::gateway_write_invalidations(gateway)
            );
        }
    }

    /// Append the gateway pools' counters and idle gauge, labelled by gateway
    /// (`mcp`, `http`, `graphql`), to a Prometheus body (H-06 / P-03).
    fn push_gateway_pool_prometheus(
        output: &mut String,
        pools: &crate::gateway_pool::GatewayPools,
    ) {
        use std::fmt::Write as _;
        for (name, kind, help, value) in [
            (
                "heliosdb_proxy_gateway_pool_reuses_total",
                "counter",
                "Gateway checkouts that reused a pooled backend connection",
                (|p: &crate::gateway_pool::BackendClientPool| p.reuse_count())
                    as fn(&crate::gateway_pool::BackendClientPool) -> u64,
            ),
            (
                "heliosdb_proxy_gateway_pool_misses_total",
                "counter",
                "Gateway checkouts that dialed a fresh backend connection",
                |p| p.miss_count(),
            ),
            (
                "heliosdb_proxy_gateway_pool_discards_total",
                "counter",
                "Gateway backend connections dropped instead of pooled",
                |p| p.discard_count(),
            ),
            (
                "heliosdb_proxy_gateway_pool_idle",
                "gauge",
                "Idle pooled gateway backend connections",
                |p| p.idle_count() as u64,
            ),
        ] {
            let _ = writeln!(output, "# HELP {name} {help}\n# TYPE {name} {kind}");
            for (gateway, pool) in pools.labelled() {
                let _ = writeln!(output, "{name}{{gateway=\"{gateway}\"}} {}", value(pool));
            }
        }
    }

    /// `GET /api/cache/heatmap`: the cache heatmap's window (per-table
    /// counters, hottest first, and recommendations). 200 with
    /// `{"enabled": false, "reason": …}` while the query cache or its
    /// heatmap is off.
    #[cfg(feature = "query-cache")]
    async fn handle_cache_heatmap(state: &Arc<AdminState>) -> Result<(u16, serde_json::Value)> {
        let off = |reason: &str| {
            Ok((
                200,
                serde_json::json!({ "enabled": false, "reason": reason }),
            ))
        };
        let Some(cache) = state.query_cache.read().await.clone() else {
            return off("the query cache is off ([cache] enabled = false)");
        };
        let Some(snapshot) = cache.heatmap_snapshot() else {
            return off("the cache heatmap is off ([cache] heatmap_enabled = false)");
        };
        let mut body = serde_json::to_value(&snapshot)
            .map_err(|e| ProxyError::Internal(format!("heatmap: {e}")))?;
        body["enabled"] = serde_json::Value::Bool(true);
        Ok((200, body))
    }

    /// `POST /api/cache/warm`: pre-populate `QueryCache` by executing SELECT queries
    /// against the configured primary backend (`PX-P08`).
    #[cfg(feature = "query-cache")]
    async fn handle_cache_warm(
        body: Option<&str>,
        state: &Arc<AdminState>,
    ) -> Result<(u16, serde_json::Value)> {
        let Some(cache) = state.query_cache.read().await.clone() else {
            return Ok((
                503,
                serde_json::json!({
                    "error": "the query cache is off ([cache] enabled = false)",
                }),
            ));
        };
        let Some(cfg) = state.proxy_config.read().await.clone() else {
            return Ok((
                503,
                serde_json::json!({
                    "error": "proxy config not attached to admin state",
                }),
            ));
        };
        #[derive(Deserialize, Default)]
        struct WarmReq {
            #[serde(default)]
            queries: Vec<String>,
            database: Option<String>,
            user: Option<String>,
            password: Option<String>,
        }
        let req: WarmReq = match body.map(str::trim).filter(|s| !s.is_empty()) {
            None => WarmReq::default(),
            Some(text) => match serde_json::from_str(text) {
                Ok(v) => v,
                Err(e) => {
                    return Ok((
                        400,
                        serde_json::json!({ "error": format!("invalid warm JSON: {e}") }),
                    ));
                }
            },
        };
        let queries = if req.queries.is_empty() {
            cfg.cache.warm_queries.clone()
        } else {
            req.queries
        };
        if queries.is_empty() {
            return Ok((200, serde_json::json!({ "warmed": 0, "failed": 0 })));
        }
        match crate::server::warm_query_cache(
            &cfg,
            &cache,
            &queries,
            req.database.as_deref(),
            req.user.as_deref(),
            req.password.as_deref(),
        )
        .await
        {
            Ok((warmed, failed)) => Ok((
                200,
                serde_json::json!({
                    "warmed": warmed,
                    "failed": failed,
                }),
            )),
            Err(e) => Ok((
                502,
                serde_json::json!({ "error": format!("cache warm failed: {e}") }),
            )),
        }
    }

    /// `POST /api/cache/invalidate`: invalidate named tables or all cached entries
    /// across query cache (`L1`/`L2`/`L3` + `distribcache` peers) and `EdgeCache`.
    async fn apply_local_invalidation(
        state: &Arc<AdminState>,
        clear_all: bool,
        tables: &[String],
        reload_plugins: bool,
    ) -> (bool, usize, bool) {
        let _ = (state, clear_all, tables, reload_plugins);
        #[cfg_attr(not(feature = "query-cache"), allow(unused_mut))]
        let mut invalidated_query_cache = false;
        #[cfg_attr(not(feature = "edge-proxy"), allow(unused_mut))]
        let mut edge_dropped = 0usize;
        #[cfg(feature = "query-cache")]
        if let Some(cache) = state.query_cache.read().await.clone() {
            invalidated_query_cache = true;
            if clear_all {
                cache.invalidate_all();
                cache
                    .clear(&[
                        crate::cache::CacheLevel::L1Hot,
                        crate::cache::CacheLevel::L2Warm,
                        crate::cache::CacheLevel::L3Semantic,
                    ])
                    .await;
            } else if !tables.is_empty() {
                cache.mark_written(tables);
            }
        }
        #[cfg(feature = "edge-proxy")]
        if let Some(edge) = state.edge_cache.read().await.clone() {
            if clear_all || !tables.is_empty() {
                let v = edge.next_version();
                edge_dropped = if clear_all {
                    edge.invalidate(v, &[])
                } else {
                    edge.invalidate(v, tables)
                };
            }
        }
        #[cfg(feature = "wasm-plugins")]
        let plugins_reloaded = if reload_plugins {
            if let Some(pm) = state.plugin_manager.read().await.clone() {
                tokio::task::spawn_blocking(move || pm.rescan(true))
                    .await
                    .is_ok()
            } else {
                false
            }
        } else {
            false
        };
        #[cfg(not(feature = "wasm-plugins"))]
        let plugins_reloaded = false;
        (invalidated_query_cache, edge_dropped, plugins_reloaded)
    }

    async fn handle_cache_invalidate(
        body: Option<&str>,
        state: &Arc<AdminState>,
    ) -> Result<(u16, serde_json::Value)> {
        #[derive(Deserialize, Default)]
        struct InvalidateReq {
            #[serde(default)]
            tables: Vec<String>,
            all: Option<bool>,
        }
        let req: InvalidateReq = match body.map(str::trim).filter(|s| !s.is_empty()) {
            None => InvalidateReq {
                tables: Vec::new(),
                all: Some(true),
            },
            Some(text) => match serde_json::from_str(text) {
                Ok(v) => v,
                Err(e) => {
                    return Ok((
                        400,
                        serde_json::json!({ "error": format!("invalid invalidate JSON: {e}") }),
                    ));
                }
            },
        };
        let clear_all = req.all.unwrap_or(req.tables.is_empty());

        let (invalidated_query_cache, edge_dropped, _) =
            Self::apply_local_invalidation(state, clear_all, &req.tables, false).await;
        if let Some(fleet) = state.fleet.read().await.clone() {
            let _ = fleet
                .fanout_invalidate(&crate::fleet::FleetInvalidatePayload {
                    tables: req.tables.clone(),
                    flush_all: clear_all,
                    reload_plugins: false,
                })
                .await;
        }
        if !invalidated_query_cache && edge_dropped == 0 {
            #[cfg(not(any(feature = "query-cache", feature = "edge-proxy")))]
            return Ok((
                503,
                serde_json::json!({ "error": "cache features not compiled in" }),
            ));
            #[cfg(any(feature = "query-cache", feature = "edge-proxy"))]
            {
                let edge_on = {
                    #[cfg(feature = "edge-proxy")]
                    {
                        state.edge_cache.read().await.is_some()
                    }
                    #[cfg(not(feature = "edge-proxy"))]
                    {
                        false
                    }
                };
                if !edge_on {
                    return Ok((
                        503,
                        serde_json::json!({ "error": "no query or edge cache is enabled" }),
                    ));
                }
            }
        }
        Ok((
            200,
            serde_json::json!({
                "ok": true,
                "all": clear_all,
                "tables": req.tables,
                "edge_dropped": edge_dropped,
            }),
        ))
    }

    async fn handle_fleet_status(state: &Arc<AdminState>) -> Result<(u16, serde_json::Value)> {
        let draining = state
            .session_policy
            .read()
            .await
            .as_ref()
            .is_some_and(|p| p.draining.load(Ordering::Relaxed));
        if let Some(fleet) = state.fleet.read().await.as_ref() {
            return Ok((200, serde_json::to_value(fleet.status(draining))?));
        }
        let cfg_sha = state.config_snapshot.read().await.config_sha256.clone();
        Ok((
            200,
            serde_json::json!({
                "enabled": false,
                "node_id": "standalone",
                "config_sha256": cfg_sha,
                "draining": draining,
                "primary": serde_json::Value::Null,
                "peers": [],
                "last_voted_term": 0,
                "quorum_size": 1,
                "session_migrate_sessions": 0,
            }),
        ))
    }

    async fn handle_fleet_promote_claim(
        body: Option<&str>,
        state: &Arc<AdminState>,
    ) -> Result<(u16, serde_json::Value)> {
        let Some(fleet) = state.fleet.read().await.clone() else {
            return Ok((
                503,
                serde_json::json!({ "error": "fleet coordinator not attached" }),
            ));
        };
        let req: crate::fleet::PromoteClaimRequest = match serde_json::from_str(body.unwrap_or(""))
        {
            Ok(v) => v,
            Err(e) => {
                return Ok((
                    400,
                    serde_json::json!({ "error": format!("invalid promote_claim JSON: {e}") }),
                ));
            }
        };
        let resp = fleet.evaluate_promote_claim(&req);
        Ok((200, serde_json::to_value(resp)?))
    }

    async fn handle_fleet_invalidate(
        body: Option<&str>,
        state: &Arc<AdminState>,
    ) -> Result<(u16, serde_json::Value)> {
        let payload: crate::fleet::FleetInvalidatePayload = match serde_json::from_str(
            body.unwrap_or("{}"),
        ) {
            Ok(v) => v,
            Err(e) => {
                return Ok((
                    400,
                    serde_json::json!({ "error": format!("invalid fleet invalidate JSON: {e}") }),
                ));
            }
        };
        let (qc, edge_dropped, plugins_reloaded) = Self::apply_local_invalidation(
            state,
            payload.flush_all,
            &payload.tables,
            payload.reload_plugins,
        )
        .await;
        Ok((
            200,
            serde_json::json!({
                "ok": true,
                "query_cache": qc,
                "edge_dropped": edge_dropped,
                "plugins_reloaded": plugins_reloaded,
            }),
        ))
    }

    async fn handle_fleet_session_handoff(
        body: Option<&str>,
        state: &Arc<AdminState>,
    ) -> Result<(u16, serde_json::Value)> {
        let Some(fleet) = state.fleet.read().await.clone() else {
            return Ok((
                503,
                serde_json::json!({ "error": "fleet coordinator not attached" }),
            ));
        };
        let bundle: crate::session_migrate::SessionHandoffBundle = match serde_json::from_str(
            body.unwrap_or(""),
        ) {
            Ok(v) => v,
            Err(e) => {
                return Ok((
                    400,
                    serde_json::json!({ "error": format!("invalid session_handoff JSON: {e}") }),
                ));
            }
        };
        match fleet.accept_session_handoff(&bundle).await {
            Ok((session_id, min_lsn)) => Ok((
                200,
                serde_json::json!({
                    "accepted": true,
                    "session_id": session_id,
                    "min_lsn": min_lsn,
                }),
            )),
            Err(e) => Ok((400, serde_json::json!({ "error": e.to_string() }))),
        }
    }

    async fn handle_admin_drain(
        draining: bool,
        state: &Arc<AdminState>,
    ) -> Result<(u16, serde_json::Value)> {
        if let Some(policy) = state.session_policy.read().await.as_ref() {
            policy.draining.store(draining, Ordering::SeqCst);
        }
        if let Some(cb) = state.drain_control.read().await.as_ref() {
            cb(draining);
        }
        Ok((200, serde_json::json!({ "ok": true, "draining": draining })))
    }

    async fn handle_admin_reload(state: &Arc<AdminState>) -> Result<(u16, serde_json::Value)> {
        if let Some(cb) = state.reload_control.read().await.clone() {
            return match cb().await {
                Ok((reloaded, config_sha256)) => Ok((
                    200,
                    serde_json::json!({
                        "ok": true,
                        "reloaded": reloaded,
                        "config_sha256": config_sha256,
                    }),
                )),
                Err(e) => Ok((400, serde_json::json!({ "error": e }))),
            };
        }
        let cfg_sha = state.config_snapshot.read().await.config_sha256.clone();
        Ok((
            200,
            serde_json::json!({
                "ok": true,
                "reloaded": false,
                "config_sha256": cfg_sha,
            }),
        ))
    }

    /// `GET /api/sharding/status`: active shard map, node epochs, handover ranges, and 2PC count.
    async fn handle_sharding_status(state: &Arc<AdminState>) -> Result<(u16, serde_json::Value)> {
        let Some(sh) = state.sharding.read().await.clone() else {
            return Ok((200, serde_json::json!({ "enabled": false })));
        };
        let mut status = sh.map.status_json();
        let snap = sh.map.snapshot();
        let backend_engine = if snap.shards.is_empty() {
            "postgresql"
        } else if snap.shards.iter().all(|s| s.is_nano) {
            "heliosdb-nano"
        } else if snap.shards.iter().any(|s| s.is_nano) {
            "mixed"
        } else {
            "postgresql"
        };
        if let Some(obj) = status.as_object_mut() {
            obj.insert("enabled".to_string(), serde_json::json!(true));
            obj.insert(
                "backend_engine".to_string(),
                serde_json::json!(backend_engine),
            );
            obj.insert(
                "two_phase_commit_mode".to_string(),
                serde_json::json!(sh.effective_two_phase_label()),
            );
            obj.insert(
                "in_doubt_2pc".to_string(),
                serde_json::json!(sh.two_phase.in_doubt_count()),
            );
            obj.insert(
                "requests_total".to_string(),
                serde_json::json!(sh.metrics.requests_total.load(Ordering::Relaxed)),
            );
            obj.insert(
                "fanout_queries_total".to_string(),
                serde_json::json!(sh.metrics.fanout_queries_total.load(Ordering::Relaxed)),
            );
            obj.insert(
                "replica_reads_total".to_string(),
                serde_json::json!(sh.metrics.replica_reads_total.load(Ordering::Relaxed)),
            );
            obj.insert(
                "hd001_retries_total".to_string(),
                serde_json::json!(sh.metrics.hd001_retries_total.load(Ordering::Relaxed)),
            );
            obj.insert(
                "handover_holds_total".to_string(),
                serde_json::json!(sh.metrics.handover_holds_total.load(Ordering::Relaxed)),
            );
            obj.insert("replication".to_string(), sh.replication.status_json());
            obj.insert("handover_state".to_string(), sh.handover.status_json());
        }
        Ok((200, status))
    }

    /// `POST /api/sharding/map`: push a shard map update or drive S4 `begin_handover`/`complete_move`.
    async fn handle_sharding_map_update(
        body: Option<&str>,
        state: &Arc<AdminState>,
    ) -> Result<(u16, serde_json::Value)> {
        #[derive(Deserialize)]
        struct ShardingMapRequest {
            #[serde(default)]
            action: Option<String>,
            #[serde(default)]
            shard_id: Option<String>,
            #[serde(default)]
            from_shard: Option<String>,
            #[serde(default)]
            to_shard: Option<String>,
            #[serde(default)]
            start_slot: Option<u16>,
            #[serde(default)]
            end_slot: Option<u16>,
            #[serde(default)]
            version: Option<u64>,
            #[serde(default)]
            generation: Option<u64>,
            #[serde(default)]
            authority_epoch: Option<u64>,
            #[serde(default)]
            reason: Option<String>,
            #[serde(default)]
            shards: Option<Vec<crate::config::ShardGroupConfig>>,
            #[serde(default)]
            handover_ranges: Vec<(String, u16, u16)>,
            #[serde(default)]
            tables: Option<Vec<crate::config::ShardedTableConfig>>,
        }

        let Some(sh) = state.sharding.read().await.clone() else {
            return Ok((
                503,
                serde_json::json!({ "error": "sharding is not enabled" }),
            ));
        };
        let req: ShardingMapRequest = match serde_json::from_str(body.unwrap_or("{}")) {
            Ok(v) => v,
            Err(e) => {
                return Ok((
                    400,
                    serde_json::json!({ "error": format!("invalid sharding map JSON: {e}") }),
                ));
            }
        };

        match req.action.as_deref() {
            Some("prepare_handover") => {
                let (Some(from_shard), Some(start), Some(end)) =
                    (req.from_shard.as_deref(), req.start_slot, req.end_slot)
                else {
                    return Ok((
                        400,
                        serde_json::json!({ "error": "prepare_handover requires from_shard, start_slot, end_slot" }),
                    ));
                };
                match sh.prepare_handover(
                    from_shard,
                    req.to_shard.as_deref(),
                    start,
                    end,
                    req.reason.as_deref(),
                ) {
                    Ok(rec) => Ok((
                        200,
                        serde_json::json!({
                            "ok": true,
                            "handover": rec,
                            "shard_map_version": sh.map.version(),
                        }),
                    )),
                    Err(e) => Ok((400, serde_json::json!({ "error": e.to_string() }))),
                }
            }
            Some("cutover_handover") => {
                let (Some(to_shard), Some(start), Some(end)) =
                    (req.to_shard.as_deref(), req.start_slot, req.end_slot)
                else {
                    return Ok((
                        400,
                        serde_json::json!({ "error": "cutover_handover requires to_shard, start_slot, end_slot" }),
                    ));
                };
                match sh.begin_cutover(to_shard, start, end, req.generation) {
                    Ok(rec) => Ok((
                        200,
                        serde_json::json!({
                            "ok": true,
                            "handover": rec,
                            "shard_map_version": sh.map.version(),
                        }),
                    )),
                    Err(e) => Ok((400, serde_json::json!({ "error": e.to_string() }))),
                }
            }
            Some("confirm_handover") => {
                let (Some(to_shard), Some(start), Some(end)) =
                    (req.to_shard.as_deref(), req.start_slot, req.end_slot)
                else {
                    return Ok((
                        400,
                        serde_json::json!({ "error": "confirm_handover requires to_shard, start_slot, end_slot" }),
                    ));
                };
                let Some(gate) = state.switchover.read().await.clone() else {
                    return Ok((
                        503,
                        serde_json::json!({ "error": "switchover gate not attached" }),
                    ));
                };
                let range = match crate::sharding::SlotRange::new(start, end) {
                    Ok(r) => r,
                    Err(e) => return Ok((400, serde_json::json!({ "error": e.to_string() }))),
                };
                match sh.finalize_handover(
                    &gate,
                    crate::sharding::FinalizeMove {
                        to_shard,
                        range,
                        expected_generation: req.generation,
                        confirmed_map_version: req.version,
                        confirmed_authority_epoch: req.authority_epoch,
                    },
                ) {
                    Ok(rec) => Ok((
                        200,
                        serde_json::json!({
                            "ok": true,
                            "handover": rec,
                            "version": sh.map.version(),
                        }),
                    )),
                    Err(e) => Ok((400, serde_json::json!({ "error": e.to_string() }))),
                }
            }
            Some("abort_handover") => {
                let (Some(start), Some(end)) = (req.start_slot, req.end_slot) else {
                    return Ok((
                        400,
                        serde_json::json!({ "error": "abort_handover requires start_slot, end_slot" }),
                    ));
                };
                let Some(gate) = state.switchover.read().await.clone() else {
                    return Ok((
                        503,
                        serde_json::json!({ "error": "switchover gate not attached" }),
                    ));
                };
                match sh.abort_handover(&gate, start, end, req.generation, req.reason.as_deref()) {
                    Ok(rec) => Ok((
                        200,
                        serde_json::json!({
                            "ok": true,
                            "handover": rec,
                            "version": sh.map.version(),
                        }),
                    )),
                    Err(e) => Ok((400, serde_json::json!({ "error": e.to_string() }))),
                }
            }
            Some("begin_handover") => {
                let (Some(shard_id), Some(start), Some(end)) =
                    (req.shard_id.as_deref(), req.start_slot, req.end_slot)
                else {
                    return Ok((
                        400,
                        serde_json::json!({ "error": "begin_handover requires shard_id, start_slot, end_slot" }),
                    ));
                };
                let Some(gate) = state.switchover.read().await.clone() else {
                    return Ok((
                        503,
                        serde_json::json!({ "error": "switchover gate not attached" }),
                    ));
                };
                let generation = sh.begin_handover(&gate, shard_id, start, end);
                Ok((
                    200,
                    serde_json::json!({
                        "ok": generation.is_some(),
                        "generation": generation,
                        "shard_map_version": sh.map.version(),
                    }),
                ))
            }
            Some("complete_move") => {
                let (Some(from_shard), Some(to_shard), Some(start), Some(end)) = (
                    req.from_shard.as_deref(),
                    req.to_shard.as_deref(),
                    req.start_slot,
                    req.end_slot,
                ) else {
                    return Ok((
                        400,
                        serde_json::json!({ "error": "complete_move requires from_shard, to_shard, start_slot, end_slot" }),
                    ));
                };
                let Some(gate) = state.switchover.read().await.clone() else {
                    return Ok((
                        503,
                        serde_json::json!({ "error": "switchover gate not attached" }),
                    ));
                };
                match sh.complete_move(&gate, from_shard, to_shard, start, end) {
                    Ok(version) => Ok((200, serde_json::json!({ "ok": true, "version": version }))),
                    Err(e) => Ok((400, serde_json::json!({ "error": e }))),
                }
            }
            Some(other) => Ok((
                400,
                serde_json::json!({ "error": format!("unknown sharding map action: {other:?}") }),
            )),
            None => {
                if let Err(e) = sh
                    .map
                    .check_update(req.shards.as_deref(), req.tables.as_deref())
                {
                    return Ok((400, serde_json::json!({ "error": e })));
                }
                let version =
                    sh.map
                        .apply_update(req.version, req.shards, req.handover_ranges, req.tables);
                sh.invalidate_caches();
                Ok((200, serde_json::json!({ "ok": true, "version": version })))
            }
        }
    }

    /// `GET /api/sharding/skew`: live slot histogram + max-to-median skew ratio (`S5`).
    async fn handle_sharding_skew(state: &Arc<AdminState>) -> Result<(u16, serde_json::Value)> {
        let Some(sh) = state.sharding.read().await.clone() else {
            return Ok((
                503,
                serde_json::json!({ "error": "sharding is not enabled" }),
            ));
        };
        let report = sh.advisor.skew_report(&sh.map.snapshot());
        Ok((200, serde_json::to_value(report)?))
    }

    /// `GET /api/sharding/advisor`: candidate shard-key & colocation recommendations (`S5`).
    async fn handle_sharding_advisor(state: &Arc<AdminState>) -> Result<(u16, serde_json::Value)> {
        let Some(sh) = state.sharding.read().await.clone() else {
            return Ok((
                503,
                serde_json::json!({ "error": "sharding is not enabled" }),
            ));
        };
        let report = sh.advisor.advisor_report();
        Ok((200, serde_json::to_value(report)?))
    }

    /// `POST /api/sharding/what_if`: simulate candidate `[sharding]` config over captured queries (`S5`).
    async fn handle_sharding_what_if(
        body: Option<&str>,
        state: &Arc<AdminState>,
    ) -> Result<(u16, serde_json::Value)> {
        #[derive(Deserialize)]
        struct WhatIfRequest {
            sharding: crate::config::ShardingConfig,
            #[serde(default)]
            queries: Vec<String>,
        }

        let Some(sh) = state.sharding.read().await.clone() else {
            return Ok((
                503,
                serde_json::json!({ "error": "sharding is not enabled" }),
            ));
        };
        let req: WhatIfRequest = match serde_json::from_str(body.unwrap_or("{}")) {
            Ok(v) => v,
            Err(e) => {
                return Ok((
                    400,
                    serde_json::json!({ "error": format!("invalid what_if JSON: {e}") }),
                ));
            }
        };
        if let Err(e) = req.sharding.validate() {
            return Ok((400, serde_json::json!({ "error": e.to_string() })));
        }
        let report = sh.advisor.what_if(&req.sharding, &req.queries);
        Ok((200, serde_json::to_value(report)?))
    }

    /// `GET /api/mcp/cache`: the MCP tool cache's counters, totals and
    /// per-owner (principal, tenant) entries and bytes. 200 with
    /// `{"enabled": false}` while it is off.
    #[cfg(feature = "query-cache")]
    async fn handle_mcp_cache(state: &Arc<AdminState>) -> Result<(u16, serde_json::Value)> {
        let Some(cache) = state.mcp_cache.read().await.clone() else {
            return Ok((
                200,
                serde_json::json!({
                    "enabled": false,
                    "reason": "the MCP tool cache is off ([mcp] tool_cache_enabled = false)",
                }),
            ));
        };
        let mut body = cache.stats_json();
        body["enabled"] = serde_json::Value::Bool(true);
        body["owners_usage"] = serde_json::to_value(cache.owner_usage())?;
        Ok((200, body))
    }

    /// `POST /api/mcp/cache/clear`: drop the MCP tool cache's entries, all of
    /// them (`{}` or no body) or those of the owners `principal` and/or
    /// `tenant` select, after writes the proxy did not see. 503 while it is
    /// off.
    #[cfg(feature = "query-cache")]
    async fn handle_mcp_cache_clear(
        body: Option<&str>,
        state: &Arc<AdminState>,
    ) -> Result<(u16, serde_json::Value)> {
        let Some(cache) = state.mcp_cache.read().await.clone() else {
            return Ok((
                503,
                serde_json::json!({
                    "error": "the MCP tool cache is off ([mcp] tool_cache_enabled = false)",
                }),
            ));
        };
        let request: serde_json::Value = match body.map(str::trim).filter(|b| !b.is_empty()) {
            None => serde_json::json!({}),
            Some(text) => match serde_json::from_str(text) {
                Ok(v) => v,
                Err(e) => {
                    return Ok((
                        400,
                        serde_json::json!({ "error": format!("invalid JSON: {e}") }),
                    ))
                }
            },
        };
        let Some(fields) = request.as_object() else {
            return Ok((
                400,
                serde_json::json!({ "error": "expected a JSON object" }),
            ));
        };
        let mut filter = [None, None];
        for (slot, key) in filter.iter_mut().zip(["principal", "tenant"]) {
            match fields.get(key) {
                None | Some(serde_json::Value::Null) => {}
                Some(serde_json::Value::String(v)) => *slot = Some(v.as_str()),
                Some(_) => {
                    return Ok((
                        400,
                        serde_json::json!({ "error": format!("{key} must be a string") }),
                    ))
                }
            }
        }
        if let Some(unknown) = fields.keys().find(|k| *k != "principal" && *k != "tenant") {
            return Ok((
                400,
                serde_json::json!({ "error": format!("unknown field {unknown:?}") }),
            ));
        }
        let cleared = cache.clear(filter[0], filter[1]);
        Ok((200, serde_json::json!({ "cleared": cleared })))
    }

    /// The query cache's counters and retained bytes for `GET /metrics`.
    #[cfg(feature = "query-cache")]
    fn query_cache_json(cache: &crate::cache::QueryCache) -> serde_json::Value {
        let s = cache.stats();
        let (collapsed, timeouts, unfilled) = cache.single_flight_stats();
        let sf_wait = cache.single_flight_wait_snapshot();
        let (warm_completed, warm_failed) = cache.warm_stats();
        serde_json::json!({
            "hits": {"l1": s.l1.hits, "l2": s.l2.hits, "l3": s.l3.hits},
            "misses": s.total_misses,
            "puts": s.puts,
            "invalidations": s.invalidations,
            "stale_rejected": cache.stale_rejected(),
            "fills_raced": cache.fills_raced(),
            "unseen_write_invalidations": cache.unseen_write_invalidations(),
            "admission_rejected": cache.admission_rejected(),
            "warm": {
                "completed": warm_completed,
                "failed": warm_failed,
            },
            "refresh_hint": cache.refresh_hints(),
            "refresh_ahead": cache.refresh_ahead_stats(),
            "single_flight": {
                "collapsed": collapsed,
                "timeouts": timeouts,
                "unfilled": unfilled,
                "wait": {
                    "bounds_us": sf_wait.bounds_us,
                    "cumulative": sf_wait.cumulative,
                    "sum_us": sf_wait.sum_us,
                    "count": sf_wait.count(),
                },
            },
            "retained_bytes": cache.retained_bytes(),
            "entries": cache.entry_counts(),
            "evictions": {"l1": s.l1.evictions, "l2": s.l2.evictions, "l3": s.l3.evictions},
            "compression_saved_bytes": cache.compression_saved_bytes(),
            "semantic": cache.semantic_health(),
            "logical_source": cache.logical_stats().map(|l| {
                use std::sync::atomic::Ordering::Relaxed;
                serde_json::json!({
                    "connected": l.connected.load(Relaxed) == 1,
                    "lag_bytes": l.lag_bytes.load(Relaxed),
                    "transactions_applied": l.transactions_applied.load(Relaxed),
                    "full_invalidations": l.full_invalidations.load(Relaxed),
                    "reconnects": l.reconnects.load(Relaxed),
                })
            }),
        })
    }

    /// Append the query cache's counters (C-02 trust signals included) and
    /// per-tier retained bytes to a Prometheus body (P-03). Labels: tier only.
    #[cfg(feature = "query-cache")]
    fn push_query_cache_prometheus(output: &mut String, cache: &crate::cache::QueryCache) {
        use std::fmt::Write as _;
        let s = cache.stats();
        let retained = cache.retained_bytes();
        let refresh = cache.refresh_ahead_stats();
        let (collapsed, flight_timeouts, unfilled) = cache.single_flight_stats();
        let _ = writeln!(
            output,
            "# HELP heliosdb_proxy_cache_hits_total Query cache hits by tier
             # TYPE heliosdb_proxy_cache_hits_total counter
             heliosdb_proxy_cache_hits_total{{tier=\"l1\"}} {}
             heliosdb_proxy_cache_hits_total{{tier=\"l2\"}} {}
             heliosdb_proxy_cache_hits_total{{tier=\"l3\"}} {}",
            s.l1.hits, s.l2.hits, s.l3.hits
        );
        for (name, help, value) in [
            (
                "heliosdb_proxy_cache_misses_total",
                "Query cache misses",
                s.total_misses,
            ),
            (
                "heliosdb_proxy_cache_puts_total",
                "Query cache stores",
                s.puts,
            ),
            (
                "heliosdb_proxy_cache_invalidations_total",
                "Query cache invalidation operations",
                s.invalidations,
            ),
            (
                "heliosdb_proxy_cache_stale_rejected_total",
                "Hits refused because a table they read was written since the fetch",
                cache.stale_rejected(),
            ),
            (
                "heliosdb_proxy_cache_fills_raced_total",
                "Fills not stored because a write raced their backend fetch",
                cache.fills_raced(),
            ),
            (
                "heliosdb_proxy_cache_unseen_write_invalidations_total",
                "Whole-cache invalidations for a simple-query string a backend may split into a statement the journal capture does not see",
                cache.unseen_write_invalidations(),
            ),
            (
                "heliosdb_proxy_cache_refresh_hint_total",
                "Reads hinted cache_refresh: no tier looked up, the result stored",
                cache.refresh_hints(),
            ),
            (
                "heliosdb_proxy_cache_refresh_ahead_claims_total",
                "Reads that claimed the refill of an entry past refresh_ahead_ratio of its TTL (each a miss)",
                refresh.claims,
            ),
            (
                "heliosdb_proxy_cache_refresh_ahead_completed_total",
                "Refresh-ahead claims whose refill was stored",
                refresh.completed,
            ),
            (
                "heliosdb_proxy_cache_refresh_ahead_abandoned_total",
                "Refresh-ahead claims that ended without a stored refill, or were taken over after refresh_ahead_claim_timeout_ms",
                refresh.abandoned,
            ),
            (
                "heliosdb_proxy_cache_single_flight_collapsed_total",
                "Cold misses answered from the fill of another read of the same entry they waited for (single_flight_wait_ms)",
                collapsed,
            ),
            (
                "heliosdb_proxy_cache_single_flight_timeouts_total",
                "Cold misses that waited single_flight_wait_ms for another read's fill in vain and went to the backend",
                flight_timeouts,
            ),
            (
                "heliosdb_proxy_cache_single_flight_unfilled_total",
                "Cold misses whose leading read ended without a fill they could be served, sent to the backend",
                unfilled,
            ),
        ] {
            let _ = writeln!(
                output,
                "# HELP {name} {help}
# TYPE {name} counter
{name} {value}"
            );
        }
        cache.single_flight_wait_snapshot().write_prometheus(
            output,
            "heliosdb_proxy_cache_single_flight_wait_seconds",
            "Time a single-flight follower waited for the leading cold-miss fill",
        );
        let _ = writeln!(
            output,
            "# HELP heliosdb_proxy_cache_retained_bytes Bytes the query cache retains by tier
             # TYPE heliosdb_proxy_cache_retained_bytes gauge
             heliosdb_proxy_cache_retained_bytes{{tier=\"l1\"}} {}
             heliosdb_proxy_cache_retained_bytes{{tier=\"l2\"}} {}
             heliosdb_proxy_cache_retained_bytes{{tier=\"l3\"}} {}",
            retained.l1, retained.l2, retained.l3
        );
        let entries = cache.entry_counts();
        let (warm_completed, warm_failed) = cache.warm_stats();
        let _ = writeln!(
            output,
            "# HELP heliosdb_proxy_cache_evictions_total Entries the query cache dropped to stay within a tier's entry or byte bounds, by tier\n\
             # TYPE heliosdb_proxy_cache_evictions_total counter\n\
             heliosdb_proxy_cache_evictions_total{{tier=\"l1\"}} {}\n\
             heliosdb_proxy_cache_evictions_total{{tier=\"l2\"}} {}\n\
             heliosdb_proxy_cache_evictions_total{{tier=\"l3\"}} {}\n\
             # HELP heliosdb_proxy_cache_entries Entries the query cache retains by tier\n\
             # TYPE heliosdb_proxy_cache_entries gauge\n\
             heliosdb_proxy_cache_entries{{tier=\"l1\"}} {}\n\
             heliosdb_proxy_cache_entries{{tier=\"l2\"}} {}\n\
             heliosdb_proxy_cache_entries{{tier=\"l3\"}} {}\n\
             # HELP heliosdb_proxy_cache_compression_saved_bytes Bytes L2 compression saves on the entries L2 retains (raw minus stored payload size)\n\
             # TYPE heliosdb_proxy_cache_compression_saved_bytes gauge\n\
             heliosdb_proxy_cache_compression_saved_bytes {}\n\
             # HELP heliosdb_proxy_cache_admission_rejected_total Cold L2 candidates rejected by TinyLFU admission control\n\
             # TYPE heliosdb_proxy_cache_admission_rejected_total counter\n\
             heliosdb_proxy_cache_admission_rejected_total {}\n\
             # HELP heliosdb_proxy_cache_warm_completed_total Cache warm queries populated cleanly\n\
             # TYPE heliosdb_proxy_cache_warm_completed_total counter\n\
             heliosdb_proxy_cache_warm_completed_total {}\n\
             # HELP heliosdb_proxy_cache_warm_failed_total Cache warm queries that failed\n\
             # TYPE heliosdb_proxy_cache_warm_failed_total counter\n\
             heliosdb_proxy_cache_warm_failed_total {}",
            s.l1.evictions,
            s.l2.evictions,
            s.l3.evictions,
            entries.l1,
            entries.l2,
            entries.l3,
            cache.compression_saved_bytes(),
            cache.admission_rejected(),
            warm_completed,
            warm_failed,
        );
        if let Some(h) = cache.semantic_health() {
            let _ = writeln!(
                output,
                "# HELP heliosdb_proxy_cache_semantic_endpoint_state 1 on the embedding endpoint's current state (semantic tier)\n\
                 # TYPE heliosdb_proxy_cache_semantic_endpoint_state gauge"
            );
            for state in [
                crate::cache::EndpointState::Unknown,
                crate::cache::EndpointState::Up,
                crate::cache::EndpointState::Down,
            ] {
                let _ = writeln!(
                    output,
                    "heliosdb_proxy_cache_semantic_endpoint_state{{state=\"{}\"}} {}",
                    state.as_str(),
                    u8::from(h.endpoint == state)
                );
            }
            for (name, kind, help, value) in [
                (
                    "heliosdb_proxy_cache_semantic_embed_requests_total",
                    "counter",
                    "Column-name embedding calls the semantic tier made (background and probe)",
                    h.embed_requests,
                ),
                (
                    "heliosdb_proxy_cache_semantic_embed_errors_total",
                    "counter",
                    "Embedding calls that failed (error, timeout, non-2xx, bad JSON, wrong dimension, oversized body)",
                    h.embed_errors,
                ),
                (
                    "heliosdb_proxy_cache_semantic_embed_skipped_total",
                    "counter",
                    "Embeddings not requested: already known or in flight, no memo room while entries hold the byte budget, no permit free, or the endpoint is down",
                    h.embed_skipped,
                ),
                (
                    "heliosdb_proxy_cache_semantic_approximate_hits_total",
                    "counter",
                    "Semantic hits that served a similar column at the same position (subset of the l3 hits)",
                    h.approximate_hits,
                ),
                (
                    "heliosdb_proxy_cache_semantic_ineligible_total",
                    "counter",
                    "Reads hinted cache=semantic outside the tier's grammar, left to L1/L2",
                    h.ineligible,
                ),
                (
                    "heliosdb_proxy_cache_semantic_too_large_total",
                    "counter",
                    "Results not stored in the semantic tier because their entry alone exceeds semantic_max_bytes, left to L1/L2",
                    h.too_large,
                ),
                (
                    "heliosdb_proxy_cache_semantic_entries",
                    "gauge",
                    "Entries the semantic tier retains",
                    h.entries,
                ),
                (
                    "heliosdb_proxy_cache_semantic_embeddings",
                    "gauge",
                    "Column-name embeddings the semantic tier remembers",
                    h.embeddings,
                ),
            ] {
                let _ = writeln!(output, "# HELP {name} {help}\n# TYPE {name} {kind}\n{name} {value}");
            }
            let _ = writeln!(
                output,
                "# HELP heliosdb_proxy_cache_semantic_embed_seconds Time spent in embedding calls\n\
                 # TYPE heliosdb_proxy_cache_semantic_embed_seconds summary\n\
                 heliosdb_proxy_cache_semantic_embed_seconds_sum {}\n\
                 heliosdb_proxy_cache_semantic_embed_seconds_count {}",
                h.embed_seconds_sum, h.embed_seconds_count
            );
        }
        if let Some(l) = cache.logical_stats() {
            use std::sync::atomic::Ordering::Relaxed;
            for (name, kind, help, value) in [
                (
                    "heliosdb_proxy_cache_logical_connected",
                    "gauge",
                    "1 while the logical-decoding invalidation source is attached",
                    l.connected.load(Relaxed),
                ),
                (
                    "heliosdb_proxy_cache_logical_lag_bytes",
                    "gauge",
                    "Bytes the cache's logical slot lags behind the primary's WAL",
                    l.lag_bytes.load(Relaxed),
                ),
                (
                    "heliosdb_proxy_cache_logical_transactions_applied_total",
                    "counter",
                    "Committed transactions the logical source applied to the cache",
                    l.transactions_applied.load(Relaxed),
                ),
                (
                    "heliosdb_proxy_cache_logical_full_invalidations_total",
                    "counter",
                    "Whole-cache invalidations by the logical source (unknown relation, gap, slot lag)",
                    l.full_invalidations.load(Relaxed),
                ),
                (
                    "heliosdb_proxy_cache_logical_reconnects_total",
                    "counter",
                    "Times the logical source lost its connection or slot and reattached",
                    l.reconnects.load(Relaxed),
                ),
            ] {
                let _ = writeln!(output, "# HELP {name} {help}\n# TYPE {name} {kind}\n{name} {value}");
            }
        }
    }

    /// Append the edge cache's retained bytes and invalidation-gap flushes
    /// (C-03) to a Prometheus body (P-03).
    #[cfg(feature = "edge-proxy")]
    fn push_edge_cache_prometheus(output: &mut String, retained_bytes: u64, gap_flushes: u64) {
        use std::fmt::Write as _;
        let _ = writeln!(
            output,
            "# HELP heliosdb_proxy_edge_cache_retained_bytes Bytes the edge cache retains
             # TYPE heliosdb_proxy_edge_cache_retained_bytes gauge
             heliosdb_proxy_edge_cache_retained_bytes {retained_bytes}
             # HELP heliosdb_proxy_edge_gap_flushes_total Edge cache flushes on an invalidation-stream gap
             # TYPE heliosdb_proxy_edge_gap_flushes_total counter
             heliosdb_proxy_edge_gap_flushes_total {gap_flushes}"
        );
    }

    /// Format metrics as Prometheus text format
    /// Append the query-analytics counters to a Prometheus exposition body.
    ///
    /// `analytics_dropped_total` is also on `GET /api/analytics`, but the
    /// counters an operator alerts on live here.
    #[cfg(feature = "query-analytics")]
    fn push_analytics_prometheus(output: &mut String, dropped_total: u64) {
        output.push_str(
            "# HELP heliosdb_proxy_analytics_dropped_total Query executions dropped before analytics ingest (queue full or closed, or ingest panicked)\n",
        );
        output.push_str("# TYPE heliosdb_proxy_analytics_dropped_total counter\n");
        output.push_str(&format!(
            "heliosdb_proxy_analytics_dropped_total {dropped_total}\n"
        ));
    }

    fn format_prometheus_metrics(metrics: &ServerMetricsSnapshot) -> String {
        let mut output = String::new();

        output.push_str("# HELP heliosdb_proxy_connections_total Total connections accepted\n");
        output.push_str("# TYPE heliosdb_proxy_connections_total counter\n");
        output.push_str(&format!(
            "heliosdb_proxy_connections_total {}\n",
            metrics.connections_accepted
        ));

        output.push_str(
            "# HELP heliosdb_proxy_connections_rejected_total Total connections refused by cap\n",
        );
        output.push_str("# TYPE heliosdb_proxy_connections_rejected_total counter\n");
        output.push_str(&format!(
            "heliosdb_proxy_connections_rejected_total {}\n",
            metrics.connections_rejected
        ));

        output.push_str("# HELP heliosdb_proxy_connections_closed Total connections closed\n");
        output.push_str("# TYPE heliosdb_proxy_connections_closed counter\n");
        output.push_str(&format!(
            "heliosdb_proxy_connections_closed {}\n",
            metrics.connections_closed
        ));

        output.push_str("# HELP heliosdb_proxy_queries_total Total queries processed\n");
        output.push_str("# TYPE heliosdb_proxy_queries_total counter\n");
        output.push_str(&format!(
            "heliosdb_proxy_queries_total {}\n",
            metrics.queries_processed
        ));

        output.push_str("# HELP heliosdb_proxy_bytes_received_total Total bytes received\n");
        output.push_str("# TYPE heliosdb_proxy_bytes_received_total counter\n");
        output.push_str(&format!(
            "heliosdb_proxy_bytes_received_total {}\n",
            metrics.bytes_received
        ));

        output.push_str("# HELP heliosdb_proxy_bytes_sent_total Total bytes sent\n");
        output.push_str("# TYPE heliosdb_proxy_bytes_sent_total counter\n");
        output.push_str(&format!(
            "heliosdb_proxy_bytes_sent_total {}\n",
            metrics.bytes_sent
        ));

        output.push_str("# HELP heliosdb_proxy_failovers_total Total failovers\n");
        output.push_str("# TYPE heliosdb_proxy_failovers_total counter\n");
        output.push_str(&format!(
            "heliosdb_proxy_failovers_total {}\n",
            metrics.failovers
        ));

        output.push_str(
            "# HELP heliosdb_proxy_cache_capture_oversize_total Cacheable reads not cached because the response exceeded cache.max_cacheable_response_bytes\n",
        );
        output.push_str("# TYPE heliosdb_proxy_cache_capture_oversize_total counter\n");
        output.push_str(&format!(
            "heliosdb_proxy_cache_capture_oversize_total {}\n",
            metrics.cache_capture_oversize
        ));

        output.push_str(
            "# HELP heliosdb_proxy_cache_excluded_total Cacheable reads neither result cache looked up or stored because they name a table of cache.exclude_tables\n",
        );
        output.push_str("# TYPE heliosdb_proxy_cache_excluded_total counter\n");
        output.push_str(&format!(
            "heliosdb_proxy_cache_excluded_total {}\n",
            metrics.cache_excluded
        ));

        output.push_str(
            "# HELP heliosdb_proxy_rate_limit_concurrency_refused_total Requests refused with 53400 because their rate-limit bucket was at [rate_limit] max_concurrent in-flight requests\n",
        );
        output.push_str("# TYPE heliosdb_proxy_rate_limit_concurrency_refused_total counter\n");
        output.push_str(&format!(
            "heliosdb_proxy_rate_limit_concurrency_refused_total {}\n",
            metrics.rate_limit_concurrency_refused
        ));

        output.push_str(
            "# HELP heliosdb_proxy_cache_catalog_skipped_total Cacheable reads no result cache tier looked up or stored because they may name a system catalog relation (pg_*, information_schema)\n",
        );
        output.push_str("# TYPE heliosdb_proxy_cache_catalog_skipped_total counter\n");
        output.push_str(&format!(
            "heliosdb_proxy_cache_catalog_skipped_total {}\n",
            metrics.cache_catalog_skipped
        ));

        output.push_str(
            "# HELP heliosdb_proxy_cache_time_travel_skipped_total Cacheable reads no result cache tier looked up or stored because a comment holds AS OF or VERSIONS BETWEEN\n",
        );
        output.push_str("# TYPE heliosdb_proxy_cache_time_travel_skipped_total counter\n");
        output.push_str(&format!(
            "heliosdb_proxy_cache_time_travel_skipped_total {}\n",
            metrics.cache_time_travel_skipped
        ));

        output.push_str(
            "# HELP heliosdb_proxy_cache_ambiguous_text_skipped_total Cacheable reads no result cache tier looked up or stored because PostgreSQL and HeliosDB-Nano/Lite may read their text differently\n",
        );
        output.push_str("# TYPE heliosdb_proxy_cache_ambiguous_text_skipped_total counter\n");
        output.push_str(&format!(
            "heliosdb_proxy_cache_ambiguous_text_skipped_total {}\n",
            metrics.cache_ambiguous_skipped
        ));

        output.push_str(
            "# HELP heliosdb_proxy_admission_waited_total Client admissions that waited on the bounded cap queue (H-05)\n",
        );
        output.push_str("# TYPE heliosdb_proxy_admission_waited_total counter\n");
        output.push_str(&format!(
            "heliosdb_proxy_admission_waited_total {}\n",
            metrics.admission_waited
        ));

        output.push_str(
            "# HELP heliosdb_proxy_admission_timeout_total Admissions whose bounded cap wait expired (subset of rejections)\n",
        );
        output.push_str("# TYPE heliosdb_proxy_admission_timeout_total counter\n");
        output.push_str(&format!(
            "heliosdb_proxy_admission_timeout_total {}\n",
            metrics.admission_timeouts
        ));

        output.push_str(
            "# HELP heliosdb_proxy_admission_queue_depth Client connections waiting for admission now, at the process or tenant cap (H-05)\n",
        );
        output.push_str("# TYPE heliosdb_proxy_admission_queue_depth gauge\n");
        output.push_str(&format!(
            "heliosdb_proxy_admission_queue_depth {}\n",
            metrics.admission_queue_depth
        ));

        output.push_str(
            "# HELP heliosdb_proxy_reconnect_attempts_total Jittered waits in the primary-select recovery loops (H-05)\n",
        );
        output.push_str("# TYPE heliosdb_proxy_reconnect_attempts_total counter\n");
        output.push_str(&format!(
            "heliosdb_proxy_reconnect_attempts_total {}\n",
            metrics.reconnect_attempts
        ));

        output.push_str(
            "# HELP heliosdb_proxy_startup_waits_total Client startups that found no eligible healthy node and waited for one (startup_node_wait_ms)\n",
        );
        output.push_str("# TYPE heliosdb_proxy_startup_waits_total counter\n");
        output.push_str(&format!(
            "heliosdb_proxy_startup_waits_total {}\n",
            metrics.startup_waits
        ));

        output.push_str(
            "# HELP heliosdb_proxy_startup_wait_timeouts_total Startup waits that expired without an eligible node (refused with 08006)\n",
        );
        output.push_str("# TYPE heliosdb_proxy_startup_wait_timeouts_total counter\n");
        output.push_str(&format!(
            "heliosdb_proxy_startup_wait_timeouts_total {}\n",
            metrics.startup_wait_timeouts
        ));

        output.push_str(
            "# HELP heliosdb_proxy_backend_capacity_waits_total Backend connections refused at max_connections (53300) and retried after freeing an idle pooled connection\n",
        );
        output.push_str("# TYPE heliosdb_proxy_backend_capacity_waits_total counter\n");
        output.push_str(&format!(
            "heliosdb_proxy_backend_capacity_waits_total {}\n",
            metrics.backend_capacity_waits
        ));

        output.push_str(
            "# HELP heliosdb_proxy_backend_capacity_refusals_total Connections refused with 53300 after the backend stayed at max_connections for the whole acquire timeout\n",
        );
        output.push_str("# TYPE heliosdb_proxy_backend_capacity_refusals_total counter\n");
        output.push_str(&format!(
            "heliosdb_proxy_backend_capacity_refusals_total {}\n",
            metrics.backend_capacity_refusals
        ));

        output.push_str(
            "# HELP heliosdb_proxy_reads_offloaded_total Requests served by a standby under [load_balancer] standby_reads\n",
        );
        output.push_str("# TYPE heliosdb_proxy_reads_offloaded_total counter\n");
        output.push_str(&format!(
            "heliosdb_proxy_reads_offloaded_total {}\n",
            metrics.reads_offloaded
        ));
        output.push_str(
            "# HELP heliosdb_proxy_branch_moves_total Sessions moved to another branch database by a branch= routing hint or a route plugin's branch answer\n",
        );
        output.push_str("# TYPE heliosdb_proxy_branch_moves_total counter\n");
        output.push_str(&format!(
            "heliosdb_proxy_branch_moves_total {}\n",
            metrics.branch_moves
        ));
        output.push_str(
            "# HELP heliosdb_proxy_cache_scope_proofs_total Backend settings proofs (SHOW ALL) taken for result-cache reads\n",
        );
        output.push_str("# TYPE heliosdb_proxy_cache_scope_proofs_total counter\n");
        output.push_str(&format!(
            "heliosdb_proxy_cache_scope_proofs_total {}\n",
            metrics.cache_scope_proofs
        ));
        output.push_str(
            "# HELP heliosdb_proxy_cache_scope_proofs_reused_total Result-cache reads that reused their connection's settings proof within [cache] proof_ttl_ms\n",
        );
        output.push_str("# TYPE heliosdb_proxy_cache_scope_proofs_reused_total counter\n");
        output.push_str(&format!(
            "heliosdb_proxy_cache_scope_proofs_reused_total {}\n",
            metrics.cache_scope_proofs_reused
        ));
        output.push_str(
            "# HELP heliosdb_proxy_read_mirror_failures_total Offloaded reads served by the primary because the standby connection could not be opened or could not take the session's settings\n",
        );
        output.push_str("# TYPE heliosdb_proxy_read_mirror_failures_total counter\n");
        output.push_str(&format!(
            "heliosdb_proxy_read_mirror_failures_total {}\n",
            metrics.read_mirror_failures
        ));

        output.push_str(
            "# HELP heliosdb_proxy_journal_committed_total Transactions the recovery journal recorded as committed (TR-07)\n",
        );
        output.push_str("# TYPE heliosdb_proxy_journal_committed_total counter\n");
        output.push_str(&format!(
            "heliosdb_proxy_journal_committed_total {}\n",
            metrics.journal_committed
        ));
        output.push_str(
            "# HELP heliosdb_proxy_journal_rolled_back_total Captured transactions the backend rolled back (TR-07)\n",
        );
        output.push_str("# TYPE heliosdb_proxy_journal_rolled_back_total counter\n");
        output.push_str(&format!(
            "heliosdb_proxy_journal_rolled_back_total {}\n",
            metrics.journal_rolled_back
        ));
        output.push_str(
            "# HELP heliosdb_proxy_journal_statements_total Statements appended to the recovery journal (TR-07)\n",
        );
        output.push_str("# TYPE heliosdb_proxy_journal_statements_total counter\n");
        output.push_str(&format!(
            "heliosdb_proxy_journal_statements_total {}\n",
            metrics.journal_statements
        ));

        // In-session Transaction Replay (tr_mode) counters.
        let tr = &metrics.tr;
        for (name, help, value) in [
            (
                "tr_failovers_total",
                "Sessions re-homed onto a replacement backend after a backend fault (tr_mode)",
                tr.failovers,
            ),
            (
                "tr_statements_reexecuted_total",
                "In-flight statements transparently re-executed after an in-session failover",
                tr.statements_reexecuted,
            ),
            (
                "tr_transactions_replayed_total",
                "Explicit transactions replayed on the new backend (tr_mode = transaction)",
                tr.transactions_replayed,
            ),
            (
                "tr_replay_failures_total",
                "Transaction replays that failed (client received SQLSTATE 40001)",
                tr.replay_failures,
            ),
            (
                "tr_unknown_outcome_errors_total",
                "SQLSTATE 08007 transaction_resolution_unknown errors returned to clients",
                tr.unknown_outcome_errors,
            ),
            (
                "tr_replay_cap_exceeded_total",
                "Transactions marked non-replayable by limits.tr_max_replay_statements/bytes",
                tr.replay_cap_exceeded,
            ),
            (
                "tr_session_set_cap_exceeded_total",
                "Sessions whose SET tracking stopped at limits.tr_max_session_set_statements",
                tr.session_set_cap_exceeded,
            ),
            (
                "tr_session_set_untracked_total",
                "Sessions whose settings changed in a way the proxy could not follow (reads kept home, failover refused)",
                tr.session_set_untracked,
            ),
            (
                "tr_commit_outcome_stamped_total",
                "Commit-outcome tokens inserted before plain COMMITs (commit_outcome.enabled)",
                tr.commit_outcome_stamped,
            ),
            (
                "tr_commit_outcome_resolved_committed_total",
                "In-flight COMMIT faults resolved as committed via commit-outcome token probe",
                tr.commit_outcome_resolved_committed,
            ),
            (
                "tr_commit_outcome_resolved_aborted_total",
                "In-flight COMMIT faults resolved as rolled back via commit-outcome token probe",
                tr.commit_outcome_resolved_aborted,
            ),
            (
                "tr_commit_outcome_replayed_total",
                "Confirmed-rolled-back COMMITs replayed and re-committed via commit-outcome token",
                tr.commit_outcome_replayed,
            ),
        ] {
            output.push_str(&format!("# HELP heliosdb_proxy_{name} {help}\n"));
            output.push_str(&format!("# TYPE heliosdb_proxy_{name} counter\n"));
            output.push_str(&format!("heliosdb_proxy_{name} {value}\n"));
        }

        output
    }

    /// Send HTTP response
    async fn send_response(
        writer: &mut tokio::net::tcp::WriteHalf<'_>,
        status: u16,
        status_text: &str,
        body: &str,
    ) -> Result<()> {
        let reason = if status_text.is_empty() {
            crate::http_util::reason_phrase(status)
        } else {
            status_text
        };
        let head = format!(
            "HTTP/1.1 {} {}\r\nContent-Type: text/plain\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
            status,
            reason,
            body.len(),
        );

        tokio::time::timeout(Self::ADMIN_WRITE_TIMEOUT, async {
            writer.write_all(head.as_bytes()).await?;
            if !body.is_empty() {
                writer.write_all(body.as_bytes()).await?;
            }
            Ok::<(), std::io::Error>(())
        })
        .await
        .map_err(|_| ProxyError::Network("Write timeout".to_string()))?
        .map_err(|e| ProxyError::Network(format!("Write error: {}", e)))?;

        Ok(())
    }

    /// Send JSON HTTP response
    async fn send_json_response<T: Serialize>(
        writer: &mut tokio::net::tcp::WriteHalf<'_>,
        status: u16,
        body: &T,
    ) -> Result<()> {
        let json = serde_json::to_string(body)
            .map_err(|e| ProxyError::Internal(format!("JSON error: {}", e)))?;

        let status_text = crate::http_util::reason_phrase(status);

        let head = format!(
            "HTTP/1.1 {} {}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
            status,
            status_text,
            json.len(),
        );

        tokio::time::timeout(Self::ADMIN_WRITE_TIMEOUT, async {
            writer.write_all(head.as_bytes()).await?;
            writer.write_all(json.as_bytes()).await
        })
        .await
        .map_err(|_| ProxyError::Network("Write timeout".to_string()))?
        .map_err(|e| ProxyError::Network(format!("Write error: {}", e)))?;

        Ok(())
    }

    /// Shutdown the admin server
    pub fn shutdown(&self) {
        let _ = self.shutdown_tx.send(());
    }
}

impl AdminState {
    /// Max concurrent `POST /api/replay` executions allowed across the admin API.
    pub const MAX_CONCURRENT_ADMIN_REPLAYS: usize = 4;

    /// Build a [`ConfigSnapshot`] from a [`ProxyConfig`].
    pub(crate) fn config_snapshot_from(config: &ProxyConfig) -> ConfigSnapshot {
        ConfigSnapshot {
            listen_address: config.listen_address.clone(),
            admin_address: config.admin_address.clone(),
            tr_enabled: config.tr_enabled,
            tr_mode: format!("{:?}", config.effective_tr_mode()),
            pool_min_connections: config.pool.min_connections,
            pool_max_connections: config.pool.max_connections,
            ignored_config_keys: config.ignored_keys.clone(),
            config_sha256: config.canonical_sha256(),
            nodes: config
                .nodes
                .iter()
                .map(|n| NodeSnapshot {
                    address: n.address().to_string(),
                    role: format!("{:?}", n.role),
                    weight: n.weight,
                    enabled: n.enabled,
                })
                .collect(),
        }
    }

    /// Synchronously build an [`AdminState`] pre-seeded with `config` (safe
    /// inside both synchronous and Tokio runtime contexts).
    pub(crate) fn from_initial_config(config: &ProxyConfig) -> Self {
        let mut state = Self::new();
        state.config_snapshot = RwLock::new(Self::config_snapshot_from(config));
        state.proxy_config = RwLock::new(Some(config.clone()));
        state.auth_token = RwLock::new(config.admin_token.clone());
        state
    }

    /// Synchronously build an [`AdminState`] pre-seeded with `config` and
    /// `session_policy` counters so `/metrics` and `/api/stats` immediately see
    /// live session and auth-proxy counters even before `spawn_admin_server`.
    pub(crate) fn from_initial_config_with_policy(
        config: &ProxyConfig,
        policy: Arc<crate::server::SessionPolicyCounters>,
    ) -> Self {
        let mut state = Self::from_initial_config(config);
        state.session_policy = RwLock::new(Some(policy));
        state
    }

    /// Create new admin state
    #[allow(deprecated)] // `pool_manager`, kept for 3.0 compatibility
    pub fn new() -> Self {
        Self {
            #[cfg(feature = "pool-modes")]
            pool_manager: RwLock::new(None),
            node_health: RwLock::new(HashMap::new()),
            metrics: RwLock::new(ServerMetricsSnapshot {
                connections_accepted: 0,
                connections_rejected: 0,
                connections_closed: 0,
                queries_processed: 0,
                bytes_received: 0,
                bytes_sent: 0,
                failovers: 0,
                cache_capture_oversize: 0,
                cache_excluded: 0,
                rate_limit_concurrency_refused: 0,
                cache_catalog_skipped: 0,
                cache_time_travel_skipped: 0,
                cache_ambiguous_skipped: 0,
                admission_waited: 0,
                admission_timeouts: 0,
                admission_queue_depth: 0,
                reconnect_attempts: 0,
                startup_waits: 0,
                startup_wait_timeouts: 0,
                backend_capacity_waits: 0,
                backend_capacity_refusals: 0,
                reads_offloaded: 0,
                branch_moves: 0,
                cache_scope_proofs: 0,
                cache_scope_proofs_reused: 0,
                read_mirror_failures: 0,
                journal_committed: 0,
                journal_rolled_back: 0,
                journal_statements: 0,
                tr: Default::default(),
            }),
            session_policy: RwLock::new(None),
            active_sessions: RwLock::new(0),
            config_snapshot: RwLock::new(ConfigSnapshot {
                ignored_config_keys: Vec::new(),
                config_sha256: String::new(),
                listen_address: String::new(),
                admin_address: String::new(),
                tr_enabled: false,
                tr_mode: String::new(),
                pool_min_connections: 0,
                pool_max_connections: 0,
                nodes: Vec::new(),
            }),
            proxy_config: RwLock::new(None),
            read_lb_counter: AtomicUsize::new(0),
            commands: RwLock::new(HashMap::new()),
            #[cfg(feature = "circuit-breaker")]
            circuit_breaker: RwLock::new(None),
            #[cfg(feature = "rate-limiting")]
            rate_limiter: RwLock::new(None),
            replay_engine: RwLock::new(None),
            replay_semaphore: tokio::sync::Semaphore::new(Self::MAX_CONCURRENT_ADMIN_REPLAYS),
            primary_tracker: RwLock::new(None),
            routing: RwLock::new(None),
            switchover: RwLock::new(None),
            planned_move_barrier: RwLock::new(None),
            manual_switchover_ticket: parking_lot::Mutex::new(None),
            batch: RwLock::new(None),
            latency: RwLock::new(None),
            offload_refusal_counters: RwLock::new(None),
            tr_refusal_counters: RwLock::new(None),
            gateway_pools: RwLock::new(None),
            node_slots: RwLock::new(None),
            tenant_slots: RwLock::new(None),
            tenant_controls: RwLock::new(None),
            tenant_latency: RwLock::new(None),
            #[cfg(feature = "query-cache")]
            query_cache: RwLock::new(None),
            #[cfg(feature = "query-cache")]
            mcp_cache: RwLock::new(None),
            #[cfg(feature = "schema-routing")]
            schema_routing: RwLock::new(None),
            promoter: RwLock::new(None),
            #[cfg(feature = "wasm-plugins")]
            plugin_manager: RwLock::new(None),
            chaos_overrides: RwLock::new(HashMap::new()),
            node_control: RwLock::new(None),
            #[cfg(feature = "anomaly-detection")]
            anomaly_detector: RwLock::new(None),
            #[cfg(feature = "query-analytics")]
            analytics: RwLock::new(None),
            #[cfg(feature = "edge-proxy")]
            edge_cache: RwLock::new(None),
            #[cfg(feature = "edge-proxy")]
            edge_registry: RwLock::new(None),
            auth_token: RwLock::new(None),
            migration: RwLock::new(None),
            branch: RwLock::new(None),
            route_explainer: RwLock::new(None),
            #[cfg(feature = "pool-modes")]
            backend_pool: RwLock::new(None),
            upgrade_orchestrator: RwLock::new(None),
            cutover: RwLock::new(None),
            fleet: RwLock::new(None),
            sharding: RwLock::new(None),
            drain_control: RwLock::new(None),
            reload_control: RwLock::new(None),
            tune_control: RwLock::new(None),
            config_path: RwLock::new(None),
            db_vitals_cache: db_vitals::DbVitalsCache::new(),
            tune_history: tune::TuneHistory::new(),
            started_at: std::time::Instant::now(),
            runtime_info: RwLock::new(None),
        }
    }

    /// Attach the intelligent sharding runtime (`PX-W09`).
    pub async fn with_sharding(&self, sharding: Option<Arc<crate::sharding::ShardRuntime>>) {
        *self.sharding.write().await = sharding;
    }

    /// Attach the multi-proxy fleet coordinator (`PX-H01`).
    pub async fn with_fleet(&self, fleet: Arc<crate::fleet::FleetCoordinator>) {
        *self.fleet.write().await = Some(fleet);
    }

    /// Attach the drain callback (`POST /api/admin/{drain,undrain}`).
    pub async fn with_drain_control(&self, cb: DrainControlFn) {
        *self.drain_control.write().await = Some(cb);
    }

    /// Attach the config reload callback (`POST /api/admin/reload`).
    pub async fn with_reload_control(&self, cb: ReloadControlFn) {
        *self.reload_control.write().await = Some(cb);
    }

    /// Attach the live hot-tune callback (`POST /api/admin/tune`).
    pub async fn with_tune_control(&self, cb: TuneControlFn) {
        *self.tune_control.write().await = Some(cb);
    }

    /// Attach the config file path for optional `persist = true` live tuning.
    pub async fn with_config_path(&self, path: Option<std::path::PathBuf>) {
        *self.config_path.write().await = path;
    }

    /// Set the admin Bearer token (wired by the server at startup).
    pub async fn with_auth_token(&self, token: Option<String>) {
        *self.auth_token.write().await = token;
    }

    /// Attach traffic-mirror info so `/api/migration/status` can report it.
    pub async fn with_migration(&self, info: MigrationInfo) {
        *self.migration.write().await = Some(info);
    }

    /// Attach branch-database config so `/api/branch` can provision.
    pub async fn with_branch(&self, cfg: crate::config::BranchConfig) {
        *self.branch.write().await = Some(cfg);
    }

    /// Attach the data-path idle backend pool so `/pools` and `/api/stats`
    /// report its connections and counters. Wired by the server at startup
    /// in transaction and statement pooling modes.
    #[cfg(feature = "pool-modes")]
    /// Before 3.1 this attached the connection pool manager `GET /pools`
    /// reported; that manager served no session. Kept for compatibility: it
    /// is stored and nothing reads it.
    #[cfg(feature = "pool-modes")]
    #[deprecated(
        since = "3.1.0",
        note = "unused; `GET /pools` reports the data-path pool"
    )]
    #[allow(deprecated)]
    pub async fn with_pool_manager(&self, manager: Arc<crate::pool::ConnectionPoolManager>) {
        *self.pool_manager.write().await = Some(manager);
    }

    #[cfg(feature = "pool-modes")]
    pub async fn with_backend_pool(&self, pool: Arc<crate::pool::BackendIdlePool>) {
        *self.backend_pool.write().await = Some(pool);
    }

    /// Attach the automatic-promotion status so `/api/promotion` is live.
    pub async fn with_promoter(
        &self,
        status: Arc<parking_lot::Mutex<crate::auto_promote::PromoterStatus>>,
    ) {
        *self.promoter.write().await = Some(status);
    }

    /// Attach the circuit-breaker manager so `/api/circuit` reports live
    /// per-node circuit state. Wired by the server at startup.
    #[cfg(feature = "circuit-breaker")]
    pub async fn with_circuit_breaker(
        &self,
        manager: Arc<crate::circuit_breaker::CircuitBreakerManager>,
    ) {
        *self.circuit_breaker.write().await = Some(manager);
    }

    /// Attach the rate limiter so `/api/rate_limit`, `/api/stats`, and
    /// `/metrics/prometheus` report live bucket and decision counters.
    #[cfg(feature = "rate-limiting")]
    pub async fn with_rate_limiter(&self, limiter: Arc<crate::rate_limit::RateLimiter>) {
        *self.rate_limiter.write().await = Some(limiter);
    }

    /// Attach an anomaly detector. Mirror of with_replay_engine /
    /// with_plugin_manager — wired by the server at startup.
    #[cfg(feature = "anomaly-detection")]
    pub async fn with_anomaly_detector(&self, detector: Arc<AnomalyDetector>) {
        *self.anomaly_detector.write().await = Some(detector);
    }

    /// Attach the query-analytics engine so `/api/analytics` can read it.
    #[cfg(feature = "query-analytics")]
    pub async fn with_analytics(&self, analytics: Arc<crate::analytics::QueryAnalytics>) {
        *self.analytics.write().await = Some(analytics);
    }

    /// Attach edge cache + registry. Server calls this once at
    /// startup; both Arcs are the same instances ServerState holds.
    #[cfg(feature = "edge-proxy")]
    pub async fn with_edge(&self, cache: Arc<EdgeCache>, registry: Arc<EdgeRegistry>) {
        *self.edge_cache.write().await = Some(cache);
        *self.edge_registry.write().await = Some(registry);
    }

    /// Attach a time-travel replay engine. Production startup calls
    /// this once with a `ReplayEngine` constructed from the proxy's
    /// shared `TransactionJournal` + a `BackendConfig` template; the
    /// `/api/replay` endpoint returns 503 until this is set.
    pub async fn with_replay_engine(&self, engine: Arc<ReplayEngine>) {
        *self.replay_engine.write().await = Some(engine);
    }

    /// Attach the daemon's authoritative primary tracker (H-01). Production
    /// startup calls this once so `/topology` reports the same leader the
    /// write path uses, including the authority epoch.
    pub async fn with_primary_tracker(&self, tracker: Arc<crate::primary_tracker::PrimaryTracker>) {
        *self.primary_tracker.write().await = Some(tracker);
    }

    /// Attach the upgrade orchestrator (`PX-W11`) so `/api/upgrade*` is live.
    pub async fn with_upgrade_orchestrator(
        &self,
        orchestrator: Arc<crate::upgrade_orchestrator::UpgradeOrchestrator>,
    ) {
        let orch_barrier = orchestrator.barrier().clone();
        *self.upgrade_orchestrator.write().await = Some(orchestrator);
        let mut barrier = self.planned_move_barrier.write().await;
        if barrier.is_none() {
            *self.switchover.write().await = Some(orch_barrier.gate().clone());
            *barrier = Some(orch_barrier);
        }
    }

    /// Attach the proxy's live `cutover` switch so completed upgrades promote routing.
    pub async fn with_cutover(&self, cutover: CutoverSwitch) {
        *self.cutover.write().await = Some(cutover);
    }

    /// Attach the daemon's routing view (H-01 step 3), so `/topology`
    /// reports the snapshot the data path routes by.
    pub async fn with_routing_view(&self, routing: Arc<crate::routing_snapshot::RoutingView>) {
        *self.routing.write().await = Some(routing);
    }

    /// Attach the switchover hold gate (`PX-W05`).
    pub async fn with_switchover(&self, gate: Arc<crate::switchover_buffer::SwitchoverBuffer>) {
        *self.switchover.write().await = Some(gate.clone());
        let mut barrier = self.planned_move_barrier.write().await;
        if barrier
            .as_ref()
            .is_none_or(|b| !Arc::ptr_eq(b.gate(), &gate))
        {
            *barrier = Some(crate::upgrade_orchestrator::PlannedMoveBarrier::new(gate));
        }
    }

    /// Attach the shared planned primary-move barrier unifying switchover,
    /// migration cutover, and upgrade cutover holds.
    pub async fn with_planned_move_barrier(
        &self,
        barrier: crate::upgrade_orchestrator::PlannedMoveBarrier,
    ) {
        *self.switchover.write().await = Some(barrier.gate().clone());
        *self.planned_move_barrier.write().await = Some(barrier);
    }

    /// Attach the INSERT coalescer (`PX-W05`).
    pub async fn with_batch(&self, coalescer: Arc<crate::batch::Coalescer>) {
        *self.batch.write().await = Some(coalescer);
    }

    /// Attach schema routing (`[schema_routing] enabled`).
    #[cfg(feature = "schema-routing")]
    pub async fn with_schema_routing(
        &self,
        service: Arc<crate::schema_routing::SchemaRoutingService>,
    ) {
        *self.schema_routing.write().await = Some(service);
    }

    pub(crate) async fn with_session_policy(
        &self,
        counters: Arc<crate::server::SessionPolicyCounters>,
    ) {
        *self.session_policy.write().await = Some(counters);
    }

    /// Attach the daemon's latency histograms (P-03).
    pub async fn with_latency(&self, latency: Arc<crate::metrics_hist::ProxyLatency>) {
        *self.latency.write().await = Some(latency);
    }

    /// Attach per-tenant runtime cache-tier controls (`SUP-113`).
    pub async fn with_tenant_controls(
        &self,
        controls: Arc<crate::tenant_controls::TenantRuntimeControls>,
    ) {
        *self.tenant_controls.write().await = Some(controls);
    }

    /// Attach per-tenant statement latency histograms (`SUP-115`).
    pub async fn with_tenant_latency(&self, latency: Arc<crate::metrics_hist::TenantLatency>) {
        *self.tenant_latency.write().await = Some(latency);
    }

    /// Attach per-reason standby offload and TR refusal counters (Row 34).
    pub(crate) async fn with_refusal_counters(
        &self,
        offload: Arc<crate::server::OffloadRefusalCounters>,
        tr: Arc<crate::server::TrRefusalCounters>,
    ) {
        *self.offload_refusal_counters.write().await = Some(offload);
        *self.tr_refusal_counters.write().await = Some(tr);
    }

    /// Attach the per-node connection caps so `/metrics` reports them (H-05).
    pub async fn with_node_slots(&self, slots: Arc<crate::node_slots::NodeSlots>) {
        *self.node_slots.write().await = Some(slots);
    }

    /// Attach the server's node-eligibility control so the node and chaos
    /// endpoints reach health and routing. Wired by the daemon at startup.
    pub async fn with_node_control(&self, control: Arc<dyn NodeControl>) {
        *self.node_control.write().await = Some(control);
    }

    /// Attach the daemon's `EXPLAIN (HELIOS)` route/cache/policy explainer (`D3`).
    pub async fn with_route_explainer(
        &self,
        explainer: Arc<dyn crate::server::explain_helios::RouteExplainer>,
    ) {
        *self.route_explainer.write().await = Some(explainer);
    }

    /// Attach the per-tenant client caps (H-05) so `/metrics` reports them.
    pub async fn with_tenant_slots(&self, slots: Arc<crate::tenant_slots::TenantSlots>) {
        *self.tenant_slots.write().await = Some(slots);
    }

    /// Attach the gateway idle pools so `/metrics` reports their counters.
    pub async fn with_gateway_pools(&self, pools: Arc<crate::gateway_pool::GatewayPools>) {
        *self.gateway_pools.write().await = Some(pools);
    }

    /// Attach the query-result cache so `/metrics` reports its counters (P-03).
    #[cfg(feature = "query-cache")]
    pub async fn with_query_cache(&self, cache: Arc<crate::cache::QueryCache>) {
        *self.query_cache.write().await = Some(cache);
    }

    /// Attach the MCP tool-result cache (`/metrics`, `/api/mcp/cache`).
    #[cfg(feature = "query-cache")]
    pub async fn with_mcp_cache(&self, cache: Arc<crate::mcp_cache::McpToolCache>) {
        *self.mcp_cache.write().await = Some(cache);
    }

    /// Attach a WASM plugin manager. Production startup calls this
    /// once with the same Arc held by ProxyServer; the `/plugins`
    /// endpoint returns 503 until set.
    #[cfg(feature = "wasm-plugins")]
    pub async fn with_plugin_manager(&self, manager: Arc<PluginManager>) {
        *self.plugin_manager.write().await = Some(manager);
    }

    /// Set the proxy configuration for SQL routing
    pub async fn set_proxy_config(&self, config: ProxyConfig) {
        let mut proxy_config = self.proxy_config.write().await;
        *proxy_config = Some(config);
    }

    /// Record live runtime execution metadata for `GET /api/runtime`.
    pub async fn with_runtime_info(&self, info: crate::runtime::RuntimeInfoState) {
        *self.runtime_info.write().await = Some(info);
    }

    /// Register a command handler
    pub async fn register_command<F>(&self, name: &str, handler: F)
    where
        F: Fn(&[&str]) -> Result<String> + Send + Sync + 'static,
    {
        let mut commands = self.commands.write().await;
        commands.insert(name.to_string(), Arc::new(handler));
    }

    /// Execute a command
    pub async fn execute_command(&self, name: &str, args: &[&str]) -> Result<String> {
        let commands = self.commands.read().await;
        match commands.get(name) {
            Some(handler) => handler(args),
            None => Err(ProxyError::Internal(format!("Unknown command: {}", name))),
        }
    }
}

impl Default for AdminState {
    fn default() -> Self {
        Self::new()
    }
}

// Request and Response types

/// SQL execution request
#[derive(Debug, Deserialize)]
struct SqlRequest {
    /// SQL query to execute
    query: String,
}

/// SQL execution response
#[derive(Debug, Serialize)]
struct SqlResponse {
    /// Query type (read/write)
    query_type: String,
    /// Node the query was routed to
    routed_to: String,
    /// Role of the target node
    node_role: String,
    /// Query result from backend
    result: serde_json::Value,
}

#[derive(Serialize)]
struct HealthResponse {
    status: &'static str,
    /// How many unknown keys the loaded config carried (see `/config`).
    ignored_config_keys: usize,
}

#[derive(Serialize)]
struct ReadinessResponse {
    ready: bool,
    message: &'static str,
}

#[derive(Serialize)]
struct LivenessResponse {
    alive: bool,
}

#[derive(Serialize)]
struct ErrorResponse {
    error: String,
}

#[derive(Serialize)]
struct MetricsResponse {
    connections_accepted: u64,
    connections_rejected: u64,
    connections_closed: u64,
    connections_active: u64,
    queries_processed: u64,
    bytes_received: u64,
    bytes_sent: u64,
    failovers: u64,
    /// Cacheable reads whose response outgrew
    /// `[cache] max_cacheable_response_bytes` and were therefore not cached.
    cache_capture_oversize: u64,
    /// Cacheable reads kept out of both result caches by
    /// `[cache] exclude_tables`.
    cache_excluded: u64,
    /// Requests refused (53400) at their rate-limit bucket's
    /// `[rate_limit] max_concurrent` in-flight cap.
    rate_limit_concurrency_refused: u64,
    /// Cacheable reads kept out of every result cache tier because they may
    /// name a system catalog relation (`pg_*`, `information_schema`).
    cache_catalog_skipped: u64,
    /// Cacheable reads kept out of every result cache tier because a comment
    /// holds `AS OF` / `VERSIONS BETWEEN`.
    cache_time_travel_skipped: u64,
    /// Cacheable reads kept out of every result cache tier because their
    /// text is backend-ambiguous.
    cache_ambiguous_skipped: u64,
    /// In-session Transaction Replay (`tr_mode`): sessions re-homed onto a
    /// replacement backend after a backend fault.
    tr_failovers_total: u64,
    /// In-flight statements transparently re-executed after a failover.
    tr_statements_reexecuted_total: u64,
    /// Explicit transactions replayed on the new backend (`transaction` mode).
    tr_transactions_replayed_total: u64,
    /// Transaction replays that failed (client received SQLSTATE 40001).
    tr_replay_failures_total: u64,
    /// SQLSTATE 08007 `transaction_resolution_unknown` errors returned.
    tr_unknown_outcome_errors_total: u64,
    /// Transactions marked non-replayable by `[limits] tr_max_replay_*`.
    tr_replay_cap_exceeded_total: u64,
    /// Sessions whose SET tracking hit `[limits] tr_max_session_set_statements`.
    tr_session_set_cap_exceeded_total: u64,
    /// Sessions whose settings changed in a way the proxy could not follow.
    tr_session_set_untracked_total: u64,
    /// Commit-outcome tokens inserted before plain `COMMIT`s.
    tr_commit_outcome_stamped_total: u64,
    /// In-flight `COMMIT` faults resolved as committed via token probe.
    tr_commit_outcome_resolved_committed_total: u64,
    /// In-flight `COMMIT` faults resolved as rolled back via token probe.
    tr_commit_outcome_resolved_aborted_total: u64,
    /// Confirmed-rolled-back `COMMIT`s replayed and re-committed.
    tr_commit_outcome_replayed_total: u64,
    /// TR-07 recovery journal: transactions recorded as committed.
    /// Client startups that waited for an eligible healthy node.
    startup_waits_total: u64,
    /// Startup waits that expired (refused with 08006).
    startup_wait_timeouts_total: u64,
    journal_committed_total: u64,
    /// TR-07 recovery journal: captured transactions the backend rolled back.
    journal_rolled_back_total: u64,
    /// TR-07 recovery journal: statements appended.
    journal_statements_total: u64,
}

impl From<ServerMetricsSnapshot> for MetricsResponse {
    fn from(m: ServerMetricsSnapshot) -> Self {
        Self {
            connections_accepted: m.connections_accepted,
            connections_rejected: m.connections_rejected,
            connections_closed: m.connections_closed,
            connections_active: m.connections_accepted.saturating_sub(m.connections_closed),
            queries_processed: m.queries_processed,
            bytes_received: m.bytes_received,
            bytes_sent: m.bytes_sent,
            failovers: m.failovers,
            cache_capture_oversize: m.cache_capture_oversize,
            cache_excluded: m.cache_excluded,
            rate_limit_concurrency_refused: m.rate_limit_concurrency_refused,
            cache_catalog_skipped: m.cache_catalog_skipped,
            cache_time_travel_skipped: m.cache_time_travel_skipped,
            cache_ambiguous_skipped: m.cache_ambiguous_skipped,
            tr_failovers_total: m.tr.failovers,
            tr_statements_reexecuted_total: m.tr.statements_reexecuted,
            tr_transactions_replayed_total: m.tr.transactions_replayed,
            tr_replay_failures_total: m.tr.replay_failures,
            tr_unknown_outcome_errors_total: m.tr.unknown_outcome_errors,
            tr_replay_cap_exceeded_total: m.tr.replay_cap_exceeded,
            tr_session_set_cap_exceeded_total: m.tr.session_set_cap_exceeded,
            tr_session_set_untracked_total: m.tr.session_set_untracked,
            tr_commit_outcome_stamped_total: m.tr.commit_outcome_stamped,
            tr_commit_outcome_resolved_committed_total: m.tr.commit_outcome_resolved_committed,
            tr_commit_outcome_resolved_aborted_total: m.tr.commit_outcome_resolved_aborted,
            tr_commit_outcome_replayed_total: m.tr.commit_outcome_replayed,
            startup_waits_total: m.startup_waits,
            startup_wait_timeouts_total: m.startup_wait_timeouts,
            journal_committed_total: m.journal_committed,
            journal_rolled_back_total: m.journal_rolled_back,
            journal_statements_total: m.journal_statements,
        }
    }
}

#[derive(Serialize)]
struct NodeHealthResponse {
    address: String,
    healthy: bool,
    last_check: String,
    failure_count: u32,
    last_error: Option<String>,
    latency_ms: f64,
    replication_lag_bytes: Option<u64>,
    /// When the lag byte count was sampled (H-04); `None` when unknown.
    #[serde(skip_serializing_if = "Option::is_none")]
    lag_sampled_at: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    primary_lsn: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    replay_lsn: Option<String>,
    /// The operator override holding the node out of routing, if any
    /// (`kind`: `disabled` | `force_unhealthy`, `since`, `note`).
    #[serde(rename = "override", skip_serializing_if = "Option::is_none")]
    override_: Option<NodeOverride>,
}

impl NodeHealthResponse {
    fn with_override(mut self, overrides: &HashMap<String, NodeOverride>) -> Self {
        self.override_ = overrides.get(&self.address).cloned();
        self
    }
}

impl From<NodeHealth> for NodeHealthResponse {
    fn from(h: NodeHealth) -> Self {
        Self {
            address: h.address,
            healthy: h.healthy,
            last_check: h.last_check.to_rfc3339(),
            failure_count: h.failure_count,
            last_error: h.last_error,
            latency_ms: h.latency_ms,
            replication_lag_bytes: h.replication_lag_bytes,
            lag_sampled_at: h.lag_sampled_at.map(|t| t.to_rfc3339()),
            primary_lsn: h.primary_lsn.map(crate::lsn::format_lsn),
            replay_lsn: h.replay_lsn.map(crate::lsn::format_lsn),
            override_: None,
        }
    }
}

#[derive(Serialize)]
struct SessionsResponse {
    active_sessions: u64,
}

/// JSON body for `POST /api/edge/register`.
#[cfg(feature = "edge-proxy")]
#[derive(Debug, Deserialize)]
struct EdgeRegisterBody {
    edge_id: String,
    region: String,
    base_url: String,
}

/// JSON body for `POST /api/edge/invalidate`. `up_to_version` is
/// optional — when None, the cache mints the next version stamp
/// (effectively "drop everything matching `tables`").
#[cfg(feature = "edge-proxy")]
#[derive(Debug, Deserialize)]
struct EdgeInvalidateBody {
    #[serde(default)]
    tables: Vec<String>,
    #[serde(default)]
    up_to_version: Option<u64>,
}

/// Parse `?limit=N` from a path. Returns clamped value, or `default`
/// when the param is missing / unparseable.
///
/// Shared by the `/anomalies` (`anomaly-detection`) and `/api/analytics`
/// (`query-analytics`) handlers, so it must compile whenever *either* feature
/// is enabled — not just `anomaly-detection`.
#[cfg(any(feature = "anomaly-detection", feature = "query-analytics"))]
fn parse_limit_query(path: &str, default: usize, max: usize) -> usize {
    let q = match path.find('?') {
        Some(i) => &path[i + 1..],
        None => return default,
    };
    for kv in q.split('&') {
        let mut it = kv.splitn(2, '=');
        if let (Some(k), Some(v)) = (it.next(), it.next()) {
            if k == "limit" {
                if let Ok(n) = v.parse::<usize>() {
                    return n.min(max);
                }
            }
        }
    }
    default
}

/// Decode `%XX` percent-escapes in a query-string value. Invalid or
/// truncated escapes pass through literally (lenient — the decoded
/// value feeds an identifier/URL echo, not a security decision). `+`
/// is NOT decoded to space: subscribers send RFC 3986 percent-encoded
/// values, not `application/x-www-form-urlencoded`.
fn percent_decode(s: &str) -> String {
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            let hi = (bytes[i + 1] as char).to_digit(16);
            let lo = (bytes[i + 2] as char).to_digit(16);
            if let (Some(hi), Some(lo)) = (hi, lo) {
                out.push(((hi as u8) << 4) | lo as u8);
                i += 3;
                continue;
            }
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

/// Parse a URL query string (`?k=v&k2=v2`) into a map, percent-decoding
/// the values. Keys without a `=` are ignored. Used by `/metrics/prometheus`
/// (`?format=json`), the edge SSE subscribe route, and `/admin/kv` (`?prefix=`).
fn parse_query_params(path: &str) -> HashMap<String, String> {
    let mut out = HashMap::new();
    let q = match path.find('?') {
        Some(i) => &path[i + 1..],
        None => return out,
    };
    for kv in q.split('&') {
        let mut it = kv.splitn(2, '=');
        if let (Some(k), Some(v)) = (it.next(), it.next()) {
            if !k.is_empty() {
                out.insert(k.to_string(), percent_decode(v));
            }
        }
    }
    out
}

/// JSON body for `POST /api/shadow`.
#[derive(Debug, Deserialize)]
struct ShadowRequestBody {
    /// SQL to execute on both sides.
    sql: String,
    /// Optional text-format parameters interpolated into `sql`. None
    /// or empty list runs as a simple_query.
    #[serde(default)]
    params: Option<Vec<String>>,

    /// Source backend (the side whose result the application would
    /// see in production).
    source_host: String,
    source_port: u16,
    #[serde(default)]
    source_user: Option<String>,
    #[serde(default)]
    source_password: Option<String>,
    #[serde(default)]
    source_database: Option<String>,

    /// Shadow backend (the side being validated — typically a
    /// new-version replica or post-migration schema).
    shadow_host: String,
    shadow_port: u16,
    #[serde(default)]
    shadow_user: Option<String>,
    #[serde(default)]
    shadow_password: Option<String>,
    #[serde(default)]
    shadow_database: Option<String>,

    /// Comparison budget: maximum rows on either side before the run is
    /// reported `budget_exceeded` and is not certified clean (O-03).
    /// Default 10000.
    #[serde(default = "default_shadow_max_rows")]
    max_rows: usize,
    /// Comparison budget: maximum total text bytes across a result's rows
    /// before the run is reported `budget_exceeded`. Default 16 MiB.
    #[serde(default = "default_shadow_max_bytes")]
    max_bytes: usize,
}

fn default_shadow_max_rows() -> usize {
    10_000
}

fn default_shadow_max_bytes() -> usize {
    16 * 1024 * 1024
}

/// Chaos actions the proxy supports today. Forward-compatible —
/// unknown actions deserialise as an error.
///
/// Wire shape: `{"action":"force_unhealthy","target_node":"..."}`.
#[derive(Debug, Deserialize)]
#[serde(tag = "action", rename_all = "snake_case")]
enum ChaosAction {
    /// Mark a node unhealthy until restored (or until reset is
    /// called). Triggers the failover path the same way a real
    /// health-check failure would.
    ForceUnhealthy { target_node: String },
    /// Mark a previously-overridden node healthy again.
    Restore { target_node: String },
    /// Reset every chaos override in one call. Idempotent.
    Reset,
}

/// JSON entry returned by `GET /plugins`. Built in admin.rs so the
/// plugins module doesn't need a serde dep.
#[cfg(feature = "wasm-plugins")]
#[derive(Serialize)]
struct PluginListEntry {
    name: String,
    version: String,
    description: String,
    /// The file it was loaded from.
    path: String,
    /// SHA-256 of the loaded module.
    sha256: String,
    /// Hook export names (`pre_query`, `post_query`, `route`, ...).
    hooks: Vec<String>,
    /// `Loading` | `Running` | `Paused` | `Error(...)` | `Unloading`.
    state: String,
    invocations: u64,
    errors: u64,
}

/// JSON body for `POST /api/replay`.
#[derive(Debug, Deserialize)]
struct ReplayRequestBody {
    /// RFC 3339 inclusive window start.
    from: DateTime<Utc>,
    /// RFC 3339 inclusive window end.
    to: DateTime<Utc>,
    /// Target backend host (typically a staging DB).
    target_host: String,
    /// Target backend port.
    target_port: u16,
    /// Requested replay semantics. Omitted or `"time_window"` runs the
    /// best-effort window replay (journaled statement text in timestamp
    /// order, continues past failures). `"committed_history"` replays the
    /// committed transactions whose commit fell in the window, in commit
    /// order, one transaction at a time on one connection, stopping at the
    /// first failure (TR-07). Any other value is a `400`.
    #[serde(default)]
    mode: Option<String>,
    /// `committed_history` only: resume after this commit sequence (the
    /// `last_commit_seq` of a previous partial run). Default `0`.
    #[serde(default)]
    after_commit_seq: u64,
    /// Optional credential overrides — when omitted, the engine uses
    /// the template values set at server startup. Production callers
    /// targeting a separate staging DB pass these explicitly so the
    /// proxy doesn't need to hold staging credentials in its own
    /// config.
    #[serde(default)]
    target_user: Option<String>,
    #[serde(default)]
    target_password: Option<String>,
    #[serde(default)]
    target_database: Option<String>,
}

/// Joined view exposed at `/topology`. Field names use camelCase so
/// they map cleanly into the Kubernetes operator's CRD status
/// (`HeliosProxyStatus.currentPrimary`, etc).
#[derive(Serialize)]
struct TopologyResponse {
    #[serde(rename = "currentPrimary")]
    current_primary: Option<String>,
    #[serde(rename = "healthyNodes")]
    healthy_nodes: u32,
    #[serde(rename = "unhealthyNodes")]
    unhealthy_nodes: u32,
    #[serde(rename = "totalNodes")]
    total_nodes: u32,
    /// RFC 3339 timestamp (UTC, milliseconds) of the last time the published
    /// write leader moved from one node to another, also through a period
    /// without a leader. `None` when it has not moved since boot.
    #[serde(rename = "lastFailoverAt")]
    last_failover_at: Option<String>,
    /// H-01: present when an authoritative topology provider is attached.
    /// `address` is the provider's leader, `epoch` its authority generation
    /// (increments on every observed leader change), `confirmed` whether the
    /// tracker has confirmed it.
    #[serde(rename = "authoritative", skip_serializing_if = "Option::is_none")]
    authoritative: Option<AuthoritativeTopology>,
    /// H-01: provider polls that found more than one node claiming write
    /// authority (resolved by timeline or failed closed). Present whenever a
    /// topology provider is configured, also while there is no leader.
    #[serde(
        rename = "conflictingPrimariesTotal",
        skip_serializing_if = "Option::is_none"
    )]
    conflicting_primaries_total: Option<u64>,
    /// H-01 step 3: the routing snapshot the data path uses (write leader,
    /// read set, leader-change counters). Present when the daemon attached
    /// its routing view.
    #[serde(rename = "routing", skip_serializing_if = "Option::is_none")]
    routing: Option<RoutingTopology>,
    /// H-02: the provider's members (Patroni: role incl. `sync_standby`,
    /// state, lag), when the provider reports them.
    #[serde(rename = "members", skip_serializing_if = "Option::is_none")]
    members: Option<Vec<TopologyMemberJson>>,
    /// Distributed shard / engine metadata captured from `server_version` and `hdb_*` parameters.
    #[serde(rename = "shardNodes", skip_serializing_if = "Option::is_none")]
    shard_nodes: Option<std::collections::BTreeMap<String, crate::server::ShardNodeIdentity>>,
    /// Intelligent sharding topology summary when `[sharding]` is enabled (`PX-W09`).
    #[serde(rename = "sharding", skip_serializing_if = "Option::is_none")]
    sharding: Option<serde_json::Value>,
}

#[derive(Serialize)]
struct TopologyMemberJson {
    name: String,
    address: String,
    role: String,
    state: String,
    #[serde(rename = "lagBytes")]
    lag_bytes: Option<u64>,
}

#[derive(Serialize)]
struct RoutingTopology {
    /// Static topology: leader changes since boot. Provider: the tracker's
    /// authority epoch.
    epoch: u64,
    authoritative: bool,
    /// True when writes route across concurrent active writers.
    #[serde(rename = "multiWriter")]
    multi_writer: bool,
    /// The current write target; `null` while there is none (outage, or a
    /// provider whose authority lapsed).
    leader: Option<String>,
    /// Concurrent active writers when `multiWriter` is true.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    writers: Vec<RoutingReplica>,
    /// Milliseconds the provider leader stays a write target without a newer
    /// snapshot; absent for a static or non-expiring leader.
    #[serde(rename = "leaderValidMs", skip_serializing_if = "Option::is_none")]
    leader_valid_ms: Option<u64>,
    /// Nodes eligible for reads before circuit and lag filtering.
    replicas: Vec<RoutingReplica>,
    #[serde(rename = "ageMs")]
    age_ms: u64,
    /// Leader moves from one node to another since boot.
    #[serde(rename = "leaderChangesTotal")]
    leader_changes_total: u64,
    /// Idle pooled connections to a former leader closed on those moves.
    #[serde(rename = "evictedIdleTotal")]
    evicted_idle_total: u64,
}

#[derive(Serialize)]
struct RoutingReplica {
    address: String,
    weight: u32,
    #[serde(rename = "latencyMs")]
    latency_ms: f64,
    #[serde(rename = "lagBytes")]
    lag_bytes: Option<u64>,
}

#[derive(Serialize)]
struct AuthoritativeTopology {
    address: String,
    epoch: u64,
    /// The leader's database timeline, for a provider that reports it
    /// (Patroni).
    #[serde(skip_serializing_if = "Option::is_none")]
    timeline: Option<u64>,
    confirmed: bool,
    /// H-02: `false` once the authority lease has expired (the provider was
    /// not reached within `topology.lease_timeout_secs`).
    valid: bool,
    /// Milliseconds left on the authority lease; absent for expired or
    /// standalone (manual, non-expiring) authority.
    #[serde(rename = "leaseRemainingMs", skip_serializing_if = "Option::is_none")]
    lease_remaining_ms: Option<u64>,
}

#[derive(Serialize)]
struct PoolStatsResponse {
    node: String,
    /// Backend connections serving sessions now.
    active_connections: u64,
    /// Backend connections parked in the data-path pool now.
    idle_connections: u64,
    /// Sessions waiting for a slot on the node's cap now.
    pending_requests: u64,
    /// Backend connections opened to the node since startup.
    total_connections_created: u64,
    /// Backend connections to the node closed since startup.
    total_connections_closed: u64,
    /// The node's cap (`[[nodes]] max_connections`, else `[pool]
    /// max_connections`); `null` = unlimited.
    max_connections: Option<u64>,
}

#[derive(Serialize)]
struct VersionResponse {
    version: String,
    build_time: String,
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A map that no statement could be routed by is refused, as it is in the
    /// configuration file, and the one in use stays.
    #[tokio::test]
    async fn a_pushed_shard_map_is_checked() {
        let shard = |id: &str, slots| crate::config::ShardGroupConfig {
            id: id.into(),
            primary: "127.0.0.1:5431".into(),
            slot_ranges: vec![slots],
            ..Default::default()
        };
        let sharding = crate::sharding::ShardRuntime::new(crate::config::ShardingConfig {
            enabled: true,
            shards: vec![shard("s0", (0, 16383))],
            ..Default::default()
        });
        let sharding = Arc::new(sharding.unwrap());
        let state = Arc::new(AdminState::new());
        state.with_sharding(Some(Arc::clone(&sharding))).await;
        let two = [shard("s0", (0, 8191)), shard("s1", (8192, 16383))];
        let overlapping = [shard("s0", (0, 8191)), shard("s1", (8191, 16383))];
        for (map, status, shards) in [
            (serde_json::json!({ "shards": [] }), 400, 1),
            (serde_json::json!({ "shards": overlapping }), 400, 1),
            (serde_json::json!({ "tables": [{ "name": "" }] }), 400, 1),
            (serde_json::json!({ "shards": two }), 200, 2),
            (serde_json::json!({ "tables": [] }), 200, 2),
        ] {
            let body = map.to_string();
            let answer = AdminServer::handle_sharding_map_update(Some(&body), &state).await;
            let (code, answer) = answer.unwrap();
            assert_eq!(code, status, "{body}: {answer}");
            assert_eq!(sharding.map.snapshot().shards.len(), shards, "{body}");
        }
    }

    #[test]
    fn gateway_result_refusal_counter_is_labelled_by_gateway() {
        let mut out = String::new();
        AdminServer::push_gateway_result_refusals_prometheus(&mut out);
        assert!(out.contains("# TYPE heliosdb_proxy_gateway_results_refused_total counter\n"));
        assert!(out.contains("\nheliosdb_proxy_gateway_results_refused_total{gateway=\"http\"} "));
        assert!(
            out.contains("\nheliosdb_proxy_gateway_results_refused_total{gateway=\"graphql\"} ")
        );
    }

    #[test]
    fn mcp_truncation_counter_is_exported() {
        let mut out = String::new();
        AdminServer::push_mcp_prometheus(&mut out);
        assert!(out.contains("# TYPE heliosdb_proxy_mcp_results_truncated_total counter\n"));
        assert!(out.contains("\nheliosdb_proxy_mcp_results_truncated_total "));
        #[cfg(feature = "query-cache")]
        for gateway in ["http", "mcp", "graphql"] {
            assert!(
                out.contains(&format!(
                    "\nheliosdb_proxy_cache_gateway_write_invalidations_total{{gateway=\"{gateway}\"}} "
                )),
                "{out}"
            );
        }
    }

    #[test]
    fn tenant_slot_metrics_are_labelled_and_escaped() {
        let mut out = String::new();
        AdminServer::push_tenant_slots_prometheus(&mut out, &[]);
        assert!(out.is_empty(), "no capped tenant, no series");
        let stats = vec![crate::tenant_slots::TenantSlotStats {
            tenant: "a\"b\\c".into(),
            limit: 3,
            in_use: 2,
            waiting: 1,
            waits: 4,
            refusals: 5,
        }];
        AdminServer::push_tenant_slots_prometheus(&mut out, &stats);
        assert!(
            out.contains("heliosdb_proxy_tenant_clients{tenant=\"a\\\"b\\\\c\"} 2"),
            "{out}"
        );
        assert!(out.contains("# TYPE heliosdb_proxy_tenant_client_limit gauge"));
        assert!(out.contains("heliosdb_proxy_tenant_admission_queue_depth{tenant="));
        assert!(out.contains("} 5\n"), "{out}");
    }

    fn budget_row(
        tenant: &str,
        query_limit: usize,
        replay_limit: usize,
        journal_limit: usize,
    ) -> crate::tenant_slots::TenantBudgetStats {
        crate::tenant_slots::TenantBudgetStats {
            tenant: tenant.into(),
            query_limit,
            queries_active: 2,
            queries_idle: 1,
            queries_waiting: 3,
            queries_admitted: 40,
            query_waits: 5,
            query_refusals: 6,
            query_wait_cancels: 7,
            idle_permit_timeouts: 8,
            replay_byte_limit: replay_limit,
            replay_bytes: 900,
            replay_refusals: 9,
            journal_byte_limit: journal_limit,
            journal_bytes: 800,
            journal_refusals: 10,
        }
    }

    #[test]
    fn tenant_budget_metrics_are_labelled_and_split_by_budget() {
        let mut out = String::new();
        AdminServer::push_tenant_budgets_prometheus(&mut out, &[]);
        assert!(out.is_empty(), "no budget, no series");
        let names = |out: &str| {
            out.lines()
                .filter_map(|l| l.strip_prefix("# TYPE "))
                .map(|l| l.split(' ').next().unwrap().to_string())
                .collect::<Vec<_>>()
        };

        // A query-only tenant: exactly the nine active-query series.
        AdminServer::push_tenant_budgets_prometheus(&mut out, &[budget_row("a\"b\\c", 4, 0, 0)]);
        assert_eq!(
            names(&out),
            [
                "heliosdb_proxy_tenant_active_queries",
                "heliosdb_proxy_tenant_active_query_limit",
                "heliosdb_proxy_tenant_active_queries_idle",
                "heliosdb_proxy_tenant_query_queue_depth",
                "heliosdb_proxy_tenant_queries_admitted_total",
                "heliosdb_proxy_tenant_query_waits_total",
                "heliosdb_proxy_tenant_query_refusals_total",
                "heliosdb_proxy_tenant_query_wait_cancels_total",
                "heliosdb_proxy_tenant_idle_permit_timeouts_total",
            ]
        );
        assert!(
            out.contains("heliosdb_proxy_tenant_active_queries{tenant=\"a\\\"b\\\\c\"} 2\n"),
            "{out}"
        );
        assert!(out.contains("# TYPE heliosdb_proxy_tenant_active_query_limit gauge"));
        assert!(
            out.contains("heliosdb_proxy_tenant_active_query_limit{tenant=\"a\\\"b\\\\c\"} 4\n")
        );
        // The idle gauge's HELP names every reason a holder counts as idle.
        assert!(out.contains(
            "# HELP heliosdb_proxy_tenant_active_queries_idle Permit holders of the tenant idle \
             now (in a transaction, holding session-level advisory locks, or behind a \
             plugin-blocked Query that left an extended cycle open)\n"
        ));
        assert!(out.contains(
            "heliosdb_proxy_tenant_idle_permit_timeouts_total{tenant=\"a\\\"b\\\\c\"} 8\n"
        ));

        // A replay-only tenant: exactly the three replay series.
        let mut out = String::new();
        AdminServer::push_tenant_budgets_prometheus(&mut out, &[budget_row("r", 0, 1000, 0)]);
        assert_eq!(
            names(&out),
            [
                "heliosdb_proxy_tenant_replay_bytes",
                "heliosdb_proxy_tenant_replay_byte_limit",
                "heliosdb_proxy_tenant_replay_budget_refusals_total",
            ]
        );
        assert!(out.contains("heliosdb_proxy_tenant_replay_bytes{tenant=\"r\"} 900\n"));
        assert!(out.contains("# TYPE heliosdb_proxy_tenant_replay_budget_refusals_total counter"));

        let mut out = String::new();
        AdminServer::push_tenant_budgets_prometheus(&mut out, &[budget_row("j", 0, 0, 4096)]);
        assert_eq!(
            names(&out),
            [
                "heliosdb_proxy_tenant_journal_bytes",
                "heliosdb_proxy_tenant_journal_byte_limit",
                "heliosdb_proxy_tenant_journal_budget_refusals_total",
            ]
        );
        assert!(out.contains("heliosdb_proxy_tenant_journal_bytes{tenant=\"j\"} 800\n"));
        assert!(out.contains("heliosdb_proxy_tenant_journal_byte_limit{tenant=\"j\"} 4096\n"));

        // Mixed rows: each tenant only in the series its budget covers.
        let mut out = String::new();
        AdminServer::push_tenant_budgets_prometheus(
            &mut out,
            &[budget_row("q", 4, 0, 0), budget_row("r", 0, 1000, 0)],
        );
        assert_eq!(names(&out).len(), 12);
        assert!(!out.contains("heliosdb_proxy_tenant_replay_bytes{tenant=\"q\"}"));
        assert!(!out.contains("heliosdb_proxy_tenant_active_queries{tenant=\"r\"}"));
    }

    #[tokio::test]
    async fn metrics_json_carries_tenant_budgets_only_when_configured() {
        let state = Arc::new(AdminState::new());
        let mut config = crate::config::ProxyConfig::default();
        config.multi_tenancy.enabled = true;
        config.multi_tenancy.tenants = vec!["acme".into()];
        config.multi_tenancy.max_clients_per_tenant = 3;
        state
            .with_tenant_slots(Arc::new(crate::tenant_slots::TenantSlots::from_config(
                &config,
            )))
            .await;
        let (_, json) = AdminServer::route_request("GET", "/metrics", None, &state)
            .await
            .unwrap();
        assert_eq!(json["tenant_slots"][0]["tenant"], "acme");
        assert!(json.get("tenant_budgets").is_none(), "{json}");

        config.multi_tenancy.max_active_queries_per_tenant = 2;
        config.multi_tenancy.max_replay_bytes_per_tenant = 1000;
        config.multi_tenancy.max_journal_bytes_per_tenant = 4096;
        state
            .with_tenant_slots(Arc::new(crate::tenant_slots::TenantSlots::from_config(
                &config,
            )))
            .await;
        let (_, json) = AdminServer::route_request("GET", "/metrics", None, &state)
            .await
            .unwrap();
        let row = &json["tenant_budgets"][0];
        assert_eq!(row["tenant"], "acme");
        assert_eq!(row["query_limit"], 2);
        assert_eq!(row["replay_byte_limit"], 1000);
        assert_eq!(row["journal_byte_limit"], 4096);
        assert_eq!(row["queries_active"], 0);
        let (_, body) = AdminServer::route_request("GET", "/metrics/prometheus", None, &state)
            .await
            .unwrap();
        let text = body["text"].as_str().unwrap();
        assert!(text.contains("heliosdb_proxy_tenant_active_query_limit{tenant=\"acme\"} 2\n"));
        assert!(text.contains("heliosdb_proxy_tenant_replay_byte_limit{tenant=\"acme\"} 1000\n"));
    }

    /// W02 `GET /pools`: every node the proxy knows, from its node slots
    /// (in use and parked, waiting, opened and closed since startup, the
    /// cap) and the data-path pool (parked); `/metrics` and the Prometheus
    /// text carry the pool's counters.
    #[cfg(feature = "pool-modes")]
    #[tokio::test]
    async fn pools_report_every_node_from_its_slots_and_the_idle_pool() {
        let mut config = crate::config::ProxyConfig::default();
        config.add_node("a:5432", "primary").unwrap();
        config.add_node("b:5432", "standby").unwrap();
        config.nodes[0].max_connections = 4;
        let slots = Arc::new(crate::node_slots::NodeSlots::from_config(&config));
        let idle = Arc::new(crate::pool::BackendIdlePool::new(4, 16));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (parked, _peer) = tokio::join!(tokio::net::TcpStream::connect(addr), listener.accept());
        let in_use = slots.try_acquire("a:5432").expect("free");
        let closed = slots.try_acquire("a:5432").expect("free");
        drop(closed);
        assert!(idle.checkin_conn_capped(
            &crate::pool::pool_key("a:5432", "u", "d"),
            crate::pool::PooledConn {
                slot: slots.try_acquire("a:5432").expect("free"),
                ..crate::pool::PooledConn::fresh(parked.unwrap())
            },
            4,
        ));
        let state = Arc::new(AdminState::new());
        state.with_node_slots(Arc::clone(&slots)).await;
        state.with_backend_pool(Arc::clone(&idle)).await;
        let (status, json) = AdminServer::route_request("GET", "/pools", None, &state)
            .await
            .unwrap();
        assert_eq!(status, 200);
        assert_eq!(
            json,
            serde_json::json!([
                {
                    "node": "a:5432",
                    "active_connections": 1,
                    "idle_connections": 1,
                    "pending_requests": 0,
                    "total_connections_created": 3,
                    "total_connections_closed": 1,
                    "max_connections": 4
                },
                {
                    "node": "b:5432",
                    "active_connections": 0,
                    "idle_connections": 0,
                    "pending_requests": 0,
                    "total_connections_created": 0,
                    "total_connections_closed": 0,
                    "max_connections": null
                }
            ])
        );
        let (_, json) = AdminServer::route_request("GET", "/metrics", None, &state)
            .await
            .unwrap();
        assert_eq!(json["backend_pool"]["idle"], 1);
        assert_eq!(json["backend_pool"]["parked"], 1);
        assert_eq!(json["backend_pool"]["handed_over"], 0);
        let (_, body) = AdminServer::route_request("GET", "/metrics/prometheus", None, &state)
            .await
            .unwrap();
        let text = body["text"].as_str().unwrap();
        for line in [
            "heliosdb_proxy_pool_idle_connections 1\n",
            "# TYPE heliosdb_proxy_pool_lifetime_expired_total counter\n",
            "heliosdb_proxy_pool_acquire_timeouts_total 0\n",
            "heliosdb_proxy_pool_stale_lease_redials_total 0\n",
            "heliosdb_proxy_pool_topped_up_total 0\n",
            "heliosdb_proxy_pool_handed_over_total 0\n",
        ] {
            assert!(text.contains(line), "{line} missing from {text}");
        }
        drop(in_use);
        // Without node slots (nothing attached) the list is empty.
        let bare = Arc::new(AdminState::new());
        let (_, json) = AdminServer::route_request("GET", "/pools", None, &bare)
            .await
            .unwrap();
        assert_eq!(json, serde_json::json!([]));
    }

    /// W07: the per-tenant pool series, labelled and escaped like the other
    /// tenant series; a cap-less pool has no limit or in-use rows.
    #[test]
    fn tenant_pool_metrics_are_labelled() {
        let mut out = String::new();
        AdminServer::push_tenant_pools_prometheus(&mut out, &[]);
        assert!(out.is_empty());
        let row = |tenant: &str, limit: Option<usize>| crate::tenant_slots::TenantPoolStats {
            tenant: tenant.into(),
            limit,
            in_use: limit.map(|_| 1),
            waiting: 0,
            waits: 2,
            refusals: 1,
            dials: 5,
            checkouts: 7,
        };
        AdminServer::push_tenant_pools_prometheus(
            &mut out,
            &[row("a\"b", Some(3)), row("idle_only", None)],
        );
        for line in [
            "heliosdb_proxy_tenant_pool_limit{tenant=\"a\\\"b\"} 3\n",
            "heliosdb_proxy_tenant_pool_in_use{tenant=\"a\\\"b\"} 1\n",
            "heliosdb_proxy_tenant_pool_waits_total{tenant=\"idle_only\"} 2\n",
            "heliosdb_proxy_tenant_pool_refusals_total{tenant=\"idle_only\"} 1\n",
            "heliosdb_proxy_tenant_pool_dials_total{tenant=\"idle_only\"} 5\n",
            "heliosdb_proxy_tenant_pool_checkouts_total{tenant=\"idle_only\"} 7\n",
        ] {
            assert!(out.contains(line), "{line} missing from {out}");
        }
        assert!(!out.contains("heliosdb_proxy_tenant_pool_limit{tenant=\"idle_only\"}"));
    }

    #[test]
    fn reconnect_limit_metrics_carry_the_peak() {
        let mut out = String::new();
        AdminServer::push_reconnect_slots_prometheus(
            &mut out,
            &crate::node_slots::ReconnectStats {
                limit_per_node: 16,
                in_progress: 3,
                peak_per_node: 16,
                waits: 59,
                refusals: 0,
            },
        );
        for line in [
            "heliosdb_proxy_backend_reconnects_in_progress 3\n",
            "# TYPE heliosdb_proxy_backend_reconnects_peak gauge\n",
            "heliosdb_proxy_backend_reconnects_peak 16\n",
            "heliosdb_proxy_backend_reconnect_limit 16\n",
            "heliosdb_proxy_backend_reconnect_waits_total 59\n",
            "heliosdb_proxy_backend_reconnect_refusals_total 0\n",
        ] {
            assert!(out.contains(line), "{line} missing from {out}");
        }
    }

    #[tokio::test]
    async fn test_admin_state_creation() {
        let state = AdminState::new();
        let sessions = state.active_sessions.read().await;
        assert_eq!(*sessions, 0);
    }

    #[test]
    fn test_admin_authorized() {
        let h = |s: &str| vec!["GET /topology HTTP/1.1".to_string(), s.to_string()];
        assert!(AdminServer::admin_authorized(
            &h("Authorization: Bearer s3cret"),
            "s3cret"
        ));
        // case-insensitive header name, exact token
        assert!(AdminServer::admin_authorized(
            &h("authorization: Bearer s3cret"),
            "s3cret"
        ));
        // wrong token / wrong scheme / missing header all rejected
        assert!(!AdminServer::admin_authorized(
            &h("Authorization: Bearer nope"),
            "s3cret"
        ));
        assert!(!AdminServer::admin_authorized(
            &h("Authorization: Basic s3cret"),
            "s3cret"
        ));
        assert!(!AdminServer::admin_authorized(
            &["GET / HTTP/1.1".to_string()],
            "s3cret"
        ));
    }

    #[test]
    fn test_constant_time_eq_str() {
        assert!(constant_time_eq_str("abc", "abc"));
        assert!(!constant_time_eq_str("abc", "abd"));
        assert!(!constant_time_eq_str("abc", "abcd"));
    }

    #[tokio::test]
    async fn test_readiness_check_no_nodes() {
        let state = Arc::new(AdminState::new());
        let ready = AdminServer::check_readiness(&state).await;
        assert!(!ready);
    }

    #[tokio::test]
    async fn test_readiness_check_with_healthy_node() {
        let state = Arc::new(AdminState::new());
        state
            .config_snapshot
            .write()
            .await
            .nodes
            .push(NodeSnapshot {
                address: "localhost:5432".to_string(),
                role: "Primary".to_string(),
                weight: 100,
                enabled: true,
            });

        {
            let mut health = state.node_health.write().await;
            health.insert(
                "localhost:5432".to_string(),
                NodeHealth {
                    address: "localhost:5432".to_string(),
                    healthy: true,
                    last_check: chrono::Utc::now(),
                    failure_count: 0,
                    last_error: None,
                    latency_ms: 1.0,
                    replication_lag_bytes: None,
                    success_count: 0,
                    lag_sampled_at: None,
                    primary_lsn: None,
                    replay_lsn: None,
                    replay_lag_ms: None,
                },
            );
        }

        let ready = AdminServer::check_readiness(&state).await;
        assert!(ready);
    }

    #[tokio::test]
    async fn ignored_config_keys_are_reported_on_config_health_and_prometheus() {
        let state = Arc::new(AdminState::new());
        let (_, before) = AdminServer::route_request("GET", "/health", None, &state)
            .await
            .unwrap();
        assert_eq!(before["ignored_config_keys"], 0);
        state.config_snapshot.write().await.ignored_config_keys = vec![
            "pool_mode.validation_query".to_string(),
            "rate_limit.global_qps".to_string(),
        ];
        let (status, config) = AdminServer::route_request("GET", "/config", None, &state)
            .await
            .unwrap();
        assert_eq!(status, 200);
        assert_eq!(
            config["ignored_config_keys"],
            serde_json::json!(["pool_mode.validation_query", "rate_limit.global_qps"])
        );
        let (_, health) = AdminServer::route_request("GET", "/health", None, &state)
            .await
            .unwrap();
        assert_eq!(health["status"], "ok");
        assert_eq!(health["ignored_config_keys"], 2);
        let (_, body) = AdminServer::route_request("GET", "/metrics/prometheus", None, &state)
            .await
            .unwrap();
        let text = body["text"].as_str().unwrap();
        assert!(
            text.contains("# TYPE heliosdb_proxy_config_ignored_keys gauge"),
            "{text}"
        );
        assert!(
            text.contains("\nheliosdb_proxy_config_ignored_keys 2\n"),
            "{text}"
        );
    }

    #[tokio::test]
    async fn test_healthz_alias_matches_health() {
        let state = Arc::new(AdminState::new());
        let (status, body) = AdminServer::route_request("GET", "/health", None, &state)
            .await
            .unwrap();
        let (alias_status, alias_body) =
            AdminServer::route_request("GET", "/healthz", None, &state)
                .await
                .unwrap();
        assert_eq!(status, 200);
        assert_eq!(alias_status, 200);
        assert_eq!(body, alias_body);
        assert_eq!(
            alias_body,
            serde_json::json!({ "status": "ok", "ignored_config_keys": 0 })
        );
    }

    #[tokio::test]
    async fn test_livez_alias_matches_health_live() {
        let state = Arc::new(AdminState::new());
        let (status, body) = AdminServer::route_request("GET", "/health/live", None, &state)
            .await
            .unwrap();
        let (alias_status, alias_body) = AdminServer::route_request("GET", "/livez", None, &state)
            .await
            .unwrap();
        assert_eq!(status, 200);
        assert_eq!(alias_status, 200);
        assert_eq!(body, alias_body);
        assert_eq!(alias_body, serde_json::json!({ "alive": true }));
    }

    #[tokio::test]
    async fn test_readyz_alias_matches_health_ready() {
        // No nodes: both the slash-form and the z-suffixed alias report 503.
        let state = Arc::new(AdminState::new());
        let (status, body) = AdminServer::route_request("GET", "/health/ready", None, &state)
            .await
            .unwrap();
        let (alias_status, alias_body) = AdminServer::route_request("GET", "/readyz", None, &state)
            .await
            .unwrap();
        assert_eq!(status, 503);
        assert_eq!(alias_status, status);
        assert_eq!(body, alias_body);

        // One healthy primary node: both report 200 with identical bodies.
        state
            .config_snapshot
            .write()
            .await
            .nodes
            .push(NodeSnapshot {
                address: "localhost:5432".to_string(),
                role: "Primary".to_string(),
                weight: 100,
                enabled: true,
            });
        {
            let mut health = state.node_health.write().await;
            health.insert(
                "localhost:5432".to_string(),
                NodeHealth {
                    address: "localhost:5432".to_string(),
                    healthy: true,
                    last_check: chrono::Utc::now(),
                    failure_count: 0,
                    last_error: None,
                    latency_ms: 1.0,
                    replication_lag_bytes: None,
                    success_count: 0,
                    lag_sampled_at: None,
                    primary_lsn: None,
                    replay_lsn: None,
                    replay_lag_ms: None,
                },
            );
        }
        let (status, body) = AdminServer::route_request("GET", "/health/ready", None, &state)
            .await
            .unwrap();
        let (alias_status, alias_body) = AdminServer::route_request("GET", "/readyz", None, &state)
            .await
            .unwrap();
        assert_eq!(status, 200);
        assert_eq!(alias_status, status);
        assert_eq!(body, alias_body);
    }

    // ---- POST /api/replay: the mode contract (TR-07) ----

    /// Route `/api/replay` with TR enabled on a fresh state (no engine is
    /// attached, so an accepted request falls through to the 503 lookup).
    async fn replay_route(body: &str) -> (u16, serde_json::Value) {
        let state = Arc::new(AdminState::new());
        state.config_snapshot.write().await.tr_enabled = true;
        AdminServer::route_request("POST", "/api/replay", Some(body), &state)
            .await
            .expect("handler returns Ok")
    }

    #[tokio::test]
    async fn replay_committed_history_mode_is_accepted() {
        // TR-07: the mode exists now; with no engine attached the accepted
        // request falls through to the same 503 as time_window.
        let body = r#"{"from":"2026-09-01T00:00:00Z","to":"2026-09-02T00:00:00Z",
            "target_host":"staging","target_port":5432,"mode":"committed_history",
            "after_commit_seq":7}"#;
        let (status, resp) = replay_route(body).await;
        assert_eq!(status, 503, "response: {resp}");
        assert_eq!(resp["error"], "replay engine not attached");
    }

    #[tokio::test]
    async fn replay_unknown_mode_is_400() {
        let body = r#"{"from":"2026-09-01T00:00:00Z","to":"2026-09-02T00:00:00Z",
            "target_host":"staging","target_port":5432,"mode":"wal_replay"}"#;
        let (status, resp) = replay_route(body).await;
        assert_eq!(status, 400, "response: {resp}");
        assert!(
            resp["error"]
                .as_str()
                .unwrap_or_default()
                .contains("unknown replay mode"),
            "got: {resp}"
        );
    }

    #[tokio::test]
    async fn replay_time_window_mode_is_accepted() {
        let body = r#"{"from":"2026-09-01T00:00:00Z","to":"2026-09-02T00:00:00Z",
            "target_host":"staging","target_port":5432,"mode":"time_window"}"#;
        let (status, resp) = replay_route(body).await;
        assert_eq!(status, 503);
        assert_eq!(resp["error"], "replay engine not attached");
    }

    #[tokio::test]
    async fn replay_omitted_mode_defaults_to_time_window() {
        let body = r#"{"from":"2026-09-01T00:00:00Z","to":"2026-09-02T00:00:00Z",
            "target_host":"staging","target_port":5432}"#;
        let (status, resp) = replay_route(body).await;
        assert_eq!(status, 503);
        assert_eq!(resp["error"], "replay engine not attached");
    }

    #[tokio::test]
    async fn test_command_registration() {
        let state = AdminState::new();

        state
            .register_command("test", |args| {
                Ok(format!("Test command with {} args", args.len()))
            })
            .await;

        let result = state.execute_command("test", &["arg1", "arg2"]).await;
        assert!(result.is_ok());
        assert_eq!(result.unwrap(), "Test command with 2 args");
    }

    #[tokio::test]
    async fn test_unknown_command() {
        let state = AdminState::new();
        let result = state.execute_command("unknown", &[]).await;
        assert!(result.is_err());
    }

    #[test]
    fn test_prometheus_metrics_format() {
        let metrics = ServerMetricsSnapshot {
            connections_accepted: 100,
            connections_rejected: 7,
            connections_closed: 50,
            queries_processed: 1000,
            bytes_received: 50000,
            bytes_sent: 100000,
            failovers: 2,
            cache_capture_oversize: 7,
            cache_excluded: 11,
            rate_limit_concurrency_refused: 23,
            cache_catalog_skipped: 13,
            cache_time_travel_skipped: 17,
            cache_ambiguous_skipped: 19,
            admission_waited: 0,
            admission_timeouts: 0,
            admission_queue_depth: 0,
            reconnect_attempts: 0,
            startup_waits: 0,
            startup_wait_timeouts: 0,
            backend_capacity_waits: 0,
            backend_capacity_refusals: 0,
            reads_offloaded: 0,
            branch_moves: 0,
            cache_scope_proofs: 0,
            cache_scope_proofs_reused: 0,
            read_mirror_failures: 0,
            journal_committed: 0,
            journal_rolled_back: 0,
            journal_statements: 0,
            tr: crate::server::TrMetricsSnapshot {
                failovers: 4,
                statements_reexecuted: 5,
                transactions_replayed: 6,
                replay_failures: 1,
                unknown_outcome_errors: 2,
                replay_cap_exceeded: 3,
                session_set_cap_exceeded: 8,
                session_set_untracked: 7,
                commit_outcome_stamped: 0,
                commit_outcome_resolved_committed: 0,
                commit_outcome_resolved_aborted: 0,
                commit_outcome_replayed: 0,
            },
        };

        let output = AdminServer::format_prometheus_metrics(&metrics);
        assert!(output.contains("heliosdb_proxy_connections_total 100"));
        assert!(output.contains("heliosdb_proxy_queries_total 1000"));
        assert!(output.contains("heliosdb_proxy_failovers_total 2"));
        // O1: the capture byte-cap counter is scrapeable.
        assert!(output.contains("heliosdb_proxy_cache_capture_oversize_total 7"));
        assert!(output.contains("heliosdb_proxy_cache_excluded_total 11"));
        assert!(output.contains("heliosdb_proxy_rate_limit_concurrency_refused_total 23\n"));
        assert!(output.contains("heliosdb_proxy_cache_catalog_skipped_total 13"));
        assert!(output.contains("heliosdb_proxy_cache_time_travel_skipped_total 17"));
        assert!(output.contains("heliosdb_proxy_cache_ambiguous_text_skipped_total 19"));
        assert!(output.contains("heliosdb_proxy_connections_rejected_total 7"));
        // F3: in-session Transaction Replay counters are scrapeable.
        assert!(output.contains("heliosdb_proxy_tr_failovers_total 4"));
        assert!(output.contains("heliosdb_proxy_tr_statements_reexecuted_total 5"));
        assert!(output.contains("heliosdb_proxy_tr_transactions_replayed_total 6"));
        assert!(output.contains("heliosdb_proxy_tr_replay_failures_total 1"));
        assert!(output.contains("heliosdb_proxy_tr_unknown_outcome_errors_total 2"));
        assert!(output.contains("heliosdb_proxy_tr_replay_cap_exceeded_total 3"));
        assert!(output.contains("heliosdb_proxy_tr_session_set_cap_exceeded_total 8"));
        assert!(output.contains("heliosdb_proxy_tr_session_set_untracked_total 7"));
        // P-03: admission/reconnect counters are scrapeable.
        assert!(output.contains("heliosdb_proxy_admission_waited_total 0"));
        assert!(output.contains("heliosdb_proxy_admission_timeout_total 0"));
        assert!(output.contains("heliosdb_proxy_reconnect_attempts_total 0"));
        assert!(output.contains("heliosdb_proxy_startup_waits_total 0"));
        assert!(output.contains("heliosdb_proxy_startup_wait_timeouts_total 0"));
        assert!(output.contains("heliosdb_proxy_backend_capacity_waits_total 0"));
        assert!(output.contains("heliosdb_proxy_backend_capacity_refusals_total 0"));
        assert!(output.contains("heliosdb_proxy_journal_committed_total 0"));
    }

    /// Shed analytics samples must be exposed on `/metrics/prometheus`,
    /// next to the other counters an operator alerts on — before this they
    /// were only reachable through the JSON `/api/analytics` endpoint.
    #[cfg(feature = "query-analytics")]
    #[tokio::test]
    async fn test_prometheus_exposes_analytics_dropped_total() {
        let state = Arc::new(AdminState::new());

        // Absent until the engine is attached.
        let (status, body) = AdminServer::route_request("GET", "/metrics/prometheus", None, &state)
            .await
            .expect("handler returns Ok");
        assert_eq!(status, 200);
        assert!(!body["text"]
            .as_str()
            .unwrap()
            .contains("heliosdb_proxy_analytics_dropped_total"));

        let analytics = Arc::new(crate::analytics::QueryAnalytics::with_defaults());
        state.with_analytics(analytics).await;
        let (status, body) = AdminServer::route_request("GET", "/metrics/prometheus", None, &state)
            .await
            .expect("handler returns Ok");
        assert_eq!(status, 200);
        let text = body["text"].as_str().unwrap();
        assert!(text.contains("# TYPE heliosdb_proxy_analytics_dropped_total counter"));
        assert!(text.contains("heliosdb_proxy_analytics_dropped_total 0\n"));
    }

    #[test]
    fn test_metrics_response_active_connections() {
        let snapshot = ServerMetricsSnapshot {
            connections_accepted: 100,
            connections_rejected: 0,
            connections_closed: 30,
            queries_processed: 500,
            bytes_received: 10000,
            bytes_sent: 20000,
            failovers: 1,
            cache_capture_oversize: 3,
            cache_excluded: 5,
            rate_limit_concurrency_refused: 9,
            cache_catalog_skipped: 6,
            cache_time_travel_skipped: 8,
            cache_ambiguous_skipped: 4,
            admission_waited: 0,
            admission_timeouts: 0,
            admission_queue_depth: 0,
            reconnect_attempts: 0,
            startup_waits: 0,
            startup_wait_timeouts: 0,
            backend_capacity_waits: 0,
            backend_capacity_refusals: 0,
            reads_offloaded: 0,
            branch_moves: 0,
            cache_scope_proofs: 0,
            cache_scope_proofs_reused: 0,
            read_mirror_failures: 0,
            journal_committed: 0,
            journal_rolled_back: 0,
            journal_statements: 0,
            tr: crate::server::TrMetricsSnapshot {
                transactions_replayed: 9,
                ..Default::default()
            },
        };

        let response = MetricsResponse::from(snapshot);
        assert_eq!(response.connections_active, 70);
        assert_eq!(response.cache_capture_oversize, 3);
        assert_eq!(response.cache_excluded, 5);
        assert_eq!(response.rate_limit_concurrency_refused, 9);
        assert_eq!(response.cache_catalog_skipped, 6);
        assert_eq!(response.cache_time_travel_skipped, 8);
        assert_eq!(response.cache_ambiguous_skipped, 4);
        assert_eq!(response.tr_transactions_replayed_total, 9);
        assert_eq!(response.tr_failovers_total, 0);
    }

    /// Helper: build an AdminState with the given (address, role,
    /// healthy) tuples seeded into config + node_health.
    async fn topology_state(nodes: &[(&str, &str, bool)]) -> Arc<AdminState> {
        let state = Arc::new(AdminState::new());
        {
            let mut cfg = state.config_snapshot.write().await;
            cfg.nodes = nodes
                .iter()
                .map(|(addr, role, _)| NodeSnapshot {
                    address: (*addr).to_string(),
                    role: (*role).to_string(),
                    weight: 100,
                    enabled: true,
                })
                .collect();
        }
        {
            let mut health = state.node_health.write().await;
            for (addr, _, healthy) in nodes {
                health.insert(
                    (*addr).to_string(),
                    NodeHealth {
                        address: (*addr).to_string(),
                        healthy: *healthy,
                        last_check: chrono::Utc::now(),
                        failure_count: 0,
                        last_error: None,
                        latency_ms: 1.0,
                        replication_lag_bytes: None,
                        success_count: 0,
                        lag_sampled_at: None,
                        primary_lsn: None,
                        replay_lsn: None,
                        replay_lag_ms: None,
                    },
                );
            }
        }
        state
    }

    #[tokio::test]
    async fn test_topology_returns_healthy_primary() {
        let state = topology_state(&[
            ("primary.svc:5432", "primary", true),
            ("standby-a.svc:5432", "standby", true),
            ("standby-b.svc:5432", "standby", false),
        ])
        .await;

        let topo = AdminServer::compute_topology(&state).await;
        assert_eq!(topo.current_primary.as_deref(), Some("primary.svc:5432"));
        assert_eq!(topo.healthy_nodes, 2);
        assert_eq!(topo.unhealthy_nodes, 1);
        assert_eq!(topo.total_nodes, 3);
    }

    #[tokio::test]
    async fn test_topology_no_primary_when_primary_unhealthy() {
        // Failover in progress: the configured primary is sick and
        // no other node has been promoted yet.
        let state = topology_state(&[
            ("primary.svc:5432", "primary", false),
            ("standby.svc:5432", "standby", true),
        ])
        .await;

        let topo = AdminServer::compute_topology(&state).await;
        assert_eq!(topo.current_primary, None);
        assert_eq!(topo.healthy_nodes, 1);
        assert_eq!(topo.unhealthy_nodes, 1);
    }

    #[tokio::test]
    async fn test_topology_handles_empty_cluster() {
        let state = Arc::new(AdminState::new());
        let topo = AdminServer::compute_topology(&state).await;
        assert_eq!(topo.current_primary, None);
        assert_eq!(topo.healthy_nodes, 0);
        assert_eq!(topo.unhealthy_nodes, 0);
        assert_eq!(topo.total_nodes, 0);
    }

    #[tokio::test]
    async fn test_topology_role_match_is_case_insensitive() {
        let state = topology_state(&[("primary.svc:5432", "PRIMARY", true)]).await;
        let topo = AdminServer::compute_topology(&state).await;
        assert_eq!(topo.current_primary.as_deref(), Some("primary.svc:5432"));
    }

    #[tokio::test]
    async fn test_prometheus_and_json_carry_latency_histograms() {
        let state = Arc::new(AdminState::new());
        let latency = Arc::new(crate::metrics_hist::ProxyLatency::new(&[1.0, 10.0]));
        latency
            .failover_reconnect
            .record(std::time::Duration::from_millis(4));
        latency
            .failover_duration
            .record(std::time::Duration::from_millis(7));
        latency
            .replay_queue_wait
            .record(std::time::Duration::from_millis(2));
        latency.record_refusal(crate::metrics_hist::ReplayRefusal::OutcomeUnknown);
        state.with_latency(latency).await;

        let (code, body) = AdminServer::route_request("GET", "/metrics/prometheus", None, &state)
            .await
            .unwrap();
        assert_eq!(code, 200);
        let text = body["text"].as_str().unwrap();
        assert!(text.contains("heliosdb_proxy_failover_reconnect_seconds_bucket{le=\"0.001\"} 0\n"));
        assert!(text.contains("heliosdb_proxy_failover_reconnect_seconds_bucket{le=\"0.01\"} 1\n"));
        assert!(text.contains("heliosdb_proxy_failover_reconnect_seconds_count 1\n"));
        assert!(text.contains("heliosdb_proxy_failover_duration_seconds_count 1\n"));
        assert!(text.contains("heliosdb_proxy_replay_queue_wait_seconds_count 1\n"));
        #[cfg(feature = "observability")]
        assert!(text.contains("heliosdb_proxy_otlp_exported_spans_total "));
        assert!(text
            .contains("heliosdb_proxy_tr_replay_refusals_total{reason=\"outcome_unknown\"} 1\n"));

        let (_, json) = AdminServer::route_request("GET", "/metrics", None, &state)
            .await
            .unwrap();
        assert_eq!(json["latency"]["failover_reconnect"]["count"], 1);
        assert_eq!(json["latency"]["failover_duration"]["count"], 1);
        assert_eq!(json["latency"]["replay_queue_wait"]["count"], 1);
        assert_eq!(
            json["latency"]["failover_reconnect"]["bounds_us"][1],
            10_000
        );
        assert_eq!(json["latency"]["tr_replay_refusals"]["outcome_unknown"], 1);
        #[cfg(feature = "observability")]
        assert!(json["observability"]["enabled"].is_boolean());
    }

    /// A tool cache with one entry for owner (`p`, `t`).
    #[cfg(feature = "query-cache")]
    async fn mcp_cache_with_entry(p: &str, t: Option<&str>) -> Arc<crate::mcp_cache::McpToolCache> {
        let cache = Arc::new(crate::mcp_cache::McpToolCache::new(
            crate::mcp_cache::ToolCacheSettings::from_config(&crate::config::McpConfig::default()),
            Arc::new(crate::cache::TableGenerations::new()),
            Arc::new(crate::sql_text::VolatileScan::new(
                std::iter::empty::<&str>(),
            )),
            None,
            std::iter::empty(),
        ));
        mcp_cache_fill(&cache, p, t).await;
        cache
    }

    /// Store one entry for owner (`p`, `t`) in `cache`.
    #[cfg(feature = "query-cache")]
    async fn mcp_cache_fill(cache: &crate::mcp_cache::McpToolCache, p: &str, t: Option<&str>) {
        let owner = crate::mcp_cache::Owner::new(Arc::from(p), t);
        let (_, outcome) = cache
            .serve(
                &owner,
                crate::mcp::CachedTool::Query,
                "SELECT v FROM t",
                false,
                || async { Ok(("v\n1\n(1 rows)".to_string(), None)) },
            )
            .await;
        assert!(matches!(
            outcome,
            crate::mcp_cache::Outcome::Miss { stored: true, .. }
        ));
    }

    #[cfg(feature = "query-cache")]
    #[tokio::test]
    async fn mcp_cache_endpoints_report_and_clear_per_owner() {
        let state = Arc::new(AdminState::new());
        let (status, off) = AdminServer::route_request("GET", "/api/mcp/cache", None, &state)
            .await
            .unwrap();
        assert_eq!(
            (status, off["enabled"].clone()),
            (200, serde_json::json!(false))
        );
        let (status, _) =
            AdminServer::route_request("POST", "/api/mcp/cache/clear", Some("{}"), &state)
                .await
                .unwrap();
        assert_eq!(status, 503);

        let cache = mcp_cache_with_entry("etl-agent", Some("acme")).await;
        state.with_mcp_cache(cache.clone()).await;
        let (status, body) = AdminServer::route_request("GET", "/api/mcp/cache", None, &state)
            .await
            .unwrap();
        assert_eq!(status, 200);
        assert_eq!(body["enabled"], true);
        assert_eq!(body["entries"], 1);
        assert_eq!(body["owners_usage"][0]["principal"], "etl-agent");
        assert_eq!(body["owners_usage"][0]["tenant"], "acme");
        assert_eq!(body["stores"], 1);

        for bad in ["[1]", "{\"principal\": 1}", "{\"who\": \"x\"}", "nope"] {
            let (status, _) =
                AdminServer::route_request("POST", "/api/mcp/cache/clear", Some(bad), &state)
                    .await
                    .unwrap();
            assert_eq!(status, 400, "{bad}");
        }
        let (_, none) = AdminServer::route_request(
            "POST",
            "/api/mcp/cache/clear",
            Some(r#"{"principal":"etl-agent","tenant":"globex"}"#),
            &state,
        )
        .await
        .unwrap();
        assert_eq!(none["cleared"], 0);
        let (_, one) = AdminServer::route_request(
            "POST",
            "/api/mcp/cache/clear",
            Some(r#"{"principal":"etl-agent","tenant":"acme"}"#),
            &state,
        )
        .await
        .unwrap();
        assert_eq!(one["cleared"], 1);
        assert_eq!(cache.entries(), 0);
        mcp_cache_fill(&cache, "a", None).await;
        mcp_cache_fill(&cache, "b", Some("acme")).await;
        let (_, all) = AdminServer::route_request("POST", "/api/mcp/cache/clear", None, &state)
            .await
            .unwrap();
        assert_eq!(all["cleared"], 2, "no body clears every owner");
        assert_eq!(cache.retained_bytes(), 0);
    }

    /// The memory tool counters are on both metrics endpoints, with no
    /// principal or tenant label.
    #[tokio::test]
    async fn mcp_memory_metrics_are_exported_on_both_endpoints() {
        let state = Arc::new(AdminState::new());
        let (_, body) = AdminServer::route_request("GET", "/metrics/prometheus", None, &state)
            .await
            .unwrap();
        let text = body["text"].as_str().unwrap();
        for line in [
            "# TYPE heliosdb_proxy_mcp_memory_ops_total counter\n",
            "\nheliosdb_proxy_mcp_memory_ops_total{op=\"put\"} ",
            "\nheliosdb_proxy_mcp_memory_refused_total{reason=\"quota\"} ",
            "\nheliosdb_proxy_mcp_memory_entries_quota_hits_total ",
        ] {
            assert!(text.contains(line), "missing {line}");
        }
        let (_, json) = AdminServer::route_request("GET", "/metrics", None, &state)
            .await
            .unwrap();
        assert!(json["mcp_memory"]["ops"]["delete"].is_u64(), "{json}");
        assert!(
            json["mcp_memory"]["refused"]["read_only"].is_u64(),
            "{json}"
        );
        assert!(json["mcp_memory"]["entries_quota_hits"].is_u64(), "{json}");
    }

    #[cfg(feature = "query-cache")]
    #[tokio::test]
    async fn mcp_cache_metrics_are_exported_without_owner_labels() {
        let state = Arc::new(AdminState::new());
        let (_, body) = AdminServer::route_request("GET", "/metrics/prometheus", None, &state)
            .await
            .unwrap();
        assert!(!body["text"]
            .as_str()
            .unwrap()
            .contains("heliosdb_proxy_mcp_cache_"));
        state
            .with_mcp_cache(mcp_cache_with_entry("etl-agent", Some("acme")).await)
            .await;
        let (_, body) = AdminServer::route_request("GET", "/metrics/prometheus", None, &state)
            .await
            .unwrap();
        let text = body["text"].as_str().unwrap();
        for line in [
            "heliosdb_proxy_mcp_cache_misses_total{tool=\"query\"} 1",
            "heliosdb_proxy_mcp_cache_stores_total 1",
            "heliosdb_proxy_mcp_cache_entries 1",
            "heliosdb_proxy_mcp_cache_owners 1",
        ] {
            assert!(text.contains(line), "missing {line}");
        }
        assert!(!text.contains("etl-agent") && !text.contains("acme"));
        let (_, json) = AdminServer::route_request("GET", "/metrics", None, &state)
            .await
            .unwrap();
        assert_eq!(json["mcp_cache"]["entries"], 1);
        assert_eq!(json["mcp_cache"]["misses"]["query"], 1);
    }

    #[cfg(feature = "query-cache")]
    #[tokio::test]
    async fn test_prometheus_carries_query_cache_counters() {
        let state = Arc::new(AdminState::new());
        let cache = Arc::new(crate::cache::QueryCache::new(
            crate::cache::CacheConfig::default(),
        ));
        state.with_query_cache(cache).await;
        let (_, body) = AdminServer::route_request("GET", "/metrics/prometheus", None, &state)
            .await
            .unwrap();
        let text = body["text"].as_str().unwrap();
        for line in [
            "heliosdb_proxy_cache_hits_total{tier=\"l1\"} 0",
            "heliosdb_proxy_cache_misses_total 0",
            "heliosdb_proxy_cache_stale_rejected_total 0",
            "heliosdb_proxy_cache_fills_raced_total 0",
            "heliosdb_proxy_cache_unseen_write_invalidations_total 0",
            "heliosdb_proxy_cache_retained_bytes{tier=\"l3\"} 0",
            "# TYPE heliosdb_proxy_cache_evictions_total counter",
            "heliosdb_proxy_cache_evictions_total{tier=\"l1\"} 0",
            "heliosdb_proxy_cache_evictions_total{tier=\"l2\"} 0",
            "heliosdb_proxy_cache_evictions_total{tier=\"l3\"} 0",
            "# TYPE heliosdb_proxy_cache_entries gauge",
            "heliosdb_proxy_cache_entries{tier=\"l1\"} 0",
            "heliosdb_proxy_cache_entries{tier=\"l2\"} 0",
            "heliosdb_proxy_cache_entries{tier=\"l3\"} 0",
            "# TYPE heliosdb_proxy_cache_compression_saved_bytes gauge",
            "heliosdb_proxy_cache_compression_saved_bytes 0",
            "heliosdb_proxy_cache_refresh_hint_total 0",
            "heliosdb_proxy_cache_refresh_ahead_claims_total 0",
            "heliosdb_proxy_cache_refresh_ahead_completed_total 0",
            "heliosdb_proxy_cache_refresh_ahead_abandoned_total 0",
            "heliosdb_proxy_cache_single_flight_collapsed_total 0",
            "heliosdb_proxy_cache_single_flight_timeouts_total 0",
            "heliosdb_proxy_cache_single_flight_unfilled_total 0",
            "# TYPE heliosdb_proxy_cache_single_flight_wait_seconds histogram",
            "# TYPE heliosdb_proxy_cache_dependency_resolutions_total counter",
            "# TYPE heliosdb_proxy_cache_dependency_fills_dropped_total counter",
            "# TYPE heliosdb_proxy_cache_dependency_changes_total counter",
        ] {
            assert!(text.contains(line), "missing {line}");
        }
        assert!(text.contains("heliosdb_proxy_cache_excluded_total 0"));
        assert!(text.contains("heliosdb_proxy_cache_catalog_skipped_total 0"));
        assert!(text.contains("heliosdb_proxy_cache_time_travel_skipped_total 0"));
        assert!(text.contains("heliosdb_proxy_cache_ambiguous_text_skipped_total 0"));
        assert!(
            !text.contains("heliosdb_proxy_cache_semantic_"),
            "no semantic series without the tier"
        );
        let (_, json) = AdminServer::route_request("GET", "/metrics", None, &state)
            .await
            .unwrap();
        assert_eq!(json["query_cache"]["retained_bytes"]["l1"], 0);
        assert_eq!(json["query_cache"]["unseen_write_invalidations"], 0);
        assert!(json["query_cache"]["semantic"].is_null());
        assert_eq!(json["query_cache"]["refresh_hint"], 0);
        for field in ["claims", "completed", "abandoned"] {
            assert_eq!(json["query_cache"]["refresh_ahead"][field], 0, "{field}");
        }
        for tier in ["l1", "l2", "l3"] {
            assert_eq!(json["query_cache"]["entries"][tier], 0, "{tier}");
            assert_eq!(json["query_cache"]["evictions"][tier], 0, "{tier}");
        }
        assert_eq!(json["query_cache"]["compression_saved_bytes"], 0);
        for field in ["collapsed", "timeouts", "unfilled"] {
            assert_eq!(json["query_cache"]["single_flight"][field], 0, "{field}");
        }
        assert_eq!(json["query_cache"]["single_flight"]["wait"]["count"], 0);
        for field in [
            "resolutions",
            "fills_dropped",
            "opaque",
            "unsupported",
            "changes",
        ] {
            assert!(json["cache_dependencies"][field].is_u64(), "{field}");
        }
    }

    /// The eviction, entry and compression series move with the cache: an
    /// L1 bound of one entry evicts, and a compressed L2 entry saves bytes.
    #[cfg(feature = "query-cache")]
    #[tokio::test]
    async fn query_cache_eviction_and_compression_series_move() {
        use crate::cache::{CacheConfig, CacheContext, L1Config, L2Config, QueryCache};
        let cache = Arc::new(QueryCache::new(CacheConfig {
            l1: L1Config {
                size: 1,
                ..L1Config::default()
            },
            l2: L2Config {
                compression: crate::config::CacheCompression::Lz4,
                ..L2Config::default()
            },
            ..CacheConfig::default()
        }));
        let ctx = CacheContext {
            database: "db".into(),
            connection_id: Some(1),
            ..CacheContext::default()
        };
        let payload = bytes::Bytes::from("row 42 of the result, active; ".repeat(512));
        for id in 0..2 {
            let sql = format!("SELECT v FROM t WHERE id = {id}");
            cache
                .put(&sql, &ctx, payload.clone(), 1, std::time::Duration::ZERO)
                .await;
        }
        let saved = cache.compression_saved_bytes();
        assert!(saved > 0);
        let state = Arc::new(AdminState::new());
        state.with_query_cache(cache).await;
        let (_, body) = AdminServer::route_request("GET", "/metrics/prometheus", None, &state)
            .await
            .unwrap();
        let text = body["text"].as_str().unwrap();
        for line in [
            "heliosdb_proxy_cache_evictions_total{tier=\"l1\"} 1".to_string(),
            "heliosdb_proxy_cache_entries{tier=\"l1\"} 1".to_string(),
            "heliosdb_proxy_cache_entries{tier=\"l2\"} 2".to_string(),
            format!("heliosdb_proxy_cache_compression_saved_bytes {saved}"),
        ] {
            assert!(text.contains(&line), "missing {line}:\n{text}");
        }
        let (_, json) = AdminServer::route_request("GET", "/metrics", None, &state)
            .await
            .unwrap();
        let q = &json["query_cache"];
        assert_eq!(q["evictions"]["l1"], 1);
        assert_eq!(q["entries"]["l2"], 2);
        assert_eq!(q["compression_saved_bytes"], saved);
    }

    /// The refresh hint and refresh-ahead counters reach both metrics
    /// surfaces once they move.
    #[cfg(feature = "query-cache")]
    #[tokio::test]
    async fn query_cache_refresh_counters_on_metrics() {
        let cache = Arc::new(crate::cache::QueryCache::new(crate::cache::CacheConfig {
            refresh_ahead_ratio: 0.5,
            ..Default::default()
        }));
        let ctx = crate::cache::CacheContext::default();
        let (lookup, _) = cache
            .get_with_prep("SELECT v FROM t /*helios:cache_refresh*/", &ctx)
            .await;
        assert!(matches!(lookup, crate::cache::CacheLookup::Miss));
        let state = Arc::new(AdminState::new());
        state.with_query_cache(cache).await;
        let (_, body) = AdminServer::route_request("GET", "/metrics/prometheus", None, &state)
            .await
            .unwrap();
        let text = body["text"].as_str().unwrap();
        assert!(text.contains("heliosdb_proxy_cache_refresh_hint_total 1\n"));
        assert!(text.contains("# TYPE heliosdb_proxy_cache_refresh_ahead_claims_total counter"));
        let (_, json) = AdminServer::route_request("GET", "/metrics", None, &state)
            .await
            .unwrap();
        assert_eq!(json["query_cache"]["refresh_hint"], 1);
        assert_eq!(json["query_cache"]["refresh_ahead"]["claims"], 0);
    }

    /// A query cache with the heatmap on, one table stored, hit and written.
    #[cfg(feature = "query-cache")]
    async fn heatmap_cache() -> Arc<crate::cache::QueryCache> {
        let cache = Arc::new(crate::cache::QueryCache::new(crate::cache::CacheConfig {
            heatmap: crate::cache::HeatmapConfig {
                enabled: true,
                ..Default::default()
            },
            ..Default::default()
        }));
        let ctx = crate::cache::CacheContext::default();
        let sql = "SELECT v FROM orders WHERE id = 1";
        cache
            .put(
                sql,
                &ctx,
                bytes::Bytes::from_static(b"rows"),
                1,
                std::time::Duration::ZERO,
            )
            .await;
        assert!(matches!(
            cache.get(sql, &ctx).await,
            crate::cache::CacheLookup::Hit { .. }
        ));
        cache.mark_written(&["orders".to_string()]);
        cache
    }

    /// `GET /api/cache/heatmap` answers 200 `{"enabled": false}` with the
    /// reason while the cache or its heatmap is off, and the window's JSON
    /// (every documented field) while it is on.
    #[cfg(feature = "query-cache")]
    #[tokio::test]
    async fn cache_heatmap_endpoint_reports_off_states_and_the_window() {
        let get = |state: Arc<AdminState>| async move {
            AdminServer::route_request("GET", "/api/cache/heatmap", None, &state)
                .await
                .unwrap()
        };
        let state = Arc::new(AdminState::new());
        let (status, body) = get(state.clone()).await;
        assert_eq!(status, 200);
        assert_eq!(body["enabled"], false);
        assert!(body["reason"].as_str().unwrap().contains("[cache] enabled"));

        state
            .with_query_cache(Arc::new(crate::cache::QueryCache::new(
                crate::cache::CacheConfig::default(),
            )))
            .await;
        let (status, body) = get(state.clone()).await;
        assert_eq!(status, 200);
        assert_eq!(body["enabled"], false);
        assert!(body["reason"].as_str().unwrap().contains("heatmap_enabled"));

        state.with_query_cache(heatmap_cache().await).await;
        let (status, body) = get(state.clone()).await;
        assert_eq!(status, 200);
        assert_eq!(body["enabled"], true);
        assert_eq!(body["window_secs"], 86_400);
        assert_eq!(body["bucket_secs"], 300);
        assert_eq!(body["buckets"], 288);
        assert_eq!(body["max_tables"], 1024);
        assert_eq!(body["min_samples"], 100);
        assert_eq!(body["tables_tracked"], 1);
        assert_eq!(body["overflow"], 0);
        assert_eq!(body["untracked_misses"], 0);
        assert_eq!(body["invalidate_all"], 0);
        assert!(body["recommendations"].as_array().unwrap().is_empty());
        let tables = body["tables"].as_array().unwrap();
        assert_eq!(tables.len(), 1);
        let t = &tables[0];
        assert_eq!(t["table"], "orders");
        assert_eq!(t["hits"], 1);
        assert_eq!(t["misses"], 0);
        assert_eq!(t["expired"], 0);
        assert_eq!(t["stores"], 1);
        assert_eq!(t["stored_bytes"], 4);
        assert_eq!(t["invalidations"], 1);
        assert_eq!(t["stale_rejected"], 0);
        assert_eq!(t["fills_raced"], 0);
        assert_eq!(t["hit_ratio"], 1.0);
        assert_eq!(t["temperature"], "hot");
        assert!(t["last_access_secs_ago"].as_u64().is_some());
        assert!(t.get("retained_bytes").is_none(), "not reported");
        // A query string is accepted (and ignored).
        let (status, _) = AdminServer::route_request("GET", "/api/cache/heatmap?x=1", None, &state)
            .await
            .unwrap();
        assert_eq!(status, 200);
    }

    /// `GET /api/cache/heatmap` is behind the admin bearer token like every
    /// other `/api/*` route: 401 without it, the window with it.
    #[cfg(feature = "query-cache")]
    #[tokio::test]
    async fn cache_heatmap_endpoint_needs_the_admin_token() {
        let state = Arc::new(AdminState::new());
        state.with_query_cache(heatmap_cache().await).await;
        state.with_auth_token(Some("s3cret".to_string())).await;
        let request = |state: Arc<AdminState>, auth: &'static str| async move {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let server = tokio::spawn(async move {
                let (stream, peer) = listener.accept().await.unwrap();
                let _ = AdminServer::handle_connection(stream, peer, state).await;
            });
            let mut client = tokio::net::TcpStream::connect(addr).await.unwrap();
            client
                .write_all(format!("GET /api/cache/heatmap HTTP/1.1\r\n{auth}\r\n").as_bytes())
                .await
                .unwrap();
            let mut response = Vec::new();
            client.read_to_end(&mut response).await.unwrap();
            server.await.unwrap();
            String::from_utf8_lossy(&response).into_owned()
        };
        let denied = request(state.clone(), "").await;
        assert!(denied.starts_with("HTTP/1.1 401"), "{denied}");
        assert!(!denied.contains("orders"), "{denied}");
        let wrong = request(state.clone(), "Authorization: Bearer nope\r\n").await;
        assert!(wrong.starts_with("HTTP/1.1 401"), "{wrong}");
        let allowed = request(state, "Authorization: Bearer s3cret\r\n").await;
        assert!(allowed.starts_with("HTTP/1.1 200"), "{allowed}");
        assert!(allowed.contains("\"table\":\"orders\""), "{allowed}");
    }

    #[cfg(feature = "query-cache")]
    #[tokio::test]
    async fn cache_warm_and_invalidate_endpoints_populate_and_retire_entries() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let pg_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let pg_port = pg_listener.local_addr().unwrap().port();
        let server_task = tokio::spawn(async move {
            let (mut sock, _) = pg_listener.accept().await.unwrap();
            let mut buf = [0u8; 4096];
            let _ = sock.read(&mut buf).await.unwrap();
            // AuthOk + ReadyForQuery
            let mut hello = vec![b'R', 0, 0, 0, 8, 0, 0, 0, 0, b'Z', 0, 0, 0, 5, b'I'];
            sock.write_all(&hello).await.unwrap();
            hello.clear();

            loop {
                let mut hdr = [0u8; 5];
                if sock.read_exact(&mut hdr).await.is_err() {
                    break;
                }
                let len = u32::from_be_bytes([hdr[1], hdr[2], hdr[3], hdr[4]]) as usize;
                let mut body = vec![0u8; len.saturating_sub(4)];
                if sock.read_exact(&mut body).await.is_err() {
                    break;
                }
                if hdr[0] == b'X' {
                    break;
                }
                if hdr[0] == b'Q' {
                    let sql = String::from_utf8_lossy(&body);
                    if sql.contains("SHOW ALL") {
                        let err = b"SERROR\0VERROR\0C0A000\0Munsupported\0\0";
                        let mut out = vec![b'E'];
                        out.extend_from_slice(&((err.len() + 4) as u32).to_be_bytes());
                        out.extend_from_slice(err);
                        out.extend_from_slice(&[b'Z', 0, 0, 0, 5, b'I']);
                        sock.write_all(&out).await.unwrap();
                    } else {
                        // RowDescription (1 col 'val'), DataRow ('42'), CommandComplete 'SELECT 1', ReadyForQuery 'I'
                        let mut out = Vec::new();
                        let mut rd = vec![0, 1];
                        rd.extend_from_slice(b"val\0");
                        rd.extend_from_slice(&[0; 18]);
                        out.push(b'T');
                        out.extend_from_slice(&((rd.len() + 4) as u32).to_be_bytes());
                        out.extend_from_slice(&rd);
                        let mut dr = vec![0, 1];
                        dr.extend_from_slice(&2i32.to_be_bytes());
                        dr.extend_from_slice(b"42");
                        out.push(b'D');
                        out.extend_from_slice(&((dr.len() + 4) as u32).to_be_bytes());
                        out.extend_from_slice(&dr);
                        let cc = b"SELECT 1\0";
                        out.push(b'C');
                        out.extend_from_slice(&((cc.len() + 4) as u32).to_be_bytes());
                        out.extend_from_slice(cc);
                        out.extend_from_slice(&[b'Z', 0, 0, 0, 5, b'I']);
                        sock.write_all(&out).await.unwrap();
                    }
                }
            }
        });

        let mut cfg = crate::config::ProxyConfig::default();
        let mut primary_node = crate::config::NodeConfig::new("127.0.0.1", pg_port);
        primary_node.role = crate::config::NodeRole::Primary;
        primary_node.enabled = true;
        cfg.nodes = vec![primary_node];
        cfg.topology.database = "appdb".to_string();
        cfg.cache.enabled = true;
        let cache = Arc::new(crate::cache::QueryCache::new(cfg.cache.to_cache_config()));
        let state = Arc::new(AdminState::new());
        state.set_proxy_config(cfg).await;
        state.with_query_cache(cache.clone()).await;

        let (st, warm_body) = AdminServer::route_request(
            "POST",
            "/api/cache/warm",
            Some(r#"{"queries":["SELECT val FROM items WHERE id = 1"],"database":"appdb"}"#),
            &state,
        )
        .await
        .unwrap();
        assert_eq!(st, 200);
        assert_eq!(warm_body["warmed"], 1);
        assert_eq!(warm_body["failed"], 0);
        assert_eq!(cache.warm_stats(), (1, 0));

        let ctx = crate::cache::CacheContext {
            database: "appdb".to_string(),
            user: Some("postgres".to_string()),
            ..Default::default()
        };
        assert!(matches!(
            cache.get("SELECT val FROM items WHERE id = 1", &ctx).await,
            crate::cache::CacheLookup::Hit { .. }
        ));

        let (st_inv, inv_body) = AdminServer::route_request(
            "POST",
            "/api/cache/invalidate",
            Some(r#"{"tables":["items"]}"#),
            &state,
        )
        .await
        .unwrap();
        assert_eq!(st_inv, 200);
        assert_eq!(inv_body["ok"], true);
        assert!(matches!(
            cache.get("SELECT val FROM items WHERE id = 1", &ctx).await,
            crate::cache::CacheLookup::Miss
        ));

        let _ = server_task.await;
    }

    #[cfg(all(feature = "distribcache", feature = "query-cache"))]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn distribcache_peer_mesh_serves_and_invalidates_across_nodes() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let peer_addr = listener.local_addr().unwrap();

        let mut c1 = crate::cache::CacheConfig::default();
        c1.l1.enabled = false;
        c1.peer_mesh_enabled = true;
        c1.peer_mesh_replication_factor = 1;
        c1.peer_mesh_listen = Some(peer_addr.to_string());
        c1.invalidation_stream_secret = Some("test-secret".to_string());
        let cache1 = Arc::new(crate::cache::QueryCache::new(c1));
        let mesh1 = cache1.peer_mesh().unwrap().clone();
        let mesh_task = tokio::spawn(async move { mesh1.serve_on(listener).await });

        let mut c2 = crate::cache::CacheConfig::default();
        c2.l1.enabled = false;
        c2.l2.enabled = false;
        c2.peer_mesh_enabled = true;
        c2.peer_mesh_replication_factor = 2;
        c2.peer_mesh_peers = vec![peer_addr.to_string()];
        c2.invalidation_stream_secret = Some("test-secret".to_string());
        let cache2 = Arc::new(crate::cache::QueryCache::new(c2));

        let ctx = crate::cache::CacheContext::default();
        let sql = "SELECT v FROM widgets WHERE id = 77";
        cache1
            .put(
                sql,
                &ctx,
                bytes::Bytes::from_static(b"mesh_payload"),
                1,
                std::time::Duration::from_secs(30),
            )
            .await;
        assert!(matches!(
            cache1.get(sql, &ctx).await,
            crate::cache::CacheLookup::Hit { .. }
        ));

        // Local mutation on peer 2 streams an authenticated invalidation to peer 1.
        cache2.mark_written(&["widgets".to_string()]);
        let mut invalidated = false;
        for _ in 0..100 {
            if matches!(cache1.get(sql, &ctx).await, crate::cache::CacheLookup::Miss) {
                invalidated = true;
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        assert!(invalidated, "mark_written on cache2 should retire cache1");

        mesh_task.abort();
    }

    /// With the semantic tier on and its endpoint down (closed port), the
    /// probe's failure shows on both metrics surfaces.
    #[cfg(feature = "query-cache")]
    #[tokio::test]
    async fn semantic_series_on_metrics() {
        let closed = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let endpoint = format!("http://{}", closed.local_addr().unwrap());
        drop(closed);
        let cache = Arc::new(crate::cache::QueryCache::new(crate::cache::CacheConfig {
            l3: crate::cache::L3Config {
                enabled: true,
                similarity_threshold: 0.9,
                embedding_endpoint: endpoint,
                embedding_timeout: std::time::Duration::from_millis(500),
                ..Default::default()
            },
            ..Default::default()
        }));
        cache.semantic_cache().unwrap().probe().await;
        let state = Arc::new(AdminState::new());
        state.with_query_cache(cache).await;
        let (_, body) = AdminServer::route_request("GET", "/metrics/prometheus", None, &state)
            .await
            .unwrap();
        let text = body["text"].as_str().unwrap();
        for line in [
            "heliosdb_proxy_cache_semantic_endpoint_state{state=\"unknown\"} 0",
            "heliosdb_proxy_cache_semantic_endpoint_state{state=\"up\"} 0",
            "heliosdb_proxy_cache_semantic_endpoint_state{state=\"down\"} 1",
            "heliosdb_proxy_cache_semantic_embed_requests_total 1",
            "heliosdb_proxy_cache_semantic_embed_errors_total 1",
            "heliosdb_proxy_cache_semantic_embed_skipped_total 0",
            "heliosdb_proxy_cache_semantic_approximate_hits_total 0",
            "heliosdb_proxy_cache_semantic_ineligible_total 0",
            "heliosdb_proxy_cache_semantic_too_large_total 0",
            "heliosdb_proxy_cache_semantic_entries 0",
            "heliosdb_proxy_cache_semantic_embeddings 0",
            "heliosdb_proxy_cache_semantic_embed_seconds_count 1",
            "# TYPE heliosdb_proxy_cache_semantic_embed_seconds summary",
        ] {
            assert!(text.contains(line), "missing {line}:\n{text}");
        }
        let (_, json) = AdminServer::route_request("GET", "/metrics", None, &state)
            .await
            .unwrap();
        let semantic = &json["query_cache"]["semantic"];
        assert_eq!(semantic["endpoint"], "down");
        assert_eq!(semantic["embed_errors"], 1);
    }

    #[tokio::test]
    async fn test_topology_prefers_authoritative_tracker() {
        // A provider says the standby is the leader: /topology must report
        // the provider's answer and its authority epoch, not the configured
        // "primary" role (H-01).
        let state = topology_state(&[
            ("primary.svc:5432", "primary", true),
            ("standby.svc:5432", "standby", true),
        ])
        .await;
        let tracker = Arc::new(crate::primary_tracker::PrimaryTracker::new_standalone());
        tracker.set_primary(uuid::Uuid::new_v4(), "standby.svc:5432".to_string());
        tracker.confirm_primary();
        state.with_primary_tracker(tracker).await;

        let topo = AdminServer::compute_topology(&state).await;
        assert_eq!(topo.current_primary.as_deref(), Some("standby.svc:5432"));
        let auth = topo.authoritative.expect("authoritative block present");
        assert_eq!(auth.address, "standby.svc:5432");
        assert_eq!(auth.epoch, 1);
        assert!(auth.confirmed);
        // Standalone/manual authority does not expire and has no lease.
        assert!(auth.valid);
        assert!(auth.lease_remaining_ms.is_none());
    }

    /// With the daemon's routing view attached, `/topology` reports the
    /// snapshot the data path routes by: its leader is `currentPrimary`, its
    /// read set is listed (H-01 step 3).
    #[tokio::test]
    async fn test_topology_reports_the_routing_snapshot() {
        use crate::config::NodeRole;
        use crate::routing_snapshot::{Authority, NodeFacts, RoutingSnapshot, RoutingView};
        let state = topology_state(&[
            ("primary.svc:5432", "primary", true),
            ("standby.svc:5432", "standby", true),
        ])
        .await;
        let facts = [
            NodeFacts {
                address: "primary.svc:5432",
                role: NodeRole::Primary,
                enabled: true,
                healthy: true,
                weight: 100,
                latency_ms: 1.0,
                lag_bytes: Some(4096),
                primary_lsn: None,
                replay_lsn: None,
            },
            NodeFacts {
                address: "standby.svc:5432",
                role: NodeRole::Standby,
                enabled: true,
                healthy: true,
                weight: 100,
                latency_ms: 2.0,
                lag_bytes: None,
                primary_lsn: None,
                replay_lsn: None,
            },
        ];
        let view = Arc::new(RoutingView::new(true));
        view.publish_with(|| {
            RoutingSnapshot::build(
                &facts,
                Authority::Provider {
                    leader: Some("standby.svc:5432"),
                    epoch: 4,
                    lease: Some(std::time::Duration::from_secs(10)),
                },
                std::time::Instant::now(),
            )
        });
        state.with_routing_view(view.clone()).await;

        let topo = AdminServer::compute_topology(&state).await;
        assert_eq!(
            topo.last_failover_at, None,
            "the first leader is not a failover"
        );
        view.publish_with(|| {
            RoutingSnapshot::build(
                &facts,
                Authority::Provider {
                    leader: Some("primary.svc:5432"),
                    epoch: 5,
                    lease: Some(std::time::Duration::from_secs(10)),
                },
                std::time::Instant::now(),
            )
        });
        let moved = AdminServer::compute_topology(&state)
            .await
            .last_failover_at
            .expect("a leader move is reported");
        assert!(
            chrono::DateTime::parse_from_rfc3339(&moved).is_ok(),
            "RFC 3339: {moved}"
        );
        view.publish_with(|| {
            RoutingSnapshot::build(
                &facts,
                Authority::Provider {
                    leader: Some("standby.svc:5432"),
                    epoch: 4,
                    lease: Some(std::time::Duration::from_secs(10)),
                },
                std::time::Instant::now(),
            )
        });

        let topo = AdminServer::compute_topology(&state).await;
        assert!(topo.last_failover_at.is_some());
        assert_eq!(topo.current_primary.as_deref(), Some("standby.svc:5432"));
        let routing = topo.routing.expect("routing block present");
        assert_eq!(routing.epoch, 4);
        assert!(routing.authoritative);
        assert!(routing.leader_valid_ms.is_some_and(|ms| ms <= 10_000));
        assert_eq!(routing.replicas.len(), 1);
        assert_eq!(routing.replicas[0].address, "primary.svc:5432");
        assert_eq!(routing.replicas[0].lag_bytes, Some(4096));
        let body = serde_json::to_value(&routing).unwrap();
        for key in [
            "leaderValidMs",
            "ageMs",
            "leaderChangesTotal",
            "evictedIdleTotal",
        ] {
            assert!(body.get(key).is_some(), "missing {key}");
        }
        assert!(body["replicas"][0].get("lagBytes").is_some());
    }

    /// With a topology provider attached, `/topology` carries the provider's
    /// conflict count (also without a leader) and the leader's timeline, and
    /// the Prometheus body carries the conflict counter (H-01).
    #[tokio::test]
    async fn test_topology_reports_provider_conflicts_and_timeline() {
        use crate::primary_tracker::{
            TopologyEvent, TopologyMember, TopologyNodeInfo, TopologyProvider,
        };
        struct Fake {
            leader: parking_lot::RwLock<Option<TopologyNodeInfo>>,
            tx: tokio::sync::broadcast::Sender<TopologyEvent>,
        }
        impl TopologyProvider for Fake {
            fn subscribe(&self) -> tokio::sync::broadcast::Receiver<TopologyEvent> {
                self.tx.subscribe()
            }
            fn get_primary(&self) -> Option<TopologyNodeInfo> {
                self.leader.read().clone()
            }
            fn get_node(&self, _id: uuid::Uuid) -> Option<TopologyNodeInfo> {
                None
            }
            fn conflicts_total(&self) -> u64 {
                2
            }
            fn leader_timeline(&self) -> Option<u64> {
                self.leader.read().as_ref().map(|_| 7)
            }
            fn members(&self) -> Vec<TopologyMember> {
                vec![TopologyMember {
                    name: "pg-b".into(),
                    address: "pg-b:5432".into(),
                    role: "sync_standby".into(),
                    state: "streaming".into(),
                    lag_bytes: Some(0),
                }]
            }
        }
        let state = topology_state(&[("pg-a:5432", "standby", true)]).await;
        let fake = Arc::new(Fake {
            leader: parking_lot::RwLock::new(None),
            tx: tokio::sync::broadcast::channel(4).0,
        });
        let tracker = Arc::new(crate::primary_tracker::PrimaryTracker::with_provider(
            fake.clone(),
        ));
        state.with_primary_tracker(tracker.clone()).await;

        // No leader yet: no authoritative block, but the conflicts show.
        let topo = serde_json::to_value(AdminServer::compute_topology(&state).await).unwrap();
        assert!(topo.get("authoritative").is_none(), "{topo}");
        assert_eq!(topo["conflictingPrimariesTotal"], 2);

        *fake.leader.write() = Some(TopologyNodeInfo {
            node_id: uuid::Uuid::new_v4(),
            client_addr: "pg-a:5432".into(),
            is_healthy: true,
        });
        tracker.set_primary(uuid::Uuid::new_v4(), "pg-a:5432".to_string());
        let topo = serde_json::to_value(AdminServer::compute_topology(&state).await).unwrap();
        assert_eq!(topo["authoritative"]["address"], "pg-a:5432");
        assert_eq!(topo["authoritative"]["timeline"], 7);
        // H-02: the provider's members, with the sync standby visible.
        assert_eq!(topo["members"][0]["role"], "sync_standby");
        assert_eq!(topo["members"][0]["lagBytes"], 0);

        let (status, body) = AdminServer::route_request("GET", "/metrics/prometheus", None, &state)
            .await
            .expect("handler returns Ok");
        assert_eq!(status, 200);
        assert!(body["text"]
            .as_str()
            .unwrap()
            .contains("heliosdb_proxy_topology_conflicting_primaries_total 2\n"));
    }

    #[tokio::test]
    async fn test_replay_returns_503_when_engine_unattached() {
        let state = Arc::new(AdminState::new());
        let body = r#"{
            "from": "2026-04-25T10:00:00Z",
            "to":   "2026-04-25T11:00:00Z",
            "target_host": "127.0.0.1",
            "target_port": 5432
        }"#;
        let (status, value) = AdminServer::handle_replay_request(Some(body), &state)
            .await
            .expect("handler returns Ok with status code");
        assert_eq!(status, 503);
        assert_eq!(value["error"], "replay engine not attached");
    }

    #[tokio::test]
    async fn test_replay_400_on_malformed_body() {
        let state = Arc::new(AdminState::new());
        let (status, _) = AdminServer::handle_replay_request(Some("not json"), &state)
            .await
            .expect("handler returns Ok with status code");
        assert_eq!(status, 400);
    }

    #[tokio::test]
    async fn test_replay_errors_on_empty_body() {
        let state = Arc::new(AdminState::new());
        let err = AdminServer::handle_replay_request(None, &state).await;
        assert!(err.is_err(), "empty body must surface as Err");
    }

    #[cfg(feature = "wasm-plugins")]
    #[tokio::test]
    async fn test_plugins_list_returns_503_when_manager_unattached() {
        let state = Arc::new(AdminState::new());
        let (status, value) = AdminServer::handle_plugins_list(&state)
            .await
            .expect("handler returns Ok with status code");
        assert_eq!(status, 503);
        assert_eq!(value["error"], "plugin manager not attached");
    }

    #[cfg(not(feature = "wasm-plugins"))]
    #[tokio::test]
    async fn test_plugins_list_503_without_feature() {
        let state = Arc::new(AdminState::new());
        let (status, _) = AdminServer::handle_plugins_list(&state)
            .await
            .expect("handler returns Ok");
        assert_eq!(status, 503);
    }

    // ---- /admin/kv/<plugin>/<key> endpoints (T4) ----

    /// Build an admin state with a real (plugin-free) plugin manager
    /// attached; its `KvBackend` backs every `/admin/kv` call.
    #[cfg(feature = "wasm-plugins")]
    async fn kv_state_with_manager() -> Arc<AdminState> {
        use crate::plugins::{PluginManager, PluginRuntimeConfig};
        let state = Arc::new(AdminState::new());
        let pm = Arc::new(PluginManager::new(PluginRuntimeConfig::default()).unwrap());
        state.with_plugin_manager(pm).await;
        state
    }

    #[cfg(feature = "wasm-plugins")]
    #[tokio::test]
    async fn test_kv_put_then_get_roundtrip() {
        let state = kv_state_with_manager().await;
        let (status, _) =
            AdminServer::route_request("PUT", "/admin/kv/demo/greeting", Some("hello"), &state)
                .await
                .expect("PUT returns Ok");
        assert_eq!(status, 200);

        let (status, body) =
            AdminServer::route_request("GET", "/admin/kv/demo/greeting", None, &state)
                .await
                .expect("GET returns Ok");
        assert_eq!(status, 200);
        assert_eq!(body["plugin"], "demo");
        assert_eq!(body["key"], "greeting");
        assert_eq!(body["value"], "hello");
    }

    #[cfg(feature = "wasm-plugins")]
    #[tokio::test]
    async fn test_kv_get_missing_returns_404() {
        let state = kv_state_with_manager().await;
        let (status, body) = AdminServer::route_request("GET", "/admin/kv/demo/nope", None, &state)
            .await
            .expect("GET returns Ok");
        assert_eq!(status, 404);
        assert_eq!(body["error"], "key not found");
    }

    #[cfg(feature = "wasm-plugins")]
    #[tokio::test]
    async fn test_kv_delete_is_idempotent_200() {
        let state = kv_state_with_manager().await;
        // DELETE on an absent key is a no-op 200.
        let (status, _) = AdminServer::route_request("DELETE", "/admin/kv/demo/x", None, &state)
            .await
            .expect("DELETE returns Ok");
        assert_eq!(status, 200);

        // Set, delete, confirm gone.
        AdminServer::route_request("PUT", "/admin/kv/demo/x", Some("v"), &state)
            .await
            .expect("PUT returns Ok");
        let (status, _) = AdminServer::route_request("DELETE", "/admin/kv/demo/x", None, &state)
            .await
            .expect("DELETE returns Ok");
        assert_eq!(status, 200);
        let (status, _) = AdminServer::route_request("GET", "/admin/kv/demo/x", None, &state)
            .await
            .expect("GET returns Ok");
        assert_eq!(status, 404);
    }

    #[cfg(feature = "wasm-plugins")]
    #[tokio::test]
    async fn test_kv_list_with_trailing_slash() {
        let state = kv_state_with_manager().await;
        AdminServer::route_request("PUT", "/admin/kv/demo/a", Some("1"), &state)
            .await
            .unwrap();
        AdminServer::route_request("PUT", "/admin/kv/demo/b", Some("2"), &state)
            .await
            .unwrap();
        let (status, body) = AdminServer::route_request("GET", "/admin/kv/demo/", None, &state)
            .await
            .expect("list returns Ok");
        assert_eq!(status, 200);
        assert_eq!(body["plugin"], "demo");
        let mut names: Vec<String> = body["keys"]
            .as_array()
            .expect("keys is an array")
            .iter()
            .map(|v| v.as_str().unwrap().to_string())
            .collect();
        names.sort();
        assert_eq!(names, vec!["a".to_string(), "b".to_string()]);
    }

    #[cfg(feature = "wasm-plugins")]
    #[tokio::test]
    async fn test_kv_503_when_no_manager() {
        // No plugin manager attached → 503.
        let state = Arc::new(AdminState::new());
        let (status, body) = AdminServer::route_request("GET", "/admin/kv/demo/x", None, &state)
            .await
            .expect("handler returns Ok");
        assert_eq!(status, 503);
        assert_eq!(body["error"], "plugin runtime not enabled");
    }

    #[cfg(feature = "wasm-plugins")]
    #[tokio::test]
    async fn test_kv_malformed_path_returns_400() {
        let state = kv_state_with_manager().await;
        // No key segment (no '/' after the plugin name) → 400. The
        // malformed-path check runs before the manager lookup.
        let (status, _) = AdminServer::route_request("GET", "/admin/kv/demo", None, &state)
            .await
            .expect("handler returns Ok");
        assert_eq!(status, 400);
    }

    #[cfg(feature = "wasm-plugins")]
    #[tokio::test]
    async fn test_kv_wrong_method_returns_405() {
        let state = kv_state_with_manager().await;
        let (status, _) = AdminServer::route_request("POST", "/admin/kv/demo/x", Some("v"), &state)
            .await
            .expect("handler returns Ok");
        assert_eq!(status, 405);
    }

    #[cfg(feature = "wasm-plugins")]
    #[tokio::test]
    async fn test_kv_put_413_on_value_cap() {
        use crate::plugins::{PluginManager, PluginRuntimeConfig};
        let cfg = PluginRuntimeConfig {
            kv_max_value_bytes: 3,
            ..PluginRuntimeConfig::default()
        };
        let state = Arc::new(AdminState::new());
        state
            .with_plugin_manager(Arc::new(PluginManager::new(cfg).unwrap()))
            .await;
        // 4-byte value exceeds the 3-byte cap → 413.
        let (status, _) =
            AdminServer::route_request("PUT", "/admin/kv/demo/k", Some("toolong"), &state)
                .await
                .expect("handler returns Ok");
        assert_eq!(status, 413);
    }

    #[cfg(feature = "wasm-plugins")]
    #[tokio::test]
    async fn test_kv_put_413_on_namespace_cap() {
        use crate::plugins::{PluginManager, PluginRuntimeConfig};
        // Only ONE namespace may exist at a time.
        let cfg = PluginRuntimeConfig {
            kv_max_plugins: 1,
            ..PluginRuntimeConfig::default()
        };
        let state = Arc::new(AdminState::new());
        state
            .with_plugin_manager(Arc::new(PluginManager::new(cfg).unwrap()))
            .await;
        // First namespace fits.
        let (status, _) = AdminServer::route_request("PUT", "/admin/kv/a/k", Some("1"), &state)
            .await
            .expect("handler returns Ok");
        assert_eq!(status, 200);
        // A second DISTINCT namespace exceeds the cap → 413 (this is the
        // unbounded-namespace-growth axis the cap closes).
        let (status, body) = AdminServer::route_request("PUT", "/admin/kv/b/k", Some("2"), &state)
            .await
            .expect("handler returns Ok");
        assert_eq!(status, 413);
        assert!(body["error"].as_str().unwrap().contains("kv_max_plugins"));
        // Writing another key into the EXISTING namespace still works.
        let (status, _) = AdminServer::route_request("PUT", "/admin/kv/a/k2", Some("3"), &state)
            .await
            .expect("handler returns Ok");
        assert_eq!(status, 200);
    }

    #[cfg(feature = "wasm-plugins")]
    #[tokio::test]
    async fn test_kv_put_413_on_total_bytes_cap() {
        use crate::plugins::{PluginManager, PluginRuntimeConfig};
        // A tiny TOTAL byte budget bounds the whole KV footprint even
        // though the per-key/value/namespace caps stay at their large
        // defaults — this is the OOM backstop the total cap adds.
        let cfg = PluginRuntimeConfig {
            kv_max_total_bytes: 12,
            ..PluginRuntimeConfig::default()
        };
        let state = Arc::new(AdminState::new());
        state
            .with_plugin_manager(Arc::new(PluginManager::new(cfg).unwrap()))
            .await;
        // namespace "demo" (4) + key "a" (1) + value "1" (1) = 6 ≤ 12.
        let (status, _) = AdminServer::route_request("PUT", "/admin/kv/demo/a", Some("1"), &state)
            .await
            .expect("handler returns Ok");
        assert_eq!(status, 200);
        // + key "b" (1) + value "1" (1) = 8 ≤ 12.
        let (status, _) = AdminServer::route_request("PUT", "/admin/kv/demo/b", Some("1"), &state)
            .await
            .expect("handler returns Ok");
        assert_eq!(status, 200);
        // A 12-byte value (well under the 65536 value cap) would push the
        // running total to 21 > 12 → 413 naming the total-bytes cap.
        let (status, body) =
            AdminServer::route_request("PUT", "/admin/kv/demo/c", Some("way-too-long"), &state)
                .await
                .expect("handler returns Ok");
        assert_eq!(status, 413);
        assert!(body["error"]
            .as_str()
            .unwrap()
            .contains("kv_max_total_bytes"));
    }

    #[cfg(feature = "wasm-plugins")]
    #[tokio::test]
    async fn test_kv_empty_plugin_returns_400() {
        let state = kv_state_with_manager().await;
        // `/admin/kv//k` → empty <plugin> segment → 400, no namespace made.
        let (status, body) = AdminServer::route_request("PUT", "/admin/kv//k", Some("v"), &state)
            .await
            .expect("handler returns Ok");
        assert_eq!(status, 400);
        assert_eq!(body["error"], "empty plugin name");
        // The empty namespace was never created / listable.
        let (status, body) = AdminServer::route_request("GET", "/admin/kv//", None, &state)
            .await
            .expect("handler returns Ok");
        assert_eq!(status, 400);
        assert_eq!(body["error"], "empty plugin name");
    }

    #[cfg(feature = "wasm-plugins")]
    #[tokio::test]
    async fn test_kv_query_string_is_stripped() {
        let state = kv_state_with_manager().await;
        // PUT with a trailing query stores key `k`, NOT `k?x=1`.
        let (status, _) =
            AdminServer::route_request("PUT", "/admin/kv/demo/k?x=1", Some("v"), &state)
                .await
                .expect("handler returns Ok");
        assert_eq!(status, 200);
        // The clean key resolves…
        let (status, body) = AdminServer::route_request("GET", "/admin/kv/demo/k", None, &state)
            .await
            .expect("handler returns Ok");
        assert_eq!(status, 200);
        assert_eq!(body["value"], "v");
        // …and the polluted key `k?x=1` was never stored.
        let (status, body) = AdminServer::route_request("GET", "/admin/kv/demo/", None, &state)
            .await
            .expect("handler returns Ok");
        assert_eq!(status, 200);
        let keys: Vec<String> = body["keys"]
            .as_array()
            .expect("keys array")
            .iter()
            .map(|v| v.as_str().unwrap().to_string())
            .collect();
        assert_eq!(keys, vec!["k".to_string()]);
    }

    #[cfg(feature = "wasm-plugins")]
    #[tokio::test]
    async fn test_kv_list_prefix_filter() {
        let state = kv_state_with_manager().await;
        for (k, v) in [("ba", "1"), ("bb", "2"), ("cc", "3")] {
            AdminServer::route_request("PUT", &format!("/admin/kv/demo/{k}"), Some(v), &state)
                .await
                .unwrap();
        }
        // `?prefix=b` keeps only the b-prefixed keys; trailing slash lists.
        let (status, body) =
            AdminServer::route_request("GET", "/admin/kv/demo/?prefix=b", None, &state)
                .await
                .expect("handler returns Ok");
        assert_eq!(status, 200);
        let mut keys: Vec<String> = body["keys"]
            .as_array()
            .expect("keys array")
            .iter()
            .map(|v| v.as_str().unwrap().to_string())
            .collect();
        keys.sort();
        assert_eq!(keys, vec!["ba".to_string(), "bb".to_string()]);
    }

    #[cfg(not(feature = "wasm-plugins"))]
    #[tokio::test]
    async fn test_kv_501_without_feature() {
        let state = Arc::new(AdminState::new());
        let (status, body) = AdminServer::route_request("GET", "/admin/kv/demo/x", None, &state)
            .await
            .expect("handler returns Ok");
        assert_eq!(status, 501);
        assert!(body["error"].as_str().unwrap().contains("wasm-plugins"));
    }

    /// Helper: state with a single healthy node seeded into health.
    async fn chaos_state_with_node(addr: &str) -> Arc<AdminState> {
        let state = Arc::new(AdminState::new());
        state.node_health.write().await.insert(
            addr.to_string(),
            NodeHealth {
                address: addr.to_string(),
                healthy: true,
                last_check: chrono::Utc::now(),
                failure_count: 0,
                last_error: None,
                latency_ms: 1.0,
                replication_lag_bytes: None,
                success_count: 0,
                lag_sampled_at: None,
                primary_lsn: None,
                replay_lsn: None,
                replay_lag_ms: None,
            },
        );
        state
    }

    #[tokio::test]
    async fn test_chaos_force_unhealthy_flips_node_and_records_override() {
        let state = chaos_state_with_node("primary.svc:5432").await;
        let body = r#"{"action":"force_unhealthy","target_node":"primary.svc:5432"}"#;
        let (status, value) = AdminServer::handle_chaos_request(Some(body), &state)
            .await
            .expect("handler returns Ok");
        assert_eq!(status, 200);
        assert_eq!(value["applied"], "force_unhealthy");
        // Health flag flipped.
        assert!(!state.node_health.read().await["primary.svc:5432"].healthy);
        // Override recorded.
        assert!(state
            .chaos_overrides
            .read()
            .await
            .contains_key("primary.svc:5432"));
    }

    #[tokio::test]
    async fn test_chaos_restore_clears_override_and_flips_back() {
        let state = chaos_state_with_node("primary.svc:5432").await;
        let _ = AdminServer::handle_chaos_request(
            Some(r#"{"action":"force_unhealthy","target_node":"primary.svc:5432"}"#),
            &state,
        )
        .await
        .unwrap();
        let (status, _) = AdminServer::handle_chaos_request(
            Some(r#"{"action":"restore","target_node":"primary.svc:5432"}"#),
            &state,
        )
        .await
        .unwrap();
        assert_eq!(status, 200);
        assert!(state.node_health.read().await["primary.svc:5432"].healthy);
        assert!(state.chaos_overrides.read().await.is_empty());
    }

    #[tokio::test]
    async fn test_chaos_reset_restores_all_overrides() {
        let state = chaos_state_with_node("a:5432").await;
        state.node_health.write().await.insert(
            "b:5432".to_string(),
            NodeHealth {
                address: "b:5432".to_string(),
                healthy: true,
                last_check: chrono::Utc::now(),
                failure_count: 0,
                last_error: None,
                latency_ms: 1.0,
                replication_lag_bytes: None,
                success_count: 0,
                lag_sampled_at: None,
                primary_lsn: None,
                replay_lsn: None,
                replay_lag_ms: None,
            },
        );
        for addr in &["a:5432", "b:5432"] {
            let body = format!(r#"{{"action":"force_unhealthy","target_node":"{}"}}"#, addr);
            let _ = AdminServer::handle_chaos_request(Some(&body), &state)
                .await
                .unwrap();
        }
        let (status, value) =
            AdminServer::handle_chaos_request(Some(r#"{"action":"reset"}"#), &state)
                .await
                .unwrap();
        assert_eq!(status, 200);
        assert_eq!(value["reset"], true);
        let restored = value["restored"].as_array().unwrap();
        assert_eq!(restored.len(), 2);
        // Both nodes back to healthy + overrides cleared.
        for addr in &["a:5432", "b:5432"] {
            assert!(state.node_health.read().await[*addr].healthy);
        }
        assert!(state.chaos_overrides.read().await.is_empty());
    }

    #[tokio::test]
    async fn test_chaos_force_unhealthy_404s_when_node_unknown() {
        let state = Arc::new(AdminState::new());
        let body = r#"{"action":"force_unhealthy","target_node":"missing.svc:5432"}"#;
        let (status, _) = AdminServer::handle_chaos_request(Some(body), &state)
            .await
            .expect("handler returns Ok");
        assert_eq!(status, 404);
    }

    #[tokio::test]
    async fn test_chaos_400_on_malformed_body() {
        let state = Arc::new(AdminState::new());
        let (status, _) = AdminServer::handle_chaos_request(Some("not json"), &state)
            .await
            .expect("handler returns Ok");
        assert_eq!(status, 400);
    }

    #[tokio::test]
    async fn test_chaos_400_on_unknown_action() {
        let state = Arc::new(AdminState::new());
        let body = r#"{"action":"format_disk","target_node":"x"}"#;
        let (status, _) = AdminServer::handle_chaos_request(Some(body), &state)
            .await
            .expect("handler returns Ok");
        assert_eq!(status, 400);
    }

    // ---- node controls reach the server (Sprinter b251750f1d54) ----

    fn seeded_node(addr: &str) -> NodeHealth {
        NodeHealth {
            address: addr.to_string(),
            healthy: true,
            last_check: chrono::Utc::now(),
            failure_count: 0,
            last_error: None,
            latency_ms: 1.0,
            replication_lag_bytes: None,
            success_count: 0,
            lag_sampled_at: None,
            primary_lsn: None,
            replay_lsn: None,
            replay_lag_ms: None,
        }
    }

    /// A fake server control: validates addresses, records every call and
    /// holds the override map the way the daemon's does.
    struct FakeControl {
        known: Vec<String>,
        calls: parking_lot::Mutex<Vec<(String, Option<OverrideKind>)>>,
        map: crate::node_overrides::NodeOverrides,
    }

    impl FakeControl {
        fn calls(&self) -> Vec<(String, Option<OverrideKind>)> {
            self.calls.lock().clone()
        }
    }

    impl NodeControl for FakeControl {
        fn set_override(&self, addr: &str, override_: Option<NodeOverride>) -> Result<bool> {
            if !self.known.iter().any(|k| k == addr) {
                return Err(ProxyError::Config(format!("Node not found: {}", addr)));
            }
            self.calls
                .lock()
                .push((addr.to_string(), override_.as_ref().map(|o| o.kind)));
            Ok(match override_ {
                Some(o) => {
                    self.map.set(addr, o);
                    false
                }
                None => {
                    self.map.clear(addr);
                    true
                }
            })
        }

        fn overrides(&self) -> HashMap<String, NodeOverride> {
            self.map.snapshot()
        }
    }

    async fn controlled_state(addrs: &[&str]) -> (Arc<AdminState>, Arc<FakeControl>) {
        let state = Arc::new(AdminState::new());
        for addr in addrs {
            state
                .node_health
                .write()
                .await
                .insert(addr.to_string(), seeded_node(addr));
        }
        let control = Arc::new(FakeControl {
            known: addrs.iter().map(|a| a.to_string()).collect(),
            calls: Default::default(),
            map: Default::default(),
        });
        state.with_node_control(control.clone()).await;
        (state, control)
    }

    async fn route(
        state: &Arc<AdminState>,
        method: &str,
        path: &str,
        body: Option<&str>,
    ) -> (u16, serde_json::Value) {
        AdminServer::route_request(method, path, body, state)
            .await
            .expect("handler returns Ok")
    }

    #[tokio::test]
    async fn node_disable_and_enable_reach_the_server_control() {
        let (state, control) = controlled_state(&["a:5432"]).await;
        let (status, body) = route(&state, "POST", "/nodes/a:5432/disable", None).await;
        assert_eq!((status, body["status"].as_str()), (200, Some("disabled")));
        assert_eq!(
            control.calls(),
            vec![("a:5432".to_string(), Some(OverrideKind::Disabled))]
        );
        assert!(!state.node_health.read().await["a:5432"].healthy);

        let (_, nodes) = route(&state, "GET", "/nodes", None).await;
        let entry = &nodes.as_array().unwrap()[0];
        assert_eq!(entry["override"]["kind"], "disabled");
        assert_eq!(entry["healthy"], false);
        let (_, one) = route(&state, "GET", "/nodes/a:5432", None).await;
        assert_eq!(one["override"]["kind"], "disabled");

        let (status, body) = route(&state, "POST", "/nodes/a:5432/enable", None).await;
        assert_eq!((status, body["status"].as_str()), (200, Some("enabled")));
        assert_eq!(
            control.calls().last().unwrap(),
            &("a:5432".to_string(), None)
        );
        assert!(state.node_health.read().await["a:5432"].healthy);
        let (_, nodes) = route(&state, "GET", "/nodes", None).await;
        assert!(nodes.as_array().unwrap()[0].get("override").is_none());
    }

    #[tokio::test]
    async fn chaos_force_and_restore_reach_the_control_and_enable_clears_a_fault() {
        let (state, control) = controlled_state(&["a:5432"]).await;
        let force = r#"{"action":"force_unhealthy","target_node":"a:5432"}"#;
        let (status, _) = route(&state, "POST", "/api/chaos", Some(force)).await;
        assert_eq!(status, 200);
        assert_eq!(
            control.calls(),
            vec![("a:5432".to_string(), Some(OverrideKind::ForceUnhealthy))]
        );
        assert!(!state.node_health.read().await["a:5432"].healthy);
        let (_, listed) = route(&state, "GET", "/api/chaos", None).await;
        assert!(listed.get("a:5432").is_some());

        let restore = r#"{"action":"restore","target_node":"a:5432"}"#;
        let (status, _) = route(&state, "POST", "/api/chaos", Some(restore)).await;
        assert_eq!(status, 200);
        assert_eq!(
            control.calls().last().unwrap(),
            &("a:5432".to_string(), None)
        );
        assert!(state.node_health.read().await["a:5432"].healthy);
        assert!(control.overrides().is_empty());

        // /enable clears a chaos fault too, including this copy's listing.
        route(&state, "POST", "/api/chaos", Some(force)).await;
        let (status, _) = route(&state, "POST", "/nodes/a:5432/enable", None).await;
        assert_eq!(status, 200);
        assert!(control.overrides().is_empty());
        let (_, listed) = route(&state, "GET", "/api/chaos", None).await;
        assert_eq!(listed, serde_json::json!({}));
    }

    #[tokio::test]
    async fn chaos_reset_clears_faults_but_not_an_operational_disable() {
        let (state, control) = controlled_state(&["a:5432", "b:5432", "s:5432"]).await;
        route(&state, "POST", "/nodes/s:5432/disable", None).await;
        for addr in ["a:5432", "b:5432"] {
            let body = format!(r#"{{"action":"force_unhealthy","target_node":"{addr}"}}"#);
            route(&state, "POST", "/api/chaos", Some(&body)).await;
        }
        let (status, body) =
            route(&state, "POST", "/api/chaos", Some(r#"{"action":"reset"}"#)).await;
        assert_eq!(status, 200);
        assert_eq!(body["restored"], serde_json::json!(["a:5432", "b:5432"]));
        let left = control.overrides();
        assert_eq!(left.len(), 1);
        assert_eq!(left["s:5432"].kind, OverrideKind::Disabled);
        assert!(!state.node_health.read().await["s:5432"].healthy);
        assert!(state.node_health.read().await["a:5432"].healthy);
        assert!(state.chaos_overrides.read().await.is_empty());
    }

    #[tokio::test]
    async fn node_controls_404_when_the_server_does_not_know_the_node() {
        let (state, control) = controlled_state(&["a:5432"]).await;
        let (status, body) = route(&state, "POST", "/nodes/zz:1/disable", None).await;
        assert_eq!(status, 404, "{body}");
        let (status, _) = route(&state, "POST", "/nodes/zz:1/enable", None).await;
        assert_eq!(status, 404);
        let force = r#"{"action":"force_unhealthy","target_node":"zz:1"}"#;
        let (status, _) = route(&state, "POST", "/api/chaos", Some(force)).await;
        assert_eq!(status, 404);
        assert!(control.calls().is_empty());
        assert!(state.chaos_overrides.read().await.is_empty());
    }

    #[tokio::test]
    async fn test_shadow_400_on_malformed_body() {
        let (status, _) = AdminServer::handle_shadow_request(Some("not json"))
            .await
            .expect("handler returns Ok");
        assert_eq!(status, 400);
    }

    #[tokio::test]
    async fn test_shadow_500_on_source_unreachable() {
        // Address that nothing is listening on (port 1 = tcpmux,
        // refused by everything reasonable).
        let body = r#"{
            "sql": "SELECT 1",
            "source_host": "127.0.0.1",
            "source_port": 1,
            "shadow_host": "127.0.0.1",
            "shadow_port": 1
        }"#;
        let (status, value) = AdminServer::handle_shadow_request(Some(body))
            .await
            .expect("handler returns Ok");
        assert_eq!(status, 500);
        let err = value["error"].as_str().expect("error field");
        assert!(
            err.contains("source connect"),
            "expected source connect error, got {}",
            err
        );
    }

    #[tokio::test]
    async fn test_shadow_errors_on_empty_body() {
        let err = AdminServer::handle_shadow_request(None).await;
        assert!(err.is_err(), "empty body must surface as Err");
    }

    #[cfg(feature = "anomaly-detection")]
    #[tokio::test]
    async fn test_anomalies_returns_503_when_detector_unattached() {
        let state = Arc::new(AdminState::new());
        let (status, value) = AdminServer::handle_anomalies_list("/anomalies", &state)
            .await
            .expect("handler returns Ok");
        assert_eq!(status, 503);
        assert_eq!(value["error"], "anomaly detector not attached");
    }

    #[cfg(feature = "anomaly-detection")]
    #[tokio::test]
    async fn test_anomalies_returns_attached_detector_events() {
        use crate::anomaly::{AnomalyConfig, AnomalyDetector, QueryObservation};
        let state = Arc::new(AdminState::new());
        let det = Arc::new(AnomalyDetector::new(AnomalyConfig::default()));
        // Seed a SQL injection event into the detector.
        let _ = det.record_query(&QueryObservation {
            tenant: "test".into(),
            fingerprint: "fp".into(),
            sql: "SELECT * FROM users WHERE id = 1 OR 1=1 --".into(),
            timestamp: std::time::Instant::now(),
        });
        state.with_anomaly_detector(det.clone()).await;

        let (status, value) = AdminServer::handle_anomalies_list("/anomalies", &state)
            .await
            .expect("handler returns Ok");
        assert_eq!(status, 200);
        let count = value["count"].as_u64().expect("count field");
        assert!(count > 0, "expected at least one event, got {}", count);
    }

    #[cfg(feature = "anomaly-detection")]
    #[tokio::test]
    async fn test_anomalies_limit_query_string_respected() {
        use crate::anomaly::{AnomalyConfig, AnomalyDetector, QueryObservation};
        let state = Arc::new(AdminState::new());
        let det = Arc::new(AnomalyDetector::new(AnomalyConfig::default()));
        for i in 0..50 {
            let fp = format!("fp{}", i);
            let _ = det.record_query(&QueryObservation {
                tenant: "test".into(),
                fingerprint: fp.into(),
                sql: "SELECT 1".into(),
                timestamp: std::time::Instant::now(),
            });
        }
        state.with_anomaly_detector(det).await;

        let (status, value) = AdminServer::handle_anomalies_list("/anomalies?limit=5", &state)
            .await
            .expect("handler returns Ok");
        assert_eq!(status, 200);
        assert_eq!(value["limit"].as_u64().unwrap(), 5);
        assert_eq!(value["events"].as_array().unwrap().len(), 5);
    }

    /// `GET /api/analytics` must return 503 until the engine is attached, and
    /// then a fixed JSON shape: the operator-facing `analytics_dropped_total`
    /// (samples shed because the ingest queue was full, or whose ingest
    /// panicked) is part of that contract.
    #[cfg(feature = "query-analytics")]
    #[tokio::test]
    async fn test_analytics_response_shape() {
        let state = Arc::new(AdminState::new());
        let (status, _) = AdminServer::handle_analytics("/api/analytics", &state)
            .await
            .expect("handler returns Ok");
        assert_eq!(status, 503);

        let analytics = Arc::new(crate::analytics::QueryAnalytics::with_defaults());
        analytics.record_now(crate::analytics::QueryExecution::new(
            "SELECT * FROM users WHERE id = 1".to_string(),
            std::time::Duration::from_millis(3),
        ));
        state.with_analytics(analytics).await;

        let (status, value) = AdminServer::handle_analytics("/api/analytics?limit=5", &state)
            .await
            .expect("handler returns Ok");
        assert_eq!(status, 200);
        assert_eq!(value["limit"].as_u64().unwrap(), 5);
        assert_eq!(value["top_queries"].as_array().unwrap().len(), 1);
        assert_eq!(value["slow_query_count"].as_u64().unwrap(), 0);
        assert_eq!(value["analytics_dropped_total"].as_u64().unwrap(), 0);
    }

    #[cfg(any(feature = "anomaly-detection", feature = "query-analytics"))]
    #[test]
    fn test_parse_limit_query_helper() {
        assert_eq!(parse_limit_query("/anomalies", 100, 1024), 100);
        assert_eq!(parse_limit_query("/anomalies?limit=42", 100, 1024), 42);
        assert_eq!(parse_limit_query("/anomalies?limit=99999", 100, 1024), 1024);
        assert_eq!(parse_limit_query("/anomalies?limit=abc", 100, 1024), 100);
        assert_eq!(
            parse_limit_query("/anomalies?other=x&limit=7", 100, 1024),
            7
        );
    }

    // Guards the embedded dashboard's admin-token support (P1-11b): the served
    // UI must carry the sessionStorage key + fetch wrapper so every panel keeps
    // working when `admin_token` is set. If a future regeneration of
    // `admin_ui.html` drops the token plumbing this test goes red.
    #[test]
    fn test_admin_ui_html_contains_token_handling() {
        assert!(
            ADMIN_UI_HTML.contains("helios_admin_token"),
            "admin UI must inject the admin bearer token via the helios_admin_token key"
        );
    }

    // Guards the embedded dashboard's stored-XSS fix: every backend/attacker-
    // derived string interpolated into an innerHTML template is routed through
    // the `esc()` HTML-escape helper. The anomaly panel in particular renders
    // attacker-influenced fields (fingerprint, sql_excerpt) via innerHTML, so
    // if a future regeneration of `admin_ui.html` drops the helper this test
    // goes red before the sink can be exploited.
    #[test]
    fn test_admin_ui_html_contains_esc_helper() {
        assert!(
            ADMIN_UI_HTML.contains("function esc("),
            "admin UI must define the esc() HTML-escape helper to prevent stored XSS in innerHTML sinks"
        );
    }

    #[cfg(feature = "edge-proxy")]
    async fn edge_state() -> Arc<AdminState> {
        use crate::edge::{EdgeCache, EdgeRegistry};
        use std::time::Duration;
        let s = Arc::new(AdminState::new());
        let cache = Arc::new(EdgeCache::new(100));
        let registry = Arc::new(EdgeRegistry::new(8, Duration::from_secs(60)));
        s.with_edge(cache, registry).await;
        s
    }

    #[cfg(feature = "edge-proxy")]
    #[tokio::test]
    async fn test_edge_status_returns_empty_lists_initially() {
        let s = edge_state().await;
        let (status, value) = AdminServer::handle_edge_status(&s)
            .await
            .expect("handler returns Ok");
        assert_eq!(status, 200);
        assert_eq!(value["edge_count"].as_u64().unwrap(), 0);
        assert_eq!(value["registered"].as_array().unwrap().len(), 0);
        assert!(value["cache"].is_object(), "cache stats present");
    }

    #[cfg(feature = "edge-proxy")]
    #[tokio::test]
    async fn test_edge_register_then_status_lists_edge() {
        let s = edge_state().await;
        let body = r#"{"edge_id":"e1","region":"us-east","base_url":"https://e1.svc"}"#;
        let (status, _) = AdminServer::handle_edge_register(Some(body), &s)
            .await
            .expect("handler ok");
        assert_eq!(status, 201);
        let (status2, value2) = AdminServer::handle_edge_status(&s).await.unwrap();
        assert_eq!(status2, 200);
        assert_eq!(value2["edge_count"].as_u64().unwrap(), 1);
        assert_eq!(value2["registered"][0]["edge_id"].as_str().unwrap(), "e1");
    }

    #[cfg(feature = "edge-proxy")]
    #[tokio::test]
    async fn test_edge_register_400_on_malformed_body() {
        let s = edge_state().await;
        let (status, _) = AdminServer::handle_edge_register(Some("not json"), &s)
            .await
            .expect("handler ok");
        assert_eq!(status, 400);
    }

    #[cfg(feature = "edge-proxy")]
    #[tokio::test]
    async fn test_edge_invalidate_drops_local_cache_entries() {
        use crate::edge::{CacheEntry, CacheKey};
        use std::time::{Duration, Instant};
        let s = edge_state().await;
        // Seed an entry into the local cache.
        let cache = s.edge_cache.read().await.clone().unwrap();
        cache.insert(
            CacheKey::new("fp1", "p1"),
            CacheEntry {
                version: 1,
                response_bytes: bytes::Bytes::from_static(b"row"),
                tables: vec!["users".into()],
                expires_at: Instant::now() + Duration::from_secs(60),
            },
        );
        assert!(cache.get(&CacheKey::new("fp1", "p1")).is_some());

        let body = r#"{"tables":["users"]}"#;
        let (status, value) = AdminServer::handle_edge_invalidate(Some(body), &s)
            .await
            .expect("handler ok");
        assert_eq!(status, 200);
        assert_eq!(value["dropped_local"].as_u64().unwrap(), 1);
        assert!(cache.get(&CacheKey::new("fp1", "p1")).is_none());
    }

    #[cfg(feature = "edge-proxy")]
    #[tokio::test]
    async fn test_edge_invalidate_503_when_cache_unattached() {
        let s = Arc::new(AdminState::new());
        let body = r#"{"tables":["users"]}"#;
        let (status, _) = AdminServer::handle_edge_invalidate(Some(body), &s)
            .await
            .expect("handler ok");
        assert_eq!(status, 503);
    }

    // ---- edge SSE subscribe: query parsing + gate behaviour ----

    #[cfg(feature = "edge-proxy")]
    #[test]
    fn test_parse_query_params_decodes_and_defaults() {
        let p = parse_query_params(
            "/api/edge/subscribe?edge_id=e1&region=us-east&base_url=http%3A%2F%2Fe1.svc%3A9090",
        );
        assert_eq!(p.get("edge_id").unwrap(), "e1");
        assert_eq!(p.get("region").unwrap(), "us-east");
        assert_eq!(p.get("base_url").unwrap(), "http://e1.svc:9090");
        // No query string at all -> empty map.
        assert!(parse_query_params("/api/edge/subscribe").is_empty());
        // Key without '=' is ignored; truncated / invalid escapes pass
        // through literally.
        let p2 = parse_query_params("/x?flag&edge_id=a%2&b=%zz");
        assert!(!p2.contains_key("flag"));
        assert_eq!(p2.get("edge_id").unwrap(), "a%2");
        assert_eq!(p2.get("b").unwrap(), "%zz");
    }

    /// Drive one raw HTTP request through `handle_connection` over a
    /// real localhost socket (the SSE route is intercepted there,
    /// before `route_request`, so handler-level tests can't reach it).
    #[cfg(feature = "edge-proxy")]
    async fn connect_admin(state: Arc<AdminState>) -> tokio::net::TcpStream {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let (stream, peer) = listener.accept().await.unwrap();
            let _ = AdminServer::handle_connection(stream, peer, state).await;
        });
        tokio::net::TcpStream::connect(addr).await.unwrap()
    }

    /// Read from `stream` until `needle` appears (or a 2s deadline)
    /// and return everything read so far.
    #[cfg(feature = "edge-proxy")]
    async fn read_until(stream: &mut tokio::net::TcpStream, needle: &str) -> String {
        let mut buf = Vec::new();
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(2);
        loop {
            let mut chunk = [0u8; 1024];
            let n = tokio::time::timeout_at(deadline, stream.read(&mut chunk))
                .await
                .expect("read timed out")
                .expect("read failed");
            if n == 0 {
                break;
            }
            buf.extend_from_slice(&chunk[..n]);
            if String::from_utf8_lossy(&buf).contains(needle) {
                break;
            }
        }
        String::from_utf8_lossy(&buf).into_owned()
    }

    #[cfg(feature = "edge-proxy")]
    #[tokio::test]
    async fn test_edge_subscribe_unauthenticated_gets_401() {
        let s = edge_state().await;
        *s.auth_token.write().await = Some("s3cret".to_string());
        let mut c = connect_admin(s).await;
        c.write_all(b"GET /api/edge/subscribe?edge_id=e1 HTTP/1.1\r\n\r\n")
            .await
            .unwrap();
        let resp = read_until(&mut c, "401").await;
        assert!(resp.starts_with("HTTP/1.1 401"), "got: {resp}");
    }

    #[cfg(feature = "edge-proxy")]
    #[tokio::test]
    async fn test_edge_subscribe_400_without_edge_id() {
        let s = edge_state().await;
        let mut c = connect_admin(s).await;
        c.write_all(b"GET /api/edge/subscribe?region=us-east HTTP/1.1\r\n\r\n")
            .await
            .unwrap();
        let resp = read_until(&mut c, "edge_id").await;
        assert!(resp.starts_with("HTTP/1.1 400"), "got: {resp}");
        assert!(resp.contains("edge_id query parameter is required"));
    }

    #[cfg(feature = "edge-proxy")]
    #[tokio::test]
    async fn test_edge_subscribe_503_when_registry_full() {
        use crate::edge::{EdgeCache, EdgeRegistry};
        let s = Arc::new(AdminState::new());
        s.with_edge(
            Arc::new(EdgeCache::new(16)),
            Arc::new(EdgeRegistry::new(1, std::time::Duration::from_secs(60))),
        )
        .await;
        let registry = s.edge_registry.read().await.clone().unwrap();
        // Occupy the single slot; the receiver must stay alive so the
        // subscribe below hits CapacityExceeded, not a pruned slot.
        let _held = registry.register("occupant", "r", "u", "ts").unwrap();
        let mut c = connect_admin(s).await;
        c.write_all(b"GET /api/edge/subscribe?edge_id=e2 HTTP/1.1\r\n\r\n")
            .await
            .unwrap();
        let resp = read_until(&mut c, "full").await;
        assert!(resp.starts_with("HTTP/1.1 503"), "got: {resp}");
    }

    #[cfg(feature = "edge-proxy")]
    #[tokio::test]
    async fn test_edge_subscribe_streams_preamble_and_invalidations() {
        let s = edge_state().await;
        *s.auth_token.write().await = Some("s3cret".to_string());
        let registry = s.edge_registry.read().await.clone().unwrap();
        let mut c = connect_admin(s).await;
        c.write_all(
            b"GET /api/edge/subscribe?edge_id=e1&region=eu&base_url=http%3A%2F%2Fe1 HTTP/1.1\r\nAuthorization: Bearer s3cret\r\n\r\n",
        )
        .await
        .unwrap();
        let preamble = read_until(&mut c, "\r\n\r\n").await;
        assert!(preamble.starts_with("HTTP/1.1 200 OK"), "got: {preamble}");
        assert!(preamble.contains("Content-Type: text/event-stream"));

        // Registration (with percent-decoded params) happened before the
        // preamble was written, so it's visible once we've read it — and
        // the receiver is held open by the handler.
        let nodes = registry.list();
        assert_eq!(nodes.len(), 1);
        assert_eq!(nodes[0].edge_id, "e1");
        assert_eq!(nodes[0].region, "eu");
        assert_eq!(nodes[0].base_url, "http://e1");

        // The subscribe-time hello frame arrives first: an invalidate
        // event carrying the home's per-boot epoch (never 0) so a
        // reconnecting edge detects restarts and re-syncs immediately.
        // (Its bytes may already have ridden along with the preamble
        // read — accumulate until the frame's closing brace.)
        let mut hello = preamble;
        if !hello.contains("}\n\n") {
            hello.push_str(&read_until(&mut c, "}\n\n").await);
        }
        assert!(hello.contains("event: invalidate"), "got: {hello}");
        assert!(hello.contains("\"epoch\":"), "got: {hello}");
        assert!(
            !hello.contains("\"epoch\":0}"),
            "hello epoch must be non-zero: {hello}"
        );

        // A broadcast arrives as an SSE invalidate frame.
        let (sent, _) = registry
            .broadcast(InvalidationEvent {
                seq: 0,
                up_to_version: 7,
                tables: vec!["users".into()],
                committed_at: "ts".into(),
                epoch: 0,
            })
            .await;
        assert_eq!(sent, 1);
        let frame = read_until(&mut c, "\"up_to_version\":7").await;
        assert!(frame.contains("event: invalidate"), "got: {frame}");
        assert!(frame.contains("\"up_to_version\":7"), "got: {frame}");
    }

    #[test]
    fn forward_sql_body_len_capped_at_admin_limit() {
        // Exactly at the cap is accepted, one byte over is rejected.
        assert_eq!(AdminServer::check_forward_body_len(0).unwrap(), 0);
        let cap = AdminServer::MAX_ADMIN_BODY_BYTES;
        assert_eq!(AdminServer::check_forward_body_len(cap).unwrap(), cap);
        let err = AdminServer::check_forward_body_len(cap + 1).unwrap_err();
        assert!(err.to_string().contains("413"), "unexpected error: {err}");
        // The hostile declaration this guard exists for: a peer-chosen
        // Content-Length that would size a multi-gigabyte zero-filled Vec.
        let err = AdminServer::check_forward_body_len(usize::MAX).unwrap_err();
        assert!(err.to_string().contains("413"), "unexpected error: {err}");
    }

    /// Spawn a one-shot HTTP responder that replies with `headers`
    /// (already CRLF-terminated, without the blank line) plus `body`.
    async fn spawn_sql_backend(headers: String, body: &'static [u8]) -> String {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            // Read whatever the proxy sends so its writes complete.
            let mut buf = [0u8; 4096];
            let _ = sock.read(&mut buf).await;
            let _ = sock.write_all(headers.as_bytes()).await;
            let _ = sock.write_all(b"\r\n").await;
            let _ = sock.write_all(body).await;
        });
        format!("http://{addr}/api/sql")
    }

    #[tokio::test]
    async fn forward_sql_request_parses_bounded_response() {
        let body = br#"{"rows":[]}"#;
        let url = spawn_sql_backend(
            format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n",
                body.len()
            ),
            body,
        )
        .await;
        let value = AdminServer::forward_sql_request(&url, "SELECT 1")
            .await
            .expect("well-formed backend response must still parse");
        assert!(value["rows"].as_array().unwrap().is_empty());
    }

    #[tokio::test]
    async fn forward_sql_request_rejects_oversized_content_length() {
        // Backend declares more body than the admin cap allows and then sends
        // nothing: the old code allocated `vec![0u8; content_length]` first.
        let url = spawn_sql_backend(
            format!(
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n",
                AdminServer::MAX_ADMIN_BODY_BYTES + 1
            ),
            b"",
        )
        .await;
        let err = AdminServer::forward_sql_request(&url, "SELECT 1")
            .await
            .expect_err("oversized Content-Length must be rejected before allocating");
        assert!(err.to_string().contains("413"), "unexpected error: {err}");
    }
}

#[cfg(test)]
mod session_policy_counter_tests {
    use super::*;

    #[tokio::test]
    async fn json_and_prometheus_report_attached_policy_counters() {
        let state = Arc::new(AdminState::new());
        let (_, initial) = AdminServer::route_request("GET", "/metrics", None, &state)
            .await
            .unwrap();
        assert_eq!(initial["copy_input_timeouts"], 0);
        assert_eq!(initial["query_cache_context_bypassed"], 0);
        let counters = Arc::new(crate::server::SessionPolicyCounters::default());
        counters.copy_input_timeouts.store(2, Ordering::Relaxed);
        counters
            .query_cache_context_bypassed
            .store(3, Ordering::Relaxed);
        counters.sessions_drained.store(4, Ordering::Relaxed);
        state.with_session_policy(counters).await;
        let (_, json) = AdminServer::route_request("GET", "/metrics", None, &state)
            .await
            .unwrap();
        assert_eq!(json["copy_input_timeouts"], 2);
        assert_eq!(json["query_cache_context_bypassed"], 3);
        assert_eq!(json["sessions_drained"], 4);
        assert_eq!(json["draining"], false);
        let (_, json) = AdminServer::route_request("GET", "/metrics/prometheus", None, &state)
            .await
            .unwrap();
        let text = json["text"].as_str().unwrap();
        for metric in [
            "heliosdb_proxy_copy_input_timeouts_total 2",
            "heliosdb_proxy_query_cache_context_bypassed_total 3",
            "heliosdb_proxy_sessions_drained_total 4",
        ] {
            assert!(text.lines().any(|line| line == metric), "missing {metric}");
        }
    }

    /// A draining process is not ready, whatever its nodes' health, and says
    /// so: a load balancer stops sending it connections its closed listener
    /// would refuse.
    #[tokio::test]
    async fn readiness_is_503_while_draining() {
        let state = Arc::new(AdminState::new());
        state
            .config_snapshot
            .write()
            .await
            .nodes
            .push(NodeSnapshot {
                address: "localhost:5432".to_string(),
                role: "Primary".to_string(),
                weight: 100,
                enabled: true,
            });
        state.node_health.write().await.insert(
            "localhost:5432".to_string(),
            NodeHealth {
                address: "localhost:5432".to_string(),
                healthy: true,
                last_check: chrono::Utc::now(),
                failure_count: 0,
                last_error: None,
                latency_ms: 1.0,
                replication_lag_bytes: None,
                success_count: 0,
                lag_sampled_at: None,
                primary_lsn: None,
                replay_lsn: None,
                replay_lag_ms: None,
            },
        );
        let counters = Arc::new(crate::server::SessionPolicyCounters::default());
        state.with_session_policy(counters.clone()).await;
        let (status, _) = AdminServer::route_request("GET", "/health/ready", None, &state)
            .await
            .unwrap();
        assert_eq!(status, 200);
        counters.draining.store(true, Ordering::Relaxed);
        for path in ["/health/ready", "/readyz"] {
            let (status, body) = AdminServer::route_request("GET", path, None, &state)
                .await
                .unwrap();
            assert_eq!(status, 503, "{path}");
            assert_eq!(body["message"], "Proxy is draining", "{path}");
        }
        let (_, json) = AdminServer::route_request("GET", "/metrics", None, &state)
            .await
            .unwrap();
        assert_eq!(json["draining"], true);
    }

    async fn admin_http_exchange(
        state: Arc<AdminState>,
        probe_only: bool,
        raw_req: &str,
    ) -> String {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (stream, peer) = listener.accept().await.unwrap();
            let _ =
                AdminServer::handle_connection_inner(stream, peer, state, probe_only, None).await;
        });
        let mut client = tokio::net::TcpStream::connect(addr).await.unwrap();
        client.write_all(raw_req.as_bytes()).await.unwrap();
        let mut resp = Vec::new();
        client.read_to_end(&mut resp).await.unwrap();
        server.await.unwrap();
        String::from_utf8(resp).unwrap()
    }

    #[tokio::test]
    async fn prometheus_wire_serves_text_plain_by_default_and_json_when_requested() {
        let state = Arc::new(AdminState::new());
        state.metrics.write().await.queries_processed = 42;

        let raw_text = admin_http_exchange(
            state.clone(),
            false,
            "GET /metrics/prometheus HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n",
        )
        .await;
        assert!(raw_text.starts_with("HTTP/1.1 200 OK\r\n"), "{raw_text}");
        assert!(
            raw_text.contains("Content-Type: text/plain; version=0.0.4; charset=utf-8\r\n"),
            "{raw_text}"
        );
        let (_, body) = raw_text.split_once("\r\n\r\n").unwrap();
        assert!(
            !body.starts_with('{'),
            "raw Prometheus text expected: {body}"
        );
        assert!(body.contains("heliosdb_proxy_queries_total 42\n"), "{body}");

        let json_mode = admin_http_exchange(
            state,
            false,
            "GET /metrics/prometheus?format=json HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n",
        )
        .await;
        assert!(json_mode.starts_with("HTTP/1.1 200 OK\r\n"), "{json_mode}");
        assert!(
            json_mode.contains("Content-Type: application/json\r\n"),
            "{json_mode}"
        );
        let (_, json_body) = json_mode.split_once("\r\n\r\n").unwrap();
        let parsed: serde_json::Value = serde_json::from_str(json_body).unwrap();
        assert!(
            parsed["text"]
                .as_str()
                .unwrap()
                .contains("heliosdb_proxy_queries_total 42\n"),
            "{parsed}"
        );
    }

    #[tokio::test]
    async fn health_live_and_ready_are_token_exempt_and_401_is_json() {
        let state = Arc::new(AdminState::new());
        state.with_auth_token(Some("s3cret".to_string())).await;
        state
            .config_snapshot
            .write()
            .await
            .nodes
            .push(NodeSnapshot {
                address: "127.0.0.1:5432".to_string(),
                role: "Primary".to_string(),
                weight: 100,
                enabled: true,
            });
        state.node_health.write().await.insert(
            "127.0.0.1:5432".to_string(),
            NodeHealth {
                address: "127.0.0.1:5432".to_string(),
                healthy: true,
                last_check: chrono::Utc::now(),
                failure_count: 0,
                last_error: None,
                latency_ms: 1.0,
                replication_lag_bytes: None,
                success_count: 1,
                lag_sampled_at: None,
                primary_lsn: None,
                replay_lsn: None,
                replay_lag_ms: None,
            },
        );

        for path in [
            "/health",
            "/healthz",
            "/livez",
            "/readyz",
            "/health/live",
            "/health/ready",
        ] {
            let resp = admin_http_exchange(
                state.clone(),
                false,
                &format!("GET {path} HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n"),
            )
            .await;
            assert!(
                resp.starts_with("HTTP/1.1 200 OK\r\n"),
                "probe {path} must be token-exempt, got: {resp}"
            );
        }

        let unauth = admin_http_exchange(
            state,
            false,
            "GET /config HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n",
        )
        .await;
        assert!(
            unauth.starts_with("HTTP/1.1 401 Unauthorized\r\n"),
            "{unauth}"
        );
        assert!(
            unauth.contains("Content-Type: application/json\r\n"),
            "{unauth}"
        );
    }

    #[tokio::test]
    async fn readiness_requires_a_healthy_writable_primary() {
        let state = Arc::new(AdminState::new());
        state.config_snapshot.write().await.nodes = vec![
            NodeSnapshot {
                address: "primary:5432".to_string(),
                role: "Primary".to_string(),
                weight: 100,
                enabled: true,
            },
            NodeSnapshot {
                address: "standby:5432".to_string(),
                role: "Standby".to_string(),
                weight: 100,
                enabled: true,
            },
        ];
        {
            let mut health = state.node_health.write().await;
            health.insert(
                "primary:5432".to_string(),
                NodeHealth {
                    address: "primary:5432".to_string(),
                    healthy: false,
                    last_check: chrono::Utc::now(),
                    failure_count: 3,
                    last_error: Some("down".into()),
                    latency_ms: 0.0,
                    replication_lag_bytes: None,
                    success_count: 0,
                    lag_sampled_at: None,
                    primary_lsn: None,
                    replay_lsn: None,
                    replay_lag_ms: None,
                },
            );
            health.insert(
                "standby:5432".to_string(),
                NodeHealth {
                    address: "standby:5432".to_string(),
                    healthy: true,
                    last_check: chrono::Utc::now(),
                    failure_count: 0,
                    last_error: None,
                    latency_ms: 1.0,
                    replication_lag_bytes: Some(0),
                    success_count: 1,
                    lag_sampled_at: None,
                    primary_lsn: None,
                    replay_lsn: None,
                    replay_lag_ms: None,
                },
            );
        }

        for path in ["/readyz", "/health/ready"] {
            let (status, body) = AdminServer::route_request("GET", path, None, &state)
                .await
                .unwrap();
            assert_eq!(
                status, 503,
                "standby-only must not report ready on {path}: {body}"
            );
            assert_eq!(body["ready"], false);
        }

        state
            .node_health
            .write()
            .await
            .get_mut("primary:5432")
            .unwrap()
            .healthy = true;
        for path in ["/readyz", "/health/ready"] {
            let (status, body) = AdminServer::route_request("GET", path, None, &state)
                .await
                .unwrap();
            assert_eq!(status, 200, "{path}: {body}");
            assert_eq!(body["ready"], true);
        }
    }

    #[tokio::test]
    async fn probe_fast_lane_serves_health_probes_and_rejects_general_routes() {
        let state = Arc::new(AdminState::new());
        let live = admin_http_exchange(
            state.clone(),
            true,
            "GET /health/live HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n",
        )
        .await;
        assert!(live.starts_with("HTTP/1.1 200 OK\r\n"), "{live}");

        let denied = admin_http_exchange(
            state,
            true,
            "GET /config HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n",
        )
        .await;
        assert!(
            denied.starts_with("HTTP/1.1 503 Service Unavailable\r\n"),
            "{denied}"
        );
        assert!(
            denied.contains("admin connection limit reached"),
            "{denied}"
        );
    }

    #[tokio::test]
    async fn replay_endpoint_enforces_concurrency_cap_with_429() {
        let state = Arc::new(AdminState::new());
        state.config_snapshot.write().await.tr_enabled = true;
        let mut held = Vec::new();
        for _ in 0..AdminState::MAX_CONCURRENT_ADMIN_REPLAYS {
            held.push(state.replay_semaphore.try_acquire().unwrap());
        }
        let body = r#"{"from":"2026-09-01T00:00:00Z","to":"2026-09-02T00:00:00Z","target_host":"127.0.0.1","target_port":5432}"#;
        let req = format!(
            "POST /api/replay HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
            body.len()
        );
        let resp = admin_http_exchange(state.clone(), false, &req).await;
        assert!(
            resp.starts_with("HTTP/1.1 429 Too Many Requests\r\n"),
            "{resp}"
        );
        assert!(
            resp.contains("too many concurrent /api/replay requests"),
            "{resp}"
        );
        drop(held);
    }

    #[tokio::test]
    async fn admin_server_serves_probes_during_drain_and_stops_on_shutdown() {
        let probe = crate::server::bind_reuseport("127.0.0.1:0").unwrap();
        let addr = probe.local_addr().unwrap().to_string();
        drop(probe);
        let state = Arc::new(AdminState::new());
        let drain = crate::gateway_drain::GatewayDrain::new();
        let server = Arc::new(AdminServer::new(addr.clone(), state).with_drain(drain.clone()));
        let server_run = server.clone();
        let task = tokio::spawn(async move { server_run.run().await });

        let mut client = loop {
            match tokio::net::TcpStream::connect(&addr).await {
                Ok(s) => break s,
                Err(_) => tokio::time::sleep(std::time::Duration::from_millis(10)).await,
            }
        };
        client
            .write_all(b"GET /livez HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n")
            .await
            .unwrap();
        let mut out = Vec::new();
        client.read_to_end(&mut out).await.unwrap();
        assert!(String::from_utf8_lossy(&out).starts_with("HTTP/1.1 200 OK\r\n"));

        drain.close();
        let mut drain_probe = tokio::net::TcpStream::connect(&addr).await.unwrap();
        drain_probe
            .write_all(b"GET /livez HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n")
            .await
            .unwrap();
        let mut drain_out = Vec::new();
        drain_probe.read_to_end(&mut drain_out).await.unwrap();
        assert!(String::from_utf8_lossy(&drain_out).starts_with("HTTP/1.1 200 OK\r\n"));

        server.shutdown();
        tokio::time::timeout(std::time::Duration::from_secs(5), task)
            .await
            .expect("AdminServer::run returns on shutdown()")
            .unwrap()
            .unwrap();
    }

    #[tokio::test]
    async fn promotion_candidates_and_history_endpoints_return_ranked_views() {
        let state = Arc::new(AdminState::new());
        let status = Arc::new(parking_lot::Mutex::new(
            crate::auto_promote::PromoterStatus {
                enabled: true,
                state: "idle".to_string(),
                candidates: vec![crate::auto_promote::PromotionCandidateView {
                    address: "10.0.0.2:5432".to_string(),
                    priority: 100,
                    synchronous: true,
                    lag_bytes: Some(0),
                    eligible: true,
                    index: 0,
                }],
                history: vec![crate::auto_promote::PromotionHistoryEntry {
                    at: chrono::Utc::now(),
                    old_primary: "10.0.0.1:5432".to_string(),
                    target: Some("10.0.0.2:5432".to_string()),
                    outcome: "promoted".to_string(),
                    fenced: false,
                }],
                ..Default::default()
            },
        ));
        *state.promoter.write().await = Some(status);

        let c_resp = admin_http_exchange(
            state.clone(),
            false,
            "GET /api/promotion/candidates HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n",
        )
        .await;
        assert!(c_resp.starts_with("HTTP/1.1 200 OK\r\n"), "{c_resp}");
        assert!(c_resp.contains("10.0.0.2:5432"), "{c_resp}");
        assert!(c_resp.contains("\"synchronous\":true"), "{c_resp}");

        let h_resp = admin_http_exchange(
            state,
            false,
            "GET /api/promotion/history HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n",
        )
        .await;
        assert!(h_resp.starts_with("HTTP/1.1 200 OK\r\n"), "{h_resp}");
        assert!(h_resp.contains("\"outcome\":\"promoted\""), "{h_resp}");
    }

    #[tokio::test]
    async fn upgrade_endpoints_start_list_get_and_cancel_job() {
        let state = Arc::new(AdminState::new());
        let gate = Arc::new(crate::switchover_buffer::SwitchoverBuffer::new(
            Default::default(),
        ));
        let tmpl = crate::backend::BackendConfig {
            host: "127.0.0.1".to_string(),
            port: 5432,
            user: "postgres".to_string(),
            password: None,
            database: None,
            application_name: None,
            tls_mode: crate::backend::TlsMode::Disable,
            connect_timeout: std::time::Duration::from_secs(2),
            query_timeout: std::time::Duration::from_secs(5),
            tls_config: crate::backend::tls::default_client_config(),
        };
        let orch = Arc::new(crate::upgrade_orchestrator::UpgradeOrchestrator::new(
            gate, tmpl,
        ));
        state.with_upgrade_orchestrator(orch).await;
        let mut cfg = ProxyConfig::default();
        cfg.add_node("127.0.0.1:15432", "primary").unwrap();
        *state.proxy_config.write().await = Some(cfg);

        let body = serde_json::json!({
            "from_version": 17,
            "to_version": 18,
            "from_address": "",
            "to_address": "127.0.0.1:15439"
        })
        .to_string();
        let start_req = format!(
            "POST /api/upgrade/start HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
            body.len()
        );
        let start_resp = admin_http_exchange(state.clone(), false, &start_req).await;
        assert!(
            start_resp.starts_with("HTTP/1.1 200 OK\r\n"),
            "{start_resp}"
        );
        let start_json: serde_json::Value =
            serde_json::from_str(start_resp.split("\r\n\r\n").nth(1).unwrap()).unwrap();
        let id = start_json["id"].as_str().unwrap();
        assert_eq!(start_json["job"]["from_address"], "127.0.0.1:15432");

        let get_resp = admin_http_exchange(
            state.clone(),
            false,
            &format!("GET /api/upgrade/{id} HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n"),
        )
        .await;
        assert!(get_resp.starts_with("HTTP/1.1 200 OK\r\n"), "{get_resp}");
        assert!(get_resp.contains("127.0.0.1:15439"), "{get_resp}");

        let list_resp = admin_http_exchange(
            state.clone(),
            false,
            "GET /api/upgrade HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n",
        )
        .await;
        assert!(list_resp.contains(id), "{list_resp}");

        let cancel_body = r#"{"reason":"drill"}"#;
        let cancel_req = format!(
            "POST /api/upgrade/{id}/cancel HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{cancel_body}",
            cancel_body.len()
        );
        let cancel_resp = admin_http_exchange(state, false, &cancel_req).await;
        assert!(
            cancel_resp.starts_with("HTTP/1.1 200 OK\r\n"),
            "{cancel_resp}"
        );
        assert!(cancel_resp.contains("cancelled: drill"), "{cancel_resp}");
    }

    #[tokio::test]
    async fn fleet_session_handoff_verifies_hmac_and_imports_bundle() {
        let mut cfg = crate::config::ProxyConfig::default();
        cfg.add_node("127.0.0.1:5432", "primary").unwrap();
        cfg.fleet.enabled = true;
        cfg.fleet.secret = Some("fleet-handoff-key".into());
        cfg.fleet.session_migrate_enabled = true;
        let fleet = Arc::new(crate::fleet::FleetCoordinator::new(Arc::new(cfg)));
        let migrator = Arc::new(crate::session_migrate::SessionMigrate::new());
        fleet.attach_session_migrate(migrator.clone());

        let state = Arc::new(AdminState::new());
        state.with_fleet(fleet).await;

        let sid = uuid::Uuid::new_v4();
        let session = crate::session_migrate::SessionState::new(
            sid,
            "alice".into(),
            "appdb".into(),
            crate::NodeId::new(),
        );
        let bundle = crate::session_migrate::SessionHandoffBundle::seal(
            session,
            0x1234,
            Some("fleet-handoff-key"),
        );
        let body = serde_json::to_string(&bundle).unwrap();

        // Missing signature fails closed with 401.
        let unsigned_req = format!(
            "POST /api/fleet/session_handoff HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
            body.len()
        );
        let resp = admin_http_exchange(state.clone(), false, &unsigned_req).await;
        assert!(resp.starts_with("HTTP/1.1 401"), "{resp}");

        // Valid HMAC signature + valid ResumeToken imports session.
        let (ts, sig) = crate::fleet::FleetCoordinator::sign_request(
            "fleet-handoff-key",
            "POST",
            "/api/fleet/session_handoff",
            body.as_bytes(),
        );
        let signed_req = format!(
            "POST /api/fleet/session_handoff HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Type: application/json\r\n{}: {ts}\r\n{}: {sig}\r\nContent-Length: {}\r\n\r\n{body}",
            crate::fleet::FLEET_TIMESTAMP_HEADER,
            crate::fleet::FLEET_SIGNATURE_HEADER,
            body.len()
        );
        let ok_resp = admin_http_exchange(state, false, &signed_req).await;
        assert!(ok_resp.starts_with("HTTP/1.1 200 OK\r\n"), "{ok_resp}");
        assert!(ok_resp.contains("\"accepted\":true"), "{ok_resp}");
        assert!(migrator.received_session(&sid).await.is_some());
    }

    #[tokio::test]
    async fn upgrade_tick_flips_and_rolls_back_mirror_on_draining_failure() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let gate = Arc::new(crate::switchover_buffer::SwitchoverBuffer::new(
            crate::switchover_buffer::BufferConfig::default(),
        ));
        let barrier = crate::upgrade_orchestrator::PlannedMoveBarrier::new(gate);
        let tmpl = crate::backend::BackendConfig {
            host: "127.0.0.1".to_string(),
            port: 5432,
            user: "postgres".to_string(),
            password: None,
            database: None,
            application_name: None,
            tls_mode: crate::backend::TlsMode::Disable,
            connect_timeout: std::time::Duration::from_millis(200),
            query_timeout: std::time::Duration::from_secs(2),
            tls_config: crate::backend::tls::default_client_config(),
        };
        let orch = Arc::new(
            crate::upgrade_orchestrator::UpgradeOrchestrator::with_barrier(barrier.clone(), tmpl),
        );
        let cutover = Arc::new(arc_swap::ArcSwap::from_pointee(None));
        let mirror = crate::mirror::spawn(crate::config::MirrorConfig {
            enabled: true,
            backend_host: "127.0.0.1".into(),
            backend_port: 1,
            backend_user: "postgres".into(),
            sample_rate: 1.0,
            writes_only: true,
            queue_size: 16,
            ..crate::config::MirrorConfig::default()
        });

        let state = Arc::new(AdminState::new());
        state.with_planned_move_barrier(barrier).await;
        state.with_upgrade_orchestrator(orch.clone()).await;
        state.with_cutover(cutover.clone()).await;
        state
            .with_migration(MigrationInfo {
                target: mirror.target().to_string(),
                writes_only: mirror.writes_only(),
                metrics: mirror.metrics.clone(),
                config: crate::config::MirrorConfig::default(),
                cutover: cutover.clone(),
                cutover_target: crate::mirror::CutoverTarget {
                    addr: "127.0.0.1:1".into(),
                    user: "postgres".into(),
                    password: None,
                    database: None,
                },
                mirror: Some(mirror.clone()),
            })
            .await;

        // 1. Draining tick whose target is unreachable flips then rolls back cleanly.
        let closed = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let closed_addr = closed.local_addr().unwrap().to_string();
        drop(closed);
        let fail_id = orch
            .start(crate::upgrade_orchestrator::PlanRequest {
                from_version: 17,
                to_version: 18,
                from_address: "127.0.0.1:15432".into(),
                to_address: closed_addr,
            })
            .unwrap();
        orch.set_state_for_test(fail_id, crate::upgrade_orchestrator::UpgradeState::Draining);

        let (status, fail_body) =
            AdminServer::handle_upgrade_tick(&format!("/api/upgrade/{fail_id}/tick"), &state)
                .await
                .unwrap();
        assert_eq!(status, 200, "{fail_body}");
        assert_eq!(fail_body["state"], "failed", "{fail_body}");
        assert!(
            !mirror.is_flipped(),
            "failed upgrade retire must call mirror.rollback_flip()"
        );
        assert_eq!(mirror.flip_epoch(), 1);
        assert!(cutover.load().is_none());

        // 2. Draining tick whose target answers succeeds and keeps mirror flipped.
        let ok_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let ok_addr = ok_listener.local_addr().unwrap().to_string();
        let ok_task = tokio::spawn(async move {
            while let Ok((mut sock, _)) = ok_listener.accept().await {
                tokio::spawn(async move {
                    let len = sock.read_u32().await.ok()? as usize;
                    let mut startup = vec![0u8; len.saturating_sub(4)];
                    sock.read_exact(&mut startup).await.ok()?;
                    sock.write_all(b"R\0\0\0\x08\0\0\0\0Z\0\0\0\x05I")
                        .await
                        .ok()?;
                    while let Ok(tag) = sock.read_u8().await {
                        let len = sock.read_u32().await.ok()? as usize;
                        let mut body = vec![0u8; len.saturating_sub(4)];
                        sock.read_exact(&mut body).await.ok()?;
                        match tag {
                            b'X' => return Some(()),
                            b'Q' => {
                                let mut out = vec![b'C', 0, 0, 0, 7];
                                out.extend_from_slice(b"OK\0");
                                out.extend_from_slice(b"Z\0\0\0\x05I");
                                sock.write_all(&out).await.ok()?;
                            }
                            _ => {}
                        }
                    }
                    Some(())
                });
            }
        });
        let ok_id = orch
            .start(crate::upgrade_orchestrator::PlanRequest {
                from_version: 17,
                to_version: 18,
                from_address: ok_addr.clone(),
                to_address: ok_addr.clone(),
            })
            .unwrap();
        orch.set_state_for_test(ok_id, crate::upgrade_orchestrator::UpgradeState::Draining);

        let (status, body) =
            AdminServer::handle_upgrade_tick(&format!("/api/upgrade/{ok_id}/tick"), &state)
                .await
                .unwrap();
        assert_eq!(status, 200, "{body}");
        assert_eq!(body["state"], "complete");
        assert!(mirror.is_flipped());
        assert_eq!(mirror.flip_epoch(), 2);
        assert_eq!(
            cutover
                .load_full()
                .as_ref()
                .as_deref()
                .map(|t| t.addr.as_str()),
            Some(ok_addr.as_str())
        );
        ok_task.abort();
    }
}
