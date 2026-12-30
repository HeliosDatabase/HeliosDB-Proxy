//! Proxy Server Implementation
//!
//! Main server that accepts client connections and routes them to backends.
//! Implements PostgreSQL wire protocol forwarding with TWR (Transparent Write Routing).

use crate::admin::{AdminServer, AdminState};
use crate::backend::{tls::default_client_config, BackendConfig, TlsMode};
use crate::client_tls::{build_tls_acceptor, ClientStream};
use crate::config::{HbaAction, HbaRule, NodeConfig, NodeRole, ProxyConfig, Strategy, TrMode};
use crate::primary_tracker::PrimaryTracker;
#[cfg(feature = "wasm-plugins")]
use crate::protocol::QueryMessage;
use crate::protocol::{
    ErrorResponse, Message, MessageType, ProtocolCodec, StartupMessage, StartupPacket,
    TransactionStatus,
};
use crate::{ProxyError, Result};
use arc_swap::ArcSwap;
use bytes::{BufMut, BytesMut};
use dashmap::DashMap;
use std::collections::{HashMap, HashSet};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{broadcast, RwLock};
use uuid::Uuid;

// Pool-modes feature imports
#[cfg(feature = "pool-modes")]
use crate::pool::lease::ClientId;

// WASM plugin system imports
#[cfg(feature = "wasm-plugins")]
use crate::plugins::{
    AuthRequest as PluginAuthRequest, AuthResult, HookContext, HookType, Identity, PluginManager,
    PostQueryOutcome, PreQueryResult, QueryContext, RouteResult,
};

mod limits;
use limits::ResolvedLimits;

mod metrics;
mod worker_local;
#[cfg(feature = "pool-modes")]
pub use metrics::PoolModeStatsSnapshot;
use metrics::ServerMetrics;
pub(crate) use metrics::SessionPolicyCounters;
#[cfg(test)]
use metrics::TrMetrics;
pub use metrics::{
    AuthProxyMetrics, AuthProxyMetricsSnapshot, ServerMetricsSnapshot, TrMetricsSnapshot,
};

pub(crate) mod commit_outcome;
mod tr;
pub(crate) use tr::TrRefusalCounters;
#[cfg(test)]
use tr::{AckedStmt, CycleScan, ReplayFailure, TrAction};
use tr::{
    BackendFault, ExtBatch, FaultPhase, InFlight, PriorCycles, ResponseFailure, ResponseProgress,
    StmtKind, TrRecovery, TrSession,
};

mod tr_policy;
pub use tr_policy::TrReadPolicy;
use tr_policy::{GucOp, Observation, STANDBY_UNSAFE_FUNCTIONS};
#[cfg(test)]
use tr_policy::{TR_CALL_KEYWORDS, TR_PURE_BUILTINS};

mod frames;
#[cfg(any(feature = "query-cache", feature = "edge-proxy"))]
use frames::RelayLimits;
use frames::{backend_frame_len, read_budget, validate_backend_frame_len};

mod session;
use session::{BackendConn, ConnMap, DrainSignal, SessionGuard, UnnamedStale};
pub use session::{ClientSession, ExtendedBatchLog, StatementLog, TransactionState};

mod stmt_facts;
#[cfg(test)]
use stmt_facts::stmt_fact_classifications;
#[cfg(feature = "query-cache")]
use stmt_facts::CacheWork;
#[cfg(feature = "query-cache")]
pub(crate) use stmt_facts::TxCacheStage;
use stmt_facts::{ObservedCycle, PreparedStmtFacts, StmtFacts};

mod client;
pub mod explain_helios;

mod auth;

mod cancel;
#[cfg(feature = "auth-proxy")]
mod identity_auth;

mod backend_conn;
pub(crate) use backend_conn::OffloadRefusalCounters;
use backend_conn::{ForwardCtx, OffloadRefusals, OpenCycle, ReadRoute, ReadRouting};

mod ext_set;
use ext_set::{Bound, ExtSetBoundary, ExtSetCycle, ExtSetOutcome, SettingsOp, TxVerb};

mod fastpath;
use fastpath::FunctionCallClass;

#[cfg(any(feature = "query-cache", feature = "edge-proxy"))]
mod ext_cache;

#[cfg(feature = "observability")]
mod dispatch_span;

mod relay;

mod sql_classify;

// Prepared statements across pooled connections (`[pool_mode]
// prepared_statement_mode`): SQL PREPARE tracked and re-issued, or refused.
mod sql_prepared;

// The idle reaper's top-ups (`[pool_mode] min_idle`, `[pool] min_connections`).
#[cfg(feature = "pool-modes")]
mod pool_topup;

pub(crate) mod admission;
mod policy;
#[cfg(feature = "multi-tenancy")]
use policy::TenantStatement;

mod ext_hooks;
// Session state a replacement backend cannot be given (a failover ends such
// a session with 08006 instead of continuing without it).
mod session_bound;
use ext_hooks::{CycleRoute, ExtHooks, StmtGate};

// Branch routing: a `branch=` hint or a route plugin's answer moves the
// session to a branch database.
mod branch_route;

mod journal_hooks;

mod routing;
#[cfg(feature = "schema-routing")]
use routing::PlacementFallback;
use routing::{Placed, PlacedContext, ReadPlacement};

#[cfg(feature = "schema-routing")]
mod schema_route;

mod responses;

pub(crate) mod vectored_io;

mod hooks;

mod health;

// `[load_balancer] latency_threshold_ms`: standbys held out of reads.
mod latency_gate;

mod promotion;

mod snapshot;

// The switchover hold gate and the waits for a write target (W05-1).
mod switchover;

// INSERT coalescing on the relay (W05-3, `[batch]`).
mod batch_insert;

mod node_control;

mod cache_source;

#[cfg(any(feature = "query-cache", feature = "edge-proxy"))]
mod cache_scope;

#[cfg(any(feature = "query-cache", feature = "edge-proxy"))]
pub(crate) mod cache_deps;
#[cfg(any(feature = "query-cache", feature = "edge-proxy"))]
pub use cache_deps::{dependency_metrics_snapshot, DependencyMetricsSnapshot};
#[cfg(any(feature = "query-cache", feature = "edge-proxy"))]
pub(crate) use cache_deps::{dependency_stats_json, write_dependency_prometheus};

mod gateway;
mod sharding_relay;

/// Settings that win over the config file, such as command-line flags.
type ConfigOverrides = Arc<dyn Fn(&mut ProxyConfig) + Send + Sync>;

/// Proxy server
pub struct ProxyServer {
    config: ProxyConfig,
    state: Arc<ServerState>,
    admin_state: Arc<AdminState>,
    shutdown_tx: broadcast::Sender<()>,
    /// Path the config was loaded from, retained so `SIGHUP` can re-read it
    /// for a zero-downtime reload (Batch H). `None` when the config was built
    /// from CLI flags/defaults rather than a file.
    config_path: Option<String>,
    /// Applied to a reloaded file before it is validated, as at startup.
    config_overrides: ConfigOverrides,
    /// TR-07: committed transactions recovered from `[journal] dir` at
    /// construction, loaded into the journal's committed store when `run`
    /// starts ([`Self::restore_recovery_journal`]).
    journal_recovered: std::sync::Mutex<Vec<crate::transaction_journal::TransactionJournalEntry>>,
}

/// Why `ProxyServer::run` left its accept loop.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Stop {
    /// `ProxyServer::shutdown`: return at once.
    Abrupt,
    /// SIGUSR2: a sibling process serves new connections; drain this one as
    /// for `Shutdown` (its clients reconnect to the sibling).
    Handoff,
    /// SIGTERM or SIGINT: end every session once it has nothing in flight.
    Shutdown,
}

/// Stand-in "signal stream" on platforms without Unix signals: its `recv()`
/// never resolves, so the `SIGHUP` select arm is simply inert there.
#[cfg(not(unix))]
struct HangupNever;
#[cfg(not(unix))]
impl HangupNever {
    async fn recv(&mut self) -> Option<()> {
        std::future::pending().await
    }
}

/// Build the BackendConfig template the time-travel replay engine
/// uses for its target connection. The replay handler swaps in
/// `target_host` / `target_port` per request; everything else
/// (auth, TLS policy, timeouts) comes from this template.
///
/// Auth defaults to the bare PostgreSQL `postgres` superuser without
/// a password — sensible for local development against `trust` auth,
/// never for production. Per-call credential overrides on
/// ReplayRequestBody land in FU-21.
///
/// `_config` is kept in the signature so future iterations can pull
/// shared TLS / timeout settings from the proxy config without
/// changing the call site.
/// Warm `cache` by connecting to the primary backend and executing `queries`
/// via PostgreSQL simple-query wire capture (`PX-P08`). Best-effort per query:
/// returns `(warmed_count, failed_count)` or an error if the backend connection
/// itself could not be opened.
#[cfg(feature = "query-cache")]
pub(crate) async fn warm_query_cache(
    config: &ProxyConfig,
    cache: &crate::cache::QueryCache,
    queries: &[String],
    database_override: Option<&str>,
    user_override: Option<&str>,
    password_override: Option<&str>,
) -> Result<(usize, usize)> {
    if queries.is_empty() {
        return Ok((0, 0));
    }
    let primary = config
        .nodes
        .iter()
        .find(|n| n.enabled && n.role == NodeRole::Primary)
        .or_else(|| config.nodes.iter().find(|n| n.enabled))
        .ok_or_else(|| ProxyError::Config("no enabled backend node for cache warming".into()))?;

    let mut cfg = build_replay_backend_template(config);
    cfg.host = primary.host.clone();
    cfg.port = primary.port;
    cfg.user = user_override
        .map(str::to_string)
        .unwrap_or_else(|| config.topology.user.clone());
    cfg.password = password_override
        .map(str::to_string)
        .or_else(|| config.topology.password.clone());
    cfg.database = database_override
        .map(str::to_string)
        .or_else(|| config.cache.warm_database.clone())
        .or_else(|| {
            (!config.topology.database.trim().is_empty()).then(|| config.topology.database.clone())
        });
    cfg.application_name = Some("heliosdb-proxy-warm".to_string());

    let mut client = crate::backend::BackendClient::connect(&cfg)
        .await
        .map_err(|e| ProxyError::Connection(format!("cache warm backend connect: {e}")))?;

    let node_addr = primary.address().to_string();
    let db_name = cfg.database.clone().unwrap_or_else(|| cfg.user.clone());
    let mut vars = vec![("user", cfg.user.as_str())];
    if let Some(db) = cfg.database.as_deref() {
        vars.push(("database", db));
    }
    let startup_ns = ProxyServer::startup_namespace_from_vars(vars);
    let mut effective_ns = [0u8; 32];
    if let Ok(Some((show_wire, _))) = client
        .simple_query_wire("SHOW ALL", config.cache.max_backend_context_bytes)
        .await
    {
        // Strip the trailing 6-byte ReadyForQuery frame (`'Z' + len(5) + status`)
        // because `prove_show_all_namespace` expects the frames before ReadyForQuery.
        let show_body = if show_wire.len() >= 6 && show_wire[show_wire.len() - 6] == b'Z' {
            &show_wire[..show_wire.len() - 6]
        } else {
            &show_wire[..]
        };
        if let Some(ns) = cache_scope::prove_show_all_namespace(show_body, &startup_ns, &node_addr)
        {
            effective_ns = ns;
        }
    }

    let ctx = crate::cache::CacheContext {
        database: db_name,
        user: Some(cfg.user.clone()),
        branch: None,
        connection_id: None,
    };
    let max_bytes = config.cache.max_cacheable_response_bytes;
    let mut warmed = 0usize;
    let mut failed = 0usize;
    for sql in queries {
        let trimmed = sql.trim();
        if trimmed.is_empty() {
            continue;
        }
        let started = std::time::Instant::now();
        match client.simple_query_wire(trimmed, max_bytes).await {
            Ok(Some((wire_bytes, row_count))) => {
                cache
                    .put_scoped(
                        trimmed,
                        &ctx,
                        &effective_ns,
                        bytes::Bytes::from(wire_bytes),
                        row_count,
                        started.elapsed(),
                    )
                    .await;
                cache.record_warm_result(true);
                warmed += 1;
            }
            Ok(None) | Err(_) => {
                cache.record_warm_result(false);
                failed += 1;
            }
        }
    }
    client.close().await;
    Ok((warmed, failed))
}

fn build_replay_backend_template(config: &ProxyConfig) -> BackendConfig {
    let tls_mode = if config.tls.is_some() {
        config.backend_tls_mode()
    } else {
        TlsMode::Disable
    };
    let tls_config = match config.backend_ca_path() {
        Some(ca) => crate::backend::tls::client_config_with_ca(Some(ca))
            .unwrap_or_else(|_| default_client_config()),
        None => default_client_config(),
    };
    BackendConfig {
        host: "placeholder".to_string(),
        port: 0,
        user: "postgres".to_string(),
        password: None,
        database: None,
        application_name: Some("heliosdb-proxy-replay".to_string()),
        tls_mode,
        connect_timeout: Duration::from_secs(5),
        query_timeout: Duration::from_secs(30),
        tls_config,
    }
}

/// Cheap query-shape fingerprint for the anomaly detector. Replaces
/// numeric and string literals with `?` placeholders, lower-cases
/// keywords, and collapses whitespace. Same shape regardless of
/// literal values — `SELECT * FROM users WHERE id = 1` and
/// `SELECT * FROM users WHERE id = 99` map to the same fingerprint.
///
/// Not a parser. The analytics module has the canonical normaliser
/// when query-analytics is on; this is a lightweight standalone so
/// the anomaly detector works even when analytics is off.
///
/// Writes into `out` (cleared first) rather than returning a fresh
/// `String` so the per-query hot path can hand it a reusable buffer
/// and allocate nothing once the buffer has grown.
#[cfg(feature = "anomaly-detection")]
pub(crate) fn anomaly_fingerprint_into(sql: &str, out: &mut String) {
    out.clear();
    out.reserve(sql.len());
    let mut in_single = false;
    let mut prev_space = false;
    let mut chars = sql.chars().peekable();
    while let Some(c) = chars.next() {
        if c == '\'' {
            in_single = !in_single;
            // Replace the entire string literal (open + body +
            // close) with a single ?.
            if in_single {
                out.push('?');
                while let Some(&n) = chars.peek() {
                    chars.next();
                    if n == '\'' {
                        in_single = false;
                        break;
                    }
                }
                prev_space = false;
                continue;
            }
        }
        if c.is_ascii_digit() {
            if !out.ends_with('?') {
                out.push('?');
            }
            // Skip the rest of the number.
            while matches!(chars.peek(), Some(c) if c.is_ascii_digit() || *c == '.') {
                chars.next();
            }
            prev_space = false;
            continue;
        }
        if c.is_ascii_whitespace() {
            if !prev_space && !out.is_empty() {
                out.push(' ');
                prev_space = true;
            }
            continue;
        }
        out.push(c.to_ascii_lowercase());
        prev_space = false;
    }
    // Same as the old `out.trim_end().to_string()`, in place.
    let trimmed_len = out.trim_end().len();
    out.truncate(trimmed_len);
}

/// Owning wrapper around [`anomaly_fingerprint_into`]. Test-only —
/// the hot path uses the buffer form.
#[cfg(all(test, feature = "anomaly-detection"))]
fn anomaly_fingerprint(sql: &str) -> String {
    let mut out = String::new();
    anomaly_fingerprint_into(sql, &mut out);
    out
}

/// Concrete provider poll task (H-01). The `static` provider has none; the
/// postgres provider polls `pg_is_in_recovery()` and the patroni provider
/// polls Patroni's `GET /cluster`, each in its own background task,
/// publishing events the tracker consumes.
enum TopologyPoller {
    Static,
    #[cfg(feature = "postgres-topology")]
    Postgres(Arc<crate::primary_tracker::PostgresTopologyProvider>),
    #[cfg(feature = "postgres-topology")]
    Patroni(Arc<crate::primary_tracker::PatroniTopologyProvider>),
    #[cfg(feature = "heliosdb-topology")]
    Heliosdb(Arc<crate::primary_tracker::heliosdb_provider::HeliosdbEndpointProvider>),
}

/// Deterministic 64-bit mix (splitmix64), used for jitter and sampling
/// (H-03/H-05).
fn splitmix64(mut x: u64) -> u64 {
    x = x.wrapping_add(0x9e37_79b9_7f4a_7c15);
    let mut z = x;
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    z ^ (z >> 31)
}

/// Parse PostgreSQL's textual LSN (`"0/16B3748"`) into the standard u64
/// encoding (high 32 bits / low 32 bits), used for WAL-lag arithmetic (H-04).
pub(crate) fn parse_pg_lsn(text: &str) -> Option<u64> {
    crate::lsn::parse_pg_lsn(text)
}

/// Distributed shard-node metadata observed from `server_version` and `hdb_*`
/// `ParameterStatus` frames on a backend node.
#[derive(Debug, Clone, Default, serde::Serialize)]
pub(crate) struct ShardNodeIdentity {
    pub server_version: Option<String>,
    pub shard_id: Option<String>,
    pub shard_epoch: Option<String>,
    pub node_id: Option<String>,
    pub hdb_params: std::collections::BTreeMap<String, String>,
}

/// Server runtime state
pub(crate) struct ServerState {
    /// Operational limits/timeouts resolved from `[limits]` config at startup.
    limits: ResolvedLimits,
    /// Permit pool bounding concurrently-served client connections, sized from
    /// `[limits] max_client_connections` when that is > 0 (`None` = unlimited,
    /// the default and the historical behaviour). One owned permit is taken per
    /// connection by `admit_client_slot` — after its first startup message is
    /// classified, so a `CancelRequest` is never refused — and handed to the
    /// connection's `SessionGuard`, so the permit is returned on every exit
    /// path including a panic unwind. Sized ONCE at startup: a SIGHUP reload
    /// cannot shrink it (permits already held by in-flight sessions could not
    /// be revoked), so the reload path logs and ignores a change to the key.
    client_slots: Option<Arc<tokio::sync::Semaphore>>,
    /// Active client sessions. A `DashMap` (not a `tokio::RwLock<HashMap>`) so
    /// register/deregister are synchronous and lock-free-sharded — which lets a
    /// `SessionGuard`'s `Drop` remove the entry on ANY exit, including a panic
    /// unwind, and removes a per-connection async write-lock from the accept and
    /// teardown paths.
    sessions: DashMap<Uuid, Arc<ClientSession>>,
    /// The shutdown drain has begun (SIGTERM or SIGINT, `begin_drain`): the
    /// listener is closed and every session ends at the next point where it
    /// has nothing in flight (see [`DrainSignal`]). Never cleared.
    draining: std::sync::atomic::AtomicBool,
    /// Node health status
    // Read-mostly: only the periodic health checker writes (a full-map
    // swap), every query reads. ArcSwap makes the per-query read a single
    // lock-free atomic load with no await, no semaphore, no guard held
    // across the routing awaits.
    health: ArcSwap<HashMap<String, NodeHealth>>,
    /// Write-serialization lock for `health`. Every reader stays lock-free on
    /// the ArcSwap; every *writer* (periodic checker, in-band demotion, SIGHUP
    /// reconcile) holds this across its load → clone → mutate → store so the
    /// non-atomic read-modify-write cannot lose updates under concurrency.
    health_write: parking_lot::Mutex<()>,
    /// True when any node in `health` has `healthy == false`. Maintained in
    /// `publish_routing` so `home_moved` skips the `ArcSwap` map lookup on the
    /// common all-healthy fast path.
    any_node_unhealthy: std::sync::atomic::AtomicBool,
    /// Live, reloadable proxy configuration (Batch H). The accept loop snapshots
    /// this per new connection and the health checker reads it each tick, so a
    /// SIGHUP that swaps it takes effect for new connections and node health
    /// without dropping any in-flight session. The fields that can only be
    /// applied at startup (listen/admin socket addresses) are ignored on reload
    /// with a warning. Existing connections keep the snapshot they started with.
    live_config: ArcSwap<ProxyConfig>,
    /// Metrics
    metrics: ServerMetrics,
    /// Query-cancellation routing. Maps the BackendKeyData (pid, secret) a
    /// client was given at its startup onto its session, so a CancelRequest,
    /// which arrives on a connection of its own, reaches the backend
    /// connections that session holds then (`cancel`). Bounded; best-effort.
    cancel_map: Arc<DashMap<crate::protocol::CancelKeyData, cancel::KeyHolders>>,
    /// Insertion order of `cancel_map` keys, so an overflow evicts the OLDEST
    /// entries (FIFO) instead of clearing the whole map — a busy proxy no
    /// longer loses every in-flight cancel registration at once.
    cancel_order:
        Arc<parking_lot::Mutex<std::collections::VecDeque<crate::protocol::CancelKeyData>>>,
    /// Client-facing TLS acceptor, built from `[tls]` config when enabled.
    /// `None` => the proxy rejects SSLRequests with `N` (plaintext only).
    /// Swapped by a SIGHUP reload (certificate rotation): every new
    /// connection loads the current one; established sessions keep theirs.
    tls_acceptor: arc_swap::ArcSwapOption<tokio_rustls::TlsAcceptor>,
    /// Shared rustls ClientConfig for outbound backend TLS (`[tls] backend_tls_mode`,
    /// `backend_ca_path`). Built once at startup and refreshed on SIGHUP.
    backend_tls_config: ArcSwap<rustls::ClientConfig>,
    /// Proxy-terminated SCRAM auth state. `Some` when `[auth] mode = "scram"`:
    /// the proxy authenticates clients itself against this user list instead
    /// of relaying their credentials to the backend.
    auth_file: Option<Arc<crate::auth_scram::AuthFile>>,
    /// Zero-trust identity auth gateway (`[auth] mode = "jwt" | "oauth" | "api_key" | "ldap" | "cert"`).
    #[cfg(feature = "auth-proxy")]
    auth_gateway: Option<Arc<crate::auth::AuthGateway>>,
    /// Traffic-mirror handle. `Some` when `[mirror] enabled`: the data path
    /// offers write statements to a background mirror worker.
    mirror: Option<crate::mirror::MirrorHandle>,
    /// Migration cutover switch. When `Some`, NEW client connections are
    /// transparently redirected to the promoted target (the former mirror)
    /// instead of the configured primary. Set via POST /api/migration/cutover.
    cutover: Arc<ArcSwap<Option<Arc<crate::mirror::CutoverTarget>>>>,
    /// Standby logins refused for want of a password: with pass-through auth
    /// a session holds no credential for a second backend, so such sessions
    /// do not offload reads to a standby that refused their login.
    offload_refusals: OffloadRefusals,
    /// Detailed atomic counters for Transaction Replay refusals by reason.
    tr_refusal_counters: Arc<tr::TrRefusalCounters>,
    /// `(node\0db)` keys whose `[commit_outcome]` table has already been
    /// initialized on a primary connection (Row 37).
    commit_outcome_ready: dashmap::DashSet<String>,
    /// Authoritative primary tracker (H-01). Standalone (manual) by default;
    /// when `[topology] provider != "static"` it is backed by a topology
    /// provider and its answer is authoritative for the write path.
    primary_tracker: Arc<PrimaryTracker>,
    /// True when `[topology] provider` is not `static`. The write path then
    /// uses only the tracker's leader and never falls back to configured
    /// roles, so a missing provider answer fails closed instead of writing
    /// to a stale primary.
    authoritative_topology: bool,
    /// The published routing view (H-01 step 3): write leader, read
    /// candidates and leader-change counters, rebuilt by every health write,
    /// configuration reload and (with a provider) tracker change. Routing
    /// under a provider and `/topology` read this one value.
    routing: Arc<crate::routing_snapshot::RoutingView>,
    /// `[switchover]`: the hold gate in front of new writes and the tuning
    /// of the waits for a write target (W05-1).
    switchover: switchover::Switchover,
    /// `[batch]`: INSERT coalescing (W05-3). `None` while it is off, so the
    /// relay pays one pointer check.
    batcher: Option<Arc<crate::batch::Coalescer>>,
    /// Highest known primary WAL LSN / commit watermark across health probes
    /// and causal tokens (`PX-S02`). `0` when unknown.
    latest_primary_lsn: Arc<AtomicU64>,
    /// H-05: per-node backend connection caps (`[[nodes]] max_connections`,
    /// else `[pool] max_connections`) and counts.
    node_slots: Arc<crate::node_slots::NodeSlots>,
    /// W02 `[load_balancer] latency_threshold_ms`: the standbys whose
    /// smoothed probe latency holds them out of reads.
    latency_gate: latency_gate::LatencyGate,
    /// Operator overrides on node eligibility (`/nodes/{addr}/disable`,
    /// `/api/chaos force_unhealthy`): applied by every health publication
    /// and by the routing snapshot (Sprinter b251750f1d54).
    node_overrides: Arc<crate::node_overrides::NodeOverrides>,
    /// H-05: per-tenant client caps (`[multi_tenancy] max_clients_per_tenant`
    /// / `tenant_max_clients`); empty without the `multi-tenancy` feature.
    tenant_slots: Arc<crate::tenant_slots::TenantSlots>,
    /// Per-tenant runtime cache-tier overrides (`SUP-113`), shared with admin.
    tenant_controls: Arc<crate::tenant_controls::TenantRuntimeControls>,
    /// Optional per-tenant statement latency histograms (`SUP-115`), `None`
    /// when `[multi_tenancy] latency_histogram = false` (zero hot-path cost).
    tenant_latency: Option<Arc<crate::metrics_hist::TenantLatency>>,
    /// H-06: per-gateway idle pools for the HTTP, MCP and GraphQL gateways
    /// (sized by `[limits] gateway_pool_max_idle`), shared with the admin API
    /// for their counters.
    gateway_pools: Arc<crate::gateway_pool::GatewayPools>,
    /// P-03 latency histograms and replay-refusal counters, shared with the
    /// admin API (`/metrics`, `/metrics/prometheus`). Buckets from `[limits]
    /// latency_buckets_ms`, fixed at startup like the rest of `[limits]`.
    latency: Arc<crate::metrics_hist::ProxyLatency>,
    /// Live `[auto_promote]` status, shared with `GET /api/promotion`.
    promoter: Arc<parking_lot::Mutex<crate::auto_promote::PromoterStatus>>,
    /// Zero-downtime PostgreSQL major-version upgrade orchestrator (`PX-W11`),
    /// shared with `/api/upgrade*`.
    upgrade_orchestrator: Arc<crate::upgrade_orchestrator::UpgradeOrchestrator>,
    /// Optional OADS hook registry (`ProxyServer::with_oads_registry`).
    #[cfg(feature = "oads")]
    oads: arc_swap::ArcSwapOption<crate::oads::OadsRegistry>,
    /// Fast-path atomic guard avoiding `ArcSwapOption::load_full()` and OADS
    /// session/future overhead while no registry is attached (`oads_active` is
    /// only set to `true` after `oads.store(Some(...))` with `Release`).
    #[cfg(feature = "oads")]
    oads_active: std::sync::atomic::AtomicBool,
    /// Provider poll task (H-01): `static` has none; `postgres` polls in
    /// `run()` and feeds the tracker.
    topology_poller: TopologyPoller,
    /// Load balancer state
    lb_state: LoadBalancerState,
    /// SQL-comment routing-hint parser. `Some` when `[routing_hints] enabled`
    /// and the `routing-hints` feature is compiled in; the parser's own
    /// `strip_hints` flag records whether to rewrite the SQL before forwarding.
    /// Applied per query, taking precedence over default verb routing.
    #[cfg(feature = "routing-hints")]
    hint_parser: Option<crate::routing::HintParser>,
    /// Multi-dimensional rate limiter. `Some` when `[rate_limit] enabled`;
    /// every query is checked against it before being forwarded to a backend.
    #[cfg(feature = "rate-limiting")]
    rate_limiter: Option<Arc<crate::rate_limit::RateLimiter>>,
    /// Per-node circuit breaker manager. `Some` when `[circuit_breaker]
    /// enabled`. Records per-node success/failure on the forward path, excludes
    /// open nodes from read selection, and fast-fails queries to an open node.
    #[cfg(feature = "circuit-breaker")]
    circuit_breaker: Option<Arc<crate::circuit_breaker::CircuitBreakerManager>>,
    /// Query analytics engine. `Some` when `[analytics] enabled`. Every
    /// forwarded query is recorded (fingerprint, latency, slow-query log).
    #[cfg(feature = "query-analytics")]
    analytics: Option<Arc<crate::analytics::QueryAnalytics>>,
    /// Query-result cache (L1 hot / L2 warm / opt-in L3 semantic). `Some`
    /// when `[cache] enabled`. Read SELECTs are served from it; writes
    /// invalidate referenced tables.
    #[cfg(feature = "query-cache")]
    query_cache: Option<Arc<crate::cache::QueryCache>>,
    /// The C-02 write generations (Sprinter 6a0c6c34d27a): the clock the
    /// query cache reads (it is `query_cache`'s), moved by every path that
    /// writes: the relay (journal capture, unseen writes, `COMMIT
    /// PREPARED`), the logical source and the HTTP, MCP and GraphQL
    /// gateways. `Some` whenever a cache that reads it runs (`[cache]
    /// enabled`, or the MCP tool cache: `[mcp] enabled` and
    /// `tool_cache_enabled`); `None` otherwise, so with every cache off the
    /// relay captures nothing for it.
    #[cfg(feature = "query-cache")]
    table_generations: Option<Arc<crate::cache::TableGenerations>>,
    /// The MCP gateway's tool-result cache (`[mcp] tool_cache_enabled`), on
    /// `table_generations`; shared with the admin API.
    #[cfg(feature = "query-cache")]
    mcp_tool_cache: Option<Arc<crate::mcp_cache::McpToolCache>>,
    /// Tables neither result cache may serve or store (`[cache]
    /// exclude_tables` and `[[cache.tables]] exclude = true`), checked by the
    /// relay ahead of both. `None` when the list is empty or neither
    /// `[cache]` nor `[edge]` is enabled. Built once at startup.
    #[cfg(any(feature = "query-cache", feature = "edge-proxy"))]
    table_exclusions: Option<Arc<crate::sql_text::TableExclusions>>,
    /// The result caches' volatile-function scan: the built-in list plus
    /// `[cache] extra_volatile_functions`, checked by the relay ahead of both
    /// caches. Built once at startup, like `table_exclusions`.
    #[cfg(any(feature = "query-cache", feature = "edge-proxy"))]
    volatile_scan: Arc<crate::sql_text::VolatileScan>,
    /// The `[[cache.tables]]` TTLs shorter than `[edge] default_ttl_secs`:
    /// an edge entry lives at most as long as the shortest of them its read
    /// names (fail-closed scan). `None` when `[edge]` is off or no table TTL
    /// is that short. Built once at startup.
    #[cfg(feature = "edge-proxy")]
    edge_table_ttls: Option<Arc<crate::sql_text::ShorterTtls>>,
    /// SQL query rewriter. `Some` when `[query_rewrite] enabled` with rules.
    /// Rewrites the query SQL on the path before forwarding.
    #[cfg(feature = "query-rewriting")]
    rewriter: Option<Arc<crate::rewriter::QueryRewriter>>,
    /// Multi-tenancy manager. `Some` when `[multi_tenancy] enabled`. Identifies
    /// the tenant for a session and injects a row-level tenant filter.
    #[cfg(feature = "multi-tenancy")]
    tenant_manager: Option<Arc<crate::multi_tenancy::TenantManager>>,
    /// Schema/workload routing (`[schema_routing] enabled`): table registry,
    /// per-read decision (analytics nodes, vector nodes, preferred node, rules),
    /// and background catalog discovery; shared with the admin API.
    #[cfg(feature = "schema-routing")]
    schema_analyzer: Option<Arc<crate::schema_routing::SchemaRoutingService>>,
    /// Data-path idle backend-connection pool. `Some` only when pooling is
    /// active (mode is Transaction or Statement); `None` leaves the 1:1
    /// session-pinned path completely unchanged. This is the raw-stream pool
    /// the data path actually leases from, keyed by `(node, user, database)`.
    #[cfg(feature = "pool-modes")]
    backend_pool: Option<Arc<crate::pool::BackendIdlePool>>,
    /// WASM plugin manager. `None` means no plugins loaded — the per-query
    /// hook path becomes a fast no-op. When `Some`, `PreQuery` / `PostQuery`
    /// hooks fire on every simple-query message.
    #[cfg(feature = "wasm-plugins")]
    plugin_manager: Option<Arc<PluginManager>>,
    /// Shared transaction journal — single sink for per-session
    /// statement journaling. The replay engine reads windows from
    /// this directly. Always present; journaling is skipped when
    /// `tr_enabled = false`.
    transaction_journal: Arc<crate::transaction_journal::TransactionJournal>,
    /// TR-03 explicit call trust (`tr_read_functions`); no implicit builtin-name trust.
    tr_read_policy: Arc<TrReadPolicy>,
    /// Anomaly detector (T3.1). Records every query and every
    /// auth outcome; surfaces detections via /api/anomalies.
    #[cfg(feature = "anomaly-detection")]
    anomaly_detector: Arc<crate::anomaly::AnomalyDetector>,
    /// Edge cache + home registry (T3.2). Both always-present even
    /// in Home mode (the cache is a no-op there); avoids an extra
    /// Option in the hot path.
    #[cfg(feature = "edge-proxy")]
    edge_cache: Arc<crate::edge::EdgeCache>,
    #[cfg(feature = "edge-proxy")]
    edge_registry: Arc<crate::edge::EdgeRegistry>,
    /// Sticky: a backend connection's startup reported a HeliosDB
    /// `server_version` (`ProxyServer::note_parameter_status`), whose
    /// engines read comments, whitespace and case before parsing. The edge
    /// cache keys reads by their text as written from then on (the query
    /// cache keeps its own flag, set just before this one by every such
    /// startup).
    #[cfg(any(feature = "query-cache", feature = "edge-proxy"))]
    heliosdb_backend: std::sync::atomic::AtomicBool,
    /// Catalog dependency resolutions (`[cache] dependency_resolution = "catalog"`,
    /// `PX-F05`), shared by the query cache and the edge cache.
    #[cfg(any(feature = "query-cache", feature = "edge-proxy"))]
    cache_deps: Option<Arc<cache_deps::DependencyMap>>,
    /// Multi-proxy fleet coordinator (`[fleet]`, `PX-H01`).
    fleet: Arc<crate::fleet::FleetCoordinator>,
    /// The sessions a binary handoff offers to the fleet's peers
    /// (`[fleet] session_migrate_enabled = true`); `None` when off.
    session_migrate: Option<Arc<crate::session_migrate::SessionMigrate>>,
    /// Intelligent sharding runtime (`[sharding]`, `PX-W09`). `None` when disabled
    /// so unsharded configs pay zero overhead.
    pub(crate) sharding: Option<Arc<crate::sharding::ShardRuntime>>,
}

impl ServerState {
    /// Causal token signing/verification secret (`[fleet]` secret falls back to
    /// `[lag_routing] causal_token_secret`).
    pub(crate) fn causal_secret(&self) -> Option<String> {
        self.fleet.secret().or_else(|| {
            self.live_config
                .load()
                .lag_routing
                .causal_token_secret
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string)
        })
    }

    /// True when the proxy terminates client authentication itself (`scram`
    /// or `[auth]` identity modes) rather than relaying credentials in `passthrough`.
    pub(super) fn is_proxy_auth_boundary(&self) -> bool {
        #[cfg(feature = "auth-proxy")]
        {
            self.auth_file.is_some() || self.auth_gateway.is_some()
        }
        #[cfg(not(feature = "auth-proxy"))]
        {
            self.auth_file.is_some()
        }
    }
}

/// Node health status
#[derive(Debug, Clone)]
pub struct NodeHealth {
    /// Node address
    pub address: String,
    /// Whether node is healthy
    pub healthy: bool,
    /// Last check time
    pub last_check: chrono::DateTime<chrono::Utc>,
    /// Consecutive failures
    pub failure_count: u32,
    /// Consecutive successful probes (H-03 recovery threshold)
    pub success_count: u32,
    /// Last error message
    pub last_error: Option<String>,
    /// Average latency (ms)
    pub latency_ms: f64,
    /// Replication lag (if a WAL-position probe succeeded; H-04). `None`
    /// means unknown — a strict policy can refuse unknown lag.
    pub replication_lag_bytes: Option<u64>,
    /// When `replication_lag_bytes` was last sampled (H-04). `None` when lag
    /// has never been measured.
    pub lag_sampled_at: Option<chrono::DateTime<chrono::Utc>>,
    /// Raw primary WAL LSN (`pg_current_wal_lsn()`) or commit position (`PX-S02`).
    pub primary_lsn: Option<u64>,
    /// Raw standby replay WAL LSN (`pg_last_wal_replay_lsn()`) or commit position (`PX-S02`).
    pub replay_lsn: Option<u64>,
    /// Replication delay in milliseconds sampled with byte lag (`None` when
    /// not measured; excluded by `lag=` / `consistency=bounded` hints).
    pub replay_lag_ms: Option<u64>,
}

impl Default for NodeHealth {
    fn default() -> Self {
        Self {
            address: String::new(),
            healthy: true,
            last_check: chrono::Utc::now(),
            failure_count: 0,
            success_count: 0,
            last_error: None,
            latency_ms: 0.0,
            replication_lag_bytes: None,
            lag_sampled_at: None,
            primary_lsn: None,
            replay_lsn: None,
            replay_lag_ms: None,
        }
    }
}

/// Load balancer state
struct LoadBalancerState {
    /// Round-robin counter. Atomic so the read-routing path never
    /// takes a write lock just to advance the rotation.
    rr_counter: AtomicU64,
}

/// Bind a TCP listener with `SO_REUSEADDR` + `SO_REUSEPORT` so a second process
/// can bind the same address concurrently (the kernel then load-balances new
/// connections across both). This is what lets a new binary take over new
/// connections while the old one drains — used for both the client and admin
/// listeners so a binary handoff can re-bind every address (Batch H).
pub(crate) fn bind_reuseport_std(addr: &str) -> Result<std::net::TcpListener> {
    use socket2::{Domain, Protocol, Socket, Type};
    let sockaddr: SocketAddr = addr
        .parse()
        .map_err(|e| ProxyError::Config(format!("invalid listen address '{}': {}", addr, e)))?;
    let domain = if sockaddr.is_ipv6() {
        Domain::IPV6
    } else {
        Domain::IPV4
    };
    let socket = Socket::new(domain, Type::STREAM, Some(Protocol::TCP))
        .map_err(|e| ProxyError::Network(format!("socket(): {}", e)))?;
    socket
        .set_reuse_address(true)
        .map_err(|e| ProxyError::Network(format!("SO_REUSEADDR: {}", e)))?;
    #[cfg(all(unix, not(target_os = "solaris")))]
    socket
        .set_reuse_port(true)
        .map_err(|e| ProxyError::Network(format!("SO_REUSEPORT: {}", e)))?;
    socket
        .set_nonblocking(true)
        .map_err(|e| ProxyError::Network(format!("set_nonblocking: {}", e)))?;
    socket
        .bind(&sockaddr.into())
        .map_err(|e| ProxyError::Network(format!("Failed to bind {}: {}", addr, e)))?;
    socket
        .listen(1024)
        .map_err(|e| ProxyError::Network(format!("listen(): {}", e)))?;
    Ok(socket.into())
}

pub(crate) fn bind_reuseport(addr: &str) -> Result<TcpListener> {
    let std_listener = bind_reuseport_std(addr)?;
    TcpListener::from_std(std_listener)
        .map_err(|e| ProxyError::Network(format!("from_std listener: {}", e)))
}

/// What the pre-query plugin hook decided for a simple `Query`
/// (`apply_pre_query_hook`). Without the `wasm-plugins` feature the hook is
/// compiled out and `Forward` is the only variant.
#[cfg(test)]
#[derive(Debug)]
enum PreQueryAction {
    /// Send the message to the backend (possibly rewritten by the hook).
    Forward,
    /// A plugin blocked the query: `client_loop` answers with
    /// `send_block_response` (ErrorResponse 42000 + ReadyForQuery) and skips
    /// backend forwarding.
    #[cfg(feature = "wasm-plugins")]
    Block(String),
    /// A plugin returned a cached result (JSON rows).
    #[cfg(feature = "wasm-plugins")]
    Cached,
}

/// Routing override for a statement, from the Route plugin hook
/// (`wasm-plugins`: `apply_route_hook` for a simple `Query`, `ExtHooks` for
/// the first `Parse` of an extended cycle) or a SQL-comment hint
/// (`hint_to_override`, `routing-hints`). `forward_simple_query` applies
/// it (a hint wins over the plugin, see `resolve_simple_route`), and
/// `extended_route` applies both, in the same order, to an extended batch. A
/// migration cutover overrides `None`, `Primary`, `Standby` and `Node`
/// (`choose_target_node`); a plugin `Block` is answered before any routing,
/// so a cutover never overrides it. Without either feature `None` is the
/// only variant.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) enum RouteOverride {
    /// No override — use the default SQL-verb-based routing.
    #[default]
    None,
    /// Route as a write (`is_write = true`): the write target, as
    /// `choose_target_node` picks it for any write.
    #[cfg(any(feature = "wasm-plugins", feature = "routing-hints"))]
    Primary,
    /// Route as a read (`is_write = false`) through the normal read path.
    /// Under read offload a statement the proxy cannot classify may go to a
    /// standby (`standby_hint`); one it classifies as a write or transaction
    /// control is never offloaded.
    #[cfg(any(feature = "wasm-plugins", feature = "routing-hints"))]
    Standby,
    /// Use this node, by configured name or address. Wins over the write
    /// heuristic, read-your-writes and schema routing; only a migration
    /// cutover wins over it. Not health-checked by `choose_target_node`: a
    /// node that is down fails at connect (or on an open circuit) like any
    /// other target.
    #[cfg(any(feature = "wasm-plugins", feature = "routing-hints"))]
    Node(String),
    /// Reject the query (Route plugin only): write a PG ErrorResponse +
    /// ReadyForQuery to the client and skip the forward. Carries the plugin's
    /// reason. Checked before hint resolution and any backend selection.
    #[cfg(feature = "wasm-plugins")]
    Block(String),
    /// Move the session to this branch before the statement runs
    /// (`ProxyServer::switch_branch`; `""`: back to the database it started
    /// on), then route as `None`. A route plugin's `branch` answer.
    #[cfg(feature = "wasm-plugins")]
    Branch(String),
    /// Run a read on a node carrying this tag (`route=vector`). Ignored on writes.
    #[cfg(feature = "routing-hints")]
    Tag(RouteTag),
}

#[cfg(feature = "routing-hints")]
struct SimpleRoute {
    route: RouteOverride,
    is_write: bool,
    forward: Option<Message>,
    branch: Option<String>,
    max_lag: Option<Duration>,
    min_lsn: Option<u64>,
    resume_token_err: Option<crate::lsn::CausalTokenError>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
struct StmtRoute {
    is_write: bool,
    forced: Option<String>,
    standby_hint: bool,
    tag: Option<RouteTag>,
    max_lag: Option<Duration>,
}

impl StmtRoute {
    #[cfg(all(test, feature = "multi-tenancy", feature = "wasm-plugins"))]
    fn triple(&self) -> (bool, Option<String>, bool) {
        (self.is_write, self.forced.clone(), self.standby_hint)
    }

    fn placement(&self, config: &ProxyConfig) -> Option<ReadPlacement> {
        if self.is_write || self.forced.is_some() || (self.tag.is_none() && self.max_lag.is_none())
        {
            return None;
        }
        Some(ReadPlacement {
            node: None,
            tag: self.tag,
            custom_tag: None,
            fallback: config.routing_hints.vector_fallback.into(),
            max_lag: self.max_lag,
            force_primary: false,
            force_read: false,
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum RouteTag {
    Vector,
    Analytics,
}

impl RouteTag {
    pub(crate) const ALL: [RouteTag; 2] = [RouteTag::Vector, RouteTag::Analytics];

    pub(crate) fn as_str(self) -> &'static str {
        match self {
            RouteTag::Vector => crate::config::VECTOR_TAG,
            RouteTag::Analytics => crate::config::ANALYTICS_TAG,
        }
    }

    pub(crate) fn index(self) -> usize {
        match self {
            RouteTag::Vector => 0,
            RouteTag::Analytics => 1,
        }
    }

    pub(crate) fn carried_by(self, node: &NodeConfig, config: &ProxyConfig) -> bool {
        node.has_tag(self.as_str())
            || (self == RouteTag::Analytics
                && !config.schema_routing.analytics_node.is_empty()
                && node.is_named(&config.schema_routing.analytics_node))
    }
}

/// Outcome of waiting for the client's next protocol message.
#[derive(Debug, PartialEq, Eq)]
enum ClientRead {
    /// Bytes were appended to the session buffer (`0` = the client closed).
    Bytes(usize),
    /// The `[limits] client_idle_timeout_secs` deadline expired while the
    /// session sat idle between statements.
    IdleTimeout,
    /// The watched backend connection ended while the session sat idle: its
    /// entry is gone from `conns` and nothing of the client was read. The
    /// caller settles what died with it, then waits on the client again.
    BackendGone,
    /// A backend response entered or left COPY while a COPY input timeout
    /// is configured. Recompute deadlines without consuming client input.
    CopyStateChanged,
    /// The shutdown drain began while the session waited with nothing in
    /// flight (`IdleWatch::drain`): nothing of the client was read, and the
    /// caller ends the session.
    Draining,
}

/// What the idle watch needs from the session while it relays backend
/// frames between client requests.
#[derive(Clone, Copy)]
struct IdleWatch<'a> {
    /// Counts the relayed frames into the request tally.
    session: &'a ClientSession,
    /// The session's TR re-homes it: a backend's own FATAL/PANIC is
    /// dropped, not forwarded (see `forward_idle_backend_frames`).
    keep_session: bool,
    /// Completion tally before COPY ended, when waiting for its delayed
    /// answer to arm the final-Sync deadline.
    copy_end_wait: Option<u32>,
    /// The session waits with nothing in flight: a shutdown drain may end
    /// the wait ([`ClientRead::Draining`]).
    drain: bool,
}

/// SQLSTATE `too_many_connections`: the backend is at `max_connections`.
const SQLSTATE_TOO_MANY_CONNECTIONS: &str = "53300";

impl ServerState {
    #[cfg(feature = "oads")]
    #[inline]
    pub(super) fn oads_active(&self) -> bool {
        self.oads_active.load(Ordering::Acquire)
    }

    #[cfg(feature = "oads")]
    #[inline]
    pub(super) fn load_oads(&self) -> Option<Arc<crate::oads::OadsRegistry>> {
        if self.oads_active() {
            self.oads.load_full()
        } else {
            None
        }
    }
}

impl ProxyServer {
    /// Build a `PluginManager` from config and preload plugins from disk.
    ///
    /// Returns `None` when plugins are disabled in config, when the
    /// runtime fails to initialise, or when the plugin directory is
    /// missing. Individual per-file load failures are logged but do not
    /// abort startup — the remaining plugins load normally and the
    /// proxy stays up.
    #[cfg(feature = "wasm-plugins")]
    fn init_plugin_manager(
        toml_cfg: &crate::config::PluginToml,
    ) -> Option<Arc<crate::plugins::PluginManager>> {
        if !toml_cfg.enabled {
            return None;
        }

        let runtime_cfg = crate::plugins::PluginRuntimeConfig::from(toml_cfg);
        let plugin_dir = runtime_cfg.plugin_dir.clone();
        if runtime_cfg.trust_root.is_none() {
            tracing::warn!(
                dir = %plugin_dir.display(),
                "[plugins] trust_root is not set: plugin signatures are not checked, so any \
                 module written to the plugin directory runs (set trust_root in production)"
            );
        }

        let pm = match crate::plugins::PluginManager::new(runtime_cfg) {
            Ok(pm) => Arc::new(pm),
            Err(e) => {
                tracing::error!(error = %e, "Failed to create plugin manager; plugins disabled");
                return None;
            }
        };

        // The startup load is the first reconcile of the directory: every
        // `.wasm` / `.tar.gz` in it, one file per plugin name. A missing
        // directory holds no plugins (hot reload picks it up once it
        // exists); a file that fails is retried when it changes.
        let report = pm.rescan(true);
        tracing::info!(
            dir = %plugin_dir.display(),
            loaded = report.loaded.len(),
            failed = report.failed.len(),
            hot_reload = pm.hot_reload_interval().is_some(),
            "Plugin loading complete"
        );

        Some(pm)
    }

    /// Create a new proxy server
    pub fn new(mut config: ProxyConfig) -> Result<Self> {
        let restored_quotas = config.apply_persisted_tenant_quotas()?;
        if restored_quotas > 0 {
            tracing::info!(
                tenants = restored_quotas,
                path = ?config.multi_tenancy.quota_state_path,
                "[multi_tenancy] loaded persisted tenant quota state"
            );
        }
        Self::check_gateway_tenancy(&config)?;
        let (shutdown_tx, _) = broadcast::channel(1);

        // Resolve the [limits] section once (secs -> Duration) so every hot-path
        // use site reads a ready value; stored on ServerState below.
        let resolved_limits = ResolvedLimits::from_toml(&config.limits);

        // TR-07: the recovery journal, optionally backed by the durable
        // segment store under `[journal] dir`. Recovery happens here (sync
        // file I/O at startup); the recovered transactions are loaded into
        // the committed store when `run` starts.
        let mut journal = crate::transaction_journal::TransactionJournal::new()
            .with_max_journals(config.journal.max_active_transactions)
            .with_max_entries(config.journal.max_entries_per_transaction)
            .with_max_size(config.journal.max_bytes_per_transaction)
            .with_max_committed(config.journal.max_committed_transactions)
            .with_max_committed_bytes(config.journal.max_committed_bytes);
        let mut journal_recovered = Vec::new();
        if let Some(store_cfg) = crate::journal_store::StoreConfig::from_toml(&config.journal) {
            let dir = store_cfg.dir.clone();
            let (store, recovered) = crate::journal_store::SegmentStore::open(
                store_cfg,
                config.journal.max_committed_transactions,
                config.journal.max_committed_bytes,
            )
            .map_err(|e| ProxyError::Config(format!("journal.dir {}: {}", dir.display(), e)))?;
            tracing::info!(
                dir = %dir.display(),
                segments = recovered.segments,
                records = recovered.records_read,
                retained = recovered.transactions.len(),
                commit_seq_high = recovered.commit_seq_high,
                truncated_bytes = recovered.truncated_bytes,
                "recovery journal opened"
            );
            let sink = store.spawn_writer().map_err(|e| {
                ProxyError::Config(format!("journal.dir {}: writer: {}", dir.display(), e))
            })?;
            journal = journal.with_sink(sink);
            journal.record_gaps(recovered.gaps);
            journal.set_next_commit_seq(recovered.commit_seq_high + 1);
            journal_recovered = recovered.transactions;
        }

        // Initialize health status
        let mut health = HashMap::new();
        for node in &config.nodes {
            health.insert(
                node.address().to_string(),
                NodeHealth {
                    address: node.address().to_string(),
                    healthy: true, // Assume healthy until proven otherwise
                    last_check: chrono::Utc::now(),
                    failure_count: 0,
                    success_count: 0,
                    last_error: None,
                    latency_ms: 0.0,
                    replication_lag_bytes: None,
                    lag_sampled_at: None,
                    primary_lsn: None,
                    replay_lsn: None,
                    replay_lag_ms: None,
                },
            );
        }
        if config.sharding.enabled {
            let now = chrono::Utc::now();
            for shard in &config.sharding.shards {
                for addr in std::iter::once(&shard.primary).chain(shard.replicas.iter()) {
                    health.entry(addr.clone()).or_insert_with(|| NodeHealth {
                        address: addr.clone(),
                        healthy: true,
                        last_check: now,
                        failure_count: 0,
                        success_count: 0,
                        last_error: None,
                        latency_ms: 0.0,
                        replication_lag_bytes: None,
                        lag_sampled_at: None,
                        primary_lsn: None,
                        replay_lsn: None,
                        replay_lag_ms: None,
                    });
                }
            }
        }

        // The raw-stream data-path pool is only built when pooling is active
        // (Transaction/Statement). Session mode leaves it `None` so the hot
        // path is byte-for-byte unchanged.
        #[cfg(feature = "pool-modes")]
        let backend_pool = match config.pool_mode.mode {
            crate::config::PoolingMode::Transaction | crate::config::PoolingMode::Statement => {
                tracing::info!(
                    mode = ?config.pool_mode.mode,
                    max_idle_per_identity = config.pool_mode.max_pool_size,
                    "pool-modes: data-path connection pooling enabled"
                );
                Some(Arc::new(crate::pool::BackendIdlePool::new(
                    config.pool_mode.max_pool_size as usize,
                    resolved_limits.max_total_idle_backend_conns,
                )))
            }
            crate::config::PoolingMode::Session => None,
        };

        // Initialize plugin manager if the wasm-plugins feature is enabled
        // AND plugins are turned on in config. Scans plugin_dir for `.wasm`
        // files and loads each; a missing directory is non-fatal and logs
        // a warning so empty deployments don't fail startup.
        #[cfg(feature = "wasm-plugins")]
        let plugin_manager = Self::init_plugin_manager(&config.plugins);

        // Build the client TLS acceptor if [tls] is configured + enabled.
        // A bad cert/key is fatal at startup (fail fast, don't silently
        // fall back to plaintext for a deployment that asked for TLS).
        let tls_acceptor = Self::client_tls_acceptor(&config)
            .map_err(|e| ProxyError::Config(format!("TLS init failed: {}", e)))?;
        let backend_tls_config = Self::build_backend_tls_config(&config)?;
        if tls_acceptor.is_some() {
            tracing::info!(
                mtls = config.tls.as_ref().is_some_and(|t| t.require_client_cert),
                "client TLS termination enabled"
            );
        }

        let server_metrics = ServerMetrics::default();
        server_metrics
            .policy
            .forward_hdb_params
            .store(config.pool.forward_hdb_params, Ordering::Relaxed);

        // Load the SCRAM auth_file when proxy-terminated auth is requested, or
        // build the zero-trust AuthGateway for identity modes.
        config.auth.validate(&config)?;
        let auth_file = if config.auth.mode == crate::config::AuthMode::Scram {
            let path = config.auth.auth_file.as_ref().ok_or_else(|| {
                ProxyError::Config("auth mode 'scram' requires auth_file".to_string())
            })?;
            let af = crate::auth_scram::AuthFile::load(path)
                .map_err(|e| ProxyError::Config(format!("auth_file: {}", e)))?;
            tracing::info!(users = %(!af.is_empty()), "proxy SCRAM auth enabled");
            Some(Arc::new(af))
        } else {
            None
        };
        #[cfg(feature = "auth-proxy")]
        let auth_gateway = crate::auth::AuthGateway::from_config_with_metrics(
            &config,
            server_metrics.policy.auth.clone(),
        )
        .map_err(ProxyError::Config)?
        .map(Arc::new);
        #[cfg(feature = "auth-proxy")]
        if let Some(ref gw) = auth_gateway {
            tracing::info!(
                mode = gw.mode().as_str(),
                require_tls = gw.requires_tls(),
                allow_loopback_plaintext = gw.allows_loopback_plaintext(),
                "proxy zero-trust identity auth enabled"
            );
        }

        // Spawn the traffic-mirror worker when enabled (we are inside the
        // tokio runtime here — main is #[tokio::main]).
        let mirror = if config.mirror.enabled {
            tracing::info!(target = %format!("{}:{}", config.mirror.backend_host, config.mirror.backend_port),
                writes_only = config.mirror.writes_only, "traffic mirroring enabled");
            Some(crate::mirror::spawn(config.mirror.clone()))
        } else {
            None
        };

        // Build the rate limiter from the TOML config when enabled.
        #[cfg(feature = "rate-limiting")]
        let rate_limiter = if config.rate_limit.enabled {
            let rl = &config.rate_limit;
            tracing::info!(
                qps = rl.default_qps,
                burst = rl.default_burst,
                key_by = ?rl.key_by,
                on_limit = ?rl.on_limit,
                cost_estimation = rl.cost_estimation,
                overrides = rl.overrides.len(),
                "rate limiting enabled"
            );
            if rl.key_by == crate::config::RateLimitKeyBy::Tenant
                && (!config.multi_tenancy.enabled || config.multi_tenancy.tenant_list().is_empty())
            {
                tracing::warn!(
                    fallback = %rl.unknown_tenant_key,
                    "[rate_limit] key_by = \"tenant\" without [multi_tenancy] tenants: no session \
                     names a configured tenant, so every one is keyed by unknown_tenant_key"
                );
            }
            Some(Arc::new(crate::rate_limit::RateLimiter::new(
                rl.to_rate_limit_config(),
            )))
        } else {
            None
        };

        // INSERT coalescing (`[batch]`), built at startup once its tables are
        // validated with the config.
        let batcher = if config.batch.enabled {
            let bc = config.batch.to_coalesce_config()?;
            tracing::info!(
                tables = bc.tables.len(),
                max_rows = bc.max_rows,
                max_wait_ms = config.batch.max_wait_ms,
                max_bytes = bc.max_bytes,
                "INSERT coalescing enabled"
            );
            Some(Arc::new(
                crate::batch::Coalescer::new(bc)
                    .with_latency_buckets(&config.limits.latency_buckets_ms),
            ))
        } else {
            None
        };

        // Build the per-node circuit breaker manager when enabled.
        #[cfg(feature = "circuit-breaker")]
        let circuit_breaker = if config.circuit_breaker.enabled {
            let cb = &config.circuit_breaker;
            tracing::info!(
                failure_threshold = cb.failure_threshold,
                failure_window_secs = cb.failure_window_secs,
                open_secs = cb.open_secs,
                adaptive = cb.adaptive_enabled,
                node_overrides = cb.nodes.len(),
                "circuit breaker enabled"
            );
            let mgr = crate::circuit_breaker::CircuitBreakerManager::new(
                cb.to_manager_config(&config.nodes),
            );
            Some(Arc::new(mgr))
        } else {
            None
        };

        // Build the query-analytics engine when enabled.
        #[cfg(feature = "query-analytics")]
        let analytics = if config.analytics.enabled {
            let a = &config.analytics;
            let ac = a.to_analytics_config();
            tracing::info!(
                slow_query_ms = ac.slow_query.threshold.as_millis() as u64,
                expose_query_text = ac.expose_query_text,
                max_fingerprints = ac.max_fingerprints,
                queue_capacity = ac.queue_capacity,
                fingerprint_cache_size = ac.fingerprint_cache_size,
                fingerprint_cache_max_sql_bytes = ac.fingerprint_cache_max_sql_bytes,
                "query analytics enabled"
            );
            let engine = crate::analytics::QueryAnalytics::try_new(ac)
                .map_err(|e| ProxyError::Config(format!("analytics.slow_query.log_file: {e}")))?;
            Some(Arc::new(engine))
        } else {
            None
        };

        // The write generations every cache and catalog observer reads, when one runs.
        #[cfg(feature = "query-cache")]
        let table_generations = (config.cache.enabled
            || config.mcp.tool_cache_on()
            || {
                #[cfg(feature = "schema-routing")]
                {
                    config.schema_routing.enabled
                        && config.schema_routing.discover
                        && crate::schema_routing::DiscoveryLogin::from_config(&config).is_some()
                }
                #[cfg(not(feature = "schema-routing"))]
                {
                    false
                }
            }
            || (config.graphql_gateway.enabled
                && config.graphql_gateway.introspect
                && !config.graphql_gateway.backend_host.is_empty()))
        .then(|| Arc::new(crate::cache::TableGenerations::new()));

        // Build the query-result cache when enabled.
        #[cfg(feature = "query-cache")]
        let query_cache = if let (true, Some(generations)) =
            (config.cache.enabled, table_generations.as_ref())
        {
            let c = &config.cache;
            let table_ttls = c.tables.iter().filter(|t| t.ttl_secs.is_some()).count();
            tracing::info!(
                ttl_secs = c.ttl_secs,
                max_result_bytes = c.max_result_bytes,
                max_dependency_tables = c.max_dependency_tables,
                l2_max_bytes = c.l2_max_bytes,
                l2_compression = c.l2_compression.as_str(),
                semantic = c.semantic_enabled,
                exclude_tables = c.excluded_table_names().len(),
                table_ttls,
                "query cache enabled (L1 hot + L2 warm{})",
                if c.semantic_enabled {
                    " + L3 semantic"
                } else {
                    ""
                }
            );
            if c.semantic_enabled {
                let endpoint_host = reqwest::Url::parse(&c.semantic_embedding_endpoint)
                    .ok()
                    .and_then(|u| u.host_str().map(str::to_string))
                    .unwrap_or_default();
                tracing::info!(
                    semantic_match = c.semantic_match.as_str(),
                    endpoint_host = %endpoint_host,
                    model = %c.semantic_embedding_model,
                    dim = c.semantic_embedding_dim,
                    threshold = c.semantic_similarity_threshold,
                    "semantic cache tier on: only statements carrying /*helios:cache=semantic*/ \
                     use it; {}",
                    match c.semantic_match {
                        crate::config::SemanticMatch::Verbatim => {
                            "matches by the statement text as received (the embedding endpoint \
                             is not contacted)"
                        }
                        crate::config::SemanticMatch::Canonical
                            if c.semantic_similarity_threshold < 1.0 =>
                        {
                            "canonical form (PostgreSQL semantics; off once a backend reports \
                             HeliosDB); column-name embeddings are computed off the read path"
                        }
                        crate::config::SemanticMatch::Canonical => {
                            "exact canonical matches only (PostgreSQL semantics; off once a \
                             backend reports HeliosDB; the embedding endpoint is not contacted)"
                        }
                    }
                );
            }
            if c.heatmap_enabled {
                tracing::info!(
                    bucket_secs = c.heatmap_bucket_secs,
                    buckets = c.heatmap_buckets,
                    max_tables = c.heatmap_max_tables,
                    "cache heatmap on: GET /api/cache/heatmap"
                );
            }
            let mut cache_cfg = c.to_cache_config();
            if cache_cfg
                .invalidation_stream_secret
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .is_none()
            {
                cache_cfg.invalidation_stream_secret = config.fleet.resolved_secret();
            }
            Some(Arc::new(
                crate::cache::QueryCache::with_latency_buckets(
                    cache_cfg,
                    generations.clone(),
                    &config.limits.latency_buckets_ms,
                )
                .with_max_dependency_tables(c.max_dependency_tables)?,
            ))
        } else {
            None
        };

        // Table exclusions bind every result cache; only built when one runs.
        #[cfg(any(feature = "query-cache", feature = "edge-proxy"))]
        let table_exclusions = {
            let names = config.cache.excluded_table_names();
            let caching = (cfg!(feature = "query-cache")
                && (config.cache.enabled || config.mcp.tool_cache_on()))
                || (cfg!(feature = "edge-proxy") && config.edge.enabled);
            (caching && !names.is_empty())
                .then(|| Arc::new(crate::sql_text::TableExclusions::new(names)))
        };
        // Volatile-function refusal, shared by both result caches: the built-in
        // list plus the operator's extras. Always built (startup only; cheap).
        #[cfg(any(feature = "query-cache", feature = "edge-proxy"))]
        let volatile_scan = Arc::new(crate::sql_text::VolatileScan::new(
            &config.cache.extra_volatile_functions,
        ));
        // The MCP tool-result cache, on the shared generations, volatile scan
        // and exclusions.
        #[cfg(feature = "query-cache")]
        let mcp_tool_cache = match (config.mcp.tool_cache_on(), table_generations.as_ref()) {
            (true, Some(generations)) => {
                let m = &config.mcp;
                tracing::info!(
                    ttl_secs = m.tool_cache_ttl_secs,
                    catalog_ttl_secs = m.tool_cache_catalog_ttl_secs,
                    max_entries = m.tool_cache_max_entries,
                    max_bytes = m.tool_cache_max_bytes,
                    max_entries_per_principal = m.tool_cache_max_entries_per_principal,
                    max_bytes_per_principal = m.tool_cache_max_bytes_per_principal,
                    "MCP tool-result cache enabled (query, list_tables)"
                );
                Some(Arc::new(crate::mcp_cache::McpToolCache::from_config(
                    &config,
                    generations.clone(),
                    volatile_scan.clone(),
                    table_exclusions.clone(),
                )))
            }
            _ => None,
        };
        // Table TTLs bind the edge cache too, as a cap: an edge entry never
        // outlives a shorter `[[cache.tables]]` TTL of a table its read names.
        #[cfg(feature = "edge-proxy")]
        let edge_table_ttls = if config.edge.enabled {
            crate::sql_text::ShorterTtls::new(
                config.cache.tables.iter().filter_map(|t| {
                    t.ttl_secs
                        .map(|secs| (t.name.as_str(), std::time::Duration::from_secs(secs)))
                }),
                config.edge.default_ttl(),
            )
            .map(Arc::new)
        } else {
            None
        };

        // Catalog dependency resolution (`PX-F05`), for whichever result cache runs.
        #[cfg(any(feature = "query-cache", feature = "edge-proxy"))]
        let cache_deps = {
            let c = &config.cache;
            let caching = (cfg!(feature = "query-cache") && c.enabled)
                || (cfg!(feature = "edge-proxy") && config.edge.enabled);
            match c.effective_dependency_resolution() {
                crate::config::DependencyResolution::Catalog if caching => {
                    tracing::info!(
                        ttl_secs = c.dependency_resolution_ttl_secs,
                        max_entries = c.dependency_resolution_max_entries,
                        unsupported = c.dependency_resolution_unsupported.as_str(),
                        "result-cache dependency resolution on: a cached read of a view, a \
                         row-level security policy or a partition hierarchy depends on the \
                         relations it reads through them"
                    );
                    if c.dependency_resolution_unsupported
                        == crate::config::DependencyResolutionUnsupported::Names
                    {
                        tracing::warn!(
                            "cache.dependency_resolution_unsupported = \"names\": on a backend \
                             that cannot run the dependency resolver (no PostgreSQL catalog, as \
                             on HeliosDB-Nano) a cached read depends on the relations it names \
                             only, and a write to a view's, policy's or partition's other \
                             relations does not retire it"
                        );
                    }
                    Some(Arc::new(cache_deps::DependencyMap::new(
                        Duration::from_secs(c.dependency_resolution_ttl_secs),
                        c.dependency_resolution_max_entries,
                        c.max_dependency_tables,
                        c.dependency_resolution_unsupported,
                    )))
                }
                crate::config::DependencyResolution::Off
                    if caching && c.trust_backend_read_effects =>
                {
                    tracing::warn!(
                        "cache.dependency_resolution = \"off\" with trust_backend_read_effects: \
                         a cached read of a view, a row-level security policy or a partition \
                         hierarchy is not retired by writes to the relations it reads through \
                         them"
                    );
                    None
                }
                _ => None,
            }
        };

        // Build the SQL query rewriter from the configured rules.
        #[cfg(feature = "query-rewriting")]
        let rewriter = if config.query_rewrite.enabled && !config.query_rewrite.rules.is_empty() {
            use crate::rewriter::{
                QueryPattern, QueryRewriter, RewriteRule, RewriterConfig, Transformation,
            };
            let rw = QueryRewriter::new(RewriterConfig {
                enabled: true,
                ..Default::default()
            });
            let mut n = 0usize;
            for (i, r) in config.query_rewrite.rules.iter().enumerate() {
                let transformation =
                    if let (Some(from), Some(to)) = (&r.match_table, &r.replace_table_with) {
                        Transformation::ReplaceTable {
                            from: from.clone(),
                            to: to.clone(),
                        }
                    } else if let Some(w) = &r.append_where {
                        Transformation::AppendWhereAnd(w.clone())
                    } else if let Some(limit) = r.add_limit {
                        Transformation::AddLimit(limit)
                    } else {
                        continue; // no transformation specified — skip
                    };
                let pattern = if let Some(t) = &r.match_table {
                    QueryPattern::Table(t.clone())
                } else if let Some(re) = &r.match_regex {
                    QueryPattern::regex(re.clone())
                } else {
                    QueryPattern::All
                };
                rw.add_rule(
                    RewriteRule::build(format!("rule-{i}"))
                        .pattern(pattern)
                        .transform(transformation)
                        .build(),
                );
                n += 1;
            }
            tracing::info!(rules = n, "query rewriting enabled");
            Some(Arc::new(rw))
        } else {
            None
        };

        // Build the multi-tenancy manager from the configured tenants (or
        // dynamic `from_claim` row-level tenant tables).
        #[cfg(feature = "multi-tenancy")]
        let tenant_manager = if config.multi_tenancy.enabled
            && (config.multi_tenancy.tenant_ids().next().is_some()
                || (config.auth.mode.is_identity()
                    && config.auth.tenant_binding == crate::config::TenantBinding::FromClaim
                    && !config.multi_tenancy.tenant_tables.is_empty()))
        {
            use crate::multi_tenancy::{
                IdentificationMethod, IsolationStrategy, MultiTenancyConfig, TenantConfig,
                TenantId, TenantManagerBuilder, TenantQueryTransformer,
            };
            let mt = &config.multi_tenancy;
            let identification = match mt.identify_by.as_str() {
                "database" => IdentificationMethod::DatabaseName,
                param => IdentificationMethod::Header {
                    header_name: param.to_string(),
                },
            };
            // `unknown_tenant = "refuse"`: a session with no identified
            // tenant may not run statements on the tenant tables.
            let refuse_unknown_tenant_tables = match mt.unknown_tenant {
                crate::config::UnknownTenantPolicy::Refuse if !mt.tenant_tables.is_empty() => Some(
                    mt.tenant_tables
                        .iter()
                        .map(|t| {
                            let name = t.rsplit('.').next().unwrap_or(t).to_ascii_lowercase();
                            crate::sql_lex::truncated_identifier(&name).to_string()
                        })
                        .collect(),
                ),
                _ => None,
            };
            let mut mtc = MultiTenancyConfig {
                enabled: true,
                identification,
                refuse_unknown_tenant_tables,
                ..Default::default()
            };
            mtc.default_config.isolation =
                IsolationStrategy::row("public", mt.tenant_column.clone());
            // Configure which tables are tenant-scoped + the filter column.
            let table_refs: Vec<&str> = mt.tenant_tables.iter().map(|s| s.as_str()).collect();
            let transformer = TenantQueryTransformer::new()
                .register_tables(&table_refs, mt.tenant_column.clone())
                .with_refused_functions(&mt.refused_functions);
            let tm = TenantManagerBuilder::new()
                .config(mtc)
                .query_transformer(transformer)
                .build();
            // Each tenant with its own isolation (W07): the row filter
            // applies to row tenants only; a schema, database or branch is
            // applied to the session's startup parameters at admission.
            for spec in &mt.tenant_list() {
                use crate::config::TenantIsolation;
                let isolation = match spec.isolation {
                    TenantIsolation::Row => {
                        IsolationStrategy::row("public", mt.tenant_column.clone())
                    }
                    TenantIsolation::Schema => IsolationStrategy::schema("", spec.schema_name()),
                    TenantIsolation::Database => IsolationStrategy::database(spec.database_name()),
                    TenantIsolation::Branch => IsolationStrategy::branch(spec.branch_name()),
                };
                tm.register_tenant(TenantConfig::new(TenantId::new(spec.id.clone()), isolation));
            }
            tracing::info!(
                tenants = mt.tenants.len(),
                isolated = mt.has_non_row_tenants(),
                identify_by = %mt.identify_by,
                "multi-tenancy enabled"
            );
            Some(Arc::new(tm))
        } else {
            None
        };

        // Build schema/workload routing when enabled.
        #[cfg(feature = "schema-routing")]
        let schema_analyzer = config
            .schema_routing
            .enabled
            .then(|| Self::build_schema_routing(&config));

        // Size the client-connection permit pool once, here at startup. A `0`
        // cap (the default) leaves it `None` so the accept path is unchanged.
        let client_slots = match resolved_limits.max_client_connections {
            0 => None,
            n => {
                tracing::info!(
                    max_client_connections = n,
                    "client connection cap enabled; excess connections are refused with SQLSTATE 53300"
                );
                Some(Arc::new(tokio::sync::Semaphore::new(n)))
            }
        };
        // H-01: authoritative topology tracker (static/standalone by default).
        let (primary_tracker, authoritative_topology, topology_poller) =
            Self::build_primary_tracker(&config);
        let gateway_pools = Arc::new(crate::gateway_pool::GatewayPools::new(
            resolved_limits.gateway_pool_max_idle,
        ));
        #[cfg(not(feature = "multi-tenancy"))]
        if config.multi_tenancy.enabled {
            tracing::warn!(
                "[multi_tenancy] enabled = true but this build lacks the `multi-tenancy` feature: row isolation, tenant client caps, request budgets and per-tenant pool settings are inactive"
            );
        }
        let switchover = switchover::Switchover::from_config(
            &config.switchover,
            &config.limits.latency_buckets_ms,
        );
        let upgrade_barrier = switchover.barrier.clone();
        let any_node_unhealthy = health.values().any(|h| !h.healthy);
        let state = Arc::new(ServerState {
            limits: resolved_limits,
            client_slots,
            sessions: DashMap::new(),
            draining: std::sync::atomic::AtomicBool::new(false),
            health: ArcSwap::from_pointee(health),
            health_write: parking_lot::Mutex::new(()),
            any_node_unhealthy: std::sync::atomic::AtomicBool::new(any_node_unhealthy),
            live_config: ArcSwap::from_pointee(config.clone()),
            metrics: server_metrics,
            cancel_map: Arc::new(DashMap::new()),
            cancel_order: Arc::new(parking_lot::Mutex::new(std::collections::VecDeque::new())),
            tls_acceptor: arc_swap::ArcSwapOption::from(tls_acceptor.map(Arc::new)),
            backend_tls_config: ArcSwap::from(backend_tls_config),
            auth_file,
            #[cfg(feature = "auth-proxy")]
            auth_gateway,
            mirror,
            cutover: Arc::new(ArcSwap::from_pointee(None)),
            offload_refusals: OffloadRefusals::default(),
            tr_refusal_counters: Arc::new(tr::TrRefusalCounters::default()),
            commit_outcome_ready: dashmap::DashSet::new(),
            primary_tracker,
            authoritative_topology,
            routing: Arc::new(crate::routing_snapshot::RoutingView::new(
                authoritative_topology,
            )),
            switchover,
            upgrade_orchestrator: {
                let mut upgrade_tpl = build_replay_backend_template(&config);
                upgrade_tpl.user = config.topology.user.clone();
                upgrade_tpl.password = config.topology.password.clone();
                upgrade_tpl.database = (!config.topology.database.trim().is_empty())
                    .then(|| config.topology.database.clone());
                upgrade_tpl.application_name = Some("heliosdb-proxy-upgrade".to_string());
                Arc::new(
                    crate::upgrade_orchestrator::UpgradeOrchestrator::with_barrier(
                        upgrade_barrier,
                        upgrade_tpl,
                    ),
                )
            },
            #[cfg(feature = "oads")]
            oads: arc_swap::ArcSwapOption::empty(),
            #[cfg(feature = "oads")]
            oads_active: std::sync::atomic::AtomicBool::new(false),
            batcher,
            latest_primary_lsn: Arc::new(AtomicU64::new(0)),
            gateway_pools,
            node_slots: Arc::new(crate::node_slots::NodeSlots::from_config(&config)),
            latency_gate: Default::default(),
            node_overrides: Arc::new(crate::node_overrides::NodeOverrides::new()),
            #[cfg(feature = "multi-tenancy")]
            tenant_slots: Arc::new(crate::tenant_slots::TenantSlots::from_config(&config)),
            #[cfg(not(feature = "multi-tenancy"))]
            tenant_slots: Arc::new(crate::tenant_slots::TenantSlots::default()),
            tenant_controls: Arc::new(crate::tenant_controls::TenantRuntimeControls::from_config(
                &config,
            )),
            tenant_latency: if config.multi_tenancy.enabled
                && config.multi_tenancy.latency_histogram
            {
                let tl = crate::metrics_hist::TenantLatency::new(
                    &config.limits.latency_buckets_ms,
                    config.multi_tenancy.latency_max_tenants,
                );
                tl.preregister(config.multi_tenancy.tenant_ids());
                Some(Arc::new(tl))
            } else {
                None
            },
            latency: Arc::new(crate::metrics_hist::ProxyLatency::new(
                &config.limits.latency_buckets_ms,
            )),
            promoter: Arc::new(parking_lot::Mutex::new(Default::default())),
            topology_poller,
            lb_state: LoadBalancerState {
                rr_counter: AtomicU64::new(0),
            },
            #[cfg(feature = "routing-hints")]
            hint_parser: if config.routing_hints.enabled {
                tracing::info!(
                    strip = config.routing_hints.strip_hints,
                    "SQL-comment routing hints enabled"
                );
                Some(if config.routing_hints.strip_hints {
                    crate::routing::HintParser::new()
                } else {
                    crate::routing::HintParser::without_stripping()
                })
            } else {
                None
            },
            #[cfg(feature = "rate-limiting")]
            rate_limiter,
            #[cfg(feature = "circuit-breaker")]
            circuit_breaker,
            #[cfg(feature = "query-analytics")]
            analytics,
            #[cfg(feature = "query-cache")]
            query_cache,
            #[cfg(feature = "query-cache")]
            table_generations,
            #[cfg(feature = "query-cache")]
            mcp_tool_cache,
            #[cfg(any(feature = "query-cache", feature = "edge-proxy"))]
            table_exclusions,
            #[cfg(any(feature = "query-cache", feature = "edge-proxy"))]
            volatile_scan,
            #[cfg(feature = "edge-proxy")]
            edge_table_ttls,
            #[cfg(feature = "query-rewriting")]
            rewriter,
            #[cfg(feature = "multi-tenancy")]
            tenant_manager,
            #[cfg(feature = "schema-routing")]
            schema_analyzer,
            #[cfg(feature = "pool-modes")]
            backend_pool,
            #[cfg(feature = "wasm-plugins")]
            plugin_manager,
            transaction_journal: Arc::new(journal),
            tr_read_policy: Arc::new(TrReadPolicy::from_config(&config.tr_read_functions)),
            #[cfg(feature = "anomaly-detection")]
            anomaly_detector: Arc::new(crate::anomaly::AnomalyDetector::new(
                config.anomaly.to_anomaly_config(),
            )),
            #[cfg(feature = "edge-proxy")]
            edge_cache: Arc::new(crate::edge::EdgeCache::with_budget(
                config.edge.max_entries.max(1),
                config.cache.max_cacheable_response_bytes,
                if config.edge.max_total_bytes == 0 {
                    usize::MAX
                } else {
                    config.edge.max_total_bytes
                },
            )),
            #[cfg(feature = "edge-proxy")]
            edge_registry: Arc::new(crate::edge::EdgeRegistry::new(
                config.edge.max_edges,
                std::time::Duration::from_secs(config.edge.liveness_window_secs),
            )),
            #[cfg(any(feature = "query-cache", feature = "edge-proxy"))]
            heliosdb_backend: std::sync::atomic::AtomicBool::new(false),
            #[cfg(any(feature = "query-cache", feature = "edge-proxy"))]
            cache_deps,
            fleet: Arc::new(crate::fleet::FleetCoordinator::new(Arc::new(
                config.clone(),
            ))),
            session_migrate: (config.fleet.enabled && config.fleet.session_migrate_enabled).then(
                || {
                    Arc::new(
                        crate::session_migrate::SessionMigrate::new()
                            .with_max_sessions(config.fleet.session_migrate_max_sessions)
                            .with_temp_table_migration(config.fleet.session_migrate_temp_tables),
                    )
                },
            ),
            sharding: if config.sharding.enabled {
                let mut rt = crate::sharding::ShardRuntime::new(config.sharding.clone())
                    .map(|rt| rt.with_hash_mode(config.sharding.hash_mode))
                    .map_err(ProxyError::Config)?;
                if config.sharding.home_shard.is_some() {
                    rt = rt
                        .with_home_shard(config.sharding.home_shard.as_deref())
                        .map_err(ProxyError::Config)?;
                }
                rt = rt.with_replication_config(config.sharding.replication.clone());
                if let Some(p) = config.sharding.handover_state_path.as_deref() {
                    rt = rt.with_handover_state_path(p).map_err(ProxyError::Config)?;
                }
                Some(Arc::new(rt))
            } else {
                None
            },
        });
        if let Some(sh) = state.sharding.as_ref() {
            sh.rearm_handover_gate(&state.switchover.gate);
        }
        Self::publish_routing(&state);
        let admin_state = Arc::new(AdminState::from_initial_config_with_policy(
            &config,
            state.metrics.policy.clone(),
        ));

        #[cfg(feature = "oads")]
        let auto_enable_oads = config.oads.enabled;
        #[cfg(feature = "oads")]
        let oads_spec_version = config.oads.spec_version.clone();
        if let Some(sm) = state.session_migrate.as_ref() {
            state.fleet.attach_session_migrate(sm.clone());
        }
        let server = Self {
            journal_recovered: std::sync::Mutex::new(journal_recovered),
            config,
            state,
            admin_state,
            shutdown_tx,
            config_path: None,
            config_overrides: Arc::new(|_| {}),
        };
        #[cfg(feature = "oads")]
        let server = if auto_enable_oads {
            let secret = crate::oads::engines::default_signing_secret_from_env();
            let reg = crate::oads::OadsRegistry::builder()
                .with_builtin_conformance_bundle(secret)
                .build();
            tracing::info!(
                spec_version = %oads_spec_version,
                "OADS built-in conformance bundle enabled"
            );
            server.with_oads_registry(reg)
        } else {
            server
        };
        Ok(server)
    }

    /// Record the config file path so `SIGHUP` can re-read it for a live
    /// reload (Batch H). Without a path (config built from CLI flags/defaults)
    /// a `SIGHUP` is logged and ignored — there is nothing to re-read.
    pub fn with_config_path(mut self, path: Option<String>) -> Self {
        self.config_path = path;
        self
    }

    /// Apply `overrides` to the config file at every reload, as the caller did
    /// at startup ([`ProxyConfig::from_file_with`]): command-line flags keep
    /// winning over the file, and are not reported as changes to it.
    pub fn with_config_overrides(
        mut self,
        overrides: impl Fn(&mut ProxyConfig) + Send + Sync + 'static,
    ) -> Self {
        self.config_overrides = Arc::new(overrides);
        self
    }

    /// A stream that yields once per `SIGHUP`. On non-Unix platforms it never
    /// yields (config reload is Unix-signal driven).
    #[cfg(unix)]
    fn hangup_stream() -> tokio::signal::unix::Signal {
        tokio::signal::unix::signal(tokio::signal::unix::SignalKind::hangup())
            .expect("failed to install SIGHUP handler")
    }
    #[cfg(not(unix))]
    fn hangup_stream() -> HangupNever {
        HangupNever
    }

    /// A stream that yields once per `SIGUSR2` — the graceful binary-handoff
    /// drain trigger. Never yields on non-Unix platforms.
    #[cfg(unix)]
    fn usr2_stream() -> tokio::signal::unix::Signal {
        tokio::signal::unix::signal(tokio::signal::unix::SignalKind::user_defined2())
            .expect("failed to install SIGUSR2 handler")
    }
    #[cfg(not(unix))]
    fn usr2_stream() -> HangupNever {
        HangupNever
    }

    /// A stream that yields once per `SIGTERM`, the stop signal of `docker
    /// stop`, Kubernetes and systemd: the shutdown drain. Never yields on
    /// non-Unix platforms.
    #[cfg(unix)]
    fn terminate_stream() -> tokio::signal::unix::Signal {
        tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
            .expect("failed to install SIGTERM handler")
    }
    #[cfg(not(unix))]
    fn terminate_stream() -> HangupNever {
        HangupNever
    }

    /// A stream that yields once per `SIGINT` (ctrl-c): the same shutdown
    /// drain as `SIGTERM`. Never yields on non-Unix platforms.
    #[cfg(unix)]
    fn interrupt_stream() -> tokio::signal::unix::Signal {
        tokio::signal::unix::signal(tokio::signal::unix::SignalKind::interrupt())
            .expect("failed to install SIGINT handler")
    }
    #[cfg(not(unix))]
    fn interrupt_stream() -> HangupNever {
        HangupNever
    }

    /// Write out what the recovery journal has queued and release its
    /// directory owner lock before the server exits (`SIGUSR2`, `SIGTERM`,
    /// `SIGINT`, and programmatic [`ProxyServer::shutdown`]: `PX-S08`/`PX-S09`).
    async fn flush_recovery_journal_on_exit(state: &ServerState, stop: Stop) {
        if !state.transaction_journal.has_sink() {
            return;
        }
        let journal = state.transaction_journal.clone();
        let budget = if stop == Stop::Abrupt {
            Duration::from_secs(2)
        } else {
            Self::drain_timeout(state.live_config.load().shutdown_drain_timeout_secs)
        };
        let flushed = tokio::time::timeout(
            budget,
            tokio::task::spawn_blocking(move || journal.release_sink()),
        )
        .await;
        if !matches!(flushed, Ok(Ok(()))) {
            tracing::warn!("recovery journal did not finish writing before shutdown");
        }
    }

    /// The sessions a binary handoff offers to the `[fleet]` peers: taken
    /// before the drain ends them, and pushed while it runs. Empty for any
    /// other stop, and unless `[fleet] session_migrate_enabled` is set.
    async fn sessions_to_hand_off(
        state: &ServerState,
        stop: Stop,
    ) -> Vec<crate::session_migrate::SessionHandoffBundle> {
        if stop != Stop::Handoff || state.session_migrate.is_none() {
            return Vec::new();
        }
        let min_lsn = state.latest_primary_lsn.load(Ordering::Acquire);
        state.fleet.session_handoffs(min_lsn).await
    }

    /// Start the drain a shutdown and a binary handoff share, and return how
    /// long it may take.
    fn begin_graceful_drain(
        state: &ServerState,
        gateway_drain: &crate::gateway_drain::GatewayDrain,
        stop: Stop,
    ) -> Duration {
        // The listener is closed: `/health/ready` says so.
        state.metrics.policy.draining.store(true, Ordering::Relaxed);
        let timeout = Self::drain_timeout(state.live_config.load().shutdown_drain_timeout_secs);
        tracing::info!(
            reason = if stop == Stop::Handoff {
                "handoff"
            } else {
                "shutdown"
            },
            timeout_secs = timeout.as_secs(),
            active = state.sessions.len(),
            gateway_requests = gateway_drain.in_flight(),
            "draining in-flight connections"
        );
        Self::begin_drain(state);
        gateway_drain.close();
        timeout
    }

    /// Begin the shutdown drain: from here on every session ends, with a
    /// `57P01` FATAL, at the next point where it has nothing in flight: at
    /// once when it is waiting for its client outside a transaction, else
    /// when its transaction, extended cycle or COPY is over. The caller has
    /// closed the listener and bounds the wait (`drain_connections`).
    /// Idempotent.
    fn begin_drain(state: &ServerState) {
        // The flag first, then the wake-ups: see `DrainSignal`.
        state
            .draining
            .store(true, std::sync::atomic::Ordering::SeqCst);
        // Open INSERT batches run now, and no new one opens: their sessions
        // then end like any other once nothing of them is in flight.
        if let Some(batcher) = state.batcher.as_ref() {
            batcher.close();
        }
        for session in state.sessions.iter() {
            if let Some(waker) = session.drain_waker.lock().take() {
                waker.wake();
            }
        }
    }

    /// Wait for in-flight client connections and gateway requests to finish,
    /// up to `timeout`. Used by the graceful drain after the listeners are
    /// closed — the session map is the live active-connection gauge (one
    /// entry per accepted connection), `gateways` counts accepted gateway
    /// requests whose handler has not returned, `workers` the connections
    /// given to the workers of `thread_per_core`.
    async fn drain_connections(
        state: &Arc<ServerState>,
        gateways: &crate::gateway_drain::GatewayDrain,
        workers: Option<&crate::runtime::WorkerLoadTracker>,
        timeout: Duration,
    ) {
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            // A connection on its way to a worker is not a session yet.
            let dispatched = workers.map_or(0, |w| w.snapshot().0.iter().sum());
            let active = state.sessions.len().max(dispatched);
            let gateway_requests = gateways.in_flight();
            if active == 0 && gateway_requests == 0 {
                tracing::info!(
                    "drain complete — all in-flight connections and gateway requests finished"
                );
                return;
            }
            if tokio::time::Instant::now() >= deadline {
                tracing::warn!(
                    active,
                    gateway_requests,
                    "drain timeout reached — exiting with connections still open"
                );
                return;
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    }

    /// Graceful-drain timeout: how long to keep serving in-flight connections
    /// after SIGUSR2, SIGTERM or SIGINT before exiting. Sourced from `shutdown_drain_timeout_secs`
    /// in the live config, with the `HELIOS_DRAIN_TIMEOUT_SECS` env var as a
    /// runtime override.
    fn drain_timeout(config_secs: u64) -> Duration {
        let secs = std::env::var("HELIOS_DRAIN_TIMEOUT_SECS")
            .ok()
            .and_then(|s| s.parse::<u64>().ok())
            .unwrap_or(config_secs);
        Duration::from_secs(secs)
    }

    /// Re-read the config file and hot-swap the live config (Batch H).
    ///
    /// New connections immediately use the reloaded config; in-flight sessions
    /// keep the snapshot they began with, so nothing is dropped. A parse error
    /// keeps the running config untouched. Socket-bound fields (listen/admin
    /// address) cannot change on an already-bound listener and are reported but
    /// not applied. The node set is reconciled into the health map so routing
    /// sees additions/removals at once.
    async fn reload_config(&self) {
        let _ = Self::reload_config_from(
            &self.state,
            &self.admin_state,
            self.config_path.as_deref(),
            &self.config_overrides,
        )
        .await;
    }

    async fn reload_config_from(
        state: &Arc<ServerState>,
        admin_state: &Arc<AdminState>,
        config_path: Option<&str>,
        overrides: &ConfigOverrides,
    ) -> std::result::Result<(bool, String), String> {
        let Some(path) = config_path else {
            tracing::warn!(
                "config reload requested but proxy was not started with a config file — keeping current config"
            );
            return Ok((false, state.live_config.load().canonical_sha256()));
        };
        tracing::info!(path, "reloading configuration");
        let new_config = match ProxyConfig::from_file_with(path, |config| overrides(config)) {
            Ok(c) => c,
            Err(e) => {
                let msg = format!("reload failed to parse {path}: {e}");
                tracing::error!(path, error = %e, "reload failed to parse — keeping current config");
                return Err(msg);
            }
        };
        Self::apply_live_config(state, admin_state, new_config, false).await
    }

    async fn apply_live_config(
        state: &Arc<ServerState>,
        admin_state: &Arc<AdminState>,
        mut new_config: ProxyConfig,
        strict_tune: bool,
    ) -> std::result::Result<(bool, String), String> {
        new_config.validate().map_err(|e| e.to_string())?;
        let old = state.live_config.load_full();
        // [edge] is applied at startup only: the EdgeClient subscription and
        // the registry GC task are spawned once in run() from the boot
        // config. Letting the per-connection data path follow a reloaded
        // [edge] would half-enable the feature (e.g. role=edge serving
        // cached reads with no invalidation subscription ever spawned), so
        // carry the running section forward — same warn-and-keep treatment
        // as listen_address/admin_address.
        if new_config.edge != old.edge {
            tracing::warn!(
                "[edge] configuration changed on SIGHUP but is applied at startup only — \
                 keeping the running edge settings (restart to apply)"
            );
            new_config.edge = old.edge.clone();
        }
        if new_config.mcp.trust_backend_read_effects != old.mcp.trust_backend_read_effects {
            tracing::warn!(
                "[mcp] trust_backend_read_effects changed on SIGHUP but is startup-only; keeping the running contract (restart to apply)"
            );
            new_config.mcp.trust_backend_read_effects = old.mcp.trust_backend_read_effects;
        }
        // [multi_tenancy] is built once at startup (tenant manager, client
        // caps, request budgets). A reload resizes the caps and byte budgets
        // the running tenants already have; any other change is refused
        // whole: warn and keep the running section, like [edge].
        if new_config.multi_tenancy != old.multi_tenancy {
            match state
                .tenant_slots
                .reload_caps(&old.multi_tenancy, &new_config.multi_tenancy)
            {
                Ok(changes) => {
                    for change in &changes {
                        tracing::info!(
                            tenant = %change.tenant,
                            cap = change.cap.keys(),
                            from = change.from,
                            to = change.to,
                            "[multi_tenancy] cap resized on SIGHUP; a lowered cap admits nobody new until its holders are back under it"
                        );
                    }
                }
                Err(reason) => {
                    if strict_tune {
                        return Err(reason);
                    }
                    tracing::warn!(
                        %reason,
                        old = ?old.multi_tenancy,
                        new = ?new_config.multi_tenancy,
                        "[multi_tenancy] changed on SIGHUP beyond resizing existing per-tenant caps — keeping the running settings (restart, or a SIGUSR2 handoff, to apply)"
                    );
                    new_config.multi_tenancy = old.multi_tenancy.clone();
                }
            }
            state
                .tenant_controls
                .sync_from_multi_tenancy(&new_config.multi_tenancy);
        }
        // tr_mode follows a reload for new sessions; the tenant replay-byte
        // budgets apply only to sessions that record their transactions.
        let records = |m: TrMode| matches!(m, TrMode::Select | TrMode::Transaction);
        if state.tenant_slots.has_replay_budgets()
            && records(new_config.effective_tr_mode()) != records(old.effective_tr_mode())
        {
            tracing::warn!(
                old = ?old.effective_tr_mode(),
                new = ?new_config.effective_tr_mode(),
                "tr_mode changed on SIGHUP: [multi_tenancy] replay-byte budgets {} for new sessions",
                if records(new_config.effective_tr_mode()) {
                    "now apply"
                } else {
                    "no longer apply"
                }
            );
        }
        // [cache] builds the query cache (tiers, TTLs, the semantic tier and
        // its embedding client), the logical source and the table exclusions
        // once at startup, so a reload cannot apply it: carry the running
        // section forward. max_cacheable_response_bytes is the exception —
        // every cacheable read takes it from the live config (and the [edge]
        // cache's per-entry ceiling follows it, below).
        let mut incoming = new_config.cache.clone();
        incoming.max_cacheable_response_bytes = old.cache.max_cacheable_response_bytes;
        if incoming != old.cache {
            tracing::warn!(
                "[cache] configuration changed on SIGHUP but is applied at startup only — \
                 keeping the running cache settings (restart to apply); \
                 max_cacheable_response_bytes is applied"
            );
            let max_cacheable = new_config.cache.max_cacheable_response_bytes;
            new_config.cache = old.cache.clone();
            new_config.cache.max_cacheable_response_bytes = max_cacheable;
        }
        // `[limits]` is resolved once at startup into `state.limits` (and, for
        // max_client_connections, into the already-sized `client_slots`
        // semaphore whose outstanding permits could not be revoked anyway), so
        // a reload cannot apply it. Warn on the client-side stability bounds
        // rather than let an operator believe a SIGHUP armed them.
        if new_config.limits.max_client_connections != old.limits.max_client_connections
            || new_config.limits.client_idle_timeout_secs != old.limits.client_idle_timeout_secs
            || new_config.limits.copy_idle_timeout_secs != old.limits.copy_idle_timeout_secs
            || new_config.limits.client_admission_wait_secs != old.limits.client_admission_wait_secs
            || new_config.limits.client_tcp_keepalive_secs != old.limits.client_tcp_keepalive_secs
        {
            tracing::warn!(
                old_max_client_connections = old.limits.max_client_connections,
                new_max_client_connections = new_config.limits.max_client_connections,
                old_client_idle_timeout_secs = old.limits.client_idle_timeout_secs,
                new_client_idle_timeout_secs = new_config.limits.client_idle_timeout_secs,
                old_client_admission_wait_secs = old.limits.client_admission_wait_secs,
                new_client_admission_wait_secs = new_config.limits.client_admission_wait_secs,
                old_client_tcp_keepalive_secs = old.limits.client_tcp_keepalive_secs,
                new_client_tcp_keepalive_secs = new_config.limits.client_tcp_keepalive_secs,
                "[limits] max_client_connections / client_idle_timeout_secs / copy_idle_timeout_secs / client_admission_wait_secs / client_tcp_keepalive_secs changed on SIGHUP but are applied at startup only — keeping the running values (restart to apply)"
            );
            // Keep the published config truthful: `/config` must not advertise
            // a cap/idle timeout that is not the one in effect (same treatment
            // as `[edge]` above).
            new_config.limits.max_client_connections = old.limits.max_client_connections;
            new_config.limits.client_idle_timeout_secs = old.limits.client_idle_timeout_secs;
            new_config.limits.copy_idle_timeout_secs = old.limits.copy_idle_timeout_secs;
            new_config.limits.client_admission_wait_secs = old.limits.client_admission_wait_secs;
            new_config.limits.client_tcp_keepalive_secs = old.limits.client_tcp_keepalive_secs;
        }
        // `[plugins]` builds the plugin runtime (limits, trust root, the
        // watched directory) once at startup: carry the running section
        // forward. A SIGHUP does rescan the plugin directory, so files added,
        // changed or removed since the last scan apply without hot reload.
        if new_config.plugins != old.plugins {
            tracing::warn!(
                "[plugins] configuration changed on SIGHUP but is applied at startup only — \
                 keeping the running plugin settings (restart to apply); the plugin directory \
                 is rescanned"
            );
            new_config.plugins = old.plugins.clone();
        }
        #[cfg(feature = "wasm-plugins")]
        if let Some(pm) = state.plugin_manager.clone() {
            match tokio::task::spawn_blocking(move || pm.rescan(true)).await {
                Ok(report) => tracing::info!(
                    loaded = ?report.loaded,
                    updated = ?report.updated,
                    unloaded = ?report.unloaded,
                    failed = report.failed.len(),
                    "SIGHUP: plugin directory rescanned"
                ),
                Err(e) => tracing::error!(error = %e, "SIGHUP: plugin directory rescan panicked"),
            }
        }
        // `[switchover]` (the hold gate and its waits) and `[batch]` (the
        // INSERT coalescer) are built once at startup: keep the running
        // sections, like `[edge]`.
        if new_config.switchover != old.switchover {
            tracing::warn!(
                "[switchover] configuration changed on SIGHUP but is applied at startup only — \
                 keeping the running settings (restart to apply)"
            );
            new_config.switchover = old.switchover.clone();
        }
        if new_config.batch != old.batch {
            tracing::warn!(
                "[batch] configuration changed on SIGHUP but is applied at startup only — \
                 keeping the running settings (restart to apply)"
            );
            new_config.batch = old.batch.clone();
        }
        if new_config.listen_address != old.listen_address {
            tracing::warn!(old = %old.listen_address, new = %new_config.listen_address,
                "listen_address change needs a restart/handoff; the bound socket is kept");
            new_config.listen_address = old.listen_address.clone();
        }
        if new_config.admin_address != old.admin_address {
            tracing::warn!(old = %old.admin_address, new = %new_config.admin_address,
                "admin_address change needs a restart/handoff; the bound socket is kept");
            new_config.admin_address = old.admin_address.clone();
        }
        if new_config.admin_token != old.admin_token {
            tracing::warn!("admin_token changed on SIGHUP — updating live admin bearer token");
            admin_state
                .with_auth_token(new_config.admin_token.clone())
                .await;
        }
        // Check remaining startup-only sections (`[journal]`, `[auth]`,
        // gateways, `[topology]`, `[auto_promote]`, `[mirror]`, `[branch]`,
        // `[routing_hints]`, `[rate_limit]`, `[circuit_breaker]`,
        // `[analytics]`, `[anomaly]`, `[query_rewrite]`, `[schema_routing]`,
        // `[runtime]`, `[observability]`, `[oads]`, `[fleet]` session handoff,
        // `[admin]`, and startup-only reconnect/replay limits): warn explicitly
        // and carry the running values forward so `/config` and `/capabilities`
        // stay truthful until a restart / SIGUSR2 handoff.
        {
            fn differs<T: serde::Serialize>(a: &T, b: &T) -> bool {
                serde_json::to_value(a).ok() != serde_json::to_value(b).ok()
            }
            let mut startup_only_changed: Vec<&'static str> = Vec::new();
            if differs(&new_config.journal, &old.journal) {
                startup_only_changed.push("[journal]");
                new_config.journal = old.journal.clone();
            }
            if differs(&new_config.http_gateway, &old.http_gateway) {
                startup_only_changed.push("[http_gateway]");
                new_config.http_gateway = old.http_gateway.clone();
            }
            if differs(&new_config.graphql_gateway, &old.graphql_gateway) {
                startup_only_changed.push("[graphql_gateway]");
                new_config.graphql_gateway = old.graphql_gateway.clone();
            }
            if differs(&new_config.mcp, &old.mcp) {
                startup_only_changed.push("[mcp]");
                new_config.mcp = old.mcp.clone();
            }
            if differs(&new_config.topology, &old.topology) {
                startup_only_changed.push("[topology]");
                new_config.topology = old.topology.clone();
            }
            if differs(&new_config.auto_promote, &old.auto_promote) {
                startup_only_changed.push("[auto_promote]");
                new_config.auto_promote = old.auto_promote.clone();
            }
            if differs(&new_config.mirror, &old.mirror) {
                startup_only_changed.push("[mirror]");
                new_config.mirror = old.mirror.clone();
            }
            if differs(&new_config.branch, &old.branch) {
                startup_only_changed.push("[branch]");
                new_config.branch = old.branch.clone();
            }
            if differs(&new_config.routing_hints, &old.routing_hints) {
                startup_only_changed.push("[routing_hints]");
                new_config.routing_hints = old.routing_hints.clone();
            }
            if differs(&new_config.anomaly, &old.anomaly) {
                startup_only_changed.push("[anomaly]");
                new_config.anomaly = old.anomaly.clone();
            }
            if differs(&new_config.query_rewrite, &old.query_rewrite) {
                startup_only_changed.push("[query_rewrite]");
                new_config.query_rewrite = old.query_rewrite.clone();
            }
            if differs(&new_config.schema_routing, &old.schema_routing) {
                startup_only_changed.push("[schema_routing]");
                new_config.schema_routing = old.schema_routing.clone();
            }
            if new_config.runtime != old.runtime {
                startup_only_changed.push("[runtime]");
                new_config.runtime = old.runtime.clone();
            }
            // Not `differs`: its headers are left out of the serialized form.
            if new_config.observability != old.observability {
                startup_only_changed.push("[observability]");
                new_config.observability = old.observability.clone();
            }
            if new_config.oads != old.oads {
                startup_only_changed.push("[oads]");
                new_config.oads = old.oads.clone();
            }
            {
                // The rest of `[fleet]` (peers, secret) is applied live.
                let (new, old) = (&mut new_config.fleet, &old.fleet);
                let handoff =
                    |f: &crate::config::FleetConfig| f.enabled && f.session_migrate_enabled;
                if handoff(new) && !handoff(old) && state.session_migrate.is_none() {
                    startup_only_changed.push("session handoff ([fleet] enabled)");
                }
                if (
                    new.session_migrate_enabled,
                    new.session_migrate_max_sessions,
                    new.session_migrate_temp_tables,
                ) != (
                    old.session_migrate_enabled,
                    old.session_migrate_max_sessions,
                    old.session_migrate_temp_tables,
                ) {
                    startup_only_changed.push("[fleet] session_migrate_*");
                    new.session_migrate_enabled = old.session_migrate_enabled;
                    new.session_migrate_max_sessions = old.session_migrate_max_sessions;
                    new.session_migrate_temp_tables = old.session_migrate_temp_tables;
                }
            }
            if new_config.admin.stats_max_items != old.admin.stats_max_items {
                startup_only_changed.push("[admin] stats_max_items");
                new_config.admin.stats_max_items = old.admin.stats_max_items;
            }
            if new_config.limits.max_concurrent_reconnects_per_node
                != old.limits.max_concurrent_reconnects_per_node
                || new_config.limits.max_concurrent_replays_per_node
                    != old.limits.max_concurrent_replays_per_node
            {
                startup_only_changed.push(
                    "[limits] max_concurrent_reconnects_per_node / max_concurrent_replays_per_node",
                );
                new_config.limits.max_concurrent_reconnects_per_node =
                    old.limits.max_concurrent_reconnects_per_node;
                new_config.limits.max_concurrent_replays_per_node =
                    old.limits.max_concurrent_replays_per_node;
            }
            if !startup_only_changed.is_empty() {
                tracing::warn!(
                    sections = ?startup_only_changed,
                    "startup-only configuration section(s) changed on SIGHUP — keeping the running settings (restart or SIGUSR2 handoff to apply)"
                );
            }
        }
        // The node caps (`[pool] max_connections`) size the node slots, and
        // the pooling mode and `max_pool_size` the data-path pool, once at
        // startup: keep the running values (W02).
        if new_config.pool.max_connections != old.pool.max_connections
            || new_config.pool_mode.mode != old.pool_mode.mode
            || new_config.pool_mode.max_pool_size != old.pool_mode.max_pool_size
        {
            tracing::warn!(
                old_max_connections = old.pool.max_connections,
                new_max_connections = new_config.pool.max_connections,
                old_mode = ?old.pool_mode.mode,
                new_mode = ?new_config.pool_mode.mode,
                old_max_pool_size = old.pool_mode.max_pool_size,
                new_max_pool_size = new_config.pool_mode.max_pool_size,
                "[pool] max_connections / [pool_mode] mode / max_pool_size changed on SIGHUP but are applied at startup only — keeping the running values (restart to apply)"
            );
            new_config.pool.max_connections = old.pool.max_connections;
            new_config.pool_mode.mode = old.pool_mode.mode;
            new_config.pool_mode.max_pool_size = old.pool_mode.max_pool_size;
        }
        Self::reload_rate_limit(state, &old, &mut new_config);
        Self::reload_circuit_breaker(state, &old, &mut new_config);
        Self::reload_analytics(state, &old, &mut new_config);
        Self::reload_auth(state, &old, &mut new_config);
        // Register any newly added nodes in `node_slots` with their configured
        // connection caps before reconciling health and publishing the config.
        state.node_slots.register_configured_nodes(&new_config);
        // Reconcile node health to the new node set before publishing the
        // config, so the first connection on the new config can route to it.
        Self::reconcile_health(state, &new_config);
        let nodes = new_config.nodes.len();
        let hba_rules = new_config.hba.len();
        // Standbys that refused password-less logins get another try: their
        // auth may have changed along with the config.
        state.offload_refusals.clear();
        // Certificate rotation: a changed cert/key on disk is picked up here
        // even when the [tls] section itself is unchanged.
        Self::reload_client_tls(state, &new_config);
        Self::reload_backend_tls(state, &new_config);
        // The relay's capture takes max_cacheable_response_bytes from the
        // live config; the [edge] cache's per-entry ceiling follows it, or a
        // response between the old and the new value would be buffered and
        // then refused as oversize.
        #[cfg(feature = "edge-proxy")]
        state
            .edge_cache
            .set_max_entry_bytes(new_config.cache.max_cacheable_response_bytes);
        // Sync AdminState immediately so `/config`, `/capabilities`, `/nodes`,
        // `/topology`, `/health/ready`, and `/api/sql` reflect the reload at
        // once rather than keeping boot-time snapshots.
        {
            *admin_state.config_snapshot.write().await =
                AdminState::config_snapshot_from(&new_config);
            admin_state.set_proxy_config(new_config.clone()).await;
            let current_health = state.health.load_full();
            *admin_state.node_health.write().await = (*current_health).clone();
        }
        state
            .metrics
            .policy
            .forward_hdb_params
            .store(new_config.pool.forward_hdb_params, Ordering::Relaxed);
        let sha256 = new_config.canonical_sha256();
        let lb_for_gate = new_config.load_balancer.clone();
        let arc_cfg = Arc::new(new_config);
        state.fleet.update_config(arc_cfg.clone());
        state.live_config.store(arc_cfg);
        state.latency_gate.re_evaluate(&lb_for_gate);
        Self::publish_routing(state);
        admin_state.db_vitals_cache.invalidate().await;
        tracing::info!(
            nodes,
            hba_rules,
            sha256 = %sha256,
            "configuration reloaded — applies to new connections"
        );
        Ok((true, sha256))
    }

    /// Apply a reloaded `[rate_limit]` live (resizing live buckets in place on
    /// their next request and updating `priority_by_user` and `overrides`),
    /// except startup-only `enabled`, `key_by`, and `unknown_tenant_key`.
    fn reload_rate_limit(state: &ServerState, old: &ProxyConfig, new: &mut ProxyConfig) {
        let (o, n) = (&old.rate_limit, &mut new.rate_limit);
        if n.enabled != o.enabled
            || n.key_by != o.key_by
            || n.unknown_tenant_key != o.unknown_tenant_key
        {
            tracing::warn!(
                old_enabled = o.enabled,
                new_enabled = n.enabled,
                old_key_by = ?o.key_by,
                new_key_by = ?n.key_by,
                "[rate_limit] enabled / key_by / unknown_tenant_key changed on SIGHUP but are \
                 read at startup only — keeping the running values (restart to apply); the \
                 other [rate_limit] keys are applied"
            );
            n.enabled = o.enabled;
            n.key_by = o.key_by;
            n.unknown_tenant_key = o.unknown_tenant_key.clone();
        }
        #[cfg(feature = "rate-limiting")]
        if let Some(limiter) = state.rate_limiter.as_ref() {
            if n != o {
                limiter.update_config(n.to_rate_limit_config());
                tracing::info!(
                    qps = n.default_qps,
                    burst = n.default_burst,
                    overrides = n.overrides.len(),
                    "SIGHUP: [rate_limit] applied; existing buckets take it at their next request"
                );
            }
        }
        #[cfg(not(feature = "rate-limiting"))]
        let _ = state;
    }

    /// Apply a reloaded `[circuit_breaker]` live to every node's breaker
    /// (thresholds, windows, probes, adaptive settings, SQLSTATEs, per-node
    /// overrides), except startup-only `enabled`.
    fn reload_circuit_breaker(state: &ServerState, old: &ProxyConfig, new: &mut ProxyConfig) {
        let (o, n) = (&old.circuit_breaker, &mut new.circuit_breaker);
        if n.enabled != o.enabled {
            tracing::warn!(
                old = o.enabled,
                new = n.enabled,
                "[circuit_breaker] enabled changed on SIGHUP but is read at startup only — \
                 keeping the running value (restart to apply)"
            );
            n.enabled = o.enabled;
        }
        #[cfg(feature = "circuit-breaker")]
        if let Some(cb) = state.circuit_breaker.as_ref() {
            cb.update_config(n.to_manager_config(&new.nodes));
            if new.circuit_breaker != old.circuit_breaker {
                tracing::info!("SIGHUP: [circuit_breaker] applied to every node's breaker");
            }
        }
        #[cfg(not(feature = "circuit-breaker"))]
        let _ = state;
    }

    /// Apply a reloaded `[analytics]` live (thresholds, slow-query settings &
    /// log file, pattern thresholds, sampling, `expose_query_text`, and
    /// `max_fingerprints`), keeping startup-only queue and memo capacities.
    fn reload_analytics(state: &ServerState, old: &ProxyConfig, new: &mut ProxyConfig) {
        let (o, n) = (&old.analytics, &mut new.analytics);
        if n.enabled != o.enabled
            || n.queue_capacity != o.queue_capacity
            || n.fingerprint_cache_size != o.fingerprint_cache_size
            || n.fingerprint_cache_max_sql_bytes != o.fingerprint_cache_max_sql_bytes
        {
            tracing::warn!(
                old_enabled = o.enabled,
                new_enabled = n.enabled,
                "[analytics] enabled / queue_capacity / fingerprint_cache_* changed on SIGHUP \
                 but are sized at startup only — keeping the running values (restart to apply); \
                 thresholds, sampling, patterns, and slow_query settings are applied"
            );
            n.enabled = o.enabled;
            n.queue_capacity = o.queue_capacity;
            n.fingerprint_cache_size = o.fingerprint_cache_size;
            n.fingerprint_cache_max_sql_bytes = o.fingerprint_cache_max_sql_bytes;
        }
        #[cfg(feature = "query-analytics")]
        if let Some(analytics) = state.analytics.as_ref() {
            if n != o {
                if let Err(e) = analytics.update_config(n.to_analytics_config()) {
                    tracing::error!(
                        error = %e,
                        "SIGHUP: [analytics] slow_query.log_file failed to open — keeping the running log_file"
                    );
                    n.slow_query.log_file = o.slow_query.log_file.clone();
                    let _ = analytics.update_config(n.to_analytics_config());
                } else {
                    tracing::info!(
                        slow_query_ms = n.effective_slow_query_ms(),
                        expose_query_text = n.expose_query_text,
                        "SIGHUP: [analytics] applied live"
                    );
                }
            }
        }
        #[cfg(not(feature = "query-analytics"))]
        let _ = state;
    }

    /// Live `SIGHUP` reload of `[auth]`:
    /// - Startup-only fields (`mode`, `tenant_binding`, `tenant_claim`,
    ///   `max_credential_bytes`, `provider_timeout_ms`, `provider_max_response_bytes`,
    ///   `cache_*`, `[auth.oauth]`, `[auth.ldap]`, `[auth.cert]`, and non-file
    ///   `[auth.jwt]` fields) warn and keep running values if changed.
    /// - Live-reloadable fields (`auth_file`, `role_map`, `default_role`,
    ///   `role_selection`, `require_tls`, `allow_loopback_plaintext`,
    ///   `[auth.api_keys] file`, and static `[auth.jwt] jwks_file` /
    ///   `hs256_secret_file`) AND disk file rotations are applied atomically
    ///   on `AuthGateway`.
    fn reload_auth(state: &ServerState, old: &ProxyConfig, new: &mut ProxyConfig) {
        let o = &old.auth;
        let mut startup_check_old = o.clone();
        let mut startup_check_new = new.auth.clone();
        for cfg in [&mut startup_check_old, &mut startup_check_new] {
            cfg.auth_file = None;
            cfg.role_map.clear();
            cfg.default_role = None;
            cfg.role_selection = crate::config::RoleSelection::default();
            cfg.require_tls = true;
            cfg.allow_loopback_plaintext = false;
            if let Some(ref mut api) = cfg.api_keys {
                api.file.clear();
            }
            if let Some(ref mut jwt) = cfg.jwt {
                if jwt.jwks_file.is_some() {
                    jwt.jwks_file = Some(String::new());
                }
                if jwt.hs256_secret_file.is_some() {
                    jwt.hs256_secret_file = Some(String::new());
                }
            }
        }
        if startup_check_new != startup_check_old {
            tracing::warn!(
                old_mode = o.mode.as_str(),
                new_mode = new.auth.mode.as_str(),
                "[auth] startup-only fields changed on SIGHUP — keeping running mode/provider settings (restart or SIGUSR2 handoff to apply)"
            );
            let auth_file = new.auth.auth_file.clone();
            let role_map = new.auth.role_map.clone();
            let default_role = new.auth.default_role.clone();
            let role_selection = new.auth.role_selection;
            let require_tls = new.auth.require_tls;
            let allow_loopback_plaintext = new.auth.allow_loopback_plaintext;
            let api_file = new.auth.api_keys.as_ref().map(|a| a.file.clone());
            let jwks_file = new.auth.jwt.as_ref().and_then(|j| j.jwks_file.clone());
            let hs256_file = new
                .auth
                .jwt
                .as_ref()
                .and_then(|j| j.hs256_secret_file.clone());

            new.auth = o.clone();
            if new.auth.mode.is_identity() {
                new.auth.auth_file = auth_file;
                new.auth.role_map = role_map;
                new.auth.default_role = default_role;
                new.auth.role_selection = role_selection;
                new.auth.require_tls = require_tls;
                new.auth.allow_loopback_plaintext = allow_loopback_plaintext;
                if let (Some(ref mut api), Some(f)) = (&mut new.auth.api_keys, api_file) {
                    if !f.trim().is_empty() {
                        api.file = f;
                    }
                }
                if let Some(ref mut jwt) = new.auth.jwt {
                    if jwt.jwks_file.is_some() && jwks_file.is_some() {
                        jwt.jwks_file = jwks_file;
                    }
                    if jwt.hs256_secret_file.is_some() && hs256_file.is_some() {
                        jwt.hs256_secret_file = hs256_file;
                    }
                }
            }
        }

        #[cfg(feature = "auth-proxy")]
        if let Some(gateway) = state.auth_gateway.as_ref() {
            let outcome = gateway.reload(&new.auth);
            if !outcome.errors.is_empty() {
                tracing::error!(
                    errors = ?outcome.errors,
                    "SIGHUP: [auth] reload encountered errors — keeping previous valid auth state for failed items"
                );
                new.auth = o.clone();
            } else {
                tracing::info!(
                    mode = gateway.mode().as_str(),
                    api_keys = ?outcome.api_keys_reloaded,
                    jwt_keys_reloaded = outcome.jwt_keys_reloaded,
                    "SIGHUP: [auth] gateway reloaded"
                );
            }
        }
        #[cfg(not(feature = "auth-proxy"))]
        let _ = state;
    }

    /// The client TLS acceptor `config` asks for: `Some` when `[tls]` is
    /// enabled and its certificate and key load, `None` when TLS is off.
    fn client_tls_acceptor(
        config: &ProxyConfig,
    ) -> std::result::Result<Option<tokio_rustls::TlsAcceptor>, String> {
        match config.tls.as_ref() {
            Some(tls) if tls.enabled => build_tls_acceptor(tls).map(Some),
            _ => Ok(None),
        }
    }

    /// Apply `[tls]` from a reloaded config (certificate rotation, or
    /// switching TLS on or off): new connections use the rebuilt acceptor
    /// at once, established sessions keep the one they handshook with. A
    /// certificate or key that fails to load keeps the running acceptor so
    /// a bad rotation never drops a deployment to plaintext. Returns whether
    /// the acceptor changed.
    fn reload_client_tls(state: &ServerState, config: &ProxyConfig) -> bool {
        match Self::client_tls_acceptor(config) {
            Ok(next) => {
                let had = state.tls_acceptor.load().is_some();
                let has = next.is_some();
                state.tls_acceptor.store(next.map(Arc::new));
                match (had, has) {
                    (true, true) => tracing::info!(
                        "SIGHUP: client TLS certificate reloaded — new connections use it"
                    ),
                    (false, true) => tracing::info!("SIGHUP: client TLS termination enabled"),
                    (true, false) => tracing::warn!(
                        "SIGHUP: client TLS termination disabled — new connections are plaintext"
                    ),
                    (false, false) => {}
                }
                had || has
            }
            Err(e) => {
                tracing::error!(
                    error = %e,
                    "SIGHUP: [tls] certificate or key failed to load — keeping the running TLS configuration"
                );
                false
            }
        }
    }

    /// Build the outbound backend `rustls::ClientConfig` from `[tls]`.
    pub(super) fn build_backend_tls_config(
        config: &ProxyConfig,
    ) -> Result<Arc<rustls::ClientConfig>> {
        match config.backend_ca_path() {
            Some(ca) => crate::backend::tls::client_config_with_ca(Some(ca))
                .map_err(|e| ProxyError::Config(format!("backend TLS CA init failed: {e}"))),
            None => Ok(default_client_config()),
        }
    }

    /// Refresh outbound backend `ClientConfig` on SIGHUP, keeping the running
    /// configuration if a rotated CA bundle fails to parse.
    fn reload_backend_tls(state: &ServerState, config: &ProxyConfig) {
        Self::note_shard_tls_names(state, config);
        match Self::build_backend_tls_config(config) {
            Ok(cfg) => state.backend_tls_config.store(cfg),
            Err(e) => tracing::error!(
                error = %e,
                "SIGHUP: [tls] backend_ca_path failed to load — keeping running backend TLS config"
            ),
        }
    }

    /// Open a TCP stream to `node_addr` and optionally negotiate PostgreSQL SSL
    /// + SNI (`[tls] backend_tls_mode`, `backend_ca_path`, `[[nodes]] tls_sni`).
    async fn connect_backend_stream(
        node_addr: &str,
        config: &ProxyConfig,
        state: &ServerState,
    ) -> Result<crate::backend::Stream> {
        let timeout = config.pool.acquire_timeout();
        let tcp =
            match tokio::time::timeout(timeout, tokio::net::TcpStream::connect(node_addr)).await {
                Ok(Ok(s)) => s,
                Ok(Err(e)) => {
                    return Err(ProxyError::Connection(format!(
                        "Failed to connect to {}: {}",
                        node_addr, e
                    )));
                }
                Err(_) => {
                    return Err(ProxyError::Connection(format!(
                        "Connection timeout to {}",
                        node_addr
                    )));
                }
            };
        let _ = tcp.set_nodelay(true);
        let mode = config.backend_tls_mode();
        if mode == TlsMode::Disable {
            return Ok(crate::backend::Stream::Plain(tcp));
        }
        let sni = config.node_tls_sni(node_addr).unwrap_or_else(|| {
            node_addr
                .rsplit_once(':')
                .map(|(h, _)| h)
                .unwrap_or(node_addr)
                .trim_matches(['[', ']'])
        });
        let tls_cfg = state.backend_tls_config.load_full();
        tokio::time::timeout(
            timeout,
            crate::backend::tls::negotiate(tcp, mode, tls_cfg, sni),
        )
        .await
        .map_err(|_| ProxyError::Connection(format!("TLS handshake timeout to {}", node_addr)))?
        .map_err(|e| ProxyError::Connection(format!("Backend TLS failed to {}: {}", node_addr, e)))
    }

    /// Rebuild the health map for `config`'s node set: surviving nodes keep
    /// their current health; new nodes are seeded healthy (immediately
    /// routable, the next check confirms); removed nodes are dropped.
    fn reconcile_health(state: &Arc<ServerState>, config: &ProxyConfig) {
        // Serialize against the periodic checker and in-band demotions so this
        // rebuild neither clobbers nor is clobbered by a concurrent write.
        let _writers = state.health_write.lock();
        let current = state.health.load_full();
        let mut next: HashMap<String, NodeHealth> = HashMap::new();
        for node in &config.nodes {
            let addr = node.address().to_string();
            match current.get(&addr) {
                Some(existing) => {
                    next.insert(addr, existing.clone());
                }
                None => {
                    tracing::info!(node = %addr, "SIGHUP: new node added — seeding healthy");
                    next.insert(
                        addr.clone(),
                        NodeHealth {
                            address: addr,
                            healthy: true,
                            last_check: chrono::Utc::now(),
                            failure_count: 0,
                            success_count: 0,
                            last_error: None,
                            latency_ms: 0.0,
                            replication_lag_bytes: None,
                            lag_sampled_at: None,
                            primary_lsn: None,
                            replay_lsn: None,
                            replay_lag_ms: None,
                        },
                    );
                }
            }
        }
        if config.sharding.enabled {
            let now = chrono::Utc::now();
            for shard in &config.sharding.shards {
                for addr in std::iter::once(&shard.primary).chain(shard.replicas.iter()) {
                    if next.contains_key(addr) {
                        continue;
                    }
                    if let Some(existing) = current.get(addr) {
                        next.insert(addr.clone(), existing.clone());
                    } else {
                        next.insert(
                            addr.clone(),
                            NodeHealth {
                                address: addr.clone(),
                                healthy: true,
                                last_check: now,
                                failure_count: 0,
                                success_count: 0,
                                last_error: None,
                                latency_ms: 0.0,
                                replication_lag_bytes: None,
                                lag_sampled_at: None,
                                primary_lsn: None,
                                replay_lsn: None,
                                replay_lag_ms: None,
                            },
                        );
                    }
                }
            }
        }
        for gone in current.keys().filter(|k| !next.contains_key(*k)) {
            tracing::info!(node = %gone, "SIGHUP: node removed from config");
            state.node_overrides.clear(gone);
        }
        Self::apply_node_overrides(&state.node_overrides, &mut next);
        state.health.store(Arc::new(next));
        Self::publish_routing(state);
    }

    /// TR-07: make recovered committed history visible to replay, charged to
    /// its tenants' budgets like history recorded live.
    fn restore_recovery_journal(&self) {
        let recovered = std::mem::take(
            &mut *self
                .journal_recovered
                .lock()
                .unwrap_or_else(|e| e.into_inner()),
        );
        if recovered.is_empty() {
            return;
        }
        let tenants = &self.state.tenant_slots;
        let retained = self
            .state
            .transaction_journal
            .restore_committed(recovered, |tenant| {
                tenants.budget(tenant).and_then(|b| b.journal_budget())
            });
        tracing::info!(transactions = retained, "recovery journal reloaded");
    }

    /// Run the proxy server
    pub async fn run(&self) -> Result<()> {
        // Before the first client is served.
        self.restore_recovery_journal();
        if let Some(ref sh) = self.state.sharding {
            let tls_cfg = self.state.backend_tls_config.load_full();
            sh.resolve_startup_key_families(&self.config, tls_cfg)
                .await
                .map_err(ProxyError::Config)?;
        }

        // Bind with SO_REUSEPORT so a freshly-started binary can bind the SAME
        // listen address concurrently — the kernel load-balances new
        // connections across both processes. That is the mechanism behind the
        // zero-downtime binary handoff: start the new binary, then SIGUSR2 the
        // old one to close its listener and drain (Batch H, item 84).
        let rt_cfg = &self.config.runtime;
        rt_cfg.validate()?;
        let (ws_listener, mut tpc_runtime, resolved_listen, runtime_info) = match rt_cfg.mode {
            crate::config::RuntimeMode::WorkStealing => {
                let listener = bind_reuseport(&self.config.listen_address)?;
                let resolved = listener
                    .local_addr()
                    .map(|a| a.to_string())
                    .unwrap_or_else(|_| self.config.listen_address.clone());
                let workers = tokio::runtime::Handle::current().metrics().num_workers();
                tracing::info!(
                    "Proxy listening on {} (SO_REUSEPORT, mode=work_stealing)",
                    resolved
                );
                let info = crate::runtime::RuntimeInfoState {
                    status: crate::runtime::RuntimeStatus {
                        mode: rt_cfg.mode.as_str(),
                        configured_driver: rt_cfg.driver.as_str(),
                        active_driver: "tokio_work_stealing",
                        dispatch_policy: "work_stealing",
                        listen_address: resolved.clone(),
                        workers,
                        pin_cores: false,
                        pinned_cores: Vec::new(),
                        worker_active_connections: Vec::new(),
                        worker_dispatched_connections: Vec::new(),
                    },
                    load_tracker: None,
                };
                (Some(listener), None, resolved, info)
            }
            crate::config::RuntimeMode::ThreadPerCore => {
                let std_listener = bind_reuseport_std(&self.config.listen_address)?;
                let resolved = std_listener
                    .local_addr()
                    .map(|a| a.to_string())
                    .map_err(|e| ProxyError::Network(format!("listener local_addr(): {e}")))?;
                let plan = crate::runtime::plan_runtime(rt_cfg);
                let workers = plan.effective_workers;
                let cpus = plan.pinned_cores;
                let tpc = worker_local::TpcRuntime::spawn(
                    std_listener,
                    workers,
                    &cpus,
                    rt_cfg,
                    self.state.clone(),
                    self.shutdown_tx.clone(),
                )?;
                // What Tokio drives sockets with on this platform.
                let active_driver = if cfg!(target_os = "linux") {
                    "epoll"
                } else {
                    "kqueue"
                };
                tracing::info!(
                    address = %resolved,
                    workers,
                    driver = active_driver,
                    dispatch = "least_loaded",
                    pin_cores = rt_cfg.pin_cores,
                    "Proxy listening with SO_REUSEPORT (mode=thread_per_core)"
                );
                let info = crate::runtime::RuntimeInfoState {
                    status: crate::runtime::RuntimeStatus {
                        mode: rt_cfg.mode.as_str(),
                        configured_driver: rt_cfg.driver.as_str(),
                        active_driver,
                        dispatch_policy: "least_loaded",
                        listen_address: resolved.clone(),
                        workers,
                        pin_cores: rt_cfg.pin_cores,
                        pinned_cores: tpc.pinned_cores.clone(),
                        worker_active_connections: Vec::new(),
                        worker_dispatched_connections: Vec::new(),
                    },
                    load_tracker: Some(Arc::clone(&tpc.load_tracker)),
                };
                (None, Some(tpc), resolved, info)
            }
        };
        let _ = &resolved_listen;
        self.admin_state.with_runtime_info(runtime_info).await;

        // Start background tasks
        let health_task = self.spawn_health_checker();
        let promoter_task = self.spawn_auto_promoter();
        let routing_task = self.spawn_routing_refresher();
        #[cfg(feature = "query-cache")]
        let cache_source_task = self.spawn_cache_logical_source().await?;
        #[cfg(feature = "query-cache")]
        let _semantic_probe = self.spawn_semantic_probe();
        #[cfg(all(feature = "distribcache", feature = "query-cache"))]
        let peer_mesh_task = if self.config.cache.peer_mesh_enabled {
            let resolved_secret = self
                .config
                .cache
                .peer_mesh_secret
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_owned)
                .or_else(|| self.config.fleet.resolved_secret());
            if (self.config.cache.peer_mesh_listen.is_some()
                || !self.config.cache.peer_mesh_peers.is_empty())
                && resolved_secret.is_none()
            {
                return Err(ProxyError::Config(
                    "[cache] peer_mesh_enabled = true with peer_mesh_listen or peer_mesh_peers \
                     requires a non-empty cache.peer_mesh_secret or fleet.secret/fleet.secret_file"
                        .to_string(),
                ));
            }
            if let (Some(addr_str), Some(mesh)) = (
                self.config.cache.peer_mesh_listen.as_deref(),
                self.state
                    .query_cache
                    .as_ref()
                    .and_then(|c| c.peer_mesh().cloned()),
            ) {
                let addr: SocketAddr = addr_str.parse().map_err(|e| {
                    ProxyError::Config(format!(
                        "[cache] invalid peer_mesh_listen '{addr_str}': {e}"
                    ))
                })?;
                let mesh_listener = TcpListener::bind(addr).await.map_err(|e| {
                    ProxyError::Network(format!(
                        "failed to bind distribcache invalidation stream listener on {addr}: {e}"
                    ))
                })?;
                tracing::info!(%addr, "authenticated cache invalidation stream listening");
                Some(tokio::spawn(
                    async move { mesh.serve_on(mesh_listener).await },
                ))
            } else {
                None
            }
        } else {
            None
        };
        #[cfg(feature = "query-cache")]
        let cache_warm_task =
            if self.config.cache.enabled && !self.config.cache.warm_queries.is_empty() {
                self.state.query_cache.as_ref().map(|cache| {
                    let cfg = self.state.live_config.load_full();
                    let cache = cache.clone();
                    let queries = cfg.cache.warm_queries.clone();
                    tokio::spawn(async move {
                        match warm_query_cache(&cfg, &cache, &queries, None, None, None).await {
                            Ok((warmed, failed)) => {
                                tracing::info!(warmed, failed, "startup cache warming completed")
                            }
                            Err(e) => tracing::warn!("startup cache warming failed: {e}"),
                        }
                    })
                })
            } else {
                None
            };
        let pool_task = self.spawn_pool_manager();
        // H-01: authoritative topology loop. Only spawned when a provider is
        // configured; static configs keep the historical routing path. Two
        // tasks: the provider polls the database, the tracker translates its
        // events into the leader the write path and /topology consume.
        let topology_task = if self.state.authoritative_topology {
            let tracker = self.state.primary_tracker.clone();
            let poller: Option<tokio::task::JoinHandle<()>> = match &self.state.topology_poller {
                TopologyPoller::Static => None,
                #[cfg(feature = "postgres-topology")]
                TopologyPoller::Postgres(p) => {
                    let p = p.clone();
                    Some(tokio::spawn(async move { p.start().await }))
                }
                #[cfg(feature = "postgres-topology")]
                TopologyPoller::Patroni(p) => {
                    let p = p.clone();
                    Some(tokio::spawn(async move { p.start().await }))
                }
                #[cfg(feature = "heliosdb-topology")]
                TopologyPoller::Heliosdb(p) => {
                    let p = p.clone();
                    Some(tokio::spawn(async move { p.start().await }))
                }
            };
            let tracker_task = tokio::spawn(async move { tracker.run().await });
            Some((poller, tracker_task))
        } else {
            None
        };

        // Single background analytics consumer. Everything expensive about
        // recording a query (fingerprint normalization, statistics, slow-query
        // log, pattern detection, cost attribution) runs here instead of on the
        // connection task that served the query; the relay only pays a
        // `try_send` onto a bounded queue. Started exactly once, here, and
        // aborted with the other background tasks at shutdown.
        #[cfg(feature = "query-analytics")]
        let analytics_task = self
            .state
            .analytics
            .as_ref()
            .and_then(|a| a.start_consumer());

        // Rate limiter: drop the state of idle buckets (bounded memory with
        // many distinct keys; lossless, see `RateLimiter::evict_idle`).
        #[cfg(feature = "rate-limiting")]
        let _rate_limit_maintenance_task = self.spawn_rate_limit_maintenance();

        // Background JWKS refresher (`[auth] mode = "jwt"` with `jwks_url`).
        #[cfg(feature = "auth-proxy")]
        let _jwks_refresher_task = self.spawn_jwks_refresher();

        // Plugin hot reload (`[plugins] hot_reload`).
        #[cfg(feature = "wasm-plugins")]
        let _plugin_watcher_task = self.spawn_plugin_watcher();

        // Edge registry GC — prunes edges not seen within the liveness window.
        #[cfg(feature = "edge-proxy")]
        let _edge_maintenance_task = if self.config.edge.enabled {
            Some(self.spawn_edge_maintenance())
        } else {
            None
        };

        // Schema routing's catalog discovery (`[schema_routing] discover`).
        #[cfg(feature = "schema-routing")]
        let schema_discovery_task = self.spawn_schema_discovery();

        // The admin listener and the gateways take part in the shutdown/handoff
        // drain: closing this stops their accept loops; their in-flight
        // requests are waited for.
        let gateway_drain = crate::gateway_drain::GatewayDrain::new();

        // Start admin server
        let admin_task = self.spawn_admin_server(gateway_drain.clone());

        self.spawn_two_phase_recovery();
        let commit_outcome_pruner_task = self.spawn_commit_outcome_pruner();

        // H-06: per-gateway idle pools for the non-PG-wire gateways, so the
        // HTTP, MCP and GraphQL gateways reuse authenticated backend
        // connections instead of dialing per request. Kept separate because a
        // pool's session policy (e.g. MCP read-only GUC) must not leak into
        // another gateway's connections.
        // H-06: the gateways apply the PG-wire request policies (rate limit,
        // rewrite rules, circuit breaker) through one shared policy object.
        let gateway_policy = Arc::new(self.gateway_policy());
        // H-06: a gateway with a `tenant_header` (or `use_proxy_auth = true`
        // with `tenant_binding = "from_claim"`) filters its statements for each
        // request's tenant.
        let gateway_policy_for = |tenant_header: &str,
                                  use_proxy_auth: bool|
         -> crate::gateway_policy::SharedGatewayPolicy {
            #[cfg(feature = "multi-tenancy")]
            if let Some(tm) = self.state.tenant_manager.as_ref() {
                let from_claim = use_proxy_auth
                    && self.config.auth.tenant_binding == crate::config::TenantBinding::FromClaim;
                if !tenant_header.is_empty() || from_claim {
                    return Arc::new(
                        (*gateway_policy)
                            .clone()
                            .with_tenancy(tm.clone(), tenant_header.to_string()),
                    );
                }
            }
            let _ = (tenant_header, use_proxy_auth);
            gateway_policy.clone()
        };
        let mcp_pool = self.state.gateway_pools.mcp.clone();
        let http_pool = self.state.gateway_pools.http.clone();
        #[cfg(feature = "graphql-gateway")]
        let gql_pool = self.state.gateway_pools.graphql.clone();

        // Start the MCP agent gateway when enabled.
        let mcp_task = if self.config.mcp.enabled {
            let mcp_cfg = self.config.mcp.clone();
            let pool = mcp_pool.clone();
            let policy = gateway_policy_for(&mcp_cfg.tenant_header, mcp_cfg.use_proxy_auth);
            let strict = self.config.strict_config;
            // Resolve the configured agent contract (scoped grants) by id.
            let contract = mcp_cfg.contract.as_ref().and_then(|id| {
                let found = self.config.agent_contracts.iter().find(|c| &c.id == id).cloned();
                if found.is_none() {
                    tracing::warn!(%id, "mcp.contract names an unknown agent_contract; gateway runs with only the read-only guardrail");
                }
                found
            });
            #[cfg(feature = "query-cache")]
            let tool_cache = self.state.mcp_tool_cache.clone();
            #[cfg(feature = "query-cache")]
            if tool_cache.is_some() && !self.config.mcp_tool_cache_sees_writes() {
                tracing::warn!(
                    backend = %format!("{}:{}", mcp_cfg.backend_host, mcp_cfg.backend_port),
                    ttl_secs = mcp_cfg.tool_cache_ttl_secs,
                    "[mcp] tool cache: the MCP backend is neither a [[nodes]] address nor this \
                     proxy's listener and no logical source runs, so writes to it that bypass \
                     this proxy stay invisible: a cached result may be stale for up to \
                     tool_cache_ttl_secs (strict_config = true refuses this)"
                );
            }
            #[cfg(not(feature = "query-cache"))]
            if mcp_cfg.tool_cache_on() {
                tracing::warn!(
                    "[mcp] tool_cache_enabled = true but this build lacks the `query-cache` \
                     feature: tool results are not cached"
                );
            }
            let all_contracts = self.config.agent_contracts.clone();
            let drain = gateway_drain.clone();
            Some(tokio::spawn(async move {
                let server = crate::mcp::McpServer::new(mcp_cfg, contract, pool)
                    .with_contracts(all_contracts)
                    .with_policy(policy)
                    .with_strict_read_only_role(strict)
                    .with_drain(drain);
                #[cfg(feature = "query-cache")]
                let server = server.with_tool_cache(tool_cache);
                if let Err(e) = server.run().await {
                    tracing::error!("MCP gateway error: {}", e);
                }
            }))
        } else {
            None
        };

        #[cfg(feature = "query-cache")]
        let gateway_dep_resolver =
            crate::gateway_cache::GatewayDepCache::from_cache_config(&self.config.cache);

        // Start the HTTP SQL gateway (Neon-serverless compatible) when enabled.
        let http_gw_task = if self.config.http_gateway.enabled {
            let gw_cfg = self.config.http_gateway.clone();
            let pool = http_pool.clone();
            let policy = gateway_policy_for(&gw_cfg.tenant_header, gw_cfg.use_proxy_auth);
            #[cfg(feature = "query-cache")]
            let trust_backend_read_effects = self.config.cache.trust_backend_read_effects;
            #[cfg(feature = "query-cache")]
            let (volatile_scan, table_exclusions) = (
                self.state.volatile_scan.clone(),
                self.state.table_exclusions.clone(),
            );
            #[cfg(feature = "query-cache")]
            let dep_resolver = gateway_dep_resolver.clone();
            #[cfg(feature = "query-cache")]
            let query_cache = if self.config.http_gateway_cache_sees_writes() {
                self.state.query_cache.clone()
            } else {
                if self.state.query_cache.is_some() {
                    tracing::warn!(
                        backend = %format!("{}:{}", gw_cfg.backend_host, gw_cfg.backend_port),
                        "HTTP SQL result caching is bypassed because writes to this backend are not visible to C-02 invalidation"
                    );
                }
                None
            };
            let drain = gateway_drain.clone();
            Some(tokio::spawn(async move {
                let gateway = crate::http_gateway::HttpGateway::new(gw_cfg, pool)
                    .with_policy(policy)
                    .with_drain(drain);
                #[cfg(feature = "query-cache")]
                let gateway = gateway
                    .with_query_cache(query_cache)
                    .with_trusted_read_effects(trust_backend_read_effects)
                    .with_cache_rules(volatile_scan, table_exclusions)
                    .with_dependency_resolver(dep_resolver);
                if let Err(e) = gateway.run().await {
                    tracing::error!("HTTP gateway error: {}", e);
                }
            }))
        } else {
            None
        };

        // Start the GraphQL-to-SQL gateway when enabled.
        #[cfg(feature = "graphql-gateway")]
        let _graphql_gw_task = if self.config.graphql_gateway.enabled {
            let gw_cfg = self.config.graphql_gateway.clone();
            let pool = gql_pool.clone();
            let policy = gateway_policy_for(&gw_cfg.tenant_header, gw_cfg.use_proxy_auth);
            #[cfg(feature = "query-cache")]
            let gql_result_cache = if gw_cfg.cache_enabled {
                if self.config.graphql_gateway_cache_sees_writes() {
                    self.state.query_cache.as_ref().map(|qc| {
                        let rules = crate::gateway_cache::CacheRules::new(
                            self.state.volatile_scan.clone(),
                            self.state.table_exclusions.clone(),
                            self.config.cache.trust_backend_read_effects,
                        );
                        crate::gateway_cache::GatewayResultCache::new(
                            crate::gateway_policy::GatewayKind::Graphql,
                            qc.clone(),
                            rules,
                            (
                                &gw_cfg.backend_host,
                                gw_cfg.backend_port,
                                &gw_cfg.backend_user,
                                gw_cfg.backend_database.as_deref(),
                            ),
                        )
                        .with_dependency_resolver(gateway_dep_resolver.clone())
                    })
                } else {
                    if self.state.query_cache.is_some() {
                        tracing::warn!(
                            backend = %format!("{}:{}", gw_cfg.backend_host, gw_cfg.backend_port),
                            "GraphQL result caching is bypassed because writes to this backend are not visible to C-02 invalidation"
                        );
                    }
                    None
                }
            } else {
                None
            };
            let drain = gateway_drain.clone();
            Some(tokio::spawn(async move {
                let gateway = crate::graphql_gateway::GraphqlGateway::new(gw_cfg, pool)
                    .with_policy(policy)
                    .with_drain(drain);
                #[cfg(feature = "query-cache")]
                let gateway = gateway.with_result_cache(gql_result_cache);
                if let Err(e) = gateway.run().await {
                    tracing::error!("GraphQL gateway error: {}", e);
                }
            }))
        } else {
            None
        };

        // Edge role: hold an SSE subscription against the home's admin API so
        // invalidations drop matching local cache entries as they arrive.
        #[cfg(feature = "edge-proxy")]
        let _edge_client_task =
            if self.config.edge.enabled && self.config.edge.role == crate::edge::EdgeRole::Edge {
                tracing::info!(
                    home_url = %self.config.edge.home_url,
                    region = %self.config.edge.region,
                    "edge role: subscribing to home invalidation stream"
                );
                Some(crate::edge::client::EdgeClient::spawn(
                    self.config.edge.clone(),
                    self.state.edge_cache.clone(),
                ))
            } else {
                None
            };

        let mut shutdown_rx = self.shutdown_tx.subscribe();

        // SIGHUP -> zero-downtime config reload; SIGUSR2 -> graceful drain for
        // binary handoff (Batch H); SIGTERM / SIGINT -> shutdown drain. On
        // platforms without Unix signals these are simply never readable.
        let mut sighup = Self::hangup_stream();
        let mut sigusr2 = Self::usr2_stream();
        let mut sigterm = Self::terminate_stream();
        let mut sigint = Self::interrupt_stream();
        let mut stop = Stop::Abrupt;

        let accept_errors = crate::accept::AcceptErrors::new("PG wire");
        loop {
            tokio::select! {
                _ = sighup.recv() => {
                    self.reload_config().await;
                }
                _ = sigusr2.recv() => {
                    tracing::info!(
                        "SIGUSR2: graceful binary-handoff drain — closing the listener so new \
                         connections route to the sibling process; finishing in-flight connections"
                    );
                    stop = Stop::Handoff;
                    break;
                }
                _ = sigterm.recv() => {
                    tracing::info!(
                        "SIGTERM: shutting down — closing the listener, ending idle sessions and \
                         finishing in-flight transactions"
                    );
                    stop = Stop::Shutdown;
                    break;
                }
                _ = sigint.recv() => {
                    tracing::info!(
                        "SIGINT: shutting down — closing the listener, ending idle sessions and \
                         finishing in-flight transactions"
                    );
                    stop = Stop::Shutdown;
                    break;
                }
                accept_result = async {
                    if let Some(ref listener) = ws_listener {
                        Some(listener.accept().await)
                    } else if let Some(ref tpc) = tpc_runtime {
                        tpc.acceptor.accept_and_dispatch().await;
                        None
                    } else {
                        std::future::pending().await
                    }
                } => {
                    if let Some(accept_result) = accept_result {
                        match accept_result {
                            Ok((stream, addr)) => {
                                // PG wire traffic is small request/response
                                // frames; Nagle + delayed-ACK costs tens of
                                // ms per round-trip if left on.
                                let _ = stream.set_nodelay(true);
                                // NOTE: the `[limits] max_client_connections` cap is
                                // NOT applied here. A slot is taken inside
                                // `handle_client`, once the first startup message has
                                // been classified — a `CancelRequest` arrives as its
                                // own fresh connection and must still be served when
                                // the proxy is saturated (that is exactly when an
                                // operator needs to cancel a query), just as
                                // PostgreSQL handles cancels in the postmaster
                                // without consuming a `max_connections` slot.
                                self.state.metrics.connections_accepted.fetch_add(1, Ordering::Relaxed);
                                let state = self.state.clone();
                                // Snapshot the *live* config so a SIGHUP reload
                                // applies to new connections; in-flight sessions
                                // keep the snapshot they began with (Batch H). This
                                // is an Arc clone (cheap, atomic refcount bump), not
                                // a deep clone of ProxyConfig — see handle_client.
                                let config = self.state.live_config.load_full();
                                let shutdown_tx = self.shutdown_tx.clone();

                                tokio::spawn(async move {
                                    if let Err(e) = Self::handle_client(stream, addr, state, config, shutdown_tx).await {
                                        tracing::error!("Client handler error: {}", e);
                                    }
                                });
                            }
                            Err(e) => accept_errors.settle(&e).await,
                        }
                    }
                }
                _ = shutdown_rx.recv() => {
                    tracing::info!("Shutdown signal received");
                    break;
                }
            }
        }

        // Close the listening socket so the kernel stops routing new connections
        // to this process's accept queue (with SO_REUSEPORT they would otherwise
        // sit unaccepted) — all new connections now go to the sibling listener.
        drop(ws_listener);
        if let Some(tpc) = tpc_runtime.as_mut() {
            tpc.begin_drain();
        }

        // A shutdown and a binary handoff drain alike: nothing in flight is
        // dropped, and nobody waits for clients to leave on their own. Each
        // session ends as soon as it has nothing in flight (`begin_drain`),
        // the gateways stop accepting and finish the requests they hold, all
        // under one deadline; a second SIGTERM or SIGINT ends the wait at once.
        // After a handoff the ended clients reconnect to the sibling process.
        if stop != Stop::Abrupt {
            let handoffs = Self::sessions_to_hand_off(&self.state, stop).await;
            let timeout = Self::begin_graceful_drain(&self.state, &gateway_drain, stop);
            let workers = tpc_runtime.as_ref().map(|tpc| &*tpc.load_tracker);
            let drained = async {
                let (over, drain_over) = tokio::sync::oneshot::channel::<()>();
                let ((), pushed) = tokio::join!(
                    async {
                        Self::drain_connections(&self.state, &gateway_drain, workers, timeout)
                            .await;
                        drop(over);
                    },
                    self.state.fleet.push_session_handoffs(&handoffs, async {
                        let _ = drain_over.await;
                    }),
                );
                if !handoffs.is_empty() {
                    tracing::info!(
                        sessions = handoffs.len(),
                        pushed,
                        "handoff: session bundles pushed to fleet peers"
                    );
                }
            };
            tokio::select! {
                _ = drained => {}
                _ = sigterm.recv() => tracing::warn!(
                    active = self.state.sessions.len(),
                    gateway_requests = gateway_drain.in_flight(),
                    "second SIGTERM — exiting with connections still open"
                ),
                _ = sigint.recv() => tracing::warn!(
                    active = self.state.sessions.len(),
                    gateway_requests = gateway_drain.in_flight(),
                    "second SIGINT — exiting with connections still open"
                ),
            }
        }

        if let Some(tpc) = tpc_runtime.take() {
            tpc.shutdown().await;
        }

        // Wait for background tasks
        health_task.abort();
        if let Some(t) = routing_task {
            t.abort();
        }
        #[cfg(feature = "query-cache")]
        if let Some(t) = cache_source_task {
            t.abort();
        }
        #[cfg(all(feature = "distribcache", feature = "query-cache"))]
        if let Some(t) = peer_mesh_task {
            t.abort();
        }
        #[cfg(feature = "query-cache")]
        if let Some(t) = cache_warm_task {
            t.abort();
        }
        if let Some(t) = promoter_task {
            t.abort();
        }
        pool_task.abort();
        if let Some((poller, tracker_task)) = topology_task {
            if let Some(t) = poller {
                t.abort();
            }
            tracker_task.abort();
        }
        admin_task.abort();
        if let Some(t) = commit_outcome_pruner_task {
            t.abort();
        }
        // Drain what the connection tasks already queued before killing the
        // consumer, so a graceful handoff does not silently lose the last few
        // hundred samples. Bounded by the same `shutdown_drain_timeout_secs`
        // budget as the connection drain — the queue is small and this is
        // normally instant, but a wedged consumer must not hold up exit.
        #[cfg(feature = "query-analytics")]
        if let Some(t) = analytics_task {
            if let Some(a) = self.state.analytics.as_ref() {
                let budget =
                    Self::drain_timeout(self.state.live_config.load().shutdown_drain_timeout_secs);
                if tokio::time::timeout(budget, a.flush()).await.is_err() {
                    tracing::warn!("analytics ingest queue did not drain before shutdown");
                }
            }
            t.abort();
        }
        if let Some(t) = mcp_task {
            t.abort();
        }
        if let Some(t) = http_gw_task {
            t.abort();
        }
        #[cfg(feature = "schema-routing")]
        if let Some(t) = schema_discovery_task {
            t.abort();
        }
        // Write out the recovery journal's queued records and release the
        // directory owner lock before exiting (under `interval` and `none`
        // fsync policies the writer thread would otherwise drop buffered tail
        // records and keep `owner.lock` held until every background task drops).
        Self::flush_recovery_journal_on_exit(&self.state, stop).await;

        Ok(())
    }

    /// Spawn admin API server
    fn spawn_admin_server(
        &self,
        drain: crate::gateway_drain::GatewayDrain,
    ) -> tokio::task::JoinHandle<()> {
        let config = self.state.live_config.load_full();
        let state = self.state.clone();
        let admin_state = self.admin_state.clone();
        let config_path = self.config_path.clone();
        let config_overrides = self.config_overrides.clone();
        let mut shutdown_rx = self.shutdown_tx.subscribe();

        tokio::spawn(async move {
            // H-01/H-02: share the daemon's authoritative tracker only when a
            // provider is configured; static configs keep the historical
            // role+health topology response.
            if state.authoritative_topology {
                admin_state
                    .with_primary_tracker(state.primary_tracker.clone())
                    .await;
            }
            admin_state.with_routing_view(state.routing.clone()).await;
            admin_state
                .with_planned_move_barrier(state.switchover.barrier.clone())
                .await;
            if let Some(batcher) = state.batcher.as_ref() {
                admin_state.with_batch(batcher.clone()).await;
            }
            admin_state.with_promoter(state.promoter.clone()).await;
            admin_state
                .with_node_control(Self::node_control_for(&state))
                .await;
            admin_state.with_route_explainer(state.clone()).await;
            state.fleet.attach_runtime(
                state.routing.clone(),
                Arc::new({
                    let weak = Arc::downgrade(&state);
                    move |addr: &str| {
                        weak.upgrade()
                            .is_some_and(|st| st.health.load().get(addr).is_some_and(|h| h.healthy))
                    }
                }),
            );
            admin_state.with_fleet(state.fleet.clone()).await;
            if let Some(ref sh) = state.sharding {
                let weak_cache = Arc::downgrade(&state);
                sh.attach_cache_invalidator(Arc::new(move || {
                    if let Some(st) = weak_cache.upgrade() {
                        #[cfg(feature = "query-cache")]
                        if let Some(qc) = st.query_cache.as_ref() {
                            qc.invalidate_all();
                        }
                        #[cfg(feature = "edge-proxy")]
                        {
                            let _ = st.edge_cache.flush();
                        }
                        let _ = &st;
                    }
                }));
                admin_state.with_sharding(Some(sh.clone())).await;
            }
            admin_state
                .with_drain_control(Arc::new({
                    let s = Arc::downgrade(&state);
                    move |draining: bool| {
                        if let Some(st) = s.upgrade() {
                            st.draining.store(draining, Ordering::SeqCst);
                        }
                    }
                }))
                .await;
            admin_state
                .with_reload_control(Arc::new({
                    let s = state.clone();
                    let a = admin_state.clone();
                    let p = config_path.clone();
                    move || {
                        let s = s.clone();
                        let a = a.clone();
                        let p = p.clone();
                        let o = config_overrides.clone();
                        Box::pin(async move {
                            ProxyServer::reload_config_from(&s, &a, p.as_deref(), &o).await
                        })
                    }
                }))
                .await;
            admin_state
                .with_config_path(config_path.as_deref().map(std::path::PathBuf::from))
                .await;
            admin_state
                .with_tune_control(Arc::new({
                    let s = state.clone();
                    let a = admin_state.clone();
                    move |next_cfg| {
                        let s = s.clone();
                        let a = a.clone();
                        Box::pin(async move {
                            ProxyServer::apply_live_config(&s, &a, next_cfg, true).await
                        })
                    }
                }))
                .await;

            // Initialize config snapshot
            {
                let mut snapshot = admin_state.config_snapshot.write().await;
                *snapshot = AdminState::config_snapshot_from(&config);
            }

            // P-03: latency histograms and the query cache's counters.
            admin_state.with_latency(state.latency.clone()).await;
            admin_state
                .with_refusal_counters(
                    state.offload_refusals.counters.clone(),
                    state.tr_refusal_counters.clone(),
                )
                .await;
            admin_state
                .with_session_policy(state.metrics.policy.clone())
                .await;
            admin_state.with_node_slots(state.node_slots.clone()).await;
            admin_state
                .with_tenant_slots(state.tenant_slots.clone())
                .await;
            admin_state
                .with_tenant_controls(state.tenant_controls.clone())
                .await;
            if let Some(tl) = state.tenant_latency.as_ref() {
                admin_state.with_tenant_latency(tl.clone()).await;
            }
            admin_state
                .with_gateway_pools(state.gateway_pools.clone())
                .await;
            #[cfg(feature = "query-cache")]
            if let Some(cache) = state.query_cache.as_ref() {
                admin_state.with_query_cache(cache.clone()).await;
            }
            #[cfg(feature = "query-cache")]
            if let Some(cache) = state.mcp_tool_cache.as_ref() {
                admin_state.with_mcp_cache(cache.clone()).await;
            }
            #[cfg(feature = "schema-routing")]
            if let Some(schema) = state.schema_analyzer.as_ref() {
                admin_state.with_schema_routing(schema.clone()).await;
            }

            // Set proxy config for SQL routing
            admin_state.set_proxy_config((*config).clone()).await;

            // Require a Bearer token on admin requests when configured.
            admin_state
                .with_auth_token(config.admin_token.clone())
                .await;

            // Branch-database provisioning surface.
            if config.branch.enabled {
                admin_state.with_branch(config.branch.clone()).await;
            }

            // Surface traffic-mirror / migration status when mirroring is on.
            admin_state.with_cutover(state.cutover.clone()).await;
            admin_state
                .with_upgrade_orchestrator(state.upgrade_orchestrator.clone())
                .await;
            if let Some(ref mirror) = state.mirror {
                admin_state
                    .with_migration(crate::admin::MigrationInfo {
                        target: mirror.target().to_string(),
                        writes_only: mirror.writes_only(),
                        metrics: mirror.metrics.clone(),
                        config: config.mirror.clone(),
                        cutover: state.cutover.clone(),
                        cutover_target: crate::mirror::CutoverTarget {
                            addr: format!(
                                "{}:{}",
                                config.mirror.backend_host, config.mirror.backend_port
                            ),
                            user: config.mirror.backend_user.clone(),
                            password: config.mirror.backend_password.clone(),
                            database: config.mirror.backend_database.clone(),
                        },
                        mirror: Some(mirror.clone()),
                    })
                    .await;
            }

            // Attach the plugin manager so /plugins + the admin UI
            // surface real loaded modules. Cheap Arc-clone — no
            // duplicate state, both AdminState and ServerState hold
            // the same manager.
            #[cfg(feature = "wasm-plugins")]
            if let Some(ref pm) = state.plugin_manager {
                admin_state.with_plugin_manager(pm.clone()).await;
            }

            // The data-path idle pool (transaction / statement mode), for
            // `/pools` (with the node slots) and its counters on /api/stats.
            #[cfg(feature = "pool-modes")]
            if let Some(ref pool) = state.backend_pool {
                admin_state.with_backend_pool(pool.clone()).await;
            }

            // Attach the circuit-breaker manager so /api/circuit reports live
            // per-node breaker state.
            #[cfg(feature = "circuit-breaker")]
            if let Some(ref cb) = state.circuit_breaker {
                admin_state.with_circuit_breaker(cb.clone()).await;
            }

            // Attach the rate limiter for /api/rate_limit and its metrics.
            #[cfg(feature = "rate-limiting")]
            if let Some(ref limiter) = state.rate_limiter {
                admin_state.with_rate_limiter(limiter.clone()).await;
            }

            // Attach the time-travel replay engine. The engine reads
            // windows from the shared TransactionJournal and replays
            // statements against a target backend supplied per-request.
            // Per-call credential overrides land via FU-21's
            // ReplayRequestBody.target_user / target_password /
            // target_database fields.
            {
                let template = build_replay_backend_template(&config);
                let engine = Arc::new(
                    crate::replay::ReplayEngine::new(state.transaction_journal.clone(), template)
                        .with_deadline(state.limits.replay_deadline),
                );
                admin_state.with_replay_engine(engine).await;
            }

            // Attach the anomaly detector — same Arc the server
            // populates from the query path. /api/anomalies polls
            // this for surfaced detections.
            #[cfg(feature = "anomaly-detection")]
            admin_state
                .with_anomaly_detector(state.anomaly_detector.clone())
                .await;

            // Attach the query-analytics engine so /api/analytics can read it.
            #[cfg(feature = "query-analytics")]
            if let Some(a) = state.analytics.as_ref() {
                admin_state.with_analytics(a.clone()).await;
            }

            // Attach the edge cache + registry. Both surfaced via
            // /api/edge/* admin routes.
            #[cfg(feature = "edge-proxy")]
            admin_state
                .with_edge(state.edge_cache.clone(), state.edge_registry.clone())
                .await;

            // Create admin server
            let admin_server = AdminServer::new(config.admin_address.clone(), admin_state.clone())
                .with_drain(drain);

            // Spawn state sync task
            let admin_state_sync = admin_state.clone();
            let server_state = state.clone();
            let sync_task = tokio::spawn(async move {
                let mut interval = tokio::time::interval(std::time::Duration::from_millis(250));
                loop {
                    interval.tick().await;

                    // Sync health status
                    {
                        let health = server_state.health.load_full();
                        let mut admin_health = admin_state_sync.node_health.write().await;
                        *admin_health = (*health).clone();
                    }

                    // The unknown keys the live config carries follow a SIGHUP
                    // reload into /config, /health and the Prometheus gauge.
                    {
                        let live = server_state.live_config.load();
                        let mut snapshot = admin_state_sync.config_snapshot.write().await;
                        if snapshot.ignored_config_keys != live.ignored_keys {
                            snapshot.ignored_config_keys = live.ignored_keys.clone();
                        }
                    }

                    // Sync metrics
                    {
                        let metrics = ServerMetricsSnapshot {
                            connections_accepted: server_state
                                .metrics
                                .connections_accepted
                                .load(Ordering::Relaxed),
                            connections_rejected: server_state
                                .metrics
                                .connections_rejected
                                .load(Ordering::Relaxed),
                            connections_closed: server_state
                                .metrics
                                .connections_closed
                                .load(Ordering::Relaxed),
                            queries_processed: server_state
                                .metrics
                                .queries_processed
                                .load(Ordering::Relaxed),
                            bytes_received: server_state
                                .metrics
                                .bytes_received
                                .load(Ordering::Relaxed),
                            bytes_sent: server_state.metrics.bytes_sent.load(Ordering::Relaxed),
                            failovers: server_state.metrics.failovers.load(Ordering::Relaxed),
                            cache_capture_oversize: server_state
                                .metrics
                                .cache_capture_oversize
                                .load(Ordering::Relaxed),
                            cache_excluded: server_state
                                .metrics
                                .cache_excluded
                                .load(Ordering::Relaxed),
                            rate_limit_concurrency_refused: server_state
                                .metrics
                                .rate_limit_concurrency_refused
                                .load(Ordering::Relaxed),
                            cache_catalog_skipped: server_state
                                .metrics
                                .cache_catalog_skipped
                                .load(Ordering::Relaxed),
                            cache_time_travel_skipped: server_state
                                .metrics
                                .cache_time_travel_skipped
                                .load(Ordering::Relaxed),
                            cache_ambiguous_skipped: server_state
                                .metrics
                                .cache_ambiguous_skipped
                                .load(Ordering::Relaxed),
                            admission_waited: server_state
                                .metrics
                                .admission_waited
                                .load(Ordering::Relaxed),
                            admission_timeouts: server_state
                                .metrics
                                .admission_timeouts
                                .load(Ordering::Relaxed),
                            admission_queue_depth: server_state
                                .metrics
                                .admission_queue_depth
                                .load(Ordering::Relaxed),
                            reconnect_attempts: server_state
                                .metrics
                                .reconnect_attempts
                                .load(Ordering::Relaxed),
                            startup_waits: server_state
                                .metrics
                                .startup_waits
                                .load(Ordering::Relaxed),
                            startup_wait_timeouts: server_state
                                .metrics
                                .startup_wait_timeouts
                                .load(Ordering::Relaxed),
                            backend_capacity_waits: server_state
                                .metrics
                                .backend_capacity_waits
                                .load(Ordering::Relaxed),
                            backend_capacity_refusals: server_state
                                .metrics
                                .backend_capacity_refusals
                                .load(Ordering::Relaxed),
                            reads_offloaded: server_state
                                .metrics
                                .reads_offloaded
                                .load(Ordering::Relaxed),
                            branch_moves: server_state.metrics.branch_moves.load(Ordering::Relaxed),
                            cache_scope_proofs: server_state
                                .metrics
                                .cache_scope_proofs
                                .load(Ordering::Relaxed),
                            cache_scope_proofs_reused: server_state
                                .metrics
                                .cache_scope_proofs_reused
                                .load(Ordering::Relaxed),
                            read_mirror_failures: server_state
                                .metrics
                                .read_mirror_failures
                                .load(Ordering::Relaxed),
                            journal_committed: server_state
                                .metrics
                                .journal_committed
                                .load(Ordering::Relaxed),
                            journal_rolled_back: server_state
                                .metrics
                                .journal_rolled_back
                                .load(Ordering::Relaxed),
                            journal_statements: server_state
                                .metrics
                                .journal_statements
                                .load(Ordering::Relaxed),
                            tr: server_state.metrics.tr.snapshot(),
                        };
                        let mut admin_metrics = admin_state_sync.metrics.write().await;
                        *admin_metrics = metrics;
                    }

                    // Sync session count
                    {
                        let mut admin_sessions = admin_state_sync.active_sessions.write().await;
                        *admin_sessions = server_state.sessions.len() as u64;
                    }
                }
            });

            // Run admin server
            tokio::select! {
                result = admin_server.run() => {
                    if let Err(e) = result {
                        tracing::error!("Admin server error: {}", e);
                    }
                }
                _ = shutdown_rx.recv() => {
                    tracing::info!("Admin server shutting down");
                }
            }

            sync_task.abort();
        })
    }

    /// Spawn the data-path pool's idle reaper (W02): every `[limits]
    /// pool_reap_interval_secs` it applies the idle TTL, the max lifetime
    /// and the `min_idle` / `min_connections` floors
    /// (`ProxyServer::pool_maintenance`). Without the data-path pool
    /// (session pooling) it only waits for the shutdown.
    fn spawn_pool_manager(&self) -> tokio::task::JoinHandle<()> {
        let state = self.state.clone();
        // Resolved from [limits] at startup; captured before the move so the
        // reaper cadence is configurable without a recompile.
        let reap_interval = self.state.limits.pool_reap_interval;
        let mut shutdown_rx = self.shutdown_tx.subscribe();

        tokio::spawn(async move {
            let mut interval = tokio::time::interval(reap_interval);
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                tokio::select! {
                    _ = interval.tick() => {
                        #[cfg(feature = "pool-modes")]
                        Self::pool_maintenance(&state).await;
                        if let Some(migrate) = state.session_migrate.as_ref() {
                            migrate.purge_received();
                        }
                    }
                    _ = shutdown_rx.recv() => break,
                }
            }
        })
    }

    /// Spawn the edge-registry maintenance task: a periodic GC sweep that
    /// prunes edges not seen within the liveness window. Healthy subscribers
    /// are continually refreshed by their SSE heartbeat writes (registry
    /// `touch`), so this is a backstop that reaps wedged or dead peers whose
    /// heartbeats stopped succeeding — a pruned edge simply re-registers on
    /// its next reconnect.
    #[cfg(feature = "edge-proxy")]
    fn spawn_edge_maintenance(&self) -> tokio::task::JoinHandle<()> {
        let state = self.state.clone();
        // validate() rejects 0 when edge is enabled; .max(1) keeps the
        // interval panic-proof regardless of how the config was built.
        let gc_secs = self.config.edge.subscribe_gc_secs.max(1);
        let mut shutdown_rx = self.shutdown_tx.subscribe();

        tokio::spawn(async move {
            let mut interval = tokio::time::interval(Duration::from_secs(gc_secs));

            loop {
                tokio::select! {
                    _ = interval.tick() => {
                        let pruned = state.edge_registry.prune_stale();
                        if pruned > 0 {
                            tracing::debug!(
                                target: "helios::edge",
                                pruned,
                                remaining = state.edge_registry.count(),
                                "edge registry GC pruned stale edges"
                            );
                        }
                    }
                    _ = shutdown_rx.recv() => break,
                }
            }
        })
    }

    /// Spawn the plugin directory's hot reload: every `[plugins]
    /// hot_reload_interval_ms`, reconcile the loaded plugins with the
    /// directory (`PluginManager::rescan`). Compiling a module is CPU-bound,
    /// so each rescan runs on the blocking pool. `None` without plugins or
    /// with `hot_reload` off.
    #[cfg(feature = "wasm-plugins")]
    fn spawn_plugin_watcher(&self) -> Option<tokio::task::JoinHandle<()>> {
        let pm = self.state.plugin_manager.clone()?;
        let every = pm.hot_reload_interval()?;
        let mut shutdown_rx = self.shutdown_tx.subscribe();
        Some(tokio::spawn(async move {
            let mut interval = tokio::time::interval(every);
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            // The startup load already reconciled the directory.
            interval.tick().await;
            loop {
                tokio::select! {
                    _ = interval.tick() => {
                        let pm = Arc::clone(&pm);
                        if let Err(e) = tokio::task::spawn_blocking(move || pm.rescan(false)).await {
                            tracing::error!(error = %e, "plugin directory rescan panicked");
                        }
                    }
                    _ = shutdown_rx.recv() => break,
                }
            }
        }))
    }

    /// Spawn the rate limiter's maintenance: every `[rate_limit]
    /// cleanup_interval_secs`, drop the state of idle buckets. `None` without
    /// a limiter.
    #[cfg(feature = "rate-limiting")]
    fn spawn_rate_limit_maintenance(&self) -> Option<tokio::task::JoinHandle<()>> {
        let limiter = self.state.rate_limiter.clone()?;
        let mut shutdown_rx = self.shutdown_tx.subscribe();
        Some(tokio::spawn(async move {
            loop {
                // Re-read each round: a SIGHUP may change cleanup_interval_secs.
                let every = limiter.cleanup_interval();
                tokio::select! {
                    _ = tokio::time::sleep(every) => {
                        limiter.cleanup();
                        let evicted = limiter.evict_idle();
                        if evicted > 0 {
                            tracing::debug!(
                                evicted,
                                remaining = limiter.tracked_keys(),
                                "rate limiter: idle buckets dropped"
                            );
                        }
                    }
                    _ = shutdown_rx.recv() => break,
                }
            }
        }))
    }

    /// Attach an [`crate::oads::OadsRegistry`] supplying OADS hooks
    /// across PG wire, HTTP `/sql`, MCP, mirror, shadow execution, and upgrades.
    #[cfg(feature = "oads")]
    pub fn with_oads_registry(self, registry: Arc<crate::oads::OadsRegistry>) -> Self {
        self.state.oads.store(Some(Arc::clone(&registry)));
        self.state.oads_active.store(true, Ordering::Release);
        self.state
            .upgrade_orchestrator
            .set_oads_registry(Some(Arc::clone(&registry)));
        if let Some(mirror) = &self.state.mirror {
            mirror.set_oads_registry(Some(registry));
        }
        self
    }

    /// Return the currently attached [`crate::oads::OadsRegistry`], if any.
    #[cfg(feature = "oads")]
    pub fn oads_registry(&self) -> Option<Arc<crate::oads::OadsRegistry>> {
        self.state.oads.load_full()
    }

    /// Handle to the standby read-offload refusal counters by reason.
    #[allow(dead_code)]
    pub(crate) fn offload_refusal_counters(&self) -> Arc<backend_conn::OffloadRefusalCounters> {
        Arc::clone(&self.state.offload_refusals.counters)
    }

    /// Handle to the detailed Transaction Replay refusal counters by reason.
    #[allow(dead_code)]
    pub(crate) fn tr_refusal_counters(&self) -> Arc<tr::TrRefusalCounters> {
        Arc::clone(&self.state.tr_refusal_counters)
    }

    /// JSON breakdown of standby read-offload refusals for `/metrics` and `/api/stats`.
    #[allow(dead_code)]
    pub(crate) fn offload_refusal_stats(&self) -> serde_json::Value {
        self.state.offload_refusals.counters.to_json()
    }

    /// JSON breakdown of Transaction Replay refusals for `/metrics` and `/api/stats`.
    #[allow(dead_code)]
    pub(crate) fn tr_refusal_stats(&self) -> serde_json::Value {
        self.state.tr_refusal_counters.to_json()
    }

    /// Append Prometheus counters for refused standby read offloads and refused
    /// Transaction Replays by explicit reason.
    #[allow(dead_code)]
    pub(crate) fn write_refusal_prometheus(&self, out: &mut String) {
        self.state.offload_refusals.counters.write_prometheus(out);
        self.state.tr_refusal_counters.write_prometheus(out);
    }

    /// Shutdown the server
    pub fn shutdown(&self) {
        let _ = self.shutdown_tx.send(());
    }

    /// Pool statistics of the data-path pool (transaction / statement
    /// pooling); `None` in session pooling, which parks nothing.
    #[cfg(feature = "pool-modes")]
    #[deprecated(
        since = "3.1.0",
        note = "use `GET /api/stats` / `heliosdb_proxy_pool_*`; transactions, statements and lease durations are not counted (0)"
    )]
    pub async fn pool_mode_stats(&self) -> Option<PoolModeStatsSnapshot> {
        let pool = self.state.backend_pool.as_ref()?;
        let config = self.state.live_config.load();
        let total_connections: usize = config
            .nodes
            .iter()
            .map(|n| self.state.node_slots.open(n.address()))
            .sum();
        let idle_connections = pool.idle_count();
        Some(PoolModeStatsSnapshot {
            mode: format!("{:?}", config.pool_mode.mode),
            total_connections,
            active_leases: total_connections.saturating_sub(idle_connections),
            idle_connections,
            node_count: config.nodes.len(),
            acquires: pool.reuses(),
            releases: pool.parked(),
            acquire_failures: pool.acquire_timeouts(),
            acquire_timeouts: pool.acquire_timeouts(),
            transactions_completed: 0,
            statements_executed: 0,
            avg_lease_duration_ms: 0,
        })
    }

    /// Before 3.1 this registered `node` with a pool manager the data path
    /// never used. The data-path pool opens connections per node on demand
    /// from `[[nodes]]` and the topology, so there is nothing to register.
    #[cfg(feature = "pool-modes")]
    #[deprecated(
        since = "3.1.0",
        note = "no effect: the data-path pool serves every configured node on demand"
    )]
    pub async fn add_node_to_pool(&self, node: &NodeConfig) {
        tracing::debug!(
            node = %node.address(),
            "add_node_to_pool: no effect since 3.1 (nodes come from [[nodes]] and the topology)"
        );
    }

    /// Get server metrics
    pub fn metrics(&self) -> ServerMetricsSnapshot {
        ServerMetricsSnapshot {
            connections_accepted: self
                .state
                .metrics
                .connections_accepted
                .load(Ordering::Relaxed),
            connections_rejected: self
                .state
                .metrics
                .connections_rejected
                .load(Ordering::Relaxed),
            connections_closed: self
                .state
                .metrics
                .connections_closed
                .load(Ordering::Relaxed),
            queries_processed: self.state.metrics.queries_processed.load(Ordering::Relaxed),
            bytes_received: self.state.metrics.bytes_received.load(Ordering::Relaxed),
            bytes_sent: self.state.metrics.bytes_sent.load(Ordering::Relaxed),
            failovers: self.state.metrics.failovers.load(Ordering::Relaxed),
            cache_capture_oversize: self
                .state
                .metrics
                .cache_capture_oversize
                .load(Ordering::Relaxed),
            cache_excluded: self.state.metrics.cache_excluded.load(Ordering::Relaxed),
            rate_limit_concurrency_refused: self
                .state
                .metrics
                .rate_limit_concurrency_refused
                .load(Ordering::Relaxed),
            cache_catalog_skipped: self
                .state
                .metrics
                .cache_catalog_skipped
                .load(Ordering::Relaxed),
            cache_time_travel_skipped: self
                .state
                .metrics
                .cache_time_travel_skipped
                .load(Ordering::Relaxed),
            cache_ambiguous_skipped: self
                .state
                .metrics
                .cache_ambiguous_skipped
                .load(Ordering::Relaxed),
            admission_waited: self.state.metrics.admission_waited.load(Ordering::Relaxed),
            admission_timeouts: self
                .state
                .metrics
                .admission_timeouts
                .load(Ordering::Relaxed),
            admission_queue_depth: self
                .state
                .metrics
                .admission_queue_depth
                .load(Ordering::Relaxed),
            reconnect_attempts: self
                .state
                .metrics
                .reconnect_attempts
                .load(Ordering::Relaxed),
            startup_waits: self.state.metrics.startup_waits.load(Ordering::Relaxed),
            startup_wait_timeouts: self
                .state
                .metrics
                .startup_wait_timeouts
                .load(Ordering::Relaxed),
            backend_capacity_waits: self
                .state
                .metrics
                .backend_capacity_waits
                .load(Ordering::Relaxed),
            backend_capacity_refusals: self
                .state
                .metrics
                .backend_capacity_refusals
                .load(Ordering::Relaxed),
            reads_offloaded: self.state.metrics.reads_offloaded.load(Ordering::Relaxed),
            branch_moves: self.state.metrics.branch_moves.load(Ordering::Relaxed),
            cache_scope_proofs: self
                .state
                .metrics
                .cache_scope_proofs
                .load(Ordering::Relaxed),
            cache_scope_proofs_reused: self
                .state
                .metrics
                .cache_scope_proofs_reused
                .load(Ordering::Relaxed),
            read_mirror_failures: self
                .state
                .metrics
                .read_mirror_failures
                .load(Ordering::Relaxed),
            journal_committed: self.state.metrics.journal_committed.load(Ordering::Relaxed),
            journal_rolled_back: self
                .state
                .metrics
                .journal_rolled_back
                .load(Ordering::Relaxed),
            journal_statements: self
                .state
                .metrics
                .journal_statements
                .load(Ordering::Relaxed),
            tr: self.state.metrics.tr.snapshot(),
        }
    }
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod sighup_sync_tests {
    use super::*;

    /// A command-line flag that wins over the file at startup wins at a
    /// reload too, and is not reported as a change to the file.
    #[tokio::test]
    async fn a_reload_keeps_what_the_command_line_set() {
        let dir = crate::test_tmp::tempdir();
        let path = dir.path().join("proxy.toml");
        let nodes =
            b"nodes = [{ host = \"127.0.0.1\", role = \"primary\" }]\n[pool_mode]\nmode = \"transaction\"\n";
        crate::test_tmp::write_private(&path, nodes).unwrap();
        let path = path.to_str().unwrap();
        let flags = |config: &mut ProxyConfig| config.runtime.workers = 3;
        let server = ProxyServer::new(ProxyConfig::from_file_with(path, flags).unwrap())
            .unwrap()
            .with_config_path(Some(path.into()))
            .with_config_overrides(flags);

        let log = dir.path().join("log");
        let subscriber = tracing_subscriber::fmt()
            .with_writer(std::fs::File::create(&log).unwrap())
            .finish();
        let logging = tracing::subscriber::set_default(subscriber);
        server.reload_config().await;
        drop(logging);
        let log = std::fs::read_to_string(&log).unwrap();
        assert!(log.contains("configuration reloaded"), "{log}");
        assert!(!log.contains("[runtime]"), "{log}");
        assert_eq!(server.state.live_config.load().runtime.workers, 3);
    }

    #[tokio::test]
    async fn reload_config_syncs_admin_state_registers_new_node_caps_and_keeps_startup_only_keys() {
        let dir = crate::test_tmp::tempdir();
        let path = dir.path().join("proxy.toml");
        crate::test_tmp::write_private(
            &path,
            br#"
listen_address = "127.0.0.1:15432"
admin_address = "127.0.0.1:19090"
tr_enabled = true
tr_mode = "select"

[pool]
min_connections = 2
max_connections = 10

[[nodes]]
host = "127.0.0.1"
port = 5432
role = "primary"
max_connections = 6
"#,
        )
        .unwrap();

        let initial = ProxyConfig::from_file(path.to_str().unwrap()).unwrap();
        let server = ProxyServer::new(initial)
            .unwrap()
            .with_config_path(Some(path.display().to_string()));
        assert_eq!(server.state.node_slots.limit("127.0.0.1:5432"), Some(6));

        // Rewrite config on disk: add a capped standby, change tr_mode and
        // pool.min_connections, add an ignored key, and mutate startup-only
        // listen_address + [journal] dir.
        crate::test_tmp::write_private(
            &path,
            br#"
listen_address = "127.0.0.1:25432"
admin_address = "127.0.0.1:29090"
tr_enabled = false
tr_mode = "none"
unknown_future_key = true

[pool]
min_connections = 5
max_connections = 10

[journal]
dir = "/var/lib/heliosproxy/journal-new"

[runtime]
mode = "work_stealing"

[observability]
enabled = true
headers = { x-api-key = "k" }

[oads]
spec_version = "9.9"

[fleet]
session_migrate_enabled = true
peers = ["http://127.0.0.1:19091"]

[[nodes]]
host = "127.0.0.1"
port = 5432
role = "primary"
max_connections = 6

[[nodes]]
host = "127.0.0.1"
port = 5433
role = "standby"
weight = 200
max_connections = 4
"#,
        )
        .unwrap();

        server.reload_config().await;

        // Newly added standby is registered in NodeSlots with its configured cap.
        assert_eq!(server.state.node_slots.limit("127.0.0.1:5433"), Some(4));

        // AdminState config_snapshot, proxy_config, and node_health are synced immediately.
        let snap = server.admin_state.config_snapshot.read().await.clone();
        assert_eq!(snap.listen_address, "127.0.0.1:15432", "bound socket kept");
        assert_eq!(snap.admin_address, "127.0.0.1:19090", "bound socket kept");
        assert!(!snap.tr_enabled);
        assert_eq!(snap.tr_mode, "None");
        assert_eq!(snap.pool_min_connections, 5);
        assert_eq!(snap.pool_max_connections, 10);
        assert_eq!(snap.ignored_config_keys, vec!["unknown_future_key"]);
        assert_eq!(snap.nodes.len(), 2);
        assert_eq!(snap.nodes[1].address, "127.0.0.1:5433");
        assert_eq!(snap.nodes[1].weight, 200);

        let proxy_cfg = server
            .admin_state
            .proxy_config
            .read()
            .await
            .clone()
            .unwrap();
        assert_eq!(proxy_cfg.nodes.len(), 2);
        assert_eq!(
            proxy_cfg.journal.dir, "",
            "startup-only [journal] dir preserved"
        );
        // Read once at startup: the live config goes on saying what runs.
        assert_eq!(proxy_cfg.runtime, Default::default());
        assert_eq!(proxy_cfg.observability, Default::default());
        assert_eq!(proxy_cfg.oads, Default::default());
        assert!(!proxy_cfg.fleet.session_migrate_enabled);
        assert_eq!(server.state.fleet.peers(), ["http://127.0.0.1:19091"]);
        assert!(server
            .admin_state
            .node_health
            .read()
            .await
            .contains_key("127.0.0.1:5433"));
    }

    #[tokio::test]
    async fn graceful_drain_and_journal_flush_match_for_handoff_and_shutdown() {
        for stop in [Stop::Handoff, Stop::Shutdown] {
            let dir = crate::test_tmp::tempdir();
            let mut cfg = ProxyConfig::default();
            cfg.add_node("127.0.0.1:5432", "primary").unwrap();
            cfg.journal.dir = dir.path().display().to_string();
            cfg.journal.fsync = "interval".into();
            cfg.journal.fsync_interval_ms = 60_000;
            let server = ProxyServer::new(cfg).unwrap();
            let drain = crate::gateway_drain::GatewayDrain::new();

            let tx = crate::transaction_journal::TransactionJournalEntry::new(
                Uuid::new_v4(),
                Uuid::new_v4(),
                crate::NodeId::new(),
                0,
            );
            let mut tx = tx;
            tx.mark_incomplete("drain-flush-test");
            server
                .state
                .transaction_journal
                .record_committed_sync(tx, "COMMIT");

            let _timeout = ProxyServer::begin_graceful_drain(&server.state, &drain, stop);
            assert!(server.state.draining.load(Ordering::SeqCst));
            assert!(server.state.metrics.policy.draining.load(Ordering::Relaxed));

            ProxyServer::flush_recovery_journal_on_exit(&server.state, stop).await;
            let reopened_cfg = crate::journal_store::StoreConfig {
                dir: dir.path().to_path_buf(),
                segment_bytes: 64 * 1024 * 1024,
                retain_bytes: 1024 * 1024 * 1024,
                fsync: crate::config::JournalFsync::None,
                fsync_interval: Duration::from_millis(10),
                queue: 64,
            };
            let (_, rec) =
                crate::journal_store::SegmentStore::open(reopened_cfg, 100, usize::MAX).unwrap();
            assert_eq!(rec.records_read, 1, "journal flushed on exit for stop");
        }
    }
}
