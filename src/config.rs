//! Proxy Configuration
//!
//! Configuration management for HeliosDB Proxy.

use crate::{ProxyError, Result};
use serde::{Deserialize, Serialize};
use std::path::Path;
use std::sync::OnceLock;
use std::time::Duration;

/// Default cap on inferred plus explicitly declared result-cache dependencies.
pub(crate) const DEFAULT_CACHE_MAX_DEPENDENCY_TABLES: usize = 64;

pub(crate) fn validate_cache_dependency_limit(limit: usize) -> Result<()> {
    let allocation_limit = isize::MAX as usize / std::mem::size_of::<String>();
    if limit == 0 || limit > allocation_limit {
        return Err(ProxyError::Config(format!(
            "cache.max_dependency_tables must be between 1 and {allocation_limit}"
        )));
    }
    Ok(())
}

// =============================================================================
// POOL MODE TYPES
// =============================================================================

/// Connection pooling mode
///
/// Determines when connections are returned to the pool.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "lowercase")]
pub enum PoolingMode {
    /// Session mode: 1:1 client-to-backend mapping
    #[default]
    Session,
    /// Transaction mode: Return after COMMIT/ROLLBACK
    Transaction,
    /// Statement mode: Return after each statement
    Statement,
}

/// Prepared statement handling mode (`[pool_mode] prepared_statement_mode`).
///
/// In session pooling a session keeps its backend connection, so its
/// prepared statements stay where it made them (`named`, the only value
/// that mode accepts). In transaction and statement pooling (`track` by
/// default, or `disable`) the proxy decides what happens to them across the
/// connections the session borrows.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "lowercase")]
pub enum PreparedStatementMode {
    /// Pooled modes: a named protocol-level `Parse` and a SQL `PREPARE` are
    /// refused (0A000); unnamed statements work as usual.
    #[default]
    Disable,
    /// Pooled modes: named protocol-level statements and SQL `PREPARE`d
    /// statements are tracked per session and prepared again on any
    /// connection that runs them without having them.
    Track,
    /// Session mode: prepared statements live on the session's own
    /// connection (and are prepared again after a transaction-replay
    /// re-home).
    Named,
}

// -----------------------------------------------------------------------------
// Defaults of the `[pool]`, `[pool_mode]` and `[load_balancer]` keys that
// shape the data-path pool (W02). One constant per key, so a default is
// changed in exactly one place; each reproduces the behaviour the proxy had
// before the key took effect.
// -----------------------------------------------------------------------------

/// `[pool] min_connections`: no per-node floor.
pub const DEFAULT_POOL_MIN_CONNECTIONS: usize = 0;
/// `[pool] max_connections`: no per-node cap (a `[[nodes]] max_connections`
/// still caps its node).
pub const DEFAULT_POOL_MAX_CONNECTIONS: usize = 0;
/// `[pool] idle_timeout_secs`: off (`[pool_mode] idle_timeout_secs` alone sets
/// the idle TTL).
pub const DEFAULT_POOL_IDLE_TIMEOUT_SECS: u64 = 0;
/// `[pool] max_lifetime_secs`: off.
pub const DEFAULT_POOL_MAX_LIFETIME_SECS: u64 = 0;
/// `[pool] acquire_timeout_secs`: the backend connect timeout and the bound
/// on retrying a backend that refuses with 53300.
pub const DEFAULT_POOL_ACQUIRE_TIMEOUT_SECS: u64 = 30;
/// `[pool] test_on_acquire`: every pooled connection is probed at checkout.
pub const DEFAULT_POOL_TEST_ON_ACQUIRE: bool = true;
/// `[pool_mode] max_pool_size`: idle connections parked per identity.
pub const DEFAULT_POOL_MODE_MAX_POOL_SIZE: u32 = 100;
/// `[pool_mode] min_idle`: no idle connections are opened ahead of use.
pub const DEFAULT_POOL_MODE_MIN_IDLE: u32 = 0;
/// `[pool_mode] idle_timeout_secs`: the idle reaper's TTL.
pub const DEFAULT_POOL_MODE_IDLE_TIMEOUT_SECS: u64 = 600;
/// `[pool_mode] max_lifetime_secs`: off.
pub const DEFAULT_POOL_MODE_MAX_LIFETIME_SECS: u64 = 0;
/// `[pool_mode] acquire_timeout_secs`: no overall deadline on the dial path.
pub const DEFAULT_POOL_MODE_ACQUIRE_TIMEOUT_SECS: u64 = 0;
/// `[pool_mode] prepared_statement_mode` when the key is absent in session
/// pooling.
pub const DEFAULT_SESSION_PREPARED_STATEMENT_MODE: PreparedStatementMode =
    PreparedStatementMode::Named;
/// `[pool_mode] prepared_statement_mode` when the key is absent in
/// transaction or statement pooling.
pub const DEFAULT_POOLED_PREPARED_STATEMENT_MODE: PreparedStatementMode =
    PreparedStatementMode::Track;
/// `[load_balancer] latency_threshold_ms`: off.
pub const DEFAULT_LATENCY_THRESHOLD_MS: u64 = 0;
/// `[load_balancer] latency_readmit_ratio`: a standby held out for latency
/// serves reads again once its smoothed latency is below this fraction of
/// `latency_threshold_ms`.
pub const DEFAULT_LATENCY_READMIT_RATIO: f64 = 0.7;
/// `[load_balancer] latency_smoothing`: weight of the newest health probe in
/// a node's smoothed latency.
pub const DEFAULT_LATENCY_SMOOTHING: f64 = 0.3;

/// Pool mode configuration
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PoolModeConfig {
    /// Default pooling mode
    #[serde(default)]
    pub mode: PoolingMode,
    /// Most idle connections parked per `(node, user, database)` identity
    /// (transaction / statement pooling).
    #[serde(default = "default_pool_mode_max_size")]
    pub max_pool_size: u32,
    /// Idle connections the pool keeps ready per identity it served
    /// recently (transaction / statement pooling; needs a credential the
    /// proxy holds, or a trust backend). `0` = none.
    #[serde(default = "default_pool_mode_min_idle")]
    pub min_idle: u32,
    /// Idle timeout (seconds): a parked connection idle this long is closed.
    /// `0` = never. With `[pool] idle_timeout_secs` also set, the smaller one
    /// applies.
    #[serde(default = "default_pool_mode_idle_timeout")]
    pub idle_timeout_secs: u64,
    /// A pooled connection older than this (seconds) is closed instead of
    /// being parked or handed out again. `0` = no limit. With `[pool]
    /// max_lifetime_secs` also set, the smaller one applies.
    #[serde(default = "default_pool_mode_max_lifetime")]
    pub max_lifetime_secs: u64,
    /// Overall deadline (seconds) on opening a backend connection for a
    /// session in transaction / statement pooling: the node slot wait, the
    /// reconnect permit, the connect and the authentication together. On
    /// expiry the request is refused with 53300. `0` = no deadline beyond
    /// the individual waits.
    #[serde(default = "default_pool_mode_acquire_timeout")]
    pub acquire_timeout_secs: u64,
    /// Reset query to run when returning connection to pool
    #[serde(default = "default_reset_query")]
    pub reset_query: String,
    /// Prepared statement mode (default `named`). Transaction and statement
    /// pooling give a session no backend connection of its own, so `named`
    /// acts as `track` there
    /// ([`Self::effective_prepared_statement_mode`]).
    #[serde(default = "default_prepared_statement_mode")]
    pub prepared_statement_mode: PreparedStatementMode,
    /// Conditional reset (Transaction/Statement pooling): when true, a
    /// connection that appears to touch no session state (no `SET`/GUC, temp
    /// table, prepared statement, `LISTEN`, advisory lock, or opaque SQL
    /// function call) is parked WITHOUT running `reset_query`, saving a
    /// backend round-trip per clean transaction. Off by default (`false`).
    /// Server-side triggers, views, column defaults, custom operators, and
    /// rewrite rules can mutate session state without an explicit function call
    /// in client SQL; keep `false` when sharing one DB login across untrusted
    /// tenants or using such server-side objects.
    #[serde(default)]
    pub skip_clean_reset: bool,
    /// Transaction / Statement pooling GUC & RLS context multiplexing (`D2`):
    /// when `true`, session-level `SET` / `RESET` statements (including
    /// `SET TIME ZONE`, `SET search_path`, `SET application_name`,
    /// `SET statement_timeout`, and custom two-part RLS GUCs like
    /// `SET app.tenant_id = '42'`) are tracked on the client session, matched
    /// by 256-bit SHA-256 digest on pool checkout (0 extra RTTs on hit), and
    /// cleanly reset/replayed on mismatched checkouts without pinning the
    /// backend connection. Defaults to `false` so standard PgBouncer-compatible
    /// transaction pooling discards session GUCs between transactions unless
    /// explicitly enabled.
    #[serde(default)]
    pub multiplex_session_settings: bool,
    /// Deferred owner-change reset (Transaction/Statement pooling; no-op in
    /// `session` mode): defaults to `false` for strict PgBouncer-compatible
    /// unconditional `reset_query` execution on every transaction release. When
    /// opted in (`true`) for high-throughput same-owner prepared workloads, a
    /// pooled backend connection skips its release reset if the next borrower
    /// shares the same `(user, database, role, tenant, startup options,
    /// tracked GUCs, role_changed)` owner identity and the previous lease did
    /// not touch non-GUC session state (`TEMP TABLE`, `LISTEN`, `WITH HOLD`
    /// cursors, SQL `PREPARE`, direct `set_config(..., false)`, untracked
    /// `SET`s), session-level advisory locks, or SQL function calls. Any owner
    /// change or flagged state triggers a fail-closed `DISCARD ALL` (with
    /// `RESET SESSION AUTHORIZATION; RESET ROLE;` when role changed) before
    /// the next borrower's first statement (Row 14). Note: triggers remain
    /// outside static client SQL inspection; keep `false` when triggers mutate
    /// session GUCs across same-owner clients.
    #[serde(default)]
    pub reset_on_owner_change: bool,
    /// Opt-in deferred backend checkout (Transaction/Statement pooling): when
    /// `true`, newly connected clients do not pin a dedicated backend socket
    /// until their first statement — passthrough logins park their startup
    /// connection into the bounded pool immediately (Step 1), and
    /// proxy-authenticated logins (`scram` / `[auth]` identity modes) defer
    /// backend dialing entirely until the first query (Step 2), keeping idle
    /// logins at or below `max_pool_size` backend connections (Row 18).
    /// Defaults to `false`.
    #[serde(default)]
    pub deferred_backend_checkout: bool,
    /// Optional per-route reset overrides (`[[pool_mode.overrides]]`), evaluated
    /// in declaration order after explicit `[[multi_tenancy.tenant_settings]]`
    /// reset overrides and before the global `[pool_mode]` defaults. Sessions
    /// with different effective reset policies are pooled in disjoint buckets
    /// so relaxed pools never share connections with strict pools.
    #[serde(default)]
    pub overrides: Vec<PoolModeOverrideConfig>,
}

/// Per-route pool reset override (`[[pool_mode.overrides]]`).
///
/// Matches sessions whose `(database, user, tenant)` satisfies every specified
/// field (omitted matchers act as wildcards). At least one matcher and at least
/// one reset knob (`reset_on_owner_change` or `skip_clean_reset`) must be set.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct PoolModeOverrideConfig {
    /// Unique non-empty rule name for diagnostics and validation.
    pub name: String,
    /// Match exact PostgreSQL database name when set.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub database: Option<String>,
    /// Match exact PostgreSQL user/role name when set.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub user: Option<String>,
    /// Match exact resolved multi-tenancy tenant id when set.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tenant: Option<String>,
    /// Override `[pool_mode] reset_on_owner_change` for matching sessions.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reset_on_owner_change: Option<bool>,
    /// Override `[pool_mode] skip_clean_reset` for matching sessions.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub skip_clean_reset: Option<bool>,
}

impl PoolModeOverrideConfig {
    /// Return `true` when every configured matcher equals the session attribute.
    pub fn matches(&self, database: &str, user: &str, tenant: Option<&str>) -> bool {
        if let Some(ref db) = self.database {
            if db != database {
                return false;
            }
        }
        if let Some(ref u) = self.user {
            if u != user {
                return false;
            }
        }
        if let Some(ref t) = self.tenant {
            if tenant != Some(t.as_str()) {
                return false;
            }
        }
        true
    }
}

fn default_pool_mode_max_size() -> u32 {
    DEFAULT_POOL_MODE_MAX_POOL_SIZE
}

fn default_pool_mode_min_idle() -> u32 {
    DEFAULT_POOL_MODE_MIN_IDLE
}

fn default_pool_mode_idle_timeout() -> u64 {
    DEFAULT_POOL_MODE_IDLE_TIMEOUT_SECS
}

fn default_pool_mode_max_lifetime() -> u64 {
    DEFAULT_POOL_MODE_MAX_LIFETIME_SECS
}

fn default_pool_mode_acquire_timeout() -> u64 {
    DEFAULT_POOL_MODE_ACQUIRE_TIMEOUT_SECS
}

fn default_prepared_statement_mode() -> PreparedStatementMode {
    DEFAULT_SESSION_PREPARED_STATEMENT_MODE
}

fn default_reset_query() -> String {
    "DISCARD ALL".to_string()
}

impl Default for PoolModeConfig {
    fn default() -> Self {
        Self {
            mode: PoolingMode::default(),
            max_pool_size: default_pool_mode_max_size(),
            min_idle: default_pool_mode_min_idle(),
            idle_timeout_secs: default_pool_mode_idle_timeout(),
            max_lifetime_secs: default_pool_mode_max_lifetime(),
            acquire_timeout_secs: default_pool_mode_acquire_timeout(),
            reset_query: default_reset_query(),
            prepared_statement_mode: default_prepared_statement_mode(),
            skip_clean_reset: false,
            multiplex_session_settings: false,
            reset_on_owner_change: false,
            deferred_backend_checkout: false,
            overrides: Vec::new(),
        }
    }
}

impl PoolModeConfig {
    /// Create config for session mode
    pub fn session_mode() -> Self {
        Self {
            mode: PoolingMode::Session,
            prepared_statement_mode: PreparedStatementMode::Named,
            ..Default::default()
        }
    }

    /// Create config for transaction mode
    pub fn transaction_mode() -> Self {
        Self {
            mode: PoolingMode::Transaction,
            prepared_statement_mode: PreparedStatementMode::Track,
            ..Default::default()
        }
    }

    /// Create config for statement mode. Prepared statements are tracked
    /// (before 3.1 the mode was not read, so `disable` here refused nothing).
    pub fn statement_mode() -> Self {
        Self {
            mode: PoolingMode::Statement,
            prepared_statement_mode: PreparedStatementMode::Track,
            ..Default::default()
        }
    }

    /// Transaction or statement pooling: the data path lends backend
    /// connections out of the shared idle pool.
    pub fn pooled(&self) -> bool {
        self.mode != PoolingMode::Session
    }

    /// The prepared-statement mode in effect: the configured one, except
    /// that `named` acts as `track` in transaction / statement pooling, where
    /// a session has no backend connection of its own to keep them on.
    pub fn effective_prepared_statement_mode(&self) -> PreparedStatementMode {
        match self.prepared_statement_mode {
            PreparedStatementMode::Named if self.pooled() => DEFAULT_POOLED_PREPARED_STATEMENT_MODE,
            mode => mode,
        }
    }

    /// Get idle timeout as Duration
    pub fn idle_timeout(&self) -> Duration {
        Duration::from_secs(self.idle_timeout_secs)
    }

    /// Get max lifetime as Duration
    pub fn max_lifetime(&self) -> Duration {
        Duration::from_secs(self.max_lifetime_secs)
    }

    /// Resolve effective `(reset_on_owner_change, skip_clean_reset)` for a
    /// session. Precedence per knob (fail-closed `false` default):
    /// 1. Explicit `[[multi_tenancy.tenant_settings]]` override for `tenant`.
    /// 2. First matching `[[pool_mode.overrides]]` rule.
    /// 3. Global `[pool_mode]` defaults.
    pub fn effective_reset_policy(
        &self,
        multi_tenancy: &MultiTenancyToml,
        database: &str,
        user: &str,
        tenant: Option<&str>,
    ) -> (bool, bool) {
        let tenant_spec =
            tenant.and_then(|id| multi_tenancy.tenant_settings.iter().find(|t| t.id == id));
        let route = self
            .overrides
            .iter()
            .find(|rule| rule.matches(database, user, tenant));
        let reset_on_owner_change = tenant_spec
            .and_then(|t| t.reset_on_owner_change)
            .or_else(|| route.and_then(|r| r.reset_on_owner_change))
            .unwrap_or(self.reset_on_owner_change);
        let skip_clean_reset = tenant_spec
            .and_then(|t| t.skip_clean_reset)
            .or_else(|| route.and_then(|r| r.skip_clean_reset))
            .unwrap_or(self.skip_clean_reset);
        (reset_on_owner_change, skip_clean_reset)
    }

    /// Get acquire timeout as Duration
    pub fn acquire_timeout(&self) -> Duration {
        Duration::from_secs(self.acquire_timeout_secs)
    }
}

// =============================================================================
// MAIN PROXY CONFIG
// =============================================================================

/// Proxy configuration
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct ProxyConfig {
    /// Listen address for client connections
    pub listen_address: String,
    /// Admin API address
    pub admin_address: String,
    /// Bearer token required on admin API requests. When set, every admin
    /// endpoint except liveness probes (`/health*`, `/livez`, `/readyz`)
    /// requires `Authorization: Bearer <token>`. Absent (default) = open on
    /// loopback only — the proxy refuses to start with a non-loopback
    /// `admin_address` and no token (see `validate`), because the admin API runs
    /// privileged operations (arbitrary SQL, forced failover, cutover, branch
    /// DROP DATABASE, replay against arbitrary targets).
    #[serde(default)]
    pub admin_token: Option<String>,
    /// Explicit opt-in to expose the admin API on a non-loopback address WITHOUT
    /// a token. Default `false` — leave it so unless you front the admin port
    /// with your own authenticating proxy/network policy.
    #[serde(default)]
    pub admin_allow_insecure: bool,
    /// Opt-in strict configuration (D-05): reject settings that promise
    /// behavior this binary cannot deliver (e.g. `[cache] enabled = true` on a
    /// build without `query-cache`) and unknown config keys — top-level
    /// sections AND keys nested inside a known section (a typo like
    /// `[cache] l1_max_byts`). Default `false` keeps the historical
    /// warn-and-continue behaviour.
    #[serde(default)]
    pub strict_config: bool,
    /// Dotted paths of the keys the loaded file carried that `ProxyConfig`
    /// does not know (warned at load, refused under `strict_config`). Kept
    /// so `/config`, `/health` and `/metrics/prometheus` report them after
    /// startup (ab502f27cbe2). Not a config key itself.
    #[serde(skip)]
    pub ignored_keys: Vec<String>,
    /// Enable TR (Transaction Replay)
    pub tr_enabled: bool,
    /// TR mode
    pub tr_mode: TrMode,
    /// Additional function names (unqualified, case-insensitive) that in-session
    /// Transaction Replay may treat as side-effect-free when deciding whether an
    /// interrupted read can be re-executed on the replacement backend (TR-03).
    /// No function is trusted unless it is listed, PostgreSQL's own included: a
    /// read that calls any other one is never re-executed on an unknown outcome
    /// because it might have already run. List provably pure functions here to
    /// make reads that call them eligible.
    #[serde(default)]
    pub tr_read_functions: Vec<String>,
    /// Connection pool configuration
    pub pool: PoolConfig,
    /// Pool mode configuration (Session/Transaction/Statement)
    #[serde(default)]
    pub pool_mode: PoolModeConfig,
    /// Load balancer configuration
    pub load_balancer: LoadBalancerConfig,
    /// Health check configuration
    pub health: HealthConfig,
    /// Backend nodes
    pub nodes: Vec<NodeConfig>,
    /// TLS configuration
    pub tls: Option<TlsConfig>,
    /// Recovery deadline during failover (seconds). ONE deadline bounds the
    /// whole in-session recovery: waiting for a healthy primary, dialing and
    /// authenticating to it, restoring session state, replaying the recorded
    /// transaction and re-executing the interrupted statement. Previously only
    /// the wait for a primary was bounded and the per-operation timeouts could
    /// add up beyond this value (TR-06). Expiry surfaces to the client as
    /// `08006`/`08007` exactly like an unavailable primary.
    #[serde(default = "default_write_timeout_secs")]
    pub write_timeout_secs: u64,
    /// Authoritative topology provider (H-01). `static` (default) keeps the
    /// historical behaviour: the primary is the configured `role = "primary"`
    /// node whose health check passes. `postgres` polls `pg_is_in_recovery()`
    /// (requires the `postgres-topology` feature) and makes the provider's
    /// answer authoritative for the write path, so a promotion moves the write
    /// destination without editing `proxy.toml`.
    #[serde(default)]
    pub topology: TopologyConfig,
    /// Opt-in automatic standby promotion (see [`AutoPromoteConfig`]). Off by
    /// default; requires `[topology] provider = "postgres"`.
    #[serde(default)]
    pub auto_promote: AutoPromoteConfig,
    /// Plugin system configuration. Only consumed when the `wasm-plugins`
    /// feature is enabled; on a feature-off build, values are parsed and
    /// ignored so existing configs don't break.
    #[serde(default)]
    pub plugins: PluginToml,
    /// pg_hba-style connection admission rules, evaluated in order before any
    /// backend connection is opened. Empty (the default) means admit all
    /// (current behaviour preserved).
    #[serde(default)]
    pub hba: Vec<HbaRule>,
    /// Client authentication mode. Absent/default = pass-through (the proxy
    /// relays the client's auth to the backend, current behaviour).
    #[serde(default)]
    pub auth: AuthConfig,
    /// MCP (Model Context Protocol) agent gateway. Disabled by default.
    #[serde(default)]
    pub mcp: McpConfig,
    /// Per-agent SQL contracts (scoped grants). Referenced by id from the
    /// MCP gateway (`[mcp] contract`). Empty by default.
    #[serde(default)]
    pub agent_contracts: Vec<crate::agent_contract::AgentContract>,
    /// HTTP SQL gateway (Neon-serverless-driver compatible). Disabled by
    /// default — lets edge/serverless clients run SQL over HTTP.
    #[serde(default)]
    pub http_gateway: HttpGatewayConfig,
    /// Continuous traffic mirroring to a secondary backend. Disabled by
    /// default — the on-ramp to a PG->Nano migration mirror.
    #[serde(default)]
    pub mirror: MirrorConfig,
    /// Edge / geo proxy mode (role=home caches reads + broadcasts
    /// invalidations to subscribed edges; role=edge serves reads from a
    /// local cache and forwards misses/writes to the home). Disabled by
    /// default. Parsed on every build so configs round-trip, but
    /// `enabled = true` requires the `edge-proxy` compile-time feature —
    /// `validate()` rejects it otherwise.
    #[serde(default)]
    pub edge: crate::edge::EdgeConfig,
    /// Instant branch databases. Disabled by default — provisions
    /// CREATE DATABASE ... TEMPLATE clones through the proxy.
    #[serde(default)]
    pub branch: BranchConfig,
    /// SQL-comment routing hints (`/*helios:route=primary*/`). Disabled by
    /// default — when enabled, the proxy parses hints from query SQL and
    /// applies them as a route override that wins over the default verb
    /// routing (but never over a plugin `Block`). Only consumed when the
    /// `routing-hints` feature is compiled in; parsed-and-ignored otherwise.
    #[serde(default)]
    pub routing_hints: RoutingHintsConfig,
    /// Multi-dimensional rate limiting (token bucket + concurrency). Disabled
    /// by default. Only enforced when the `rate-limiting` feature is compiled
    /// in; parsed-and-ignored otherwise.
    #[serde(default)]
    pub rate_limit: RateLimitToml,
    /// Per-node circuit breaker (trip failing backends out of rotation,
    /// fast-fail while open). Disabled by default. Only enforced when the
    /// `circuit-breaker` feature is compiled in.
    #[serde(default)]
    pub circuit_breaker: CircuitBreakerToml,
    /// Query analytics (fingerprinting, per-query statistics, slow-query log,
    /// pattern detection). Disabled by default. Only active when the
    /// `query-analytics` feature is compiled in.
    #[serde(default)]
    pub analytics: AnalyticsToml,
    /// In-process anomaly detector tunables (rate-spike z-score, credential-
    /// stuffing burst window, novel-query fingerprint cap, event ring buffer).
    /// Parsed on every build so configs round-trip; only consumed when the
    /// `anomaly-detection` feature is compiled in. Defaults reproduce the
    /// detector's historical hardcoded behaviour exactly.
    #[serde(default)]
    pub anomaly: AnomalyToml,
    /// Replica-lag-aware routing + read-your-writes. Disabled by default. Only
    /// enforced when the `lag-routing` feature is compiled in.
    #[serde(default)]
    pub lag_routing: LagRoutingToml,
    /// Query-result cache (L1 hot / L2 warm / opt-in L3 semantic) and the
    /// table exclusions both result caches honour. Disabled by default. Only
    /// active when the `query-cache` feature is compiled in.
    #[serde(default)]
    pub cache: CacheToml,
    /// SQL query rewriting (rules engine). Disabled by default. Only active
    /// when the `query-rewriting` feature is compiled in.
    #[serde(default)]
    pub query_rewrite: QueryRewriteToml,
    /// Multi-tenancy (per-tenant row isolation via injected predicates).
    /// Disabled by default. Only active when the `multi-tenancy` feature is
    /// compiled in.
    #[serde(default)]
    pub multi_tenancy: MultiTenancyToml,
    /// Schema/workload-aware routing (route OLAP queries to an analytics node).
    /// Disabled by default. Only active when the `schema-routing` feature is on.
    #[serde(default)]
    pub schema_routing: SchemaRoutingToml,
    /// GraphQL-to-SQL gateway (separate HTTP listener). Disabled by default.
    /// Only active when the `graphql-gateway` feature is compiled in.
    #[serde(default)]
    pub graphql_gateway: GraphqlGatewayConfig,
    /// Proxy-side unnamed-`Parse` promotion (Batch H). When a client re-sends an
    /// identical unnamed extended `Parse` (the dominant pgbench/ORM pattern),
    /// the proxy skips forwarding it to a backend that already holds that exact
    /// unnamed statement and synthesizes the `ParseComplete` locally — cutting
    /// the per-cycle re-`Parse` overhead. Default on; a kill-switch for drivers
    /// that somehow depend on the redundant round trip.
    #[serde(default = "default_true")]
    pub optimize_unnamed_parse: bool,
    /// What the proxy does with PostgreSQL's legacy `FunctionCall` message,
    /// which runs a function by OID with no SQL text for the proxy's SQL
    /// controls to read (see [`FunctionCallMode`]). Default: forward the
    /// built-in large-object functions and refuse every other OID.
    #[serde(default)]
    pub function_call: FunctionCallMode,
    /// How long a drain keeps serving in-flight connections before the
    /// process exits: the graceful binary-handoff drain (SIGUSR2, Batch H)
    /// and the shutdown drain (SIGTERM, SIGINT). After this many seconds, any
    /// still-open connections are dropped so the drain completes in bounded
    /// time. Overridable at runtime via the `HELIOS_DRAIN_TIMEOUT_SECS` env var.
    #[serde(default = "default_drain_timeout_secs")]
    pub shutdown_drain_timeout_secs: u64,
    /// Operational safety limits and timeouts for the PG-wire data path
    /// (cancel-key map size, handshake/read/write deadlines, per-session
    /// prepared-statement and buffer caps, idle-pool ceiling + reaper cadence).
    /// Every key defaults to the value it had as a hardcoded constant, so a
    /// config without a `[limits]` block is byte-for-byte unchanged.
    #[serde(default)]
    pub limits: LimitsToml,
    /// Recovery journal retention and durability (TR-07): caps on retained
    /// active/committed transactions, the on-disk segment store and its fsync
    /// policy. Journaling itself follows `tr_enabled`. Every key defaults to
    /// the value it had as a hardcoded constant; an absent `[journal]` keeps
    /// the journal in memory only.
    #[serde(default)]
    pub journal: JournalToml,
    /// Admin API tunables (`[admin]`): the per-list cap of `GET /api/stats`.
    /// Every key has a default, so an absent `[admin]` changes nothing. The
    /// admin listener's address and token stay top-level keys
    /// (`admin_address`, `admin_token`, `admin_allow_insecure`).
    #[serde(default)]
    pub admin: AdminToml,
    /// The switchover hold gate (`POST /api/switchover`, a migration
    /// cutover's `hold_ms`, `[auto_promote]`, and the opt-in hold on leader
    /// loss) plus reconnect wait backoffs. Every key defaults to keep an
    /// absent `[switchover]` unchanged.
    #[serde(default)]
    pub switchover: SwitchoverToml,
    /// Tenant-safe autocommit `INSERT` coalescing (`[batch]`): opt-in, per table.
    #[serde(default)]
    pub batch: BatchToml,
    /// In-session Transaction Replay restoration options (`[tr]`): opt-in
    /// schema-only temp-table and read-only cursor restoration (`PX-S01`).
    #[serde(default)]
    pub tr: TrConfig,
    /// Opt-in commit-outcome token (`[commit_outcome]`, Row 37) eliminating
    /// ambiguous SQLSTATE `08007` when a backend fails while a plain `COMMIT`
    /// is in flight under `tr_mode = "transaction"`. Default disabled.
    #[serde(default)]
    pub commit_outcome: CommitOutcomeConfig,
    /// Multi-proxy fleet coordination (`[fleet]`, `PX-H01`): peer HMAC auth,
    /// promotion votes, and invalidation fan-out. Default disabled.
    #[serde(default)]
    pub fleet: FleetConfig,
    /// Intelligent database sharding (`[sharding]`, `PX-W09` Phases `S0`–`S5`).
    /// Default disabled (`ServerState::sharding == None`, zero unsharded overhead).
    #[serde(default)]
    pub sharding: ShardingConfig,
    /// Open Agent Data Standards (`[oads]`) hook configuration. Parsed on
    /// every build; active only when compiled with `--features oads`.
    #[serde(default)]
    pub oads: OadsConfig,
    /// Opt-in OpenTelemetry OTLP/HTTP JSON tracing and W3C `traceparent`
    /// propagation (`[observability]`). Parsed on every build; active only
    /// when compiled with `--features observability` and `enabled = true`.
    #[serde(default)]
    pub observability: ObservabilityConfig,
    /// Worker runtime execution model (`[runtime]`). Defaults to
    /// `mode = "thread_per_core"` with `pin_cores = false` and
    /// `driver = "auto"` since 3.6.0 (`pin_cores = true` is recommended on
    /// dedicated Linux PostgreSQL hosts; `mode = "work_stealing"` remains
    /// available via config/CLI opt-out).
    #[serde(default)]
    pub runtime: RuntimeConfig,
}

/// Configuration for opt-in OpenTelemetry OTLP/HTTP JSON tracing and W3C
/// `traceparent` propagation (`[observability]`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct ObservabilityConfig {
    /// Record a span for each HTTP `/sql`, GraphQL and MCP gateway request.
    /// Default `false`.
    pub enabled: bool,
    /// URL the spans are sent to as OTLP/HTTP JSON, complete with its path
    /// (e.g. `http://127.0.0.1:4318/v1/traces`). Unset: they are not exported.
    pub otlp_endpoint: Option<String>,
    /// Logical `service.name` resource attribute.
    pub service_name: String,
    /// Optional `deployment.environment` resource attribute.
    pub deployment_environment: Option<String>,
    /// Share in `[0.0, 1.0]` of the requests without an inbound trace context
    /// whose span is exported; an inbound context carries the caller's own
    /// decision. Default `1.0`.
    pub sample_ratio: f64,
    /// Maximum spans buffered in memory before dropping newest. Default `4096`.
    pub max_queue_size: usize,
    /// Maximum spans sent per HTTP batch export. Default `256`.
    pub max_batch_size: usize,
    /// Periodic batch export flush interval in milliseconds. Default `2000`.
    pub export_interval_ms: u64,
    /// HTTP export request timeout in milliseconds, and the limit of the whole
    /// last export when the proxy stops. Default `5000`.
    pub export_timeout_ms: u64,
    /// Extra HTTP headers sent on OTLP export requests (omitted from serialized views).
    #[serde(default, skip_serializing)]
    pub headers: std::collections::BTreeMap<String, String>,
    /// Join the trace named by a request's W3C `traceparent` header (or SQL
    /// comment, for `/sql`), and answer with the span's own `traceparent`.
    /// Spans are recorded and exported either way. Default `true`.
    pub propagate_traceparent: bool,
    /// Emit opt-in PG-wire client and shard spans (`pg.query`, `pg.scatter`)
    /// when `enabled = true`. Default `false` so enabling gateway tracing does
    /// not add per-statement span overhead on hot PG-wire paths.
    pub trace_pg_wire: bool,
}

impl Default for ObservabilityConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            otlp_endpoint: None,
            service_name: "heliosdb-proxy".to_string(),
            deployment_environment: None,
            sample_ratio: 1.0,
            max_queue_size: 4096,
            max_batch_size: 256,
            export_interval_ms: 2000,
            export_timeout_ms: 5000,
            headers: std::collections::BTreeMap::new(),
            propagate_traceparent: true,
            trace_pg_wire: false,
        }
    }
}

impl ObservabilityConfig {
    fn validate(&self) -> Result<()> {
        if !self.sample_ratio.is_finite() || !(0.0..=1.0).contains(&self.sample_ratio) {
            return Err(ProxyError::Config(format!(
                "observability.sample_ratio must be finite and within [0.0, 1.0], got {}",
                self.sample_ratio
            )));
        }
        if self.max_queue_size == 0 {
            return Err(ProxyError::Config(
                "observability.max_queue_size must be >= 1".to_string(),
            ));
        }
        if self.max_batch_size == 0 || self.max_batch_size > self.max_queue_size {
            return Err(ProxyError::Config(format!(
                "observability.max_batch_size ({}) must be in 1..=max_queue_size ({})",
                self.max_batch_size, self.max_queue_size
            )));
        }
        if self.export_interval_ms == 0 {
            return Err(ProxyError::Config(
                "observability.export_interval_ms must be >= 1".to_string(),
            ));
        }
        if self.export_timeout_ms == 0 {
            return Err(ProxyError::Config(
                "observability.export_timeout_ms must be >= 1".to_string(),
            ));
        }
        if self.enabled {
            if self.service_name.trim().is_empty() {
                return Err(ProxyError::Config(
                    "observability.service_name must not be empty when enabled".to_string(),
                ));
            }
            self.collector_url()?;
            self.collector_headers()?;
        }
        Ok(())
    }

    /// `otlp_endpoint` as a URL. An error does not repeat the value, which can
    /// contain credentials.
    pub(crate) fn collector_url(&self) -> Result<Option<reqwest::Url>> {
        let Some(endpoint) = self.otlp_endpoint.as_deref() else {
            return Ok(None);
        };
        let invalid = |reason: &dyn std::fmt::Display| {
            ProxyError::Config(format!(
                "observability.otlp_endpoint must be an http:// or https:// URL: {reason}"
            ))
        };
        let url = reqwest::Url::parse(endpoint.trim()).map_err(|e| invalid(&e))?;
        match url.scheme() {
            "http" | "https" => Ok(Some(url)),
            scheme => Err(invalid(&format_args!("its scheme is {scheme}"))),
        }
    }

    /// `headers` as the HTTP client takes them. An error names the header, but
    /// does not show its value.
    pub(crate) fn collector_headers(&self) -> Result<reqwest::header::HeaderMap> {
        use reqwest::header::{HeaderMap, HeaderName, HeaderValue};
        let mut headers = HeaderMap::new();
        for (name, value) in &self.headers {
            let invalid =
                |what: &str| ProxyError::Config(format!("observability.headers: {name:?} {what}"));
            let key = HeaderName::from_bytes(name.as_bytes())
                .map_err(|_| invalid("is not a valid HTTP header name"))?;
            let mut value = HeaderValue::from_str(value).map_err(|_| {
                invalid("has a value that an HTTP header cannot carry, such as a line break")
            })?;
            value.set_sensitive(true);
            headers.insert(key, value);
        }
        Ok(headers)
    }
}

/// Data-plane scheduler execution model (`[runtime] mode`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum RuntimeMode {
    /// Standard Tokio multi-threaded work-stealing runtime (opt-out).
    WorkStealing,
    /// One event-loop worker per core with least-loaded dispatch (default since 3.6.0).
    #[default]
    ThreadPerCore,
}

impl RuntimeMode {
    /// Stable lowercase configuration string.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::WorkStealing => "work_stealing",
            Self::ThreadPerCore => "thread_per_core",
        }
    }
}

/// Network I/O driver for `mode = "thread_per_core"` (`[runtime] driver`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum IoDriver {
    /// Select the platform's per-core readiness driver (`epoll`/`kqueue`).
    #[default]
    Auto,
    /// Force per-core Tokio `current_thread` (`epoll`/`kqueue`) + `LocalSet`.
    Epoll,
}

impl IoDriver {
    /// Stable lowercase configuration string.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Auto => "auto",
            Self::Epoll => "epoll",
        }
    }
}

/// Runtime configuration (`[runtime]`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct RuntimeConfig {
    /// Scheduler mode (`thread_per_core` default since 3.6.0, or `work_stealing`).
    pub mode: RuntimeMode,
    /// Worker thread count for `thread_per_core` (and `work_stealing`), at most
    /// [`RuntimeConfig::MAX_WORKERS`]. `0`: as many as the process may run at
    /// once (its CPU affinity and container CPU limit).
    pub workers: usize,
    /// Pin each worker thread 1:1 to a physical-first CPU core
    /// (`sched_setaffinity`, Linux only). Defaults to `false` so containers,
    /// macOS/BSD, and co-located HeliosDB-Nano hosts avoid core contention;
    /// set `pin_cores = true` on dedicated Linux PostgreSQL hosts.
    pub pin_cores: bool,
    /// I/O event loop driver (`auto` or `epoll`).
    pub driver: IoDriver,
    /// Flush interval (ms) for thread-local worker metric accumulators.
    pub metrics_flush_interval_ms: u64,
}

impl Default for RuntimeConfig {
    fn default() -> Self {
        Self {
            mode: RuntimeMode::ThreadPerCore,
            workers: 0,
            pin_cores: false,
            driver: IoDriver::Auto,
            metrics_flush_interval_ms: 100,
        }
    }
}

impl RuntimeConfig {
    /// Most worker threads `[runtime] workers` may ask for.
    pub const MAX_WORKERS: usize = 1024;

    /// Validate `[runtime]` bounds.
    pub fn validate(&self) -> Result<()> {
        if self.workers > Self::MAX_WORKERS {
            return Err(ProxyError::Config(format!(
                "runtime.workers must be <= {} (got {}; 0 picks a count that fits the host)",
                Self::MAX_WORKERS,
                self.workers
            )));
        }
        if self.metrics_flush_interval_ms == 0 {
            return Err(ProxyError::Config(
                "runtime.metrics_flush_interval_ms must be >= 1".to_string(),
            ));
        }
        Ok(())
    }
}

/// Configuration for the `[oads]` hook seam layer.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct OadsConfig {
    /// Enable OADS hook evaluation when compiled with `--features oads`.
    pub enabled: bool,
    /// Target OADS specification version advertised to clients and hooks.
    pub spec_version: String,
    /// Emit `X-OADS-*` / `X-Trust-Envelope` / `X-SpecTX-*` headers on HTTP/MCP responses.
    /// Not applied yet, like the two keys below: setting one logs a warning.
    pub emit_headers: bool,
    /// Fail closed when required OADS headers are malformed or fail verification.
    pub strict_headers: bool,
    /// Optional explicit allow-list of enabled OADS standards (empty = all registered).
    pub enabled_standards: Vec<String>,
}

impl OadsConfig {
    /// The keys set to something other than their default that nothing reads
    /// yet.
    pub(crate) fn unapplied_keys(&self) -> Vec<&'static str> {
        let default = Self::default();
        [
            ("emit_headers", self.emit_headers != default.emit_headers),
            (
                "strict_headers",
                self.strict_headers != default.strict_headers,
            ),
            (
                "enabled_standards",
                self.enabled_standards != default.enabled_standards,
            ),
        ]
        .into_iter()
        .filter_map(|(key, set)| set.then_some(key))
        .collect()
    }

    fn warn_unapplied_keys(&self) {
        let keys = self.unapplied_keys();
        if self.enabled && !keys.is_empty() {
            tracing::warn!(
                ?keys,
                "[oads]: these keys are accepted but not applied by this version"
            );
        }
    }
}

impl Default for OadsConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            spec_version: "0.1".to_string(),
            emit_headers: true,
            strict_headers: false,
            enabled_standards: Vec::new(),
        }
    }
}

/// Partition/hash strategy configured per table or cluster default (`PX-W09`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum ShardFunction {
    /// HeliosDB Nano 5.0 `partition_hash_v1` (`XXH64(seed=0) % 16384`).
    #[default]
    HdbSlotV1,
    /// PostgreSQL 18 `PARTITION BY HASH` compatible hashing.
    PgHash,
    List,
    Range,
    Schema,
    Tenant,
}

/// Canonical type family for shard key encoding (`partition_hash_v1` tags `00..0a`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum KeyFamily {
    /// Automatically infer integer vs text from the shard function and literal/bind shape
    /// (`text` for `tenant`/`list`/`range`/`schema`, `i64` then `text` fallback for hashes).
    #[default]
    Auto,
    Null,
    Boolean,
    Integer,
    Float,
    Numeric,
    Text,
    Bytes,
    Date,
    Timestamp,
    Time,
    Uuid,
}

/// Table classification under `[sharding]`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum TableShardClass {
    #[default]
    Sharded,
    Reference,
    Local,
}

/// Behavior for writes on a sharded table lacking any shard key predicate (Owner decision 3).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum KeylessWritePolicy {
    #[default]
    Refuse,
    FanOut,
}

/// Behavior when a scatter-gather shard fails or times out (`S2`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum PartialResultPolicy {
    #[default]
    Fail,
    Warn,
}

/// Cross-shard / fan-out write commit protocol policy (`[sharding] two_phase_commit_mode`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TwoPhaseCommitMode {
    /// Use 2PC (`PREPARE TRANSACTION`) on backends that support it; automatically
    /// negotiate atomic per-shard 1PC execution when a target shard is HeliosDB-Nano
    /// without SQL 2PC support.
    Auto,
    /// Always use single-phase per-shard execution.
    Off,
    /// Require SQL `PREPARE TRANSACTION` across all multi-shard write participants;
    /// fail fast if a target shard is HeliosDB-Nano without 2PC support.
    On,
}

/// One column of a declared shard key.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShardKeyColumn {
    pub name: String,
    #[serde(default)]
    pub family: KeyFamily,
}

/// Physical/logical shard definition under `[[sharding.shards]]`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct ShardGroupConfig {
    pub id: String,
    pub primary: String,
    pub replicas: Vec<String>,
    pub slot_ranges: Vec<(u16, u16)>,
    pub list_values: Vec<String>,
    pub range_bounds: Option<(String, String)>,
    pub region: Option<String>,
    pub tenants: Vec<String>,
    pub schemas: Vec<String>,
    pub authority_epoch: u64,
}

impl Default for ShardGroupConfig {
    fn default() -> Self {
        Self {
            id: String::new(),
            primary: String::new(),
            replicas: Vec::new(),
            slot_ranges: Vec::new(),
            list_values: Vec::new(),
            range_bounds: None,
            region: None,
            tenants: Vec::new(),
            schemas: Vec::new(),
            authority_epoch: 1,
        }
    }
}

/// Per-table placement declaration under `[[sharding.tables]]`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(default)]
pub struct ShardedTableConfig {
    pub name: String,
    pub class: TableShardClass,
    pub key_columns: Vec<ShardKeyColumn>,
    /// Optional ordered table column names used to resolve columnless
    /// `INSERT INTO <table> VALUES (...)` and `COPY <table> FROM STDIN`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub columns: Vec<String>,
    pub function: Option<ShardFunction>,
    pub keyless_write: Option<KeylessWritePolicy>,
    pub colocation_group: Option<String>,
    pub residency_column: Option<String>,
}

/// `[sharding]` — Intelligent Sharding Engine (`PX-W09`). Disabled by default.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct ShardingConfig {
    pub enabled: bool,
    pub default_function: ShardFunction,
    pub keyless_write: KeylessWritePolicy,
    pub two_phase_commit: bool,
    /// Explicit cross-shard commit mode (`auto`, `off`, `on`). When omitted,
    /// `two_phase_commit = true` resolves to `auto` (2PC on PostgreSQL, automatic
    /// 1PC atomic-per-shard negotiation on HeliosDB-Nano) and `false` resolves to `off`.
    #[serde(default)]
    pub two_phase_commit_mode: Option<TwoPhaseCommitMode>,
    /// Shard-key canonicalization/hash mode (`strict_v2` default in 4.0.0:
    /// preserves text whitespace, keeps literal `"null"` distinct from SQL
    /// `NULL`, and detects canonical hyphenated UUID strings under
    /// `family = "auto"`; `legacy_v1` remains available for migration).
    #[serde(default)]
    pub hash_mode: crate::sharding::ShardHashMode,
    /// Fixed home shard ID for unlisted tables, sequences, and advisory locks
    /// (`None` selects the shard with the lowest ID).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub home_shard: Option<String>,
    /// Per-shard primary/standby replication group polling and conflict policy.
    #[serde(default)]
    pub replication: crate::sharding::ShardReplicationConfig,
    /// Durable state file for the monotonic slot-range handover state machine.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub handover_state_path: Option<std::path::PathBuf>,
    pub two_phase_journal_dir: Option<std::path::PathBuf>,
    /// Batch concurrent 2PC journal durability flushes (`Preparing` / `Committing`)
    /// through a dedicated writer thread. Default `true`.
    #[serde(default = "default_true")]
    pub group_commit_enabled: bool,
    /// Maximum durable records coalesced into one `fsync` batch (`1` enforces
    /// strict 1:1 per-record flush parity). Default `64`.
    #[serde(default = "default_group_commit_max_batch")]
    pub group_commit_max_batch: usize,
    /// Optional coalescing window in microseconds when a batch is below
    /// `group_commit_max_batch`. Default `250`.
    #[serde(default = "default_group_commit_delay_us")]
    pub group_commit_delay_us: u64,
    /// Bounded queue capacity for the 2PC journal writer thread. Default `1024`.
    #[serde(default = "default_group_commit_queue_capacity")]
    pub group_commit_queue_capacity: usize,
    /// Maximum idle delay in milliseconds before flushing piggybacked
    /// `Completed` / `RolledBack` end records when no new durable write arrives.
    /// Default `250`.
    #[serde(default = "default_end_record_flush_ms")]
    pub end_record_flush_ms: u64,
    /// Byte threshold for atomic runtime compaction of `hdb_2pc_coordinator.log`
    /// (`0` disables runtime compaction; startup compaction remains active).
    /// Default `16 MiB`.
    #[serde(default = "default_journal_compact_threshold_bytes")]
    pub journal_compact_threshold_bytes: u64,
    pub max_scatter_wait_ms: u64,
    pub max_merge_memory_bytes: usize,
    pub partial_results: PartialResultPolicy,
    pub epoch_pinning: bool,
    pub reference_broadcast_guc: bool,
    pub shards: Vec<ShardGroupConfig>,
    pub tables: Vec<ShardedTableConfig>,
}

fn default_scatter_wait_ms() -> u64 {
    5000
}

fn default_group_commit_max_batch() -> usize {
    64
}

fn default_group_commit_delay_us() -> u64 {
    250
}

fn default_group_commit_queue_capacity() -> usize {
    1024
}

fn default_end_record_flush_ms() -> u64 {
    250
}

fn default_journal_compact_threshold_bytes() -> u64 {
    16 * 1024 * 1024
}

fn default_merge_memory_bytes() -> usize {
    64 * 1024 * 1024
}

impl Default for ShardingConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            default_function: ShardFunction::HdbSlotV1,
            keyless_write: KeylessWritePolicy::Refuse,
            two_phase_commit: false,
            two_phase_commit_mode: None,
            hash_mode: crate::sharding::ShardHashMode::StrictV2,
            home_shard: None,
            replication: crate::sharding::ShardReplicationConfig::default(),
            handover_state_path: None,
            two_phase_journal_dir: None,
            group_commit_enabled: true,
            group_commit_max_batch: default_group_commit_max_batch(),
            group_commit_delay_us: default_group_commit_delay_us(),
            group_commit_queue_capacity: default_group_commit_queue_capacity(),
            end_record_flush_ms: default_end_record_flush_ms(),
            journal_compact_threshold_bytes: default_journal_compact_threshold_bytes(),
            max_scatter_wait_ms: default_scatter_wait_ms(),
            max_merge_memory_bytes: default_merge_memory_bytes(),
            partial_results: PartialResultPolicy::Fail,
            epoch_pinning: false,
            reference_broadcast_guc: true,
            shards: Vec::new(),
            tables: Vec::new(),
        }
    }
}

impl ShardingConfig {
    /// Effective cross-shard commit protocol mode combining `two_phase_commit_mode`
    /// and legacy `two_phase_commit`.
    pub fn resolved_two_phase_mode(&self) -> TwoPhaseCommitMode {
        match self.two_phase_commit_mode {
            Some(mode) => mode,
            None if self.two_phase_commit => TwoPhaseCommitMode::Auto,
            None => TwoPhaseCommitMode::Off,
        }
    }

    /// What a two-phase commit without a coordinator log means, when these
    /// settings ask for that.
    pub(crate) fn two_phase_without_log(&self) -> Option<&'static str> {
        (self.enabled
            && self.resolved_two_phase_mode() != TwoPhaseCommitMode::Off
            && self.two_phase_journal_dir.is_none())
        .then_some(
            "sharding.two_phase_journal_dir is not set: cross-shard transactions that a crash of \
             the proxy interrupts stay prepared on the shards, holding their locks, until someone \
             ends them by hand",
        )
    }

    /// Validate shard layout, slot ranges, table key policies, and limits.
    pub fn validate(&self) -> Result<()> {
        if self.group_commit_max_batch == 0 {
            return Err(ProxyError::Config(
                "sharding.group_commit_max_batch must be >= 1".to_string(),
            ));
        }
        if self.group_commit_delay_us > 50_000 {
            return Err(ProxyError::Config(
                "sharding.group_commit_delay_us must be <= 50000".to_string(),
            ));
        }
        if self.group_commit_queue_capacity == 0 {
            return Err(ProxyError::Config(
                "sharding.group_commit_queue_capacity must be >= 1".to_string(),
            ));
        }
        if self.end_record_flush_ms > 10_000 {
            return Err(ProxyError::Config(
                "sharding.end_record_flush_ms must be <= 10000".to_string(),
            ));
        }
        if self.max_scatter_wait_ms == 0 {
            return Err(ProxyError::Config(
                "sharding.max_scatter_wait_ms must be >= 1".to_string(),
            ));
        }
        if self.max_merge_memory_bytes < 4096 {
            return Err(ProxyError::Config(
                "sharding.max_merge_memory_bytes must be >= 4096".to_string(),
            ));
        }
        if self.enabled && self.shards.is_empty() {
            return Err(ProxyError::Config(
                "sharding.enabled = true requires at least one entry in [[sharding.shards]]"
                    .to_string(),
            ));
        }
        let mut seen_ids = std::collections::HashSet::new();
        let mut slot_claims = vec![false; 16_384];
        for s in &self.shards {
            if s.id.trim().is_empty() || !seen_ids.insert(s.id.clone()) {
                return Err(ProxyError::Config(format!(
                    "sharding.shards: duplicate or empty shard id {:?}",
                    s.id
                )));
            }
            if s.primary.trim().is_empty() {
                return Err(ProxyError::Config(format!(
                    "sharding.shards ({:?}): primary address must be non-empty",
                    s.id
                )));
            }
            for &(start, end) in &s.slot_ranges {
                if start > end || end >= 16_384 {
                    return Err(ProxyError::Config(format!(
                        "sharding.shards ({:?}): invalid slot range ({start}, {end}) outside 0..=16383",
                        s.id
                    )));
                }
                for slot in start..=end {
                    if slot_claims[slot as usize] {
                        return Err(ProxyError::Config(format!(
                            "sharding.shards ({:?}): overlapping slot {slot}",
                            s.id
                        )));
                    }
                    slot_claims[slot as usize] = true;
                }
            }
        }
        for tbl in &self.tables {
            if tbl.name.trim().is_empty() {
                return Err(ProxyError::Config(
                    "sharding.tables: name must be non-empty".to_string(),
                ));
            }
            let eff_fn = tbl.function.unwrap_or(self.default_function);
            if tbl.class == TableShardClass::Sharded
                && tbl.key_columns.is_empty()
                && !matches!(eff_fn, ShardFunction::Schema | ShardFunction::Tenant)
            {
                return Err(ProxyError::Config(format!(
                    "sharding.tables ({:?}): sharded table requires at least one key_columns entry",
                    tbl.name
                )));
            }
        }
        Ok(())
    }
}

/// `[fleet]` — multi-proxy coordination (`PX-H01`). Disabled by default.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FleetConfig {
    /// Master switch. Default `false`.
    #[serde(default)]
    pub enabled: bool,
    /// Unique identifier for this proxy instance inside the fleet.
    #[serde(default)]
    pub node_id: Option<String>,
    /// Peer admin base URLs (`http://host:port` or `https://host:port`).
    #[serde(default)]
    pub peers: Vec<String>,
    /// Shared HMAC-SHA256 secret (inline). Prefer `secret_file` in production.
    #[serde(default)]
    pub secret: Option<String>,
    /// Path to file containing the shared HMAC-SHA256 secret.
    #[serde(default)]
    pub secret_file: Option<std::path::PathBuf>,
    /// Require majority quorum across fleet peers before `[auto_promote]`
    /// promotes a standby. Default `true`.
    #[serde(default = "default_true")]
    pub quorum_promote: bool,
    /// Bound (ms) on peer fan-out / vote RPCs. Default `1500`.
    #[serde(default = "default_fleet_fanout_timeout_ms")]
    pub fanout_timeout_ms: u64,
    /// Experimental: at a binary handoff (SIGUSR2) send the user, database and
    /// node of every open session to the `[fleet]` peers, signed. Nothing is
    /// restored from it: clients reconnect. Default `false`.
    #[serde(default)]
    pub session_migrate_enabled: bool,
    /// Most own sessions recorded for a handoff, and most sessions of peers
    /// kept. Default `10000`.
    #[serde(default = "default_fleet_session_migrate_max_sessions")]
    pub session_migrate_max_sessions: usize,
    /// Reserved, without effect: the proxy records no temporary tables.
    /// Default `false`.
    #[serde(default)]
    pub session_migrate_temp_tables: bool,
    /// Maximum age (seconds) accepted for a handoff `ResumeToken`. Default `300`.
    #[serde(default = "default_fleet_session_migrate_token_ttl_secs")]
    pub session_migrate_token_ttl_secs: u64,
}

fn default_fleet_fanout_timeout_ms() -> u64 {
    1500
}

fn default_fleet_session_migrate_max_sessions() -> usize {
    10_000
}

fn default_fleet_session_migrate_token_ttl_secs() -> u64 {
    300
}

impl Default for FleetConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            node_id: None,
            peers: Vec::new(),
            secret: None,
            secret_file: None,
            quorum_promote: true,
            fanout_timeout_ms: default_fleet_fanout_timeout_ms(),
            session_migrate_enabled: false,
            session_migrate_max_sessions: default_fleet_session_migrate_max_sessions(),
            session_migrate_temp_tables: false,
            session_migrate_token_ttl_secs: default_fleet_session_migrate_token_ttl_secs(),
        }
    }
}

impl FleetConfig {
    /// Resolve the shared HMAC secret from inline `secret` or trimmed `secret_file`.
    pub fn resolved_secret(&self) -> Option<String> {
        if let Some(s) = self
            .secret
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            return Some(s.to_string());
        }
        let path = self.secret_file.as_ref()?;
        std::fs::read_to_string(path)
            .ok()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
    }
}

/// `[tr]` — opt-in session state restoration overrides on failover (`PX-S01`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TrConfig {
    /// Restore schema-only (unpopulated) temporary tables on failover by
    /// replaying their `CREATE TEMP TABLE` DDL. Temp tables that have received
    /// rows always fail closed (`08006`). Default `false`.
    #[serde(default)]
    pub restore_temp_tables: bool,
    /// Restore read-only, non-volatile `WITH HOLD` cursors on failover by
    /// re-declaring and positioning them (`MOVE FORWARD`). Default `false`.
    #[serde(default)]
    pub restore_cursors: bool,
    /// Maximum tracked cursors per session when `restore_cursors = true`.
    /// Default `16`.
    #[serde(default = "default_tr_max_cursors_per_session")]
    pub max_cursors_per_session: usize,
}

fn default_tr_max_cursors_per_session() -> usize {
    16
}

impl Default for TrConfig {
    fn default() -> Self {
        Self {
            restore_temp_tables: false,
            restore_cursors: false,
            max_cursors_per_session: default_tr_max_cursors_per_session(),
        }
    }
}

/// `[commit_outcome]` — opt-in commit-outcome token eliminating SQLSTATE `08007`
/// on plain `COMMIT` in flight under `tr_mode = "transaction"` (Row 37).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct CommitOutcomeConfig {
    /// Enable pre-`COMMIT` token stamping and post-failover outcome probing.
    /// Default `false` (zero overhead when disabled).
    pub enabled: bool,
    /// Target table (`name` or `schema.name`, ASCII identifiers `[A-Za-z_][A-Za-z0-9_]*`).
    /// Schema: `(token TEXT PRIMARY KEY, created_at BIGINT NOT NULL)`.
    pub table: String,
    /// Automatically issue `CREATE TABLE IF NOT EXISTS <table> (...)` once per
    /// `(node, db)` while idle on a primary. Set `false` when pre-created by a
    /// DBA with least-privilege `INSERT`/`SELECT`/`DELETE` grants.
    pub auto_create_table: bool,
    /// Retention period (seconds) before tokens are eligible for pruning.
    /// Must be `>= 60` when `enabled = true`.
    pub retention_secs: u64,
    /// Background pruning interval in seconds (`0` disables pruning).
    pub prune_interval_secs: u64,
}

impl Default for CommitOutcomeConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            table: "public.helios_commit_outcomes".to_string(),
            auto_create_table: true,
            retention_secs: 3600,
            prune_interval_secs: 300,
        }
    }
}

/// `[switchover]` — the switchover hold gate and the reconnect waits.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct SwitchoverToml {
    /// Longest a hold lasts, whatever started it: past it the hold ends and
    /// every held request goes on, so a forgotten hold cannot stall writes.
    /// Must be >= 1.
    pub max_hold_ms: u64,
    /// Most requests held at once; the next one is refused with SQLSTATE
    /// 53400. Must be >= 1.
    pub max_held_requests: usize,
    /// Hold reads too (outside transactions), not only statements that may
    /// write.
    pub hold_reads: bool,
    /// Begin a hold when the routing view loses its write leader; it ends
    /// when a leader is back (or at `max_hold_ms`).
    pub auto_hold_on_leader_loss: bool,
    /// After a hold ends, and after a routing change wakes a session that
    /// waits for a write target, each one waits a random `0..=release_jitter_ms`
    /// milliseconds before going on so sessions do not stampede in lockstep.
    /// `0` = no jitter.
    pub release_jitter_ms: u64,
    /// First backoff of a wait for a write target, a startup node, or a
    /// backend at its `max_connections` (full-jitter exponential backoff,
    /// doubling per attempt). Must be >= 1.
    pub reconnect_backoff_base_ms: u64,
    /// Largest backoff of those waits. Must be >= `reconnect_backoff_base_ms`.
    pub reconnect_backoff_cap_ms: u64,
    /// Pause before transaction replay dials its replacement again. Must be >= 1.
    pub standby_redial_ms: u64,
}

impl Default for SwitchoverToml {
    fn default() -> Self {
        Self {
            max_hold_ms: 5_000,
            max_held_requests: 10_000,
            hold_reads: false,
            auto_hold_on_leader_loss: false,
            release_jitter_ms: 100,
            reconnect_backoff_base_ms: 100,
            reconnect_backoff_cap_ms: 2_000,
            standby_redial_ms: 100,
        }
    }
}

impl SwitchoverToml {
    fn validate(&self) -> Result<()> {
        let max_ms = MAX_LIMIT_SECS * 1000;
        for (key, value) in [
            ("max_hold_ms", self.max_hold_ms),
            ("reconnect_backoff_base_ms", self.reconnect_backoff_base_ms),
            ("reconnect_backoff_cap_ms", self.reconnect_backoff_cap_ms),
            ("standby_redial_ms", self.standby_redial_ms),
        ] {
            if value == 0 || value > max_ms {
                return Err(ProxyError::Config(format!(
                    "switchover.{key} must be between 1 and {max_ms}"
                )));
            }
        }
        if self.release_jitter_ms > max_ms {
            return Err(ProxyError::Config(format!(
                "switchover.release_jitter_ms must be at most {max_ms}"
            )));
        }
        if self.max_held_requests == 0 {
            return Err(ProxyError::Config(
                "switchover.max_held_requests must be >= 1".to_string(),
            ));
        }
        if self.reconnect_backoff_cap_ms < self.reconnect_backoff_base_ms {
            return Err(ProxyError::Config(
                "switchover.reconnect_backoff_cap_ms must be >= switchover.reconnect_backoff_base_ms"
                    .to_string(),
            ));
        }
        Ok(())
    }
}

/// `[batch]` — tenant-safe autocommit `INSERT` coalescing (`PX-W05`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct BatchToml {
    /// Coalesce INSERTs. Default `false`.
    pub enabled: bool,
    /// Schema-qualified permanent tables whose INSERTs may be coalesced
    /// (`"public.events"`). Required when enabled.
    pub tables: Vec<String>,
    /// Most rows one combined INSERT carries. Must be >= 2.
    pub max_rows: usize,
    /// Longest a statement waits for others to join its batch (ms). Must be >= 1.
    pub max_wait_ms: u64,
    /// Most bytes of `VALUES` text one combined INSERT carries. Must be >= 1.
    pub max_bytes: usize,
}

impl Default for BatchToml {
    fn default() -> Self {
        Self {
            enabled: false,
            tables: Vec::new(),
            max_rows: 1000,
            max_wait_ms: 2,
            max_bytes: 1024 * 1024,
        }
    }
}

impl BatchToml {
    /// The configured tables, parsed.
    pub fn table_names(&self) -> Result<Vec<crate::batch::TableName>> {
        self.tables
            .iter()
            .map(|t| {
                crate::batch::TableName::parse(t)
                    .map_err(|e| ProxyError::Config(format!("batch.tables: {e}")))
            })
            .collect()
    }

    fn validate(&self) -> Result<()> {
        self.table_names()?;
        if self.enabled && self.tables.is_empty() {
            return Err(ProxyError::Config(
                "batch.enabled = true needs batch.tables: the schema-qualified tables whose \
                 INSERTs may be coalesced"
                    .to_string(),
            ));
        }
        if self.max_rows < 2 {
            return Err(ProxyError::Config(
                "batch.max_rows must be >= 2".to_string(),
            ));
        }
        if self.max_wait_ms == 0 || self.max_wait_ms > MAX_LIMIT_SECS * 1000 {
            return Err(ProxyError::Config(format!(
                "batch.max_wait_ms must be between 1 and {}",
                MAX_LIMIT_SECS * 1000
            )));
        }
        if self.max_bytes == 0 {
            return Err(ProxyError::Config(
                "batch.max_bytes must be >= 1".to_string(),
            ));
        }
        Ok(())
    }

    /// Resolve to [`crate::batch::CoalesceConfig`].
    pub fn to_coalesce_config(&self) -> Result<crate::batch::CoalesceConfig> {
        Ok(crate::batch::CoalesceConfig {
            enabled: self.enabled,
            tables: self.table_names()?,
            max_rows: self.max_rows,
            max_wait: Duration::from_millis(self.max_wait_ms),
            max_bytes: self.max_bytes,
        })
    }
}

/// `[admin.db_vitals]` — on-demand underlying database vitals probing (`GET /api/db/vitals`).
///
/// Passive: opens zero backend connections unless `GET /api/db/vitals` is polled.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct DbVitalsToml {
    /// Enable on-demand `GET /api/db/vitals` probing. Default `true`.
    pub enabled: bool,
    /// Minimum TTL (milliseconds) for cached backend vitals snapshots so
    /// concurrent `heliosdb-proxy top` operators never stampede the database.
    /// Must be >= 100.
    pub cache_ttl_ms: u64,
    /// Per-node connect + query ceiling (milliseconds) for vitals probes.
    /// Must be >= 100.
    pub query_timeout_ms: u64,
    /// Optional PostgreSQL user override (falls back to `[health]`, `[topology]`, etc.).
    pub user: Option<String>,
    /// Optional password override (never serialized back on `/config`).
    #[serde(default, skip_serializing)]
    pub password: Option<String>,
    /// Optional database override (falls back to `[health]`, `[topology]`, etc.).
    pub database: Option<String>,
}

fn default_db_vitals_cache_ttl_ms() -> u64 {
    1000
}

fn default_db_vitals_query_timeout_ms() -> u64 {
    1500
}

impl Default for DbVitalsToml {
    fn default() -> Self {
        Self {
            enabled: true,
            cache_ttl_ms: default_db_vitals_cache_ttl_ms(),
            query_timeout_ms: default_db_vitals_query_timeout_ms(),
            user: None,
            password: None,
            database: None,
        }
    }
}

/// `[admin]` — admin API tunables.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct AdminToml {
    /// Most entries `GET /api/stats` reports in one list (`nodes.items`,
    /// `tenants.items`). A longer list is sorted, cut to this many, and
    /// reports `"truncated": true` with its full length in `count`. Must be
    /// >= 1. Read at startup.
    #[serde(default = "default_admin_stats_max_items")]
    pub stats_max_items: usize,
    /// `[admin.db_vitals]` — on-demand underlying database vitals settings.
    #[serde(default)]
    pub db_vitals: DbVitalsToml,
}

fn default_admin_stats_max_items() -> usize {
    1000
}

impl Default for AdminToml {
    fn default() -> Self {
        Self {
            stats_max_items: default_admin_stats_max_items(),
            db_vitals: DbVitalsToml::default(),
        }
    }
}

/// `[journal]` — recovery-journal retention and durability (TR-07).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JournalToml {
    /// Cap on retained **active** (open) transaction journals across all
    /// sessions; the oldest are evicted at the cap. Prior constant
    /// `max_journals = 50_000`.
    #[serde(default = "default_journal_max_active_transactions")]
    pub max_active_transactions: usize,
    /// Cap on statements journaled per transaction. Beyond it the transaction
    /// is kept but marked incomplete. Prior constant `max_entries = 10_000`.
    #[serde(default = "default_journal_max_entries_per_transaction")]
    pub max_entries_per_transaction: usize,
    /// Cap on bytes (statement text + parameters) journaled per transaction.
    /// Prior constant `max_size = 64 MiB`.
    #[serde(default = "default_journal_max_bytes_per_transaction")]
    pub max_bytes_per_transaction: usize,
    /// Cap on **committed** transactions retained in memory for replay; the
    /// oldest are evicted first.
    #[serde(default = "default_journal_max_committed_transactions")]
    pub max_committed_transactions: usize,
    /// Cap on bytes of committed transactions retained in memory.
    #[serde(default = "default_journal_max_committed_bytes")]
    pub max_committed_bytes: usize,
    /// A single statement longer than this is journaled without its text and
    /// marks its transaction incomplete (bounds per-statement memory on the
    /// capture path).
    #[serde(default = "default_journal_max_statement_bytes")]
    pub max_statement_bytes: usize,
    /// Directory for the durable segment store. Empty (the default) keeps the
    /// journal in process memory only: nothing survives a restart. When set,
    /// every committed transaction is appended to `journal-<seq>.log`
    /// segments there and reloaded at startup.
    #[serde(default)]
    pub dir: String,
    /// Bytes after which the current segment file is closed and a new one
    /// started.
    #[serde(default = "default_journal_segment_bytes")]
    pub segment_bytes: u64,
    /// Total on-disk bytes to retain; the oldest whole segments beyond it are
    /// deleted.
    #[serde(default = "default_journal_retain_bytes")]
    pub retain_bytes: u64,
    /// When appended records reach disk: `"commit"` = `fsync` after every
    /// record, `"interval"` = group `fsync` every `fsync_interval_ms`,
    /// `"none"` = leave it to the OS page cache.
    #[serde(default = "default_journal_fsync")]
    pub fsync: String,
    /// Group-`fsync` period for `fsync = "interval"`.
    #[serde(default = "default_journal_fsync_interval_ms")]
    pub fsync_interval_ms: u64,
    /// Bounded queue between the data path and the segment writer. A full
    /// queue never stalls a client: the record is dropped, counted
    /// (`coverage.dropped_transactions`) and logged.
    #[serde(default = "default_journal_writer_queue")]
    pub writer_queue: usize,
}

fn default_journal_max_active_transactions() -> usize {
    50_000
}
fn default_journal_max_entries_per_transaction() -> usize {
    10_000
}
fn default_journal_max_bytes_per_transaction() -> usize {
    64 * 1024 * 1024
}
fn default_journal_max_committed_transactions() -> usize {
    50_000
}
fn default_journal_max_committed_bytes() -> usize {
    256 * 1024 * 1024
}
fn default_journal_max_statement_bytes() -> usize {
    1024 * 1024
}
fn default_journal_segment_bytes() -> u64 {
    64 * 1024 * 1024
}
fn default_journal_retain_bytes() -> u64 {
    1024 * 1024 * 1024
}
fn default_journal_fsync() -> String {
    "interval".to_string()
}
fn default_journal_fsync_interval_ms() -> u64 {
    100
}
fn default_journal_writer_queue() -> usize {
    4096
}

impl Default for JournalToml {
    fn default() -> Self {
        Self {
            max_active_transactions: default_journal_max_active_transactions(),
            max_entries_per_transaction: default_journal_max_entries_per_transaction(),
            max_bytes_per_transaction: default_journal_max_bytes_per_transaction(),
            max_committed_transactions: default_journal_max_committed_transactions(),
            max_committed_bytes: default_journal_max_committed_bytes(),
            max_statement_bytes: default_journal_max_statement_bytes(),
            dir: String::new(),
            segment_bytes: default_journal_segment_bytes(),
            retain_bytes: default_journal_retain_bytes(),
            fsync: default_journal_fsync(),
            fsync_interval_ms: default_journal_fsync_interval_ms(),
            writer_queue: default_journal_writer_queue(),
        }
    }
}

/// Durability policy parsed from `[journal] fsync`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JournalFsync {
    /// `fsync` after every appended record.
    Commit,
    /// Group `fsync` every `fsync_interval_ms`.
    Interval,
    /// Never `fsync` explicitly.
    None,
}

impl JournalToml {
    /// The parsed fsync policy (`validate` guarantees it parses).
    pub fn fsync_policy(&self) -> JournalFsync {
        match self.fsync.trim().to_ascii_lowercase().as_str() {
            "commit" => JournalFsync::Commit,
            "none" => JournalFsync::None,
            _ => JournalFsync::Interval,
        }
    }

    /// `Some(dir)` when a durable segment store is configured.
    pub fn dir(&self) -> Option<&str> {
        let d = self.dir.trim();
        (!d.is_empty()).then_some(d)
    }
}

fn default_drain_timeout_secs() -> u64 {
    60
}

/// Branch-database configuration: the maintenance connection the proxy uses
/// to provision `CREATE DATABASE <branch> TEMPLATE <base>` clones.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BranchConfig {
    #[serde(default)]
    pub enabled: bool,
    #[serde(default = "default_localhost")]
    pub backend_host: String,
    #[serde(default = "default_pg_port")]
    pub backend_port: u16,
    /// A role with CREATEDB privilege.
    #[serde(default = "default_pg_user")]
    pub admin_user: String,
    pub admin_password: Option<String>,
    /// Maintenance database to issue CREATE/DROP DATABASE against (not the
    /// branch itself). Defaults to "postgres".
    #[serde(default = "default_admin_db")]
    pub admin_database: String,
    /// Default template database to branch from when a request omits `base`.
    #[serde(default = "default_admin_db")]
    pub base_database: String,
    /// Default parent branch name on HeliosDB-Nano when creating a branch without
    /// specifying an explicit parent branch. Defaults to `"main"`.
    #[serde(default = "default_base_branch")]
    pub base_branch: String,
    /// Let a `/*helios:branch=<name>*/` routing hint or a route plugin's
    /// `branch` answer move a session to a branch database before its
    /// statement runs (see `route_mode`); `branch=` with no name moves it
    /// back. Off: such a statement is refused (42000) rather than run on the
    /// session's own database.
    #[serde(default)]
    pub route_enabled: bool,
    /// How a branch name becomes the database a session connects to:
    /// `"database"` (PostgreSQL: a database of that name, as `/api/branch`
    /// provisions them) or `"nano"` (HeliosDB-Nano: `<base>@<name>`).
    #[serde(default)]
    pub route_mode: BranchRouteMode,
    /// Branch names a session may be moved to; empty: any valid name
    /// (letters, digits and `_`, not starting with a digit, at most 63).
    /// It also names databases the MCP branch tools may use and drop although
    /// the proxy did not create them.
    #[serde(default)]
    pub route_allow: Vec<String>,
}

/// How [`BranchConfig::route_mode`] names a branch's database.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum BranchRouteMode {
    /// The branch is a database of its own name (PostgreSQL).
    #[default]
    Database,
    /// The branch is `<base>@<name>` on the base database (HeliosDB-Nano).
    Nano,
}

impl Default for BranchConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            backend_host: default_localhost(),
            backend_port: default_pg_port(),
            admin_user: default_pg_user(),
            admin_password: None,
            admin_database: default_admin_db(),
            base_database: default_admin_db(),
            base_branch: default_base_branch(),
            route_enabled: false,
            route_mode: BranchRouteMode::Database,
            route_allow: Vec::new(),
        }
    }
}

fn default_admin_db() -> String {
    "postgres".to_string()
}

fn default_base_branch() -> String {
    "main".to_string()
}

/// Traffic-mirror configuration: replay a sampled share of live (simple-query)
/// writes to a secondary backend, asynchronously and off the client hot path.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MirrorConfig {
    #[serde(default)]
    pub enabled: bool,
    /// Fraction of eligible statements to mirror, 0.0..=1.0.
    #[serde(default = "default_sample_rate")]
    pub sample_rate: f64,
    /// Mirror only write/DDL statements (default). When false, all simple
    /// queries are mirrored.
    #[serde(default = "default_true_bool")]
    pub writes_only: bool,
    /// Bounded queue depth; when full, statements are dropped (and counted)
    /// rather than blocking the client path.
    #[serde(default = "default_mirror_queue")]
    pub queue_size: usize,
    #[serde(default = "default_localhost")]
    pub backend_host: String,
    #[serde(default = "default_pg_port")]
    pub backend_port: u16,
    #[serde(default = "default_pg_user")]
    pub backend_user: String,
    pub backend_password: Option<String>,
    pub backend_database: Option<String>,
    /// Source (primary) connection used by `POST /api/migration/snapshot` to
    /// read existing data when bootstrapping the secondary. Defaults mirror
    /// the listener-side backend; set explicitly for a snapshot.
    #[serde(default = "default_localhost")]
    pub source_host: String,
    #[serde(default = "default_pg_port")]
    pub source_port: u16,
    #[serde(default = "default_pg_user")]
    pub source_user: String,
    pub source_password: Option<String>,
    pub source_database: Option<String>,
}

impl Default for MirrorConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            sample_rate: 1.0,
            writes_only: true,
            queue_size: 10_000,
            backend_host: default_localhost(),
            backend_port: default_pg_port(),
            backend_user: default_pg_user(),
            backend_password: None,
            backend_database: None,
            source_host: default_localhost(),
            source_port: default_pg_port(),
            source_user: default_pg_user(),
            source_password: None,
            source_database: None,
        }
    }
}

fn default_sample_rate() -> f64 {
    1.0
}
fn default_mirror_queue() -> usize {
    10_000
}

/// HTTP SQL gateway configuration. A Neon-`@neondatabase/serverless`-style
/// `POST /sql` endpoint that runs one statement over the backend PG-wire
/// client and returns `{ command, rowCount, rows, fields }`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HttpGatewayConfig {
    #[serde(default)]
    pub enabled: bool,
    #[serde(default = "default_http_gw_listen")]
    pub listen_address: String,
    #[serde(default = "default_localhost")]
    pub backend_host: String,
    #[serde(default = "default_pg_port")]
    pub backend_port: u16,
    #[serde(default = "default_pg_user")]
    pub backend_user: String,
    pub backend_password: Option<String>,
    pub backend_database: Option<String>,
    /// Optional Bearer token required on requests.
    #[serde(default)]
    pub auth_token: Option<String>,
    /// Authenticate requests through `[auth]` (`jwt`, `oauth`, `api_key`, or
    /// `ldap`) instead of a static `auth_token`. Default `false`.
    #[serde(default)]
    pub use_proxy_auth: bool,
    /// Explicit opt-in to bind a non-loopback `listen_address` without
    /// `auth_token` or `use_proxy_auth` configured. Default `false`.
    #[serde(default)]
    pub allow_insecure: bool,
    /// Per-request backend execution timeout, milliseconds. Was a hardcoded
    /// 30 s; must be > 0.
    #[serde(default = "default_gateway_query_timeout_ms")]
    pub query_timeout_ms: u64,
    /// Maximum `/sql` requests admitted concurrently; beyond this the
    /// gateway answers `503 Service Unavailable` with a `Retry-After` header
    /// instead of queuing indefinitely. Must be > 0.
    #[serde(default = "default_gateway_max_concurrent_requests")]
    pub max_concurrent_requests: usize,
    /// `[multi_tenancy]` on this gateway (H-06): the request header that names
    /// the tenant (e.g. `X-Helios-Tenant`). Each request must carry a known
    /// tenant in it (403 otherwise) and its statements get that tenant's row
    /// filter, like a PG-wire session. Trusted as sent: put the gateway behind
    /// a front end that authenticates the caller and sets the header. Empty
    /// (default) = no per-request tenant, which `[multi_tenancy]` refuses under
    /// `strict_config` (warns otherwise).
    #[serde(default)]
    pub tenant_header: String,
    /// Most rows a `/sql` result carries. A result past it is refused with
    /// HTTP 413 (the Neon-compatible response has no truncation field), not
    /// truncated. Must be >= 1 and <= [`MCP_MAX_RESULT_ROWS_CEILING`].
    #[serde(default = "default_gateway_max_result_rows")]
    pub max_result_rows: usize,
    /// Most cell bytes (the text bytes of the stored values; NULL counts 0) a
    /// `/sql` result carries; past it the result is refused (HTTP 413). Must be
    /// >= 1 and <= [`MCP_MAX_RESULT_BYTES_CEILING`].
    #[serde(default = "default_gateway_max_result_bytes")]
    pub max_result_bytes: usize,
    /// Serve repeated `/sql` reads from the shared `[cache]` result cache
    /// (needs `[cache] enabled`, and a backend whose writes this proxy sees),
    /// each response carrying `X-Helios-Cache: hit|miss|bypass`. Default
    /// `true`; `false` keeps the gateway off the cache.
    #[serde(default = "default_true_bool")]
    pub cache_enabled: bool,
    /// Wrap incoming HTTP connections with the `[tls]` server certificate
    /// (`[tls] enabled = true`). Default `false`.
    #[serde(default)]
    pub use_proxy_tls: bool,
    /// Enforce `[[hba]]` rules against the HTTP client IP, effective user, and
    /// target database when `[[hba]]` is configured. Default `true`.
    #[serde(default = "default_true")]
    pub enforce_hba: bool,
}

impl Default for HttpGatewayConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            listen_address: default_http_gw_listen(),
            backend_host: default_localhost(),
            backend_port: default_pg_port(),
            backend_user: default_pg_user(),
            backend_password: None,
            backend_database: None,
            auth_token: None,
            use_proxy_auth: false,
            allow_insecure: false,
            query_timeout_ms: default_gateway_query_timeout_ms(),
            max_concurrent_requests: default_gateway_max_concurrent_requests(),
            tenant_header: String::new(),
            max_result_rows: default_gateway_max_result_rows(),
            max_result_bytes: default_gateway_max_result_bytes(),
            cache_enabled: true,
            use_proxy_tls: false,
            enforce_hba: true,
        }
    }
}

/// Default `[http_gateway]` / `[graphql_gateway]` `max_result_rows`: rows a
/// result carries before it is refused.
pub(crate) fn default_gateway_max_result_rows() -> usize {
    10_000
}

/// Default `[http_gateway]` / `[graphql_gateway]` `max_result_bytes`: 16 MiB of
/// cell bytes per result.
pub(crate) fn default_gateway_max_result_bytes() -> usize {
    16 * 1024 * 1024
}

fn default_http_gw_listen() -> String {
    "127.0.0.1:9093".to_string()
}

/// MCP agent-gateway configuration. When enabled, the proxy exposes a native
/// MCP server so AI agents call `query`/`list_tables`/`explain` tools instead
/// of opening raw SQL connections — each call gated by the gateway's policy
/// (read-only by default) and logged.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct McpConfig {
    #[serde(default)]
    pub enabled: bool,
    /// HTTP listen address for the MCP JSON-RPC endpoint.
    #[serde(default = "default_mcp_listen")]
    pub listen_address: String,
    /// Backend the gateway runs tool SQL against.
    #[serde(default = "default_localhost")]
    pub backend_host: String,
    #[serde(default = "default_pg_port")]
    pub backend_port: u16,
    #[serde(default = "default_pg_user")]
    pub backend_user: String,
    pub backend_password: Option<String>,
    pub backend_database: Option<String>,
    /// When true (default), the gateway refuses write/DDL statements — agents
    /// get a read-only database surface.
    #[serde(default = "default_true_bool")]
    pub read_only: bool,
    /// Name of an `[[agent_contracts]]` entry to enforce on every tool call
    /// (scoped grants + repair hints). None = only the `read_only` guardrail.
    #[serde(default)]
    pub contract: Option<String>,
    /// Bearer token required on every MCP request. When set, a request without
    /// `Authorization: Bearer <token>` is rejected. Absent (default) = open, so
    /// set this for any non-loopback deployment — like the HTTP/GraphQL
    /// gateways, MCP exposes SQL and must not be anonymous off localhost.
    /// Its holders are the principal [`MCP_DEFAULT_PRINCIPAL`]; give each
    /// agent its own token with [`Self::principals`] instead.
    #[serde(default)]
    pub auth_token: Option<String>,
    /// Per-agent principals (`[[mcp.principals]]`, Sprinter 20bcc218385f):
    /// a request's bearer token selects its principal, the unit that, with
    /// the request's tenant, isolates per-agent state (the tool-result
    /// cache). With `auth_token` and no principals every caller is the one
    /// principal `default`, as before; with any token configured a request
    /// whose token matches none is refused (401).
    #[serde(default)]
    pub principals: Vec<McpPrincipal>,
    /// Authenticate requests through `[auth]` (`jwt`, `oauth`, `api_key`, or
    /// `ldap`), setting each request's principal to the verified `user_id` and
    /// connecting to the backend as the mapped role. Default `false`.
    #[serde(default)]
    pub use_proxy_auth: bool,
    /// Explicit opt-in to bind a non-loopback `listen_address` without
    /// `auth_token`, `principals`, or `use_proxy_auth` configured. Default `false`.
    #[serde(default)]
    pub allow_insecure: bool,
    /// Per-request backend execution timeout, milliseconds. Was a hardcoded
    /// 30 s; must be > 0.
    #[serde(default = "default_gateway_query_timeout_ms")]
    pub query_timeout_ms: u64,
    /// Maximum JSON-RPC requests admitted concurrently; beyond this the
    /// gateway answers with a JSON-RPC error (code -32000) instead of
    /// queuing indefinitely. Must be > 0.
    #[serde(default = "default_gateway_max_concurrent_requests")]
    pub max_concurrent_requests: usize,
    /// `[multi_tenancy]` on this gateway (H-06): the request header that names
    /// the tenant (e.g. `X-Helios-Tenant`). Each request must carry a known
    /// tenant in it (403 otherwise) and its statements get that tenant's row
    /// filter, like a PG-wire session. Trusted as sent: put the gateway behind
    /// a front end that authenticates the caller and sets the header. Empty
    /// (default) = no per-request tenant, which `[multi_tenancy]` refuses under
    /// `strict_config` (warns otherwise).
    #[serde(default)]
    pub tenant_header: String,
    /// Most rows a `query` / `list_tables` / `explain` tool result carries back
    /// to the agent. The gateway reads the backend's rows but stops storing them
    /// past this cap, drains the rest of the result so the connection stays in
    /// protocol sync, and marks the tool result `truncated`. Must be >= 1 and
    /// <= [`MCP_MAX_RESULT_ROWS_CEILING`].
    #[serde(default = "default_mcp_max_result_rows")]
    pub max_result_rows: usize,
    /// Most cell bytes (the text bytes of the stored values; NULL counts 0) a
    /// tool result carries back. Enforced while reading, like
    /// `max_result_rows`. Must be >= 1 and <= [`MCP_MAX_RESULT_BYTES_CEILING`].
    #[serde(default = "default_mcp_max_result_bytes")]
    pub max_result_bytes: usize,
    /// The tool-result cache (Sprinter 20bcc218385f): `query` and
    /// `list_tables` results, keyed by owner (principal, tenant), tool and the
    /// final backend SQL, retired by the C-02 write generations and a TTL.
    /// Needs the `query-cache` feature. Default `false`.
    #[serde(default)]
    pub tool_cache_enabled: bool,
    /// Explicitly vouch that skipping a cached read preserves backend effects,
    /// stable values and dependencies (including hidden time/random behavior),
    /// and that every pooled backend context sharing this gateway cache key
    /// is equivalent, including hidden settings and role/catalog generations.
    /// Independent of [cache] and TR trust. Default false; startup only.
    #[serde(default)]
    pub trust_backend_read_effects: bool,
    /// Longest a cached `query` result is served, seconds (1..=86400); a
    /// shorter `[[cache.tables]] ttl_secs` of a table its text names applies.
    #[serde(default = "default_mcp_tool_cache_ttl_secs")]
    pub tool_cache_ttl_secs: u64,
    /// Longest a cached `list_tables` result is served, seconds (0..=86400);
    /// `0` = `list_tables` is not cached.
    #[serde(default = "default_mcp_tool_cache_catalog_ttl_secs")]
    pub tool_cache_catalog_ttl_secs: u64,
    /// Most entries the tool cache holds (>= 1).
    #[serde(default = "default_mcp_tool_cache_max_entries")]
    pub tool_cache_max_entries: usize,
    /// Most bytes (keys and results) the tool cache holds (>= 1).
    #[serde(default = "default_mcp_tool_cache_max_bytes")]
    pub tool_cache_max_bytes: usize,
    /// Most entries one owner (principal, tenant) holds (1..=`tool_cache_max_entries`).
    #[serde(default = "default_mcp_tool_cache_max_entries_per_principal")]
    pub tool_cache_max_entries_per_principal: usize,
    /// Most bytes one owner (principal, tenant) holds (1..=`tool_cache_max_bytes`).
    #[serde(default = "default_mcp_tool_cache_max_bytes_per_principal")]
    pub tool_cache_max_bytes_per_principal: usize,
    /// Largest entry (key and result bytes) stored
    /// (1..=`tool_cache_max_bytes_per_principal`).
    #[serde(default = "default_mcp_tool_cache_max_entry_bytes")]
    pub tool_cache_max_entry_bytes: usize,
    /// Longest final statement whose result is cached, bytes
    /// (1..=[`MCP_TOOL_CACHE_MAX_STATEMENT_BYTES_CEILING`]).
    #[serde(default = "default_mcp_tool_cache_max_statement_bytes")]
    pub tool_cache_max_statement_bytes: usize,
    /// Agent memory tools (Sprinter 20bcc218385f): `memory_put`, `memory_get`,
    /// `memory_list`, `memory_search` and `memory_delete`, backed by rows of
    /// [`Self::memory_table`] on the MCP backend, each owned by the request's
    /// principal and tenant (set by the proxy, never by the agent). Needs at
    /// least one `[[mcp.principals]]` entry: the shared principal `default`
    /// is refused. Default `false`: the tool catalog is unchanged.
    #[serde(default)]
    pub memory_enabled: bool,
    /// The memory table: an unquoted identifier, optionally schema-qualified
    /// (`schema.table`), each part `[A-Za-z_][A-Za-z0-9_]*` and at most 63
    /// bytes. Its DDL is in `docs/configuration.md`.
    #[serde(default = "default_mcp_memory_table")]
    pub memory_table: String,
    /// `true`: create the memory table (`CREATE TABLE IF NOT EXISTS`) at the
    /// first memory call. `false` (default): the gateway checks the table at
    /// startup and refuses to start when the backend says it is missing or
    /// unusable (the error names the DDL); a table it could not check then is
    /// checked again before the first memory call.
    #[serde(default)]
    pub memory_auto_create: bool,
    /// The backend role the memory statements run as (default: `backend_user`).
    /// Give it alone the privileges on `memory_table`: the `query` and
    /// `explain` tools run as `backend_user`, so a shared role can read every
    /// owner's rows through them (`strict_config` refuses a shared role).
    #[serde(default)]
    pub memory_backend_user: Option<String>,
    /// Password of `memory_backend_user` (only with it). Never serialised.
    #[serde(default, skip_serializing)]
    pub memory_backend_password: Option<String>,
    /// Longest memory key, bytes (1..=[`MCP_MEMORY_MAX_KEY_BYTES_CEILING`]).
    #[serde(default = "default_mcp_memory_max_key_bytes")]
    pub memory_max_key_bytes: usize,
    /// Largest memory value, bytes of its compact JSON text
    /// (1..=`max_result_bytes`, and at most the gateway's request body cap).
    #[serde(default = "default_mcp_memory_max_value_bytes")]
    pub memory_max_value_bytes: usize,
    /// Most live entries one owner (principal, tenant) holds; a `memory_put`
    /// of a new key past it is refused
    /// (1..=[`MCP_MEMORY_MAX_ENTRIES_CEILING`]).
    #[serde(default = "default_mcp_memory_max_entries_per_owner")]
    pub memory_max_entries_per_owner: usize,
    /// TTL of a `memory_put` that names none, seconds
    /// (1..=`memory_max_ttl_secs`).
    #[serde(default = "default_mcp_memory_default_ttl_secs")]
    pub memory_default_ttl_secs: u64,
    /// Longest TTL a `memory_put` may ask for, seconds
    /// (1..=[`MCP_MEMORY_MAX_TTL_CEILING_SECS`]).
    #[serde(default = "default_mcp_memory_max_ttl_secs")]
    pub memory_max_ttl_secs: u64,
    /// Most tags one entry carries (0..=[`MCP_MEMORY_MAX_TAGS_CEILING`];
    /// 0 = tags are refused).
    #[serde(default = "default_mcp_memory_max_tags")]
    pub memory_max_tags: usize,
    /// Longest tag, bytes (1..=[`MCP_MEMORY_MAX_KEY_BYTES_CEILING`]).
    #[serde(default = "default_mcp_memory_max_tag_bytes")]
    pub memory_max_tag_bytes: usize,
    /// Most entries one `memory_list` / `memory_search` page returns, and its
    /// default `limit` (1..=[`MCP_MEMORY_LIST_MAX_LIMIT_CEILING`]).
    #[serde(default = "default_mcp_memory_list_max_limit")]
    pub memory_list_max_limit: usize,
    /// Wrap incoming MCP HTTP connections with the `[tls]` server certificate
    /// (`[tls] enabled = true`). Default `false`.
    #[serde(default)]
    pub use_proxy_tls: bool,
    /// Enforce `[[hba]]` rules against the MCP client IP, effective user, and
    /// target database when `[[hba]]` is configured. Default `true`.
    #[serde(default = "default_true")]
    pub enforce_hba: bool,
    /// Expose governed AI branch-sandbox tools (`branch_create`, `branch_list`,
    /// `branch_switch`, `branch_drop`) backed by `[branch]` when permitted by
    /// the caller's `[[agent_contracts]]` (`allow_branch_tools = true`, or when
    /// unbound to a contract). Default `false`.
    #[serde(default)]
    pub branch_tools_enabled: bool,
}

/// Upper bound of `[mcp] memory_max_key_bytes` and `memory_max_tag_bytes`
/// (well inside a PostgreSQL B-tree entry with the owner columns).
pub const MCP_MEMORY_MAX_KEY_BYTES_CEILING: usize = 1024;
/// Upper bound of `[mcp] memory_max_entries_per_owner`.
pub const MCP_MEMORY_MAX_ENTRIES_CEILING: usize = 1_000_000;
/// Upper bound of `[mcp] memory_max_ttl_secs` (ten years).
pub const MCP_MEMORY_MAX_TTL_CEILING_SECS: u64 = 315_360_000;
/// Upper bound of `[mcp] memory_max_tags`.
pub const MCP_MEMORY_MAX_TAGS_CEILING: usize = 256;
/// Upper bound of `[mcp] memory_list_max_limit`.
pub const MCP_MEMORY_LIST_MAX_LIMIT_CEILING: usize = 10_000;
/// Longest part of `[mcp] memory_table` (PostgreSQL's `NAMEDATALEN` - 1).
pub const MCP_MEMORY_TABLE_PART_MAX_LEN: usize = 63;

fn default_mcp_memory_table() -> String {
    "heliosdb_mcp_memory".to_string()
}
fn default_mcp_memory_max_key_bytes() -> usize {
    256
}
/// 64 KiB.
fn default_mcp_memory_max_value_bytes() -> usize {
    64 * 1024
}
fn default_mcp_memory_max_entries_per_owner() -> usize {
    1_000
}
/// Seven days.
fn default_mcp_memory_default_ttl_secs() -> u64 {
    604_800
}
/// Thirty days.
fn default_mcp_memory_max_ttl_secs() -> u64 {
    2_592_000
}
fn default_mcp_memory_max_tags() -> usize {
    16
}
fn default_mcp_memory_max_tag_bytes() -> usize {
    64
}
fn default_mcp_memory_list_max_limit() -> usize {
    100
}

/// Why `[mcp] memory_table` is not an unquoted, optionally schema-qualified
/// identifier, or `None`. The name is written into the memory statements'
/// text (an identifier cannot be a bound parameter), so nothing else passes.
pub fn mcp_memory_table_error(name: &str) -> Option<String> {
    let parts: Vec<&str> = name.split('.').collect();
    if parts.len() > 2 {
        return Some("may name at most a schema and a table (schema.table)".to_string());
    }
    for part in parts {
        let mut bytes = part.bytes();
        let starts_ok = bytes
            .next()
            .is_some_and(|b| b.is_ascii_alphabetic() || b == b'_');
        if !starts_ok
            || part.len() > MCP_MEMORY_TABLE_PART_MAX_LEN
            || !bytes.all(|b| b.is_ascii_alphanumeric() || b == b'_')
        {
            return Some(format!(
                "must be [A-Za-z_][A-Za-z0-9_]* (at most {MCP_MEMORY_TABLE_PART_MAX_LEN} bytes \
                 per part), optionally schema-qualified"
            ));
        }
    }
    None
}

/// Upper bound of `[mcp] tool_cache_ttl_secs` and `tool_cache_catalog_ttl_secs`
/// (one day).
pub const MCP_TOOL_CACHE_MAX_TTL_SECS: u64 = 86_400;
/// Upper bound of `[mcp] tool_cache_max_statement_bytes`: the largest request
/// body the gateway reads.
pub const MCP_TOOL_CACHE_MAX_STATEMENT_BYTES_CEILING: usize = 8 * 1024 * 1024;

fn default_mcp_tool_cache_ttl_secs() -> u64 {
    60
}
fn default_mcp_tool_cache_catalog_ttl_secs() -> u64 {
    30
}
fn default_mcp_tool_cache_max_entries() -> usize {
    10_000
}
/// 64 MiB.
fn default_mcp_tool_cache_max_bytes() -> usize {
    64 * 1024 * 1024
}
fn default_mcp_tool_cache_max_entries_per_principal() -> usize {
    1_000
}
/// 8 MiB.
fn default_mcp_tool_cache_max_bytes_per_principal() -> usize {
    8 * 1024 * 1024
}
/// 1 MiB, the `[cache] max_result_bytes` default.
fn default_mcp_tool_cache_max_entry_bytes() -> usize {
    1024 * 1024
}
/// 16 KiB, the `[cache] semantic_max_statement_bytes` default.
fn default_mcp_tool_cache_max_statement_bytes() -> usize {
    16 * 1024
}

/// The principal of an MCP request authenticated by `[mcp] auth_token`, or
/// of every request when no token is configured. Reserved: no
/// `[[mcp.principals]]` entry may use it.
pub const MCP_DEFAULT_PRINCIPAL: &str = "default";

/// Longest `[[mcp.principals]] id`.
pub const MCP_PRINCIPAL_ID_MAX_LEN: usize = 64;

/// One `[[mcp.principals]]` entry: an agent and the bearer token that
/// identifies it. The token is never serialised (so no config dump can carry
/// it) nor printed by `Debug`, and validation errors name only the id.
#[derive(Clone, Serialize, Deserialize)]
pub struct McpPrincipal {
    /// `[A-Za-z0-9_.-]{1,64}`, unique; [`MCP_DEFAULT_PRINCIPAL`] is reserved.
    pub id: String,
    /// The bearer token; non-empty, unique, and not `[mcp] auth_token`.
    #[serde(default, skip_serializing)]
    pub token: String,
}

impl std::fmt::Debug for McpPrincipal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("McpPrincipal")
            .field("id", &self.id)
            .field("token", &"<redacted>")
            .finish()
    }
}

/// Why a `[[mcp.principals]] id` is invalid, or `None`.
fn mcp_principal_id_error(id: &str) -> Option<String> {
    if id.is_empty() || id.len() > MCP_PRINCIPAL_ID_MAX_LEN {
        return Some(format!(
            "must be 1 to {MCP_PRINCIPAL_ID_MAX_LEN} characters"
        ));
    }
    if !id
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'.' | b'-'))
    {
        return Some("may hold only A-Z, a-z, 0-9, '_', '.' and '-'".to_string());
    }
    if id == MCP_DEFAULT_PRINCIPAL {
        return Some(format!(
            "{MCP_DEFAULT_PRINCIPAL:?} is reserved for [mcp] auth_token"
        ));
    }
    None
}

impl McpConfig {
    /// Whether the tool cache runs under its explicit backend execution contract.
    pub fn tool_cache_on(&self) -> bool {
        self.enabled && self.tool_cache_enabled && self.trust_backend_read_effects
    }

    /// Whether the memory tools run: `[mcp]` and `memory_enabled`.
    pub fn memory_on(&self) -> bool {
        self.enabled && self.memory_enabled
    }

    /// The backend role the memory statements run as.
    pub fn memory_user(&self) -> &str {
        self.memory_backend_user
            .as_deref()
            .unwrap_or(&self.backend_user)
    }

    /// The password of [`Self::memory_user`].
    pub fn memory_password(&self) -> Option<&str> {
        match &self.memory_backend_user {
            Some(_) => self.memory_backend_password.as_deref(),
            None => self.backend_password.as_deref(),
        }
    }

    /// Whether the memory statements run as the role the `query` and
    /// `explain` tools use, which can then read every owner's rows.
    pub fn memory_shares_query_role(&self) -> bool {
        self.memory_user() == self.backend_user
    }

    /// The `memory_*` bounds and the table name, each named in its error.
    /// Checked on every build, like the tool-cache bounds; the rules that
    /// need the memory tools on are in [`ProxyConfig::validate`].
    fn validate_memory(&self) -> Result<()> {
        if let Some(why) = mcp_memory_table_error(&self.memory_table) {
            return Err(ProxyError::Config(format!(
                "mcp.memory_table {:?} {why}",
                self.memory_table
            )));
        }
        if self.memory_backend_user.is_none() && self.memory_backend_password.is_some() {
            return Err(ProxyError::Config(
                "mcp.memory_backend_password is set without mcp.memory_backend_user: \
                 the memory statements would use backend_password"
                    .to_string(),
            ));
        }
        if self
            .memory_backend_user
            .as_deref()
            .is_some_and(|u| u.trim().is_empty())
        {
            return Err(ProxyError::Config(
                "mcp.memory_backend_user must be non-empty (omit it to use backend_user)"
                    .to_string(),
            ));
        }
        let range = |name: &str, value: u64, min: u64, max: u64| -> Result<()> {
            if (min..=max).contains(&value) {
                Ok(())
            } else {
                Err(ProxyError::Config(format!(
                    "mcp.{name} must be between {min} and {max} (got {value})"
                )))
            }
        };
        range(
            "memory_max_key_bytes",
            self.memory_max_key_bytes as u64,
            1,
            MCP_MEMORY_MAX_KEY_BYTES_CEILING as u64,
        )?;
        range(
            "memory_max_value_bytes",
            self.memory_max_value_bytes as u64,
            1,
            self.max_result_bytes
                .min(crate::http_util::MAX_HTTP_BODY_BYTES) as u64,
        )?;
        range(
            "memory_max_entries_per_owner",
            self.memory_max_entries_per_owner as u64,
            1,
            MCP_MEMORY_MAX_ENTRIES_CEILING as u64,
        )?;
        range(
            "memory_max_ttl_secs",
            self.memory_max_ttl_secs,
            1,
            MCP_MEMORY_MAX_TTL_CEILING_SECS,
        )?;
        range(
            "memory_default_ttl_secs",
            self.memory_default_ttl_secs,
            1,
            self.memory_max_ttl_secs,
        )?;
        range(
            "memory_max_tags",
            self.memory_max_tags as u64,
            0,
            MCP_MEMORY_MAX_TAGS_CEILING as u64,
        )?;
        range(
            "memory_max_tag_bytes",
            self.memory_max_tag_bytes as u64,
            1,
            MCP_MEMORY_MAX_KEY_BYTES_CEILING as u64,
        )?;
        range(
            "memory_list_max_limit",
            self.memory_list_max_limit as u64,
            1,
            MCP_MEMORY_LIST_MAX_LIMIT_CEILING as u64,
        )
    }

    /// The `tool_cache_*` bounds, each named in its error. Checked on every
    /// build, like the result caps.
    fn validate_tool_cache(&self) -> Result<()> {
        let range = |name: &str, value: u64, min: u64, max: u64| -> Result<()> {
            if (min..=max).contains(&value) {
                Ok(())
            } else {
                Err(ProxyError::Config(format!(
                    "mcp.{name} must be between {min} and {max} (got {value})"
                )))
            }
        };
        range(
            "tool_cache_ttl_secs",
            self.tool_cache_ttl_secs,
            1,
            MCP_TOOL_CACHE_MAX_TTL_SECS,
        )?;
        range(
            "tool_cache_catalog_ttl_secs",
            self.tool_cache_catalog_ttl_secs,
            0,
            MCP_TOOL_CACHE_MAX_TTL_SECS,
        )?;
        range(
            "tool_cache_max_entries",
            self.tool_cache_max_entries as u64,
            1,
            u64::MAX,
        )?;
        range(
            "tool_cache_max_bytes",
            self.tool_cache_max_bytes as u64,
            1,
            u64::MAX,
        )?;
        range(
            "tool_cache_max_entries_per_principal",
            self.tool_cache_max_entries_per_principal as u64,
            1,
            self.tool_cache_max_entries as u64,
        )?;
        range(
            "tool_cache_max_bytes_per_principal",
            self.tool_cache_max_bytes_per_principal as u64,
            1,
            self.tool_cache_max_bytes as u64,
        )?;
        range(
            "tool_cache_max_entry_bytes",
            self.tool_cache_max_entry_bytes as u64,
            1,
            self.tool_cache_max_bytes_per_principal as u64,
        )?;
        range(
            "tool_cache_max_statement_bytes",
            self.tool_cache_max_statement_bytes as u64,
            1,
            MCP_TOOL_CACHE_MAX_STATEMENT_BYTES_CEILING as u64,
        )
    }

    /// `[[mcp.principals]]`: ids well-formed and unique, tokens non-empty,
    /// unique and distinct from `auth_token`. Errors name the entry by id
    /// (or position), never a token.
    fn validate_principals(&self) -> Result<()> {
        let mut ids = std::collections::HashSet::new();
        let mut tokens = std::collections::HashSet::new();
        for (i, p) in self.principals.iter().enumerate() {
            if let Some(why) = mcp_principal_id_error(&p.id) {
                return Err(ProxyError::Config(format!("mcp.principals[{i}].id {why}")));
            }
            if !ids.insert(p.id.as_str()) {
                return Err(ProxyError::Config(format!(
                    "mcp.principals[{i}].id {:?} is used by an earlier entry",
                    p.id
                )));
            }
            if p.token.is_empty() {
                return Err(ProxyError::Config(format!(
                    "mcp.principals[{i}].token (id {:?}) must be non-empty",
                    p.id
                )));
            }
            if !tokens.insert(p.token.as_str()) || self.auth_token.as_deref() == Some(&p.token) {
                return Err(ProxyError::Config(format!(
                    "mcp.principals[{i}].token (id {:?}) is the token of another principal \
                     or [mcp] auth_token: each token must name one principal",
                    p.id
                )));
            }
        }
        Ok(())
    }
}

/// Upper bound accepted for `[mcp] max_result_rows`.
pub const MCP_MAX_RESULT_ROWS_CEILING: usize = 1_000_000;
/// Upper bound accepted for `[mcp] max_result_bytes` (1 GiB).
pub const MCP_MAX_RESULT_BYTES_CEILING: usize = 1024 * 1024 * 1024;

impl Default for McpConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            listen_address: default_mcp_listen(),
            backend_host: default_localhost(),
            backend_port: default_pg_port(),
            backend_user: default_pg_user(),
            backend_password: None,
            backend_database: None,
            read_only: true,
            contract: None,
            auth_token: None,
            principals: Vec::new(),
            use_proxy_auth: false,
            allow_insecure: false,
            query_timeout_ms: default_gateway_query_timeout_ms(),
            max_concurrent_requests: default_gateway_max_concurrent_requests(),
            tenant_header: String::new(),
            max_result_rows: default_mcp_max_result_rows(),
            max_result_bytes: default_mcp_max_result_bytes(),
            tool_cache_enabled: false,
            trust_backend_read_effects: false,
            tool_cache_ttl_secs: default_mcp_tool_cache_ttl_secs(),
            tool_cache_catalog_ttl_secs: default_mcp_tool_cache_catalog_ttl_secs(),
            tool_cache_max_entries: default_mcp_tool_cache_max_entries(),
            tool_cache_max_bytes: default_mcp_tool_cache_max_bytes(),
            tool_cache_max_entries_per_principal: default_mcp_tool_cache_max_entries_per_principal(
            ),
            tool_cache_max_bytes_per_principal: default_mcp_tool_cache_max_bytes_per_principal(),
            tool_cache_max_entry_bytes: default_mcp_tool_cache_max_entry_bytes(),
            tool_cache_max_statement_bytes: default_mcp_tool_cache_max_statement_bytes(),
            memory_enabled: false,
            memory_table: default_mcp_memory_table(),
            memory_auto_create: false,
            memory_backend_user: None,
            memory_backend_password: None,
            memory_max_key_bytes: default_mcp_memory_max_key_bytes(),
            memory_max_value_bytes: default_mcp_memory_max_value_bytes(),
            memory_max_entries_per_owner: default_mcp_memory_max_entries_per_owner(),
            memory_default_ttl_secs: default_mcp_memory_default_ttl_secs(),
            memory_max_ttl_secs: default_mcp_memory_max_ttl_secs(),
            memory_max_tags: default_mcp_memory_max_tags(),
            memory_max_tag_bytes: default_mcp_memory_max_tag_bytes(),
            memory_list_max_limit: default_mcp_memory_list_max_limit(),
            use_proxy_tls: false,
            enforce_hba: true,
            branch_tools_enabled: false,
        }
    }
}

/// Default `[mcp] max_result_rows`: rows a tool result carries before the
/// result is truncated.
fn default_mcp_max_result_rows() -> usize {
    10_000
}
/// Default `[mcp] max_result_bytes`: 16 MiB of cell bytes per tool result.
fn default_mcp_max_result_bytes() -> usize {
    16 * 1024 * 1024
}

fn default_mcp_listen() -> String {
    "127.0.0.1:9092".to_string()
}
fn default_localhost() -> String {
    "127.0.0.1".to_string()
}
fn default_pg_port() -> u16 {
    5432
}
fn default_pg_user() -> String {
    "postgres".to_string()
}
fn default_true_bool() -> bool {
    true
}
/// Shared default for the three request gateways' `query_timeout_ms` (H-06):
/// the per-request backend execution timeout, previously a hardcoded 30 s
/// `Duration` in each gateway's `BackendConfig` construction
/// (`graphql_gateway.rs`, `mcp.rs`, `http_gateway.rs`). Same value, now a
/// tunable knob.
fn default_gateway_query_timeout_ms() -> u64 {
    30_000
}
/// Shared default for the three request gateways' `max_concurrent_requests`
/// (H-06): the number of in-flight requests admitted before the gateway
/// starts rejecting with 503 + `Retry-After` (a JSON-RPC error for MCP).
/// Generous relative to the gateways' expected load (they proxy one SQL
/// statement per request, not a whole client session) while still bounding
/// worst-case backend fan-out from a single gateway listener.
fn default_gateway_max_concurrent_requests() -> usize {
    64
}

/// Client-side authentication configuration (`[auth]`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct AuthConfig {
    /// `passthrough` (default) relays client auth to the backend; `scram`
    /// terminates SCRAM-SHA-256 at the proxy; `jwt`, `oauth`, `api_key`,
    /// `ldap`, and `cert` terminate zero-trust identity auth at the proxy.
    pub mode: AuthMode,
    /// Path to a pgbouncer-style user list (`user:secret`). Required for
    /// `scram` and all identity modes (stores backend role passwords).
    pub auth_file: Option<String>,
    /// Require client TLS before accepting credentials (`jwt`, `oauth`,
    /// `api_key`, `ldap`). Default `true`.
    pub require_tls: bool,
    /// Allow `CleartextPassword` over plaintext TCP **only** when the peer IP
    /// is a loopback address (`127.0.0.0/8` or `::1`), while still requiring
    /// TLS for non-loopback peers. Default `false`.
    pub allow_loopback_plaintext: bool,
    /// Largest `PasswordMessage` payload accepted, in bytes. Default `16384`.
    pub max_credential_bytes: usize,
    /// Timeout for JWKS, RFC 7662 introspection, and LDAP round-trips (ms).
    /// Default `5000`.
    pub provider_timeout_ms: u64,
    /// Maximum HTTP response body accepted from JWKS or OAuth endpoints.
    /// Default `1048576` (1 MiB).
    pub provider_max_response_bytes: usize,
    /// TTL of verified JWT/OAuth/LDAP digest cache entries (seconds). `0` disables.
    pub cache_ttl_secs: u64,
    /// Maximum entries in the verified credential digest cache. `0` disables.
    pub cache_max_entries: usize,
    /// Ordered `[[auth.role_map]]` rules mapping identities to backend roles.
    pub role_map: Vec<RoleMapRule>,
    /// Fallback backend role when no `role_map` rule matches (`mapped`) or no
    /// rule matches (`requested`).
    pub default_role: Option<String>,
    /// `mapped` (default) uses the first matching rule's role; `requested`
    /// allows the startup `user` when granted by matching rules.
    pub role_selection: RoleSelection,
    /// Claim / LDAP attribute read into `Identity::tenant_id` (`jwt`, `oauth`, `ldap`).
    pub tenant_claim: Option<String>,
    /// `off` (default), `verify` (checks startup tenant == credential tenant),
    /// or `from_claim` (pins session tenant directly from the credential).
    pub tenant_binding: TenantBinding,
    /// `[auth.jwt]` settings when `mode = "jwt"`.
    pub jwt: Option<AuthJwtToml>,
    /// `[auth.oauth]` settings when `mode = "oauth"`.
    pub oauth: Option<AuthOAuthToml>,
    /// `[auth.api_keys]` settings when `mode = "api_key"`.
    pub api_keys: Option<AuthApiKeysToml>,
    /// `[auth.ldap]` settings when `mode = "ldap"`.
    pub ldap: Option<AuthLdapToml>,
    /// `[auth.cert]` settings when `mode = "cert"`.
    pub cert: Option<AuthCertToml>,
}

impl Default for AuthConfig {
    fn default() -> Self {
        Self {
            mode: AuthMode::Passthrough,
            auth_file: None,
            require_tls: true,
            allow_loopback_plaintext: false,
            max_credential_bytes: 16 * 1024,
            provider_timeout_ms: 5_000,
            provider_max_response_bytes: 1024 * 1024,
            cache_ttl_secs: 60,
            cache_max_entries: 10_000,
            role_map: Vec::new(),
            default_role: None,
            role_selection: RoleSelection::Mapped,
            tenant_claim: None,
            tenant_binding: TenantBinding::Off,
            jwt: None,
            oauth: None,
            api_keys: None,
            ldap: None,
            cert: None,
        }
    }
}

/// Proxy client-authentication mode.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum AuthMode {
    /// Relay the client's auth exchange straight to the backend.
    #[default]
    Passthrough,
    /// Terminate SCRAM-SHA-256 at the proxy against `auth_file`.
    Scram,
    /// Verify JWS-signed JWT bearer tokens.
    Jwt,
    /// Verify OAuth 2.0 access tokens via RFC 7662 introspection.
    Oauth,
    /// Verify SHA-256 API keys from `[auth.api_keys] file`.
    ApiKey,
    /// Verify credentials via LDAP search-then-bind.
    Ldap,
    /// Verify mTLS client X.509 leaf certificate identity (`CN`, `SAN` email/DNS).
    Cert,
}

impl AuthMode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Passthrough => "passthrough",
            Self::Scram => "scram",
            Self::Jwt => "jwt",
            Self::Oauth => "oauth",
            Self::ApiKey => "api_key",
            Self::Ldap => "ldap",
            Self::Cert => "cert",
        }
    }

    /// True for `jwt`, `oauth`, `api_key`, `ldap`, and `cert`.
    pub fn is_identity(self) -> bool {
        matches!(
            self,
            Self::Jwt | Self::Oauth | Self::ApiKey | Self::Ldap | Self::Cert
        )
    }

    /// True for modes that accept a secret credential (`jwt`, `oauth`, `api_key`, `ldap`).
    pub fn reads_credential(self) -> bool {
        matches!(self, Self::Jwt | Self::Oauth | Self::ApiKey | Self::Ldap)
    }

    /// True when the required cargo feature is compiled into this binary.
    pub fn compiled(self) -> bool {
        match self {
            Self::Passthrough | Self::Scram => true,
            Self::Jwt | Self::Oauth | Self::ApiKey | Self::Cert => cfg!(feature = "auth-proxy"),
            Self::Ldap => cfg!(feature = "ldap-auth"),
        }
    }

    /// Cargo feature required by this mode (`None` for core modes).
    pub fn required_feature(self) -> Option<&'static str> {
        match self {
            Self::Passthrough | Self::Scram => None,
            Self::Jwt | Self::Oauth | Self::ApiKey | Self::Cert => Some("auth-proxy"),
            Self::Ldap => Some("ldap-auth"),
        }
    }
}

/// How the backend PostgreSQL role is chosen after identity verification.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum RoleSelection {
    #[default]
    Mapped,
    Requested,
}

/// How `[auth]` binds a verified principal's tenant to `[multi_tenancy]`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum TenantBinding {
    #[default]
    Off,
    Verify,
    FromClaim,
}

/// Leaf X.509 certificate attribute used as `user_id` when `[auth] mode = "cert"`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum CertIdentity {
    #[default]
    Cn,
    SanEmail,
    SanDns,
}

impl CertIdentity {
    pub fn describe(self) -> &'static str {
        match self {
            Self::Cn => "subject CommonName (CN)",
            Self::SanEmail => "SubjectAltName rfc822Name (email)",
            Self::SanDns => "SubjectAltName dNSName",
        }
    }
}

/// One `[[auth.role_map]]` rule: all configured predicates are ANDed.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct RoleMapRule {
    pub role: String,
    pub group: Option<String>,
    pub claim: Option<String>,
    pub value: Option<String>,
    pub scope: Option<String>,
    pub email_domain: Option<String>,
    pub tenant: Option<String>,
    pub user: Option<String>,
}

/// `[auth.jwt]` settings.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct AuthJwtToml {
    pub issuers: Vec<String>,
    pub audience: Option<String>,
    pub algorithms: Vec<String>,
    pub jwks_url: Option<String>,
    pub jwks_file: Option<String>,
    pub hs256_secret_file: Option<String>,
    pub jwks_refresh_secs: u64,
    pub jwks_min_refresh_secs: u64,
    pub clock_skew_secs: u64,
    pub max_age_secs: u64,
    pub user_claim: String,
    pub roles_claim: String,
    pub groups_claim: String,
    pub ca_path: Option<String>,
}

impl Default for AuthJwtToml {
    fn default() -> Self {
        Self {
            issuers: Vec::new(),
            audience: None,
            algorithms: Vec::new(),
            jwks_url: None,
            jwks_file: None,
            hs256_secret_file: None,
            jwks_refresh_secs: 3600,
            jwks_min_refresh_secs: 60,
            clock_skew_secs: 60,
            max_age_secs: 0,
            user_claim: "sub".to_string(),
            roles_claim: "roles".to_string(),
            groups_claim: "groups".to_string(),
            ca_path: None,
        }
    }
}

/// `[auth.oauth]` settings.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct AuthOAuthToml {
    pub introspection_url: String,
    pub client_id: String,
    pub client_secret_file: Option<String>,
    pub issuer: Option<String>,
    pub audience: Option<String>,
    pub required_scopes: Vec<String>,
    pub ca_path: Option<String>,
}

/// `[auth.api_keys]` settings.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct AuthApiKeysToml {
    pub file: String,
}

/// `[auth.ldap]` settings.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct AuthLdapToml {
    pub server_url: String,
    pub bind_dn: Option<String>,
    pub bind_password_file: Option<String>,
    pub user_search_base: String,
    pub user_filter: String,
    pub group_attribute: String,
    pub starttls: bool,
    pub ca_path: Option<String>,
}

impl Default for AuthLdapToml {
    fn default() -> Self {
        Self {
            server_url: String::new(),
            bind_dn: None,
            bind_password_file: None,
            user_search_base: String::new(),
            user_filter: "(uid={0})".to_string(),
            group_attribute: "memberOf".to_string(),
            starttls: false,
            ca_path: None,
        }
    }
}

/// `[auth.cert]` settings.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct AuthCertToml {
    pub identity: CertIdentity,
}

fn url_host_is_loopback(url: &str) -> bool {
    let rest = url.split_once("://").map_or(url, |(_, rest)| rest);
    let authority = rest.split(['/', '?']).next().unwrap_or("");
    let host = match authority.strip_prefix('[') {
        Some(v6) => v6.split(']').next().unwrap_or(""),
        None => authority.rsplit_once(':').map_or(authority, |(h, _)| h),
    };
    host.eq_ignore_ascii_case("localhost")
        || host
            .parse::<std::net::IpAddr>()
            .is_ok_and(|ip| ip.is_loopback())
}

const JWT_ALGORITHMS: &[&str] = &[
    "HS256", "HS384", "HS512", "RS256", "RS384", "RS512", "PS256", "PS384", "PS512", "ES256",
    "ES384", "EdDSA",
];

fn provider_url_error(key: &str, url: &str) -> Option<String> {
    if url.starts_with("https://") && !url["https://".len()..].is_empty() {
        return None;
    }
    if url.starts_with("http://") && url_host_is_loopback(url) {
        return None;
    }
    Some(format!(
        "{key} {url:?} must be an https:// URL (http:// is accepted for a loopback host only)"
    ))
}

impl AuthConfig {
    /// Validate `[auth]` settings against `config`.
    pub fn validate(&self, config: &ProxyConfig) -> Result<()> {
        let err = |msg: String| Err(ProxyError::Config(msg));
        let mode = self.mode;

        if !mode.compiled() {
            let feat = mode.required_feature().unwrap_or("auth-proxy");
            return err(format!(
                "auth.mode = {:?} needs the `{feat}` cargo feature, which this build lacks (rebuild with --features {feat})",
                mode.as_str()
            ));
        }

        for (section, present, owner) in [
            ("[auth.jwt]", self.jwt.is_some(), AuthMode::Jwt),
            ("[auth.oauth]", self.oauth.is_some(), AuthMode::Oauth),
            ("[auth.api_keys]", self.api_keys.is_some(), AuthMode::ApiKey),
            ("[auth.ldap]", self.ldap.is_some(), AuthMode::Ldap),
            ("[auth.cert]", self.cert.is_some(), AuthMode::Cert),
        ] {
            if present && mode != owner {
                return err(format!(
                    "{section} is configured but auth.mode = {:?}: set mode = {:?} or remove the section",
                    mode.as_str(),
                    owner.as_str()
                ));
            }
        }

        if !mode.is_identity() {
            for (key, set) in [
                ("auth.role_map", !self.role_map.is_empty()),
                ("auth.default_role", self.default_role.is_some()),
                ("auth.tenant_claim", self.tenant_claim.is_some()),
                (
                    "auth.tenant_binding",
                    self.tenant_binding != TenantBinding::Off,
                ),
                (
                    "auth.allow_loopback_plaintext",
                    self.allow_loopback_plaintext,
                ),
            ] {
                if set {
                    return err(format!(
                        "{key} only applies to the identity modes (jwt, oauth, api_key, ldap, cert); auth.mode = {:?}",
                        mode.as_str()
                    ));
                }
            }
            return Ok(());
        }

        if self
            .auth_file
            .as_deref()
            .is_none_or(|p| p.trim().is_empty())
        {
            return err(format!(
                "auth.mode = {:?} requires auth.auth_file: the plaintext passwords of the backend roles the proxy logs in as",
                mode.as_str()
            ));
        }
        if self.role_map.is_empty() && self.default_role.is_none() {
            return err(
                "auth: an identity mode needs [[auth.role_map]] rules or auth.default_role to choose a backend role"
                    .to_string(),
            );
        }
        for (i, rule) in self.role_map.iter().enumerate() {
            if rule.role.trim().is_empty() {
                return err(format!("auth.role_map[{i}].role must not be empty"));
            }
            if rule.claim.is_some() != rule.value.is_some() {
                return err(format!(
                    "auth.role_map[{i}]: claim and value must be given together"
                ));
            }
            for (key, value) in [
                ("group", &rule.group),
                ("claim", &rule.claim),
                ("scope", &rule.scope),
                ("email_domain", &rule.email_domain),
                ("tenant", &rule.tenant),
                ("user", &rule.user),
            ] {
                if value.as_deref().is_some_and(str::is_empty) {
                    return err(format!("auth.role_map[{i}].{key} must not be empty"));
                }
            }
        }
        if self
            .default_role
            .as_deref()
            .is_some_and(|r| r.trim().is_empty())
        {
            return err("auth.default_role must not be empty".to_string());
        }
        if self.max_credential_bytes == 0 || self.max_credential_bytes > (u32::MAX - 4) as usize {
            return err(format!(
                "auth.max_credential_bytes must be between 1 and {} (got {})",
                u32::MAX - 4,
                self.max_credential_bytes
            ));
        }
        let startup_ms = config.limits.startup_timeout_secs.saturating_mul(1000);
        if self.provider_timeout_ms == 0 || self.provider_timeout_ms >= startup_ms {
            return err(format!(
                "auth.provider_timeout_ms must be >= 1 and below limits.startup_timeout_secs ({startup_ms} ms) (got {})",
                self.provider_timeout_ms
            ));
        }
        if self.provider_max_response_bytes == 0 {
            return err("auth.provider_max_response_bytes must be >= 1".to_string());
        }
        if self.cache_ttl_secs > MAX_LIMIT_SECS {
            return err(format!(
                "auth.cache_ttl_secs must be <= {MAX_LIMIT_SECS} seconds (1 year)"
            ));
        }

        let tls = config.tls.as_ref().filter(|t| t.enabled);
        let listen_is_loopback = config
            .listen_address
            .parse::<std::net::SocketAddr>()
            .is_ok_and(|sa| sa.ip().is_loopback())
            || url_host_is_loopback(&config.listen_address);

        if mode == AuthMode::Cert {
            if self.allow_loopback_plaintext {
                return err(
                    "auth.allow_loopback_plaintext cannot be used with auth.mode = \"cert\": client certificate authentication always requires mTLS"
                        .to_string(),
                );
            }
            if !tls.is_some_and(|t| t.require_client_cert && t.ca_path.is_some()) {
                return err(
                    "auth.mode = \"cert\" needs [tls] enabled = true and require_client_cert = true (with ca_path): the identity is the verified client certificate"
                        .to_string(),
                );
            }
        } else if mode.reads_credential() {
            if self.require_tls
                && tls.is_none()
                && !(self.allow_loopback_plaintext && listen_is_loopback)
            {
                return err(format!(
                    "auth.require_tls = true (auth.mode = {:?}) needs [tls] enabled = true: the credential must not cross the network in cleartext (or set allow_loopback_plaintext = true on a loopback listen_address, or require_tls = false)",
                    mode.as_str()
                ));
            }
            if !self.require_tls && !listen_is_loopback {
                let detail = format!(
                    "[auth] require_tls = false on non-loopback listen_address {:?} (auth.mode = {:?}) exposes bearer tokens / passwords in cleartext TCP; enable [tls] with require_tls = true (and allow_loopback_plaintext = true if local loopback tools need plaintext)",
                    config.listen_address,
                    mode.as_str()
                );
                if config.strict_config {
                    return err(format!("strict_config: {detail}"));
                }
                tracing::warn!("{detail}");
            }
        }

        if config.multi_tenancy.enabled
            && config.multi_tenancy.identify_by == "user"
            && self.tenant_binding != TenantBinding::FromClaim
        {
            return err(format!(
                "multi_tenancy.identify_by = \"user\" cannot be used with auth.mode = {:?} unless auth.tenant_binding = \"from_claim\": the backend user is the mapped role, not the client's identity",
                mode.as_str()
            ));
        }

        if matches!(
            self.tenant_binding,
            TenantBinding::Verify | TenantBinding::FromClaim
        ) {
            if !(config.multi_tenancy.enabled && cfg!(feature = "multi-tenancy")) {
                return err(format!(
                    "auth.tenant_binding = {:?} needs [multi_tenancy] enabled = true (and the multi-tenancy feature)",
                    match self.tenant_binding {
                        TenantBinding::Verify => "verify",
                        TenantBinding::FromClaim => "from_claim",
                        TenantBinding::Off => "off",
                    }
                ));
            }
            let has_source = match mode {
                AuthMode::Jwt | AuthMode::Oauth | AuthMode::Ldap => self.tenant_claim.is_some(),
                AuthMode::ApiKey => true,
                _ => false,
            };
            if !has_source {
                return err(format!(
                    "auth.tenant_binding needs a tenant from the credential: set auth.tenant_claim (jwt, oauth, ldap) or use api_key tenants; auth.mode = {:?} has none",
                    mode.as_str()
                ));
            }
        }

        if self.tenant_claim.as_deref().is_some_and(str::is_empty) {
            return err("auth.tenant_claim must not be empty".to_string());
        }
        if self.tenant_claim.is_some() && matches!(mode, AuthMode::ApiKey | AuthMode::Cert) {
            return err(format!(
                "auth.tenant_claim has no meaning for auth.mode = {:?} (api_key tenants come from the key file)",
                mode.as_str()
            ));
        }

        match mode {
            AuthMode::Jwt => {
                let jwt = self.jwt.as_ref().ok_or_else(|| {
                    ProxyError::Config("auth.mode = \"jwt\" requires [auth.jwt]".to_string())
                })?;
                jwt.validate()
            }
            AuthMode::Oauth => {
                let oauth = self.oauth.as_ref().ok_or_else(|| {
                    ProxyError::Config("auth.mode = \"oauth\" requires [auth.oauth]".to_string())
                })?;
                oauth.validate()
            }
            AuthMode::ApiKey => {
                let keys = self.api_keys.as_ref().ok_or_else(|| {
                    ProxyError::Config(
                        "auth.mode = \"api_key\" requires [auth.api_keys]".to_string(),
                    )
                })?;
                if keys.file.trim().is_empty() {
                    return err("auth.api_keys.file is required".to_string());
                }
                Ok(())
            }
            AuthMode::Ldap => {
                let ldap = self.ldap.as_ref().ok_or_else(|| {
                    ProxyError::Config("auth.mode = \"ldap\" requires [auth.ldap]".to_string())
                })?;
                ldap.validate()
            }
            AuthMode::Cert | AuthMode::Passthrough | AuthMode::Scram => Ok(()),
        }
    }
}

impl AuthJwtToml {
    fn validate(&self) -> Result<()> {
        let err = |msg: String| Err(ProxyError::Config(msg));
        if self.algorithms.is_empty() {
            return err(
                "auth.jwt.algorithms must list the accepted signature algorithms (e.g. [\"RS256\"])"
                    .to_string(),
            );
        }
        for alg in &self.algorithms {
            if alg.eq_ignore_ascii_case("none") {
                return err(
                    "auth.jwt.algorithms must not contain \"none\": unsigned tokens are never accepted"
                        .to_string(),
                );
            }
            if !JWT_ALGORITHMS.contains(&alg.as_str()) {
                return err(format!(
                    "auth.jwt.algorithms: {alg:?} is not supported (supported: {})",
                    JWT_ALGORITHMS.join(", ")
                ));
            }
        }
        let sources = [
            self.jwks_url.is_some(),
            self.jwks_file.is_some(),
            self.hs256_secret_file.is_some(),
        ];
        if sources.iter().filter(|s| **s).count() != 1 {
            return err(
                "[auth.jwt] needs exactly one of jwks_url, jwks_file and hs256_secret_file"
                    .to_string(),
            );
        }
        if let Some(url) = &self.jwks_url {
            if let Some(why) = provider_url_error("auth.jwt.jwks_url", url) {
                return err(why);
            }
        }
        if self.ca_path.is_some() && self.jwks_url.is_none() {
            return err("auth.jwt.ca_path only applies to jwks_url".to_string());
        }
        let symmetric = self
            .algorithms
            .iter()
            .filter(|a| a.starts_with("HS"))
            .count();
        if self.hs256_secret_file.is_some() && symmetric != self.algorithms.len() {
            return err(
                "auth.jwt.hs256_secret_file verifies HS256/HS384/HS512 only: the other algorithms need public keys (jwks_url or jwks_file)"
                    .to_string(),
            );
        }
        if self.jwks_url.is_some() && symmetric > 0 {
            return err(
                "auth.jwt.algorithms lists an HS* algorithm with jwks_url: a fetched key set must not carry shared secrets (use hs256_secret_file, or symmetric keys in a jwks_file)"
                    .to_string(),
            );
        }
        if self.jwks_refresh_secs == 0 || self.jwks_min_refresh_secs == 0 {
            return err(
                "auth.jwt.jwks_refresh_secs and jwks_min_refresh_secs must be >= 1".to_string(),
            );
        }
        if self.jwks_min_refresh_secs > self.jwks_refresh_secs {
            return err(
                "auth.jwt.jwks_min_refresh_secs must not exceed jwks_refresh_secs".to_string(),
            );
        }
        for (key, value) in [
            ("jwks_refresh_secs", self.jwks_refresh_secs),
            ("clock_skew_secs", self.clock_skew_secs),
            ("max_age_secs", self.max_age_secs),
        ] {
            if value > MAX_LIMIT_SECS {
                return err(format!(
                    "auth.jwt.{key} must be <= {MAX_LIMIT_SECS} seconds (1 year)"
                ));
            }
        }
        if self.user_claim.trim().is_empty() {
            return err("auth.jwt.user_claim must not be empty".to_string());
        }
        Ok(())
    }
}

impl AuthOAuthToml {
    fn validate(&self) -> Result<()> {
        let err = |msg: String| Err(ProxyError::Config(msg));
        if let Some(why) =
            provider_url_error("auth.oauth.introspection_url", &self.introspection_url)
        {
            return err(why);
        }
        if self.client_id.trim().is_empty() {
            return err("auth.oauth.client_id is required".to_string());
        }
        if self
            .client_secret_file
            .as_deref()
            .is_none_or(|p| p.trim().is_empty())
        {
            return err("auth.oauth.client_secret_file is required".to_string());
        }
        Ok(())
    }
}

impl AuthLdapToml {
    fn validate(&self) -> Result<()> {
        let err = |msg: String| Err(ProxyError::Config(msg));
        let url = self.server_url.as_str();
        let is_ldaps = url.starts_with("ldaps://");
        let is_ldap = url.starts_with("ldap://");
        if !is_ldaps && !is_ldap {
            return err(format!(
                "auth.ldap.server_url {url:?} must start with ldaps:// or ldap://"
            ));
        }
        if is_ldap && !self.starttls && !url_host_is_loopback(url) {
            return err(format!(
                "auth.ldap.server_url {url:?}: cleartext ldap:// without starttls = true is accepted for loopback hosts only; use ldaps:// or set starttls = true"
            ));
        }
        if is_ldaps && self.starttls {
            return err(
                "auth.ldap: starttls = true cannot be combined with an ldaps:// server_url"
                    .to_string(),
            );
        }
        if self.bind_dn.is_some() != self.bind_password_file.is_some() {
            return err(
                "auth.ldap: bind_dn and bind_password_file must be configured together".to_string(),
            );
        }
        if self.user_search_base.trim().is_empty() {
            return err("auth.ldap.user_search_base is required".to_string());
        }
        if !self.user_filter.contains("{0}") {
            return err(
                "auth.ldap.user_filter must contain the {0} username placeholder".to_string(),
            );
        }
        if self.group_attribute.trim().is_empty() {
            return err("auth.ldap.group_attribute must not be empty".to_string());
        }
        Ok(())
    }
}

/// A single pg_hba-style admission rule. The first rule whose `user`,
/// `database`, and `address` all match the incoming connection decides the
/// outcome (`allow`/`reject`). If no rule matches, the connection is
/// admitted (rules are an explicit deny/allow list, not default-deny — add a
/// trailing `{ action = "reject", user = "all", database = "all", address =
/// "all" }` for default-deny).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HbaRule {
    /// "allow" or "reject".
    pub action: HbaAction,
    /// Matching PostgreSQL user, or "all".
    #[serde(default = "hba_all")]
    pub user: String,
    /// Matching database, or "all".
    #[serde(default = "hba_all")]
    pub database: String,
    /// Matching client address: "all", a bare IP, or a CIDR (e.g.
    /// "10.0.0.0/8", "::1/128").
    #[serde(default = "hba_all")]
    pub address: String,
}

fn hba_all() -> String {
    "all".to_string()
}

/// Admission action for an [`HbaRule`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum HbaAction {
    Allow,
    Reject,
}

fn default_write_timeout_secs() -> u64 {
    30 // 30 seconds default write timeout during failover
}

fn default_topology_poll_secs() -> u64 {
    2
}

fn default_topology_lease_secs() -> u64 {
    10
}

fn default_topology_user() -> String {
    "postgres".to_string()
}

fn default_topology_database() -> String {
    "postgres".to_string()
}

fn default_patroni_request_timeout_ms() -> u64 {
    2000
}

fn default_patroni_ttl_secs() -> u64 {
    // Patroni's own default `ttl`.
    30
}

fn default_patroni_loop_wait_secs() -> u64 {
    // Patroni's own default `loop_wait`.
    10
}

/// Which source is authoritative for the current primary (H-01).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum TopologyProviderKind {
    /// Configured `[[nodes]]` roles + the daemon health checker. The
    /// historical behaviour and the default.
    #[default]
    Static,
    /// Poll `pg_is_in_recovery()` on every configured node and treat the
    /// non-recovering node as the primary. Requires the `postgres-topology`
    /// cargo feature.
    Postgres,
    /// Poll a Patroni cluster's REST API (`GET /cluster` on
    /// `patroni_endpoints`) and treat its running leader as the primary.
    /// Requires the `postgres-topology` cargo feature.
    Patroni,
    /// Poll HeliosDB endpoints (`/ready`) for primary discovery.
    /// Requires the `heliosdb-topology` cargo feature.
    Heliosdb,
}

/// `[topology]` — authoritative primary tracking (H-01).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TopologyConfig {
    /// Provider kind. Defaults to `static` so existing configs are unchanged.
    #[serde(default)]
    pub provider: TopologyProviderKind,
    /// Seconds between provider polls. Must be >= 1.
    #[serde(default = "default_topology_poll_secs")]
    pub poll_interval_secs: u64,
    /// How long a provider observation stays authoritative without a refresh
    /// (H-02). When the provider cannot be reached, writes stop after at most
    /// this long instead of proceeding on stale knowledge. Must be >= 1.
    #[serde(default = "default_topology_lease_secs")]
    pub lease_timeout_secs: u64,
    /// Credentials the provider uses for its own probe connections.
    #[serde(default = "default_topology_user")]
    pub user: String,
    /// Password for the probe user, if the backend requires one.
    #[serde(default)]
    pub password: Option<String>,
    /// Database the probe connects to.
    #[serde(default = "default_topology_database")]
    pub database: String,
    /// Patroni REST API base URLs (`http(s)://host:8008`), tried in order
    /// each poll; the first that answers `GET /cluster` is used. Required
    /// for `provider = "patroni"`.
    #[serde(default)]
    pub patroni_endpoints: Vec<String>,
    /// Timeout for one Patroni REST request, in milliseconds. Must be >= 1.
    #[serde(default = "default_patroni_request_timeout_ms")]
    pub patroni_request_timeout_ms: u64,
    /// Require the leader named by `GET /cluster` to hold Patroni's DCS
    /// leader lock: its own REST API must answer `GET /primary` with 200,
    /// or the poll counts as "no leader" and the lease is not refreshed
    /// (H-02). Default `true`.
    #[serde(default = "default_true")]
    pub patroni_confirm_leader_lock: bool,
    /// The cluster's Patroni `ttl` (seconds the DCS leader key lives without
    /// renewal). With `provider = "patroni"`, `lease_timeout_secs` must be
    /// below `patroni_ttl_secs - patroni_loop_wait_secs`, so the proxy never
    /// trusts a leader longer than Patroni itself does. Default 30.
    #[serde(default = "default_patroni_ttl_secs")]
    pub patroni_ttl_secs: u64,
    /// The cluster's Patroni `loop_wait` (seconds between HA loop runs).
    /// Default 10.
    #[serde(default = "default_patroni_loop_wait_secs")]
    pub patroni_loop_wait_secs: u64,
    /// Allow multiple concurrent writable primary/coordinator/router nodes
    /// (e.g. CockroachDB, YugabyteDB, Citus multi-coordinator, Aurora Limitless).
    /// When `false` (default), at most one primary is treated as active writer.
    #[serde(default)]
    pub multi_writer: bool,
    /// HeliosDB REST `/ready` endpoints (`http(s)://host:port`), polled when
    /// `provider = "heliosdb"`. Defaults to `http://{host}:{http_port}` for
    /// configured `[[nodes]]` when omitted.
    #[serde(default)]
    pub heliosdb_endpoints: Vec<String>,
}

impl Default for TopologyConfig {
    fn default() -> Self {
        Self {
            provider: TopologyProviderKind::Static,
            poll_interval_secs: default_topology_poll_secs(),
            lease_timeout_secs: default_topology_lease_secs(),
            user: default_topology_user(),
            password: None,
            database: default_topology_database(),
            patroni_endpoints: Vec::new(),
            patroni_request_timeout_ms: default_patroni_request_timeout_ms(),
            patroni_confirm_leader_lock: true,
            patroni_ttl_secs: default_patroni_ttl_secs(),
            patroni_loop_wait_secs: default_patroni_loop_wait_secs(),
            multi_writer: false,
            heliosdb_endpoints: Vec::new(),
        }
    }
}

/// How `[auto_promote]` promotes the chosen standby.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum PromoteMethod {
    /// `SELECT pg_promote(true, N)` on the standby (PostgreSQL 12+).
    #[default]
    PgPromote,
    /// Run `promote_command` (argv, no shell) with the target in the
    /// environment. For backends with their own promote tooling (Nano, ...).
    Command,
    /// `POST promote_url` with a JSON body naming the target.
    Http,
}

/// `[auto_promote]` — opt-in automatic standby promotion.
///
/// Off by default. The proxy never promotes unless `enabled = true`, and then
/// only when ALL of these hold: the authoritative topology has had no primary
/// for `down_after_secs`; no configured node answers as a writable primary on
/// a direct probe; the most advanced standby (by replay LSN) has a known lag
/// within `max_lag_bytes`; and `fence_command`, when set, exits 0.
///
/// SINGLE-PROXY ONLY: two proxies with this enabled over one cluster can
/// promote different standbys (split-brain). Enable it on exactly one proxy,
/// or keep using an external HA manager (Patroni) with `[topology]`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AutoPromoteConfig {
    /// Master switch. Default `false`.
    #[serde(default)]
    pub enabled: bool,
    /// Primary must be continuously absent this long before acting.
    #[serde(default = "default_auto_promote_down_after_secs")]
    pub down_after_secs: u64,
    /// Seconds between decision-loop evaluations. Must be >= 1.
    #[serde(default = "default_auto_promote_check_interval_secs")]
    pub check_interval_secs: u64,
    /// Maximum acceptable standby lag (bytes, last health sample).
    #[serde(default = "default_auto_promote_max_lag_bytes")]
    pub max_lag_bytes: u64,
    /// Promote even when no lag sample exists (needs no `[health] user`).
    /// Default `false`: unknown lag refuses promotion.
    #[serde(default)]
    pub allow_unknown_lag: bool,
    /// Minimum seconds between two promotions.
    #[serde(default = "default_auto_promote_cooldown_secs")]
    pub cooldown_secs: u64,
    /// Failed promotion attempts before the promoter stops for this outage.
    #[serde(default = "default_auto_promote_max_attempts")]
    pub max_attempts: u32,
    /// Bound on the promote step (and the post-promote verification).
    #[serde(default = "default_auto_promote_promote_timeout_secs")]
    pub promote_timeout_secs: u64,
    /// Promotion mechanism. Default `pg_promote`.
    #[serde(default)]
    pub method: PromoteMethod,
    /// argv for `method = "command"`. Env: `HELIOS_PROMOTE_TARGET`
    /// (`host:port`), `HELIOS_PROMOTE_OLD_PRIMARY` (may be empty).
    #[serde(default)]
    pub promote_command: Vec<String>,
    /// URL for `method = "http"`; receives a JSON `{target, old_primary}` POST.
    #[serde(default)]
    pub promote_url: Option<String>,
    /// Optional fence argv, run BEFORE promotion; a non-zero exit or timeout
    /// aborts the attempt. Same environment as `promote_command`. Use it to
    /// stop or isolate the old primary so it cannot take writes.
    #[serde(default)]
    pub fence_command: Vec<String>,
    /// Bound on `fence_command`. Must be >= 1.
    #[serde(default = "default_auto_promote_fence_timeout_secs")]
    pub fence_timeout_secs: u64,
    /// Prefer `synchronous = true` standbys ahead of async standbys when
    /// ranking promotion candidates. Default `true`.
    #[serde(default = "default_true")]
    pub prefer_sync_standby: bool,
    /// Optional explicit path for the durable promotion vote state JSON file.
    /// When `None`, defaults to `auto_promote::default_vote_state_path(..)`
    /// (which honours `HELIOS_AUTO_PROMOTE_STATE_PATH` or derives a
    /// deterministic per-cluster path under `$XDG_STATE_HOME/heliosdb-proxy`).
    #[serde(default)]
    pub state_path: Option<std::path::PathBuf>,
}

fn default_auto_promote_down_after_secs() -> u64 {
    30
}
fn default_auto_promote_check_interval_secs() -> u64 {
    5
}
fn default_auto_promote_max_lag_bytes() -> u64 {
    16 * 1024 * 1024
}
fn default_auto_promote_cooldown_secs() -> u64 {
    300
}
fn default_auto_promote_max_attempts() -> u32 {
    3
}
fn default_auto_promote_promote_timeout_secs() -> u64 {
    60
}
fn default_auto_promote_fence_timeout_secs() -> u64 {
    30
}

impl Default for AutoPromoteConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            down_after_secs: default_auto_promote_down_after_secs(),
            check_interval_secs: default_auto_promote_check_interval_secs(),
            max_lag_bytes: default_auto_promote_max_lag_bytes(),
            allow_unknown_lag: false,
            cooldown_secs: default_auto_promote_cooldown_secs(),
            max_attempts: default_auto_promote_max_attempts(),
            promote_timeout_secs: default_auto_promote_promote_timeout_secs(),
            method: PromoteMethod::PgPromote,
            promote_command: Vec::new(),
            promote_url: None,
            fence_command: Vec::new(),
            fence_timeout_secs: default_auto_promote_fence_timeout_secs(),
            prefer_sync_standby: true,
            state_path: None,
        }
    }
}

impl AutoPromoteConfig {
    /// Startup validation; only meaningful when `enabled`.
    pub fn validate(&self, config: &ProxyConfig) -> Result<()> {
        if !self.enabled {
            return Ok(());
        }
        let bad = |m: &str| Err(ProxyError::Config(format!("auto_promote: {m}")));
        if !matches!(
            config.topology.provider,
            TopologyProviderKind::Postgres | TopologyProviderKind::Heliosdb
        ) {
            return bad(
                "requires [topology] provider = \"postgres\" or \"heliosdb\" (the proxy must \
                 rediscover the promoted node; with Patroni, let Patroni promote)",
            );
        }
        if !config
            .nodes
            .iter()
            .any(|n| n.enabled && n.role == NodeRole::Standby)
        {
            return bad("needs at least one enabled node with role = \"standby\"");
        }
        if self.down_after_secs == 0
            || self.check_interval_secs == 0
            || self.promote_timeout_secs == 0
            || self.fence_timeout_secs == 0
            || self.max_attempts == 0
        {
            return bad(
                "down_after_secs, check_interval_secs, promote_timeout_secs, \
                 fence_timeout_secs and max_attempts must be >= 1",
            );
        }
        match self.method {
            PromoteMethod::PgPromote => {}
            PromoteMethod::Command => {
                if self.promote_command.is_empty() || self.promote_command[0].trim().is_empty() {
                    return bad("method = \"command\" requires a non-empty promote_command");
                }
            }
            PromoteMethod::Http => {
                let ok = self
                    .promote_url
                    .as_deref()
                    .is_some_and(|u| u.starts_with("http://") || u.starts_with("https://"));
                if !ok {
                    return bad("method = \"http\" requires promote_url (http:// or https://)");
                }
            }
        }
        if !self.fence_command.is_empty() && self.fence_command[0].trim().is_empty() {
            return bad("fence_command[0] must not be empty");
        }
        if self
            .state_path
            .as_ref()
            .is_some_and(|p| p.as_os_str().is_empty())
        {
            return bad("state_path must not be empty");
        }
        Ok(())
    }
}

/// A table exposed by the GraphQL gateway, with its selectable columns.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct GqlTableToml {
    /// The table, as the backend resolves it (`orders`, or `sales.orders`).
    pub name: String,
    /// The columns the GraphQL type exposes: no other column is ever
    /// selectable. Empty: every column of the table, which needs
    /// `introspect = true` and `expose_all_columns = true`.
    pub columns: Vec<String>,
}

/// GraphQL-to-SQL gateway configuration. A separate HTTP listener; only active
/// when the `graphql-gateway` feature is compiled in AND `enabled = true`.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct GraphqlGatewayConfig {
    /// Serve the GraphQL gateway. Default `false`.
    pub enabled: bool,
    /// HTTP listen address (e.g. `0.0.0.0:9091`).
    pub listen_address: String,
    /// Backend the generated SQL runs against.
    pub backend_host: String,
    pub backend_port: u16,
    pub backend_user: String,
    pub backend_password: Option<String>,
    pub backend_database: Option<String>,
    /// Optional Bearer token required on requests.
    pub auth_token: Option<String>,
    /// Authenticate requests through `[auth]` (`jwt`, `oauth`, `api_key`, or
    /// `ldap`) instead of a static `auth_token`. Default `false`.
    #[serde(default)]
    pub use_proxy_auth: bool,
    /// Explicit opt-in to bind a non-loopback `listen_address` without
    /// `auth_token` or `use_proxy_auth` configured. Default `false`.
    #[serde(default)]
    pub allow_insecure: bool,
    /// Tables exposed as GraphQL types.
    pub tables: Vec<GqlTableToml>,
    /// Per-request backend execution timeout, milliseconds. Was a hardcoded
    /// 30 s; must be > 0.
    #[serde(default = "default_gateway_query_timeout_ms")]
    pub query_timeout_ms: u64,
    /// Maximum GraphQL requests admitted concurrently; beyond this the
    /// gateway answers `503 Service Unavailable` with a `Retry-After` header
    /// instead of queuing indefinitely. Must be > 0.
    #[serde(default = "default_gateway_max_concurrent_requests")]
    pub max_concurrent_requests: usize,
    /// `[multi_tenancy]` on this gateway (H-06): the request header that names
    /// the tenant (e.g. `X-Helios-Tenant`). Each request must carry a known
    /// tenant in it (403 otherwise) and its statements get that tenant's row
    /// filter, like a PG-wire session. Trusted as sent: put the gateway behind
    /// a front end that authenticates the caller and sets the header. Empty
    /// (default) = no per-request tenant, which `[multi_tenancy]` refuses under
    /// `strict_config` (warns otherwise).
    pub tenant_header: String,
    /// Most rows one GraphQL request's generated SQL may return. A result past
    /// it is refused with a GraphQL error (`extensions.code` `RESULT_TOO_LARGE`),
    /// not truncated. Must be >= 1 and <= [`MCP_MAX_RESULT_ROWS_CEILING`].
    #[serde(default = "default_gateway_max_result_rows")]
    pub max_result_rows: usize,
    /// Most cell bytes one GraphQL request's generated SQL may return; past it
    /// the request is refused as with `max_result_rows`. Must be >= 1 and <=
    /// [`MCP_MAX_RESULT_BYTES_CEILING`].
    #[serde(default = "default_gateway_max_result_bytes")]
    pub max_result_bytes: usize,
    /// Reject `mutation` operations and omit `type Mutation` from SDL and
    /// `__schema` when `true` (default). Set `read_only = false` to opt into
    /// parameterized `INSERT` / `UPDATE` / `DELETE` mutations.
    #[serde(default = "default_true_bool")]
    pub read_only: bool,
    /// Type exposed columns from the backend catalog (`src/catalog`), mark
    /// primary keys and derive single-column foreign keys in the background
    /// when credentials exist. Default `true`.
    #[serde(default = "default_true_bool")]
    pub introspect: bool,
    /// Seconds between two introspections (0 = once at startup, plus DDL
    /// generation wakeups). Default 300.
    #[serde(default = "default_gql_introspect_refresh_secs")]
    pub introspect_refresh_secs: u64,
    /// With `introspect = true`, a table whose `columns` list is empty exposes
    /// every column discovered in the catalog. Default `false`.
    #[serde(default)]
    pub expose_all_columns: bool,
    /// Serve repeated GraphQL reads from the shared `[cache]` result cache
    /// (reporting outcome in `extensions.cache`). Default `false`.
    #[serde(default)]
    pub cache_enabled: bool,
    /// Longest a cached GraphQL statement result is served, seconds (>= 1).
    /// Default 60.
    #[serde(default = "default_gql_cache_ttl_secs")]
    pub cache_ttl_secs: u64,
    /// Parsed & planned GraphQL documents cached in memory until schema epoch
    /// changes (0 = disabled). Default 10000.
    #[serde(default = "default_gql_parsed_query_cache_entries")]
    pub parsed_query_cache_entries: usize,
    /// Wrap incoming GraphQL HTTP connections with `[tls]`. Default `false`.
    #[serde(default)]
    pub use_proxy_tls: bool,
    /// Enforce `[[hba]]` rules against GraphQL requests when `[[hba]]` is
    /// configured. Default `true`.
    #[serde(default = "default_true")]
    pub enforce_hba: bool,
}

fn default_gql_introspect_refresh_secs() -> u64 {
    300
}
fn default_gql_cache_ttl_secs() -> u64 {
    60
}
fn default_gql_parsed_query_cache_entries() -> usize {
    10_000
}

impl Default for GraphqlGatewayConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            listen_address: "0.0.0.0:9091".to_string(),
            backend_host: "127.0.0.1".to_string(),
            backend_port: 5432,
            backend_user: "postgres".to_string(),
            backend_password: None,
            backend_database: None,
            auth_token: None,
            use_proxy_auth: false,
            allow_insecure: false,
            tables: Vec::new(),
            query_timeout_ms: default_gateway_query_timeout_ms(),
            max_concurrent_requests: default_gateway_max_concurrent_requests(),
            tenant_header: String::new(),
            max_result_rows: default_gateway_max_result_rows(),
            max_result_bytes: default_gateway_max_result_bytes(),
            read_only: true,
            introspect: true,
            introspect_refresh_secs: default_gql_introspect_refresh_secs(),
            expose_all_columns: false,
            cache_enabled: false,
            cache_ttl_secs: default_gql_cache_ttl_secs(),
            parsed_query_cache_entries: default_gql_parsed_query_cache_entries(),
            use_proxy_tls: false,
            enforce_hba: true,
        }
    }
}

/// Schema/workload-aware routing configuration (always present). Only active
/// when the `schema-routing` feature is compiled in AND `enabled = true`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct SchemaRoutingToml {
    /// Route analytical (OLAP) reads — aggregations, GROUP BY, window
    /// functions — to the analytics nodes, and with `route_vector` vector
    /// searches to the nodes tagged `vector`. Default `false`.
    pub enabled: bool,
    /// One analytics node (a `[[nodes]]` name or `host:port`), in addition to
    /// every node tagged `analytics`. Empty: only the tagged nodes.
    pub analytics_node: String,
    /// Tables classified by configuration (`[[schema_routing.tables]]`):
    /// they win over what discovery reads for the same table.
    pub tables: Vec<SchemaRoutingTableToml>,
    /// Explicit regex/table/workload routing rules (`[[schema_routing.rules]]`),
    /// evaluated in descending `priority` order before automatic table/lexical
    /// heuristics.
    pub rules: Vec<SchemaRoutingRuleToml>,
    /// Read the catalog (tables, sizes, vector columns and indexes) from the
    /// backend in the background: at startup, every `refresh_interval_secs`,
    /// and after DDL the proxy relays. Needs credentials
    /// (`discovery_user`, else `[health] user`); without any the registry
    /// holds only `tables`. Default `true`.
    pub discover: bool,
    /// Role the catalog is read as. Unset: `[health] user`.
    pub discovery_user: Option<String>,
    /// Password of `discovery_user` (unset with `[health] user` in use:
    /// `[health] password`).
    pub discovery_password: Option<String>,
    /// Database the catalog is read from. Unset: `[health] database`.
    pub discovery_database: Option<String>,
    /// Schemas discovery reads. Default `["public"]`.
    pub discovery_schemas: Vec<String>,
    /// Most tables one discovery reads (the largest by row estimate when
    /// there are more). Default 10000; >= 1.
    pub discovery_max_tables: usize,
    /// Deadline of one discovery (connect and every catalog query), ms.
    /// Default 10000; >= 1.
    pub discovery_timeout_ms: u64,
    /// Seconds between two discoveries. Default 300; >= 1.
    pub refresh_interval_secs: u64,
    /// After DDL the proxy relays, discovery runs again this many milliseconds
    /// later; DDL within that window joins the same discovery. Default 1000.
    pub ddl_refresh_delay_ms: u64,
    /// With a non-empty registry, an analytical read goes to the analytics
    /// nodes only when a table it names is classified `olap` or holds at
    /// least this many rows (the catalog's estimate). Default 1000000.
    pub olap_min_rows: u64,
    /// Send vector searches to the nodes tagged `vector` (`[routing_hints]
    /// vector_fallback` decides what happens when none can serve). Default `true`.
    pub route_vector: bool,
}

impl Default for SchemaRoutingToml {
    fn default() -> Self {
        Self {
            enabled: false,
            analytics_node: String::new(),
            tables: Vec::new(),
            rules: Vec::new(),
            discover: true,
            discovery_user: None,
            discovery_password: None,
            discovery_database: None,
            discovery_schemas: vec!["public".to_string()],
            discovery_max_tables: 10_000,
            discovery_timeout_ms: 10_000,
            refresh_interval_secs: 300,
            ddl_refresh_delay_ms: 1_000,
            olap_min_rows: 1_000_000,
            route_vector: true,
        }
    }
}

/// One `[[schema_routing.tables]]` entry: a table's routing class.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct SchemaRoutingTableToml {
    /// Table name, optionally `schema.table`; matched case-insensitively.
    pub name: String,
    /// `oltp`, `olap`, `htap`, `vector` or `mixed` (the default when empty).
    pub workload: String,
    /// A node (`[[nodes]]` name or `host:port`) reads of this table prefer
    /// while it is enabled, healthy and read-eligible. Empty: none.
    pub preferred_node: String,
}

/// One `[[schema_routing.rules]]` entry: an explicit read routing rule.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct SchemaRoutingRuleToml {
    /// Optional regex matched against the SQL text.
    pub pattern: Option<String>,
    /// Optional table name (optionally `schema.table`), matched case-insensitively.
    pub table: Option<String>,
    /// Optional workload filter (`oltp`, `olap`, `htap`, `vector`, `mixed`).
    pub workload: Option<String>,
    /// Destination: a `[[nodes]]` name or `host:port`, `"analytics"`,
    /// `"vector"`, `"primary"`, `"read"`, or `"tag:<tag>"`.
    pub target: String,
    /// Higher-priority rules match first (ties preserve declaration order).
    pub priority: i32,
}

/// A `[[schema_routing.tables]] workload` class.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum SchemaWorkload {
    /// Transactional: point reads and writes.
    Oltp,
    /// Analytical: its analytical reads go to the analytics nodes.
    Olap,
    /// Both.
    Htap,
    /// Holds vectors: a distance-operator read of it is a vector search.
    Vector,
    /// Unclassified (the default).
    Mixed,
}

/// The class a `[[schema_routing.tables]] workload` spelling names
/// (ASCII-case-insensitive; empty is `mixed`, `ai` is `vector`), or `None`.
pub fn schema_workload_class(spelling: &str) -> Option<SchemaWorkload> {
    let s = spelling.trim();
    [
        ("", SchemaWorkload::Mixed),
        ("mixed", SchemaWorkload::Mixed),
        ("oltp", SchemaWorkload::Oltp),
        ("olap", SchemaWorkload::Olap),
        ("htap", SchemaWorkload::Htap),
        ("vector", SchemaWorkload::Vector),
        ("ai", SchemaWorkload::Vector),
    ]
    .into_iter()
    .find(|(name, _)| s.eq_ignore_ascii_case(name))
    .map(|(_, class)| class)
}

/// The `[[nodes]] tags` entry `route=vector` hints and `[schema_routing]`
/// vector searches select nodes by.
pub const VECTOR_TAG: &str = "vector";
/// The `[[nodes]] tags` entry `[schema_routing]` analytical reads select
/// nodes by (with `analytics_node`).
pub const ANALYTICS_TAG: &str = "analytics";

/// Multi-tenancy configuration (always present). Converted to a
/// `multi_tenancy::TenantManager` at startup; only active when the
/// `multi-tenancy` feature is compiled in AND `enabled = true`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct MultiTenancyToml {
    /// Enable multi-tenancy: per-tenant row isolation (with
    /// `tenants`/`tenant_tables`) and the per-tenant client caps and request
    /// budgets below. Needs the `multi-tenancy` feature. Default `false`.
    pub enabled: bool,
    /// Which connection attribute names the tenant: a startup parameter name
    /// (e.g. `application_name`, `user`) or the literal `database`.
    pub identify_by: String,
    /// The row-level tenant column injected into queries (e.g. `tenant_id`).
    pub tenant_column: String,
    /// Tables that are tenant-scoped (get the filter injected). Other tables
    /// pass through unchanged. A table must be listed under each name it can
    /// be reached by (a partition, an inheritance child, a second schema): the
    /// filter matches names, not patterns. Register names of at most 63 bytes
    /// (PostgreSQL's identifier limit; a longer spelling is cut to 63 first).
    pub tenant_tables: Vec<String>,
    /// Functions a statement under row isolation may not call (matched as a
    /// word followed by `(`, schema-qualified or not, case-insensitively). A
    /// `DO` or `CALL` statement is always refused. Proxy-side row filtering is
    /// not a hard boundary: these functions can read tenant tables without the
    /// filter. Default: `DEFAULT_REFUSED_FUNCTIONS`. An empty list refuses none.
    pub refused_functions: Vec<String>,
    /// Known tenant ids (row isolation and the section's caps unless a
    /// `tenant_settings` entry of the same id says otherwise).
    pub tenants: Vec<String>,
    /// Per-tenant settings (3.1): a table naming a tenant's isolation, caps
    /// and pool settings (`{ id = "acme", isolation = "schema",
    /// pool_max_connections = 10 }`, see [`TenantSpec`]). Its id is a known
    /// tenant whether or not `tenants` lists it.
    pub tenant_settings: Vec<TenantSpec>,
    /// How a schema-isolated tenant gets its `search_path`: `startup` (the
    /// default) sends `-c search_path=<schema>` in the startup packet's
    /// `options`, so `RESET`/`DISCARD ALL` return to it; `set_on_acquire`
    /// runs `SET search_path` on every backend connection the session
    /// opens or borrows from the pool, for a backend that ignores
    /// `options` (one more round trip per pooled checkout).
    pub schema_apply: SchemaApply,
    /// Refuse (42501) a statement of a schema-isolated session that changes
    /// its `search_path`: `SET`/`SET SCHEMA`, `set_config('search_path',
    /// ...)`, and with `schema_apply = "set_on_acquire"` also `RESET
    /// search_path`, `RESET ALL` and `DISCARD ALL`. `search_path` only picks
    /// the default schema: a schema-qualified name reaches any schema the
    /// role may use, so backend grants or row security remain the boundary.
    /// Default `true`.
    pub lock_search_path: bool,
    /// Most client sessions one known tenant may hold on this proxy at once
    /// (H-05). A tenant at its cap waits up to `[limits]
    /// client_admission_wait_secs` for one of its own sessions to end, then is
    /// refused with 53300 naming the tenant; other tenants are unaffected.
    /// The tenant is read from the startup packet (`identify_by`). Sessions
    /// whose tenant is not in `tenants` count only against `[limits]
    /// max_client_connections`. Default 0 = no per-tenant cap.
    pub max_clients_per_tenant: usize,
    /// Per-tenant overrides of `max_clients_per_tenant` (`0` = no cap for that
    /// tenant). Every key must be in `tenants`; each value <=
    /// `Semaphore::MAX_PERMITS`.
    pub tenant_max_clients: std::collections::BTreeMap<String, usize>,
    /// Most requests one known tenant may have in progress through this proxy
    /// at once (ac858d61400b, PG-wire sessions; needs the `multi-tenancy`
    /// feature). A request (a simple Query, or an extended cycle from its
    /// first message to Sync) that starts while its session is idle takes one
    /// of the tenant's permits and holds it until its session is idle again:
    /// an explicit transaction holds one permit from BEGIN to its end, and so
    /// does a session holding session-level advisory locks (session pooling).
    /// At the cap a request waits up to `active_query_wait_ms` (FIFO), then is
    /// refused with 53300; the session stays usable. Default 0 = no cap.
    pub max_active_queries_per_tenant: usize,
    /// Per-tenant overrides of `max_active_queries_per_tenant` (`0` = no cap
    /// for that tenant). Every key must be in `tenants`; each value <=
    /// `Semaphore::MAX_PERMITS`.
    pub tenant_max_active_queries: std::collections::BTreeMap<String, usize>,
    /// How long a request waits for one of its tenant's active-query permits,
    /// in milliseconds, before it is refused with 53300. 0 = refuse at once.
    /// Default 5000.
    pub active_query_wait_ms: u64,
    /// A session that sits idle (waiting for its client) while holding one of
    /// its tenant's active-query permits — inside a transaction, or holding
    /// session-level advisory locks — is terminated after this many
    /// milliseconds (FATAL 25P03 in a transaction, 57P05 otherwise),
    /// returning the permit. Default 0 = never.
    pub idle_permit_timeout_ms: u64,
    /// Most transaction-replay bytes (`[limits] tr_max_replay_bytes`'s
    /// measure) all sessions of one known tenant may hold at once
    /// (ac858d61400b). Applies to sessions whose `tr_mode` is `select` or
    /// `transaction`. The statement that would take the tenant over marks its
    /// transaction non-replayable, like `tr_max_replay_bytes`. Default 0 = no
    /// budget.
    pub max_replay_bytes_per_tenant: usize,
    /// Per-tenant overrides of `max_replay_bytes_per_tenant` (`0` = none for
    /// that tenant). Every key must be in `tenants`.
    pub tenant_max_replay_bytes: std::collections::BTreeMap<String, usize>,
    /// Most recovery-journal bytes one known tenant may retain in memory
    /// across active and committed transactions. When they are used up, the
    /// tenant's own oldest committed transactions make room, and
    /// committed-history replay refuses the windows that need those; in
    /// `[journal] dir` they stay. A transaction that does not fit even then
    /// is kept as an incomplete marker. Zero means unlimited.
    pub max_journal_bytes_per_tenant: usize,
    /// Per-tenant overrides of `max_journal_bytes_per_tenant` (zero means
    /// unlimited). Every key must be in `tenants`.
    pub tenant_max_journal_bytes: std::collections::BTreeMap<String, usize>,
    /// What a session whose tenant cannot be identified may do with the
    /// tenant tables (`tenant_tables`) when row isolation is on. `refuse`
    /// (default): a statement that references a tenant table (a simple Query
    /// or an extended-protocol Parse) is refused with 42501, since it could
    /// not be row-filtered. `passthrough`:
    /// it is forwarded unfiltered (the behaviour before this key existed).
    pub unknown_tenant: UnknownTenantPolicy,
    /// Default result-cache tier policy for sessions (`SUP-113`): `"all"`
    /// (default: L1/L2/L3 + edge), `"l1_only"`, `"shared_only"`, or `"disabled"`.
    pub default_cache_tier: TenantCacheTier,
    /// Per-tenant overrides of `default_cache_tier`. Every key must name a
    /// known tenant (`tenants` or `tenant_settings`).
    pub tenant_cache_tiers: std::collections::BTreeMap<String, TenantCacheTier>,
    /// Optional path to persist runtime per-tenant quota, rate-limit, and
    /// cache-tier changes (`SUP-118`, atomic `0600` tmp+rename JSON). Loaded
    /// automatically at startup before building slots and rate limiters.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub quota_state_path: Option<String>,
    /// Opt-in per-tenant statement latency histograms (`SUP-115`). Off by
    /// default so the hot path pays zero timer or map overhead.
    pub latency_histogram: bool,
    /// Maximum distinct tenant labels tracked by the per-tenant statement
    /// latency histogram (`SUP-115`). Excess tenants fold into `tenant="_overflow"`.
    /// Default `128`; must be `1..=4096`.
    pub latency_max_tenants: usize,
}

/// Default bounded cardinality cap for per-tenant latency histograms (`SUP-115`).
pub const DEFAULT_TENANT_LATENCY_MAX_TENANTS: usize = 128;

/// Upper bound on `[multi_tenancy] latency_max_tenants` to keep Prometheus
/// label cardinality bounded.
pub const MAX_TENANT_LATENCY_TENANTS: usize = 4096;

/// Per-tenant result-cache tier policy (`[multi_tenancy]` `default_cache_tier`,
/// `tenant_cache_tiers`, and `[[multi_tenancy.tenant_settings]] cache_tier`;
/// `SUP-113` / `SUP-120`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TenantCacheTier {
    /// Use all enabled cache tiers (L1, L2, L3, edge). Default.
    #[default]
    #[serde(alias = "standard", alias = "full")]
    All,
    /// Connection-local L1 cache only (skip shared L2/L3 and edge cache).
    #[serde(alias = "l1")]
    L1Only,
    /// Shared cache tiers (L2/L3 and edge); bypass connection-local L1.
    #[serde(alias = "l2", alias = "l2_only")]
    SharedOnly,
    /// Result caching disabled for this tenant (always queries the backend).
    #[serde(alias = "none", alias = "off", alias = "bypass")]
    Disabled,
}

impl TenantCacheTier {
    /// Canonical lowercase snake_case representation matching `proxy.toml`.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::All => "all",
            Self::L1Only => "l1_only",
            Self::SharedOnly => "shared_only",
            Self::Disabled => "disabled",
        }
    }

    /// Compact atomic representation (`0..=3`).
    pub const fn as_u8(self) -> u8 {
        match self {
            Self::All => 0,
            Self::L1Only => 1,
            Self::SharedOnly => 2,
            Self::Disabled => 3,
        }
    }

    /// Inverse of [`Self::as_u8`].
    pub const fn from_u8(raw: u8) -> Self {
        match raw {
            1 => Self::L1Only,
            2 => Self::SharedOnly,
            3 => Self::Disabled,
            _ => Self::All,
        }
    }
}

impl std::fmt::Display for TenantCacheTier {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

impl std::str::FromStr for TenantCacheTier {
    type Err = String;

    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        match s.trim().to_ascii_lowercase().as_str() {
            "all" | "standard" | "full" => Ok(Self::All),
            "l1_only" | "l1" => Ok(Self::L1Only),
            "shared_only" | "l2" | "l2_only" => Ok(Self::SharedOnly),
            "disabled" | "none" | "off" | "bypass" => Ok(Self::Disabled),
            other => Err(format!(
                "invalid cache_tier {other:?}: expected \"all\", \"l1_only\", \"shared_only\", or \"disabled\""
            )),
        }
    }
}

/// The `[multi_tenancy] unknown_tenant` policy (see [`MultiTenancyToml`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum UnknownTenantPolicy {
    /// Refuse statements on tenant tables from a session with no tenant.
    #[default]
    Refuse,
    /// Forward them unfiltered.
    Passthrough,
}

/// How a tenant's sessions are kept apart from other tenants'
/// (`[[multi_tenancy.tenant_settings]] isolation`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum TenantIsolation {
    /// Shared tables, with the tenant's row filter injected into statements
    /// on `tenant_tables`.
    #[default]
    Row,
    /// A schema of its own: the session's `search_path` is the tenant's
    /// schema (`schema_apply`).
    Schema,
    /// A database of its own: the session connects to the tenant's database
    /// whatever database the client named.
    Database,
    /// A branch of its own: the session connects to `<database>@<branch>`
    /// (`[branch] route_mode = "nano"`) or to the branch's database
    /// (`"database"`).
    Branch,
}

/// The `[multi_tenancy] schema_apply` setting (see [`MultiTenancyToml`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SchemaApply {
    /// `-c search_path=<schema>` in the startup packet's `options`.
    #[default]
    Startup,
    /// `SET search_path` on every backend connection the session acquires.
    SetOnAcquire,
}

/// One `[multi_tenancy] tenants` entry: either a tenant id (`"acme"`: row
/// isolation and the section's caps), or a table with an `id` and the
/// tenant's own settings. A setting left out falls back to the
/// `tenant_max_*` maps, then to the section-wide value.
///
/// `Deserialize` is written by hand (a string or a table), not as an
/// untagged enum, so `serde_ignored` still reports a typo inside a table
/// (`multi_tenancy.tenant_settings.0.isolaton`).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct TenantSpec {
    /// The tenant id, as the identifying startup parameter carries it.
    pub id: String,
    /// How the tenant is isolated. Default `row`.
    pub isolation: TenantIsolation,
    /// `isolation = "schema"`: the tenant's schema. Default: the id.
    pub schema: Option<String>,
    /// `isolation = "database"`: the tenant's database. Default: the id.
    pub database: Option<String>,
    /// `isolation = "branch"`: the tenant's branch. Default: the id.
    pub branch: Option<String>,
    /// The tenant's client-session cap (else `tenant_max_clients`, else
    /// `max_clients_per_tenant`).
    pub max_clients: Option<usize>,
    /// The tenant's active-query cap (else `tenant_max_active_queries`, else
    /// `max_active_queries_per_tenant`).
    pub max_active_queries: Option<usize>,
    /// The tenant's replay-byte budget (else `tenant_max_replay_bytes`, else
    /// `max_replay_bytes_per_tenant`).
    pub max_replay_bytes: Option<usize>,
    /// The tenant's recovery-journal budget (else `tenant_max_journal_bytes`,
    /// else `max_journal_bytes_per_tenant`).
    pub max_journal_bytes: Option<usize>,
    /// Most idle connections parked per identity for this tenant (else
    /// `[pool_mode] max_pool_size`). Its connections are pooled apart from
    /// other tenants'. Transaction / statement pooling only.
    pub pool_max_idle: Option<usize>,
    /// Most backend connections (in use and parked) this tenant's sessions
    /// hold at once. A full tenant first gives up one of its idle pooled
    /// connections, then waits up to `[limits] backend_slot_wait_ms`, then
    /// is refused with 53300. Its connections are pooled apart from other
    /// tenants'.
    pub pool_max_connections: Option<usize>,
    /// Per-tenant result-cache tier (`SUP-113`; else `tenant_cache_tiers`,
    /// else `default_cache_tier`).
    pub cache_tier: Option<TenantCacheTier>,
    /// Per-tenant override for `[pool_mode] reset_on_owner_change` (takes
    /// precedence over `[[pool_mode.overrides]]` and global `[pool_mode]`).
    pub reset_on_owner_change: Option<bool>,
    /// Per-tenant override for `[pool_mode] skip_clean_reset` (takes
    /// precedence over `[[pool_mode.overrides]]` and global `[pool_mode]`).
    pub skip_clean_reset: Option<bool>,
}

/// The table form of [`TenantSpec`], as serde reads and writes it.
#[derive(Serialize, Deserialize)]
struct TenantTable {
    id: String,
    #[serde(default)]
    isolation: TenantIsolation,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    schema: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    database: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    branch: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    max_clients: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    max_active_queries: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    max_replay_bytes: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    max_journal_bytes: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pool_max_idle: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pool_max_connections: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    cache_tier: Option<TenantCacheTier>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    reset_on_owner_change: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    skip_clean_reset: Option<bool>,
}

impl From<TenantTable> for TenantSpec {
    fn from(t: TenantTable) -> Self {
        Self {
            id: t.id,
            isolation: t.isolation,
            schema: t.schema,
            database: t.database,
            branch: t.branch,
            max_clients: t.max_clients,
            max_active_queries: t.max_active_queries,
            max_replay_bytes: t.max_replay_bytes,
            max_journal_bytes: t.max_journal_bytes,
            pool_max_idle: t.pool_max_idle,
            pool_max_connections: t.pool_max_connections,
            cache_tier: t.cache_tier,
            reset_on_owner_change: t.reset_on_owner_change,
            skip_clean_reset: t.skip_clean_reset,
        }
    }
}

impl From<&TenantSpec> for TenantTable {
    fn from(t: &TenantSpec) -> Self {
        Self {
            id: t.id.clone(),
            isolation: t.isolation,
            schema: t.schema.clone(),
            database: t.database.clone(),
            branch: t.branch.clone(),
            max_clients: t.max_clients,
            max_active_queries: t.max_active_queries,
            max_replay_bytes: t.max_replay_bytes,
            max_journal_bytes: t.max_journal_bytes,
            pool_max_idle: t.pool_max_idle,
            pool_max_connections: t.pool_max_connections,
            cache_tier: t.cache_tier,
            reset_on_owner_change: t.reset_on_owner_change,
            skip_clean_reset: t.skip_clean_reset,
        }
    }
}

impl From<&str> for TenantSpec {
    fn from(id: &str) -> Self {
        Self {
            id: id.to_string(),
            ..Self::default()
        }
    }
}

impl From<String> for TenantSpec {
    fn from(id: String) -> Self {
        Self {
            id,
            ..Self::default()
        }
    }
}

impl Serialize for TenantSpec {
    fn serialize<S: serde::Serializer>(
        &self,
        serializer: S,
    ) -> std::result::Result<S::Ok, S::Error> {
        // An entry with nothing but its id round-trips as the short form.
        if *self == TenantSpec::from(self.id.as_str()) {
            serializer.serialize_str(&self.id)
        } else {
            TenantTable::from(self).serialize(serializer)
        }
    }
}

impl<'de> Deserialize<'de> for TenantSpec {
    fn deserialize<D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> std::result::Result<Self, D::Error> {
        struct SpecVisitor;
        impl<'de> serde::de::Visitor<'de> for SpecVisitor {
            type Value = TenantSpec;

            fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
                f.write_str("a tenant id, or a table with an `id`")
            }

            fn visit_str<E: serde::de::Error>(
                self,
                id: &str,
            ) -> std::result::Result<TenantSpec, E> {
                Ok(TenantSpec::from(id))
            }

            fn visit_map<A: serde::de::MapAccess<'de>>(
                self,
                map: A,
            ) -> std::result::Result<TenantSpec, A::Error> {
                // The map access is the one `serde_ignored` wrapped, so the
                // table's unknown keys are reported with their full path.
                TenantTable::deserialize(serde::de::value::MapAccessDeserializer::new(map))
                    .map(TenantSpec::from)
            }
        }
        deserializer.deserialize_any(SpecVisitor)
    }
}

impl TenantSpec {
    /// The schema of a schema-isolated tenant (default: its id).
    pub fn schema_name(&self) -> &str {
        self.schema.as_deref().unwrap_or(&self.id)
    }

    /// The database of a database-isolated tenant (default: its id).
    pub fn database_name(&self) -> &str {
        self.database.as_deref().unwrap_or(&self.id)
    }

    /// The branch of a branch-isolated tenant (default: its id).
    pub fn branch_name(&self) -> &str {
        self.branch.as_deref().unwrap_or(&self.id)
    }

    /// The tenant's connections are pooled apart from other tenants' (it has
    /// pool settings of its own).
    pub fn has_own_pool(&self) -> bool {
        self.pool_max_idle.is_some() || self.pool_max_connections.is_some()
    }

    /// This entry without its caps and budgets: what a SIGHUP cannot change.
    fn without_caps(&self) -> Self {
        Self {
            max_clients: None,
            max_active_queries: None,
            max_replay_bytes: None,
            max_journal_bytes: None,
            pool_max_idle: None,
            pool_max_connections: None,
            cache_tier: None,
            ..self.clone()
        }
    }
}

/// A schema name a tenant may be given: a plain identifier
/// (`[A-Za-z_][A-Za-z0-9_$]*`, at most 63 bytes). The proxy double-quotes it
/// in `search_path`, so its case is kept as written.
pub fn valid_tenant_schema(name: &str) -> bool {
    let mut chars = name.chars();
    name.len() <= 63
        && chars
            .next()
            .is_some_and(|c| c.is_ascii_alphabetic() || c == '_')
        && chars.all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '$')
}

/// The functions refused by default under row isolation
/// (`[multi_tenancy] refused_functions`): XML export of tables, queries,
/// cursors, schemas and databases; dblink; large-object import and export;
/// and server-side file reads.
pub const DEFAULT_REFUSED_FUNCTIONS: &[&str] = &[
    "table_to_xml",
    "table_to_xmlschema",
    "table_to_xml_and_xmlschema",
    "query_to_xml",
    "query_to_xmlschema",
    "query_to_xml_and_xmlschema",
    "cursor_to_xml",
    "cursor_to_xmlschema",
    "schema_to_xml",
    "schema_to_xmlschema",
    "schema_to_xml_and_xmlschema",
    "database_to_xml",
    "database_to_xmlschema",
    "database_to_xml_and_xmlschema",
    "dblink",
    "dblink_exec",
    "dblink_open",
    "dblink_fetch",
    "dblink_send_query",
    "lo_import",
    "lo_export",
    "pg_read_file",
    "pg_read_binary_file",
];

impl Default for MultiTenancyToml {
    fn default() -> Self {
        Self {
            enabled: false,
            identify_by: "application_name".to_string(),
            tenant_column: "tenant_id".to_string(),
            tenant_tables: Vec::new(),
            refused_functions: DEFAULT_REFUSED_FUNCTIONS
                .iter()
                .map(|f| f.to_string())
                .collect(),
            tenants: Vec::new(),
            tenant_settings: Vec::new(),
            schema_apply: SchemaApply::Startup,
            lock_search_path: true,
            max_clients_per_tenant: 0,
            tenant_max_clients: std::collections::BTreeMap::new(),
            max_active_queries_per_tenant: 0,
            tenant_max_active_queries: std::collections::BTreeMap::new(),
            active_query_wait_ms: 5000,
            idle_permit_timeout_ms: 0,
            max_replay_bytes_per_tenant: 0,
            tenant_max_replay_bytes: std::collections::BTreeMap::new(),
            max_journal_bytes_per_tenant: 0,
            tenant_max_journal_bytes: std::collections::BTreeMap::new(),
            unknown_tenant: UnknownTenantPolicy::Refuse,
            default_cache_tier: TenantCacheTier::All,
            tenant_cache_tiers: std::collections::BTreeMap::new(),
            quota_state_path: None,
            latency_histogram: false,
            latency_max_tenants: DEFAULT_TENANT_LATENCY_MAX_TENANTS,
        }
    }
}

impl MultiTenancyToml {
    /// This section with every per-tenant cap, byte budget and pool cap at
    /// its default: what is left is what a SIGHUP cannot change. Two
    /// sections equal here differ at most in the caps a reload may resize
    /// (`tenant_slots::TenantSlots::reload_caps`).
    pub fn without_caps(&self) -> Self {
        let defaults = Self::default();
        Self {
            tenant_settings: self
                .tenant_settings
                .iter()
                .map(TenantSpec::without_caps)
                .collect(),
            max_clients_per_tenant: defaults.max_clients_per_tenant,
            tenant_max_clients: defaults.tenant_max_clients,
            max_active_queries_per_tenant: defaults.max_active_queries_per_tenant,
            tenant_max_active_queries: defaults.tenant_max_active_queries,
            max_replay_bytes_per_tenant: defaults.max_replay_bytes_per_tenant,
            tenant_max_replay_bytes: defaults.tenant_max_replay_bytes,
            max_journal_bytes_per_tenant: defaults.max_journal_bytes_per_tenant,
            tenant_max_journal_bytes: defaults.tenant_max_journal_bytes,
            default_cache_tier: defaults.default_cache_tier,
            tenant_cache_tiers: defaults.tenant_cache_tiers,
            ..self.clone()
        }
    }

    /// The ids of the known tenants, in configuration order.
    pub fn tenant_ids(&self) -> impl Iterator<Item = &str> {
        let mut seen = std::collections::HashSet::new();
        self.tenants
            .iter()
            .map(String::as_str)
            .chain(self.tenant_settings.iter().map(|t| t.id.as_str()))
            .filter(move |id| seen.insert(*id))
    }

    /// Whether `tenant` is a known tenant id.
    pub fn knows(&self, tenant: &str) -> bool {
        self.tenants.iter().any(|t| t == tenant) || self.spec(tenant).is_some()
    }

    /// The entry of the known tenant `tenant`.
    pub fn spec(&self, tenant: &str) -> Option<&TenantSpec> {
        self.tenant_settings.iter().find(|t| t.id == tenant)
    }

    /// Every known tenant once, in order: the `tenants` ids (with their
    /// `tenant_settings` entry when there is one), then the
    /// `tenant_settings` entries `tenants` does not list.
    pub fn tenant_list(&self) -> Vec<TenantSpec> {
        let mut seen = std::collections::HashSet::with_capacity(
            self.tenants.len() + self.tenant_settings.len(),
        );
        let mut out = Vec::with_capacity(self.tenants.len() + self.tenant_settings.len());
        for id in &self.tenants {
            if seen.insert(id.as_str()) {
                out.push(
                    self.spec(id)
                        .cloned()
                        .unwrap_or_else(|| TenantSpec::from(id.as_str())),
                );
            }
        }
        for spec in &self.tenant_settings {
            if seen.insert(spec.id.as_str()) {
                out.push(spec.clone());
            }
        }
        out
    }

    /// A tenant uses an isolation other than `row`.
    pub fn has_non_row_tenants(&self) -> bool {
        self.tenant_settings
            .iter()
            .any(|t| t.isolation != TenantIsolation::Row)
    }

    /// The client-session cap of a known tenant (H-05): its entry's
    /// `max_clients`, else its `tenant_max_clients` override, else
    /// `max_clients_per_tenant`; 0 = none.
    pub fn client_cap(&self, tenant: &str) -> usize {
        self.spec(tenant)
            .and_then(|s| s.max_clients)
            .or_else(|| self.tenant_max_clients.get(tenant).copied())
            .unwrap_or(self.max_clients_per_tenant)
    }

    /// The active-query cap of a known tenant (ac858d61400b): its entry's
    /// `max_active_queries`, else its `tenant_max_active_queries` override,
    /// else `max_active_queries_per_tenant`; 0 = none.
    pub fn active_query_cap(&self, tenant: &str) -> usize {
        self.spec(tenant)
            .and_then(|s| s.max_active_queries)
            .or_else(|| self.tenant_max_active_queries.get(tenant).copied())
            .unwrap_or(self.max_active_queries_per_tenant)
    }

    /// The replay-byte budget of a known tenant (ac858d61400b): its entry's
    /// `max_replay_bytes`, else its `tenant_max_replay_bytes` override, else
    /// `max_replay_bytes_per_tenant`; 0 = none.
    pub fn replay_byte_cap(&self, tenant: &str) -> usize {
        self.spec(tenant)
            .and_then(|s| s.max_replay_bytes)
            .or_else(|| self.tenant_max_replay_bytes.get(tenant).copied())
            .unwrap_or(self.max_replay_bytes_per_tenant)
    }

    /// The recovery-journal memory budget of a known tenant: its entry's
    /// `max_journal_bytes`, else its `tenant_max_journal_bytes` override,
    /// else `max_journal_bytes_per_tenant`; zero is unlimited.
    pub fn journal_byte_cap(&self, tenant: &str) -> usize {
        self.spec(tenant)
            .and_then(|s| s.max_journal_bytes)
            .or_else(|| self.tenant_max_journal_bytes.get(tenant).copied())
            .unwrap_or(self.max_journal_bytes_per_tenant)
    }

    /// The backend-connection cap of a known tenant (its entry's
    /// `pool_max_connections`); 0 = none.
    pub fn pool_connection_cap(&self, tenant: &str) -> usize {
        self.spec(tenant)
            .and_then(|s| s.pool_max_connections)
            .unwrap_or(0)
    }

    /// The idle-connection cap per identity of a known tenant (its entry's
    /// `pool_max_idle`); 0 = `[pool_mode] max_pool_size`.
    pub fn pool_idle_cap(&self, tenant: &str) -> usize {
        self.spec(tenant).and_then(|s| s.pool_max_idle).unwrap_or(0)
    }

    /// The result-cache tier of a tenant (`SUP-113`): its entry's
    /// `cache_tier`, else its `tenant_cache_tiers` override, else
    /// `default_cache_tier`.
    pub fn cache_tier(&self, tenant: &str) -> TenantCacheTier {
        self.spec(tenant)
            .and_then(|s| s.cache_tier)
            .or_else(|| self.tenant_cache_tiers.get(tenant).copied())
            .unwrap_or(self.default_cache_tier)
    }

    /// `[multi_tenancy]` validation (W07): tenant entries, where each cap is
    /// set, isolation settings and the identity non-row isolation needs.
    fn validate(&self, config: &ProxyConfig) -> Result<()> {
        let mut seen = std::collections::BTreeSet::new();
        // `tenants` ids: 3.0 accepted any spelling and repeats, so these are
        // warned about, not refused.
        let mut ids = std::collections::BTreeSet::new();
        for id in &self.tenants {
            if id.is_empty() || id.contains(['\0', '\\']) {
                tracing::warn!(
                    "multi_tenancy.tenants: tenant id {id:?} is empty or contains a NUL byte or a \
                     backslash; no client can be identified as it"
                );
            }
            if !ids.insert(id.as_str()) {
                tracing::warn!("multi_tenancy.tenants: tenant {id:?} is listed twice");
            }
        }
        for t in &self.tenant_settings {
            if t.id.is_empty() {
                return Err(ProxyError::Config(
                    "multi_tenancy.tenant_settings: a tenant id must not be empty".to_string(),
                ));
            }
            if t.id.contains(['\0', '\\']) {
                return Err(ProxyError::Config(format!(
                    "multi_tenancy.tenant_settings: tenant id {:?} contains a NUL byte or a backslash",
                    t.id
                )));
            }
            if !seen.insert(t.id.as_str()) {
                return Err(ProxyError::Config(format!(
                    "multi_tenancy.tenant_settings: tenant {:?} is listed twice",
                    t.id
                )));
            }
            for (key, entry, map) in [
                ("max_clients", t.max_clients, &self.tenant_max_clients),
                (
                    "max_active_queries",
                    t.max_active_queries,
                    &self.tenant_max_active_queries,
                ),
                (
                    "max_replay_bytes",
                    t.max_replay_bytes,
                    &self.tenant_max_replay_bytes,
                ),
                (
                    "max_journal_bytes",
                    t.max_journal_bytes,
                    &self.tenant_max_journal_bytes,
                ),
            ] {
                if entry.is_some() && map.contains_key(&t.id) {
                    return Err(ProxyError::Config(format!(
                        "multi_tenancy: tenant {:?} sets {key} in its tenant_settings entry and in \
                         multi_tenancy.tenant_{key}; keep one",
                        t.id
                    )));
                }
            }
            if t.cache_tier.is_some() && self.tenant_cache_tiers.contains_key(&t.id) {
                return Err(ProxyError::Config(format!(
                    "multi_tenancy: tenant {:?} sets cache_tier in its tenant_settings entry and in \
                     multi_tenancy.tenant_cache_tiers; keep one",
                    t.id
                )));
            }
            let max_permits = tokio::sync::Semaphore::MAX_PERMITS;
            for (key, value) in [
                ("max_clients", t.max_clients),
                ("max_active_queries", t.max_active_queries),
                ("pool_max_connections", t.pool_max_connections),
            ] {
                if value.is_some_and(|v| v > max_permits) {
                    return Err(ProxyError::Config(format!(
                        "multi_tenancy.tenant_settings: tenant {:?}: {key} must be <= {max_permits}",
                        t.id
                    )));
                }
            }
            if t.pool_max_idle == Some(0) {
                return Err(ProxyError::Config(format!(
                    "multi_tenancy.tenant_settings: tenant {:?}: pool_max_idle must be >= 1",
                    t.id
                )));
            }
            // Each name belongs to one isolation; on another it would not
            // be read.
            for (key, set, needs) in [
                ("schema", t.schema.is_some(), TenantIsolation::Schema),
                ("database", t.database.is_some(), TenantIsolation::Database),
                ("branch", t.branch.is_some(), TenantIsolation::Branch),
            ] {
                if set && t.isolation != needs {
                    return Err(ProxyError::Config(format!(
                        "multi_tenancy.tenant_settings: tenant {:?}: {key} is only read with isolation = \
                         {:?}",
                        t.id,
                        format!("{needs:?}").to_ascii_lowercase()
                    )));
                }
            }
            match t.isolation {
                TenantIsolation::Row => {}
                TenantIsolation::Schema => {
                    if !valid_tenant_schema(t.schema_name()) {
                        return Err(ProxyError::Config(format!(
                            "multi_tenancy.tenant_settings: tenant {:?}: schema {:?} must be a plain \
                             identifier ([A-Za-z_][A-Za-z0-9_$]*, at most 63 bytes)",
                            t.id,
                            t.schema_name()
                        )));
                    }
                }
                TenantIsolation::Database => {
                    let db = t.database_name();
                    if db.is_empty() || db.len() > 63 || db.contains('\0') {
                        return Err(ProxyError::Config(format!(
                            "multi_tenancy.tenant_settings: tenant {:?}: database {db:?} must be 1 to 63 \
                             bytes without a NUL",
                            t.id
                        )));
                    }
                }
                TenantIsolation::Branch => {
                    if !crate::branch::valid_ident(t.branch_name()) {
                        return Err(ProxyError::Config(format!(
                            "multi_tenancy.tenant_settings: tenant {:?}: branch {:?} is not a valid branch \
                             name (letters, digits and '_', not starting with a digit, at most 63)",
                            t.id,
                            t.branch_name()
                        )));
                    }
                }
            }
        }
        if let Some(unknown) = self.tenant_cache_tiers.keys().find(|k| !self.knows(k)) {
            return Err(ProxyError::Config(format!(
                "multi_tenancy.tenant_cache_tiers names {unknown:?}, which is not in multi_tenancy.tenants"
            )));
        }
        if self.latency_max_tenants == 0 || self.latency_max_tenants > MAX_TENANT_LATENCY_TENANTS {
            return Err(ProxyError::Config(format!(
                "multi_tenancy.latency_max_tenants must be in 1..={MAX_TENANT_LATENCY_TENANTS}, got {}",
                self.latency_max_tenants
            )));
        }
        if self
            .quota_state_path
            .as_deref()
            .is_some_and(|p| p.trim().is_empty())
        {
            return Err(ProxyError::Config(
                "multi_tenancy.quota_state_path must not be empty".to_string(),
            ));
        }
        if !self.enabled || !self.has_non_row_tenants() {
            return Ok(());
        }
        // A schema, database or branch is chosen by the tenant's identity:
        // one the client picks freely (an `application_name`) would let it
        // pick another tenant's. Under `[auth]` identity modes, `tenant_binding`
        // (`verify` or `from_claim`) binds the tenant to the verified credential.
        if config.auth.mode.is_identity() {
            if !matches!(
                config.auth.tenant_binding,
                TenantBinding::Verify | TenantBinding::FromClaim
            ) {
                return Err(ProxyError::Config(format!(
                    "multi_tenancy: schema, database and branch isolation with auth.mode = {:?} \
                     require auth.tenant_binding = \"verify\" or \"from_claim\" so clients cannot \
                     choose another tenant's isolated target",
                    config.auth.mode.as_str()
                )));
            }
        } else if !matches!(self.identify_by.as_str(), "user" | "database") {
            return Err(ProxyError::Config(format!(
                "multi_tenancy: schema, database and branch isolation need a tenant identity \
                 the client cannot choose freely: identify_by = \"user\" (authenticated) or \
                 \"database\" (authorized by the backend), not {:?}",
                self.identify_by
            )));
        }
        // The mirror (and its migration cutover) replays every session's
        // statements on one database with one search_path.
        if config.mirror.enabled {
            return Err(ProxyError::Config(
                "multi_tenancy: schema, database and branch isolation cannot be combined with \
                 [mirror] enabled = true: the mirror and its cutover target have one database \
                 and search_path for every session"
                    .to_string(),
            ));
        }
        // Without the feature no session is pinned to its tenant, so every
        // tenant would reach the shared database and schema.
        if !cfg!(feature = "multi-tenancy") {
            return Err(ProxyError::Config(
                "multi_tenancy: schema, database and branch isolation need the `multi-tenancy` \
                 cargo feature, which this build lacks: every tenant would reach the shared \
                 database and schema"
                    .to_string(),
            ));
        }
        Ok(())
    }
}

/// A single SQL-rewrite rule in TOML form. Maps to a `rewriter::RewriteRule`:
/// `match_table`/`match_regex` choose which queries it applies to (default: all),
/// and the first set transformation field is applied.
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(default)]
pub struct RewriteRuleToml {
    /// Apply to queries referencing this table.
    pub match_table: Option<String>,
    /// Apply to queries matching this regex.
    pub match_regex: Option<String>,
    /// Rewrite `match_table` -> this table name.
    pub replace_table_with: Option<String>,
    /// Append `AND <expr>` to the query's WHERE clause.
    pub append_where: Option<String>,
    /// Add a `LIMIT n` to an unbounded query.
    pub add_limit: Option<u32>,
}

/// SQL query-rewriting configuration (always present). Converted to a
/// `rewriter::QueryRewriter` at startup; only active when the `query-rewriting`
/// feature is compiled in AND `enabled = true`.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct QueryRewriteToml {
    /// Rewrite query SQL on the path per the rules below. Default `false`.
    pub enabled: bool,
    /// Ordered rewrite rules.
    pub rules: Vec<RewriteRuleToml>,
}

/// Where the query cache learns about committed writes (C-02).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum CacheInvalidationSource {
    /// Writes that pass through this proxy only (commit-aware, C-02).
    #[default]
    Proxy,
    /// Also the database's committed changes from a `pgoutput` logical
    /// replication slot, so writes that bypass this proxy invalidate too.
    Logical,
}

/// How the semantic tier (L3) matches a statement (`[cache] semantic_match`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum SemanticMatch {
    /// The statement text exactly as the backend receives it (hint comments
    /// included): a hit needs the same text, still of the tier's grammar.
    /// Sound on every backend.
    #[default]
    Verbatim,
    /// The canonical form (keyword case, whitespace, hint comments, the
    /// relation alias and `AS` folded), which assumes PostgreSQL semantics.
    /// Off (nothing stored or served) once a backend reports a HeliosDB
    /// `server_version`.
    Canonical,
}

impl SemanticMatch {
    /// The `semantic_match` value as written in `proxy.toml`.
    pub fn as_str(self) -> &'static str {
        match self {
            SemanticMatch::Verbatim => "verbatim",
            SemanticMatch::Canonical => "canonical",
        }
    }
}

/// How the query cache's L2 tier stores a payload (`[cache] l2_compression`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum CacheCompression {
    /// As received (the default): an L2 hit costs no decompression.
    #[default]
    None,
    /// LZ4 block compression: fast, a moderate ratio.
    Lz4,
    /// zstd at `l2_zstd_level`: a better ratio, slower to compress.
    Zstd,
    /// Size-tiered adaptive compression: LZ4 for `[l2_compression_min_bytes,
    /// l2_adaptive_zstd_min_bytes)`, zstd at `l2_zstd_level` for larger payloads,
    /// keeping raw whenever compression fails to shrink by at least ~5%.
    Adaptive,
}

impl CacheCompression {
    /// The `l2_compression` value as written in `proxy.toml`.
    pub fn as_str(self) -> &'static str {
        match self {
            CacheCompression::None => "none",
            CacheCompression::Lz4 => "lz4",
            CacheCompression::Zstd => "zstd",
            CacheCompression::Adaptive => "adaptive",
        }
    }
}

/// Admission policy when L2 warm cache must admit an entry under pressure (`PX-P08` / `C-09`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum CacheAdmissionPolicy {
    /// Admit every cacheable result (default, preserves 3.2 behavior).
    #[default]
    Always,
    /// Frequency-filtered admission (4-bit Count-Min Sketch + Doorkeeper):
    /// reject one-hit wonders when at capacity if an eviction victim is hotter.
    Tinylfu,
}

impl CacheAdmissionPolicy {
    /// The `admission_policy` value as written in `proxy.toml`.
    pub fn as_str(self) -> &'static str {
        match self {
            CacheAdmissionPolicy::Always => "always",
            CacheAdmissionPolicy::Tinylfu => "tinylfu",
        }
    }
}

/// Upper bound of `[cache] l1_max_entries`: a connection's L1 allocates its
/// index for that many entries (about 20-40 bytes each) at its first cached
/// read, so 100000 costs up to 4 MiB per connection.
pub const CACHE_L1_MAX_ENTRIES_CEILING: u64 = 100_000;

/// Upper bound of `[cache] l1_max_bytes` (per connection) and of
/// `l2_compression_min_bytes`: 1 GiB, far above any result the cache stores
/// (`max_result_bytes` defaults to 1 MiB).
pub const CACHE_ENTRY_BYTES_CEILING: u64 = 1 << 30;

/// Upper bound of `[cache] l2_evict_headroom_pct`: an eviction pass frees at
/// most half the L2 budget beyond what a store needs.
pub const CACHE_L2_EVICT_HEADROOM_PCT_MAX: u8 = 50;

/// Upper bound of `[cache] l2_max_bytes`, the shared L2 budget: 1 TiB.
pub const CACHE_L2_MAX_BYTES_CEILING: u64 = 1 << 40;

/// Accepted `[cache] l2_zstd_level` values: zstd's regular levels without
/// the ultra levels 20-22, which need a much larger window per compression.
pub const CACHE_ZSTD_LEVELS: std::ops::RangeInclusive<i32> = 1..=19;

/// Upper bound of `[cache] semantic_max_statement_bytes` (1 MiB): the
/// semantic tier's grammar parse that key bounds takes about a hundred times
/// the statement's size, transiently, on the connection's task, and it also
/// runs for unhinted reads where a `[[cache.tables]]` TTL exceeds
/// `ttl_secs`. A statement at the bound costs about 100 MiB; a higher one
/// would let one client statement take gigabytes.
pub const SEMANTIC_MAX_STATEMENT_BYTES_CEILING: usize = 1 << 20;

/// Upper bound of `[cache] refresh_ahead_claim_timeout_ms` (one hour): a claim
/// held longer only delays the takeover of a lost claimant.
pub const REFRESH_AHEAD_CLAIM_TIMEOUT_MS_CEILING: u64 = 3_600_000;

/// Upper bound of `[cache] heatmap_buckets × heatmap_max_tables`: every table
/// the heatmap tracks holds one 72-byte slot per bucket, so this caps it at
/// 288 MiB (the defaults, 288 × 1024, take about 20 MiB with 1024 tables
/// tracked; a table's slots are allocated when it is first seen).
pub const CACHE_HEATMAP_MAX_SLOTS: usize = 1 << 22;

/// `[cache] extended_protocol`: which extended-protocol reads the query cache
/// answers. Written `"off"`, `"hint"` or `"on"`; `false` and `true` read as
/// `"off"` and `"on"`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ExtendedProtocolCache {
    /// None: every extended batch goes to the backend.
    Off,
    /// Only a statement whose text carries the cache hint `helios:cache=on`
    /// (also `yes`, `true`, `enable`, `all`).
    #[default]
    Hint,
    /// Every read a simple query's lookup would take.
    On,
}

impl ExtendedProtocolCache {
    fn as_str(self) -> &'static str {
        match self {
            Self::Off => "off",
            Self::Hint => "hint",
            Self::On => "on",
        }
    }
}

impl Serialize for ExtendedProtocolCache {
    fn serialize<S: serde::Serializer>(
        &self,
        serializer: S,
    ) -> std::result::Result<S::Ok, S::Error> {
        serializer.serialize_str(self.as_str())
    }
}

impl<'de> Deserialize<'de> for ExtendedProtocolCache {
    fn deserialize<D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> std::result::Result<Self, D::Error> {
        struct Mode;
        impl serde::de::Visitor<'_> for Mode {
            type Value = ExtendedProtocolCache;
            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("\"off\", \"hint\", \"on\", false or true")
            }
            fn visit_bool<E: serde::de::Error>(
                self,
                on: bool,
            ) -> std::result::Result<Self::Value, E> {
                Ok(if on {
                    ExtendedProtocolCache::On
                } else {
                    ExtendedProtocolCache::Off
                })
            }
            fn visit_str<E: serde::de::Error>(
                self,
                word: &str,
            ) -> std::result::Result<Self::Value, E> {
                match word {
                    "off" => Ok(ExtendedProtocolCache::Off),
                    "hint" => Ok(ExtendedProtocolCache::Hint),
                    "on" => Ok(ExtendedProtocolCache::On),
                    other => Err(E::invalid_value(serde::de::Unexpected::Str(other), &self)),
                }
            }
        }
        deserializer.deserialize_any(Mode)
    }
}

/// How cached reads discover the relations their rows depend on
/// (`[cache] dependency_resolution`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DependencyResolution {
    /// Walk `pg_rewrite`, `pg_depend`, `pg_policy`, and `pg_inherits` in the
    /// backend catalog so views, RLS policies, and partition hierarchies
    /// invalidate on writes to any underlying relation.
    Catalog,
    /// Depend only on the relation names extracted from the SQL text.
    Off,
}

impl DependencyResolution {
    /// TOML string representation (`"catalog"` or `"off"`).
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Catalog => "catalog",
            Self::Off => "off",
        }
    }
}

/// Policy when a backend cannot run the catalog dependency resolver
/// (`[cache] dependency_resolution_unsupported`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum DependencyResolutionUnsupported {
    /// Default (fail-closed for caching): execute natively and bypass caching
    /// relation reads on that scope for `dependency_resolution_ttl_secs`.
    #[default]
    Bypass,
    /// Fall back to invalidating by the relation names extracted from SQL text.
    Names,
    /// Refuse relation reads with PostgreSQL SQLSTATE `0A000`.
    Refuse,
}

impl DependencyResolutionUnsupported {
    /// TOML string representation (`"bypass"`, `"names"`, or `"refuse"`).
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Bypass => "bypass",
            Self::Names => "names",
            Self::Refuse => "refuse",
        }
    }
}

/// Upper bound of `[cache] dependency_resolution_max_entries` (~4M entries).
pub const DEPENDENCY_RESOLUTION_MAX_ENTRIES_CEILING: usize = 1 << 22;
/// Upper bound of `[cache] dependency_resolution_ttl_secs` (one day).
pub const DEPENDENCY_RESOLUTION_TTL_SECS_CEILING: u64 = 86_400;
/// Upper bound of `[cache] single_flight_wait_ms` (one hour).
pub const SINGLE_FLIGHT_WAIT_MS_CEILING: u64 = 3_600_000;

/// Query-result cache configuration (TOML-friendly, always present). Converted
/// to `crate::cache::CacheConfig` at startup (L1 hot / L2 warm, and the L3
/// semantic tier when `semantic_enabled`) and only active when the
/// `query-cache` feature is compiled in AND `enabled = true`. Applied at
/// startup only: a SIGHUP keeps the running section (with a warning), except
/// `max_cacheable_response_bytes`, which every read takes from the live
/// config (the `[edge]` cache's per-entry ceiling follows it).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct CacheToml {
    /// Serve read SELECT results from an in-process L1/L2 cache. Default `false`.
    pub enabled: bool,
    /// Vouch that arbitrary backend reads accepted by every other cache guard
    /// may be skipped safely (including hidden per-read actions or volatility)
    /// and depend only on the proved context and
    /// declared/observed invalidation dependencies. Applies to query and edge
    /// caches independently of TR. False restricts caching to tiny scalar
    /// integer SELECTs; other SQL executes natively. Startup only.
    pub trust_backend_read_effects: bool,
    /// Reuse a backend settings proof for this physical connection. Enabling
    /// this requires the operator to guarantee its effective context never
    /// changes (including backend configuration reloads). Default false:
    /// verify before each lookup and again before publishing a native fill.
    pub backend_context_immutable: bool,
    /// How long a backend connection's settings proof is reused for later
    /// cached reads on it, in milliseconds. The proof is taken again sooner
    /// when anything other than a proven cacheable read reaches that
    /// connection (a write, a `SET`, any statement that may change its
    /// settings, a `FunctionCall`) or a ParameterStatus is relayed. A backend
    /// configuration reload reaches cached reads within this time. `0` proves
    /// before every lookup and again before every fill, as before 3.0.0.
    /// Default 1000. Ignored with `backend_context_immutable`. Takes effect
    /// on reload.
    pub proof_ttl_ms: u64,
    /// Which extended-protocol reads (a prepared statement's
    /// Bind/Execute/Sync, or an unnamed Parse/Bind/Execute/Sync) the query
    /// cache answers as well: `"hint"` (the default) only a statement whose
    /// text asks with `/*helios:cache=on*/`, `"on"` (or `true`) every read a
    /// simple query's lookup would take, `"off"` (or `false`) none. An entry
    /// is keyed by the statement text, its declared parameter types, the
    /// bound parameter values and their format codes, and the result format
    /// codes, so a text and a binary result never share one. Startup only.
    pub extended_protocol: ExtendedProtocolCache,
    /// Maximum bytes accepted for the complete backend settings proof, also
    /// capped by limits.max_pending_bytes. Default 512 KiB; must be positive.
    pub max_backend_context_bytes: usize,
    /// Time-to-live for cached results, seconds.
    pub ttl_secs: u64,
    /// Maximum single result size to cache, bytes (larger results bypass).
    pub max_result_bytes: usize,
    /// Maximum retained inferred/declared dependency names per result.
    /// Larger or unreadable sets bypass caching. Default 64; positive.
    pub max_dependency_tables: usize,
    /// How cached reads discover underlying relation dependencies (`"catalog"`
    /// or `"off"`). When omitted (`None`), defaults to `"catalog"` when
    /// `trust_backend_read_effects = true`, and `"off"` otherwise.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dependency_resolution: Option<DependencyResolution>,
    /// Policy when a backend cannot execute the catalog dependency resolver:
    /// `"bypass"` (default), `"names"`, or `"refuse"`.
    pub dependency_resolution_unsupported: DependencyResolutionUnsupported,
    /// TTL (seconds) for cached relation-dependency and unsupported-scope
    /// entries (`1..=86_400`). Default `300`.
    pub dependency_resolution_ttl_secs: u64,
    /// Maximum entries retained across the sharded `DependencyMap`
    /// (`1..=4_194_304`). Default `4096`.
    pub dependency_resolution_max_entries: usize,
    /// Collapse concurrent cold misses for the same scoped cache key into one
    /// backend execution (`PX-P03`). Default `false` (preserves 3.1 behavior).
    pub single_flight: bool,
    /// Maximum milliseconds a follower waits on an active single-flight miss
    /// before falling back to its own backend fetch (`0..=3_600_000`).
    /// Default `250`.
    pub single_flight_wait_ms: u64,
    /// Hard ceiling, in bytes, on the response the proxy is willing to buffer
    /// in memory while streaming a cacheable read to the client.
    ///
    /// Deliberately SHARED by both response caches (query-cache and the
    /// edge-proxy result cache): the data path captures the backend response
    /// exactly once and hands the same buffer to whichever cache is armed, so
    /// one ceiling bounds the capture regardless of which section enabled it.
    /// It therefore applies even when `[cache] enabled = false`, as long as
    /// `[edge]` is caching reads.
    ///
    /// Once a response crosses this bound the capture buffer is dropped and the
    /// response is marked non-cacheable; the bytes already streamed to the
    /// client are unaffected (the client always receives the full, unmodified
    /// response). Default 4 MiB — comfortably above the 1 MiB default
    /// `max_result_bytes` so it never masks that knob, while bounding the
    /// per-session transient to a few MiB instead of a whole result set.
    /// MUST be > 0.
    pub max_cacheable_response_bytes: usize,
    /// `proxy` (default): only writes through this proxy invalidate.
    /// `logical`: also every committed change the database decodes into a
    /// `pgoutput` logical replication slot (other proxies, direct
    /// connections, triggers, cron jobs). Needs `wal_level = logical` on the
    /// database, a publication (`logical_publication`) and `logical_dsn`.
    pub invalidation_source: CacheInvalidationSource,
    /// libpq-style DSN (`host=... port=... user=... password=... dbname=...`)
    /// of a role with REPLICATION on the primary, for the logical source's
    /// own connection (separate from data-path credentials).
    pub logical_dsn: String,
    /// Logical replication slot (created with the `pgoutput` plugin if
    /// missing). Lower-case identifier. Default `heliosdb_proxy_cache`. Use
    /// one slot per proxy instance: reading a slot consumes its changes.
    pub logical_slot: String,
    /// Publication the slot decodes; must exist (e.g. `CREATE PUBLICATION
    /// heliosdb_proxy_cache FOR ALL TABLES`). Default `heliosdb_proxy_cache`.
    pub logical_publication: String,
    /// Milliseconds between polls of the slot: the bound on how long a write
    /// that bypassed the proxy can still be served from cache. Default 1000.
    pub logical_feedback_ms: u64,
    /// Changes read per poll (whole transactions; a full batch is followed by
    /// an immediate next poll). Default 10000.
    pub logical_max_changes_per_poll: u64,
    /// A slot lagging more than this many bytes behind the primary's WAL
    /// invalidates the whole cache (and is logged as an error): an unread
    /// slot also retains WAL on the primary. Default 1 GiB.
    pub logical_max_slot_lag_bytes: u64,
    /// When L2 is full and writes have retired entries, one eviction pass
    /// sheds them all on the `cache-reclaim` thread; it removes this many
    /// per step (`0` = all at once). Default 1024.
    pub l2_shed_batch: usize,
    /// Pause between those steps, microseconds (`0` = none). Spreads a shed
    /// of a whole retired working set (10^5-10^6 entries) so it does not
    /// contend with concurrent readers at full rate for its whole duration.
    /// Default 2000.
    pub l2_shed_pause_us: u64,
    /// When L2 is full, an eviction pass frees this percentage of
    /// `l2_max_bytes` beyond what the store needs, least recently used
    /// entries first, so one scan of the map makes room for many stores.
    /// Range 0..=50 ([`CACHE_L2_EVICT_HEADROOM_PCT_MAX`]). Default 5.
    pub l2_evict_headroom_pct: u8,
    /// Entries each client connection's L1 holds at most (least recently
    /// used evicted first). Range 1..=100000
    /// ([`CACHE_L1_MAX_ENTRIES_CEILING`]). Default 500.
    pub l1_max_entries: usize,
    /// Bytes each client connection's L1 retains at most (payloads, query
    /// texts and per-entry overhead; least recently used evicted first).
    /// Range 1..=1073741824 ([`CACHE_ENTRY_BYTES_CEILING`]). Default 32 MiB.
    pub l1_max_bytes: usize,
    /// Bytes the shared L2 retains at most, counted at the stored size (a
    /// compressed payload counts its compressed bytes). Range
    /// 1..=1099511627776 ([`CACHE_L2_MAX_BYTES_CEILING`]). Default 256 MiB.
    pub l2_max_bytes: usize,
    /// How L2 stores a payload of at least `l2_compression_min_bytes`:
    /// `"none"` (default), `"lz4"`, `"zstd"`, or `"adaptive"` (LZ4 below
    /// `l2_adaptive_zstd_min_bytes`, zstd at/above it, keeping raw unless
    /// compressed size shrinks meaningfully).
    pub l2_compression: CacheCompression,
    /// Smallest payload, in bytes, that `l2_compression` compresses. Range
    /// 1..=1073741824 ([`CACHE_ENTRY_BYTES_CEILING`]). Default 4096.
    pub l2_compression_min_bytes: usize,
    /// Payload threshold (bytes) above which `l2_compression = "adaptive"`
    /// switches from LZ4 to zstd (`>= l2_compression_min_bytes` when adaptive).
    /// Default 32768 (32 KiB).
    pub l2_adaptive_zstd_min_bytes: usize,
    /// zstd level of `l2_compression = "zstd"` / `"adaptive"`. Range 1..=19
    /// ([`CACHE_ZSTD_LEVELS`]). Default 3.
    pub l2_zstd_level: i32,
    /// L2 admission filter at capacity (`"always"` default, or `"tinylfu"`
    /// to filter cold one-hit wonders via a 4-bit frequency sketch).
    pub admission_policy: CacheAdmissionPolicy,
    /// Approximate number of 4-bit counters in the TinyLFU frequency sketch
    /// (when `admission_policy = "tinylfu"`). Default 65536.
    pub admission_sketch_counters: usize,
    /// Read-only queries to pre-warm into the result cache on daemon startup
    /// (`PX-P08` / `C-09`). Default empty.
    pub warm_queries: Vec<String>,
    /// Database name recorded in [`CacheContext`] when running startup
    /// `warm_queries`. Defaults to the primary node's probe database.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub warm_database: Option<String>,
    /// Replicate / invalidate L2 entries across peer proxy instances using the
    /// `distribcache` L3 mesh (`PX-W09`). Off by default.
    pub peer_mesh_enabled: bool,
    /// Optional local TCP address (`host:port`) to serve peer `distribcache`
    /// mesh requests when `peer_mesh_enabled = true`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub peer_mesh_listen: Option<String>,
    /// Shared HMAC secret authenticating cache peer-mesh invalidation and sync
    /// frames. Required when `peer_mesh_listen` is bound on a non-loopback
    /// address. Default `None`.
    #[serde(default, skip_serializing)]
    pub peer_mesh_secret: Option<String>,
    /// Peer TCP addresses (`host:port`) in the `distribcache` mesh.
    pub peer_mesh_peers: Vec<String>,
    /// Replication factor across `peer_mesh_peers` (`>= 1`, default `1`).
    pub peer_mesh_replication_factor: u32,
    /// Turn on the semantic tier (L3) when `enabled = true`. Only
    /// simple-protocol reads whose cache hints carry `cache=semantic` (also
    /// `semantic`, `cache=l3`, `cache=vector`) use it, only after L1 and L2
    /// miss, and only single-table SELECTs of its grammar (an allow-list:
    /// columns and `count`/`sum`/`min`/`max`/`avg`, one relation,
    /// `AND`/`OR`/`NOT` comparisons with literals, `IS`, `IN`, `BETWEEN`,
    /// `LIKE`/`ILIKE`, `GROUP BY`/`ORDER BY` on columns, `LIMIT`/`OFFSET`);
    /// any other statement uses L1/L2 only. How a read matches an entry is
    /// `semantic_match`. That needs no embedding endpoint. Put the hint
    /// after the statement, or enable `[routing_hints]` (with `strip_hints`)
    /// for a leading one. Without `enabled` it only logs a warning. Default
    /// `false`.
    pub semantic_enabled: bool,
    /// How the semantic tier matches a read: `"verbatim"` (default) serves
    /// only an entry stored for the same statement text as the backend
    /// receives it (hint comments included), still of the tier's grammar;
    /// `"canonical"` (PostgreSQL semantics only) serves an entry with the
    /// same canonical form: hint comments, whitespace, keyword case, `!=` /
    /// `<>`, the relation's alias and `AS` in FROM, and which alias a column
    /// qualifier uses do not matter; names keep their case (relation, schema,
    /// columns, output labels, `ORDER BY` / `GROUP BY` keys), a qualifier
    /// must be spelled exactly like the alias (or, without one, the
    /// relation), whether a column is qualified matters (`t.f` may call the
    /// function `f(t)`), and any other comment makes the statement
    /// ineligible; literals, operators, the relation with its schema,
    /// ordering as written and limits must be identical. HeliosDB-Nano and
    /// HeliosDB-Lite re-read the raw text, so once a backend reports a
    /// HeliosDB `server_version` the canonical tier neither stores nor
    /// serves (counted in `semantic_ineligible`, one warning). A
    /// `semantic_similarity_threshold` below `1.0` needs `"canonical"`.
    pub semantic_match: SemanticMatch,
    /// Minimum cosine similarity of the embeddings of two column names for a
    /// bare select-list column (in a statement without `DISTINCT` or
    /// `GROUP BY`) to be served from an entry
    /// that lists the other column at the same position (an approximate hit,
    /// counted in `semantic_approximate_hits`). CAUTION: below `1.0` such a
    /// hit returns the values of a DIFFERENT column at that position (the
    /// stored statement's rows, never other rows), under the stored column's
    /// name. Default `1.0`: exact canonical matches only, and the embedding
    /// endpoint is never contacted. Must be finite, > 0 and <= 1; below `1.0`
    /// it needs `semantic_match = "canonical"` (substitution works on the
    /// canonical form).
    pub semantic_similarity_threshold: f64,
    /// Maximum semantic entries (the whole tier), and maximum remembered
    /// column-name embeddings. Entries are evicted oldest-inserted first
    /// within each of the tier's shards (`semantic_max_entries / 32` rounded
    /// down to a power of two, 1 to 64), so only approximately in insertion
    /// order across the tier. Must be >= 1. Default 5000.
    pub semantic_max_entries: usize,
    /// Maximum entries kept for one statement shape that differ only in
    /// their bare select-list columns; a full shape replaces its oldest. This
    /// bounds the cost of one lookup. Range 1..=1024. Default 16.
    pub semantic_max_variants: usize,
    /// Byte budget for semantic entries plus remembered embeddings. The
    /// embeddings take at most a quarter of it and yield first (least
    /// recently used first); entries are evicted oldest first only while they
    /// alone exceed it, never to make room for embeddings. A result whose
    /// entry alone exceeds it is not stored in the tier (counted in
    /// `semantic_too_large`; startup warns when it is below
    /// `max_result_bytes`). `0` means no byte budget (`semantic_max_entries`
    /// still bounds both). Default 64 MiB.
    pub semantic_max_bytes: usize,
    /// Upper bound on a semantic entry's lifetime, seconds: its TTL is
    /// min(hint TTL, table TTL or `ttl_secs`, this). Must be >= 1. Default
    /// 3600.
    pub semantic_ttl_secs: u64,
    /// Base URL of an Ollama-compatible embedding service; requests go to
    /// `POST {url}/api/embeddings` with `{"model", "prompt"}`. Must be http
    /// or https with a host, and no user, password, query or fragment, no
    /// leading or trailing whitespace and no control characters; a
    /// trailing `/` is ignored and system HTTP proxies are not used. It only
    /// ever receives the column names of stored results (in clear text over
    /// http), in the background, never on a client's read path. Default
    /// `http://localhost:11434`.
    pub semantic_embedding_endpoint: String,
    /// Embedding model name sent with each request. Must be non-empty, with
    /// no control characters. Default `all-minilm`.
    pub semantic_embedding_model: String,
    /// Expected embedding length. A response of another length, or larger
    /// than `dim * 32 + 4096` bytes, counts as an endpoint failure (it is no
    /// longer padded). Range 1..=65536. Default 384.
    pub semantic_embedding_dim: usize,
    /// Total time limit (DNS, connect, body) of one background embedding
    /// call, milliseconds. It bounds how long a permit is held; reads never
    /// wait on it. Range 1..=60000. Default 5000.
    pub semantic_embedding_timeout_ms: u64,
    /// Maximum background embedding calls in flight. When none is free the
    /// call is skipped (counted in `semantic_embed_skipped`); nothing waits.
    /// Range 1..=256. Default 4.
    pub semantic_embedding_concurrency: usize,
    /// After an endpoint failure (error, timeout, non-2xx, bad JSON, wrong
    /// dimension, oversized body), no embedding call is made for this many
    /// seconds; then exactly one call probes the endpoint. Exact canonical
    /// hits continue meanwhile. Range 1..=86400. Default 30.
    pub semantic_embedding_retry_secs: u64,
    /// Longest statement, in bytes, that the semantic tier's grammar is
    /// parsed for. A longer one is not parsed at all (the tokens and the
    /// parse take about a hundred times the text, transiently): it never uses
    /// the semantic tier (counted as ineligible when hinted), and a
    /// `[[cache.tables]]` TTL longer than `ttl_secs` never applies to it (a
    /// shorter one still does, through the text scan). Applies whether or
    /// not the tier is enabled. Range 1..=1048576
    /// ([`SEMANTIC_MAX_STATEMENT_BYTES_CEILING`]: a statement at the bound
    /// parses in about 100 MiB). Default 16384.
    pub semantic_max_statement_bytes: usize,
    /// Refresh-ahead: once a shared (L2) entry's age reaches this fraction of
    /// its TTL, exactly one read of it is treated as a miss and refills it on
    /// its own backend connection (single flight), while every other read is
    /// still served the entry until the refill lands or the TTL ends. A hot
    /// key then never stampedes the backend at expiry and its reads never
    /// see an expiry miss, for one extra backend read per hot entry per TTL.
    /// Applies to L1/L2 entries (not L3). `0` (default) is off; otherwise in
    /// (0, 1), e.g. `0.8`.
    pub refresh_ahead_ratio: f64,
    /// How long a refresh-ahead claim holds, milliseconds: a claimant whose
    /// refill has neither been stored nor failed by then (a slow statement, a
    /// lost task) is taken over by the next read that finds the entry due,
    /// so it never blocks refreshes. Range 1..=3600000. Default 5000.
    pub refresh_ahead_claim_timeout_ms: u64,
    /// Keep a per-table heatmap of the cache (hits, misses, expiries,
    /// stores, write invalidations, stale and raced fills, in time buckets)
    /// with recommendations, served at `GET /api/cache/heatmap`. Needs
    /// `enabled`. Off: every cache access pays one branch. Default `false`.
    pub heatmap_enabled: bool,
    /// Length of one heatmap bucket, seconds. Range 1..=86400. Default 300.
    pub heatmap_bucket_secs: u64,
    /// Buckets the heatmap keeps; the window is `heatmap_bucket_secs ×
    /// heatmap_buckets`. Each tracked table holds this many 72-byte slots.
    /// At least 1, and `heatmap_buckets × heatmap_max_tables` at most
    /// [`CACHE_HEATMAP_MAX_SLOTS`] (288 MiB). Default 288 (24 h of 5-minute
    /// buckets).
    pub heatmap_buckets: usize,
    /// Tables the heatmap tracks at most; samples of others count in its
    /// `overflow`, and once per bucket a full set drops the tables with
    /// nothing left in the window. >= 1. Default 1024.
    pub heatmap_max_tables: usize,
    /// Reads (hits + misses) a table needs in the window before the heatmap
    /// recommends anything for it. >= 1. Default 100.
    pub heatmap_min_samples: u64,
    /// Tables whose reads neither result cache (this one and `[edge]`)
    /// looks up, captures or stores. Bare identifiers (`[a-z_][a-z0-9_]*`,
    /// case-insensitive, at most 63 bytes, no schema or quotes), matched as
    /// whole identifiers anywhere in the statement text, comments and
    /// literals included (fail-closed): a schema-qualified, quoted or
    /// comma-joined use is caught, and a column, alias or literal of the same
    /// name also excludes the read, as does any Unicode-escaped quoted
    /// identifier (`U&"…"`, which can spell a name without its bytes). A name
    /// of 60 bytes or more also matches the start of a longer identifier
    /// (PostgreSQL truncates identifiers to 63 bytes). Views and functions
    /// over these tables must be listed too, and so must the partitions or
    /// inheritance children of a listed table and its parent (a read of one
    /// returns the other's rows without naming it). Counted in
    /// `heliosdb_proxy_cache_excluded_total`. Default empty.
    pub exclude_tables: Vec<String>,
    /// Extra volatile functions for both result caches: names or prefixes
    /// (ASCII, no whitespace or control characters; matched
    /// case-insensitively as substrings of the statement, like the built-in
    /// list). A read naming one is never cached, in either tier. Add a
    /// user-defined function here if it returns different values per call or
    /// per session. Startup only. Default empty.
    pub extra_volatile_functions: Vec<String>,
    /// Per-table settings (`[[cache.tables]]`). Kept last: TOML writes
    /// arrays of tables after plain values.
    pub tables: Vec<CacheTableToml>,
}

/// One `[[cache.tables]]` entry: exactly one of `ttl_secs` or
/// `exclude = true`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CacheTableToml {
    /// The table: a bare identifier as in `cache.exclude_tables`, unique
    /// among the entries (case-insensitively). It applies to the table of
    /// that name in every schema.
    pub name: String,
    /// TTL of reads of this table, seconds (>= 1). It may be longer than
    /// `cache.ttl_secs`, and then applies only to a single-table read of the
    /// semantic tier's grammar without a qualified column (`t.f` may call a
    /// function `f(t)` reading other tables), hinted or not; a shorter one
    /// also holds for a read the table extraction did not fully recognise
    /// whose text names the table (fail-closed, like `exclude_tables`). A
    /// read of several tables uses the shortest. The single-table check is
    /// syntactic: writes that reach the table without naming it (to a
    /// partition or inheritance child, through a foreign key's cascade, from
    /// a trigger, from a function called from a `SELECT` (which the proxy
    /// treats as a read and never invalidates on), or, for a view or a table
    /// whose row-level security policy reads other tables, to those tables)
    /// do not retire its reads with statement-based invalidation: do not give
    /// such a table or view a longer TTL (a table written through functions
    /// only with `invalidation_source = "logical"`, which decodes those
    /// writes). With `[edge]` on, a TTL shorter than `[edge]
    /// default_ttl_secs` also caps the edge entry of a read whose text names
    /// the table (the same fail-closed scan); a longer one never extends it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ttl_secs: Option<u64>,
    /// Never cache reads of this table (same as listing it in
    /// `cache.exclude_tables`).
    #[serde(default)]
    pub exclude: bool,
}

/// The form a `[cache]` table name is matched in: ASCII-lower-cased (the
/// normalizer's table names are lower-case and unquoted).
pub(crate) fn cache_table_name(name: &str) -> String {
    name.to_ascii_lowercase()
}

/// Whether `name` is a bare table identifier `[a-z_][a-z0-9_]*` (after ASCII
/// lower-casing) of at most 63 bytes.
fn plain_cache_table_name(name: &str) -> bool {
    let mut bytes = name.bytes().map(|b| b.to_ascii_lowercase());
    name.len() <= 63
        && matches!(bytes.next(), Some(b'a'..=b'z' | b'_'))
        && bytes.all(|b| matches!(b, b'a'..=b'z' | b'0'..=b'9' | b'_'))
}

/// PostgreSQL's reserved and type/function-name keywords (`RESERVED_KEYWORD`
/// and `TYPE_FUNC_NAME_KEYWORD`), lower-case and sorted. Neither is a table
/// name unquoted: a table so named is only ever written quoted (`"order"`)
/// or after a schema (`public.order`), while the word itself is in nearly
/// every statement (`ORDER BY`, `LEFT JOIN`, `user`). So a `[cache]` table
/// name may not be one (the fail-closed name scans would match the keyword),
/// and the semantic tier's grammar never reads one as an identifier.
pub(crate) const POSTGRES_RESERVED_WORDS: &[&str] = &[
    "all",
    "analyse",
    "analyze",
    "and",
    "any",
    "array",
    "as",
    "asc",
    "asymmetric",
    "authorization",
    "binary",
    "both",
    "case",
    "cast",
    "check",
    "collate",
    "collation",
    "column",
    "concurrently",
    "constraint",
    "create",
    "cross",
    "current_catalog",
    "current_date",
    "current_role",
    "current_schema",
    "current_time",
    "current_timestamp",
    "current_user",
    "default",
    "deferrable",
    "desc",
    "distinct",
    "do",
    "else",
    "end",
    "except",
    "false",
    "fetch",
    "for",
    "foreign",
    "freeze",
    "from",
    "full",
    "grant",
    "group",
    "having",
    "ilike",
    "in",
    "initially",
    "inner",
    "intersect",
    "into",
    "is",
    "isnull",
    "join",
    "lateral",
    "leading",
    "left",
    "like",
    "limit",
    "localtime",
    "localtimestamp",
    "natural",
    "not",
    "notnull",
    "null",
    "offset",
    "on",
    "only",
    "or",
    "order",
    "outer",
    "overlaps",
    "placing",
    "primary",
    "references",
    "returning",
    "right",
    "select",
    "session_user",
    "similar",
    "some",
    "symmetric",
    "system_user",
    "table",
    "tablesample",
    "then",
    "to",
    "trailing",
    "true",
    "union",
    "unique",
    "user",
    "using",
    "variadic",
    "verbose",
    "when",
    "where",
    "window",
    "with",
];

/// Validation of one `[cache] extra_volatile_functions` entry: a non-empty
/// ASCII name or prefix with no whitespace or control characters.
pub(crate) fn extra_volatile_name_error(name: &str) -> Option<String> {
    if name.is_empty() || !name.bytes().all(|b| b.is_ascii_graphic()) {
        return Some(format!(
            "cache.extra_volatile_functions entry {name:?} must be a non-empty ASCII function \
             name or prefix with no whitespace or control characters"
        ));
    }
    None
}

/// Why the `[cache]` table name `name`, given as `what`, is refused, if it
/// is: not a bare identifier, or a PostgreSQL reserved word.
pub(crate) fn cache_table_name_error(what: &str, name: &str) -> Option<String> {
    if !plain_cache_table_name(name) {
        return Some(format!(
            "{what} {name:?} must be a bare table name ([a-z_][a-z0-9_]*, at most 63 bytes, \
             no schema or quotes)"
        ));
    }
    POSTGRES_RESERVED_WORDS
        .binary_search(&cache_table_name(name).as_str())
        .is_ok()
        .then(|| {
            format!(
                "{what} {name:?} is a PostgreSQL reserved word: a table of that name is \
                 only ever written quoted, while the fail-closed table-name scan would \
                 match the keyword itself in nearly every statement (excluding, or giving \
                 that TTL to, almost every read)"
            )
        })
}

impl CacheToml {
    /// The tables neither result cache may serve: `exclude_tables` and the
    /// `[[cache.tables]]` entries with `exclude = true`, lower-cased, sorted
    /// and de-duplicated.
    pub fn excluded_table_names(&self) -> Vec<String> {
        let mut names: Vec<String> = self
            .exclude_tables
            .iter()
            .map(|n| cache_table_name(n))
            .chain(
                self.tables
                    .iter()
                    .filter(|t| t.exclude)
                    .map(|t| cache_table_name(&t.name)),
            )
            .collect();
        names.sort();
        names.dedup();
        names
    }

    /// Validate the tier sizes (`l1_max_entries`, `l1_max_bytes`,
    /// `l2_max_bytes`) and the L2 compression keys. Unconditional, like
    /// [`Self::validate_semantic_and_tables`]: a key that is set must be valid
    /// whether or not the cache or the codec it tunes is on, and every error
    /// names its key.
    pub fn validate_sizes_and_compression(&self) -> Result<()> {
        for (key, value, hi) in [
            (
                "cache.l1_max_entries",
                self.l1_max_entries as u64,
                CACHE_L1_MAX_ENTRIES_CEILING,
            ),
            (
                "cache.l1_max_bytes",
                self.l1_max_bytes as u64,
                CACHE_ENTRY_BYTES_CEILING,
            ),
            (
                "cache.l2_max_bytes",
                self.l2_max_bytes as u64,
                CACHE_L2_MAX_BYTES_CEILING,
            ),
            (
                "cache.l2_compression_min_bytes",
                self.l2_compression_min_bytes as u64,
                CACHE_ENTRY_BYTES_CEILING,
            ),
            (
                "cache.l2_adaptive_zstd_min_bytes",
                self.l2_adaptive_zstd_min_bytes as u64,
                CACHE_ENTRY_BYTES_CEILING,
            ),
        ] {
            if !(1..=hi).contains(&value) {
                return Err(ProxyError::Config(format!(
                    "{key} must be in 1..={hi}, got {value}"
                )));
            }
        }
        if self.l2_compression == CacheCompression::Adaptive
            && self.l2_adaptive_zstd_min_bytes < self.l2_compression_min_bytes
        {
            return Err(ProxyError::Config(format!(
                "cache.l2_adaptive_zstd_min_bytes ({}) must be >= cache.l2_compression_min_bytes ({}) when l2_compression = \"adaptive\"",
                self.l2_adaptive_zstd_min_bytes,
                self.l2_compression_min_bytes
            )));
        }
        if self.admission_sketch_counters < 1024 {
            return Err(ProxyError::Config(format!(
                "cache.admission_sketch_counters must be >= 1024, got {}",
                self.admission_sketch_counters
            )));
        }
        if self.peer_mesh_replication_factor == 0 {
            return Err(ProxyError::Config(
                "cache.peer_mesh_replication_factor must be >= 1".to_string(),
            ));
        }
        if let Some(addr) = self.peer_mesh_listen.as_deref() {
            if addr.trim().parse::<std::net::SocketAddr>().is_err() {
                return Err(ProxyError::Config(format!(
                    "cache.peer_mesh_listen {addr:?} must be a valid host:port socket address"
                )));
            }
        }
        if self.l2_evict_headroom_pct > CACHE_L2_EVICT_HEADROOM_PCT_MAX {
            return Err(ProxyError::Config(format!(
                "cache.l2_evict_headroom_pct must be in 0..={CACHE_L2_EVICT_HEADROOM_PCT_MAX}, got {}",
                self.l2_evict_headroom_pct
            )));
        }
        if !CACHE_ZSTD_LEVELS.contains(&self.l2_zstd_level) {
            return Err(ProxyError::Config(format!(
                "cache.l2_zstd_level must be in {}..={}, got {}",
                CACHE_ZSTD_LEVELS.start(),
                CACHE_ZSTD_LEVELS.end(),
                self.l2_zstd_level
            )));
        }
        Ok(())
    }

    /// Validate the `semantic_*`, `exclude_tables` and `[[cache.tables]]`
    /// keys. Unconditional — the defaults are valid and a key that is set
    /// must be valid whether or not the tier is enabled — and every error
    /// names its key.
    pub fn validate_semantic_and_tables(&self) -> Result<()> {
        let bad = |msg: String| Err(ProxyError::Config(msg));
        let t = self.semantic_similarity_threshold;
        if !(t.is_finite() && t > 0.0 && t <= 1.0) {
            return bad(format!(
                "cache.semantic_similarity_threshold must be finite, > 0 and <= 1, got {t}"
            ));
        }
        if t < 1.0 && self.semantic_match == SemanticMatch::Verbatim {
            return bad(format!(
                "cache.semantic_similarity_threshold = {t} needs cache.semantic_match = \
                 \"canonical\" (approximate column substitution works on the canonical form; \
                 cache.semantic_match is \"verbatim\")"
            ));
        }
        for (key, value, lo, hi) in [
            (
                "cache.semantic_max_entries",
                self.semantic_max_entries as u64,
                1,
                u64::MAX,
            ),
            (
                "cache.semantic_max_variants",
                self.semantic_max_variants as u64,
                1,
                1024,
            ),
            (
                "cache.semantic_ttl_secs",
                self.semantic_ttl_secs,
                1,
                u64::MAX,
            ),
            (
                "cache.semantic_embedding_dim",
                self.semantic_embedding_dim as u64,
                1,
                65536,
            ),
            (
                "cache.semantic_embedding_timeout_ms",
                self.semantic_embedding_timeout_ms,
                1,
                60_000,
            ),
            (
                "cache.semantic_embedding_concurrency",
                self.semantic_embedding_concurrency as u64,
                1,
                256,
            ),
            (
                "cache.semantic_embedding_retry_secs",
                self.semantic_embedding_retry_secs,
                1,
                86_400,
            ),
            (
                "cache.semantic_max_statement_bytes",
                self.semantic_max_statement_bytes as u64,
                1,
                SEMANTIC_MAX_STATEMENT_BYTES_CEILING as u64,
            ),
        ] {
            if !(lo..=hi).contains(&value) {
                return if hi == u64::MAX {
                    bad(format!("{key} must be >= {lo}, got {value}"))
                } else {
                    bad(format!("{key} must be in {lo}..={hi}, got {value}"))
                };
            }
        }
        let endpoint = &self.semantic_embedding_endpoint;
        // The URL parser drops leading and trailing spaces and control
        // characters (and tabs and newlines anywhere), while the client sends
        // the string as written (`{endpoint}/api/embeddings`): a trailing
        // space would pass here and then sit in the middle of every request
        // URL.
        if endpoint.trim() != endpoint || endpoint.chars().any(char::is_control) {
            return bad(format!(
                "cache.semantic_embedding_endpoint {endpoint:?} must not have leading or \
                 trailing whitespace or contain control characters"
            ));
        }
        let url = match reqwest::Url::parse(endpoint) {
            Ok(url) => url,
            Err(e) => {
                return bad(format!(
                    "cache.semantic_embedding_endpoint {endpoint:?} is not a URL: {e}"
                ))
            }
        };
        if !matches!(url.scheme(), "http" | "https") {
            return bad(format!(
                "cache.semantic_embedding_endpoint {endpoint:?} must be an http or https URL"
            ));
        }
        if url.host_str().is_none_or(str::is_empty) {
            return bad(format!(
                "cache.semantic_embedding_endpoint {endpoint:?} must name a host"
            ));
        }
        if !url.username().is_empty() || url.password().is_some() {
            return bad(format!(
                "cache.semantic_embedding_endpoint {endpoint:?} must not carry a user or password"
            ));
        }
        if url.query().is_some() || url.fragment().is_some() {
            return bad(format!(
                "cache.semantic_embedding_endpoint {endpoint:?} must not carry a query or fragment"
            ));
        }
        let model = &self.semantic_embedding_model;
        if model.is_empty() || model.chars().any(char::is_control) {
            return bad(format!(
                "cache.semantic_embedding_model must be non-empty without control characters, got {model:?}"
            ));
        }
        for name in &self.exclude_tables {
            if let Some(error) = cache_table_name_error("cache.exclude_tables entry", name) {
                return bad(error);
            }
        }
        for name in &self.extra_volatile_functions {
            if let Some(error) = extra_volatile_name_error(name) {
                return bad(error);
            }
        }
        let mut seen = std::collections::HashSet::new();
        for table in &self.tables {
            let name = &table.name;
            if let Some(error) = cache_table_name_error("cache.tables name", name) {
                return bad(error);
            }
            if !seen.insert(cache_table_name(name)) {
                return bad(format!(
                    "cache.tables names {name:?} twice (names are case-insensitive)"
                ));
            }
            match (table.ttl_secs, table.exclude) {
                (Some(0), _) => {
                    return bad(format!("cache.tables {name:?}: ttl_secs must be >= 1"));
                }
                (None, false) => {
                    return bad(format!(
                        "cache.tables {name:?} has no effect: set ttl_secs or exclude = true"
                    ));
                }
                (Some(_), true) => {
                    return bad(format!(
                        "cache.tables {name:?} sets both ttl_secs and exclude = true: \
                         an excluded table is never cached"
                    ));
                }
                (Some(_), false)
                    if self
                        .exclude_tables
                        .iter()
                        .any(|x| cache_table_name(x) == cache_table_name(name)) =>
                {
                    return bad(format!(
                        "cache.tables {name:?} sets ttl_secs but cache.exclude_tables lists it: \
                         an excluded table is never cached"
                    ));
                }
                _ => {}
            }
        }
        if self.semantic_enabled && !self.enabled {
            tracing::warn!(
                "cache.semantic_enabled = true has no effect while cache.enabled = false"
            );
        }
        if let Some(warning) = self.semantic_budget_warning() {
            tracing::warn!("{warning}");
        }
        Ok(())
    }

    /// Validate the refresh-ahead keys (P3b). Unconditional, like
    /// [`Self::validate_semantic_and_tables`]; every error names its key.
    pub fn validate_refresh_ahead(&self) -> Result<()> {
        let r = self.refresh_ahead_ratio;
        if !(r == 0.0 || (r > 0.0 && r < 1.0)) {
            return Err(ProxyError::Config(format!(
                "cache.refresh_ahead_ratio must be 0 (off) or in (0, 1), got {r}"
            )));
        }
        let timeout = self.refresh_ahead_claim_timeout_ms;
        if !(1..=REFRESH_AHEAD_CLAIM_TIMEOUT_MS_CEILING).contains(&timeout) {
            return Err(ProxyError::Config(format!(
                "cache.refresh_ahead_claim_timeout_ms must be in \
                 1..={REFRESH_AHEAD_CLAIM_TIMEOUT_MS_CEILING}, got {timeout}"
            )));
        }
        if r > 0.0 && !self.enabled {
            tracing::warn!(
                "cache.refresh_ahead_ratio = {r} has no effect while cache.enabled = false"
            );
        }
        Ok(())
    }

    /// Validate the `heatmap_*` keys. Unconditional, like
    /// [`Self::validate_semantic_and_tables`]: every error names its key.
    pub fn validate_heatmap(&self) -> Result<()> {
        let bad = |msg: String| Err(ProxyError::Config(msg));
        for (key, value, lo, hi) in [
            (
                "cache.heatmap_bucket_secs",
                self.heatmap_bucket_secs,
                1,
                86_400,
            ),
            (
                "cache.heatmap_buckets",
                self.heatmap_buckets as u64,
                1,
                u64::MAX,
            ),
            (
                "cache.heatmap_max_tables",
                self.heatmap_max_tables as u64,
                1,
                u64::MAX,
            ),
            (
                "cache.heatmap_min_samples",
                self.heatmap_min_samples,
                1,
                u64::MAX,
            ),
        ] {
            if !(lo..=hi).contains(&value) {
                return if hi == u64::MAX {
                    bad(format!("{key} must be >= {lo}, got {value}"))
                } else {
                    bad(format!("{key} must be in {lo}..={hi}, got {value}"))
                };
            }
        }
        let slots = self.heatmap_buckets.saturating_mul(self.heatmap_max_tables);
        let cap = CACHE_HEATMAP_MAX_SLOTS;
        if slots > cap {
            return bad(format!(
                "cache.heatmap_buckets x cache.heatmap_max_tables must be at most {cap} \
                 (each tracked table holds one 72-byte slot per bucket), got {} x {} = {slots}",
                self.heatmap_buckets, self.heatmap_max_tables
            ));
        }
        if self.heatmap_enabled && !self.enabled {
            tracing::warn!(
                "cache.heatmap_enabled = true has no effect while cache.enabled = false"
            );
        }
        Ok(())
    }

    /// Effective dependency-resolution mode (`None` -> `Catalog` when
    /// `trust_backend_read_effects` is enabled, `Off` otherwise).
    pub fn effective_dependency_resolution(&self) -> DependencyResolution {
        self.dependency_resolution
            .unwrap_or(if self.trust_backend_read_effects {
                DependencyResolution::Catalog
            } else {
                DependencyResolution::Off
            })
    }

    fn validate_dependency_and_single_flight(&self) -> Result<()> {
        if !(1..=DEPENDENCY_RESOLUTION_TTL_SECS_CEILING)
            .contains(&self.dependency_resolution_ttl_secs)
        {
            return Err(ProxyError::Config(format!(
                "cache.dependency_resolution_ttl_secs must be in 1..={DEPENDENCY_RESOLUTION_TTL_SECS_CEILING}, got {}",
                self.dependency_resolution_ttl_secs
            )));
        }
        if !(1..=DEPENDENCY_RESOLUTION_MAX_ENTRIES_CEILING)
            .contains(&self.dependency_resolution_max_entries)
        {
            return Err(ProxyError::Config(format!(
                "cache.dependency_resolution_max_entries must be in 1..={DEPENDENCY_RESOLUTION_MAX_ENTRIES_CEILING}, got {}",
                self.dependency_resolution_max_entries
            )));
        }
        if self.single_flight_wait_ms > SINGLE_FLIGHT_WAIT_MS_CEILING {
            return Err(ProxyError::Config(format!(
                "cache.single_flight_wait_ms must be <= {SINGLE_FLIGHT_WAIT_MS_CEILING}, got {}",
                self.single_flight_wait_ms
            )));
        }
        if self.single_flight && self.single_flight_wait_ms == 0 {
            return Err(ProxyError::Config(
                "cache.single_flight_wait_ms must be >= 1 when cache.single_flight = true"
                    .to_string(),
            ));
        }
        Ok(())
    }

    /// The startup warning for a semantic byte budget below
    /// `max_result_bytes`: a cacheable result whose entry alone exceeds
    /// `semantic_max_bytes` is never stored in the semantic tier (it would
    /// evict every entry and then itself). `None` when the tier is off or
    /// the budget is `0` (none) or at least `max_result_bytes`.
    pub fn semantic_budget_warning(&self) -> Option<String> {
        (self.enabled
            && self.semantic_enabled
            && self.semantic_max_bytes > 0
            && self.semantic_max_bytes < self.max_result_bytes)
            .then(|| {
                format!(
                    "cache.semantic_max_bytes = {} is below cache.max_result_bytes = {}: a result \
                     whose semantic entry alone exceeds semantic_max_bytes is cached in L1/L2 \
                     only (counted in semantic_too_large)",
                    self.semantic_max_bytes, self.max_result_bytes
                )
            })
    }
}

#[cfg(feature = "query-cache")]
impl CacheToml {
    /// Build the runtime cache config from the parsed `[cache]` section:
    /// L1/L2 TTLs and sizes, the L3 semantic tier from the `semantic_*`
    /// keys, and per-table TTLs from `[[cache.tables]]`. L1 clamps every
    /// entry to its own TTL, so it is the longest TTL any table may get.
    /// Exclusions are not part of it: the relay enforces them, for both
    /// result caches.
    pub fn to_cache_config(&self) -> crate::cache::CacheConfig {
        use crate::cache::config::TableCacheConfig;
        use crate::cache::{CacheConfig, L1Config, L2Config, L3Config};
        let ttl = Duration::from_secs(self.ttl_secs);
        let table_configs: std::collections::HashMap<String, TableCacheConfig> = self
            .tables
            .iter()
            .filter_map(|t| {
                t.ttl_secs.map(|secs| {
                    (
                        cache_table_name(&t.name),
                        TableCacheConfig {
                            ttl: Duration::from_secs(secs),
                            ..Default::default()
                        },
                    )
                })
            })
            .collect();
        let longest = table_configs
            .values()
            .map(|c| c.ttl)
            .fold(ttl, Duration::max);
        CacheConfig {
            enabled: self.enabled,
            default_ttl: ttl,
            max_result_size: self.max_result_bytes,
            l1: L1Config {
                ttl: longest,
                size: self.l1_max_entries,
                max_bytes: self.l1_max_bytes,
                ..Default::default()
            },
            l2: L2Config {
                ttl,
                max_bytes: self.l2_max_bytes,
                compression: self.l2_compression,
                compression_min_bytes: self.l2_compression_min_bytes,
                adaptive_zstd_min_bytes: self.l2_adaptive_zstd_min_bytes,
                zstd_level: self.l2_zstd_level,
                admission_policy: self.admission_policy,
                admission_sketch_counters: self.admission_sketch_counters,
                shed_batch: self.l2_shed_batch,
                shed_pause: Duration::from_micros(self.l2_shed_pause_us),
                evict_headroom_pct: self.l2_evict_headroom_pct,
                ..Default::default()
            },
            l3: L3Config {
                enabled: self.enabled && self.semantic_enabled,
                semantic_match: self.semantic_match,
                similarity_threshold: self.semantic_similarity_threshold as f32,
                max_entries: self.semantic_max_entries,
                max_variants: self.semantic_max_variants,
                max_bytes: self.semantic_max_bytes,
                ttl: Duration::from_secs(self.semantic_ttl_secs),
                embedding_endpoint: self
                    .semantic_embedding_endpoint
                    .trim_end_matches('/')
                    .to_string(),
                embedding_model: self.semantic_embedding_model.clone(),
                embedding_dim: self.semantic_embedding_dim,
                embedding_timeout: Duration::from_millis(self.semantic_embedding_timeout_ms),
                embedding_concurrency: self.semantic_embedding_concurrency,
                embedding_retry_after: Duration::from_secs(self.semantic_embedding_retry_secs),
                max_statement_bytes: self.semantic_max_statement_bytes,
            },
            table_configs,
            excluded_tables: Vec::new(),
            refresh_ahead_ratio: self.refresh_ahead_ratio,
            refresh_ahead_claim_timeout: Duration::from_millis(self.refresh_ahead_claim_timeout_ms),
            heatmap: crate::cache::HeatmapConfig {
                enabled: self.enabled && self.heatmap_enabled,
                bucket_secs: self.heatmap_bucket_secs,
                buckets: self.heatmap_buckets,
                max_tables: self.heatmap_max_tables,
                min_samples: self.heatmap_min_samples,
            },
            single_flight: self.single_flight,
            single_flight_wait: Duration::from_millis(self.single_flight_wait_ms),
            peer_mesh_enabled: self.peer_mesh_enabled,
            peer_mesh_listen: self.peer_mesh_listen.clone(),
            peer_mesh_peers: self.peer_mesh_peers.clone(),
            peer_mesh_replication_factor: self.peer_mesh_replication_factor,
            invalidation_stream_secret: self.peer_mesh_secret.clone(),
            ..Default::default()
        }
    }
}

/// Upper bound of `[cache] proof_ttl_ms`: five minutes.
pub const MAX_PROOF_TTL_MS: u64 = 300_000;

impl Default for CacheToml {
    fn default() -> Self {
        Self {
            enabled: false,
            trust_backend_read_effects: false,
            backend_context_immutable: false,
            proof_ttl_ms: 1000,
            extended_protocol: ExtendedProtocolCache::Hint,
            max_backend_context_bytes: 512 * 1024,
            ttl_secs: 300,
            max_result_bytes: 1024 * 1024,
            max_dependency_tables: DEFAULT_CACHE_MAX_DEPENDENCY_TABLES,
            dependency_resolution: None,
            dependency_resolution_unsupported: DependencyResolutionUnsupported::Bypass,
            dependency_resolution_ttl_secs: 300,
            dependency_resolution_max_entries: 4096,
            single_flight: false,
            single_flight_wait_ms: 250,
            max_cacheable_response_bytes: 4 * 1024 * 1024,
            invalidation_source: CacheInvalidationSource::Proxy,
            logical_dsn: String::new(),
            logical_slot: "heliosdb_proxy_cache".to_string(),
            logical_publication: "heliosdb_proxy_cache".to_string(),
            logical_feedback_ms: 1000,
            logical_max_changes_per_poll: 10_000,
            logical_max_slot_lag_bytes: 1024 * 1024 * 1024,
            l2_shed_batch: 1024,
            l2_shed_pause_us: 2000,
            l2_evict_headroom_pct: 5,
            l1_max_entries: 500,
            l1_max_bytes: 32 * 1024 * 1024,
            l2_max_bytes: 256 * 1024 * 1024,
            l2_compression: CacheCompression::None,
            l2_compression_min_bytes: 4096,
            l2_adaptive_zstd_min_bytes: 32_768,
            l2_zstd_level: 3,
            admission_policy: CacheAdmissionPolicy::Always,
            admission_sketch_counters: 65_536,
            warm_queries: Vec::new(),
            warm_database: None,
            peer_mesh_enabled: false,
            peer_mesh_listen: None,
            peer_mesh_secret: None,
            peer_mesh_peers: Vec::new(),
            peer_mesh_replication_factor: 1,
            semantic_enabled: false,
            semantic_match: SemanticMatch::Verbatim,
            semantic_similarity_threshold: 1.0,
            semantic_max_entries: 5000,
            semantic_max_variants: 16,
            semantic_max_bytes: 64 * 1024 * 1024,
            semantic_ttl_secs: 3600,
            semantic_embedding_endpoint: "http://localhost:11434".to_string(),
            semantic_embedding_model: "all-minilm".to_string(),
            semantic_embedding_dim: 384,
            semantic_embedding_timeout_ms: 5000,
            semantic_embedding_concurrency: 4,
            semantic_embedding_retry_secs: 30,
            semantic_max_statement_bytes: 16 * 1024,
            refresh_ahead_ratio: 0.0,
            refresh_ahead_claim_timeout_ms: 5000,
            heatmap_enabled: false,
            heatmap_bucket_secs: 300,
            heatmap_buckets: 288,
            heatmap_max_tables: 1024,
            heatmap_min_samples: 100,
            exclude_tables: Vec::new(),
            extra_volatile_functions: Vec::new(),
            tables: Vec::new(),
        }
    }
}

// =============================================================================
// OPERATIONAL LIMITS & TIMEOUTS (session/protocol safety bounds)
// =============================================================================

/// Operational safety limits and timeouts for the PG-wire data path. Every
/// value here was previously a hardcoded `const` in `src/server.rs`; exposing
/// them as a `[limits]` section makes each one tunable via `proxy.toml` without
/// a recompile.
///
/// Defaults are byte-for-byte the prior compiled-in constants, so a config
/// without a `[limits]` block (or one that omits any individual key) behaves
/// exactly as before. Every timeout is expressed in whole seconds and every
/// count/byte cap as a plain integer; all MUST be > 0. A `0` here would disable
/// a safety bound rather than mean "unbounded" in any useful way, so
/// [`ProxyConfig::validate`] rejects it.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LimitsToml {
    /// Capacity of the query-cancellation key map (`BackendKeyData` → backend
    /// address). At capacity the oldest entries are FIFO-evicted; a dropped
    /// stale entry only means one best-effort `CancelRequest` is not forwarded.
    /// Prior constant `MAX_CANCEL_KEYS`.
    #[serde(default = "default_max_cancel_keys")]
    pub max_cancel_keys: usize,
    /// Deadline (seconds) for the pre-auth startup exchange (client TLS
    /// negotiation + PostgreSQL startup/authentication). Bounds slow-loris
    /// connections that stall mid-handshake; the query loop itself is not
    /// bounded. Prior constant `STARTUP_TIMEOUT`.
    #[serde(default = "default_startup_timeout_secs")]
    pub startup_timeout_secs: u64,
    /// Timeout (seconds) for a single backend write on the forward path — a
    /// blackholed or hung backend must never pin a client task indefinitely.
    /// Prior constant `BACKEND_WRITE_TIMEOUT`.
    #[serde(default = "default_backend_write_timeout_secs")]
    pub backend_write_timeout_secs: u64,
    /// Timeout (seconds) for a single backend read on the relay path — a backend
    /// that accepts the query but then emits no bytes must not pin a client task
    /// forever. The paired counterpart to `backend_write_timeout_secs`; a
    /// slow-but-healthy backend read (large sort / lock wait) is not itself
    /// treated as a fault (see `is_backend_fault`).
    #[serde(default = "default_backend_read_timeout_secs")]
    pub backend_read_timeout_secs: u64,
    /// Timeout (seconds) for a single client write — a wedged or very slow
    /// client must not pin a proxy task (and the backend connection it holds)
    /// forever. Prior constant `CLIENT_WRITE_TIMEOUT`.
    #[serde(default = "default_client_write_timeout_secs")]
    pub client_write_timeout_secs: u64,
    /// Timeout (seconds) for the out-of-band re-prepare exchange (write
    /// Parse+Flush, read ParseComplete) performed on a backend connection
    /// switch. Prior constant `REPREPARE_TIMEOUT`.
    #[serde(default = "default_reprepare_timeout_secs")]
    pub reprepare_timeout_secs: u64,
    /// Per-session cap on distinct named prepared statements — bounds the
    /// per-session statement registry against a client issuing unbounded
    /// `Parse`s. Prior constant `MAX_PREPARED_STATEMENTS`.
    #[serde(default = "default_max_prepared_statements")]
    pub max_prepared_statements: usize,
    /// Per-session cap on the aggregate bytes retained in the statement
    /// registry (each entry holds the full encoded `Parse`, so the count cap
    /// alone does not bound memory). Prior constant `MAX_PREPARED_BYTES`.
    #[serde(default = "default_max_prepared_bytes")]
    pub max_prepared_bytes: usize,
    /// Per-session cap on the un-flushed extended-protocol `pending` buffer: a
    /// client must reach a Sync/Flush boundary before this many bytes pile up.
    /// Prior constant `MAX_PENDING_BYTES`.
    #[serde(default = "default_max_pending_bytes")]
    pub max_pending_bytes: usize,
    /// Upper bound (bytes) on the declared length of ONE backend response frame
    /// on every streaming relay (query responses, cache capture, replay drain,
    /// pool reset, the idle backend-watch). A header above it, or below the
    /// 4-byte protocol minimum, is a malformed frame: the backend connection is
    /// closed immediately instead of accumulating toward the advertised size or
    /// waiting forever for bytes that cannot make the frame valid (H-07). This
    /// bounds a single frame; valid large results made of many frames stream
    /// through unaffected. Default 100 MiB, the same cap the proxy already
    /// applies to client (frontend) messages.
    #[serde(default = "default_max_backend_frame_bytes")]
    pub max_backend_frame_bytes: usize,
    /// Whole-response deadline (seconds) for one backend response on the
    /// streaming relays, measured from the first read until ReadyForQuery.
    /// `backend_read_timeout_secs` is re-armed on every read, so a backend that
    /// drips one byte per interval inside a single response is never timed out
    /// by it; this bounds the response as a whole (H-07 slow-drip). `0` = off,
    /// the prior behaviour.
    #[serde(default)]
    pub backend_response_timeout_secs: u64,
    /// In-session Transaction Replay: cap on response bytes hashed per recorded
    /// statement to form its observation digest (RowDescription/DataRow/
    /// CommandComplete frames). At replay the replacement backend's response is
    /// hashed the same way; a divergence rolls the replayed transaction back
    /// and reports `40001`. A statement whose response exceeds this cap has no
    /// verifiable observation, so its transaction is marked non-replayable
    /// (`transaction` degrades to `session`) rather than claiming the old
    /// snapshot was preserved (TR-06).
    #[serde(default = "default_tr_max_observation_bytes")]
    pub tr_max_observation_bytes: usize,
    /// Overall wall-clock deadline (seconds) for one operator time-window
    /// replay (`POST /api/replay`). `query_timeout` bounds each individual
    /// statement, but nothing bounded the replay as a whole (O-04). `0`
    /// disables the overall deadline; otherwise a replay that exceeds it stops
    /// cleanly at the current statement and reports partial progress.
    #[serde(default = "default_replay_deadline_secs")]
    pub replay_deadline_secs: u64,
    /// Global ceiling on idle connections parked in the data-path backend pool
    /// across ALL `(node,user,db)` identities — bounds total file descriptors
    /// regardless of how many distinct identities connect. Only consumed when
    /// the `pool-modes` feature is compiled in; parsed-and-ignored otherwise.
    /// Prior constant `MAX_TOTAL_IDLE_BACKEND_CONNS`.
    #[serde(default = "default_max_total_idle_backend_conns")]
    pub max_total_idle_backend_conns: usize,
    /// How often (seconds) the idle-connection reaper runs. Prior constant
    /// `POOL_REAP_INTERVAL`.
    #[serde(default = "default_pool_reap_interval_secs")]
    pub pool_reap_interval_secs: u64,
    /// Ceiling on concurrently-served client connections on the PG-wire
    /// listener. `0` (the default) means unlimited — exactly today's behaviour,
    /// where every accepted socket spawns a task holding its own read buffer
    /// (and, in session pooling, a backend connection). When > 0 a permit is
    /// taken per connection — once its first startup message is known to be a
    /// real `Startup`, so a `CancelRequest` (query cancellation) is always
    /// served and never consumes one — and a connection arriving with no
    /// permit free is answered with a PostgreSQL `ErrorResponse` (`FATAL`,
    /// SQLSTATE 53300, `sorry, too many clients already`) and closed, instead
    /// of being queued — the same shape as a PostgreSQL server at
    /// `max_connections`.
    ///
    /// Read ONCE at startup: the permit pool is sized when the server is built,
    /// so a SIGHUP that changes this key is logged and ignored (resizing a live
    /// semaphore downward cannot revoke permits already held by in-flight
    /// sessions). Restart to change it.
    #[serde(default = "default_max_client_connections")]
    pub max_client_connections: usize,
    /// Idle-session timeout (seconds) for an authenticated client: how long a
    /// session may sit between statements before the proxy terminates it with
    /// SQLSTATE 57P05 (`terminating connection due to idle-session timeout`).
    /// `0` (the default) disables it — exactly today's behaviour, where an
    /// authenticated client can hold a session slot (and its pooled backend
    /// connection) forever and stall a graceful drain to its full timeout.
    ///
    /// Matches PostgreSQL's `idle_session_timeout` semantics: it applies only
    /// to a session actually waiting for a NEW command. The clock starts when
    /// the session goes idle (i.e. measures time since the client's last
    /// statement), and unsolicited backend traffic relayed while idle
    /// (LISTEN/NOTIFY, NoticeResponse, ParameterStatus) is NOT client activity
    /// and does not reset it. It is NOT armed while a message is only
    /// partially received (a client trickling a large statement is slow, not
    /// idle) nor during a `COPY FROM STDIN` (a paused bulk load is not an idle
    /// session). PostgreSQL's separate `idle_in_transaction_session_timeout`
    /// GUC is not implemented; a session idle inside an open transaction is
    /// terminated by this timeout too.
    ///
    /// Read once at startup (a SIGHUP change applies to nothing already
    /// connected and is not re-read).
    #[serde(default = "default_client_idle_timeout_secs")]
    pub client_idle_timeout_secs: u64,
    /// Longest pause in client input during COPY FROM STDIN, seconds.
    /// Applies even to a partially received CopyData frame. Client bytes
    /// reset the timer; unsolicited backend traffic does not. Also bounds
    /// an extended COPY's final Sync once the backend has completed/failed
    /// the input; backend processing time is excluded. Expiry ends the
    /// session with FATAL 57014 and rolls back its unfinished COPY.
    /// 0 (default) disables it. Applied at startup; at most one year.
    #[serde(default)]
    pub copy_idle_timeout_secs: u64,
    /// Bounded admission queue for the `max_client_connections` cap (H-05).
    /// When > 0, a connection arriving at the cap waits up to this many
    /// seconds for a permit (fair, FIFO) before being refused with SQLSTATE
    /// 53300; 0 refuses immediately (the pre-H-05 behaviour). Reserved
    /// capacity for health/admin traffic is unaffected: health probes hold no
    /// client slot and the admin API is a separate listener.
    #[serde(default = "default_client_admission_wait_secs")]
    pub client_admission_wait_secs: u64,
    /// TCP keepalive (seconds) on every accepted PG-wire client socket
    /// (ac858d61400b): after this long without traffic from the client the
    /// kernel probes it, repeating the probe at this interval (on platforms
    /// that let it be set; the OS's interval elsewhere), and once the OS's
    /// probe count (`net.ipv4.tcp_keepalive_probes`, 9 on Linux) goes
    /// unanswered the connection fails. A client that vanished without a FIN
    /// or RST (a NAT or load-balancer flow dropped, a host frozen or powered
    /// off) then ends its session, about ten times this long after its last
    /// traffic, and what the session held returns: its tenant active-query
    /// permit (an idle transaction, advisory locks, a stalled COPY), its
    /// client slot, its backend connections. A live client's kernel answers
    /// the probes, so an idle session is never ended by them, and they keep
    /// middlebox flows alive. Default 60; 0 = off (before this key the proxy
    /// enabled no keepalive, and such a session waited on its client until
    /// the proxy restarted). Must be <= [`MAX_TCP_KEEPALIVE_SECS`]. Read once
    /// at startup; a SIGHUP change is ignored with a warning.
    #[serde(default = "default_client_tcp_keepalive_secs")]
    pub client_tcp_keepalive_secs: u64,
    /// How many authenticated idle backend clients the non-PG-wire gateways
    /// (HTTP SQL, MCP, GraphQL) keep per backend identity for reuse (H-06).
    /// 0 disables pooling (every gateway request dials, the pre-H-06
    /// behaviour). Default 16.
    #[serde(default = "default_gateway_pool_max_idle")]
    pub gateway_pool_max_idle: usize,
    /// In-session Transaction Replay (`tr_mode = "select" | "transaction"`):
    /// maximum number of statements recorded for the current explicit
    /// transaction. A transaction that exceeds this cap is marked
    /// non-replayable — `transaction` mode then degrades to `session`
    /// behaviour for it (the client gets one error and must retry) and the
    /// recorded statements are released. Default 1000.
    #[serde(default = "default_tr_max_replay_statements")]
    pub tr_max_replay_statements: usize,
    /// In-session Transaction Replay: maximum bytes of statement text / raw
    /// extended-protocol frames retained for the current explicit transaction.
    /// Over the cap the transaction is marked non-replayable (see
    /// `tr_max_replay_statements`). Default 4 MiB.
    #[serde(default = "default_tr_max_replay_bytes")]
    pub tr_max_replay_bytes: usize,
    /// Cap on DISTINCT session variables whose latest simple-protocol `SET` is
    /// replayed onto the replacement backend after an in-session failover. A later
    /// `SET` of the same variable replaces the earlier one; `RESET name` frees the
    /// slot; `RESET ALL`/`DISCARD ALL` clear all. Over the cap tracking stops
    /// (`tr_session_set_cap_exceeded_total`) and a subsequent failover is refused
    /// with `08006` instead of re-homing with incomplete state (TR-04).
    #[serde(default = "default_tr_max_session_set_statements")]
    pub tr_max_session_set_statements: usize,
    /// Cap on the savepoints of one transaction whose position among the
    /// transaction's deferred `SET`s is tracked, so `ROLLBACK TO SAVEPOINT`
    /// undoes the right ones. Past it the records start over; a later
    /// `ROLLBACK TO` one that was dropped makes the transaction's settings
    /// unknown. Default 1024: a JDBC `autosave` transaction of that many
    /// statements loses nothing, at about 72 KiB per session at most (a
    /// savepoint name is at most 63 bytes).
    #[serde(default = "default_tr_max_tracked_savepoints")]
    pub tr_max_tracked_savepoints: usize,
    /// Statements of one extended-protocol cycle (Parse/Bind/Execute up to
    /// a Sync) or multi-statement query that session-settings tracking reads
    /// one by one; consecutive statements that touch neither settings nor
    /// the transaction count once. A longer one cannot be read statement by
    /// statement: if it carries a `SET` or a transaction end, the session's
    /// settings become unknown. Default 16: the longest shapes drivers send
    /// (JDBC `BEGIN` + autosave `SAVEPOINT` + statement, pool resets) take
    /// at most 8.
    #[serde(default = "default_tr_max_cycle_statements")]
    pub tr_max_cycle_statements: usize,
    /// Upper bounds, in milliseconds, of the buckets of every latency
    /// histogram on `/metrics/prometheus` (failover reconnect, replay,
    /// admission wait, journal apply, operator replay): 1 to 32 values,
    /// strictly increasing, each at least 0.001. An implicit `+Inf` bucket
    /// follows the last bound. Default
    /// `[1, 2, 5, 10, 25, 50, 100, 250, 500, 1000, 2500, 5000, 10000]`.
    #[serde(default = "crate::metrics_hist::default_latency_buckets_ms")]
    pub latency_buckets_ms: Vec<f64>,
    /// How long a new backend connection waits for a slot on a node at its
    /// `[[nodes]] max_connections` (after one idle pooled connection to it was
    /// given up) before the client is refused with 53300 (H-05). Milliseconds;
    /// must be > 0. Default 5000.
    #[serde(default = "default_backend_slot_wait_ms")]
    pub backend_slot_wait_ms: u64,
    /// How long a new client startup waits for an eligible healthy node when
    /// none is healthy at that moment (for example both nodes are marked
    /// unhealthy during a promotion, before the health checker re-marks the new
    /// leader). The startup polls with the jittered reconnect backoff until a
    /// node is eligible or this bound expires, then is refused with SQLSTATE
    /// 08006 as before. Milliseconds; `0` refuses at once (the pre-wait
    /// behaviour); at most `MAX_STARTUP_NODE_WAIT_MS`. Default 5000.
    #[serde(default = "default_startup_node_wait_ms")]
    pub startup_node_wait_ms: u64,
    /// Most backend connections the proxy opens at once to one node on a
    /// session's behalf after its startup connection (a transaction-replay
    /// re-home, a reconnect after a lost backend, a standby connection for
    /// offloaded reads), from TCP connect through authentication (H-05).
    /// Meters the reconnect wave a failover sends to the new primary. A dial
    /// over the limit waits up to `backend_slot_wait_ms`, then the request is
    /// refused with 53300 (the node is not marked unhealthy); a
    /// transaction-replay re-home keeps retrying until its recovery deadline.
    /// A wave of N such connections takes about N x (connect + auth time) /
    /// the limit. Default 16; 0 = unlimited.
    #[serde(default = "default_max_concurrent_reconnects_per_node")]
    pub max_concurrent_reconnects_per_node: usize,
    /// Fair per-node concurrency cap on in-session failover transaction replays
    /// (`tr_replay_transaction`), scheduled round-robin across waiting tenants
    /// so one noisy tenant cannot starve others during failover (PX-S03).
    /// Default 8; `0` = unlimited.
    #[serde(default = "default_max_concurrent_replays_per_node")]
    pub max_concurrent_replays_per_node: usize,
    /// Bound, in milliseconds, on sending one CancelRequest to a backend: the
    /// TCP connect, the request, and the backend closing that connection
    /// once it has signalled the statement (as libpq waits for it). Covers a
    /// client's CancelRequest forwarded to the backend running its statement,
    /// and the one the proxy sends a backend running a request it abandons
    /// (a `backend_read_timeout_secs` or `backend_response_timeout_secs`
    /// expiry, a client gone mid-response, a session that ends with a
    /// Flush-dispatched cycle or an extended COPY's end still open there),
    /// before the session's tenant active-query permit returns. Must be
    /// 1..=31536000000 (1 year). Default 5000 (the forward's prior connect
    /// bound).
    #[serde(default = "default_backend_cancel_timeout_ms")]
    pub backend_cancel_timeout_ms: u64,
    /// TR-09: under `tr_mode = "select"` or `"transaction"`, hold the response
    /// of a read the proxy may re-execute in the proxy until its
    /// ReadyForQuery, up to this many bytes. A backend fault before then has
    /// shown the client nothing, so the read is retried transparently instead
    /// of ending in an error (08007). A response that outgrows the bound is
    /// published at that point and streams on as usual. The client sees the
    /// first row only once the whole held response arrived, and each session
    /// may hold this many bytes. Default 0 = off (stream every response).
    #[serde(default)]
    pub tr_buffer_small_reads_bytes: usize,
}

fn default_backend_slot_wait_ms() -> u64 {
    5000
}

fn default_startup_node_wait_ms() -> u64 {
    5000
}

/// Upper bound of `[limits] startup_node_wait_ms` (10 minutes). A client
/// startup holds its task and its admission slot for the whole wait, so an
/// unbounded value would turn a dead cluster into an unbounded pile of parked
/// connections.
pub const MAX_STARTUP_NODE_WAIT_MS: u64 = 600_000;

fn default_max_concurrent_reconnects_per_node() -> usize {
    16
}

fn default_max_concurrent_replays_per_node() -> usize {
    8
}

fn default_backend_cancel_timeout_ms() -> u64 {
    5000
}

fn default_client_tcp_keepalive_secs() -> u64 {
    60
}

fn default_max_cancel_keys() -> usize {
    100_000
}
fn default_startup_timeout_secs() -> u64 {
    30
}
fn default_backend_write_timeout_secs() -> u64 {
    30
}
fn default_backend_read_timeout_secs() -> u64 {
    30
}
fn default_client_write_timeout_secs() -> u64 {
    60
}
fn default_reprepare_timeout_secs() -> u64 {
    15
}
fn default_max_prepared_statements() -> usize {
    8192
}
fn default_max_prepared_bytes() -> usize {
    64 * 1024 * 1024
}
fn default_max_pending_bytes() -> usize {
    64 * 1024 * 1024
}
fn default_max_backend_frame_bytes() -> usize {
    100 * 1024 * 1024
}
fn default_tr_max_observation_bytes() -> usize {
    1024 * 1024
}
fn default_replay_deadline_secs() -> u64 {
    300
}
fn default_max_total_idle_backend_conns() -> usize {
    8192
}
fn default_pool_reap_interval_secs() -> u64 {
    30
}
fn default_max_client_connections() -> usize {
    // 0 = unlimited: preserves the pre-cap behaviour byte-for-byte.
    0
}
fn default_client_idle_timeout_secs() -> u64 {
    // 0 = disabled: preserves the pre-timeout behaviour byte-for-byte.
    0
}
fn default_client_admission_wait_secs() -> u64 {
    // 0 = refuse immediately, preserving the pre-H-05 admission behaviour.
    0
}
fn default_gateway_pool_max_idle() -> usize {
    16
}
fn default_tr_max_replay_statements() -> usize {
    1000
}
fn default_tr_max_replay_bytes() -> usize {
    4 * 1024 * 1024
}
fn default_tr_max_session_set_statements() -> usize {
    256
}
fn default_tr_max_tracked_savepoints() -> usize {
    1024
}
pub(crate) fn default_tr_max_cycle_statements() -> usize {
    16
}
/// Upper bound of `[limits] tr_max_cycle_statements`: reading a failed cycle
/// replays it once per place the error could have come from, so its cost
/// grows with the square of the statements read.
const MAX_TR_CYCLE_STATEMENTS: usize = 256;

/// Upper bound (seconds) for any `[limits]` `*_secs` timeout that feeds a
/// `Duration`/`Instant`. Each of these is added to a `tokio::time::Instant` at
/// connect time (`server/client.rs`); an enormous value such as `u64::MAX` overflows
/// that `Instant + Duration` and panics the per-connection task. One year is
/// far above any sane operational timeout while leaving enormous headroom below
/// the overflow boundary, so [`ProxyConfig::validate`] rejects anything larger.
const MAX_LIMIT_SECS: u64 = 31_536_000; // 1 year

/// Upper bound of `[limits] client_tcp_keepalive_secs`: Linux refuses a
/// keepalive idle time or probe interval above 32767 seconds
/// (`MAX_TCP_KEEPIDLE`, `MAX_TCP_KEEPINTVL`), so a larger value could never be
/// applied to a socket.
pub const MAX_TCP_KEEPALIVE_SECS: u64 = 32_767;

impl Default for LimitsToml {
    fn default() -> Self {
        Self {
            max_cancel_keys: default_max_cancel_keys(),
            startup_timeout_secs: default_startup_timeout_secs(),
            backend_write_timeout_secs: default_backend_write_timeout_secs(),
            backend_read_timeout_secs: default_backend_read_timeout_secs(),
            client_write_timeout_secs: default_client_write_timeout_secs(),
            reprepare_timeout_secs: default_reprepare_timeout_secs(),
            max_prepared_statements: default_max_prepared_statements(),
            max_prepared_bytes: default_max_prepared_bytes(),
            max_pending_bytes: default_max_pending_bytes(),
            max_backend_frame_bytes: default_max_backend_frame_bytes(),
            backend_response_timeout_secs: 0,
            tr_max_observation_bytes: default_tr_max_observation_bytes(),
            replay_deadline_secs: default_replay_deadline_secs(),
            max_total_idle_backend_conns: default_max_total_idle_backend_conns(),
            pool_reap_interval_secs: default_pool_reap_interval_secs(),
            max_client_connections: default_max_client_connections(),
            client_idle_timeout_secs: default_client_idle_timeout_secs(),
            copy_idle_timeout_secs: 0,
            client_admission_wait_secs: default_client_admission_wait_secs(),
            client_tcp_keepalive_secs: default_client_tcp_keepalive_secs(),
            gateway_pool_max_idle: default_gateway_pool_max_idle(),
            tr_max_replay_statements: default_tr_max_replay_statements(),
            tr_max_replay_bytes: default_tr_max_replay_bytes(),
            tr_max_session_set_statements: default_tr_max_session_set_statements(),
            tr_max_tracked_savepoints: default_tr_max_tracked_savepoints(),
            tr_max_cycle_statements: default_tr_max_cycle_statements(),
            latency_buckets_ms: crate::metrics_hist::default_latency_buckets_ms(),
            backend_slot_wait_ms: default_backend_slot_wait_ms(),
            startup_node_wait_ms: default_startup_node_wait_ms(),
            max_concurrent_reconnects_per_node: default_max_concurrent_reconnects_per_node(),
            max_concurrent_replays_per_node: default_max_concurrent_replays_per_node(),
            backend_cancel_timeout_ms: default_backend_cancel_timeout_ms(),
            tr_buffer_small_reads_bytes: 0,
        }
    }
}

/// Replica-lag-aware routing + read-your-writes configuration (always present;
/// only enforced when the `lag-routing` feature is compiled in AND enabled).
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct LagRoutingToml {
    /// Enable lag-aware read routing + read-your-writes. Default `false`.
    pub enabled: bool,
    /// Reads issued within this many milliseconds after a write in the same
    /// session are pinned to the primary (read-your-writes), so the client
    /// observes its own writes despite replica lag. 0 disables the window.
    pub ryw_window_ms: u64,
    /// Exclude a standby from read routing when its measured replication lag
    /// exceeds this many bytes. 0 = no lag-based exclusion (default; the proxy
    /// does not yet populate per-node lag without a configured monitor).
    pub max_lag_bytes: u64,
    /// Strict freshness: when `true`, a standby whose lag is **unknown**
    /// (`None`) is excluded from reads instead of being treated as fresh
    /// (H-04). Lag is measured only when `[health] user` is configured and
    /// `lag_routing.enabled` is set; otherwise every standby is unknown.
    #[serde(default)]
    pub require_known_lag: bool,
    /// Causal LSN read-your-writes (`PX-S02` / `D1`): when `true` (default)
    /// and WAL/commit LSNs are available from health probes, hints, or
    /// `SET helios.min_lsn`, allow standby reads immediately once
    /// `standby.replay_lsn >= required_min_lsn` (even before `ryw_window_ms`
    /// expires) and hold standbys with `replay_lsn < required_min_lsn` out
    /// even after `ryw_window_ms` expires. Falls back seamlessly to the
    /// `ryw_window_ms` timer when LSNs are `None`.
    #[serde(default = "default_true_bool")]
    pub causal_lsn: bool,
    /// Optional shared HMAC-SHA256 secret used to sign `X-Helios-Commit-LSN`
    /// and authenticate incoming `X-Helios-Min-LSN` headers across proxies and
    /// gateways. Never serialized back out.
    #[serde(default, skip_serializing)]
    pub causal_token_secret: Option<String>,
}

impl Default for LagRoutingToml {
    fn default() -> Self {
        Self {
            enabled: false,
            ryw_window_ms: 500,
            max_lag_bytes: 0,
            require_known_lag: false,
            causal_lsn: true,
            causal_token_secret: None,
        }
    }
}

/// Query-analytics configuration (TOML-friendly, always present). Converted to
/// `crate::analytics::AnalyticsConfig` at startup and only active when the
/// `query-analytics` feature is compiled in AND `enabled = true`. Thresholds,
/// sampling, slow-query log settings, and pattern bounds apply live on SIGHUP.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct AnalyticsToml {
    /// Record per-query statistics, slow-query log, and pattern detection.
    /// Default `false`.
    pub enabled: bool,
    /// Queries slower than this (milliseconds) are added to the slow-query log
    /// (unless overridden by `[analytics.slow_query] threshold_ms`).
    pub slow_query_ms: u64,
    /// Maximum distinct query fingerprints to track.
    pub max_fingerprints: u32,
    /// Capacity of the bounded queue between the connection tasks and the
    /// single background analytics consumer. Fingerprinting, metrics, pattern
    /// detection and cost attribution all run on that consumer, so the query
    /// relay only pays a `try_send`. An execution arriving when the queue is
    /// full is DROPPED (counted as `analytics_dropped_total` on
    /// `GET /api/analytics`) rather than blocking the relay. Must be >= 1.
    pub queue_capacity: u32,
    /// Bound on the memoized raw-SQL -> fingerprint cache. Repeat statements
    /// skip all six regex normalization passes. `0` disables memoization.
    pub fingerprint_cache_size: u32,
    /// Largest statement, in bytes, that may enter the fingerprint memo. The
    /// memo key is the raw SQL, so without this the cache is bounded only by
    /// entry COUNT and a client issuing large distinct statements could pin
    /// `fingerprint_cache_size` of them. Longer statements are still
    /// fingerprinted, just never memoized. Must be >= 1.
    pub fingerprint_cache_max_sql_bytes: u32,
    /// Show the statement text as the client sent it (literals included) in
    /// the slow-query log, its `log_file` and `GET /api/analytics/slow`.
    /// Default `false`: only the normalized form (`select * from t where id
    /// = ?`), which holds no literal value.
    pub expose_query_text: bool,
    /// `[analytics.slow_query]`: the slow-query log.
    pub slow_query: AnalyticsSlowQueryToml,
    /// `[analytics.patterns]`: N+1 and burst detection.
    pub patterns: AnalyticsPatternsToml,
    /// `[analytics.sampling]`: record only a share of the executions.
    pub sampling: AnalyticsSamplingToml,
}

impl Default for AnalyticsToml {
    fn default() -> Self {
        Self {
            enabled: false,
            slow_query_ms: 1000,
            max_fingerprints: 10000,
            // Kept in sync with the library-side constants by
            // `analytics::config::tests` + `config::tests` (this crate's
            // `src/analytics` is cfg-gated behind `query-analytics` while
            // `config.rs` is not, so the literals cannot reference
            // `DEFAULT_ANALYTICS_QUEUE_CAPACITY` /
            // `DEFAULT_FINGERPRINT_CACHE_SIZE` /
            // `DEFAULT_FINGERPRINT_CACHE_MAX_SQL_BYTES` directly).
            queue_capacity: 8192,
            fingerprint_cache_size: 10000,
            fingerprint_cache_max_sql_bytes: 4096,
            expose_query_text: false,
            slow_query: AnalyticsSlowQueryToml::default(),
            patterns: AnalyticsPatternsToml::default(),
            sampling: AnalyticsSamplingToml::default(),
        }
    }
}

impl AnalyticsToml {
    /// Effective slow-query threshold in milliseconds (`[analytics.slow_query]
    /// threshold_ms` when set, otherwise `[analytics] slow_query_ms`).
    pub fn effective_slow_query_ms(&self) -> u64 {
        self.slow_query.threshold_ms.unwrap_or(self.slow_query_ms)
    }
}

/// `[analytics.slow_query]`: the slow-query log of executions slower than
/// `[analytics] slow_query_ms` (or `threshold_ms` when set here).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct AnalyticsSlowQueryToml {
    /// Keep the slow-query log. Default `true`.
    pub enabled: bool,
    /// Optional nested threshold (milliseconds); overrides `[analytics]
    /// slow_query_ms` when set.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub threshold_ms: Option<u64>,
    /// Longest statement text an entry keeps, in bytes; a longer one is cut
    /// at a character boundary and marked `...`. Default 4096, >= 1.
    pub max_query_length: usize,
    /// Most recent entries kept in memory (`GET /api/analytics/slow`).
    /// Default 1000, >= 1.
    pub max_recent_entries: usize,
    /// Also append each entry as a line to this file (opened at startup with
    /// `0600` permissions on Unix; startup/reload fails when it cannot be
    /// opened). Default: none.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub log_file: Option<String>,
}

impl Default for AnalyticsSlowQueryToml {
    fn default() -> Self {
        Self {
            enabled: true,
            threshold_ms: None,
            max_query_length: 4096,
            max_recent_entries: 1000,
            log_file: None,
        }
    }
}

/// `[analytics.patterns]`: per-session anti-pattern detection. An alert is
/// kept once per pattern (a session and statement for N+1, a session for a
/// burst) and updated while the pattern goes on.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct AnalyticsPatternsToml {
    /// Detect N+1 query patterns. Default `true`.
    pub n_plus_one_detection: bool,
    /// Executions of one statement shape in one session within
    /// `n_plus_one_window_ms` that make an N+1 pattern. Default 5, >= 2.
    pub n_plus_one_threshold: usize,
    /// The N+1 window, milliseconds. Default 5000, >= 1.
    pub n_plus_one_window_ms: u64,
    /// Detect query bursts. Default `true`.
    pub burst_detection: bool,
    /// Queries of one session within `burst_window_ms` that make a burst.
    /// Default 50, >= 1.
    pub burst_threshold: usize,
    /// The burst window, milliseconds. Default 100, >= 1.
    pub burst_window_ms: u64,
    /// Recent queries remembered per session (the detection looks at no
    /// more). Default 100; at least each enabled threshold.
    pub session_history_size: usize,
    /// A session's history is dropped after this long without a query,
    /// seconds. Default 300, >= 1.
    pub session_timeout_secs: u64,
    /// Most sessions with a history; the least recently active is dropped
    /// first. Default 10000, >= 1.
    pub max_sessions: usize,
    /// Most alerts kept; the least recently seen is dropped first.
    /// Default 1000, >= 1.
    pub max_alerts: usize,
}

impl Default for AnalyticsPatternsToml {
    fn default() -> Self {
        Self {
            n_plus_one_detection: true,
            n_plus_one_threshold: 5,
            n_plus_one_window_ms: 5000,
            burst_detection: true,
            burst_threshold: 50,
            burst_window_ms: 100,
            session_history_size: 100,
            session_timeout_secs: 300,
            max_sessions: 10000,
            max_alerts: 1000,
        }
    }
}

/// `[analytics.sampling]`: record only a share of the executions, to bound
/// the analytics overhead on very busy proxies. Statistics then count the
/// sampled executions only.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct AnalyticsSamplingToml {
    /// Sample. Default `false` (every execution is recorded).
    pub enabled: bool,
    /// Share of executions recorded, 0.0 to 1.0. Default 1.0.
    pub rate: f64,
    /// Always record an execution slower than the slow-query threshold. Default `true`.
    pub always_sample_slow: bool,
    /// Always record an execution that failed. Default `true`.
    pub always_sample_errors: bool,
}

impl Default for AnalyticsSamplingToml {
    fn default() -> Self {
        Self {
            enabled: false,
            rate: 1.0,
            always_sample_slow: true,
            always_sample_errors: true,
        }
    }
}

impl ProxyConfig {
    /// `[analytics.slow_query]`, `[analytics.patterns]`, `[analytics.sampling]`.
    fn validate_analytics_sections(&self) -> Result<()> {
        let a = &self.analytics;
        let err = |m: String| Err(ProxyError::Config(format!("analytics.{m}")));
        if a.max_fingerprints == 0 {
            return err("max_fingerprints must be >= 1".to_string());
        }
        if a.slow_query.max_query_length == 0 || a.slow_query.max_recent_entries == 0 {
            return err(
                "slow_query.max_query_length and slow_query.max_recent_entries must be >= 1"
                    .to_string(),
            );
        }
        let p = &a.patterns;
        if p.n_plus_one_threshold < 2 {
            return err("patterns.n_plus_one_threshold must be >= 2".to_string());
        }
        if p.burst_threshold == 0
            || p.burst_window_ms == 0
            || p.n_plus_one_window_ms == 0
            || p.session_timeout_secs == 0
            || p.max_sessions == 0
            || p.max_alerts == 0
        {
            return err(
                "patterns.burst_threshold, burst_window_ms, n_plus_one_window_ms, \
                 session_timeout_secs, max_sessions and max_alerts must be >= 1"
                    .to_string(),
            );
        }
        let needed = [
            (p.n_plus_one_detection, p.n_plus_one_threshold),
            (p.burst_detection, p.burst_threshold),
        ]
        .iter()
        .filter(|(on, _)| *on)
        .map(|(_, n)| *n)
        .max()
        .unwrap_or(1);
        if p.session_history_size < needed {
            return err(format!(
                "patterns.session_history_size ({}) must hold at least each enabled threshold ({})",
                p.session_history_size, needed
            ));
        }
        if !(0.0..=1.0).contains(&a.sampling.rate) {
            return err("sampling.rate must be between 0.0 and 1.0".to_string());
        }
        Ok(())
    }
}

#[cfg(feature = "query-analytics")]
impl AnalyticsToml {
    /// The analytics engine's configuration.
    pub fn to_analytics_config(&self) -> crate::analytics::AnalyticsConfig {
        let p = &self.patterns;
        let mut slow_query = crate::analytics::SlowQueryConfig::default()
            .with_enabled(self.slow_query.enabled)
            .with_threshold_ms(self.effective_slow_query_ms())
            .with_max_query_length(self.slow_query.max_query_length)
            .with_max_recent(self.slow_query.max_recent_entries);
        if let Some(ref path) = self.slow_query.log_file {
            slow_query = slow_query.with_log_file(path);
        }
        crate::analytics::AnalyticsConfig::builder()
            .enabled(self.enabled)
            .max_fingerprints(self.max_fingerprints as usize)
            .queue_capacity(self.queue_capacity as usize)
            .fingerprint_cache_size(self.fingerprint_cache_size as usize)
            .fingerprint_cache_max_sql_bytes(self.fingerprint_cache_max_sql_bytes as usize)
            .expose_query_text(self.expose_query_text)
            .slow_query(slow_query)
            .patterns(crate::analytics::PatternConfig {
                n_plus_one_detection: p.n_plus_one_detection,
                n_plus_one_threshold: p.n_plus_one_threshold,
                n_plus_one_window: Duration::from_millis(p.n_plus_one_window_ms),
                burst_detection: p.burst_detection,
                burst_threshold: p.burst_threshold,
                burst_window: Duration::from_millis(p.burst_window_ms),
                session_history_size: p.session_history_size,
                session_timeout: Duration::from_secs(p.session_timeout_secs),
                max_sessions: p.max_sessions,
                max_alerts: p.max_alerts,
            })
            .sampling(crate::analytics::SamplingConfig {
                enabled: self.sampling.enabled,
                rate: self.sampling.rate,
                always_sample_slow: self.sampling.always_sample_slow,
                always_sample_errors: self.sampling.always_sample_errors,
            })
            .build()
    }
}

/// Anomaly-detector configuration (TOML-friendly, always present so configs
/// round-trip on any build). Converted to `crate::anomaly::AnomalyConfig` at
/// startup and only consumed when the `anomaly-detection` feature is compiled
/// in. Every default reproduces the detector's historical hardcoded
/// `AnomalyConfig::default()` (and the old `MAX_SEEN_FINGERPRINTS` const)
/// EXACTLY, so an absent `[anomaly]` section changes nothing.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AnomalyToml {
    /// Master switch for the in-process anomaly detector. Default `true` so
    /// existing 3.0/3.1 configs keep identical behaviour when omitted.
    #[serde(default = "default_true_bool")]
    pub enabled: bool,
    /// Rolling window for the per-tenant rate EWMA, seconds. Must be >= 1.
    #[serde(default = "default_anomaly_rate_window_secs")]
    pub rate_window_secs: u64,
    /// Minimum z-score before a rate spike fires. Must be finite and > 0.
    #[serde(default = "default_anomaly_spike_z_threshold")]
    pub spike_z_threshold: f64,
    /// Window for failed-auth (credential-stuffing) bursts, seconds. Must be
    /// >= 1.
    #[serde(default = "default_anomaly_auth_window_secs")]
    pub auth_window_secs: u64,
    /// Failures inside the auth window that escalate to Critical.
    #[serde(default = "default_anomaly_auth_critical_count")]
    pub auth_critical_count: u32,
    /// Failures inside the auth window that escalate to Warning. Must be
    /// <= `auth_critical_count`.
    #[serde(default = "default_anomaly_auth_warning_count")]
    pub auth_warning_count: u32,
    /// Maximum events kept in the in-memory ring buffer. Must be >= 1.
    #[serde(default = "default_anomaly_event_buffer_size")]
    pub event_buffer_size: usize,
    /// Emit novel-query fingerprints as informational events. Set `false` to
    /// suppress on high-churn workloads (e.g. ad-hoc analytics).
    #[serde(default = "default_anomaly_emit_novel_queries")]
    pub emit_novel_queries: bool,
    /// Upper bound on the novel-query fingerprint set before it is cleared
    /// (bounds memory on high-cardinality SQL). Must be >= 1.
    #[serde(default = "default_anomaly_max_seen_fingerprints")]
    pub max_seen_fingerprints: usize,
    /// Most `(user, client address)` failed-authentication windows tracked at
    /// once by the credential-stuffing detector (bounds memory when failures
    /// come from many sources). Must be >= 1.
    #[serde(default = "default_anomaly_max_auth_windows")]
    pub max_auth_windows: usize,
}

fn default_anomaly_rate_window_secs() -> u64 {
    60
}
fn default_anomaly_spike_z_threshold() -> f64 {
    3.0
}
fn default_anomaly_auth_window_secs() -> u64 {
    60
}
fn default_anomaly_auth_critical_count() -> u32 {
    10
}
fn default_anomaly_auth_warning_count() -> u32 {
    5
}
fn default_anomaly_event_buffer_size() -> usize {
    1024
}
fn default_anomaly_emit_novel_queries() -> bool {
    true
}
fn default_anomaly_max_seen_fingerprints() -> usize {
    100_000
}
fn default_anomaly_max_auth_windows() -> usize {
    10_000
}

impl Default for AnomalyToml {
    fn default() -> Self {
        Self {
            enabled: true,
            rate_window_secs: default_anomaly_rate_window_secs(),
            spike_z_threshold: default_anomaly_spike_z_threshold(),
            auth_window_secs: default_anomaly_auth_window_secs(),
            auth_critical_count: default_anomaly_auth_critical_count(),
            auth_warning_count: default_anomaly_auth_warning_count(),
            event_buffer_size: default_anomaly_event_buffer_size(),
            emit_novel_queries: default_anomaly_emit_novel_queries(),
            max_seen_fingerprints: default_anomaly_max_seen_fingerprints(),
            max_auth_windows: default_anomaly_max_auth_windows(),
        }
    }
}

#[cfg(feature = "anomaly-detection")]
impl AnomalyToml {
    /// Build the runtime detector config from the parsed `[anomaly]` section.
    /// Field-for-field; the defaults above guarantee this equals
    /// `crate::anomaly::AnomalyConfig::default()` when the section is absent.
    pub fn to_anomaly_config(&self) -> crate::anomaly::AnomalyConfig {
        crate::anomaly::AnomalyConfig {
            enabled: self.enabled,
            rate_window_secs: self.rate_window_secs,
            spike_z_threshold: self.spike_z_threshold,
            auth_window_secs: self.auth_window_secs,
            auth_critical_count: self.auth_critical_count,
            auth_warning_count: self.auth_warning_count,
            event_buffer_size: self.event_buffer_size,
            emit_novel_queries: self.emit_novel_queries,
            max_seen_fingerprints: self.max_seen_fingerprints,
            max_auth_windows: self.max_auth_windows,
        }
    }
}

/// Circuit-breaker configuration (TOML-friendly, always present). Converted to
/// `crate::circuit_breaker::ManagerConfig` at startup and only enforced when
/// the `circuit-breaker` feature is compiled in AND `enabled = true`.
///
/// A node's circuit opens when `failure_threshold` backend faults land within
/// the last `failure_window_secs` (a sliding window: successes in between do
/// not reset the count; a fault leaves the count when it is older than the
/// window). An open circuit fast-fails for `open_secs`, then turns half-open
/// and admits up to `half_open_max_probes` requests at once as probes:
/// `success_threshold` successful probes close it, a failed one opens it
/// again for another `open_secs`. Every key but `enabled` applies at a SIGHUP.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct CircuitBreakerToml {
    /// Trip backends out of rotation after repeated failures. Default
    /// `false`. Read at startup.
    pub enabled: bool,
    /// Backend faults within `failure_window_secs` that open a node's
    /// circuit. Default 5, >= 1.
    pub failure_threshold: u32,
    /// The sliding window the faults are counted in, seconds. Default 30,
    /// >= 1.
    pub failure_window_secs: u64,
    /// How long a circuit stays open before a half-open probe is allowed,
    /// seconds. Default 10. Also accepted as `cooldown_secs`.
    #[serde(alias = "cooldown_secs")]
    pub open_secs: u64,
    /// Successful probes that close a half-open circuit. Default 3, >= 1.
    /// Also accepted as `half_open_success_threshold`.
    #[serde(alias = "half_open_success_threshold")]
    pub success_threshold: u32,
    /// Requests a half-open circuit admits as probes at once; more are
    /// fast-failed. Default 2, >= 1.
    pub half_open_max_probes: u32,
    /// SQLSTATEs of backend `ErrorResponse`s that count as node faults (an
    /// SQL error is otherwise the backend answering, never a fault), e.g.
    /// `["57P01", "57P03", "53300"]`. Default empty.
    pub trip_on_sqlstates: Vec<String>,
    /// Learn each node's normal failure level and trip only above it: the
    /// threshold becomes `mean + adaptive_sigma * stddev` of the faults per
    /// `failure_window_secs` period over the last `adaptive_window_secs`,
    /// between `adaptive_min_threshold` and `adaptive_max_threshold`, once
    /// `adaptive_min_samples` periods are known (`failure_threshold` until
    /// then). Default `false`.
    pub adaptive_enabled: bool,
    /// The history the adaptive threshold learns from, seconds. Default
    /// 3600, at least `failure_window_secs`.
    pub adaptive_window_secs: u64,
    /// Lowest adaptive threshold. Default 0 = `failure_threshold` (so a
    /// node's quiet history never makes it trip sooner than without).
    pub adaptive_min_threshold: u32,
    /// Highest adaptive threshold. Default 100, at least the lowest.
    pub adaptive_max_threshold: u32,
    /// Standard deviations above the mean. Default 3.0, finite and >= 0.
    pub adaptive_sigma: f64,
    /// Periods of history needed before the threshold adapts. Default 10,
    /// >= 2.
    pub adaptive_min_samples: u32,
    /// Per-node overrides (`[[circuit_breaker.nodes]]`).
    pub nodes: Vec<CircuitBreakerNodeToml>,
}

impl Default for CircuitBreakerToml {
    fn default() -> Self {
        Self {
            enabled: false,
            failure_threshold: 5,
            failure_window_secs: 30,
            open_secs: 10,
            success_threshold: 3,
            half_open_max_probes: 2,
            trip_on_sqlstates: Vec::new(),
            adaptive_enabled: false,
            adaptive_window_secs: 3600,
            adaptive_min_threshold: 0,
            adaptive_max_threshold: 100,
            adaptive_sigma: 3.0,
            adaptive_min_samples: 10,
            nodes: Vec::new(),
        }
    }
}

/// `[[circuit_breaker.nodes]]`: one node's own circuit settings. Unset keys
/// take the `[circuit_breaker]` value.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CircuitBreakerNodeToml {
    /// The node: its `[[nodes]] name`, or its `host:port`.
    pub node: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub failure_threshold: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub failure_window_secs: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub open_secs: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub success_threshold: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub half_open_max_probes: Option<u32>,
}

/// Most failure windows an adaptive circuit breaker's history covers
/// (`adaptive_window_secs / failure_window_secs`): it keeps one count per
/// window, about 24 bytes each per node, and recomputes its statistics over
/// them once per window.
const MAX_ADAPTIVE_PERIODS: u64 = 100_000;

impl CircuitBreakerToml {
    /// The adaptive floor: `adaptive_min_threshold`, or `failure_threshold`
    /// when it is 0.
    pub fn adaptive_floor(&self) -> u32 {
        match self.adaptive_min_threshold {
            0 => self.failure_threshold,
            n => n,
        }
    }

    /// Check the section: thresholds and windows, the SQLSTATEs, the
    /// adaptive bounds, and that each node override names one configured
    /// node once and sets something.
    fn validate(&self, nodes: &[NodeConfig]) -> Result<()> {
        let err = |m: String| Err(ProxyError::Config(format!("circuit_breaker.{m}")));
        if self.failure_threshold == 0
            || self.success_threshold == 0
            || self.half_open_max_probes == 0
        {
            return err(
                "failure_threshold, success_threshold and half_open_max_probes must be >= 1"
                    .to_string(),
            );
        }
        if self.failure_window_secs == 0 {
            return err("failure_window_secs must be >= 1".to_string());
        }
        for code in &self.trip_on_sqlstates {
            if code.len() != 5
                || !code
                    .bytes()
                    .all(|b| b.is_ascii_digit() || b.is_ascii_uppercase())
            {
                return err(format!(
                    "trip_on_sqlstates: {code:?} is not a SQLSTATE (five digits or upper-case letters)"
                ));
            }
        }
        if self.adaptive_enabled {
            if self.adaptive_min_samples < 2 {
                return err("adaptive_min_samples must be >= 2".to_string());
            }
            let windows = std::iter::once(self.failure_window_secs)
                .chain(self.nodes.iter().filter_map(|n| n.failure_window_secs));
            for window in windows.filter(|w| *w > 0) {
                let periods = self.adaptive_window_secs / window;
                if periods < u64::from(self.adaptive_min_samples) {
                    return err(format!(
                        "adaptive_window_secs ({}) must cover adaptive_min_samples ({}) failure \
                         windows of {window} s",
                        self.adaptive_window_secs, self.adaptive_min_samples
                    ));
                }
                if periods > MAX_ADAPTIVE_PERIODS {
                    return err(format!(
                        "adaptive_window_secs ({}) covers more than {MAX_ADAPTIVE_PERIODS} \
                         failure windows of {window} s (the history keeps one count per window)",
                        self.adaptive_window_secs
                    ));
                }
            }
            if !self.adaptive_sigma.is_finite() || self.adaptive_sigma < 0.0 {
                return err("adaptive_sigma must be a finite number >= 0".to_string());
            }
            if self.adaptive_max_threshold < self.adaptive_floor() {
                return err(format!(
                    "adaptive_max_threshold ({}) must be at least the adaptive floor ({})",
                    self.adaptive_max_threshold,
                    self.adaptive_floor()
                ));
            }
        }
        let mut seen = std::collections::HashSet::new();
        for n in &self.nodes {
            let Some(node) = nodes
                .iter()
                .find(|c| c.name.as_deref() == Some(n.node.as_str()) || c.address() == n.node)
            else {
                return err(format!(
                    "nodes: {:?} is not a configured node (a [[nodes]] name or host:port)",
                    n.node
                ));
            };
            if !seen.insert(node.address().to_string()) {
                return err(format!("nodes: {:?} has two entries", n.node));
            }
            if n.failure_threshold.is_none()
                && n.failure_window_secs.is_none()
                && n.open_secs.is_none()
                && n.success_threshold.is_none()
                && n.half_open_max_probes.is_none()
            {
                return err(format!("nodes: the entry for {:?} sets nothing", n.node));
            }
            if [
                n.failure_threshold,
                n.success_threshold,
                n.half_open_max_probes,
            ]
            .contains(&Some(0))
                || n.failure_window_secs == Some(0)
            {
                return err(format!(
                    "nodes: {:?}: failure_threshold, failure_window_secs, success_threshold and \
                     half_open_max_probes must be >= 1",
                    n.node
                ));
            }
        }
        Ok(())
    }
}

#[cfg(feature = "circuit-breaker")]
impl CircuitBreakerToml {
    /// The breaker manager's configuration; `[[circuit_breaker.nodes]]`
    /// entries are resolved to node addresses through `nodes`.
    pub fn to_manager_config(&self, nodes: &[NodeConfig]) -> crate::circuit_breaker::ManagerConfig {
        use crate::circuit_breaker::{
            AdaptiveSettings, CircuitBreakerConfig, ManagerConfig, NodeOverride,
        };
        let base = CircuitBreakerConfig {
            failure_threshold: self.failure_threshold,
            failure_window: Duration::from_secs(self.failure_window_secs),
            cooldown: Duration::from_secs(self.open_secs),
            half_open_success_threshold: self.success_threshold,
            half_open_max_probes: self.half_open_max_probes,
            adaptive_enabled: self.adaptive_enabled,
            adaptive: AdaptiveSettings {
                window: Duration::from_secs(self.adaptive_window_secs),
                min_threshold: self.adaptive_floor(),
                max_threshold: self.adaptive_max_threshold,
                sigma: self.adaptive_sigma,
                min_samples: self.adaptive_min_samples as usize,
            },
            trip_on_sqlstates: self.trip_on_sqlstates.iter().cloned().collect(),
            ..Default::default()
        };
        let mut config = ManagerConfig::new(base);
        for n in &self.nodes {
            let address = nodes
                .iter()
                .find(|c| c.name.as_deref() == Some(n.node.as_str()) || c.address() == n.node)
                .map_or_else(|| n.node.clone(), |c| c.address().to_string());
            let mut o = NodeOverride::new(address);
            o.failure_threshold = n.failure_threshold;
            o.failure_window = n.failure_window_secs.map(Duration::from_secs);
            o.cooldown = n.open_secs.map(Duration::from_secs);
            o.half_open_success_threshold = n.success_threshold;
            o.half_open_max_probes = n.half_open_max_probes;
            config = config.with_node_override(o);
        }
        config
    }
}

/// How rate-limit buckets are keyed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum RateLimitKeyBy {
    /// One bucket per authenticated user (startup `user` param).
    #[default]
    User,
    /// One bucket per client IP address.
    ClientIp,
    /// One bucket per target database.
    Database,
    /// A single global bucket for the whole proxy.
    Global,
    /// One bucket per tenant, resolved from the session's pre-rewrite tenant
    /// identity (or `[multi_tenancy] identify_by` at admission); a session
    /// with no known tenant uses `unknown_tenant_key`.
    Tenant,
}

/// What a request over its bucket's limit does (`[rate_limit] on_limit`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum RateLimitExceededAction {
    /// Refused at once with SQLSTATE 53400.
    #[default]
    Reject,
    /// Waits its turn among the bucket's waiters (FIFO) for a token, up to
    /// `max_wait_ms`, then runs; refused (53400) when it cannot get one in
    /// time or `queue_size` requests of the bucket already wait.
    Queue,
    /// Retries every `throttle_delay_ms` for a token, up to `max_wait_ms`,
    /// then runs; refused like `queue`.
    Throttle,
}

/// What a `/*cost=N*/` or `/*helios:cost=N*/` comment does (`[rate_limit] cost_hints`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum RateLimitCostHints {
    /// Hints are not read.
    #[default]
    Ignore,
    /// A hint above the estimate raises it; a lower one is ignored (so a
    /// client can never make a statement cheaper).
    RaiseOnly,
}

/// A rate-limit session priority level (ordered from lowest to highest).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RateLimitPriority {
    Background,
    Low,
    Normal,
    High,
    Critical,
}

impl RateLimitPriority {
    /// The level a startup `helios.priority` value names.
    pub fn parse(value: &str) -> Option<Self> {
        match value.trim().to_ascii_lowercase().as_str() {
            "background" => Some(Self::Background),
            "low" => Some(Self::Low),
            "normal" => Some(Self::Normal),
            "high" => Some(Self::High),
            "critical" => Some(Self::Critical),
            _ => None,
        }
    }
}

/// `[rate_limit.priority]`: cost multipliers per session priority level
/// (`Critical=0.5x`, `High=0.75x`, `Normal=1.0x`, `Low=1.5x`, `Background=2.0x`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct RateLimitPriorityToml {
    pub critical: f64,
    pub high: f64,
    pub normal: f64,
    pub low: f64,
    pub background: f64,
}

impl Default for RateLimitPriorityToml {
    fn default() -> Self {
        Self {
            critical: 0.5,
            high: 0.75,
            normal: 1.0,
            low: 1.5,
            background: 2.0,
        }
    }
}

/// `[rate_limit.costs]`: the weights of the cost estimate
/// (`cost_estimation = true`), in tokens.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct RateLimitCostsToml {
    /// `SELECT`, `WITH`, `VALUES`, `TABLE`, `SHOW`.
    pub select: u32,
    /// `INSERT`, `COPY`.
    pub insert: u32,
    pub update: u32,
    pub delete: u32,
    /// `CREATE`, `ALTER`, `DROP`, `TRUNCATE`, `COMMENT`, `GRANT`, `REVOKE`.
    pub ddl: u32,
    /// `ANALYZE`, `VACUUM`, `REINDEX`, `CLUSTER`, `REFRESH`.
    pub admin: u32,
    /// `BEGIN`, `START`, `COMMIT`, `END`, `ROLLBACK`, `ABORT`, `SAVEPOINT`,
    /// `RELEASE`.
    pub transaction: u32,
    /// A read with a pgvector distance operator or distance function.
    pub vector_search: u32,
    /// Any other statement, and a legacy `FunctionCall`.
    pub other: u32,
    /// Factor for a statement that reads or changes a whole table (`SELECT
    /// ... FROM` or `UPDATE`/`DELETE` without `WHERE`). >= 1.
    pub full_scan_multiplier: u32,
    /// Added per `ORDER BY`, `DISTINCT`, `UNION`, `CROSS JOIN`, `FULL [OUTER] JOIN`.
    pub expensive_clause: u32,
    /// Added per `JOIN` keyword.
    pub join: u32,
    /// Added per nested `(SELECT ...)` subquery.
    pub subquery: u32,
    /// Added per `GROUP BY` / `HAVING` / aggregate function.
    pub aggregation: u32,
    /// Added per `WITH` CTE clause.
    pub cte: u32,
    /// Optional per-statement cost cap (`0` defers to `[rate_limit] max_cost`
    /// / the bucket burst).
    pub max_cost: u32,
}

impl Default for RateLimitCostsToml {
    fn default() -> Self {
        Self {
            select: 1,
            insert: 2,
            update: 3,
            delete: 3,
            ddl: 10,
            admin: 5,
            transaction: 1,
            vector_search: 3,
            other: 1,
            full_scan_multiplier: 5,
            expensive_clause: 1,
            join: 1,
            subquery: 2,
            aggregation: 1,
            cte: 1,
            max_cost: 0,
        }
    }
}

/// `[[rate_limit.overrides]]`: one bucket's own limits.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RateLimitOverrideToml {
    /// The bucket, as it is displayed: `user:<name>`, `ip:<address>`,
    /// `db:<database>`, `tenant:<id>` or `global`.
    pub key: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub qps: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub burst: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_concurrent: Option<u32>,
    #[serde(
        default,
        alias = "exceeded_action",
        skip_serializing_if = "Option::is_none"
    )]
    pub on_limit: Option<RateLimitExceededAction>,
}

/// A rate-limit bucket key as written (`user:alice`, `ip:10.0.0.7`,
/// `db:shop`, `tenant:acme`, `global`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RateLimitKeySpec {
    Global,
    User(String),
    ClientIp(std::net::IpAddr),
    Database(String),
    Tenant(String),
}

impl RateLimitKeySpec {
    /// Parse a key as the limiter displays it.
    pub fn parse(text: &str) -> std::result::Result<Self, String> {
        let text = text.trim();
        if text.eq_ignore_ascii_case("global") {
            return Ok(Self::Global);
        }
        let (kind, value) = text.split_once(':').ok_or_else(|| {
            format!(
                "rate-limit key {text:?} is not one of global, user:<name>, ip:<address>, \
                 db:<database>, tenant:<id>"
            )
        })?;
        if value.is_empty() {
            return Err(format!("rate-limit key {text:?} names no {kind}"));
        }
        match kind {
            "user" => Ok(Self::User(value.to_string())),
            "db" => Ok(Self::Database(value.to_string())),
            "tenant" => Ok(Self::Tenant(value.to_string())),
            "ip" => value
                .parse()
                .map(Self::ClientIp)
                .map_err(|_| format!("rate-limit key {text:?}: {value:?} is not an IP address")),
            other => Err(format!(
                "rate-limit key {text:?}: unknown kind {other:?} (global, user, ip, db, tenant)"
            )),
        }
    }
}

/// Rate-limiting configuration (TOML-friendly, always present so configs
/// round-trip on any build). Converted to `crate::rate_limit::RateLimitConfig`
/// at startup and only enforced when the `rate-limiting` feature is compiled
/// in AND `enabled = true`.
///
/// A SIGHUP applies every key live, to existing buckets too (they are
/// resized at their next request), except `enabled`, `key_by` and
/// `unknown_tenant_key`, which keep their running values and log "restart
/// to apply" (a session's bucket key is resolved once, at its first
/// request). `priority_by_user` applies from each session's next request.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct RateLimitToml {
    /// Enforce rate limits. Default `false`.
    pub enabled: bool,
    /// Sustained queries per second per bucket. Default 1000, >= 1.
    pub default_qps: u32,
    /// Burst capacity (token-bucket depth) per bucket. Default 2000, >= 1.
    pub default_burst: u32,
    /// Requests each bucket may have in flight at once; a request over it is
    /// refused with 53400 (not queued). `0` = not enforced. Per-tenant
    /// concurrency with queueing is `[multi_tenancy]
    /// max_active_queries_per_tenant`. Also accepted as `default_concurrency`.
    #[serde(alias = "default_concurrency")]
    pub max_concurrent: u32,
    /// What each bucket is keyed on.
    pub key_by: RateLimitKeyBy,
    /// Under `key_by = "tenant"`: the bucket key used when a session has no
    /// resolved tenant. `"_unknown"` (default) shares `tenant:_unknown`;
    /// `"user"` or `"client_ip"` falls back to the session's user or IP.
    pub unknown_tenant_key: String,
    /// An optional second limit beside the token bucket: at most
    /// `window_max_requests` requests per bucket within any `window_secs`.
    /// `0` (default) = no window.
    pub window_max_requests: u32,
    /// Length of that window, seconds. Default `60`; must be >= 1.
    pub window_secs: u64,
    /// Sub-window counters the window is kept in: it is exact to
    /// `window_secs / window_sub_windows`, and costs 4 bytes per sub-window
    /// per bucket. Default 60; >= 1, and one sub-window at least 1 ms.
    pub window_sub_windows: u32,
    /// How often the state of idle buckets is dropped (a bucket back at its
    /// capacity, a window with nothing in it: what a new request of that key
    /// would create anyway), seconds. Bounds memory with many distinct keys
    /// (`key_by = "client_ip"`). Default `60`; must be >= 1.
    pub cleanup_interval_secs: u64,
    /// Most buckets with a state of their own. The requests of further keys
    /// share one overflow bucket (the default limits) until idle buckets
    /// are dropped. Default 100000; `0` = no bound.
    pub max_buckets: usize,
    /// Charge each request its estimated cost instead of one token (one
    /// quote-aware pass over the statement per request). Default `false`.
    /// Also accepted as `cost_estimation_enabled`.
    #[serde(alias = "cost_estimation_enabled")]
    pub cost_estimation: bool,
    /// What a `/*cost=N*/` or `/*helios:cost=N*/` comment does: `ignore`
    /// (default) or `raise_only`. Needs `cost_estimation`.
    pub cost_hints: RateLimitCostHints,
    /// Most tokens one request is charged; `0` (default) = `[rate_limit.costs]
    /// max_cost` or the bucket's burst. A request is never charged more than
    /// its bucket's burst, so a full bucket admits any request.
    pub max_cost: u32,
    /// What a request over its bucket's limit does: `reject` (default),
    /// `queue` or `throttle`. Also accepted as `exceeded_action`.
    #[serde(alias = "exceeded_action")]
    pub on_limit: RateLimitExceededAction,
    /// Longest a `queue` / `throttle` request waits for its token,
    /// milliseconds; also the longest a message continuing an admitted
    /// request is paced. Default 5000.
    pub max_wait_ms: u64,
    /// Requests of one bucket that may wait for a token at once; one more
    /// is refused at once. Default 1000.
    pub queue_size: u32,
    /// The delay between a `throttle` request's tries, milliseconds.
    /// Default 100.
    pub throttle_delay_ms: u64,
    /// `[rate_limit.costs]`: the weights of the estimate.
    pub costs: RateLimitCostsToml,
    /// `[rate_limit.priority]`: the cost multiplier of each priority level.
    pub priority: RateLimitPriorityToml,
    /// The priority each user's sessions run at (default `normal`). A client
    /// may only lower its own, with the startup parameter `helios.priority`
    /// (or `-c helios.priority=low` in `options`).
    pub priority_by_user: std::collections::BTreeMap<String, RateLimitPriority>,
    /// `[[rate_limit.overrides]]`: per-bucket limits.
    pub overrides: Vec<RateLimitOverrideToml>,
}

impl Default for RateLimitToml {
    fn default() -> Self {
        Self {
            enabled: false,
            default_qps: 1000,
            default_burst: 2000,
            max_concurrent: 0,
            key_by: RateLimitKeyBy::User,
            unknown_tenant_key: "_unknown".to_string(),
            window_max_requests: 0,
            window_secs: 60,
            window_sub_windows: 60,
            cleanup_interval_secs: 60,
            max_buckets: 100_000,
            cost_estimation: false,
            cost_hints: RateLimitCostHints::Ignore,
            max_cost: 0,
            costs: RateLimitCostsToml::default(),
            on_limit: RateLimitExceededAction::Reject,
            max_wait_ms: 5000,
            queue_size: 1000,
            throttle_delay_ms: 100,
            priority: RateLimitPriorityToml::default(),
            priority_by_user: std::collections::BTreeMap::new(),
            overrides: Vec::new(),
        }
    }
}

impl RateLimitToml {
    fn validate(&self) -> Result<()> {
        let err = |m: String| Err(ProxyError::Config(format!("rate_limit.{m}")));
        if self.window_secs == 0 || self.cleanup_interval_secs == 0 {
            return err(
                "window_secs and rate_limit.cleanup_interval_secs must be >= 1".to_string(),
            );
        }
        if self.unknown_tenant_key.trim().is_empty() {
            return err("unknown_tenant_key must not be empty".to_string());
        }
        if self.window_sub_windows == 0
            || u64::from(self.window_sub_windows) > self.window_secs.saturating_mul(1000)
        {
            return err(format!(
                "window_sub_windows must be >= 1 and leave each sub-window at least 1 ms \
                 (window_secs = {} allows at most {})",
                self.window_secs,
                self.window_secs.saturating_mul(1000)
            ));
        }
        if !self.enabled {
            return Ok(());
        }
        if self.default_qps == 0 || self.default_burst == 0 {
            return err("default_qps and rate_limit.default_burst must be >= 1".to_string());
        }
        if self.cost_hints == RateLimitCostHints::RaiseOnly && !self.cost_estimation {
            return err(
                "cost_hints = \"raise_only\" needs cost_estimation = true (hints are read \
                 with the estimate)"
                    .to_string(),
            );
        }
        if self.costs.full_scan_multiplier == 0 {
            return err("costs.full_scan_multiplier must be >= 1".to_string());
        }
        let waits = |action: RateLimitExceededAction| action != RateLimitExceededAction::Reject;
        let some_bucket_waits =
            waits(self.on_limit) || self.overrides.iter().any(|o| o.on_limit.is_some_and(waits));
        if some_bucket_waits && (self.max_wait_ms == 0 || self.queue_size == 0) {
            return err(
                "max_wait_ms and rate_limit.queue_size must be >= 1 when a bucket queues or \
                 throttles"
                    .to_string(),
            );
        }
        if self.max_wait_ms > MAX_LIMIT_SECS * 1000
            || self.throttle_delay_ms > MAX_LIMIT_SECS * 1000
        {
            return err(format!(
                "max_wait_ms and rate_limit.throttle_delay_ms must be <= {} (1 year)",
                MAX_LIMIT_SECS * 1000
            ));
        }
        if (self.on_limit == RateLimitExceededAction::Throttle
            || self
                .overrides
                .iter()
                .any(|o| o.on_limit == Some(RateLimitExceededAction::Throttle)))
            && self.throttle_delay_ms == 0
        {
            return err("throttle_delay_ms must be >= 1 when a bucket throttles".to_string());
        }
        let p = &self.priority;
        if [p.critical, p.high, p.normal, p.low, p.background]
            .iter()
            .any(|m| !m.is_finite() || *m <= 0.0)
        {
            return err("priority multipliers must be finite and > 0".to_string());
        }
        let mut seen = std::collections::HashSet::new();
        for o in &self.overrides {
            let key = RateLimitKeySpec::parse(&o.key)
                .map_err(|e| ProxyError::Config(format!("rate_limit.overrides: {e}")))?;
            if !seen.insert(format!("{key:?}")) {
                return err(format!("overrides: {:?} has two entries", o.key));
            }
            if o.qps.is_none()
                && o.burst.is_none()
                && o.max_concurrent.is_none()
                && o.on_limit.is_none()
            {
                return err(format!("overrides: the entry for {:?} sets nothing", o.key));
            }
            if o.qps == Some(0) || o.burst == Some(0) {
                return err(format!(
                    "overrides: {:?}: qps and burst must be >= 1",
                    o.key
                ));
            }
        }
        Ok(())
    }
}

#[cfg(feature = "rate-limiting")]
impl RateLimitToml {
    /// The limiter's configuration.
    pub fn to_rate_limit_config(&self) -> crate::rate_limit::RateLimitConfig {
        use crate::rate_limit::{
            CostHints, CostWeights, ExceededAction, LimitOverride, LimiterKey,
            PriorityCostMultipliers, RateLimitConfig, SessionPriority,
        };
        let max_wait = Duration::from_millis(self.max_wait_ms);
        let action = |a: RateLimitExceededAction| match a {
            RateLimitExceededAction::Reject => ExceededAction::Reject,
            RateLimitExceededAction::Queue => ExceededAction::Queue { max_wait },
            RateLimitExceededAction::Throttle => ExceededAction::Throttle {
                delay: Duration::from_millis(self.throttle_delay_ms),
            },
        };
        let level = |p: RateLimitPriority| match p {
            RateLimitPriority::Background => SessionPriority::Background,
            RateLimitPriority::Low => SessionPriority::Low,
            RateLimitPriority::Normal => SessionPriority::Normal,
            RateLimitPriority::High => SessionPriority::High,
            RateLimitPriority::Critical => SessionPriority::Critical,
        };
        let c = &self.costs;
        let effective_max_cost = if self.max_cost > 0 {
            self.max_cost
        } else {
            c.max_cost
        };
        let mut config = RateLimitConfig::builder()
            .enabled(self.enabled)
            .default_qps(self.default_qps)
            .default_burst(self.default_burst)
            .build();
        if self.max_concurrent > 0 {
            config.default_concurrency = self.max_concurrent;
        }
        config.max_in_flight = self.max_concurrent;
        config.exceeded_action = action(self.on_limit);
        config.queue_max_wait = max_wait;
        config.queue_size = self.queue_size;
        config.cleanup_interval = Duration::from_secs(self.cleanup_interval_secs.max(1));
        config.window_size = Duration::from_secs(self.window_secs.max(1));
        config.window_max_requests = self.window_max_requests;
        config.window_sub_windows = self.window_sub_windows;
        config.max_buckets = self.max_buckets;
        config.priority_by_user = self
            .priority_by_user
            .iter()
            .map(|(user, p)| (user.clone(), level(*p)))
            .collect();
        config.priority_cost_multipliers = PriorityCostMultipliers {
            critical: self.priority.critical as f32,
            high: self.priority.high as f32,
            normal: self.priority.normal as f32,
            low: self.priority.low as f32,
            background: self.priority.background as f32,
        };
        config.cost_estimation_enabled = self.cost_estimation;
        config.cost_hints = match self.cost_hints {
            RateLimitCostHints::Ignore => CostHints::Ignore,
            RateLimitCostHints::RaiseOnly => CostHints::RaiseOnly,
        };
        config.max_cost = effective_max_cost;
        config.cost_weights = CostWeights {
            select: c.select,
            insert: c.insert,
            update: c.update,
            delete: c.delete,
            ddl: c.ddl,
            admin: c.admin,
            transaction: c.transaction,
            vector_search: c.vector_search,
            other: c.other,
            full_scan_multiplier: c.full_scan_multiplier,
            expensive_clause: c.expensive_clause,
            join: c.join,
            subquery: c.subquery,
            aggregation: c.aggregation,
            cte: c.cte,
            max_cost: c.max_cost,
        };
        for o in &self.overrides {
            let Ok(key) = LimiterKey::parse(&o.key) else {
                continue;
            };
            let mut limits = LimitOverride::new();
            limits.qps = o.qps;
            limits.burst = o.burst;
            limits.max_concurrent = o.max_concurrent;
            limits.exceeded_action = o.on_limit.map(action);
            config.add_override(key, limits);
        }
        config
    }
}

/// SQL-comment routing-hint configuration.
///
/// Always present on `ProxyConfig` so configs round-trip on any build, but the
/// hints are only parsed and honored when the `routing-hints` feature is
/// compiled in AND `enabled = true`.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct RoutingHintsConfig {
    /// Parse and honor `/*helios:...*/` routing hints. Default `false`
    /// (preserves the pure verb-based routing behaviour).
    pub enabled: bool,
    /// Strip the hint comment from the SQL before forwarding to the backend.
    /// Default `true`. Hint comments are valid SQL comments, so leaving them
    /// in is harmless; stripping keeps backend query logs clean.
    pub strip_hints: bool,
    /// What a vector read (a `route=vector` hint, or a vector search
    /// `[schema_routing]` sends to the nodes tagged `vector`) does when no
    /// enabled, healthy, read-eligible node carries the tag. Default `read`.
    pub vector_fallback: VectorFallback,
    /// The replication delay `consistency=bounded` allows a standby when the
    /// statement gives no `lag=`, in milliseconds. Default 1000; >= 1.
    pub bounded_max_lag_ms: u64,
}

impl Default for RoutingHintsConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            strip_hints: true,
            vector_fallback: VectorFallback::default(),
            bounded_max_lag_ms: 1_000,
        }
    }
}

/// `[routing_hints] vector_fallback`: where a vector read runs when no node
/// tagged `vector` can serve it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum VectorFallback {
    /// As any other read: read offload or the session's node.
    #[default]
    Read,
    /// On the primary.
    Primary,
    /// Not at all: the statement is refused with SQLSTATE 57P03.
    Refuse,
}

impl VectorFallback {
    /// The config spelling (also the metric label).
    pub fn as_str(self) -> &'static str {
        match self {
            VectorFallback::Read => "read",
            VectorFallback::Primary => "primary",
            VectorFallback::Refuse => "refuse",
        }
    }
}

impl Default for ProxyConfig {
    fn default() -> Self {
        Self {
            listen_address: "0.0.0.0:5432".to_string(),
            // Loopback by default: the admin API is privileged and must not be
            // exposed to the network unless the operator opts in (with a token,
            // or admin_allow_insecure). A fresh install is safe.
            admin_address: "127.0.0.1:9090".to_string(),
            admin_token: None,
            admin_allow_insecure: false,
            strict_config: false,
            ignored_keys: Vec::new(),
            tr_enabled: true,
            tr_mode: TrMode::Session,
            tr_read_functions: Vec::new(),
            pool: PoolConfig::default(),
            pool_mode: PoolModeConfig::default(),
            load_balancer: LoadBalancerConfig::default(),
            health: HealthConfig::default(),
            nodes: Vec::new(),
            tls: None,
            write_timeout_secs: default_write_timeout_secs(),
            topology: TopologyConfig::default(),
            auto_promote: AutoPromoteConfig::default(),
            plugins: PluginToml::default(),
            hba: Vec::new(),
            auth: AuthConfig::default(),
            mcp: McpConfig::default(),
            agent_contracts: Vec::new(),
            http_gateway: HttpGatewayConfig::default(),
            mirror: MirrorConfig::default(),
            edge: crate::edge::EdgeConfig::default(),
            branch: BranchConfig::default(),
            routing_hints: RoutingHintsConfig::default(),
            rate_limit: RateLimitToml::default(),
            circuit_breaker: CircuitBreakerToml::default(),
            analytics: AnalyticsToml::default(),
            anomaly: AnomalyToml::default(),
            lag_routing: LagRoutingToml::default(),
            cache: CacheToml::default(),
            query_rewrite: QueryRewriteToml::default(),
            multi_tenancy: MultiTenancyToml::default(),
            schema_routing: SchemaRoutingToml::default(),
            graphql_gateway: GraphqlGatewayConfig::default(),
            optimize_unnamed_parse: true,
            function_call: FunctionCallMode::default(),
            shutdown_drain_timeout_secs: default_drain_timeout_secs(),
            limits: LimitsToml::default(),
            journal: JournalToml::default(),
            admin: AdminToml::default(),
            switchover: SwitchoverToml::default(),
            batch: BatchToml::default(),
            tr: TrConfig::default(),
            commit_outcome: CommitOutcomeConfig::default(),
            fleet: FleetConfig::default(),
            sharding: ShardingConfig::default(),
            oads: OadsConfig::default(),
            observability: ObservabilityConfig::default(),
            runtime: RuntimeConfig::default(),
        }
    }
}

// =============================================================================
// PLUGIN SYSTEM CONFIG (TOML-friendly shape)
// =============================================================================

/// Plugin-system configuration, in a TOML-friendly shape.
///
/// Always present on `ProxyConfig` so existing configs round-trip, but only
/// consumed when the `wasm-plugins` feature is enabled. When
/// `plugins.enabled` is `false` (the default), plugin loading is skipped
/// entirely and every plugin-hook call site becomes a zero-cost no-op.
///
/// Converted to `crate::plugins::PluginRuntimeConfig` at startup via a
/// feature-gated `From` impl in `src/plugins/config.rs`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PluginToml {
    /// Enable the plugin subsystem. Defaults to `false` — plugins are
    /// strictly opt-in.
    #[serde(default)]
    pub enabled: bool,
    /// Directory loaded at startup: every `.wasm` module (with its `.sig`,
    /// `.yaml` / `.json` sidecars) and `.tar.gz` artefact in it. A SIGHUP
    /// and `POST /plugins/reload` rescan it.
    #[serde(default = "default_plugin_dir")]
    pub plugin_dir: String,
    /// Watch `plugin_dir` (and `trust_root`) and apply changes without a
    /// rescan request: new and changed plugins load, removed ones unload.
    #[serde(default)]
    pub hot_reload: bool,
    /// How often hot reload scans `plugin_dir`, in milliseconds (>= 100).
    #[serde(default = "default_plugin_hot_reload_interval_ms")]
    pub hot_reload_interval_ms: u64,
    /// How long a file change must be stable before it is applied, in
    /// milliseconds, so a file still being written is never loaded.
    #[serde(default = "default_plugin_hot_reload_debounce_ms")]
    pub hot_reload_debounce_ms: u64,
    /// Largest plugin file accepted, and largest decompressed content of a
    /// `.tar.gz` artefact, in bytes (>= 1).
    #[serde(default = "default_plugin_max_artefact_bytes")]
    pub max_artefact_bytes: u64,
    /// With `trust_root`, load only `.tar.gz` artefacts whose manifest is
    /// signed too (`manifest.sig`, which `helios-plugin pack --sign-with`
    /// writes): the signature then also binds the plugin's name, version
    /// and hooks, not only its code. Requires `trust_root`.
    #[serde(default)]
    pub require_signed_manifest: bool,
    /// Memory limit per plugin instance, in megabytes.
    #[serde(default = "default_plugin_memory_mb")]
    pub memory_limit_mb: usize,
    /// Execution timeout per hook call, in milliseconds.
    #[serde(default = "default_plugin_timeout_ms")]
    pub timeout_ms: u64,
    /// Maximum number of concurrently-loaded plugins.
    #[serde(default = "default_plugin_max")]
    pub max_plugins: usize,
    /// Enable per-call CPU-cycle (fuel) metering to bound plugin runtime.
    #[serde(default = "default_true")]
    pub fuel_metering: bool,
    /// Fuel units allowed per hook call when `fuel_metering = true`.
    #[serde(default = "default_plugin_fuel")]
    pub fuel_limit: u64,
    /// Optional Ed25519 trust root: a directory of `*.pub` files, a single
    /// public-key file (PEM, base64 or hex), or the key itself as 64 hex
    /// digits. When set, every plugin must be signed by one of its keys (a
    /// bare `.wasm` by its `.sig` sidecar, an artefact by its `plugin.sig`).
    /// When omitted, signatures are not checked (the dev-loop ergonomic of
    /// dropping unsigned modules in the plugin dir; logged at startup).
    #[serde(default)]
    pub trust_root: Option<String>,
    /// Max bytes for a single plugin-KV value (via `kv_set` or the
    /// `PUT /admin/kv/<plugin>/<key>` endpoint). `0` = unlimited.
    #[serde(default = "default_plugin_kv_max_value_bytes")]
    pub kv_max_value_bytes: usize,
    /// Max distinct keys per plugin KV namespace. `0` = unlimited.
    #[serde(default = "default_plugin_kv_max_keys")]
    pub kv_max_keys_per_plugin: usize,
    /// Max distinct plugin KV namespaces that may exist at once. Bounds
    /// how many `<plugin>` namespaces the `PUT /admin/kv/<plugin>/<key>`
    /// endpoint can bring into existence, so a token-holding caller
    /// cannot exhaust memory by writing to unboundedly-many namespace
    /// names. `0` = unlimited.
    #[serde(default = "default_plugin_kv_max_plugins")]
    pub kv_max_plugins: usize,
    /// Max TOTAL retained bytes across ALL plugin KV namespaces (each
    /// entry's key + value bytes plus each live namespace's name
    /// bytes). `0` = unlimited. This is the survivable-default backstop:
    /// the per-axis product `kv_max_plugins × kv_max_keys_per_plugin ×
    /// kv_max_value_bytes` can reach tens of GiB, so this single cap
    /// bounds actual retained memory to a tunable ceiling and prevents
    /// a token-holding `PUT /admin/kv` caller from driving the proxy to
    /// an OOM. Default **67108864** (64 MiB).
    #[serde(default = "default_plugin_kv_max_total_bytes")]
    pub kv_max_total_bytes: usize,
}

fn default_plugin_dir() -> String {
    "/etc/heliosproxy/plugins".to_string()
}
fn default_plugin_hot_reload_interval_ms() -> u64 {
    1000
}
fn default_plugin_hot_reload_debounce_ms() -> u64 {
    500
}
fn default_plugin_max_artefact_bytes() -> u64 {
    64 * 1024 * 1024
}
fn default_plugin_memory_mb() -> usize {
    64
}
fn default_plugin_timeout_ms() -> u64 {
    100
}
fn default_plugin_max() -> usize {
    20
}
fn default_true() -> bool {
    true
}
fn default_plugin_fuel() -> u64 {
    1_000_000
}
fn default_plugin_kv_max_value_bytes() -> usize {
    65536
}
fn default_plugin_kv_max_keys() -> usize {
    1024
}
fn default_plugin_kv_max_plugins() -> usize {
    256
}
fn default_plugin_kv_max_total_bytes() -> usize {
    64 * 1024 * 1024
}

impl Default for PluginToml {
    fn default() -> Self {
        Self {
            enabled: false,
            plugin_dir: default_plugin_dir(),
            hot_reload: false,
            hot_reload_interval_ms: default_plugin_hot_reload_interval_ms(),
            hot_reload_debounce_ms: default_plugin_hot_reload_debounce_ms(),
            max_artefact_bytes: default_plugin_max_artefact_bytes(),
            require_signed_manifest: false,
            memory_limit_mb: default_plugin_memory_mb(),
            timeout_ms: default_plugin_timeout_ms(),
            max_plugins: default_plugin_max(),
            fuel_metering: true,
            fuel_limit: default_plugin_fuel(),
            trust_root: None,
            kv_max_value_bytes: default_plugin_kv_max_value_bytes(),
            kv_max_keys_per_plugin: default_plugin_kv_max_keys(),
            kv_max_plugins: default_plugin_kv_max_plugins(),
            kv_max_total_bytes: default_plugin_kv_max_total_bytes(),
        }
    }
}

// =============================================================================
// ENV-VAR SUBSTITUTION + UNKNOWN-KEY DETECTION (config-loader helpers)
// =============================================================================

/// Expand `${NAME}` and `${NAME:-default}` environment-variable references in a
/// raw config file, in place, BEFORE it is parsed as TOML.
///
/// * `${NAME}`          → the value of env var `NAME`; returns an `Err` naming
///   `NAME` if it is unset (fail-fast, 12-factor — the literal is never left
///   in the output).
/// * `${NAME:-default}` → env var `NAME` if set, otherwise the literal
///   `default` (which may be empty; the default text runs up to the first `}`).
///
/// `NAME` must match `[A-Za-z_][A-Za-z0-9_]*`. Substitution is IN PLACE, so an
/// unquoted `${POOL_MAX:-50}` becomes the bare token `50` (valid TOML) and a
/// quoted `"${X:-y}"` becomes `"y"`.
///
/// SECURITY: this is plain string substitution. It performs ONLY an env lookup
/// plus the `:-` default operator — it never spawns a shell or evaluates
/// anything. Trust boundary: substitution is textual and runs BEFORE the TOML
/// parse, so a substituted value (env var or `:-default`) that contains a quote
/// or newline can inject arbitrary TOML structure. Env vars and the config file
/// are operator-controlled, so this is acceptable; do NOT feed an
/// untrusted-party-controlled env var into a `${...}` reference.
///
/// Comment- and quote-aware TOML pre-processor: `#` comments outside TOML
/// string literals (both full-line and trailing inline `#` comments) are copied
/// verbatim without expanding `${VAR}`, and environment variable values
/// substituted inside `"..."` / `"""..."""` basic strings escape `\` and `"`
/// (plus ASCII control characters) safely so arbitrary secret values cannot
/// break TOML string syntax.
pub(crate) fn substitute_env(text: &str) -> Result<String> {
    #[derive(Clone, Copy, PartialEq, Eq)]
    enum LexState {
        Unquoted,
        BasicString,
        MultilineBasicString,
        LiteralString,
        MultilineLiteralString,
    }

    let bytes = text.as_bytes();
    let mut out = String::with_capacity(text.len());
    let mut state = LexState::Unquoted;
    let mut i = 0;

    while i < bytes.len() {
        match state {
            LexState::Unquoted => {
                if bytes[i] == b'#' {
                    // Comment runs to end of line (or EOF); copy verbatim.
                    match text[i..].find('\n') {
                        Some(nl) => {
                            out.push_str(&text[i..=i + nl]);
                            i += nl + 1;
                        }
                        None => {
                            out.push_str(&text[i..]);
                            break;
                        }
                    }
                } else if text[i..].starts_with("\"\"\"") {
                    out.push_str("\"\"\"");
                    i += 3;
                    state = LexState::MultilineBasicString;
                } else if bytes[i] == b'"' {
                    out.push('"');
                    i += 1;
                    state = LexState::BasicString;
                } else if text[i..].starts_with("'''") {
                    out.push_str("'''");
                    i += 3;
                    state = LexState::MultilineLiteralString;
                } else if bytes[i] == b'\'' {
                    out.push('\'');
                    i += 1;
                    state = LexState::LiteralString;
                } else if text[i..].starts_with("${") {
                    match parse_placeholder(&text[i + 2..], false)? {
                        Some((value, consumed)) => {
                            out.push_str(&value);
                            i += 2 + consumed;
                        }
                        None => {
                            out.push_str("${");
                            i += 2;
                        }
                    }
                } else {
                    let ch = text[i..].chars().next().expect("i < bytes.len()");
                    out.push(ch);
                    i += ch.len_utf8();
                }
            }
            LexState::BasicString => {
                if bytes[i] == b'\\' {
                    out.push('\\');
                    i += 1;
                    if i < bytes.len() {
                        let ch = text[i..].chars().next().expect("i < bytes.len()");
                        out.push(ch);
                        i += ch.len_utf8();
                    }
                } else if bytes[i] == b'"' {
                    out.push('"');
                    i += 1;
                    state = LexState::Unquoted;
                } else if bytes[i] == b'\n' {
                    out.push('\n');
                    i += 1;
                    state = LexState::Unquoted;
                } else if text[i..].starts_with("${") {
                    match parse_placeholder(&text[i + 2..], true)? {
                        Some((value, consumed)) => {
                            out.push_str(&value);
                            i += 2 + consumed;
                        }
                        None => {
                            out.push_str("${");
                            i += 2;
                        }
                    }
                } else {
                    let ch = text[i..].chars().next().expect("i < bytes.len()");
                    out.push(ch);
                    i += ch.len_utf8();
                }
            }
            LexState::MultilineBasicString => {
                if bytes[i] == b'\\' {
                    out.push('\\');
                    i += 1;
                    if i < bytes.len() {
                        let ch = text[i..].chars().next().expect("i < bytes.len()");
                        out.push(ch);
                        i += ch.len_utf8();
                    }
                } else if text[i..].starts_with("\"\"\"") {
                    let mut extra = 0;
                    while extra < 2 && i + 3 + extra < bytes.len() && bytes[i + 3 + extra] == b'"' {
                        out.push('"');
                        extra += 1;
                    }
                    out.push_str("\"\"\"");
                    i += 3 + extra;
                    state = LexState::Unquoted;
                } else if text[i..].starts_with("${") {
                    match parse_placeholder(&text[i + 2..], true)? {
                        Some((value, consumed)) => {
                            out.push_str(&value);
                            i += 2 + consumed;
                        }
                        None => {
                            out.push_str("${");
                            i += 2;
                        }
                    }
                } else {
                    let ch = text[i..].chars().next().expect("i < bytes.len()");
                    out.push(ch);
                    i += ch.len_utf8();
                }
            }
            LexState::LiteralString => {
                if bytes[i] == b'\'' {
                    out.push('\'');
                    i += 1;
                    state = LexState::Unquoted;
                } else if bytes[i] == b'\n' {
                    out.push('\n');
                    i += 1;
                    state = LexState::Unquoted;
                } else if text[i..].starts_with("${") {
                    match parse_placeholder(&text[i + 2..], false)? {
                        Some((value, consumed)) => {
                            out.push_str(&value);
                            i += 2 + consumed;
                        }
                        None => {
                            out.push_str("${");
                            i += 2;
                        }
                    }
                } else {
                    let ch = text[i..].chars().next().expect("i < bytes.len()");
                    out.push(ch);
                    i += ch.len_utf8();
                }
            }
            LexState::MultilineLiteralString => {
                if text[i..].starts_with("'''") {
                    let mut extra = 0;
                    while extra < 2 && i + 3 + extra < bytes.len() && bytes[i + 3 + extra] == b'\''
                    {
                        out.push('\'');
                        extra += 1;
                    }
                    out.push_str("'''");
                    i += 3 + extra;
                    state = LexState::Unquoted;
                } else if text[i..].starts_with("${") {
                    match parse_placeholder(&text[i + 2..], false)? {
                        Some((value, consumed)) => {
                            out.push_str(&value);
                            i += 2 + consumed;
                        }
                        None => {
                            out.push_str("${");
                            i += 2;
                        }
                    }
                } else {
                    let ch = text[i..].chars().next().expect("i < bytes.len()");
                    out.push(ch);
                    i += ch.len_utf8();
                }
            }
        }
    }
    Ok(out)
}

/// Escape an environment variable value so it can be spliced safely inside a
/// TOML basic string (`"..."` or `"""..."""`).
fn escape_basic_string_env_value(raw: &str) -> String {
    let mut escaped = String::with_capacity(raw.len());
    for ch in raw.chars() {
        match ch {
            '\\' => escaped.push_str("\\\\"),
            '"' => escaped.push_str("\\\""),
            '\n' => escaped.push_str("\\n"),
            '\r' => escaped.push_str("\\r"),
            '\t' => escaped.push_str("\\t"),
            '\u{0008}' => escaped.push_str("\\b"),
            '\u{000C}' => escaped.push_str("\\f"),
            c if c.is_control() => {
                use std::fmt::Write as _;
                let _ = write!(escaped, "\\u{:04X}", c as u32);
            }
            c => escaped.push(c),
        }
    }
    escaped
}

/// Parse the body of a placeholder (the text AFTER the opening `${`).
///
/// On success returns `(replacement, consumed)` where `consumed` is the number
/// of bytes of `body` consumed INCLUDING the closing `}`. Returns `Ok(None)`
/// when `body` is not a well-formed placeholder (the caller leaves it literal).
/// Returns `Err` only for a well-formed `${NAME}` (no default) whose env var is
/// unset.
fn parse_placeholder(body: &str, escape_basic: bool) -> Result<Option<(String, usize)>> {
    let bytes = body.as_bytes();
    // NAME = [A-Za-z_][A-Za-z0-9_]*
    let mut n = 0;
    while n < bytes.len() {
        let b = bytes[n];
        let valid = if n == 0 {
            b.is_ascii_alphabetic() || b == b'_'
        } else {
            b.is_ascii_alphanumeric() || b == b'_'
        };
        if valid {
            n += 1;
        } else {
            break;
        }
    }
    if n == 0 {
        return Ok(None); // no valid NAME after `${`
    }
    let name = &body[..n];
    let after = &body[n..];

    if after.starts_with('}') {
        // `${NAME}` — must be set, no fallback.
        match std::env::var(name) {
            Ok(v) => {
                let rendered = if escape_basic {
                    escape_basic_string_env_value(&v)
                } else {
                    v
                };
                Ok(Some((rendered, n + 1)))
            }
            Err(_) => Err(ProxyError::Config(format!(
                "config env-var substitution: `${{{name}}}` references environment \
                 variable `{name}`, which is not set (and no `:-default` fallback \
                 was given)"
            ))),
        }
    } else if let Some(after_op) = after.strip_prefix(":-") {
        // `${NAME:-default}` — default runs up to the first `}`.
        match after_op.find('}') {
            Some(end) => {
                let default = &after_op[..end];
                let value = match std::env::var(name) {
                    Ok(v) if escape_basic => escape_basic_string_env_value(&v),
                    Ok(v) => v,
                    Err(_) => default.to_string(),
                };
                // consumed = NAME(n) + ":-"(2) + default(end) + "}"(1)
                Ok(Some((value, n + 2 + end + 1)))
            }
            None => Ok(None), // unterminated placeholder: leave literal
        }
    } else {
        Ok(None) // NAME followed by an unexpected char: leave literal
    }
}

/// Deserialize `text` into a [`ProxyConfig`], additionally collecting the full
/// dotted path of every TOML key present in `text` that no field of
/// `ProxyConfig` — at ANY nesting depth — claimed. There is no
/// `#[serde(deny_unknown_fields)]` anywhere in this config tree, so plain
/// `toml::from_str` silently drops both an unknown top-level section (a
/// documented-but-unimplemented `[ha]` block) and a typo'd key inside an
/// otherwise-known section (`[cache] l1_max_byts = 1`, `[journal] fsyncc =
/// "commit"`) with zero signal. `serde_ignored` wraps the deserializer and
/// invokes the callback with the exact path serde's derive-generated visitor
/// skipped, which — because every config struct here uses plain `#[derive(
/// Deserialize)]` with no `flatten`/`deserialize_with`, and the one manual
/// impl ([`TenantSpec`]) hands its table to a derived struct through the
/// wrapped map access — covers the whole nested tree, not just the top
/// level.
///
/// Returns the parsed config plus the sorted, deduplicated list of ignored
/// paths. A genuine parse error (bad TOML syntax, wrong type) is still
/// returned as `Err`, formatted exactly as the old direct `toml::from_str`
/// call was.
pub(crate) fn deserialize_reporting_ignored_paths(
    text: &str,
) -> Result<(ProxyConfig, Vec<String>)> {
    let mut ignored: Vec<String> = Vec::new();
    let deserializer = toml::Deserializer::new(text);
    let config: ProxyConfig = serde_ignored::deserialize(deserializer, |path| {
        ignored.push(toml_key_path(&path));
    })
    .map_err(|e| ProxyError::Config(format!("Failed to parse config: {}", e)))?;
    ignored.sort();
    ignored.dedup();
    Ok((config, ignored))
}

/// Strip `Option` `?` segments emitted by `serde_ignored` inside optional tables
/// (`[tls]`, `[auth.jwt]`, `[auth.ldap]`, etc.) so reported paths match TOML spelling.
fn toml_key_path(path: &serde_ignored::Path<'_>) -> String {
    path.to_string()
        .split('.')
        .filter(|segment| *segment != "?")
        .collect::<Vec<_>>()
        .join(".")
}

/// Keys operators reach for that `ProxyConfig` never had, or had under another
/// name, with where their intent lives (ab502f27cbe2). Matched on the full
/// dotted path before any edit-distance guess.
const IGNORED_KEY_ALIASES: &[(&str, &str)] = &[
    (
        "rate_limit.global_qps",
        "did you mean 'rate_limit.default_qps'?",
    ),
    (
        "rate_limit.global_burst",
        "did you mean 'rate_limit.default_burst'?",
    ),
    (
        "pool_mode.validation_query",
        "there is no validation query: [pool] test_on_acquire checks a pooled socket is alive \
         before handing it out, and [health] check_query probes nodes",
    ),
    (
        "pool_mode.queue_timeout_secs",
        "did you mean 'pool_mode.acquire_timeout_secs'?",
    ),
    (
        "pool_mode.max_queue_size",
        "there is no request queue: a request waits for a backend connection up to [limits] \
         backend_slot_wait_ms for a node or tenant slot and [pool_mode] acquire_timeout_secs \
         overall, then is refused with 53300",
    ),
    (
        "multi_tenancy.tenant_settings.tenant_column",
        "the row filter's column belongs to the shared tables, not to a tenant: set \
         [multi_tenancy] tenant_column",
    ),
    (
        "multi_tenancy.tenant_settings.isolation_strategy",
        "did you mean 'isolation'? (row | schema | database | branch)",
    ),
    (
        "logging",
        "there is no [logging] section: use --log-level and --json-logs",
    ),
    (
        "plugins.config",
        "there are no per-plugin tables: push a plugin's settings at runtime with \
         PUT /admin/kv/<plugin>/<key>",
    ),
    (
        "metrics",
        "there is no [metrics] section: /metrics and /metrics/prometheus are always on",
    ),
    (
        "routing",
        "there is no [routing] section: see [load_balancer], [routing_hints] and [lag_routing]",
    ),
    ("lag", "did you mean [lag_routing]?"),
    ("rewriter", "did you mean [query_rewrite]?"),
    ("graphql", "did you mean [graphql_gateway]?"),
    ("tenants", "did you mean [multi_tenancy]?"),
    ("schema_routes", "did you mean [schema_routing]?"),
    (
        "auth.jwt.enabled",
        "there is no auth.jwt.enabled: set [auth] mode = \"jwt\"",
    ),
    (
        "auth.jwt.issuer",
        "did you mean 'auth.jwt.issuers'? (a list of accepted issuers)",
    ),
    (
        "auth.jwt.secret",
        "the HS* secret is read from a file: auth.jwt.hs256_secret_file",
    ),
    (
        "auth.oauth.enabled",
        "there is no auth.oauth.enabled: set [auth] mode = \"oauth\"",
    ),
    (
        "auth.oauth.client_secret",
        "the client secret is read from a file: auth.oauth.client_secret_file",
    ),
    (
        "auth.ldap.enabled",
        "there is no auth.ldap.enabled: set [auth] mode = \"ldap\"",
    ),
    ("auth.ldap.server", "did you mean 'auth.ldap.server_url'?"),
    ("auth.ldap.url", "did you mean 'auth.ldap.server_url'?"),
    (
        "auth.ldap.bind_password",
        "the bind password is read from a file: auth.ldap.bind_password_file",
    ),
    ("auth.role_mapping", "did you mean [[auth.role_map]]?"),
    ("auth.roles", "did you mean [[auth.role_map]]?"),
    (
        "cache.l1",
        "there is no [cache.l1]: the cache's keys are flat under [cache] (l1_max_entries, \
         l1_max_bytes; per-table settings are [[cache.tables]])",
    ),
    (
        "cache.l2",
        "there is no [cache.l2]: the cache's keys are flat under [cache] (l2_max_bytes, \
         l2_compression, l2_compression_min_bytes, l2_zstd_level)",
    ),
    (
        "distribcache",
        "there is no [distribcache] section: the daemon's result cache is [cache] (sizes \
         l1_max_entries, l1_max_bytes, l2_max_bytes; compression l2_compression)",
    ),
    (
        "cache.similarity_threshold",
        "did you mean 'cache.semantic_similarity_threshold'?",
    ),
    (
        "cache.semantic_cache_enabled",
        "did you mean 'cache.semantic_enabled'?",
    ),
    (
        "cache.refresh_ahead",
        "did you mean 'cache.refresh_ahead_ratio'? (a fraction of the TTL in (0, 1), 0 = off)",
    ),
    (
        "cache.prefetch_enabled",
        "there is no prefetch: cache.refresh_ahead_ratio (e.g. 0.8) has one read of a hot \
         entry refill it before it expires, while the others are still served",
    ),
    (
        "cache.exclude_patterns",
        "there is no exclude_patterns: writes are never cached; keep a table out with \
         cache.exclude_tables",
    ),
    (
        "cache.semantic",
        "there is no [cache.semantic]: the semantic keys are flat under [cache] (semantic_enabled, \
         semantic_similarity_threshold, ...)",
    ),
    (
        "cache.l3",
        "there is no [cache.l3]: the semantic keys are flat under [cache] (semantic_enabled, \
         semantic_similarity_threshold, ...)",
    ),
    (
        "cache.heatmap",
        "there is no [cache.heatmap]: the heatmap keys are flat under [cache] (heatmap_enabled, \
         heatmap_bucket_secs, heatmap_buckets, heatmap_max_tables, heatmap_min_samples)",
    ),
    ("cache.tables.ttl", "did you mean 'ttl_secs'?"),
    ("cache.tables.table", "did you mean 'name'?"),
    (
        "cache.tables.exclude_columns",
        "column-level exclusion is not supported: set exclude = true for the table",
    ),
    (
        "cache.exclude_columns",
        "column-level exclusion is not supported: set exclude = true for the table (or list it \
         in cache.exclude_tables)",
    ),
    // Sections and keys the website's heliosproxy.toml sample showed that never
    // existed (Sprinter 18b23fd60e82).
    (
        "ai_cache",
        "there is no [ai_cache] section: the semantic tier is under [cache] — \
         cache.semantic_enabled (was semantic_cache_enabled) and \
         cache.semantic_similarity_threshold (was similarity_threshold), used by statements that \
         carry /*helios:cache=semantic*/; MCP tool results are cached by [mcp] tool_cache_enabled; \
         conversation and RAG caches are not provided (the proxy caches SQL results)",
    ),
    // The MCP tool-result cache's keys are flat under [mcp] (20bcc218385f).
    (
        "mcp.cache",
        "there is no [mcp.cache]: the tool-result cache keys are flat under [mcp] \
         (tool_cache_enabled, tool_cache_ttl_secs, tool_cache_max_entries, ...)",
    ),
    (
        "mcp.tool_cache",
        "there is no [mcp.tool_cache]: the tool-result cache keys are flat under [mcp] \
         (tool_cache_enabled, tool_cache_ttl_secs, tool_cache_max_entries, ...)",
    ),
    ("mcp.cache_enabled", "did you mean 'mcp.tool_cache_enabled'?"),
    ("mcp.tool_cache_ttl", "did you mean 'mcp.tool_cache_ttl_secs'?"),
    (
        "mcp.tokens",
        "there is no mcp.tokens: give each agent a [[mcp.principals]] entry (id, token)",
    ),
    // The agent memory tools' keys are flat under [mcp] too (20bcc218385f).
    (
        "mcp.memory",
        "there is no [mcp.memory]: the memory tool keys are flat under [mcp] \
         (memory_enabled, memory_table, memory_max_entries_per_owner, ...)",
    ),
    ("mcp.memory_ttl_secs", "did you mean 'mcp.memory_default_ttl_secs'?"),
    (
        "mcp.memory_max_entries",
        "did you mean 'mcp.memory_max_entries_per_owner'?",
    ),
    (
        "cache.query",
        "there is no [cache.query]: the keys are flat under [cache] (max_result_size is \
         max_result_bytes); there is no exclude_patterns: only single-statement SELECT reads are \
         cached and writes always invalidate; keep a table out of the cache with \
         cache.exclude_tables",
    ),
    ("tenancy", "did you mean [multi_tenancy]?"),
    (
        "transparent_write_routing",
        "there is no [transparent_write_routing]: writes always go to the primary (tr_mode, \
         write_timeout_secs, [load_balancer] read_write_split)",
    ),
    ("upgrade", "there is no [upgrade] section: the upgrade orchestrator is a library module"),
    (
        "auth.enabled",
        "there is no auth.enabled: choose the method with [auth] mode = \"passthrough\" | \
         \"scram\" | \"jwt\" | \"oauth\" | \"api_key\" | \"ldap\" | \"cert\"",
    ),
    (
        "auth.api_key",
        "did you mean [auth.api_keys]? (with [auth] mode = \"api_key\": file = the key file)",
    ),
    (
        "rate_limit.global_connections",
        "there is no global connection cap here: per-tenant concurrency is [multi_tenancy] \
         max_active_queries_per_tenant, and 'rate_limit.max_concurrent' caps each bucket's \
         in-flight requests",
    ),
    (
        "rate_limit.tenant",
        "there is no [[rate_limit.tenant]]: limits apply per bucket; key_by = \"tenant\" gives \
         each tenant its own, and a [[rate_limit.overrides]] entry (key = \"tenant:<id>\") its \
         own limits",
    ),
    (
        "rate_limit.retry_after",
        "there is no retry_after switch: a refusal always names its retry delay (\"retry after \
         N ms\"), and the gateways answer 429 with it",
    ),
    (
        "rate_limit.user_limits_enabled",
        "there are no per-scope switches: one key_by (user | client_ip | database | tenant | \
         global) chooses each request's bucket",
    ),
    (
        "rate_limit.database_limits_enabled",
        "there are no per-scope switches: one key_by (user | client_ip | database | tenant | \
         global) chooses each request's bucket",
    ),
    (
        "rate_limit.client_ip_limits_enabled",
        "there are no per-scope switches: one key_by (user | client_ip | database | tenant | \
         global) chooses each request's bucket",
    ),
    (
        "rate_limit.pattern_limits_enabled",
        "there are no per-pattern limits: one key_by (user | client_ip | database | tenant | \
         global) chooses each request's bucket; cost_estimation charges costly statements more",
    ),
    (
        "rate_limit.replication_throttle_threshold_secs",
        "there is no replication throttle: standby lag is measured in bytes; keep lagging \
         standbys out of read routing with [lag_routing] max_lag_bytes",
    ),
    (
        "rate_limit.queue_max_wait_secs",
        "did you mean 'rate_limit.max_wait_ms'? (milliseconds)",
    ),
    (
        "switchover.buffer_timeout",
        "did you mean 'switchover.max_hold_ms'?",
    ),
    (
        "switchover.switchover_buffer_capacity",
        "did you mean 'switchover.max_held_requests'?",
    ),
    (
        "switchover.max_buffered_queries",
        "did you mean 'switchover.max_held_requests'?",
    ),
    ("batch.batch_tables", "did you mean 'batch.tables'?"),
    ("batch.max_batch_size", "did you mean 'batch.max_rows'?"),
    ("batch.max_batch_bytes", "did you mean 'batch.max_bytes'?"),
    (
        "pipeline",
        "there is no [pipeline] section: the proxy already sends each extended-protocol \
         batch (Parse/Bind/Describe/Execute up to a Sync or Flush) to the backend in one \
         write; it does not overlap several Sync cycles",
    ),
    ("circuit_breaker.reset_timeout", "did you mean 'circuit_breaker.open_secs'?"),
    (
        "circuit_breaker.half_open_requests",
        "did you mean 'circuit_breaker.success_threshold' (successful probes that close a \
         circuit) or 'circuit_breaker.half_open_max_probes' (probes at once)?",
    ),
    (
        "circuit_breaker.failure_conditions",
        "there is no [circuit_breaker.failure_conditions]: backend faults (connect, read and \
         write errors) always count, backend error SQLSTATEs count when listed in \
         circuit_breaker.trip_on_sqlstates, and a slow query never trips a node",
    ),
    (
        "circuit_breaker.sync_modes",
        "there are no per-sync-mode thresholds: give a node its own with \
         [[circuit_breaker.nodes]]",
    ),
    (
        "analytics.alerts",
        "there is no [analytics.alerts]: pattern alerts are GET /api/analytics/patterns and \
         heliosdb_proxy_analytics_pattern_alerts_total{kind}; alert on the Prometheus series",
    ),
    (
        "analytics.slow_query.log_parameters",
        "parameters are never logged: an entry keeps the normalized statement (analytics.\
         expose_query_text = true keeps the text as sent)",
    ),
];

/// Keys a serialised default `ProxyConfig` does not show (optional fields
/// that serialise as absent, and `[[nodes]]` entries, which default to none)
/// so a typo next to them still gets a suggestion.
const KNOWN_KEYS_NOT_IN_DEFAULT: &[&str] = &[
    "admin_token",
    "tls",
    "tls.enabled",
    "tls.cert_path",
    "tls.key_path",
    "tls.ca_path",
    "tls.require_client_cert",
    "tls.backend_tls_mode",
    "tls.backend_ca_path",
    "health.user",
    "health.password",
    "health.database",
    "topology.password",
    "observability.otlp_endpoint",
    "observability.deployment_environment",
    "observability.headers",
    "auth.auth_file",
    "auth.default_role",
    "auth.tenant_claim",
    "auth.role_map.role",
    "auth.role_map.group",
    "auth.role_map.claim",
    "auth.role_map.value",
    "auth.role_map.scope",
    "auth.role_map.email_domain",
    "auth.role_map.tenant",
    "auth.role_map.user",
    "auth.jwt",
    "auth.jwt.issuers",
    "auth.jwt.audience",
    "auth.jwt.algorithms",
    "auth.jwt.jwks_url",
    "auth.jwt.jwks_file",
    "auth.jwt.hs256_secret_file",
    "auth.jwt.jwks_refresh_secs",
    "auth.jwt.jwks_min_refresh_secs",
    "auth.jwt.clock_skew_secs",
    "auth.jwt.max_age_secs",
    "auth.jwt.user_claim",
    "auth.jwt.roles_claim",
    "auth.jwt.groups_claim",
    "auth.jwt.ca_path",
    "auth.oauth",
    "auth.oauth.introspection_url",
    "auth.oauth.client_id",
    "auth.oauth.client_secret_file",
    "auth.oauth.issuer",
    "auth.oauth.audience",
    "auth.oauth.required_scopes",
    "auth.oauth.ca_path",
    "auth.api_keys",
    "auth.api_keys.file",
    "auth.ldap",
    "auth.ldap.server_url",
    "auth.ldap.bind_dn",
    "auth.ldap.bind_password_file",
    "auth.ldap.user_search_base",
    "auth.ldap.user_filter",
    "auth.ldap.group_attribute",
    "auth.ldap.starttls",
    "auth.ldap.ca_path",
    "auth.cert",
    "auth.cert.identity",
    "auto_promote.promote_url",
    "auto_promote.state_path",
    "plugins.trust_root",
    "branch.admin_password",
    "nodes.host",
    "nodes.port",
    "nodes.http_port",
    "nodes.role",
    "nodes.weight",
    "nodes.enabled",
    "nodes.name",
    "nodes.max_connections",
    "nodes.synchronous",
    "nodes.tags",
    "nodes.tls_sni",
    "nodes.multi_writer",
    "nodes.priority",
    "topology.heliosdb_endpoints",
    "load_balancer.write_strategy",
    "schema_routing.tables.name",
    "schema_routing.tables.workload",
    "schema_routing.tables.preferred_node",
    "schema_routing.rules.pattern",
    "schema_routing.rules.table",
    "schema_routing.rules.workload",
    "schema_routing.rules.target",
    "schema_routing.rules.priority",
    "schema_routing.discovery_user",
    "schema_routing.discovery_password",
    "schema_routing.discovery_database",
    "hba.action",
    "hba.user",
    "hba.database",
    "hba.address",
    "agent_contracts.id",
    "agent_contracts.read_only",
    "agent_contracts.allowed_verbs",
    "agent_contracts.allowed_tables",
    "agent_contracts.denied_tables",
    "agent_contracts.require_predicate_on",
    "agent_contracts.require_predicate_on.table",
    "agent_contracts.require_predicate_on.column",
    "agent_contracts.require_limit",
    "agent_contracts.max_rows",
    "agent_contracts.allow_branch_tools",
    "cache.dependency_resolution",
    "cache.warm_queries",
    "cache.warm_database",
    "cache.peer_mesh_listen",
    "cache.peer_mesh_secret",
    "cache.peer_mesh_peers",
    "cache.tables.name",
    "cache.tables.ttl_secs",
    "cache.tables.exclude",
    "query_rewrite.rules.match_table",
    "query_rewrite.rules.match_regex",
    "query_rewrite.rules.replace_table_with",
    "query_rewrite.rules.append_where",
    "query_rewrite.rules.add_limit",
    "mirror.backend_password",
    "mirror.backend_database",
    "mirror.source_password",
    "mirror.source_database",
    "http_gateway.backend_password",
    "http_gateway.backend_database",
    "http_gateway.auth_token",
    "http_gateway.allow_insecure",
    "graphql_gateway.backend_password",
    "graphql_gateway.backend_database",
    "graphql_gateway.auth_token",
    "graphql_gateway.allow_insecure",
    "graphql_gateway.tables.name",
    "graphql_gateway.tables.columns",
    "mcp.backend_password",
    "mcp.backend_database",
    "mcp.contract",
    "mcp.auth_token",
    "mcp.allow_insecure",
    "mcp.principals.id",
    "mcp.principals.token",
    "mcp.memory_backend_user",
    "mcp.memory_backend_password",
    "anomaly.enabled",
    "limits.max_concurrent_replays_per_node",
    "lag_routing.causal_token_secret",
    "pool_mode.prepared_statement_mode",
    "multi_tenancy.tenant_settings.id",
    "multi_tenancy.tenant_settings.isolation",
    "multi_tenancy.tenant_settings.schema",
    "multi_tenancy.tenant_settings.database",
    "multi_tenancy.tenant_settings.branch",
    "multi_tenancy.tenant_settings.max_clients",
    "multi_tenancy.tenant_settings.max_active_queries",
    "multi_tenancy.tenant_settings.max_replay_bytes",
    "multi_tenancy.tenant_settings.max_journal_bytes",
    "multi_tenancy.tenant_settings.pool_max_idle",
    "multi_tenancy.tenant_settings.pool_max_connections",
    "rate_limit.exceeded_action",
    "rate_limit.default_concurrency",
    "rate_limit.cost_estimation_enabled",
    "rate_limit.overrides.key",
    "rate_limit.overrides.qps",
    "rate_limit.overrides.burst",
    "rate_limit.overrides.max_concurrent",
    "rate_limit.overrides.on_limit",
    "rate_limit.overrides.exceeded_action",
    "circuit_breaker.cooldown_secs",
    "circuit_breaker.half_open_success_threshold",
    "circuit_breaker.nodes.node",
    "circuit_breaker.nodes.failure_threshold",
    "circuit_breaker.nodes.failure_window_secs",
    "circuit_breaker.nodes.open_secs",
    "circuit_breaker.nodes.success_threshold",
    "circuit_breaker.nodes.half_open_max_probes",
    "analytics.slow_query.threshold_ms",
    "analytics.slow_query.log_file",
    "fleet.node_id",
    "fleet.peers",
    "fleet.secret",
    "fleet.secret_file",
    "sharding.two_phase_commit_mode",
    "sharding.hash_mode",
    "sharding.home_shard",
    "sharding.handover_state_path",
    "sharding.two_phase_journal_dir",
    "sharding.shards.id",
    "sharding.shards.primary",
    "sharding.shards.replicas",
    "sharding.shards.slot_ranges",
    "sharding.shards.list_values",
    "sharding.shards.range_bounds",
    "sharding.shards.region",
    "sharding.shards.tenants",
    "sharding.shards.schemas",
    "sharding.shards.authority_epoch",
    "sharding.tables.name",
    "sharding.tables.class",
    "sharding.tables.key_columns",
    "sharding.tables.key_columns.name",
    "sharding.tables.key_columns.family",
    "sharding.tables.columns",
    "sharding.tables.function",
    "sharding.tables.keyless_write",
    "sharding.tables.colocation_group",
    "sharding.tables.residency_column",
    "admin.db_vitals.user",
    "admin.db_vitals.password",
    "admin.db_vitals.database",
    "multi_tenancy.quota_state_path",
    "multi_tenancy.tenant_settings.cache_tier",
    "multi_tenancy.tenant_settings.reset_on_owner_change",
    "multi_tenancy.tenant_settings.skip_clean_reset",
    "pool_mode.overrides.name",
    "pool_mode.overrides.database",
    "pool_mode.overrides.user",
    "pool_mode.overrides.tenant",
    "pool_mode.overrides.reset_on_owner_change",
    "pool_mode.overrides.skip_clean_reset",
];

/// Every dotted key path `ProxyConfig` knows, taken from a serialised default
/// config plus [`KNOWN_KEYS_NOT_IN_DEFAULT`]. Array elements are addressed
/// without their index (`nodes.host`), as [`ignored_key_hint`] normalises.
pub fn known_config_keys() -> std::collections::BTreeSet<String> {
    fn walk(prefix: &str, value: &toml::Value, out: &mut std::collections::BTreeSet<String>) {
        match value {
            toml::Value::Table(table) => {
                for (key, child) in table {
                    let path = if prefix.is_empty() {
                        key.clone()
                    } else {
                        format!("{prefix}.{key}")
                    };
                    out.insert(path.clone());
                    walk(&path, child, out);
                }
            }
            toml::Value::Array(items) => {
                for item in items {
                    walk(prefix, item, out);
                }
            }
            _ => {}
        }
    }
    let mut known = std::collections::BTreeSet::new();
    if let Ok(value) = toml::Value::try_from(ProxyConfig::default()) {
        walk("", &value, &mut known);
    }
    known.extend(KNOWN_KEYS_NOT_IN_DEFAULT.iter().map(|k| k.to_string()));
    known
}

/// Levenshtein distance between two ASCII-ish keys.
fn key_distance(a: &str, b: &str) -> usize {
    let a: Vec<char> = a.chars().collect();
    let b: Vec<char> = b.chars().collect();
    let mut prev: Vec<usize> = (0..=b.len()).collect();
    let mut cur = vec![0; b.len() + 1];
    for (i, ca) in a.iter().enumerate() {
        cur[0] = i + 1;
        for (j, cb) in b.iter().enumerate() {
            let cost = usize::from(ca != cb);
            cur[j + 1] = (prev[j + 1] + 1).min(cur[j] + 1).min(prev[j] + cost);
        }
        std::mem::swap(&mut prev, &mut cur);
    }
    prev[b.len()]
}

/// The dotted path of the first `exclude_columns` key (any case) at any
/// depth under `[cache]` in the TOML `text`, which asks the cache for
/// column-level exclusion: `cache.exclude_columns`,
/// `cache.tables.0.exclude_columns`, `cache.query.exclude_columns`, ….
/// Read from the document itself, not from the keys `serde_ignored` reports:
/// that reports an unknown table under `[cache]` (`[cache.query]`,
/// `[cache.l3]`) as one path and never visits the keys inside it.
fn column_exclusion_key(text: &str) -> Option<String> {
    let document: toml::Table = toml::from_str(text).ok()?;
    let mut pending: Vec<(String, &toml::Value)> =
        vec![("cache".to_string(), document.get("cache")?)];
    while let Some((path, value)) = pending.pop() {
        match value {
            toml::Value::Table(table) => {
                for (key, value) in table {
                    let path = format!("{path}.{key}");
                    if key.eq_ignore_ascii_case("exclude_columns") {
                        return Some(path);
                    }
                    pending.push((path, value));
                }
            }
            toml::Value::Array(items) => pending.extend(
                items
                    .iter()
                    .enumerate()
                    .map(|(i, item)| (format!("{path}.{i}"), item)),
            ),
            _ => {}
        }
    }
    None
}

/// `path` without its array indexes (`nodes.0.host` -> `nodes.host`), the
/// form [`IGNORED_KEY_ALIASES`] and the known keys use.
fn normalise_key_path(path: &str) -> String {
    path.split('.')
        .filter(|seg| !seg.chars().all(|c| c.is_ascii_digit()))
        .collect::<Vec<_>>()
        .join(".")
}

/// The hint for an unknown key `path`: a known alias, else the closest known
/// key of the same section when the typo is small (distance at most
/// `max(2, len / 3)`), else nothing. Array indexes in the path are ignored
/// when matching and kept in the suggestion (`nodes.0.hots` -> `nodes.0.host`).
pub fn ignored_key_hint(path: &str, known: &std::collections::BTreeSet<String>) -> Option<String> {
    let normalised_path = normalise_key_path(path);
    let normalised: Vec<&str> = if normalised_path.is_empty() {
        Vec::new()
    } else {
        normalised_path.split('.').collect()
    };
    if let Some((_, hint)) = IGNORED_KEY_ALIASES
        .iter()
        .find(|(alias, _)| *alias == normalised_path)
    {
        return Some((*hint).to_string());
    }
    let (section, last) = normalised.split_at(normalised.len().checked_sub(1)?);
    let last = last[0];
    let section = section.join(".");
    let budget = (last.len() / 3).max(2);
    let best = known
        .iter()
        .filter_map(|candidate| {
            let (cand_section, cand_last) = match candidate.rsplit_once('.') {
                Some((s, l)) => (s, l),
                None => ("", candidate.as_str()),
            };
            (cand_section == section && cand_last != last)
                .then(|| (key_distance(last, cand_last), cand_last))
        })
        .filter(|(distance, _)| *distance <= budget)
        .min()?;
    // Keep the operator's own prefix (array indexes included) in the suggestion.
    let mut suggested: Vec<&str> = path.split('.').collect();
    *suggested.last_mut()? = best.1;
    Some(format!("did you mean '{}'?", suggested.join(".")))
}

/// The warning logged for one unknown key.
pub fn describe_ignored_key(path: &str, known: &std::collections::BTreeSet<String>) -> String {
    match ignored_key_hint(path, known) {
        Some(hint) => {
            format!("unknown config key '{path}' ignored (not part of ProxyConfig); {hint}")
        }
        None => format!("unknown config key '{path}' ignored (not part of ProxyConfig)"),
    }
}

impl ProxyConfig {
    /// Get write timeout as Duration
    pub fn write_timeout(&self) -> Duration {
        Duration::from_secs(self.write_timeout_secs)
    }

    /// The smaller of two "0 = off" second values, `None` when both are off.
    fn smaller_nonzero_secs(a: u64, b: u64) -> Option<Duration> {
        match (a, b) {
            (0, 0) => None,
            (0, x) | (x, 0) => Some(Duration::from_secs(x.min(MAX_LIMIT_SECS))),
            (a, b) => Some(Duration::from_secs(a.min(b).min(MAX_LIMIT_SECS))),
        }
    }

    /// The idle TTL of a parked connection: the smaller non-zero of `[pool]
    /// idle_timeout_secs` and `[pool_mode] idle_timeout_secs`; `None` keeps
    /// parked connections however long they idle.
    pub fn pool_idle_ttl(&self) -> Option<Duration> {
        Self::smaller_nonzero_secs(
            self.pool.idle_timeout_secs,
            self.pool_mode.idle_timeout_secs,
        )
    }

    /// The lifetime of a pooled connection: the smaller non-zero of `[pool]
    /// max_lifetime_secs` and `[pool_mode] max_lifetime_secs`; `None` = no
    /// limit.
    pub fn pool_max_lifetime(&self) -> Option<Duration> {
        Self::smaller_nonzero_secs(
            self.pool.max_lifetime_secs,
            self.pool_mode.max_lifetime_secs,
        )
    }

    /// The overall deadline on opening a backend connection for a session
    /// (`[pool_mode] acquire_timeout_secs`, transaction / statement pooling
    /// only); `None` when off or in session pooling.
    pub fn pool_acquire_deadline(&self) -> Option<Duration> {
        (self.pool_mode.pooled() && self.pool_mode.acquire_timeout_secs > 0)
            .then(|| Duration::from_secs(self.pool_mode.acquire_timeout_secs.min(MAX_LIMIT_SECS)))
    }

    /// The idle floor per identity the reaper keeps (`[pool_mode] min_idle`),
    /// at most what the pool parks per identity (`max_pool_size`, at least 1).
    pub fn pool_min_idle(&self) -> usize {
        (self
            .pool_mode
            .min_idle
            .min(self.pool_mode.max_pool_size.max(1))) as usize
    }

    /// The connection cap of `node`: its `[[nodes]] max_connections`, else
    /// `[pool] max_connections`; `0` = unlimited.
    pub fn node_connection_cap(&self, node: &NodeConfig) -> usize {
        if node.max_connections > 0 {
            node.max_connections
        } else {
            self.pool.max_connections
        }
    }

    /// The `[pool]` / `[pool_mode]` keys set away from their defaults that
    /// only act in transaction / statement pooling, as `section.key` names
    /// (empty in those modes). Session pooling keeps one backend connection
    /// per session and parks nothing, so they have no effect there.
    pub fn pooled_only_keys_set(&self) -> Vec<&'static str> {
        if self.pool_mode.pooled() {
            return Vec::new();
        }
        let p = &self.pool;
        let m = &self.pool_mode;
        [
            (
                "pool.min_connections",
                p.min_connections != DEFAULT_POOL_MIN_CONNECTIONS,
            ),
            (
                "pool.idle_timeout_secs",
                p.idle_timeout_secs != DEFAULT_POOL_IDLE_TIMEOUT_SECS,
            ),
            (
                "pool.max_lifetime_secs",
                p.max_lifetime_secs != DEFAULT_POOL_MAX_LIFETIME_SECS,
            ),
            (
                "pool.test_on_acquire",
                p.test_on_acquire != DEFAULT_POOL_TEST_ON_ACQUIRE,
            ),
            (
                "pool_mode.min_idle",
                m.min_idle != DEFAULT_POOL_MODE_MIN_IDLE,
            ),
            (
                "pool_mode.max_lifetime_secs",
                m.max_lifetime_secs != DEFAULT_POOL_MODE_MAX_LIFETIME_SECS,
            ),
            (
                "pool_mode.acquire_timeout_secs",
                m.acquire_timeout_secs != DEFAULT_POOL_MODE_ACQUIRE_TIMEOUT_SECS,
            ),
            (
                "pool_mode.prepared_statement_mode",
                m.prepared_statement_mode != DEFAULT_SESSION_PREPARED_STATEMENT_MODE,
            ),
            (
                "multi_tenancy.tenant_settings.pool_max_idle",
                self.multi_tenancy
                    .tenant_settings
                    .iter()
                    .any(|t| t.pool_max_idle.is_some()),
            ),
            ("pool_mode.overrides", !m.overrides.is_empty()),
            (
                "multi_tenancy.tenant_settings.reset_on_owner_change",
                self.multi_tenancy
                    .tenant_settings
                    .iter()
                    .any(|t| t.reset_on_owner_change.is_some()),
            ),
            (
                "multi_tenancy.tenant_settings.skip_clean_reset",
                self.multi_tenancy
                    .tenant_settings
                    .iter()
                    .any(|t| t.skip_clean_reset.is_some()),
            ),
        ]
        .into_iter()
        .filter_map(|(key, set)| set.then_some(key))
        .collect()
    }

    /// Effective in-session Transaction Replay mode. `tr_enabled = false`
    /// forces `TrMode::None`: the boolean is the master switch for TR, which
    /// ships in the default build (there is no `ha-tr` compile gate).
    pub fn effective_tr_mode(&self) -> TrMode {
        if self.tr_enabled {
            self.tr_mode
        } else {
            TrMode::None
        }
    }

    /// Load configuration from file
    pub fn from_file(path: &str) -> Result<Self> {
        Self::from_file_with(path, |_| {})
    }

    /// Load and apply persisted per-tenant quotas, cache tiers, and rate-limit
    /// overrides from `[multi_tenancy] quota_state_path` (`SUP-118`), if
    /// configured and present on disk. Returns the number of restored tenant
    /// entries.
    pub fn apply_persisted_tenant_quotas(&mut self) -> Result<usize> {
        crate::tenant_controls::apply_persisted_state(self)
    }

    /// Load configuration from file and change it by `overrides`, such as
    /// command-line flags, before it is validated.
    pub fn from_file_with(path: &str, overrides: impl FnOnce(&mut Self)) -> Result<Self> {
        let path = Path::new(path);

        if !path.exists() {
            return Err(ProxyError::Config(format!(
                "Configuration file not found: {}",
                path.display()
            )));
        }

        let raw = std::fs::read_to_string(path)
            .map_err(|e| ProxyError::Config(format!("Failed to read config: {}", e)))?;

        Self::from_toml_str_with(&raw, overrides)
    }

    /// Parse, env-expand (`${VAR}`), check ignored keys, and validate TOML text.
    pub fn from_toml_str(raw: &str) -> Result<Self> {
        Self::from_toml_str_with(raw, |_| {})
    }

    fn from_toml_str_with(raw: &str, overrides: impl FnOnce(&mut Self)) -> Result<Self> {
        // Expand `${VAR}` / `${VAR:-default}` references before parsing — the
        // 12-factor substitution the shipped example configs advertise and use.
        // Fails fast (naming the variable) if a bare `${VAR}` has no value and
        // no `:-default` fallback.
        let contents = substitute_env(raw)?;

        let (mut config, ignored) = deserialize_reporting_ignored_paths(&contents)?;

        // An ignored HA section can falsely promise automatic database promotion.
        // Reject it even in permissive mode: health checks cannot fence a primary
        // or make a read-only standby writable.
        // Column-level cache exclusion cannot be enforced (a `SELECT *`, a
        // view or a function hides which columns a statement returns), so a
        // config asking for it must not load as if it were honoured, in any
        // spelling under [cache] (flat, per table, a table of its own, or
        // inside any other table under [cache], known or not).
        if let Some(path) = column_exclusion_key(&contents) {
            return Err(ProxyError::Config(format!(
                "{path}: column-level exclusion is not supported (a SELECT *, a view or a \
                 function hides which columns a read returns); keep the whole table out of \
                 the cache with cache.exclude_tables or exclude = true in its \
                 [[cache.tables]] entry"
            )));
        }
        if ignored.iter().any(|path| path == "ha") {
            return Err(ProxyError::Config(
                "[ha] is not supported: HeliosProxy does not automatically promote databases unless the opt-in \
                 [auto_promote] section (single proxy) is enabled. Otherwise configure an external HA manager to fence/promote, then use \
                 [topology] provider = \"postgres\" or \"patroni\" with the postgres-topology \
                 feature to track its primary. Static topology uses configured node roles."
                    .to_string(),
            ));
        }

        // Surface unknown keys — top-level (a documented-but-unimplemented
        // `[ha]`/`[logging]`/`[metrics]` block) AND nested (a typo inside a
        // known section, e.g. `[cache] l1_max_byts = 1`) — as warnings so
        // silent doc drift/typos become visible. We deliberately do NOT reject
        // them by default: there is no `deny_unknown_fields`, so
        // deserialization already ignores unknown fields and pre-existing
        // configs with such keys keep loading. `strict_config = true` upgrades
        // this to a hard startup failure.
        // Each unknown key names the key it most likely meant (a known
        // rename, or the closest key of the same section), in the warning
        // and in the strict_config error alike (ab502f27cbe2).
        let known = known_config_keys();
        if config.strict_config && !ignored.is_empty() {
            let listed: Vec<String> = ignored
                .iter()
                .map(|path| match ignored_key_hint(path, &known) {
                    Some(hint) => format!("{path} ({hint})"),
                    None => path.clone(),
                })
                .collect();
            return Err(ProxyError::Config(format!(
                "strict_config: unknown config keys: {}",
                listed.join(", ")
            )));
        }
        for path in &ignored {
            tracing::warn!("{}", describe_ignored_key(path, &known));
        }
        config.ignored_keys = ignored;

        overrides(&mut config);
        config.validate()?;

        Ok(config)
    }

    /// Load and parse a TOML configuration file (`${VAR}` expanded, `[ha]` and
    /// column-exclusion rejected, `ignored_keys` populated) without failing
    /// early on `strict_config` unknown keys or `validate()`, so
    /// `heliosdb-proxy check` (`D4`) can collect every finding in one pass.
    pub(crate) fn load_unvalidated_for_check(path: &Path) -> Result<Self> {
        if !path.exists() {
            return Err(ProxyError::Config(format!(
                "Configuration file not found: {}",
                path.display()
            )));
        }
        let raw = std::fs::read_to_string(path)
            .map_err(|e| ProxyError::Config(format!("Failed to read config: {}", e)))?;
        let contents = substitute_env(&raw)?;
        let (mut config, ignored) = deserialize_reporting_ignored_paths(&contents)?;
        if let Some(col_path) = column_exclusion_key(&contents) {
            return Err(ProxyError::Config(format!(
                "{col_path}: column-level exclusion is not supported (a SELECT *, a view or a \
                 function hides which columns a read returns); keep the whole table out of \
                 the cache with cache.exclude_tables or exclude = true in its \
                 [[cache.tables]] entry"
            )));
        }
        if ignored.iter().any(|p| p == "ha") {
            return Err(ProxyError::Config(
                "[ha] is not supported: HeliosProxy does not automatically promote databases unless the opt-in \
                 [auto_promote] section (single proxy) is enabled. Otherwise configure an external HA manager to fence/promote, then use \
                 [topology] provider = \"postgres\" or \"patroni\" with the postgres-topology \
                 feature to track its primary. Static topology uses configured node roles."
                    .to_string(),
            ));
        }
        config.ignored_keys = ignored;
        Ok(config)
    }

    /// Add a node from host:port string
    pub fn add_node(&mut self, host_port: &str, role: &str) -> Result<()> {
        let parts: Vec<&str> = host_port.rsplitn(2, ':').collect();
        if parts.len() != 2 {
            return Err(ProxyError::Config(format!(
                "Invalid host:port format: {}",
                host_port
            )));
        }

        let port: u16 = parts[0]
            .parse()
            .map_err(|_| ProxyError::Config(format!("Invalid port: {}", parts[0])))?;

        let host = parts[1].to_string();

        let (role, multi_writer) = match role {
            "primary" => (NodeRole::Primary, false),
            "multi_writer" | "multi-writer" | "coordinator" | "router" => (NodeRole::Primary, true),
            "standby" => (NodeRole::Standby, false),
            "replica" => (NodeRole::ReadReplica, false),
            _ => return Err(ProxyError::Config(format!("Unknown role: {}", role))),
        };

        self.nodes.push(NodeConfig {
            host,
            port,
            http_port: default_http_port(),
            role,
            weight: 100,
            enabled: true,
            name: None,
            max_connections: 0,
            synchronous: false,
            tags: Vec::new(),
            tls_sni: None,
            multi_writer,
            priority: None,
            addr_cache: OnceLock::new(),
        });

        Ok(())
    }

    /// Validate configuration
    pub fn validate(&self) -> Result<()> {
        // Must have at least one node
        if self.nodes.is_empty() {
            return Err(ProxyError::Config(
                "No backend nodes configured".to_string(),
            ));
        }

        // Must have a primary node
        let has_primary = self.nodes.iter().any(|n| n.role == NodeRole::Primary);
        if !has_primary {
            return Err(ProxyError::Config("No primary node configured".to_string()));
        }
        if self
            .nodes
            .iter()
            .any(|n| n.multi_writer && n.role != NodeRole::Primary)
        {
            return Err(ProxyError::Config(
                "nodes.multi_writer = true requires a writable node role (primary, multi_writer, coordinator, or router)"
                    .to_string(),
            ));
        }

        // `[multi_tenancy]` admission caps (H-05) and request budgets
        // (ac858d61400b) name configured tenants.
        let mt = &self.multi_tenancy;
        for (key, overrides) in [
            ("tenant_max_clients", &mt.tenant_max_clients),
            ("tenant_max_active_queries", &mt.tenant_max_active_queries),
            ("tenant_max_replay_bytes", &mt.tenant_max_replay_bytes),
            ("tenant_max_journal_bytes", &mt.tenant_max_journal_bytes),
        ] {
            if let Some(unknown) = overrides.keys().find(|k| !mt.knows(k)) {
                return Err(ProxyError::Config(format!(
                    "multi_tenancy.{key} names {unknown:?}, which is not in multi_tenancy.tenants"
                )));
            }
        }
        mt.validate(self)?;
        // Each tenant cap builds a tokio semaphore, which panics above
        // `Semaphore::MAX_PERMITS`.
        let max_permits = tokio::sync::Semaphore::MAX_PERMITS;
        for (key, cap) in [
            ("pool.max_connections", self.pool.max_connections),
            (
                "limits.max_concurrent_reconnects_per_node",
                self.limits.max_concurrent_reconnects_per_node,
            ),
            (
                "limits.max_concurrent_replays_per_node",
                self.limits.max_concurrent_replays_per_node,
            ),
        ]
        .into_iter()
        .chain(
            self.nodes
                .iter()
                .map(|node| ("nodes.max_connections", node.max_connections)),
        ) {
            if cap > max_permits {
                return Err(ProxyError::Config(format!(
                    "{key} must be <= {max_permits}"
                )));
            }
        }
        for (key, cap) in [
            ("max_clients_per_tenant", mt.max_clients_per_tenant),
            (
                "max_active_queries_per_tenant",
                mt.max_active_queries_per_tenant,
            ),
        ]
        .into_iter()
        .chain(
            mt.tenant_max_clients
                .values()
                .map(|v| ("tenant_max_clients", *v)),
        )
        .chain(
            mt.tenant_max_active_queries
                .values()
                .map(|v| ("tenant_max_active_queries", *v)),
        ) {
            if cap > max_permits {
                return Err(ProxyError::Config(format!(
                    "multi_tenancy.{key} must be <= {max_permits}"
                )));
            }
        }
        for (key, ms) in [
            ("active_query_wait_ms", mt.active_query_wait_ms),
            ("idle_permit_timeout_ms", mt.idle_permit_timeout_ms),
        ] {
            if ms > MAX_LIMIT_SECS * 1000 {
                return Err(ProxyError::Config(format!(
                    "multi_tenancy.{key} must be <= {} (1 year)",
                    MAX_LIMIT_SECS * 1000
                )));
            }
        }

        // `[topology]` (H-01): the provider is authoritative for the write
        // path, so an unusable provider must fail at startup, not silently
        // fall back to static roles.
        if self.topology.poll_interval_secs == 0 {
            return Err(ProxyError::Config(
                "topology.poll_interval_secs must be >= 1".to_string(),
            ));
        }
        if self.topology.lease_timeout_secs == 0 {
            return Err(ProxyError::Config(
                "topology.lease_timeout_secs must be >= 1".to_string(),
            ));
        }
        // H-02: the lease runs from the provider probe that last confirmed
        // the leader, so a poll interval at least as long as the lease lets
        // it lapse between healthy polls and writes pause until the next
        // one. Warn only: such configs started before.
        if self.topology.provider != TopologyProviderKind::Static
            && self.topology.poll_interval_secs >= self.topology.lease_timeout_secs
        {
            tracing::warn!(
                poll_interval_secs = self.topology.poll_interval_secs,
                lease_timeout_secs = self.topology.lease_timeout_secs,
                "topology.poll_interval_secs >= topology.lease_timeout_secs: the authority lease lapses between polls and writes pause until the next poll confirms the leader"
            );
        }
        self.auto_promote.validate(self)?;
        // D-05 strict mode: a setting must not promise behavior the binary
        // cannot deliver.
        if self.strict_config {
            let unavailable = crate::capabilities::unavailable_enabled(self);
            if !unavailable.is_empty() {
                return Err(ProxyError::Config(format!(
                    "strict_config: enabled but not compiled into this build: {}",
                    unavailable.join(", ")
                )));
            }
        }
        if matches!(
            self.topology.provider,
            TopologyProviderKind::Postgres | TopologyProviderKind::Patroni
        ) {
            #[cfg(not(feature = "postgres-topology"))]
            {
                return Err(ProxyError::Config(format!(
                    "topology.provider = {:?} requires the `postgres-topology` cargo \
                     feature; rebuild with --features postgres-topology or set \
                     topology.provider = \"static\"",
                    self.topology.provider
                )));
            }
        }
        if self.topology.provider == TopologyProviderKind::Heliosdb {
            #[cfg(not(feature = "heliosdb-topology"))]
            {
                return Err(ProxyError::Config(format!(
                    "topology.provider = {:?} requires the `heliosdb-topology` cargo \
                     feature; rebuild with --features heliosdb-topology or set \
                     topology.provider = \"static\"",
                    self.topology.provider
                )));
            }
            #[cfg(feature = "heliosdb-topology")]
            {
                for ep in &self.topology.heliosdb_endpoints {
                    if !(ep.starts_with("http://") || ep.starts_with("https://")) {
                        return Err(ProxyError::Config(format!(
                            "topology.heliosdb_endpoints: {ep:?} must be an http:// or https:// URL"
                        )));
                    }
                }
                if self.topology.heliosdb_endpoints.is_empty() && self.nodes.is_empty() {
                    return Err(ProxyError::Config(
                        "topology.provider = \"heliosdb\" requires topology.heliosdb_endpoints or at least one [[nodes]] entry"
                            .to_string(),
                    ));
                }
            }
        }
        if self.tr.restore_cursors && self.tr.max_cursors_per_session == 0 {
            return Err(ProxyError::Config(
                "tr.max_cursors_per_session must be >= 1 when tr.restore_cursors = true"
                    .to_string(),
            ));
        }
        if !crate::server::commit_outcome::is_valid_table_ident(&self.commit_outcome.table) {
            return Err(ProxyError::Config(format!(
                "commit_outcome.table {:?} must be a valid unquoted SQL identifier (name or schema.name, ASCII [A-Za-z_][A-Za-z0-9_]*, max 63 bytes per segment)",
                self.commit_outcome.table
            )));
        }
        if self.commit_outcome.enabled && self.commit_outcome.retention_secs < 60 {
            return Err(ProxyError::Config(
                "commit_outcome.retention_secs must be >= 60 when commit_outcome.enabled = true"
                    .to_string(),
            ));
        }
        if self.fleet.enabled {
            if self.fleet.resolved_secret().is_none() {
                return Err(ProxyError::Config(
                    "fleet.enabled = true requires a non-empty fleet.secret or readable fleet.secret_file"
                        .to_string(),
                ));
            }
            if self.fleet.fanout_timeout_ms == 0 {
                return Err(ProxyError::Config(
                    "fleet.fanout_timeout_ms must be >= 1 when fleet.enabled = true".to_string(),
                ));
            }
            for peer in &self.fleet.peers {
                if !(peer.starts_with("http://") || peer.starts_with("https://")) {
                    return Err(ProxyError::Config(format!(
                        "fleet.peers: {peer:?} must start with http:// or https://"
                    )));
                }
            }
            if self.fleet.session_migrate_enabled {
                if self.fleet.session_migrate_max_sessions == 0 {
                    return Err(ProxyError::Config(
                        "fleet.session_migrate_max_sessions must be >= 1 when fleet.session_migrate_enabled = true"
                            .to_string(),
                    ));
                }
                if self.fleet.session_migrate_token_ttl_secs == 0 {
                    return Err(ProxyError::Config(
                        "fleet.session_migrate_token_ttl_secs must be >= 1 when fleet.session_migrate_enabled = true"
                            .to_string(),
                    ));
                }
            }
        }
        if self.sharding.enabled {
            self.sharding.validate()?;
        }
        self.runtime.validate()?;
        let runtime_compat = crate::runtime::validate_runtime_compatibility(self);
        runtime_compat.emit_logs();
        runtime_compat.check()?;
        self.oads.warn_unapplied_keys();
        if let Some(warning) = self.sharding.two_phase_without_log() {
            tracing::warn!("{warning}");
        }
        let unseen = self.gateways_without_plugins();
        if !unseen.is_empty() {
            tracing::warn!(
                gateways = ?unseen,
                "[plugins] run for PostgreSQL-wire sessions only: requests to these gateways are \
                 not blocked, masked or audited by any plugin. Point the gateway's backend_host \
                 and backend_port at this proxy's listen_address to have them applied"
            );
        }
        if self.topology.provider == TopologyProviderKind::Patroni {
            if self.topology.patroni_endpoints.is_empty() {
                return Err(ProxyError::Config(
                    "topology.provider = \"patroni\" requires topology.patroni_endpoints \
                     (the Patroni REST API base URLs, e.g. \"http://10.0.0.1:8008\")"
                        .to_string(),
                ));
            }
            for ep in &self.topology.patroni_endpoints {
                if !(ep.starts_with("http://") || ep.starts_with("https://")) {
                    return Err(ProxyError::Config(format!(
                        "topology.patroni_endpoints: {ep:?} must be an http:// or https:// URL"
                    )));
                }
            }
            // H-02: never trust a leader longer than Patroni does. A leader
            // that stopped renewing its key keeps it for up to `ttl`, and the
            // replicas notice only on their next `loop_wait` tick.
            let t = &self.topology;
            let window = t.patroni_ttl_secs.saturating_sub(t.patroni_loop_wait_secs);
            if window == 0 || t.lease_timeout_secs >= window {
                return Err(ProxyError::Config(format!(
                    "topology.lease_timeout_secs ({}) must be below topology.patroni_ttl_secs \
                     ({}) minus topology.patroni_loop_wait_secs ({}); set those two to the \
                     cluster's Patroni ttl and loop_wait",
                    t.lease_timeout_secs, t.patroni_ttl_secs, t.patroni_loop_wait_secs
                )));
            }
        }
        if self.topology.patroni_request_timeout_ms == 0 {
            return Err(ProxyError::Config(
                "topology.patroni_request_timeout_ms must be >= 1".to_string(),
            ));
        }

        self.validate_pool()?;

        // A zero health-check interval panics `tokio::time::interval` at
        // construction, silently killing the health task (which then never
        // probes, so the proxy keeps routing to dead backends). Reject it here;
        // the checker also clamps to a 1s floor as belt-and-suspenders.
        if self.health.check_interval_secs == 0 {
            return Err(ProxyError::Config(
                "health.check_interval_secs must be >= 1".to_string(),
            ));
        }

        // Degraded but legal: a timeout at least as long as the interval means
        // a probe can still be running when the next tick fires. The health
        // checker then skips that tick (counted as `health_probe_skipped_inflight`)
        // rather than stacking a second probe, so detection for a slow node is
        // coarser than `check_interval` suggests. Warn only — existing
        // deployments run this way and must keep working after an upgrade.
        if self.health.check_timeout_secs >= self.health.check_interval_secs {
            tracing::warn!(
                check_timeout_secs = self.health.check_timeout_secs,
                check_interval_secs = self.health.check_interval_secs,
                "health.check_timeout_secs >= health.check_interval_secs: probes for a slow node will skip ticks (health_probe_skipped_inflight) instead of running every interval"
            );
        }
        // Zero would mean "capture nothing is ever cacheable" while still
        // looking like a working cache, and is more likely a typo than intent.
        // Checked unconditionally: the bound governs the shared response
        // capture used by the query-cache AND the edge cache.
        if self.cache.enabled && self.cache.invalidation_source == CacheInvalidationSource::Logical
        {
            let c = &self.cache;
            #[cfg(feature = "query-cache")]
            if let Err(e) = crate::cache::logical_source::LogicalDsn::parse(&c.logical_dsn) {
                return Err(ProxyError::Config(format!(
                    "cache.invalidation_source = \"logical\" needs a valid cache.logical_dsn \
                     (host=... user=... [port=... password=... dbname=...]): {e}"
                )));
            }
            let plain = |s: &str| {
                let mut ch = s.chars();
                matches!(ch.next(), Some('a'..='z' | '_'))
                    && ch.all(|c| matches!(c, 'a'..='z' | '0'..='9' | '_'))
                    && s.len() <= 63
            };
            for (key, value) in [
                ("cache.logical_slot", &c.logical_slot),
                ("cache.logical_publication", &c.logical_publication),
            ] {
                if !plain(value) {
                    return Err(ProxyError::Config(format!(
                        "{key} must be a lower-case identifier ([a-z_][a-z0-9_]*, at most 63 chars), got {value:?}"
                    )));
                }
            }
            for (key, value) in [
                ("cache.logical_feedback_ms", c.logical_feedback_ms),
                (
                    "cache.logical_max_changes_per_poll",
                    c.logical_max_changes_per_poll,
                ),
                (
                    "cache.logical_max_slot_lag_bytes",
                    c.logical_max_slot_lag_bytes,
                ),
            ] {
                if value == 0 {
                    return Err(ProxyError::Config(format!("{key} must be >= 1")));
                }
            }
        }
        if self.cache.max_backend_context_bytes == 0 {
            return Err(ProxyError::Config(
                "cache.max_backend_context_bytes must be >= 1".to_string(),
            ));
        }
        if self.cache.proof_ttl_ms > MAX_PROOF_TTL_MS {
            return Err(ProxyError::Config(format!(
                "cache.proof_ttl_ms must be <= {MAX_PROOF_TTL_MS} (a backend settings reload \
                 reaches cached reads within it); use backend_context_immutable to never re-prove"
            )));
        }
        if self.cache.max_cacheable_response_bytes == 0 {
            return Err(ProxyError::Config(
                "cache.max_cacheable_response_bytes must be >= 1".to_string(),
            ));
        }
        validate_cache_dependency_limit(self.cache.max_dependency_tables)?;
        self.cache.validate_sizes_and_compression()?;
        self.cache.validate_semantic_and_tables()?;
        self.cache.validate_refresh_ahead()?;
        self.cache.validate_heatmap()?;
        self.cache.validate_dependency_and_single_flight()?;
        self.observability.validate()?;

        // Refuse to expose the admin API beyond loopback without a token. The
        // admin surface runs privileged operations (arbitrary SQL via
        // /api/sql, forced failover via /api/chaos, migration cutover, branch
        // CREATE/DROP DATABASE, replay/shadow against operator-chosen targets),
        // so an anonymous non-loopback bind is a critical hole. Only enforced
        // when the address parses to a concrete IP; a hostname is left to the
        // operator's DNS/network policy.
        if self
            .admin_token
            .as_ref()
            .is_some_and(|token| token.trim().is_empty())
        {
            return Err(ProxyError::Config(
                "admin_token must not be empty".to_string(),
            ));
        }
        if self.admin_token.is_none() && !self.admin_allow_insecure {
            if let Ok(sa) = self.admin_address.parse::<std::net::SocketAddr>() {
                if !sa.ip().is_loopback() {
                    return Err(ProxyError::Config(format!(
                        "admin_address '{}' is not loopback but admin_token is unset — the admin \
                         API runs privileged operations and must not be exposed anonymously. Set \
                         admin_token, bind admin_address to 127.0.0.1, or set \
                         admin_allow_insecure = true to override.",
                        self.admin_address
                    )));
                }
            }
        }
        if self.admin.stats_max_items == 0 {
            return Err(ProxyError::Config(
                "admin.stats_max_items must be >= 1".to_string(),
            ));
        }
        if self.admin.db_vitals.cache_ttl_ms < 100 {
            return Err(ProxyError::Config(
                "admin.db_vitals.cache_ttl_ms must be >= 100".to_string(),
            ));
        }
        if self.admin.db_vitals.query_timeout_ms < 100 {
            return Err(ProxyError::Config(
                "admin.db_vitals.query_timeout_ms must be >= 100".to_string(),
            ));
        }
        self.switchover.validate()?;
        self.batch.validate()?;
        match self.pool.backend_protocol_version.trim() {
            "3.0" | "3.2" => {}
            other => {
                return Err(ProxyError::Config(format!(
                    "pool.backend_protocol_version '{}' is unsupported (expected \"3.0\" or \"3.2\")",
                    other
                )));
            }
        }
        if let Some(sec) = self.lag_routing.causal_token_secret.as_deref() {
            if sec.trim().is_empty() {
                return Err(ProxyError::Config(
                    "lag_routing.causal_token_secret must not be empty when set".to_string(),
                ));
            }
        }

        // `[auth]` SCRAM termination requires a non-empty user list file.
        if self.auth.mode == AuthMode::Scram
            && self
                .auth
                .auth_file
                .as_deref()
                .is_none_or(|p| p.trim().is_empty())
        {
            return Err(ProxyError::Config(
                "auth.mode = \"scram\" requires a non-empty auth.auth_file".to_string(),
            ));
        }
        self.auth.validate(self)?;

        // Validate `use_proxy_auth` on HTTP, GraphQL, and MCP gateways.
        for (section, enabled, use_proxy_auth, has_static_auth) in [
            (
                "http_gateway",
                self.http_gateway.enabled,
                self.http_gateway.use_proxy_auth,
                self.http_gateway
                    .auth_token
                    .as_deref()
                    .is_some_and(|t| !t.trim().is_empty()),
            ),
            (
                "graphql_gateway",
                self.graphql_gateway.enabled,
                self.graphql_gateway.use_proxy_auth,
                self.graphql_gateway
                    .auth_token
                    .as_deref()
                    .is_some_and(|t| !t.trim().is_empty()),
            ),
            (
                "mcp",
                self.mcp.enabled,
                self.mcp.use_proxy_auth,
                self.mcp
                    .auth_token
                    .as_deref()
                    .is_some_and(|t| !t.trim().is_empty())
                    || !self.mcp.principals.is_empty(),
            ),
        ] {
            if use_proxy_auth && has_static_auth {
                return Err(ProxyError::Config(format!(
                    "[{section}] use_proxy_auth = true cannot be combined with static auth_token / principals"
                )));
            }
            if enabled && use_proxy_auth && !self.auth.mode.reads_credential() {
                return Err(ProxyError::Config(format!(
                    "[{section}] use_proxy_auth = true requires [auth] mode to be one of jwt, oauth, api_key, or ldap (got {:?})",
                    self.auth.mode.as_str()
                )));
            }
        }

        // `[mirror]` bounds when traffic mirroring is enabled.
        if self.mirror.enabled {
            if !(self.mirror.sample_rate.is_finite()
                && (0.0..=1.0).contains(&self.mirror.sample_rate))
            {
                return Err(ProxyError::Config(format!(
                    "mirror.sample_rate must be a finite value in 0.0..=1.0 (got {})",
                    self.mirror.sample_rate
                )));
            }
            if self.mirror.queue_size == 0 {
                return Err(ProxyError::Config(
                    "mirror.queue_size must be >= 1".to_string(),
                ));
            }
        }

        // `[circuit_breaker]` bounds when circuit breaking is enabled.
        if self.circuit_breaker.enabled {
            if self.circuit_breaker.failure_threshold == 0 {
                return Err(ProxyError::Config(
                    "circuit_breaker.failure_threshold must be >= 1".to_string(),
                ));
            }
            if self.circuit_breaker.open_secs == 0 {
                return Err(ProxyError::Config(
                    "circuit_breaker.open_secs must be >= 1".to_string(),
                ));
            }
            if self.circuit_breaker.success_threshold == 0 {
                return Err(ProxyError::Config(
                    "circuit_breaker.success_threshold must be >= 1".to_string(),
                ));
            }
        }

        // Owner Decision A3: unauthenticated non-loopback HTTP/GraphQL/MCP
        // gateway listeners error under `strict_config = true` and emit a
        // startup warning under `strict_config = false`, unless
        // `allow_insecure = true` is explicitly set on that gateway.
        {
            let non_loopback = |addr: &str| {
                addr.parse::<std::net::SocketAddr>()
                    .is_ok_and(|sa| !sa.ip().is_loopback())
            };
            let empty_token =
                |tok: &Option<String>| tok.as_deref().is_none_or(|t| t.trim().is_empty());
            for (section, enabled, addr, unauth, allow_insecure, auth_hint) in [
                (
                    "http_gateway",
                    self.http_gateway.enabled,
                    self.http_gateway.listen_address.as_str(),
                    !self.http_gateway.use_proxy_auth && empty_token(&self.http_gateway.auth_token),
                    self.http_gateway.allow_insecure,
                    "[http_gateway] auth_token or use_proxy_auth = true",
                ),
                (
                    "graphql_gateway",
                    self.graphql_gateway.enabled,
                    self.graphql_gateway.listen_address.as_str(),
                    !self.graphql_gateway.use_proxy_auth
                        && empty_token(&self.graphql_gateway.auth_token),
                    self.graphql_gateway.allow_insecure,
                    "[graphql_gateway] auth_token or use_proxy_auth = true",
                ),
                (
                    "mcp",
                    self.mcp.enabled,
                    self.mcp.listen_address.as_str(),
                    !self.mcp.use_proxy_auth
                        && empty_token(&self.mcp.auth_token)
                        && self.mcp.principals.is_empty(),
                    self.mcp.allow_insecure,
                    "[mcp] auth_token, [[mcp.principals]], or use_proxy_auth = true",
                ),
            ] {
                if enabled && !allow_insecure && unauth && non_loopback(addr) {
                    let detail = format!(
                        "[{section}] listen_address '{addr}' is not loopback and no \
                         authentication is configured; set {auth_hint}, bind \
                         [{section}] listen_address to 127.0.0.1, or set \
                         [{section}] allow_insecure = true to override"
                    );
                    if self.strict_config {
                        return Err(ProxyError::Config(format!("strict_config: {detail}")));
                    }
                    tracing::warn!("{detail}");
                }
            }
        }

        // Operational limits/timeouts. Each of these was a compiled-in safety
        // bound; a 0 disables the bound (slow-loris handshake never times out,
        // an unbounded statement registry, a zero-capacity map, a reaper that
        // panics `tokio::time::interval`) rather than meaning anything useful,
        // so reject 0 up front with a message that names the key.
        {
            let l = &self.limits;
            let zero_checks: [(&str, u64); 7] = [
                ("limits.startup_timeout_secs", l.startup_timeout_secs),
                (
                    "limits.backend_write_timeout_secs",
                    l.backend_write_timeout_secs,
                ),
                (
                    "limits.backend_read_timeout_secs",
                    l.backend_read_timeout_secs,
                ),
                (
                    "limits.client_write_timeout_secs",
                    l.client_write_timeout_secs,
                ),
                ("limits.reprepare_timeout_secs", l.reprepare_timeout_secs),
                ("limits.pool_reap_interval_secs", l.pool_reap_interval_secs),
                ("limits.max_cancel_keys", l.max_cancel_keys as u64),
            ];
            for (name, value) in zero_checks {
                if value == 0 {
                    return Err(ProxyError::Config(format!("{name} must be >= 1")));
                }
            }
            // Upper-bound every `*_secs` timeout that feeds a `Duration`/`Instant`.
            // A value beyond MAX_LIMIT_SECS (e.g. `u64::MAX`) overflows the
            // `Instant + Duration` computed at connect time in `server/client.rs` and
            // panics the per-connection task, so reject it up front.
            let secs_checks: [(&str, u64); 7] = [
                ("limits.startup_timeout_secs", l.startup_timeout_secs),
                (
                    "limits.backend_write_timeout_secs",
                    l.backend_write_timeout_secs,
                ),
                (
                    "limits.backend_read_timeout_secs",
                    l.backend_read_timeout_secs,
                ),
                (
                    "limits.client_write_timeout_secs",
                    l.client_write_timeout_secs,
                ),
                ("limits.reprepare_timeout_secs", l.reprepare_timeout_secs),
                ("limits.pool_reap_interval_secs", l.pool_reap_interval_secs),
                ("limits.replay_deadline_secs", l.replay_deadline_secs),
            ];
            for (name, value) in secs_checks {
                if value > MAX_LIMIT_SECS {
                    return Err(ProxyError::Config(format!(
                        "{name} must be <= {MAX_LIMIT_SECS} seconds (1 year)"
                    )));
                }
            }
            if l.max_prepared_statements == 0 {
                return Err(ProxyError::Config(
                    "limits.max_prepared_statements must be >= 1".to_string(),
                ));
            }
            if l.max_prepared_bytes == 0 {
                return Err(ProxyError::Config(
                    "limits.max_prepared_bytes must be >= 1".to_string(),
                ));
            }
            if l.max_pending_bytes == 0 {
                return Err(ProxyError::Config(
                    "limits.max_pending_bytes must be >= 1".to_string(),
                ));
            }
            // 5 = the smallest legal backend frame (ReadyForQuery: tag + len(4)
            // + status); anything smaller could not pass a single response.
            for f in &self.tr_read_functions {
                let ok = !f.is_empty()
                    && f.bytes().all(|c| c.is_ascii_alphanumeric() || c == b'_')
                    && !f.as_bytes()[0].is_ascii_digit();
                if !ok {
                    return Err(ProxyError::Config(format!(
                        "tr_read_functions entry {f:?} is not a plain function name"
                    )));
                }
            }
            if l.tr_max_observation_bytes == 0 {
                return Err(ProxyError::Config(
                    "limits.tr_max_observation_bytes must be >= 1".to_string(),
                ));
            }
            if l.max_backend_frame_bytes < 5 {
                return Err(ProxyError::Config(
                    "limits.max_backend_frame_bytes must be >= 5".to_string(),
                ));
            }
            if l.max_total_idle_backend_conns == 0 {
                return Err(ProxyError::Config(
                    "limits.max_total_idle_backend_conns must be >= 1".to_string(),
                ));
            }
            // The two opt-in bounds below use 0 as "off" (unlimited / disabled),
            // so they are deliberately NOT in `zero_checks`. Their upper bounds
            // still matter: the idle timeout feeds an `Instant + Duration`
            // deadline in the query loop (same overflow hazard as every other
            // `*_secs` key), and the connection cap sizes a `tokio::sync::
            // Semaphore`, which panics above `Semaphore::MAX_PERMITS`.
            if l.client_idle_timeout_secs > MAX_LIMIT_SECS {
                return Err(ProxyError::Config(format!(
                    "limits.client_idle_timeout_secs must be <= {MAX_LIMIT_SECS} seconds (1 year)"
                )));
            }
            if l.copy_idle_timeout_secs > MAX_LIMIT_SECS {
                return Err(ProxyError::Config(format!(
                    "limits.copy_idle_timeout_secs must be <= {MAX_LIMIT_SECS} seconds (1 year)"
                )));
            }
            if l.client_admission_wait_secs > MAX_LIMIT_SECS {
                return Err(ProxyError::Config(format!(
                    "limits.client_admission_wait_secs must be <= {MAX_LIMIT_SECS} seconds (1 year)"
                )));
            }
            if l.max_client_connections > tokio::sync::Semaphore::MAX_PERMITS {
                return Err(ProxyError::Config(format!(
                    "limits.max_client_connections must be <= {}",
                    tokio::sync::Semaphore::MAX_PERMITS
                )));
            }
            if l.tr_max_replay_statements == 0 {
                return Err(ProxyError::Config(
                    "limits.tr_max_replay_statements must be >= 1".to_string(),
                ));
            }
            if l.tr_max_replay_bytes == 0 {
                return Err(ProxyError::Config(
                    "limits.tr_max_replay_bytes must be >= 1".to_string(),
                ));
            }
            if l.tr_max_session_set_statements == 0 {
                return Err(ProxyError::Config(
                    "limits.tr_max_session_set_statements must be >= 1".to_string(),
                ));
            }
            if l.tr_max_tracked_savepoints == 0 {
                return Err(ProxyError::Config(
                    "limits.tr_max_tracked_savepoints must be >= 1".to_string(),
                ));
            }
            if !(1..=MAX_TR_CYCLE_STATEMENTS).contains(&l.tr_max_cycle_statements) {
                return Err(ProxyError::Config(format!(
                    "limits.tr_max_cycle_statements must be 1..={MAX_TR_CYCLE_STATEMENTS}"
                )));
            }
            if l.backend_slot_wait_ms == 0 {
                return Err(ProxyError::Config(
                    "limits.backend_slot_wait_ms must be >= 1".to_string(),
                ));
            }
            if l.startup_node_wait_ms > MAX_STARTUP_NODE_WAIT_MS {
                return Err(ProxyError::Config(format!(
                    "limits.startup_node_wait_ms must be <= {MAX_STARTUP_NODE_WAIT_MS} ms (10 minutes); 0 refuses at once"
                )));
            }
            if !(1..=MAX_LIMIT_SECS * 1000).contains(&l.backend_cancel_timeout_ms) {
                return Err(ProxyError::Config(format!(
                    "limits.backend_cancel_timeout_ms must be 1..={} (1 year)",
                    MAX_LIMIT_SECS * 1000
                )));
            }
            if l.client_tcp_keepalive_secs > MAX_TCP_KEEPALIVE_SECS {
                return Err(ProxyError::Config(format!(
                    "limits.client_tcp_keepalive_secs must be 0..={MAX_TCP_KEEPALIVE_SECS} (0 = off)"
                )));
            }
            if let Err(e) = crate::metrics_hist::validate_buckets_ms(&l.latency_buckets_ms) {
                return Err(ProxyError::Config(format!(
                    "limits.latency_buckets_ms: {e}"
                )));
            }
        }

        // Recovery journal (TR-07): every cap is a safety bound, so zero is
        // rejected rather than read as "unbounded".
        {
            let j = &self.journal;
            let count_checks = [
                ("journal.max_active_transactions", j.max_active_transactions),
                (
                    "journal.max_entries_per_transaction",
                    j.max_entries_per_transaction,
                ),
                (
                    "journal.max_bytes_per_transaction",
                    j.max_bytes_per_transaction,
                ),
                (
                    "journal.max_committed_transactions",
                    j.max_committed_transactions,
                ),
                ("journal.max_committed_bytes", j.max_committed_bytes),
                ("journal.max_statement_bytes", j.max_statement_bytes),
                ("journal.writer_queue", j.writer_queue),
            ];
            for (name, value) in count_checks {
                if value == 0 {
                    return Err(ProxyError::Config(format!("{name} must be >= 1")));
                }
            }
            if j.segment_bytes == 0 || j.retain_bytes == 0 {
                return Err(ProxyError::Config(
                    "journal.segment_bytes and journal.retain_bytes must be >= 1".to_string(),
                ));
            }
            match j.fsync.trim().to_ascii_lowercase().as_str() {
                "commit" | "interval" | "none" => {}
                other => {
                    return Err(ProxyError::Config(format!(
                        "journal.fsync must be \"commit\", \"interval\" or \"none\" (got {other:?})"
                    )));
                }
            }
            if j.fsync_policy() == JournalFsync::Interval && j.fsync_interval_ms == 0 {
                return Err(ProxyError::Config(
                    "journal.fsync_interval_ms must be >= 1 for fsync = \"interval\"".to_string(),
                ));
            }
        }

        // Edge / geo proxy mode. The [edge] section is parsed on every build
        // (so configs round-trip), but enabling it needs the compile-time
        // feature, and an edge role needs both its control plane (the home's
        // admin URL for the invalidation subscription) and its data plane
        // (at least one [[nodes]] entry pointing at the home's PG-wire
        // listener, through which misses and writes forward).
        if self.edge.enabled {
            if !cfg!(feature = "edge-proxy") {
                return Err(ProxyError::Config(
                    "edge.enabled = true but this binary was built without the 'edge-proxy' \
                     feature — rebuild with `--features edge-proxy` or remove/disable the \
                     [edge] section."
                        .to_string(),
                ));
            }
            // Same rationale as health.check_interval_secs: a zero interval
            // panics `tokio::time::interval` at construction, silently killing
            // the registry GC task. And a zero liveness window would prune
            // every edge on the first sweep. Reject both up front.
            if self.edge.subscribe_gc_secs == 0 {
                return Err(ProxyError::Config(
                    "edge.subscribe_gc_secs must be >= 1".to_string(),
                ));
            }
            if self.edge.liveness_window_secs == 0 {
                return Err(ProxyError::Config(
                    "edge.liveness_window_secs must be >= 1".to_string(),
                ));
            }
            // A zero TTL births every entry expired — the cache would
            // silently never serve a hit while looking enabled.
            if self.edge.default_ttl_secs == 0 {
                return Err(ProxyError::Config(
                    "edge.default_ttl_secs must be >= 1 when edge is enabled".to_string(),
                ));
            }
            if self.edge.role == crate::edge::EdgeRole::Edge {
                if self.edge.home_url.trim().is_empty() {
                    return Err(ProxyError::Config(
                        "edge.role = 'edge' requires edge.home_url — the home proxy's admin \
                         base URL (e.g. \"https://home-proxy:9090\") the edge subscribes to \
                         for cache invalidations."
                            .to_string(),
                    ));
                }
                // The auth_token is the home's ADMIN bearer (arbitrary SQL,
                // chaos, replay). Never transmit it in cleartext across the
                // edge<->home WAN link: require https, or an explicit opt-out
                // for provably private links (mirrors admin_allow_insecure).
                // URL schemes are case-insensitive (RFC 3986); compare lowered
                // so a legitimate `HTTPS://` is not wrongly rejected here (nor
                // left without downgrade protection in the client).
                if !self.edge.auth_token.is_empty()
                    && !self.edge.allow_insecure_home_url
                    && !self
                        .edge
                        .home_url
                        .trim()
                        .to_ascii_lowercase()
                        .starts_with("https://")
                {
                    return Err(ProxyError::Config(format!(
                        "edge.home_url '{}' is not https:// but edge.auth_token is set — the \
                         token is the home's admin bearer and must not cross the network in \
                         cleartext. Front the home admin port with a TLS terminator and use \
                         https://, or set edge.allow_insecure_home_url = true for private \
                         links (VPN/WireGuard/service mesh).",
                        self.edge.home_url.trim()
                    )));
                }
                // The query-result cache is not wired to SSE invalidations:
                // on an edge it would keep serving rows the home already
                // invalidated, for the full query-cache TTL. Refuse the
                // combination (the edge cache covers cacheable SELECTs here).
                if cfg!(feature = "query-cache") && self.cache.enabled {
                    return Err(ProxyError::Config(
                        "edge.role = 'edge' cannot be combined with [cache] enabled = true — \
                         the query-result cache does not receive edge invalidations and would \
                         serve stale rows past the edge coherence bound. Disable [cache] on \
                         edge-role proxies; the edge cache serves cacheable SELECTs there."
                            .to_string(),
                    ));
                }
                // Redundant with the global no-nodes check above today, but
                // kept for a message that says *what the node is for* in
                // edge mode should that check ever be relaxed.
                if self.nodes.is_empty() {
                    return Err(ProxyError::Config(
                        "edge.role = 'edge' requires at least one [[nodes]] entry pointing \
                         at the home proxy's PG-wire listener — cache misses and writes \
                         forward there."
                            .to_string(),
                    ));
                }
            }
        }

        // Query-analytics tunables. A zero ingest-queue capacity would make
        // `mpsc::channel` panic at construction and would drop 100% of the
        // samples even if it did not, so reject it here. `fingerprint_cache_size`
        // is deliberately unconstrained: 0 is the documented way to disable
        // fingerprint memoization.
        if self.analytics.queue_capacity == 0 {
            return Err(ProxyError::Config(
                "analytics.queue_capacity must be >= 1".to_string(),
            ));
        }
        // A zero byte cap would mean "memoize nothing", which is already what
        // `fingerprint_cache_size = 0` says; rejecting it keeps the two knobs
        // from disagreeing about how memoization is turned off.
        if self.analytics.fingerprint_cache_max_sql_bytes == 0 {
            return Err(ProxyError::Config(
                "analytics.fingerprint_cache_max_sql_bytes must be >= 1 (set analytics.fingerprint_cache_size = 0 to disable memoization)"
                    .to_string(),
            ));
        }
        self.validate_analytics_sections()?;
        self.circuit_breaker.validate(&self.nodes)?;
        self.rate_limit.validate()?;

        // `[schema_routing] analytics_node` must name a configured node (by
        // name or address): the proxy only ever routes to configured nodes,
        // and an unknown one would refuse every analytical read.
        if self.schema_routing.enabled && !self.schema_routing.analytics_node.is_empty() {
            let target = self.schema_routing.analytics_node.as_str();
            if !self.nodes.iter().any(|n| n.is_named(target)) {
                return Err(ProxyError::Config(format!(
                    "schema_routing.analytics_node {target:?} is not a configured node (give a \
                     [[nodes]] name or host:port)"
                )));
            }
        }
        self.validate_schema_routing()?;
        for node in &self.nodes {
            if let Some(bad) = node.tags.iter().find(|t| !valid_node_tag(t)) {
                return Err(ProxyError::Config(format!(
                    "nodes ({}): tag {bad:?} is not valid (1 to {MAX_NODE_TAG_BYTES} bytes of \
                     A-Z a-z 0-9 _ . -)",
                    node.address()
                )));
            }
            if let Some(sni) = node.tls_sni.as_deref() {
                let sni = sni.trim();
                if sni.is_empty()
                    || rustls::pki_types::ServerName::try_from(sni.to_string()).is_err()
                {
                    return Err(ProxyError::Config(format!(
                        "nodes ({}): invalid tls_sni {sni:?} (expected non-empty DNS name or IP)",
                        node.address()
                    )));
                }
            }
        }
        if self.routing_hints.bounded_max_lag_ms == 0 {
            return Err(ProxyError::Config(
                "routing_hints.bounded_max_lag_ms must be >= 1".to_string(),
            ));
        }
        self.validate_graphql_gateway()?;
        let proxy_tls_enabled = self.tls.as_ref().is_some_and(|t| t.enabled);
        for (section, enabled, use_proxy_tls) in [
            (
                "http_gateway",
                self.http_gateway.enabled,
                self.http_gateway.use_proxy_tls,
            ),
            (
                "graphql_gateway",
                self.graphql_gateway.enabled,
                self.graphql_gateway.use_proxy_tls,
            ),
            ("mcp", self.mcp.enabled, self.mcp.use_proxy_tls),
        ] {
            if enabled && use_proxy_tls && !proxy_tls_enabled {
                return Err(ProxyError::Config(format!(
                    "{section}.use_proxy_tls = true requires [tls] enabled = true"
                )));
            }
        }

        // Anomaly detector tunables. Parsed on every build; only consumed when
        // the `anomaly-detection` feature is compiled in, but the values are
        // degenerate regardless of feature, so validate them unconditionally.
        // A zero rate/auth window would divide by an empty sliding window; a
        // zero event buffer or fingerprint cap would break the ring buffer /
        // novel-query set; a non-positive or non-finite z-threshold would never
        // (or always) fire; a warning count above the critical count inverts
        // the severity ladder.
        // `[branch] route_allow` names branches a session may be moved to.
        if let Some(bad) = self
            .branch
            .route_allow
            .iter()
            .find(|b| !crate::branch::valid_ident(b))
        {
            return Err(ProxyError::Config(format!(
                "branch.route_allow: {bad:?} is not a valid branch name (letters, digits and \
                 '_', not starting with a digit, at most 63)"
            )));
        }
        // `[plugins]`: degenerate values are refused whether or not the
        // section is enabled, so turning it on later cannot surprise.
        {
            let p = &self.plugins;
            if p.hot_reload_interval_ms < 100 {
                return Err(ProxyError::Config(
                    "plugins.hot_reload_interval_ms must be >= 100".to_string(),
                ));
            }
            if p.max_artefact_bytes == 0 {
                return Err(ProxyError::Config(
                    "plugins.max_artefact_bytes must be >= 1".to_string(),
                ));
            }
            if p.max_plugins == 0 {
                return Err(ProxyError::Config(
                    "plugins.max_plugins must be >= 1".to_string(),
                ));
            }
            if p.require_signed_manifest && p.trust_root.is_none() {
                return Err(ProxyError::Config(
                    "plugins.require_signed_manifest needs plugins.trust_root: a manifest \
                     signature is checked against the trust root's keys"
                        .to_string(),
                ));
            }
        }
        {
            let a = &self.anomaly;
            if a.rate_window_secs == 0 {
                return Err(ProxyError::Config(
                    "anomaly.rate_window_secs must be >= 1".to_string(),
                ));
            }
            if a.auth_window_secs == 0 {
                return Err(ProxyError::Config(
                    "anomaly.auth_window_secs must be >= 1".to_string(),
                ));
            }
            if a.event_buffer_size == 0 {
                return Err(ProxyError::Config(
                    "anomaly.event_buffer_size must be >= 1".to_string(),
                ));
            }
            if a.max_seen_fingerprints == 0 {
                return Err(ProxyError::Config(
                    "anomaly.max_seen_fingerprints must be >= 1".to_string(),
                ));
            }
            if a.max_auth_windows == 0 {
                return Err(ProxyError::Config(
                    "anomaly.max_auth_windows must be >= 1".to_string(),
                ));
            }
            if !(a.spike_z_threshold.is_finite() && a.spike_z_threshold > 0.0) {
                return Err(ProxyError::Config(
                    "anomaly.spike_z_threshold must be a finite value > 0".to_string(),
                ));
            }
            if a.auth_critical_count == 0 {
                // A 0 critical threshold fires Critical on the very first failed
                // auth (count starts at 1 >= 0), turning every login typo into a
                // critical alert. Require at least 1.
                return Err(ProxyError::Config(
                    "anomaly.auth_critical_count must be >= 1".to_string(),
                ));
            }
            if a.auth_warning_count > a.auth_critical_count {
                return Err(ProxyError::Config(format!(
                    "anomaly.auth_warning_count ({}) must be <= anomaly.auth_critical_count ({})",
                    a.auth_warning_count, a.auth_critical_count
                )));
            }
        }

        // H-06 gateway policy: `query_timeout_ms` feeds an `Instant + Duration`
        // backend-execution deadline in each gateway's `BackendConfig`, and
        // `max_concurrent_requests` sizes a `tokio::sync::Semaphore` — zero
        // would mean "every request times out instantly" / "no request is ever
        // admitted" respectively, so both are rejected unconditionally
        // (parsed on every build regardless of whether the gateway is
        // enabled, exactly like the anomaly/analytics tunables above).
        {
            let checks: [(&str, u64); 6] = [
                (
                    "graphql_gateway.query_timeout_ms",
                    self.graphql_gateway.query_timeout_ms,
                ),
                (
                    "graphql_gateway.max_concurrent_requests",
                    self.graphql_gateway.max_concurrent_requests as u64,
                ),
                ("mcp.query_timeout_ms", self.mcp.query_timeout_ms),
                (
                    "mcp.max_concurrent_requests",
                    self.mcp.max_concurrent_requests as u64,
                ),
                (
                    "http_gateway.query_timeout_ms",
                    self.http_gateway.query_timeout_ms,
                ),
                (
                    "http_gateway.max_concurrent_requests",
                    self.http_gateway.max_concurrent_requests as u64,
                ),
            ];
            for (name, value) in checks {
                if value == 0 {
                    return Err(ProxyError::Config(format!("{name} must be >= 1")));
                }
            }
        }

        // `[mcp]` result caps: they bound what one tool call buffers, so zero
        // would truncate every result and an unbounded value would defeat the
        // cap. Checked on every build, like the gateway tunables above.
        if !(1..=MCP_MAX_RESULT_ROWS_CEILING).contains(&self.mcp.max_result_rows) {
            return Err(ProxyError::Config(format!(
                "mcp.max_result_rows must be between 1 and {MCP_MAX_RESULT_ROWS_CEILING} (got {})",
                self.mcp.max_result_rows
            )));
        }
        if !(1..=MCP_MAX_RESULT_BYTES_CEILING).contains(&self.mcp.max_result_bytes) {
            return Err(ProxyError::Config(format!(
                "mcp.max_result_bytes must be between 1 and {MCP_MAX_RESULT_BYTES_CEILING} (got {})",
                self.mcp.max_result_bytes
            )));
        }
        // The same result caps for the HTTP /sql and GraphQL gateways, which
        // refuse (not truncate) a result past them.
        for (section, rows, bytes) in [
            (
                "http_gateway",
                self.http_gateway.max_result_rows,
                self.http_gateway.max_result_bytes,
            ),
            (
                "graphql_gateway",
                self.graphql_gateway.max_result_rows,
                self.graphql_gateway.max_result_bytes,
            ),
        ] {
            if !(1..=MCP_MAX_RESULT_ROWS_CEILING).contains(&rows) {
                return Err(ProxyError::Config(format!(
                    "{section}.max_result_rows must be between 1 and {MCP_MAX_RESULT_ROWS_CEILING} (got {rows})"
                )));
            }
            if !(1..=MCP_MAX_RESULT_BYTES_CEILING).contains(&bytes) {
                return Err(ProxyError::Config(format!(
                    "{section}.max_result_bytes must be between 1 and {MCP_MAX_RESULT_BYTES_CEILING} (got {bytes})"
                )));
            }
        }
        self.mcp.validate_principals()?;
        self.mcp.validate_tool_cache()?;
        self.mcp.validate_memory()?;
        // Memory is per principal, and the shared principal `default` (the
        // `auth_token` holders, or every caller with no token) is refused,
        // so the tools need a `[[mcp.principals]]` entry to be usable.
        if self.mcp.memory_on() && self.mcp.principals.is_empty() && !self.mcp.use_proxy_auth {
            return Err(ProxyError::Config(
                "[mcp] memory_enabled = true needs at least one [[mcp.principals]] entry (or use_proxy_auth = true): \
                 memory belongs to a principal, and the memory tools refuse the shared \
                 principal \"default\" (the auth_token holders, or every caller when no token \
                 is configured)"
                    .to_string(),
            ));
        }
        // The `query` and `explain` tools run as `backend_user`: when the
        // memory statements do too, that role can read every owner's rows
        // through them, so per-owner isolation rests on the lexical guard
        // alone. Refused under strict_config (the daemon warns otherwise).
        if self.strict_config && self.mcp.memory_on() && self.mcp.memory_shares_query_role() {
            return Err(ProxyError::Config(format!(
                "strict_config: [mcp] memory_enabled = true and the memory statements run as \
                 backend_user {:?}, the role the query and explain tools use, which can then \
                 read every principal's memory rows; set memory_backend_user to a role that \
                 alone holds privileges on {}, or set strict_config = false to accept it",
                self.mcp.backend_user, self.mcp.memory_table
            )));
        }
        // The tool cache is retired by the writes the proxy sees. Writes to a
        // backend no path of this proxy reaches are seen only by a logical
        // source, so without one such a cache is stale up to its TTL:
        // refused under strict_config (the daemon warns otherwise).
        if self.strict_config && self.mcp.tool_cache_on() && !self.mcp_tool_cache_sees_writes() {
            return Err(ProxyError::Config(format!(
                "strict_config: [mcp] tool_cache_enabled = true, but the MCP backend {}:{} is \
                 neither a [[nodes]] address nor this proxy's listen_address and [cache] \
                 invalidation_source is not \"logical\" (with [cache] enabled): writes to it \
                 that bypass this proxy would be served stale for up to tool_cache_ttl_secs \
                 ({} s); point [mcp] backend_host/backend_port at a node or the proxy, use the \
                 logical source, or set strict_config = false to accept it",
                self.mcp.backend_host, self.mcp.backend_port, self.mcp.tool_cache_ttl_secs
            )));
        }

        let server_tls_enabled = self.tls.as_ref().is_some_and(|t| t.enabled);
        for (section, enabled, use_proxy_tls) in [
            (
                "http_gateway",
                self.http_gateway.enabled,
                self.http_gateway.use_proxy_tls,
            ),
            (
                "graphql_gateway",
                self.graphql_gateway.enabled,
                self.graphql_gateway.use_proxy_tls,
            ),
            ("mcp", self.mcp.enabled, self.mcp.use_proxy_tls),
        ] {
            if enabled && use_proxy_tls && !server_tls_enabled {
                return Err(ProxyError::Config(format!(
                    "[{section}] use_proxy_tls = true requires [tls] enabled = true"
                )));
            }
        }

        Ok(())
    }

    /// `[pool]` and `[pool_mode]` (W02): bounds that a zero or an overflow
    /// would break, the floor against the caps, the prepared-statement mode
    /// against the pooling mode, and the keys session pooling never reads.
    fn validate_pool(&self) -> Result<()> {
        let p = &self.pool;
        let m = &self.pool_mode;
        // The connect timeout and the 53300 retry bound of every dial: 0
        // timed every dial out at once and demoted the node in-band.
        if p.acquire_timeout_secs == 0 {
            tracing::warn!(
                "pool.acquire_timeout_secs = 0 would time every dial out at once: the default \
                 ({DEFAULT_POOL_ACQUIRE_TIMEOUT_SECS} s) applies"
            );
        }
        for (key, secs) in [
            ("pool.idle_timeout_secs", p.idle_timeout_secs),
            ("pool.max_lifetime_secs", p.max_lifetime_secs),
            ("pool.acquire_timeout_secs", p.acquire_timeout_secs),
            ("pool_mode.idle_timeout_secs", m.idle_timeout_secs),
            ("pool_mode.max_lifetime_secs", m.max_lifetime_secs),
            ("pool_mode.acquire_timeout_secs", m.acquire_timeout_secs),
        ] {
            if secs > MAX_LIMIT_SECS {
                tracing::warn!("{key} ({secs}) is capped at {MAX_LIMIT_SECS} seconds (1 year)");
            }
        }
        if p.max_connections > 0 && p.max_connections < p.min_connections {
            tracing::warn!(
                "pool.min_connections ({}) is above pool.max_connections ({}): each node keeps \
                 at most its cap open",
                p.min_connections,
                p.max_connections
            );
        }
        if let Some(node) = self.nodes.iter().find(|n| {
            let cap = self.node_connection_cap(n);
            cap > 0 && cap < p.min_connections
        }) {
            tracing::warn!(
                "node {} is capped at {} connections ([[nodes]] max_connections), below \
                 pool.min_connections ({}): it keeps at most its cap open",
                node.address(),
                node.max_connections,
                p.min_connections
            );
        }
        // The pool parks at least one connection per identity whatever
        // max_pool_size says.
        if m.min_idle > m.max_pool_size.max(1) {
            tracing::warn!(
                "pool_mode.min_idle ({}) is above pool_mode.max_pool_size ({}): each identity \
                 keeps at most max_pool_size parked",
                m.min_idle,
                m.max_pool_size
            );
        }
        let mut override_names = std::collections::HashSet::with_capacity(m.overrides.len());
        for (idx, rule) in m.overrides.iter().enumerate() {
            if rule.name.trim().is_empty() {
                return Err(ProxyError::Config(format!(
                    "pool_mode.overrides[{idx}].name must not be empty"
                )));
            }
            if !override_names.insert(rule.name.as_str()) {
                return Err(ProxyError::Config(format!(
                    "pool_mode.overrides: duplicate rule name {:?}",
                    rule.name
                )));
            }
            if rule.database.is_none() && rule.user.is_none() && rule.tenant.is_none() {
                return Err(ProxyError::Config(format!(
                    "pool_mode.overrides[{:?}]: must specify at least one matcher (database, user, or tenant)",
                    rule.name
                )));
            }
            for (field, val) in [
                ("database", rule.database.as_deref()),
                ("user", rule.user.as_deref()),
                ("tenant", rule.tenant.as_deref()),
            ] {
                if let Some(v) = val {
                    if v.is_empty() || v.contains('\0') {
                        return Err(ProxyError::Config(format!(
                            "pool_mode.overrides[{:?}].{field} must be non-empty and contain no NUL bytes",
                            rule.name
                        )));
                    }
                }
            }
            if rule.reset_on_owner_change.is_none() && rule.skip_clean_reset.is_none() {
                return Err(ProxyError::Config(format!(
                    "pool_mode.overrides[{:?}]: must set reset_on_owner_change and/or skip_clean_reset",
                    rule.name
                )));
            }
        }
        let inert = self.pooled_only_keys_set();
        if !inert.is_empty() {
            let msg = format!(
                "{} only act in transaction or statement pooling ([pool_mode] mode = \
                 \"transaction\" or \"statement\"): with mode = \"session\" they have no effect",
                inert.join(", ")
            );
            // A warning even under `strict_config`: 3.0 accepted these keys
            // (they were not read in any mode), so refusing them now would
            // stop configurations that start today.
            tracing::warn!("{msg}");
        }
        let lb = &self.load_balancer;
        for (key, value) in [
            (
                "load_balancer.latency_readmit_ratio",
                lb.latency_readmit_ratio,
            ),
            ("load_balancer.latency_smoothing", lb.latency_smoothing),
        ] {
            if !(value > 0.0 && value <= 1.0) {
                return Err(ProxyError::Config(format!(
                    "{key} must be in (0, 1], got {value}"
                )));
            }
        }
        Ok(())
    }

    /// Whether the writes that reach the MCP gateway's backend are seen by
    /// this proxy, so its tool cache is retired by them (C-02): the backend
    /// is a `[[nodes]]` address (every write through the proxy reaches it),
    /// this proxy's own listener (every MCP statement then runs through the
    /// relay; a wildcard listener counts for a loopback backend on its
    /// port), or `[cache]` runs the logical source.
    pub fn mcp_tool_cache_sees_writes(&self) -> bool {
        self.gateway_backend_writes_seen(&self.mcp.backend_host, self.mcp.backend_port)
    }

    /// Whether writes to the HTTP gateway's backend are visible to its SQL
    /// result cache through proxy routing or logical invalidation (C-02).
    pub fn http_gateway_cache_sees_writes(&self) -> bool {
        self.gateway_backend_writes_seen(
            &self.http_gateway.backend_host,
            self.http_gateway.backend_port,
        )
    }

    /// Whether writes to the GraphQL gateway's backend are visible to its
    /// result cache through proxy routing or logical invalidation (C-02).
    pub fn graphql_gateway_cache_sees_writes(&self) -> bool {
        self.gateway_backend_writes_seen(
            &self.graphql_gateway.backend_host,
            self.graphql_gateway.backend_port,
        )
    }

    /// Configured outbound backend TLS mode (`[tls] backend_tls_mode`, default
    /// `Disable`).
    pub fn backend_tls_mode(&self) -> crate::backend::TlsMode {
        self.tls
            .as_ref()
            .map(|t| t.backend_tls_mode.to_tls_mode())
            .unwrap_or(crate::backend::TlsMode::Disable)
    }

    /// Configured outbound backend CA bundle path (`[tls] backend_ca_path`,
    /// falling back to `[tls] ca_path` when `backend_tls_mode` is enabled).
    pub fn backend_ca_path(&self) -> Option<&str> {
        let tls = self.tls.as_ref()?;
        tls.backend_ca_path.as_deref().or_else(|| {
            (tls.backend_tls_mode != BackendTlsMode::Disable)
                .then_some(tls.ca_path.as_deref())
                .flatten()
        })
    }

    /// Optional explicit TLS SNI hostname configured on the node matching `node_addr`
    /// (`host:port` or node name).
    pub fn node_tls_sni(&self, node_addr: &str) -> Option<&str> {
        self.nodes
            .iter()
            .find(|n| n.address() == node_addr || n.name.as_deref() == Some(node_addr))
            .and_then(|n| n.tls_sni.as_deref())
            .map(str::trim)
            .filter(|s| !s.is_empty())
    }

    /// Whether this topology permits multiple concurrent writable nodes
    /// (CockroachDB, YugabyteDB, Citus coordinators, Aurora Limitless routers).
    pub fn is_multi_writer(&self) -> bool {
        self.topology.multi_writer || self.nodes.iter().any(|n| n.multi_writer)
    }

    /// Strategy used when selecting among multiple writers. Falls back to
    /// `load_balancer.read_strategy` when `write_strategy` is unset.
    pub fn effective_write_strategy(&self) -> Strategy {
        self.load_balancer
            .write_strategy
            .unwrap_or(self.load_balancer.read_strategy)
    }

    fn gateway_backend_writes_seen(&self, backend_host: &str, port: u16) -> bool {
        if self.cache.enabled && self.cache.invalidation_source == CacheInvalidationSource::Logical
        {
            return true;
        }
        let host = backend_host.trim_start_matches('[').trim_end_matches(']');
        let same_host = |a: &str| {
            a.trim_start_matches('[')
                .trim_end_matches(']')
                .eq_ignore_ascii_case(host)
        };
        self.nodes
            .iter()
            .any(|n| n.port == port && same_host(&n.host))
            || self.is_own_listener(backend_host, port)
    }

    /// Whether a gateway's backend address is this proxy's own listener, so
    /// that its statements run through the relay like those of any client. A
    /// wildcard listener counts for a loopback backend on its port.
    fn is_own_listener(&self, backend_host: &str, port: u16) -> bool {
        let host = backend_host.trim_start_matches('[').trim_end_matches(']');
        let Some((listen_host, listen_port)) = self.listen_address.rsplit_once(':') else {
            return false;
        };
        if listen_port.parse::<u16>().ok() != Some(port) {
            return false;
        }
        let listen_host = listen_host.trim_start_matches('[').trim_end_matches(']');
        let loopback =
            matches!(host, "127.0.0.1" | "::1") || host.eq_ignore_ascii_case("localhost");
        listen_host.eq_ignore_ascii_case(host)
            || (matches!(listen_host, "0.0.0.0" | "::" | "") && loopback)
    }

    /// The enabled gateways whose requests no plugin sees. Plugin hooks run
    /// for PostgreSQL-wire sessions only, and a gateway opens its own backend
    /// connections unless its backend is this proxy's listener.
    pub(crate) fn gateways_without_plugins(&self) -> Vec<&'static str> {
        let (http, graphql, mcp) = (&self.http_gateway, &self.graphql_gateway, &self.mcp);
        [
            (
                "[http_gateway]",
                http.enabled && !self.is_own_listener(&http.backend_host, http.backend_port),
            ),
            (
                "[graphql_gateway]",
                graphql.enabled
                    && !self.is_own_listener(&graphql.backend_host, graphql.backend_port),
            ),
            (
                "[mcp]",
                mcp.enabled && !self.is_own_listener(&mcp.backend_host, mcp.backend_port),
            ),
        ]
        .into_iter()
        .filter_map(|(section, skipped)| (self.plugins.enabled && skipped).then_some(section))
        .collect()
    }

    fn validate_schema_routing(&self) -> Result<()> {
        let s = &self.schema_routing;
        for (name, value) in [
            ("discovery_max_tables", s.discovery_max_tables as u64),
            ("discovery_timeout_ms", s.discovery_timeout_ms),
            ("refresh_interval_secs", s.refresh_interval_secs),
        ] {
            if value == 0 {
                return Err(ProxyError::Config(format!(
                    "schema_routing.{name} must be >= 1"
                )));
            }
        }
        if s.discovery_password.is_some() && s.discovery_user.is_none() {
            return Err(ProxyError::Config(
                "schema_routing.discovery_password is set without discovery_user (it is that \
                 role's password; unset, discovery uses [health] user and password)"
                    .to_string(),
            ));
        }
        if let Some(bad) = s
            .discovery_schemas
            .iter()
            .find(|schema| schema.trim().is_empty())
        {
            return Err(ProxyError::Config(format!(
                "schema_routing.discovery_schemas: {bad:?} is not a schema name"
            )));
        }
        if !s.enabled {
            return Ok(());
        }
        let mut seen = std::collections::HashSet::new();
        for table in &s.tables {
            let name = table.name.trim();
            if name.is_empty() {
                return Err(ProxyError::Config(
                    "schema_routing.tables: an entry has no name".to_string(),
                ));
            }
            if !seen.insert(name.to_ascii_lowercase()) {
                return Err(ProxyError::Config(format!(
                    "schema_routing.tables: {name:?} is listed twice"
                )));
            }
            if schema_workload_class(&table.workload).is_none() {
                return Err(ProxyError::Config(format!(
                    "schema_routing.tables ({name}): workload {:?} is not one of oltp, olap, \
                     htap, vector, mixed",
                    table.workload
                )));
            }
            let node = table.preferred_node.as_str();
            if !node.is_empty() && !self.nodes.iter().any(|n| n.is_named(node)) {
                return Err(ProxyError::Config(format!(
                    "schema_routing.tables ({name}): preferred_node {node:?} is not a configured \
                     node (give a [[nodes]] name or host:port)"
                )));
            }
        }
        for rule in &s.rules {
            let target = rule.target.trim();
            if target.is_empty() {
                return Err(ProxyError::Config(
                    "schema_routing.rules: an entry has no target".to_string(),
                ));
            }
            let has_pattern = rule.pattern.as_deref().is_some_and(|p| !p.is_empty());
            let has_table = rule.table.as_deref().is_some_and(|t| !t.trim().is_empty());
            let has_workload = rule
                .workload
                .as_deref()
                .is_some_and(|w| !w.trim().is_empty());
            if !has_pattern && !has_table && !has_workload {
                return Err(ProxyError::Config(
                    "schema_routing.rules: each rule must set pattern, table, or workload"
                        .to_string(),
                ));
            }
            if let Some(pat) = rule.pattern.as_deref().filter(|p| !p.is_empty()) {
                if let Err(e) = regex::Regex::new(pat) {
                    return Err(ProxyError::Config(format!(
                        "schema_routing.rules: invalid regex {pat:?}: {e}"
                    )));
                }
            }
            if let Some(w) = rule.workload.as_deref().filter(|w| !w.trim().is_empty()) {
                if schema_workload_class(w).is_none() {
                    return Err(ProxyError::Config(format!(
                        "schema_routing.rules: workload {w:?} is not one of oltp, olap, htap, \
                         vector, mixed"
                    )));
                }
            }
            let builtin_target = matches!(
                target.to_ascii_lowercase().as_str(),
                "analytics" | "vector" | "primary" | "read"
            );
            let tag_target = target.strip_prefix("tag:").is_some_and(valid_node_tag);
            if !builtin_target && !tag_target && !self.nodes.iter().any(|n| n.is_named(target)) {
                return Err(ProxyError::Config(format!(
                    "schema_routing.rules: target {target:?} is not a configured node, built-in \
                     target (analytics, vector, primary, read), or tag:<tag>"
                )));
            }
        }
        Ok(())
    }

    fn validate_graphql_gateway(&self) -> Result<()> {
        let g = &self.graphql_gateway;
        if g.cache_ttl_secs == 0 {
            return Err(ProxyError::Config(
                "graphql_gateway.cache_ttl_secs must be >= 1".to_string(),
            ));
        }
        if !g.enabled {
            return Ok(());
        }
        for table in &g.tables {
            if table.name.trim().is_empty() {
                return Err(ProxyError::Config(
                    "graphql_gateway.tables: an entry has no name".to_string(),
                ));
            }
            if table.columns.is_empty() && !(g.introspect && g.expose_all_columns) {
                return Err(ProxyError::Config(format!(
                    "graphql_gateway.tables ({}): no columns listed; list the columns the type \
                     exposes, or set introspect = true and expose_all_columns = true to expose \
                     every column of the table",
                    table.name
                )));
            }
        }
        Ok(())
    }

    /// Get primary node
    pub fn primary_node(&self) -> Option<&NodeConfig> {
        self.nodes
            .iter()
            .find(|n| n.role == NodeRole::Primary && n.enabled)
    }

    /// Canonical SHA-256 fingerprint of this config for fleet drift detection
    /// (`GET /config`, `GET /api/fleet/status`, `heliosdb-proxy cluster drift`).
    /// Normalizes per-instance bind addresses, fleet node identity/peer list,
    /// and secret material so healthy identical fleet peers compute the same
    /// hash without leaking secrets.
    pub fn canonical_sha256(&self) -> String {
        use sha2::{Digest, Sha256};

        let mut norm = self.clone();
        norm.listen_address.clear();
        norm.admin_address.clear();
        norm.admin_token = None;
        norm.fleet.node_id = None;
        norm.fleet.peers.clear();
        norm.fleet.secret = None;
        norm.fleet.secret_file = None;
        norm.lag_routing.causal_token_secret = None;
        norm.health.password = None;
        norm.topology.password = None;
        norm.admin.db_vitals.password = None;
        let encoded = toml::to_string(&norm).unwrap_or_default();
        let digest = Sha256::digest(encoded.as_bytes());
        let mut out = String::with_capacity(64);
        const HEX: &[u8; 16] = b"0123456789abcdef";
        for &b in &digest {
            out.push(HEX[(b >> 4) as usize] as char);
            out.push(HEX[(b & 0xf) as usize] as char);
        }
        out
    }

    /// Get standby nodes
    pub fn standby_nodes(&self) -> Vec<&NodeConfig> {
        self.nodes
            .iter()
            .filter(|n| n.role == NodeRole::Standby && n.enabled)
            .collect()
    }

    /// Get all enabled nodes
    pub fn enabled_nodes(&self) -> Vec<&NodeConfig> {
        self.nodes.iter().filter(|n| n.enabled).collect()
    }
}

/// Which legacy `FunctionCall` messages (the fastpath interface: libpq
/// `PQfn` and the `lo_*` client functions, JDBC `LargeObject`, `pg_dump` of
/// large objects) the proxy forwards. A forwarded call is a request like any
/// other for the tenant's active-query cap, the rate limiter and the circuit
/// breaker, and always runs on the primary. It carries a function OID and
/// binary arguments, no SQL: plugins, rewrite rules, tenant row filters,
/// anomaly detection and query analytics never see it, and a transaction
/// that contains one is never replayed after a failover.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "kebab-case")]
pub enum FunctionCallMode {
    /// Forward PostgreSQL's built-in large-object functions (`lo_open`,
    /// `lo_close`, `loread`, `lowrite`, `lo_lseek`, `lo_lseek64`, `lo_tell`,
    /// `lo_tell64`, `lo_creat`, `lo_create`, `lo_unlink`, `lo_truncate`,
    /// `lo_truncate64`, by their fixed catalog OIDs) and refuse every other
    /// function with `0A000`. They change no setting, take no session lock
    /// and touch no user table.
    #[default]
    LargeObjects,
    /// Forward every function OID. The proxy cannot know what such a call
    /// does: each one retires every cached result, keeps the session's reads
    /// on the primary and its backend connection out of the clean-reset
    /// shortcut, and, under a tenant active-query cap, counts as holding a
    /// session-level lock (the session keeps its permit and its connection).
    Any,
    /// Refuse every `FunctionCall` with `0A000`.
    Refuse,
}

/// TR (Transaction Replay) mode — what the proxy does for a client session
/// whose backend connection fails (write error/timeout, read error, EOF,
/// reset) while a request is in flight or before the next request can be
/// delivered. See `ProxyServer::tr_decide` for the exact decision table.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
#[derive(Default)]
pub enum TrMode {
    /// No in-session failover: the client receives one `ErrorResponse`
    /// (SQLSTATE 57P01 naming the failed node) plus `ReadyForQuery`, then the
    /// connection is closed.
    None,
    /// Keep the client connection alive across the fault: wait for a healthy
    /// primary (`write_timeout_secs`), reconnect, replay the session's
    /// tracked `SET`/`RESET` statements (named prepared statements are
    /// re-prepared lazily). A statement that provably never reached the old
    /// backend and was issued outside an explicit transaction is re-executed
    /// transparently; anything else surfaces as ONE error (57P01 when not
    /// delivered inside a transaction, 08007 `transaction_resolution_unknown`
    /// when the outcome is unknown) and the transaction is aborted.
    #[default]
    Session,
    /// `Session`, plus: a read (SELECT/SHOW/... — never a write) whose outcome
    /// is unknown is re-executed transparently when the session is not inside
    /// a transaction that has executed writes (a read-only transaction is
    /// replayed from its BEGIN first).
    Select,
    /// `Select`, plus: an UNCOMMITTED explicit transaction is replayed from its
    /// BEGIN on the new primary (responses discarded — the client already saw
    /// them) and the in-flight statement is then re-executed. A COMMIT whose
    /// outcome is unknown is never retried (08007). Opt-in: blind replay is
    /// only correct for deterministic statements (`now()`, `random()`,
    /// `RETURNING` serials may differ on the second run).
    Transaction,
}

/// Connection pool configuration (`[pool]`): the per-node bounds and the
/// connection-level timeouts of the data path.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct PoolConfig {
    /// Backend connections (in use and parked) the proxy keeps open to each
    /// node at least, in transaction / statement pooling: the idle reaper
    /// opens the missing ones with the identity the node served most
    /// recently. Needs a credential the proxy holds (`[auth] mode = "scram"`
    /// with a plaintext `auth_file` entry) or a trust backend. `0` = none.
    pub min_connections: usize,
    /// Most backend connections (in use and parked) the proxy keeps open to
    /// each node; a `[[nodes]] max_connections` overrides it for its node.
    /// `0` = unlimited.
    pub max_connections: usize,
    /// Idle timeout (seconds) of a parked connection; with `[pool_mode]
    /// idle_timeout_secs` also set, the smaller one applies. `0` = off.
    pub idle_timeout_secs: u64,
    /// Lifetime (seconds) of a pooled connection; with `[pool_mode]
    /// max_lifetime_secs` also set, the smaller one applies. `0` = off.
    pub max_lifetime_secs: u64,
    /// TCP connect timeout (seconds) of a backend connection, and how long a
    /// connection the backend refuses with 53300 keeps being retried.
    pub acquire_timeout_secs: u64,
    /// Probe a parked connection for liveness when it is handed out
    /// (one non-blocking read). `false` skips the probe; a connection that
    /// then turns out closed when its first request is sent is replaced by a
    /// fresh one once, with no node fault recorded.
    pub test_on_acquire: bool,
    /// PostgreSQL wire protocol version spoken on outbound backend dials:
    /// `"3.0"` (default, universally compatible with PG 14-18, CockroachDB,
    /// YugabyteDB, Citus, Aurora, Neon, HeliosDB) or `"3.2"` (PG 18+ with
    /// variable-length cancel keys and `_pq_.*` negotiation; falls back to
    /// `"3.0"` if a backend rejects `3.2` with `0A000` or negotiates down via `'v'`).
    #[serde(default = "default_backend_protocol_version")]
    pub backend_protocol_version: String,
    /// Forward internal `hdb_*` `ParameterStatus` (`'S'`) frames (shard epoch,
    /// shard ID, routing metadata) to downstream PostgreSQL clients. Default
    /// `false` strips `hdb_*` frames at the client boundary so standard drivers
    /// never see non-standard GUCs while the proxy still tracks node state.
    #[serde(default)]
    pub forward_hdb_params: bool,
}

fn default_backend_protocol_version() -> String {
    "3.0".to_string()
}

impl Default for PoolConfig {
    fn default() -> Self {
        Self {
            min_connections: DEFAULT_POOL_MIN_CONNECTIONS,
            max_connections: DEFAULT_POOL_MAX_CONNECTIONS,
            idle_timeout_secs: DEFAULT_POOL_IDLE_TIMEOUT_SECS,
            max_lifetime_secs: DEFAULT_POOL_MAX_LIFETIME_SECS,
            acquire_timeout_secs: DEFAULT_POOL_ACQUIRE_TIMEOUT_SECS,
            test_on_acquire: DEFAULT_POOL_TEST_ON_ACQUIRE,
            backend_protocol_version: default_backend_protocol_version(),
            forward_hdb_params: false,
        }
    }
}

impl PoolConfig {
    /// Wire protocol version integer corresponding to `backend_protocol_version`.
    pub fn backend_protocol_version_code(&self) -> u32 {
        match self.backend_protocol_version.trim() {
            "3.2" => crate::protocol::PG_PROTOCOL_V3_2,
            _ => crate::protocol::PG_PROTOCOL_V3_0,
        }
    }
    /// Get idle timeout as Duration
    pub fn idle_timeout(&self) -> Duration {
        Duration::from_secs(self.idle_timeout_secs)
    }

    /// Get max lifetime as Duration
    pub fn max_lifetime(&self) -> Duration {
        Duration::from_secs(self.max_lifetime_secs)
    }

    /// Get acquire timeout as Duration
    pub fn acquire_timeout(&self) -> Duration {
        // 0 timed every dial out at once (before 3.1 it was accepted): it
        // means the default; values beyond a year are capped at a year.
        Duration::from_secs(match self.acquire_timeout_secs {
            0 => DEFAULT_POOL_ACQUIRE_TIMEOUT_SECS,
            secs => secs.min(MAX_LIMIT_SECS),
        })
    }
}

/// Load balancer configuration
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct LoadBalancerConfig {
    /// Routing strategy for read queries
    pub read_strategy: Strategy,
    /// Optional routing strategy for writes when `[topology] multi_writer = true`
    /// or `[[nodes]]` declares multiple writers (`role = "multi_writer" | "coordinator" | "router"`).
    /// Defaults to `read_strategy` when unset.
    pub write_strategy: Option<Strategy>,
    /// Enable read/write splitting: writes go to the primary and, per
    /// `standby_reads`, standby-safe reads to standbys. `false` keeps every
    /// statement on the session's node.
    pub read_write_split: bool,
    /// Which standbys serve offloaded reads (with `read_write_split`).
    pub standby_reads: StandbyReads,
    /// Read-your-writes for offloaded reads: for this many milliseconds after
    /// a session's write (or `SET`, or transaction end) its reads stay on the
    /// primary, so it reads back what it just wrote despite replica lag.
    /// `0` disables. Default 1000.
    pub read_your_writes_ms: u64,
    /// A standby or read replica whose smoothed health-probe latency is above
    /// this many milliseconds serves no offloaded reads (they go to the other
    /// standbys, else the primary) until it drops below
    /// `latency_readmit_ratio` of it. A node not probed yet counts as
    /// eligible. `0` = off.
    pub latency_threshold_ms: u64,
    /// The fraction of `latency_threshold_ms` a held-out node's smoothed
    /// latency must drop below to serve reads again, so a node near the
    /// threshold does not flap. In (0, 1].
    pub latency_readmit_ratio: f64,
    /// Weight of the newest health probe in a node's smoothed latency
    /// (exponential moving average): `1` uses the last probe alone. In
    /// (0, 1].
    pub latency_smoothing: f64,
}

impl Default for LoadBalancerConfig {
    fn default() -> Self {
        Self {
            read_strategy: Strategy::RoundRobin,
            write_strategy: None,
            read_write_split: true,
            standby_reads: StandbyReads::default(),
            read_your_writes_ms: 1000,
            latency_threshold_ms: DEFAULT_LATENCY_THRESHOLD_MS,
            latency_readmit_ratio: DEFAULT_LATENCY_READMIT_RATIO,
            latency_smoothing: DEFAULT_LATENCY_SMOOTHING,
        }
    }
}

impl LoadBalancerConfig {
    /// Whether reads may leave the primary at all.
    pub fn offloads_reads(&self) -> bool {
        self.read_write_split && self.standby_reads != StandbyReads::Primary
    }

    /// The latency gate's next state for a node: `excluded` is whether it is
    /// held out of reads now, `smoothed_ms` its smoothed probe latency
    /// (`None`: never probed). A node goes out above `latency_threshold_ms`
    /// and comes back below `latency_readmit_ratio` of it; with the
    /// threshold at 0 every node is eligible.
    pub fn latency_excludes(&self, excluded: bool, smoothed_ms: Option<f64>) -> bool {
        let Some(latency) = smoothed_ms else {
            return false;
        };
        if self.latency_threshold_ms == 0 {
            return false;
        }
        let threshold = self.latency_threshold_ms as f64;
        if excluded {
            latency >= threshold * self.latency_readmit_ratio
        } else {
            latency > threshold
        }
    }

    /// Fold one probe latency into the smoothed latency (`None`: the first
    /// probe).
    pub fn smooth_latency(&self, smoothed_ms: Option<f64>, sample_ms: f64) -> f64 {
        match smoothed_ms {
            None => sample_ms,
            Some(prev) => prev + self.latency_smoothing * (sample_ms - prev),
        }
    }
}

/// `[load_balancer] standby_reads`: where reads outside a transaction run
/// when `read_write_split` is on. Only statements the proxy can prove are
/// side-effect-free reads leave the primary; see docs/configuration.md.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum StandbyReads {
    /// Any healthy standby or read replica, synchronous or asynchronous. A
    /// read may lag the primary; `[lag_routing]` bounds the lag and adds
    /// read-your-writes.
    #[default]
    Async,
    /// Only synchronous standbys: `[[nodes]] synchronous = true`, or Patroni's
    /// `sync_standby` member with `[topology] provider = "patroni"`. With no
    /// such standby, reads stay on the primary.
    Sync,
    /// Reads stay on the primary.
    Primary,
}

/// Load balancing strategy
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Strategy {
    /// Round-robin across nodes
    RoundRobin,
    /// Weighted round-robin
    WeightedRoundRobin,
    /// Route to least loaded node
    LeastConnections,
    /// Route to lowest latency node
    LatencyBased,
    /// Random selection
    Random,
    /// Power-of-two-choices: sample two eligible nodes and pick the one with
    /// fewer attached sessions, breaking ties on measured latency (H-03).
    /// Cheaper and more herd-resistant than global least-connections.
    PowerOfTwo,
}

/// Health check configuration
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct HealthConfig {
    /// Check interval (seconds)
    pub check_interval_secs: u64,
    /// Check timeout (seconds)
    pub check_timeout_secs: u64,
    /// Failures before marking unhealthy
    pub failure_threshold: u32,
    /// Successes before marking healthy
    pub success_threshold: u32,
    /// Health check query
    pub check_query: String,
    /// Optional credentials for the daemon's health/lag probes. When unset the
    /// daemon uses a credential-less protocol probe (SSLRequest) and
    /// `check_query`/lag measurement are not available; when set it connects
    /// and runs `check_query` (H-03) and, for standbys, the WAL-position lag
    /// probes (H-04).
    #[serde(default)]
    pub user: Option<String>,
    #[serde(default)]
    pub password: Option<String>,
    #[serde(default)]
    pub database: Option<String>,
}

impl Default for HealthConfig {
    fn default() -> Self {
        Self {
            check_interval_secs: 5,
            check_timeout_secs: 3,
            failure_threshold: 3,
            success_threshold: 2,
            check_query: "SELECT 1".to_string(),
            user: None,
            password: None,
            database: None,
        }
    }
}

impl HealthConfig {
    /// Get check interval as Duration
    pub fn check_interval(&self) -> Duration {
        Duration::from_secs(self.check_interval_secs)
    }

    /// Get check timeout as Duration
    pub fn check_timeout(&self) -> Duration {
        Duration::from_secs(self.check_timeout_secs)
    }
}

/// Backend node configuration
#[derive(Debug, Clone, Serialize)]
pub struct NodeConfig {
    /// Node host
    pub host: String,
    /// Node port (PostgreSQL protocol)
    #[serde(default = "default_node_port")]
    pub port: u16,
    /// Node HTTP API port (for SQL API forwarding)
    /// Defaults to 8080 if not specified
    #[serde(default = "default_http_port")]
    pub http_port: u16,
    /// Node role
    pub role: NodeRole,
    /// Weight for load balancing
    #[serde(default = "default_node_weight")]
    pub weight: u32,
    /// Whether node is enabled
    #[serde(default = "default_node_enabled")]
    pub enabled: bool,
    /// Optional node name for logging
    pub name: Option<String>,
    /// Most backend connections this proxy keeps to the node at once (H-05),
    /// in use and parked idle alike; `0` (default) = unlimited. A full node
    /// first gives up one idle pooled connection, then waits up to `[limits]
    /// backend_slot_wait_ms`, then refuses with SQLSTATE 53300. Health and
    /// topology probes are not counted: leave the backend's
    /// `max_connections` some headroom above this for them and for admins.
    #[serde(default)]
    pub max_connections: usize,
    /// The standby replicates synchronously (it is in the primary's
    /// `synchronous_standby_names`). Only such standbys serve reads with
    /// `[load_balancer] standby_reads = "sync"`. Default `false`.
    #[serde(default)]
    pub synchronous: bool,
    /// Labels routing selects nodes by (`tags = ["vector", "analytics"]`),
    /// compared ASCII-case-insensitively. Each 1 to 63 bytes of `A-Z a-z 0-9
    /// _ . -`. Default none.
    #[serde(default)]
    pub tags: Vec<String>,
    /// Optional explicit TLS SNI hostname sent to this backend node when outbound
    /// backend TLS (`[tls] backend_tls_mode = "prefer" | "require"`) is active.
    /// Defaults to `host` when unset.
    #[serde(default)]
    pub tls_sni: Option<String>,
    /// Whether this writable node operates as part of a multi-writer cluster
    /// (set automatically for `role = "multi_writer" | "coordinator" | "router"`).
    #[serde(default)]
    pub multi_writer: bool,
    /// Optional failover promotion priority override (`[auto_promote]`):
    /// higher values are preferred among eligible standbys within `max_lag_bytes`.
    #[serde(default)]
    pub priority: Option<i32>,
    /// Lazily-computed `"host:port"` string, cached so the hot query path
    /// (looked up several times per read query — health, circuit-breaker,
    /// lag, and the winning node) doesn't `format!()` a fresh `String` on
    /// every call. Not part of the wire/config format.
    #[serde(skip)]
    addr_cache: OnceLock<String>,
}

#[derive(Debug, Clone, Copy, Deserialize)]
#[serde(rename_all = "lowercase")]
enum NodeRoleWire {
    Primary,
    Standby,
    #[serde(rename = "replica")]
    ReadReplica,
    #[serde(
        rename = "multi_writer",
        alias = "multi-writer",
        alias = "multiwriter",
        alias = "coordinator",
        alias = "router"
    )]
    MultiWriter,
}

#[derive(Deserialize)]
struct NodeConfigWire {
    host: String,
    #[serde(default = "default_node_port")]
    port: u16,
    #[serde(default = "default_http_port")]
    http_port: u16,
    role: NodeRoleWire,
    #[serde(default = "default_node_weight")]
    weight: u32,
    #[serde(default = "default_node_enabled")]
    enabled: bool,
    name: Option<String>,
    #[serde(default)]
    max_connections: usize,
    #[serde(default)]
    synchronous: bool,
    #[serde(default)]
    tags: Vec<String>,
    #[serde(default)]
    tls_sni: Option<String>,
    #[serde(default)]
    multi_writer: bool,
    #[serde(default)]
    priority: Option<i32>,
}

impl<'de> Deserialize<'de> for NodeConfig {
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let wire = NodeConfigWire::deserialize(deserializer)?;
        let (role, inferred_multi_writer) = match wire.role {
            NodeRoleWire::Primary => (NodeRole::Primary, false),
            NodeRoleWire::Standby => (NodeRole::Standby, false),
            NodeRoleWire::ReadReplica => (NodeRole::ReadReplica, false),
            NodeRoleWire::MultiWriter => (NodeRole::Primary, true),
        };
        Ok(Self {
            host: wire.host,
            port: wire.port,
            http_port: wire.http_port,
            role,
            weight: wire.weight,
            enabled: wire.enabled,
            name: wire.name,
            max_connections: wire.max_connections,
            synchronous: wire.synchronous,
            tags: wire.tags,
            tls_sni: wire.tls_sni,
            multi_writer: wire.multi_writer || inferred_multi_writer,
            priority: wire.priority,
            addr_cache: OnceLock::new(),
        })
    }
}

const MAX_NODE_TAG_BYTES: usize = 63;

/// Whether `tag` is a valid `[[nodes]] tags` entry (1..=63 bytes of
/// `A-Z a-z 0-9 _ . -`).
pub fn valid_node_tag(tag: &str) -> bool {
    (1..=MAX_NODE_TAG_BYTES).contains(&tag.len())
        && tag
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'.' | b'-'))
}

fn default_http_port() -> u16 {
    8080
}

fn default_node_port() -> u16 {
    5432
}

fn default_node_weight() -> u32 {
    100
}

fn default_node_enabled() -> bool {
    true
}

impl Default for NodeConfig {
    fn default() -> Self {
        Self {
            host: String::new(),
            port: 0,
            http_port: default_http_port(),
            role: NodeRole::Standby,
            weight: 0,
            enabled: false,
            name: None,
            max_connections: 0,
            synchronous: false,
            tags: Vec::new(),
            tls_sni: None,
            multi_writer: false,
            priority: None,
            addr_cache: OnceLock::new(),
        }
    }
}

impl NodeConfig {
    /// Construct with `host`/`port` and the rest defaulted. `addr_cache` is
    /// private (it backs `address()`'s allocation-free hot path), so this
    /// is the supported way to build a `NodeConfig` from outside this
    /// crate — set the remaining public fields (`role`, `weight`,
    /// `enabled`, `name`, `http_port`) afterwards.
    pub fn new(host: impl Into<String>, port: u16) -> Self {
        Self {
            host: host.into(),
            port,
            ..Default::default()
        }
    }

    /// Get address string (`"host:port"`), computed once and cached.
    pub fn address(&self) -> &str {
        self.addr_cache
            .get_or_init(|| format!("{}:{}", self.host, self.port))
    }

    /// Get display name
    pub fn display_name(&self) -> &str {
        self.name.as_deref().unwrap_or(&self.host)
    }

    /// Whether this node carries `tag` (ASCII-case-insensitive).
    pub fn has_tag(&self, tag: &str) -> bool {
        self.tags.iter().any(|t| t.eq_ignore_ascii_case(tag))
    }

    /// Whether `name` matches this node's `name` or `host:port` `address()`.
    pub fn is_named(&self, name: &str) -> bool {
        self.name.as_deref() == Some(name) || self.address() == name
    }
}

/// Node role
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum NodeRole {
    /// Primary node (accepts writes)
    Primary,
    /// Standby node (can be promoted)
    Standby,
    /// Read replica (read-only, cannot be promoted)
    #[serde(rename = "replica")]
    ReadReplica,
}

/// Outbound TLS policy for proxy-initiated backend connections (`[tls]
/// backend_tls_mode`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum BackendTlsMode {
    /// Plain TCP only (default).
    #[default]
    Disable,
    /// Attempt PostgreSQL `SSLRequest` TLS upgrade; fall back to plain TCP if
    /// the server refuses.
    Prefer,
    /// Require PostgreSQL `SSLRequest` TLS upgrade.
    Require,
}

impl BackendTlsMode {
    /// Convert to [`crate::backend::TlsMode`].
    pub fn to_tls_mode(self) -> crate::backend::TlsMode {
        match self {
            BackendTlsMode::Disable => crate::backend::TlsMode::Disable,
            BackendTlsMode::Prefer => crate::backend::TlsMode::Prefer,
            BackendTlsMode::Require => crate::backend::TlsMode::Require,
        }
    }
}

/// TLS configuration
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct TlsConfig {
    /// Enable TLS for client connections
    pub enabled: bool,
    /// Path to certificate file
    pub cert_path: String,
    /// Path to private key file
    pub key_path: String,
    /// Path to CA certificate (for client verification)
    pub ca_path: Option<String>,
    /// Require client certificates
    pub require_client_cert: bool,
    /// Outbound TLS mode for gateway/backend connections. Default `"disable"`.
    #[serde(default)]
    pub backend_tls_mode: BackendTlsMode,
    /// Optional CA PEM bundle trusted for outbound backend TLS connections.
    #[serde(default)]
    pub backend_ca_path: Option<String>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_default_config() {
        let config = ProxyConfig::default();
        assert_eq!(config.listen_address, "0.0.0.0:5432");
        assert!(config.tr_enabled);
    }

    #[test]
    fn client_admission_wait_defaults_and_parses() {
        let cfg = ProxyConfig::default();
        assert_eq!(
            cfg.limits.client_admission_wait_secs, 0,
            "default must preserve immediate refusal"
        );
        let l: LimitsToml = toml::from_str("client_admission_wait_secs = 5\n").unwrap();
        assert_eq!(l.client_admission_wait_secs, 5);
    }

    #[test]
    fn strict_config_rejects_unavailable_enabled_features() {
        let mut config = ProxyConfig::default();
        config.add_node("localhost:5432", "primary").unwrap();
        config.strict_config = true;
        config.cache.enabled = true;
        config.cache.semantic_enabled = true;
        let result = config.validate();
        if cfg!(feature = "query-cache") {
            assert!(result.is_ok(), "a compiled feature must pass strict mode");
        } else {
            let err = result.unwrap_err().to_string();
            assert!(
                err.contains("strict_config")
                    && err.contains("cache.enabled")
                    && err.contains("cache.semantic_enabled"),
                "{err}"
            );
        }
    }

    /// Configurations in `config/` and the multi-tenant example load through the
    /// real parser and validation (a generic TOML parse is not enough: it
    /// cannot see a wrong type or a failed `validate()`) AND carries zero
    /// unknown keys at any depth. `config/*.toml` is documentation — a
    /// section/key that `ProxyConfig` silently ignores there (a stale
    /// `[ha]`/`[logging]` block, a nested typo like `[cache] l1_max_byts`)
    /// is a doc bug and must be fixed in the example, never worked around in
    /// the parser.
    #[test]
    fn shipped_example_configs_load() {
        let mut checked = 0;
        let paths = std::fs::read_dir("config")
            .expect("config/ present")
            .map(|entry| entry.unwrap().path())
            .chain(std::iter::once(std::path::PathBuf::from(
                "examples/multi-tenant/proxy.toml",
            )));
        for path in paths {
            if path.extension().and_then(|e| e.to_str()) != Some("toml") {
                continue;
            }
            let path_str = path.to_str().unwrap();
            let needs_multi_tenancy = path_str == "examples/multi-tenant/proxy.toml";
            match ProxyConfig::from_file(path_str) {
                Err(e) if needs_multi_tenancy && !cfg!(feature = "multi-tenancy") => {
                    assert!(
                        e.to_string().contains("enabled but not compiled"),
                        "{} should refuse the missing feature by name: {e}",
                        path.display()
                    );
                }
                Err(e) => panic!("{} does not load: {e}", path.display()),
                Ok(_) => assert!(
                    !needs_multi_tenancy || cfg!(feature = "multi-tenancy"),
                    "the strict multi-tenant example must refuse a build without multi-tenancy"
                ),
            }
            let raw = std::fs::read_to_string(&path).unwrap();
            let substituted = substitute_env(&raw)
                .unwrap_or_else(|e| panic!("env substitution failed for {}: {e}", path.display()));
            let (mut config, ignored) = deserialize_reporting_ignored_paths(&substituted)
                .unwrap_or_else(|e| panic!("{} failed to parse: {e}", path.display()));
            // Subset builds must still validate every other setting of the
            // feature-specific example after proving its strict feature refusal.
            config.strict_config = false;
            config
                .validate()
                .unwrap_or_else(|e| panic!("{} failed validation: {e}", path.display()));
            assert!(
                ignored.is_empty(),
                "{} has unknown keys not recognised by ProxyConfig (fix the \
                 example, not the parser): {}",
                path.display(),
                ignored.join(", ")
            );
            checked += 1;
        }
        assert!(
            checked >= 3,
            "expected the shipped example configs, found {checked}"
        );
    }

    /// `[admin] stats_max_items` (the `GET /api/stats` list cap): 1000 when
    /// absent, read from the file, a known key, and 0 is refused by name.
    #[test]
    fn admin_stats_max_items_defaults_parses_and_rejects_zero() {
        assert_eq!(ProxyConfig::default().admin.stats_max_items, 1000);
        let base = "[[nodes]]\nhost = \"db\"\nrole = \"primary\"\n";
        let (parsed, ignored) =
            deserialize_reporting_ignored_paths(&format!("{base}[admin]\nstats_max_items = 25\n"))
                .unwrap();
        assert_eq!(parsed.admin.stats_max_items, 25);
        assert!(ignored.is_empty(), "unexpected ignored keys: {ignored:?}");
        assert!(parsed.validate().is_ok());
        assert!(known_config_keys().contains("admin.stats_max_items"));

        let (absent, _) = deserialize_reporting_ignored_paths(base).unwrap();
        assert_eq!(absent.admin.stats_max_items, 1000);

        let mut zero = absent.clone();
        zero.admin.stats_max_items = 0;
        let err = zero.validate().unwrap_err().to_string();
        assert!(
            err.contains("admin.stats_max_items"),
            "unexpected error: {err}"
        );

        let (dv_parsed, dv_ignored) = deserialize_reporting_ignored_paths(&format!(
            "{base}[admin.db_vitals]\nenabled = true\ncache_ttl_ms = 250\nquery_timeout_ms = 500\nuser = \"u\"\npassword = \"secret\"\ndatabase = \"app\"\n"
        ))
        .unwrap();
        assert!(
            dv_ignored.is_empty(),
            "unexpected ignored keys: {dv_ignored:?}"
        );
        assert!(dv_parsed.validate().is_ok());
        assert_eq!(dv_parsed.admin.db_vitals.cache_ttl_ms, 250);
        assert_eq!(dv_parsed.admin.db_vitals.query_timeout_ms, 500);
        assert_eq!(dv_parsed.admin.db_vitals.user.as_deref(), Some("u"));
        assert_eq!(
            dv_parsed.admin.db_vitals.password.as_deref(),
            Some("secret")
        );
        assert_eq!(dv_parsed.admin.db_vitals.database.as_deref(), Some("app"));
        let dv_toml = toml::to_string(&dv_parsed).unwrap();
        assert!(!dv_toml.contains("secret"), "password must never serialize");

        let mut bad_ttl = dv_parsed.clone();
        bad_ttl.admin.db_vitals.cache_ttl_ms = 99;
        assert!(bad_ttl
            .validate()
            .unwrap_err()
            .to_string()
            .contains("admin.db_vitals.cache_ttl_ms"));

        let mut bad_timeout = dv_parsed;
        bad_timeout.admin.db_vitals.query_timeout_ms = 50;
        assert!(bad_timeout
            .validate()
            .unwrap_err()
            .to_string()
            .contains("admin.db_vitals.query_timeout_ms"));
    }

    /// `scripts/regress/*.toml` are the live regression-harness configs (not
    /// user-facing docs), but a typo there is exactly as silent as one in
    /// `config/*.toml` and just as worth catching. Any path that is not an
    /// obvious typo — i.e. a deliberate, still-undocumented knob someone
    /// intends to add to `ProxyConfig` later — can be added to
    /// `REGRESS_CONFIG_IGNORED_KEY_ALLOWLIST` with a comment explaining why;
    /// today the list is empty because every ignored key found while writing
    /// this test was a genuine typo, fixed in the same change.
    #[test]
    fn regress_configs_have_no_unexpected_ignored_keys() {
        const REGRESS_CONFIG_IGNORED_KEY_ALLOWLIST: &[&str] = &[];

        let manifest = env!("CARGO_MANIFEST_DIR");
        let regress_dir = format!("{manifest}/scripts/regress");
        let mut checked = 0;
        let mut unexpected: Vec<String> = Vec::new();
        for entry in std::fs::read_dir(&regress_dir)
            .unwrap_or_else(|e| panic!("regress dir {regress_dir} unreadable: {e}"))
        {
            let path = entry.unwrap().path();
            if path.extension().and_then(|e| e.to_str()) != Some("toml") {
                continue;
            }
            let raw = std::fs::read_to_string(&path).unwrap();
            let substituted = substitute_env(&raw)
                .unwrap_or_else(|e| panic!("env substitution failed for {}: {e}", path.display()));
            let (_, ignored) = deserialize_reporting_ignored_paths(&substituted)
                .unwrap_or_else(|e| panic!("{} failed to parse: {e}", path.display()));
            for path_key in ignored {
                if !REGRESS_CONFIG_IGNORED_KEY_ALLOWLIST.contains(&path_key.as_str()) {
                    unexpected.push(format!("{}: {path_key}", path.display()));
                }
            }
            checked += 1;
        }
        assert!(
            checked >= 1,
            "expected at least one scripts/regress/*.toml, found {checked}"
        );
        assert!(
            unexpected.is_empty(),
            "scripts/regress/*.toml carry unknown config keys not on the \
             allow-list (fix the typo, or add to \
             REGRESS_CONFIG_IGNORED_KEY_ALLOWLIST with a reason):\n{}",
            unexpected.join("\n")
        );
    }

    /// The semantic-cache drill's config loads through the real path (env
    /// substitution, strict_config, validation), with the tier on at the
    /// exact-only default threshold.
    #[cfg(all(feature = "query-cache", feature = "routing-hints"))]
    #[test]
    fn regress_semantic_config_validates() {
        let path = format!(
            "{}/scripts/regress/proxy-pg-cache-semantic.toml",
            env!("CARGO_MANIFEST_DIR")
        );
        let config = ProxyConfig::from_file(&path).unwrap();
        assert!(config.strict_config && config.cache.enabled && config.cache.semantic_enabled);
        assert_eq!(config.cache.semantic_match, SemanticMatch::Verbatim);
        assert_eq!(config.cache.semantic_similarity_threshold, 1.0);
        assert!(config
            .cache
            .semantic_embedding_endpoint
            .starts_with("http://127.0.0.1:"));
        assert_eq!(config.cache.exclude_tables, ["secret"]);
        assert!(config.routing_hints.enabled && config.routing_hints.strip_hints);
    }

    /// `[multi_tenancy] unknown_tenant` defaults to `refuse`; `passthrough`
    /// restores the unfiltered forward; any other value is a parse error.
    #[test]
    fn unknown_tenant_policy_parses() {
        use super::UnknownTenantPolicy;
        let base = "[[nodes]]\nhost = \"db\"\nrole = \"primary\"\n[multi_tenancy]\nenabled = true\ntenants = [\"acme\"]\n";
        let default: ProxyConfig = toml::from_str(base).unwrap();
        assert_eq!(
            default.multi_tenancy.unknown_tenant,
            UnknownTenantPolicy::Refuse
        );
        let refuse: ProxyConfig =
            toml::from_str(&format!("{base}unknown_tenant = \"refuse\"\n")).unwrap();
        assert_eq!(
            refuse.multi_tenancy.unknown_tenant,
            UnknownTenantPolicy::Refuse
        );
        let pass: ProxyConfig =
            toml::from_str(&format!("{base}unknown_tenant = \"passthrough\"\n")).unwrap();
        assert_eq!(
            pass.multi_tenancy.unknown_tenant,
            UnknownTenantPolicy::Passthrough
        );
        assert!(
            toml::from_str::<ProxyConfig>(&format!("{base}unknown_tenant = \"allow\"\n")).is_err()
        );
    }

    /// `validate()` of a config with schema, database or branch tenants: Ok
    /// with the `multi-tenancy` feature, else refused by its name.
    fn validate_isolated(c: &ProxyConfig) {
        let validated = c.validate();
        #[cfg(feature = "multi-tenancy")]
        if let Err(e) = validated {
            panic!("isolated tenants are valid with `multi-tenancy`: {e}");
        }
        #[cfg(not(feature = "multi-tenancy"))]
        {
            let e = validated.expect_err("isolated tenants need `multi-tenancy`");
            assert!(e.to_string().contains("`multi-tenancy`"), "{e}");
        }
    }

    /// W07: `tenants` keeps 3.0's ids; `tenant_settings` tables carry a
    /// tenant's own isolation, caps and pool settings, resolved entry -> map
    /// -> global. A settings id is known whether or not `tenants` lists it.
    #[test]
    fn tenants_take_ids_and_settings_take_tables() {
        let head =
            "[[nodes]]\nhost = \"db\"\nrole = \"primary\"\n[multi_tenancy]\nenabled = true\n\
                    identify_by = \"user\"\nmax_clients_per_tenant = 5\n";
        // The table form, as an array of tables.
        let tables = format!(
            "{head}[[multi_tenancy.tenant_settings]]\nid = \"acme\"\nisolation = \"schema\"\n\
             schema = \"acme_s\"\nmax_clients = 9\npool_max_connections = 4\n\
             [[multi_tenancy.tenant_settings]]\nid = \"globex\"\nisolation = \"database\"\n\
             pool_max_idle = 2\n"
        );
        let (c, ignored) = deserialize_reporting_ignored_paths(&tables).unwrap();
        assert!(ignored.is_empty(), "{ignored:?}");
        validate_isolated(&c);
        let mt = &c.multi_tenancy;
        let acme = mt.spec("acme").unwrap();
        assert_eq!(acme.isolation, TenantIsolation::Schema);
        assert_eq!(acme.schema_name(), "acme_s");
        assert_eq!(mt.client_cap("acme"), 9, "the entry wins");
        assert_eq!(mt.client_cap("globex"), 5, "else the section");
        assert_eq!(mt.pool_connection_cap("acme"), 4);
        assert_eq!(mt.pool_idle_cap("globex"), 2);
        assert_eq!(mt.spec("globex").unwrap().database_name(), "globex");
        assert!(mt.has_non_row_tenants());
        // 3.0's id list next to an inline settings entry.
        let mixed = format!(
            "{head}tenants = [\"tiny\"]\n\
             tenant_settings = [{{ id = \"acme\", isolation = \"branch\", branch = \"b1\" }}]\n\
             [multi_tenancy.tenant_max_clients]\ntiny = 2\n"
        );
        let (c, ignored) = deserialize_reporting_ignored_paths(&mixed).unwrap();
        assert!(ignored.is_empty(), "{ignored:?}");
        validate_isolated(&c);
        let mt = &c.multi_tenancy;
        assert_eq!(mt.tenant_ids().collect::<Vec<_>>(), ["tiny", "acme"]);
        assert!(mt.knows("tiny") && mt.spec("tiny").is_none());
        assert_eq!(mt.tenant_list()[0], TenantSpec::from("tiny"));
        assert_eq!(mt.client_cap("tiny"), 2, "else the map");
        assert_eq!(mt.spec("acme").unwrap().branch_name(), "b1");
        // The configuration serializes and reads back unchanged.
        let text = toml::to_string(&c).unwrap();
        assert!(text.contains("\"tiny\""), "{text}");
        let again: ProxyConfig = toml::from_str(&text).unwrap();
        assert_eq!(again.multi_tenancy, c.multi_tenancy);
        // Anything else is a parse error: `tenants` holds ids only (as in
        // 3.0), and a settings entry needs its id.
        assert!(toml::from_str::<ProxyConfig>(&format!("{head}tenants = [1]\n")).is_err());
        assert!(
            toml::from_str::<ProxyConfig>(&format!("{head}tenants = [{{ id = \"acme\" }}]\n"))
                .is_err()
        );
        assert!(toml::from_str::<ProxyConfig>(&format!(
            "{head}tenant_settings = [{{ isolation = \"schema\" }}]\n"
        ))
        .is_err());
    }

    /// A typo inside a tenant table is reported with its full path and the
    /// key it most likely meant, and refused under `strict_config`.
    #[test]
    fn typos_inside_a_tenant_entry_are_reported() {
        let text =
            "[[nodes]]\nhost = \"db\"\nrole = \"primary\"\n[multi_tenancy]\nenabled = true\n\
                    identify_by = \"user\"\n[[multi_tenancy.tenant_settings]]\nid = \"acme\"\n\
                    isolaton = \"schema\"\ntenant_column = \"org\"\n";
        let (c, ignored) = deserialize_reporting_ignored_paths(text).unwrap();
        assert_eq!(
            ignored,
            [
                "multi_tenancy.tenant_settings.0.isolaton",
                "multi_tenancy.tenant_settings.0.tenant_column"
            ]
        );
        assert_eq!(
            c.multi_tenancy.spec("acme").unwrap().isolation,
            TenantIsolation::Row,
            "the misspelt key took no effect"
        );
        let known = known_config_keys();
        assert_eq!(
            ignored_key_hint("multi_tenancy.tenant_settings.0.isolaton", &known).as_deref(),
            Some("did you mean 'multi_tenancy.tenant_settings.0.isolation'?")
        );
        assert!(
            ignored_key_hint("multi_tenancy.tenant_settings.0.tenant_column", &known)
                .unwrap()
                .contains("[multi_tenancy] tenant_column")
        );
        let dir = crate::test_tmp::tempdir();
        let path = dir.path().join("proxy.toml");
        crate::test_tmp::write_private(&path, format!("strict_config = true\n{text}").as_bytes())
            .unwrap();
        let e = ProxyConfig::from_file(path.to_str().unwrap())
            .unwrap_err()
            .to_string();
        assert!(
            e.contains("multi_tenancy.tenant_settings.0.isolaton (did you mean"),
            "{e}"
        );
    }

    /// Duplicate ids, a cap set both in the entry and in the map, a name for
    /// another isolation, bad names, a client-chosen identity for non-row
    /// isolation and the mirror are refused at startup.
    #[test]
    fn tenant_entries_are_validated() {
        let check = |tenants: &str, extra: &str| {
            let text = format!(
                "[[nodes]]\nhost = \"db\"\nrole = \"primary\"\n{extra}[multi_tenancy]\n\
                 enabled = true\nidentify_by = \"user\"\ntenant_settings = [{tenants}]\n"
            );
            toml::from_str::<ProxyConfig>(&text).unwrap().validate()
        };
        let refused = |tenants: &str, needle: &str| {
            let e = check(tenants, "").unwrap_err().to_string();
            assert!(e.contains(needle), "{needle}: {e}");
        };
        refused("{ id = \"acme\" }, { id = \"acme\" }", "listed twice");
        refused("{ id = \"\" }", "must not be empty");
        refused("{ id = \"a\", schema = \"s\" }", "schema is only read");
        refused(
            "{ id = \"a\", isolation = \"schema\", database = \"d\" }",
            "database is only read",
        );
        refused(
            "{ id = \"a\", isolation = \"schema\", schema = \"bad name\" }",
            "plain identifier",
        );
        refused(
            "{ id = \"a\", isolation = \"branch\", branch = \"1x\" }",
            "not a valid branch name",
        );
        refused(
            "{ id = \"a\", pool_max_idle = 0 }",
            "pool_max_idle must be >= 1",
        );
        let both =
            "[[nodes]]\nhost = \"db\"\nrole = \"primary\"\n[multi_tenancy]\nenabled = true\n\
             tenant_settings = [{ id = \"acme\", max_active_queries = 3 }]\n\
             [multi_tenancy.tenant_max_active_queries]\nacme = 4\n";
        let e = toml::from_str::<ProxyConfig>(both)
            .unwrap()
            .validate()
            .unwrap_err()
            .to_string();
        assert!(
            e.contains("max_active_queries in its tenant_settings entry"),
            "{e}"
        );
        // Non-row isolation needs an identity the client cannot pick.
        let spoofable = "[[nodes]]\nhost = \"db\"\nrole = \"primary\"\n[multi_tenancy]\n\
                         enabled = true\ntenant_settings = [{ id = \"a\", isolation = \"database\" }]\n";
        let e = toml::from_str::<ProxyConfig>(spoofable)
            .unwrap()
            .validate()
            .unwrap_err()
            .to_string();
        assert!(e.contains("identify_by = \"user\""), "{e}");
        let e = check(
            "{ id = \"a\", isolation = \"schema\" }",
            "[mirror]\nenabled = true\n",
        )
        .unwrap_err()
        .to_string();
        assert!(e.contains("[mirror]"), "{e}");
        let text =
            "[[nodes]]\nhost = \"db\"\nrole = \"primary\"\n[multi_tenancy]\nenabled = true\n\
                    identify_by = \"user\"\ntenant_settings = [{ id = \"a\", isolation = \"schema\" }]\n";
        validate_isolated(&toml::from_str::<ProxyConfig>(text).unwrap());
        assert!(
            check("{ id = \"a\" }", "[mirror]\nenabled = true\n").is_ok(),
            "row isolation works with the mirror"
        );
        // 3.0's `tenants` ids are never refused: an empty or repeated id is
        // warned about.
        let legacy = "[[nodes]]\nhost = \"db\"\nrole = \"primary\"\n[multi_tenancy]\n\
                      enabled = true\ntenants = [\"acme\", \"acme\", \"\"]\n";
        assert!(toml::from_str::<ProxyConfig>(legacy)
            .unwrap()
            .validate()
            .is_ok());
    }

    /// A SIGHUP may resize entry caps: `without_caps` drops them, and keeps
    /// the isolation settings a reload must not change.
    #[test]
    fn without_caps_drops_entry_caps_and_keeps_isolation() {
        let mut a = MultiTenancyToml {
            tenant_settings: vec![TenantSpec {
                isolation: TenantIsolation::Schema,
                max_clients: Some(3),
                pool_max_connections: Some(2),
                ..TenantSpec::from("acme")
            }],
            ..Default::default()
        };
        let mut b = a.clone();
        b.tenant_settings[0].max_clients = Some(30);
        b.tenant_settings[0].pool_max_idle = Some(1);
        assert_eq!(a.without_caps(), b.without_caps());
        b.tenant_settings[0].schema = Some("other".into());
        assert_ne!(a.without_caps(), b.without_caps());
        a.tenant_settings[0].isolation = TenantIsolation::Row;
        assert_ne!(
            a.without_caps().tenant_settings,
            b.without_caps().tenant_settings
        );
    }

    #[test]
    fn tenant_client_caps_parse_and_name_known_tenants() {
        let base = "[[nodes]]\nhost = \"db\"\nrole = \"primary\"\n[multi_tenancy]\nenabled = true\ntenants = [\"acme\", \"tiny\"]\nmax_clients_per_tenant = 5\n[multi_tenancy.tenant_max_clients]\n";
        let ok: ProxyConfig = toml::from_str(&format!("{base}acme = 50\ntiny = 0\n")).unwrap();
        ok.validate().unwrap();
        assert_eq!(ok.multi_tenancy.client_cap("acme"), 50);
        assert_eq!(ok.multi_tenancy.client_cap("tiny"), 0);
        assert_eq!(ok.multi_tenancy.client_cap("other"), 5);
        let bad: ProxyConfig = toml::from_str(&format!("{base}globex = 1\n")).unwrap();
        let err = bad.validate().unwrap_err().to_string();
        assert!(err.contains("tenant_max_clients names \"globex\""), "{err}");
    }

    #[test]
    fn tenant_budgets_parse_validate_and_name_known_tenants() {
        let base = "[[nodes]]\nhost = \"db\"\nrole = \"primary\"\n[multi_tenancy]\nenabled = true\ntenants = [\"acme\", \"tiny\"]\n";
        // Defaults: no cap, no budget, a 5 s wait, no idle-permit timeout.
        let d: ProxyConfig = toml::from_str(base).unwrap();
        d.validate().unwrap();
        let mt = &d.multi_tenancy;
        assert_eq!(
            (
                mt.active_query_cap("acme"),
                mt.active_query_wait_ms,
                mt.idle_permit_timeout_ms,
                mt.replay_byte_cap("acme"),
                mt.journal_byte_cap("acme"),
            ),
            (0, 5000, 0, 0, 0)
        );
        let ok: ProxyConfig = toml::from_str(&format!(
            "{base}max_active_queries_per_tenant = 20\nactive_query_wait_ms = 300\n\
             idle_permit_timeout_ms = 60000\nmax_replay_bytes_per_tenant = 1000\n\
             max_journal_bytes_per_tenant = 4096\n\
             [multi_tenancy.tenant_max_active_queries]\nacme = 50\ntiny = 0\n\
             [multi_tenancy.tenant_max_replay_bytes]\ntiny = 7\n\
             [multi_tenancy.tenant_max_journal_bytes]\ntiny = 0\nacme = 8192\n"
        ))
        .unwrap();
        ok.validate().unwrap();
        let mt = &ok.multi_tenancy;
        assert_eq!(mt.active_query_cap("acme"), 50);
        assert_eq!(mt.active_query_cap("tiny"), 0);
        assert_eq!(mt.active_query_cap("other"), 20);
        assert_eq!(mt.replay_byte_cap("acme"), 1000);
        assert_eq!(mt.replay_byte_cap("tiny"), 7);
        assert_eq!(mt.journal_byte_cap("acme"), 8192);
        assert_eq!(mt.journal_byte_cap("tiny"), 0);
        assert_eq!(mt.journal_byte_cap("other"), 4096);
        assert_eq!(
            (mt.active_query_wait_ms, mt.idle_permit_timeout_ms),
            (300, 60000)
        );

        // Overrides must name configured tenants; the message names the key.
        for key in [
            "tenant_max_active_queries",
            "tenant_max_replay_bytes",
            "tenant_max_journal_bytes",
        ] {
            let bad: ProxyConfig =
                toml::from_str(&format!("{base}[multi_tenancy.{key}]\nglobex = 1\n")).unwrap();
            let err = bad.validate().unwrap_err().to_string();
            assert!(err.contains(&format!("{key} names \"globex\"")), "{err}");
        }
        // Caps above Semaphore::MAX_PERMITS would panic Semaphore::new.
        let over = tokio::sync::Semaphore::MAX_PERMITS + 1;
        for (setting, key) in [
            (
                format!("max_clients_per_tenant = {over}\n"),
                "max_clients_per_tenant",
            ),
            (
                format!("max_active_queries_per_tenant = {over}\n"),
                "max_active_queries_per_tenant",
            ),
            (
                format!("[multi_tenancy.tenant_max_clients]\nacme = {over}\n"),
                "tenant_max_clients",
            ),
            (
                format!("[multi_tenancy.tenant_max_active_queries]\nacme = {over}\n"),
                "tenant_max_active_queries",
            ),
        ] {
            let bad: ProxyConfig = toml::from_str(&format!("{base}{setting}")).unwrap();
            let err = bad.validate().unwrap_err().to_string();
            assert!(
                err.contains(&format!("multi_tenancy.{key} must be <=")),
                "{err}"
            );
        }
        let at_max: ProxyConfig = toml::from_str(&format!(
            "{base}max_active_queries_per_tenant = {}\n",
            tokio::sync::Semaphore::MAX_PERMITS
        ))
        .unwrap();
        at_max.validate().unwrap();
        // Waits and timeouts are bounded by one year.
        for key in ["active_query_wait_ms", "idle_permit_timeout_ms"] {
            let year: ProxyConfig =
                toml::from_str(&format!("{base}{key} = {}\n", MAX_LIMIT_SECS * 1000)).unwrap();
            year.validate().unwrap();
            let bad: ProxyConfig =
                toml::from_str(&format!("{base}{key} = {}\n", MAX_LIMIT_SECS * 1000 + 1)).unwrap();
            let err = bad.validate().unwrap_err().to_string();
            assert!(
                err.contains(&format!("multi_tenancy.{key} must be <=")),
                "{err}"
            );
        }
    }

    #[test]
    fn durable_journal_accepts_tenant_memory_budget() {
        let mut config: ProxyConfig = toml::from_str(
            "[[nodes]]\nhost = \"db\"\nrole = \"primary\"\n\
             [multi_tenancy]\nenabled = true\ntenants = [\"acme\"]\n\
             max_journal_bytes_per_tenant = 4096\n",
        )
        .unwrap();
        config.journal.dir = "/var/lib/heliosproxy/journal".into();
        config
            .validate()
            .expect("PX-S04: durable journal.dir supports bounded tenant journal budgets");

        config
            .multi_tenancy
            .tenant_max_journal_bytes
            .insert("acme".into(), 0);
        config
            .validate()
            .expect("tenant override disabling budget also remains valid");
    }

    /// An operator who asks for `strict_headers` must learn that nothing
    /// enforces it.
    #[test]
    fn oads_keys_that_are_not_applied_are_named() {
        assert!(OadsConfig::default().unapplied_keys().is_empty());
        let oads = OadsConfig {
            enabled: true,
            strict_headers: true,
            enabled_standards: vec!["OADS-001".to_string()],
            ..Default::default()
        };
        assert_eq!(
            oads.unapplied_keys(),
            ["strict_headers", "enabled_standards"]
        );
    }

    /// An operator who masks or audits with a plugin must learn that a gateway
    /// goes around it.
    #[test]
    fn gateways_that_skip_the_plugins_are_named() {
        let mut config = ProxyConfig {
            listen_address: "0.0.0.0:6432".to_string(),
            ..Default::default()
        };
        config.http_gateway.enabled = true;
        config.graphql_gateway.enabled = true;
        config.mcp.enabled = true;
        assert!(config.gateways_without_plugins().is_empty(), "no plugins");
        config.plugins.enabled = true;
        assert_eq!(
            config.gateways_without_plugins(),
            ["[http_gateway]", "[graphql_gateway]", "[mcp]"]
        );
        // Through the proxy's own listener they are clients like any other.
        config.http_gateway.backend_port = 6432;
        config.mcp.backend_host = "localhost".to_string();
        config.mcp.backend_port = 6432;
        assert_eq!(config.gateways_without_plugins(), ["[graphql_gateway]"]);
    }

    #[test]
    fn runtime_worker_count_is_bounded() {
        let mut runtime = RuntimeConfig {
            workers: RuntimeConfig::MAX_WORKERS,
            ..Default::default()
        };
        assert!(runtime.validate().is_ok());
        runtime.workers += 1;
        let error = runtime.validate().unwrap_err().to_string();
        assert!(error.contains("runtime.workers"), "{error}");
    }

    #[test]
    fn fleet_session_migrate_defaults_off_and_validates() {
        let mut config: ProxyConfig = toml::from_str(
            "[[nodes]]\nhost = \"db\"\nrole = \"primary\"\n\
             [fleet]\nenabled = true\nsecret = \"s3cr3t\"\n",
        )
        .unwrap();
        assert!(!config.fleet.session_migrate_enabled);
        assert_eq!(config.fleet.session_migrate_max_sessions, 10_000);
        assert_eq!(config.fleet.session_migrate_token_ttl_secs, 300);
        config.validate().unwrap();

        config.fleet.session_migrate_enabled = true;
        config.fleet.session_migrate_max_sessions = 0;
        assert!(config.validate().is_err());

        config.fleet.session_migrate_max_sessions = 500;
        config.fleet.session_migrate_token_ttl_secs = 0;
        assert!(config.validate().is_err());

        config.fleet.session_migrate_token_ttl_secs = 60;
        config.validate().unwrap();
    }

    #[test]
    fn ignored_key_hints_name_the_intended_key() {
        let known = known_config_keys();
        assert!(
            known.contains("rate_limit.default_qps"),
            "default config keys are known"
        );
        assert!(
            known.contains("nodes.host"),
            "node keys are known without an index"
        );
        let hint = |path: &str| ignored_key_hint(path, &known);
        // Known renames and never-existed keys, by alias.
        assert_eq!(
            hint("rate_limit.global_qps").as_deref(),
            Some("did you mean 'rate_limit.default_qps'?")
        );
        assert_eq!(
            hint("rate_limit.global_burst").as_deref(),
            Some("did you mean 'rate_limit.default_burst'?")
        );
        assert!(
            hint("pool_mode.validation_query")
                .unwrap()
                .contains("test_on_acquire"),
            "{:?}",
            hint("pool_mode.validation_query")
        );
        assert!(hint("logging").unwrap().contains("--log-level"));
        // W02/W07: the queue keys of the old full example, and the
        // spellings a tenant entry might borrow from other products.
        assert_eq!(
            hint("pool_mode.queue_timeout_secs").as_deref(),
            Some("did you mean 'pool_mode.acquire_timeout_secs'?")
        );
        assert!(hint("pool_mode.max_queue_size")
            .unwrap()
            .contains("no request queue"));
        assert!(hint("multi_tenancy.tenant_settings.3.isolation_strategy")
            .unwrap()
            .contains("'isolation'"));
        // Small typos next to a known key of the same section.
        assert_eq!(
            hint("cache.enabed").as_deref(),
            Some("did you mean 'cache.enabled'?")
        );
        assert_eq!(
            hint("journal.fsyncc").as_deref(),
            Some("did you mean 'journal.fsync'?")
        );
        assert_eq!(
            hint("nodes.0.hots").as_deref(),
            Some("did you mean 'nodes.0.host'?")
        );
        assert_eq!(
            hint("strict_confg").as_deref(),
            Some("did you mean 'strict_config'?")
        );
        // Garbage gets no guess, and a key of another section is not offered.
        assert_eq!(hint("nonsense_top_level"), None);
        assert_eq!(hint("cache.default_qps"), None);
        assert_eq!(
            describe_ignored_key("nonsense_top_level", &known),
            "unknown config key 'nonsense_top_level' ignored (not part of ProxyConfig)"
        );
        assert_eq!(
            describe_ignored_key("rate_limit.global_qps", &known),
            "unknown config key 'rate_limit.global_qps' ignored (not part of ProxyConfig); \
             did you mean 'rate_limit.default_qps'?"
        );
    }

    #[test]
    fn strict_config_error_and_loaded_config_carry_the_ignored_keys() {
        let src =
            std::fs::read_to_string("config/proxy.example.toml").expect("example config present");
        let dir = crate::test_tmp::tempdir();
        // The example config has no `[rate_limit]` table, so one can be
        // appended with the field report's wrong key names.
        assert!(
            !src.contains("\n[rate_limit]"),
            "example config grew a [rate_limit] table; rewrite it instead"
        );
        let with_typos =
            format!("{src}\n[rate_limit]\nenabled = false\nglobal_qps = 1\nglobal_burst = 1\n");

        let strict = format!("strict_config = true\n{with_typos}");
        let strict_path = dir.path().join("strict-cfg.toml");
        crate::test_tmp::write_private(&strict_path, strict.as_bytes()).unwrap();
        let err = ProxyConfig::from_file(strict_path.to_str().unwrap())
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("rate_limit.global_qps (did you mean 'rate_limit.default_qps'?)")
                && err
                    .contains("rate_limit.global_burst (did you mean 'rate_limit.default_burst'?)"),
            "{err}"
        );

        let lax_path = dir.path().join("lax-cfg.toml");
        crate::test_tmp::write_private(&lax_path, with_typos.as_bytes()).unwrap();
        let config = ProxyConfig::from_file(lax_path.to_str().unwrap()).unwrap();
        assert_eq!(
            config.ignored_keys,
            vec![
                "rate_limit.global_burst".to_string(),
                "rate_limit.global_qps".to_string()
            ]
        );
        // The list is not a config key: it never round-trips into a file.
        let text = toml::to_string(&config).unwrap();
        assert!(!text.contains("ignored_keys"), "{text}");
    }

    /// The sections heliosdb.com's heliosproxy.toml sample showed on 2026-10-22
    /// that `ProxyConfig` never had (Sprinter 18b23fd60e82), minus `[[plugins]]`
    /// (tested below: an array where a table is expected is a parse error, not
    /// an ignored key). Every one must be reported, with the hint that names
    /// where its intent lives, and the real keys next to them must still load.
    const WEBSITE_SAMPLE_20261022: &str = r#"
[pool_mode]
mode = "transaction"
max_pool_size = 100
min_idle = 10
reset_query = "DISCARD ALL"
[limits]
max_client_connections = 500
[journal]
dir = "/var/lib/heliosproxy/journal"
[ai_cache]
enabled = true
conversation_context_ttl = "30m"
conversation_context_size = "512MB"
rag_chunk_cache_size = "2GB"
rag_chunk_ttl = "1h"
semantic_cache_enabled = true
similarity_threshold = 0.92
[cache.query]
enabled = true
max_result_size = "10MB"
exclude_patterns = ["INSERT", "UPDATE", "DELETE"]
[routing]
schema_aware = true
[routing.workload]
enabled = true
[circuit_breaker]
enabled = true
failure_threshold = 5
reset_timeout = "30s"
half_open_requests = 3
[auth]
enabled = true
[auth.jwt]
enabled = true
issuer = "https://issuer.example"
[auth.api_key]
enabled = true
header = "X-API-Key"
[auth.ldap]
enabled = true
server = "ldap://ldap.example"
[tenancy]
enabled = true
tenant_header = "X-Tenant"
[[tenancy.tenant]]
id = "acme"
[rate_limit]
enabled = true
global_qps = 10000
global_connections = 1000
[[rate_limit.tenant]]
id = "acme"
qps = 100
[transparent_write_routing]
enabled = true
sync_mode = "async"
[transparent_write_routing.pool]
max_connections = 10
[upgrade]
enabled = true
[[upgrade.stages]]
name = "shadow"
[[nodes]]
host = "127.0.0.1"
port = 5432
role = "primary"
"#;

    #[test]
    fn website_sample_sections_are_reported_with_hints() {
        let (config, ignored) =
            deserialize_reporting_ignored_paths(WEBSITE_SAMPLE_20261022).unwrap();
        assert_eq!(
            ignored,
            [
                "ai_cache",
                "auth.api_key",
                "auth.enabled",
                "auth.jwt.enabled",
                "auth.jwt.issuer",
                "auth.ldap.enabled",
                "auth.ldap.server",
                "cache.query",
                "circuit_breaker.half_open_requests",
                "circuit_breaker.reset_timeout",
                "rate_limit.global_connections",
                "rate_limit.global_qps",
                "rate_limit.tenant",
                "routing",
                "tenancy",
                "transparent_write_routing",
                "upgrade",
            ]
            .map(str::to_string)
        );
        // The real keys next to them loaded.
        assert_eq!(config.pool_mode.max_pool_size, 100);
        assert_eq!(config.limits.max_client_connections, 500);
        assert_eq!(config.journal.dir, "/var/lib/heliosproxy/journal");
        assert!(config.circuit_breaker.enabled && config.rate_limit.enabled);
        // Every unknown one carries a hint naming where its intent lives.
        let known = known_config_keys();
        let expect = [
            ("ai_cache", "[cache]"),
            ("ai_cache", "cache.semantic_enabled"),
            ("cache.query", "exclude_patterns"),
            ("cache.query", "exclude_tables"),
            ("tenancy", "[multi_tenancy]"),
            ("transparent_write_routing", "primary"),
            ("upgrade", "library"),
            ("auth.enabled", "passthrough"),
            ("auth.enabled", "\"jwt\""),
            ("auth.jwt.enabled", "mode = \"jwt\""),
            ("auth.jwt.issuer", "auth.jwt.issuers"),
            ("auth.api_key", "[auth.api_keys]"),
            ("auth.ldap.enabled", "mode = \"ldap\""),
            ("auth.ldap.server", "auth.ldap.server_url"),
            ("rate_limit.global_qps", "rate_limit.default_qps"),
            (
                "rate_limit.global_connections",
                "[multi_tenancy] max_active_queries_per_tenant",
            ),
            ("rate_limit.global_connections", "in-flight requests"),
            ("rate_limit.tenant", "key_by"),
            ("circuit_breaker.reset_timeout", "circuit_breaker.open_secs"),
            (
                "circuit_breaker.half_open_requests",
                "circuit_breaker.success_threshold",
            ),
            ("routing", "[load_balancer]"),
        ];
        for (path, needle) in expect {
            let hint = ignored_key_hint(path, &known).unwrap_or_default();
            assert!(hint.contains(needle), "{path}: {hint:?} lacks {needle:?}");
        }
    }

    #[test]
    fn website_sample_plugins_array_is_a_parse_error() {
        // `[[plugins]]` (an array of tables) where `[plugins]` (one table) is
        // expected cannot be ignored: the whole file is refused.
        let text = "[[plugins]]\nname = \"audit\"\nsource = \"audit.wasm\"\n\
                    [[nodes]]\nhost = \"127.0.0.1\"\nrole = \"primary\"\n";
        let err = deserialize_reporting_ignored_paths(text)
            .unwrap_err()
            .to_string();
        assert!(err.contains("plugins"), "{err}");
    }

    #[test]
    fn strict_config_rejects_unknown_top_level_keys() {
        let src =
            std::fs::read_to_string("config/proxy.example.toml").expect("example config present");
        // Top-level keys must precede the first table header.
        let strict = format!("strict_config = true\nnonsense_top_level = 1\n{src}");
        let dir = crate::test_tmp::tempdir();
        let path = dir.path().join("cfg.toml");
        crate::test_tmp::write_private(&path, strict.as_bytes()).unwrap();
        let err = ProxyConfig::from_file(path.to_str().unwrap())
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("unknown config keys") && err.contains("nonsense_top_level"),
            "{err}"
        );
    }

    #[test]
    fn strict_config_rejects_unknown_nested_keys() {
        // A typo INSIDE a known section (`[journal]`) must be caught too —
        // this is the whole point of switching to `serde_ignored`: the old
        // top-level-only check could never see this. `[journal]` is not in
        // `config/proxy.example.toml` already, so appending it can't collide
        // with an existing table header.
        let src =
            std::fs::read_to_string("config/proxy.example.toml").expect("example config present");
        let strict = format!("strict_config = true\n{src}\n[journal]\nfsyncc = \"commit\"\n");
        let dir = crate::test_tmp::tempdir();
        let path = dir.path().join("cfg.toml");
        crate::test_tmp::write_private(&path, strict.as_bytes()).unwrap();
        let err = ProxyConfig::from_file(path.to_str().unwrap())
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("unknown config keys") && err.contains("journal.fsyncc"),
            "{err}"
        );
    }

    #[test]
    fn non_strict_config_warns_but_loads_with_unknown_nested_keys() {
        // strict_config = false (the default) must keep loading a config with
        // an unknown nested key — only warn, never reject.
        let src =
            std::fs::read_to_string("config/proxy.example.toml").expect("example config present");
        let lenient = format!("{src}\n[journal]\nfsyncc = \"commit\"\n");
        let dir = crate::test_tmp::tempdir();
        let path = dir.path().join("cfg.toml");
        crate::test_tmp::write_private(&path, lenient.as_bytes()).unwrap();
        let result = ProxyConfig::from_file(path.to_str().unwrap());
        assert!(result.is_ok(), "{:?}", result.err());
    }

    #[test]
    fn deserialize_reporting_ignored_paths_finds_top_level_and_nested() {
        // Build off a serialised DEFAULT `ProxyConfig` (every required field
        // already present and valid) so the only ignored paths are the two
        // we inject — a hand-rolled partial snippet would fail to parse at
        // all on a missing required field before ever reaching "ignored".
        let mut value = toml::Value::try_from(ProxyConfig::default()).unwrap();
        {
            let table = value.as_table_mut().unwrap();
            table.insert("ha".to_string(), toml::Value::Table(Default::default()));
            let cache = table
                .get_mut("cache")
                .expect("cache is a required field of ProxyConfig")
                .as_table_mut()
                .unwrap();
            cache.insert("l1_max_byts".to_string(), toml::Value::Integer(1));
        }
        let text = toml::to_string(&value).unwrap();
        let (_, ignored) = deserialize_reporting_ignored_paths(&text).unwrap();
        assert_eq!(
            ignored,
            vec!["cache.l1_max_byts".to_string(), "ha".to_string()]
        );
    }

    #[test]
    fn deserialize_reporting_ignored_paths_empty_for_clean_config() {
        let src =
            std::fs::read_to_string("config/proxy.example.toml").expect("example config present");
        let substituted = substitute_env(&src).unwrap();
        let (_, ignored) = deserialize_reporting_ignored_paths(&substituted).unwrap();
        assert!(ignored.is_empty(), "{ignored:?}");
    }

    #[test]
    fn effective_tr_mode_tracks_tr_enabled() {
        let config = ProxyConfig {
            tr_mode: TrMode::Transaction,
            ..ProxyConfig::default()
        };
        assert_eq!(config.effective_tr_mode(), TrMode::Transaction);

        let disabled = ProxyConfig {
            tr_enabled: false,
            tr_mode: TrMode::Transaction,
            ..ProxyConfig::default()
        };
        assert_eq!(
            disabled.effective_tr_mode(),
            TrMode::None,
            "tr_enabled = false must force TR off even when tr_mode requests replay"
        );
    }

    #[test]
    fn topology_defaults_are_static_and_parse_from_toml() {
        let config = ProxyConfig::default();
        assert_eq!(config.topology.provider, TopologyProviderKind::Static);
        assert_eq!(config.topology.poll_interval_secs, 2);
        assert_eq!(config.topology.lease_timeout_secs, 10);
        assert_eq!(config.topology.user, "postgres");
        assert_eq!(config.topology.database, "postgres");
        assert!(config.topology.password.is_none());

        let with_section = r#"
provider = "postgres"
poll_interval_secs = 5
lease_timeout_secs = 7
user = "helios"
password = "secret"
database = "helios"
"#;
        let parsed: TopologyConfig =
            toml::from_str(with_section).expect("[topology] section parses");
        assert_eq!(parsed.provider, TopologyProviderKind::Postgres);
        assert_eq!(parsed.poll_interval_secs, 5);
        assert_eq!(parsed.lease_timeout_secs, 7);
        assert_eq!(parsed.user, "helios");
        assert_eq!(parsed.password.as_deref(), Some("secret"));
    }

    #[test]
    fn topology_poll_interval_zero_is_rejected() {
        let mut config = ProxyConfig::default();
        config.add_node("localhost:5432", "primary").unwrap();
        config.topology.poll_interval_secs = 0;
        let err = config.validate().unwrap_err().to_string();
        assert!(err.contains("topology.poll_interval_secs"), "{err}");
    }

    #[test]
    fn topology_lease_timeout_zero_is_rejected() {
        let mut config = ProxyConfig::default();
        config.add_node("localhost:5432", "primary").unwrap();
        config.topology.lease_timeout_secs = 0;
        let err = config.validate().unwrap_err().to_string();
        assert!(err.contains("topology.lease_timeout_secs"), "{err}");
    }

    #[test]
    fn topology_patroni_provider_validation() {
        let base = || {
            let mut c = ProxyConfig::default();
            c.add_node("10.0.0.1:5432", "primary").unwrap();
            c.topology.provider = TopologyProviderKind::Patroni;
            c
        };
        #[cfg(feature = "postgres-topology")]
        {
            let err = base().validate().unwrap_err().to_string();
            assert!(err.contains("patroni_endpoints"), "{err}");

            let mut c = base();
            c.topology.patroni_endpoints = vec!["10.0.0.1:8008".into()];
            let err = c.validate().unwrap_err().to_string();
            assert!(err.contains("http://"), "{err}");

            let mut c = base();
            c.topology.patroni_endpoints = vec!["http://10.0.0.1:8008".into()];
            assert!(c.validate().is_ok());

            c.topology.patroni_request_timeout_ms = 0;
            let err = c.validate().unwrap_err().to_string();
            assert!(err.contains("patroni_request_timeout_ms"), "{err}");
        }
        #[cfg(not(feature = "postgres-topology"))]
        {
            let mut c = base();
            c.topology.patroni_endpoints = vec!["http://10.0.0.1:8008".into()];
            let err = c.validate().unwrap_err().to_string();
            assert!(err.contains("postgres-topology"), "{err}");
        }

        let parsed: TopologyConfig = toml::from_str(
            "provider = \"patroni\"\npatroni_endpoints = [\"http://a:8008\", \"https://b:8008\"]\n",
        )
        .unwrap();
        assert_eq!(parsed.provider, TopologyProviderKind::Patroni);
        assert_eq!(parsed.patroni_endpoints.len(), 2);
        assert_eq!(parsed.patroni_request_timeout_ms, 2000);
        assert!(parsed.patroni_confirm_leader_lock);
        assert_eq!(parsed.patroni_ttl_secs, 30);
        assert_eq!(parsed.patroni_loop_wait_secs, 10);
    }

    /// H-02: with Patroni, the proxy's lease must end before Patroni itself
    /// would give the leader key away (ttl - loop_wait).
    #[cfg(feature = "postgres-topology")]
    #[test]
    fn topology_patroni_lease_must_fit_inside_the_leader_key_ttl() {
        let mut c = ProxyConfig::default();
        c.add_node("10.0.0.1:5432", "primary").unwrap();
        c.topology.provider = TopologyProviderKind::Patroni;
        c.topology.patroni_endpoints = vec!["http://10.0.0.1:8008".into()];
        c.topology.patroni_ttl_secs = 15;
        c.topology.patroni_loop_wait_secs = 5;
        c.topology.lease_timeout_secs = 8;
        assert!(c.validate().is_ok());
        c.topology.lease_timeout_secs = 10;
        let err = c.validate().unwrap_err().to_string();
        assert!(err.contains("patroni_ttl_secs"), "{err}");
        c.topology.lease_timeout_secs = 1;
        c.topology.patroni_loop_wait_secs = 15;
        assert!(c.validate().is_err(), "ttl must exceed loop_wait");
        // Static and postgres providers are not bound by Patroni's ttl.
        c.topology.provider = TopologyProviderKind::Postgres;
        c.topology.lease_timeout_secs = 60;
        assert!(c.validate().is_ok());
    }

    #[test]
    fn topology_postgres_provider_requires_feature() {
        let mut config = ProxyConfig::default();
        config.add_node("localhost:5432", "primary").unwrap();
        config.topology.provider = TopologyProviderKind::Postgres;

        #[cfg(feature = "postgres-topology")]
        assert!(config.validate().is_ok());

        #[cfg(not(feature = "postgres-topology"))]
        {
            let err = config.validate().unwrap_err().to_string();
            assert!(err.contains("postgres-topology"), "{err}");
        }
    }

    #[test]
    fn test_add_node() {
        let mut config = ProxyConfig::default();
        config.add_node("localhost:5432", "primary").unwrap();
        config.add_node("localhost:5433", "standby").unwrap();

        assert_eq!(config.nodes.len(), 2);
        assert!(config.primary_node().is_some());
        assert_eq!(config.standby_nodes().len(), 1);
    }

    #[test]
    fn test_node_config_address_format() {
        let node = NodeConfig {
            host: "db.example.com".to_string(),
            port: 5433,
            role: NodeRole::Primary,
            weight: 100,
            enabled: true,
            name: None,
            ..Default::default()
        };
        assert_eq!(node.address(), "db.example.com:5433");
    }

    /// `address()` is called several times per read query on the hot path
    /// (health lookup, circuit-breaker check, lag lookup, the winning
    /// node); it must serve the cached allocation on repeated calls rather
    /// than `format!()`-ing a fresh `String` every time.
    #[test]
    fn test_node_config_address_is_cached_not_reallocated() {
        let node = NodeConfig {
            host: "cache.example.com".to_string(),
            port: 9999,
            role: NodeRole::Standby,
            weight: 1,
            enabled: true,
            name: None,
            ..Default::default()
        };
        let first = node.address();
        let first_ptr = first.as_ptr();
        let second = node.address();
        assert_eq!(first, second);
        assert_eq!(
            first_ptr,
            second.as_ptr(),
            "address() should return the same cached allocation on repeated calls"
        );
    }

    /// `[load_balancer] standby_reads` defaults to the documented
    /// read/write split (reads to any standby); `[[nodes]] synchronous`
    /// defaults to `false`; `read_write_split = false` or "primary" keeps
    /// reads on the primary.
    #[test]
    fn standby_reads_and_synchronous_parse_with_defaults() {
        let config = ProxyConfig::default();
        assert_eq!(config.load_balancer.standby_reads, StandbyReads::Async);
        assert_eq!(config.load_balancer.read_your_writes_ms, 1000);
        assert!(config.load_balancer.offloads_reads());

        let parsed: ProxyConfig = toml::from_str(
            r#"
            [load_balancer]
            standby_reads = "sync"
            read_your_writes_ms = 0
            [[nodes]]
            host = "a"
            port = 5432
            role = "primary"
            [[nodes]]
            host = "b"
            port = 5432
            role = "standby"
            synchronous = true
            [[nodes]]
            host = "c"
            port = 5432
            role = "standby"
        "#,
        )
        .expect("parse");
        assert_eq!(parsed.load_balancer.standby_reads, StandbyReads::Sync);
        assert_eq!(parsed.load_balancer.read_your_writes_ms, 0);
        assert!(parsed.load_balancer.offloads_reads());
        assert_eq!(
            parsed
                .nodes
                .iter()
                .map(|n| n.synchronous)
                .collect::<Vec<_>>(),
            vec![false, true, false]
        );

        for (split, mode, offloads) in [
            (true, StandbyReads::Primary, false),
            (false, StandbyReads::Async, false),
            (true, StandbyReads::Async, true),
        ] {
            let lb = LoadBalancerConfig {
                read_write_split: split,
                standby_reads: mode,
                ..Default::default()
            };
            assert_eq!(lb.offloads_reads(), offloads, "{split} {mode:?}");
        }
        assert!(
            toml::from_str::<ProxyConfig>("[load_balancer]\nstandby_reads = \"any\"\n").is_err()
        );
    }

    #[test]
    fn test_node_config_clone_has_independent_address_cache() {
        let node = NodeConfig {
            host: "clone.example.com".to_string(),
            port: 1111,
            role: NodeRole::ReadReplica,
            weight: 1,
            enabled: true,
            name: None,
            ..Default::default()
        };
        // Populate the cache on the original before cloning.
        let _ = node.address();
        let cloned = node.clone();
        assert_eq!(cloned.address(), "clone.example.com:1111");
        assert_eq!(node.address(), cloned.address());
    }

    // -------------------------------------------------------------------------
    // Env-var substitution (`${VAR}` / `${VAR:-default}`)
    //
    // Tests use `HELIOS_SUBST_TEST_*` variable names that no shipped config
    // references, so they cannot perturb `test_all_shipped_configs_parse`
    // (Cargo runs tests in parallel threads that share one process env).
    // -------------------------------------------------------------------------

    #[test]
    fn test_substitute_env_set_value_wins() {
        std::env::set_var("HELIOS_SUBST_TEST_SET", "hello");
        // `${NAME:-default}`: a set var beats the default.
        assert_eq!(
            substitute_env("x = \"${HELIOS_SUBST_TEST_SET:-fallback}\"").unwrap(),
            "x = \"hello\""
        );
        // `${NAME}`: bare form uses the set value.
        assert_eq!(
            substitute_env("x = \"${HELIOS_SUBST_TEST_SET}\"").unwrap(),
            "x = \"hello\""
        );
        std::env::remove_var("HELIOS_SUBST_TEST_SET");
    }

    #[test]
    fn test_substitute_env_default_fallback() {
        std::env::remove_var("HELIOS_SUBST_TEST_UNSET_A");
        assert_eq!(
            substitute_env("s = \"${HELIOS_SUBST_TEST_UNSET_A:-abc}\"").unwrap(),
            "s = \"abc\""
        );
    }

    #[test]
    fn test_substitute_env_empty_default() {
        std::env::remove_var("HELIOS_SUBST_TEST_UNSET_B");
        assert_eq!(
            substitute_env("s = \"${HELIOS_SUBST_TEST_UNSET_B:-}\"").unwrap(),
            "s = \"\""
        );
    }

    #[test]
    fn test_substitute_env_missing_no_default_errors() {
        std::env::remove_var("HELIOS_SUBST_TEST_UNSET_C");
        let err = substitute_env("s = \"${HELIOS_SUBST_TEST_UNSET_C}\"").unwrap_err();
        let msg = err.to_string();
        assert!(
            msg.contains("HELIOS_SUBST_TEST_UNSET_C"),
            "error must name the missing variable, got: {msg}"
        );
    }

    #[test]
    fn test_substitute_env_skips_full_line_comments() {
        std::env::remove_var("HELIOS_SUBST_TEST_UNSET_D");
        // A commented line carrying a bare `${VAR}` (no default) must neither
        // error nor be substituted — it is copied verbatim.
        let input = "  # default_password = \"${HELIOS_SUBST_TEST_UNSET_D}\"\nx = 1\n";
        assert_eq!(substitute_env(input).unwrap(), input);
    }

    #[test]
    fn test_substitute_env_multiple_on_one_line() {
        std::env::remove_var("HELIOS_SUBST_TEST_UNSET_E");
        std::env::remove_var("HELIOS_SUBST_TEST_UNSET_F");
        assert_eq!(
            substitute_env(
                "addr = \"${HELIOS_SUBST_TEST_UNSET_E:-host}:${HELIOS_SUBST_TEST_UNSET_F:-5432}\""
            )
            .unwrap(),
            "addr = \"host:5432\""
        );
    }

    #[test]
    fn test_substitute_env_unquoted_numeric_position() {
        std::env::remove_var("HELIOS_SUBST_TEST_UNSET_G");
        // Unquoted `${..:-50}` must become the bare token `50` (valid TOML).
        let out = substitute_env("max_connections = ${HELIOS_SUBST_TEST_UNSET_G:-50}").unwrap();
        assert_eq!(out, "max_connections = 50");
        // ...and that must now deserialize as an integer, not a string.
        #[derive(serde::Deserialize)]
        struct P {
            max_connections: u32,
        }
        let p: P = toml::from_str(&out).unwrap();
        assert_eq!(p.max_connections, 50);
    }

    #[test]
    fn test_substitute_env_leaves_malformed_literal() {
        // A `$` not opening a valid `${NAME...}` is left untouched.
        assert_eq!(substitute_env("cost = $5.00\n").unwrap(), "cost = $5.00\n");
        std::env::remove_var("HELIOS_SUBST_TEST_UNSET_H");
        // Unterminated placeholder is left literal (no error).
        assert_eq!(
            substitute_env("x = \"${HELIOS_SUBST_TEST_UNSET_H:-oops\"").unwrap(),
            "x = \"${HELIOS_SUBST_TEST_UNSET_H:-oops\""
        );
    }

    // -------------------------------------------------------------------------
    // Unknown key detection (top-level AND nested — serde_ignored)
    // -------------------------------------------------------------------------
    //
    // There is no more `KNOWN_TOP_LEVEL_KEYS` whitelist to drift-guard: these
    // tests exercise `deserialize_reporting_ignored_paths` directly against
    // the real `ProxyConfig` struct (see
    // `deserialize_reporting_ignored_paths_finds_top_level_and_nested` and
    // `..._empty_for_clean_config` above, plus the `strict_config_rejects_*`
    // end-to-end tests), so there is nothing to keep in sync by hand and
    // nothing that can go stale.

    #[test]
    fn test_deserialize_reporting_ignored_paths_propagates_parse_errors() {
        // A genuine TOML syntax error must still surface as `Err`, not be
        // swallowed into an empty ignored-paths list.
        let err = deserialize_reporting_ignored_paths("listen_address = [1, 2\n")
            .unwrap_err()
            .to_string();
        assert!(err.contains("Failed to parse config"), "{err}");
    }

    // -------------------------------------------------------------------------
    // CI guard: every shipped config must load after substitution
    // -------------------------------------------------------------------------

    #[test]
    fn test_all_shipped_configs_parse() {
        // For every `config/*.toml` and `scripts/regress/*.toml`: run env
        // substitution (with NO env vars set → `:-default` fallbacks) and assert
        // it deserializes into `ProxyConfig`.
        //
        // For the `config/*.toml` reference configs we go further and run the
        // FULL load path — `ProxyConfig::from_file`, which does substitution +
        // parse + `validate()` exactly as `heliosdb-proxy -c <file>` does. This
        // is the real guard behind "the shipped configs load": a deserialize-only
        // check passes even when `validate()` would reject the file (e.g. the
        // admin-loopback guard), so it would not have caught the non-loopback
        // `admin_address` default that made every reference config fail to start.
        //
        // The `scripts/regress/*.toml` files are intentionally deserialize-only:
        // they reference placeholder/non-loopback backend hosts, some enable the
        // `[edge]` section (which `validate()` gates on the compile-time
        // `edge-proxy` feature and on an `edge.home_url`), so `validate()` is not
        // universally applicable there. We still guarantee they parse.
        let manifest = env!("CARGO_MANIFEST_DIR");
        let config_dir = format!("{manifest}/config");
        let regress_dir = format!("{manifest}/scripts/regress");

        // Reference configs: must survive the entire from_file() load path.
        let mut config_checked = 0usize;
        let entries = std::fs::read_dir(&config_dir)
            .unwrap_or_else(|e| panic!("config dir {config_dir} unreadable: {e}"));
        for entry in entries {
            let path = entry.unwrap().path();
            if path.extension().and_then(|e| e.to_str()) != Some("toml") {
                continue;
            }
            let path_str = path
                .to_str()
                .unwrap_or_else(|| panic!("non-UTF-8 config path {}", path.display()));
            let loaded = ProxyConfig::from_file(path_str);
            assert!(
                loaded.is_ok(),
                "shipped config {} failed to load via from_file() \
                 (substitute + parse + validate): {}",
                path.display(),
                loaded.err().unwrap()
            );
            config_checked += 1;
        }
        assert!(
            config_checked >= 3,
            "expected to load at least the 3 config/*.toml files, checked {config_checked}"
        );

        // Regression harness configs: must at least deserialize after
        // substitution (validate() deliberately skipped — see above).
        if let Ok(entries) = std::fs::read_dir(&regress_dir) {
            for entry in entries {
                let path = entry.unwrap().path();
                if path.extension().and_then(|e| e.to_str()) != Some("toml") {
                    continue;
                }
                let raw = std::fs::read_to_string(&path).unwrap();
                let substituted = substitute_env(&raw).unwrap_or_else(|e| {
                    panic!("env substitution failed for {}: {e}", path.display())
                });
                let parsed = toml::from_str::<ProxyConfig>(&substituted);
                assert!(
                    parsed.is_ok(),
                    "regress config {} failed to deserialize: {}",
                    path.display(),
                    parsed.err().unwrap()
                );
            }
        }
    }

    #[test]
    fn test_validate_no_nodes() {
        let config = ProxyConfig::default();
        assert!(config.validate().is_err());
    }

    #[test]
    fn test_validate_no_primary() {
        let mut config = ProxyConfig::default();
        config.add_node("localhost:5432", "standby").unwrap();
        assert!(config.validate().is_err());
    }

    #[test]
    fn test_validate_success() {
        let mut config = ProxyConfig::default();
        config.add_node("localhost:5432", "primary").unwrap();
        assert!(config.validate().is_ok());
    }

    // -------------------------------------------------------------------------
    // [anomaly] section — tunability of the in-process anomaly detector
    // -------------------------------------------------------------------------

    #[test]
    fn test_anomaly_toml_defaults_match_historical_values() {
        // Every default must reproduce the detector's old hardcoded
        // `AnomalyConfig::default()` (and the old `MAX_SEEN_FINGERPRINTS`
        // const) EXACTLY, so an absent [anomaly] section changes nothing.
        let a = AnomalyToml::default();
        assert_eq!(a.rate_window_secs, 60);
        assert_eq!(a.spike_z_threshold, 3.0);
        assert_eq!(a.auth_window_secs, 60);
        assert_eq!(a.auth_critical_count, 10);
        assert_eq!(a.auth_warning_count, 5);
        assert_eq!(a.event_buffer_size, 1024);
        assert!(a.emit_novel_queries);
        assert_eq!(a.max_seen_fingerprints, 100_000);
    }

    /// The two analytics-pipeline knobs must default to the documented
    /// values, and an existing config that omits them must keep parsing.
    #[test]
    fn test_analytics_toml_defaults() {
        let a = AnalyticsToml::default();
        assert!(!a.enabled);
        assert_eq!(a.slow_query_ms, 1000);
        assert_eq!(a.max_fingerprints, 10000);
        assert_eq!(a.queue_capacity, 8192);
        assert_eq!(a.fingerprint_cache_size, 10000);
        assert_eq!(a.fingerprint_cache_max_sql_bytes, 4096);
    }

    /// An `[analytics]` block written before these keys existed (only the
    /// three original keys) must still parse and pick up the new defaults.
    #[test]
    fn test_analytics_toml_legacy_block_uses_new_defaults() {
        let mut base = ProxyConfig::default();
        base.add_node("localhost:5432", "primary").unwrap();
        let mut val = toml::Value::try_from(&base).unwrap();
        {
            let analytics = val
                .get_mut("analytics")
                .and_then(|v| v.as_table_mut())
                .expect("analytics table");
            analytics.remove("queue_capacity");
            analytics.remove("fingerprint_cache_size");
            analytics.remove("fingerprint_cache_max_sql_bytes");
        }
        let s = toml::to_string(&val).unwrap();
        let cfg: ProxyConfig = toml::from_str(&s).unwrap();
        assert_eq!(cfg.analytics.queue_capacity, 8192);
        assert_eq!(cfg.analytics.fingerprint_cache_size, 10000);
        assert_eq!(cfg.analytics.fingerprint_cache_max_sql_bytes, 4096);
        cfg.validate().unwrap();
    }

    /// Both knobs round-trip through a full config and override the defaults.
    #[test]
    fn test_analytics_toml_block_parses_and_overrides() {
        let mut base = ProxyConfig::default();
        base.add_node("localhost:5432", "primary").unwrap();
        base.analytics = AnalyticsToml {
            enabled: true,
            slow_query_ms: 250,
            max_fingerprints: 4096,
            queue_capacity: 128,
            fingerprint_cache_size: 0,
            fingerprint_cache_max_sql_bytes: 512,
            ..Default::default()
        };
        let s = toml::to_string(&base).unwrap();
        assert!(s.contains("[analytics]"), "serialized config: {s}");
        let cfg: ProxyConfig = toml::from_str(&s).unwrap();
        assert!(cfg.analytics.enabled);
        assert_eq!(cfg.analytics.slow_query_ms, 250);
        assert_eq!(cfg.analytics.max_fingerprints, 4096);
        assert_eq!(cfg.analytics.queue_capacity, 128);
        // 0 is the documented "disable memoization" value and must validate.
        assert_eq!(cfg.analytics.fingerprint_cache_size, 0);
        assert_eq!(cfg.analytics.fingerprint_cache_max_sql_bytes, 512);
        cfg.validate().unwrap();
    }

    /// A zero per-statement memo byte cap is rejected: `fingerprint_cache_size
    /// = 0` is the one documented way to disable memoization.
    #[test]
    fn test_analytics_fingerprint_cache_max_sql_bytes_zero_rejected() {
        let mut c = ProxyConfig::default();
        c.add_node("localhost:5432", "primary").unwrap();
        c.analytics.fingerprint_cache_max_sql_bytes = 0;
        let err = c.validate().unwrap_err().to_string();
        assert!(
            err.contains("analytics.fingerprint_cache_max_sql_bytes"),
            "unexpected error: {err}"
        );
    }

    /// A zero queue capacity would panic `mpsc::channel`; validate() rejects it.
    #[test]
    fn test_analytics_queue_capacity_zero_rejected() {
        let mut c = ProxyConfig::default();
        c.add_node("localhost:5432", "primary").unwrap();
        c.analytics.queue_capacity = 0;
        let err = c.validate().unwrap_err().to_string();
        assert!(
            err.contains("analytics.queue_capacity"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn test_anomaly_toml_absent_section_uses_defaults() {
        // A full, valid ProxyConfig whose serialized TOML has the [anomaly]
        // table removed must fall back to the historical defaults via the
        // `#[serde(default)]` on the `anomaly` field.
        let mut base = ProxyConfig::default();
        base.add_node("localhost:5432", "primary").unwrap();
        let mut val = toml::Value::try_from(&base).unwrap();
        val.as_table_mut().unwrap().remove("anomaly");
        assert!(
            val.get("anomaly").is_none(),
            "anomaly section should be absent for this test"
        );
        let s = toml::to_string(&val).unwrap();
        let cfg: ProxyConfig = toml::from_str(&s).unwrap();
        let a = AnomalyToml::default();
        assert_eq!(cfg.anomaly.rate_window_secs, a.rate_window_secs);
        assert_eq!(cfg.anomaly.max_seen_fingerprints, a.max_seen_fingerprints);
        assert_eq!(cfg.anomaly.emit_novel_queries, a.emit_novel_queries);
    }

    #[test]
    fn test_anomaly_toml_block_parses_and_overrides() {
        // A present [anomaly] block round-trips through a full ProxyConfig and
        // overrides every field.
        let mut base = ProxyConfig::default();
        base.add_node("localhost:5432", "primary").unwrap();
        base.anomaly = AnomalyToml {
            enabled: false,
            rate_window_secs: 30,
            spike_z_threshold: 4.5,
            auth_window_secs: 120,
            auth_critical_count: 20,
            auth_warning_count: 8,
            event_buffer_size: 4096,
            max_auth_windows: 77,
            emit_novel_queries: false,
            max_seen_fingerprints: 250_000,
        };
        let s = toml::to_string(&base).unwrap();
        assert!(s.contains("[anomaly]"), "serialized config: {s}");
        let cfg: ProxyConfig = toml::from_str(&s).unwrap();
        assert!(!cfg.anomaly.enabled);
        assert_eq!(cfg.anomaly.rate_window_secs, 30);
        assert_eq!(cfg.anomaly.spike_z_threshold, 4.5);
        assert_eq!(cfg.anomaly.auth_window_secs, 120);
        assert_eq!(cfg.anomaly.auth_critical_count, 20);
        assert_eq!(cfg.anomaly.auth_warning_count, 8);
        assert_eq!(cfg.anomaly.event_buffer_size, 4096);
        assert!(!cfg.anomaly.emit_novel_queries);
        assert_eq!(cfg.anomaly.max_seen_fingerprints, 250_000);
    }

    #[test]
    fn test_anomaly_toml_partial_block_fills_rest_from_defaults() {
        // A partial [anomaly] section overrides only the listed keys; the rest
        // fall back to the per-field serde defaults. Parsed as the section
        // struct directly (ProxyConfig's own top-level fields are required).
        let a: AnomalyToml = toml::from_str("spike_z_threshold = 5.0\n").unwrap();
        assert_eq!(a.spike_z_threshold, 5.0);
        assert_eq!(a.rate_window_secs, 60);
        assert_eq!(a.event_buffer_size, 1024);
        assert_eq!(a.max_seen_fingerprints, 100_000);
    }

    #[test]
    fn test_validate_rejects_degenerate_anomaly_values() {
        let base = || {
            let mut c = ProxyConfig::default();
            c.add_node("localhost:5432", "primary").unwrap();
            c
        };
        // Sanity: the untouched defaults validate.
        assert!(base().validate().is_ok());

        // rate_window_secs = 0 -> rejected with a clear message.
        let mut c = base();
        c.anomaly.rate_window_secs = 0;
        let err = c.validate().unwrap_err().to_string();
        assert!(
            err.contains("anomaly.rate_window_secs"),
            "unexpected error: {err}"
        );

        // auth_window_secs = 0 -> rejected.
        let mut c = base();
        c.anomaly.auth_window_secs = 0;
        assert!(c.validate().is_err());

        // event_buffer_size = 0 -> rejected.
        let mut c = base();
        c.anomaly.event_buffer_size = 0;
        assert!(c.validate().is_err());

        // max_seen_fingerprints = 0 -> rejected.
        let mut c = base();
        c.anomaly.max_seen_fingerprints = 0;
        assert!(c.validate().is_err());

        // non-finite / non-positive z threshold -> rejected.
        let mut c = base();
        c.anomaly.spike_z_threshold = 0.0;
        assert!(c.validate().is_err());
        let mut c = base();
        c.anomaly.spike_z_threshold = f64::NAN;
        assert!(c.validate().is_err());

        // warning count above critical count inverts the ladder -> rejected.
        let mut c = base();
        c.anomaly.auth_warning_count = 11;
        c.anomaly.auth_critical_count = 10;
        assert!(c.validate().is_err());

        // auth_critical_count = 0 would fire Critical on the first failed auth.
        let mut c = base();
        c.anomaly.auth_critical_count = 0;
        c.anomaly.auth_warning_count = 0; // keep warning <= critical
        let err = c.validate().unwrap_err().to_string();
        assert!(
            err.contains("anomaly.auth_critical_count"),
            "unexpected error: {err}"
        );
    }

    #[cfg(feature = "anomaly-detection")]
    #[test]
    fn test_anomaly_toml_to_anomaly_config_roundtrip() {
        // The conversion is field-for-field; defaults must equal the runtime
        // detector's own default, and explicit values must carry through.
        let default_rt = AnomalyToml::default().to_anomaly_config();
        let expected = crate::anomaly::AnomalyConfig::default();
        assert_eq!(default_rt.rate_window_secs, expected.rate_window_secs);
        assert_eq!(default_rt.spike_z_threshold, expected.spike_z_threshold);
        assert_eq!(default_rt.auth_window_secs, expected.auth_window_secs);
        assert_eq!(default_rt.auth_critical_count, expected.auth_critical_count);
        assert_eq!(default_rt.auth_warning_count, expected.auth_warning_count);
        assert_eq!(default_rt.event_buffer_size, expected.event_buffer_size);
        assert_eq!(default_rt.emit_novel_queries, expected.emit_novel_queries);
        assert_eq!(
            default_rt.max_seen_fingerprints,
            expected.max_seen_fingerprints
        );

        let toml = AnomalyToml {
            enabled: false,
            rate_window_secs: 15,
            spike_z_threshold: 2.5,
            auth_window_secs: 90,
            auth_critical_count: 12,
            auth_warning_count: 6,
            event_buffer_size: 2048,
            max_auth_windows: 77,
            emit_novel_queries: false,
            max_seen_fingerprints: 500_000,
        };
        let rt = toml.to_anomaly_config();
        assert!(!rt.enabled);
        assert_eq!(rt.rate_window_secs, 15);
        assert_eq!(rt.spike_z_threshold, 2.5);
        assert_eq!(rt.auth_window_secs, 90);
        assert_eq!(rt.auth_critical_count, 12);
        assert_eq!(rt.auth_warning_count, 6);
        assert_eq!(rt.event_buffer_size, 2048);
        assert!(!rt.emit_novel_queries);
        assert_eq!(rt.max_seen_fingerprints, 500_000);
    }

    #[test]
    fn test_validate_refuses_anonymous_nonloopback_admin() {
        let base = || {
            let mut c = ProxyConfig::default();
            c.add_node("localhost:5432", "primary").unwrap();
            c
        };
        // Loopback + no token: allowed (the default).
        let mut c = base();
        c.admin_address = "127.0.0.1:9090".to_string();
        assert!(c.validate().is_ok());
        // Non-loopback + no token: REFUSED.
        let mut c = base();
        c.admin_address = "0.0.0.0:9090".to_string();
        assert!(
            c.validate().is_err(),
            "anonymous 0.0.0.0 admin must be refused"
        );
        // Non-loopback + token: allowed.
        let mut c = base();
        c.admin_address = "0.0.0.0:9090".to_string();
        c.admin_token = Some("secret".to_string());
        assert!(c.validate().is_ok());
        // Non-loopback + explicit opt-in: allowed.
        let mut c = base();
        c.admin_address = "0.0.0.0:9090".to_string();
        c.admin_allow_insecure = true;
        assert!(c.validate().is_ok());
    }

    /// `check_timeout_secs >= check_interval_secs` is degraded but legal: the
    /// health checker skips ticks (`health_probe_skipped_inflight`) instead of
    /// stacking probes. validate() must warn, never reject — existing configs
    /// use this shape and must keep loading unchanged.
    #[test]
    fn test_validate_accepts_health_timeout_ge_interval() {
        let mut config = ProxyConfig::default();
        config.add_node("localhost:5432", "primary").unwrap();
        config.health.check_interval_secs = 2;
        config.health.check_timeout_secs = 5;
        assert!(config.validate().is_ok());
        config.health.check_timeout_secs = 2;
        assert!(config.validate().is_ok());
    }

    #[test]
    fn test_validate_rejects_zero_health_interval() {
        // A zero health-check interval panics tokio::time::interval; validation
        // must reject it up front rather than let the health task die silently.
        let mut config = ProxyConfig::default();
        config.add_node("localhost:5432", "primary").unwrap();
        config.health.check_interval_secs = 0;
        assert!(config.validate().is_err());
        config.health.check_interval_secs = 1;
        assert!(config.validate().is_ok());
    }

    // -------------------------------------------------------------------------
    // [limits] section (operational safety bounds, formerly hardcoded consts)
    // -------------------------------------------------------------------------

    #[test]
    fn test_limits_defaults_equal_prior_constants() {
        // Every default MUST reproduce the exact value the constant held in
        // src/server.rs, so an existing deployment with no `[limits]` block is
        // byte-for-byte unchanged.
        let l = LimitsToml::default();
        assert_eq!(l.max_cancel_keys, 100_000);
        assert_eq!(l.startup_timeout_secs, 30);
        assert_eq!(l.backend_write_timeout_secs, 30);
        assert_eq!(l.backend_read_timeout_secs, 30);
        assert_eq!(l.client_write_timeout_secs, 60);
        assert_eq!(l.reprepare_timeout_secs, 15);
        assert_eq!(l.max_prepared_statements, 8192);
        assert_eq!(l.max_prepared_bytes, 64 * 1024 * 1024);
        assert_eq!(l.max_pending_bytes, 64 * 1024 * 1024);
        // H-07: matches ProtocolCodec's frontend `max_message_size` (100 MiB).
        assert_eq!(l.max_backend_frame_bytes, 100 * 1024 * 1024);
        assert_eq!(l.backend_response_timeout_secs, 0, "off = prior behaviour");
        assert_eq!(l.tr_max_observation_bytes, 1024 * 1024);
        assert_eq!(l.max_total_idle_backend_conns, 8192);
        assert_eq!(l.pool_reap_interval_secs, 30);
        // The two opt-in bounds default to "off" so an existing config keeps
        // today's behaviour exactly: no client-connection cap, no idle timeout.
        assert_eq!(l.max_client_connections, 0);
        assert_eq!(l.client_idle_timeout_secs, 0);
        // In-session TR caps (documented defaults in config/proxy.full.toml).
        assert_eq!(l.tr_max_replay_statements, 1000);
        assert_eq!(l.tr_max_replay_bytes, 4 * 1024 * 1024);
        assert_eq!(l.tr_max_session_set_statements, 256);
        assert_eq!(l.tr_max_tracked_savepoints, 1024);
        assert_eq!(l.tr_max_cycle_statements, 16);
        // And the field on a default ProxyConfig matches.
        assert_eq!(
            ProxyConfig::default().limits.max_prepared_bytes,
            64 * 1024 * 1024
        );
    }

    #[test]
    fn test_limits_toml_partial_overrides_and_fills_defaults() {
        // Parsing a partial `[limits]` table (as `LimitsToml`) overrides the
        // listed keys and fills the rest from the per-field serde defaults.
        let limits: LimitsToml = toml::from_str(
            "startup_timeout_secs = 5\nmax_prepared_statements = 100\nmax_cancel_keys = 42\n",
        )
        .expect("parse partial LimitsToml");
        // Overridden.
        assert_eq!(limits.startup_timeout_secs, 5);
        assert_eq!(limits.max_prepared_statements, 100);
        assert_eq!(limits.max_cancel_keys, 42);
        // Untouched keys keep their const defaults.
        assert_eq!(limits.client_write_timeout_secs, 60);
        assert_eq!(limits.max_pending_bytes, 64 * 1024 * 1024);
        assert_eq!(limits.pool_reap_interval_secs, 30);
    }

    #[test]
    fn test_journal_toml_defaults_and_partial_overrides() {
        let base = || {
            let mut c = ProxyConfig::default();
            c.add_node("localhost:5432", "primary").unwrap();
            c
        };
        let j = JournalToml::default();
        assert_eq!(j.max_active_transactions, 50_000);
        assert_eq!(j.max_entries_per_transaction, 10_000);
        assert_eq!(j.max_bytes_per_transaction, 64 * 1024 * 1024);
        assert_eq!(j.max_committed_transactions, 50_000);
        assert_eq!(j.max_committed_bytes, 256 * 1024 * 1024);
        assert_eq!(j.max_statement_bytes, 1024 * 1024);
        assert_eq!(j.dir(), None, "memory-only by default");
        assert_eq!(j.fsync_policy(), JournalFsync::Interval);
        assert_eq!(j.fsync_interval_ms, 100);
        assert_eq!(j.writer_queue, 4096);

        let j: JournalToml = toml::from_str(
            "dir = \"/var/lib/helios/journal\"\nfsync = \"Commit\"\nmax_committed_transactions = 7\n",
        )
        .expect("parse partial JournalToml");
        assert_eq!(j.dir(), Some("/var/lib/helios/journal"));
        assert_eq!(j.fsync_policy(), JournalFsync::Commit);
        assert_eq!(j.max_committed_transactions, 7);
        assert_eq!(j.segment_bytes, 64 * 1024 * 1024);

        // Full config path: an absent [journal] section is the defaults.
        let cfg = base();
        assert_eq!(cfg.journal.max_active_transactions, 50_000);
        assert!(cfg.validate().is_ok());
    }

    #[test]
    fn test_journal_toml_validation_rejects_zero_and_bad_fsync() {
        let base = || {
            let mut c = ProxyConfig::default();
            c.add_node("localhost:5432", "primary").unwrap();
            c
        };
        let mut cfg = base();
        cfg.journal.max_committed_transactions = 0;
        let err = cfg.validate().unwrap_err().to_string();
        assert!(err.contains("journal.max_committed_transactions"), "{err}");

        let mut cfg = base();
        cfg.journal.fsync = "sometimes".into();
        let err = cfg.validate().unwrap_err().to_string();
        assert!(err.contains("journal.fsync"), "{err}");

        let mut cfg = base();
        cfg.journal.fsync_interval_ms = 0;
        let err = cfg.validate().unwrap_err().to_string();
        assert!(err.contains("fsync_interval_ms"), "{err}");

        let mut cfg = base();
        cfg.journal.fsync = "none".into();
        cfg.journal.fsync_interval_ms = 0;
        assert!(
            cfg.validate().is_ok(),
            "interval only matters for fsync = interval"
        );

        let mut cfg = base();
        cfg.journal.retain_bytes = 0;
        assert!(cfg.validate().is_err());
    }

    #[test]
    fn test_proxyconfig_partial_limits_section_overrides() {
        // Full ProxyConfig load path: a `[limits]` section with only some keys
        // set overrides those and defaults the rest. Built from a serialized
        // default config so the required non-limits fields are all present.
        let mut val = toml::Value::try_from(ProxyConfig::default()).unwrap();
        let mut partial = toml::value::Table::new();
        partial.insert("startup_timeout_secs".into(), toml::Value::Integer(5));
        partial.insert("max_cancel_keys".into(), toml::Value::Integer(42));
        val.as_table_mut()
            .unwrap()
            .insert("limits".into(), toml::Value::Table(partial));
        let text = toml::to_string(&val).unwrap();
        let cfg: ProxyConfig = toml::from_str(&text).expect("parse config with partial [limits]");
        assert_eq!(cfg.limits.startup_timeout_secs, 5);
        assert_eq!(cfg.limits.max_cancel_keys, 42);
        // Unset key defaults.
        assert_eq!(cfg.limits.client_write_timeout_secs, 60);
    }

    #[test]
    fn test_proxyconfig_absent_limits_section_is_default() {
        // A config with NO `[limits]` table at all → the whole section defaults
        // (the `#[serde(default)]` on the field). Built by stripping `limits`
        // from a serialized default config.
        let mut val = toml::Value::try_from(ProxyConfig::default()).unwrap();
        val.as_table_mut().unwrap().remove("limits");
        assert!(val.as_table().unwrap().get("limits").is_none());
        let text = toml::to_string(&val).unwrap();
        let cfg: ProxyConfig = toml::from_str(&text).expect("parse config without [limits]");
        assert_eq!(cfg.limits.startup_timeout_secs, 30);
        assert_eq!(cfg.limits.max_total_idle_backend_conns, 8192);
        assert_eq!(cfg.limits.pool_reap_interval_secs, 30);
        assert_eq!(cfg.limits.max_client_connections, 0);
        assert_eq!(cfg.limits.client_idle_timeout_secs, 0);
    }

    #[test]
    fn test_limits_client_cap_and_idle_timeout_parse_and_validate() {
        // Both keys are opt-in: parse from a partial [limits] table, and a
        // non-zero value validates.
        let limits: LimitsToml =
            toml::from_str("max_client_connections = 500\nclient_idle_timeout_secs = 120\n")
                .expect("parse partial LimitsToml");
        assert_eq!(limits.max_client_connections, 500);
        assert_eq!(limits.client_idle_timeout_secs, 120);
        // Untouched keys keep their defaults.
        assert_eq!(limits.startup_timeout_secs, 30);

        let mut c = ProxyConfig::default();
        c.add_node("localhost:5432", "primary").unwrap();
        c.limits = limits;
        assert!(c.validate().is_ok());
    }

    #[test]
    fn test_validate_accepts_zero_client_cap_and_idle_timeout() {
        // 0 means "unlimited"/"disabled" for these two (unlike every other
        // [limits] key, where 0 disables a safety bound and is rejected), so
        // the default config must validate.
        let mut c = ProxyConfig::default();
        c.add_node("localhost:5432", "primary").unwrap();
        c.limits.max_client_connections = 0;
        c.limits.client_idle_timeout_secs = 0;
        assert!(c.validate().is_ok());
    }

    #[test]
    fn test_validate_rejects_out_of_range_client_cap_and_idle_timeout() {
        let base = || {
            let mut c = ProxyConfig::default();
            c.add_node("localhost:5432", "primary").unwrap();
            c
        };
        // An idle timeout beyond the 1-year ceiling would overflow the
        // `Instant + Duration` deadline computed in the query loop.
        let mut c = base();
        c.limits.client_idle_timeout_secs = MAX_LIMIT_SECS + 1;
        let err = c.validate().unwrap_err().to_string();
        assert!(
            err.contains("limits.client_idle_timeout_secs"),
            "unexpected error: {err}"
        );
        // A cap above Semaphore::MAX_PERMITS would panic Semaphore::new.
        let mut c = base();
        c.limits.max_client_connections = tokio::sync::Semaphore::MAX_PERMITS + 1;
        let err = c.validate().unwrap_err().to_string();
        assert!(
            err.contains("limits.max_client_connections"),
            "unexpected error: {err}"
        );
        // The boundary values are accepted.
        let mut c = base();
        c.limits.client_idle_timeout_secs = MAX_LIMIT_SECS;
        c.limits.max_client_connections = tokio::sync::Semaphore::MAX_PERMITS;
        assert!(c.validate().is_ok());
    }

    #[test]
    fn test_validate_rejects_zero_limits() {
        let base = || {
            let mut c = ProxyConfig::default();
            c.add_node("localhost:5432", "primary").unwrap();
            c
        };
        // A pristine config validates.
        assert!(base().validate().is_ok());

        // Each timeout at 0 is rejected.
        let mut c = base();
        c.limits.startup_timeout_secs = 0;
        assert!(
            c.validate().is_err(),
            "zero startup_timeout must be rejected"
        );

        let mut c = base();
        c.limits.backend_write_timeout_secs = 0;
        assert!(c.validate().is_err());

        let mut c = base();
        c.limits.client_write_timeout_secs = 0;
        assert!(c.validate().is_err());

        let mut c = base();
        c.limits.reprepare_timeout_secs = 0;
        assert!(c.validate().is_err());

        let mut c = base();
        c.limits.pool_reap_interval_secs = 0;
        assert!(c.validate().is_err());

        // Each cap at 0 is rejected.
        let mut c = base();
        c.limits.max_cancel_keys = 0;
        assert!(c.validate().is_err());

        let mut c = base();
        c.limits.max_prepared_statements = 0;
        assert!(c.validate().is_err());

        let mut c = base();
        c.limits.max_prepared_bytes = 0;
        assert!(c.validate().is_err());

        let mut c = base();
        c.limits.max_pending_bytes = 0;
        assert!(c.validate().is_err());

        let mut c = base();
        c.limits.max_total_idle_backend_conns = 0;
        assert!(c.validate().is_err());

        let mut c = base();
        c.limits.tr_max_replay_statements = 0;
        assert!(c.validate().is_err());

        let mut c = base();
        c.limits.tr_max_replay_bytes = 0;
        assert!(c.validate().is_err());

        let mut c = base();
        c.limits.tr_max_session_set_statements = 0;
        assert!(c.validate().is_err());
        c.limits.max_backend_frame_bytes = 4;
        assert!(c.validate().is_err());

        let mut c = base();
        c.limits.tr_max_session_set_statements = 0;
        assert!(c.validate().is_err());

        let mut c = base();
        c.limits.tr_max_tracked_savepoints = 0;
        assert!(c.validate().is_err());

        let mut c = base();
        c.limits.tr_max_cycle_statements = 0;
        assert!(c.validate().is_err());
        c.limits.tr_max_cycle_statements = 257;
        assert!(c.validate().is_err());
        c.limits.tr_max_cycle_statements = 256;
        assert!(c.validate().is_ok());
    }

    #[test]
    fn backend_semaphore_caps_validate_before_runtime_construction() {
        let max = tokio::sync::Semaphore::MAX_PERMITS;
        let cases: [InvalidCase; 3] = [
            ("nodes.max_connections", |c| {
                c.nodes[0].max_connections = tokio::sync::Semaphore::MAX_PERMITS + 1;
            }),
            ("limits.max_concurrent_reconnects_per_node", |c| {
                c.limits.max_concurrent_reconnects_per_node =
                    tokio::sync::Semaphore::MAX_PERMITS + 1;
            }),
            ("pool.max_connections", |c| {
                c.pool.max_connections = tokio::sync::Semaphore::MAX_PERMITS + 1;
            }),
        ];
        for (key, invalidate) in cases {
            let mut config = ProxyConfig::default();
            config.add_node("127.0.0.1:5432", "primary").unwrap();
            invalidate(&mut config);
            let error = config.validate().unwrap_err().to_string();
            assert!(
                error.contains(key) && error.contains(&max.to_string()),
                "{error}"
            );
        }
        let mut config = ProxyConfig::default();
        config.add_node("127.0.0.1:5432", "primary").unwrap();
        config.nodes[0].max_connections = max;
        config.pool.max_connections = max;
        config.limits.max_concurrent_reconnects_per_node = max;
        assert!(config.validate().is_ok());
        config.nodes[0].max_connections = 0;
        config.limits.max_concurrent_reconnects_per_node = 0;
        assert!(
            config.validate().is_ok(),
            "zero keeps node/reconnect caps disabled"
        );
    }

    #[test]
    fn cache_dependency_limit_is_known_positive_and_layout_bounded() {
        assert_eq!(
            CacheToml::default().max_dependency_tables,
            DEFAULT_CACHE_MAX_DEPENDENCY_TABLES
        );
        let source = r#"[[nodes]]
host = "db"
role = "primary"
[cache]
max_dependency_tables = 2
"#;
        let (mut config, ignored) = deserialize_reporting_ignored_paths(source).unwrap();
        assert!(ignored.is_empty());
        assert_eq!(config.cache.max_dependency_tables, 2);
        assert!(config.validate().is_ok());
        for invalid in [0, isize::MAX as usize / std::mem::size_of::<String>() + 1] {
            config.cache.max_dependency_tables = invalid;
            assert!(config
                .validate()
                .unwrap_err()
                .to_string()
                .contains("cache.max_dependency_tables"));
        }
    }

    #[test]
    fn copy_idle_timeout_is_optional_bounded_and_known() {
        assert_eq!(LimitsToml::default().copy_idle_timeout_secs, 0);
        let source =
            "[[nodes]]\nhost = \"db\"\nrole = \"primary\"\n[limits]\ncopy_idle_timeout_secs = 1\n";
        let (mut config, ignored) = deserialize_reporting_ignored_paths(source).unwrap();
        assert!(ignored.is_empty(), "{ignored:?}");
        assert_eq!(config.limits.copy_idle_timeout_secs, 1);
        assert!(config.validate().is_ok());
        config.limits.copy_idle_timeout_secs = MAX_LIMIT_SECS;
        assert!(config.validate().is_ok());
        config.limits.copy_idle_timeout_secs += 1;
        assert!(config
            .validate()
            .unwrap_err()
            .to_string()
            .contains("limits.copy_idle_timeout_secs"));
    }

    #[test]
    fn node_max_connections_and_slot_wait_parse_and_validate() {
        let toml = "[[nodes]]\nhost = \"db\"\nport = 5432\nrole = \"primary\"\nmax_connections = 40\n\n[limits]\nbackend_slot_wait_ms = 250\n";
        let c: ProxyConfig = toml::from_str(toml).expect("parse");
        assert_eq!(c.nodes[0].max_connections, 40);
        assert_eq!(c.limits.backend_slot_wait_ms, 250);
        assert_eq!(
            c.limits.max_concurrent_reconnects_per_node, 16,
            "an absent key takes the default"
        );
        assert!(c.validate().is_ok());
        assert_eq!(LimitsToml::default().backend_slot_wait_ms, 5000);
        assert_eq!(LimitsToml::default().startup_node_wait_ms, 5000);
        assert_eq!(LimitsToml::default().max_concurrent_reconnects_per_node, 16);
        let off: ProxyConfig = toml::from_str(
            "[[nodes]]\nhost = \"db\"\nrole = \"primary\"\n\n[limits]\nmax_concurrent_reconnects_per_node = 0\n",
        )
        .expect("parse");
        assert_eq!(off.limits.max_concurrent_reconnects_per_node, 0);
        assert_eq!(
            NodeConfig::default().max_connections,
            0,
            "unlimited by default"
        );
        let mut c = c;
        c.limits.backend_slot_wait_ms = 0;
        assert!(c
            .validate()
            .unwrap_err()
            .to_string()
            .contains("backend_slot_wait_ms"));
    }

    /// `[limits] startup_node_wait_ms` parses, defaults to 5000 ms, accepts 0
    /// (refuse at once) and the 10-minute bound, and rejects anything above the
    /// bound with an error that names the key.
    #[test]
    fn startup_node_wait_parses_defaults_and_validates() {
        let base = "[[nodes]]\nhost = \"db\"\nport = 5432\nrole = \"primary\"\n";
        let absent: ProxyConfig = toml::from_str(base).expect("parse");
        assert_eq!(absent.limits.startup_node_wait_ms, 5000);
        assert!(absent.validate().is_ok());

        let off: ProxyConfig =
            toml::from_str(&format!("{base}\n[limits]\nstartup_node_wait_ms = 0\n"))
                .expect("parse");
        assert_eq!(off.limits.startup_node_wait_ms, 0);
        assert!(off.validate().is_ok(), "0 is the pre-wait behaviour");

        let max: ProxyConfig = toml::from_str(&format!(
            "{base}\n[limits]\nstartup_node_wait_ms = {MAX_STARTUP_NODE_WAIT_MS}\n"
        ))
        .expect("parse");
        assert!(max.validate().is_ok(), "the bound itself is accepted");

        let mut over: ProxyConfig = toml::from_str(base).expect("parse");
        over.limits.startup_node_wait_ms = MAX_STARTUP_NODE_WAIT_MS + 1;
        let err = over.validate().unwrap_err().to_string();
        assert!(err.contains("startup_node_wait_ms"), "{err}");
    }

    /// ac858d61400b: `[limits] backend_cancel_timeout_ms` bounds every
    /// CancelRequest the proxy sends a backend; 0 (which would never send
    /// one) and anything past a year are refused.
    #[test]
    fn backend_cancel_timeout_parses_and_validates() {
        assert_eq!(LimitsToml::default().backend_cancel_timeout_ms, 5000);
        let mut c: ProxyConfig = toml::from_str(
            "[[nodes]]\nhost = \"db\"\nrole = \"primary\"\n\n[limits]\nbackend_cancel_timeout_ms = 250\n",
        )
        .expect("parse");
        assert_eq!(c.limits.backend_cancel_timeout_ms, 250);
        assert!(c.validate().is_ok());
        for bad in [0, MAX_LIMIT_SECS * 1000 + 1] {
            c.limits.backend_cancel_timeout_ms = bad;
            assert!(
                c.validate()
                    .unwrap_err()
                    .to_string()
                    .contains("limits.backend_cancel_timeout_ms"),
                "{bad}"
            );
        }
        c.limits.backend_cancel_timeout_ms = MAX_LIMIT_SECS * 1000;
        assert!(c.validate().is_ok());
    }

    /// ac858d61400b: `[limits] client_tcp_keepalive_secs` enables TCP
    /// keepalive on client sockets by default; 0 turns it off, and a value
    /// no socket accepts is refused.
    #[test]
    fn client_tcp_keepalive_parses_and_validates() {
        assert_eq!(LimitsToml::default().client_tcp_keepalive_secs, 60);
        let mut c: ProxyConfig = toml::from_str(
            "[[nodes]]\nhost = \"db\"\nrole = \"primary\"\n\n[limits]\nclient_tcp_keepalive_secs = 15\n",
        )
        .expect("parse");
        assert_eq!(c.limits.client_tcp_keepalive_secs, 15);
        assert!(c.validate().is_ok());
        for ok in [0, MAX_TCP_KEEPALIVE_SECS] {
            c.limits.client_tcp_keepalive_secs = ok;
            assert!(c.validate().is_ok(), "{ok}");
        }
        c.limits.client_tcp_keepalive_secs = MAX_TCP_KEEPALIVE_SECS + 1;
        assert!(c
            .validate()
            .unwrap_err()
            .to_string()
            .contains("limits.client_tcp_keepalive_secs"));
    }

    #[test]
    fn test_limits_latency_buckets_parse_and_validate() {
        let limits: LimitsToml =
            toml::from_str("latency_buckets_ms = [0.5, 5, 50]\n").expect("parse buckets");
        assert_eq!(limits.latency_buckets_ms, vec![0.5, 5.0, 50.0]);
        assert_eq!(
            LimitsToml::default().latency_buckets_ms,
            crate::metrics_hist::default_latency_buckets_ms()
        );
        let mut c = ProxyConfig::default();
        c.add_node("localhost:5432", "primary").unwrap();
        c.limits.latency_buckets_ms = vec![10.0, 5.0];
        assert!(c.validate().is_err());
        c.limits.latency_buckets_ms = Vec::new();
        assert!(c.validate().is_err());
        c.limits.latency_buckets_ms = vec![1.0, 10.0];
        assert!(c.validate().is_ok());
    }

    #[test]
    fn cache_logical_source_validation() {
        let base = || {
            let mut c = ProxyConfig::default();
            c.add_node("localhost:5432", "primary").unwrap();
            c.cache.enabled = true;
            c.cache.invalidation_source = CacheInvalidationSource::Logical;
            c.cache.logical_dsn = "host=pg-a user=repl dbname=app".into();
            c
        };
        assert!(base().validate().is_ok());
        let mut c = base();
        c.cache.logical_slot = "Bad-Slot".into();
        assert!(c
            .validate()
            .unwrap_err()
            .to_string()
            .contains("cache.logical_slot"));
        let mut c = base();
        c.cache.logical_feedback_ms = 0;
        assert!(c.validate().is_err());
        #[cfg(feature = "query-cache")]
        {
            let mut c = base();
            c.cache.logical_dsn = "user=repl".into();
            assert!(c
                .validate()
                .unwrap_err()
                .to_string()
                .contains("logical_dsn"));
        }
        // The default source needs none of it.
        let mut c = base();
        c.cache.invalidation_source = CacheInvalidationSource::Proxy;
        c.cache.logical_dsn.clear();
        assert!(c.validate().is_ok());
        let parsed: CacheToml = toml::from_str(
            "enabled = true\ninvalidation_source = \"logical\"\nlogical_dsn = \"host=h user=u\"\n",
        )
        .unwrap();
        assert_eq!(parsed.invalidation_source, CacheInvalidationSource::Logical);
        assert_eq!(parsed.logical_feedback_ms, 1000);
        assert_eq!(parsed.logical_slot, "heliosdb_proxy_cache");
    }

    #[test]
    fn test_limits_tr_caps_parse_from_toml() {
        let limits: LimitsToml =
            toml::from_str("tr_max_replay_statements = 5\ntr_max_replay_bytes = 1024\n")
                .expect("parse partial LimitsToml");
        assert_eq!(limits.tr_max_replay_statements, 5);
        assert_eq!(limits.tr_max_replay_bytes, 1024);
        // Untouched key keeps its default.
        assert_eq!(limits.tr_max_session_set_statements, 256);
        assert_eq!(limits.tr_max_tracked_savepoints, 1024);
    }

    #[test]
    fn test_validate_rejects_over_bound_limit_secs() {
        let base = || {
            let mut c = ProxyConfig::default();
            c.add_node("localhost:5432", "primary").unwrap();
            c
        };
        // A value at the ceiling is accepted; one past it is rejected because it
        // would overflow the connect-time `Instant + Duration` and panic the
        // per-connection task.
        let mut c = base();
        c.limits.startup_timeout_secs = MAX_LIMIT_SECS;
        assert!(
            c.validate().is_ok(),
            "startup_timeout_secs at MAX_LIMIT_SECS must be accepted"
        );

        // Every `*_secs` key that feeds a Duration/Instant must reject u64::MAX.
        let mut c = base();
        c.limits.startup_timeout_secs = u64::MAX;
        assert!(
            c.validate().is_err(),
            "over-bound startup_timeout_secs must be rejected"
        );

        let mut c = base();
        c.limits.backend_write_timeout_secs = MAX_LIMIT_SECS + 1;
        assert!(c.validate().is_err());

        let mut c = base();
        c.limits.backend_read_timeout_secs = u64::MAX;
        assert!(c.validate().is_err());

        let mut c = base();
        c.limits.client_write_timeout_secs = u64::MAX;
        assert!(c.validate().is_err());

        let mut c = base();
        c.limits.reprepare_timeout_secs = u64::MAX;
        assert!(c.validate().is_err());

        let mut c = base();
        c.limits.pool_reap_interval_secs = u64::MAX;
        assert!(c.validate().is_err());
    }

    #[test]
    fn test_validate_edge_disabled_section_is_inert() {
        // The default [edge] section (enabled = false) must never affect
        // validation, whatever features the binary was built with.
        let mut config = ProxyConfig::default();
        config.add_node("localhost:5432", "primary").unwrap();
        assert!(!config.edge.enabled);
        assert!(config.validate().is_ok());
    }

    #[test]
    fn test_validate_edge_enabled_requires_feature() {
        let mut config = ProxyConfig::default();
        config.add_node("localhost:5432", "primary").unwrap();
        config.edge.enabled = true;
        // role=home needs nothing beyond the compile-time feature.
        if cfg!(feature = "edge-proxy") {
            assert!(config.validate().is_ok());
        } else {
            assert!(
                config.validate().is_err(),
                "edge.enabled on a build without the edge-proxy feature must be refused"
            );
        }
    }

    #[cfg(feature = "edge-proxy")]
    #[test]
    fn test_validate_edge_rejects_zero_intervals() {
        // Zero GC cadence panics tokio::time::interval; zero liveness
        // window prunes every edge on the first sweep. Both refused.
        let base = || {
            let mut c = ProxyConfig::default();
            c.add_node("localhost:5432", "primary").unwrap();
            c.edge.enabled = true;
            c
        };
        let mut c = base();
        c.edge.subscribe_gc_secs = 0;
        assert!(c.validate().is_err());
        let mut c = base();
        c.edge.liveness_window_secs = 0;
        assert!(c.validate().is_err());
        // Only enforced when the section is enabled: an inert config
        // with odd values must not fail validation.
        let mut c = base();
        c.edge.enabled = false;
        c.edge.subscribe_gc_secs = 0;
        assert!(c.validate().is_ok());
    }

    #[cfg(feature = "edge-proxy")]
    #[test]
    fn test_validate_edge_role_requires_home_url() {
        let base = || {
            let mut c = ProxyConfig::default();
            c.add_node("localhost:5432", "primary").unwrap();
            c.edge.enabled = true;
            c.edge.role = crate::edge::EdgeRole::Edge;
            c
        };
        // role=edge without home_url: refused, and the message says why.
        let c = base();
        let err = c.validate().unwrap_err().to_string();
        assert!(err.contains("home_url"), "unexpected error: {}", err);
        // role=edge + home_url (+ the node from base): allowed.
        let mut c = base();
        c.edge.home_url = "http://home-proxy:9090".to_string();
        assert!(c.validate().is_ok());
    }

    #[cfg(feature = "edge-proxy")]
    #[test]
    fn test_validate_edge_zero_ttl_refused_when_enabled() {
        let mut c = ProxyConfig::default();
        c.add_node("localhost:5432", "primary").unwrap();
        c.edge.enabled = true;
        c.edge.default_ttl_secs = 0;
        let err = c.validate().unwrap_err().to_string();
        assert!(
            err.contains("default_ttl_secs"),
            "unexpected error: {}",
            err
        );
        // Inert section: odd values tolerated when disabled.
        c.edge.enabled = false;
        assert!(c.validate().is_ok());
    }

    #[cfg(feature = "edge-proxy")]
    #[test]
    fn test_validate_edge_token_requires_https_home_url() {
        let base = || {
            let mut c = ProxyConfig::default();
            c.add_node("localhost:5432", "primary").unwrap();
            c.edge.enabled = true;
            c.edge.role = crate::edge::EdgeRole::Edge;
            c.edge.home_url = "http://home-proxy:9090".to_string();
            c
        };
        // Tokenless plain-http: fine (no credential to leak).
        assert!(base().validate().is_ok());
        // Token over plain http: refused, message names both remedies.
        let mut c = base();
        c.edge.auth_token = "secret".to_string();
        let err = c.validate().unwrap_err().to_string();
        assert!(err.contains("https"), "unexpected error: {}", err);
        assert!(err.contains("allow_insecure_home_url"), "{}", err);
        // Explicit opt-out for private links: allowed.
        let mut c = base();
        c.edge.auth_token = "secret".to_string();
        c.edge.allow_insecure_home_url = true;
        assert!(c.validate().is_ok());
        // Token over https: allowed.
        let mut c = base();
        c.edge.auth_token = "secret".to_string();
        c.edge.home_url = "https://home-proxy:9090".to_string();
        assert!(c.validate().is_ok());
    }

    /// O1: the shared response-capture ceiling defaults to 4 MiB, round-trips
    /// through TOML, and a zero (which would silently make every response
    /// uncacheable) is rejected.
    #[test]
    fn test_validate_max_cacheable_response_bytes() {
        let mut c = ProxyConfig::default();
        c.add_node("localhost:5432", "primary").unwrap();
        assert_eq!(c.cache.max_cacheable_response_bytes, 4 * 1024 * 1024);
        assert!(c.validate().is_ok());

        c.cache.max_cacheable_response_bytes = 0;
        let err = c.validate().unwrap_err().to_string();
        assert!(
            err.contains("cache.max_cacheable_response_bytes"),
            "unexpected error: {}",
            err
        );

        // An existing config without the key keeps the documented default.
        let parsed: CacheToml = toml::from_str("enabled = true\nttl_secs = 30\n").unwrap();
        assert_eq!(parsed.max_cacheable_response_bytes, 4 * 1024 * 1024);
        let parsed: CacheToml = toml::from_str("max_cacheable_response_bytes = 8192\n").unwrap();
        assert_eq!(parsed.max_cacheable_response_bytes, 8192);
    }

    #[test]
    fn the_extended_protocol_cache_asks_for_a_hint_unless_told_otherwise() {
        use ExtendedProtocolCache::{Hint, Off, On};
        let parsed: CacheToml = toml::from_str("").unwrap();
        assert_eq!(parsed.extended_protocol, Hint);
        for (text, expected) in [
            ("false", Off),
            ("\"off\"", Off),
            ("\"hint\"", Hint),
            ("true", On),
            ("\"on\"", On),
        ] {
            let parsed: CacheToml =
                toml::from_str(&format!("extended_protocol = {text}\n")).unwrap();
            assert_eq!(parsed.extended_protocol, expected, "{text}");
            let written = toml::to_string(&parsed).unwrap();
            let again: CacheToml = toml::from_str(&written).unwrap();
            assert_eq!(again.extended_protocol, expected, "{written}");
        }
        for text in ["\"yes\"", "\"ON\"", "1"] {
            assert!(
                toml::from_str::<CacheToml>(&format!("extended_protocol = {text}\n")).is_err(),
                "{text}"
            );
        }
    }

    #[test]
    fn the_settings_proof_is_reused_for_a_second_by_default_and_bounded() {
        let parsed: CacheToml = toml::from_str("").unwrap();
        assert_eq!(parsed.proof_ttl_ms, 1000);
        let parsed: CacheToml = toml::from_str("proof_ttl_ms = 0\n").unwrap();
        assert_eq!(parsed.proof_ttl_ms, 0);
        let mut config = ProxyConfig::default();
        config.add_node("localhost:5432", "primary").unwrap();
        config.cache.proof_ttl_ms = MAX_PROOF_TTL_MS;
        assert!(config.validate().is_ok());
        config.cache.proof_ttl_ms = MAX_PROOF_TTL_MS + 1;
        let err = config.validate().unwrap_err().to_string();
        assert!(err.contains("cache.proof_ttl_ms"), "{err}");
    }

    #[test]
    fn effective_scope_config_defaults_and_bounds() {
        let parsed: CacheToml = toml::from_str("").unwrap();
        assert!(!parsed.backend_context_immutable);
        assert_eq!(parsed.max_backend_context_bytes, 512 * 1024);
        let parsed: CacheToml =
            toml::from_str("backend_context_immutable = true\nmax_backend_context_bytes = 8192\n")
                .unwrap();
        assert!(parsed.backend_context_immutable);
        assert_eq!(parsed.max_backend_context_bytes, 8192);
        let mut config = ProxyConfig::default();
        config.add_node("localhost:5432", "primary").unwrap();
        config.cache.max_backend_context_bytes = 0;
        assert!(config
            .validate()
            .unwrap_err()
            .to_string()
            .contains("cache.max_backend_context_bytes"));
    }

    /// `[cache] extra_volatile_functions` (Sprinter 87c5caf119f8): a list of
    /// names or prefixes, empty by default, documented (no ignored-key
    /// warning), and every entry validated as an ASCII name or prefix with no
    /// whitespace or control characters. An error names the key.
    #[test]
    fn extra_volatile_functions_parse_and_validate() {
        let node = "[[nodes]]\nhost = \"db\"\nrole = \"primary\"\n";
        let (config, ignored) = deserialize_reporting_ignored_paths(&format!(
            "[cache]\nextra_volatile_functions = [\"my_clock\", \"Audit_\"]\n{node}"
        ))
        .unwrap();
        assert!(ignored.is_empty(), "{ignored:?}");
        assert_eq!(
            config.cache.extra_volatile_functions,
            ["my_clock", "Audit_"]
        );
        assert!(config.cache.validate_semantic_and_tables().is_ok());
        assert!(CacheToml::default().extra_volatile_functions.is_empty());
        assert!(known_config_keys().contains("cache.extra_volatile_functions"));
        for bad in ["\"\"", "\"my clock\"", "\"caf\\u00e9\"", "\"tab\\there\""] {
            let cache: CacheToml =
                toml::from_str(&format!("extra_volatile_functions = [{bad}]")).unwrap();
            let err = cache
                .validate_semantic_and_tables()
                .unwrap_err()
                .to_string();
            assert!(
                err.contains("cache.extra_volatile_functions"),
                "{bad}: {err}"
            );
        }
    }

    const CACHE_KEYS_TOML: &str = r#"
enabled = true
l1_max_entries = 64
l1_max_bytes = 1048576
l2_max_bytes = 8388608
l2_evict_headroom_pct = 12
l2_compression = "zstd"
l2_compression_min_bytes = 512
l2_zstd_level = 7
semantic_enabled = true
semantic_match = "canonical"
semantic_similarity_threshold = 0.9
semantic_max_entries = 77
semantic_max_variants = 3
semantic_max_bytes = 4096
semantic_ttl_secs = 120
semantic_embedding_endpoint = "https://embed.example:8443/v1/"
semantic_embedding_model = "nomic-embed-text"
semantic_embedding_dim = 768
semantic_embedding_timeout_ms = 250
semantic_embedding_concurrency = 2
semantic_embedding_retry_secs = 9
semantic_max_statement_bytes = 2048
refresh_ahead_ratio = 0.8
refresh_ahead_claim_timeout_ms = 1500
heatmap_enabled = true
heatmap_bucket_secs = 60
heatmap_buckets = 30
heatmap_max_tables = 50
heatmap_min_samples = 7
exclude_tables = ["Secret", "audit_log", "secret"]

[[tables]]
name = "Orders"
ttl_secs = 3600

[[tables]]
name = "prices"
ttl_secs = 10

[[tables]]
name = "payroll"
exclude = true
"#;

    #[test]
    fn cache_semantic_and_table_keys_round_trip() {
        let d = CacheToml::default();
        assert!(!d.semantic_enabled);
        assert_eq!(d.semantic_match, SemanticMatch::Verbatim);
        assert_eq!(d.semantic_similarity_threshold, 1.0);
        assert_eq!(d.semantic_max_entries, 5000);
        assert_eq!(d.semantic_max_variants, 16);
        assert_eq!(d.semantic_max_bytes, 64 * 1024 * 1024);
        assert_eq!(d.semantic_ttl_secs, 3600);
        assert_eq!(d.semantic_embedding_endpoint, "http://localhost:11434");
        assert_eq!(d.semantic_embedding_model, "all-minilm");
        assert_eq!(d.semantic_embedding_dim, 384);
        assert_eq!(d.semantic_embedding_timeout_ms, 5000);
        assert_eq!(d.semantic_embedding_concurrency, 4);
        assert_eq!(d.semantic_embedding_retry_secs, 30);
        assert_eq!(d.semantic_max_statement_bytes, 16 * 1024);
        assert_eq!(d.refresh_ahead_ratio, 0.0);
        assert_eq!(d.refresh_ahead_claim_timeout_ms, 5000);
        assert!(!d.heatmap_enabled);
        assert_eq!(d.heatmap_bucket_secs, 300);
        assert_eq!(d.heatmap_buckets, 288);
        assert_eq!(d.heatmap_max_tables, 1024);
        assert_eq!(d.heatmap_min_samples, 100);
        assert!(d.exclude_tables.is_empty() && d.tables.is_empty());
        assert!(d.validate_semantic_and_tables().is_ok());
        assert!(d.validate_refresh_ahead().is_ok());
        assert!(d.validate_heatmap().is_ok());

        let text = format!("[cache]{CACHE_KEYS_TOML}").replace("[[tables]]", "[[cache.tables]]");
        let (config, ignored) = deserialize_reporting_ignored_paths(&format!(
            "{text}\n[[nodes]]\nhost = \"db\"\nrole = \"primary\"\n"
        ))
        .unwrap();
        assert!(ignored.is_empty(), "{ignored:?}");
        let c = &config.cache;
        assert!(c.semantic_enabled);
        assert_eq!(c.semantic_match, SemanticMatch::Canonical);
        assert_eq!(c.semantic_similarity_threshold, 0.9);
        assert_eq!(c.semantic_max_entries, 77);
        assert_eq!(c.semantic_max_variants, 3);
        assert_eq!(c.semantic_max_bytes, 4096);
        assert_eq!(c.semantic_ttl_secs, 120);
        assert_eq!(
            c.semantic_embedding_endpoint,
            "https://embed.example:8443/v1/"
        );
        assert_eq!(c.semantic_embedding_model, "nomic-embed-text");
        assert_eq!(c.semantic_embedding_dim, 768);
        assert_eq!(c.semantic_embedding_timeout_ms, 250);
        assert_eq!(c.semantic_embedding_concurrency, 2);
        assert_eq!(c.semantic_embedding_retry_secs, 9);
        assert_eq!(c.semantic_max_statement_bytes, 2048);
        assert_eq!(c.refresh_ahead_ratio, 0.8);
        assert_eq!(c.refresh_ahead_claim_timeout_ms, 1500);
        assert!(c.heatmap_enabled);
        assert_eq!(c.heatmap_bucket_secs, 60);
        assert_eq!(c.heatmap_buckets, 30);
        assert_eq!(c.heatmap_max_tables, 50);
        assert_eq!(c.heatmap_min_samples, 7);
        assert_eq!(c.tables.len(), 3);
        assert_eq!(c.tables[0].ttl_secs, Some(3600));
        assert!(c.tables[2].exclude && c.tables[2].ttl_secs.is_none());
        assert_eq!(c.excluded_table_names(), ["audit_log", "payroll", "secret"]);
        config.validate().unwrap();
        // The section serialises back (arrays of tables last) and re-reads
        // to the same value.
        let back: CacheToml = toml::from_str(&toml::to_string(c).unwrap()).unwrap();
        assert_eq!(&back, c);
        // A missing name is a parse error, not an ignored key.
        assert!(toml::from_str::<CacheToml>("[[tables]]\nttl_secs = 5\n").is_err());
    }

    /// The tier sizes and L2 compression keys (7c860e8a2e14): the defaults
    /// are the sizes L1 and L2 had before the keys existed and compress
    /// nothing; set values parse with no ignored key and survive a round trip;
    /// `l2_compression` takes exactly its three names.
    #[test]
    fn cache_size_and_compression_keys_round_trip() {
        let d = CacheToml::default();
        assert_eq!(d.l1_max_entries, 500);
        assert_eq!(d.l1_max_bytes, 32 * 1024 * 1024);
        assert_eq!(d.l2_max_bytes, 256 * 1024 * 1024);
        assert_eq!(d.l2_compression, CacheCompression::None);
        assert_eq!(d.l2_compression_min_bytes, 4096);
        assert_eq!(d.l2_zstd_level, 3);
        assert!(d.validate_sizes_and_compression().is_ok());

        let text = format!("[cache]{CACHE_KEYS_TOML}").replace("[[tables]]", "[[cache.tables]]");
        let (config, ignored) = deserialize_reporting_ignored_paths(&format!(
            "{text}\n[[nodes]]\nhost = \"db\"\nrole = \"primary\"\n"
        ))
        .unwrap();
        assert!(ignored.is_empty(), "{ignored:?}");
        let c = &config.cache;
        assert_eq!(c.l1_max_entries, 64);
        assert_eq!(c.l1_max_bytes, 1024 * 1024);
        assert_eq!(c.l2_max_bytes, 8 * 1024 * 1024);
        assert_eq!(c.l2_compression, CacheCompression::Zstd);
        assert_eq!(c.l2_compression_min_bytes, 512);
        assert_eq!(c.l2_zstd_level, 7);
        config.validate().unwrap();
        let back: CacheToml = toml::from_str(&toml::to_string(c).unwrap()).unwrap();
        assert_eq!(&back, c);

        let node = "[[nodes]]\nhost = \"db\"\nrole = \"primary\"\n";
        for want in [
            CacheCompression::None,
            CacheCompression::Lz4,
            CacheCompression::Zstd,
            CacheCompression::Adaptive,
        ] {
            let (config, ignored) = deserialize_reporting_ignored_paths(&format!(
                "[cache]\nl2_compression = \"{}\"\n{node}",
                want.as_str()
            ))
            .unwrap();
            assert!(ignored.is_empty(), "{ignored:?}");
            assert_eq!(config.cache.l2_compression, want);
        }
        // Adaptive requires l2_adaptive_zstd_min_bytes >= l2_compression_min_bytes,
        // and TinyLFU + warming + peer_mesh keys round-trip with no ignored keys.
        let (p8_cfg, p8_ignored) = deserialize_reporting_ignored_paths(&format!(
            "[cache]\nl2_compression = \"adaptive\"\nl2_compression_min_bytes = 2048\n\
             l2_adaptive_zstd_min_bytes = 16384\nadmission_policy = \"tinylfu\"\n\
             admission_sketch_counters = 32768\nwarm_queries = [\"SELECT 1\"]\n\
             warm_database = \"app\"\npeer_mesh_enabled = true\n\
             peer_mesh_listen = \"127.0.0.1:19200\"\npeer_mesh_peers = [\"127.0.0.1:19201\"]\n\
             peer_mesh_replication_factor = 2\n{node}"
        ))
        .unwrap();
        assert!(p8_ignored.is_empty(), "{p8_ignored:?}");
        assert_eq!(p8_cfg.cache.l2_compression, CacheCompression::Adaptive);
        assert_eq!(p8_cfg.cache.admission_policy, CacheAdmissionPolicy::Tinylfu);
        assert!(p8_cfg.cache.peer_mesh_enabled);
        p8_cfg.validate().unwrap();
        for bad in ["gzip", "LZ4", ""] {
            let err = deserialize_reporting_ignored_paths(&format!(
                "[cache]\nl2_compression = \"{bad}\"\n{node}"
            ))
            .unwrap_err()
            .to_string();
            assert!(err.contains("l2_compression"), "{bad:?}: {err}");
        }
        let known = known_config_keys();
        for key in [
            "cache.l1_max_entries",
            "cache.l1_max_bytes",
            "cache.l2_max_bytes",
            "cache.l2_compression",
            "cache.l2_compression_min_bytes",
            "cache.l2_zstd_level",
        ] {
            assert!(known.contains(key), "{key}");
        }
    }

    /// Every size and compression key out of range is a startup error that
    /// names it, whether or not the cache is on and whichever codec is
    /// chosen; the bounds themselves are accepted.
    #[test]
    fn cache_size_and_compression_validation_names_the_key() {
        type Breaker = fn(&mut CacheToml);
        let cases: Vec<(&str, Breaker)> = vec![
            ("cache.l1_max_entries", |c| c.l1_max_entries = 0),
            ("cache.l1_max_entries", |c| {
                c.l1_max_entries = CACHE_L1_MAX_ENTRIES_CEILING as usize + 1
            }),
            ("cache.l1_max_bytes", |c| c.l1_max_bytes = 0),
            ("cache.l1_max_bytes", |c| {
                c.l1_max_bytes = CACHE_ENTRY_BYTES_CEILING as usize + 1
            }),
            ("cache.l2_max_bytes", |c| c.l2_max_bytes = 0),
            ("cache.l2_max_bytes", |c| {
                c.l2_max_bytes = CACHE_L2_MAX_BYTES_CEILING as usize + 1
            }),
            ("cache.l2_compression_min_bytes", |c| {
                c.l2_compression_min_bytes = 0
            }),
            ("cache.l2_compression_min_bytes", |c| {
                c.l2_compression_min_bytes = CACHE_ENTRY_BYTES_CEILING as usize + 1
            }),
            ("cache.l2_zstd_level", |c| c.l2_zstd_level = 0),
            ("cache.l2_zstd_level", |c| c.l2_zstd_level = -1),
            ("cache.l2_zstd_level", |c| c.l2_zstd_level = 20),
            ("cache.l2_evict_headroom_pct", |c| {
                c.l2_evict_headroom_pct = CACHE_L2_EVICT_HEADROOM_PCT_MAX + 1
            }),
        ];
        for enabled in [false, true] {
            for compression in [
                CacheCompression::None,
                CacheCompression::Lz4,
                CacheCompression::Zstd,
            ] {
                for (key, brk) in &cases {
                    let mut config = ProxyConfig::default();
                    config.add_node("localhost:5432", "primary").unwrap();
                    config.cache.enabled = enabled;
                    config.cache.l2_compression = compression;
                    brk(&mut config.cache);
                    let err = config.validate().unwrap_err().to_string();
                    assert!(
                        err.contains(key),
                        "enabled={enabled} {compression:?}: {err} lacks {key}"
                    );
                }
            }
        }
        for high in [false, true] {
            let mut config = ProxyConfig::default();
            config.add_node("localhost:5432", "primary").unwrap();
            config.cache.enabled = true;
            config.cache.l2_compression = CacheCompression::Zstd;
            let pick = |hi: u64| if high { hi as usize } else { 1 };
            config.cache.l1_max_entries = pick(CACHE_L1_MAX_ENTRIES_CEILING);
            config.cache.l1_max_bytes = pick(CACHE_ENTRY_BYTES_CEILING);
            config.cache.l2_max_bytes = pick(CACHE_L2_MAX_BYTES_CEILING);
            config.cache.l2_compression_min_bytes = pick(CACHE_ENTRY_BYTES_CEILING);
            config.cache.l2_evict_headroom_pct = if high {
                CACHE_L2_EVICT_HEADROOM_PCT_MAX
            } else {
                0
            };
            config.cache.l2_zstd_level = if high {
                *CACHE_ZSTD_LEVELS.end()
            } else {
                *CACHE_ZSTD_LEVELS.start()
            };
            config.validate().unwrap();
        }
    }

    /// The daemon's defaults are the library's: an absent key keeps the
    /// L1/L2 sizes and the raw L2 payloads of before the keys existed.
    #[cfg(feature = "query-cache")]
    #[test]
    fn cache_toml_defaults_match_l1_l2_config() {
        let t = CacheToml::default();
        let (l1, l2) = (
            crate::cache::L1Config::default(),
            crate::cache::L2Config::default(),
        );
        assert_eq!(t.l1_max_entries, l1.size);
        assert_eq!(t.l1_max_bytes, l1.max_bytes);
        assert_eq!(t.l2_max_bytes, l2.max_bytes);
        assert_eq!(t.l2_compression, l2.compression);
        assert_eq!(t.l2_compression_min_bytes, l2.compression_min_bytes);
        assert_eq!(t.l2_zstd_level, l2.zstd_level);
        let cc = t.to_cache_config();
        assert_eq!(
            (cc.l1.size, cc.l1.max_bytes),
            (l1.size, l1.max_bytes),
            "L1 sizes"
        );
        assert_eq!(cc.l2.max_bytes, l2.max_bytes);
        assert_eq!(cc.l2.compression, CacheCompression::None);
    }

    #[cfg(feature = "query-cache")]
    #[test]
    fn cache_toml_defaults_match_l3_config() {
        let t = CacheToml::default();
        let l3 = crate::cache::L3Config::default();
        assert_eq!(t.semantic_enabled, l3.enabled);
        assert_eq!(t.semantic_max_entries, l3.max_entries);
        assert_eq!(t.semantic_max_variants, l3.max_variants);
        assert_eq!(t.semantic_max_bytes, l3.max_bytes);
        assert_eq!(Duration::from_secs(t.semantic_ttl_secs), l3.ttl);
        assert_eq!(t.semantic_embedding_endpoint, l3.embedding_endpoint);
        assert_eq!(t.semantic_embedding_model, l3.embedding_model);
        assert_eq!(t.semantic_embedding_dim, l3.embedding_dim);
        assert_eq!(
            Duration::from_millis(t.semantic_embedding_timeout_ms),
            l3.embedding_timeout
        );
        assert_eq!(t.semantic_embedding_concurrency, l3.embedding_concurrency);
        assert_eq!(
            Duration::from_secs(t.semantic_embedding_retry_secs),
            l3.embedding_retry_after
        );
        assert_eq!(t.semantic_max_statement_bytes, l3.max_statement_bytes);
        // The deliberate differences: the daemon matches the statement text
        // (verbatim) and serves exact matches only unless the operator opts
        // into the canonical form and lowers the threshold, while the library
        // keeps the canonical form and its 0.92.
        assert_eq!(t.semantic_similarity_threshold, 1.0);
        assert_eq!(l3.similarity_threshold, 0.92);
        assert_eq!(t.semantic_match, SemanticMatch::Verbatim);
        assert_eq!(l3.semantic_match, SemanticMatch::Canonical);
        assert_eq!(
            t.to_cache_config().l3.semantic_match,
            SemanticMatch::Verbatim
        );
    }

    /// `[cache] semantic_match` (R5-1): `verbatim` by default, `canonical`
    /// accepted; an unknown value is a parse error naming the key, and a
    /// threshold below 1.0 needs `canonical` (an error naming both keys).
    #[test]
    fn semantic_match_parses_and_validates() {
        let node = "[[nodes]]\nhost = \"db\"\nrole = \"primary\"\n";
        let parse =
            |cache: &str| deserialize_reporting_ignored_paths(&format!("[cache]\n{cache}\n{node}"));
        let (config, ignored) = parse("semantic_match = \"canonical\"").unwrap();
        assert!(ignored.is_empty(), "{ignored:?}");
        assert_eq!(config.cache.semantic_match, SemanticMatch::Canonical);
        let (config, _) = parse("semantic_match = \"verbatim\"").unwrap();
        assert_eq!(config.cache.semantic_match, SemanticMatch::Verbatim);
        let err = parse("semantic_match = \"fuzzy\"").unwrap_err().to_string();
        assert!(err.contains("semantic_match"), "{err}");
        assert!(known_config_keys().contains("cache.semantic_match"));

        let mut c = CacheToml {
            semantic_similarity_threshold: 0.92,
            ..CacheToml::default()
        };
        let err = c.validate_semantic_and_tables().unwrap_err().to_string();
        assert!(
            err.contains("cache.semantic_similarity_threshold")
                && err.contains("cache.semantic_match"),
            "{err}"
        );
        c.semantic_match = SemanticMatch::Canonical;
        assert!(c.validate_semantic_and_tables().is_ok());
        assert_eq!(SemanticMatch::Canonical.as_str(), "canonical");
        assert_eq!(SemanticMatch::Verbatim.as_str(), "verbatim");
    }

    #[cfg(feature = "query-cache")]
    #[test]
    fn to_cache_config_maps_every_key() {
        let c: CacheToml = toml::from_str(CACHE_KEYS_TOML).unwrap();
        let cc = c.to_cache_config();
        assert!(cc.enabled);
        assert_eq!(cc.default_ttl, Duration::from_secs(c.ttl_secs));
        assert_eq!(cc.max_result_size, c.max_result_bytes);
        assert_eq!(cc.l2.ttl, Duration::from_secs(c.ttl_secs));
        assert_eq!(cc.l2.shed_batch, c.l2_shed_batch);
        assert_eq!(cc.l2.shed_pause, Duration::from_micros(c.l2_shed_pause_us));
        // L1 clamps every entry to its TTL: the longest any table gets.
        assert_eq!(cc.l1.ttl, Duration::from_secs(3600));
        // Tier sizes and L2 compression.
        assert_eq!(cc.l1.size, 64);
        assert_eq!(cc.l1.max_bytes, 1024 * 1024);
        assert_eq!(cc.l2.max_bytes, 8 * 1024 * 1024);
        assert_eq!(cc.l2.evict_headroom_pct, 12);
        assert_eq!(cc.l2.compression, CacheCompression::Zstd);
        assert_eq!(cc.l2.compression_min_bytes, 512);
        assert_eq!(cc.l2.zstd_level, 7);
        let l3 = &cc.l3;
        assert!(l3.enabled);
        assert_eq!(l3.semantic_match, SemanticMatch::Canonical);
        assert_eq!(l3.similarity_threshold, 0.9);
        assert_eq!(l3.max_entries, 77);
        assert_eq!(l3.max_variants, 3);
        assert_eq!(l3.max_bytes, 4096);
        assert_eq!(l3.ttl, Duration::from_secs(120));
        assert_eq!(l3.embedding_endpoint, "https://embed.example:8443/v1");
        assert_eq!(l3.embedding_model, "nomic-embed-text");
        assert_eq!(l3.embedding_dim, 768);
        assert_eq!(l3.embedding_timeout, Duration::from_millis(250));
        assert_eq!(l3.embedding_concurrency, 2);
        assert_eq!(l3.embedding_retry_after, Duration::from_secs(9));
        assert_eq!(l3.max_statement_bytes, 2048);
        assert_eq!(cc.refresh_ahead_ratio, 0.8);
        assert_eq!(
            cc.refresh_ahead_claim_timeout,
            Duration::from_millis(c.refresh_ahead_claim_timeout_ms)
        );
        let mut keys: Vec<&String> = cc.table_configs.keys().collect();
        keys.sort();
        assert_eq!(keys, ["orders", "prices"]);
        assert_eq!(cc.table_configs["prices"].ttl, Duration::from_secs(10));
        assert!(
            cc.excluded_tables.is_empty(),
            "exclusions are relay-enforced"
        );
        assert_eq!(
            cc.heatmap,
            crate::cache::HeatmapConfig {
                enabled: true,
                bucket_secs: 60,
                buckets: 30,
                max_tables: 50,
                min_samples: 7,
            }
        );
        cc.validate().unwrap();
        // The tier and the heatmap are only built with the cache itself.
        let off = CacheToml {
            enabled: false,
            ..c.clone()
        };
        assert!(!off.to_cache_config().l3.enabled);
        assert!(!off.to_cache_config().heatmap.enabled);
        // The defaults map to the runtime defaults (off).
        assert_eq!(
            CacheToml::default().to_cache_config().heatmap,
            crate::cache::HeatmapConfig::default()
        );
        // Without table TTLs, L1 keeps ttl_secs.
        assert_eq!(
            CacheToml::default().to_cache_config().l1.ttl,
            Duration::from_secs(300)
        );
        CacheToml::default().to_cache_config().validate().unwrap();
        // Refresh-ahead is off by default, in the daemon and the library alike.
        let d = CacheToml::default().to_cache_config();
        let lib = crate::cache::CacheConfig::default();
        assert_eq!(d.refresh_ahead_ratio, 0.0);
        assert_eq!(d.refresh_ahead_ratio, lib.refresh_ahead_ratio);
        assert_eq!(
            d.refresh_ahead_claim_timeout,
            lib.refresh_ahead_claim_timeout
        );
    }

    /// `[cache] refresh_ahead_ratio` is 0 (off) or in (0, 1) and
    /// `refresh_ahead_claim_timeout_ms` in 1..=3600000, validated whether or
    /// not the cache is enabled; every error names its key.
    #[test]
    fn cache_refresh_ahead_validation_names_the_key() {
        type Breaker = fn(&mut CacheToml);
        let cases: Vec<(&str, Breaker)> = vec![
            ("cache.refresh_ahead_ratio", |c| c.refresh_ahead_ratio = 1.0),
            ("cache.refresh_ahead_ratio", |c| c.refresh_ahead_ratio = 1.5),
            ("cache.refresh_ahead_ratio", |c| {
                c.refresh_ahead_ratio = -0.2
            }),
            ("cache.refresh_ahead_ratio", |c| {
                c.refresh_ahead_ratio = f64::NAN
            }),
            ("cache.refresh_ahead_ratio", |c| {
                c.refresh_ahead_ratio = f64::INFINITY
            }),
            ("cache.refresh_ahead_claim_timeout_ms", |c| {
                c.refresh_ahead_claim_timeout_ms = 0
            }),
            ("cache.refresh_ahead_claim_timeout_ms", |c| {
                c.refresh_ahead_claim_timeout_ms = REFRESH_AHEAD_CLAIM_TIMEOUT_MS_CEILING + 1
            }),
        ];
        for enabled in [false, true] {
            for (key, brk) in &cases {
                let mut config = ProxyConfig::default();
                config.add_node("localhost:5432", "primary").unwrap();
                config.cache.enabled = enabled;
                brk(&mut config.cache);
                let err = config.validate().unwrap_err().to_string();
                assert!(err.contains(key), "enabled={enabled}: {err} lacks {key}");
            }
        }
        for (ratio, timeout) in [
            (0.0, 1),
            (0.01, 5000),
            (0.8, REFRESH_AHEAD_CLAIM_TIMEOUT_MS_CEILING),
            (0.999, 1),
        ] {
            let mut config = ProxyConfig::default();
            config.add_node("localhost:5432", "primary").unwrap();
            config.cache.enabled = true;
            config.cache.refresh_ahead_ratio = ratio;
            config.cache.refresh_ahead_claim_timeout_ms = timeout;
            config.validate().unwrap();
        }
        let node = "[[nodes]]\nhost = \"db\"\nrole = \"primary\"\n";
        let (config, ignored) = deserialize_reporting_ignored_paths(&format!(
            "[cache]\nrefresh_ahead_ratio = 0.75\nrefresh_ahead_claim_timeout_ms = 250\n{node}"
        ))
        .unwrap();
        assert!(ignored.is_empty(), "{ignored:?}");
        assert_eq!(config.cache.refresh_ahead_ratio, 0.75);
        assert_eq!(config.cache.refresh_ahead_claim_timeout_ms, 250);
        assert!(known_config_keys().contains("cache.refresh_ahead_ratio"));
        assert!(known_config_keys().contains("cache.refresh_ahead_claim_timeout_ms"));
    }

    /// Every `heatmap_*` range error names its key (the product bound names
    /// both); the bounds themselves are accepted, the keys are known, and a
    /// `[cache.heatmap]` table gets a hint.
    #[test]
    fn cache_heatmap_validation_names_the_key() {
        type Breaker = fn(&mut CacheToml);
        let cases: Vec<(&str, Breaker)> = vec![
            ("cache.heatmap_bucket_secs", |c| c.heatmap_bucket_secs = 0),
            ("cache.heatmap_bucket_secs", |c| {
                c.heatmap_bucket_secs = 86_401
            }),
            ("cache.heatmap_buckets", |c| c.heatmap_buckets = 0),
            ("cache.heatmap_max_tables", |c| c.heatmap_max_tables = 0),
            ("cache.heatmap_min_samples", |c| c.heatmap_min_samples = 0),
            ("cache.heatmap_buckets x cache.heatmap_max_tables", |c| {
                c.heatmap_buckets = CACHE_HEATMAP_MAX_SLOTS / 1024 + 1
            }),
            ("cache.heatmap_buckets x cache.heatmap_max_tables", |c| {
                c.heatmap_max_tables = usize::MAX
            }),
        ];
        // Checked whether or not the heatmap (or the cache) is on.
        for (enabled, heatmap) in [(false, false), (true, false), (true, true)] {
            for (key, brk) in &cases {
                let mut config = ProxyConfig::default();
                config.add_node("localhost:5432", "primary").unwrap();
                config.cache.enabled = enabled;
                config.cache.heatmap_enabled = heatmap;
                brk(&mut config.cache);
                let err = config.validate().unwrap_err().to_string();
                assert!(err.contains(key), "{enabled}/{heatmap}: {err} lacks {key}");
            }
        }
        let mut config = ProxyConfig::default();
        config.add_node("localhost:5432", "primary").unwrap();
        config.cache.enabled = true;
        config.cache.heatmap_enabled = true;
        config.cache.heatmap_bucket_secs = 86_400;
        config.cache.heatmap_buckets = CACHE_HEATMAP_MAX_SLOTS / 1024;
        config.validate().unwrap();
        config.cache.heatmap_buckets = 1;
        config.cache.heatmap_max_tables = CACHE_HEATMAP_MAX_SLOTS;
        config.validate().unwrap();
        // Without the cache, heatmap_enabled only warns.
        config.cache.enabled = false;
        config.validate().unwrap();

        let known = known_config_keys();
        for key in [
            "cache.heatmap_enabled",
            "cache.heatmap_bucket_secs",
            "cache.heatmap_buckets",
            "cache.heatmap_max_tables",
            "cache.heatmap_min_samples",
        ] {
            assert!(known.contains(key), "{key}");
        }
        let hint = ignored_key_hint("cache.heatmap", &known).unwrap();
        assert!(hint.contains("heatmap_enabled"), "{hint}");
    }

    #[test]
    fn cache_semantic_validation_names_the_key() {
        type Breaker = fn(&mut CacheToml);
        let cases: Vec<(&str, Breaker)> = vec![
            ("cache.semantic_similarity_threshold", |c| {
                c.semantic_similarity_threshold = f64::NAN
            }),
            ("cache.semantic_similarity_threshold", |c| {
                c.semantic_similarity_threshold = 0.0
            }),
            ("cache.semantic_similarity_threshold", |c| {
                c.semantic_similarity_threshold = 1.5
            }),
            ("cache.semantic_max_entries", |c| c.semantic_max_entries = 0),
            ("cache.semantic_max_variants", |c| {
                c.semantic_max_variants = 0
            }),
            ("cache.semantic_max_variants", |c| {
                c.semantic_max_variants = 1025
            }),
            ("cache.semantic_ttl_secs", |c| c.semantic_ttl_secs = 0),
            ("cache.semantic_embedding_endpoint", |c| {
                c.semantic_embedding_endpoint = "ftp://x".into()
            }),
            ("cache.semantic_embedding_endpoint", |c| {
                c.semantic_embedding_endpoint = "http://u:p@h".into()
            }),
            ("cache.semantic_embedding_endpoint", |c| {
                c.semantic_embedding_endpoint = "http://h/?q".into()
            }),
            ("cache.semantic_embedding_endpoint", |c| {
                c.semantic_embedding_endpoint = "http://h/#f".into()
            }),
            ("cache.semantic_embedding_endpoint", |c| {
                c.semantic_embedding_endpoint = "not a url".into()
            }),
            // The URL parser drops these; the client would send them.
            ("cache.semantic_embedding_endpoint", |c| {
                c.semantic_embedding_endpoint = "http://ollama:11434 ".into()
            }),
            ("cache.semantic_embedding_endpoint", |c| {
                c.semantic_embedding_endpoint = " http://ollama:11434".into()
            }),
            ("cache.semantic_embedding_endpoint", |c| {
                c.semantic_embedding_endpoint = "http://h/v1\n".into()
            }),
            ("cache.semantic_embedding_endpoint", |c| {
                c.semantic_embedding_endpoint = "http://oll\tama:11434".into()
            }),
            ("cache.semantic_embedding_model", |c| {
                c.semantic_embedding_model = String::new()
            }),
            ("cache.semantic_embedding_model", |c| {
                c.semantic_embedding_model = "a\nb".into()
            }),
            ("cache.semantic_embedding_dim", |c| {
                c.semantic_embedding_dim = 0
            }),
            ("cache.semantic_embedding_timeout_ms", |c| {
                c.semantic_embedding_timeout_ms = 0
            }),
            ("cache.semantic_embedding_timeout_ms", |c| {
                c.semantic_embedding_timeout_ms = 60_001
            }),
            ("cache.semantic_embedding_concurrency", |c| {
                c.semantic_embedding_concurrency = 0
            }),
            ("cache.semantic_embedding_concurrency", |c| {
                c.semantic_embedding_concurrency = 257
            }),
            ("cache.semantic_embedding_retry_secs", |c| {
                c.semantic_embedding_retry_secs = 0
            }),
            ("cache.semantic_max_statement_bytes", |c| {
                c.semantic_max_statement_bytes = 0
            }),
            // The parse it bounds takes about a hundred times the statement:
            // a bound matching `limits.max_pending_bytes` (64 MiB) would let
            // one statement take gigabytes.
            ("cache.semantic_max_statement_bytes", |c| {
                c.semantic_max_statement_bytes = SEMANTIC_MAX_STATEMENT_BYTES_CEILING + 1
            }),
            ("cache.semantic_max_statement_bytes", |c| {
                c.semantic_max_statement_bytes = 64 * 1024 * 1024
            }),
        ];
        for semantic in [false, true] {
            for (key, brk) in &cases {
                let mut config = ProxyConfig::default();
                config.add_node("localhost:5432", "primary").unwrap();
                config.cache.enabled = true;
                config.cache.semantic_enabled = semantic;
                brk(&mut config.cache);
                let err = config.validate().unwrap_err().to_string();
                assert!(err.contains(key), "semantic={semantic}: {err} lacks {key}");
            }
        }
        // The ceiling itself is accepted.
        let mut config = ProxyConfig::default();
        config.add_node("localhost:5432", "primary").unwrap();
        config.cache.enabled = true;
        config.cache.semantic_max_statement_bytes = SEMANTIC_MAX_STATEMENT_BYTES_CEILING;
        config.validate().unwrap();
        // Without the cache, semantic_enabled only warns.
        let mut config = ProxyConfig::default();
        config.add_node("localhost:5432", "primary").unwrap();
        config.cache.semantic_enabled = true;
        config.validate().unwrap();
        // A byte budget below max_result_bytes only warns: a result whose
        // entry alone exceeds it stays out of the tier.
        assert_eq!(config.cache.semantic_budget_warning(), None, "cache off");
        config.cache.enabled = true;
        assert_eq!(config.cache.semantic_budget_warning(), None, "defaults");
        config.cache.semantic_max_bytes = config.cache.max_result_bytes - 1;
        let warning = config.cache.semantic_budget_warning().unwrap();
        assert!(warning.contains("cache.semantic_max_bytes"), "{warning}");
        assert!(warning.contains("semantic_too_large"), "{warning}");
        config.validate().unwrap();
        config.cache.semantic_max_bytes = 0;
        assert_eq!(config.cache.semantic_budget_warning(), None, "no budget");
        config.cache.semantic_max_bytes = config.cache.max_result_bytes;
        assert_eq!(config.cache.semantic_budget_warning(), None, "equal");
        config.cache.semantic_max_bytes = 1;
        config.cache.semantic_enabled = false;
        assert_eq!(config.cache.semantic_budget_warning(), None, "tier off");
        // Accepted edge values.
        let mut config = ProxyConfig::default();
        config.add_node("localhost:5432", "primary").unwrap();
        config.cache.semantic_match = SemanticMatch::Canonical;
        config.cache.semantic_similarity_threshold = 0.5;
        config.cache.semantic_embedding_endpoint = "https://[::1]:11434/".into();
        config.cache.semantic_max_bytes = 0;
        config.validate().unwrap();
    }

    #[test]
    fn cache_tables_validation() {
        let check = |tables: &str, excludes: &str| {
            let text = format!(
                "[cache]\nexclude_tables = [{excludes}]\n{tables}\n\
                 [[nodes]]\nhost = \"db\"\nrole = \"primary\"\n"
            );
            let config: ProxyConfig = toml::from_str(&text).unwrap();
            config.validate().map_err(|e| e.to_string())
        };
        assert!(check("[[cache.tables]]\nname = \"a\"\nttl_secs = 5\n", "\"b\"").is_ok());
        for (tables, needle) in [
            (
                "[[cache.tables]]\nname = \"Orders\"\nttl_secs = 5\n\
                 [[cache.tables]]\nname = \"orders\"\nexclude = true\n",
                "twice",
            ),
            (
                "[[cache.tables]]\nname = \"public.orders\"\nttl_secs = 5\n",
                "bare table name",
            ),
            (
                "[[cache.tables]]\nname = '\"x\"'\nttl_secs = 5\n",
                "bare table name",
            ),
            (
                "[[cache.tables]]\nname = \"my$t\"\nttl_secs = 5\n",
                "bare table name",
            ),
            (
                "[[cache.tables]]\nname = \"\"\nttl_secs = 5\n",
                "bare table name",
            ),
            (
                "[[cache.tables]]\nname = \"a\"\nttl_secs = 0\n",
                "ttl_secs must be >= 1",
            ),
            ("[[cache.tables]]\nname = \"a\"\n", "no effect"),
            (
                "[[cache.tables]]\nname = \"a\"\nttl_secs = 5\nexclude = true\n",
                "never cached",
            ),
        ] {
            let err = check(tables, "").unwrap_err();
            assert!(
                err.contains("cache.tables") && err.contains(needle),
                "{err}"
            );
        }
        // The same contradiction split across exclude_tables and a TTL entry
        // (names compared case-insensitively).
        let err = check(
            "[[cache.tables]]\nname = \"Orders\"\nttl_secs = 5\n",
            "\"orders\"",
        )
        .unwrap_err();
        assert!(
            err.contains("cache.tables")
                && err.contains("cache.exclude_tables")
                && err.contains("never cached"),
            "{err}"
        );
        // An exclude entry for a listed table is only redundant.
        assert!(check(
            "[[cache.tables]]\nname = \"orders\"\nexclude = true\n",
            "\"ORDERS\""
        )
        .is_ok());
        let long = "x".repeat(64);
        for bad in [
            "\"public.t\"",
            "\"t-1\"",
            "\"1t\"",
            "\"\"",
            &format!("\"{long}\""),
        ] {
            let err = check("", bad).unwrap_err();
            assert!(err.contains("cache.exclude_tables"), "{bad}: {err}");
        }
        assert!(check("", &format!("\"{}\"", "x".repeat(63))).is_ok());
        // A reserved word is only ever a quoted table name, and the scans
        // would match the keyword in every `ORDER BY`, `LEFT JOIN`, ...
        for word in ["order", "ORDER", "user", "left", "table", "similar"] {
            let err = check("", &format!("\"{word}\"")).unwrap_err();
            assert!(
                err.contains("cache.exclude_tables") && err.contains("reserved word"),
                "{word}: {err}"
            );
            let err = check(
                &format!("[[cache.tables]]\nname = \"{word}\"\nttl_secs = 5\n"),
                "",
            )
            .unwrap_err();
            assert!(
                err.contains("cache.tables") && err.contains("reserved word"),
                "{word}: {err}"
            );
        }
        // Unreserved keywords and words that only start like one are names.
        for name in ["orders", "users", "values", "name", "order_items"] {
            assert!(check("", &format!("\"{name}\"")).is_ok(), "{name}");
        }
        // The list is sorted (it is binary-searched) and lower-case.
        assert!(POSTGRES_RESERVED_WORDS
            .windows(2)
            .all(|w| w[0] < w[1] && w[1] == w[1].to_ascii_lowercase()));
    }

    #[test]
    fn exclude_columns_is_refused_at_load() {
        let load = |cache: &str| {
            let dir = crate::test_tmp::tempdir();
            let path = dir.path().join("cfg.toml");
            crate::test_tmp::write_private(
                &path,
                format!("{cache}[[nodes]]\nhost = \"db\"\nrole = \"primary\"\n").as_bytes(),
            )
            .unwrap();
            ProxyConfig::from_file(path.to_str().unwrap())
        };
        for (cache, key) in [
            (
                "[cache]\nenabled = true\n[[cache.tables]]\nname = \"users\"\nexclude = true\n\
                 exclude_columns = [\"ssn\"]\n",
                "cache.tables.0.exclude_columns",
            ),
            // The flat spelling the [cache] docs and hints point to.
            (
                "[cache]\nenabled = true\nexclude_columns = [\"users.ssn\"]\n",
                "cache.exclude_columns",
            ),
            (
                "[cache]\nenabled = true\n[cache.exclude_columns]\nusers = [\"ssn\"]\n",
                "cache.exclude_columns",
            ),
            // Inside an unknown table under [cache] (the website sample's
            // `[cache.query]`, or `[cache.l3]`), which serde_ignored reports
            // as one path without its keys, at any depth and in any case.
            (
                "[cache]\nenabled = true\n[cache.query]\nexclude_columns = [\"users.ssn\"]\n",
                "cache.query.exclude_columns",
            ),
            (
                "[cache]\nenabled = true\n[cache.l3]\nExclude_Columns = [\"users.ssn\"]\n",
                "cache.l3.Exclude_Columns",
            ),
            (
                "[cache]\nenabled = true\n[cache.semantic.rules]\nexclude_columns = [\"ssn\"]\n",
                "cache.semantic.rules.exclude_columns",
            ),
            (
                "[cache]\nenabled = true\n[[cache.rules]]\nname = \"x\"\n\
                 [[cache.rules]]\nexclude_columns = [\"ssn\"]\n",
                "cache.rules.1.exclude_columns",
            ),
        ] {
            let err = load(cache).unwrap_err().to_string();
            assert!(
                err.contains(key) && err.contains("exclude = true"),
                "{cache}: {err}"
            );
        }
        // Another section's key of that name is only an ignored key, and so
        // is another key under [cache].
        assert!(load("[edge]\nexclude_columns = [\"ssn\"]\n").is_ok());
        assert!(load("[cache]\n[cache.query]\nexclude_tables = [\"t\"]\n").is_ok());
        assert_eq!(
            column_exclusion_key("[edge]\nexclude_columns = 1\n[cache]\nexclude_tables = []\n"),
            None
        );
    }

    #[test]
    fn website_and_library_cache_names_hint_the_new_keys() {
        let known = known_config_keys();
        for (path, needle) in [
            (
                "cache.similarity_threshold",
                "cache.semantic_similarity_threshold",
            ),
            ("cache.semantic_cache_enabled", "cache.semantic_enabled"),
            ("cache.exclude_patterns", "cache.exclude_tables"),
            ("cache.semantic", "semantic_enabled"),
            ("cache.l3", "semantic_enabled"),
            ("cache.l1", "[[cache.tables]]"),
            ("cache.l1", "l1_max_entries"),
            ("cache.l2", "l2_max_bytes"),
            ("cache.l2", "l2_compression"),
            ("distribcache", "[cache]"),
            ("distribcache", "l2_compression"),
            ("cache.l1_max_byts", "cache.l1_max_bytes"),
            ("cache.l2_compresion", "cache.l2_compression"),
            ("cache.tables.0.ttl", "ttl_secs"),
            ("cache.tables.0.table", "name"),
            ("cache.tables.0.exclude_columns", "exclude = true"),
            ("cache.exclude_columns", "exclude = true"),
            ("cache.excluded_tables", "cache.exclude_tables"),
            ("cache.tables.0.ttl_sec", "cache.tables.0.ttl_secs"),
            ("cache.refresh_ahead", "cache.refresh_ahead_ratio"),
            ("cache.prefetch_enabled", "cache.refresh_ahead_ratio"),
            (
                "cache.refresh_ahead_timeout_ms",
                "cache.refresh_ahead_claim_timeout_ms",
            ),
        ] {
            let hint = ignored_key_hint(path, &known).unwrap_or_default();
            assert!(hint.contains(needle), "{path}: {hint:?} lacks {needle:?}");
        }
    }

    #[cfg(all(feature = "edge-proxy", feature = "query-cache"))]
    #[test]
    fn test_validate_edge_role_rejects_query_cache_combo() {
        // The query-result cache never hears SSE invalidations — on an
        // edge it would serve stale rows past the edge coherence bound.
        let mut c = ProxyConfig::default();
        c.add_node("localhost:5432", "primary").unwrap();
        c.edge.enabled = true;
        c.edge.role = crate::edge::EdgeRole::Edge;
        c.edge.home_url = "https://home-proxy:9090".to_string();
        c.cache.enabled = true;
        let err = c.validate().unwrap_err().to_string();
        assert!(err.contains("[cache]"), "unexpected error: {}", err);
        // Home role + query-cache stays permitted (local writes
        // invalidate both caches on the same path).
        c.edge.role = crate::edge::EdgeRole::Home;
        c.edge.home_url.clear();
        assert!(c.validate().is_ok());
        // Edge role with the cache disabled is fine.
        c.edge.role = crate::edge::EdgeRole::Edge;
        c.edge.home_url = "https://home-proxy:9090".to_string();
        c.cache.enabled = false;
        assert!(c.validate().is_ok());
    }

    #[test]
    fn test_pool_config_durations() {
        let config = PoolConfig::default();
        assert_eq!(config.idle_timeout(), Duration::ZERO);
        assert_eq!(config.max_lifetime(), Duration::ZERO);
        assert_eq!(config.acquire_timeout(), Duration::from_secs(30));
    }

    #[test]
    fn test_pool_mode_default() {
        let config = PoolModeConfig::default();
        assert_eq!(config.mode, PoolingMode::Session);
        assert_eq!(config.max_pool_size, 100);
        assert_eq!(config.min_idle, 0);
        assert_eq!(config.reset_query, "DISCARD ALL");
        assert_eq!(config.prepared_statement_mode, PreparedStatementMode::Named);
    }

    #[test]
    fn test_pool_mode_session() {
        let config = PoolModeConfig::session_mode();
        assert_eq!(config.mode, PoolingMode::Session);
        assert_eq!(config.prepared_statement_mode, PreparedStatementMode::Named);
    }

    #[test]
    fn test_pool_mode_transaction() {
        let config = PoolModeConfig::transaction_mode();
        assert_eq!(config.mode, PoolingMode::Transaction);
        assert_eq!(config.prepared_statement_mode, PreparedStatementMode::Track);
    }

    #[test]
    fn test_pool_mode_statement() {
        let config = PoolModeConfig::statement_mode();
        assert_eq!(config.mode, PoolingMode::Statement);
        assert_eq!(config.prepared_statement_mode, PreparedStatementMode::Track);
    }

    #[test]
    fn test_pool_mode_durations() {
        let config = PoolModeConfig::default();
        assert_eq!(config.idle_timeout(), Duration::from_secs(600));
        assert_eq!(config.max_lifetime(), Duration::ZERO);
        assert_eq!(config.acquire_timeout(), Duration::ZERO);
    }

    /// W02: every pool key whose default changed reproduces the behaviour
    /// before it took effect, and the defaults are the documented constants.
    #[test]
    fn pool_key_defaults_are_the_documented_constants() {
        let c = ProxyConfig::default();
        assert_eq!(c.pool.min_connections, DEFAULT_POOL_MIN_CONNECTIONS);
        assert_eq!(c.pool.max_connections, DEFAULT_POOL_MAX_CONNECTIONS);
        assert_eq!(c.pool.idle_timeout_secs, DEFAULT_POOL_IDLE_TIMEOUT_SECS);
        assert_eq!(c.pool.max_lifetime_secs, DEFAULT_POOL_MAX_LIFETIME_SECS);
        assert_eq!(
            c.pool.acquire_timeout_secs,
            DEFAULT_POOL_ACQUIRE_TIMEOUT_SECS
        );
        assert_eq!(c.pool.test_on_acquire, DEFAULT_POOL_TEST_ON_ACQUIRE);
        assert_eq!(c.pool_mode.min_idle, DEFAULT_POOL_MODE_MIN_IDLE);
        assert_eq!(
            c.pool_mode.idle_timeout_secs,
            DEFAULT_POOL_MODE_IDLE_TIMEOUT_SECS
        );
        assert_eq!(
            c.pool_mode.max_lifetime_secs,
            DEFAULT_POOL_MODE_MAX_LIFETIME_SECS
        );
        assert_eq!(
            c.pool_mode.acquire_timeout_secs,
            DEFAULT_POOL_MODE_ACQUIRE_TIMEOUT_SECS
        );
        assert_eq!(
            c.load_balancer.latency_threshold_ms,
            DEFAULT_LATENCY_THRESHOLD_MS
        );
        assert_eq!(
            c.load_balancer.latency_readmit_ratio,
            DEFAULT_LATENCY_READMIT_RATIO
        );
        assert_eq!(c.load_balancer.latency_smoothing, DEFAULT_LATENCY_SMOOTHING);
        // Today's behaviour: no floor, no cap, the [pool_mode] idle TTL, no
        // lifetime, no acquire deadline.
        assert_eq!(c.pool_idle_ttl(), Some(Duration::from_secs(600)));
        assert_eq!(c.pool_max_lifetime(), None);
        assert_eq!(c.pool_acquire_deadline(), None);
        let node = NodeConfig::new("db", 5432);
        assert_eq!(c.node_connection_cap(&node), 0);
    }

    /// The idle TTL and the lifetime are the smaller non-zero of the two
    /// keys; `[[nodes]] max_connections` overrides `[pool] max_connections`.
    #[test]
    fn effective_pool_settings_combine_both_sections() {
        let mut c = ProxyConfig::default();
        c.pool.idle_timeout_secs = 300;
        assert_eq!(c.pool_idle_ttl(), Some(Duration::from_secs(300)));
        c.pool_mode.idle_timeout_secs = 0;
        assert_eq!(c.pool_idle_ttl(), Some(Duration::from_secs(300)));
        c.pool.idle_timeout_secs = 0;
        assert_eq!(c.pool_idle_ttl(), None);
        c.pool.max_lifetime_secs = 1800;
        c.pool_mode.max_lifetime_secs = 3600;
        assert_eq!(c.pool_max_lifetime(), Some(Duration::from_secs(1800)));
        c.pool_mode.max_lifetime_secs = 60;
        assert_eq!(c.pool_max_lifetime(), Some(Duration::from_secs(60)));
        c.pool_mode.acquire_timeout_secs = 2;
        assert_eq!(
            c.pool_acquire_deadline(),
            None,
            "session pooling dials no pool"
        );
        c.pool_mode.mode = PoolingMode::Transaction;
        assert_eq!(c.pool_acquire_deadline(), Some(Duration::from_secs(2)));
        c.pool.max_connections = 50;
        let mut node = NodeConfig::new("db", 5432);
        assert_eq!(c.node_connection_cap(&node), 50);
        node.max_connections = 7;
        assert_eq!(c.node_connection_cap(&node), 7);
    }

    /// The prepared-statement mode follows the pooling mode when absent;
    /// `named` is refused in the pooled modes, and the pooled-only keys are
    /// refused in session pooling under `strict_config`.
    #[test]
    fn prepared_statement_mode_follows_the_pooling_mode() {
        let parse = |text: &str| {
            let toml = format!("[[nodes]]\nhost = \"db\"\nrole = \"primary\"\n{text}");
            toml::from_str::<ProxyConfig>(&toml).unwrap()
        };
        let session = parse("");
        assert_eq!(
            session.pool_mode.effective_prepared_statement_mode(),
            PreparedStatementMode::Named
        );
        let tx = parse("[pool_mode]\nmode = \"transaction\"\n");
        assert_eq!(
            tx.pool_mode.effective_prepared_statement_mode(),
            PreparedStatementMode::Track
        );
        assert!(tx.validate().is_ok());
        for spelling in ["disable", "track", "named"] {
            let c = parse(&format!(
                "[pool_mode]\nmode = \"statement\"\nprepared_statement_mode = \"{spelling}\"\n"
            ));
            let result = c.validate();
            assert!(result.is_ok(), "{spelling}: {result:?}");
            // `named` cannot hold across pooled connections: it acts as `track`.
            let expected = if spelling == "named" {
                "track"
            } else {
                spelling
            };
            assert_eq!(
                format!("{:?}", c.pool_mode.effective_prepared_statement_mode())
                    .to_ascii_lowercase(),
                expected
            );
        }
        // Session pooling: a pooled-only key is inert and warned about, also
        // under strict_config (3.0 accepted it).
        let mut inert = parse("[pool_mode]\nprepared_statement_mode = \"track\"\nmin_idle = 2\n");
        assert_eq!(
            inert.pooled_only_keys_set(),
            vec!["pool_mode.min_idle", "pool_mode.prepared_statement_mode"]
        );
        assert!(inert.validate().is_ok());
        inert.strict_config = true;
        assert!(inert.validate().is_ok());
        inert.pool_mode.mode = PoolingMode::Transaction;
        assert!(inert.pooled_only_keys_set().is_empty());
        assert!(inert.validate().is_ok());
    }

    /// W02 validation: out-of-range values of keys 3.0 accepted are warned
    /// about and read as safe effective values; the latency gate's new
    /// ratios must be fractions.
    #[test]
    fn pool_keys_are_validated() {
        let base = || {
            let mut c = ProxyConfig::default();
            c.add_node("db:5432", "primary").unwrap();
            c.pool_mode.mode = PoolingMode::Transaction;
            c
        };
        let refused = |edit: fn(&mut ProxyConfig), needle: &str| {
            let mut c = base();
            edit(&mut c);
            let e = c.validate().unwrap_err().to_string();
            assert!(e.contains(needle), "{needle}: {e}");
        };
        // Keys 3.0 accepted are warned about, not refused, and the data path
        // reads safe effective values.
        let mut lax = base();
        lax.pool.acquire_timeout_secs = 0;
        lax.pool_mode.acquire_timeout_secs = MAX_LIMIT_SECS + 1;
        lax.pool.max_lifetime_secs = MAX_LIMIT_SECS + 1;
        lax.pool.min_connections = 5;
        lax.pool.max_connections = 4;
        lax.nodes[0].max_connections = 3;
        lax.pool_mode.max_pool_size = 4;
        lax.pool_mode.min_idle = 5;
        assert!(lax.validate().is_ok());
        assert_eq!(
            lax.pool.acquire_timeout(),
            Duration::from_secs(DEFAULT_POOL_ACQUIRE_TIMEOUT_SECS)
        );
        assert_eq!(
            lax.pool_acquire_deadline(),
            Some(Duration::from_secs(MAX_LIMIT_SECS))
        );
        assert_eq!(
            lax.pool_max_lifetime(),
            Some(Duration::from_secs(MAX_LIMIT_SECS))
        );
        assert_eq!(lax.pool_min_idle(), 4);
        refused(
            |c| c.load_balancer.latency_readmit_ratio = 0.0,
            "load_balancer.latency_readmit_ratio",
        );
        refused(
            |c| c.load_balancer.latency_smoothing = 1.5,
            "load_balancer.latency_smoothing",
        );
        refused(
            |c| c.load_balancer.latency_smoothing = f64::NAN,
            "load_balancer.latency_smoothing",
        );
        let mut ok = base();
        ok.pool.min_connections = 5;
        ok.pool.max_connections = 0;
        ok.pool_mode.min_idle = 100;
        ok.pool_mode.acquire_timeout_secs = 0;
        assert!(ok.validate().is_ok());
    }

    /// The latency gate: out above the threshold, back below the re-admit
    /// fraction of it; never probed or threshold 0 = eligible; smoothing is
    /// an exponential moving average.
    #[test]
    fn latency_gate_has_hysteresis_and_smoothing() {
        let mut lb = LoadBalancerConfig::default();
        assert!(
            !lb.latency_excludes(false, Some(10_000.0)),
            "off by default"
        );
        lb.latency_threshold_ms = 100;
        assert!(!lb.latency_excludes(false, None), "unprobed is eligible");
        assert!(!lb.latency_excludes(false, Some(100.0)));
        assert!(lb.latency_excludes(false, Some(100.5)));
        // Held out: stays out until below 70 ms.
        assert!(lb.latency_excludes(true, Some(90.0)));
        assert!(lb.latency_excludes(true, Some(70.0)));
        assert!(!lb.latency_excludes(true, Some(69.9)));
        assert_eq!(lb.smooth_latency(None, 40.0), 40.0);
        assert!((lb.smooth_latency(Some(10.0), 300.0) - 97.0).abs() < 1e-9);
        lb.latency_smoothing = 1.0;
        assert_eq!(lb.smooth_latency(Some(10.0), 300.0), 300.0);
    }

    #[test]
    fn test_proxy_config_has_pool_mode() {
        let config = ProxyConfig::default();
        assert_eq!(config.pool_mode.mode, PoolingMode::Session);
    }

    /// `plugins` defaults to `enabled = false` so adding the field to
    /// `ProxyConfig` doesn't spontaneously turn on the plugin subsystem
    /// for existing deployments.
    #[test]
    fn test_plugin_toml_default_is_disabled() {
        let config = ProxyConfig::default();
        assert!(!config.plugins.enabled);
        assert_eq!(config.plugins.plugin_dir, "/etc/heliosproxy/plugins");
        assert_eq!(config.plugins.memory_limit_mb, 64);
        assert_eq!(config.plugins.timeout_ms, 100);
    }

    /// `function_call` reads its three spellings, defaults to the
    /// large-object functions, and refuses anything else by name.
    #[test]
    fn function_call_mode_parses_its_three_values() {
        let parse = |line: &str| toml::from_str::<ProxyConfig>(line).map(|c| c.function_call);
        assert_eq!(parse("").unwrap(), FunctionCallMode::LargeObjects);
        assert_eq!(
            parse("function_call = \"large-objects\"").unwrap(),
            FunctionCallMode::LargeObjects
        );
        assert_eq!(
            parse("function_call = \"any\"").unwrap(),
            FunctionCallMode::Any
        );
        assert_eq!(
            parse("function_call = \"refuse\"").unwrap(),
            FunctionCallMode::Refuse
        );
        let err = parse("function_call = \"forward\"")
            .unwrap_err()
            .to_string();
        assert!(err.contains("large-objects"), "{err}");
        assert_eq!(
            toml::to_string(&ProxyConfig::default())
                .unwrap()
                .lines()
                .find(|l| l.starts_with("function_call")),
            Some("function_call = \"large-objects\"")
        );
    }

    /// Existing TOML configs (written before this field existed) must
    /// round-trip through `Deserialize` without failing. The `plugins`
    /// section is `#[serde(default)]`, so omitting it yields the default.
    #[test]
    fn test_proxy_config_toml_without_plugins_section_still_parses() {
        let toml_text = r#"
            listen_address = "0.0.0.0:5432"
            admin_address = "0.0.0.0:9090"
            tr_enabled = true
            tr_mode = "session"
            nodes = []

            [pool]
            min_connections = 2
            max_connections = 10
            idle_timeout_secs = 300
            max_lifetime_secs = 1800
            acquire_timeout_secs = 30
            test_on_acquire = true

            [load_balancer]
            read_strategy = "round_robin"
            read_write_split = true
            latency_threshold_ms = 100

            [health]
            check_interval_secs = 5
            check_timeout_secs = 3
            failure_threshold = 3
            success_threshold = 2
            check_query = "SELECT 1"
        "#;
        let config: ProxyConfig = toml::from_str(toml_text).expect("parse");
        assert!(!config.plugins.enabled);
    }

    /// A `[plugins]` section with overrides round-trips and populates the
    /// struct correctly.
    #[test]
    fn test_plugin_toml_overrides_parse() {
        let toml_text = r#"
            listen_address = "0.0.0.0:5432"
            admin_address = "0.0.0.0:9090"
            tr_enabled = true
            tr_mode = "session"
            nodes = []

            [pool]
            min_connections = 2
            max_connections = 10
            idle_timeout_secs = 300
            max_lifetime_secs = 1800
            acquire_timeout_secs = 30
            test_on_acquire = true

            [load_balancer]
            read_strategy = "round_robin"
            read_write_split = true
            latency_threshold_ms = 100

            [health]
            check_interval_secs = 5
            check_timeout_secs = 3
            failure_threshold = 3
            success_threshold = 2
            check_query = "SELECT 1"

            [plugins]
            enabled = true
            plugin_dir = "/var/lib/heliosproxy/plugins"
            hot_reload = true
            memory_limit_mb = 128
            timeout_ms = 250
        "#;
        let config: ProxyConfig = toml::from_str(toml_text).expect("parse");
        assert!(config.plugins.enabled);
        assert_eq!(config.plugins.plugin_dir, "/var/lib/heliosproxy/plugins");
        assert!(config.plugins.hot_reload);
        assert_eq!(config.plugins.memory_limit_mb, 128);
        assert_eq!(config.plugins.timeout_ms, 250);
        // Un-specified fields retain their defaults.
        assert_eq!(config.plugins.max_plugins, 20);
        assert!(config.plugins.fuel_metering);
    }

    // -------------------------------------------------------------------------
    // H-06 slice 1 — gateway query_timeout_ms / max_concurrent_requests
    // -------------------------------------------------------------------------

    #[test]
    fn gateway_query_timeout_and_concurrency_defaults_preserve_prior_behaviour() {
        // 30_000 ms / 64 must match the previously hardcoded 30 s timeout and
        // a generous, previously-nonexistent concurrency cap, so an absent
        // key changes nothing for an existing deployment.
        let g = GraphqlGatewayConfig::default();
        assert_eq!(g.query_timeout_ms, 30_000);
        assert_eq!(g.max_concurrent_requests, 64);

        let m = McpConfig::default();
        assert_eq!(m.query_timeout_ms, 30_000);
        assert_eq!(m.max_concurrent_requests, 64);

        let h = HttpGatewayConfig::default();
        assert_eq!(h.query_timeout_ms, 30_000);
        assert_eq!(h.max_concurrent_requests, 64);
    }

    #[test]
    fn gateway_query_timeout_and_concurrency_parse_from_toml() {
        let toml_text = r#"
            listen_address = "0.0.0.0:5432"
            admin_address = "0.0.0.0:9090"
            tr_enabled = true
            tr_mode = "session"
            nodes = []

            [pool]
            min_connections = 2
            max_connections = 10
            idle_timeout_secs = 300
            max_lifetime_secs = 1800
            acquire_timeout_secs = 30
            test_on_acquire = true

            [load_balancer]
            read_strategy = "round_robin"
            read_write_split = true
            latency_threshold_ms = 100

            [health]
            check_interval_secs = 5
            check_timeout_secs = 3
            failure_threshold = 3
            success_threshold = 2
            check_query = "SELECT 1"

            [graphql_gateway]
            enabled = true
            listen_address = "0.0.0.0:9091"
            backend_host = "127.0.0.1"
            backend_port = 5432
            backend_user = "postgres"
            query_timeout_ms = 5000
            max_concurrent_requests = 8

            [mcp]
            enabled = true
            listen_address = "127.0.0.1:9092"
            backend_host = "127.0.0.1"
            backend_port = 5432
            backend_user = "postgres"
            query_timeout_ms = 6000
            max_concurrent_requests = 9

            [http_gateway]
            enabled = true
            listen_address = "127.0.0.1:9093"
            backend_host = "127.0.0.1"
            backend_port = 5432
            backend_user = "postgres"
            query_timeout_ms = 7000
            max_concurrent_requests = 10
        "#;
        let config: ProxyConfig = toml::from_str(toml_text).expect("parse");
        assert_eq!(config.graphql_gateway.query_timeout_ms, 5000);
        assert_eq!(config.graphql_gateway.max_concurrent_requests, 8);
        assert_eq!(config.mcp.query_timeout_ms, 6000);
        assert_eq!(config.mcp.max_concurrent_requests, 9);
        assert_eq!(config.http_gateway.query_timeout_ms, 7000);
        assert_eq!(config.http_gateway.max_concurrent_requests, 10);
    }

    /// A config key and a mutation that sets it to an invalid value.
    type InvalidCase = (&'static str, fn(&mut ProxyConfig));

    #[test]
    fn gateway_query_timeout_and_concurrency_reject_zero() {
        let cases: [InvalidCase; 6] = [
            ("graphql_gateway.query_timeout_ms", |c| {
                c.graphql_gateway.query_timeout_ms = 0
            }),
            ("graphql_gateway.max_concurrent_requests", |c| {
                c.graphql_gateway.max_concurrent_requests = 0
            }),
            ("mcp.query_timeout_ms", |c| c.mcp.query_timeout_ms = 0),
            ("mcp.max_concurrent_requests", |c| {
                c.mcp.max_concurrent_requests = 0
            }),
            ("http_gateway.query_timeout_ms", |c| {
                c.http_gateway.query_timeout_ms = 0
            }),
            ("http_gateway.max_concurrent_requests", |c| {
                c.http_gateway.max_concurrent_requests = 0
            }),
        ];
        for (name, mutate) in cases {
            let mut c = ProxyConfig::default();
            c.add_node("localhost:5432", "primary").unwrap();
            mutate(&mut c);
            let err = c.validate().unwrap_err().to_string();
            assert!(err.contains(name), "{name}: unexpected error {err}");
        }
    }

    #[test]
    fn gateway_result_caps_default_parse_and_validate_by_key() {
        let config: ProxyConfig = toml::from_str("").expect("parse");
        assert_eq!(config.http_gateway.max_result_rows, 10_000);
        assert_eq!(config.http_gateway.max_result_bytes, 16 * 1024 * 1024);
        assert_eq!(config.graphql_gateway.max_result_rows, 10_000);
        assert_eq!(config.graphql_gateway.max_result_bytes, 16 * 1024 * 1024);
        let parsed: ProxyConfig = toml::from_str(
            "[http_gateway]\nenabled = true\nmax_result_rows = 250\nmax_result_bytes = 4096\n\
             [graphql_gateway]\nenabled = true\nmax_result_rows = 7\nmax_result_bytes = 8\n",
        )
        .expect("parse");
        assert_eq!(parsed.http_gateway.max_result_rows, 250);
        assert_eq!(parsed.http_gateway.max_result_bytes, 4096);
        assert_eq!(parsed.graphql_gateway.max_result_rows, 7);
        assert_eq!(parsed.graphql_gateway.max_result_bytes, 8);

        type BadCase = (&'static str, fn(&mut ProxyConfig));
        let cases: [BadCase; 8] = [
            ("http_gateway.max_result_rows", |c| {
                c.http_gateway.max_result_rows = 0
            }),
            ("http_gateway.max_result_rows", |c| {
                c.http_gateway.max_result_rows = MCP_MAX_RESULT_ROWS_CEILING + 1
            }),
            ("http_gateway.max_result_bytes", |c| {
                c.http_gateway.max_result_bytes = 0
            }),
            ("http_gateway.max_result_bytes", |c| {
                c.http_gateway.max_result_bytes = MCP_MAX_RESULT_BYTES_CEILING + 1
            }),
            ("graphql_gateway.max_result_rows", |c| {
                c.graphql_gateway.max_result_rows = 0
            }),
            ("graphql_gateway.max_result_rows", |c| {
                c.graphql_gateway.max_result_rows = MCP_MAX_RESULT_ROWS_CEILING + 1
            }),
            ("graphql_gateway.max_result_bytes", |c| {
                c.graphql_gateway.max_result_bytes = 0
            }),
            ("graphql_gateway.max_result_bytes", |c| {
                c.graphql_gateway.max_result_bytes = MCP_MAX_RESULT_BYTES_CEILING + 1
            }),
        ];
        for (name, mutate) in cases {
            let mut c = ProxyConfig::default();
            c.add_node("localhost:5432", "primary").unwrap();
            mutate(&mut c);
            let err = c.validate().unwrap_err().to_string();
            assert!(err.contains(name), "{name}: unexpected error {err}");
        }
    }

    #[test]
    fn mcp_principals_parse_and_are_optional() {
        let absent: ProxyConfig = toml::from_str("").expect("parse");
        assert!(absent.mcp.principals.is_empty());
        let mut config: ProxyConfig = toml::from_str(
            "[mcp]\nenabled = true\nauth_token = \"shared\"\n\
             [[mcp.principals]]\nid = \"etl-agent\"\ntoken = \"t-etl\"\n\
             [[mcp.principals]]\nid = \"bi.agent_2\"\ntoken = \"t-bi\"\n",
        )
        .expect("parse");
        assert_eq!(config.mcp.principals.len(), 2);
        assert_eq!(config.mcp.principals[1].id, "bi.agent_2");
        assert_eq!(config.mcp.principals[1].token, "t-bi");
        config.add_node("localhost:5432", "primary").unwrap();
        config.validate().expect("valid principals");
        // The keys are known (no ignored-key warning, no did-you-mean).
        let known = known_config_keys();
        assert!(known.contains("mcp.principals.id"));
        assert!(known.contains("mcp.principals.token"));
    }

    #[test]
    fn mcp_principal_tokens_are_redacted() {
        let p = McpPrincipal {
            id: "etl-agent".into(),
            token: "s3cret-token".into(),
        };
        let debug = format!("{p:?}");
        assert!(
            debug.contains("etl-agent") && !debug.contains("s3cret"),
            "{debug}"
        );
        let mut c = ProxyConfig::default();
        c.mcp.principals.push(p.clone());
        let text = toml::to_string(&c).unwrap();
        assert!(
            !text.contains("s3cret"),
            "a config dump never carries a token"
        );
        assert!(!format!("{:?}", c.mcp).contains("s3cret"));
    }

    #[test]
    fn mcp_principals_validate_ids_and_tokens() {
        let principal = |id: &str, token: &str| McpPrincipal {
            id: id.into(),
            token: token.into(),
        };
        let base = || {
            let mut c = ProxyConfig::default();
            c.add_node("localhost:5432", "primary").unwrap();
            c.mcp.auth_token = Some("shared".into());
            c
        };
        let mut ok = base();
        ok.mcp.principals = vec![principal("a", "ta"), principal("B-1.x_y", "tb")];
        ok.validate().expect("valid");
        let long = "x".repeat(MCP_PRINCIPAL_ID_MAX_LEN);
        ok.mcp.principals = vec![principal(&long, "t")];
        ok.validate().expect("64 characters are allowed");

        for (principals, want) in [
            (
                vec![principal("", "t")],
                "mcp.principals[0].id must be 1 to 64",
            ),
            (
                vec![principal(&"x".repeat(MCP_PRINCIPAL_ID_MAX_LEN + 1), "t")],
                "must be 1 to 64",
            ),
            (vec![principal("a b", "t")], "may hold only"),
            (vec![principal("ünï", "t")], "may hold only"),
            (vec![principal("default", "t")], "reserved"),
            (
                vec![principal("a", "t1"), principal("a", "t2")],
                "mcp.principals[1].id \"a\" is used by an earlier entry",
            ),
            (vec![principal("a", "")], "must be non-empty"),
            (
                vec![principal("a", "same"), principal("b", "same")],
                "mcp.principals[1].token (id \"b\")",
            ),
            (vec![principal("a", "shared")], "auth_token"),
        ] {
            let mut c = base();
            c.mcp.principals = principals;
            let err = c.validate().unwrap_err().to_string();
            assert!(err.contains(want), "want {want:?}, got {err}");
            assert!(
                !err.contains("same\"") && !err.contains("t1"),
                "no token in {err}"
            );
        }
    }

    #[test]
    fn mcp_tool_cache_keys_default_off_and_parse() {
        let d = McpConfig::default();
        assert!(!d.tool_cache_enabled && !d.tool_cache_on());
        assert_eq!(d.tool_cache_ttl_secs, 60);
        assert_eq!(d.tool_cache_catalog_ttl_secs, 30);
        assert_eq!(d.tool_cache_max_entries, 10_000);
        assert_eq!(d.tool_cache_max_bytes, 64 * 1024 * 1024);
        assert_eq!(d.tool_cache_max_entries_per_principal, 1_000);
        assert_eq!(d.tool_cache_max_bytes_per_principal, 8 * 1024 * 1024);
        assert_eq!(d.tool_cache_max_entry_bytes, 1024 * 1024);
        assert_eq!(d.tool_cache_max_statement_bytes, 16 * 1024);
        let c: ProxyConfig = toml::from_str(
            "[mcp]\nenabled = true\ntool_cache_enabled = true\ntrust_backend_read_effects = true\ntool_cache_ttl_secs = 5\n\
             tool_cache_catalog_ttl_secs = 0\ntool_cache_max_entries = 7\n",
        )
        .unwrap();
        assert!(c.mcp.tool_cache_on());
        assert_eq!(c.mcp.tool_cache_ttl_secs, 5);
        assert_eq!(c.mcp.tool_cache_catalog_ttl_secs, 0);
        assert_eq!(c.mcp.tool_cache_max_entries, 7);
        let known = known_config_keys();
        for key in [
            "mcp.tool_cache_enabled",
            "mcp.tool_cache_ttl_secs",
            "mcp.tool_cache_catalog_ttl_secs",
            "mcp.tool_cache_max_entries",
            "mcp.tool_cache_max_bytes",
            "mcp.tool_cache_max_entries_per_principal",
            "mcp.tool_cache_max_bytes_per_principal",
            "mcp.tool_cache_max_entry_bytes",
            "mcp.tool_cache_max_statement_bytes",
        ] {
            assert!(known.contains(key), "{key}");
        }
        assert_eq!(
            ignored_key_hint("mcp.tool_cache_ttl", &known).as_deref(),
            Some("did you mean 'mcp.tool_cache_ttl_secs'?")
        );
    }

    #[test]
    fn mcp_tool_cache_bounds_validate_and_name_the_key() {
        let cases: [InvalidCase; 12] = [
            ("mcp.tool_cache_ttl_secs", |c| c.mcp.tool_cache_ttl_secs = 0),
            ("mcp.tool_cache_ttl_secs", |c| {
                c.mcp.tool_cache_ttl_secs = MCP_TOOL_CACHE_MAX_TTL_SECS + 1
            }),
            ("mcp.tool_cache_catalog_ttl_secs", |c| {
                c.mcp.tool_cache_catalog_ttl_secs = MCP_TOOL_CACHE_MAX_TTL_SECS + 1
            }),
            ("mcp.tool_cache_max_entries", |c| {
                c.mcp.tool_cache_max_entries = 0
            }),
            ("mcp.tool_cache_max_bytes", |c| {
                c.mcp.tool_cache_max_bytes = 0
            }),
            ("mcp.tool_cache_max_entries_per_principal", |c| {
                c.mcp.tool_cache_max_entries_per_principal = 0
            }),
            ("mcp.tool_cache_max_entries_per_principal", |c| {
                c.mcp.tool_cache_max_entries_per_principal = c.mcp.tool_cache_max_entries + 1
            }),
            ("mcp.tool_cache_max_bytes_per_principal", |c| {
                c.mcp.tool_cache_max_bytes_per_principal = c.mcp.tool_cache_max_bytes + 1
            }),
            ("mcp.tool_cache_max_entry_bytes", |c| {
                c.mcp.tool_cache_max_entry_bytes = 0
            }),
            ("mcp.tool_cache_max_entry_bytes", |c| {
                c.mcp.tool_cache_max_entry_bytes = c.mcp.tool_cache_max_bytes_per_principal + 1
            }),
            ("mcp.tool_cache_max_statement_bytes", |c| {
                c.mcp.tool_cache_max_statement_bytes = 0
            }),
            ("mcp.tool_cache_max_statement_bytes", |c| {
                c.mcp.tool_cache_max_statement_bytes =
                    MCP_TOOL_CACHE_MAX_STATEMENT_BYTES_CEILING + 1
            }),
        ];
        for (name, mutate) in cases {
            let mut c = ProxyConfig::default();
            c.add_node("localhost:5432", "primary").unwrap();
            mutate(&mut c);
            let err = c.validate().unwrap_err().to_string();
            assert!(err.contains(name), "{name}: unexpected error {err}");
        }
        // The edges themselves are accepted.
        let mut c = ProxyConfig::default();
        c.add_node("localhost:5432", "primary").unwrap();
        c.mcp.tool_cache_catalog_ttl_secs = 0;
        c.mcp.tool_cache_ttl_secs = MCP_TOOL_CACHE_MAX_TTL_SECS;
        c.mcp.tool_cache_max_entries_per_principal = c.mcp.tool_cache_max_entries;
        c.mcp.tool_cache_max_bytes_per_principal = c.mcp.tool_cache_max_bytes;
        c.mcp.tool_cache_max_entry_bytes = c.mcp.tool_cache_max_bytes;
        c.mcp.tool_cache_max_statement_bytes = MCP_TOOL_CACHE_MAX_STATEMENT_BYTES_CEILING;
        assert!(c.validate().is_ok());
    }

    /// The tool cache sees the writes to its backend when the backend is a
    /// node or this proxy's listener, or a logical source runs; otherwise
    /// strict_config refuses it (and a non-strict config loads). Without the
    /// `query-cache` feature strict_config refuses the cache outright.
    #[cfg(feature = "query-cache")]
    #[test]
    fn mcp_tool_cache_on_an_unobserved_backend_is_refused_under_strict_config() {
        let base = || {
            let mut c = ProxyConfig {
                listen_address: "0.0.0.0:6432".into(),
                ..ProxyConfig::default()
            };
            c.add_node("db1.internal:5432", "primary").unwrap();
            c.mcp.enabled = true;
            c.mcp.tool_cache_enabled = true;
            c.mcp.trust_backend_read_effects = true;
            c.mcp.backend_host = "elsewhere.internal".into();
            c.mcp.backend_port = 5432;
            c
        };
        let c = base();
        assert!(!c.mcp_tool_cache_sees_writes());
        c.validate().expect("non-strict: warned at startup only");
        let mut strict = base();
        strict.strict_config = true;
        let err = strict.validate().unwrap_err().to_string();
        assert!(
            err.contains("strict_config") && err.contains("elsewhere.internal:5432"),
            "{err}"
        );
        // Off, nothing is checked.
        strict.mcp.tool_cache_enabled = false;
        strict.validate().expect("tool cache off");

        for (host, port) in [
            ("db1.internal", 5432),
            ("DB1.internal", 5432),
            ("127.0.0.1", 6432),
            ("localhost", 6432),
        ] {
            let mut c = base();
            c.strict_config = true;
            c.mcp.backend_host = host.into();
            c.mcp.backend_port = port;
            assert!(c.mcp_tool_cache_sees_writes(), "{host}:{port}");
            c.validate()
                .unwrap_or_else(|e| panic!("{host}:{port}: {e}"));
        }
        // Another port of a node is another server.
        let mut c = base();
        c.mcp.backend_host = "db1.internal".into();
        c.mcp.backend_port = 5433;
        assert!(!c.mcp_tool_cache_sees_writes());
        // A logical source (with [cache]) sees every committed change.
        let mut c = base();
        c.cache.enabled = true;
        c.cache.invalidation_source = CacheInvalidationSource::Logical;
        assert!(c.mcp_tool_cache_sees_writes());
        c.cache.enabled = false;
        assert!(
            !c.mcp_tool_cache_sees_writes(),
            "no logical source without [cache]"
        );
    }

    #[cfg(feature = "query-cache")]
    #[test]
    fn http_sql_cache_requires_visible_writes() {
        let base = || {
            let mut c = ProxyConfig {
                listen_address: "0.0.0.0:6432".into(),
                ..ProxyConfig::default()
            };
            c.add_node("db1.internal:5432", "primary").unwrap();
            c.http_gateway.backend_host = "elsewhere.internal".into();
            c.http_gateway.backend_port = 5432;
            c
        };
        let mut c = base();
        assert!(!c.http_gateway_cache_sees_writes());
        c.http_gateway.backend_host = "db1.internal".into();
        assert!(c.http_gateway_cache_sees_writes());
        c.http_gateway.backend_host = "localhost".into();
        c.http_gateway.backend_port = 6432;
        assert!(c.http_gateway_cache_sees_writes());
        c.http_gateway.backend_host = "elsewhere.internal".into();
        c.http_gateway.backend_port = 5432;
        c.cache.enabled = true;
        c.cache.invalidation_source = CacheInvalidationSource::Logical;
        assert!(c.http_gateway_cache_sees_writes());
        c.cache.enabled = false;
        assert!(!c.http_gateway_cache_sees_writes());
    }

    /// A config with the memory tools on and one principal.
    fn memory_config() -> ProxyConfig {
        let mut c = ProxyConfig::default();
        c.add_node("localhost:5432", "primary").unwrap();
        c.mcp.enabled = true;
        c.mcp.memory_enabled = true;
        c.mcp.principals = vec![McpPrincipal {
            id: "agent".into(),
            token: "t-agent".into(),
        }];
        c
    }

    #[test]
    fn mcp_memory_keys_default_off_and_parse() {
        let d = McpConfig::default();
        assert!(!d.memory_enabled && !d.memory_on());
        assert_eq!(d.memory_table, "heliosdb_mcp_memory");
        assert!(!d.memory_auto_create);
        assert!(d.memory_backend_user.is_none());
        assert_eq!(d.memory_max_key_bytes, 256);
        assert_eq!(d.memory_max_value_bytes, 64 * 1024);
        assert_eq!(d.memory_max_entries_per_owner, 1_000);
        assert_eq!(d.memory_default_ttl_secs, 604_800);
        assert_eq!(d.memory_max_ttl_secs, 2_592_000);
        assert_eq!(d.memory_max_tags, 16);
        assert_eq!(d.memory_max_tag_bytes, 64);
        assert_eq!(d.memory_list_max_limit, 100);
        // The memory role defaults to the gateway's role and password.
        assert_eq!(d.memory_user(), d.backend_user);
        assert!(d.memory_shares_query_role());
        let mut c: ProxyConfig = toml::from_str(
            "[mcp]\nenabled = true\nbackend_password = \"main\"\nmemory_enabled = true\n\
             memory_table = \"agents.memory\"\nmemory_auto_create = true\n\
             memory_backend_user = \"mem\"\nmemory_backend_password = \"m-secret\"\n\
             memory_max_entries_per_owner = 5\nmemory_default_ttl_secs = 60\n\
             [[mcp.principals]]\nid = \"a\"\ntoken = \"t\"\n",
        )
        .unwrap();
        assert!(c.mcp.memory_on() && c.mcp.memory_auto_create);
        assert_eq!(c.mcp.memory_table, "agents.memory");
        assert_eq!(c.mcp.memory_user(), "mem");
        assert_eq!(c.mcp.memory_password(), Some("m-secret"));
        assert!(!c.mcp.memory_shares_query_role());
        assert_eq!(c.mcp.memory_max_entries_per_owner, 5);
        assert_eq!(c.mcp.memory_default_ttl_secs, 60);
        c.add_node("localhost:5432", "primary").unwrap();
        c.validate().unwrap();
        // The memory password is never serialised.
        let dumped = serde_json::to_string(&c.mcp).unwrap();
        assert!(!dumped.contains("m-secret"), "{dumped}");
        assert!(
            dumped.contains("\"memory_backend_user\":\"mem\""),
            "{dumped}"
        );
        let known = known_config_keys();
        for key in [
            "mcp.memory_enabled",
            "mcp.memory_table",
            "mcp.memory_auto_create",
            "mcp.memory_backend_user",
            "mcp.memory_backend_password",
            "mcp.memory_max_key_bytes",
            "mcp.memory_max_value_bytes",
            "mcp.memory_max_entries_per_owner",
            "mcp.memory_default_ttl_secs",
            "mcp.memory_max_ttl_secs",
            "mcp.memory_max_tags",
            "mcp.memory_max_tag_bytes",
            "mcp.memory_list_max_limit",
        ] {
            assert!(known.contains(key), "{key}");
        }
        assert_eq!(
            ignored_key_hint("mcp.memory_ttl_secs", &known).as_deref(),
            Some("did you mean 'mcp.memory_default_ttl_secs'?")
        );
        assert!(ignored_key_hint("mcp.memory", &known)
            .unwrap()
            .contains("flat under [mcp]"));
    }

    #[test]
    fn mcp_memory_bounds_validate_and_name_the_key() {
        let cases: [InvalidCase; 17] = [
            ("mcp.memory_table", |c| c.mcp.memory_table = String::new()),
            ("mcp.memory_table", |c| {
                c.mcp.memory_table = "memory; DROP TABLE x".into()
            }),
            ("mcp.memory_table", |c| c.mcp.memory_table = "a.b.c".into()),
            ("mcp.memory_table", |c| {
                c.mcp.memory_table = "1memory".into()
            }),
            ("mcp.memory_table", |c| {
                c.mcp.memory_table = "\"memory\"".into()
            }),
            ("mcp.memory_table", |c| {
                c.mcp.memory_table = "m".repeat(MCP_MEMORY_TABLE_PART_MAX_LEN + 1)
            }),
            ("mcp.memory_backend_password", |c| {
                c.mcp.memory_backend_password = Some("p".into())
            }),
            ("mcp.memory_backend_user", |c| {
                c.mcp.memory_backend_user = Some(" ".into())
            }),
            ("mcp.memory_max_key_bytes", |c| {
                c.mcp.memory_max_key_bytes = 0
            }),
            ("mcp.memory_max_key_bytes", |c| {
                c.mcp.memory_max_key_bytes = MCP_MEMORY_MAX_KEY_BYTES_CEILING + 1
            }),
            ("mcp.memory_max_value_bytes", |c| {
                c.mcp.memory_max_value_bytes = c.mcp.max_result_bytes + 1
            }),
            ("mcp.memory_max_entries_per_owner", |c| {
                c.mcp.memory_max_entries_per_owner = 0
            }),
            ("mcp.memory_max_ttl_secs", |c| {
                c.mcp.memory_max_ttl_secs = MCP_MEMORY_MAX_TTL_CEILING_SECS + 1
            }),
            ("mcp.memory_default_ttl_secs", |c| {
                c.mcp.memory_default_ttl_secs = c.mcp.memory_max_ttl_secs + 1
            }),
            ("mcp.memory_max_tags", |c| {
                c.mcp.memory_max_tags = MCP_MEMORY_MAX_TAGS_CEILING + 1
            }),
            ("mcp.memory_max_tag_bytes", |c| {
                c.mcp.memory_max_tag_bytes = 0
            }),
            ("mcp.memory_list_max_limit", |c| {
                c.mcp.memory_list_max_limit = MCP_MEMORY_LIST_MAX_LIMIT_CEILING + 1
            }),
        ];
        for (name, mutate) in cases {
            // Checked on every build, memory on or off.
            for on in [false, true] {
                let mut c = memory_config();
                c.mcp.memory_enabled = on;
                mutate(&mut c);
                let err = c.validate().unwrap_err().to_string();
                assert!(err.contains(name), "{name}: unexpected error {err}");
            }
        }
        // The edges themselves are accepted.
        let mut c = memory_config();
        c.mcp.memory_table = format!("s.{}", "m".repeat(MCP_MEMORY_TABLE_PART_MAX_LEN));
        c.mcp.memory_max_key_bytes = MCP_MEMORY_MAX_KEY_BYTES_CEILING;
        c.mcp.memory_max_value_bytes = c.mcp.max_result_bytes.min(8 * 1024 * 1024);
        c.mcp.memory_max_entries_per_owner = MCP_MEMORY_MAX_ENTRIES_CEILING;
        c.mcp.memory_max_ttl_secs = MCP_MEMORY_MAX_TTL_CEILING_SECS;
        c.mcp.memory_default_ttl_secs = MCP_MEMORY_MAX_TTL_CEILING_SECS;
        c.mcp.memory_max_tags = 0;
        c.mcp.memory_list_max_limit = MCP_MEMORY_LIST_MAX_LIMIT_CEILING;
        c.validate().unwrap();
        assert_eq!(mcp_memory_table_error("_Agent_Memory2"), None);
    }

    /// The memory tools need a `[[mcp.principals]]` entry (the shared
    /// `default` is refused), and strict_config refuses a memory role that is
    /// the `query` tool's role.
    #[test]
    fn mcp_memory_needs_principals_and_a_separate_role_under_strict_config() {
        let mut c = memory_config();
        c.mcp.principals.clear();
        let err = c.validate().unwrap_err().to_string();
        assert!(err.contains("[[mcp.principals]]"), "{err}");
        // Off ([mcp] or memory), nothing is required.
        c.mcp.memory_enabled = false;
        c.validate().unwrap();
        c.mcp.memory_enabled = true;
        c.mcp.enabled = false;
        c.validate().unwrap();

        let c = memory_config();
        c.validate().expect("non-strict: warned at startup only");
        let mut strict = memory_config();
        strict.strict_config = true;
        let err = strict.validate().unwrap_err().to_string();
        assert!(
            err.contains("strict_config") && err.contains("memory_backend_user"),
            "{err}"
        );
        // Naming the gateway's own role is still a shared role.
        strict.mcp.memory_backend_user = Some(strict.mcp.backend_user.clone());
        assert!(strict.validate().is_err());
        strict.mcp.memory_backend_user = Some("helios_memory".into());
        strict.mcp.memory_backend_password = Some("m".into());
        strict.validate().unwrap();
        assert_eq!(strict.mcp.memory_password(), Some("m"));
    }

    #[test]
    fn mcp_result_caps_default_and_parse() {
        let defaults = McpConfig::default();
        assert_eq!(defaults.max_result_rows, 10_000);
        assert_eq!(defaults.max_result_bytes, 16 * 1024 * 1024);
        let config: ProxyConfig = toml::from_str(
            "[mcp]\nenabled = true\nmax_result_rows = 250\nmax_result_bytes = 4096\n",
        )
        .expect("parse");
        assert_eq!(config.mcp.max_result_rows, 250);
        assert_eq!(config.mcp.max_result_bytes, 4096);
        // An absent section keeps the defaults.
        let absent: ProxyConfig = toml::from_str("").expect("parse");
        assert_eq!(absent.mcp.max_result_rows, 10_000);
        assert_eq!(absent.mcp.max_result_bytes, 16 * 1024 * 1024);
    }

    #[test]
    fn mcp_result_caps_validate_range_and_name_the_key() {
        let mut c = ProxyConfig::default();
        c.add_node("localhost:5432", "primary").unwrap();
        assert!(c.validate().is_ok());

        let cases: [InvalidCase; 4] = [
            ("mcp.max_result_rows", |c| c.mcp.max_result_rows = 0),
            ("mcp.max_result_rows", |c| {
                c.mcp.max_result_rows = MCP_MAX_RESULT_ROWS_CEILING + 1
            }),
            ("mcp.max_result_bytes", |c| c.mcp.max_result_bytes = 0),
            ("mcp.max_result_bytes", |c| {
                c.mcp.max_result_bytes = MCP_MAX_RESULT_BYTES_CEILING + 1
            }),
        ];
        for (name, mutate) in cases {
            let mut c = ProxyConfig::default();
            c.add_node("localhost:5432", "primary").unwrap();
            mutate(&mut c);
            let err = c.validate().unwrap_err().to_string();
            assert!(err.contains(name), "{name}: unexpected error {err}");
        }

        // The ceilings themselves are accepted.
        let mut c = ProxyConfig::default();
        c.add_node("localhost:5432", "primary").unwrap();
        c.mcp.max_result_rows = MCP_MAX_RESULT_ROWS_CEILING;
        c.mcp.max_result_bytes = MCP_MAX_RESULT_BYTES_CEILING;
        assert!(c.validate().is_ok());
    }

    #[test]
    fn substitute_env_ignores_inline_comments_and_escapes_basic_strings() {
        std::env::remove_var("HELIOS_SUBST_TEST_INLINE_COMMENT");
        let input = "listen_address = \"127.0.0.1:5432\" # override via ${HELIOS_SUBST_TEST_INLINE_COMMENT}\n\
                     tag = \"url#frag-${HELIOS_SUBST_TEST_INLINE_COMMENT:-ok}\" # trailing ${HELIOS_SUBST_TEST_INLINE_COMMENT}\n";
        let out = substitute_env(input).unwrap();
        assert!(out.contains("tag = \"url#frag-ok\""), "{out}");
        assert!(
            out.contains("# override via ${HELIOS_SUBST_TEST_INLINE_COMMENT}"),
            "{out}"
        );

        std::env::set_var("HELIOS_SUBST_TEST_QUOTES", "pa\"ss\\word\nline2");
        let raw = "admin_token = \"${HELIOS_SUBST_TEST_QUOTES}\"\n[[nodes]]\nhost = \"db\"\nrole = \"primary\"\n";
        let expanded = substitute_env(raw).unwrap();
        std::env::remove_var("HELIOS_SUBST_TEST_QUOTES");
        let parsed: ProxyConfig = toml::from_str(&expanded).expect("valid TOML after escaping");
        assert_eq!(parsed.admin_token.as_deref(), Some("pa\"ss\\word\nline2"));
    }

    #[test]
    fn non_loopback_unauthenticated_gateways_follow_owner_decision_a3() {
        let base = || {
            let mut c = ProxyConfig::default();
            c.add_node("localhost:5432", "primary").unwrap();
            c
        };

        // Default GraphqlGatewayConfig keeps 0.0.0.0:9091.
        assert_eq!(
            GraphqlGatewayConfig::default().listen_address,
            "0.0.0.0:9091"
        );

        // HTTP gateway off loopback without auth: warns when non-strict, errors when strict.
        let mut c = base();
        c.http_gateway.enabled = true;
        c.http_gateway.listen_address = "0.0.0.0:9093".into();
        assert!(c.validate().is_ok());
        c.strict_config = true;
        let err = c.validate().unwrap_err().to_string();
        assert!(
            err.contains("http_gateway")
                && err.contains("auth_token")
                && err.contains("allow_insecure = true"),
            "{err}"
        );
        c.http_gateway.allow_insecure = true;
        assert!(c.validate().is_ok());
        c.http_gateway.allow_insecure = false;
        c.http_gateway.auth_token = Some("tok".into());
        assert!(c.validate().is_ok());

        // GraphQL gateway (only under graphql-gateway feature when strict_config is true).
        #[cfg(feature = "graphql-gateway")]
        {
            let mut g = base();
            g.strict_config = true;
            g.graphql_gateway.enabled = true;
            let err = g.validate().unwrap_err().to_string();
            assert!(
                err.contains("graphql_gateway") && err.contains("allow_insecure = true"),
                "{err}"
            );
            g.graphql_gateway.allow_insecure = true;
            assert!(g.validate().is_ok());
        }

        // MCP gateway off loopback without auth_token or principals: rejected under strict_config,
        // accepted with principals or auth_token or allow_insecure.
        let mut m = base();
        m.mcp.enabled = true;
        m.mcp.listen_address = "0.0.0.0:9092".into();
        assert!(m.validate().is_ok());
        m.strict_config = true;
        let err = m.validate().unwrap_err().to_string();
        assert!(
            err.contains("[mcp]") && err.contains("allow_insecure = true"),
            "{err}"
        );
        m.mcp.principals.push(McpPrincipal {
            id: "agent1".into(),
            token: "sec".into(),
        });
        assert!(m.validate().is_ok());
    }

    #[test]
    fn mirror_circuit_breaker_scram_and_replay_limit_validations() {
        let base = || {
            let mut c = ProxyConfig::default();
            c.add_node("localhost:5432", "primary").unwrap();
            c
        };

        // [mirror] when enabled
        for bad_rate in [-0.1, 1.1, f64::NAN, f64::INFINITY] {
            let mut c = base();
            c.mirror.enabled = true;
            c.mirror.sample_rate = bad_rate;
            let err = c.validate().unwrap_err().to_string();
            assert!(err.contains("mirror.sample_rate"), "{err}");
        }
        let mut c = base();
        c.mirror.enabled = true;
        c.mirror.queue_size = 0;
        assert!(c
            .validate()
            .unwrap_err()
            .to_string()
            .contains("mirror.queue_size"));

        // [circuit_breaker] when enabled
        for (mutate, key) in [
            (
                (|c: &mut ProxyConfig| c.circuit_breaker.failure_threshold = 0)
                    as fn(&mut ProxyConfig),
                "circuit_breaker.failure_threshold",
            ),
            (
                |c: &mut ProxyConfig| c.circuit_breaker.open_secs = 0,
                "circuit_breaker.open_secs",
            ),
            (
                |c: &mut ProxyConfig| c.circuit_breaker.success_threshold = 0,
                "circuit_breaker.success_threshold",
            ),
        ] {
            let mut c = base();
            c.circuit_breaker.enabled = true;
            mutate(&mut c);
            let err = c.validate().unwrap_err().to_string();
            assert!(err.contains(key), "{key}: {err}");
        }

        // [auth] mode = "scram" requires non-empty auth_file
        let mut c = base();
        c.auth.mode = AuthMode::Scram;
        assert!(c
            .validate()
            .unwrap_err()
            .to_string()
            .contains("auth.auth_file"));
        c.auth.auth_file = Some("   ".into());
        assert!(c
            .validate()
            .unwrap_err()
            .to_string()
            .contains("auth.auth_file"));
        c.auth.auth_file = Some("/etc/helios/users.txt".into());
        assert!(c.validate().is_ok());

        // [limits] max_concurrent_replays_per_node
        assert_eq!(LimitsToml::default().max_concurrent_replays_per_node, 8);
        let mut c = base();
        c.limits.max_concurrent_replays_per_node = tokio::sync::Semaphore::MAX_PERMITS + 1;
        assert!(c
            .validate()
            .unwrap_err()
            .to_string()
            .contains("limits.max_concurrent_replays_per_node"));
    }

    #[test]
    fn known_config_keys_covers_every_populated_option_and_vec_field() {
        let mut full = ProxyConfig {
            admin_token: Some("tok".into()),
            tls: Some(TlsConfig {
                enabled: true,
                cert_path: "cert.pem".into(),
                key_path: "key.pem".into(),
                ca_path: Some("ca.pem".into()),
                require_client_cert: true,
                backend_tls_mode: BackendTlsMode::Prefer,
                backend_ca_path: Some("bca.pem".into()),
            }),
            ..Default::default()
        };
        full.health.user = Some("u".into());
        full.health.password = Some("p".into());
        full.health.database = Some("d".into());
        full.admin.db_vitals.user = Some("vu".into());
        full.admin.db_vitals.password = Some("vp".into());
        full.admin.db_vitals.database = Some("vd".into());
        full.topology.password = Some("tp".into());
        full.observability.otlp_endpoint = Some("http://otel:4318/v1/traces".into());
        full.observability.deployment_environment = Some("prod".into());
        full.topology
            .heliosdb_endpoints
            .push("http://127.0.0.1:8080".into());
        full.auth.auth_file = Some("users.txt".into());
        full.auto_promote.promote_url = Some("http://localhost:8008/promote".into());
        full.auto_promote.state_path = Some(std::path::PathBuf::from(
            "/var/lib/heliosdb-proxy/promote-votes.json",
        ));
        full.plugins.trust_root = Some("/etc/helios/keys".into());
        full.branch.admin_password = Some("bp".into());
        let mut node = NodeConfig::new("db", 5432);
        node.role = NodeRole::Primary;
        node.name = Some("n1".into());
        node.priority = Some(10);
        node.tags.push("vector".into());
        full.nodes.push(node);
        full.schema_routing.discovery_user = Some("disc".into());
        full.schema_routing.discovery_password = Some("dp".into());
        full.schema_routing.discovery_database = Some("dd".into());
        full.schema_routing.tables.push(SchemaRoutingTableToml {
            name: "events".into(),
            workload: "olap".into(),
            preferred_node: "n1".into(),
        });
        full.schema_routing.rules.push(SchemaRoutingRuleToml {
            pattern: Some("^SELECT".into()),
            table: Some("events".into()),
            workload: Some("olap".into()),
            target: "n1".into(),
            priority: 10,
        });
        full.hba.push(HbaRule {
            action: HbaAction::Allow,
            user: "all".into(),
            database: "all".into(),
            address: "all".into(),
        });
        full.agent_contracts
            .push(crate::agent_contract::AgentContract {
                id: "c1".into(),
                read_only: true,
                allowed_verbs: Some(vec!["SELECT".into()]),
                allowed_tables: Some(vec!["orders".into()]),
                denied_tables: vec!["secrets".into()],
                require_predicate_on: vec![crate::agent_contract::PredicateRule {
                    table: "orders".into(),
                    column: "tenant_id".into(),
                }],
                require_limit: true,
                max_rows: Some(100),
                allow_branch_tools: true,
            });
        full.cache.dependency_resolution = Some(DependencyResolution::Catalog);
        full.cache.warm_queries.push("SELECT 1".into());
        full.fleet.node_id = Some("proxy-1".into());
        full.fleet.peers.push("http://127.0.0.1:9091".into());
        full.fleet.secret = Some("s".into());
        full.fleet.secret_file = Some("/etc/helios/fleet.key".into());
        full.sharding.two_phase_commit_mode = Some(TwoPhaseCommitMode::Auto);
        full.sharding.home_shard = Some("s0".into());
        full.sharding.handover_state_path = Some("/var/lib/helios/handover-state.json".into());
        full.sharding.two_phase_journal_dir = Some("/var/lib/helios/2pc".into());
        full.sharding.shards.push(ShardGroupConfig {
            id: "s0".into(),
            primary: "127.0.0.1:5432".into(),
            replicas: vec!["127.0.0.1:5433".into()],
            slot_ranges: vec![(0, 16383)],
            list_values: vec!["free".into()],
            range_bounds: Some(("a".into(), "z".into())),
            region: Some("us-east".into()),
            tenants: vec!["acme".into()],
            schemas: vec!["public".into()],
            authority_epoch: 1,
        });
        full.sharding.tables.push(ShardedTableConfig {
            name: "orders".into(),
            class: TableShardClass::Sharded,
            key_columns: vec![ShardKeyColumn {
                name: "id".into(),
                family: KeyFamily::Integer,
            }],
            columns: vec!["id".into(), "region".into()],
            function: Some(ShardFunction::HdbSlotV1),
            keyless_write: Some(KeylessWritePolicy::Refuse),
            colocation_group: Some("core".into()),
            residency_column: Some("region".into()),
        });
        full.cache.warm_database = Some("postgres".into());
        full.cache.peer_mesh_listen = Some("127.0.0.1:19100".into());
        full.cache.peer_mesh_peers.push("127.0.0.1:19101".into());
        full.cache.tables.push(CacheTableToml {
            name: "orders".into(),
            ttl_secs: Some(60),
            exclude: false,
        });
        full.query_rewrite.rules.push(RewriteRuleToml {
            match_table: Some("orders".into()),
            match_regex: Some("^SELECT".into()),
            replace_table_with: Some("orders_v2".into()),
            append_where: Some("1=1".into()),
            add_limit: Some(50),
        });
        full.mirror.backend_password = Some("mp".into());
        full.mirror.backend_database = Some("md".into());
        full.mirror.source_password = Some("sp".into());
        full.mirror.source_database = Some("sd".into());
        full.http_gateway.backend_password = Some("hp".into());
        full.http_gateway.backend_database = Some("hd".into());
        full.http_gateway.auth_token = Some("ht".into());
        full.graphql_gateway.backend_password = Some("gp".into());
        full.graphql_gateway.backend_database = Some("gd".into());
        full.graphql_gateway.auth_token = Some("gt".into());
        full.graphql_gateway.tables.push(GqlTableToml {
            name: "orders".into(),
            columns: vec!["id".into()],
        });
        full.mcp.backend_password = Some("mp".into());
        full.mcp.backend_database = Some("md".into());
        full.mcp.contract = Some("c1".into());
        full.mcp.auth_token = Some("mt".into());
        full.mcp.principals.push(McpPrincipal {
            id: "agent1".into(),
            token: "t1".into(),
        });
        full.mcp.memory_backend_user = Some("mem".into());
        full.mcp.memory_backend_password = Some("memp".into());
        full.lag_routing.causal_token_secret = Some("causal-secret".into());
        full.batch.tables.push("public.events".into());
        full.multi_tenancy.quota_state_path = Some("/var/lib/helios/tenant-quotas.json".into());
        full.multi_tenancy.tenant_settings.push(TenantSpec {
            id: "acme".into(),
            isolation: TenantIsolation::Schema,
            schema: Some("acme_s".into()),
            database: Some("acme_db".into()),
            branch: Some("acme_br".into()),
            max_clients: Some(10),
            max_active_queries: Some(5),
            max_replay_bytes: Some(1024),
            max_journal_bytes: Some(2048),
            pool_max_idle: Some(2),
            pool_max_connections: Some(4),
            cache_tier: Some(TenantCacheTier::L1Only),
            reset_on_owner_change: Some(true),
            skip_clean_reset: Some(false),
        });
        full.pool_mode.overrides.push(PoolModeOverrideConfig {
            name: "fast-app".into(),
            database: Some("app".into()),
            user: Some("app_user".into()),
            tenant: Some("acme".into()),
            reset_on_owner_change: Some(true),
            skip_clean_reset: Some(false),
        });
        full.rate_limit.overrides.push(RateLimitOverrideToml {
            key: "user:alice".into(),
            qps: Some(50),
            burst: Some(100),
            max_concurrent: Some(4),
            on_limit: Some(RateLimitExceededAction::Queue),
        });
        full.circuit_breaker.nodes.push(CircuitBreakerNodeToml {
            node: "n1".into(),
            failure_threshold: Some(5),
            failure_window_secs: Some(30),
            open_secs: Some(10),
            success_threshold: Some(2),
            half_open_max_probes: Some(2),
        });
        full.analytics.slow_query.threshold_ms = Some(500);
        full.analytics.slow_query.log_file = Some("/var/log/heliosproxy/slow.log".into());

        fn collect_paths(
            prefix: &str,
            value: &toml::Value,
            out: &mut std::collections::BTreeSet<String>,
        ) {
            match value {
                toml::Value::Table(table) => {
                    for (k, v) in table {
                        let p = if prefix.is_empty() {
                            k.clone()
                        } else {
                            format!("{prefix}.{k}")
                        };
                        out.insert(p.clone());
                        collect_paths(&p, v, out);
                    }
                }
                toml::Value::Array(items) => {
                    for item in items {
                        collect_paths(prefix, item, out);
                    }
                }
                _ => {}
            }
        }

        let value = toml::Value::try_from(&full).expect("full config serialises");
        let mut populated_paths = std::collections::BTreeSet::new();
        collect_paths("", &value, &mut populated_paths);
        // Secret fields skipped on serialisation must also be known.
        populated_paths.insert("mcp.principals.token".into());
        populated_paths.insert("mcp.memory_backend_password".into());
        populated_paths.insert("lag_routing.causal_token_secret".into());
        populated_paths.insert("admin.db_vitals.password".into());
        populated_paths.insert("observability.headers".into());

        let known = known_config_keys();
        let missing: Vec<&String> = populated_paths.difference(&known).collect();
        assert!(
            missing.is_empty(),
            "populated ProxyConfig fields missing from known_config_keys(): {missing:?}"
        );
    }

    #[test]
    fn auto_promote_state_path_parses_with_zero_ignored_keys_and_validates() {
        assert!(AutoPromoteConfig::default().state_path.is_none());

        let toml_str = r#"
            [topology]
            provider = "postgres"
            [[nodes]]
            host = "127.0.0.1"
            port = 5432
            role = "primary"
            [[nodes]]
            host = "127.0.0.1"
            port = 5433
            role = "standby"
            [auto_promote]
            enabled = true
            state_path = "/var/lib/heliosdb-proxy/custom-votes.json"
        "#;
        let (cfg, ignored) = deserialize_reporting_ignored_paths(toml_str).unwrap();
        assert!(
            ignored.is_empty(),
            "unexpected ignored keys for auto_promote.state_path: {ignored:?}"
        );
        assert_eq!(
            cfg.auto_promote.state_path,
            Some(std::path::PathBuf::from(
                "/var/lib/heliosdb-proxy/custom-votes.json"
            ))
        );
        cfg.auto_promote.validate(&cfg).unwrap();

        let mut bad = cfg.clone();
        bad.auto_promote.state_path = Some(std::path::PathBuf::new());
        assert!(
            bad.auto_promote.validate(&bad).is_err(),
            "empty auto_promote.state_path must be rejected when enabled"
        );
    }

    #[test]
    fn switchover_and_batch_and_stage3_keys_parse_and_validate() {
        let d = SwitchoverToml::default();
        assert_eq!(
            (
                d.max_hold_ms,
                d.max_held_requests,
                d.hold_reads,
                d.auto_hold_on_leader_loss,
                d.release_jitter_ms,
                d.reconnect_backoff_base_ms,
                d.reconnect_backoff_cap_ms,
                d.standby_redial_ms
            ),
            (5_000, 10_000, false, false, 100, 100, 2_000, 100)
        );
        assert!(!PoolModeConfig::default().multiplex_session_settings);
        assert!(LagRoutingToml::default().causal_lsn);
        assert!(LagRoutingToml::default().causal_token_secret.is_none());

        let base = "[[nodes]]\nhost = \"db\"\nrole = \"primary\"\n";
        let (parsed, ignored) = deserialize_reporting_ignored_paths(&format!(
            "{base}[switchover]\nmax_hold_ms = 750\nmax_held_requests = 3\nhold_reads = true\n\
             auto_hold_on_leader_loss = true\nrelease_jitter_ms = 0\n\
             reconnect_backoff_base_ms = 10\nreconnect_backoff_cap_ms = 40\nstandby_redial_ms = 5\n\
             [batch]\nenabled = true\ntables = [\"public.events\", 'app.\"Log\"']\n\
             max_rows = 50\nmax_wait_ms = 5\nmax_bytes = 4096\n\
             [lag_routing]\ncausal_lsn = true\ncausal_token_secret = \"hmac-key\"\n\
             [pool_mode]\nmultiplex_session_settings = true\n"
        ))
        .unwrap();
        assert!(ignored.is_empty(), "unexpected ignored keys: {ignored:?}");
        assert!(parsed.validate().is_ok());
        assert_eq!(parsed.switchover.max_hold_ms, 750);
        assert_eq!(
            parsed.lag_routing.causal_token_secret.as_deref(),
            Some("hmac-key")
        );
        let resolved = parsed.batch.to_coalesce_config().unwrap();
        assert_eq!(resolved.tables.len(), 2);
        assert_eq!(resolved.tables[1].name, "Log");

        let mut bad_secret = parsed.clone();
        bad_secret.lag_routing.causal_token_secret = Some("  ".into());
        assert!(bad_secret.validate().is_err());

        let mut bad_batch = parsed.clone();
        bad_batch.batch.tables.clear();
        assert!(bad_batch.validate().is_err());
    }
}

#[cfg(test)]
mod cache_effects_contract_tests {
    use super::*;

    #[test]
    fn cache_effects_contract_defaults_and_keys_are_independent() {
        let mut config = ProxyConfig::default();
        assert!(!config.cache.trust_backend_read_effects);
        assert!(!config.mcp.trust_backend_read_effects);
        for key in [
            "cache.trust_backend_read_effects",
            "mcp.trust_backend_read_effects",
        ] {
            assert!(known_config_keys().contains(key), "{key}");
        }
        for pg in [false, true] {
            config.cache.trust_backend_read_effects = pg;
            config.mcp.enabled = true;
            config.mcp.tool_cache_enabled = true;
            config.mcp.trust_backend_read_effects = false;
            assert!(!config.mcp.tool_cache_on());
            config.mcp.trust_backend_read_effects = true;
            assert!(config.mcp.tool_cache_on());
        }
        let parsed: ProxyConfig = toml::from_str(
            "[cache]\ntrust_backend_read_effects = true\n[mcp]\ntrust_backend_read_effects = false\n"
        ).unwrap();
        assert!(parsed.cache.trust_backend_read_effects);
        assert!(!parsed.mcp.trust_backend_read_effects);
    }
}

#[cfg(test)]
mod policy_section_tests {
    use super::*;

    const NODES: &str =
        "[[nodes]]\nhost = \"10.0.0.1\"\nport = 5432\nrole = \"primary\"\nname = \"main\"\n";

    fn parse(text: &str) -> (ProxyConfig, Vec<String>) {
        deserialize_reporting_ignored_paths(&format!("{NODES}{text}")).unwrap()
    }

    fn invalid(text: &str) -> String {
        let (config, ignored) = parse(text);
        assert!(ignored.is_empty(), "{ignored:?}");
        config.validate().unwrap_err().to_string()
    }

    const FULL: &str = r#"
[rate_limit]
enabled = true
default_qps = 200
default_burst = 400
max_concurrent = 8
key_by = "tenant"
unknown_tenant_key = "_unknown"
window_max_requests = 1000
window_secs = 10
window_sub_windows = 20
cleanup_interval_secs = 30
max_buckets = 500
cost_estimation = true
cost_hints = "raise_only"
max_cost = 50
on_limit = "throttle"
max_wait_ms = 2500
queue_size = 64
throttle_delay_ms = 20
priority_by_user = { batch = "background", report = "low", payments = "critical" }
[rate_limit.priority]
critical = 0.5
high = 0.75
normal = 1.0
low = 1.5
background = 2.0
[rate_limit.costs]
select = 2
insert = 3
update = 4
delete = 5
ddl = 20
admin = 6
transaction = 1
vector_search = 7
other = 2
full_scan_multiplier = 3
expensive_clause = 2
join = 2
subquery = 3
aggregation = 2
cte = 2
max_cost = 40
[[rate_limit.overrides]]
key = "tenant:acme"
qps = 50
burst = 60
max_concurrent = 2
on_limit = "queue"
[[rate_limit.overrides]]
key = "ip:10.1.2.3"
on_limit = "reject"
[circuit_breaker]
enabled = true
failure_threshold = 4
failure_window_secs = 20
open_secs = 7
success_threshold = 2
half_open_max_probes = 3
trip_on_sqlstates = ["57P01", "53300"]
adaptive_enabled = true
adaptive_window_secs = 600
adaptive_min_threshold = 0
adaptive_max_threshold = 40
adaptive_sigma = 2.5
adaptive_min_samples = 6
[[circuit_breaker.nodes]]
node = "main"
failure_threshold = 9
open_secs = 30
[analytics]
enabled = true
slow_query_ms = 250
expose_query_text = true
[analytics.slow_query]
enabled = false
threshold_ms = 300
max_query_length = 512
max_recent_entries = 50
log_file = "/var/log/heliosproxy/slow.log"
[analytics.patterns]
n_plus_one_detection = true
n_plus_one_threshold = 4
n_plus_one_window_ms = 2000
burst_detection = false
burst_threshold = 30
burst_window_ms = 250
session_history_size = 40
session_timeout_secs = 120
max_sessions = 500
max_alerts = 20
[analytics.sampling]
enabled = true
rate = 0.25
always_sample_slow = false
always_sample_errors = true
"#;

    #[test]
    fn every_policy_key_parses_and_validates() {
        let (config, ignored) = parse(FULL);
        assert!(ignored.is_empty(), "{ignored:?}");
        config.validate().unwrap();
        let rl = &config.rate_limit;
        assert_eq!(rl.key_by, RateLimitKeyBy::Tenant);
        assert_eq!(rl.unknown_tenant_key, "_unknown");
        assert_eq!(rl.on_limit, RateLimitExceededAction::Throttle);
        assert_eq!(rl.cost_hints, RateLimitCostHints::RaiseOnly);
        assert_eq!(rl.priority_by_user["payments"], RateLimitPriority::Critical);
        assert_eq!(rl.priority_by_user["batch"], RateLimitPriority::Background);
        assert_eq!(rl.priority.critical, 0.5);
        assert_eq!(rl.costs.vector_search, 7);
        assert_eq!(rl.costs.join, 2);
        assert_eq!(rl.costs.subquery, 3);
        assert_eq!(rl.overrides.len(), 2);
        assert_eq!(
            rl.overrides[0].on_limit,
            Some(RateLimitExceededAction::Queue)
        );
        let cb = &config.circuit_breaker;
        assert_eq!(cb.failure_window_secs, 20);
        assert_eq!(cb.half_open_max_probes, 3);
        assert_eq!(cb.adaptive_floor(), 4, "0 = failure_threshold");
        assert_eq!(cb.nodes[0].failure_threshold, Some(9));
        let a = &config.analytics;
        assert!(a.expose_query_text && !a.slow_query.enabled);
        assert_eq!(a.effective_slow_query_ms(), 300);
        assert_eq!(
            a.slow_query.log_file.as_deref(),
            Some("/var/log/heliosproxy/slow.log")
        );
        assert_eq!(a.patterns.n_plus_one_window_ms, 2000);
        assert_eq!(a.patterns.max_alerts, 20);
        assert_eq!(a.sampling.rate, 0.25);

        let known = known_config_keys();
        for key in [
            "rate_limit.cost_hints",
            "rate_limit.on_limit",
            "rate_limit.priority.critical",
            "rate_limit.priority.background",
            "rate_limit.costs.join",
            "rate_limit.costs.subquery",
            "rate_limit.costs.aggregation",
            "rate_limit.costs.cte",
            "rate_limit.overrides.on_limit",
            "circuit_breaker.trip_on_sqlstates",
            "circuit_breaker.nodes.half_open_max_probes",
            "analytics.patterns.n_plus_one_window_ms",
            "analytics.slow_query.threshold_ms",
            "analytics.slow_query.log_file",
            "analytics.sampling.always_sample_errors",
        ] {
            assert!(known.contains(key), "{key}");
        }
    }

    #[test]
    fn the_defaults_reproduce_the_old_behaviour() {
        let (config, _) = parse("");
        let rl = &config.rate_limit;
        assert!(!rl.cost_estimation);
        assert_eq!(rl.on_limit, RateLimitExceededAction::Reject);
        assert_eq!(rl.unknown_tenant_key, "_unknown");
        assert_eq!(rl.window_max_requests, 0);
        assert_eq!(rl.max_wait_ms, 5000);
        assert!(rl.overrides.is_empty() && rl.priority_by_user.is_empty());
        let cb = &config.circuit_breaker;
        assert_eq!((cb.failure_window_secs, cb.half_open_max_probes), (30, 2));
        assert!(!cb.adaptive_enabled && cb.trip_on_sqlstates.is_empty());
        let p = &config.analytics.patterns;
        assert_eq!((p.n_plus_one_window_ms, p.max_alerts), (5000, 1000));
        assert!(!config.analytics.expose_query_text);
        assert_eq!(config.analytics.effective_slow_query_ms(), 1000);
    }

    #[test]
    fn the_aliases_are_accepted() {
        let (config, ignored) = parse(
            "[rate_limit]\ndefault_concurrency = 7\ncost_estimation_enabled = true\n\
             exceeded_action = \"queue\"\n\
             [[rate_limit.overrides]]\nkey = \"user:alice\"\nexceeded_action = \"throttle\"\n\
             [circuit_breaker]\ncooldown_secs = 42\nhalf_open_success_threshold = 9\n",
        );
        assert!(ignored.is_empty(), "{ignored:?}");
        assert_eq!(config.rate_limit.max_concurrent, 7);
        assert!(config.rate_limit.cost_estimation);
        assert_eq!(config.rate_limit.on_limit, RateLimitExceededAction::Queue);
        assert_eq!(
            config.rate_limit.overrides[0].on_limit,
            Some(RateLimitExceededAction::Throttle)
        );
        assert_eq!(config.circuit_breaker.open_secs, 42);
        assert_eq!(config.circuit_breaker.success_threshold, 9);
    }

    #[test]
    fn invalid_policy_settings_are_refused_by_name() {
        let on = "[rate_limit]\nenabled = true\n";
        for (text, needle) in [
            (format!("{on}cost_hints = \"raise_only\"\n"), "cost_estimation"),
            (format!("{on}default_qps = 0\n"), "default_qps"),
            (format!("{on}on_limit = \"queue\"\nqueue_size = 0\n"), "queue_size"),
            (format!("{on}on_limit = \"throttle\"\nthrottle_delay_ms = 0\n"), "throttle_delay_ms"),
            (format!("{on}[rate_limit.priority]\nhigh = 0.0\n"), "priority"),
            (format!("{on}[[rate_limit.overrides]]\nkey = \"user\"\nqps = 1\n"), "rate-limit key"),
            (format!("{on}[[rate_limit.overrides]]\nkey = \"ip:nope\"\nqps = 1\n"), "IP address"),
            (format!("{on}[[rate_limit.overrides]]\nkey = \"user:a\"\n"), "sets nothing"),
            (
                format!("{on}[[rate_limit.overrides]]\nkey = \"user:a\"\nqps = 1\n[[rate_limit.overrides]]\nkey = \"user:a\"\nburst = 1\n"),
                "two entries",
            ),
            (format!("{on}[[rate_limit.overrides]]\nkey = \"global\"\nqps = 0\n"), "qps and burst"),
            ("[rate_limit]\nwindow_secs = 1\nwindow_sub_windows = 5000\n".to_string(), "window_sub_windows"),
            ("[rate_limit]\nunknown_tenant_key = \" \"\n".to_string(), "unknown_tenant_key"),
            ("[circuit_breaker]\nhalf_open_max_probes = 0\n".to_string(), "half_open_max_probes"),
            ("[circuit_breaker]\ntrip_on_sqlstates = [\"57p01\"]\n".to_string(), "SQLSTATE"),
            ("[[circuit_breaker.nodes]]\nnode = \"elsewhere:5432\"\nopen_secs = 1\n".to_string(), "not a configured node"),
            ("[[circuit_breaker.nodes]]\nnode = \"main\"\n".to_string(), "sets nothing"),
            (
                "[circuit_breaker]\nadaptive_enabled = true\nadaptive_window_secs = 5\n".to_string(),
                "adaptive_window_secs",
            ),
            (
                "[circuit_breaker]\nadaptive_enabled = true\nadaptive_window_secs = 200\n".to_string(),
                "cover adaptive_min_samples (10) failure windows of 30 s",
            ),
            (
                "[circuit_breaker]\nadaptive_enabled = true\nfailure_window_secs = 60\n\
                 adaptive_window_secs = 3000000\n[[circuit_breaker.nodes]]\nnode = \"main\"\n\
                 failure_window_secs = 1\n"
                    .to_string(),
                "more than 100000 failure windows of 1 s",
            ),
            (
                format!("{on}on_limit = \"queue\"\nmax_wait_ms = 31536000001\n"),
                "max_wait_ms",
            ),
            (
                "[circuit_breaker]\nadaptive_enabled = true\nadaptive_max_threshold = 2\n".to_string(),
                "adaptive_max_threshold",
            ),
            ("[analytics.patterns]\nn_plus_one_threshold = 1\n".to_string(), "n_plus_one_threshold"),
            ("[analytics.patterns]\nsession_history_size = 10\n".to_string(), "session_history_size"),
            ("[analytics.sampling]\nrate = 1.5\n".to_string(), "sampling.rate"),
            ("[analytics.slow_query]\nmax_query_length = 0\n".to_string(), "max_query_length"),
        ] {
            let err = invalid(&text);
            assert!(err.contains(needle), "{text}: {err}");
        }
    }

    #[test]
    fn removed_policy_keys_get_hints() {
        let (_, ignored) = parse(
            "[rate_limit]\nretry_after = true\nuser_limits_enabled = true\nqueue_max_wait_secs = 5\n\
             replication_throttle_threshold_secs = 5\n\
             [circuit_breaker.failure_conditions]\ntimeout_secs = 5\n\
             [circuit_breaker.sync_modes]\nsync_threshold = 3\n\
             [analytics.slow_query]\nlog_parameters = false\n\
             [analytics.alerts]\nalert_on_burst = true\n",
        );
        let known = known_config_keys();
        for (path, needle) in [
            ("rate_limit.retry_after", "retry after"),
            ("rate_limit.user_limits_enabled", "key_by"),
            ("rate_limit.queue_max_wait_secs", "rate_limit.max_wait_ms"),
            (
                "rate_limit.replication_throttle_threshold_secs",
                "max_lag_bytes",
            ),
            ("circuit_breaker.failure_conditions", "trip_on_sqlstates"),
            ("circuit_breaker.sync_modes", "[[circuit_breaker.nodes]]"),
            ("analytics.slow_query.log_parameters", "expose_query_text"),
            ("analytics.alerts", "/api/analytics/patterns"),
        ] {
            assert!(
                ignored.iter().any(|p| p == path),
                "{path} not reported: {ignored:?}"
            );
            let hint = ignored_key_hint(path, &known).unwrap_or_default();
            assert!(hint.contains(needle), "{path}: {hint:?}");
        }
    }

    #[test]
    fn auth_proxy_and_gateway_use_proxy_auth_keys_are_known_and_validated() {
        let (_, ignored) = parse(
            r#"
[multi_tenancy]
enabled = true
tenants = ["acme"]

[auth]
mode = "jwt"
auth_file = "/etc/helios/users.txt"
require_tls = true
allow_loopback_plaintext = true
max_credential_bytes = 8192
provider_timeout_ms = 2000
provider_max_response_bytes = 524288
cache_ttl_secs = 30
cache_max_entries = 500
default_role = "app_ro"
role_selection = "mapped"
tenant_claim = "org"
tenant_binding = "from_claim"

[[auth.role_map]]
role = "app_rw"
group = "dba"
claim = "tier"
value = "gold"
scope = "db:write"
email_domain = "example.com"
tenant = "acme"
user = "svc_*"

[auth.jwt]
issuers = ["https://idp.example"]
audience = "helios"
algorithms = ["RS256", "EdDSA"]
jwks_url = "https://idp.example/.well-known/jwks.json"
jwks_refresh_secs = 600
jwks_min_refresh_secs = 30
clock_skew_secs = 15
max_age_secs = 3600
user_claim = "sub"
roles_claim = "roles"
groups_claim = "groups"
ca_path = "/etc/helios/idp-ca.pem"

[http_gateway]
enabled = true
use_proxy_auth = true

[graphql_gateway]
enabled = true
use_proxy_auth = true

[mcp]
enabled = true
use_proxy_auth = true
"#,
        );
        assert!(ignored.is_empty(), "unexpected ignored keys: {ignored:?}");

        let known = known_config_keys();
        for key in [
            "auth.allow_loopback_plaintext",
            "auth.tenant_binding",
            "auth.oauth.introspection_url",
            "auth.oauth.client_secret_file",
            "auth.api_keys.file",
            "auth.ldap.server_url",
            "auth.ldap.bind_password_file",
            "auth.cert.identity",
            "http_gateway.use_proxy_auth",
            "graphql_gateway.use_proxy_auth",
            "mcp.use_proxy_auth",
        ] {
            assert!(known.contains(key), "missing known key {key}");
        }

        // Non-loopback require_tls = false fails under strict_config = true when auth-proxy is compiled.
        #[cfg(feature = "auth-proxy")]
        {
            let strict_cleartext = r#"
strict_config = true
listen_address = "0.0.0.0:5432"
[[nodes]]
host = "127.0.0.1"
role = "primary"
[auth]
mode = "api_key"
auth_file = "/etc/helios/users.txt"
require_tls = false
default_role = "app_rw"
[auth.api_keys]
file = "/etc/helios/keys.txt"
"#;
            let err = toml::from_str::<ProxyConfig>(strict_cleartext)
                .unwrap()
                .validate()
                .unwrap_err()
                .to_string();
            assert!(err.contains("require_tls = false"), "{err}");

            // use_proxy_auth = true with mode = "cert" is rejected.
            let bad_gw = r#"
listen_address = "127.0.0.1:5432"
[[nodes]]
host = "127.0.0.1"
role = "primary"
[tls]
enabled = true
cert_path = "c.pem"
key_path = "k.pem"
ca_path = "ca.pem"
require_client_cert = true
[auth]
mode = "cert"
auth_file = "/etc/helios/users.txt"
default_role = "app_rw"
[http_gateway]
enabled = true
use_proxy_auth = true
"#;
            let err = toml::from_str::<ProxyConfig>(bad_gw)
                .unwrap()
                .validate()
                .unwrap_err()
                .to_string();
            assert!(err.contains("use_proxy_auth"), "{err}");
        }
    }

    #[test]
    fn observability_config_defaults_validates_and_omits_headers() {
        let mut cfg = ProxyConfig::default();
        assert!(!cfg.observability.enabled);
        assert!(cfg.observability.validate().is_ok());

        let parsed: ProxyConfig = toml::from_str(
            r#"
[[nodes]]
host = "127.0.0.1"
role = "primary"

[observability]
enabled = true
otlp_endpoint = "https://otel.example.com/v1/traces"
service_name = "edge-proxy"
sample_ratio = 0.5
max_queue_size = 100
max_batch_size = 25
export_interval_ms = 500
export_timeout_ms = 1000
propagate_traceparent = true

[observability.headers]
authorization = "Bearer secret"
"#,
        )
        .unwrap();
        assert!(parsed.observability.enabled);
        assert!(parsed.observability.validate().is_ok());
        let json = serde_json::to_string(&parsed.observability).unwrap();
        assert!(
            !json.contains("secret"),
            "observability headers must not serialize"
        );

        cfg.observability.sample_ratio = 1.5;
        assert!(cfg.observability.validate().is_err());
        cfg.observability.sample_ratio = 1.0;
        cfg.observability.enabled = true;
        cfg.observability.otlp_endpoint = Some("ftp://bad".to_string());
        assert!(cfg.observability.validate().is_err());
    }

    /// What the exporter could not use fails at startup and in `check`, by an
    /// error that does not show the credentials in it.
    #[test]
    fn observability_endpoint_and_headers_must_be_usable() {
        const URL: &str = "https://user:hunter2@otel.example.com/v1/traces";
        let load = |endpoint: &str, header: &str| {
            ProxyConfig::from_toml_str(&format!(
                "[[nodes]]\nhost = \"db\"\nrole = \"primary\"\n\
                 [observability]\nenabled = true\notlp_endpoint = \"{endpoint}\"\n\
                 deployment_environment = \"prod\"\n\
                 [observability.headers]\n{header} = \"hunter2\"\n"
            ))
        };
        let loaded = load(URL, "x-api-key").unwrap();
        assert!(loaded.ignored_keys.is_empty(), "{:?}", loaded.ignored_keys);
        for (endpoint, header, named) in [
            ("ftp://user:hunter2@otel", "x-api-key", "otlp_endpoint"),
            ("http://:hunter2@a b", "x-api-key", "otlp_endpoint"),
            ("otel:4318/v1/traces", "x-api-key", "otlp_endpoint"),
            ("", "x-api-key", "otlp_endpoint"),
            (URL, "\"x api key\"", "x api key"),
            (URL, "b = \"a\\nb\"\nc", "\"b\""),
        ] {
            let err = load(endpoint, header).unwrap_err().to_string();
            assert!(err.contains(named), "{endpoint} {header}: {err}");
            assert!(!err.contains("hunter2"), "{err}");
        }
    }

    #[test]
    fn pool_mode_reset_overrides_precedence_and_validation() {
        let toml_str = r#"
[[nodes]]
host = "127.0.0.1"
port = 5432
role = "primary"

[pool_mode]
mode = "transaction"
reset_on_owner_change = false
skip_clean_reset = false

[[pool_mode.overrides]]
name = "fast-trusted-app"
database = "app"
user = "app_fast"
reset_on_owner_change = true

[[pool_mode.overrides]]
name = "clean-ro-db"
database = "analytics"
skip_clean_reset = true

[multi_tenancy]
enabled = true
identify_by = "application_name"

[[multi_tenancy.tenant_settings]]
id = "tenant_strict"
reset_on_owner_change = false
skip_clean_reset = false

[[multi_tenancy.tenant_settings]]
id = "tenant_fast"
reset_on_owner_change = true
"#;
        let cfg = ProxyConfig::from_toml_str(toml_str).unwrap();
        assert!(cfg.ignored_keys.is_empty(), "{:?}", cfg.ignored_keys);
        cfg.validate().unwrap();

        // Default: fail-closed (false, false).
        assert_eq!(
            cfg.pool_mode
                .effective_reset_policy(&cfg.multi_tenancy, "other", "other", None),
            (false, false)
        );
        // Route override matches exact (database, user).
        assert_eq!(
            cfg.pool_mode
                .effective_reset_policy(&cfg.multi_tenancy, "app", "app_fast", None),
            (true, false)
        );
        // Partial mismatch stays fail-closed.
        assert_eq!(
            cfg.pool_mode
                .effective_reset_policy(&cfg.multi_tenancy, "app", "other_user", None),
            (false, false)
        );
        // Second route override matches database = "analytics".
        assert_eq!(
            cfg.pool_mode
                .effective_reset_policy(&cfg.multi_tenancy, "analytics", "reader", None),
            (false, true)
        );
        // Explicit tenant override beats matching route override (strict wins!).
        assert_eq!(
            cfg.pool_mode.effective_reset_policy(
                &cfg.multi_tenancy,
                "app",
                "app_fast",
                Some("tenant_strict")
            ),
            (false, false)
        );
        // Explicit tenant override enables rooc even on unmatched route.
        assert_eq!(
            cfg.pool_mode.effective_reset_policy(
                &cfg.multi_tenancy,
                "other",
                "other",
                Some("tenant_fast")
            ),
            (true, false)
        );
        // Tenant override + route override compose independently per knob.
        assert_eq!(
            cfg.pool_mode.effective_reset_policy(
                &cfg.multi_tenancy,
                "analytics",
                "reader",
                Some("tenant_fast")
            ),
            (true, true)
        );

        // Validation failures: empty name, duplicate name, no matcher, empty matcher, no knob.
        for bad in [
            r#"[[pool_mode.overrides]]
name = ""
database = "app"
reset_on_owner_change = true"#,
            r#"[[pool_mode.overrides]]
name = "dup"
database = "app"
reset_on_owner_change = true
[[pool_mode.overrides]]
name = "dup"
user = "u"
skip_clean_reset = true"#,
            r#"[[pool_mode.overrides]]
name = "no-matcher"
reset_on_owner_change = true"#,
            r#"[[pool_mode.overrides]]
name = "empty-matcher"
user = ""
reset_on_owner_change = true"#,
            r#"[[pool_mode.overrides]]
name = "no-knob"
database = "app""#,
        ] {
            let full = format!(
                "[[nodes]]\nhost = \"127.0.0.1\"\nrole = \"primary\"\n[pool_mode]\nmode = \"transaction\"\n{bad}\n"
            );
            let res = ProxyConfig::from_toml_str(&full).and_then(|c| c.validate());
            assert!(res.is_err(), "expected validation error for:\n{bad}");
        }
    }
}
