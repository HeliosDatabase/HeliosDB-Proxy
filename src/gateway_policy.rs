//! One policy contract for the non-PG-wire gateways (H-06 slice 2).
//!
//! The HTTP SQL, GraphQL and MCP gateways run SQL through their own pooled
//! backend clients. A [`GatewayPolicy`] gives them the PG-wire listener's
//! request policies, built from the same daemon objects:
//!
//! - `[rate_limit]`: one check per gateway request, keyed by the configured
//!   `key_by` (`client_ip` = the HTTP peer, `user` / `database` = the
//!   gateway's backend user / database, `global`); a throttle verdict sleeps
//!   (capped like PG-wire), a denial answers 429 / a JSON-RPC error;
//! - `[query_rewrite]`: the same rules rewrite every statement a gateway
//!   sends;
//! - `[circuit_breaker]`: a gateway fast-fails while its backend's circuit is
//!   open, and records connect outcomes on it.
//!
//! - `[multi_tenancy]`: a gateway configured with a `tenant_header` takes the
//!   tenant from that request header and applies the tenant's row filter to
//!   every statement, like the PG-wire listener does for a session; a request
//!   without a known tenant is refused (403). A gateway without a
//!   `tenant_header` has no per-request identity, and the daemon refuses that
//!   combination under `strict_config` (warns otherwise);
//! - `[multi_tenancy]` active-query caps: a request of a tenant at its
//!   `max_active_queries_per_tenant` cap waits up to `active_query_wait_ms`
//!   for the tenant's permit (the PG-wire path's permit, the same semaphore)
//!   and is refused (429) when it does not get one. Only the SQL-running part
//!   of a request holds the permit. `max_clients_per_tenant` does not apply to
//!   these stateless requests: it counts PG-wire sessions only;
//! - `[cache]` (C-02): every statement a gateway sends that may have written
//!   retires the cached reads of the tables it wrote, or every cached read
//!   when they are unknown, as a write through the PG-wire listener does
//!   ([`GatewayPolicy::note_statement`], Sprinter 6a0c6c34d27a).

use std::borrow::Cow;
use std::net::IpAddr;
use std::sync::Arc;
use std::time::Duration;

/// Longest sleep a throttle verdict imposes on one request, matching the
/// PG-wire listener (a misconfiguration must not pin a task indefinitely).
#[deprecated(
    since = "3.2.0",
    note = "use [rate_limit] max_wait_ms on RateLimitConfig instead"
)]
pub const RATE_LIMIT_MAX_BACKPRESSURE: Duration = Duration::from_secs(5);

/// Why a gateway request is refused before it reaches the backend.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PolicyDenied {
    /// `[rate_limit]` denied it.
    RateLimited {
        message: String,
        retry_after_ms: u64,
    },
    /// The backend's circuit is open.
    CircuitOpen { node: String },
    /// `[multi_tenancy]` is on and the request names no known tenant.
    Tenant { reason: String },
    /// `[multi_tenancy]` is on and the statement touches a tenant table in a
    /// shape its row filter cannot cover; it is not forwarded.
    TenantStatement { reason: String },
    /// The tenant is at its `max_active_queries_per_tenant` cap and the
    /// request got no permit within `active_query_wait_ms`.
    TenantQueryLimit { message: String },
    /// `[[hba]]` host-based admission denied the request.
    Hba { reason: String },
    /// A WASM plugin (`pre_query`, `rewrite`, or `route`) blocked the statement.
    PluginBlocked { reason: String },
}

impl PolicyDenied {
    /// HTTP status a gateway answers with.
    pub fn http_status(&self) -> u16 {
        match self {
            PolicyDenied::RateLimited { .. } => 429,
            PolicyDenied::CircuitOpen { .. } => 503,
            PolicyDenied::Tenant { .. }
            | PolicyDenied::TenantStatement { .. }
            | PolicyDenied::Hba { .. }
            | PolicyDenied::PluginBlocked { .. } => 403,
            PolicyDenied::TenantQueryLimit { .. } => 429,
        }
    }
}

impl std::fmt::Display for PolicyDenied {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            PolicyDenied::RateLimited {
                message,
                retry_after_ms,
            } => write!(
                f,
                "rate limit exceeded: {message} (retry after {retry_after_ms}ms)"
            ),
            PolicyDenied::CircuitOpen { node } => {
                write!(
                    f,
                    "circuit open for node {node}: backend temporarily unavailable"
                )
            }
            PolicyDenied::Tenant { reason } => write!(f, "tenant required: {reason}"),
            PolicyDenied::TenantStatement { reason } => write!(f, "{reason}"),
            PolicyDenied::TenantQueryLimit { message } => write!(f, "{message}"),
            PolicyDenied::Hba { reason } => write!(f, "{reason}"),
            PolicyDenied::PluginBlocked { reason } => write!(f, "{reason}"),
        }
    }
}

/// Who a gateway request is, for the rate-limit key and SQL cost estimation.
#[derive(Debug, Clone, Copy, Default)]
pub struct RequestIdentity<'a> {
    pub peer: Option<IpAddr>,
    pub user: &'a str,
    pub database: Option<&'a str>,
    pub tenant: Option<&'a GatewayTenant>,
    pub sql: Option<&'a str>,
}

impl<'a> RequestIdentity<'a> {
    /// Attach the resolved gateway tenant for `key_by = "tenant"`.
    pub fn with_tenant(mut self, tenant: Option<&'a GatewayTenant>) -> Self {
        self.tenant = tenant;
        self
    }

    /// Attach the SQL statement text for `[rate_limit] cost_estimation`.
    pub fn with_sql(mut self, sql: Option<&'a str>) -> Self {
        self.sql = sql;
        self
    }
}

/// Metadata for one gateway SQL execution recorded in query analytics.
#[derive(Debug, Clone, Copy)]
pub struct GatewayAnalyticsSample<'a> {
    pub sql: &'a str,
    pub node: &'a str,
    pub user: &'a str,
    pub database: &'a str,
    pub peer: Option<IpAddr>,
    pub duration: Duration,
    pub rows: u64,
    pub error: Option<&'a str>,
}

/// RAII guard returned by [`GatewayPolicy::admit_request_guarded`]: holds the
/// bucket's `[rate_limit] max_concurrent` in-flight permit for the duration of
/// the gateway request and releases it on drop.
#[derive(Debug, Default)]
#[must_use = "hold the guard for the length of the gateway request"]
pub struct GatewayGuard {
    #[cfg(feature = "rate-limiting")]
    _permit: Option<crate::rate_limit::BucketPermit>,
}

/// The `[edge]` home's invalidation state a gateway write moves.
#[cfg(feature = "edge-proxy")]
#[derive(Clone)]
struct EdgeHomeWrites {
    cache: Arc<crate::edge::EdgeCache>,
    registry: Arc<crate::edge::EdgeRegistry>,
}

#[cfg(feature = "edge-proxy")]
impl EdgeHomeWrites {
    /// The same decision as the PG-wire relay: a statement the edge check
    /// reads as data-modifying invalidates the tables it names (everything
    /// when they are unknown).
    async fn note_statement(&self, sql: &str) {
        if !crate::server::ProxyServer::is_edge_dml_sql(sql) {
            return;
        }
        let tables = crate::edge::fingerprint::write_tables(sql);
        crate::edge::invalidate_home_write(&self.cache, &self.registry, tables).await;
    }
}

/// Which gateway a statement came through (metric label).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum GatewayKind {
    /// The HTTP `/sql` gateway.
    Http,
    /// The MCP agent gateway.
    Mcp,
    /// The GraphQL gateway.
    Graphql,
}

impl GatewayKind {
    /// Number of gateways.
    pub const COUNT: usize = 3;
    /// Every gateway, in label order.
    pub const ALL: [GatewayKind; GatewayKind::COUNT] =
        [GatewayKind::Http, GatewayKind::Mcp, GatewayKind::Graphql];

    /// The metric label (`http`, `mcp`, `graphql`), as the gateway pool
    /// series use.
    pub fn as_str(self) -> &'static str {
        match self {
            GatewayKind::Http => "http",
            GatewayKind::Mcp => "mcp",
            GatewayKind::Graphql => "graphql",
        }
    }

    /// Position in [`Self::ALL`].
    pub fn index(self) -> usize {
        match self {
            GatewayKind::Http => 0,
            GatewayKind::Mcp => 1,
            GatewayKind::Graphql => 2,
        }
    }
}

/// The tenant a gateway request acts for (`[multi_tenancy]`, H-06).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GatewayTenant(pub String);

/// Verified gateway identity and mapped backend role credentials produced by
/// [`GatewayPolicy::authenticate_http`] (`use_proxy_auth = true`).
#[derive(Clone)]
pub struct GatewayAuthOutcome {
    pub user_id: String,
    pub role: String,
    pub password: String,
    pub tenant: Option<String>,
}

impl std::fmt::Debug for GatewayAuthOutcome {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GatewayAuthOutcome")
            .field("user_id", &self.user_id)
            .field("role", &self.role)
            .field("password", &"<redacted>")
            .field("tenant", &self.tenant)
            .finish()
    }
}

/// Refusal reason returned by [`GatewayPolicy::authenticate_http`].
#[derive(Debug, Clone)]
pub enum GatewayHttpAuthError {
    /// Missing or invalid credentials (`401 Unauthorized`).
    Unauthorized,
    /// Valid identity refused by policy / role_map / tenant_binding (`403 Forbidden`).
    Forbidden(String),
    /// Upstream identity provider unavailable or `auth-proxy` not attached (`503 Service Unavailable`).
    Unavailable(String),
}

/// `ExecutionContext.metadata` key under which the GraphQL gateway hands the
/// request's tenant to the engine.
pub const TENANT_METADATA_KEY: &str = "helios.gateway_tenant";

/// Request header carrying a cross-proxy / cross-gateway causal LSN watermark (`D1`).
pub const MIN_LSN_HEADER: &str = "x-helios-min-lsn";
/// Request/response header carrying a signed causal `ResumeToken` (`PX-H01`).
pub const RESUME_TOKEN_HEADER: &str = "x-helios-resume-token";
/// Response casing for `ResumeToken` header (`PX-H01`).
pub const RESUME_TOKEN_RESPONSE_HEADER: &str = "X-Helios-Resume-Token";

/// Response header advertising the latest known primary commit LSN watermark (`D1`).
pub const COMMIT_LSN_HEADER: &str = "X-Helios-Commit-LSN";

/// Why a gateway request could not wait through a switchover hold (`PX-W05`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SwitchoverHoldDenied {
    /// `[switchover] max_held_requests` was reached.
    Full,
    /// The hold did not end before the gateway's `query_timeout_ms`.
    TimedOut,
}

impl SwitchoverHoldDenied {
    /// HTTP status code returned when a switchover hold cannot admit or finish a request.
    pub fn http_status(self) -> u16 {
        503
    }
}

impl std::fmt::Display for SwitchoverHoldDenied {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Full => f.write_str(
                "too many requests are held for a switchover ([switchover] max_held_requests); \
                 the statement was not run",
            ),
            Self::TimedOut => f.write_str(
                "a switchover hold did not end within query_timeout_ms; the statement was not run",
            ),
        }
    }
}

impl std::error::Error for SwitchoverHoldDenied {}

#[cfg(feature = "rate-limiting")]
#[derive(Clone)]
struct GatewayRateLimit {
    limiter: Arc<crate::rate_limit::RateLimiter>,
    key_by: crate::config::RateLimitKeyBy,
    unknown_tenant_key: Arc<str>,
    waits: Option<Arc<crate::metrics_hist::ProxyLatency>>,
    concurrency_refused: Option<Arc<std::sync::atomic::AtomicU64>>,
}

/// The policies a gateway applies; empty (everything allowed, nothing
/// rewritten) unless the daemon attached its objects.
#[derive(Default, Clone)]
pub struct GatewayPolicy {
    /// The `[edge]` home's cache and registry, when this proxy is the home:
    /// a gateway write invalidates the edge entries as a PG-wire write does.
    #[cfg(feature = "edge-proxy")]
    edge_home: Option<EdgeHomeWrites>,
    /// The tenant manager and the request header naming the tenant.
    #[cfg(feature = "multi-tenancy")]
    tenancy: Option<(Arc<crate::multi_tenancy::TenantManager>, String)>,
    /// The daemon's tenant budgets (the PG-wire active-query permits) and the
    /// latency histograms their waits are recorded into.
    #[cfg(feature = "multi-tenancy")]
    tenant_slots: Option<Arc<crate::tenant_slots::TenantSlots>>,
    #[cfg(feature = "multi-tenancy")]
    tenant_waits: Option<Arc<crate::metrics_hist::ProxyLatency>>,
    #[cfg(feature = "rate-limiting")]
    rate_limiter: Option<GatewayRateLimit>,
    #[cfg(feature = "query-rewriting")]
    rewriter: Option<Arc<crate::rewriter::QueryRewriter>>,
    #[cfg(feature = "circuit-breaker")]
    circuit: Option<Arc<crate::circuit_breaker::CircuitBreakerManager>>,
    #[cfg(feature = "query-analytics")]
    analytics: Option<Arc<crate::analytics::QueryAnalytics>>,
    /// Where a statement that may have written retires cached reads (C-02),
    /// when a cache runs.
    #[cfg(feature = "query-cache")]
    cache_writes: Option<crate::cache::GatewayWrites>,
    /// Shared switchover hold gate (`PX-W05` Gateway Parity).
    switchover: Option<Arc<crate::switchover_buffer::SwitchoverBuffer>>,
    switchover_hold_reads: bool,
    switchover_release_jitter_ms: u64,
    /// Shared primary WAL/commit LSN watermark (`PX-S02` / `D1`).
    primary_lsn: Option<Arc<std::sync::atomic::AtomicU64>>,
    causal_token_secret: Option<Arc<str>>,
    /// Shared zero-trust `[auth]` gateway (`PX-W01` `use_proxy_auth = true`).
    #[cfg(feature = "auth-proxy")]
    auth_gateway: Option<Arc<crate::auth::AuthGateway>>,
    /// Shared anomaly detector (`PX-W04` gateway auth-burst & SQLi tracking).
    #[cfg(feature = "anomaly-detection")]
    anomaly: Option<Arc<crate::anomaly::AnomalyDetector>>,
    /// Host-based admission rules (`[[hba]]`).
    hba_rules: Option<Arc<[crate::config::HbaRule]>>,
    /// Server TLS acceptor source (`use_proxy_tls = true`).
    tls_acceptor: Option<Arc<dyn Fn() -> Option<Arc<tokio_rustls::TlsAcceptor>> + Send + Sync>>,
    /// Backend TLS settings (`[tls] backend_tls_mode` + `backend_ca_path`).
    backend_tls: Option<(crate::backend::TlsMode, Arc<rustls::ClientConfig>)>,
    /// Shared `[branch]` sandbox manager (`D3` MCP governed branch tools).
    branch_manager: Option<Arc<crate::branch::BranchManager>>,
    /// Live daemon route explainer (`D3` MCP `explain_route` parity with PG-wire).
    route_explainer: Option<Arc<dyn crate::server::explain_helios::RouteExplainer>>,
    /// Optional OADS hook registry (`[oads]` + `ProxyServer::with_oads_registry`).
    #[cfg(feature = "oads")]
    oads: Option<Arc<crate::oads::OadsRegistry>>,
    /// Shared WASM plugin manager (`[plugins]`), invoked by the unified
    /// admission pipeline (`src/server/admission.rs`) on every gateway SQL
    /// statement.
    #[cfg(feature = "wasm-plugins")]
    plugin_manager: Option<Arc<crate::plugins::PluginManager>>,
    /// Continuous traffic mirror handle (`[mirror] enabled`) for committed
    /// gateway writes.
    mirror: Option<crate::mirror::MirrorHandle>,
}

impl GatewayPolicy {
    /// Attach the daemon's [`crate::plugins::PluginManager`] so gateways run
    /// the same `pre_query`, `rewrite`, and `route` hooks as PG wire.
    #[cfg(feature = "wasm-plugins")]
    pub fn with_plugin_manager(mut self, pm: Arc<crate::plugins::PluginManager>) -> Self {
        self.plugin_manager = Some(pm);
        self
    }

    #[cfg(feature = "wasm-plugins")]
    pub(crate) fn plugin_manager(&self) -> Option<&Arc<crate::plugins::PluginManager>> {
        self.plugin_manager.as_ref()
    }

    #[cfg(feature = "query-rewriting")]
    pub(crate) fn rewriter(&self) -> Option<&Arc<crate::rewriter::QueryRewriter>> {
        self.rewriter.as_ref()
    }

    #[cfg(feature = "multi-tenancy")]
    pub(crate) fn tenant_manager(&self) -> Option<&Arc<crate::multi_tenancy::TenantManager>> {
        self.tenancy.as_ref().map(|(tm, _)| tm)
    }

    #[cfg(feature = "anomaly-detection")]
    pub(crate) fn anomaly_enabled(&self) -> bool {
        self.anomaly.as_ref().is_some_and(|a| a.is_enabled())
    }

    #[cfg(feature = "rate-limiting")]
    pub(crate) fn rate_limiting_enabled(&self) -> bool {
        self.rate_limiter.is_some()
    }

    /// Attach the traffic mirror handle so committed HTTP, GraphQL, and MCP
    /// writes feed [`crate::mirror::MirrorHandle::offer_gateway_write`].
    pub fn with_mirror(mut self, mirror: crate::mirror::MirrorHandle) -> Self {
        self.mirror = Some(mirror);
        self
    }

    /// Whether a traffic mirror handle is attached to this policy.
    #[inline]
    pub fn has_mirror(&self) -> bool {
        self.mirror.is_some()
    }

    /// Capture the current mirror cutover flip epoch before executing a
    /// gateway write or transaction (`None` when mirroring is disabled).
    #[inline]
    pub fn mirror_flip_epoch(&self) -> Option<u64> {
        self.mirror.as_ref().map(|m| m.flip_epoch())
    }

    /// Mirror one committed gateway write statement (no-op when mirroring is
    /// disabled). Call only after the backend confirms the write committed.
    pub fn offer_gateway_write(
        &self,
        sql: &str,
        params: Vec<Option<String>>,
        tx_flip_epoch: Option<u64>,
    ) -> bool {
        let Some(mirror) = &self.mirror else {
            return false;
        };
        mirror.offer_gateway_write(sql, params, tx_flip_epoch)
    }

    /// Mirror one committed gateway write statement with typed [`crate::backend::ParamValue`]
    /// parameters (no-op when mirroring is disabled, avoiding parameter conversion).
    pub fn offer_gateway_param_write(
        &self,
        sql: &str,
        params: &[crate::backend::ParamValue],
        tx_flip_epoch: Option<u64>,
    ) -> bool {
        let Some(mirror) = &self.mirror else {
            return false;
        };
        let encoded = crate::mirror::param_values_to_strings(params);
        mirror.offer_gateway_write(sql, encoded, tx_flip_epoch)
    }

    /// Mirror a committed multi-statement gateway transaction (e.g. HTTP `/sql`
    /// transactional batch). Uses [`crate::mirror::MirrorHandle::offer_gateway_write`]
    /// for single-write batches and [`crate::mirror::MirrorHandle::offer_committed_tx`]
    /// to preserve transaction boundaries for multi-write batches.
    pub fn offer_gateway_committed_writes(
        &self,
        mut statements: Vec<crate::mirror::MirrorStatement>,
        tx_flip_epoch: Option<u64>,
    ) -> bool {
        let Some(mirror) = &self.mirror else {
            return false;
        };
        match statements.len() {
            0 => false,
            1 => {
                let stmt = statements.remove(0);
                mirror.offer_gateway_write(&stmt.sql, stmt.params, tx_flip_epoch)
            }
            _ => mirror.offer_committed_tx(crate::mirror::CommittedTx {
                tx_seq: 0,
                flip_epoch: tx_flip_epoch.unwrap_or_else(|| mirror.flip_epoch()),
                origin: crate::mirror::MirrorOrigin::Gateway,
                statements,
                pre_flip: true,
                committed_at_ms: 0,
            }),
        }
    }
    /// Attach an [`crate::oads::OadsRegistry`] for HTTP `/sql` and MCP gateway hooks.
    #[cfg(feature = "oads")]
    pub fn with_oads_registry(mut self, registry: Option<Arc<crate::oads::OadsRegistry>>) -> Self {
        self.oads = registry;
        self
    }

    /// Return the attached [`crate::oads::OadsRegistry`], if any.
    #[cfg(feature = "oads")]
    pub fn oads_registry(&self) -> Option<&Arc<crate::oads::OadsRegistry>> {
        self.oads.as_ref()
    }
    #[cfg(feature = "rate-limiting")]
    pub fn with_rate_limiter(
        mut self,
        limiter: Arc<crate::rate_limit::RateLimiter>,
        key_by: crate::config::RateLimitKeyBy,
    ) -> Self {
        self.rate_limiter = Some(GatewayRateLimit {
            limiter,
            key_by,
            unknown_tenant_key: Arc::from("_unknown"),
            waits: None,
            concurrency_refused: None,
        });
        self
    }

    /// Attach the rate-limiter tenant fallback key, wait-time histogram, and
    /// concurrency-refusal counter shared with the PG-wire path.
    #[cfg(feature = "rate-limiting")]
    pub fn with_rate_limit_settings(
        mut self,
        unknown_tenant_key: impl Into<Arc<str>>,
        waits: Arc<crate::metrics_hist::ProxyLatency>,
        concurrency_refused: Arc<std::sync::atomic::AtomicU64>,
    ) -> Self {
        if let Some(rl) = self.rate_limiter.as_mut() {
            rl.unknown_tenant_key = unknown_tenant_key.into();
            rl.waits = Some(waits);
            rl.concurrency_refused = Some(concurrency_refused);
        }
        self
    }

    /// Whether SQL cost estimation is active on the attached rate limiter.
    pub fn estimates_rate_limit_cost(&self) -> bool {
        #[cfg(feature = "rate-limiting")]
        if let Some(rl) = &self.rate_limiter {
            return rl.limiter.config().cost_estimation_enabled;
        }
        false
    }

    /// Estimate the `[rate_limit]` cost units of `sql` (`1` when cost estimation is off).
    pub fn estimate_sql_cost(&self, sql: &str) -> u32 {
        #[cfg(feature = "rate-limiting")]
        if let Some(rl) = &self.rate_limiter {
            return rl.limiter.statement_cost(sql);
        }
        let _ = sql;
        1
    }

    /// Attach a `[branch]` sandbox manager for MCP `branch_*` tools.
    pub fn with_branch_manager(mut self, manager: Arc<crate::branch::BranchManager>) -> Self {
        self.branch_manager = Some(manager);
        self
    }

    /// Attached `[branch]` sandbox manager, if enabled.
    pub fn branch_manager(&self) -> Option<&Arc<crate::branch::BranchManager>> {
        self.branch_manager.as_ref()
    }

    /// Attach a live [`crate::server::explain_helios::RouteExplainer`] for MCP `explain_route`.
    pub fn with_route_explainer(
        mut self,
        explainer: Arc<dyn crate::server::explain_helios::RouteExplainer>,
    ) -> Self {
        self.route_explainer = Some(explainer);
        self
    }

    /// Attached route explainer, if wired by the daemon.
    pub fn route_explainer(
        &self,
    ) -> Option<&Arc<dyn crate::server::explain_helios::RouteExplainer>> {
        self.route_explainer.as_ref()
    }

    /// Attach the daemon's query-analytics engine so gateway SQL executions are
    /// recorded alongside PG-wire queries.
    #[cfg(feature = "query-analytics")]
    pub fn with_analytics(mut self, analytics: Arc<crate::analytics::QueryAnalytics>) -> Self {
        self.analytics = Some(analytics);
        self
    }

    /// Whether query analytics is active on this gateway policy.
    #[inline]
    pub fn has_analytics(&self) -> bool {
        #[cfg(feature = "query-analytics")]
        {
            self.analytics.is_some()
        }
        #[cfg(not(feature = "query-analytics"))]
        {
            false
        }
    }

    /// Record one completed gateway SQL execution in [`crate::analytics::QueryAnalytics`],
    /// when attached. No-op when analytics is disabled.
    pub fn record_analytics(&self, sample: GatewayAnalyticsSample<'_>) {
        #[cfg(feature = "query-analytics")]
        if let Some(analytics) = &self.analytics {
            let mut exec = crate::analytics::QueryExecution::new(sample.sql, sample.duration);
            exec.rows = sample.rows as usize;
            exec.user = sample.user.to_string();
            exec.database = sample.database.to_string();
            exec.client_ip = sample.peer.map(|ip| ip.to_string()).unwrap_or_default();
            exec.node = sample.node.to_string();
            exec.error = sample.error.map(str::to_string);
            analytics.record(exec);
        }
        #[cfg(not(feature = "query-analytics"))]
        let _ = sample;
    }

    #[cfg(feature = "query-rewriting")]
    pub fn with_rewriter(mut self, rewriter: Arc<crate::rewriter::QueryRewriter>) -> Self {
        self.rewriter = Some(rewriter);
        self
    }

    #[cfg(feature = "circuit-breaker")]
    pub fn with_circuit_breaker(
        mut self,
        circuit: Arc<crate::circuit_breaker::CircuitBreakerManager>,
    ) -> Self {
        self.circuit = Some(circuit);
        self
    }

    /// Retire cached reads through `writes` after every statement that may
    /// have written ([`Self::note_statement`]).
    #[cfg(feature = "query-cache")]
    pub fn with_cache_writes(mut self, writes: crate::cache::GatewayWrites) -> Self {
        self.cache_writes = Some(writes);
        self
    }

    /// Share the PG-wire switchover hold gate so HTTP `/sql`, GraphQL, and MCP
    /// pause writes (or all requests when `hold_reads` is set) cleanly during a
    /// switchover (`PX-W05`).
    pub fn with_switchover(
        mut self,
        gate: Arc<crate::switchover_buffer::SwitchoverBuffer>,
        hold_reads: bool,
        release_jitter_ms: u64,
    ) -> Self {
        self.switchover = Some(gate);
        self.switchover_hold_reads = hold_reads;
        self.switchover_release_jitter_ms = release_jitter_ms;
        self
    }

    /// Attach the shared primary WAL/commit LSN watermark and optional HMAC
    /// secret for `X-Helios-Min-LSN` / `X-Helios-Commit-LSN` (`PX-S02` / `D1`).
    pub fn with_causal_lsn(
        mut self,
        primary_lsn: Arc<std::sync::atomic::AtomicU64>,
        secret: Option<String>,
    ) -> Self {
        self.primary_lsn = Some(primary_lsn);
        self.causal_token_secret = secret.filter(|s| !s.is_empty()).map(Arc::from);
        self
    }

    /// Attach the daemon's `[auth]` identity gateway so gateways with
    /// `use_proxy_auth = true` verify Bearer / X-API-Key / Basic credentials,
    /// map roles, and enforce `tenant_binding`.
    #[cfg(feature = "auth-proxy")]
    pub fn with_auth_gateway(mut self, gateway: Arc<crate::auth::AuthGateway>) -> Self {
        self.auth_gateway = Some(gateway);
        self
    }

    /// Attach the daemon's `[anomaly]` detector so gateway authentication
    /// failures feed single-IP and `(user, ip)` burst detection (`PX-W04`).
    #[cfg(feature = "anomaly-detection")]
    pub fn with_anomaly_detector(mut self, anomaly: Arc<crate::anomaly::AnomalyDetector>) -> Self {
        self.anomaly = Some(anomaly);
        self
    }

    /// Feed a gateway authentication outcome into `[anomaly]` (`PX-W04`).
    pub fn record_auth_outcome(&self, user: &str, peer: Option<IpAddr>, succeeded: bool) {
        #[cfg(feature = "anomaly-detection")]
        if let Some(anomaly) = &self.anomaly {
            if anomaly.is_enabled() {
                let ip_str = peer.map(|ip| ip.to_string()).unwrap_or_default();
                let now_iso = chrono::Utc::now().to_rfc3339();
                let _ = anomaly.record_auth(
                    user,
                    &ip_str,
                    succeeded,
                    std::time::Instant::now(),
                    &now_iso,
                );
            }
        }
        let _ = (user, peer, succeeded);
    }

    /// Observe a gateway SQL statement in `[anomaly]` (SQLi heuristics, rate
    /// spikes, and novel query shapes).
    pub fn observe_sql(&self, sql: &str, tenant: Option<&GatewayTenant>) {
        #[cfg(feature = "anomaly-detection")]
        if let Some(anomaly) = &self.anomaly {
            if anomaly.is_enabled() {
                let mut fp = String::with_capacity(sql.len());
                crate::server::anomaly_fingerprint_into(sql, &mut fp);
                let tenant_str = tenant.map(|t| t.0.as_str());
                let events = anomaly.record_query_slices(
                    tenant_str.unwrap_or(""),
                    fp.as_str(),
                    sql,
                    std::time::Instant::now(),
                );
                for ev in events {
                    tracing::warn!(anomaly = ?ev.without_sql(), "gateway anomaly detected");
                }
            }
        }
        let _ = (sql, tenant);
    }

    /// Attach `[[hba]]` rules enforced on gateway requests (`enforce_hba = true`).
    pub fn with_hba(mut self, rules: Vec<crate::config::HbaRule>) -> Self {
        if !rules.is_empty() {
            self.hba_rules = Some(rules.into());
        }
        self
    }

    /// Evaluate `[[hba]]` rules against `(peer, user, database)` when `enforce_hba`
    /// is enabled and rules are configured.
    pub fn check_hba(
        &self,
        enforce_hba: bool,
        peer: Option<IpAddr>,
        user: &str,
        database: Option<&str>,
    ) -> Result<(), PolicyDenied> {
        if !enforce_hba {
            return Ok(());
        }
        let Some(rules) = &self.hba_rules else {
            return Ok(());
        };
        if rules.is_empty() {
            return Ok(());
        }
        let Some(ip) = peer else {
            return Ok(());
        };
        let db = database.filter(|d| !d.is_empty()).unwrap_or(user);
        if !crate::server::ProxyServer::hba_admits(rules, ip, user, db) {
            return Err(PolicyDenied::Hba {
                reason: format!("no hba entry allows host {ip}, user {user:?}, database {db:?}"),
            });
        }
        Ok(())
    }

    /// Attach a static server `TlsAcceptor` for gateways with `use_proxy_tls = true`.
    pub fn with_tls_acceptor(mut self, acceptor: Arc<tokio_rustls::TlsAcceptor>) -> Self {
        self.tls_acceptor = Some(Arc::new(move || Some(acceptor.clone())));
        self
    }

    /// Attach a dynamic server `TlsAcceptor` loader (tracking SIGHUP reloads).
    pub fn with_tls_acceptor_loader(
        mut self,
        loader: impl Fn() -> Option<Arc<tokio_rustls::TlsAcceptor>> + Send + Sync + 'static,
    ) -> Self {
        self.tls_acceptor = Some(Arc::new(loader));
        self
    }

    /// Current server `TlsAcceptor` when `[tls]` is active.
    pub fn tls_acceptor(&self) -> Option<Arc<tokio_rustls::TlsAcceptor>> {
        self.tls_acceptor.as_ref().and_then(|f| f())
    }

    /// Attach backend TLS mode and `ClientConfig` (`[tls] backend_tls_mode`).
    pub fn with_backend_tls(
        mut self,
        mode: crate::backend::TlsMode,
        config: Arc<rustls::ClientConfig>,
    ) -> Self {
        self.backend_tls = Some((mode, config));
        self
    }

    /// Effective backend `(TlsMode, Arc<rustls::ClientConfig>)` for gateway dials.
    pub fn backend_tls(&self) -> (crate::backend::TlsMode, Arc<rustls::ClientConfig>) {
        match &self.backend_tls {
            Some((mode, cfg)) => (*mode, cfg.clone()),
            None => (
                crate::backend::TlsMode::Disable,
                crate::backend::tls::default_client_config(),
            ),
        }
    }

    /// Shared `TableGenerations` clock when attached (`query-cache`).
    #[cfg(feature = "query-cache")]
    pub fn table_generations(&self) -> Option<&Arc<crate::cache::TableGenerations>> {
        self.cache_writes.as_ref().map(|w| w.generations())
    }

    /// Verify HTTP gateway credentials (`Bearer`, `X-API-Key`, or `Basic`)
    /// through `[auth]`, record anomaly outcomes, and resolve the request's
    /// [`GatewayTenant`] under `tenant_binding` and `[multi_tenancy]`.
    pub async fn authenticate_http(
        &self,
        headers: &[String],
        peer: Option<IpAddr>,
        tenant_header_name: &str,
    ) -> Result<(GatewayAuthOutcome, Option<GatewayTenant>), GatewayHttpAuthError> {
        #[cfg(feature = "auth-proxy")]
        {
            fn header_value<'a>(headers: &'a [String], name: &str) -> Option<&'a str> {
                if name.is_empty() {
                    return None;
                }
                headers.iter().find_map(|line| {
                    let (k, v) = line.split_once(':')?;
                    k.trim().eq_ignore_ascii_case(name).then(|| v.trim())
                })
            }

            let Some(gw) = &self.auth_gateway else {
                return Err(GatewayHttpAuthError::Unavailable(
                    "authentication gateway is not configured".to_string(),
                ));
            };
            let effective_header_name = if !tenant_header_name.is_empty() {
                tenant_header_name
            } else {
                #[cfg(feature = "multi-tenancy")]
                {
                    self.tenancy.as_ref().map(|(_, h)| h.as_str()).unwrap_or("")
                }
                #[cfg(not(feature = "multi-tenancy"))]
                {
                    ""
                }
            };
            let raw_tenant_header =
                header_value(headers, effective_header_name).filter(|v| !v.is_empty());
            match gw.authenticate_http(headers, raw_tenant_header).await {
                Ok(grant) => {
                    self.record_auth_outcome(&grant.identity.user_id, peer, true);
                    let resolved_tenant = if let Some(tid) = grant.tenant.as_deref() {
                        #[cfg(feature = "multi-tenancy")]
                        if let Some((manager, _)) = &self.tenancy {
                            if !manager.accepts_tenant(&crate::multi_tenancy::TenantId::new(tid)) {
                                return Err(GatewayHttpAuthError::Forbidden(format!(
                                    "tenant required: unknown tenant {tid:?}"
                                )));
                            }
                        }
                        Some(GatewayTenant(tid.to_string()))
                    } else {
                        #[cfg(feature = "multi-tenancy")]
                        {
                            if self
                                .tenancy
                                .as_ref()
                                .is_some_and(|(_, name)| !name.is_empty())
                            {
                                self.request_tenant(|name| header_value(headers, name))
                                    .map_err(|d| GatewayHttpAuthError::Forbidden(d.to_string()))?
                            } else {
                                None
                            }
                        }
                        #[cfg(not(feature = "multi-tenancy"))]
                        {
                            None
                        }
                    };
                    Ok((
                        GatewayAuthOutcome {
                            user_id: grant.identity.user_id.clone(),
                            role: grant.role,
                            password: grant.password,
                            tenant: grant.tenant,
                        },
                        resolved_tenant,
                    ))
                }
                Err(failure) => match failure.refusal {
                    crate::auth::GatewayRefusal::Rejected(_) => {
                        self.record_auth_outcome(
                            failure.attempted_user.as_deref().unwrap_or(""),
                            peer,
                            false,
                        );
                        Err(GatewayHttpAuthError::Unauthorized)
                    }
                    crate::auth::GatewayRefusal::Refused(msg) => {
                        Err(GatewayHttpAuthError::Forbidden(msg))
                    }
                    crate::auth::GatewayRefusal::Unavailable(msg) => {
                        Err(GatewayHttpAuthError::Unavailable(msg))
                    }
                },
            }
        }
        #[cfg(not(feature = "auth-proxy"))]
        {
            let _ = (headers, peer, tenant_header_name);
            Err(GatewayHttpAuthError::Unavailable(
                "auth-proxy feature not compiled in".to_string(),
            ))
        }
    }

    /// Current primary LSN watermark (`None` when unknown / zero).
    pub fn current_primary_lsn(&self) -> Option<u64> {
        self.primary_lsn
            .as_ref()
            .map(|a| a.load(std::sync::atomic::Ordering::Acquire))
            .filter(|&v| v > 0)
    }

    /// Parse and validate optional `X-Helios-Min-LSN` and `X-Helios-Resume-Token` request headers.
    pub fn request_min_lsn<'h>(
        &self,
        header: impl Fn(&str) -> Option<&'h str>,
    ) -> Result<Option<u64>, crate::lsn::CausalTokenError> {
        let mut out: Option<u64> = None;
        if let Some(raw) = header(MIN_LSN_HEADER) {
            let lsn = crate::lsn::parse_and_verify_causal_header(
                raw,
                self.causal_token_secret.as_deref(),
                self.current_primary_lsn(),
            )?;
            out = Some(out.map_or(lsn, |cur| cur.max(lsn)));
        }
        if let Some(tok_raw) = header(RESUME_TOKEN_HEADER) {
            let tok = crate::lsn::ResumeToken::decode_and_verify(
                tok_raw,
                self.causal_token_secret.as_deref(),
            )?;
            out = Some(out.map_or(tok.min_lsn, |cur| cur.max(tok.min_lsn)));
        }
        Ok(out)
    }

    /// Formatted `X-Helios-Commit-LSN` header value (`None` when primary LSN is unknown).
    pub fn commit_lsn_header_value(&self) -> Option<String> {
        let lsn = self.current_primary_lsn()?;
        Some(crate::lsn::format_commit_lsn_header(
            lsn,
            self.causal_token_secret.as_deref(),
        ))
    }

    /// Ready-to-splice HTTP header lines (`X-Helios-Commit-LSN` and `X-Helios-Resume-Token`),
    /// or `""` when primary LSN is unknown.
    pub fn commit_lsn_extra_header(&self) -> String {
        match self.current_primary_lsn() {
            Some(lsn) => {
                let commit =
                    crate::lsn::format_commit_lsn_header(lsn, self.causal_token_secret.as_deref());
                let resume = crate::lsn::ResumeToken::new(lsn, String::new())
                    .encode(self.causal_token_secret.as_deref());
                format!(
                    "{COMMIT_LSN_HEADER}: {commit}\r\n{RESUME_TOKEN_RESPONSE_HEADER}: {resume}\r\n"
                )
            }
            None => String::new(),
        }
    }

    /// Wait at the switchover gate when a hold is active and `sql` may write
    /// (or `force_write` / `hold_reads` is set). Idle fast path is one atomic load.
    pub async fn await_switchover(
        &self,
        sql: &str,
        force_write: bool,
        timeout: Duration,
    ) -> Result<(), SwitchoverHoldDenied> {
        let Some(gate) = &self.switchover else {
            return Ok(());
        };
        if !gate.holds_requests() {
            return Ok(());
        }
        let may_write =
            force_write || !crate::switchover_buffer::is_pure_readonly_single_statement(sql);
        if !(may_write || self.switchover_hold_reads) {
            return Ok(());
        }
        let deadline = tokio::time::Instant::now() + timeout;
        let mut permit = match gate.hold(deadline) {
            Ok(p) => p,
            Err(crate::switchover_buffer::HoldError::NotHolding) => return Ok(()),
            Err(crate::switchover_buffer::HoldError::Full) => {
                return Err(SwitchoverHoldDenied::Full);
            }
        };
        match permit.wait().await {
            crate::switchover_buffer::HoldOutcome::Released => {
                let held_ns = permit.held_for().as_nanos() as u64;
                drop(permit);
                if self.switchover_release_jitter_ms > 0 {
                    let jitter_ms = held_ns.wrapping_mul(0x9e37_79b9_7f4a_7c15)
                        % (self.switchover_release_jitter_ms + 1);
                    if jitter_ms > 0 {
                        tokio::time::sleep_until(
                            (tokio::time::Instant::now() + Duration::from_millis(jitter_ms))
                                .min(deadline),
                        )
                        .await;
                    }
                }
                Ok(())
            }
            crate::switchover_buffer::HoldOutcome::TimedOut => Err(SwitchoverHoldDenied::TimedOut),
        }
    }

    /// Note one statement `gateway` sent to the backend (the text as sent,
    /// after the rewrite and the tenant filter), once the backend answered,
    /// failed or timed out, whatever the outcome: a statement that timed out
    /// may still commit. When a cache runs, a statement that may have
    /// written retires the cached reads of the tables it wrote, or every
    /// cached read when they are unknown (C-02, Sprinter 6a0c6c34d27a); a
    /// read changes nothing. A no-op without a cache.
    pub async fn note_statement(&self, sql: &str, gateway: GatewayKind) {
        #[cfg(feature = "query-cache")]
        if let Some(writes) = &self.cache_writes {
            writes.note_statement(sql, gateway).await;
        }
        #[cfg(feature = "edge-proxy")]
        if let Some(home) = &self.edge_home {
            home.note_statement(sql).await;
        }
        let _ = (sql, gateway);
    }

    /// Attach the `[edge]` home's cache and registry (`role = "home"`):
    /// gateway writes then invalidate the home's edge entries and broadcast
    /// to the registered edges, as a PG-wire write does.
    #[cfg(feature = "edge-proxy")]
    pub fn with_edge_home(
        mut self,
        cache: Arc<crate::edge::EdgeCache>,
        registry: Arc<crate::edge::EdgeRegistry>,
    ) -> Self {
        self.edge_home = Some(EdgeHomeWrites { cache, registry });
        self
    }

    /// Take the tenant of every request from header `header` and filter its
    /// statements for that tenant (see [`Self::request_tenant`]).
    #[cfg(feature = "multi-tenancy")]
    pub fn with_tenancy(
        mut self,
        manager: Arc<crate::multi_tenancy::TenantManager>,
        header: String,
    ) -> Self {
        self.tenancy = Some((manager, header));
        self
    }

    /// Share the daemon's tenant budgets, so a request of a tenant with an
    /// active-query cap takes that tenant's permit (see
    /// [`Self::admit_tenant_query`]). `waits` is the histogram the PG-wire
    /// path records its active-query waits into.
    #[cfg(feature = "multi-tenancy")]
    pub fn with_tenant_slots(
        mut self,
        slots: Arc<crate::tenant_slots::TenantSlots>,
        waits: Arc<crate::metrics_hist::ProxyLatency>,
    ) -> Self {
        self.tenant_slots = Some(slots);
        self.tenant_waits = Some(waits);
        self
    }

    /// The active-query permit a request of `tenant` holds while it runs SQL.
    ///
    /// `Ok(None)` when the tenant has no active-query cap (or the request acts
    /// for no tenant). Otherwise the request waits FIFO for the tenant's permit
    /// up to `active_query_wait_ms` (the same wait as the PG-wire path) and is
    /// refused with [`PolicyDenied::TenantQueryLimit`] when it gets none. The
    /// permit is an RAII guard: dropping it, on every path, returns it.
    pub async fn admit_tenant_query(
        &self,
        tenant: Option<&GatewayTenant>,
    ) -> Result<Option<tokio::sync::SemaphorePermit<'_>>, PolicyDenied> {
        #[cfg(feature = "multi-tenancy")]
        if let (Some(slots), Some(waits), Some(t)) =
            (&self.tenant_slots, &self.tenant_waits, tenant)
        {
            if let Some(budget) = slots.budget(&t.0).filter(|b| b.has_query_cap()) {
                return match budget.wait_query(&waits.tenant_query_wait).await {
                    Ok((permit, _waited)) => {
                        budget.note_query_admitted();
                        Ok(Some(permit))
                    }
                    Err(refusal) => Err(PolicyDenied::TenantQueryLimit {
                        message: refusal.to_string(),
                    }),
                };
            }
        }
        let _ = tenant;
        Ok(None)
    }

    /// The tenant a request acts for, read with `header` (a lookup by header
    /// name). `Ok(None)` when this gateway applies no tenancy. Refused when
    /// the header is missing or names no known tenant: a request the proxy
    /// cannot attribute must not run unfiltered.
    pub fn request_tenant<'h>(
        &self,
        header: impl FnOnce(&str) -> Option<&'h str>,
    ) -> Result<Option<GatewayTenant>, PolicyDenied> {
        #[cfg(feature = "multi-tenancy")]
        if let Some((manager, name)) = &self.tenancy {
            let Some(value) = header(name).map(str::trim).filter(|v| !v.is_empty()) else {
                return Err(PolicyDenied::Tenant {
                    reason: format!("missing {name} header"),
                });
            };
            if !manager.has_tenant(&crate::multi_tenancy::TenantId::new(value)) {
                return Err(PolicyDenied::Tenant {
                    reason: format!("unknown tenant in {name} header"),
                });
            }
            return Ok(Some(GatewayTenant(value.to_string())));
        }
        let _ = header;
        Ok(None)
    }

    /// The tenant's row filter on one statement (apply after
    /// [`Self::rewrite`], as the PG-wire listener does).
    ///
    /// `Err` when the statement touches a tenant table in a shape the filter
    /// cannot cover: the caller must not run it.
    pub fn tenant_sql<'a>(
        &self,
        sql: &'a str,
        tenant: Option<&GatewayTenant>,
    ) -> Result<Cow<'a, str>, PolicyDenied> {
        #[cfg(feature = "multi-tenancy")]
        if let (Some((manager, _)), Some(t)) = (&self.tenancy, tenant) {
            let res =
                manager.transform_query(sql, &crate::multi_tenancy::TenantId::new(t.0.as_str()));
            if let Some(reason) = res.refusal {
                return Err(PolicyDenied::TenantStatement { reason });
            }
            if res.transformed {
                tracing::debug!(target: "helios::tenant", tenant = %t.0, "gateway tenant filter injected");
                return Ok(Cow::Owned(res.query));
            }
        }
        let _ = tenant;
        Ok(Cow::Borrowed(sql))
    }

    /// Rate-limit admission for one gateway request, returning a [`GatewayGuard`]
    /// that holds the bucket's `[rate_limit] max_concurrent` in-flight permit
    /// across the request. Uses zero-allocation stack key rendering on steady-state
    /// hits, honors async `on_limit = "queue" | "throttle"` up to `max_wait_ms`,
    /// `priority_by_user`, and SQL `cost_estimation`.
    pub async fn admit_request_guarded(
        &self,
        who: RequestIdentity<'_>,
    ) -> Result<GatewayGuard, PolicyDenied> {
        #[cfg(feature = "rate-limiting")]
        if let Some(rl) = &self.rate_limiter {
            use crate::config::RateLimitKeyBy;
            use crate::rate_limit::Admitted;
            use std::io::Write;

            let mut stack_buf = [0u8; 192];
            let mut heap_fallback: Option<String> = None;
            let write_prefixed = |buf: &mut [u8; 192],
                                  heap: &mut Option<String>,
                                  prefix: &str,
                                  val: &str|
             -> usize {
                let total = prefix.len() + val.len();
                if total <= buf.len() {
                    buf[..prefix.len()].copy_from_slice(prefix.as_bytes());
                    buf[prefix.len()..total].copy_from_slice(val.as_bytes());
                    total
                } else {
                    let mut s = String::with_capacity(total);
                    s.push_str(prefix);
                    s.push_str(val);
                    *heap = Some(s);
                    0
                }
            };
            let write_peer = |buf: &mut [u8; 192], peer: Option<IpAddr>| -> Option<usize> {
                let ip = peer?;
                let mut cursor = std::io::Cursor::new(&mut buf[..]);
                let _ = write!(cursor, "ip:{ip}");
                Some(cursor.position() as usize)
            };

            let stack_len: Option<usize> = match rl.key_by {
                RateLimitKeyBy::Global => None,
                RateLimitKeyBy::ClientIp => write_peer(&mut stack_buf, who.peer),
                RateLimitKeyBy::User => Some(write_prefixed(
                    &mut stack_buf,
                    &mut heap_fallback,
                    "user:",
                    who.user,
                )),
                RateLimitKeyBy::Database => Some(write_prefixed(
                    &mut stack_buf,
                    &mut heap_fallback,
                    "db:",
                    who.database.unwrap_or(who.user),
                )),
                RateLimitKeyBy::Tenant => match who.tenant {
                    Some(t) => Some(write_prefixed(
                        &mut stack_buf,
                        &mut heap_fallback,
                        "tenant:",
                        &t.0,
                    )),
                    None => match rl.unknown_tenant_key.as_ref() {
                        "user" => Some(write_prefixed(
                            &mut stack_buf,
                            &mut heap_fallback,
                            "user:",
                            who.user,
                        )),
                        "client_ip" => write_peer(&mut stack_buf, who.peer),
                        other => Some(write_prefixed(
                            &mut stack_buf,
                            &mut heap_fallback,
                            "tenant:",
                            other,
                        )),
                    },
                },
            };

            let key_str: &str = if let Some(s) = heap_fallback.as_deref() {
                s
            } else if let Some(len) = stack_len {
                std::str::from_utf8(&stack_buf[..len]).unwrap_or("global")
            } else {
                "global"
            };

            let mut guard = GatewayGuard::default();
            if rl.limiter.in_flight_enforced() {
                match rl.limiter.try_acquire_in_flight_str(key_str) {
                    Ok(permit) => {
                        if permit.holds_slot() {
                            guard._permit = Some(permit);
                        }
                    }
                    Err(refusal) => {
                        if let Some(counter) = &rl.concurrency_refused {
                            counter.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                        }
                        return Err(PolicyDenied::RateLimited {
                            message: format!(
                                "too many concurrent queries for {key_str} (max_concurrent {}); retry when a query completes",
                                refusal.limit
                            ),
                            retry_after_ms: 100,
                        });
                    }
                }
            }

            let cost = |scope: &crate::rate_limit::CostScope<'_>| match who.sql {
                Some(sql) => scope.statement_cost(sql),
                None => scope.other_cost(),
            };
            match rl
                .limiter
                .admit_str_with(key_str, Some(who.user), None, cost)
                .await
            {
                Ok(Admitted::Now) => {}
                Ok(Admitted::Waited { waited, .. }) => {
                    if let Some(waits) = &rl.waits {
                        waits.rate_limit_wait.record(waited);
                    }
                }
                Ok(Admitted::Warned(msg)) => {
                    tracing::warn!(reason = %msg, "gateway rate limit warning");
                }
                Err(refusal) => {
                    drop(guard);
                    if let (Some(waited), Some(waits)) = (refusal.waited(), &rl.waits) {
                        waits.rate_limit_wait.record(waited);
                    }
                    return Err(PolicyDenied::RateLimited {
                        message: refusal.to_string(),
                        retry_after_ms: refusal.retry_after().as_millis() as u64,
                    });
                }
            }
            return Ok(guard);
        }
        let _ = who;
        Ok(GatewayGuard::default())
    }

    /// The rate-limit check for one gateway request (without holding an
    /// in-flight `max_concurrent` guard across the caller's scope; gateways
    /// that execute backend work should prefer [`Self::admit_request_guarded`]).
    pub async fn admit_request(&self, who: RequestIdentity<'_>) -> Result<(), PolicyDenied> {
        self.admit_request_guarded(who).await.map(|_| ())
    }

    /// Admit a request to `node` through its circuit breaker: fast-fail
    /// while the circuit is open (or every half-open probe slot is taken).
    /// Once the circuit's cooldown has passed it turns half-open and the
    /// request may be one of its probes: hold the returned admission for the
    /// length of the request, and record its outcome with [`Self::record`].
    pub fn check_node(&self, node: &str) -> Result<NodeAdmission, PolicyDenied> {
        #[cfg(feature = "circuit-breaker")]
        if let Some(cb) = &self.circuit {
            return match cb.get_breaker(node).admit() {
                crate::circuit_breaker::Admission::Allowed => Ok(NodeAdmission::default()),
                crate::circuit_breaker::Admission::Probe(permit) => Ok(NodeAdmission {
                    _probe: Some(permit),
                }),
                crate::circuit_breaker::Admission::Rejected { .. } => {
                    Err(PolicyDenied::CircuitOpen {
                        node: node.to_string(),
                    })
                }
            };
        }
        let _ = node;
        Ok(NodeAdmission::default())
    }

    /// Apply `[query_rewrite]` to a statement.
    pub fn rewrite<'a>(&self, sql: &'a str) -> Cow<'a, str> {
        #[cfg(feature = "query-rewriting")]
        if let Some(rw) = &self.rewriter {
            if let Ok(res) = rw.rewrite(sql) {
                if res.was_rewritten() {
                    tracing::debug!(target: "helios::rewrite", rules = ?res.rules_applied, "gateway query rewritten");
                    return Cow::Owned(res.query().to_string());
                }
            }
        }
        Cow::Borrowed(sql)
    }

    /// Record whether a gateway reached `node` (connect + query round trip),
    /// inspecting `err` for a configured `trip_on_sqlstates` code when the
    /// backend answered (`reached == true`).
    pub fn record(&self, node: &str, reached: bool, err: &str) {
        #[cfg(feature = "circuit-breaker")]
        if let Some(cb) = &self.circuit {
            let breaker = cb.get_breaker(node);
            if !reached {
                breaker.record_failure(err);
            } else if cb.trips_on_sqlstates()
                && !err.is_empty()
                && extract_sqlstate(err).is_some_and(|code| breaker.trips_on(code))
            {
                let code = extract_sqlstate(err).unwrap_or(err);
                breaker.record_failure(&format!("backend error SQLSTATE {code}"));
            } else {
                breaker.record_success();
            }
        }
        let _ = (node, reached, err);
    }
}

#[cfg(feature = "circuit-breaker")]
fn extract_sqlstate(err: &str) -> Option<&str> {
    let trimmed = err.trim();
    if trimmed.len() == 5 && trimmed.bytes().all(|b| b.is_ascii_alphanumeric()) {
        return Some(trimmed);
    }
    if let Some((_, rest)) = trimmed.split_once("SQLSTATE ") {
        if let Some(code) = rest.get(..5) {
            if code.bytes().all(|b| b.is_ascii_alphanumeric()) {
                return Some(code);
            }
        }
    }
    None
}

/// A gateway request's admission through a node's circuit breaker
/// ([`GatewayPolicy::check_node`]): while the circuit is half-open it holds
/// one of the probe slots, freed when the admission is dropped.
#[derive(Debug, Default)]
#[must_use = "hold the admission for the length of the request"]
pub struct NodeAdmission {
    #[cfg(feature = "circuit-breaker")]
    _probe: Option<crate::circuit_breaker::ProbePermit>,
}

impl std::fmt::Debug for GatewayPolicy {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut d = f.debug_struct("GatewayPolicy");
        #[cfg(feature = "multi-tenancy")]
        d.field(
            "tenant_header",
            &self.tenancy.as_ref().map(|(_, header)| header),
        );
        #[cfg(feature = "rate-limiting")]
        d.field(
            "rate_limiter",
            &self.rate_limiter.as_ref().map(|rl| rl.key_by),
        );
        #[cfg(feature = "query-rewriting")]
        d.field("rewriter", &self.rewriter.is_some());
        #[cfg(feature = "circuit-breaker")]
        d.field("circuit_breaker", &self.circuit.is_some());
        #[cfg(feature = "query-analytics")]
        d.field("analytics", &self.analytics.is_some());
        #[cfg(feature = "query-cache")]
        d.field("cache_writes", &self.cache_writes.is_some());
        #[cfg(feature = "auth-proxy")]
        d.field("auth_gateway", &self.auth_gateway.is_some());
        #[cfg(feature = "anomaly-detection")]
        d.field("anomaly", &self.anomaly.is_some());
        d.field("mirror", &self.mirror.is_some());
        d.finish()
    }
}

/// A policy shared by a gateway's tasks.
pub type SharedGatewayPolicy = Arc<GatewayPolicy>;

/// The gateways whose results `max_result_rows` / `max_result_bytes` refuse
/// (`heliosdb_proxy_gateway_results_refused_total{gateway=...}`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ResultGateway {
    Http,
    Graphql,
}

impl ResultGateway {
    /// The `gateway` label value.
    pub fn label(self) -> &'static str {
        match self {
            ResultGateway::Http => "http",
            ResultGateway::Graphql => "graphql",
        }
    }
}

/// Requests refused because their result passed a result cap, per gateway
/// (index = `ResultGateway as usize`).
static RESULTS_REFUSED: [std::sync::atomic::AtomicU64; 2] = [
    std::sync::atomic::AtomicU64::new(0),
    std::sync::atomic::AtomicU64::new(0),
];

/// Count one result refused by a result cap.
pub fn note_result_refused(gateway: ResultGateway) {
    RESULTS_REFUSED[gateway as usize].fetch_add(1, std::sync::atomic::Ordering::Relaxed);
}

/// Results refused by a result cap since the process started.
pub fn results_refused_total(gateway: ResultGateway) -> u64 {
    RESULTS_REFUSED[gateway as usize].load(std::sync::atomic::Ordering::Relaxed)
}

/// The refusal message for a result the `section` cap cut (`http_gateway` or
/// `graphql_gateway`): names the key that was passed, with its value.
pub fn result_cap_message(
    section: &str,
    truncation: crate::backend::client::Truncation,
    max_rows: usize,
    max_bytes: usize,
) -> String {
    if truncation.row_limit_hit {
        format!("result exceeds {section}.max_result_rows ({max_rows})")
    } else {
        format!("result exceeds {section}.max_result_bytes ({max_bytes})")
    }
}

/// A policy for the gateway tests: tenants `acme` and `globex` behind
/// `header`, each with an active-query cap of 1 that refuses at once (no
/// wait), and `free` with no cap.
#[cfg(all(test, feature = "multi-tenancy"))]
pub(crate) fn capped_tenancy_policy(header: &str) -> GatewayPolicy {
    use crate::multi_tenancy::{
        IsolationStrategy, MultiTenancyConfig, TenantConfig, TenantId, TenantManagerBuilder,
    };
    let mut config = crate::config::ProxyConfig::default();
    config.multi_tenancy.enabled = true;
    config.multi_tenancy.tenants = vec!["acme".into(), "globex".into(), "free".into()];
    config.multi_tenancy.max_active_queries_per_tenant = 1;
    config
        .multi_tenancy
        .tenant_max_active_queries
        .insert("free".into(), 0);
    config.multi_tenancy.active_query_wait_ms = 0;
    let tm = TenantManagerBuilder::new()
        .config(MultiTenancyConfig {
            enabled: true,
            ..Default::default()
        })
        .build();
    for t in ["acme", "globex", "free"] {
        tm.register_tenant(TenantConfig::new(
            TenantId::new(t),
            IsolationStrategy::row("public", "tid"),
        ));
    }
    GatewayPolicy::default()
        .with_tenancy(Arc::new(tm), header.to_string())
        .with_tenant_slots(
            Arc::new(crate::tenant_slots::TenantSlots::from_config(&config)),
            Arc::new(crate::metrics_hist::ProxyLatency::new(&[1.0, 10.0])),
        )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn an_empty_policy_allows_and_rewrites_nothing() {
        let p = GatewayPolicy::default();
        let who = RequestIdentity {
            peer: None,
            user: "u",
            database: None,
            ..Default::default()
        };
        assert_eq!(p.admit_request(who).await, Ok(()));
        assert!(p.check_node("n:5432").is_ok());
        assert!(matches!(p.rewrite("SELECT 1"), Cow::Borrowed("SELECT 1")));
        p.record("n:5432", false, "x");
    }

    #[cfg(feature = "circuit-breaker")]
    #[test]
    fn an_open_circuit_fast_fails_the_gateway() {
        let cb = Arc::new(crate::circuit_breaker::CircuitBreakerManager::new(
            crate::circuit_breaker::ManagerConfig::new(
                crate::circuit_breaker::CircuitBreakerConfig {
                    failure_threshold: 3,
                    ..Default::default()
                },
            ),
        ));
        let p = GatewayPolicy::default().with_circuit_breaker(cb.clone());
        for _ in 0..100 {
            p.record("db:5432", false, "connection refused");
        }
        let denied = p.check_node("db:5432").unwrap_err();
        assert_eq!(denied.http_status(), 503);
        assert!(denied.to_string().contains("circuit open for node db:5432"));
        assert!(p.check_node("other:5432").is_ok());
    }

    /// A gateway's circuit recovers: after the cooldown a request is admitted
    /// as a probe, and a success closes the circuit again.
    #[cfg(feature = "circuit-breaker")]
    #[test]
    fn a_gateway_circuit_half_opens_and_closes_after_its_cooldown() {
        let cb = Arc::new(crate::circuit_breaker::CircuitBreakerManager::new(
            crate::circuit_breaker::ManagerConfig::new(
                crate::circuit_breaker::CircuitBreakerConfig {
                    failure_threshold: 1,
                    cooldown: std::time::Duration::from_millis(30),
                    half_open_success_threshold: 1,
                    ..Default::default()
                },
            ),
        ));
        let p = GatewayPolicy::default().with_circuit_breaker(cb.clone());
        p.record("db:5432", false, "connection refused");
        assert!(p.check_node("db:5432").is_err());
        std::thread::sleep(std::time::Duration::from_millis(40));
        let probe = p.check_node("db:5432").expect("a probe after the cooldown");
        p.record("db:5432", true, "");
        drop(probe);
        assert_eq!(
            cb.get_breaker("db:5432").get_state(),
            crate::circuit_breaker::CircuitState::Closed
        );
        assert!(p.check_node("db:5432").is_ok());
    }

    #[cfg(feature = "rate-limiting")]
    #[tokio::test]
    async fn the_rate_limiter_denies_the_gateway_like_pg_wire() {
        let limiter = Arc::new(crate::rate_limit::RateLimiter::new(
            crate::rate_limit::RateLimitConfig {
                enabled: true,
                default_qps: 1,
                default_burst: 1,
                ..Default::default()
            },
        ));
        let p = GatewayPolicy::default()
            .with_rate_limiter(limiter, crate::config::RateLimitKeyBy::User);
        let who = RequestIdentity {
            peer: None,
            user: "gw",
            database: None,
            ..Default::default()
        };
        let mut denied = None;
        for _ in 0..20 {
            if let Err(e) = p.admit_request(who).await {
                denied = Some(e);
                break;
            }
        }
        let denied = denied.expect("a burst of 1 must deny within 20 requests");
        assert_eq!(denied.http_status(), 429);
    }

    #[test]
    fn without_tenancy_no_tenant_is_required_or_applied() {
        let p = GatewayPolicy::default();
        assert_eq!(p.request_tenant(|_| None), Ok(None));
        assert!(matches!(
            p.tenant_sql("SELECT * FROM t", Some(&GatewayTenant("acme".into()))),
            Ok(Cow::Borrowed(_))
        ));
    }

    #[cfg(feature = "multi-tenancy")]
    #[test]
    fn a_tenant_header_names_the_tenant_and_filters_its_statements() {
        use crate::multi_tenancy::{
            IsolationStrategy, MultiTenancyConfig, TenantConfig, TenantId, TenantManagerBuilder,
            TenantQueryTransformer,
        };
        let tm = TenantManagerBuilder::new()
            .config(MultiTenancyConfig {
                enabled: true,
                ..Default::default()
            })
            .query_transformer(TenantQueryTransformer::new().register_tables(&["orders"], "tid"))
            .build();
        tm.register_tenant(TenantConfig::new(
            TenantId::new("acme"),
            IsolationStrategy::row("public", "tid"),
        ));
        let p = GatewayPolicy::default().with_tenancy(Arc::new(tm), "x-helios-tenant".into());
        let missing = p.request_tenant(|_| None).unwrap_err();
        assert_eq!(missing.http_status(), 403);
        assert!(missing
            .to_string()
            .contains("missing x-helios-tenant header"));
        let unknown = p.request_tenant(|_| Some("globex")).unwrap_err();
        assert!(unknown.to_string().contains("unknown tenant"));
        let acme = p
            .request_tenant(|h| (h == "x-helios-tenant").then_some(" acme "))
            .unwrap()
            .expect("tenant");
        assert_eq!(acme, GatewayTenant("acme".into()));
        let filtered = p.tenant_sql("SELECT * FROM orders", Some(&acme)).unwrap();
        assert!(
            filtered.contains("tid") && filtered.contains("acme"),
            "{filtered}"
        );
        // Tables outside the tenant set pass through.
        assert_eq!(p.tenant_sql("SELECT 1", Some(&acme)).unwrap(), "SELECT 1");
        // A shape the filter cannot cover is refused, not forwarded.
        let refused = p
            .tenant_sql(
                "WITH o AS (SELECT * FROM orders) SELECT * FROM o",
                Some(&acme),
            )
            .unwrap_err();
        assert_eq!(refused.http_status(), 403);
        assert!(refused
            .to_string()
            .contains("refused under row-level tenant isolation"));
    }

    #[cfg(feature = "query-rewriting")]
    #[test]
    fn rewrite_rules_apply_to_gateway_sql() {
        use crate::rewriter::{
            QueryPattern, QueryRewriter, RewriteRule, RewriterConfig, Transformation,
        };
        let rw = QueryRewriter::new(RewriterConfig {
            enabled: true,
            ..Default::default()
        });
        rw.add_rule(
            RewriteRule::build("legacy")
                .pattern(QueryPattern::Table("old_t".into()))
                .transform(Transformation::ReplaceTable {
                    from: "old_t".into(),
                    to: "new_t".into(),
                })
                .build(),
        );
        let p = GatewayPolicy::default().with_rewriter(Arc::new(rw));
        assert_eq!(p.rewrite("SELECT * FROM old_t"), "SELECT * FROM new_t");
    }

    #[cfg(feature = "multi-tenancy")]
    #[tokio::test]
    async fn a_tenant_at_its_query_cap_is_refused_until_its_permit_returns() {
        let p = capped_tenancy_policy("x-helios-tenant");
        let acme = GatewayTenant("acme".into());
        let globex = GatewayTenant("globex".into());
        let free = GatewayTenant("free".into());
        // The permit an in-flight request holds.
        let held = p.admit_tenant_query(Some(&acme)).await.unwrap();
        assert!(held.is_some());
        let refused = p.admit_tenant_query(Some(&acme)).await.unwrap_err();
        assert_eq!(refused.http_status(), 429);
        assert!(
            refused
                .to_string()
                .contains("too many active queries for tenant \"acme\" (limit 1)"),
            "{refused}"
        );
        // Another tenant is unaffected, and so is an uncapped tenant.
        assert!(p.admit_tenant_query(Some(&globex)).await.unwrap().is_some());
        assert!(p.admit_tenant_query(Some(&free)).await.unwrap().is_none());
        // No tenant (no tenant_header on the gateway): no permit.
        assert!(p.admit_tenant_query(None).await.unwrap().is_none());
        // Returned on drop: the tenant's next request is admitted.
        drop(held);
        assert!(p.admit_tenant_query(Some(&acme)).await.unwrap().is_some());
    }

    #[cfg(feature = "multi-tenancy")]
    #[tokio::test]
    async fn a_policy_without_tenant_slots_admits_every_request() {
        let p = GatewayPolicy::default();
        let acme = GatewayTenant("acme".into());
        assert!(p.admit_tenant_query(Some(&acme)).await.unwrap().is_none());
    }

    #[cfg(feature = "rate-limiting")]
    #[tokio::test]
    async fn gateway_guard_enforces_max_concurrent_and_releases_on_drop() {
        let counter = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let waits = Arc::new(crate::metrics_hist::ProxyLatency::new(&[1.0, 10.0]));
        let limiter = Arc::new(crate::rate_limit::RateLimiter::new(
            crate::rate_limit::RateLimitConfig::builder()
                .enabled(true)
                .default_qps(100)
                .default_burst(100)
                .max_in_flight(1)
                .build(),
        ));
        let p = GatewayPolicy::default()
            .with_rate_limiter(limiter.clone(), crate::config::RateLimitKeyBy::Tenant)
            .with_rate_limit_settings("_unknown", waits, counter.clone());

        let acme = GatewayTenant("acme".into());
        let who = RequestIdentity {
            peer: None,
            user: "gw",
            database: None,
            tenant: Some(&acme),
            sql: Some("SELECT 1"),
        };
        let guard = p.admit_request_guarded(who).await.expect("first admitted");
        assert_eq!(limiter.in_flight_str("tenant:acme"), 1);

        let refused = p.admit_request_guarded(who).await.unwrap_err();
        assert_eq!(refused.http_status(), 429);
        assert!(
            refused.to_string().contains("max_concurrent 1"),
            "{refused}"
        );
        assert_eq!(counter.load(std::sync::atomic::Ordering::Relaxed), 1);

        // Unknown tenant maps to `tenant:_unknown` and has its own bucket.
        let unknown = RequestIdentity {
            tenant: None,
            ..who
        };
        let guard_unknown = p
            .admit_request_guarded(unknown)
            .await
            .expect("unknown admitted");
        assert_eq!(limiter.in_flight_str("tenant:_unknown"), 1);
        drop(guard_unknown);

        drop(guard);
        assert_eq!(limiter.in_flight_str("tenant:acme"), 0);
        let _guard2 = p
            .admit_request_guarded(who)
            .await
            .expect("admitted after drop");
    }

    #[cfg(feature = "circuit-breaker")]
    #[test]
    fn gateway_record_trips_on_configured_sqlstates_only() {
        let cb = Arc::new(crate::circuit_breaker::CircuitBreakerManager::new(
            crate::circuit_breaker::ManagerConfig::new(
                crate::circuit_breaker::CircuitBreakerConfig::builder()
                    .failure_threshold(2)
                    .trip_on_sqlstate("57P03")
                    .build(),
            ),
        ));
        let p = GatewayPolicy::default().with_circuit_breaker(cb.clone());
        // Unlisted SQLSTATE is normal application traffic: never trips.
        for _ in 0..5 {
            p.record("db:5432", true, "42P01");
        }
        assert!(p.check_node("db:5432").is_ok());

        // Configured SQLSTATE trips at failure_threshold = 2.
        p.record("db:5432", true, "57P03");
        assert!(p.check_node("db:5432").is_ok());
        p.record("db:5432", true, "57P03");
        assert!(p.check_node("db:5432").is_err());
    }
}
