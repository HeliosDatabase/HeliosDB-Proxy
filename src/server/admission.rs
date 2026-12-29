//! Single statement admission pipeline (Row 23).
//!
//! Every SQL entry point — PG simple wire, PG extended wire (`Parse`),
//! HTTP `/sql`, MCP `query`, GraphQL, and sharded statements — passes its
//! statement text through [`run_admission_pipeline`] in the exact same
//! canonical stage order:
//!
//! 1. **Anomaly observation** on the raw client SQL (before any mutation or
//!    refusal, so SQL-injection / novel-shape audit records capture what the
//!    client actually sent).
//! 2. **WASM plugin hooks** (`pre_query` -> `rewrite` -> `route`), which may
//!    rewrite the SQL, return a cached reply, provide a [`RouteOverride`], or
//!    block with SQLSTATE `42000`.
//! 3. **`[query_rewrite]` rules** applied to the post-plugin SQL.
//! 4. **`[multi_tenancy]` row filter** (plus `search_path` lock check on PG
//!    wire) applied to the post-rewrite SQL; refuses unfilterable shapes or
//!    unidentified tenants on tenant tables with SQLSTATE `42501`.
//! 5. **`[rate_limit]` rate/cost limits** evaluated on the final SQL with
//!    SQLSTATE `53400` (or `57014` when cancelled while waiting).
//!
//! Fast path: when none of the five stages is active on the daemon or gateway
//! policy, [`any_policy_active`] / [`any_gateway_policy_active`] short-circuits
//! in plain field checks with zero heap allocations and zero lock acquisitions.

use std::borrow::Cow;
use std::sync::Arc;

use super::*;
use crate::gateway_policy::{GatewayGuard, GatewayPolicy, RequestIdentity};

/// Entry point invoking the unified admission pipeline (used for tracing,
/// plugin hook context metadata, and diagnostics).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum AdmissionEntryPoint {
    PgSimple,
    PgExtendedParse,
    HttpSql,
    McpQuery,
    #[cfg(feature = "graphql-gateway")]
    Graphql,
    Sharded,
}

#[cfg(any(
    feature = "anomaly-detection",
    feature = "wasm-plugins",
    feature = "query-rewriting",
    feature = "multi-tenancy",
    feature = "rate-limiting"
))]
impl AdmissionEntryPoint {
    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            Self::PgSimple => "pg_simple",
            Self::PgExtendedParse => "pg_extended_parse",
            Self::HttpSql => "http_sql",
            Self::McpQuery => "mcp_query",
            #[cfg(feature = "graphql-gateway")]
            Self::Graphql => "graphql",
            Self::Sharded => "sharded",
        }
    }
}

/// How Stage 5 (`[rate_limit]`) is applied by the admission pipeline.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RateLimitMode {
    /// Enforce concurrency caps, token/cost buckets, and wait/deny semantics.
    Check,
    /// Pace (delay) without refusing — used for PG wire messages continuing an
    /// already-dispatched extended cycle.
    Pace,
    /// Defer rate/cost charging to a later batch boundary (e.g. PG extended
    /// `Parse`, where `Sync`/`Flush` charges the whole cycle via `batch_cost`,
    /// or a sharded sub-statement already charged at its parent entry point).
    Defer,
}

/// Typed category of a statement admission refusal.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum AdmissionRefusalKind {
    /// Blocked by a WASM `pre_query`, `rewrite`, or `route` plugin (`42000`).
    #[cfg(feature = "wasm-plugins")]
    PluginBlocked,
    /// Refused by `[multi_tenancy]` row filter or locked `search_path` (`42501`).
    #[cfg(feature = "multi-tenancy")]
    TenantRefused,
    /// Denied by `[rate_limit]` token/cost bucket or `max_concurrent` (`53400`).
    #[cfg(feature = "rate-limiting")]
    RateLimited,
    /// Cancelled by a client `CancelRequest` while waiting on a rate limit (`57014`).
    #[cfg(feature = "rate-limiting")]
    Cancelled,
}

/// Typed refusal produced by the unified admission pipeline with PostgreSQL
/// SQLSTATE.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct AdmissionRefusal {
    pub(crate) kind: AdmissionRefusalKind,
    pub(crate) sqlstate: Cow<'static, str>,
    pub(crate) message: String,
    pub(crate) retry_after_ms: Option<u64>,
}

impl AdmissionRefusal {
    #[cfg(feature = "wasm-plugins")]
    pub(crate) fn plugin_blocked(by: &str, reason: &str) -> Self {
        Self {
            kind: AdmissionRefusalKind::PluginBlocked,
            sqlstate: Cow::Borrowed("42000"),
            message: format!("Query blocked by {by}: {reason}"),
            retry_after_ms: None,
        }
    }

    pub(crate) fn sqlstate(&self) -> &str {
        self.sqlstate.as_ref()
    }

    pub(crate) fn http_status(&self) -> u16 {
        match self.kind {
            #[cfg(feature = "wasm-plugins")]
            AdmissionRefusalKind::PluginBlocked => 403,
            #[cfg(feature = "multi-tenancy")]
            AdmissionRefusalKind::TenantRefused => 403,
            #[cfg(feature = "rate-limiting")]
            AdmissionRefusalKind::RateLimited => 429,
            #[cfg(feature = "rate-limiting")]
            AdmissionRefusalKind::Cancelled => 499,
        }
    }
}

/// Result of admitting one PG-wire or sharded SQL statement.
#[derive(Debug)]
pub(crate) struct PgAdmission<'a> {
    /// Final SQL after plugins, `[query_rewrite]`, and `[multi_tenancy]`
    /// filter. `Cow::Borrowed` when no stage mutated the text.
    pub(crate) sql: Cow<'a, str>,
    /// Route override produced by the `route` plugin hook (`RouteOverride::None`
    /// when no route plugin ran or it returned `Default`).
    pub(crate) route: RouteOverride,
    /// Optional cached wire payload returned by a `pre_query` or `rewrite`
    /// plugin (cleared automatically if `[query_rewrite]` or `[multi_tenancy]`
    /// mutated the SQL afterwards).
    #[cfg(feature = "wasm-plugins")]
    pub(crate) cached: Option<Vec<u8>>,
    /// The SQL left by `pre_query` + `rewrite` plugins when they changed it
    /// (retained by `ext_hooks` for `Bind` re-execution checks).
    #[cfg(feature = "wasm-plugins")]
    pub(crate) plugin_rewrite: Option<String>,
    /// True if any WASM plugin rewrote the SQL.
    pub(crate) rewritten_by_plugin: bool,
    /// True if `[query_rewrite]` mutated the SQL.
    pub(crate) rewritten_by_rule: bool,
    /// True if `[multi_tenancy]` injected a row filter.
    pub(crate) tenant_filtered: bool,
}

impl<'a> PgAdmission<'a> {
    fn pass(sql: &'a str) -> Self {
        Self {
            sql: Cow::Borrowed(sql),
            route: RouteOverride::None,
            #[cfg(feature = "wasm-plugins")]
            cached: None,
            #[cfg(feature = "wasm-plugins")]
            plugin_rewrite: None,
            rewritten_by_plugin: false,
            rewritten_by_rule: false,
            tenant_filtered: false,
        }
    }

    pub(crate) fn sql_changed(&self) -> bool {
        self.rewritten_by_plugin || self.rewritten_by_rule || self.tenant_filtered
    }
}

/// Result of admitting one gateway SQL statement (HTTP `/sql`, MCP `query`,
/// or GraphQL).
pub(crate) struct GatewayAdmission<'a> {
    /// Final SQL after plugins, `[query_rewrite]`, and `[multi_tenancy]`
    /// filter. `Cow::Borrowed` when no stage mutated the text.
    pub(crate) sql: Cow<'a, str>,
    /// Rate-limiter in-flight concurrency guard; hold for the duration of the
    /// statement execution.
    pub(crate) rate_guard: GatewayGuard,
}

impl<'a> GatewayAdmission<'a> {
    fn pass(sql: &'a str) -> Self {
        Self {
            sql: Cow::Borrowed(sql),
            rate_guard: GatewayGuard::default(),
        }
    }
}

/// Fast-path check for PG-wire / sharded admission: returns `false` when
/// anomaly detection, WASM plugins, query rewrite rules, multi-tenancy, and
/// rate limiting are all unconfigured. Performs plain field reads only (zero
/// allocations, zero locks).
#[inline]
pub(crate) fn any_policy_active(state: &ServerState) -> bool {
    #[cfg(feature = "anomaly-detection")]
    if state.anomaly_detector.is_enabled() {
        return true;
    }
    #[cfg(feature = "wasm-plugins")]
    if state.plugin_manager.is_some() {
        return true;
    }
    #[cfg(feature = "query-rewriting")]
    if state.rewriter.is_some() {
        return true;
    }
    #[cfg(feature = "multi-tenancy")]
    if state.tenant_manager.is_some() {
        return true;
    }
    #[cfg(feature = "rate-limiting")]
    if state.rate_limiter.is_some() {
        return true;
    }
    let _ = state;
    false
}

/// Fast-path check for policy stages that can block, rewrite, or reroute a
/// statement before rate limiting (`wasm-plugins`, `query-rewriting`,
/// `multi-tenancy`). Excludes anomaly detection (synchronous observation only)
/// and rate limiting (checked separately).
#[inline]
pub(crate) fn any_transform_policy_active(state: &ServerState) -> bool {
    #[cfg(feature = "wasm-plugins")]
    if state.plugin_manager.is_some() {
        return true;
    }
    #[cfg(feature = "query-rewriting")]
    if state.rewriter.is_some() {
        return true;
    }
    #[cfg(feature = "multi-tenancy")]
    if state.tenant_manager.is_some() {
        return true;
    }
    let _ = state;
    false
}

/// Fast-path check for gateway admission (HTTP `/sql`, MCP `query`, GraphQL):
/// returns `false` when no admission stage is attached to `policy`. Performs
/// plain field reads only (zero allocations, zero locks).
#[inline]
pub(crate) fn any_gateway_policy_active(policy: &GatewayPolicy) -> bool {
    #[cfg(feature = "anomaly-detection")]
    if policy.anomaly_enabled() {
        return true;
    }
    #[cfg(feature = "wasm-plugins")]
    if policy.plugin_manager().is_some() {
        return true;
    }
    #[cfg(feature = "query-rewriting")]
    if policy.rewriter().is_some() {
        return true;
    }
    #[cfg(feature = "multi-tenancy")]
    if policy.tenant_manager().is_some() {
        return true;
    }
    #[cfg(feature = "rate-limiting")]
    if policy.rate_limiting_enabled() {
        return true;
    }
    let _ = policy;
    false
}

/// Admit a PG-wire statement (simple Query, extended Parse, or sharded)
/// through the single canonical five-stage pipeline.
pub(crate) async fn admit_pg_statement<'a>(
    entry: AdmissionEntryPoint,
    sql: &'a str,
    session: &Arc<ClientSession>,
    state: &Arc<ServerState>,
    config: &ProxyConfig,
    rate_limit: RateLimitMode,
) -> std::result::Result<PgAdmission<'a>, AdmissionRefusal> {
    if !any_policy_active(state) {
        return Ok(PgAdmission::pass(sql));
    }
    #[cfg(any(
        feature = "anomaly-detection",
        feature = "wasm-plugins",
        feature = "query-rewriting",
        feature = "multi-tenancy",
        feature = "rate-limiting"
    ))]
    {
        #[cfg(not(feature = "rate-limiting"))]
        let _ = config;
        let out = run_admission_pipeline(
            entry,
            sql,
            AdmissionEnv::Pg {
                #[cfg(any(
                    feature = "anomaly-detection",
                    feature = "wasm-plugins",
                    feature = "multi-tenancy",
                    feature = "rate-limiting"
                ))]
                session,
                state,
                #[cfg(feature = "rate-limiting")]
                config,
            },
            rate_limit,
        )
        .await?;
        Ok(PgAdmission {
            sql: out.sql,
            route: out.route,
            #[cfg(feature = "wasm-plugins")]
            cached: out.cached,
            #[cfg(feature = "wasm-plugins")]
            plugin_rewrite: out.plugin_rewrite,
            rewritten_by_plugin: out.rewritten_by_plugin,
            rewritten_by_rule: out.rewritten_by_rule,
            tenant_filtered: out.tenant_filtered,
        })
    }
    #[cfg(not(any(
        feature = "anomaly-detection",
        feature = "wasm-plugins",
        feature = "query-rewriting",
        feature = "multi-tenancy",
        feature = "rate-limiting"
    )))]
    {
        let _ = (entry, session, config, rate_limit);
        Ok(PgAdmission::pass(sql))
    }
}

/// Stage 5 (`[rate_limit]`) standalone entry point for PG-wire callers that
/// already ran Stages 1–4 with [`RateLimitMode::Defer`] (such as `client.rs`
/// ahead of the tenant active-query gate and idle lost-backend failover check,
/// mirroring extended-protocol `Parse` -> `Sync`).
#[cfg(feature = "rate-limiting")]
pub(crate) async fn admit_pg_rate_limit(
    final_sql: &str,
    session: &Arc<ClientSession>,
    state: &Arc<ServerState>,
    config: &ProxyConfig,
    rate_limit: RateLimitMode,
) -> std::result::Result<(), AdmissionRefusal> {
    if state.rate_limiter.is_none() {
        return Ok(());
    }
    let env = AdmissionEnv::Pg {
        session,
        state,
        config,
    };
    match rate_limit {
        RateLimitMode::Defer => Ok(()),
        RateLimitMode::Pace => {
            env.pace_rate_limit(final_sql).await;
            Ok(())
        }
        RateLimitMode::Check => env.check_rate_limit(final_sql).await.map(|_| ()),
    }
}

/// Clean `pub(crate)` entry point usable directly from
/// `src/server/sharding_relay.rs` to admit any sharded statement (or
/// decomposed sub-statement) through the exact same pipeline as simple PG,
/// extended PG, HTTP `/sql`, MCP `query`, and GraphQL.
pub(crate) async fn admit_sharded_statement<'a>(
    sql: &'a str,
    session: &Arc<ClientSession>,
    state: &Arc<ServerState>,
    config: &ProxyConfig,
    rate_limit: RateLimitMode,
) -> std::result::Result<PgAdmission<'a>, AdmissionRefusal> {
    admit_pg_statement(
        AdmissionEntryPoint::Sharded,
        sql,
        session,
        state,
        config,
        rate_limit,
    )
    .await
}

/// Admit a gateway SQL statement (HTTP `/sql`, MCP `query`, GraphQL) through
/// the exact same five-stage pipeline as PG wire and sharded statements.
pub(crate) async fn admit_gateway_statement<'a>(
    entry: AdmissionEntryPoint,
    sql: &'a str,
    policy: &GatewayPolicy,
    who: RequestIdentity<'_>,
    rate_limit: RateLimitMode,
) -> std::result::Result<GatewayAdmission<'a>, AdmissionRefusal> {
    if !any_gateway_policy_active(policy) {
        return Ok(GatewayAdmission::pass(sql));
    }
    #[cfg(any(
        feature = "anomaly-detection",
        feature = "wasm-plugins",
        feature = "query-rewriting",
        feature = "multi-tenancy",
        feature = "rate-limiting"
    ))]
    {
        #[cfg(not(any(
            feature = "anomaly-detection",
            feature = "wasm-plugins",
            feature = "multi-tenancy",
            feature = "rate-limiting"
        )))]
        let _ = who;
        let out = run_admission_pipeline(
            entry,
            sql,
            AdmissionEnv::Gateway {
                policy,
                #[cfg(any(
                    feature = "anomaly-detection",
                    feature = "wasm-plugins",
                    feature = "multi-tenancy",
                    feature = "rate-limiting"
                ))]
                who,
            },
            rate_limit,
        )
        .await?;
        Ok(GatewayAdmission {
            sql: out.sql,
            rate_guard: out.rate_guard,
        })
    }
    #[cfg(not(any(
        feature = "anomaly-detection",
        feature = "wasm-plugins",
        feature = "query-rewriting",
        feature = "multi-tenancy",
        feature = "rate-limiting"
    )))]
    {
        let _ = (entry, who, rate_limit);
        Ok(GatewayAdmission::pass(sql))
    }
}

#[cfg(any(
    feature = "anomaly-detection",
    feature = "wasm-plugins",
    feature = "query-rewriting",
    feature = "multi-tenancy",
    feature = "rate-limiting"
))]
enum AdmissionEnv<'e> {
    Pg {
        #[cfg(any(
            feature = "anomaly-detection",
            feature = "wasm-plugins",
            feature = "multi-tenancy",
            feature = "rate-limiting"
        ))]
        session: &'e Arc<ClientSession>,
        state: &'e Arc<ServerState>,
        #[cfg(feature = "rate-limiting")]
        config: &'e ProxyConfig,
    },
    Gateway {
        policy: &'e GatewayPolicy,
        #[cfg(any(
            feature = "anomaly-detection",
            feature = "wasm-plugins",
            feature = "multi-tenancy",
            feature = "rate-limiting"
        ))]
        who: RequestIdentity<'e>,
    },
}

#[cfg(any(
    feature = "anomaly-detection",
    feature = "wasm-plugins",
    feature = "query-rewriting",
    feature = "multi-tenancy",
    feature = "rate-limiting"
))]
struct PipelineOutput<'a> {
    sql: Cow<'a, str>,
    route: RouteOverride,
    #[cfg(feature = "wasm-plugins")]
    cached: Option<Vec<u8>>,
    #[cfg(feature = "wasm-plugins")]
    plugin_rewrite: Option<String>,
    rate_guard: GatewayGuard,
    rewritten_by_plugin: bool,
    rewritten_by_rule: bool,
    tenant_filtered: bool,
}

#[cfg(any(
    feature = "anomaly-detection",
    feature = "wasm-plugins",
    feature = "query-rewriting",
    feature = "multi-tenancy",
    feature = "rate-limiting"
))]
impl<'e> AdmissionEnv<'e> {
    #[cfg(feature = "anomaly-detection")]
    fn observe_anomaly(&self, raw_sql: &str) {
        if raw_sql.is_empty() {
            return;
        }
        match self {
            AdmissionEnv::Pg { session, state, .. } => {
                ProxyServer::record_anomaly_sql(raw_sql, state, session);
            }
            AdmissionEnv::Gateway { policy, who } => {
                policy.observe_sql(raw_sql, who.tenant);
            }
        }
    }

    #[cfg(feature = "wasm-plugins")]
    fn plugin_manager(&self) -> Option<&Arc<PluginManager>> {
        match self {
            AdmissionEnv::Pg { state, .. } => state.plugin_manager.as_ref(),
            AdmissionEnv::Gateway { policy, .. } => policy.plugin_manager(),
        }
    }

    #[cfg(feature = "wasm-plugins")]
    fn build_query_context(&self, sql: &str, entry: AdmissionEntryPoint) -> QueryContext {
        match self {
            AdmissionEnv::Pg { session, state, .. } => {
                ProxyServer::build_query_context(sql, session, Some(state))
            }
            AdmissionEnv::Gateway { who, .. } => build_gateway_query_context(sql, entry, *who),
        }
    }

    #[cfg(feature = "query-rewriting")]
    fn rewriter(&self) -> Option<&Arc<crate::rewriter::QueryRewriter>> {
        match self {
            AdmissionEnv::Pg { state, .. } => state.rewriter.as_ref(),
            AdmissionEnv::Gateway { policy, .. } => policy.rewriter(),
        }
    }

    #[cfg(feature = "multi-tenancy")]
    fn apply_tenant_filter(&self, sql: &str) -> TenantStatement {
        match self {
            AdmissionEnv::Pg { session, state, .. } => match state.tenant_manager.as_ref() {
                Some(tm) => ProxyServer::tenant_statement_sync(tm, sql, session),
                None => TenantStatement::Unchanged,
            },
            AdmissionEnv::Gateway { policy, who } => match policy.tenant_manager() {
                Some(tm) => match who.tenant {
                    Some(t) => {
                        let res = tm.transform_query(
                            sql,
                            &crate::multi_tenancy::TenantId::new(t.0.as_str()),
                        );
                        if let Some(reason) = res.refusal {
                            TenantStatement::Refused(reason.into())
                        } else if res.transformed {
                            tracing::debug!(
                                target: "helios::tenant",
                                tenant = %t.0,
                                "gateway tenant filter injected"
                            );
                            TenantStatement::Filtered(res.query)
                        } else {
                            TenantStatement::Unchanged
                        }
                    }
                    None if tm.refuses_unknown_tenant_query(sql) => {
                        TenantStatement::Refused(super::policy::UNIDENTIFIED_TENANT_REFUSAL.into())
                    }
                    None => TenantStatement::Unchanged,
                },
                None => TenantStatement::Unchanged,
            },
        }
    }

    #[cfg(feature = "rate-limiting")]
    async fn check_rate_limit(
        &self,
        final_sql: &str,
    ) -> std::result::Result<GatewayGuard, AdmissionRefusal> {
        match self {
            AdmissionEnv::Pg {
                session,
                state,
                config,
            } => {
                ProxyServer::rate_limit_admit(
                    session,
                    state,
                    config,
                    || ProxyServer::tx_end_exempt(final_sql),
                    |scope| scope.statement_cost(final_sql),
                )
                .await?;
                Ok(GatewayGuard::default())
            }
            AdmissionEnv::Gateway { policy, who } => policy
                .admit_request_guarded(who.with_sql(Some(final_sql)))
                .await
                .map_err(|denied| match denied {
                    crate::gateway_policy::PolicyDenied::RateLimited {
                        message,
                        retry_after_ms,
                    } => AdmissionRefusal {
                        kind: AdmissionRefusalKind::RateLimited,
                        sqlstate: Cow::Borrowed("53400"),
                        message: format!(
                            "rate limit exceeded: {message} (retry after {retry_after_ms}ms)"
                        ),
                        retry_after_ms: Some(retry_after_ms),
                    },
                    other => AdmissionRefusal {
                        kind: AdmissionRefusalKind::RateLimited,
                        sqlstate: Cow::Borrowed("53400"),
                        message: other.to_string(),
                        retry_after_ms: None,
                    },
                }),
        }
    }

    #[cfg(feature = "rate-limiting")]
    async fn pace_rate_limit(&self, final_sql: &str) {
        if let AdmissionEnv::Pg {
            session,
            state,
            config,
        } = self
        {
            ProxyServer::rate_limit_pace(session, state, config, |scope| {
                scope.statement_cost(final_sql)
            })
            .await;
        }
    }
}

/// The single canonical statement admission pipeline shared by every entry
/// point (PG simple, PG extended Parse, HTTP `/sql`, MCP `query`, GraphQL,
/// and sharded statements).
#[cfg(any(
    feature = "anomaly-detection",
    feature = "wasm-plugins",
    feature = "query-rewriting",
    feature = "multi-tenancy",
    feature = "rate-limiting"
))]
async fn run_admission_pipeline<'a>(
    entry: AdmissionEntryPoint,
    sql: &'a str,
    env: AdmissionEnv<'_>,
    rate_limit: RateLimitMode,
) -> std::result::Result<PipelineOutput<'a>, AdmissionRefusal> {
    tracing::trace!(entry = entry.as_str(), "admitting statement");
    // Stage 1: Anomaly observation on raw client SQL (before any mutation or
    // refusal so detections always record what the client sent).
    #[cfg(feature = "anomaly-detection")]
    env.observe_anomaly(sql);

    // Stage 2: WASM plugin hooks (`pre_query` -> `rewrite` -> `route`).
    #[cfg(feature = "wasm-plugins")]
    let (text, route, cached, plugin_rewrite, rewritten_by_plugin) = {
        let mut text = Cow::Borrowed(sql);
        let mut route = RouteOverride::None;
        let mut cached: Option<Vec<u8>> = None;
        let mut rewritten_by_plugin = false;
        if let Some(pm) = env.plugin_manager() {
            if pm.has_hook(HookType::PreQuery) {
                let ctx = env.build_query_context(&text, entry);
                match pm.execute_pre_query(&ctx) {
                    PreQueryResult::Continue => {}
                    PreQueryResult::Block(reason) => {
                        tracing::info!(
                            entry = entry.as_str(),
                            reason = %reason,
                            "pre-query plugin blocked query"
                        );
                        return Err(AdmissionRefusal::plugin_blocked("plugin", &reason));
                    }
                    PreQueryResult::Rewrite(new_sql) => {
                        text = Cow::Owned(new_sql);
                        rewritten_by_plugin = true;
                    }
                    PreQueryResult::Cached(bytes) => {
                        cached = Some(bytes);
                    }
                }
            }
            if cached.is_none() && pm.has_hook(HookType::Rewrite) {
                let ctx = env.build_query_context(&text, entry);
                match pm.execute_rewrite(&ctx) {
                    PreQueryResult::Continue => {}
                    PreQueryResult::Block(reason) => {
                        tracing::info!(
                            entry = entry.as_str(),
                            reason = %reason,
                            "rewrite plugin blocked query"
                        );
                        return Err(AdmissionRefusal::plugin_blocked("rewrite plugin", &reason));
                    }
                    PreQueryResult::Rewrite(new_sql) => {
                        text = Cow::Owned(new_sql);
                        rewritten_by_plugin = true;
                    }
                    PreQueryResult::Cached(bytes) => {
                        cached = Some(bytes);
                    }
                }
            }
            if pm.has_hook(HookType::Route) {
                let ctx = env.build_query_context(&text, entry);
                match ProxyServer::route_result_override(pm.execute_route(&ctx)) {
                    RouteOverride::Block(reason) => {
                        tracing::info!(
                            entry = entry.as_str(),
                            reason = %reason,
                            "route plugin blocked query"
                        );
                        return Err(AdmissionRefusal::plugin_blocked("route plugin", &reason));
                    }
                    over => {
                        route = over;
                    }
                }
            }
        }
        let plugin_rewrite = rewritten_by_plugin.then(|| text.as_ref().to_string());
        (text, route, cached, plugin_rewrite, rewritten_by_plugin)
    };
    #[cfg(not(feature = "wasm-plugins"))]
    let (text, route, rewritten_by_plugin) = (Cow::Borrowed(sql), RouteOverride::None, false);

    // Stage 3: `[query_rewrite]` rules applied to post-plugin SQL.
    #[cfg(feature = "query-rewriting")]
    let (text, rewritten_by_rule) = match env.rewriter() {
        Some(rw) => match rw.rewrite(&text) {
            Ok(res) if res.was_rewritten() => {
                tracing::debug!(
                    target: "helios::rewrite",
                    entry = entry.as_str(),
                    rules = ?res.rules_applied,
                    "query rewritten"
                );
                (Cow::Owned(res.query().to_string()), true)
            }
            _ => (text, false),
        },
        None => (text, false),
    };
    #[cfg(not(feature = "query-rewriting"))]
    let rewritten_by_rule = false;

    // Stage 4: `[multi_tenancy]` row filter (and locked `search_path` check on
    // PG wire) applied to post-rewrite SQL.
    #[cfg(feature = "multi-tenancy")]
    let (text, tenant_filtered) = match env.apply_tenant_filter(&text) {
        TenantStatement::Refused(reason) => {
            tracing::info!(
                target: "helios::tenant",
                entry = entry.as_str(),
                reason = %reason,
                "tenant statement refused"
            );
            return Err(AdmissionRefusal {
                kind: AdmissionRefusalKind::TenantRefused,
                sqlstate: Cow::Borrowed(crate::multi_tenancy::transformer::REFUSAL_SQLSTATE),
                message: reason.into_owned(),
                retry_after_ms: None,
            });
        }
        TenantStatement::Filtered(filtered) => (Cow::Owned(filtered), true),
        TenantStatement::Unchanged => (text, false),
    };
    #[cfg(not(feature = "multi-tenancy"))]
    let tenant_filtered = false;

    // A plugin's cached result answers the statement before rewrite rules or
    // the tenant row filter mutated it; invalidate if either changed the SQL.
    #[cfg(feature = "wasm-plugins")]
    let cached = cached.filter(|_| !rewritten_by_rule && !tenant_filtered);

    // Stage 5: `[rate_limit]` rate/cost limits evaluated on the final SQL.
    #[cfg(feature = "rate-limiting")]
    let rate_guard = match rate_limit {
        RateLimitMode::Defer => GatewayGuard::default(),
        RateLimitMode::Pace => {
            env.pace_rate_limit(&text).await;
            GatewayGuard::default()
        }
        RateLimitMode::Check => env.check_rate_limit(&text).await?,
    };
    #[cfg(not(feature = "rate-limiting"))]
    let rate_guard = {
        let _ = (&env, rate_limit);
        GatewayGuard::default()
    };

    Ok(PipelineOutput {
        sql: text,
        route,
        #[cfg(feature = "wasm-plugins")]
        cached,
        #[cfg(feature = "wasm-plugins")]
        plugin_rewrite,
        rate_guard,
        rewritten_by_plugin,
        rewritten_by_rule,
        tenant_filtered,
    })
}

#[cfg(feature = "wasm-plugins")]
fn build_gateway_query_context(
    sql: &str,
    entry: AdmissionEntryPoint,
    who: RequestIdentity<'_>,
) -> QueryContext {
    let is_read_only = !ProxyServer::is_write_query(sql);
    let mut attributes = HashMap::new();
    if let Some(ip) = who.peer {
        attributes.insert("client_ip".to_string(), ip.to_string());
    }
    if !who.user.is_empty() {
        attributes.insert("user".to_string(), who.user.to_string());
    }
    if let Some(t) = who.tenant {
        attributes.insert("tenant_id".to_string(), t.0.clone());
    }
    attributes.insert("entry_point".to_string(), entry.as_str().to_string());
    let hook_context = HookContext {
        request_id: uuid::Uuid::new_v4().to_string(),
        client_id: who.peer.map(|ip| ip.to_string()),
        identity: (!who.user.is_empty()).then(|| who.user.to_string()),
        database: who.database.map(str::to_string),
        branch: None,
        attributes,
    };
    let mut tables: Vec<String> =
        crate::sql_relations::table_names(&crate::sql_relations::RELATION_PATTERN, sql)
            .map(|t| t.split_whitespace().collect::<String>())
            .collect();
    tables.sort();
    tables.dedup();
    QueryContext {
        query: sql.to_string(),
        normalized: crate::sql_text::fingerprint(sql).text,
        tables,
        is_read_only,
        hook_context,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn minimal_config() -> ProxyConfig {
        let mut cfg = ProxyConfig::default();
        cfg.add_node("127.0.0.1:5432", "primary").unwrap();
        cfg
    }

    fn minimal_session() -> Arc<ClientSession> {
        super::super::tests::make_test_session()
    }

    /// Proves that when no admission policy is configured (anomaly, plugins,
    /// rewrite rules, multi-tenancy, and rate limiting are all off), both PG
    /// wire and gateway admission bypass completely with zero heap allocation
    /// (`Cow::Borrowed` pointing to the exact input slice) and zero locks.
    #[tokio::test]
    async fn unconfigured_policies_bypass_with_zero_allocation() {
        let mut cfg = minimal_config();
        cfg.anomaly.enabled = false;
        let server = ProxyServer::new(cfg.clone()).unwrap();
        assert!(!any_policy_active(&server.state));

        let session = minimal_session();
        let sql = "SELECT id FROM items WHERE id = 1";
        let pg = admit_pg_statement(
            AdmissionEntryPoint::PgSimple,
            sql,
            &session,
            &server.state,
            &cfg,
            RateLimitMode::Check,
        )
        .await
        .expect("bypass admits");
        assert!(matches!(pg.sql, Cow::Borrowed(_)));
        assert_eq!(pg.sql.as_ptr(), sql.as_ptr());
        assert!(!pg.sql_changed());

        let sharded =
            admit_sharded_statement(sql, &session, &server.state, &cfg, RateLimitMode::Defer)
                .await
                .expect("sharded bypass admits");
        assert!(matches!(sharded.sql, Cow::Borrowed(_)));
        assert_eq!(sharded.sql.as_ptr(), sql.as_ptr());

        let policy = GatewayPolicy::default();
        assert!(!any_gateway_policy_active(&policy));
        let gw = admit_gateway_statement(
            AdmissionEntryPoint::HttpSql,
            sql,
            &policy,
            RequestIdentity {
                user: "app",
                ..Default::default()
            },
            RateLimitMode::Check,
        )
        .await
        .expect("gateway bypass admits");
        assert!(matches!(gw.sql, Cow::Borrowed(_)));
        assert_eq!(gw.sql.as_ptr(), sql.as_ptr());
    }

    /// Proves identical stage ordering (anomaly -> plugin rewrite -> query
    /// rewrite rule -> tenant row filter -> rate limit on final SQL) on both
    /// PG/sharded and gateway paths.
    #[cfg(all(
        feature = "anomaly-detection",
        feature = "wasm-plugins",
        feature = "query-rewriting",
        feature = "multi-tenancy",
        feature = "rate-limiting"
    ))]
    #[tokio::test]
    async fn canonical_stage_order_matches_across_pg_sharded_and_gateway() {
        let dir = crate::test_tmp::tempdir();
        let resp = r#"{"action":"rewrite","value":"SELECT id FROM stage_b"}"#;
        let wat = format!(
            r#"(module
                 (memory (export "memory") 1)
                 (data (i32.const 1024) "{escaped}")
                 (func (export "alloc") (param i32) (result i32) (i32.const 4096))
                 (func (export "dealloc") (param i32 i32))
                 (func (export "pre_query") (param i32 i32) (result i64)
                   (i64.or
                     (i64.shl (i64.const 1024) (i64.const 32))
                     (i64.const {len}))))"#,
            escaped = resp.replace('"', "\\\""),
            len = resp.len(),
        );
        std::fs::write(dir.path().join("10-rw.wasm"), wat::parse_str(&wat).unwrap()).unwrap();
        std::fs::write(
            dir.path().join("10-rw.json"),
            serde_json::json!({ "name": "rw", "version": "1.0.0", "hooks": ["pre_query"] })
                .to_string(),
        )
        .unwrap();

        let mut cfg = minimal_config();
        cfg.anomaly.enabled = true;
        cfg.plugins.enabled = true;
        cfg.plugins.plugin_dir = dir.path().to_string_lossy().into_owned();
        cfg.plugins.fuel_metering = false;
        cfg.query_rewrite.enabled = true;
        cfg.query_rewrite
            .rules
            .push(crate::config::RewriteRuleToml {
                match_table: Some("stage_b".into()),
                replace_table_with: Some("stage_c".into()),
                ..Default::default()
            });
        cfg.multi_tenancy.enabled = true;
        cfg.multi_tenancy.identify_by = "application_name".into();
        cfg.multi_tenancy.tenants = vec!["acme".into()];
        cfg.multi_tenancy.tenant_tables = vec!["stage_c".into()];
        cfg.multi_tenancy.tenant_column = "tenant_id".into();
        cfg.rate_limit.enabled = true;
        cfg.rate_limit.default_qps = 100;
        cfg.rate_limit.default_burst = 10;

        let server = ProxyServer::new(cfg.clone()).unwrap();
        assert!(any_policy_active(&server.state));
        let session = minimal_session();
        let mut params = HashMap::new();
        params.insert("application_name".into(), "acme".into());
        let plan = server
            .state
            .tenant_slots
            .identify(&params)
            .expect("acme plan")
            .clone();
        let _ = session.tenant.set(plan);

        let raw = "SELECT id FROM stage_a";
        let expected = "SELECT id FROM stage_c WHERE stage_c.tenant_id = 'acme'";

        let pg = admit_pg_statement(
            AdmissionEntryPoint::PgSimple,
            raw,
            &session,
            &server.state,
            &cfg,
            RateLimitMode::Check,
        )
        .await
        .expect("pg admitted");
        assert_eq!(pg.sql.as_ref(), expected);
        assert!(pg.rewritten_by_plugin);
        assert!(pg.rewritten_by_rule);
        assert!(pg.tenant_filtered);

        let sharded =
            admit_sharded_statement(raw, &session, &server.state, &cfg, RateLimitMode::Defer)
                .await
                .expect("sharded admitted");
        assert_eq!(sharded.sql.as_ref(), expected);

        let mut gw_policy = server.gateway_policy();
        if let Some(tm) = server.state.tenant_manager.as_ref() {
            gw_policy = gw_policy.with_tenancy(tm.clone(), "X-Helios-Tenant".into());
        }
        assert!(any_gateway_policy_active(&gw_policy));
        let tenant = crate::gateway_policy::GatewayTenant("acme".into());
        let gw = admit_gateway_statement(
            AdmissionEntryPoint::HttpSql,
            raw,
            &gw_policy,
            RequestIdentity {
                user: "app",
                tenant: Some(&tenant),
                ..Default::default()
            },
            RateLimitMode::Check,
        )
        .await
        .expect("gateway admitted");
        assert_eq!(gw.sql.as_ref(), expected);
    }
}
