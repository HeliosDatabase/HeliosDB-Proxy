//! Open Agent Data Standards (OADS) hooks.
//!
//! Strictly additive, default-off (`#[cfg(feature = "oads")]`), `#![forbid(unsafe_code)]`,
//! and no-extra-dependency seam layer (built over existing crate dependencies)
//! allowing standalone OADS binaries
//! (such as `spectx-proxy` and `trusttags-proxy`) and future Wave 2/3 modules
//! to attach to HeliosProxy's PostgreSQL Simple/Extended wire paths, outbound
//! `DataRow` stream, startup auth, HTTP `/sql` gateway, MCP server, traffic
//! mirror, shadow executor, and upgrade orchestrator.

pub mod engines;
pub mod session;
pub mod wire;

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use serde_json::Value;

pub use session::{
    maybe_handle_oads_guc, OadsGucOutcome, OadsProtocol, OadsRequestContext, OadsSessionAttributes,
    OadsSessionState, OadsSessionStore, OadsStartupContext,
};
pub use wire::{
    encode_data_row, parse_command_complete_tag, parse_data_row, parse_row_description,
    OadsColumnDef, OadsColumnMeta, OadsRefusal, OadsSyntheticResult,
};

/// Boxed `Send` future returned by async OADS hook methods (no extra crate deps).
pub type OadsFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Extract referenced relation names from SQL using HeliosProxy's quote-aware scanner.
pub fn extract_referenced_tables(sql: &str) -> Vec<String> {
    let stripped = crate::sql_lex::strip_comments(sql);
    let mut out: Vec<String> = Vec::new();
    for raw in crate::sql_relations::table_names(&crate::sql_relations::RELATION_PATTERN, &stripped)
    {
        let normalized = raw.trim().to_string();
        if !normalized.is_empty() && !out.iter().any(|t| t.eq_ignore_ascii_case(&normalized)) {
            out.push(normalized);
        }
    }
    out
}

/// Decision returned by [`OadsQueryHook::pre_query`].
#[derive(Debug, Clone)]
pub enum OadsPreQueryAction {
    Forward,
    Rewrite(String),
    Reply(OadsSyntheticResult),
    Refuse(OadsRefusal),
    RouteBranch(String),
}

/// Outcome summary passed to [`OadsQueryHook::post_query`] and [`OadsRegistry::finish_query_pipeline`].
#[derive(Debug, Clone)]
pub struct OadsQueryOutcome {
    pub sql: String,
    pub tables: Vec<String>,
    pub command_tag: String,
    pub rows: u64,
    pub elapsed_us: u64,
    pub lsn: u64,
    pub error: Option<String>,
}

/// Decision returned by [`OadsResponseHook::on_data_row`].
#[derive(Debug, Clone)]
pub enum OadsRowAction {
    Keep,
    Transform(Vec<Option<Vec<u8>>>),
    Drop,
}

/// Summary delivered to [`OadsResponseHook::on_response_complete`].
#[derive(Debug, Clone)]
pub struct OadsResponseSummary {
    pub tables: Vec<String>,
    pub command_tag: String,
    pub row_count: u64,
    pub had_error: bool,
    pub elapsed_us: u64,
}

/// MCP tool descriptor exposed by [`OadsMcpHook::extra_tools`].
#[derive(Debug, Clone)]
pub struct OadsMcpToolDef {
    pub name: String,
    pub description: String,
    pub input_schema: Value,
}

/// Successful output returned by [`OadsMcpHook::call_tool`].
#[derive(Debug, Clone)]
pub struct OadsMcpToolResult {
    pub text: String,
    pub structured_content: Option<Value>,
    pub extra_headers: Vec<(String, String)>,
}

/// Startup decision returned by [`OadsAuthLeaseHook::on_startup`].
#[derive(Debug, Clone)]
pub enum OadsStartupAction {
    Allow(OadsSessionAttributes),
    Deny(OadsRefusal),
}

/// Semantic cache hit returned by [`OadsSemCacheHook::lookup`].
#[derive(Debug, Clone)]
pub struct OadsSemCacheHit {
    pub result: OadsSyntheticResult,
    pub similarity: f32,
    pub cache_key: String,
}

/// Sandbox policy descriptor returned by [`OadsAgentWasmHook::policy_for`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OadsWasmPolicy {
    pub max_fuel: u64,
    pub max_memory_bytes: usize,
    pub allow_taint_clear: bool,
    pub allowed_capabilities: Vec<String>,
}

impl Default for OadsWasmPolicy {
    fn default() -> Self {
        Self {
            max_fuel: 1_000_000,
            max_memory_bytes: 16 * 1024 * 1024,
            allow_taint_clear: false,
            allowed_capabilities: Vec::new(),
        }
    }
}

/// Cost reservation minted by [`OadsBudgetHook::check_budget`].
#[derive(Debug, Clone)]
pub struct OadsBudgetReservation {
    pub id: String,
    pub estimated_cost: u64,
    pub remaining_budget: u64,
    pub extra_headers: Vec<(String, String)>,
}

/// Distributed trace span started by [`OadsCausalTraceHook::on_span_start`].
#[derive(Debug, Clone)]
pub struct OadsTraceSpan {
    pub trace_id: String,
    pub span_id: String,
    pub parent_span_id: Option<String>,
}

/// Parity event emitted by `shadow_execute_with_oads` (`ShadowCut`).
#[derive(Debug, Clone)]
pub struct OadsShadowParityEvent {
    pub sql: String,
    pub both_succeeded: bool,
    pub row_count_match: bool,
    pub row_hash_match: bool,
    pub primary_elapsed_us: u64,
    pub shadow_elapsed_us: u64,
    pub budget_exceeded: bool,
    pub primary_error: Option<String>,
    pub shadow_error: Option<String>,
}

/// Replication/mesh event emitted by the background mirror worker (`MeshSync`).
#[derive(Debug, Clone)]
pub struct OadsMeshEvent {
    pub target: String,
    pub sql: String,
    pub applied: bool,
    pub error: Option<String>,
}

/// Per-query execution state carried between `run_pre_query_pipeline` and `finish_query_pipeline`.
#[derive(Debug, Clone, Default)]
pub struct OadsQueryExecutionState {
    pub budget: Option<OadsBudgetReservation>,
    pub span: Option<OadsTraceSpan>,
    pub extra_headers: Vec<(String, String)>,
    pub effective_sql: String,
    pub tables: Vec<String>,
}

// ── Statement, response, MCP and HTTP hooks ─────────────────────────────────

/// Query lifecycle hook (`SpecTX`, `TrustTags`, policy gates, rewriters).
pub trait OadsQueryHook: Send + Sync + 'static {
    fn pre_query<'a>(
        &'a self,
        ctx: &'a OadsRequestContext,
        sql: &'a str,
    ) -> OadsFuture<'a, OadsPreQueryAction>;

    fn post_query<'a>(
        &'a self,
        _ctx: &'a OadsRequestContext,
        _outcome: &'a OadsQueryOutcome,
    ) -> OadsFuture<'a, ()> {
        Box::pin(async {})
    }
}

/// Outbound response/row hook (`TrustTags` read tainting, `GhostBranch` masking).
pub trait OadsResponseHook: Send + Sync + 'static {
    fn on_data_row(
        &self,
        ctx: &OadsRequestContext,
        tables: &[String],
        columns: &[OadsColumnMeta],
        row: &[Option<Vec<u8>>],
    ) -> OadsRowAction;

    fn on_response_complete(&self, _ctx: &OadsRequestContext, _summary: &OadsResponseSummary) {}
}

/// MCP gateway extension hook (`spectx/*`, `trusttags_*`, custom tool gating).
pub trait OadsMcpHook: Send + Sync + 'static {
    fn extra_tools(&self) -> Vec<OadsMcpToolDef> {
        Vec::new()
    }

    fn before_tool_call<'a>(
        &'a self,
        _ctx: &'a OadsRequestContext,
        _tool_name: &'a str,
        _args: &'a Value,
    ) -> OadsFuture<'a, Result<(), OadsRefusal>> {
        Box::pin(async { Ok(()) })
    }

    fn call_tool<'a>(
        &'a self,
        _ctx: &'a OadsRequestContext,
        _tool_name: &'a str,
        _args: &'a Value,
    ) -> OadsFuture<'a, Option<Result<OadsMcpToolResult, OadsRefusal>>> {
        Box::pin(async { None })
    }

    fn after_tool_call(
        &self,
        _ctx: &OadsRequestContext,
        _tool_name: &str,
        _ok: bool,
    ) -> Vec<(String, String)> {
        Vec::new()
    }
}

/// Custom HTTP control-plane response returned by [`OadsHttpHook::handle_custom_route`].
#[derive(Debug, Clone)]
pub struct OadsHttpRouteResponse {
    pub status: u16,
    pub body: Value,
    pub extra_headers: Vec<(String, String)>,
}

impl OadsHttpRouteResponse {
    /// Construct a JSON response with the given HTTP status code.
    pub fn json(status: u16, body: Value) -> Self {
        Self {
            status,
            body,
            extra_headers: Vec::new(),
        }
    }

    /// Attach an HTTP response header (CR/LF stripped by the gateway writer).
    pub fn with_header(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.extra_headers.push((key.into(), value.into()));
        self
    }
}

/// HTTP gateway header and request hook.
pub trait OadsHttpHook: Send + Sync + 'static {
    fn before_request<'a>(
        &'a self,
        _ctx: &'a OadsRequestContext,
    ) -> OadsFuture<'a, Result<Vec<(String, String)>, OadsRefusal>> {
        Box::pin(async { Ok(Vec::new()) })
    }

    fn after_response(&self, _ctx: &OadsRequestContext, _status: u16) -> Vec<(String, String)> {
        Vec::new()
    }

    /// Optionally handle a custom HTTP route outside `GET /health` and `POST /sql`
    /// (such as `/v1/oads/standards` and `/v1/<standard>/*`).
    fn handle_custom_route<'a>(
        &'a self,
        _ctx: &'a OadsRequestContext,
        _method: &'a str,
        _path: &'a str,
        _body: &'a [u8],
    ) -> OadsFuture<'a, Option<OadsHttpRouteResponse>> {
        Box::pin(async { None })
    }
}

// ── Login, cache, rewrite and sandbox hooks ─────────────────────────────────

/// Startup authentication and lease verification hook (`DataLease` `dl1.*`).
pub trait OadsAuthLeaseHook: Send + Sync + 'static {
    fn on_startup<'a>(
        &'a self,
        _startup: &'a OadsStartupContext,
    ) -> OadsFuture<'a, OadsStartupAction> {
        Box::pin(async { OadsStartupAction::Allow(OadsSessionAttributes::default()) })
    }

    fn check_lease(&self, _ctx: &OadsRequestContext) -> Result<(), Box<OadsRefusal>> {
        Ok(())
    }
}

/// Semantic query cache hook (`SemCacheWire`).
pub trait OadsSemCacheHook: Send + Sync + 'static {
    fn lookup<'a>(
        &'a self,
        _ctx: &'a OadsRequestContext,
        _sql: &'a str,
    ) -> OadsFuture<'a, Option<OadsSemCacheHit>> {
        Box::pin(async { None })
    }

    fn store<'a>(
        &'a self,
        _ctx: &'a OadsRequestContext,
        _sql: &'a str,
        _tables: &'a [String],
        _result: &'a OadsSyntheticResult,
    ) -> OadsFuture<'a, ()> {
        Box::pin(async {})
    }

    fn invalidate_tables(&self, _tables: &[String]) {}
}

/// Schema-contract query rewrite hook (`ContractSQL`).
pub trait OadsContractRewriteHook: Send + Sync + 'static {
    fn rewrite_for_contract<'a>(
        &'a self,
        _ctx: &'a OadsRequestContext,
        _sql: &'a str,
        _schema_version: Option<&'a str>,
    ) -> OadsFuture<'a, Result<Option<String>, OadsRefusal>> {
        Box::pin(async { Ok(None) })
    }
}

/// Sandbox policy hook for WASM execution (`AgentWasm`).
pub trait OadsAgentWasmHook: Send + Sync + 'static {
    fn policy_for(&self, _ctx: &OadsRequestContext, _plugin_name: &str) -> OadsWasmPolicy {
        OadsWasmPolicy::default()
    }
}

// ── Budget, trace, shadow and mesh hooks ────────────────────────────────────

/// Cost-budget and AP2 HTTP `402` enforcement hook (`BudgetSQL`).
pub trait OadsBudgetHook: Send + Sync + 'static {
    fn check_budget<'a>(
        &'a self,
        _ctx: &'a OadsRequestContext,
        _sql: &'a str,
        estimated_cost: u64,
    ) -> OadsFuture<'a, Result<OadsBudgetReservation, OadsRefusal>> {
        Box::pin(async move {
            Ok(OadsBudgetReservation {
                id: String::new(),
                estimated_cost,
                remaining_budget: u64::MAX,
                extra_headers: Vec::new(),
            })
        })
    }

    fn settle_budget<'a>(
        &'a self,
        _ctx: &'a OadsRequestContext,
        _reservation: OadsBudgetReservation,
        _actual_rows: u64,
        _elapsed_us: u64,
    ) -> OadsFuture<'a, Vec<(String, String)>> {
        Box::pin(async { Vec::new() })
    }
}

/// Causal trace propagation hook (`CausalTrace`).
pub trait OadsCausalTraceHook: Send + Sync + 'static {
    fn on_span_start(&self, ctx: &OadsRequestContext, sql: &str) -> OadsTraceSpan;

    fn on_span_end(
        &self,
        _ctx: &OadsRequestContext,
        _span: OadsTraceSpan,
        _lsn: u64,
        _rows: u64,
        _error: Option<&str>,
    ) -> Vec<(String, String)> {
        Vec::new()
    }
}

/// Shadow-execution parity and upgrade cutover gate hook (`ShadowCut`).
pub trait OadsShadowCutHook: Send + Sync + 'static {
    fn on_shadow_parity(&self, _event: &OadsShadowParityEvent) {}

    fn approve_cutover(
        &self,
        _job_id: uuid::Uuid,
        _from_addr: &str,
        _to_addr: &str,
        _validated_rows: u64,
    ) -> Result<(), Box<OadsRefusal>> {
        Ok(())
    }
}

/// Cross-cluster replication mesh and semantic rewrite hook (`MeshSync` / `SemanticSQL`).
pub trait OadsMeshSemanticHook: Send + Sync + 'static {
    fn on_mesh_event(&self, _event: &OadsMeshEvent) {}

    fn rewrite_semantic<'a>(
        &'a self,
        _ctx: &'a OadsRequestContext,
        _sql: &'a str,
    ) -> OadsFuture<'a, Result<Option<String>, OadsRefusal>> {
        Box::pin(async { Ok(None) })
    }
}

// ── Registry & Builder ───────────────────────────────────────────────────────

/// Immutable registry of OADS hooks attached to a [`crate::server::ProxyServer`].
pub struct OadsRegistry {
    query_hooks: Vec<Arc<dyn OadsQueryHook>>,
    response_hooks: Vec<Arc<dyn OadsResponseHook>>,
    mcp_hooks: Vec<Arc<dyn OadsMcpHook>>,
    http_hooks: Vec<Arc<dyn OadsHttpHook>>,
    auth_lease_hooks: Vec<Arc<dyn OadsAuthLeaseHook>>,
    sem_cache_hook: Option<Arc<dyn OadsSemCacheHook>>,
    contract_hooks: Vec<Arc<dyn OadsContractRewriteHook>>,
    agent_wasm_hook: Option<Arc<dyn OadsAgentWasmHook>>,
    budget_hook: Option<Arc<dyn OadsBudgetHook>>,
    causal_trace_hook: Option<Arc<dyn OadsCausalTraceHook>>,
    shadow_cut_hook: Option<Arc<dyn OadsShadowCutHook>>,
    mesh_semantic_hook: Option<Arc<dyn OadsMeshSemanticHook>>,
    sessions: Arc<OadsSessionStore>,
    has_query_pipeline: bool,
    has_response_hooks: bool,
    has_mcp_hooks: bool,
    has_http_hooks: bool,
    has_startup_hooks: bool,
}

impl OadsRegistry {
    /// Start constructing a new [`OadsRegistry`].
    pub fn builder() -> OadsRegistryBuilder {
        OadsRegistryBuilder::new()
    }

    /// Return the bounded session store shared across HTTP `/sql` and MCP requests.
    pub fn sessions(&self) -> &Arc<OadsSessionStore> {
        &self.sessions
    }

    /// Whether any pre-query pipeline hook is registered.
    #[inline]
    pub fn has_query_pipeline(&self) -> bool {
        self.has_query_pipeline
    }

    /// Whether any outbound `DataRow` response hook is registered.
    #[inline]
    pub fn has_response_hooks(&self) -> bool {
        self.has_response_hooks
    }

    /// Whether any MCP extension hook is registered.
    #[inline]
    pub fn has_mcp_hooks(&self) -> bool {
        self.has_mcp_hooks
    }

    /// Whether any HTTP gateway hook is registered.
    #[inline]
    pub fn has_http_hooks(&self) -> bool {
        self.has_http_hooks
    }

    /// Whether any startup auth/lease hook is registered.
    #[inline]
    pub fn has_startup_hooks(&self) -> bool {
        self.has_startup_hooks
    }

    /// Whether an `OadsAgentWasmHook` policy provider is registered.
    #[inline]
    pub fn agent_wasm_policy(&self, ctx: &OadsRequestContext, plugin_name: &str) -> OadsWasmPolicy {
        self.agent_wasm_hook
            .as_ref()
            .map(|h| h.policy_for(ctx, plugin_name))
            .unwrap_or_default()
    }

    /// Collect all extra MCP tools exposed by registered [`OadsMcpHook`]s.
    pub fn extra_mcp_tools(&self) -> Vec<OadsMcpToolDef> {
        let mut out = Vec::new();
        for h in &self.mcp_hooks {
            out.extend(h.extra_tools());
        }
        out
    }

    /// Run startup auth/lease hooks in registration order and merge returned attributes.
    pub async fn run_startup(&self, startup: &OadsStartupContext) -> OadsStartupAction {
        let mut merged = OadsSessionAttributes::default();
        for hook in &self.auth_lease_hooks {
            match hook.on_startup(startup).await {
                OadsStartupAction::Deny(refusal) => return OadsStartupAction::Deny(refusal),
                OadsStartupAction::Allow(attrs) => {
                    if attrs.user.is_some() {
                        merged.user = attrs.user;
                    }
                    if attrs.database.is_some() {
                        merged.database = attrs.database;
                    }
                    merged.initial_taint_mask |= attrs.initial_taint_mask;
                    if attrs.schema_version.is_some() {
                        merged.schema_version = attrs.schema_version;
                    }
                    if attrs.lease_id.is_some() {
                        merged.lease_id = attrs.lease_id;
                    }
                    if attrs.lease_expires_at_unix > 0 {
                        merged.lease_expires_at_unix = attrs.lease_expires_at_unix;
                    }
                    if attrs.traceparent.is_some() {
                        merged.traceparent = attrs.traceparent;
                    }
                    if attrs.actor_role.is_some() {
                        merged.actor_role = attrs.actor_role;
                    }
                    if attrs.model_id.is_some() {
                        merged.model_id = attrs.model_id;
                    }
                    merged.attributes.extend(attrs.attributes);
                }
            }
        }
        OadsStartupAction::Allow(merged)
    }

    /// Run HTTP `before_request` hooks and collect outbound headers.
    pub fn run_http_before_request<'a>(
        &'a self,
        ctx: &'a OadsRequestContext,
    ) -> OadsFuture<'a, Result<Vec<(String, String)>, OadsRefusal>> {
        Box::pin(async move {
            let mut headers = Vec::new();
            for h in &self.http_hooks {
                headers.extend(h.before_request(ctx).await?);
            }
            Ok(headers)
        })
    }

    /// Run HTTP `after_response` hooks and collect outbound headers.
    pub fn run_http_after_response(
        &self,
        ctx: &OadsRequestContext,
        status: u16,
    ) -> Vec<(String, String)> {
        let mut headers = Vec::new();
        for h in &self.http_hooks {
            headers.extend(h.after_response(ctx, status));
        }
        headers
    }

    /// Dispatch a custom HTTP route to the first [`OadsHttpHook`] that handles it.
    pub async fn handle_http_custom_route(
        &self,
        ctx: &OadsRequestContext,
        method: &str,
        path: &str,
        body: &[u8],
    ) -> Option<OadsHttpRouteResponse> {
        for h in &self.http_hooks {
            if let Some(resp) = h.handle_custom_route(ctx, method, path, body).await {
                return Some(resp);
            }
        }
        None
    }

    /// Run MCP `before_tool_call` gates across all registered hooks.
    pub fn run_mcp_before_tool_call<'a>(
        &'a self,
        ctx: &'a OadsRequestContext,
        tool_name: &'a str,
        args: &'a Value,
    ) -> OadsFuture<'a, Result<(), OadsRefusal>> {
        Box::pin(async move {
            for h in &self.mcp_hooks {
                h.before_tool_call(ctx, tool_name, args).await?;
            }
            Ok(())
        })
    }

    /// Dispatch a custom MCP tool call to the first [`OadsMcpHook`] that handles it.
    pub async fn call_mcp_tool(
        &self,
        ctx: &OadsRequestContext,
        tool_name: &str,
        args: &Value,
    ) -> Option<Result<OadsMcpToolResult, OadsRefusal>> {
        for h in &self.mcp_hooks {
            if let Some(res) = h.call_tool(ctx, tool_name, args).await {
                return Some(res);
            }
        }
        None
    }

    /// Run MCP `after_tool_call` hooks and collect outbound headers.
    pub fn run_mcp_after_tool_call(
        &self,
        ctx: &OadsRequestContext,
        tool_name: &str,
        ok: bool,
    ) -> Vec<(String, String)> {
        let mut headers = Vec::new();
        for h in &self.mcp_hooks {
            headers.extend(h.after_tool_call(ctx, tool_name, ok));
        }
        headers
    }

    /// Run the full composed pre-query pipeline:
    /// lease check -> trace start -> budget check -> contract rewrite ->
    /// semantic rewrite -> semcache lookup -> query hooks.
    pub async fn run_pre_query_pipeline(
        &self,
        ctx: &OadsRequestContext,
        sql: &str,
    ) -> (OadsPreQueryAction, OadsQueryExecutionState) {
        let mut exec = OadsQueryExecutionState {
            effective_sql: sql.to_string(),
            tables: extract_referenced_tables(sql),
            ..OadsQueryExecutionState::default()
        };

        // 1. Mid-session lease checks
        for hook in &self.auth_lease_hooks {
            if let Err(refusal) = hook.check_lease(ctx) {
                return (OadsPreQueryAction::Refuse(*refusal), exec);
            }
        }

        // 2. Causal trace span start
        if let Some(trace_hook) = &self.causal_trace_hook {
            let span = trace_hook.on_span_start(ctx, &exec.effective_sql);
            exec.extra_headers
                .push(("X-Causal-Trace-Id".to_string(), span.trace_id.clone()));
            exec.extra_headers
                .push(("X-Causal-Span-Id".to_string(), span.span_id.clone()));
            exec.span = Some(span);
        }

        // 3. Budget reservation (cheap heuristic cost from SQL length / table count)
        if let Some(budget_hook) = &self.budget_hook {
            let est_cost = (exec.effective_sql.len() as u64 / 32)
                .saturating_add(exec.tables.len() as u64)
                .max(1);
            match budget_hook
                .check_budget(ctx, &exec.effective_sql, est_cost)
                .await
            {
                Ok(resv) => {
                    exec.extra_headers.extend(resv.extra_headers.clone());
                    exec.budget = Some(resv);
                }
                Err(refusal) => return (OadsPreQueryAction::Refuse(refusal), exec),
            }
        }

        let mut rewritten = false;

        // 4. ContractSQL schema-version rewrites
        if !self.contract_hooks.is_empty() {
            let version = ctx.session.schema_version.read().clone();
            for hook in &self.contract_hooks {
                match hook
                    .rewrite_for_contract(ctx, &exec.effective_sql, version.as_deref())
                    .await
                {
                    Ok(Some(new_sql)) => {
                        exec.effective_sql = new_sql;
                        exec.tables = extract_referenced_tables(&exec.effective_sql);
                        rewritten = true;
                    }
                    Ok(None) => {}
                    Err(refusal) => return (OadsPreQueryAction::Refuse(refusal), exec),
                }
            }
        }

        // 5. SemanticSQL rewrite
        if let Some(mesh_hook) = &self.mesh_semantic_hook {
            match mesh_hook.rewrite_semantic(ctx, &exec.effective_sql).await {
                Ok(Some(new_sql)) => {
                    exec.effective_sql = new_sql;
                    exec.tables = extract_referenced_tables(&exec.effective_sql);
                    rewritten = true;
                }
                Ok(None) => {}
                Err(refusal) => return (OadsPreQueryAction::Refuse(refusal), exec),
            }
        }

        // 6. Query hooks (SpecTX, TrustTags, etc.) run BEFORE semcache so writes/taint always gate
        let mut branch_route = None;
        for hook in &self.query_hooks {
            match hook.pre_query(ctx, &exec.effective_sql).await {
                OadsPreQueryAction::Forward => {}
                OadsPreQueryAction::Rewrite(new_sql) => {
                    exec.effective_sql = new_sql;
                    exec.tables = extract_referenced_tables(&exec.effective_sql);
                    rewritten = true;
                }
                OadsPreQueryAction::Reply(mut synth) => {
                    synth.extra_headers.extend(exec.extra_headers.clone());
                    return (OadsPreQueryAction::Reply(synth), exec);
                }
                OadsPreQueryAction::Refuse(mut refusal) => {
                    refusal.extra_headers.extend(exec.extra_headers.clone());
                    return (OadsPreQueryAction::Refuse(refusal), exec);
                }
                OadsPreQueryAction::RouteBranch(branch) => {
                    branch_route = Some(branch);
                }
            }
        }

        // 7. SemCacheWire lookup (read-only statements; skipped when routed to a branch)
        if branch_route.is_none() {
            if let Some(cache_hook) = &self.sem_cache_hook {
                if let Some(hit) = cache_hook.lookup(ctx, &exec.effective_sql).await {
                    let mut synth = hit.result;
                    synth.extra_headers.extend(exec.extra_headers.clone());
                    synth
                        .extra_headers
                        .push(("X-OADS-SemCache".to_string(), "HIT".to_string()));
                    synth.extra_headers.push((
                        "X-OADS-SemCache-Similarity".to_string(),
                        format!("{:.4}", hit.similarity),
                    ));
                    synth
                        .extra_headers
                        .push(("X-OADS-SemCache-Key".to_string(), hit.cache_key));
                    return (OadsPreQueryAction::Reply(synth), exec);
                }
                exec.extra_headers
                    .push(("X-OADS-SemCache".to_string(), "MISS".to_string()));
            }
        }

        if let Some(branch) = branch_route {
            return (OadsPreQueryAction::RouteBranch(branch), exec);
        }

        if rewritten {
            (
                OadsPreQueryAction::Rewrite(exec.effective_sql.clone()),
                exec,
            )
        } else {
            (OadsPreQueryAction::Forward, exec)
        }
    }

    /// Run outbound `DataRow` hooks in registration order (supports read taint, transform, drop).
    pub fn run_data_row_pipeline(
        &self,
        ctx: &OadsRequestContext,
        tables: &[String],
        columns: &[OadsColumnMeta],
        row: &[Option<Vec<u8>>],
    ) -> OadsRowAction {
        let mut owned: Option<Vec<Option<Vec<u8>>>> = None;
        for hook in &self.response_hooks {
            let view = owned.as_deref().unwrap_or(row);
            match hook.on_data_row(ctx, tables, columns, view) {
                OadsRowAction::Keep => {}
                OadsRowAction::Transform(next) => owned = Some(next),
                OadsRowAction::Drop => return OadsRowAction::Drop,
            }
        }
        match owned {
            Some(fields) => OadsRowAction::Transform(fields),
            None => OadsRowAction::Keep,
        }
    }

    /// Deliver response completion notification to all [`OadsResponseHook`]s.
    pub fn notify_response_complete(
        &self,
        ctx: &OadsRequestContext,
        summary: &OadsResponseSummary,
    ) {
        for hook in &self.response_hooks {
            hook.on_response_complete(ctx, summary);
        }
    }

    /// Finish the query pipeline (settle budget, close trace span, notify `post_query`).
    pub async fn finish_query_pipeline(
        &self,
        ctx: &OadsRequestContext,
        exec: OadsQueryExecutionState,
        outcome: &OadsQueryOutcome,
    ) -> Vec<(String, String)> {
        let mut headers = exec.extra_headers;
        if let (Some(budget_hook), Some(resv)) = (&self.budget_hook, exec.budget) {
            headers.extend(
                budget_hook
                    .settle_budget(ctx, resv, outcome.rows, outcome.elapsed_us)
                    .await,
            );
        }
        if let (Some(trace_hook), Some(span)) = (&self.causal_trace_hook, exec.span) {
            headers.extend(trace_hook.on_span_end(
                ctx,
                span,
                outcome.lsn,
                outcome.rows,
                outcome.error.as_deref(),
            ));
        }
        for hook in &self.query_hooks {
            hook.post_query(ctx, outcome).await;
        }
        headers
    }

    /// Notify the semantic cache hook that writes touched `tables`.
    pub fn invalidate_sem_cache_tables(&self, tables: &[String]) {
        if let Some(cache) = &self.sem_cache_hook {
            cache.invalidate_tables(tables);
        }
    }

    /// Store a cacheable result in the semantic cache hook (if registered).
    pub async fn store_sem_cache(
        &self,
        ctx: &OadsRequestContext,
        sql: &str,
        tables: &[String],
        result: &OadsSyntheticResult,
    ) {
        if let Some(cache) = &self.sem_cache_hook {
            cache.store(ctx, sql, tables, result).await;
        }
    }

    /// Emit a `ShadowCut` parity event (if a hook is registered).
    pub fn notify_shadow_parity(&self, event: &OadsShadowParityEvent) {
        if let Some(hook) = &self.shadow_cut_hook {
            hook.on_shadow_parity(event);
        }
    }

    /// Ask the `ShadowCut` hook to approve or reject an upgrade cutover.
    pub fn approve_cutover(
        &self,
        job_id: uuid::Uuid,
        from_addr: &str,
        to_addr: &str,
        validated_rows: u64,
    ) -> Result<(), Box<OadsRefusal>> {
        match &self.shadow_cut_hook {
            Some(hook) => hook.approve_cutover(job_id, from_addr, to_addr, validated_rows),
            None => Ok(()),
        }
    }

    /// Emit a `MeshSync` event from the background traffic mirror worker.
    pub fn notify_mesh_event(&self, event: &OadsMeshEvent) {
        if let Some(hook) = &self.mesh_semantic_hook {
            hook.on_mesh_event(event);
        }
    }
}

/// Builder for [`OadsRegistry`].
#[derive(Default)]
pub struct OadsRegistryBuilder {
    query_hooks: Vec<Arc<dyn OadsQueryHook>>,
    response_hooks: Vec<Arc<dyn OadsResponseHook>>,
    mcp_hooks: Vec<Arc<dyn OadsMcpHook>>,
    http_hooks: Vec<Arc<dyn OadsHttpHook>>,
    auth_lease_hooks: Vec<Arc<dyn OadsAuthLeaseHook>>,
    sem_cache_hook: Option<Arc<dyn OadsSemCacheHook>>,
    contract_hooks: Vec<Arc<dyn OadsContractRewriteHook>>,
    agent_wasm_hook: Option<Arc<dyn OadsAgentWasmHook>>,
    budget_hook: Option<Arc<dyn OadsBudgetHook>>,
    causal_trace_hook: Option<Arc<dyn OadsCausalTraceHook>>,
    shadow_cut_hook: Option<Arc<dyn OadsShadowCutHook>>,
    mesh_semantic_hook: Option<Arc<dyn OadsMeshSemanticHook>>,
    max_sessions: usize,
}

impl OadsRegistryBuilder {
    pub fn new() -> Self {
        Self {
            max_sessions: 4096,
            ..Self::default()
        }
    }

    pub fn with_max_sessions(mut self, max_sessions: usize) -> Self {
        self.max_sessions = max_sessions.max(16);
        self
    }

    pub fn with_query_hook(mut self, hook: Arc<dyn OadsQueryHook>) -> Self {
        self.query_hooks.push(hook);
        self
    }

    pub fn with_response_hook(mut self, hook: Arc<dyn OadsResponseHook>) -> Self {
        self.response_hooks.push(hook);
        self
    }

    pub fn with_mcp_hook(mut self, hook: Arc<dyn OadsMcpHook>) -> Self {
        self.mcp_hooks.push(hook);
        self
    }

    pub fn with_http_hook(mut self, hook: Arc<dyn OadsHttpHook>) -> Self {
        self.http_hooks.push(hook);
        self
    }

    pub fn with_auth_lease_hook(mut self, hook: Arc<dyn OadsAuthLeaseHook>) -> Self {
        self.auth_lease_hooks.push(hook);
        self
    }

    pub fn with_sem_cache_hook(mut self, hook: Arc<dyn OadsSemCacheHook>) -> Self {
        self.sem_cache_hook = Some(hook);
        self
    }

    pub fn with_contract_rewrite_hook(mut self, hook: Arc<dyn OadsContractRewriteHook>) -> Self {
        self.contract_hooks.push(hook);
        self
    }

    pub fn with_agent_wasm_hook(mut self, hook: Arc<dyn OadsAgentWasmHook>) -> Self {
        self.agent_wasm_hook = Some(hook);
        self
    }

    pub fn with_budget_hook(mut self, hook: Arc<dyn OadsBudgetHook>) -> Self {
        self.budget_hook = Some(hook);
        self
    }

    pub fn with_causal_trace_hook(mut self, hook: Arc<dyn OadsCausalTraceHook>) -> Self {
        self.causal_trace_hook = Some(hook);
        self
    }

    pub fn with_shadow_cut_hook(mut self, hook: Arc<dyn OadsShadowCutHook>) -> Self {
        self.shadow_cut_hook = Some(hook);
        self
    }

    pub fn with_mesh_semantic_hook(mut self, hook: Arc<dyn OadsMeshSemanticHook>) -> Self {
        self.mesh_semantic_hook = Some(hook);
        self
    }

    /// Attach the built-in opt-in conformance bundle covering all 9 Proxy OADS
    /// standards (`OADS-001`, `003`, `009`, `011`, `012`, `013`, `016`, `017`, `020`)
    /// plus `GET /v1/oads/standards`.
    pub fn with_builtin_conformance_bundle(self, signing_secret: impl Into<Vec<u8>>) -> Self {
        let bundle = engines::OadsConformanceBundle::new(signing_secret);
        bundle.register_into(self)
    }

    pub fn build(self) -> Arc<OadsRegistry> {
        let has_query_pipeline = !self.query_hooks.is_empty()
            || !self.auth_lease_hooks.is_empty()
            || self.sem_cache_hook.is_some()
            || !self.contract_hooks.is_empty()
            || self.budget_hook.is_some()
            || self.causal_trace_hook.is_some()
            || self.mesh_semantic_hook.is_some();
        let has_response_hooks = !self.response_hooks.is_empty();
        let has_mcp_hooks = !self.mcp_hooks.is_empty();
        let has_http_hooks = !self.http_hooks.is_empty();
        let has_startup_hooks = !self.auth_lease_hooks.is_empty();

        Arc::new(OadsRegistry {
            query_hooks: self.query_hooks,
            response_hooks: self.response_hooks,
            mcp_hooks: self.mcp_hooks,
            http_hooks: self.http_hooks,
            auth_lease_hooks: self.auth_lease_hooks,
            sem_cache_hook: self.sem_cache_hook,
            contract_hooks: self.contract_hooks,
            agent_wasm_hook: self.agent_wasm_hook,
            budget_hook: self.budget_hook,
            causal_trace_hook: self.causal_trace_hook,
            shadow_cut_hook: self.shadow_cut_hook,
            mesh_semantic_hook: self.mesh_semantic_hook,
            sessions: Arc::new(OadsSessionStore::new(self.max_sessions)),
            has_query_pipeline,
            has_response_hooks,
            has_mcp_hooks,
            has_http_hooks,
            has_startup_hooks,
        })
    }
}
