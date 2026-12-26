//! MCP (Model Context Protocol) agent gateway.
//!
//! When `[mcp] enabled = true`, the proxy exposes a native MCP server so AI
//! agents call structured, policy-gated tools (`query`, `list_tables`,
//! `explain`) instead of opening raw SQL connections. This is the AI-data-
//! plane differentiator: every tool call goes through one auditable surface
//! and a read-only-by-default guardrail, and runs over the proxy's backend
//! PG-wire client so it is backend-agnostic (PostgreSQL or HeliosDB-Nano).
//!
//! Transport: JSON-RPC 2.0 over HTTP POST (the simplest MCP transport; an
//! SSE/Streamable-HTTP upgrade is a follow-on). Methods implemented:
//! `initialize`, `notifications/initialized`, `ping`, `tools/list`,
//! `tools/call`.

use std::borrow::Cow;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use serde_json::{json, Value};
use sha2::{Digest, Sha256};
#[cfg(test)]
use tokio::io::AsyncWriteExt;
use tokio::io::BufReader;
#[cfg(test)]
use tokio::net::TcpListener;

use crate::agent_contract::{self, AgentContract};
use crate::backend::client::{BoundedQueryResult, QueryResult};
use crate::backend::types::TextValue;
use crate::backend::BackendConfig;
use crate::config::{McpConfig, MCP_DEFAULT_PRINCIPAL};
use crate::gateway_policy::{GatewayPolicy, RequestIdentity};
use crate::http_gateway::ResponseWriter;
use crate::{ProxyError, Result};

const MCP_PROTOCOL_VERSION: &str = "2024-11-05";

/// The backend side of one MCP connection: its pool, the request policies
/// and the client's address (for the rate-limit key).
/// Tool results cut by `[mcp] max_result_rows` / `max_result_bytes`, process-wide.
static RESULTS_TRUNCATED: AtomicU64 = AtomicU64::new(0);

/// Total `query` / `list_tables` / `explain` results cut by the result caps
/// since the process started (`heliosdb_proxy_mcp_results_truncated_total`).
pub fn results_truncated_total() -> u64 {
    RESULTS_TRUNCATED.load(Ordering::Relaxed)
}

struct Gateway<'a> {
    pool: &'a crate::gateway_pool::SharedBackendPool,
    policy: &'a GatewayPolicy,
    peer: Option<std::net::IpAddr>,
    /// The tenant the request acts for (`[multi_tenancy]` + `tenant_header` / `from_claim`).
    tenant: Option<&'a crate::gateway_policy::GatewayTenant>,
    /// The principal the request's bearer token or `[auth]` identity named.
    principal: &'a Arc<str>,
    /// Optional mapped `(role, password)` when `use_proxy_auth = true`.
    backend_auth: Option<&'a (String, String)>,
    /// The tool-result cache, when `[mcp] tool_cache_enabled`.
    #[cfg(feature = "query-cache")]
    cache: Option<&'a crate::mcp_cache::McpToolCache>,
    /// The agent memory tools, when `[mcp] memory_enabled`.
    memory: Option<&'a crate::mcp_memory::McpMemory>,
    /// Optional causal LSN watermark from `X-Helios-Min-LSN` (`PX-S02`).
    min_lsn: Option<u64>,
    /// Optional OADS request context and collected outbound HTTP headers.
    #[cfg(feature = "oads")]
    oads_ctx: Option<crate::oads::OadsRequestContext>,
    #[cfg(feature = "oads")]
    oads_out_headers: parking_lot::Mutex<Vec<(String, String)>>,
}

impl Gateway<'_> {
    /// The tool cache's `query` and `list_tables` TTLs, when it runs.
    fn cache_ttls(&self, cfg: &McpConfig) -> Option<(Duration, Duration)> {
        if !cfg.tool_cache_on() {
            return None;
        }
        #[cfg(feature = "query-cache")]
        if let Some(cache) = self.cache {
            let s = cache.settings();
            return Some((s.ttl, s.catalog_ttl));
        }
        None
    }
}

/// A tool whose result the tool cache may serve (`[mcp] tool_cache_*`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum CachedTool {
    /// `query`.
    Query,
    /// `list_tables`.
    ListTables,
}

impl CachedTool {
    /// Number of cacheable tools.
    pub const COUNT: usize = 2;
    /// Every cacheable tool, in label order.
    pub const ALL: [CachedTool; CachedTool::COUNT] = [CachedTool::Query, CachedTool::ListTables];

    /// The tool name (the `tool` metric label).
    pub fn as_str(self) -> &'static str {
        match self {
            CachedTool::Query => "query",
            CachedTool::ListTables => "list_tables",
        }
    }

    /// Position in [`Self::ALL`].
    pub fn index(self) -> usize {
        match self {
            CachedTool::Query => 0,
            CachedTool::ListTables => 1,
        }
    }
}

/// A tool result: its text and, when a result cap cut it, the
/// `structuredContent` truncation note.
pub type ToolOutput = (String, Option<Value>);

/// The statement `list_tables` runs.
pub(crate) const LIST_TABLES_SQL: &str = "SELECT table_schema, table_name FROM information_schema.tables \
                               WHERE table_schema NOT IN ('pg_catalog', 'information_schema', 'crdb_internal', 'citus', 'citus_internal', 'columnar', 'columnar_internal') \
                               AND table_schema NOT LIKE 'pg!_%' ESCAPE '!' \
                               AND table_schema NOT LIKE 'hdb!_%' ESCAPE '!' \
                               AND table_schema NOT LIKE 'yb!_%' ESCAPE '!' \
                               AND table_schema NOT LIKE 'aurora!_%' ESCAPE '!' \
                               ORDER BY table_schema, table_name";

/// The bearer tokens the MCP gateway accepts and the principal each names:
/// `[mcp] auth_token` names [`MCP_DEFAULT_PRINCIPAL`], each
/// `[[mcp.principals]]` entry its `id` (Sprinter 20bcc218385f). Only the
/// tokens' SHA-256 digests are kept.
pub(crate) struct Principals {
    /// `(principal id, SHA-256 of its token)`.
    entries: Vec<(Arc<str>, [u8; 32])>,
    /// [`MCP_DEFAULT_PRINCIPAL`], the principal of every request when no
    /// token is configured.
    default: Arc<str>,
}

impl Principals {
    /// The principals `cfg` configures.
    pub(crate) fn from_config(cfg: &McpConfig) -> Self {
        let default: Arc<str> = Arc::from(MCP_DEFAULT_PRINCIPAL);
        let digest = |token: &str| -> [u8; 32] { Sha256::digest(token.as_bytes()).into() };
        let mut entries = Vec::with_capacity(cfg.principals.len() + 1);
        if let Some(token) = cfg.auth_token.as_deref() {
            entries.push((default.clone(), digest(token)));
        }
        for p in &cfg.principals {
            entries.push((Arc::from(p.id.as_str()), digest(&p.token)));
        }
        Self { entries, default }
    }

    /// The principal a request whose `Authorization` header value is
    /// `authorization` acts as: `default` when no token is configured;
    /// otherwise the principal whose token its `Bearer` token is, found by
    /// comparing SHA-256 digests in constant time against every principal,
    /// with no early exit. `None` (answer 401) for a missing, malformed or
    /// unknown token.
    pub(crate) fn resolve(&self, authorization: Option<&str>) -> Option<Arc<str>> {
        if self.entries.is_empty() {
            return Some(self.default.clone());
        }
        let presented = authorization.and_then(|v| v.strip_prefix("Bearer "));
        let digest: [u8; 32] = Sha256::digest(presented.unwrap_or("").as_bytes()).into();
        let mut hit = usize::MAX;
        for (i, (_, expected)) in self.entries.iter().enumerate() {
            let diff = digest
                .iter()
                .zip(expected)
                .fold(0u8, |acc, (a, b)| acc | (a ^ b));
            // All ones when the digests are equal, zero otherwise.
            let mask = ((diff as usize).wrapping_sub(1) >> (usize::BITS - 1)).wrapping_neg();
            hit = (hit & !mask) | (i & mask);
        }
        presented
            .and_then(|_| self.entries.get(hit))
            .map(|(id, _)| id.clone())
    }

    /// Number of principals that hold a token (0: every caller is
    /// `default`).
    pub(crate) fn count(&self) -> usize {
        self.entries.len()
    }
}

/// What every connection of one MCP gateway shares.
pub(crate) struct McpShared {
    cfg: McpConfig,
    contract: Option<AgentContract>,
    contracts: Vec<AgentContract>,
    pool: crate::gateway_pool::SharedBackendPool,
    policy: crate::gateway_policy::SharedGatewayPolicy,
    /// Admission cap (H-06 `max_concurrent_requests`): guards only
    /// `tools/call` (the method that runs SQL against the backend); the
    /// cheap protocol handshake methods and notifications are never gated.
    admission: tokio::sync::Semaphore,
    principals: Principals,
    /// The tool-result cache, when `[mcp] tool_cache_enabled`.
    #[cfg(feature = "query-cache")]
    cache: Option<Arc<crate::mcp_cache::McpToolCache>>,
    /// The agent memory tools, when `[mcp] memory_enabled`.
    memory: Option<Arc<crate::mcp_memory::McpMemory>>,
}

impl McpShared {
    fn effective_contract(&self, principal: &str) -> Option<&AgentContract> {
        self.contract
            .as_ref()
            .or_else(|| self.contracts.iter().find(|c| c.id == principal))
    }
}

/// The MCP gateway server.
pub struct McpServer {
    config: McpConfig,
    contract: Option<AgentContract>,
    contracts: Vec<AgentContract>,
    pool: crate::gateway_pool::SharedBackendPool,
    policy: crate::gateway_policy::SharedGatewayPolicy,
    /// Refuse to start in read-only mode when the backend role can write
    /// (`strict_config`); otherwise only warn (H-06).
    strict_read_only_role: bool,
    /// The tool-result cache (`[mcp] tool_cache_enabled`), built by the
    /// daemon on its shared write generations.
    #[cfg(feature = "query-cache")]
    cache: Option<Arc<crate::mcp_cache::McpToolCache>>,
    /// Optional `[branch]` sandbox manager (`D3` governed branch tools).
    branch_manager: Option<Arc<crate::branch::BranchManager>>,
    /// The daemon's shutdown drain (stop accepting, count in-flight requests).
    drain: crate::gateway_drain::GatewayDrain,
}

impl McpServer {
    pub fn new(
        config: McpConfig,
        contract: Option<AgentContract>,
        pool: crate::gateway_pool::SharedBackendPool,
    ) -> Self {
        Self {
            config,
            contract,
            contracts: Vec::new(),
            pool,
            policy: Arc::new(GatewayPolicy::default()),
            strict_read_only_role: false,
            #[cfg(feature = "query-cache")]
            cache: None,
            branch_manager: None,
            drain: crate::gateway_drain::GatewayDrain::new(),
        }
    }

    /// Attach the full `[[agent_contracts]]` table so authenticated principals
    /// whose `id` matches a contract `id` automatically inherit that contract
    /// when `[mcp] contract` is unset.
    pub fn with_contracts(mut self, contracts: Vec<AgentContract>) -> Self {
        self.contracts = contracts;
        self
    }

    /// Attach a governed [`crate::branch::BranchManager`] for `branch_*` tools.
    pub fn with_branch_manager(mut self, manager: Arc<crate::branch::BranchManager>) -> Self {
        self.branch_manager = Some(manager);
        self
    }

    /// Take part in the daemon's shutdown drain: stop accepting when it
    /// closes, and count each accepted request until it is answered.
    pub fn with_drain(mut self, drain: crate::gateway_drain::GatewayDrain) -> Self {
        self.drain = drain;
        self
    }

    /// Serve `query` and `list_tables` through `cache` (`[mcp]
    /// tool_cache_enabled` and `trust_backend_read_effects`). The cache is
    /// attached only under that independent execution contract. `[mcp]` is
    /// read at startup only, so nothing reloads under it.
    #[cfg(feature = "query-cache")]
    pub fn with_tool_cache(mut self, cache: Option<Arc<crate::mcp_cache::McpToolCache>>) -> Self {
        self.cache = cache.filter(|_| self.config.tool_cache_on());
        self
    }

    /// With `true` (the daemon passes `strict_config`), read-only mode
    /// refuses to start when the backend role holds write privileges.
    pub fn with_strict_read_only_role(mut self, strict: bool) -> Self {
        self.strict_read_only_role = strict;
        self
    }

    /// Whether the backend role can INSERT/UPDATE/DELETE/TRUNCATE any user
    /// table. Read-only mode is then only the GUC backstop plus the lexical
    /// guard, not a role-level guarantee.
    async fn backend_role_can_write(
        cfg: &McpConfig,
        policy: &GatewayPolicy,
    ) -> std::result::Result<bool, String> {
        let (tls_mode, tls_config) = policy.backend_tls();
        let bcfg = BackendConfig {
            host: cfg.backend_host.clone(),
            port: cfg.backend_port,
            user: cfg.backend_user.clone(),
            password: cfg.backend_password.clone(),
            database: cfg.backend_database.clone(),
            application_name: Some("heliosproxy-mcp-probe".to_string()),
            tls_mode,
            connect_timeout: Duration::from_millis(cfg.query_timeout_ms),
            query_timeout: Duration::from_millis(cfg.query_timeout_ms),
            tls_config,
        };
        let mut client = crate::backend::BackendClient::connect(&bcfg)
            .await
            .map_err(|e| e.to_string())?;
        let res = client
            .simple_query(
                "SELECT coalesce(bool_or(has_table_privilege(c.oid, \
                 'INSERT,UPDATE,DELETE,TRUNCATE')), false) \
                 FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace \
                 WHERE c.relkind IN ('r', 'p') \
                 AND n.nspname NOT IN ('pg_catalog', 'information_schema', 'crdb_internal', 'citus', 'citus_internal', 'columnar', 'columnar_internal') \
                 AND n.nspname !~ '^(pg_|hdb_|yb_|aurora_)'",
            )
            .await
            .map_err(|e| e.to_string());
        client.close().await;
        let res = res?;
        Ok(matches!(
            res.rows.first().and_then(|r| r.first()),
            Some(TextValue::Text(v)) if v == "t"
        ))
    }

    /// Apply the PG-wire request policies (rate limit, rewrite, circuit
    /// breaker) to this gateway's tool calls (H-06).
    pub fn with_policy(mut self, policy: crate::gateway_policy::SharedGatewayPolicy) -> Self {
        self.policy = policy;
        self
    }

    /// Bind and serve the MCP HTTP endpoint until the task is dropped.
    pub async fn run(self) -> Result<()> {
        let listener = crate::server::bind_reuseport(&self.config.listen_address).map_err(|e| {
            ProxyError::Network(format!("MCP bind {}: {}", self.config.listen_address, e))
        })?;
        tracing::info!(addr = %self.config.listen_address, read_only = self.config.read_only,
            contract = ?self.contract.as_ref().map(|c| &c.id), "MCP agent gateway listening (SO_REUSEPORT)");
        // H-06: read-only should be a role property, not only the read-only
        // transaction + lexical guard (a function can act outside both).
        // Under `use_proxy_auth = true` each request runs under its own
        // mapped `[auth]` role rather than a static `backend_user`.
        if self.config.read_only && !self.config.use_proxy_auth {
            match Self::backend_role_can_write(&self.config, &self.policy).await {
                Ok(true) if self.strict_read_only_role => {
                    return Err(ProxyError::Config(format!(
                        "[mcp] read_only = true but backend_user {:?} can write user tables; \
                         use a role without INSERT/UPDATE/DELETE/TRUNCATE privileges \
                         (strict_config = true refuses this)",
                        self.config.backend_user
                    )));
                }
                Ok(true) => tracing::warn!(
                    backend_user = %self.config.backend_user,
                    "[mcp] read_only = true but the backend role can write user tables; \
                     read-only rests on the read-only transaction of each call and the \
                     statement guard only (a function can still act outside the transaction)"
                ),
                Ok(false) => {}
                Err(e) => tracing::warn!(
                    error = %e,
                    "[mcp] could not check the backend role's write privileges"
                ),
            }
        }
        let drain = self.drain.clone();
        let shared = self.into_shared();
        if shared.principals.count() > 0 {
            tracing::info!(
                principals = shared.principals.count(),
                "MCP gateway: bearer tokens select the principal"
            );
        }
        if let Some(memory) = &shared.memory {
            let cfg = &shared.cfg;
            // `memory_auto_create = false`: a table the backend says is
            // missing or unusable refuses the start, naming the DDL.
            memory
                .startup_check(cfg, &shared.pool)
                .await
                .map_err(ProxyError::Config)?;
            if cfg.memory_shares_query_role() {
                tracing::warn!(
                    backend_user = %cfg.backend_user,
                    table = %cfg.memory_table,
                    "[mcp] the memory statements run as backend_user, the role of the query and \
                     explain tools: that role can read every principal's memory rows, and only \
                     the statement guard keeps those tools off the table; set \
                     memory_backend_user to a role that alone holds privileges on it \
                     (strict_config = true refuses this)"
                );
            }
            tracing::info!(
                table = %cfg.memory_table,
                role = %cfg.memory_user(),
                auto_create = cfg.memory_auto_create,
                max_entries_per_owner = cfg.memory_max_entries_per_owner,
                "MCP agent memory tools enabled"
            );
        }
        let accept_errors = crate::accept::AcceptErrors::new("MCP gateway");
        loop {
            let accepted = tokio::select! {
                biased;
                () = drain.closed() => {
                    tracing::info!(addr = %shared.cfg.listen_address, "MCP gateway draining: listener closed");
                    return Ok(());
                }
                accepted = listener.accept() => accepted,
            };
            let (stream, peer) = match accepted {
                Ok(x) => x,
                Err(e) => {
                    accept_errors.settle(&e).await;
                    continue;
                }
            };
            let in_flight = drain.track();
            let shared = shared.clone();
            tokio::spawn(async move {
                let _in_flight = in_flight;
                if let Err(e) = Self::handle_connection(stream, peer, shared).await {
                    tracing::debug!(%peer, "MCP connection error: {}", e);
                }
            });
        }
    }

    /// What this gateway's connections share.
    pub(crate) fn into_shared(self) -> Arc<McpShared> {
        let memory = self
            .config
            .memory_on()
            .then(|| Arc::new(crate::mcp_memory::McpMemory::new(&self.config)));
        let policy = if let Some(mgr) = self.branch_manager {
            let mut p = (*self.policy).clone();
            p = p.with_branch_manager(mgr);
            Arc::new(p)
        } else if self.policy.branch_manager().is_none() && self.config.branch_tools_enabled {
            let base_db = self
                .config
                .backend_database
                .clone()
                .unwrap_or_else(|| "postgres".to_string());
            let bcfg = crate::config::BranchConfig {
                enabled: true,
                backend_host: self.config.backend_host.clone(),
                backend_port: self.config.backend_port,
                admin_user: self.config.backend_user.clone(),
                admin_password: self.config.backend_password.clone(),
                admin_database: "postgres".to_string(),
                base_database: base_db,
                ..crate::config::BranchConfig::default()
            };
            let (mode, tls_cfg) = self.policy.backend_tls();
            let mgr = crate::branch::BranchManager::new(bcfg).with_tls(mode, tls_cfg);
            let mut p = (*self.policy).clone();
            p = p.with_branch_manager(Arc::new(mgr));
            Arc::new(p)
        } else {
            self.policy
        };
        Arc::new(McpShared {
            admission: tokio::sync::Semaphore::new(self.config.max_concurrent_requests),
            principals: Principals::from_config(&self.config),
            cfg: self.config,
            contract: self.contract,
            contracts: self.contracts,
            pool: self.pool,
            policy,
            #[cfg(feature = "query-cache")]
            cache: self.cache,
            memory,
        })
    }

    pub(crate) async fn handle_connection(
        stream: tokio::net::TcpStream,
        peer: std::net::SocketAddr,
        shared: Arc<McpShared>,
    ) -> Result<()> {
        use crate::http_util;
        let client_stream = match http_util::accept_gateway_stream(
            stream,
            shared.cfg.use_proxy_tls,
            &shared.policy,
        )
        .await
        {
            Ok(s) => s,
            Err(e) => {
                tracing::debug!(%peer, "MCP TLS handshake failed: {e}");
                return Ok(());
            }
        };
        let (reader, writer) = tokio::io::split(client_stream);
        let mut writer = ResponseWriter::new(writer);
        let mut reader = BufReader::new(reader);

        // Bounded request read: overall deadline + header count/byte caps.
        let deadline = tokio::time::Instant::now() + http_util::HTTP_READ_TIMEOUT;
        let head = match http_util::read_head(&mut reader, deadline).await {
            Ok(h) => h,
            Err(_) => return Ok(()), // timeout / oversized headers / early close
        };
        // A port probe connects and sends nothing.
        #[cfg(feature = "observability")]
        if !head.method.is_empty() {
            writer.span = crate::observability::request_span("mcp.request", &head.headers);
        }

        let (cfg, policy) = (&shared.cfg, &*shared.policy);
        let (principal, backend_auth, tenant) = if cfg.use_proxy_auth {
            match policy
                .authenticate_http(&head.headers, Some(peer.ip()), &cfg.tenant_header)
                .await
            {
                Ok((auth, resolved_tenant)) => {
                    let principal: Arc<str> = Arc::from(auth.user_id.as_str());
                    (principal, Some((auth.role, auth.password)), resolved_tenant)
                }
                Err(crate::gateway_policy::GatewayHttpAuthError::Unauthorized) => {
                    Self::write_http(
                        &mut writer,
                        401,
                        "application/json",
                        br#"{"error":"unauthorized"}"#,
                    )
                    .await?;
                    return Ok(());
                }
                Err(crate::gateway_policy::GatewayHttpAuthError::Forbidden(msg)) => {
                    let payload = json!({ "error": msg }).to_string();
                    Self::write_http(&mut writer, 403, "application/json", payload.as_bytes())
                        .await?;
                    return Ok(());
                }
                Err(crate::gateway_policy::GatewayHttpAuthError::Unavailable(msg)) => {
                    let payload = json!({ "error": msg }).to_string();
                    Self::write_http(&mut writer, 503, "application/json", payload.as_bytes())
                        .await?;
                    return Ok(());
                }
            }
        } else {
            // Bearer auth, when configured: the token selects the principal.
            // Constant-time comparison of digests against every principal.
            let Some(principal) = shared.principals.resolve(head.header("authorization")) else {
                policy.record_auth_outcome("", Some(peer.ip()), false);
                Self::write_http(
                    &mut writer,
                    401,
                    "application/json",
                    br#"{"error":"unauthorized"}"#,
                )
                .await?;
                return Ok(());
            };
            // H-06: the tenant this request acts for, when `tenant_header` is set.
            let tenant = match policy.request_tenant(|name| head.header(name)) {
                Ok(t) => t,
                Err(denied) => {
                    let payload = json!({ "error": denied.to_string() }).to_string();
                    Self::write_http(
                        &mut writer,
                        denied.http_status(),
                        "application/json",
                        payload.as_bytes(),
                    )
                    .await?;
                    return Ok(());
                }
            };
            (principal, None, tenant)
        };
        #[cfg(feature = "observability")]
        if let Some(span) = &mut writer.span {
            span.set_attribute("principal", &principal);
        }

        let effective_user = if cfg.use_proxy_auth {
            principal.as_ref()
        } else {
            cfg.backend_user.as_str()
        };
        if let Err(denied) = policy.check_hba(
            cfg.enforce_hba,
            Some(peer.ip()),
            effective_user,
            cfg.backend_database.as_deref(),
        ) {
            let payload = json!({ "error": denied.to_string() }).to_string();
            Self::write_http(
                &mut writer,
                denied.http_status(),
                "application/json",
                payload.as_bytes(),
            )
            .await?;
            return Ok(());
        }

        // Reject an oversized declared body BEFORE allocating for it.
        if head.content_length > http_util::MAX_HTTP_BODY_BYTES {
            Self::write_http(
                &mut writer,
                413,
                "application/json",
                br#"{"error":"request body too large"}"#,
            )
            .await?;
            return Ok(());
        }
        let body = match http_util::read_body(&mut reader, head.content_length, deadline).await {
            Ok(b) => String::from_utf8_lossy(&b).to_string(),
            Err(_) => return Ok(()),
        };

        let min_lsn = match policy.request_min_lsn(|name| head.header(name)) {
            Ok(v) => v,
            Err(err) => {
                let body = json!({ "error": err.to_string() }).to_string();
                Self::write_http(&mut writer, 400, "application/json", body.as_bytes()).await?;
                return Ok(());
            }
        };
        #[cfg(feature = "oads")]
        let oads_ctx = policy.oads_registry().map(|reg| {
            let mut inbound = std::collections::HashMap::with_capacity(head.headers.len());
            for line in &head.headers {
                if let Some((k, v)) = line.split_once(':') {
                    inbound.insert(k.trim().to_ascii_lowercase(), v.trim().to_string());
                }
            }
            // Its receipts belong to the trace that the response names.
            #[cfg(feature = "observability")]
            if let Some(traceparent) = writer.span.as_ref().and_then(|s| s.traceparent()) {
                inbound.insert("traceparent".to_string(), traceparent);
            }
            let sid = inbound
                .get("x-oads-session")
                .cloned()
                .unwrap_or_else(|| format!("mcp:{}:{}", peer.ip(), principal));
            let sess = reg.sessions().get_or_create(
                &sid,
                principal.as_ref(),
                cfg.backend_database.as_deref().unwrap_or(""),
                &peer.ip().to_string(),
            );
            sess.request_context(crate::oads::OadsProtocol::Mcp, inbound)
        });
        let gateway = Gateway {
            pool: &shared.pool,
            policy,
            peer: Some(peer.ip()),
            tenant: tenant.as_ref(),
            principal: &principal,
            backend_auth: backend_auth.as_ref(),
            #[cfg(feature = "query-cache")]
            cache: shared.cache.as_deref(),
            memory: shared.memory.as_deref(),
            min_lsn,
            #[cfg(feature = "oads")]
            oads_ctx,
            #[cfg(feature = "oads")]
            oads_out_headers: parking_lot::Mutex::new(Vec::new()),
        };
        let active_contract = shared.effective_contract(&principal);
        let response =
            Self::dispatch_with(&body, cfg, active_contract, &gateway, &shared.admission).await;
        #[cfg(feature = "observability")]
        if let (Some(span), Some(failure)) =
            (&mut writer.span, response.as_ref().and_then(rpc_failure))
        {
            span.fail(failure);
        }
        #[cfg(feature = "oads")]
        let mut extra = policy.commit_lsn_extra_header();
        #[cfg(not(feature = "oads"))]
        let extra = policy.commit_lsn_extra_header();
        #[cfg(feature = "oads")]
        if let Some(reg) = policy.oads_registry() {
            for (k, v) in gateway.oads_out_headers.lock().drain(..) {
                extra.push_str(&format!("{k}: {v}\r\n"));
            }
            if let Some(ctx) = gateway.oads_ctx.as_ref() {
                for (k, v) in reg.run_http_after_response(ctx, 200) {
                    extra.push_str(&format!("{k}: {v}\r\n"));
                }
            }
        }
        match response {
            Some(v) => {
                let payload = serde_json::to_string(&v).unwrap_or_else(|_| "{}".to_string());
                Self::write_http_with_headers(
                    &mut writer,
                    200,
                    "application/json",
                    &extra,
                    payload.as_bytes(),
                )
                .await
            }
            // Notifications get a bare 202 with no JSON-RPC body.
            None => {
                Self::write_http_with_headers(&mut writer, 202, "application/json", &extra, b"")
                    .await
            }
        }
    }

    /// [`Self::dispatch_with`] with no gateway policy (tests).
    #[cfg(test)]
    async fn dispatch(
        body: &str,
        cfg: &McpConfig,
        contract: Option<&AgentContract>,
        pool: &crate::gateway_pool::SharedBackendPool,
        admission: &tokio::sync::Semaphore,
    ) -> Option<Value> {
        let policy = GatewayPolicy::default();
        let principal: Arc<str> = Arc::from(MCP_DEFAULT_PRINCIPAL);
        let gateway = Gateway {
            pool,
            policy: &policy,
            peer: None,
            tenant: None,
            principal: &principal,
            backend_auth: None,
            #[cfg(feature = "query-cache")]
            cache: None,
            memory: None,
            min_lsn: None,
            #[cfg(feature = "oads")]
            oads_ctx: None,
            #[cfg(feature = "oads")]
            oads_out_headers: parking_lot::Mutex::new(Vec::new()),
        };
        Self::dispatch_with(body, cfg, contract, &gateway, admission).await
    }

    /// Dispatch one JSON-RPC request. Returns `None` for notifications.
    async fn dispatch_with(
        body: &str,
        cfg: &McpConfig,
        contract: Option<&AgentContract>,
        gateway: &Gateway<'_>,
        admission: &tokio::sync::Semaphore,
    ) -> Option<Value> {
        let req: Value = match serde_json::from_str(body) {
            Ok(v) => v,
            Err(e) => {
                return Some(rpc_error(
                    Value::Null,
                    -32700,
                    &format!("parse error: {}", e),
                ))
            }
        };
        let id = req.get("id").cloned().unwrap_or(Value::Null);
        let method = req.get("method").and_then(|m| m.as_str()).unwrap_or("");
        let params = req.get("params").cloned().unwrap_or(json!({}));

        match method {
            "initialize" => Some(rpc_ok(
                id,
                json!({
                    "protocolVersion": MCP_PROTOCOL_VERSION,
                    "serverInfo": { "name": "heliosproxy-mcp", "version": crate::VERSION },
                    "capabilities": { "tools": { "listChanged": false } }
                }),
            )),
            // Notifications (no id) — no response.
            "notifications/initialized" | "notifications/cancelled" => None,
            "ping" => Some(rpc_ok(id, json!({}))),
            "tools/list" => {
                #[allow(unused_mut)]
                let mut list = Self::tool_defs_for(
                    cfg,
                    contract,
                    gateway.cache_ttls(cfg),
                    gateway.memory.is_some(),
                );
                #[cfg(feature = "oads")]
                if let Some(reg) = gateway.policy.oads_registry() {
                    if let Some(arr) = list.as_array_mut() {
                        for t in reg.extra_mcp_tools() {
                            arr.push(json!({
                                "name": t.name,
                                "description": t.description,
                                "inputSchema": t.input_schema,
                            }));
                        }
                    }
                }
                Some(rpc_ok(id, json!({ "tools": list })))
            }
            "tools/call" => {
                // Admission cap (H-06 `max_concurrent_requests`): this is the
                // one method that runs SQL against the backend, so it is the
                // only one gated — a saturated gateway still answers cheap
                // protocol calls (`initialize`/`ping`/`tools/list`).
                let _permit = match admission.try_acquire() {
                    Ok(p) => p,
                    Err(_) => {
                        return Some(rpc_error(
                            id,
                            -32000,
                            "server busy: too many concurrent MCP requests, retry shortly",
                        ))
                    }
                };
                Some(Self::handle_tool_call(id, &params, cfg, contract, gateway).await)
            }
            other => Some(rpc_error(
                id,
                -32601,
                &format!("method not found: {}", other),
            )),
        }
    }

    /// The tool catalog without an agent contract filter (tests).
    #[cfg(test)]
    fn tool_defs(cfg: &McpConfig, cache_ttls: Option<(Duration, Duration)>, memory: bool) -> Value {
        Self::tool_defs_for(cfg, None, cache_ttls, memory)
    }

    /// The tool catalog. With the tool cache on (`cache_ttls` = the `query`
    /// and `list_tables` TTLs), those two tools say how old a result may be
    /// and take an optional `fresh`; with `memory` the memory tools follow
    /// the four SQL/diagnostic tools; with governed `branch_tools_enabled`
    /// (and permitted by `contract`), the four `branch_*` sandbox tools join
    /// and `query`/`explain` accept an optional `branch` parameter.
    fn tool_defs_for(
        cfg: &McpConfig,
        contract: Option<&AgentContract>,
        cache_ttls: Option<(Duration, Duration)>,
        memory: bool,
    ) -> Value {
        let query_desc = if cfg.read_only {
            "Run a read-only SQL query and return rows. Writes/DDL are refused."
        } else {
            "Run a SQL query and return rows (or the command tag for writes)."
        };
        let list_desc = "List user tables (schema.table) in the connected database.";
        let mut query_props =
            json!({ "sql": { "type": "string", "description": "SQL to execute" } });
        let mut explain_props = json!({ "sql": { "type": "string" } });
        let mut list_props = json!({});
        let branches_on = branch_tools_allowed(cfg, contract);
        if branches_on {
            let branch_prop = json!({
                "type": "string",
                "description": "Optional sandbox branch name ([A-Za-z0-9_-]{1,63}) to run against instead of the active/default database."
            });
            query_props["branch"] = branch_prop.clone();
            explain_props["branch"] = branch_prop;
        }
        let (query_desc, list_desc) = match cache_ttls {
            None => (query_desc.to_string(), list_desc.to_string()),
            Some((ttl, catalog_ttl)) => {
                let fresh = json!({
                    "type": "boolean",
                    "description": "Skip the cached result and read the database now (the result \
                                    is cached again)."
                });
                query_props["fresh"] = fresh.clone();
                list_props["fresh"] = fresh;
                (
                    format!(
                        "{query_desc} A read may be answered from the proxy's cache: writes through \
                         this proxy retire it at once, writes made outside this proxy may show up \
                         to {} s late; pass \"fresh\": true to read the database now.",
                        ttl.as_secs()
                    ),
                    if catalog_ttl.is_zero() {
                        list_desc.to_string()
                    } else {
                        format!(
                            "{list_desc} May be answered from the proxy's cache: DDL through this \
                             proxy retires it at once, DDL made outside this proxy may show up \
                             to {} s late; pass \"fresh\": true to read the database now.",
                            catalog_ttl.as_secs()
                        )
                    },
                )
            }
        };
        let mut tools = json!([
            {
                "name": "query",
                "description": query_desc,
                "inputSchema": {
                    "type": "object",
                    "properties": query_props,
                    "required": ["sql"]
                }
            },
            {
                "name": "list_tables",
                "description": list_desc,
                "inputSchema": { "type": "object", "properties": list_props }
            },
            {
                "name": "explain",
                "description": "Return the query plan for a SQL statement (EXPLAIN).",
                "inputSchema": {
                    "type": "object",
                    "properties": explain_props,
                    "required": ["sql"]
                }
            },
            {
                "name": "explain_route",
                "description": "Synthesize an in-proxy Helios route, rate-limit cost, tenant-isolation, and cacheability diagnostic without touching any backend socket (EXPLAIN (HELIOS)).",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "sql": { "type": "string", "description": "SQL statement to diagnose" }
                    },
                    "required": ["sql"]
                }
            }
        ]);
        if memory {
            if let Some(list) = tools.as_array_mut() {
                list.extend(crate::mcp_memory::tool_defs(cfg));
            }
        }
        if branches_on {
            if let Some(list) = tools.as_array_mut() {
                list.extend(branch_tool_defs());
            }
        }
        tools
    }

    async fn handle_tool_call(
        id: Value,
        params: &Value,
        cfg: &McpConfig,
        contract: Option<&AgentContract>,
        gateway: &Gateway<'_>,
    ) -> Value {
        let name = params.get("name").and_then(|n| n.as_str()).unwrap_or("");
        let args = params.get("arguments").cloned().unwrap_or(json!({}));

        let fresh = args.get("fresh").and_then(Value::as_bool).unwrap_or(false);
        let read_only = effective_read_only(cfg, contract);
        #[cfg(feature = "oads")]
        if let (Some(reg), Some(ctx)) = (gateway.policy.oads_registry(), gateway.oads_ctx.as_ref())
        {
            if reg.has_http_hooks() {
                match reg.run_http_before_request(ctx).await {
                    Ok(hdrs) => gateway.oads_out_headers.lock().extend(hdrs),
                    Err(refusal) => {
                        gateway
                            .oads_out_headers
                            .lock()
                            .extend(refusal.extra_headers.clone());
                        return json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "error": {
                                "code": -32001,
                                "message": refusal.message,
                                "data": {
                                    "sqlstate": refusal.sqlstate,
                                    "http_status": refusal.http_status,
                                    "detail": refusal.detail,
                                    "hint": refusal.hint,
                                }
                            }
                        });
                    }
                }
            }
            if reg.has_mcp_hooks() {
                if let Err(refusal) = reg.run_mcp_before_tool_call(ctx, name, &args).await {
                    gateway
                        .oads_out_headers
                        .lock()
                        .extend(refusal.extra_headers.clone());
                    return json!({
                        "jsonrpc": "2.0",
                        "id": id,
                        "error": {
                            "code": -32001,
                            "message": refusal.message,
                            "data": {
                                "sqlstate": refusal.sqlstate,
                                "http_status": refusal.http_status,
                                "detail": refusal.detail,
                                "hint": refusal.hint,
                            }
                        }
                    });
                }
                if let Some(custom_res) = reg.call_mcp_tool(ctx, name, &args).await {
                    let ok = custom_res.is_ok();
                    let resp = match custom_res {
                        Ok(out) => {
                            gateway.oads_out_headers.lock().extend(out.extra_headers);
                            let mut r = json!({
                                "content": [{ "type": "text", "text": out.text }],
                                "isError": false
                            });
                            if let Some(structured) = out.structured_content {
                                r["structuredContent"] = structured;
                            }
                            rpc_ok(id, r)
                        }
                        Err(refusal) => {
                            gateway
                                .oads_out_headers
                                .lock()
                                .extend(refusal.extra_headers.clone());
                            json!({
                                "jsonrpc": "2.0",
                                "id": id,
                                "error": {
                                    "code": -32001,
                                    "message": refusal.message,
                                    "data": {
                                        "sqlstate": refusal.sqlstate,
                                        "http_status": refusal.http_status,
                                        "detail": refusal.detail,
                                        "hint": refusal.hint,
                                    }
                                }
                            })
                        }
                    };
                    gateway
                        .oads_out_headers
                        .lock()
                        .extend(reg.run_mcp_after_tool_call(ctx, name, ok));
                    return resp;
                }
            }
        }
        // `meta`: the tool cache's `_meta`, for a call that reached it.
        let (result, meta): (std::result::Result<ToolOutput, String>, Option<Value>) = match name {
            "query" => {
                let sql = args
                    .get("sql")
                    .and_then(|s| s.as_str())
                    .unwrap_or("")
                    .trim();
                let explicit_branch = args
                    .get("branch")
                    .and_then(|b| b.as_str())
                    .filter(|s| !s.is_empty());
                if sql.is_empty() {
                    (Err("missing 'sql'".to_string()), None)
                } else if let Err(refused) = memory_table_guard(gateway, sql) {
                    (Err(refused), None)
                } else {
                    #[cfg(feature = "oads")]
                    let oads_pre = if let (Some(reg), Some(ctx)) =
                        (gateway.policy.oads_registry(), gateway.oads_ctx.as_ref())
                    {
                        if reg.has_query_pipeline() {
                            Some(reg.run_pre_query_pipeline(ctx, sql).await)
                        } else {
                            None
                        }
                    } else {
                        None
                    };
                    #[cfg(feature = "oads")]
                    match oads_pre {
                        Some((crate::oads::OadsPreQueryAction::Refuse(refusal), _exec)) => {
                            gateway
                                .oads_out_headers
                                .lock()
                                .extend(refusal.extra_headers.clone());
                            (
                                Err(format!("[{}] {}", refusal.sqlstate, refusal.message)),
                                None,
                            )
                        }
                        Some((crate::oads::OadsPreQueryAction::Reply(synth), exec)) => {
                            gateway
                                .oads_out_headers
                                .lock()
                                .extend(synth.extra_headers.clone());
                            let text = synth.to_mcp_text();
                            let structured = Some(synth.to_http_json(false));
                            if let (Some(reg), Some(ctx)) =
                                (gateway.policy.oads_registry(), gateway.oads_ctx.as_ref())
                            {
                                let outcome = crate::oads::OadsQueryOutcome {
                                    sql: exec.effective_sql.clone(),
                                    tables: exec.tables.clone(),
                                    command_tag: synth.command_tag.clone(),
                                    rows: synth.rows.len() as u64,
                                    elapsed_us: 0,
                                    lsn: 0,
                                    error: None,
                                };
                                let hdrs = reg.finish_query_pipeline(ctx, exec, &outcome).await;
                                gateway.oads_out_headers.lock().extend(hdrs);
                            }
                            (Ok((text, structured)), None)
                        }
                        other => {
                            let (exec_opt, effective_sql) = match other {
                                Some((crate::oads::OadsPreQueryAction::Rewrite(s), exec)) => {
                                    (Some(exec), s)
                                }
                                Some((_, exec)) => (Some(exec), sql.to_string()),
                                None => (None, sql.to_string()),
                            };
                            match Self::resolve_call_database(
                                cfg,
                                contract,
                                gateway,
                                explicit_branch,
                            )
                            .await
                            {
                                Err(e) => (Err(e), None),
                                Ok(db_target) => {
                                    match Self::check_policy(cfg, contract, &effective_sql) {
                                        Err(hint) => (Err(hint), None),
                                        Ok(()) => {
                                            let oads_started = std::time::Instant::now();
                                            let (res, meta) = if let (
                                                Some(reg),
                                                Some(ctx),
                                                Some(exec),
                                            ) = (
                                                gateway.policy.oads_registry(),
                                                gateway.oads_ctx.as_ref(),
                                                exec_opt.as_ref(),
                                            ) {
                                                if reg.has_response_hooks() {
                                                    match Self::run_sql_on_db(
                                                        cfg,
                                                        gateway,
                                                        &effective_sql,
                                                        db_target.db.as_deref(),
                                                        read_only,
                                                    )
                                                    .await
                                                    {
                                                        Ok(mut bounded) => {
                                                            let col_metas: Vec<
                                                            crate::oads::wire::OadsColumnMeta,
                                                        > = bounded
                                                            .result
                                                            .columns
                                                            .iter()
                                                            .enumerate()
                                                            .map(|(i, c)| {
                                                                crate::oads::wire::OadsColumnMeta {
                                                                    name: c.name.clone(),
                                                                    table_oid: 0,
                                                                    column_attr: i as i16,
                                                                    type_oid: c.type_oid,
                                                                    format_code: 0,
                                                                }
                                                            })
                                                            .collect();
                                                            let mut kept = Vec::with_capacity(
                                                                bounded.result.rows.len(),
                                                            );
                                                            for row in bounded.result.rows.drain(..)
                                                            {
                                                                let fields: Vec<Option<Vec<u8>>> =
                                                                    row.iter()
                                                                        .map(|cell| match cell {
                                                                            TextValue::Null => None,
                                                                            TextValue::Text(s) => {
                                                                                Some(
                                                                                    s.as_bytes()
                                                                                        .to_vec(),
                                                                                )
                                                                            }
                                                                        })
                                                                        .collect();
                                                                match reg.run_data_row_pipeline(
                                                                ctx,
                                                                &exec.tables,
                                                                &col_metas,
                                                                &fields,
                                                            ) {
                                                                crate::oads::OadsRowAction::Keep => {
                                                                    kept.push(row)
                                                                }
                                                                crate::oads::OadsRowAction::Transform(
                                                                    new_fields,
                                                                ) => kept.push(
                                                                    new_fields
                                                                        .into_iter()
                                                                        .map(|f| match f {
                                                                            None => TextValue::Null,
                                                                            Some(b) => {
                                                                                TextValue::Text(
                                                                                    String::from_utf8_lossy(&b).into_owned(),
                                                                                )
                                                                            }
                                                                        })
                                                                        .collect(),
                                                                ),
                                                                crate::oads::OadsRowAction::Drop => {}
                                                            }
                                                            }
                                                            bounded.result.rows = kept;
                                                            reg.notify_response_complete(
                                                                ctx,
                                                                &crate::oads::OadsResponseSummary {
                                                                    tables: exec.tables.clone(),
                                                                    command_tag: bounded
                                                                        .result
                                                                        .command_tag
                                                                        .clone(),
                                                                    row_count: bounded
                                                                        .result
                                                                        .rows
                                                                        .len()
                                                                        as u64,
                                                                    had_error: false,
                                                                    elapsed_us: oads_started
                                                                        .elapsed()
                                                                        .as_micros()
                                                                        as u64,
                                                                },
                                                            );
                                                            (Ok(render_result(bounded)), None)
                                                        }
                                                        Err(e) => (Err(e), None),
                                                    }
                                                } else {
                                                    Self::run_tool_on_db(
                                                        cfg,
                                                        gateway,
                                                        &effective_sql,
                                                        db_target.as_ref(),
                                                        read_only,
                                                        (CachedTool::Query, fresh),
                                                    )
                                                    .await
                                                }
                                            } else {
                                                Self::run_tool_on_db(
                                                    cfg,
                                                    gateway,
                                                    &effective_sql,
                                                    db_target.as_ref(),
                                                    read_only,
                                                    (CachedTool::Query, fresh),
                                                )
                                                .await
                                            };
                                            if let (Some(reg), Some(ctx), Some(exec)) = (
                                                gateway.policy.oads_registry(),
                                                gateway.oads_ctx.as_ref(),
                                                exec_opt,
                                            ) {
                                                let outcome = crate::oads::OadsQueryOutcome {
                                                    sql: effective_sql,
                                                    tables: exec.tables.clone(),
                                                    command_tag: String::new(),
                                                    rows: 0,
                                                    elapsed_us: oads_started.elapsed().as_micros()
                                                        as u64,
                                                    lsn: 0,
                                                    error: res.as_ref().err().cloned(),
                                                };
                                                let hdrs = reg
                                                    .finish_query_pipeline(ctx, exec, &outcome)
                                                    .await;
                                                gateway.oads_out_headers.lock().extend(hdrs);
                                            }
                                            (res, meta)
                                        }
                                    }
                                }
                            }
                        }
                    }
                    #[cfg(not(feature = "oads"))]
                    match Self::resolve_call_database(cfg, contract, gateway, explicit_branch).await
                    {
                        Err(e) => (Err(e), None),
                        Ok(db_target) => match Self::check_policy(cfg, contract, sql) {
                            Err(hint) => (Err(hint), None),
                            Ok(()) => {
                                Self::run_tool_on_db(
                                    cfg,
                                    gateway,
                                    sql,
                                    db_target.as_ref(),
                                    read_only,
                                    (CachedTool::Query, fresh),
                                )
                                .await
                            }
                        },
                    }
                }
            }
            "list_tables" => {
                match Self::resolve_call_database(cfg, contract, gateway, None).await {
                    Err(e) => (Err(e), None),
                    Ok(db_target) => {
                        Self::run_tool_on_db(
                            cfg,
                            gateway,
                            LIST_TABLES_SQL,
                            db_target.as_ref(),
                            read_only,
                            (CachedTool::ListTables, fresh),
                        )
                        .await
                    }
                }
            }
            "explain" => {
                let sql = args
                    .get("sql")
                    .and_then(|s| s.as_str())
                    .unwrap_or("")
                    .trim();
                let explicit_branch = args
                    .get("branch")
                    .and_then(|b| b.as_str())
                    .filter(|s| !s.is_empty());
                let result = if sql.is_empty() {
                    Err("missing 'sql'".to_string())
                } else if let Err(refused) = memory_table_guard(gateway, sql) {
                    Err(refused)
                } else {
                    match Self::resolve_call_database(cfg, contract, gateway, explicit_branch).await
                    {
                        Err(e) => Err(e),
                        Ok(db_target) => match Self::check_explain_policy(cfg, contract, sql) {
                            Err(hint) => Err(hint),
                            // The `EXPLAIN ` prefix is applied only for
                            // execution. Never cached:
                            // EXPLAIN ANALYZE runs the statement, and plans follow
                            // statistics no write generation tracks.
                            Ok(()) => Self::run_sql_on_db(
                                cfg,
                                gateway,
                                &format!("EXPLAIN {}", sql),
                                db_target.db.as_deref(),
                                read_only,
                            )
                            .await
                            .map(render_result),
                        },
                    }
                };
                (result, None)
            }
            "explain_route" => {
                let sql = args
                    .get("sql")
                    .and_then(|s| s.as_str())
                    .unwrap_or("")
                    .trim();
                let result = if sql.is_empty() {
                    Err("missing 'sql'".to_string())
                } else if let Err(refused) = memory_table_guard(gateway, sql) {
                    Err(refused)
                } else {
                    let inner_sql: Cow<'_, str> =
                        match crate::server::explain_helios::parse_explain_helios(sql) {
                            Some((_fmt, inner)) => inner,
                            None => Cow::Borrowed(sql),
                        };
                    let effective_user = if cfg.use_proxy_auth {
                        gateway.principal.as_ref()
                    } else {
                        cfg.backend_user.as_str()
                    };
                    let report = if let Some(explainer) = gateway.policy.route_explainer() {
                        let req = crate::server::explain_helios::ExplainRequest {
                            sql: inner_sql.as_ref(),
                            tenant: gateway.tenant.map(|t| t.0.as_str()),
                            user: Some(effective_user),
                            database: cfg.backend_database.as_deref(),
                            min_lsn: gateway.min_lsn,
                            in_transaction: false,
                            redact_sql: false,
                        };
                        explainer.explain_route(&req)
                    } else {
                        let node = format!("{}:{}", cfg.backend_host, cfg.backend_port);
                        crate::server::explain_helios::explain_for_gateway(
                            inner_sql.as_ref(),
                            &node,
                            gateway.tenant,
                            gateway.policy,
                            cfg.tool_cache_enabled,
                            cfg.trust_backend_read_effects,
                            false,
                        )
                    };
                    let obj = report.to_json();
                    Ok((obj.to_string(), Some(obj)))
                };
                (result, None)
            }
            "branch_create" | "branch_list" | "branch_switch" | "branch_drop" => {
                let res = Self::handle_branch_tool(name, &args, cfg, contract, gateway).await;
                (res, None)
            }
            other => match (
                gateway.memory,
                crate::mcp_memory::MemoryOp::from_tool(other),
            ) {
                (Some(memory), Some(op)) => {
                    let call = crate::mcp_memory::MemoryCall {
                        cfg,
                        pool: gateway.pool,
                        policy: gateway.policy,
                        peer: gateway.peer,
                        tenant: gateway.tenant,
                        principal: gateway.principal,
                        read_only,
                    };
                    // The result object is both the text (as JSON) and the
                    // structured content.
                    let result = memory
                        .call(op, &args, &call)
                        .await
                        .map(|object| (object.to_string(), Some(object)))
                        .map_err(|refusal| refusal.message);
                    (result, None)
                }
                _ => (Err(format!("unknown tool: {}", other)), None),
            },
        };

        #[cfg(feature = "oads")]
        if let (Some(reg), Some(ctx)) = (gateway.policy.oads_registry(), gateway.oads_ctx.as_ref())
        {
            if reg.has_mcp_hooks() {
                gateway
                    .oads_out_headers
                    .lock()
                    .extend(reg.run_mcp_after_tool_call(ctx, name, result.is_ok()));
            }
        }
        let mut result = match result {
            Ok((text, structured)) => {
                tracing::info!(tool = %name, principal = %gateway.principal, "MCP tool call ok");
                let mut result =
                    json!({ "content": [{ "type": "text", "text": text }], "isError": false });
                if let Some(structured) = structured {
                    result["structuredContent"] = structured;
                }
                result
            }
            Err(e) => {
                tracing::info!(tool = %name, principal = %gateway.principal, error = %e,
                    "MCP tool call error");
                // Tool errors are reported in-band (isError) per MCP, not as a
                // protocol error, so the agent can read + self-correct.
                json!({ "content": [{ "type": "text", "text": e }], "isError": true })
            }
        };
        // The tool cache's outcome (hit, age, stored, skip reason): never
        // text derived from data. Absent with the cache off.
        if let Some(meta) = meta {
            result["_meta"] = meta;
        }
        rpc_ok(id, result)
    }

    /// Run a cacheable tool's statement on the gateway's default database (tests).
    #[cfg(all(test, feature = "query-cache"))]
    async fn run_tool(
        cfg: &McpConfig,
        gateway: &Gateway<'_>,
        sql: &str,
        read_only: bool,
        tool: CachedTool,
        fresh: bool,
    ) -> (std::result::Result<ToolOutput, String>, Option<Value>) {
        Self::run_tool_on_db(
            cfg,
            gateway,
            sql,
            DbTargetRef {
                db: cfg.backend_database.as_deref(),
                on_branch: false,
            },
            read_only,
            (tool, fresh),
        )
        .await
    }

    /// Run a cacheable tool's statement: the request policies, then the tool
    /// cache when it runs on the base database (keyed by owner, tool and the
    /// final statement), else the backend. Sandbox branch calls bypass the
    /// shared base-database tool cache so branch mutations never collide with
    /// base-database cached reads.
    async fn run_tool_on_db(
        cfg: &McpConfig,
        gateway: &Gateway<'_>,
        sql: &str,
        db_target: DbTargetRef<'_>,
        read_only: bool,
        cache_call: (CachedTool, bool),
    ) -> (std::result::Result<ToolOutput, String>, Option<Value>) {
        let (tool, fresh) = cache_call;
        let (final_sql, _rate_guard) =
            match Self::prepare_sql_on_db(cfg, gateway, sql, db_target.db).await {
                Ok(prepared) => prepared,
                Err(denied) => return (Err(denied), None),
            };
        let fresh = fresh || gateway.min_lsn.is_some();
        #[cfg(feature = "query-cache")]
        if !db_target.on_branch {
            if let Some(cache) = gateway.cache.filter(|_| cfg.tool_cache_on()) {
                let owner = crate::mcp_cache::Owner::new(
                    gateway.principal.clone(),
                    gateway.tenant.map(|t| t.0.as_str()),
                );
                let (result, outcome) = cache
                    .serve(&owner, tool, &final_sql, fresh, || async {
                        Self::execute_sql_on_db(cfg, gateway, &final_sql, db_target.db, read_only)
                            .await
                            .map(render_result)
                    })
                    .await;
                return (result, Some(outcome.meta()));
            }
        }
        let _ = (tool, fresh, db_target.on_branch);
        (
            Self::execute_sql_on_db(cfg, gateway, &final_sql, db_target.db, read_only)
                .await
                .map(render_result),
            None,
        )
    }

    /// The database a tool call runs on: the branch it names, else the
    /// caller's switched branch, else the gateway's own. A branch is checked on
    /// the server first ([`crate::branch::BranchManager::verify`]).
    async fn resolve_call_database(
        cfg: &McpConfig,
        contract: Option<&AgentContract>,
        gateway: &Gateway<'_>,
        explicit_branch: Option<&str>,
    ) -> std::result::Result<DbTargetOwned, String> {
        if let Some(branch) = explicit_branch {
            check_branch_tools(cfg, contract)?;
            let mgr = gateway
                .policy
                .branch_manager()
                .ok_or("branch databases are not configured on this gateway")?;
            let base = cfg.backend_database.as_deref();
            mgr.verify(gateway.pool, branch, base).await?;
            let owner = branch_owner_key(gateway);
            return Ok(DbTargetOwned {
                db: mgr.resolve_database(&owner, Some(branch), base)?,
                on_branch: true,
            });
        }
        if branch_tools_allowed(cfg, contract) {
            if let Some(mgr) = gateway.policy.branch_manager() {
                let owner = branch_owner_key(gateway);
                let active = mgr.active_branch(&owner);
                if let Some(branch) = &active {
                    mgr.verify(gateway.pool, branch, cfg.backend_database.as_deref())
                        .await?;
                }
                let on_branch = active.is_some();
                let resolved =
                    mgr.resolve_database(&owner, None, cfg.backend_database.as_deref())?;
                return Ok(DbTargetOwned {
                    db: resolved,
                    on_branch,
                });
            }
        }
        Ok(DbTargetOwned {
            db: cfg.backend_database.clone(),
            on_branch: false,
        })
    }

    async fn handle_branch_tool(
        name: &str,
        args: &Value,
        cfg: &McpConfig,
        contract: Option<&AgentContract>,
        gateway: &Gateway<'_>,
    ) -> std::result::Result<ToolOutput, String> {
        check_branch_tools(cfg, contract)?;
        let fallback_mgr;
        let mgr: &crate::branch::BranchManager = match gateway.policy.branch_manager() {
            Some(m) => m.as_ref(),
            None => {
                let base_db = cfg
                    .backend_database
                    .clone()
                    .unwrap_or_else(|| "postgres".to_string());
                let bcfg = crate::config::BranchConfig {
                    enabled: true,
                    backend_host: cfg.backend_host.clone(),
                    backend_port: cfg.backend_port,
                    admin_user: cfg.backend_user.clone(),
                    admin_password: cfg.backend_password.clone(),
                    admin_database: "postgres".to_string(),
                    base_database: base_db,
                    ..crate::config::BranchConfig::default()
                };
                let (mode, tls_cfg) = gateway.policy.backend_tls();
                fallback_mgr = crate::branch::BranchManager::new(bcfg).with_tls(mode, tls_cfg);
                &fallback_mgr
            }
        };
        let owner = branch_owner_key(gateway);
        let obj = match name {
            "branch_create" => {
                let branch_name = args
                    .get("name")
                    .and_then(|v| v.as_str())
                    .map(str::trim)
                    .unwrap_or("");
                if branch_name.is_empty() {
                    return Err("missing 'name'".to_string());
                }
                check_branch_name(branch_name)?;
                let base = args
                    .get("base")
                    .and_then(|v| v.as_str())
                    .map(str::trim)
                    .filter(|s| !s.is_empty());
                let target = mgr.create(branch_name, base).await?;
                json!({
                    "created": true,
                    "branch": target.branch,
                    "base_database": target.base_database,
                    "target_database": target.target_database,
                    "nano_target": target.nano_target,
                })
            }
            "branch_list" => {
                let branches = mgr.list().await?;
                json!({
                    "branches": branches,
                    "active_branch": mgr.active_branch(&owner),
                    "base_database": mgr.config().base_database,
                })
            }
            "branch_switch" => {
                let branch_name = args
                    .get("name")
                    .and_then(|v| v.as_str())
                    .map(str::trim)
                    .filter(|s| !s.is_empty());
                let base = cfg.backend_database.as_deref();
                if let Some(branch) = branch_name {
                    mgr.verify(gateway.pool, branch, base).await?;
                }
                let target = mgr.switch(&owner, branch_name, base)?;
                json!({
                    "switched": true,
                    "branch": target.branch,
                    "base_database": target.base_database,
                    "target_database": target.target_database,
                    "nano_target": target.nano_target,
                })
            }
            "branch_drop" => {
                let branch_name = args
                    .get("name")
                    .and_then(|v| v.as_str())
                    .map(str::trim)
                    .unwrap_or("");
                if branch_name.is_empty() {
                    return Err("missing 'name'".to_string());
                }
                check_branch_name(branch_name)?;
                mgr.drop(branch_name).await?;
                json!({
                    "dropped": true,
                    "branch": branch_name,
                })
            }
            _ => return Err(format!("unknown branch tool: {name}")),
        };
        Ok((obj.to_string(), Some(obj)))
    }

    /// Gate a SQL statement: when an agent contract is configured, validate
    /// against it and return a structured JSON repair hint on violation;
    /// otherwise apply the plain read-only guardrail.
    ///
    /// Both the contract path and the read-only path historically inspected
    /// only the leading verb of the string, which two shapes bypass:
    ///
    /// 1. multi-statement batches (`SELECT 1; DROP TABLE t`) — PostgreSQL's
    ///    simple-query protocol runs every `;`-separated statement, so the
    ///    trailing write executes even though the head is a SELECT; this also
    ///    defeats contract verb/table allow-lists.
    /// 2. data-modifying CTEs (`WITH x AS (INSERT ... RETURNING *) SELECT ...`)
    ///    — the head is WITH but the statement writes.
    ///
    /// We close both here (a lexical guard) and again in `execute_sql_on_db`,
    /// where the server refuses every write of a read-only call. Comments
    /// before the statement are skipped, and an `EXPLAIN ANALYZE` is judged as
    /// the statement it runs.
    fn check_policy(
        cfg: &McpConfig,
        contract: Option<&AgentContract>,
        sql: &str,
    ) -> std::result::Result<(), String> {
        let stmt = one_statement(sql)?;
        if effective_read_only(cfg, contract) && agent_contract::controls_transaction(stmt) {
            return Err("transaction control refused: the MCP gateway or this \
                        agent's contract is read-only"
                .to_string());
        }
        let changes_in_with = |stmt: &str| {
            has_data_modifying_cte(stmt)
                || agent_contract::analyzed_statement(stmt).is_some_and(has_data_modifying_cte)
        };
        if let Some(c) = contract {
            agent_contract::validate(stmt, c).map_err(|v| v.to_json())?;
            // `validate` covers the leading-verb write case but not a
            // data-modifying CTE, so backstop that for a read-only contract.
            if c.read_only && changes_in_with(stmt) {
                return Err("write via data-modifying CTE refused: this agent \
                            contract is read-only"
                    .to_string());
            }
            Ok(())
        } else if cfg.read_only
            && (is_write_sql(stmt)
                || agent_contract::analyzed_statement(stmt).is_some_and(is_write_sql)
                || changes_in_with(stmt))
        {
            Err("write/DDL refused: the MCP gateway is read-only".to_string())
        } else {
            Ok(())
        }
    }

    /// [`Self::check_policy`] for the text of the `explain` tool, which stands
    /// after an `EXPLAIN` and may begin with its options: the statement they
    /// apply to is judged, as if it were to run.
    fn check_explain_policy(
        cfg: &McpConfig,
        contract: Option<&AgentContract>,
        sql: &str,
    ) -> std::result::Result<(), String> {
        let (explained, _) = agent_contract::explained_statement(one_statement(sql)?);
        Self::check_policy(cfg, contract, explained)
    }

    /// Connect to the configured backend, run one statement, return rows.
    ///
    /// When `read_only` is set, the statement runs between `BEGIN READ ONLY`
    /// and `ROLLBACK` of the proxy, and it is sent with the extended protocol,
    /// where the server takes exactly one statement. This is the hard backstop
    /// behind the lexical guard: the server refuses writes, the one statement
    /// cannot both leave the transaction and write, and nothing it changed is
    /// kept, a session setting included.
    ///
    /// Known limitation: a function can act outside the transaction (a
    /// `dblink` connection, `pg_terminate_backend`, server files). Constrain
    /// the gateway's backend role if that matters for your deployment.
    async fn run_sql_on_db(
        cfg: &McpConfig,
        gateway: &Gateway<'_>,
        sql: &str,
        target_db: Option<&str>,
        read_only: bool,
    ) -> std::result::Result<BoundedQueryResult, String> {
        let (sql, _rate_guard) = Self::prepare_sql_on_db(cfg, gateway, sql, target_db).await?;
        Self::execute_sql_on_db(cfg, gateway, &sql, target_db, read_only).await
    }

    /// The statement as the backend will run it. H-06: the PG-wire rate
    /// limit and rewrite rules apply to tool calls too (after the read-only
    /// guard saw the raw SQL), then the request tenant's row filter. Runs
    /// before the tool cache is consulted, so a hit consumes a rate-limit
    /// token too and a refused statement never reaches the cache.
    async fn prepare_sql_on_db<'s>(
        cfg: &McpConfig,
        gateway: &Gateway<'_>,
        sql: &'s str,
        target_db: Option<&str>,
    ) -> std::result::Result<(Cow<'s, str>, crate::gateway_policy::GatewayGuard), String> {
        let policy = gateway.policy;
        let effective_user = if cfg.use_proxy_auth {
            gateway.principal.as_ref()
        } else {
            cfg.backend_user.as_str()
        };
        policy
            .check_hba(cfg.enforce_hba, gateway.peer, effective_user, target_db)
            .map_err(|denied| denied.to_string())?;
        policy.observe_sql(sql, gateway.tenant);
        let guard = policy
            .admit_request_guarded(RequestIdentity {
                peer: gateway.peer,
                user: effective_user,
                database: target_db,
                tenant: gateway.tenant,
                sql: Some(sql),
            })
            .await
            .map_err(|denied| denied.to_string())?;
        let rewritten = policy.rewrite(sql);
        let filtered = policy
            .tenant_sql(&rewritten, gateway.tenant)
            .map_err(|denied| denied.to_string())?;
        // Borrowed: the tenant filter left the rewritten text as it was.
        let filtered = match filtered {
            Cow::Borrowed(_) => None,
            Cow::Owned(text) => Some(text),
        };
        let text = match filtered {
            Some(text) => Cow::Owned(text),
            None => rewritten,
        };
        Ok((text, guard))
    }

    /// Run the final statement ([`Self::prepare_sql_on_db`]) on the backend: the
    /// circuit breaker (only now, so a cache hit needs no backend), the
    /// pooled connection, the read-only transaction and the bounded read.
    async fn execute_sql_on_db(
        cfg: &McpConfig,
        gateway: &Gateway<'_>,
        sql: &str,
        target_db: Option<&str>,
        read_only: bool,
    ) -> std::result::Result<BoundedQueryResult, String> {
        let (pool, policy) = (gateway.pool, gateway.policy);
        policy
            .await_switchover(sql, false, Duration::from_millis(cfg.query_timeout_ms))
            .await
            .map_err(|denied| denied.to_string())?;
        let node = format!("{}:{}", cfg.backend_host, cfg.backend_port);
        // Held for the call: a half-open circuit's probe slot.
        let _node_admission = policy
            .check_node(&node)
            .map_err(|denied| denied.to_string())?;
        // `[multi_tenancy]` active-query cap: taken here, where the call runs
        // SQL on the backend, so a tool-cache hit (which needs no backend)
        // takes none; held until this call's result is built, released on
        // every path.
        let _query_permit = policy
            .admit_tenant_query(gateway.tenant)
            .await
            .map_err(|denied| denied.to_string())?;
        let effective_user = if cfg.use_proxy_auth {
            gateway.principal.as_ref()
        } else {
            cfg.backend_user.as_str()
        };
        let (buser, bpassword) = match gateway.backend_auth {
            Some((role, pwd)) => (role.clone(), Some(pwd.clone())),
            None => (cfg.backend_user.clone(), cfg.backend_password.clone()),
        };
        let (tls_mode, tls_config) = policy.backend_tls();
        let bcfg = BackendConfig {
            host: cfg.backend_host.clone(),
            port: cfg.backend_port,
            user: buser,
            password: bpassword,
            database: target_db.map(str::to_string),
            application_name: Some("heliosproxy-mcp".to_string()),
            tls_mode,
            connect_timeout: Duration::from_secs(5),
            query_timeout: Duration::from_millis(cfg.query_timeout_ms),
            tls_config,
        };
        let mut client = match pool.acquire(&bcfg).await {
            Ok(c) => c,
            Err(e) => {
                policy.record(&node, false, &e.to_string());
                return Err(format!("backend connect: {}", e));
            }
        };
        if read_only {
            if let Err(e) = client.execute("BEGIN READ ONLY").await {
                let backend_fault = matches!(&e, crate::backend::BackendError::Closed)
                    || matches!(
                        &e,
                        crate::backend::BackendError::Io(io_err)
                            if io_err.kind() != std::io::ErrorKind::TimedOut
                    );
                if backend_fault {
                    policy.record(&node, false, &e.to_string());
                } else {
                    policy.record(&node, true, client.last_error_sqlstate().unwrap_or(""));
                }
                pool.discard(client);
                return Err(format!("failed to enforce read-only mode: {}", e));
            }
        }
        let started = policy.has_analytics().then(std::time::Instant::now);
        let on_base_db = target_db == cfg.backend_database.as_deref();
        let mirror_flip_epoch = (!read_only && on_base_db)
            .then(|| policy.mirror_flip_epoch())
            .flatten();
        let (max_rows, max_bytes) = (cfg.max_result_rows, cfg.max_result_bytes);
        let res = if read_only {
            client
                .query_bound_bounded(sql, &[], max_rows, max_bytes)
                .await
        } else {
            client.simple_query_bounded(sql, max_rows, max_bytes).await
        };
        // C-02: a write retires the cached reads of its tables, whatever the
        // outcome (a statement that timed out may still commit).
        policy
            .note_statement(sql, crate::gateway_policy::GatewayKind::Mcp)
            .await;
        let db_label = target_db.unwrap_or("");
        match res {
            Ok(bounded) => {
                policy.record(&node, true, "");
                if !read_only
                    && on_base_db
                    && policy.has_mirror()
                    && crate::mirror::is_mirror_write_sql(sql)
                {
                    policy.offer_gateway_write(sql, Vec::new(), mirror_flip_epoch);
                }
                if let Some(started) = started {
                    policy.record_analytics(crate::gateway_policy::GatewayAnalyticsSample {
                        sql,
                        node: &node,
                        user: effective_user,
                        database: db_label,
                        peer: gateway.peer,
                        duration: started.elapsed(),
                        rows: bounded.result.rows.len() as u64,
                        error: None,
                    });
                }
                // Only a session-neutral statement's connection is pooled
                // (H-06), after a read-only one once the server reports that
                // no transaction is left (`ReadyForQuery` ends with its
                // status). A capped result leaves the connection in sync.
                let idle = !read_only
                    || matches!(
                        client.simple_query_wire("ROLLBACK", usize::MAX).await,
                        Ok(Some((wire, _))) if wire.last() == Some(&b'I')
                    );
                if idle && crate::gateway_pool::statement_is_session_neutral(sql) {
                    pool.release(&bcfg, client);
                } else {
                    pool.discard(client);
                }
                if bounded.truncation.is_truncated() {
                    RESULTS_TRUNCATED.fetch_add(1, Ordering::Relaxed);
                }
                Ok(bounded)
            }
            Err(e) => {
                let sqlstate = client.last_error_sqlstate().map(str::to_string);
                let backend_fault = matches!(&e, crate::backend::BackendError::Closed)
                    || matches!(
                        &e,
                        crate::backend::BackendError::Io(io_err)
                            if io_err.kind() != std::io::ErrorKind::TimedOut
                    );
                if backend_fault {
                    policy.record(&node, false, &e.to_string());
                } else {
                    policy.record(&node, true, sqlstate.as_deref().unwrap_or(""));
                }
                if let Some(started) = started {
                    let err_text = sqlstate.unwrap_or_else(|| e.to_string());
                    policy.record_analytics(crate::gateway_policy::GatewayAnalyticsSample {
                        sql,
                        node: &node,
                        user: effective_user,
                        database: db_label,
                        peer: gateway.peer,
                        duration: started.elapsed(),
                        rows: 0,
                        error: Some(&err_text),
                    });
                }
                pool.discard(client);
                Err(format!("{}", e))
            }
        }
    }

    async fn write_http<W>(
        writer: &mut ResponseWriter<W>,
        status: u16,
        content_type: &str,
        body: &[u8],
    ) -> Result<()>
    where
        W: tokio::io::AsyncWrite + Unpin,
    {
        Self::write_http_with_headers(writer, status, content_type, "", body).await
    }

    async fn write_http_with_headers<W>(
        writer: &mut ResponseWriter<W>,
        status: u16,
        content_type: &str,
        extra_headers: &str,
        body: &[u8],
    ) -> Result<()>
    where
        W: tokio::io::AsyncWrite + Unpin,
    {
        let (writer, extra_headers) = writer.answer(status, extra_headers);
        let head = format!(
            "HTTP/1.1 {} {}\r\nContent-Type: {}\r\nContent-Length: {}\r\n{}Connection: close\r\n\r\n",
            status,
            crate::http_util::reason_phrase(status),
            content_type,
            body.len(),
            extra_headers,
        );
        crate::http_util::write_response_bounded(writer, head.as_bytes(), body, "MCP write").await
    }
}

/// How a JSON-RPC response says that the request failed, without its message,
/// which can quote the statement.
#[cfg(feature = "observability")]
fn rpc_failure(response: &Value) -> Option<String> {
    if let Some(code) = response["error"]["code"].as_i64() {
        return Some(format!("JSON-RPC error {code}"));
    }
    (response["result"]["isError"] == true).then(|| "MCP tool error".to_string())
}

#[derive(Debug, Clone, Copy)]
struct DbTargetRef<'a> {
    db: Option<&'a str>,
    on_branch: bool,
}

#[derive(Debug, Clone)]
struct DbTargetOwned {
    db: Option<String>,
    on_branch: bool,
}

impl DbTargetOwned {
    fn as_ref(&self) -> DbTargetRef<'_> {
        DbTargetRef {
            db: self.db.as_deref(),
            on_branch: self.on_branch,
        }
    }
}

fn branch_tools_allowed(cfg: &McpConfig, contract: Option<&AgentContract>) -> bool {
    cfg.branch_tools_enabled && contract.is_none_or(|c| c.allow_branch_tools)
}

fn check_branch_tools(
    cfg: &McpConfig,
    contract: Option<&AgentContract>,
) -> std::result::Result<(), String> {
    if !cfg.branch_tools_enabled {
        return Err("branch tools are disabled ([mcp] branch_tools_enabled = false)".to_string());
    }
    if contract.is_some_and(|c| !c.allow_branch_tools) {
        return Err(
            "branch tools refused: agent contract does not allow branch tools \
             (allow_branch_tools = false)"
                .to_string(),
        );
    }
    Ok(())
}

/// Refuse a name no branch can have. A read-only gateway may create and drop
/// branches when the operator enabled the branch tools: they reach no other
/// database (see [`crate::branch::BRANCH_MARK`]).
fn check_branch_name(branch: &str) -> std::result::Result<(), String> {
    if !crate::branch::valid_branch_name(branch) {
        return Err(format!(
            "invalid branch name {branch:?} (must match [A-Za-z0-9_-]{{1,63}})"
        ));
    }
    Ok(())
}

fn branch_owner_key(gateway: &Gateway<'_>) -> String {
    match gateway.tenant {
        Some(t) => format!("{}@{}", gateway.principal, t.0),
        None => gateway.principal.to_string(),
    }
}

fn branch_tool_defs() -> Vec<Value> {
    vec![
        json!({
            "name": "branch_create",
            "description": "Create an isolated sandbox branch database from the base template ([A-Za-z0-9_-]{1,63}).",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "name": { "type": "string", "description": "Branch name ([A-Za-z0-9_-]{1,63})" },
                    "base": { "type": "string", "description": "Optional parent/template database override" }
                },
                "required": ["name"]
            }
        }),
        json!({
            "name": "branch_list",
            "description": "List available sandbox branch databases and this caller's active switched branch.",
            "inputSchema": { "type": "object", "properties": {} }
        }),
        json!({
            "name": "branch_switch",
            "description": "Switch this caller's active MCP database target to a sandbox branch (or omit/empty 'name' to reset to the base database).",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "name": { "type": "string", "description": "Branch name to activate, or empty string to reset to base database" }
                }
            }
        }),
        json!({
            "name": "branch_drop",
            "description": "Drop a sandbox branch database (base and maintenance databases are protected).",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "name": { "type": "string", "description": "Branch name ([A-Za-z0-9_-]{1,63})" }
                },
                "required": ["name"]
            }
        }),
    ]
}

/// The `query` / `explain` guard of the memory tools: with them on, a
/// statement that names the memory table is refused, so an agent cannot read
/// or change other owners' rows with SQL of its own (defense in depth; the
/// boundary is a `memory_backend_user` that alone holds the table).
fn memory_table_guard(gateway: &Gateway<'_>, sql: &str) -> std::result::Result<(), String> {
    match gateway.memory {
        Some(memory) if memory.names_table(sql) => Err(
            "statements that name the MCP memory table are refused: use the memory_* tools"
                .to_string(),
        ),
        _ => Ok(()),
    }
}

fn rpc_ok(id: Value, result: Value) -> Value {
    json!({ "jsonrpc": "2.0", "id": id, "result": result })
}

fn rpc_error(id: Value, code: i32, message: &str) -> Value {
    json!({ "jsonrpc": "2.0", "id": id, "error": { "code": code, "message": message } })
}

/// Render a bounded tool result: the text table, plus `structuredContent` only
/// when a cap cut it (`truncated`, `rows_returned`, `row_limit_hit`,
/// `byte_limit_hit`). An untruncated result carries no extra fields.
fn render_result(b: BoundedQueryResult) -> (String, Option<Value>) {
    let mut text = format_result(&b.result);
    if !b.truncation.is_truncated() {
        return (text, None);
    }
    let reason = match (b.truncation.row_limit_hit, b.truncation.byte_limit_hit) {
        (true, true) => "row and byte",
        (true, false) => "row",
        _ => "byte",
    };
    let rows_returned = b.result.rows.len();
    text.push_str(&format!(
        "\n(truncated: the {reason} limit was reached; the first {rows_returned} rows are shown)"
    ));
    (
        text,
        Some(json!({
            "truncated": true,
            "rows_returned": rows_returned,
            "row_limit_hit": b.truncation.row_limit_hit,
            "byte_limit_hit": b.truncation.byte_limit_hit,
        })),
    )
}

/// Render a QueryResult as a compact text table for the agent.
fn format_result(r: &QueryResult) -> String {
    if r.columns.is_empty() {
        return r.command_tag.clone();
    }
    let header: Vec<&str> = r.columns.iter().map(|c| c.name.as_str()).collect();
    let mut out = String::new();
    out.push_str(&header.join(" | "));
    out.push('\n');
    for row in &r.rows {
        let cells: Vec<String> = row
            .iter()
            .map(|v| match v {
                TextValue::Null => "NULL".to_string(),
                TextValue::Text(s) => s.clone(),
            })
            .collect();
        out.push_str(&cells.join(" | "));
        out.push('\n');
    }
    out.push_str(&format!("({} rows)", r.rows.len()));
    out
}

/// The one statement of `sql`, without comments before it. A batch is refused
/// whatever the mode: its second statement would bypass the read-only check
/// and the contract's lists.
fn one_statement(sql: &str) -> std::result::Result<&str, String> {
    let stmts = split_statements(sql);
    if stmts.len() > 1 {
        return Err("multiple SQL statements are not permitted over the MCP \
                    gateway; send one statement per call"
            .to_string());
    }
    // None for an empty text.
    let stmt = stmts.first().copied().unwrap_or(sql);
    Ok(crate::protocol::skip_leading_comments(stmt).trim())
}

/// First-keyword write/DDL detection (read-only guardrail), past comments.
/// `SET`/`RESET` are included: a read-only call has no session to set.
fn is_write_sql(sql: &str) -> bool {
    use crate::protocol::starts_with_ci;
    let s = crate::protocol::skip_leading_comments(sql);
    for kw in [
        "INSERT", "UPDATE", "DELETE", "CREATE", "DROP", "ALTER", "TRUNCATE", "GRANT", "REVOKE",
        "COPY", "MERGE", "CALL", "DO", "VACUUM", "REINDEX", "CLUSTER", "LOCK", "COMMENT", "SET",
        "RESET",
    ] {
        if starts_with_ci(s, kw) {
            return true;
        }
    }
    false
}

/// Effective read-only decision for the gateway: its own `read_only` OR a
/// read-only agent contract. Both the lexical guard (`has_data_modifying_cte`
/// application in `check_policy`) and the read-only transaction of
/// `execute_sql_on_db` key off this. Pure so it can be unit-tested without a backend.
fn effective_read_only(cfg: &McpConfig, contract: Option<&AgentContract>) -> bool {
    cfg.read_only || contract.is_some_and(|c| c.read_only)
}

#[inline]
fn is_word_byte(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'_'
}

/// PostgreSQL identifier-continuation byte: `[A-Za-z0-9_$]` AND every high-bit
/// byte `0x80..=0xFF` (any UTF-8 byte of a non-ASCII identifier char such as
/// `é`). Distinct from `is_word_byte` because `$` and the multibyte range are
/// identifier-continuation chars but NOT valid dollar-quote tag bytes nor
/// keyword-boundary word chars. Used ONLY by the dollar-quote-open
/// token-boundary gates: a `$` opens a dollar quote only when it STARTS a token,
/// and PG's lexer keeps `$` inside a running identifier — `a$$b$$` AND `é$$` are
/// each ONE identifier, not a `$$…` dollar quote — so a `$` preceded by another
/// `$` OR by a multibyte identifier byte must NOT be treated as an opener.
/// Omitting the high-bit range reopens the statement-splitter under-count for a
/// multibyte-led alias (`SELECT 1 AS é$$ ; DROP TABLE t`). Mirrors the `< 0x80`
/// multibyte guard already used in `skip_single_quoted`.
#[inline]
fn is_ident_cont(b: u8) -> bool {
    is_word_byte(b) || b == b'$' || b >= 0x80
}

/// `bytes[i]` is `'` — return the index just past the closing quote (or
/// end-of-input if unterminated). `''` is an in-string escape, not a close.
///
/// If the string is an escape-string (`E'…'` / `e'…'` — a standalone `E`
/// immediately before the quote), a backslash escapes the next byte, so `\'`
/// does NOT close the string. Regular strings are treated as
/// standard-conforming (PostgreSQL's default: backslash is literal, only `''`
/// escapes), which is what the MCP gateway's fresh backend sessions use.
///
/// Detecting the `E` prefix EXACTLY matters for safety: a false positive would
/// skip a real closing quote and could hide a top-level `;` (an under-count →
/// bypass). So we require the preceding byte to be `E`/`e` AND the byte before
/// THAT to be an ASCII non-word boundary — a multibyte identifier char before
/// `E` (`éE'…'`, where `éE` is one identifier) is deliberately NOT treated as
/// an escape-string, which at worst over-rejects (fail-closed, safe).
fn skip_single_quoted(bytes: &[u8], i: usize) -> usize {
    let escape_string = i >= 1
        && (bytes[i - 1] == b'E' || bytes[i - 1] == b'e')
        && (i < 2 || (bytes[i - 2] < 0x80 && !is_word_byte(bytes[i - 2])));
    let mut j = i + 1;
    while j < bytes.len() {
        match bytes[j] {
            b'\\' if escape_string => {
                j += 2; // backslash escapes the next byte in an E'…' string
                continue;
            }
            b'\'' => {
                if j + 1 < bytes.len() && bytes[j + 1] == b'\'' {
                    j += 2; // doubled quote → literal, stay in string
                    continue;
                }
                return j + 1;
            }
            _ => j += 1,
        }
    }
    bytes.len()
}

/// `bytes[i]` is `"` — return the index just past the closing quote (or
/// end-of-input if unterminated). `""` is an in-identifier escape.
fn skip_double_quoted(bytes: &[u8], i: usize) -> usize {
    let mut j = i + 1;
    while j < bytes.len() {
        if bytes[j] == b'"' {
            if j + 1 < bytes.len() && bytes[j + 1] == b'"' {
                j += 2;
                continue;
            }
            return j + 1;
        }
        j += 1;
    }
    bytes.len()
}

/// `bytes[i..]` starts a `--` line comment — return the index of the
/// line end that terminates it, `\n` or `\r` (or end-of-input).
fn skip_line_comment(bytes: &[u8], i: usize) -> usize {
    let mut j = i + 2;
    while j < bytes.len() && !matches!(bytes[j], b'\n' | b'\r') {
        j += 1;
    }
    j
}

/// `bytes[i..]` starts a `/*` block comment — return the index just past the
/// matching `*/`. Postgres block comments NEST, so depth is tracked.
fn skip_block_comment(bytes: &[u8], i: usize) -> usize {
    let mut depth = 0usize;
    let mut j = i;
    while j + 1 < bytes.len() {
        if bytes[j] == b'/' && bytes[j + 1] == b'*' {
            depth += 1;
            j += 2;
        } else if bytes[j] == b'*' && bytes[j + 1] == b'/' {
            depth -= 1;
            j += 2;
            if depth == 0 {
                return j;
            }
        } else {
            j += 1;
        }
    }
    bytes.len()
}

/// If a dollar-quoted string opens at `i` (`bytes[i]` is `$`), return the
/// index just past its matching closing delimiter; else `None`. Handles the
/// empty tag (`$$...$$`) and named tags (`$tag$...$tag$`). A tag follows
/// identifier rules (starts with a letter/underscore, then alphanumerics/
/// underscores), so `$1` (a parameter placeholder) is NOT a dollar quote.
fn skip_dollar_quoted(bytes: &[u8], i: usize) -> Option<usize> {
    let mut j = i + 1;
    // Parse an optional tag between the two `$`s.
    if j < bytes.len() && bytes[j] != b'$' {
        let c = bytes[j];
        if !(c.is_ascii_alphabetic() || c == b'_') {
            return None; // first tag char must not be a digit / symbol
        }
        j += 1;
        while j < bytes.len() && bytes[j] != b'$' {
            if !is_word_byte(bytes[j]) {
                return None; // invalid tag char → not a dollar quote
            }
            j += 1;
        }
    }
    if j >= bytes.len() || bytes[j] != b'$' {
        return None; // no closing `$` for the opening tag
    }
    let tag = &bytes[i..=j]; // includes both delimiting `$`s
    let mut k = j + 1;
    while k + tag.len() <= bytes.len() {
        if &bytes[k..k + tag.len()] == tag {
            return Some(k + tag.len());
        }
        k += 1;
    }
    Some(bytes.len()) // unterminated → consume to end
}

/// Split `sql` on top-level `;`, skipping semicolons that fall inside
/// single-quoted strings, double-quoted identifiers, dollar-quoted strings,
/// line comments (`-- …` up to `\n` or `\r`), and (nested) block comments (`/* … */`).
/// Returns trimmed, non-empty statement slices, so a trailing `;` does not
/// produce an empty final statement.
fn split_statements(sql: &str) -> Vec<&str> {
    let bytes = sql.as_bytes();
    let mut out = Vec::new();
    let mut start = 0usize;
    let mut i = 0usize;
    while i < bytes.len() {
        match bytes[i] {
            b'\'' => i = skip_single_quoted(bytes, i),
            b'"' => i = skip_double_quoted(bytes, i),
            b'-' if i + 1 < bytes.len() && bytes[i + 1] == b'-' => i = skip_line_comment(bytes, i),
            b'/' if i + 1 < bytes.len() && bytes[i + 1] == b'*' => i = skip_block_comment(bytes, i),
            // A `$` only opens a dollar-quote when it STARTS a token. PostgreSQL's
            // lexer treats `$` as an identifier-continuation char (ident_cont =
            // [A-Za-z_0-9$]), so `a$x$` AND `a$$b$$` lex as SINGLE identifiers,
            // not as dollar-quote delimiters. The gate must therefore reject a `$`
            // preceded by ANY ident_cont byte — INCLUDING another `$` (that is why
            // `is_ident_cont`, not `is_word_byte`, is used here): otherwise the
            // second `$` of `a$$b$$` is misread as a tag opener, `skip_dollar_quoted`
            // runs off to EOF, and a real top-level `;` is hidden (e.g.
            // `SELECT 1 AS a$$b$$ ; DROP TABLE t` would under-count to one statement).
            b'$' if i == 0 || !is_ident_cont(bytes[i - 1]) => match skip_dollar_quoted(bytes, i) {
                Some(end) => i = end,
                None => i += 1,
            },
            b';' => {
                let seg = sql[start..i].trim();
                if !seg.is_empty() {
                    out.push(seg);
                }
                start = i + 1;
                i += 1;
            }
            _ => i += 1,
        }
    }
    let seg = sql[start..].trim();
    if !seg.is_empty() {
        out.push(seg);
    }
    out
}

/// Does a single statement whose head is `WITH` contain a data-modifying
/// sub-statement (INSERT/UPDATE/DELETE/MERGE) in code — i.e. OUTSIDE string
/// literals, quoted identifiers, comments, and dollar-quoted strings? A
/// leading-verb check misses `WITH x AS (INSERT … RETURNING *) SELECT …`,
/// which writes, so this backstops it.
///
/// Only meaningful when the head is `WITH` (also `WITH RECURSIVE`); returns
/// false otherwise. Matching is whole-word (ASCII boundaries) so `insert_col`
/// / `deleted_at` do NOT match. Trade-off: a read-only WITH that mentions one
/// of these words as an UNQUOTED identifier would be conservatively rejected;
/// that favors safety and such an identifier would normally need quoting.
fn has_data_modifying_cte(stmt: &str) -> bool {
    use crate::protocol::starts_with_ci;
    if !starts_with_ci(stmt.trim_start(), "WITH") {
        return false;
    }
    let bytes = stmt.as_bytes();
    let mut i = 0usize;
    while i < bytes.len() {
        match bytes[i] {
            b'\'' => i = skip_single_quoted(bytes, i),
            b'"' => i = skip_double_quoted(bytes, i),
            b'-' if i + 1 < bytes.len() && bytes[i + 1] == b'-' => i = skip_line_comment(bytes, i),
            b'/' if i + 1 < bytes.len() && bytes[i + 1] == b'*' => i = skip_block_comment(bytes, i),
            // Same token-boundary gate as `split_statements`: only treat `$` as a
            // dollar-quote opener when it starts a token, so a `$` inside an
            // identifier cannot swallow the rest of the statement and hide an
            // INSERT/UPDATE/DELETE/MERGE keyword from this scan.
            b'$' if i == 0 || !is_ident_cont(bytes[i - 1]) => match skip_dollar_quoted(bytes, i) {
                Some(end) => i = end,
                None => i += 1,
            },
            c if c.is_ascii_alphabetic() => {
                let at_word_start = i == 0 || !is_word_byte(bytes[i - 1]);
                if at_word_start {
                    for kw in ["INSERT", "UPDATE", "DELETE", "MERGE"] {
                        if matches_keyword(bytes, i, kw.as_bytes()) {
                            return true;
                        }
                    }
                }
                i += 1;
            }
            _ => i += 1,
        }
    }
    false
}

/// Whole-word case-insensitive keyword match at `bytes[i..]`. Assumes the
/// preceding byte is already known to be a word boundary; checks the trailing
/// boundary here.
fn matches_keyword(bytes: &[u8], i: usize, kw: &[u8]) -> bool {
    let end = i + kw.len();
    if end > bytes.len() {
        return false;
    }
    if !bytes[i..end].eq_ignore_ascii_case(kw) {
        return false;
    }
    end == bytes.len() || !is_word_byte(bytes[end])
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn read_only_guardrail() {
        assert!(is_write_sql("INSERT INTO t VALUES (1)"));
        assert!(is_write_sql("  drop table t"));
        assert!(is_write_sql("CREATE TABLE t(x int)"));
        // SET/RESET are flagged so no single statement can flip the read-only GUC.
        assert!(is_write_sql("SET default_transaction_read_only=off"));
        assert!(is_write_sql("RESET default_transaction_read_only"));
        assert!(is_write_sql("reset all"));
        assert!(!is_write_sql("SELECT * FROM t"));
        assert!(!is_write_sql("  with x as (select 1) select * from x"));
    }

    fn cfg_ro(read_only: bool) -> McpConfig {
        McpConfig {
            read_only,
            ..McpConfig::default()
        }
    }

    #[test]
    fn split_statements_single_and_trailing_semicolon() {
        assert_eq!(split_statements("SELECT 1"), vec!["SELECT 1"]);
        // A trailing `;` must NOT yield an empty final statement.
        assert_eq!(split_statements("SELECT 1;"), vec!["SELECT 1"]);
        assert_eq!(
            split_statements("SELECT 1; DROP TABLE t"),
            vec!["SELECT 1", "DROP TABLE t"]
        );
        // A `--` comment ends at a carriage return too.
        assert_eq!(split_statements("SELECT 1 -- x\r; DROP TABLE t").len(), 2);
        // Whitespace / empty inputs → no statements.
        assert!(split_statements("   ").is_empty());
        assert!(split_statements(";;").is_empty());
    }

    #[test]
    fn split_statements_semicolon_inside_single_quotes() {
        assert_eq!(split_statements("SELECT ';' AS s"), vec!["SELECT ';' AS s"]);
        // '' escape keeps us inside the string across the semicolon.
        assert_eq!(
            split_statements("SELECT 'a;''b;c' AS s"),
            vec!["SELECT 'a;''b;c' AS s"]
        );
    }

    #[test]
    fn split_statements_escape_string_backslash_quote() {
        // In an E'…' escape-string, `\'` is an escaped quote (NOT a close), so a
        // `;` after it stays inside the string → ONE statement. Regressing this
        // to over-reject (the pre-fix behavior) fails closed but breaks valid
        // agents; verify it is admitted as a single statement.
        assert_eq!(
            split_statements(r"SELECT E'a\';b' AS s"),
            vec![r"SELECT E'a\';b' AS s"]
        );
        assert_eq!(
            split_statements(r"select e'x\';drop' AS s"),
            vec![r"select e'x\';drop' AS s"]
        );
        // A REGULAR (non-E) string is standard-conforming: `\` is literal, so
        // `'a\'` closes at the `'` and the `;` IS top-level → 2 statements.
        // (The `E` detection must not leak into plain strings, or a real
        // separator would be hidden — an under-count bypass.)
        assert_eq!(
            split_statements(r"SELECT 'a\'; DROP TABLE t"),
            vec![r"SELECT 'a\'", "DROP TABLE t"]
        );
        // `someE'…'` — the `E` is the tail of an identifier, not an escape-string
        // prefix, so backslash stays literal and the `'` after `\` closes.
        assert_eq!(
            split_statements(r"SELECT xE'a\'; DROP TABLE t"),
            vec![r"SELECT xE'a\'", "DROP TABLE t"]
        );
    }

    #[test]
    fn split_statements_semicolon_inside_double_quotes() {
        assert_eq!(
            split_statements(r#"SELECT 1 AS "a;b""#),
            vec![r#"SELECT 1 AS "a;b""#]
        );
    }

    #[test]
    fn split_statements_semicolon_inside_dollar_quotes() {
        assert_eq!(
            split_statements("SELECT $$a;b$$ AS s"),
            vec!["SELECT $$a;b$$ AS s"]
        );
        assert_eq!(
            split_statements("SELECT $tag$a;b$tag$ AS s"),
            vec!["SELECT $tag$a;b$tag$ AS s"]
        );
        // `$1` is a parameter, not a dollar quote — the `;` after it splits.
        assert_eq!(
            split_statements("SELECT $1; DROP TABLE t"),
            vec!["SELECT $1", "DROP TABLE t"]
        );
    }

    #[test]
    fn split_statements_dollar_in_identifier_does_not_hide_semicolon() {
        // PostgreSQL's lexer treats `$` as an identifier-continuation char, so
        // `a$x$`, `a$$`, `a$qz$` are SINGLE identifiers — the `$` does NOT open a
        // dollar quote. A guard that misreads it as a dollar-quote opener would
        // swallow the real top-level `;` and the trailing write, under-counting
        // statements and defeating the multi-statement guard.
        assert_eq!(
            split_statements("SELECT 1 AS a$x$ ; DROP TABLE t"),
            vec!["SELECT 1 AS a$x$", "DROP TABLE t"]
        );
        assert_eq!(
            split_statements("SELECT 1 AS a$$ ; DELETE FROM t"),
            vec!["SELECT 1 AS a$$", "DELETE FROM t"]
        );
        assert_eq!(
            split_statements("SELECT 1 AS a$qz$ ; TRUNCATE users"),
            vec!["SELECT 1 AS a$qz$", "TRUNCATE users"]
        );
        // The `$$<tag>$$` adjacency: a `$` PRECEDED BY another `$` is still inside
        // the identifier (ident_cont includes `$`), so `a$$b$$` is ONE identifier.
        // The gate must use is_ident_cont (not is_word_byte, which omits `$`) or
        // the second `$` is misread as a tag opener that runs to EOF and hides the
        // top-level `;` (the real read_only/allow-list bypass this test guards).
        assert_eq!(
            split_statements("SELECT 1 AS a$$b$$ ; DROP TABLE t"),
            vec!["SELECT 1 AS a$$b$$", "DROP TABLE t"]
        );
        assert_eq!(
            split_statements("SELECT 1 AS a$$x$$ ; TRUNCATE users"),
            vec!["SELECT 1 AS a$$x$$", "TRUNCATE users"]
        );
        // Multibyte-led alias: PG's ident_cont includes high-bit bytes, so `é$$`
        // is ONE identifier. The gate must treat a `$` glued after a multibyte
        // byte as still-inside-identifier, or it reopens the under-count.
        assert_eq!(
            split_statements("SELECT 1 AS é$$ ; DROP TABLE t"),
            vec!["SELECT 1 AS é$$", "DROP TABLE t"]
        );
        assert_eq!(
            split_statements("SELECT 1 AS naïve$$x$$ ; DELETE FROM t"),
            vec!["SELECT 1 AS naïve$$x$$", "DELETE FROM t"]
        );
        // Guard must not over-fire: a genuine dollar-quote (opening `$` starts a
        // token) still masks its inner `;` — both empty-tag and named-tag forms.
        assert_eq!(
            split_statements("SELECT $$a;b$$ AS s ; SELECT 2"),
            vec!["SELECT $$a;b$$ AS s", "SELECT 2"]
        );
        assert_eq!(
            split_statements("SELECT $q$a;b$q$ AS s ; SELECT 2"),
            vec!["SELECT $q$a;b$q$ AS s", "SELECT 2"]
        );
    }

    #[test]
    fn split_statements_semicolon_inside_comments() {
        assert_eq!(
            split_statements("SELECT 1 -- a;b\n"),
            vec!["SELECT 1 -- a;b"]
        );
        assert_eq!(
            split_statements("SELECT 1 /* a;b */ FROM t"),
            vec!["SELECT 1 /* a;b */ FROM t"]
        );
        // Nested block comment: the inner `*/` must not end the outer one.
        assert_eq!(
            split_statements("SELECT 1 /* a /* b;c */ d;e */ FROM t"),
            vec!["SELECT 1 /* a /* b;c */ d;e */ FROM t"]
        );
    }

    #[test]
    fn has_data_modifying_cte_detects_writes() {
        assert!(has_data_modifying_cte(
            "WITH x AS (INSERT INTO t VALUES(1) RETURNING *) SELECT * FROM x"
        ));
        assert!(has_data_modifying_cte(
            "with recursive r as (delete from t returning *) select * from r"
        ));
        // Read-only CTE: no write keyword in code.
        assert!(!has_data_modifying_cte(
            "WITH x AS (SELECT 1) SELECT * FROM x"
        ));
        // Not a WITH head → never flagged (leading-verb guard handles it).
        assert!(!has_data_modifying_cte("INSERT INTO t VALUES(1)"));
        // Word-boundary: identifiers that merely contain the words don't match.
        assert!(!has_data_modifying_cte(
            "WITH x AS (SELECT deleted_at, insert_col FROM t) SELECT * FROM x"
        ));
        // The word appearing only inside a string literal doesn't match.
        assert!(!has_data_modifying_cte(
            "WITH x AS (SELECT 'delete me' AS s) SELECT * FROM x"
        ));
        // A `$` inside an identifier must NOT be misread as a dollar-quote
        // opener; if it were, skip_dollar_quoted would consume to EOF and hide
        // the INSERT keyword, wrongly reporting the CTE as read-only.
        assert!(has_data_modifying_cte(
            "WITH t AS (SELECT 1 AS a$x$), w AS (INSERT INTO logs VALUES(1) RETURNING *) SELECT * FROM w"
        ));
        assert!(has_data_modifying_cte(
            "WITH t AS (SELECT 1 AS a$$), w AS (DELETE FROM logs RETURNING *) SELECT * FROM w"
        ));
        // The `$$<tag>$$` adjacency inside a CTE: a `$` after another `$` must not
        // open a phantom dollar-quote that swallows the INSERT (the same
        // under-count class as the split_statements bypass).
        assert!(has_data_modifying_cte(
            "WITH t AS (SELECT 1 AS a$$b$$), w AS (INSERT INTO logs VALUES(1) RETURNING *) SELECT * FROM w"
        ));
        // Genuine dollar-quote (opening `$` starts a token) still masks the
        // word inside it — no false positive.
        assert!(!has_data_modifying_cte(
            "WITH x AS (SELECT $$insert$$ AS s) SELECT * FROM x"
        ));
    }

    #[test]
    fn check_policy_read_only_rejects_bypasses() {
        let cfg = cfg_ro(true);
        for sql in [
            "SELECT 1; DROP TABLE t",
            "select 1 ; drop table t",
            // `$`-in-identifier under-count bypasses: these must still split to
            // 2 and trip the multi-statement guard.
            "SELECT 1 AS a$x$ ; DROP TABLE t",
            "SELECT 1 AS a$$ ; TRUNCATE users",
            "SELECT 1 AS a$$b$$ ; DROP TABLE t",
            "SELECT 1 AS a$$x$$ ; DELETE FROM t",
            "SELECT 1 AS é$$ ; DROP TABLE t",
            "SELECT 1 AS a$x$ ; COMMIT ; SET default_transaction_read_only=off ; INSERT INTO t VALUES(1)",
            "WITH x AS (INSERT INTO t VALUES(1) RETURNING *) SELECT * FROM x",
            "with recursive r as (delete from t returning *) select * from r",
            "SET default_transaction_read_only=off",
            // A lone RESET must not un-flip the read-only GUC either.
            "RESET default_transaction_read_only",
            "RESET ALL",
            // A comment before the verb, also one that a `\r` ends.
            "/* x */ INSERT INTO t VALUES (1)",
            "-- x\nDROP TABLE t",
            "-- x\rDROP TABLE t",
            "/* a /* b */ c */ SET default_transaction_read_only = off",
            "SELECT 1 -- x\r; DROP TABLE t",
            "WITH x AS ( -- y\r INSERT INTO t VALUES (1) RETURNING *) SELECT * FROM x",
            // What an `EXPLAIN ANALYZE` runs.
            "EXPLAIN ANALYZE INSERT INTO t VALUES (1)",
            "EXPLAIN (VERBOSE, ANALYZE) /* x */ DELETE FROM t",
            r#"EXPLAIN ("analyze") DELETE FROM t"#,
            "EXPLAIN ANALYZE WITH x AS (DELETE FROM t RETURNING *) SELECT * FROM x",
            // The transaction the statement runs in is the proxy's.
            "COMMIT",
            "/* x */ ROLLBACK",
            "END",
            "BEGIN READ WRITE",
            "PREPARE TRANSACTION 'x'",
        ] {
            assert!(
                McpServer::check_policy(&cfg, None, sql).is_err(),
                "expected rejection for: {sql}"
            );
        }
        // The `explain` tool puts `EXPLAIN` before its text.
        for sql in [
            "ANALYZE INSERT INTO t VALUES (1)",
            "(ANALYZE) DELETE FROM t",
            "/* x */ (VERBOSE, ANALYZE TRUE) DROP TABLE t",
            "(ANALYZE; DROP TABLE t) SELECT 1",
            "SELECT 1; DROP TABLE t",
        ] {
            let refused = McpServer::check_explain_policy(&cfg, None, sql);
            assert!(refused.is_err(), "expected rejection for: {sql}");
        }
        for sql in [
            "SELECT 1",
            "ANALYZE SELECT 1",
            "(COSTS OFF) SELECT 1",
            "(SELECT 1)",
        ] {
            let admitted = McpServer::check_explain_policy(&cfg, None, sql);
            assert!(admitted.is_ok(), "expected admit for: {sql}");
        }
    }

    /// The text of one tool call's answer.
    async fn call_tool(shared: &Arc<McpShared>, tool: &str, arguments: Value) -> String {
        let body = json!({"jsonrpc": "2.0", "id": 1, "method": "tools/call",
            "params": {"name": tool, "arguments": arguments}})
        .to_string();
        let request = format!(
            "POST / HTTP/1.1\r\nContent-Length: {}\r\n\r\n{body}",
            body.len()
        );
        exchange(shared.clone(), request).await
    }

    fn gateway_on(port: u16, read_only: bool) -> McpConfig {
        McpConfig {
            backend_port: port,
            backend_database: Some("appdb".into()),
            read_only,
            ..McpConfig::default()
        }
    }

    /// A read-only call runs as one statement in a read-only transaction the
    /// proxy opens and rolls back. Its connection is kept only when nothing of
    /// the statement can be left in the session.
    #[tokio::test]
    async fn a_read_only_call_runs_in_a_transaction_of_the_proxy() {
        let server = crate::gateway_pool::test_pg::spawn(|_| Ok(Some("x"))).await;
        let pool: crate::gateway_pool::SharedBackendPool =
            Arc::new(crate::gateway_pool::BackendClientPool::new(4));
        let shared =
            McpServer::new(gateway_on(server.port, true), None, pool.clone()).into_shared();
        for _ in 0..2 {
            let answer = call_tool(&shared, "query", json!({"sql": "SELECT 1"})).await;
            assert!(answer.contains(r#""isError":false"#), "{answer}");
        }
        let one = ["BEGIN READ ONLY", "extended: SELECT 1", "ROLLBACK"];
        assert_eq!(server.log(), [one, one].concat());
        let dialed = || server.connections.load(Ordering::SeqCst);
        assert_eq!((dialed(), pool.idle_count()), (1, 1));

        let lock = json!({"sql": "SELECT pg_advisory_lock(1)"});
        let answer = call_tool(&shared, "query", lock).await;
        assert!(answer.contains(r#""isError":false"#), "{answer}");
        assert_eq!(pool.idle_count(), 0);
    }

    /// A setting one request made is not there for the next.
    #[tokio::test]
    async fn a_connection_whose_session_changed_is_not_reused() {
        let server = crate::gateway_pool::test_pg::spawn(|_| Ok(Some("x"))).await;
        let pool: crate::gateway_pool::SharedBackendPool =
            Arc::new(crate::gateway_pool::BackendClientPool::new(4));
        let shared =
            McpServer::new(gateway_on(server.port, false), None, pool.clone()).into_shared();
        for (sql, idle) in [
            ("SELECT set_config('app.user', 'bob', false)", 0),
            ("/* x */ SET app.user = 'bob'", 0),
            ("SELECT count(*) FROM t", 1),
        ] {
            let answer = call_tool(&shared, "query", json!({"sql": sql})).await;
            assert!(answer.contains(r#""isError":false"#), "{answer}");
            assert_eq!(pool.idle_count(), idle, "{sql}");
        }
    }

    /// The branch tools and the `branch` argument reach no database that is
    /// not a branch, and a read-only gateway creates and drops none.
    #[tokio::test]
    async fn branch_tools_stay_with_branches() {
        for read_only in [true, false] {
            let server = crate::gateway_pool::test_pg::spawn(|sql| {
                let marked = sql.contains("datname = 'feat_1'");
                Ok(marked.then_some(crate::branch::BRANCH_MARK))
            })
            .await;
            let cfg = McpConfig {
                branch_tools_enabled: true,
                ..gateway_on(server.port, read_only)
            };
            let branches = crate::branch::BranchManager::new(crate::config::BranchConfig {
                enabled: true,
                backend_host: "127.0.0.1".into(),
                backend_port: server.port,
                base_database: "appdb".into(),
                ..crate::config::BranchConfig::default()
            });
            let shared = McpServer::new(cfg, None, test_pool())
                .with_branch_manager(Arc::new(branches))
                .into_shared();
            for (tool, arguments) in [
                ("branch_switch", json!({"name": "payroll"})),
                ("branch_drop", json!({"name": "payroll"})),
                ("query", json!({"sql": "SELECT 1", "branch": "payroll"})),
                ("explain", json!({"sql": "SELECT 1", "branch": "payroll"})),
            ] {
                let answer = call_tool(&shared, tool, arguments).await;
                assert!(answer.contains(r#""isError":true"#), "{tool}: {answer}");
            }
            let asked = server.log();
            assert!(
                asked.iter().all(|sql| sql.contains("pg_database")),
                "{asked:?}"
            );

            let switched = call_tool(&shared, "branch_switch", json!({"name": "feat_1"})).await;
            assert!(switched.contains(r#""isError":false"#), "{switched}");
            for tool in ["branch_create", "branch_drop"] {
                let answer = call_tool(&shared, tool, json!({"name": "feat_1"})).await;
                assert!(answer.contains(r#""isError":false"#), "{tool}: {answer}");
            }
        }
    }

    #[test]
    fn check_policy_read_only_admits_safe() {
        let cfg = cfg_ro(true);
        for sql in [
            "SELECT * FROM t",
            "WITH x AS (SELECT 1) SELECT * FROM x",
            "SELECT ';' AS s",
            "SELECT 'delete me' AS s",
            // A genuine dollar-quote with an inner `;` is ONE statement — the
            // token-boundary guard must not over-fire and split/reject it.
            "SELECT $$a;b$$ AS s",
            "SELECT $tag$a;b$tag$ AS s",
            // A `$` inside an identifier is fine on its own — read-only SELECT.
            "SELECT 1 AS a$x$",
            // ...including the `$$`-adjacency shape: a lone `a$$b$$` is one
            // identifier, so this is a single read-only statement, not a batch.
            "SELECT 1 AS a$$b$$",
            // ...and a lone multibyte-led alias `é$$` — one identifier, admitted
            // (the ident_cont fix must not over-reject genuine single statements).
            "SELECT 1 AS é$$",
            // An E'…' escape-string whose escaped quote precedes a `;` is a
            // single read-only SELECT, not a batch — must be admitted.
            r"SELECT E'a\';b' AS s",
        ] {
            assert!(
                McpServer::check_policy(&cfg, None, sql).is_ok(),
                "expected admit for: {sql}"
            );
        }
    }

    #[test]
    fn check_policy_rejects_multi_statement_even_with_permissive_contract() {
        // Fully permissive contract (writes allowed) still must not let a
        // batch through — multi-statement defeats the allow-list model.
        let contract = AgentContract {
            id: "writer".into(),
            read_only: false,
            allowed_verbs: Some(vec!["INSERT".into(), "SELECT".into()]),
            allowed_tables: None,
            denied_tables: vec![],
            require_predicate_on: vec![],
            require_limit: false,
            max_rows: None,
            ..Default::default()
        };
        let cfg = cfg_ro(false);
        assert!(McpServer::check_policy(
            &cfg,
            Some(&contract),
            "INSERT INTO a VALUES(1); DROP TABLE b"
        )
        .is_err());
        // `$`-in-identifier under-count: with a permissive contract there is NO
        // read-only backstop, so the multi-statement guard is the only defense.
        // A leading SELECT passes `validate`; the guard must still reject. The
        // `a$$b$$` / `a$$x$$` shapes are the ones a prior gate (using is_word_byte,
        // which omits `$`) mis-split into ONE statement, letting DROP/TRUNCATE run.
        for sql in [
            "SELECT 1 AS a$x$ ; DROP TABLE b",
            "SELECT 1 AS a$$ ; TRUNCATE b",
            "SELECT 1 AS a$qz$ ; INSERT INTO b VALUES(1)",
            "SELECT 1 AS a$$b$$ ; DROP TABLE b",
            "SELECT 1 AS a$$x$$ ; TRUNCATE b",
            // Multibyte-led alias — the exact write-through the re-audit found:
            // no read-only backstop on this path, so the split guard is the only
            // defense and MUST reject.
            "SELECT 1 AS é$$ ; DROP TABLE b",
        ] {
            assert!(
                McpServer::check_policy(&cfg, Some(&contract), sql).is_err(),
                "expected multi-statement rejection for: {sql}"
            );
        }
        // A single allowed INSERT still passes the contract.
        assert!(McpServer::check_policy(&cfg, Some(&contract), "INSERT INTO a VALUES(1)").is_ok());
    }

    #[test]
    fn effective_read_only_decision() {
        let ro = cfg_ro(true);
        let rw = cfg_ro(false);
        assert!(effective_read_only(&ro, None));
        assert!(!effective_read_only(&rw, None));
        let ro_contract = AgentContract {
            id: "r".into(),
            read_only: true,
            allowed_verbs: None,
            allowed_tables: None,
            denied_tables: vec![],
            require_predicate_on: vec![],
            require_limit: false,
            max_rows: None,
            ..Default::default()
        };
        // A read-only contract forces read-only even when the gateway is not.
        assert!(effective_read_only(&rw, Some(&ro_contract)));
    }

    /// Zero-capacity pool: dispatch tests never reach a backend.
    fn test_pool() -> crate::gateway_pool::SharedBackendPool {
        std::sync::Arc::new(crate::gateway_pool::BackendClientPool::new(0))
    }

    /// Generous admission cap: dispatch tests other than the exhaustion test
    /// itself must never be rejected as busy.
    fn test_admission() -> tokio::sync::Semaphore {
        tokio::sync::Semaphore::new(4)
    }

    #[tokio::test]
    async fn initialize_and_tools_list() {
        let cfg = McpConfig::default();
        let init = McpServer::dispatch(
            r#"{"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}"#,
            &cfg,
            None,
            &test_pool(),
            &test_admission(),
        )
        .await
        .unwrap();
        assert_eq!(init["result"]["protocolVersion"], MCP_PROTOCOL_VERSION);
        assert_eq!(init["result"]["serverInfo"]["name"], "heliosproxy-mcp");

        let tools = McpServer::dispatch(
            r#"{"jsonrpc":"2.0","id":2,"method":"tools/list","params":{}}"#,
            &cfg,
            None,
            &test_pool(),
            &test_admission(),
        )
        .await
        .unwrap();
        let names: Vec<&str> = tools["result"]["tools"]
            .as_array()
            .unwrap()
            .iter()
            .map(|t| t["name"].as_str().unwrap())
            .collect();
        assert!(names.contains(&"query"));
        assert!(names.contains(&"list_tables"));
        assert!(names.contains(&"explain"));
    }

    /// The memory tools join the catalog only when the gateway runs them;
    /// the three SQL tools are the same either way.
    #[test]
    fn memory_tools_join_the_catalog_only_when_enabled() {
        let cfg = McpConfig {
            memory_enabled: true,
            ..McpConfig::default()
        };
        let off = McpServer::tool_defs(&cfg, None, false);
        let on = McpServer::tool_defs(&cfg, None, true);
        let names = |v: &Value| -> Vec<String> {
            v.as_array()
                .unwrap()
                .iter()
                .map(|t| t["name"].as_str().unwrap().to_string())
                .collect()
        };
        assert_eq!(
            names(&off),
            ["query", "list_tables", "explain", "explain_route"]
        );
        assert_eq!(
            off,
            McpServer::tool_defs(&McpConfig::default(), None, false)
        );
        let on_names = names(&on);
        assert_eq!(on_names.len(), 4 + crate::mcp_memory::MemoryOp::COUNT);
        assert_eq!(on.as_array().unwrap()[..4], off.as_array().unwrap()[..]);
        for op in crate::mcp_memory::MemoryOp::ALL {
            assert!(on_names.iter().any(|n| n == op.tool()), "{}", op.tool());
        }
    }

    #[tokio::test]
    async fn notification_has_no_response() {
        let cfg = McpConfig::default();
        let r = McpServer::dispatch(
            r#"{"jsonrpc":"2.0","method":"notifications/initialized"}"#,
            &cfg,
            None,
            &test_pool(),
            &test_admission(),
        )
        .await;
        assert!(r.is_none());
    }

    #[tokio::test]
    async fn read_only_blocks_write_tool_call() {
        let cfg = McpConfig::default(); // read_only = true
        let r = McpServer::dispatch(
            r#"{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"query","arguments":{"sql":"DELETE FROM t"}}}"#,
            &cfg,
            None,
            &test_pool(),
            &test_admission(),
        )
        .await
        .unwrap();
        assert_eq!(r["result"]["isError"], true);
        assert!(r["result"]["content"][0]["text"]
            .as_str()
            .unwrap()
            .contains("read-only"));
    }

    #[tokio::test]
    async fn tools_call_rejected_with_jsonrpc_error_when_admission_cap_exhausted() {
        let cfg = McpConfig::default();
        let exhausted = tokio::sync::Semaphore::new(0);
        let r = McpServer::dispatch(
            r#"{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"query","arguments":{"sql":"SELECT 1"}}}"#,
            &cfg,
            None,
            &test_pool(),
            &exhausted,
        )
        .await
        .unwrap();
        assert_eq!(r["error"]["code"], -32000);
        assert!(r["error"]["message"]
            .as_str()
            .unwrap()
            .contains("too many concurrent MCP requests"));
    }

    #[tokio::test]
    async fn other_methods_bypass_the_admission_cap() {
        // Only `tools/call` is gated: `ping` must still succeed even when
        // every permit is exhausted.
        let cfg = McpConfig::default();
        let exhausted = tokio::sync::Semaphore::new(0);
        let r = McpServer::dispatch(
            r#"{"jsonrpc":"2.0","id":5,"method":"ping","params":{}}"#,
            &cfg,
            None,
            &test_pool(),
            &exhausted,
        )
        .await
        .unwrap();
        assert_eq!(r["result"], json!({}));
    }

    fn principal(id: &str, token: &str) -> crate::config::McpPrincipal {
        crate::config::McpPrincipal {
            id: id.into(),
            token: token.into(),
        }
    }

    /// With no token configured every caller is `default`; with tokens, the
    /// bearer token selects its principal and anything else is refused.
    #[test]
    fn bearer_tokens_select_the_principal() {
        let open = Principals::from_config(&McpConfig::default());
        assert_eq!(open.count(), 0);
        for header in [None, Some("Bearer x"), Some("garbage")] {
            assert_eq!(open.resolve(header).as_deref(), Some("default"));
        }

        let shared_only = Principals::from_config(&McpConfig {
            auth_token: Some("shared".into()),
            ..McpConfig::default()
        });
        assert_eq!(
            shared_only.resolve(Some("Bearer shared")).as_deref(),
            Some("default")
        );
        assert_eq!(shared_only.resolve(Some("Bearer other")), None);
        assert_eq!(shared_only.resolve(None), None);

        let cfg = McpConfig {
            auth_token: Some("shared".into()),
            principals: vec![principal("etl-agent", "t-etl"), principal("bi", "t-bi")],
            ..McpConfig::default()
        };
        let p = Principals::from_config(&cfg);
        assert_eq!(p.count(), 3);
        assert_eq!(
            p.resolve(Some("Bearer t-etl")).as_deref(),
            Some("etl-agent")
        );
        assert_eq!(p.resolve(Some("Bearer t-bi")).as_deref(), Some("bi"));
        assert_eq!(p.resolve(Some("Bearer shared")).as_deref(), Some("default"));
        for header in [
            None,
            Some(""),
            Some("Bearer "),
            Some("Bearer t-et"),
            Some("Bearer t-etl "),
            Some("t-etl"),
            Some("Basic t-etl"),
        ] {
            assert_eq!(p.resolve(header), None, "{header:?}");
        }

        // Principals without the shared token: a token is still required.
        let agents_only = Principals::from_config(&McpConfig {
            principals: vec![principal("a", "ta")],
            ..McpConfig::default()
        });
        assert_eq!(agents_only.resolve(None), None);
        assert_eq!(agents_only.resolve(Some("Bearer ta")).as_deref(), Some("a"));
    }

    /// One HTTP exchange with a gateway connection; the raw response.
    async fn exchange(shared: Arc<McpShared>, request: String) -> String {
        use tokio::io::AsyncReadExt;
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let mut client = tokio::net::TcpStream::connect(addr).await.unwrap();
        let (server, peer) = listener.accept().await.unwrap();
        let task = tokio::spawn(McpServer::handle_connection(server, peer, shared));
        client.write_all(request.as_bytes()).await.unwrap();
        let mut buf = Vec::new();
        client.read_to_end(&mut buf).await.unwrap();
        task.await.unwrap().unwrap();
        String::from_utf8(buf).unwrap()
    }

    fn ping(authorization: Option<&str>) -> String {
        let body = r#"{"jsonrpc":"2.0","id":1,"method":"ping"}"#;
        let auth = authorization
            .map(|a| format!("Authorization: {a}\r\n"))
            .unwrap_or_default();
        format!(
            "POST / HTTP/1.1\r\n{auth}Content-Length: {}\r\n\r\n{body}",
            body.len()
        )
    }

    /// `[observability]`: each request has a span, which its response names,
    /// also when an OADS hook adds a `traceparent` of its own. A JSON-RPC error
    /// or a failed tool call fails the span, although the HTTP status is 200.
    #[cfg(feature = "observability")]
    #[tokio::test]
    async fn each_request_has_a_span_and_a_failure_fails_it() {
        use crate::observability::{traceparent::encode_hex, TestTracing};
        let fake = crate::gateway_pool::test_pg::spawn(|_| Ok(Some("x"))).await;
        let cfg = McpConfig {
            backend_port: fake.port,
            ..McpConfig::default()
        };
        let policy = GatewayPolicy::default();
        #[cfg(feature = "oads")]
        let policy = policy.with_oads_registry(Some(
            crate::oads::OadsRegistry::builder()
                .with_builtin_conformance_bundle("secret")
                .build(),
        ));
        let shared = McpServer::new(cfg, None, test_pool())
            .with_policy(Arc::new(policy))
            .into_shared();
        let call = |method: &str, params: Value| {
            let body = json!({"jsonrpc": "2.0", "id": 1, "method": method, "params": params});
            let body = body.to_string();
            format!(
                "POST / HTTP/1.1\r\nContent-Length: {}\r\n\r\n{body}",
                body.len()
            )
        };
        let query = |sql: &str| {
            call(
                "tools/call",
                json!({"name": "query", "arguments": {"sql": sql}}),
            )
        };
        let traces = TestTracing::start(1.0, true);
        for (request, failure) in [
            (ping(None), None),
            (query("select 1"), None),
            (query("drop table hunter2"), Some("MCP tool error")),
            (call("nope", json!({})), Some("JSON-RPC error -32601")),
        ] {
            let response = exchange(shared.clone(), request).await;
            assert!(response.starts_with("HTTP/1.1 200 "), "{response}");
            let lines = response.to_ascii_lowercase();
            let named = lines.matches("traceparent: ").count();
            assert_eq!(named, 1, "{response}");
            let spans = traces.spans();
            assert_eq!(spans.len(), 1, "{response}");
            assert_eq!(spans[0].name, "mcp.request");
            let sent = format!("-{}-01\r\n", encode_hex(&spans[0].span_id));
            assert!(response.contains(&sent), "{response}");
            assert_eq!(spans[0].status_message.as_deref(), failure, "{response}");
        }
    }

    /// A request whose token names no principal gets 401 before any work.
    #[tokio::test]
    async fn an_unknown_token_is_refused_with_401() {
        let cfg = McpConfig {
            principals: vec![principal("etl-agent", "t-etl")],
            ..McpConfig::default()
        };
        let shared = McpServer::new(cfg, None, test_pool()).into_shared();
        for auth in [None, Some("Bearer nope"), Some("Bearer default")] {
            let resp = exchange(shared.clone(), ping(auth)).await;
            assert!(resp.starts_with("HTTP/1.1 401"), "{auth:?}: {resp}");
            assert!(resp.contains("unauthorized"), "{resp}");
        }
        let resp = exchange(shared, ping(Some("Bearer t-etl"))).await;
        assert!(resp.starts_with("HTTP/1.1 200"), "{resp}");
        assert!(resp.contains(r#""result":{}"#), "{resp}");
    }

    /// The shared `auth_token` keeps working unchanged next to principals.
    #[tokio::test]
    async fn the_shared_token_still_authenticates() {
        let cfg = McpConfig {
            auth_token: Some("shared".into()),
            principals: vec![principal("etl-agent", "t-etl")],
            ..McpConfig::default()
        };
        let shared = McpServer::new(cfg, None, test_pool()).into_shared();
        let resp = exchange(shared.clone(), ping(Some("Bearer shared"))).await;
        assert!(resp.starts_with("HTTP/1.1 200"), "{resp}");
        let resp = exchange(shared, ping(None)).await;
        assert!(resp.starts_with("HTTP/1.1 401 Unauthorized\r\n"), "{resp}");
    }

    #[tokio::test]
    async fn mcp_http_reason_phrases_and_reuseport_bind_are_honest() {
        let cfg = McpConfig {
            auth_token: Some("shared".into()),
            read_only: false,
            ..McpConfig::default()
        };
        let shared = McpServer::new(cfg.clone(), None, test_pool()).into_shared();

        // 401 must carry "Unauthorized", never "Accepted".
        let unauth = exchange(shared.clone(), ping(None)).await;
        assert!(
            unauth.starts_with("HTTP/1.1 401 Unauthorized\r\n"),
            "{unauth}"
        );

        // 413 must carry "Payload Too Large", never "Accepted".
        let oversized = format!(
            "POST / HTTP/1.1\r\nAuthorization: Bearer shared\r\nContent-Length: {}\r\n\r\n",
            crate::http_util::MAX_HTTP_BODY_BYTES + 1
        );
        let too_large = exchange(shared.clone(), oversized).await;
        assert!(
            too_large.starts_with("HTTP/1.1 413 Payload Too Large\r\n"),
            "{too_large}"
        );

        // Notification still gets 202 Accepted.
        let notif_body = r#"{"jsonrpc":"2.0","method":"notifications/initialized"}"#;
        let notif_req = format!(
            "POST / HTTP/1.1\r\nAuthorization: Bearer shared\r\nContent-Length: {}\r\n\r\n{notif_body}",
            notif_body.len()
        );
        let accepted = exchange(shared, notif_req).await;
        assert!(
            accepted.starts_with("HTTP/1.1 202 Accepted\r\n"),
            "{accepted}"
        );

        // Two MCP servers bind the same address concurrently via SO_REUSEPORT.
        let probe = crate::server::bind_reuseport("127.0.0.1:0").unwrap();
        let addr = probe.local_addr().unwrap().to_string();
        drop(probe);
        let run_cfg = McpConfig {
            listen_address: addr,
            read_only: false,
            ..cfg
        };
        let drain1 = crate::gateway_drain::GatewayDrain::new();
        let drain2 = crate::gateway_drain::GatewayDrain::new();
        let s1 = tokio::spawn(
            McpServer::new(run_cfg.clone(), None, test_pool())
                .with_drain(drain1.clone())
                .run(),
        );
        let s2 = tokio::spawn(
            McpServer::new(run_cfg, None, test_pool())
                .with_drain(drain2.clone())
                .run(),
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
        assert!(!s1.is_finished());
        assert!(!s2.is_finished());
        drain1.close();
        drain2.close();
        s1.await.unwrap().unwrap();
        s2.await.unwrap().unwrap();
    }

    fn bounded_fixture(
        rows: usize,
        truncation: crate::backend::client::Truncation,
    ) -> BoundedQueryResult {
        use crate::backend::client::ColumnMeta;
        BoundedQueryResult {
            result: QueryResult {
                columns: vec![ColumnMeta {
                    name: "v".into(),
                    type_oid: 25,
                }],
                rows: (0..rows)
                    .map(|_| vec![TextValue::Text("x".into())])
                    .collect(),
                command_tag: format!("SELECT {rows}"),
            },
            truncation,
        }
    }

    #[test]
    fn render_result_untruncated_adds_no_structured_fields() {
        let (text, structured) = render_result(bounded_fixture(2, Default::default()));
        assert!(
            structured.is_none(),
            "untruncated results carry no extra fields"
        );
        assert!(text.ends_with("(2 rows)"), "{text}");
        assert!(!text.contains("truncated"));
    }

    #[test]
    fn render_result_row_cap_reports_counts_and_flags() {
        let t = crate::backend::client::Truncation {
            row_limit_hit: true,
            byte_limit_hit: false,
        };
        let (text, structured) = render_result(bounded_fixture(3, t));
        let s = structured.expect("truncated results carry structuredContent");
        assert_eq!(s["truncated"], true);
        assert_eq!(s["rows_returned"], 3);
        assert_eq!(s["row_limit_hit"], true);
        assert_eq!(s["byte_limit_hit"], false);
        assert!(
            text.contains("(truncated: the row limit was reached; the first 3 rows are shown)"),
            "{text}"
        );
    }

    #[test]
    fn render_result_byte_cap_reports_byte_reason() {
        let t = crate::backend::client::Truncation {
            row_limit_hit: false,
            byte_limit_hit: true,
        };
        let (text, structured) = render_result(bounded_fixture(1, t));
        let s = structured.unwrap();
        assert_eq!(s["byte_limit_hit"], true);
        assert_eq!(s["row_limit_hit"], false);
        assert!(text.contains("the byte limit was reached"), "{text}");
    }

    #[test]
    fn render_result_both_caps_named() {
        let t = crate::backend::client::Truncation {
            row_limit_hit: true,
            byte_limit_hit: true,
        };
        let (text, _) = render_result(bounded_fixture(1, t));
        assert!(
            text.contains("the row and byte limit was reached"),
            "{text}"
        );
    }

    /// A port nothing listens on (the backend an admitted call dials).
    #[cfg(feature = "multi-tenancy")]
    async fn closed_port() -> u16 {
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        l.local_addr().unwrap().port()
    }

    /// `[multi_tenancy]` active-query cap on the `query` tool: while the
    /// tenant's permit is held, its call is refused in-band (isError, the
    /// tool-error shape); another tenant is unaffected; once the permit is
    /// returned the call reaches the backend again.
    #[cfg(feature = "multi-tenancy")]
    #[tokio::test]
    async fn a_query_tool_call_is_refused_at_the_tenant_active_query_cap() {
        use crate::gateway_policy::GatewayTenant;
        let policy = crate::gateway_policy::capped_tenancy_policy("X-Helios-Tenant");
        let acme = GatewayTenant("acme".into());
        let globex = GatewayTenant("globex".into());
        let cfg = McpConfig {
            backend_port: closed_port().await,
            ..McpConfig::default()
        };
        let pool: crate::gateway_pool::SharedBackendPool =
            Arc::new(crate::gateway_pool::BackendClientPool::new(0));
        let admission = tokio::sync::Semaphore::new(4);
        let body = json!({
            "jsonrpc": "2.0", "id": 1, "method": "tools/call",
            "params": { "name": "query", "arguments": { "sql": "SELECT 1" } }
        })
        .to_string();
        let text_of = |v: &Value| -> (bool, String) {
            (
                v["result"]["isError"].as_bool().unwrap_or(false),
                v["result"]["content"][0]["text"]
                    .as_str()
                    .unwrap_or("")
                    .to_string(),
            )
        };

        let principal: Arc<str> = Arc::from(MCP_DEFAULT_PRINCIPAL);
        let in_flight = policy.admit_tenant_query(Some(&acme)).await.unwrap();
        assert!(in_flight.is_some());
        let gw = Gateway {
            pool: &pool,
            policy: &policy,
            peer: None,
            tenant: Some(&acme),
            principal: &principal,
            backend_auth: None,
            min_lsn: None,
            #[cfg(feature = "query-cache")]
            cache: None,
            memory: None,
            #[cfg(feature = "oads")]
            oads_ctx: None,
            #[cfg(feature = "oads")]
            oads_out_headers: parking_lot::Mutex::new(Vec::new()),
        };
        let refused = McpServer::dispatch_with(&body, &cfg, None, &gw, &admission)
            .await
            .unwrap();
        let (is_error, text) = text_of(&refused);
        assert!(is_error, "{refused}");
        assert!(
            text.contains("too many active queries for tenant \"acme\""),
            "{text}"
        );

        let gw_other = Gateway {
            pool: &pool,
            policy: &policy,
            peer: None,
            tenant: Some(&globex),
            principal: &principal,
            backend_auth: None,
            min_lsn: None,
            #[cfg(feature = "query-cache")]
            cache: None,
            memory: None,
            #[cfg(feature = "oads")]
            oads_ctx: None,
            #[cfg(feature = "oads")]
            oads_out_headers: parking_lot::Mutex::new(Vec::new()),
        };
        let other = McpServer::dispatch_with(&body, &cfg, None, &gw_other, &admission)
            .await
            .unwrap();
        let (_, text) = text_of(&other);
        assert!(!text.contains("too many active queries"), "{text}");

        drop(in_flight);
        let allowed = McpServer::dispatch_with(&body, &cfg, None, &gw, &admission)
            .await
            .unwrap();
        let (_, text) = text_of(&allowed);
        assert!(text.contains("backend connect"), "{text}");
    }

    async fn spawn_mcp_mirror_pg(
        fail_marker: Option<&'static str>,
    ) -> (
        u16,
        Arc<parking_lot::Mutex<Vec<String>>>,
        tokio::task::JoinHandle<()>,
    ) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        fn frame(tag: u8, body: &[u8]) -> Vec<u8> {
            let mut out = vec![tag];
            out.extend_from_slice(&((body.len() + 4) as u32).to_be_bytes());
            out.extend_from_slice(body);
            out
        }

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let recorded = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let seen = recorded.clone();
        let task = tokio::spawn(async move {
            while let Ok((mut sock, _)) = listener.accept().await {
                let seen = seen.clone();
                tokio::spawn(async move {
                    let len = sock.read_u32().await.ok()? as usize;
                    let mut startup = vec![0u8; len.saturating_sub(4)];
                    sock.read_exact(&mut startup).await.ok()?;
                    sock.write_all(&frame(b'R', &0u32.to_be_bytes()))
                        .await
                        .ok()?;
                    sock.write_all(&frame(b'Z', b"I")).await.ok()?;
                    while let Ok(tag) = sock.read_u8().await {
                        let len = sock.read_u32().await.ok()? as usize;
                        let mut body = vec![0u8; len.saturating_sub(4)];
                        sock.read_exact(&mut body).await.ok()?;
                        match tag {
                            b'X' => return Some(()),
                            b'Q' => {
                                let sql = String::from_utf8_lossy(
                                    body.strip_suffix(b"\0").unwrap_or(&body),
                                )
                                .into_owned();
                                seen.lock().push(sql.clone());
                                if fail_marker.is_some_and(|m| sql.contains(m)) {
                                    let mut out = frame(
                                        b'E',
                                        b"SERROR\0C23505\0Msimulated write failure\0\0",
                                    );
                                    out.extend(frame(b'Z', b"I"));
                                    sock.write_all(&out).await.ok()?;
                                } else {
                                    let mut out = frame(b'C', b"OK\0");
                                    out.extend(frame(b'Z', b"I"));
                                    sock.write_all(&out).await.ok()?;
                                }
                            }
                            b'S' => {
                                let mut out = Vec::new();
                                out.extend(frame(b'1', &[]));
                                out.extend(frame(b'2', &[]));
                                out.extend(frame(b'n', &[]));
                                out.extend(frame(b'C', b"SELECT 0\0"));
                                out.extend(frame(b'Z', b"I"));
                                sock.write_all(&out).await.ok()?;
                            }
                            _ => {}
                        }
                    }
                    Some(())
                });
            }
        });
        (port, recorded, task)
    }

    #[tokio::test]
    async fn mcp_committed_writes_mirror_while_reads_readonly_and_failures_do_not() {
        let (backend_port, _backend_seen, backend_task) =
            spawn_mcp_mirror_pg(Some("FAIL_WRITE")).await;
        let (mirror_port, mirror_seen, mirror_task) = spawn_mcp_mirror_pg(None).await;

        let mirror = crate::mirror::spawn(crate::config::MirrorConfig {
            enabled: true,
            backend_host: "127.0.0.1".into(),
            backend_port: mirror_port,
            backend_user: "postgres".into(),
            sample_rate: 1.0,
            writes_only: true,
            queue_size: 16,
            ..crate::config::MirrorConfig::default()
        });
        let policy = crate::gateway_policy::GatewayPolicy::default().with_mirror(mirror.clone());
        let pool: crate::gateway_pool::SharedBackendPool =
            Arc::new(crate::gateway_pool::BackendClientPool::new(2));
        let admission = tokio::sync::Semaphore::new(4);
        let principal: Arc<str> = Arc::from(MCP_DEFAULT_PRINCIPAL);
        let gw = Gateway {
            pool: &pool,
            policy: &policy,
            peer: None,
            tenant: None,
            principal: &principal,
            backend_auth: None,
            min_lsn: None,
            #[cfg(feature = "query-cache")]
            cache: None,
            memory: None,
            #[cfg(feature = "oads")]
            oads_ctx: None,
            #[cfg(feature = "oads")]
            oads_out_headers: parking_lot::Mutex::new(Vec::new()),
        };

        let call_query = |sql: &str| {
            json!({
                "jsonrpc": "2.0", "id": 1, "method": "tools/call",
                "params": { "name": "query", "arguments": { "sql": sql } }
            })
            .to_string()
        };

        // 1. Read-only mode read does not mirror.
        let ro_cfg = McpConfig {
            backend_port,
            read_only: true,
            ..McpConfig::default()
        };
        let ro_resp =
            McpServer::dispatch_with(&call_query("SELECT 1"), &ro_cfg, None, &gw, &admission)
                .await
                .unwrap();
        assert!(
            !ro_resp["result"]["isError"].as_bool().unwrap_or(false),
            "{ro_resp}"
        );
        assert_eq!(mirror.metrics.enqueued.load(Ordering::Relaxed), 0);

        // 2. Writable mode read does not mirror.
        let rw_cfg = McpConfig {
            backend_port,
            read_only: false,
            ..McpConfig::default()
        };
        let rd_resp =
            McpServer::dispatch_with(&call_query("SELECT 1"), &rw_cfg, None, &gw, &admission)
                .await
                .unwrap();
        assert!(
            !rd_resp["result"]["isError"].as_bool().unwrap_or(false),
            "{rd_resp}"
        );
        assert_eq!(mirror.metrics.enqueued.load(Ordering::Relaxed), 0);

        // 3. Failed write does not mirror.
        let fail_resp = McpServer::dispatch_with(
            &call_query("INSERT INTO FAIL_WRITE VALUES (1)"),
            &rw_cfg,
            None,
            &gw,
            &admission,
        )
        .await
        .unwrap();
        assert!(
            fail_resp["result"]["isError"].as_bool().unwrap_or(false),
            "{fail_resp}"
        );
        assert_eq!(mirror.metrics.enqueued.load(Ordering::Relaxed), 0);

        // 4. Committed write mirrors via offer_gateway_write.
        let ok_resp = McpServer::dispatch_with(
            &call_query("INSERT INTO mcp_events (v) VALUES ('ok')"),
            &rw_cfg,
            None,
            &gw,
            &admission,
        )
        .await
        .unwrap();
        assert!(
            !ok_resp["result"]["isError"].as_bool().unwrap_or(false),
            "{ok_resp}"
        );

        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while mirror.metrics.mirrored.load(Ordering::Relaxed) < 1 {
            assert!(
                tokio::time::Instant::now() < deadline,
                "MCP mirror worker timed out"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(mirror.metrics.enqueued.load(Ordering::Relaxed), 1);
        assert_eq!(
            mirror_seen.lock().clone(),
            vec!["INSERT INTO mcp_events (v) VALUES ('ok')"]
        );
        backend_task.abort();
        mirror_task.abort();
    }
}

#[cfg(all(test, feature = "query-cache"))]
#[path = "mcp/cache_effects_contract_tests.rs"]
mod cache_effects_contract_tests;
