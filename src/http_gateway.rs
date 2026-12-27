//! HTTP SQL gateway — `@neondatabase/serverless`-compatible.
//!
//! When `[http_gateway] enabled = true`, the proxy exposes a `POST /sql`
//! endpoint that runs one SQL statement over the backend PG-wire client and
//! returns a Neon-style JSON result (`{ command, rowCount, rows, fields }`).
//! This lets edge/serverless runtimes (Cloudflare Workers, Vercel Edge) that
//! cannot hold a TCP socket talk to vanilla PostgreSQL or HeliosDB-Nano over
//! plain HTTP.
//!
//! Parameterised queries (`$1`,`$2`) are supported via a JSON `params` array.
//! `Neon-Array-Mode: true` returns each row as an array instead of an object.
//! A WebSocket session/transaction mode is the planned follow-on; this is the
//! one-shot HTTP path the serverless driver uses for non-transactional queries.

use std::borrow::Cow;
use std::sync::Arc;
use std::time::Duration;

use serde_json::{json, Value};
#[cfg(test)]
use tokio::io::AsyncWriteExt;
use tokio::io::BufReader;

use crate::backend::client::QueryResult;
use crate::backend::types::TextValue;
use crate::backend::{BackendConfig, ParamValue};
use crate::config::HttpGatewayConfig;
use crate::gateway_policy::{GatewayPolicy, GatewayTenant, RequestIdentity, SharedGatewayPolicy};
use crate::gateway_pool::{statement_is_session_neutral, SharedBackendPool};
use crate::{ProxyError, Result};

/// Header carrying the desired read consistency (`strong` / `causal` / `eventual`).
const READ_CONSISTENCY_HEADER: &str = "x-helios-read-consistency";

/// Parsed value of `X-Helios-Read-Consistency` (or `options.read_consistency`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ReadConsistency {
    /// Bypass result caches and serve fresh primary-level state.
    Strong,
    /// Preserve read-your-writes / `min_lsn` causality; bypass cache when `min_lsn` is set.
    Causal,
    /// Allow cached or replica-fresh reads.
    Eventual,
}

impl ReadConsistency {
    fn parse(raw: &str) -> std::result::Result<Self, String> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "strong" | "primary" | "leader" => Ok(Self::Strong),
            "causal" | "ryw" | "session" => Ok(Self::Causal),
            "eventual" | "replica" | "standby" => Ok(Self::Eventual),
            other => Err(format!(
                "invalid X-Helios-Read-Consistency value '{other}' (expected strong, causal, or eventual)"
            )),
        }
    }

    fn as_str(self) -> &'static str {
        match self {
            Self::Strong => "strong",
            Self::Causal => "causal",
            Self::Eventual => "eventual",
        }
    }
}

/// Optional per-request gateway overrides parsed from JSON body `options` or top-level keys.
#[derive(Debug, Default)]
struct BodyGatewayOptions<'a> {
    array_mode: Option<bool>,
    min_lsn: Option<&'a str>,
    resume_token: Option<&'a str>,
    tenant: Option<&'a str>,
    read_consistency: Option<&'a str>,
}

impl<'a> BodyGatewayOptions<'a> {
    fn from_request(req: &'a Value) -> Self {
        let opts = req.get("options").and_then(Value::as_object);
        let lookup_str = |k: &str| {
            opts.and_then(|o| o.get(k))
                .or_else(|| req.get(k))
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
        };
        let lookup_bool = |k1: &str, k2: &str| {
            opts.and_then(|o| o.get(k1).or_else(|| o.get(k2)))
                .or_else(|| req.get(k1).or_else(|| req.get(k2)))
                .and_then(Value::as_bool)
        };
        Self {
            array_mode: lookup_bool("arrayMode", "array_mode"),
            min_lsn: lookup_str("min_lsn").or_else(|| lookup_str("minLsn")),
            resume_token: lookup_str("resume_token").or_else(|| lookup_str("resumeToken")),
            tenant: lookup_str("tenant"),
            read_consistency: lookup_str("read_consistency")
                .or_else(|| lookup_str("readConsistency")),
        }
    }
}

/// One statement inside a Neon-compatible batch payload (`{ "queries": [...] }`).
struct BatchQueryItem {
    sql: String,
    params: Vec<ParamValue>,
}

/// Build the `BEGIN ...` statement for a transactional batch using allowlisted SQL keywords only.
fn build_batch_begin_sql(
    isolation: Option<&str>,
    read_only: bool,
    deferrable: bool,
) -> std::result::Result<String, String> {
    let mut sql = String::from("BEGIN");
    if let Some(level) = isolation {
        let clause = match level.trim().to_ascii_lowercase().as_str() {
            "readuncommitted" | "read uncommitted" | "read_uncommitted" => {
                " ISOLATION LEVEL READ UNCOMMITTED"
            }
            "readcommitted" | "read committed" | "read_committed" => {
                " ISOLATION LEVEL READ COMMITTED"
            }
            "repeatableread" | "repeatable read" | "repeatable_read" => {
                " ISOLATION LEVEL REPEATABLE READ"
            }
            "serializable" => " ISOLATION LEVEL SERIALIZABLE",
            other => {
                return Err(format!("invalid Neon-Batch-Isolation-Level '{other}'"));
            }
        };
        sql.push_str(clause);
    }
    if read_only {
        sql.push_str(" READ ONLY");
    }
    if deferrable {
        sql.push_str(" DEFERRABLE");
    }
    Ok(sql)
}

/// Why a `/sql` statement produced no result.
struct SqlError {
    /// 413 for a result past a result cap, 400 for any other failure.
    status: u16,
    message: String,
    severity: &'static str,
    sqlstate: Option<String>,
    detail: Option<String>,
    hint: Option<String>,
    /// What failed, for the trace span: `message` can quote the statement.
    #[cfg(feature = "observability")]
    kind: &'static str,
}

impl SqlError {
    fn new(status: u16, message: String, kind: &'static str, sqlstate: Option<String>) -> Self {
        #[cfg(not(feature = "observability"))]
        let _ = kind;
        Self {
            status,
            message,
            severity: "ERROR",
            sqlstate,
            detail: None,
            hint: None,
            #[cfg(feature = "observability")]
            kind,
        }
    }

    /// Encode error using both legacy `error` and Neon/PG-compatible fields
    /// (`message`, `severity`, `code`, and optional `detail` / `hint`).
    fn to_neon_json(&self) -> Value {
        let mut obj = serde_json::Map::new();
        obj.insert("error".into(), Value::String(self.message.clone()));
        obj.insert("message".into(), Value::String(self.message.clone()));
        obj.insert("severity".into(), Value::String(self.severity.to_string()));
        if let Some(code) = &self.sqlstate {
            obj.insert("code".into(), Value::String(code.clone()));
        }
        if let Some(detail) = &self.detail {
            obj.insert("detail".into(), Value::String(detail.clone()));
        }
        if let Some(hint) = &self.hint {
            obj.insert("hint".into(), Value::String(hint.clone()));
        }
        Value::Object(obj)
    }
}

/// The write half of a gateway connection, with the trace span of the request
/// that is answered on it.
pub(crate) struct ResponseWriter<W> {
    /// Declared before `inner`, so that the span has ended when the client
    /// sees the connection close. `None` while tracing is off.
    #[cfg(feature = "observability")]
    pub(crate) span: Option<crate::observability::layer::RequestSpan>,
    inner: W,
}

impl<W> ResponseWriter<W> {
    pub(crate) fn new(inner: W) -> Self {
        Self {
            #[cfg(feature = "observability")]
            span: None,
            inner,
        }
    }

    /// The stream to write a response with this status to, and its header
    /// lines `extra`, completed by the span's `traceparent`.
    pub(crate) fn answer<'h>(&mut self, status: u16, extra: &'h str) -> (&mut W, Cow<'h, str>) {
        #[cfg(feature = "observability")]
        let extra = match &mut self.span {
            Some(span) => span.answer(status, extra),
            None => Cow::Borrowed(extra),
        };
        #[cfg(not(feature = "observability"))]
        let (_, extra) = (status, Cow::Borrowed(extra));
        (&mut self.inner, extra)
    }
}

#[derive(Clone, Default)]
pub(crate) struct HttpSqlCache {
    #[cfg(feature = "query-cache")]
    pub(crate) cache: Option<Arc<crate::cache::QueryCache>>,
    #[cfg(feature = "query-cache")]
    pub(crate) trust_backend_read_effects: bool,
    /// `[cache] extra_volatile_functions` with the built-in list (`None`:
    /// the built-in list alone), as the PG-wire relay reads them.
    #[cfg(feature = "query-cache")]
    pub(crate) volatile_scan: Option<Arc<crate::sql_text::VolatileScan>>,
    /// `[cache]` table exclusions, as the relay applies them.
    #[cfg(feature = "query-cache")]
    pub(crate) table_exclusions: Option<Arc<crate::sql_text::TableExclusions>>,
    /// Optional pre-built [`crate::gateway_cache::GatewayResultCache`] for the
    /// default backend role.
    #[cfg(feature = "query-cache")]
    pub(crate) gateway_cache: Option<crate::gateway_cache::GatewayResultCache>,
    /// Optional `PX-F05` catalog dependency resolver (`[cache] dependency_resolution = "catalog"`).
    #[cfg(feature = "query-cache")]
    pub(crate) dep_resolver: Option<Arc<crate::gateway_cache::GatewayDepCache>>,
}

#[cfg(feature = "query-cache")]
impl HttpSqlCache {
    pub(crate) fn rules(&self) -> crate::gateway_cache::CacheRules {
        crate::gateway_cache::CacheRules::new(
            self.volatile_scan.clone().unwrap_or_else(|| {
                Arc::new(crate::sql_text::VolatileScan::new(
                    std::iter::empty::<&str>(),
                ))
            }),
            self.table_exclusions.clone(),
            self.trust_backend_read_effects,
        )
    }

    #[cfg(test)]
    pub(crate) fn may_cache(&self, sql: &str) -> bool {
        self.rules().verdict(sql).is_ok()
    }

    pub(crate) fn build_default(&mut self, cfg: &HttpGatewayConfig) {
        if !cfg.cache_enabled {
            self.gateway_cache = None;
            return;
        }
        if let Some(qc) = &self.cache {
            self.gateway_cache = Some(
                crate::gateway_cache::GatewayResultCache::new(
                    crate::gateway_policy::GatewayKind::Http,
                    qc.clone(),
                    self.rules(),
                    (
                        &cfg.backend_host,
                        cfg.backend_port,
                        &cfg.backend_user,
                        cfg.backend_database.as_deref(),
                    ),
                )
                .with_dependency_resolver(self.dep_resolver.clone()),
            );
        }
    }

    fn for_role(
        &self,
        cfg: &HttpGatewayConfig,
        backend_role: &str,
    ) -> Option<crate::gateway_cache::GatewayResultCache> {
        if !cfg.cache_enabled {
            return None;
        }
        if backend_role == cfg.backend_user {
            if let Some(gc) = &self.gateway_cache {
                return Some(gc.clone());
            }
        }
        let qc = self.cache.as_ref()?;
        Some(
            crate::gateway_cache::GatewayResultCache::new(
                crate::gateway_policy::GatewayKind::Http,
                qc.clone(),
                self.rules(),
                (
                    &cfg.backend_host,
                    cfg.backend_port,
                    backend_role,
                    cfg.backend_database.as_deref(),
                ),
            )
            .with_dependency_resolver(self.dep_resolver.clone()),
        )
    }
}

struct HttpSqlRequest<'a> {
    peer: Option<std::net::IpAddr>,
    user: &'a str,
    backend_auth: Option<&'a (String, String)>,
    tenant: Option<&'a GatewayTenant>,
    sql: &'a str,
    params: &'a [ParamValue],
    array_mode: bool,
    min_lsn: Option<u64>,
    read_consistency: Option<ReadConsistency>,
    #[cfg(feature = "oads")]
    oads_ctx: Option<&'a crate::oads::OadsRequestContext>,
    #[cfg(feature = "oads")]
    oads_tables: &'a [String],
}

pub struct HttpGateway {
    config: HttpGatewayConfig,
    pool: SharedBackendPool,
    policy: SharedGatewayPolicy,
    sql_cache: HttpSqlCache,
    drain: crate::gateway_drain::GatewayDrain,
}

impl HttpGateway {
    pub fn new(config: HttpGatewayConfig, pool: SharedBackendPool) -> Self {
        Self {
            config,
            pool,
            policy: Arc::new(GatewayPolicy::default()),
            sql_cache: HttpSqlCache::default(),
            drain: crate::gateway_drain::GatewayDrain::new(),
        }
    }

    /// Take part in the daemon's shutdown drain: stop accepting when it
    /// closes, and count each accepted request until it is answered.
    pub fn with_drain(mut self, drain: crate::gateway_drain::GatewayDrain) -> Self {
        self.drain = drain;
        self
    }

    /// Share the daemon's SQL result cache with this stateless gateway.
    #[cfg(feature = "query-cache")]
    pub fn with_query_cache(mut self, cache: Option<Arc<crate::cache::QueryCache>>) -> Self {
        self.sql_cache.cache = cache;
        self
    }

    /// Allow broad read caching only when the operator vouches for the
    /// backend's side-effect and volatility contract. The default still
    /// permits the conservative literal scalar-read subset.
    #[cfg(feature = "query-cache")]
    pub fn with_trusted_read_effects(mut self, trusted: bool) -> Self {
        self.sql_cache.trust_backend_read_effects = trusted;
        self
    }

    /// Apply the relay's cache rules to this gateway's statements: the
    /// configured volatile functions and table exclusions (system catalogs,
    /// time-travel and ambiguous text are refused regardless).
    #[cfg(feature = "query-cache")]
    pub fn with_cache_rules(
        mut self,
        volatile_scan: Arc<crate::sql_text::VolatileScan>,
        table_exclusions: Option<Arc<crate::sql_text::TableExclusions>>,
    ) -> Self {
        self.sql_cache.volatile_scan = Some(volatile_scan);
        self.sql_cache.table_exclusions = table_exclusions;
        self
    }

    /// Attach `PX-F05` catalog dependency resolution (`views`, `RLS`, `partitions`).
    #[cfg(feature = "query-cache")]
    pub fn with_dependency_resolver(
        mut self,
        resolver: Option<Arc<crate::gateway_cache::GatewayDepCache>>,
    ) -> Self {
        self.sql_cache.dep_resolver = resolver;
        self
    }

    /// Apply the PG-wire request policies (rate limit, rewrite, circuit
    /// breaker) to this gateway's requests (H-06).
    pub fn with_policy(mut self, policy: SharedGatewayPolicy) -> Self {
        self.policy = policy;
        self
    }

    pub async fn run(self) -> Result<()> {
        let listener = crate::server::bind_reuseport(&self.config.listen_address).map_err(|e| {
            ProxyError::Network(format!(
                "HTTP gateway bind {}: {}",
                self.config.listen_address, e
            ))
        })?;
        tracing::info!(
            addr = %self.config.listen_address,
            tls = self.config.use_proxy_tls,
            "HTTP SQL gateway listening (SO_REUSEPORT)"
        );
        // Admission cap (H-06 `max_concurrent_requests`): the
        // `(max_concurrent_requests + 1)`-th concurrent request is rejected
        // with 503 + `Retry-After` instead of queuing forever.
        let admission = Arc::new(tokio::sync::Semaphore::new(
            self.config.max_concurrent_requests,
        ));
        #[cfg(feature = "query-cache")]
        let sql_cache = {
            let mut sc = self.sql_cache;
            sc.build_default(&self.config);
            sc
        };
        #[cfg(not(feature = "query-cache"))]
        let sql_cache = self.sql_cache;
        let drain = self.drain.clone();
        let cfg = Arc::new(self.config);
        let pool = self.pool.clone();
        let policy = self.policy.clone();
        let accept_errors = crate::accept::AcceptErrors::new("HTTP gateway");
        loop {
            let accepted = tokio::select! {
                biased;
                () = drain.closed() => {
                    tracing::info!(addr = %cfg.listen_address, "HTTP SQL gateway draining: listener closed");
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
            let cfg = cfg.clone();
            let pool = pool.clone();
            let admission = admission.clone();
            let policy = policy.clone();
            let sql_cache = sql_cache.clone();
            tokio::spawn(async move {
                let _in_flight = in_flight;
                if let Err(e) =
                    Self::handle(stream, peer, cfg, pool, admission, policy, sql_cache).await
                {
                    tracing::debug!(%peer, "HTTP gateway error: {}", e);
                }
            });
        }
    }

    pub(crate) async fn handle(
        stream: tokio::net::TcpStream,
        peer: std::net::SocketAddr,
        cfg: Arc<HttpGatewayConfig>,
        pool: SharedBackendPool,
        admission: Arc<tokio::sync::Semaphore>,
        policy: SharedGatewayPolicy,
        sql_cache: HttpSqlCache,
    ) -> Result<()> {
        use crate::http_util;
        let client_stream =
            http_util::accept_gateway_stream(stream, cfg.use_proxy_tls, &policy).await?;
        let (reader, writer) = tokio::io::split(client_stream);
        let mut writer = ResponseWriter::new(writer);
        let mut reader = BufReader::new(reader);

        // Bounded request read: overall deadline + header count/byte caps.
        let deadline = tokio::time::Instant::now() + http_util::HTTP_READ_TIMEOUT;
        let head = match http_util::read_head(&mut reader, deadline).await {
            Ok(h) => h,
            Err(_) => return Ok(()), // timeout / oversized headers / early close
        };
        let method = head.method.as_str();
        let path = head.path.as_str();

        // Liveness probe.
        if method == "GET" && (path == "/health" || path == "/") {
            return Self::respond(&mut writer, 200, &json!({"status":"ok"})).await;
        }
        // A port probe connects and sends nothing.
        #[cfg(feature = "observability")]
        if !method.is_empty() {
            writer.span = crate::observability::request_span("http_gateway.sql", &head.headers);
        }
        let (effective_user, backend_auth, tenant) = if cfg.use_proxy_auth {
            match policy
                .authenticate_http(&head.headers, Some(peer.ip()), &cfg.tenant_header)
                .await
            {
                Ok((auth, resolved_tenant)) => (
                    auth.user_id,
                    Some((auth.role, auth.password)),
                    resolved_tenant,
                ),
                Err(crate::gateway_policy::GatewayHttpAuthError::Unauthorized) => {
                    return Self::respond(&mut writer, 401, &json!({"error":"unauthorized"})).await;
                }
                Err(crate::gateway_policy::GatewayHttpAuthError::Forbidden(msg)) => {
                    return Self::respond(&mut writer, 403, &json!({"error": msg})).await;
                }
                Err(crate::gateway_policy::GatewayHttpAuthError::Unavailable(msg)) => {
                    return Self::respond(&mut writer, 503, &json!({"error": msg})).await;
                }
            }
        } else {
            // Constant-time Bearer check (no `==` short-circuit oracle; no per-request
            // format! of the expected token).
            let authorized = match cfg.auth_token.as_ref() {
                None => true,
                Some(tok) => head
                    .header("authorization")
                    .and_then(|v| v.strip_prefix("Bearer "))
                    .map(|got| http_util::constant_time_eq_str(got, tok))
                    .unwrap_or(false),
            };
            if !authorized {
                policy.record_auth_outcome("", Some(peer.ip()), false);
                return Self::respond(&mut writer, 401, &json!({"error":"unauthorized"})).await;
            }
            // H-06: defer tenant resolution on `POST /sql` until JSON body `options.tenant`
            // is parsed so headerless body-specified tenants are still validated through
            // `policy.request_tenant` (while refusing header/body mismatches).
            let tenant = if method == "POST" && path == "/sql" {
                None
            } else {
                match policy.request_tenant(|name| head.header(name)) {
                    Ok(t) => t,
                    Err(denied) => {
                        return Self::respond(
                            &mut writer,
                            denied.http_status(),
                            &json!({"error": denied.to_string()}),
                        )
                        .await
                    }
                }
            };
            (cfg.backend_user.clone(), None, tenant)
        };
        #[cfg(feature = "observability")]
        if let Some(span) = &mut writer.span {
            span.set_attribute("user", &effective_user);
        }
        if let Err(denied) = policy.check_hba(
            cfg.enforce_hba,
            Some(peer.ip()),
            &effective_user,
            cfg.backend_database.as_deref(),
        ) {
            return Self::respond(
                &mut writer,
                denied.http_status(),
                &json!({"error": denied.to_string()}),
            )
            .await;
        }
        let mut min_lsn = match policy.request_min_lsn(|name| head.header(name)) {
            Ok(v) => v,
            Err(err) => {
                return Self::respond(&mut writer, 400, &json!({"error": err.to_string()})).await
            }
        };
        let header_consistency = match head.header(READ_CONSISTENCY_HEADER) {
            Some(raw) => match ReadConsistency::parse(raw) {
                Ok(c) => Some(c),
                Err(msg) => {
                    return Self::respond(&mut writer, 400, &json!({"error": msg})).await;
                }
            },
            None => None,
        };
        #[cfg(feature = "oads")]
        if path != "/sql" {
            if let Some(oads_reg) = policy.oads_registry() {
                if oads_reg.has_http_hooks() {
                    if head.content_length > http_util::MAX_HTTP_BODY_BYTES {
                        return Self::respond(
                            &mut writer,
                            413,
                            &json!({"error":"request body too large"}),
                        )
                        .await;
                    }
                    let body_buf = if head.content_length > 0 {
                        match http_util::read_body(&mut reader, head.content_length, deadline).await
                        {
                            Ok(b) => b,
                            Err(_) => return Ok(()),
                        }
                    } else {
                        Vec::new()
                    };
                    let mut inbound = std::collections::HashMap::with_capacity(head.headers.len());
                    for line in &head.headers {
                        if let Some((k, v)) = line.split_once(':') {
                            inbound.insert(k.trim().to_ascii_lowercase(), v.trim().to_string());
                        }
                    }
                    let sid = inbound
                        .get("x-oads-session")
                        .cloned()
                        .unwrap_or_else(|| format!("http:{}:{}", peer.ip(), effective_user));
                    let sess = oads_reg.sessions().get_or_create(
                        &sid,
                        &effective_user,
                        cfg.backend_database.as_deref().unwrap_or(""),
                        &peer.ip().to_string(),
                    );
                    let ctx = sess.request_context(crate::oads::OadsProtocol::HttpSql, inbound);
                    if let Some(resp) = oads_reg
                        .handle_http_custom_route(&ctx, method, path, &body_buf)
                        .await
                    {
                        // Not a statement, and its `traceparent` is its own.
                        #[cfg(feature = "observability")]
                        if let Some(span) = writer.span.take() {
                            span.discard();
                        }
                        let mut extra = String::new();
                        for (k, v) in resp.extra_headers {
                            let sk = k.replace(['\r', '\n', ':'], "");
                            let sv = v.replace(['\r', '\n'], "");
                            if !sk.is_empty() {
                                extra.push_str(&format!("{sk}: {sv}\r\n"));
                            }
                        }
                        return Self::respond_with_extra_headers(
                            &mut writer,
                            resp.status,
                            &resp.body,
                            &extra,
                        )
                        .await;
                    }
                }
            }
        }
        if method != "POST" {
            return Self::respond(&mut writer, 405, &json!({"error":"use POST /sql"})).await;
        }
        // Reject an oversized declared body BEFORE allocating for it.
        if head.content_length > http_util::MAX_HTTP_BODY_BYTES {
            return Self::respond(&mut writer, 413, &json!({"error":"request body too large"}))
                .await;
        }
        let array_mode = head
            .header("neon-array-mode")
            .map(|v| v.eq_ignore_ascii_case("true"))
            .unwrap_or(false);

        let body_buf = match http_util::read_body(&mut reader, head.content_length, deadline).await
        {
            Ok(b) => b,
            Err(_) => return Ok(()),
        };
        let req: Value = match serde_json::from_slice(&body_buf) {
            Ok(v) => v,
            Err(e) => {
                return Self::respond(
                    &mut writer,
                    400,
                    &json!({"error": format!("invalid JSON: {}", e)}),
                )
                .await
            }
        };
        let body_opts = BodyGatewayOptions::from_request(&req);
        let array_mode = array_mode || body_opts.array_mode.unwrap_or(false);
        let read_consistency = match body_opts.read_consistency {
            Some(raw) => match ReadConsistency::parse(raw) {
                Ok(body_c) => match header_consistency {
                    Some(hdr_c) if hdr_c != body_c => {
                        return Self::respond(
                            &mut writer,
                            400,
                            &json!({"error": "conflicting read_consistency between header and request body"}),
                        )
                        .await;
                    }
                    _ => Some(body_c),
                },
                Err(msg) => return Self::respond(&mut writer, 400, &json!({"error": msg})).await,
            },
            None => header_consistency,
        };
        if body_opts.min_lsn.is_some() || body_opts.resume_token.is_some() {
            match policy.request_min_lsn(|name| match name {
                crate::gateway_policy::MIN_LSN_HEADER => body_opts.min_lsn,
                crate::gateway_policy::RESUME_TOKEN_HEADER => body_opts.resume_token,
                _ => None,
            }) {
                Ok(Some(lsn)) => {
                    min_lsn = Some(min_lsn.map_or(lsn, |cur| cur.max(lsn)));
                }
                Ok(None) => {}
                Err(err) => {
                    return Self::respond(&mut writer, 400, &json!({"error": err.to_string()}))
                        .await;
                }
            }
        }
        // Resolve and validate tenant from header (preferred) or body `options.tenant`.
        let tenant = if cfg.use_proxy_auth {
            match (tenant, body_opts.tenant) {
                (Some(hdr_t), Some(body_t)) if hdr_t.0 != body_t => {
                    return Self::respond(
                        &mut writer,
                        403,
                        &json!({"error": "tenant mismatch between header and request body"}),
                    )
                    .await;
                }
                (hdr_t, _) => hdr_t,
            }
        } else {
            let mut saw_hdr: Option<&str> = None;
            let resolved = policy.request_tenant(|name| {
                let h = head.header(name);
                saw_hdr = h;
                h.or(body_opts.tenant)
            });
            if let (Some(h), Some(b)) = (saw_hdr, body_opts.tenant) {
                if h != b {
                    return Self::respond(
                        &mut writer,
                        403,
                        &json!({"error": "tenant mismatch between header and request body"}),
                    )
                    .await;
                }
            }
            match resolved {
                Ok(t) => t,
                Err(denied) => {
                    return Self::respond(
                        &mut writer,
                        denied.http_status(),
                        &json!({"error": denied.to_string()}),
                    )
                    .await;
                }
            }
        };

        // Neon-compatible transactional batch payload: `{ "queries": [{ "query": "...", "params": [...] }, ...] }`.
        if let Some(queries_val) = req.get("queries") {
            let Some(arr) = queries_val.as_array() else {
                return Self::respond(
                    &mut writer,
                    400,
                    &json!({"error": "'queries' must be an array"}),
                )
                .await;
            };
            if arr.is_empty() {
                return Self::respond(
                    &mut writer,
                    400,
                    &json!({"error": "'queries' must not be empty"}),
                )
                .await;
            }
            let mut items = Vec::with_capacity(arr.len());
            for (idx, item) in arr.iter().enumerate() {
                let q = item
                    .get("query")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .trim();
                if q.is_empty() {
                    return Self::respond(
                        &mut writer,
                        400,
                        &json!({"error": format!("queries[{idx}] missing 'query'")}),
                    )
                    .await;
                }
                items.push(BatchQueryItem {
                    sql: q.to_string(),
                    params: parse_params(item.get("params")),
                });
            }
            let read_only = head
                .header("neon-batch-read-only")
                .map(|v| v.eq_ignore_ascii_case("true"))
                .unwrap_or(false);
            let deferrable = head
                .header("neon-batch-deferrable")
                .map(|v| v.eq_ignore_ascii_case("true"))
                .unwrap_or(false);
            let begin_sql = match build_batch_begin_sql(
                head.header("neon-batch-isolation-level"),
                read_only,
                deferrable,
            ) {
                Ok(s) => s,
                Err(msg) => {
                    return Self::respond(&mut writer, 400, &json!({"error": msg})).await;
                }
            };
            let _permit = match admission.try_acquire() {
                Ok(p) => p,
                Err(_) => return Self::respond_busy(&mut writer).await,
            };
            if let Err(denied) = policy
                .await_switchover(
                    &items[0].sql,
                    !read_only,
                    Duration::from_millis(cfg.query_timeout_ms),
                )
                .await
            {
                let retry_after = format!(
                    "Retry-After: {}\r\n",
                    crate::http_util::GATEWAY_BUSY_RETRY_AFTER_SECS
                );
                return Self::respond_with_extra_headers(
                    &mut writer,
                    denied.http_status(),
                    &json!({"error": denied.to_string()}),
                    &retry_after,
                )
                .await;
            }
            let node = format!("{}:{}", cfg.backend_host, cfg.backend_port);
            let who = RequestIdentity {
                peer: Some(peer.ip()),
                user: &effective_user,
                database: cfg.backend_database.as_deref(),
                tenant: tenant.as_ref(),
                sql: None,
            };
            let mut admitted_items = Vec::with_capacity(items.len());
            for item in items {
                let admitted = match crate::server::admission::admit_gateway_statement(
                    crate::server::admission::AdmissionEntryPoint::HttpSql,
                    &item.sql,
                    &policy,
                    who,
                    crate::server::admission::RateLimitMode::Defer,
                )
                .await
                {
                    Ok(a) => a,
                    Err(refusal) => {
                        let status = refusal.http_status();
                        let sqlstate = refusal.sqlstate().to_string();
                        let err = SqlError::new(
                            status,
                            refusal.message,
                            "statement refused",
                            Some(sqlstate),
                        );
                        return Self::respond(&mut writer, err.status, &err.to_neon_json()).await;
                    }
                };
                admitted_items.push(BatchQueryItem {
                    sql: admitted.sql.into_owned(),
                    params: item.params,
                });
            }
            let _rate_guard = match policy
                .admit_request_guarded(who.with_sql(Some(&admitted_items[0].sql)))
                .await
            {
                Ok(guard) => guard,
                Err(denied) => {
                    return Self::respond(
                        &mut writer,
                        denied.http_status(),
                        &json!({"error": denied.to_string()}),
                    )
                    .await;
                }
            };
            let _node_admission = match policy.check_node(&node) {
                Ok(a) => a,
                Err(denied) => {
                    return Self::respond(
                        &mut writer,
                        denied.http_status(),
                        &json!({"error": denied.to_string()}),
                    )
                    .await;
                }
            };
            let _query_permit = match policy.admit_tenant_query(tenant.as_ref()).await {
                Ok(p) => p,
                Err(denied) => {
                    return Self::respond(
                        &mut writer,
                        denied.http_status(),
                        &json!({"error": denied.to_string()}),
                    )
                    .await;
                }
            };
            let mut extra = String::new();
            if let Some(rc) = read_consistency {
                extra.push_str(&format!("X-Helios-Read-Consistency: {}\r\n", rc.as_str()));
            }
            match Self::run_batch(
                &cfg,
                &pool,
                &policy,
                &begin_sql,
                &admitted_items,
                backend_auth.as_ref(),
                array_mode,
            )
            .await
            {
                Ok(results) => {
                    extra.push_str(&policy.commit_lsn_extra_header());
                    return Self::respond_with_extra_headers(
                        &mut writer,
                        200,
                        &json!({ "results": results }),
                        &extra,
                    )
                    .await;
                }
                Err(e) => {
                    #[cfg(feature = "observability")]
                    if let Some(span) = &mut writer.span {
                        span.fail(match &e.sqlstate {
                            Some(code) => format!("{} {code}", e.kind),
                            None => e.kind.to_string(),
                        });
                    }
                    return Self::respond_with_extra_headers(
                        &mut writer,
                        e.status,
                        &e.to_neon_json(),
                        &extra,
                    )
                    .await;
                }
            }
        }

        let sql = req
            .get("query")
            .and_then(|q| q.as_str())
            .unwrap_or("")
            .trim();
        if sql.is_empty() {
            return Self::respond(&mut writer, 400, &json!({"error":"missing 'query'"})).await;
        }
        #[cfg(feature = "observability")]
        if let Some(span) = &mut writer.span {
            span.join_sql_comment(sql);
        }
        let params = parse_params(req.get("params"));

        // Admission cap (H-06 `max_concurrent_requests`): only the actual
        // backend-hitting work is gated, not the health probe / auth-failure
        // / malformed-request paths above.
        let _permit = match admission.try_acquire() {
            Ok(p) => p,
            Err(_) => return Self::respond_busy(&mut writer).await,
        };
        if let Err(denied) = policy
            .await_switchover(sql, false, Duration::from_millis(cfg.query_timeout_ms))
            .await
        {
            let retry_after = format!(
                "Retry-After: {}\r\n",
                crate::http_util::GATEWAY_BUSY_RETRY_AFTER_SECS
            );
            return Self::respond_with_extra_headers(
                &mut writer,
                denied.http_status(),
                &json!({"error": denied.to_string()}),
                &retry_after,
            )
            .await;
        }
        let node = format!("{}:{}", cfg.backend_host, cfg.backend_port);

        #[cfg(feature = "oads")]
        let mut oads_extra_headers = String::new();
        #[cfg(feature = "oads")]
        let (oads_ctx, oads_exec_and_tables, sql_owned, oads_synthetic) = if let Some(reg) =
            policy.oads_registry()
        {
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
                .unwrap_or_else(|| format!("http:{}:{}", peer.ip(), effective_user));
            let sess = reg.sessions().get_or_create(
                &sid,
                &effective_user,
                cfg.backend_database.as_deref().unwrap_or(""),
                &peer.ip().to_string(),
            );
            let ctx = sess.request_context(crate::oads::OadsProtocol::HttpSql, inbound);
            if reg.has_http_hooks() {
                match reg.run_http_before_request(&ctx).await {
                    Ok(hdrs) => {
                        for (k, v) in hdrs {
                            oads_extra_headers.push_str(&format!("{k}: {v}\r\n"));
                        }
                    }
                    Err(refusal) => {
                        let mut err_hdrs = oads_extra_headers;
                        for (k, v) in &refusal.extra_headers {
                            err_hdrs.push_str(&format!("{k}: {v}\r\n"));
                        }
                        for (k, v) in reg.run_http_after_response(&ctx, refusal.http_status) {
                            err_hdrs.push_str(&format!("{k}: {v}\r\n"));
                        }
                        return Self::respond_with_extra_headers(
                            &mut writer,
                            refusal.http_status,
                            &refusal.to_http_json(),
                            &err_hdrs,
                        )
                        .await;
                    }
                }
            }
            if reg.has_query_pipeline() {
                let (action, exec) = reg.run_pre_query_pipeline(&ctx, sql).await;
                match action {
                    crate::oads::OadsPreQueryAction::Refuse(refusal) => {
                        let mut err_hdrs = oads_extra_headers;
                        for (k, v) in &refusal.extra_headers {
                            err_hdrs.push_str(&format!("{k}: {v}\r\n"));
                        }
                        for (k, v) in reg.run_http_after_response(&ctx, refusal.http_status) {
                            err_hdrs.push_str(&format!("{k}: {v}\r\n"));
                        }
                        return Self::respond_with_extra_headers(
                            &mut writer,
                            refusal.http_status,
                            &refusal.to_http_json(),
                            &err_hdrs,
                        )
                        .await;
                    }
                    crate::oads::OadsPreQueryAction::Reply(synth) => {
                        let body = synth.to_http_json(array_mode);
                        let mut hdrs = oads_extra_headers;
                        for (k, v) in &synth.extra_headers {
                            hdrs.push_str(&format!("{k}: {v}\r\n"));
                        }
                        let outcome = crate::oads::OadsQueryOutcome {
                            sql: exec.effective_sql.clone(),
                            tables: exec.tables.clone(),
                            command_tag: synth.command_tag.clone(),
                            rows: synth.rows.len() as u64,
                            elapsed_us: 0,
                            lsn: 0,
                            error: None,
                        };
                        for (k, v) in reg.finish_query_pipeline(&ctx, exec, &outcome).await {
                            hdrs.push_str(&format!("{k}: {v}\r\n"));
                        }
                        for (k, v) in reg.run_http_after_response(&ctx, 200) {
                            hdrs.push_str(&format!("{k}: {v}\r\n"));
                        }
                        hdrs.push_str(&policy.commit_lsn_extra_header());
                        return Self::respond_with_extra_headers(&mut writer, 200, &body, &hdrs)
                            .await;
                    }
                    crate::oads::OadsPreQueryAction::Rewrite(new_sql) => {
                        let tables = exec.tables.clone();
                        (
                            Some(ctx),
                            Some((exec, tables)),
                            Some(new_sql),
                            None::<Value>,
                        )
                    }
                    _ => {
                        let tables = exec.tables.clone();
                        (Some(ctx), Some((exec, tables)), None, None::<Value>)
                    }
                }
            } else {
                (Some(ctx), None, None, None::<Value>)
            }
        } else {
            (None, None, None, None::<Value>)
        };
        #[cfg(feature = "oads")]
        let _ = oads_synthetic;
        #[cfg(feature = "oads")]
        let effective_sql = sql_owned.as_deref().unwrap_or(sql);
        #[cfg(not(feature = "oads"))]
        let effective_sql = sql;
        #[cfg(feature = "oads")]
        let oads_tables_ref: &[String] = oads_exec_and_tables
            .as_ref()
            .map(|(_, t)| t.as_slice())
            .unwrap_or(&[]);
        #[cfg(feature = "oads")]
        let oads_started = std::time::Instant::now();

        // Single canonical admission pipeline (Row 23): anomaly observation ->
        // WASM plugins -> `[query_rewrite]` -> `[multi_tenancy]` row filter ->
        // `[rate_limit]` on final SQL.
        let who = RequestIdentity {
            peer: Some(peer.ip()),
            user: &effective_user,
            database: cfg.backend_database.as_deref(),
            tenant: tenant.as_ref(),
            sql: Some(effective_sql),
        };
        let admitted = match crate::server::admission::admit_gateway_statement(
            crate::server::admission::AdmissionEntryPoint::HttpSql,
            effective_sql,
            &policy,
            who,
            crate::server::admission::RateLimitMode::Check,
        )
        .await
        {
            Ok(a) => a,
            Err(refusal) => {
                let status = refusal.http_status();
                let sqlstate = refusal.sqlstate().to_string();
                let err =
                    SqlError::new(status, refusal.message, "statement refused", Some(sqlstate));
                return Self::respond(&mut writer, err.status, &err.to_neon_json()).await;
            }
        };
        let _rate_guard = admitted.rate_guard;
        let effective_sql = admitted.sql;

        // Held for the request: a half-open circuit's probe slot.
        let _node_admission = match policy.check_node(&node) {
            Ok(admission) => admission,
            Err(denied) => {
                return Self::respond(
                    &mut writer,
                    denied.http_status(),
                    &json!({"error": denied.to_string()}),
                )
                .await;
            }
        };

        // `[multi_tenancy]` active-query cap: the tenant's permit is held for
        // the request and returned on every path when it drops.
        let _query_permit = match policy.admit_tenant_query(tenant.as_ref()).await {
            Ok(p) => p,
            Err(denied) => {
                return Self::respond(
                    &mut writer,
                    denied.http_status(),
                    &json!({"error": denied.to_string()}),
                )
                .await;
            }
        };

        let (result, outcome) = Self::run_sql(
            &cfg,
            &pool,
            &policy,
            HttpSqlRequest {
                peer: Some(peer.ip()),
                user: &effective_user,
                backend_auth: backend_auth.as_ref(),
                tenant: tenant.as_ref(),
                sql: effective_sql.as_ref(),
                params: &params,
                array_mode,
                min_lsn,
                read_consistency,
                #[cfg(feature = "oads")]
                oads_ctx: oads_ctx.as_ref(),
                #[cfg(feature = "oads")]
                oads_tables: oads_tables_ref,
            },
            &sql_cache,
        )
        .await;
        #[cfg(feature = "observability")]
        if let (Some(span), Err(e)) = (&mut writer.span, &result) {
            span.fail(match &e.sqlstate {
                Some(code) => format!("{} {code}", e.kind),
                None => e.kind.to_string(),
            });
        }
        #[cfg(feature = "oads")]
        if let (Some(reg), Some(ctx)) = (policy.oads_registry(), oads_ctx.as_ref()) {
            let status_code = result.as_ref().map_or_else(|e| e.status, |_| 200);
            if let Some((exec, tables)) = oads_exec_and_tables {
                let rows = result
                    .as_ref()
                    .ok()
                    .and_then(|v| v.get("rowCount"))
                    .and_then(Value::as_u64)
                    .unwrap_or(0);
                let cmd = result
                    .as_ref()
                    .ok()
                    .and_then(|v| v.get("command"))
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_string();
                let oads_outcome = crate::oads::OadsQueryOutcome {
                    sql: effective_sql.to_string(),
                    tables,
                    command_tag: cmd,
                    rows,
                    elapsed_us: oads_started.elapsed().as_micros() as u64,
                    lsn: 0,
                    error: result.as_ref().err().map(|e| e.message.clone()),
                };
                for (k, v) in reg.finish_query_pipeline(ctx, exec, &oads_outcome).await {
                    oads_extra_headers.push_str(&format!("{k}: {v}\r\n"));
                }
            }
            for (k, v) in reg.run_http_after_response(ctx, status_code) {
                oads_extra_headers.push_str(&format!("{k}: {v}\r\n"));
            }
        }
        let mut extra = outcome
            .map(|o| format!("X-Helios-Cache: {}\r\n", o.as_str()))
            .unwrap_or_default();
        if let Some(rc) = read_consistency {
            extra.push_str(&format!("X-Helios-Read-Consistency: {}\r\n", rc.as_str()));
        }
        #[cfg(feature = "oads")]
        extra.push_str(&oads_extra_headers);
        match result {
            Ok(body) => {
                extra.push_str(&policy.commit_lsn_extra_header());
                Self::respond_with_extra_headers(&mut writer, 200, &body, &extra).await
            }
            Err(e) => {
                let body = e.to_neon_json();
                Self::respond_with_extra_headers(&mut writer, e.status, &body, &extra).await
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn run_batch(
        cfg: &HttpGatewayConfig,
        pool: &SharedBackendPool,
        policy: &GatewayPolicy,
        begin_sql: &str,
        items: &[BatchQueryItem],
        backend_auth: Option<&(String, String)>,
        array_mode: bool,
    ) -> std::result::Result<Vec<Value>, Box<SqlError>> {
        let node = format!("{}:{}", cfg.backend_host, cfg.backend_port);
        let (buser, bpassword) = match backend_auth {
            Some((role, pwd)) => (role.clone(), Some(pwd.clone())),
            None => (cfg.backend_user.clone(), cfg.backend_password.clone()),
        };
        let (tls_mode, tls_config) = policy.backend_tls();
        let bcfg = BackendConfig {
            host: cfg.backend_host.clone(),
            port: cfg.backend_port,
            user: buser,
            password: bpassword,
            database: cfg.backend_database.clone(),
            application_name: Some("heliosproxy-http".to_string()),
            tls_mode,
            connect_timeout: Duration::from_secs(5),
            query_timeout: Duration::from_millis(cfg.query_timeout_ms),
            tls_config,
        };
        let mut client = pool.acquire(&bcfg).await.map_err(|e| {
            policy.record(&node, false, &e.to_string());
            Box::new(SqlError::new(
                400,
                format!("backend connect: {}", e),
                "backend connect failed",
                None,
            ))
        })?;
        let mirror_flip_epoch = policy.mirror_flip_epoch();
        let mut mirror_writes: Vec<crate::mirror::MirrorStatement> = Vec::new();
        if let Err(e) = client.simple_query_bounded(begin_sql, 0, 0).await {
            let sqlstate = client.last_error_sqlstate().map(str::to_string);
            pool.discard(client);
            return Err(Box::new(SqlError::new(
                400,
                e.to_string(),
                "backend error",
                sqlstate,
            )));
        }
        let mut results = Vec::with_capacity(items.len());
        let mut clean = true;
        for item in items {
            let sql = item.sql.as_str();
            let res = if item.params.is_empty() {
                client
                    .simple_query_bounded(sql, cfg.max_result_rows, cfg.max_result_bytes)
                    .await
            } else {
                let bound = params_to_bound(&item.params);
                let refs: Vec<Option<&str>> = bound.iter().map(|v| v.as_deref()).collect();
                client
                    .query_bound_bounded(sql, &refs, cfg.max_result_rows, cfg.max_result_bytes)
                    .await
            };
            policy
                .note_statement(sql, crate::gateway_policy::GatewayKind::Http)
                .await;
            match res {
                Ok(bounded) => {
                    if bounded.truncation.is_truncated() {
                        crate::gateway_policy::note_result_refused(
                            crate::gateway_policy::ResultGateway::Http,
                        );
                        let _ = client.simple_query_bounded("ROLLBACK", 0, 0).await;
                        pool.release(&bcfg, client);
                        let message = crate::gateway_policy::result_cap_message(
                            "http_gateway",
                            bounded.truncation,
                            cfg.max_result_rows,
                            cfg.max_result_bytes,
                        );
                        return Err(Box::new(SqlError::new(
                            413,
                            message,
                            "result too large",
                            None,
                        )));
                    }
                    if !statement_is_session_neutral(sql) {
                        clean = false;
                    }
                    if policy.has_mirror() && crate::mirror::is_mirror_write_sql(sql) {
                        mirror_writes.push(crate::mirror::MirrorStatement::with_params(
                            sql,
                            params_to_bound(&item.params),
                        ));
                    }
                    results.push(neon_result(&bounded.result, array_mode));
                }
                Err(e) => {
                    let sqlstate = client.last_error_sqlstate().map(str::to_string);
                    let _ = client.simple_query_bounded("ROLLBACK", 0, 0).await;
                    pool.discard(client);
                    return Err(Box::new(SqlError::new(
                        400,
                        e.to_string(),
                        "backend error",
                        sqlstate,
                    )));
                }
            }
        }
        if let Err(e) = client.simple_query_bounded("COMMIT", 0, 0).await {
            let sqlstate = client.last_error_sqlstate().map(str::to_string);
            pool.discard(client);
            return Err(Box::new(SqlError::new(
                400,
                e.to_string(),
                "backend error",
                sqlstate,
            )));
        }
        if !mirror_writes.is_empty() {
            policy.offer_gateway_committed_writes(mirror_writes, mirror_flip_epoch);
        }
        policy.record(&node, true, "");
        if clean {
            pool.release(&bcfg, client);
        } else {
            pool.discard(client);
        }
        Ok(results)
    }

    async fn run_sql(
        cfg: &HttpGatewayConfig,
        pool: &SharedBackendPool,
        policy: &GatewayPolicy,
        request: HttpSqlRequest<'_>,
        _sql_cache: &HttpSqlCache,
    ) -> (
        std::result::Result<Value, SqlError>,
        Option<crate::gateway_cache::CacheOutcome>,
    ) {
        let HttpSqlRequest {
            peer,
            user,
            backend_auth,
            tenant,
            sql,
            params,
            array_mode,
            min_lsn,
            read_consistency,
            #[cfg(feature = "oads")]
            oads_ctx,
            #[cfg(feature = "oads")]
            oads_tables,
        } = request;
        let bypass_cache_for_consistency = read_consistency == Some(ReadConsistency::Strong);
        #[cfg(not(feature = "query-cache"))]
        let _ = (bypass_cache_for_consistency, tenant);
        #[cfg(feature = "query-cache")]
        let (gw_cache, mut cache_ticket, cache_outcome) = {
            let backend_role = backend_auth
                .map(|(role, _)| role.as_str())
                .unwrap_or(cfg.backend_user.as_str());
            match _sql_cache.for_role(cfg, backend_role) {
                None => (None, None, None),
                Some(gw_cache) if bypass_cache_for_consistency => {
                    crate::gateway_cache::record(
                        crate::gateway_policy::GatewayKind::Http,
                        crate::gateway_cache::CacheOutcome::Bypass,
                    );
                    (
                        Some(gw_cache),
                        None,
                        Some(crate::gateway_cache::CacheOutcome::Bypass),
                    )
                }
                Some(gw_cache) => {
                    let shape: &[u8] = if array_mode { b"array" } else { b"object" };
                    let key = crate::gateway_cache::GatewayKey {
                        principal: Some(user),
                        tenant: tenant.map(|t| t.0.as_str()),
                        params,
                        shape,
                    };
                    match gw_cache.lookup_with_min_lsn(sql, &key, min_lsn).await {
                        crate::gateway_cache::GatewayLookup::Hit { data, .. } => {
                            let body = serde_json::from_slice(&data).map_err(|error| {
                                SqlError::new(
                                    400,
                                    format!("cached HTTP result is invalid JSON: {error}"),
                                    "invalid cached result",
                                    None,
                                )
                            });
                            return (body, Some(crate::gateway_cache::CacheOutcome::Hit));
                        }
                        crate::gateway_cache::GatewayLookup::Miss(ticket) => (
                            Some(gw_cache),
                            Some(ticket),
                            Some(crate::gateway_cache::CacheOutcome::Miss),
                        ),
                        crate::gateway_cache::GatewayLookup::Bypass(_) => (
                            Some(gw_cache),
                            None,
                            Some(crate::gateway_cache::CacheOutcome::Bypass),
                        ),
                    }
                }
            }
        };
        #[cfg(not(feature = "query-cache"))]
        let cache_outcome: Option<crate::gateway_cache::CacheOutcome> = {
            let _ = min_lsn;
            None
        };
        let node = format!("{}:{}", cfg.backend_host, cfg.backend_port);
        let (buser, bpassword) = match backend_auth {
            Some((role, pwd)) => (role.clone(), Some(pwd.clone())),
            None => (cfg.backend_user.clone(), cfg.backend_password.clone()),
        };
        let (tls_mode, tls_config) = policy.backend_tls();
        let bcfg = BackendConfig {
            host: cfg.backend_host.clone(),
            port: cfg.backend_port,
            user: buser,
            password: bpassword,
            database: cfg.backend_database.clone(),
            application_name: Some("heliosproxy-http".to_string()),
            tls_mode,
            connect_timeout: Duration::from_secs(5),
            query_timeout: Duration::from_millis(cfg.query_timeout_ms),
            tls_config,
        };
        let mut client = match pool.acquire(&bcfg).await {
            Ok(c) => c,
            Err(e) => {
                #[cfg(feature = "query-cache")]
                if let (Some(gc), Some(mut t)) = (gw_cache.as_ref(), cache_ticket.take()) {
                    let _ = gc;
                    let _ = &mut t;
                }
                policy.record(&node, false, &e.to_string());
                let message = format!("backend connect: {}", e);
                return (
                    Err(SqlError::new(400, message, "backend connect failed", None)),
                    cache_outcome,
                );
            }
        };
        #[cfg(feature = "query-cache")]
        if client
            .server_parameters
            .get("server_version")
            .is_some_and(|version| version.contains("HeliosDB"))
        {
            if let Some(gc) = gw_cache.as_ref() {
                gc.note_heliosdb_backend();
            } else if let Some(cache) = _sql_cache.cache.as_ref() {
                cache.note_heliosdb_backend();
            }
        }
        #[cfg(feature = "query-cache")]
        if let (Some(gc), Some(ticket)) = (gw_cache.as_ref(), cache_ticket.as_mut()) {
            gc.resolve_miss_dependencies(&mut client, ticket).await;
        }
        #[cfg(feature = "query-cache")]
        let cache_observed_lsn = policy.current_primary_lsn().unwrap_or(0);
        let started = policy.has_analytics().then(std::time::Instant::now);
        let mirror_flip_epoch = policy.mirror_flip_epoch();
        // Bounded reads: a result past `max_result_rows` / `max_result_bytes`
        // is drained (the connection stays in sync) and then refused.
        // Parameterized queries use PostgreSQL extended protocol (`Parse`/`Bind`)
        // via `query_bound_bounded` so parameter values are never spliced into SQL.
        let res = if params.is_empty() {
            client
                .simple_query_bounded(sql, cfg.max_result_rows, cfg.max_result_bytes)
                .await
        } else {
            let bound = params_to_bound(params);
            let refs: Vec<Option<&str>> = bound.iter().map(|v| v.as_deref()).collect();
            client
                .query_bound_bounded(sql, &refs, cfg.max_result_rows, cfg.max_result_bytes)
                .await
        };
        // C-02: a write retires the cached reads of its tables, whatever the
        // outcome (a statement that timed out may still commit).
        policy
            .note_statement(sql, crate::gateway_policy::GatewayKind::Http)
            .await;
        match res {
            Ok(bounded) => {
                policy.record(&node, true, "");
                if policy.has_mirror() && crate::mirror::is_mirror_write_sql(sql) {
                    policy.offer_gateway_param_write(sql, params, mirror_flip_epoch);
                }
                if let Some(started) = started {
                    policy.record_analytics(crate::gateway_policy::GatewayAnalyticsSample {
                        sql,
                        node: &node,
                        user,
                        database: cfg.backend_database.as_deref().unwrap_or(""),
                        peer,
                        duration: started.elapsed(),
                        rows: bounded.result.rows.len() as u64,
                        error: None,
                    });
                }
                // H-06: reuse the authenticated connection only when the
                // statement left no session state behind.
                if statement_is_session_neutral(sql) {
                    pool.release(&bcfg, client);
                } else {
                    pool.discard(client);
                }
                if bounded.truncation.is_truncated() {
                    crate::gateway_policy::note_result_refused(
                        crate::gateway_policy::ResultGateway::Http,
                    );
                    let message = crate::gateway_policy::result_cap_message(
                        "http_gateway",
                        bounded.truncation,
                        cfg.max_result_rows,
                        cfg.max_result_bytes,
                    );
                    return (
                        Err(SqlError::new(413, message, "result too large", None)),
                        cache_outcome,
                    );
                }
                #[cfg(feature = "oads")]
                let mut qr = bounded.result;
                #[cfg(all(feature = "oads", feature = "query-cache"))]
                let mut oads_mutated = false;
                #[cfg(feature = "oads")]
                if let (Some(reg), Some(ctx)) = (policy.oads_registry(), oads_ctx) {
                    if reg.has_response_hooks() {
                        let col_metas: Vec<crate::oads::wire::OadsColumnMeta> = qr
                            .columns
                            .iter()
                            .enumerate()
                            .map(|(i, c)| crate::oads::wire::OadsColumnMeta {
                                name: c.name.clone(),
                                table_oid: 0,
                                column_attr: i as i16,
                                type_oid: c.type_oid,
                                format_code: 0,
                            })
                            .collect();
                        let mut kept = Vec::with_capacity(qr.rows.len());
                        for row in qr.rows.drain(..) {
                            let fields: Vec<Option<Vec<u8>>> = row
                                .iter()
                                .map(|cell| match cell {
                                    TextValue::Null => None,
                                    TextValue::Text(s) => Some(s.as_bytes().to_vec()),
                                })
                                .collect();
                            match reg.run_data_row_pipeline(ctx, oads_tables, &col_metas, &fields) {
                                crate::oads::OadsRowAction::Keep => kept.push(row),
                                crate::oads::OadsRowAction::Transform(new_fields) => {
                                    #[cfg(feature = "query-cache")]
                                    {
                                        oads_mutated = true;
                                    }
                                    kept.push(
                                        new_fields
                                            .into_iter()
                                            .map(|f| match f {
                                                None => TextValue::Null,
                                                Some(b) => TextValue::Text(
                                                    String::from_utf8_lossy(&b).into_owned(),
                                                ),
                                            })
                                            .collect(),
                                    );
                                }
                                crate::oads::OadsRowAction::Drop => {
                                    #[cfg(feature = "query-cache")]
                                    {
                                        oads_mutated = true;
                                    }
                                }
                            }
                        }
                        qr.rows = kept;
                        reg.notify_response_complete(
                            ctx,
                            &crate::oads::OadsResponseSummary {
                                tables: oads_tables.to_vec(),
                                command_tag: qr.command_tag.clone(),
                                row_count: qr.rows.len() as u64,
                                had_error: false,
                                elapsed_us: 0,
                            },
                        );
                    }
                }
                #[cfg(feature = "oads")]
                let result_for_neon = &qr;
                #[cfg(not(feature = "oads"))]
                let result_for_neon = &bounded.result;
                #[cfg(all(not(feature = "oads"), feature = "query-cache"))]
                let oads_mutated = false;
                let body = neon_result(result_for_neon, array_mode);
                #[cfg(feature = "query-cache")]
                if !oads_mutated {
                    if let (Some(gc), Some(ticket)) = (gw_cache.as_ref(), cache_ticket) {
                        if let Ok(data) = serde_json::to_vec(&body) {
                            gc.store_at_lsn(
                                sql,
                                ticket,
                                bytes::Bytes::from(data),
                                result_for_neon.rows.len(),
                                cache_observed_lsn,
                            )
                            .await;
                        }
                    }
                }
                (Ok(body), cache_outcome)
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
                    let err_text = match &sqlstate {
                        Some(code) => Cow::Borrowed(code.as_str()),
                        None => Cow::Owned(e.to_string()),
                    };
                    policy.record_analytics(crate::gateway_policy::GatewayAnalyticsSample {
                        sql,
                        node: &node,
                        user,
                        database: cfg.backend_database.as_deref().unwrap_or(""),
                        peer,
                        duration: started.elapsed(),
                        rows: 0,
                        error: Some(&err_text),
                    });
                }
                pool.discard(client);
                (
                    Err(SqlError::new(400, e.to_string(), "backend error", sqlstate)),
                    cache_outcome,
                )
            }
        }
    }

    async fn respond<W: tokio::io::AsyncWrite + Unpin>(
        writer: &mut ResponseWriter<W>,
        status: u16,
        body: &Value,
    ) -> Result<()> {
        Self::respond_with_extra_headers(writer, status, body, "").await
    }

    /// Admission-cap rejection (H-06 `max_concurrent_requests`): 503 +
    /// `Retry-After`, telling the client this is transient load-shedding,
    /// not a permanent error.
    async fn respond_busy<W: tokio::io::AsyncWrite + Unpin>(
        writer: &mut ResponseWriter<W>,
    ) -> Result<()> {
        let body = json!({"error":"too many concurrent /sql requests"});
        let retry_after = format!(
            "Retry-After: {}\r\n",
            crate::http_util::GATEWAY_BUSY_RETRY_AFTER_SECS
        );
        Self::respond_with_extra_headers(writer, 503, &body, &retry_after).await
    }

    async fn respond_with_extra_headers<W: tokio::io::AsyncWrite + Unpin>(
        writer: &mut ResponseWriter<W>,
        status: u16,
        body: &Value,
        extra_headers: &str,
    ) -> Result<()> {
        let (writer, extra_headers) = writer.answer(status, extra_headers);
        let payload = serde_json::to_vec(body).unwrap_or_default();
        let status_text = crate::http_util::reason_phrase(status);
        let head = format!(
            "HTTP/1.1 {} {}\r\nContent-Type: application/json\r\nContent-Length: {}\r\n{}Connection: close\r\n\r\n",
            status, status_text, payload.len(), extra_headers,
        );
        crate::http_util::write_response_bounded(writer, head.as_bytes(), &payload, "write").await
    }
}

/// Convert typed `ParamValue` entries to extended-protocol text bind values
/// (`None` = SQL NULL) without any SQL literal quoting or interpolation.
fn params_to_bound(params: &[ParamValue]) -> Vec<Option<String>> {
    params
        .iter()
        .map(|p| match p {
            ParamValue::Null => None,
            ParamValue::Bool(b) => Some(if *b { "true" } else { "false" }.to_string()),
            ParamValue::Int(i) => Some(i.to_string()),
            ParamValue::Float(f) => {
                if f.is_nan() {
                    Some("NaN".to_string())
                } else if f.is_infinite() {
                    Some(if *f > 0.0 { "Infinity" } else { "-Infinity" }.to_string())
                } else {
                    Some(format!("{f:?}"))
                }
            }
            ParamValue::Text(s) | ParamValue::Lsn(s) => Some(s.clone()),
        })
        .collect()
}

/// Map a JSON `params` array to text-format ParamValues.
fn parse_params(v: Option<&Value>) -> Vec<ParamValue> {
    match v.and_then(|v| v.as_array()) {
        None => Vec::new(),
        Some(arr) => arr
            .iter()
            .map(|p| match p {
                Value::Null => ParamValue::Null,
                Value::Bool(b) => ParamValue::Bool(*b),
                Value::Number(n) => {
                    if let Some(i) = n.as_i64() {
                        ParamValue::Int(i)
                    } else {
                        ParamValue::Float(n.as_f64().unwrap_or(0.0))
                    }
                }
                Value::String(s) => ParamValue::Text(s.clone()),
                other => ParamValue::Text(other.to_string()),
            })
            .collect(),
    }
}

#[cfg(all(test, feature = "query-cache"))]
fn http_cache_namespace(
    cfg: &HttpGatewayConfig,
    backend_role: &str,
    tenant: Option<&GatewayTenant>,
    params: &[ParamValue],
    array_mode: bool,
) -> [u8; 32] {
    use sha2::{Digest, Sha256};

    fn field(hasher: &mut Sha256, bytes: &[u8]) {
        hasher.update((bytes.len() as u64).to_be_bytes());
        hasher.update(bytes);
    }

    let mut hasher = Sha256::new();
    hasher.update(b"heliosdb-proxy-http-sql-cache-v1");
    field(&mut hasher, cfg.backend_host.as_bytes());
    hasher.update(cfg.backend_port.to_be_bytes());
    field(&mut hasher, backend_role.as_bytes());
    field(
        &mut hasher,
        cfg.backend_database.as_deref().unwrap_or("").as_bytes(),
    );
    if let Some(tenant) = tenant {
        hasher.update([1]);
        field(&mut hasher, tenant.0.as_bytes());
    } else {
        hasher.update([0]);
    }
    hasher.update([u8::from(array_mode)]);
    hasher.update((params.len() as u64).to_be_bytes());
    for param in params {
        match param {
            ParamValue::Null => hasher.update([0]),
            ParamValue::Bool(value) => hasher.update([1, u8::from(*value)]),
            ParamValue::Int(value) => {
                hasher.update([2]);
                hasher.update(value.to_be_bytes());
            }
            ParamValue::Float(value) => {
                hasher.update([3]);
                hasher.update(value.to_bits().to_be_bytes());
            }
            ParamValue::Text(value) => {
                hasher.update([4]);
                field(&mut hasher, value.as_bytes());
            }
            ParamValue::Lsn(value) => {
                hasher.update([5]);
                field(&mut hasher, value.as_bytes());
            }
        }
    }
    hasher.finalize().into()
}

/// Build the Neon-serverless-style result body.
fn neon_result(qr: &QueryResult, array_mode: bool) -> Value {
    let command = qr
        .command_tag
        .split_whitespace()
        .next()
        .unwrap_or("")
        .to_string();
    let fields: Vec<Value> = qr
        .columns
        .iter()
        .map(|c| json!({ "name": c.name, "dataTypeID": c.type_oid }))
        .collect();
    let rows: Vec<Value> = qr
        .rows
        .iter()
        .map(|row| {
            if array_mode {
                Value::Array(row.iter().map(cell_to_json).collect())
            } else {
                let mut obj = serde_json::Map::new();
                for (i, c) in qr.columns.iter().enumerate() {
                    let v = row.get(i).map(cell_to_json).unwrap_or(Value::Null);
                    obj.insert(c.name.clone(), v);
                }
                Value::Object(obj)
            }
        })
        .collect();
    // rowCount mirrors libpq: affected rows for writes, else row count.
    let row_count = qr.rows_affected().unwrap_or(qr.rows.len() as u64);
    json!({
        "command": command,
        "rowCount": row_count,
        "rows": rows,
        "fields": fields,
        "rowAsArray": array_mode,
    })
}

fn cell_to_json(v: &TextValue) -> Value {
    match v {
        TextValue::Null => Value::Null,
        TextValue::Text(s) => Value::String(s.clone()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::backend::client::ColumnMeta;
    use tokio::io::AsyncReadExt;
    use tokio::net::TcpStream;

    fn qr() -> QueryResult {
        QueryResult {
            columns: vec![
                ColumnMeta {
                    name: "id".into(),
                    type_oid: 23,
                },
                ColumnMeta {
                    name: "name".into(),
                    type_oid: 25,
                },
            ],
            rows: vec![
                vec![TextValue::Text("1".into()), TextValue::Text("alice".into())],
                vec![TextValue::Text("2".into()), TextValue::Null],
            ],
            command_tag: "SELECT 2".into(),
        }
    }

    #[test]
    fn neon_object_mode() {
        let v = neon_result(&qr(), false);
        assert_eq!(v["command"], "SELECT");
        assert_eq!(v["rowCount"], 2);
        assert_eq!(v["rows"][0]["id"], "1");
        assert_eq!(v["rows"][0]["name"], "alice");
        assert_eq!(v["rows"][1]["name"], Value::Null);
        assert_eq!(v["fields"][0]["name"], "id");
        assert_eq!(v["fields"][0]["dataTypeID"], 23);
    }

    #[test]
    fn neon_array_mode() {
        let v = neon_result(&qr(), true);
        assert_eq!(v["rowAsArray"], true);
        assert_eq!(v["rows"][0][0], "1");
        assert_eq!(v["rows"][0][1], "alice");
    }

    #[cfg(feature = "query-cache")]
    #[test]
    fn http_cache_namespace_separates_parameters_tenants_and_result_shape() {
        let cfg = HttpGatewayConfig::default();
        let int_param = [ParamValue::Int(1)];
        let text_param = [ParamValue::Text("1".into())];
        let base = http_cache_namespace(&cfg, &cfg.backend_user, None, &int_param, false);
        assert_ne!(
            base,
            http_cache_namespace(&cfg, &cfg.backend_user, None, &text_param, false)
        );
        assert_ne!(
            base,
            http_cache_namespace(&cfg, &cfg.backend_user, None, &int_param, true)
        );
        assert_ne!(
            base,
            http_cache_namespace(&cfg, "other_role", None, &int_param, false)
        );
        assert_ne!(
            base,
            http_cache_namespace(
                &cfg,
                &cfg.backend_user,
                Some(&GatewayTenant("acme".into())),
                &int_param,
                false
            )
        );
    }

    /// The shutdown drain: closing it returns `run` and closes the listener,
    /// while a request accepted before is still answered and counted until
    /// its handler returns.
    #[tokio::test]
    async fn drain_closes_the_listener_and_finishes_accepted_requests() {
        let port = std::net::TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port();
        let addr = format!("127.0.0.1:{port}");
        let cfg = HttpGatewayConfig {
            listen_address: addr.clone(),
            ..HttpGatewayConfig::default()
        };
        let pool: SharedBackendPool = Arc::new(crate::gateway_pool::BackendClientPool::new(0));
        let drain = crate::gateway_drain::GatewayDrain::new();
        let task = tokio::spawn(HttpGateway::new(cfg, pool).with_drain(drain.clone()).run());

        // Connected (accepted) but the request is not sent yet.
        let mut held = loop {
            match TcpStream::connect(&addr).await {
                Ok(s) => break s,
                Err(_) => tokio::time::sleep(std::time::Duration::from_millis(10)).await,
            }
        };
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
        while drain.in_flight() == 0 {
            assert!(tokio::time::Instant::now() < deadline, "never accepted");
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }

        drain.close();
        tokio::time::timeout(std::time::Duration::from_secs(5), task)
            .await
            .expect("run returns once the drain closes")
            .unwrap()
            .unwrap();
        assert!(
            TcpStream::connect(&addr).await.is_err(),
            "the listener is closed"
        );
        assert_eq!(drain.in_flight(), 1, "the accepted request is in flight");

        held.write_all(b"GET /health HTTP/1.1\r\nHost: x\r\n\r\n")
            .await
            .unwrap();
        let mut response = String::new();
        held.read_to_string(&mut response).await.unwrap();
        assert!(response.starts_with("HTTP/1.1 200"), "{response}");
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
        while drain.in_flight() != 0 {
            assert!(tokio::time::Instant::now() < deadline, "guard not released");
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    }

    /// The HTTP gateway applies the relay's cache rules: system catalogs and
    /// excluded tables are never cached, and the configured volatile
    /// functions count, not only the built-in list.
    #[cfg(feature = "query-cache")]
    #[test]
    fn the_http_cache_applies_the_relays_rules() {
        let cache = HttpSqlCache {
            trust_backend_read_effects: true,
            volatile_scan: Some(Arc::new(crate::sql_text::VolatileScan::new(["my_clock"]))),
            table_exclusions: Some(Arc::new(crate::sql_text::TableExclusions::new(["secrets"]))),
            ..HttpSqlCache::default()
        };
        assert!(cache.may_cache("SELECT id FROM orders WHERE id = 1"));
        for sql in [
            "SELECT * FROM secrets",
            "SELECT relname FROM pg_class",
            "SELECT my_clock()",
        ] {
            assert!(!cache.may_cache(sql), "{sql}");
        }
        // Without the operator's contract only literal scalar reads.
        let strict = HttpSqlCache::default();
        assert!(strict.may_cache("SELECT 1"));
        assert!(!strict.may_cache("SELECT id FROM orders"));
    }

    #[test]
    fn params_mapping() {
        let p = parse_params(Some(&json!([1, "x", true, null, 2.5])));
        assert!(matches!(p[0], ParamValue::Int(1)));
        assert!(matches!(p[1], ParamValue::Text(ref s) if s == "x"));
        assert!(matches!(p[2], ParamValue::Bool(true)));
        assert!(matches!(p[3], ParamValue::Null));
        assert!(matches!(p[4], ParamValue::Float(_)));
    }

    /// H-06: an open circuit on the gateway's backend answers 503 before any
    /// backend connection is attempted, as on the PG-wire listener.
    #[cfg(feature = "circuit-breaker")]
    #[tokio::test]
    async fn handle_fast_fails_while_the_backend_circuit_is_open() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let mut client = TcpStream::connect(addr).await.unwrap();
        let (server, peer) = listener.accept().await.unwrap();

        let cfg = Arc::new(HttpGatewayConfig::default());
        let node = format!("{}:{}", cfg.backend_host, cfg.backend_port);
        let cb = Arc::new(crate::circuit_breaker::CircuitBreakerManager::new(
            crate::circuit_breaker::ManagerConfig::new(
                crate::circuit_breaker::CircuitBreakerConfig {
                    failure_threshold: 1,
                    ..Default::default()
                },
            ),
        ));
        let policy = GatewayPolicy::default().with_circuit_breaker(cb);
        for _ in 0..5 {
            policy.record(&node, false, "connection refused");
        }
        let pool: SharedBackendPool = Arc::new(crate::gateway_pool::BackendClientPool::new(0));
        let admission = Arc::new(tokio::sync::Semaphore::new(4));
        let task = tokio::spawn(HttpGateway::handle(
            server,
            peer,
            cfg,
            pool,
            admission,
            Arc::new(policy),
            HttpSqlCache::default(),
        ));
        let body = br#"{"query":"select 1"}"#;
        let req = format!(
            "POST /sql HTTP/1.1\r\nContent-Length: {}\r\n\r\n",
            body.len()
        );
        client.write_all(req.as_bytes()).await.unwrap();
        client.write_all(body).await.unwrap();
        let mut buf = Vec::new();
        client.read_to_end(&mut buf).await.unwrap();
        let resp = String::from_utf8(buf).unwrap();
        task.await.unwrap().unwrap();
        assert!(resp.starts_with("HTTP/1.1 503"), "{resp}");
        assert!(resp.contains("circuit open"), "{resp}");
    }

    /// H-06: with a tenant_header, a request that names no known tenant is
    /// refused (403) before any backend work; the health probe still works.
    #[cfg(feature = "multi-tenancy")]
    #[tokio::test]
    async fn handle_refuses_a_request_without_a_known_tenant() {
        use crate::multi_tenancy::{
            IsolationStrategy, MultiTenancyConfig, TenantConfig, TenantId, TenantManagerBuilder,
        };
        let tm = TenantManagerBuilder::new()
            .config(MultiTenancyConfig {
                enabled: true,
                ..Default::default()
            })
            .build();
        tm.register_tenant(TenantConfig::new(
            TenantId::new("acme"),
            IsolationStrategy::row("public", "tid"),
        ));
        let policy =
            Arc::new(GatewayPolicy::default().with_tenancy(Arc::new(tm), "X-Helios-Tenant".into()));
        for (header, want) in [
            ("", "HTTP/1.1 403"),
            ("X-Helios-Tenant: globex\r\n", "HTTP/1.1 403"),
        ] {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let mut client = TcpStream::connect(addr).await.unwrap();
            let (server, peer) = listener.accept().await.unwrap();
            let pool: SharedBackendPool = Arc::new(crate::gateway_pool::BackendClientPool::new(0));
            let task = tokio::spawn(HttpGateway::handle(
                server,
                peer,
                Arc::new(HttpGatewayConfig::default()),
                pool,
                Arc::new(tokio::sync::Semaphore::new(4)),
                policy.clone(),
                HttpSqlCache::default(),
            ));
            let body = br#"{"query":"select 1"}"#;
            let req = format!(
                "POST /sql HTTP/1.1\r\n{header}Content-Length: {}\r\n\r\n",
                body.len()
            );
            client.write_all(req.as_bytes()).await.unwrap();
            client.write_all(body).await.unwrap();
            let mut buf = Vec::new();
            client.read_to_end(&mut buf).await.unwrap();
            let resp = String::from_utf8(buf).unwrap();
            task.await.unwrap().unwrap();
            assert!(resp.starts_with(want), "{resp}");
            assert!(resp.contains("tenant required"), "{resp}");
        }
    }

    #[tokio::test]
    async fn handle_health_bypasses_the_admission_cap() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let mut client = TcpStream::connect(addr).await.unwrap();
        let (server, peer) = listener.accept().await.unwrap();

        let cfg = Arc::new(HttpGatewayConfig::default());
        let pool: SharedBackendPool = Arc::new(crate::gateway_pool::BackendClientPool::new(0));
        let admission = Arc::new(tokio::sync::Semaphore::new(0));
        let task = tokio::spawn(HttpGateway::handle(
            server,
            peer,
            cfg,
            pool,
            admission,
            Arc::new(GatewayPolicy::default()),
            HttpSqlCache::default(),
        ));

        client
            .write_all(b"GET /health HTTP/1.1\r\nContent-Length: 0\r\n\r\n")
            .await
            .unwrap();
        let mut buf = Vec::new();
        client.read_to_end(&mut buf).await.unwrap();
        let resp = String::from_utf8(buf).unwrap();
        task.await.unwrap().unwrap();

        assert!(resp.starts_with("HTTP/1.1 200 OK\r\n"));
    }

    #[tokio::test]
    async fn handle_rejects_with_503_and_retry_after_when_admission_cap_exhausted() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let mut client = TcpStream::connect(addr).await.unwrap();
        let (server, peer) = listener.accept().await.unwrap();

        let cfg = Arc::new(HttpGatewayConfig::default());
        let pool: SharedBackendPool = Arc::new(crate::gateway_pool::BackendClientPool::new(0));
        // Zero permits: the first request that reaches the admission check
        // must be rejected as busy rather than hit a (nonexistent) backend.
        let admission = Arc::new(tokio::sync::Semaphore::new(0));
        let task = tokio::spawn(HttpGateway::handle(
            server,
            peer,
            cfg,
            pool,
            admission,
            Arc::new(GatewayPolicy::default()),
            HttpSqlCache::default(),
        ));

        let body = br#"{"query":"select 1"}"#;
        let req = format!(
            "POST /sql HTTP/1.1\r\nContent-Length: {}\r\n\r\n",
            body.len()
        );
        client.write_all(req.as_bytes()).await.unwrap();
        client.write_all(body).await.unwrap();
        let mut buf = Vec::new();
        client.read_to_end(&mut buf).await.unwrap();
        let resp = String::from_utf8(buf).unwrap();
        task.await.unwrap().unwrap();

        assert!(resp.starts_with("HTTP/1.1 503 Service Unavailable\r\n"));
        assert!(resp.contains("Retry-After: 1\r\n"));
        assert!(resp.contains("too many concurrent /sql requests"));
    }

    /// A port nothing listens on: where a gateway test's admitted request
    /// goes, failing at connect after it has taken its tenant permit.
    #[cfg(feature = "multi-tenancy")]
    async fn closed_port() -> u16 {
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        l.local_addr().unwrap().port()
    }

    #[cfg(feature = "multi-tenancy")]
    async fn post_sql_as(policy: SharedGatewayPolicy, port: u16, header: &str) -> String {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let mut client = TcpStream::connect(addr).await.unwrap();
        let (server, peer) = listener.accept().await.unwrap();
        let cfg = HttpGatewayConfig {
            backend_port: port,
            ..HttpGatewayConfig::default()
        };
        let pool: SharedBackendPool = Arc::new(crate::gateway_pool::BackendClientPool::new(0));
        let task = tokio::spawn(HttpGateway::handle(
            server,
            peer,
            Arc::new(cfg),
            pool,
            Arc::new(tokio::sync::Semaphore::new(4)),
            policy,
            HttpSqlCache::default(),
        ));
        let body = br#"{"query":"select 1"}"#;
        let req = format!(
            "POST /sql HTTP/1.1\r\n{header}Content-Length: {}\r\n\r\n",
            body.len()
        );
        client.write_all(req.as_bytes()).await.unwrap();
        client.write_all(body).await.unwrap();
        let mut buf = Vec::new();
        client.read_to_end(&mut buf).await.unwrap();
        task.await.unwrap().unwrap();
        String::from_utf8(buf).unwrap()
    }

    /// `[multi_tenancy]` active-query cap on /sql: while a tenant's permit is
    /// held by an in-flight request, another request of that tenant is
    /// refused with 429; another tenant is unaffected; once the permit is
    /// returned the tenant's requests run again, including after a request
    /// that failed at the backend (the permit is released on every path).
    #[cfg(feature = "multi-tenancy")]
    #[tokio::test]
    async fn handle_caps_a_tenant_at_its_active_query_limit() {
        let policy = Arc::new(crate::gateway_policy::capped_tenancy_policy(
            "X-Helios-Tenant",
        ));
        let port = closed_port().await;
        let in_flight = policy
            .admit_tenant_query(Some(&crate::gateway_policy::GatewayTenant("acme".into())))
            .await
            .unwrap();
        assert!(in_flight.is_some());

        let refused = post_sql_as(policy.clone(), port, "X-Helios-Tenant: acme\r\n").await;
        assert!(
            refused.starts_with("HTTP/1.1 429 Too Many Requests\r\n"),
            "{refused}"
        );
        assert!(
            refused.contains("too many active queries for tenant"),
            "{refused}"
        );

        let other = post_sql_as(policy.clone(), port, "X-Helios-Tenant: globex\r\n").await;
        assert!(!other.starts_with("HTTP/1.1 429"), "{other}");
        assert!(!other.contains("too many active queries"), "{other}");

        drop(in_flight);
        for _ in 0..2 {
            let resp = post_sql_as(policy.clone(), port, "X-Helios-Tenant: acme\r\n").await;
            assert!(!resp.starts_with("HTTP/1.1 429"), "{resp}");
            assert!(!resp.contains("too many active queries"), "{resp}");
        }
    }

    /// One `/sql` request through `handle` against `port`, sharing `pool`.
    async fn post_sql_to(cfg: HttpGatewayConfig, pool: SharedBackendPool, sql: &str) -> String {
        exchange(cfg, pool, Arc::default(), &post_sql("", sql)).await
    }

    /// A `/sql` request with the header lines `headers`.
    fn post_sql(headers: &str, sql: &str) -> String {
        let body = format!(r#"{{"query":"{sql}"}}"#);
        format!(
            "POST /sql HTTP/1.1\r\n{headers}Content-Length: {}\r\n\r\n{body}",
            body.len()
        )
    }

    /// The response of `handle` to one HTTP request.
    async fn exchange(
        cfg: HttpGatewayConfig,
        pool: SharedBackendPool,
        policy: SharedGatewayPolicy,
        request: &str,
    ) -> String {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let mut client = TcpStream::connect(addr).await.unwrap();
        let (server, peer) = listener.accept().await.unwrap();
        let task = tokio::spawn(HttpGateway::handle(
            server,
            peer,
            Arc::new(cfg),
            pool,
            Arc::new(tokio::sync::Semaphore::new(4)),
            policy,
            HttpSqlCache::default(),
        ));
        client.write_all(request.as_bytes()).await.unwrap();
        client.shutdown().await.unwrap();
        let mut buf = Vec::new();
        client.read_to_end(&mut buf).await.unwrap();
        task.await.unwrap().unwrap();
        String::from_utf8(buf).unwrap()
    }

    /// `[http_gateway] max_result_rows`: a result past the cap is refused with
    /// 413 and the gateway's error shape, not truncated; a result at the cap is
    /// served; both run over one pooled connection, which stays in sync.
    #[tokio::test]
    async fn handle_refuses_a_result_past_max_result_rows_and_serves_one_at_it() {
        use std::sync::atomic::Ordering;
        let fake = crate::gateway_fake_pg::spawn(5, 4).await;
        let cfg = HttpGatewayConfig {
            backend_port: fake.port,
            max_result_rows: 3,
            ..HttpGatewayConfig::default()
        };
        let pool: SharedBackendPool = Arc::new(crate::gateway_pool::BackendClientPool::new(4));

        let refused = post_sql_to(cfg.clone(), pool.clone(), "select 1").await;
        assert!(refused.starts_with("HTTP/1.1 413 "), "{refused}");
        assert!(
            refused.contains("result exceeds http_gateway.max_result_rows (3)"),
            "{refused}"
        );

        fake.rows.store(3, Ordering::SeqCst);
        let served = post_sql_to(cfg.clone(), pool.clone(), "select 1").await;
        assert!(served.starts_with("HTTP/1.1 200 "), "{served}");
        assert!(served.contains("\"rowCount\":3"), "{served}");

        fake.rows.store(4, Ordering::SeqCst);
        let refused = post_sql_to(cfg.clone(), pool.clone(), "select 1").await;
        assert!(refused.starts_with("HTTP/1.1 413 "), "{refused}");

        fake.rows.store(2, Ordering::SeqCst);
        let served = post_sql_to(cfg, pool, "select 1").await;
        assert!(served.contains("\"rowCount\":2"), "{served}");
        assert_eq!(
            fake.connections.load(Ordering::SeqCst),
            1,
            "connection reused"
        );
    }

    /// `[http_gateway] max_result_bytes`: cell bytes past the cap refuse the
    /// result (413, naming the byte key); a result at the cap is served.
    #[tokio::test]
    async fn handle_refuses_a_result_past_max_result_bytes_and_serves_one_at_it() {
        use std::sync::atomic::Ordering;
        // 3 rows of 4-byte cells: 12 bytes against a 10-byte cap.
        let fake = crate::gateway_fake_pg::spawn(3, 4).await;
        let cfg = HttpGatewayConfig {
            backend_port: fake.port,
            max_result_bytes: 10,
            ..HttpGatewayConfig::default()
        };
        let pool: SharedBackendPool = Arc::new(crate::gateway_pool::BackendClientPool::new(4));
        let refused = post_sql_to(cfg.clone(), pool.clone(), "select 1").await;
        assert!(refused.starts_with("HTTP/1.1 413 "), "{refused}");
        assert!(
            refused.contains("result exceeds http_gateway.max_result_bytes (10)"),
            "{refused}"
        );
        fake.rows.store(2, Ordering::SeqCst); // 8 bytes: at the cap
        let served = post_sql_to(cfg, pool, "select 1").await;
        assert!(served.starts_with("HTTP/1.1 200 "), "{served}");
        assert!(served.contains("\"rowCount\":2"), "{served}");
    }

    /// `[http_gateway] max_result_bytes` with one 64 MiB cell: refused (413)
    /// without the gateway holding the cell, the connection stays in sync, and
    /// the next request on it is served.
    #[tokio::test]
    async fn handle_refuses_an_oversized_cell_and_keeps_the_connection() {
        use std::sync::atomic::Ordering;
        const HUGE_CELL: usize = 64 * 1024 * 1024;
        let fake = crate::gateway_fake_pg::spawn(1, HUGE_CELL).await;
        let cfg = HttpGatewayConfig {
            backend_port: fake.port,
            max_result_bytes: 1024,
            ..HttpGatewayConfig::default()
        };
        let pool: SharedBackendPool = Arc::new(crate::gateway_pool::BackendClientPool::new(4));
        let refused = post_sql_to(cfg.clone(), pool.clone(), "select 1").await;
        assert!(refused.starts_with("HTTP/1.1 413 "), "{refused}");
        assert!(
            refused.contains("result exceeds http_gateway.max_result_bytes (1024)"),
            "{refused}"
        );
        fake.cell_len.store(4, Ordering::SeqCst);
        let served = post_sql_to(cfg, pool, "select 1").await;
        assert!(served.starts_with("HTTP/1.1 200 "), "{served}");
        assert!(served.contains("\"rowCount\":1"), "{served}");
        assert_eq!(
            fake.connections.load(Ordering::SeqCst),
            1,
            "connection reused"
        );
    }

    #[tokio::test]
    async fn run_binds_with_so_reuseport_for_binary_handoff() {
        let probe = crate::server::bind_reuseport("127.0.0.1:0").unwrap();
        let addr = probe.local_addr().unwrap().to_string();
        let cfg = HttpGatewayConfig {
            listen_address: addr.clone(),
            ..HttpGatewayConfig::default()
        };
        let pool: SharedBackendPool = Arc::new(crate::gateway_pool::BackendClientPool::new(0));
        let drain1 = crate::gateway_drain::GatewayDrain::new();
        let drain2 = crate::gateway_drain::GatewayDrain::new();
        drop(probe);

        let gw1 = tokio::spawn(
            HttpGateway::new(cfg.clone(), pool.clone())
                .with_drain(drain1.clone())
                .run(),
        );
        let gw2 = tokio::spawn(HttpGateway::new(cfg, pool).with_drain(drain2.clone()).run());
        tokio::time::sleep(Duration::from_millis(25)).await;
        assert!(
            !gw1.is_finished(),
            "first HTTP gateway listener stays bound"
        );
        assert!(
            !gw2.is_finished(),
            "second HTTP gateway listener binds same port via SO_REUSEPORT"
        );

        drain1.close();
        drain2.close();
        gw1.await.unwrap().unwrap();
        gw2.await.unwrap().unwrap();
    }

    /// `[observability]`: the trace span of a `/sql` request.
    #[cfg(feature = "observability")]
    mod spans {
        use super::*;
        use crate::observability::otlp::{AttributeValue, StatusCode};
        use crate::observability::traceparent::TraceContext;
        use crate::observability::TestTracing;

        /// The caller's trace context, without its flags.
        const CALLER: &str = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7";

        async fn send(port: u16, policy: GatewayPolicy, request: &str) -> String {
            let cfg = HttpGatewayConfig {
                backend_port: port,
                max_result_rows: 3,
                ..HttpGatewayConfig::default()
            };
            let pool = Arc::new(crate::gateway_pool::BackendClientPool::new(0));
            exchange(cfg, pool, Arc::new(policy), request).await
        }

        /// The one `traceparent` of a response.
        fn sent_context(response: &str) -> TraceContext {
            let sent: Vec<&str> = response
                .lines()
                .filter_map(|line| line.split_once(": "))
                .filter(|(name, _)| name.eq_ignore_ascii_case("traceparent"))
                .map(|(_, value)| value)
                .collect();
            assert_eq!(sent.len(), 1, "{response}");
            TraceContext::parse(sent[0]).unwrap()
        }

        /// `sample_ratio` decides for a request without an inbound context, the
        /// caller for one with it (as a header, or else as a comment). The
        /// response names the span, whatever the log level.
        #[tokio::test]
        async fn a_request_has_one_span_and_the_response_names_it() {
            let quiet = tracing_subscriber::fmt().with_env_filter("off").finish();
            let _log = tracing::subscriber::set_default(quiet);
            let caller = TraceContext::parse(&format!("{CALLER}-01")).unwrap();
            let header = |flags: &str| format!("traceparent: {CALLER}-{flags}\r\n");
            let comment = format!("select 1 /*traceparent={CALLER}-01*/");
            let fake = crate::gateway_fake_pg::spawn(1, 4).await;
            for (ratio, headers, sql, joined, exported) in [
                (1.0, String::new(), "select 1", false, true),
                (0.0, String::new(), "select 1", false, false),
                (0.0, header("01"), "select 1", true, true),
                (1.0, header("00"), "select 1", true, false),
                (0.0, String::new(), comment.as_str(), true, true),
                (1.0, header("00"), comment.as_str(), true, false),
            ] {
                let traces = TestTracing::start(ratio, true);
                let policy = GatewayPolicy::default();
                let response = send(fake.port, policy, &post_sql(&headers, sql)).await;
                assert!(response.starts_with("HTTP/1.1 200 "), "{response}");
                let sent = sent_context(&response);
                assert_eq!(sent.trace_id == caller.trace_id, joined, "{response}");
                assert_eq!(sent.is_sampled(), exported, "{response}");

                let spans = traces.spans();
                assert_eq!(spans.len(), usize::from(exported), "{spans:?}");
                for span in &spans {
                    assert_eq!(span.name, "http_gateway.sql");
                    assert_eq!(span.trace_id, sent.trace_id);
                    assert_eq!(span.span_id, sent.parent_id);
                    assert_eq!(span.parent_span_id, joined.then_some(caller.parent_id));
                    assert_eq!(span.status_code, StatusCode::Unset);
                    let status = AttributeValue::Int(200);
                    assert_eq!(span.attributes[0].0, "user");
                    assert_eq!(
                        span.attributes[1],
                        ("http.response.status_code".to_string(), status)
                    );
                }
            }

            // A port probe is not a request.
            let traces = TestTracing::start(1.0, true);
            send(fake.port, GatewayPolicy::default(), "").await;
            assert!(traces.spans().is_empty());
        }

        /// `propagate_traceparent = false`: the span is a root whatever the
        /// caller sends, and the response has no `traceparent`.
        #[tokio::test]
        async fn a_request_has_a_span_without_propagation() {
            let fake = crate::gateway_fake_pg::spawn(1, 4).await;
            let traces = TestTracing::start(1.0, false);
            let request = post_sql(
                &format!("traceparent: {CALLER}-00\r\n"),
                &format!("select 1 /*traceparent={CALLER}-00*/"),
            );
            let response = send(fake.port, GatewayPolicy::default(), &request).await;
            assert!(response.starts_with("HTTP/1.1 200 "), "{response}");
            assert!(!response.contains("traceparent"), "{response}");
            let spans = traces.spans();
            assert_eq!(spans.len(), 1);
            assert_eq!(spans[0].parent_span_id, None);
        }

        /// A statement without a result fails its span, in words that quote
        /// neither the statement nor the backend.
        #[tokio::test]
        async fn a_failed_statement_fails_the_span_without_quoting_it() {
            // Refuses a statement with an error message that quotes it.
            let backend = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let refusing = backend.local_addr().unwrap().port();
            tokio::spawn(async move {
                let (mut sock, _) = backend.accept().await.unwrap();
                let len = sock.read_u32().await.unwrap() as usize;
                sock.read_exact(&mut vec![0u8; len - 4]).await.unwrap();
                let ready = b"R\0\0\0\x08\0\0\0\0Z\0\0\0\x05I";
                sock.write_all(ready).await.unwrap();
                assert_eq!(sock.read_u8().await.unwrap(), b'Q');
                let len = sock.read_u32().await.unwrap() as usize;
                sock.read_exact(&mut vec![0u8; len - 4]).await.unwrap();
                let fields = b"SERROR\0C42P01\0Mno relation \"hunter2\"\0\0";
                let mut reply = vec![b'E', 0, 0, 0, fields.len() as u8 + 4];
                reply.extend_from_slice(fields);
                reply.extend_from_slice(b"Z\0\0\0\x05I");
                sock.write_all(&reply).await.unwrap();
                let _ = sock.read_u8().await;
            });
            // Bound, so nobody else gets the port, but not listening.
            let closed = tokio::net::TcpSocket::new_v4().unwrap();
            closed.bind("127.0.0.1:0".parse().unwrap()).unwrap();
            let unreachable = closed.local_addr().unwrap().port();
            let five_rows = crate::gateway_fake_pg::spawn(5, 4).await;

            for (port, status, message) in [
                (refusing, 400, "backend error 42P01"),
                (unreachable, 400, "backend connect failed"),
                (five_rows.port, 413, "result too large"),
            ] {
                let traces = TestTracing::start(1.0, true);
                let request = post_sql("", "select 'hunter2'");
                let response = send(port, GatewayPolicy::default(), &request).await;
                assert!(
                    response.starts_with(&format!("HTTP/1.1 {status} ")),
                    "{response}"
                );
                let spans = traces.spans();
                assert_eq!(spans.len(), 1);
                assert_eq!(spans[0].status_code, StatusCode::Error);
                assert_eq!(spans[0].status_message.as_deref(), Some(message));
                assert!(!format!("{spans:?}").contains("hunter2"), "{spans:?}");
            }
        }

        /// The CausalTrace hook of OADS adds a `traceparent` too. The response
        /// has one, the span's, and the hook's receipt is in the same trace.
        /// The hook's own route is not a statement and has no span.
        #[cfg(feature = "oads")]
        #[tokio::test]
        async fn oads_adds_no_second_traceparent() {
            let fake = crate::gateway_fake_pg::spawn(1, 4).await;
            let registry = crate::oads::OadsRegistry::builder()
                .with_builtin_conformance_bundle("secret")
                .build();
            let policy = || GatewayPolicy::default().with_oads_registry(Some(registry.clone()));
            let traces = TestTracing::start(1.0, true);
            let response = send(fake.port, policy(), &post_sql("", "select 1")).await;
            assert!(response.starts_with("HTTP/1.1 200 "), "{response}");
            let sent = sent_context(&response);
            let trace_id = crate::observability::traceparent::encode_hex(&sent.trace_id);
            assert!(
                response.contains(&format!("X-Causal-Trace-Id: {trace_id}\r\n")),
                "{response}"
            );
            let spans = traces.spans();
            assert_eq!(spans.len(), 1);
            assert_eq!(spans[0].span_id, sent.parent_id);

            let list = "GET /v1/causaltrace/spans HTTP/1.1\r\n\r\n";
            let response = send(fake.port, policy(), list).await;
            assert!(response.contains(&trace_id), "{response}");
            assert!(!response.contains("traceparent: "), "{response}");
            assert!(traces.spans().is_empty());
        }
    }

    #[test]
    fn neon_error_json_includes_sqlstate_and_severity_fields() {
        let mut err = SqlError::new(
            400,
            "relation \"orders\" does not exist".into(),
            "backend error",
            Some("42P01".into()),
        );
        err.detail = Some("missing table".into());
        err.hint = Some("run migrations".into());
        let v = err.to_neon_json();
        assert_eq!(v["error"], "relation \"orders\" does not exist");
        assert_eq!(v["message"], "relation \"orders\" does not exist");
        assert_eq!(v["severity"], "ERROR");
        assert_eq!(v["code"], "42P01");
        assert_eq!(v["detail"], "missing table");
        assert_eq!(v["hint"], "run migrations");
    }

    #[test]
    fn read_consistency_and_batch_begin_sql_validate_allowlisted_values() {
        assert_eq!(
            ReadConsistency::parse("strong").unwrap(),
            ReadConsistency::Strong
        );
        assert_eq!(
            ReadConsistency::parse("PRIMARY").unwrap(),
            ReadConsistency::Strong
        );
        assert_eq!(
            ReadConsistency::parse("causal").unwrap(),
            ReadConsistency::Causal
        );
        assert_eq!(
            ReadConsistency::parse("replica").unwrap(),
            ReadConsistency::Eventual
        );
        assert!(ReadConsistency::parse("linearizable").is_err());

        assert_eq!(build_batch_begin_sql(None, false, false).unwrap(), "BEGIN");
        assert_eq!(
            build_batch_begin_sql(Some("Serializable"), true, true).unwrap(),
            "BEGIN ISOLATION LEVEL SERIALIZABLE READ ONLY DEFERRABLE"
        );
        assert!(build_batch_begin_sql(Some("SERIALIZABLE; DROP TABLE t"), false, false).is_err());
    }

    #[test]
    fn body_options_extract_min_lsn_tenant_resume_token_and_array_mode() {
        let req = json!({
            "query": "SELECT 1",
            "options": {
                "arrayMode": true,
                "min_lsn": "0/16B3758",
                "resume_token": "tok-123",
                "tenant": "acme",
                "read_consistency": "strong"
            }
        });
        let opts = BodyGatewayOptions::from_request(&req);
        assert_eq!(opts.array_mode, Some(true));
        assert_eq!(opts.min_lsn, Some("0/16B3758"));
        assert_eq!(opts.resume_token, Some("tok-123"));
        assert_eq!(opts.tenant, Some("acme"));
        assert_eq!(opts.read_consistency, Some("strong"));
    }

    #[test]
    fn params_to_bound_preserves_hostile_strings_without_sql_quoting() {
        let hostile = "'; DROP TABLE users; \\' --";
        let bound = params_to_bound(&[
            ParamValue::Null,
            ParamValue::Bool(true),
            ParamValue::Int(-42),
            ParamValue::Float(2.5),
            ParamValue::Text(hostile.into()),
            ParamValue::Lsn("0/10".into()),
        ]);
        assert_eq!(
            bound,
            vec![
                None,
                Some("true".into()),
                Some("-42".into()),
                Some("2.5".into()),
                Some(hostile.into()),
                Some("0/10".into()),
            ]
        );
    }

    #[tokio::test]
    async fn handle_echoes_read_consistency_and_runs_extended_bound_params() {
        use tokio::io::AsyncWriteExt;

        let backend = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = backend.local_addr().unwrap().port();
        let saw_extended = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let saw_flag = Arc::clone(&saw_extended);
        tokio::spawn(async move {
            let (mut sock, _) = backend.accept().await.unwrap();
            let len = sock.read_u32().await.unwrap() as usize;
            sock.read_exact(&mut vec![0u8; len - 4]).await.unwrap();
            sock.write_all(b"R\0\0\0\x08\0\0\0\0Z\0\0\0\x05I")
                .await
                .unwrap();
            let mut got_parse = false;
            while let Ok(tag) = sock.read_u8().await {
                let len = sock.read_u32().await.unwrap() as usize;
                let mut body = vec![0u8; len - 4];
                sock.read_exact(&mut body).await.unwrap();
                match tag {
                    b'P' => {
                        got_parse = true;
                        saw_flag.store(true, std::sync::atomic::Ordering::SeqCst);
                    }
                    b'S' if got_parse => {
                        // ParseComplete, BindComplete, NoData, CommandComplete, ReadyForQuery
                        let mut reply = Vec::new();
                        reply.extend_from_slice(b"1\0\0\0\x04");
                        reply.extend_from_slice(b"2\0\0\0\x04");
                        reply.extend_from_slice(b"n\0\0\0\x04");
                        let tag_bytes = b"SELECT 0\0";
                        reply.push(b'C');
                        reply.extend_from_slice(&((tag_bytes.len() + 4) as u32).to_be_bytes());
                        reply.extend_from_slice(tag_bytes);
                        reply.extend_from_slice(b"Z\0\0\0\x05I");
                        sock.write_all(&reply).await.unwrap();
                        break;
                    }
                    b'X' => break,
                    _ => {}
                }
            }
        });

        let cfg = HttpGatewayConfig {
            backend_port: port,
            ..HttpGatewayConfig::default()
        };
        let pool: SharedBackendPool = Arc::new(crate::gateway_pool::BackendClientPool::new(0));
        let body = r#"{"query":"SELECT $1","params":["'; DROP TABLE users; --"],"options":{"read_consistency":"strong"}}"#;
        let req = format!(
            "POST /sql HTTP/1.1\r\nContent-Length: {}\r\n\r\n{body}",
            body.len()
        );
        let resp = exchange(cfg, pool, Arc::default(), &req).await;
        assert!(resp.starts_with("HTTP/1.1 200 "), "{resp}");
        assert!(
            resp.contains("X-Helios-Read-Consistency: strong\r\n"),
            "{resp}"
        );
        assert!(
            saw_extended.load(std::sync::atomic::Ordering::SeqCst),
            "parameterized query must use extended protocol Parse/Bind, not SQL interpolation"
        );
    }

    #[tokio::test]
    async fn handle_batch_executes_in_transaction_and_reports_sqlstate() {
        let fake = crate::gateway_fake_pg::spawn(1, 4).await;
        let cfg = HttpGatewayConfig {
            backend_port: fake.port,
            ..HttpGatewayConfig::default()
        };
        let pool: SharedBackendPool = Arc::new(crate::gateway_pool::BackendClientPool::new(2));
        let body = r#"{"queries":[{"query":"SELECT 1"},{"query":"SELECT 2"}]}"#;
        let req = format!(
            "POST /sql HTTP/1.1\r\nNeon-Batch-Read-Only: true\r\nNeon-Batch-Isolation-Level: Serializable\r\nContent-Length: {}\r\n\r\n{body}",
            body.len()
        );
        let resp = exchange(cfg.clone(), pool.clone(), Arc::default(), &req).await;
        assert!(resp.starts_with("HTTP/1.1 200 "), "{resp}");
        assert!(resp.contains("\"results\":["), "{resp}");

        // Invalid isolation level rejected with 400 before contacting backend.
        let bad_req = format!(
            "POST /sql HTTP/1.1\r\nNeon-Batch-Isolation-Level: bogus\r\nContent-Length: {}\r\n\r\n{body}",
            body.len()
        );
        let bad = exchange(cfg, pool, Arc::default(), &bad_req).await;
        assert!(bad.starts_with("HTTP/1.1 400 "), "{bad}");
    }

    #[tokio::test]
    async fn handle_rejects_invalid_read_consistency_and_returns_sqlstate_code() {
        let fake = crate::gateway_fake_pg::spawn(1, 4).await;
        let cfg = HttpGatewayConfig {
            backend_port: fake.port,
            ..HttpGatewayConfig::default()
        };
        let pool: SharedBackendPool = Arc::new(crate::gateway_pool::BackendClientPool::new(0));
        let bad = exchange(
            cfg,
            pool,
            Arc::default(),
            &post_sql("X-Helios-Read-Consistency: bogus\r\n", "SELECT 1"),
        )
        .await;
        assert!(bad.starts_with("HTTP/1.1 400 "), "{bad}");

        // Backend ErrorResponse includes Neon `code` (SQLSTATE) and `message`.
        let backend = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = backend.local_addr().unwrap().port();
        tokio::spawn(async move {
            let (mut sock, _) = backend.accept().await.unwrap();
            let len = sock.read_u32().await.unwrap() as usize;
            sock.read_exact(&mut vec![0u8; len - 4]).await.unwrap();
            sock.write_all(b"R\0\0\0\x08\0\0\0\0Z\0\0\0\x05I")
                .await
                .unwrap();
            assert_eq!(sock.read_u8().await.unwrap(), b'Q');
            let len = sock.read_u32().await.unwrap() as usize;
            sock.read_exact(&mut vec![0u8; len - 4]).await.unwrap();
            let fields = b"SERROR\0C42P01\0Mmissing relation\0\0";
            let mut reply = vec![b'E', 0, 0, 0, fields.len() as u8 + 4];
            reply.extend_from_slice(fields);
            reply.extend_from_slice(b"Z\0\0\0\x05I");
            sock.write_all(&reply).await.unwrap();
        });
        let err_cfg = HttpGatewayConfig {
            backend_port: port,
            ..HttpGatewayConfig::default()
        };
        let err_pool: SharedBackendPool = Arc::new(crate::gateway_pool::BackendClientPool::new(0));
        let resp = exchange(
            err_cfg,
            err_pool,
            Arc::default(),
            &post_sql("", "SELECT * FROM nope"),
        )
        .await;
        assert!(resp.starts_with("HTTP/1.1 400 "), "{resp}");
        assert!(resp.contains("\"code\":\"42P01\""), "{resp}");
        assert!(resp.contains("\"severity\":\"ERROR\""), "{resp}");
        assert!(resp.contains("\"message\":"), "{resp}");
    }

    #[cfg(feature = "query-cache")]
    async fn exchange_with_cache(
        cfg: HttpGatewayConfig,
        pool: SharedBackendPool,
        policy: SharedGatewayPolicy,
        sql_cache: HttpSqlCache,
        request: &str,
    ) -> String {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let mut client = TcpStream::connect(addr).await.unwrap();
        let (server, peer) = listener.accept().await.unwrap();
        let task = tokio::spawn(HttpGateway::handle(
            server,
            peer,
            Arc::new(cfg),
            pool,
            Arc::new(tokio::sync::Semaphore::new(4)),
            policy,
            sql_cache,
        ));
        client.write_all(request.as_bytes()).await.unwrap();
        client.shutdown().await.unwrap();
        let mut buf = Vec::new();
        client.read_to_end(&mut buf).await.unwrap();
        task.await.unwrap().unwrap();
        String::from_utf8(buf).unwrap()
    }

    #[cfg(feature = "query-cache")]
    fn header_value<'a>(resp: &'a str, name: &str) -> Option<&'a str> {
        let head = resp.split("\r\n\r\n").next()?;
        for line in head.lines().skip(1) {
            if let Some((k, v)) = line.split_once(':') {
                if k.trim().eq_ignore_ascii_case(name) {
                    return Some(v.trim());
                }
            }
        }
        None
    }

    /// SDK-77: cached `/sql` results record the primary LSN at execution time and
    /// serve hits for `X-Helios-Resume-Token`, `X-Helios-Min-LSN`, and body
    /// `min_lsn` whenever `entry_lsn >= requested_min_lsn`; stale entries miss
    /// and refresh; `X-Helios-Read-Consistency: strong` still bypasses.
    #[cfg(feature = "query-cache")]
    #[tokio::test]
    async fn handle_cache_serves_hits_when_entry_lsn_meets_min_lsn_and_refreshes_on_advance() {
        use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

        let backend_hits = Arc::new(AtomicUsize::new(0));
        let version = Arc::new(AtomicUsize::new(1));
        let hits_for_fn = Arc::clone(&backend_hits);
        let ver_for_fn = Arc::clone(&version);
        let fake = crate::gateway_fake_pg::FakePg::spawn_scripted(move |_sql, _params| {
            hits_for_fn.fetch_add(1, Ordering::SeqCst);
            let v = ver_for_fn.load(Ordering::SeqCst);
            crate::gateway_fake_pg::FakeResponse::Rows {
                columns: vec![("val", 25)],
                rows: vec![vec![Some(format!("v{v}"))]],
                tag: "SELECT 1",
            }
        })
        .await;

        let primary_lsn = Arc::new(AtomicU64::new(0x1000));
        let policy: SharedGatewayPolicy =
            Arc::new(GatewayPolicy::default().with_causal_lsn(Arc::clone(&primary_lsn), None));
        let cfg = HttpGatewayConfig {
            backend_port: fake.port(),
            cache_enabled: true,
            ..HttpGatewayConfig::default()
        };
        let pool: SharedBackendPool = Arc::new(crate::gateway_pool::BackendClientPool::new(2));
        let qc = Arc::new(crate::cache::QueryCache::new(
            crate::cache::CacheConfig::default(),
        ));
        let mut sql_cache = HttpSqlCache {
            cache: Some(qc),
            trust_backend_read_effects: true,
            ..HttpSqlCache::default()
        };
        sql_cache.build_default(&cfg);

        // 1. Cold miss at primary LSN 0x1000: backend runs once, response emits resume token.
        let r1 = exchange_with_cache(
            cfg.clone(),
            pool.clone(),
            policy.clone(),
            sql_cache.clone(),
            &post_sql("", "SELECT val FROM items"),
        )
        .await;
        assert!(r1.starts_with("HTTP/1.1 200 "), "{r1}");
        assert_eq!(header_value(&r1, "x-helios-cache"), Some("miss"), "{r1}");
        assert!(r1.contains("\"v1\""), "{r1}");
        assert_eq!(backend_hits.load(Ordering::SeqCst), 1);
        let tok_1000 = header_value(&r1, "x-helios-resume-token")
            .expect("response must carry X-Helios-Resume-Token")
            .to_string();

        // 2. Follow-up with X-Helios-Resume-Token (0x1000) HITS cache (no backend call).
        let r2 = exchange_with_cache(
            cfg.clone(),
            pool.clone(),
            policy.clone(),
            sql_cache.clone(),
            &post_sql(
                &format!(
                    "X-Helios-Resume-Token: {tok_1000}\r\nX-Helios-Read-Consistency: causal\r\n"
                ),
                "SELECT val FROM items",
            ),
        )
        .await;
        assert!(r2.starts_with("HTTP/1.1 200 "), "{r2}");
        assert_eq!(header_value(&r2, "x-helios-cache"), Some("hit"), "{r2}");
        assert_eq!(
            header_value(&r2, "x-helios-read-consistency"),
            Some("causal"),
            "{r2}"
        );
        assert!(r2.contains("\"v1\""), "{r2}");
        assert_eq!(backend_hits.load(Ordering::SeqCst), 1);

        // 3. Follow-up with X-Helios-Min-LSN <= 0x1000 and body `min_lsn` also HIT cache.
        let r3 = exchange_with_cache(
            cfg.clone(),
            pool.clone(),
            policy.clone(),
            sql_cache.clone(),
            &post_sql("X-Helios-Min-LSN: 0/0F00\r\n", "SELECT val FROM items"),
        )
        .await;
        assert_eq!(header_value(&r3, "x-helios-cache"), Some("hit"), "{r3}");
        assert_eq!(backend_hits.load(Ordering::SeqCst), 1);

        let body_req_1000 = r#"{"query":"SELECT val FROM items","options":{"min_lsn":"0/1000"}}"#;
        let r4 = exchange_with_cache(
            cfg.clone(),
            pool.clone(),
            policy.clone(),
            sql_cache.clone(),
            &format!(
                "POST /sql HTTP/1.1\r\nContent-Length: {}\r\n\r\n{body_req_1000}",
                body_req_1000.len()
            ),
        )
        .await;
        assert_eq!(header_value(&r4, "x-helios-cache"), Some("hit"), "{r4}");
        assert_eq!(backend_hits.load(Ordering::SeqCst), 1);

        // 4. Primary LSN advances to 0x2000 and backend data updates to "v2".
        //    Request requiring min_lsn = 0/2000 MISSES (0x1000 < 0x2000) and refreshes.
        primary_lsn.store(0x2000, Ordering::Release);
        version.store(2, Ordering::SeqCst);
        let r5 = exchange_with_cache(
            cfg.clone(),
            pool.clone(),
            policy.clone(),
            sql_cache.clone(),
            &post_sql("X-Helios-Min-LSN: 0/2000\r\n", "SELECT val FROM items"),
        )
        .await;
        assert!(r5.starts_with("HTTP/1.1 200 "), "{r5}");
        assert_eq!(header_value(&r5, "x-helios-cache"), Some("miss"), "{r5}");
        assert!(r5.contains("\"v2\""), "{r5}");
        assert_eq!(backend_hits.load(Ordering::SeqCst), 2);
        let tok_2000 = header_value(&r5, "x-helios-resume-token")
            .expect("refreshed response must carry X-Helios-Resume-Token")
            .to_string();

        // 5. Subsequent request with resume token at 0x2000 HITS the refreshed entry.
        let r6 = exchange_with_cache(
            cfg.clone(),
            pool.clone(),
            policy.clone(),
            sql_cache.clone(),
            &post_sql(
                &format!("X-Helios-Resume-Token: {tok_2000}\r\n"),
                "SELECT val FROM items",
            ),
        )
        .await;
        assert_eq!(header_value(&r6, "x-helios-cache"), Some("hit"), "{r6}");
        assert!(r6.contains("\"v2\""), "{r6}");
        assert_eq!(backend_hits.load(Ordering::SeqCst), 2);

        // 6. `X-Helios-Read-Consistency: strong` STILL bypasses even with a fresh cache.
        version.store(3, Ordering::SeqCst);
        let r7 = exchange_with_cache(
            cfg,
            pool,
            policy,
            sql_cache,
            &post_sql(
                "X-Helios-Read-Consistency: strong\r\n",
                "SELECT val FROM items",
            ),
        )
        .await;
        assert!(r7.starts_with("HTTP/1.1 200 "), "{r7}");
        assert_eq!(header_value(&r7, "x-helios-cache"), Some("bypass"), "{r7}");
        assert_eq!(
            header_value(&r7, "x-helios-read-consistency"),
            Some("strong"),
            "{r7}"
        );
        assert!(r7.contains("\"v3\""), "{r7}");
        assert_eq!(backend_hits.load(Ordering::SeqCst), 3);
    }

    /// Confirmation test: `/sql` with `params` uses the full PostgreSQL extended
    /// protocol (`Parse`/`Bind`/`Describe`/`Execute`/`Sync`, never `Query`), and
    /// `X-Helios-Read-Consistency` is validated (header, body, conflict) and honored.
    #[tokio::test]
    async fn handle_confirms_params_use_parse_bind_execute_and_read_consistency_validation() {
        let backend = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = backend.local_addr().unwrap().port();
        let wire_tags = Arc::new(std::sync::Mutex::new(Vec::<u8>::new()));
        let tags_for_task = Arc::clone(&wire_tags);
        let parse_sql = Arc::new(std::sync::Mutex::new(String::new()));
        let sql_for_task = Arc::clone(&parse_sql);
        tokio::spawn(async move {
            let (mut sock, _) = backend.accept().await.unwrap();
            let len = sock.read_u32().await.unwrap() as usize;
            sock.read_exact(&mut vec![0u8; len - 4]).await.unwrap();
            sock.write_all(b"R\0\0\0\x08\0\0\0\0Z\0\0\0\x05I")
                .await
                .unwrap();
            while let Ok(tag) = sock.read_u8().await {
                let len = sock.read_u32().await.unwrap() as usize;
                let mut body = vec![0u8; len - 4];
                sock.read_exact(&mut body).await.unwrap();
                tags_for_task.lock().unwrap().push(tag);
                if tag == b'P' {
                    let mut parts = body.split(|&b| b == 0);
                    let _stmt = parts.next();
                    if let Some(q) = parts.next() {
                        *sql_for_task.lock().unwrap() = String::from_utf8_lossy(q).into_owned();
                    }
                } else if tag == b'S' {
                    let mut reply = Vec::new();
                    reply.extend_from_slice(b"1\0\0\0\x04");
                    reply.extend_from_slice(b"2\0\0\0\x04");
                    reply.extend_from_slice(b"n\0\0\0\x04");
                    let tag_bytes = b"SELECT 0\0";
                    reply.push(b'C');
                    reply.extend_from_slice(&((tag_bytes.len() + 4) as u32).to_be_bytes());
                    reply.extend_from_slice(tag_bytes);
                    reply.extend_from_slice(b"Z\0\0\0\x05I");
                    sock.write_all(&reply).await.unwrap();
                    break;
                } else if tag == b'X' {
                    break;
                }
            }
        });

        let cfg = HttpGatewayConfig {
            backend_port: port,
            ..HttpGatewayConfig::default()
        };
        let pool: SharedBackendPool = Arc::new(crate::gateway_pool::BackendClientPool::new(0));
        let body = r#"{"query":"SELECT id FROM users WHERE name = $1 AND active = $2","params":["alice' OR '1'='1",true]}"#;
        let req = format!(
            "POST /sql HTTP/1.1\r\nX-Helios-Read-Consistency: eventual\r\nContent-Length: {}\r\n\r\n{body}",
            body.len()
        );
        let resp = exchange(cfg.clone(), pool.clone(), Arc::default(), &req).await;
        assert!(resp.starts_with("HTTP/1.1 200 "), "{resp}");
        assert!(
            resp.contains("X-Helios-Read-Consistency: eventual\r\n"),
            "{resp}"
        );
        assert_eq!(
            *wire_tags.lock().unwrap(),
            vec![b'P', b'B', b'D', b'E', b'S'],
            "parameterized /sql must send Parse, Bind, Describe, Execute, Sync"
        );
        assert_eq!(
            *parse_sql.lock().unwrap(),
            "SELECT id FROM users WHERE name = $1 AND active = $2",
            "Parse SQL must keep placeholders intact without interpolating params"
        );

        // Conflicting header vs body read_consistency must be refused with 400.
        let conflict_body = r#"{"query":"SELECT 1","options":{"read_consistency":"eventual"}}"#;
        let conflict_req = format!(
            "POST /sql HTTP/1.1\r\nX-Helios-Read-Consistency: strong\r\nContent-Length: {}\r\n\r\n{conflict_body}",
            conflict_body.len()
        );
        let conflict_resp = exchange(cfg, pool, Arc::default(), &conflict_req).await;
        assert!(
            conflict_resp.starts_with("HTTP/1.1 400 "),
            "conflicting read_consistency must fail with 400: {conflict_resp}"
        );
    }

    async fn spawn_mirror_test_pg(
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
                    let mut last_parsed = String::new();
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
                            b'P' => {
                                // stmt\0 sql\0 ...
                                if let Some(first_nul) = body.iter().position(|&b| b == 0) {
                                    let rest = &body[first_nul + 1..];
                                    if let Some(second_nul) = rest.iter().position(|&b| b == 0) {
                                        last_parsed = String::from_utf8_lossy(&rest[..second_nul])
                                            .into_owned();
                                    }
                                }
                            }
                            b'S' => {
                                seen.lock().push(last_parsed.clone());
                                let mut out = Vec::new();
                                out.extend(frame(b'1', &[]));
                                out.extend(frame(b'2', &[]));
                                out.extend(frame(b'n', &[]));
                                if fail_marker.is_some_and(|m| last_parsed.contains(m)) {
                                    out.extend(frame(
                                        b'E',
                                        b"SERROR\0C23505\0Msimulated write failure\0\0",
                                    ));
                                } else {
                                    out.extend(frame(b'C', b"INSERT 0 1\0"));
                                }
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
    async fn committed_writes_and_batches_mirror_while_reads_and_failures_do_not() {
        let (backend_port, _backend_seen, backend_task) =
            spawn_mirror_test_pg(Some("FAIL_WRITE")).await;
        let (mirror_port, mirror_seen, mirror_task) = spawn_mirror_test_pg(None).await;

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
        let policy = Arc::new(GatewayPolicy::default().with_mirror(mirror.clone()));
        let cfg = HttpGatewayConfig {
            backend_port,
            ..HttpGatewayConfig::default()
        };
        let pool: SharedBackendPool = Arc::new(crate::gateway_pool::BackendClientPool::new(2));

        // 1. Read query must not mirror.
        let read_resp = exchange(
            cfg.clone(),
            pool.clone(),
            policy.clone(),
            &post_sql("", "SELECT 1"),
        )
        .await;
        assert!(read_resp.starts_with("HTTP/1.1 200 "), "{read_resp}");
        assert_eq!(
            mirror
                .metrics
                .enqueued
                .load(std::sync::atomic::Ordering::Relaxed),
            0
        );

        // 2. Committed parameterized write mirrors via offer_gateway_write.
        let param_body = r#"{"query":"INSERT INTO items (name) VALUES ($1)","params":["widget"]}"#;
        let param_req = format!(
            "POST /sql HTTP/1.1\r\nContent-Length: {}\r\n\r\n{param_body}",
            param_body.len()
        );
        let write_resp = exchange(cfg.clone(), pool.clone(), policy.clone(), &param_req).await;
        assert!(write_resp.starts_with("HTTP/1.1 200 "), "{write_resp}");

        // 3. Failed write must NOT mirror.
        let fail_resp = exchange(
            cfg.clone(),
            pool.clone(),
            policy.clone(),
            &post_sql("", "INSERT INTO FAIL_WRITE VALUES (1)"),
        )
        .await;
        assert!(fail_resp.starts_with("HTTP/1.1 400 "), "{fail_resp}");

        // 4. Committed transactional batch mirrors all writes atomically.
        let ok_batch = r#"{"queries":[{"query":"INSERT INTO items (id) VALUES (1)"},{"query":"SELECT 1"},{"query":"INSERT INTO items (id) VALUES (2)"}]}"#;
        let ok_batch_req = format!(
            "POST /sql HTTP/1.1\r\nContent-Length: {}\r\n\r\n{ok_batch}",
            ok_batch.len()
        );
        let batch_resp = exchange(cfg.clone(), pool.clone(), policy.clone(), &ok_batch_req).await;
        assert!(batch_resp.starts_with("HTTP/1.1 200 "), "{batch_resp}");

        // 5. Rolled-back transactional batch must NOT mirror.
        let bad_batch = r#"{"queries":[{"query":"INSERT INTO items (id) VALUES (99)"},{"query":"INSERT INTO FAIL_WRITE VALUES (100)"}]}"#;
        let bad_batch_req = format!(
            "POST /sql HTTP/1.1\r\nContent-Length: {}\r\n\r\n{bad_batch}",
            bad_batch.len()
        );
        let bad_batch_resp = exchange(cfg, pool, policy, &bad_batch_req).await;
        assert!(
            bad_batch_resp.starts_with("HTTP/1.1 400 "),
            "{bad_batch_resp}"
        );

        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while mirror
            .metrics
            .mirrored
            .load(std::sync::atomic::Ordering::Relaxed)
            < 2
        {
            assert!(
                tokio::time::Instant::now() < deadline,
                "HTTP gateway mirror worker timed out"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(
            mirror
                .metrics
                .enqueued
                .load(std::sync::atomic::Ordering::Relaxed),
            2
        );
        assert_eq!(
            mirror_seen.lock().clone(),
            vec![
                "INSERT INTO items (name) VALUES ('widget')",
                "BEGIN",
                "INSERT INTO items (id) VALUES (1)",
                "INSERT INTO items (id) VALUES (2)",
                "COMMIT",
            ]
        );
        backend_task.abort();
        mirror_task.abort();
    }
}
