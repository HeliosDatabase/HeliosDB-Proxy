//! `EXPLAIN (HELIOS)` in-proxy route, cache, rate-limit, and tenant-isolation
//! diagnostic engine (`D3`), shared across PG-wire (`EXPLAIN (HELIOS) <sql>`
//! and `EXPLAIN (HELIOS, FORMAT JSON) <sql>`), Admin HTTP (`POST /api/route/explain`),
//! and MCP (`explain_route`).

use std::borrow::Cow;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;

use bytes::{BufMut, BytesMut};
use serde::Serialize;

use super::*;
use crate::gateway_policy::{GatewayPolicy, GatewayTenant};
use crate::journal_capture::{classify, StmtKind};
use crate::protocol::{Message, MessageType};

/// Output format requested in `EXPLAIN (HELIOS [, FORMAT TEXT|JSON])`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExplainFormat {
    Text,
    Json,
}

/// Request inputs for [`RouteExplainer::explain_route`].
#[derive(Debug, Clone, Default)]
pub struct ExplainRequest<'a> {
    pub sql: &'a str,
    pub tenant: Option<&'a str>,
    pub user: Option<&'a str>,
    pub database: Option<&'a str>,
    pub min_lsn: Option<u64>,
    pub in_transaction: bool,
    pub redact_sql: bool,
}

/// Statement classification section of an `EXPLAIN (HELIOS)` report.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ClassificationReport {
    pub kind: &'static str,
    pub pure_readonly: bool,
}

/// Tenant-isolation section of an `EXPLAIN (HELIOS)` report.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct TenantIsolationReport {
    pub enabled: bool,
    pub mode: &'static str,
    pub tenant: Option<String>,
    pub sql_preview: Option<String>,
    pub redacted: bool,
}

/// Cache eligibility & dependency section of an `EXPLAIN (HELIOS)` report.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct CacheReport {
    pub eligible: bool,
    pub reason: String,
    pub tables: Vec<String>,
}

/// Sharding planner diagnostic section of an `EXPLAIN (HELIOS)` report (`PX-W09`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ShardingExplainReport {
    pub reason: &'static str,
    pub target_shards: Vec<String>,
    pub slot: Option<u16>,
    pub summary: String,
}

/// Complete diagnostic report produced by `EXPLAIN (HELIOS)`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ExplainHeliosReport {
    pub classification: ClassificationReport,
    pub target_node: Option<String>,
    pub route_reason: &'static str,
    pub rate_limit_cost: u64,
    pub tenant_isolation: TenantIsolationReport,
    pub cache: CacheReport,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sharding: Option<ShardingExplainReport>,
}

/// Trait implemented by `ServerState` so `AdminServer` (`POST /api/route/explain`)
/// evaluates routing against the live daemon state without circular types.
pub trait RouteExplainer: Send + Sync {
    fn explain_route(&self, req: &ExplainRequest<'_>) -> ExplainHeliosReport;
    fn exposes_query_text(&self) -> bool;
}

/// Fast SIMD pre-check on the PG-wire hot path: returns `false` in ~2ns for the
/// 99.9999% of statements that do not mention `"helios"`.
#[inline]
pub fn may_be_explain_helios(sql: &str) -> bool {
    crate::protocol::contains_ci(sql, "helios")
}

/// Parse `EXPLAIN (HELIOS) <sql>` or `EXPLAIN (HELIOS, FORMAT JSON|TEXT) <sql>`
/// (case-insensitive, skipping leading comments and preserving any leading
/// `/*helios:...*/` routing hint comment for the explained statement).
///
/// Returns `None` for all standard PostgreSQL `EXPLAIN ...` statements so they
/// pass straight through to the backend untouched.
pub fn parse_explain_helios(sql: &str) -> Option<(ExplainFormat, Cow<'_, str>)> {
    let bytes = sql.as_bytes();
    let mut leading_hints = String::new();
    let mut pos = skip_ws_and_comments(sql, 0, Some(&mut leading_hints))?;

    // Match word `EXPLAIN` (ASCII case-insensitive, word boundary).
    if bytes.len().saturating_sub(pos) < 7 || !bytes[pos..pos + 7].eq_ignore_ascii_case(b"explain")
    {
        return None;
    }
    pos += 7;
    if bytes
        .get(pos)
        .is_some_and(|b| b.is_ascii_alphanumeric() || *b == b'_')
    {
        return None;
    }

    pos = skip_ws_and_comments(sql, pos, None)?;
    if bytes.get(pos) != Some(&b'(') {
        return None;
    }
    pos += 1;

    // Scan balanced `(...)` option list.
    let opts_start = pos;
    let mut depth = 1usize;
    while pos < bytes.len() && depth > 0 {
        match bytes[pos] {
            b'(' => depth += 1,
            b')' => {
                depth -= 1;
                if depth == 0 {
                    break;
                }
            }
            b'\'' => {
                pos += 1;
                while pos < bytes.len() {
                    if bytes[pos] == b'\'' {
                        if bytes.get(pos + 1) == Some(&b'\'') {
                            pos += 2;
                            continue;
                        }
                        break;
                    }
                    pos += 1;
                }
            }
            _ => {}
        }
        pos += 1;
    }
    if depth != 0 {
        return None;
    }
    let opts_str = &sql[opts_start..pos];
    pos += 1; // skip ')'

    let mut has_helios = false;
    let mut format = ExplainFormat::Text;
    for raw_opt in opts_str.split(',') {
        let opt = raw_opt.trim();
        if opt.is_empty() {
            continue;
        }
        let mut parts = opt.split_whitespace();
        let Some(key) = parts.next() else { continue };
        let val = parts.next();
        if parts.next().is_some() {
            return None;
        }
        if key.eq_ignore_ascii_case("helios") {
            match val {
                None => has_helios = true,
                Some(v)
                    if v.eq_ignore_ascii_case("true")
                        || v.eq_ignore_ascii_case("on")
                        || v == "1" =>
                {
                    has_helios = true;
                }
                _ => return None,
            }
        } else if key.eq_ignore_ascii_case("format") {
            match val {
                Some(v) if v.eq_ignore_ascii_case("json") => format = ExplainFormat::Json,
                Some(v) if v.eq_ignore_ascii_case("text") => format = ExplainFormat::Text,
                _ => return None,
            }
        } else {
            // Unknown option alongside HELIOS is rejected to avoid masking PG options.
            if has_helios {
                return None;
            }
            return None;
        }
    }

    if !has_helios {
        return None;
    }

    let rest = sql[pos..].trim();
    let inner = rest.strip_suffix(';').unwrap_or(rest).trim();
    if inner.is_empty() {
        return None;
    }

    let combined = if leading_hints.is_empty() {
        Cow::Borrowed(inner)
    } else {
        Cow::Owned(format!("{leading_hints} {inner}"))
    };
    Some((format, combined))
}

fn skip_ws_and_comments(
    sql: &str,
    mut pos: usize,
    mut save_helios_hints: Option<&mut String>,
) -> Option<usize> {
    let bytes = sql.as_bytes();
    while pos < bytes.len() {
        let b = bytes[pos];
        if b.is_ascii_whitespace() {
            pos += 1;
            continue;
        }
        if b == b'-' && bytes.get(pos + 1) == Some(&b'-') {
            pos += 2;
            while pos < bytes.len() && bytes[pos] != b'\n' {
                pos += 1;
            }
            continue;
        }
        if b == b'/' && bytes.get(pos + 1) == Some(&b'*') {
            let start = pos;
            pos += 2;
            let mut depth = 1usize;
            while pos + 1 < bytes.len() && depth > 0 {
                if bytes[pos] == b'/' && bytes[pos + 1] == b'*' {
                    depth += 1;
                    pos += 2;
                } else if bytes[pos] == b'*' && bytes[pos + 1] == b'/' {
                    depth -= 1;
                    pos += 2;
                } else {
                    pos += 1;
                }
            }
            if depth != 0 {
                return None;
            }
            let comment = &sql[start..pos];
            if let Some(buf) = save_helios_hints.as_deref_mut() {
                if crate::protocol::contains_ci(comment, "helios:") {
                    if !buf.is_empty() {
                        buf.push(' ');
                    }
                    buf.push_str(comment);
                }
            }
            continue;
        }
        break;
    }
    Some(pos)
}

pub(crate) fn classify_statement(sql: &str) -> ClassificationReport {
    let pure_readonly = crate::switchover_buffer::is_pure_readonly_single_statement(sql);
    let kind = match classify(sql).0 {
        StmtKind::Read => "read",
        StmtKind::Control(_) => "tx_control",
        StmtKind::Write | StmtKind::Copy | StmtKind::Opaque => {
            if is_ddl_verb(sql) {
                "ddl"
            } else {
                "write"
            }
        }
    };
    ClassificationReport {
        kind,
        pure_readonly,
    }
}

fn is_ddl_verb(sql: &str) -> bool {
    let Some(pos) = skip_ws_and_comments(sql, 0, None) else {
        return false;
    };
    let rest = &sql[pos..];
    let end = rest
        .bytes()
        .position(|b| !(b.is_ascii_alphabetic() || b == b'_'))
        .unwrap_or(rest.len());
    matches!(
        rest[..end].to_ascii_uppercase().as_str(),
        "CREATE" | "ALTER" | "DROP" | "TRUNCATE" | "GRANT" | "REVOKE" | "COMMENT" | "REINDEX"
    )
}

impl ExplainHeliosReport {
    /// Convert to structured JSON value.
    pub fn to_json(&self) -> serde_json::Value {
        serde_json::to_value(self).unwrap_or_else(|_| serde_json::json!({}))
    }

    /// Human-readable `EXPLAIN` plan lines (`QUERY PLAN` rows).
    pub fn text_lines(&self) -> Vec<String> {
        let target = self.target_node.as_deref().unwrap_or("<none>");
        let mut lines = vec![
            format!(
                "Helios Route Plan: target={} (reason={})",
                target, self.route_reason
            ),
            format!(
                "  Classification: {} (pure_readonly={})",
                self.classification.kind, self.classification.pure_readonly
            ),
            format!("  Rate Limit Cost: {}", self.rate_limit_cost),
            format!(
                "  Tenant Isolation: enabled={} (mode={}, tenant={})",
                self.tenant_isolation.enabled,
                self.tenant_isolation.mode,
                self.tenant_isolation.tenant.as_deref().unwrap_or("<none>")
            ),
        ];
        if let Some(preview) = &self.tenant_isolation.sql_preview {
            lines.push(format!("  Rewritten SQL: {preview}"));
        }
        lines.push(format!(
            "  Cache: eligible={} (reason={}, tables=[{}])",
            self.cache.eligible,
            self.cache.reason,
            self.cache.tables.join(", ")
        ));
        if let Some(sh) = &self.sharding {
            lines.push(format!("  Sharding: {}", sh.summary));
        }
        lines
    }

    fn encode_result_frames(&self, format: ExplainFormat, reply: &mut Vec<u8>) {
        // RowDescription ('T'): 1 text column named "QUERY PLAN" (OID 25)
        let mut rd = BytesMut::with_capacity(32);
        rd.put_u16(1);
        rd.extend_from_slice(b"QUERY PLAN\0");
        rd.put_i32(0);
        rd.put_i16(0);
        rd.put_u32(25);
        rd.put_i16(-1);
        rd.put_i32(-1);
        rd.put_i16(0);
        reply.extend_from_slice(&Message::new(MessageType::RowDescription, rd).encode());

        match format {
            ExplainFormat::Text => {
                for line in self.text_lines() {
                    push_data_row(reply, &line);
                }
            }
            ExplainFormat::Json => {
                let pretty = serde_json::to_string_pretty(&self.to_json())
                    .unwrap_or_else(|_| "{}".to_string());
                push_data_row(reply, &pretty);
            }
        }

        let mut cc = BytesMut::from(&b"EXPLAIN\0"[..]);
        reply.extend_from_slice(&Message::new(MessageType::CommandComplete, cc.split()).encode());
    }

    /// Synthesize a complete Simple-Query PG-wire response (`RowDescription` +
    /// `DataRow`s + `CommandComplete("EXPLAIN")` + `ReadyForQuery(rfq_status)`).
    pub fn encode_pg_wire(&self, format: ExplainFormat, rfq_status: u8) -> Vec<u8> {
        let mut reply = Vec::with_capacity(512);
        self.encode_result_frames(format, &mut reply);
        reply.extend_from_slice(&ProxyServer::create_ready_for_query(rfq_status));
        reply
    }

    /// Synthesize an Extended-Protocol PG-wire response matching `raw_batch`'s
    /// `Parse`/`Bind`/`Describe`/`Execute`/`Close` frames + `ReadyForQuery`.
    pub fn encode_pg_wire_extended(
        &self,
        format: ExplainFormat,
        rfq_status: u8,
        raw_batch: &[u8],
    ) -> Vec<u8> {
        let mut frames: Vec<(u8, &[u8])> = Vec::new();
        let mut pos = 0usize;
        while pos + 5 <= raw_batch.len() {
            let tag = raw_batch[pos];
            let len = u32::from_be_bytes([
                raw_batch[pos + 1],
                raw_batch[pos + 2],
                raw_batch[pos + 3],
                raw_batch[pos + 4],
            ]) as usize;
            if len < 4 || pos + 1 + len > raw_batch.len() {
                break;
            }
            frames.push((tag, &raw_batch[pos + 5..pos + 1 + len]));
            pos += 1 + len;
        }
        let had_describe = frames.iter().any(|&(t, _)| t == b'D');
        let mut reply = Vec::with_capacity(512);
        for (tag, body) in frames {
            match tag {
                b'P' => {
                    reply.extend_from_slice(
                        &Message::new(MessageType::ParseComplete, BytesMut::new()).encode(),
                    );
                }
                b'B' => {
                    reply.extend_from_slice(
                        &Message::new(MessageType::BindComplete, BytesMut::new()).encode(),
                    );
                }
                b'C' => {
                    reply.extend_from_slice(
                        &Message::new(MessageType::CloseComplete, BytesMut::new()).encode(),
                    );
                }
                b'D' => {
                    let kind = body.first().copied().unwrap_or(b'P');
                    if kind == b'S' {
                        let mut pd = BytesMut::with_capacity(2);
                        pd.put_u16(0);
                        reply.extend_from_slice(
                            &Message::new(MessageType::ParameterDescription, pd).encode(),
                        );
                    }
                    let mut rd = BytesMut::with_capacity(32);
                    rd.put_u16(1);
                    rd.extend_from_slice(b"QUERY PLAN\0");
                    rd.put_i32(0);
                    rd.put_i16(0);
                    rd.put_u32(25);
                    rd.put_i16(-1);
                    rd.put_i32(-1);
                    rd.put_i16(0);
                    reply
                        .extend_from_slice(&Message::new(MessageType::RowDescription, rd).encode());
                }
                b'E' => {
                    if !had_describe {
                        let mut rd = BytesMut::with_capacity(32);
                        rd.put_u16(1);
                        rd.extend_from_slice(b"QUERY PLAN\0");
                        rd.put_i32(0);
                        rd.put_i16(0);
                        rd.put_u32(25);
                        rd.put_i16(-1);
                        rd.put_i32(-1);
                        rd.put_i16(0);
                        reply.extend_from_slice(
                            &Message::new(MessageType::RowDescription, rd).encode(),
                        );
                    }
                    match format {
                        ExplainFormat::Text => {
                            for line in self.text_lines() {
                                push_data_row(&mut reply, &line);
                            }
                        }
                        ExplainFormat::Json => {
                            let pretty = serde_json::to_string_pretty(&self.to_json())
                                .unwrap_or_else(|_| "{}".to_string());
                            push_data_row(&mut reply, &pretty);
                        }
                    }
                    let mut cc = BytesMut::from(&b"EXPLAIN\0"[..]);
                    reply.extend_from_slice(
                        &Message::new(MessageType::CommandComplete, cc.split()).encode(),
                    );
                }
                _ => {}
            }
        }
        reply.extend_from_slice(&ProxyServer::create_ready_for_query(rfq_status));
        reply
    }
}

fn push_data_row(out: &mut Vec<u8>, line: &str) {
    let mut dr = BytesMut::with_capacity(6 + line.len());
    dr.put_u16(1);
    dr.put_i32(line.len() as i32);
    dr.extend_from_slice(line.as_bytes());
    out.extend_from_slice(&Message::new(MessageType::DataRow, dr).encode());
}

impl RouteExplainer for ServerState {
    fn explain_route(&self, req: &ExplainRequest<'_>) -> ExplainHeliosReport {
        let config = self.live_config.load_full();
        explain_with_server_state(self, &config, None, req)
    }

    fn exposes_query_text(&self) -> bool {
        self.live_config.load().analytics.expose_query_text
    }
}

impl ProxyServer {
    /// Build an `EXPLAIN (HELIOS)` report for a live PG-wire session without
    /// touching any backend socket or mutating request counters.
    pub(super) fn explain_for_session(
        session: &Arc<ClientSession>,
        state: &Arc<ServerState>,
        config: &ProxyConfig,
        inner_sql: &str,
    ) -> ExplainHeliosReport {
        let rfq = session.last_rfq_status.load(Ordering::Relaxed);
        let in_tx = rfq == b'T' || rfq == b'E' || session.in_transaction.load(Ordering::Relaxed);
        let (min_lsn_val, _) = Self::effective_session_min_lsn(session, config);
        let tenant_owned = session.tenant.get().map(|t| t.id().to_string());
        let (user_owned, db_owned) = match session.variables.try_read() {
            Ok(vars) => (vars.get("user").cloned(), vars.get("database").cloned()),
            Err(_) => (None, None),
        };
        let req = ExplainRequest {
            sql: inner_sql,
            tenant: tenant_owned.as_deref(),
            user: user_owned.as_deref(),
            database: db_owned.as_deref(),
            min_lsn: (min_lsn_val > 0).then_some(min_lsn_val),
            in_transaction: in_tx,
            redact_sql: false,
        };
        explain_with_server_state(state, config, Some((state, session)), &req)
    }
}

#[derive(Debug, Clone)]
struct ParsedHintRoute {
    kind: &'static str,
    tag: Option<RouteTag>,
    node: Option<String>,
    max_lag: Option<Duration>,
    min_lsn: Option<u64>,
}

fn explain_with_server_state(
    state: &ServerState,
    config: &ProxyConfig,
    session: Option<(&Arc<ServerState>, &Arc<ClientSession>)>,
    req: &ExplainRequest<'_>,
) -> ExplainHeliosReport {
    let raw_sql = req.sql;
    let classification = classify_statement(raw_sql);
    let is_write = classification.kind != "read";

    // 1. Plugin pre-route check (if a session & WASM route plugin exist)
    #[cfg(feature = "wasm-plugins")]
    let plugin_forced: Option<(Option<String>, &'static str)> =
        session.and_then(|(state_arc, sess)| {
            let mut payload = BytesMut::with_capacity(raw_sql.len() + 1);
            payload.extend_from_slice(raw_sql.as_bytes());
            payload.put_u8(0);
            let dummy_msg = Message::new(MessageType::Query, payload);
            match ProxyServer::apply_route_hook(&dummy_msg, state_arc, sess) {
                RouteOverride::Primary => {
                    Some((ProxyServer::home_node(state, config), "plugin_override"))
                }
                RouteOverride::Standby => Some((
                    pick_first_standby(state, config, None, None),
                    "plugin_override",
                )),
                RouteOverride::Node(n) => Some((Some(n), "plugin_override")),
                #[cfg(feature = "routing-hints")]
                RouteOverride::Tag(tag) => Some((
                    pick_tagged_node(state, config, tag, None),
                    "plugin_override",
                )),
                RouteOverride::Block(_) => Some((None, "plugin_override")),
                RouteOverride::Branch(_) | RouteOverride::None => None,
            }
        });
    #[cfg(not(feature = "wasm-plugins"))]
    let plugin_forced: Option<(Option<String>, &'static str)> = {
        let _ = session;
        None
    };

    // 2. Parse SQL routing hints (`/*helios:...*/`)
    #[cfg(feature = "routing-hints")]
    let (clean_sql, hint_route) = if config.routing_hints.enabled {
        let parser = crate::routing::HintParser::new();
        let hints = parser.parse(raw_sql);
        if !hints.is_empty() {
            let mut h_route: Option<ParsedHintRoute> = None;
            if !is_write {
                use crate::routing::{ConsistencyLevel, RouteTarget};
                let max_lag = ProxyServer::hint_max_lag(
                    &hints,
                    Duration::from_millis(config.routing_hints.bounded_max_lag_ms),
                );
                let min_lsn = hints.min_lsn;
                if let Some(ref node) = hints.node {
                    h_route = Some(ParsedHintRoute {
                        kind: "node",
                        tag: None,
                        node: Some(node.clone()),
                        max_lag,
                        min_lsn,
                    });
                } else if hints.consistency == Some(ConsistencyLevel::Strong)
                    || hints.route == Some(RouteTarget::Primary)
                {
                    h_route = Some(ParsedHintRoute {
                        kind: "primary",
                        tag: None,
                        node: None,
                        max_lag,
                        min_lsn,
                    });
                } else {
                    match hints.route {
                        Some(
                            RouteTarget::Standby
                            | RouteTarget::Sync
                            | RouteTarget::SemiSync
                            | RouteTarget::Async
                            | RouteTarget::Local,
                        ) => {
                            h_route = Some(ParsedHintRoute {
                                kind: "standby",
                                tag: None,
                                node: None,
                                max_lag,
                                min_lsn,
                            });
                        }
                        Some(RouteTarget::Vector) => {
                            h_route = Some(ParsedHintRoute {
                                kind: "tag",
                                tag: Some(RouteTag::Vector),
                                node: None,
                                max_lag,
                                min_lsn,
                            });
                        }
                        Some(RouteTarget::Primary | RouteTarget::Any) => {}
                        None if max_lag.is_some() || min_lsn.is_some() => {
                            h_route = Some(ParsedHintRoute {
                                kind: "lag",
                                tag: None,
                                node: None,
                                max_lag,
                                min_lsn,
                            });
                        }
                        None => {}
                    }
                }
            }
            (parser.strip(raw_sql), h_route)
        } else {
            (Cow::Borrowed(raw_sql), None)
        }
    } else {
        (Cow::Borrowed(raw_sql), None)
    };
    #[cfg(not(feature = "routing-hints"))]
    let (clean_sql, hint_route): (Cow<'_, str>, Option<ParsedHintRoute>) =
        (Cow::Borrowed(raw_sql), None);

    let sql_after_hints = clean_sql.as_ref();

    // 3. Rewrite + Tenant Isolation preview
    let rewritten: Cow<'_, str> = {
        #[cfg(feature = "query-rewriting")]
        {
            match state.rewriter.as_ref() {
                Some(rw) => match rw.rewrite(sql_after_hints) {
                    Ok(res) if !res.rules_applied.is_empty() => Cow::Owned(res.rewritten),
                    _ => Cow::Borrowed(sql_after_hints),
                },
                None => Cow::Borrowed(sql_after_hints),
            }
        }
        #[cfg(not(feature = "query-rewriting"))]
        {
            Cow::Borrowed(sql_after_hints)
        }
    };

    let (tenant_report, final_sql) = build_tenant_preview(
        config,
        state,
        rewritten.as_ref(),
        req.tenant,
        req.redact_sql,
    );

    // 4. Route decision & target node
    let effective_min_lsn = req
        .min_lsn
        .or_else(|| hint_route.as_ref().and_then(|h| h.min_lsn));
    let (target_node, route_reason) = if let Some((node, reason)) = plugin_forced {
        (node, reason)
    } else if is_write || req.in_transaction || !config.load_balancer.read_write_split {
        (ProxyServer::home_node(state, config), "primary_write")
    } else if let Some(hr) = hint_route {
        match hr.kind {
            "primary" => (ProxyServer::home_node(state, config), "hint_override"),
            "node" => {
                let found = hr.node.and_then(|want: String| {
                    config
                        .nodes
                        .iter()
                        .find(|n| n.enabled && n.is_named(&want))
                        .map(|n| n.address().to_string())
                });
                (
                    found.or_else(|| ProxyServer::home_node(state, config)),
                    "hint_override",
                )
            }
            "tag" => {
                let t = hr.tag.unwrap_or(RouteTag::Vector);
                let found = pick_tagged_node(state, config, t, hr.max_lag);
                let resolved = match (found, t, config.routing_hints.vector_fallback) {
                    (Some(addr), _, _) => Some(addr),
                    (None, RouteTag::Vector, crate::config::VectorFallback::Refuse) => None,
                    (None, RouteTag::Vector, crate::config::VectorFallback::Primary) => {
                        ProxyServer::home_node(state, config)
                    }
                    (None, _, _) => {
                        pick_first_standby(state, config, hr.max_lag, effective_min_lsn)
                            .or_else(|| ProxyServer::home_node(state, config))
                    }
                };
                (resolved, "hint_override")
            }
            "standby" | "lag" => {
                if effective_min_lsn.is_some_and(|min_lsn| {
                    pick_first_standby(state, config, hr.max_lag, Some(min_lsn)).is_none()
                }) {
                    (ProxyServer::home_node(state, config), "causal_lsn_pinned")
                } else {
                    let s = pick_first_standby(state, config, hr.max_lag, effective_min_lsn)
                        .or_else(|| ProxyServer::home_node(state, config));
                    (s, "hint_override")
                }
            }
            _ => (ProxyServer::home_node(state, config), "hint_override"),
        }
    } else if effective_min_lsn
        .is_some_and(|min_lsn| pick_first_standby(state, config, None, Some(min_lsn)).is_none())
    {
        (ProxyServer::home_node(state, config), "causal_lsn_pinned")
    } else {
        resolve_schema_or_standby(state, config, &final_sql, effective_min_lsn)
    };

    // 5. Rate-limit cost
    let rate_limit_cost = {
        #[cfg(feature = "rate-limiting")]
        {
            match state.rate_limiter.as_ref() {
                Some(rl) => u64::from(rl.statement_cost(&final_sql)),
                None => 1,
            }
        }
        #[cfg(not(feature = "rate-limiting"))]
        {
            1
        }
    };

    // 6. Cache eligibility & resolved dependencies
    let cache = evaluate_cache_report(state, config, &final_sql, &classification);

    let sharding = state.sharding.as_ref().map(|sh| {
        let snap = sh.map.snapshot();
        let sess_override = session.and_then(|(_, s)| s.shard_override.lock().clone());
        let plan = sh
            .plans
            .plan(&final_sql, &[], &snap, sess_override.as_deref(), req.tenant);
        let summary =
            crate::sharding::extractor::format_explain_shard_lines(&plan, &snap).join(" | ");
        let (target_shards, slot) = match &plan {
            crate::sharding::RoutePlan::SingleShard { shard_id, slot, .. } => {
                (vec![shard_id.clone()], *slot)
            }
            crate::sharding::RoutePlan::ScatterRead { shard_indices, .. }
            | crate::sharding::RoutePlan::BroadcastWrite { shard_indices, .. }
            | crate::sharding::RoutePlan::DdlFanOut { shard_indices, .. } => (
                shard_indices
                    .iter()
                    .filter_map(|&idx| snap.shards.get(idx).map(|s| s.id.clone()))
                    .collect(),
                None,
            ),
            crate::sharding::RoutePlan::MultiRowInsertSplit { per_shard_rows, .. } => (
                per_shard_rows
                    .keys()
                    .filter_map(|&idx| snap.shards.get(idx).map(|s| s.id.clone()))
                    .collect(),
                None,
            ),
            _ => (Vec::new(), None),
        };
        ShardingExplainReport {
            reason: plan.reason().as_str(),
            target_shards,
            slot,
            summary,
        }
    });

    ExplainHeliosReport {
        classification,
        target_node,
        route_reason,
        rate_limit_cost,
        tenant_isolation: tenant_report,
        cache,
        sharding,
    }
}

fn resolve_schema_or_standby(
    state: &ServerState,
    config: &ProxyConfig,
    sql: &str,
    min_lsn: Option<u64>,
) -> (Option<String>, &'static str) {
    #[cfg(feature = "schema-routing")]
    if let Some(sr) = state.schema_analyzer.as_ref() {
        if let Some(decision) = sr.preview(sql) {
            if let Some(rule) = decision.rule_override {
                match rule {
                    crate::schema_routing::SchemaRuleOverride::Primary => {
                        return (ProxyServer::home_node(state, config), "primary_write");
                    }
                    crate::schema_routing::SchemaRuleOverride::Read => {
                        let n = pick_first_standby(state, config, None, min_lsn)
                            .or_else(|| ProxyServer::home_node(state, config));
                        return (n, "standby_read");
                    }
                    crate::schema_routing::SchemaRuleOverride::Node(want) => {
                        let found = config
                            .nodes
                            .iter()
                            .find(|n| n.enabled && n.is_named(want.as_ref()))
                            .map(|n| n.address().to_string())
                            .or_else(|| pick_first_standby(state, config, None, min_lsn))
                            .or_else(|| ProxyServer::home_node(state, config));
                        return (found, "standby_read");
                    }
                    crate::schema_routing::SchemaRuleOverride::Tag(tag) => {
                        if tag.eq_ignore_ascii_case(crate::config::VECTOR_TAG) {
                            let n = pick_tagged_node(state, config, RouteTag::Vector, None)
                                .or_else(|| pick_first_standby(state, config, None, min_lsn))
                                .or_else(|| ProxyServer::home_node(state, config));
                            return (n, "vector_tag");
                        }
                        if tag.eq_ignore_ascii_case(crate::config::ANALYTICS_TAG) {
                            let n = pick_tagged_node(state, config, RouteTag::Analytics, None)
                                .or_else(|| pick_first_standby(state, config, None, min_lsn))
                                .or_else(|| ProxyServer::home_node(state, config));
                            return (n, "analytics_olap");
                        }
                    }
                }
            }
            if let Some(target) = decision.target {
                match target {
                    crate::schema_routing::SchemaTarget::Vector => {
                        let n = pick_tagged_node(state, config, RouteTag::Vector, None);
                        let resolved = match (n, config.routing_hints.vector_fallback) {
                            (Some(addr), _) => Some(addr),
                            (None, crate::config::VectorFallback::Refuse) => None,
                            (None, crate::config::VectorFallback::Primary) => {
                                ProxyServer::home_node(state, config)
                            }
                            (None, crate::config::VectorFallback::Read) => {
                                pick_first_standby(state, config, None, min_lsn)
                                    .or_else(|| ProxyServer::home_node(state, config))
                            }
                        };
                        return (resolved, "vector_tag");
                    }
                    crate::schema_routing::SchemaTarget::Analytics => {
                        let n = pick_tagged_node(state, config, RouteTag::Analytics, None)
                            .or_else(|| pick_first_standby(state, config, None, min_lsn))
                            .or_else(|| ProxyServer::home_node(state, config));
                        return (n, "analytics_olap");
                    }
                }
            }
            if let Some(pref) = decision.preferred.as_deref() {
                if let Some(n) = config.nodes.iter().find(|n| n.enabled && n.is_named(pref)) {
                    return (Some(n.address().to_string()), "standby_read");
                }
            }
        }
    }
    #[cfg(not(feature = "schema-routing"))]
    let _ = sql;

    let n = pick_first_standby(state, config, None, min_lsn)
        .or_else(|| ProxyServer::home_node(state, config));
    (n, "standby_read")
}

fn pick_tagged_node(
    state: &ServerState,
    config: &ProxyConfig,
    tag: RouteTag,
    max_lag: Option<Duration>,
) -> Option<String> {
    let health = state.health.load();
    config
        .nodes
        .iter()
        .find(|n| {
            if !n.enabled || !tag.carried_by(n, config) {
                return false;
            }
            let Some(h) = health.get(n.address()) else {
                return false;
            };
            if !h.healthy {
                return false;
            }
            if let Some(bound) = max_lag {
                let bound_ms = bound.as_millis() as u64;
                if n.role != NodeRole::Primary && h.replay_lag_ms.is_none_or(|lag| lag > bound_ms) {
                    return false;
                }
            }
            true
        })
        .map(|n| n.address().to_string())
}

fn pick_first_standby(
    state: &ServerState,
    config: &ProxyConfig,
    max_lag: Option<Duration>,
    min_lsn: Option<u64>,
) -> Option<String> {
    let health = state.health.load();
    config
        .nodes
        .iter()
        .find(|n| {
            if !n.enabled || n.role != NodeRole::Standby {
                return false;
            }
            let Some(h) = health.get(n.address()) else {
                return false;
            };
            if !h.healthy {
                return false;
            }
            if let Some(bound) = max_lag {
                let bound_ms = bound.as_millis() as u64;
                if h.replay_lag_ms.is_none_or(|lag| lag > bound_ms) {
                    return false;
                }
            }
            if let Some(want_lsn) = min_lsn {
                if h.replay_lsn.is_none_or(|lsn| lsn < want_lsn) {
                    return false;
                }
            }
            #[cfg(feature = "lag-routing")]
            if config.lag_routing.enabled {
                if let Some(lag_b) = h.replication_lag_bytes {
                    if lag_b > config.lag_routing.max_lag_bytes {
                        return false;
                    }
                }
            }
            true
        })
        .map(|n| n.address().to_string())
}

fn build_tenant_preview(
    config: &ProxyConfig,
    state: &ServerState,
    sql: &str,
    tenant: Option<&str>,
    redact_sql: bool,
) -> (TenantIsolationReport, String) {
    #[cfg(feature = "multi-tenancy")]
    if config.multi_tenancy.enabled {
        let mode = tenant
            .and_then(|tid| {
                config
                    .multi_tenancy
                    .tenant_settings
                    .iter()
                    .find(|s| s.id == tid)
            })
            .map(|s| match s.isolation {
                crate::config::TenantIsolation::Row => "row",
                crate::config::TenantIsolation::Schema => "schema",
                crate::config::TenantIsolation::Database => "database",
                crate::config::TenantIsolation::Branch => "branch",
            })
            .unwrap_or("row");
        let mut preview_sql = sql.to_string();
        if let (Some(tid), Some(mgr)) = (tenant, state.tenant_manager.as_ref()) {
            if mode == "row" {
                let tenant_id = crate::multi_tenancy::TenantId::new(tid);
                let res = mgr.transform_query(sql, &tenant_id);
                if res.transformed {
                    preview_sql = res.query;
                }
            }
        }
        let sql_preview = if redact_sql {
            Some("<redacted>".to_string())
        } else {
            Some(preview_sql.clone())
        };
        return (
            TenantIsolationReport {
                enabled: true,
                mode,
                tenant: tenant.map(str::to_string),
                sql_preview,
                redacted: redact_sql,
            },
            preview_sql,
        );
    }
    #[cfg(not(feature = "multi-tenancy"))]
    let _ = (config, state);

    let sql_preview = if redact_sql {
        Some("<redacted>".to_string())
    } else {
        Some(sql.to_string())
    };
    (
        TenantIsolationReport {
            enabled: false,
            mode: "none",
            tenant: tenant.map(str::to_string),
            sql_preview,
            redacted: redact_sql,
        },
        sql.to_string(),
    )
}

fn evaluate_cache_report(
    state: &ServerState,
    config: &ProxyConfig,
    sql: &str,
    classification: &ClassificationReport,
) -> CacheReport {
    let mut tables: Vec<String> =
        crate::sql_relations::table_names(&crate::sql_relations::RELATION_PATTERN, sql)
            .map(|t| t.trim().to_ascii_lowercase())
            .collect();
    tables.sort_unstable();
    tables.dedup();

    if !config.cache.enabled {
        return CacheReport {
            eligible: false,
            reason: "cache_disabled".to_string(),
            tables,
        };
    }

    if classification.kind != "read" {
        return CacheReport {
            eligible: false,
            reason: "not_plain_read".to_string(),
            tables,
        };
    }

    #[cfg(feature = "query-cache")]
    {
        let rules = crate::gateway_cache::CacheRules::new(
            state.volatile_scan.clone(),
            state.table_exclusions.clone(),
            config.cache.trust_backend_read_effects,
        );
        if let Err(why) = rules.verdict(sql) {
            return CacheReport {
                eligible: false,
                reason: why.as_str().to_string(),
                tables,
            };
        }
        let hints = crate::cache::parse_cache_hints(sql);
        if hints.skip {
            return CacheReport {
                eligible: false,
                reason: "hint_skip".to_string(),
                tables,
            };
        }
        CacheReport {
            eligible: true,
            reason: "ok".to_string(),
            tables,
        }
    }

    #[cfg(not(feature = "query-cache"))]
    {
        let _ = state;
        CacheReport {
            eligible: false,
            reason: "feature_not_compiled".to_string(),
            tables,
        }
    }
}

/// Synthesize an `EXPLAIN (HELIOS)` report for a gateway (`[mcp]` `explain_route`
/// or standalone `AdminServer` fallback when no daemon `ServerState` is attached).
pub fn explain_for_gateway(
    sql: &str,
    backend_node: &str,
    tenant: Option<&GatewayTenant>,
    policy: &GatewayPolicy,
    cache_enabled: bool,
    trust_read_effects: bool,
    redact_sql: bool,
) -> ExplainHeliosReport {
    let classification = classify_statement(sql);
    let rewritten = policy.rewrite(sql);
    let (filtered, tenant_enabled, tenant_mode) = match tenant {
        Some(t) => match policy.tenant_sql(&rewritten, Some(t)) {
            Ok(f) => {
                let changed = f.as_ref() != rewritten.as_ref();
                (
                    f.into_owned(),
                    true,
                    if changed { "row" } else { "configured" },
                )
            }
            Err(_) => (rewritten.into_owned(), true, "row"),
        },
        None => (rewritten.into_owned(), false, "none"),
    };

    let mut tables: Vec<String> =
        crate::sql_relations::table_names(&crate::sql_relations::RELATION_PATTERN, &filtered)
            .map(|t| t.trim().to_ascii_lowercase())
            .collect();
    tables.sort_unstable();
    tables.dedup();

    let route_reason = if classification.kind != "read" {
        "primary_write"
    } else {
        "standby_read"
    };

    let rate_limit_cost = u64::from(policy.estimate_sql_cost(&filtered));

    let cache = if !cache_enabled {
        CacheReport {
            eligible: false,
            reason: "cache_disabled".to_string(),
            tables,
        }
    } else if classification.kind != "read" {
        CacheReport {
            eligible: false,
            reason: "not_plain_read".to_string(),
            tables,
        }
    } else {
        #[cfg(feature = "query-cache")]
        {
            let rules = crate::gateway_cache::CacheRules::new(
                Arc::new(crate::sql_text::VolatileScan::new(
                    std::iter::empty::<&str>(),
                )),
                None,
                trust_read_effects,
            );
            match rules.verdict(&filtered) {
                Ok(()) => CacheReport {
                    eligible: true,
                    reason: "ok".to_string(),
                    tables,
                },
                Err(why) => CacheReport {
                    eligible: false,
                    reason: why.as_str().to_string(),
                    tables,
                },
            }
        }
        #[cfg(not(feature = "query-cache"))]
        {
            let _ = trust_read_effects;
            CacheReport {
                eligible: false,
                reason: "feature_not_compiled".to_string(),
                tables,
            }
        }
    };

    let sql_preview = if redact_sql {
        Some("<redacted>".to_string())
    } else {
        Some(filtered)
    };

    ExplainHeliosReport {
        classification,
        target_node: (!backend_node.is_empty()).then(|| backend_node.to_string()),
        route_reason,
        rate_limit_cost,
        tenant_isolation: TenantIsolationReport {
            enabled: tenant_enabled,
            mode: tenant_mode,
            tenant: tenant.map(|t| t.0.clone()),
            sql_preview,
            redacted: redact_sql,
        },
        cache,
        sharding: None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parser_matches_only_explain_helios_and_leaves_standard_pg_explain_untouched() {
        // Standard PG EXPLAIN variants MUST return None!
        for pg_explain in [
            "EXPLAIN SELECT * FROM orders",
            "EXPLAIN ANALYZE SELECT * FROM orders",
            "EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) SELECT * FROM orders",
            "EXPLAIN (FORMAT JSON) SELECT 1",
            "SELECT * FROM helios_orders",
        ] {
            assert!(
                parse_explain_helios(pg_explain).is_none(),
                "must NOT intercept standard PG EXPLAIN: {pg_explain}"
            );
        }

        // EXPLAIN (HELIOS) variants
        let (fmt, sql) =
            parse_explain_helios("explain (helios) SELECT id FROM orders WHERE id = 1;").unwrap();
        assert_eq!(fmt, ExplainFormat::Text);
        assert_eq!(sql, "SELECT id FROM orders WHERE id = 1");

        let (fmt_json, sql_json) = parse_explain_helios(
            "/* comment */ EXPLAIN ( HELIOS , FORMAT JSON ) SELECT * FROM items ORDER BY emb <-> '[1,2,3]'",
        )
        .unwrap();
        assert_eq!(fmt_json, ExplainFormat::Json);
        assert_eq!(sql_json, "SELECT * FROM items ORDER BY emb <-> '[1,2,3]'");

        // Leading helios routing hint before EXPLAIN (HELIOS) is preserved on inner SQL
        let (_, hinted) =
            parse_explain_helios("/*helios:route=vector*/ EXPLAIN (HELIOS) SELECT * FROM docs")
                .unwrap();
        assert!(hinted.contains("/*helios:route=vector*/"));
        assert!(hinted.contains("SELECT * FROM docs"));
    }
}
