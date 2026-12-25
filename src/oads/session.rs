//! Per-session OADS state, protocol context, and `oads.*` GUC handlers.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU16, AtomicU64, Ordering};
use std::sync::Arc;

use dashmap::DashMap;
use parking_lot::RwLock;

use crate::oads::wire::{OadsRefusal, OadsSyntheticResult};
use crate::oads::OadsQueryExecutionState;

/// Protocol surface on which an OADS hook invocation arrived.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OadsProtocol {
    PgSimple,
    PgExtended,
    HttpSql,
    Mcp,
}

impl OadsProtocol {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::PgSimple => "pg_simple",
            Self::PgExtended => "pg_extended",
            Self::HttpSql => "http_sql",
            Self::Mcp => "mcp",
        }
    }
}

/// Shared per-session state retained across queries on a PG session or keyed HTTP/MCP session.
pub struct OadsSessionState {
    pub session_id: String,
    pub user: RwLock<String>,
    pub database: RwLock<String>,
    pub client_ip: String,
    pub taint_mask: AtomicU16,
    pub active_proposal: RwLock<Option<String>>,
    pub pending_branch: RwLock<Option<String>>,
    pub schema_version: RwLock<Option<String>>,
    pub lease_id: RwLock<Option<String>>,
    pub lease_expires_at_unix: AtomicU64,
    pub traceparent: RwLock<Option<String>>,
    pub actor_role: RwLock<Option<String>>,
    pub model_id: RwLock<Option<String>>,
    pub current_sql: RwLock<Option<String>>,
    pub current_tables: RwLock<Vec<String>>,
    pub current_stmt_name: RwLock<Option<String>>,
    pub prepared_columns: RwLock<HashMap<String, Vec<crate::oads::wire::OadsColumnMeta>>>,
    pub last_columns: RwLock<Vec<crate::oads::wire::OadsColumnMeta>>,
    pub attributes: RwLock<HashMap<String, String>>,
    pub pending_headers: RwLock<Vec<(String, String)>>,
    pub active_exec: RwLock<Option<OadsQueryExecutionState>>,
}

impl OadsSessionState {
    /// Create a fresh session state with the given session identifier and client IP.
    pub fn new(session_id: impl Into<String>, client_ip: impl Into<String>) -> Self {
        Self {
            session_id: session_id.into(),
            user: RwLock::new(String::new()),
            database: RwLock::new(String::new()),
            client_ip: client_ip.into(),
            taint_mask: AtomicU16::new(0),
            active_proposal: RwLock::new(None),
            pending_branch: RwLock::new(None),
            schema_version: RwLock::new(None),
            lease_id: RwLock::new(None),
            lease_expires_at_unix: AtomicU64::new(0),
            traceparent: RwLock::new(None),
            actor_role: RwLock::new(None),
            model_id: RwLock::new(None),
            current_sql: RwLock::new(None),
            current_tables: RwLock::new(Vec::new()),
            current_stmt_name: RwLock::new(None),
            prepared_columns: RwLock::new(HashMap::new()),
            last_columns: RwLock::new(Vec::new()),
            attributes: RwLock::new(HashMap::new()),
            pending_headers: RwLock::new(Vec::new()),
            active_exec: RwLock::new(None),
        }
    }

    /// Snapshot an [`OadsRequestContext`] bound to this session state.
    pub fn request_context(
        self: &Arc<Self>,
        protocol: OadsProtocol,
        inbound_headers: HashMap<String, String>,
    ) -> OadsRequestContext {
        let user = self.user.read().clone();
        let database = self.database.read().clone();
        OadsRequestContext {
            session_id: self.session_id.clone(),
            protocol,
            user,
            database,
            client_ip: self.client_ip.clone(),
            session: Arc::clone(self),
            inbound_headers,
        }
    }

    /// Append a response header to be emitted at the end of the current HTTP/MCP turn.
    pub fn push_header(&self, key: impl Into<String>, value: impl Into<String>) {
        self.pending_headers
            .write()
            .push((key.into(), value.into()));
    }

    /// Drain all queued HTTP/MCP response headers.
    pub fn drain_headers(&self) -> Vec<(String, String)> {
        std::mem::take(&mut *self.pending_headers.write())
    }

    /// Atomically take any pending `RouteBranch` target set by a pre-query hook.
    pub fn take_pending_branch(&self) -> Option<String> {
        self.pending_branch.write().take()
    }

    /// Record the statement and referenced tables currently in flight for outbound row hooks.
    pub fn set_current_statement(&self, sql: String, tables: Vec<String>) {
        *self.current_sql.write() = Some(sql);
        *self.current_tables.write() = tables;
    }

    /// Clear in-flight statement state after response completion.
    pub fn clear_current_statement(&self) {
        *self.current_sql.write() = None;
        self.current_tables.write().clear();
        *self.current_stmt_name.write() = None;
    }

    /// Monotonically join bits into this session's taint watermark.
    pub fn join_taint_mask(&self, mask: u16) -> u16 {
        let prev = self.taint_mask.fetch_or(mask, Ordering::AcqRel);
        prev | mask
    }

    /// Apply startup-negotiated attributes onto this session.
    pub fn apply_startup_attributes(&self, attrs: OadsSessionAttributes) {
        if let Some(u) = attrs.user {
            *self.user.write() = u;
        }
        if let Some(db) = attrs.database {
            *self.database.write() = db;
        }
        if attrs.initial_taint_mask != 0 {
            self.join_taint_mask(attrs.initial_taint_mask);
        }
        if let Some(sv) = attrs.schema_version {
            *self.schema_version.write() = Some(sv);
        }
        if let Some(lid) = attrs.lease_id {
            *self.lease_id.write() = Some(lid);
        }
        if attrs.lease_expires_at_unix > 0 {
            self.lease_expires_at_unix
                .store(attrs.lease_expires_at_unix, Ordering::Release);
        }
        if let Some(tp) = attrs.traceparent {
            *self.traceparent.write() = Some(tp);
        }
        if let Some(role) = attrs.actor_role {
            *self.actor_role.write() = Some(role);
        }
        if let Some(model) = attrs.model_id {
            *self.model_id.write() = Some(model);
        }
        if !attrs.attributes.is_empty() {
            self.attributes.write().extend(attrs.attributes);
        }
    }
}

/// Attributes populated by [`crate::oads::OadsAuthLeaseHook::on_startup`].
#[derive(Debug, Clone, Default)]
pub struct OadsSessionAttributes {
    pub user: Option<String>,
    pub database: Option<String>,
    pub initial_taint_mask: u16,
    pub schema_version: Option<String>,
    pub lease_id: Option<String>,
    pub lease_expires_at_unix: u64,
    pub traceparent: Option<String>,
    pub actor_role: Option<String>,
    pub model_id: Option<String>,
    pub attributes: HashMap<String, String>,
}

/// Unified request context passed to all OADS hooks across PG wire, HTTP `/sql`, and MCP.
#[derive(Clone)]
pub struct OadsRequestContext {
    pub session_id: String,
    pub protocol: OadsProtocol,
    pub user: String,
    pub database: String,
    pub client_ip: String,
    pub session: Arc<OadsSessionState>,
    pub inbound_headers: HashMap<String, String>,
}

impl OadsRequestContext {
    /// Look up an inbound HTTP/MCP header case-insensitively.
    pub fn header(&self, name: &str) -> Option<&str> {
        self.inbound_headers
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(name))
            .map(|(_, v)| v.as_str())
    }
}

/// Startup context extracted from a PostgreSQL `StartupMessage` (`oads.*` params).
#[derive(Debug, Clone)]
pub struct OadsStartupContext {
    pub session_id: String,
    pub user: String,
    pub database: String,
    pub client_ip: String,
    pub oads_params: HashMap<String, String>,
}

/// Bounded session store enabling stateful multi-request HTTP `/sql` and MCP sessions.
pub struct OadsSessionStore {
    map: DashMap<String, Arc<OadsSessionState>>,
    max_entries: usize,
}

impl Default for OadsSessionStore {
    fn default() -> Self {
        Self::new(4096)
    }
}

impl OadsSessionStore {
    /// Create a session store bounded to `max_entries` entries.
    pub fn new(max_entries: usize) -> Self {
        Self {
            map: DashMap::new(),
            max_entries: max_entries.max(16),
        }
    }

    /// Return an existing session state for `session_id` or initialize a new one.
    pub fn get_or_create(
        &self,
        session_id: &str,
        user: &str,
        database: &str,
        client_ip: &str,
    ) -> Arc<OadsSessionState> {
        if let Some(existing) = self.map.get(session_id) {
            return Arc::clone(existing.value());
        }
        if self.map.len() >= self.max_entries {
            if let Some(first_key) = self.map.iter().next().map(|e| e.key().clone()) {
                self.map.remove(&first_key);
            }
        }
        let entry = self.map.entry(session_id.to_string()).or_insert_with(|| {
            let s = OadsSessionState::new(session_id, client_ip);
            *s.user.write() = user.to_string();
            *s.database.write() = database.to_string();
            Arc::new(s)
        });
        Arc::clone(entry.value())
    }
}

/// Outcome of handling a `SET oads.<key> = ...` or `SHOW oads.<key>` command locally.
pub enum OadsGucOutcome {
    Reply(OadsSyntheticResult),
    Refuse(OadsRefusal),
}

/// Intercept `SHOW oads.<key>` and `SET [SESSION|LOCAL] oads.<key> = '<val>'` commands.
pub fn maybe_handle_oads_guc(sql: &str, session: &OadsSessionState) -> Option<OadsGucOutcome> {
    let trimmed = crate::protocol::skip_leading_comments(sql)
        .trim()
        .trim_end_matches(|c: char| c == ';' || c.is_ascii_whitespace());
    if trimmed.len() < 8 {
        return None;
    }

    if crate::protocol::starts_with_ci(trimmed, "SHOW")
        && trimmed[4..].starts_with(|c: char| c.is_ascii_whitespace())
    {
        let key = trimmed[4..].trim().to_ascii_lowercase();
        let value = match key.as_str() {
            "oads.schema_version" => session.schema_version.read().clone().unwrap_or_default(),
            "oads.traceparent" => session.traceparent.read().clone().unwrap_or_default(),
            "oads.trust_envelope" => {
                let mask = session.taint_mask.load(Ordering::Acquire);
                format!("mask=0x{mask:04x}")
            }
            "oads.active_proposal" => session.active_proposal.read().clone().unwrap_or_default(),
            "oads.session_id" => session.session_id.clone(),
            "oads.lease_id" => session.lease_id.read().clone().unwrap_or_default(),
            _ => return None,
        };
        return Some(OadsGucOutcome::Reply(OadsSyntheticResult::single_text(
            key, value, "SHOW",
        )));
    }

    if crate::protocol::starts_with_ci(trimmed, "SET")
        && trimmed[3..].starts_with(|c: char| c.is_ascii_whitespace())
    {
        let mut rest = trimmed[3..].trim_start();
        for scope in ["SESSION", "LOCAL"] {
            if crate::protocol::starts_with_ci(rest, scope)
                && rest[scope.len()..].starts_with(|c: char| c.is_ascii_whitespace())
            {
                rest = rest[scope.len()..].trim_start();
                break;
            }
        }
        let (raw_key, raw_val) = if let Some((k, v)) = rest.split_once('=') {
            (k.trim(), v.trim())
        } else {
            let upper = rest.to_ascii_uppercase();
            let idx = upper.find(" TO ")?;
            (rest[..idx].trim(), rest[idx + 4..].trim())
        };
        let key = raw_key.to_ascii_lowercase();
        if !key.starts_with("oads.") {
            return None;
        }
        let val = raw_val
            .strip_prefix('\'')
            .and_then(|s| s.strip_suffix('\''))
            .unwrap_or(raw_val)
            .to_string();
        match key.as_str() {
            "oads.schema_version" => {
                *session.schema_version.write() = (!val.is_empty()).then_some(val);
            }
            "oads.traceparent" => {
                *session.traceparent.write() = (!val.is_empty()).then_some(val);
            }
            "oads.active_proposal" => {
                *session.active_proposal.write() = (!val.is_empty()).then_some(val);
            }
            "oads.actor_role" => {
                *session.actor_role.write() = (!val.is_empty()).then_some(val);
            }
            "oads.model_id" => {
                *session.model_id.write() = (!val.is_empty()).then_some(val);
            }
            "oads.trust_envelope" => {
                return Some(OadsGucOutcome::Refuse(OadsRefusal::new(
                    "TT001",
                    "oads.trust_envelope is read-only and cannot be lowered by the client",
                    403,
                )));
            }
            other => {
                return Some(OadsGucOutcome::Refuse(OadsRefusal::new(
                    "42704",
                    format!("unrecognized OADS parameter \"{other}\""),
                    400,
                )));
            }
        }
        return Some(OadsGucOutcome::Reply(OadsSyntheticResult::command("SET")));
    }

    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn multibyte_guc_statements_are_read_like_ascii_ones() {
        let session = OadsSessionState::new("s", "127.0.0.1");
        let kind = |sql: &str| {
            maybe_handle_oads_guc(sql, &session).map(|o| matches!(o, OadsGucOutcome::Reply(_)))
        };
        for base in [
            "SHOW oads.session_id",
            "SET oads.model_id TO 'm'",
            "SET SESSION oads.model_id = 'm'",
        ] {
            assert_eq!(kind(base), Some(true), "{base}");
            for (text, twin) in crate::protocol::multibyte_twins(base) {
                assert_eq!(kind(&text), kind(&twin), "{text}");
            }
        }
    }
}
