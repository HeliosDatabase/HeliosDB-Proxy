//! Session Migrate - TR (Transaction Replay)
//!
//! Saves and restores session state after failover.
//! Includes SET parameters, timezone, search_path, and custom variables.

use super::{NodeId, ProxyError, Result};
use crate::backend::BackendClient;
use parking_lot::RwLock;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};
use uuid::Uuid;

/// Quote a PostgreSQL identifier (table/column name). Same semantics as
/// `cursor_restore::quote_ident` — kept module-local to avoid a cross-
/// module coupling just for one helper.
fn quote_session_ident(name: &str) -> String {
    let mut out = String::with_capacity(name.len() + 2);
    out.push('"');
    for ch in name.chars() {
        if ch == '"' {
            out.push_str("\"\"");
        } else {
            out.push(ch);
        }
    }
    out.push('"');
    out
}

/// A prepared-statement name as SQL: bare when it is a plain lower-case
/// identifier (how PostgreSQL folds an unquoted `PREPARE` name), quoted
/// otherwise so the exact recorded name is recreated.
fn prepared_name_sql(name: &str) -> String {
    let mut chars = name.chars();
    let plain = matches!(chars.next(), Some(c) if c.is_ascii_lowercase() || c == '_')
        && chars.all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_' || c == '$');
    if plain {
        name.to_string()
    } else {
        quote_session_ident(name)
    }
}

/// Quote a value as a PostgreSQL string literal. A value containing a
/// backslash uses the `E'...'` form with backslashes doubled, so it reads
/// the same whatever `standard_conforming_strings` is.
fn quote_session_literal(value: &str) -> String {
    let escape = value.contains('\\');
    let mut out = String::with_capacity(value.len() + 3);
    if escape {
        out.push('E');
    }
    out.push('\'');
    for ch in value.chars() {
        match ch {
            '\'' => out.push_str("''"),
            '\\' if escape => out.push_str("\\\\"),
            _ => out.push(ch),
        }
    }
    out.push('\'');
    out
}

/// `SELECT pg_catalog.set_config(<name>, <value>, false)`: sets a session
/// parameter to exactly the recorded text, including list values such as
/// `search_path` and dotted custom names, with both quoted as literals.
fn set_config_statement(name: &str, value: &str) -> String {
    format!(
        "SELECT pg_catalog.set_config({}, {}, false)",
        quote_session_literal(name),
        quote_session_literal(value)
    )
}

/// The `CREATE TEMP TABLE IF NOT EXISTS` that recreates `table`'s schema
/// (empty) from its recorded columns. Column types and default
/// expressions are copied verbatim.
pub fn temp_table_restore_statement(table: &TempTableInfo) -> String {
    let mut stmt = String::with_capacity(64 + table.name.len());
    stmt.push_str("CREATE TEMP TABLE IF NOT EXISTS ");
    stmt.push_str(&quote_session_ident(&table.name));
    stmt.push_str(" (");
    for (i, col) in table.columns.iter().enumerate() {
        if i > 0 {
            stmt.push_str(", ");
        }
        stmt.push_str(&quote_session_ident(&col.name));
        stmt.push(' ');
        stmt.push_str(&col.data_type);
        if !col.nullable {
            stmt.push_str(" NOT NULL");
        }
        if let Some(default) = &col.default_expr {
            stmt.push_str(" DEFAULT ");
            stmt.push_str(default);
        }
    }
    stmt.push(')');
    stmt
}

/// Session state information
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct SessionState {
    /// Session ID
    pub session_id: Uuid,
    /// User name
    pub user: String,
    /// Database name
    pub database: String,
    /// Application name
    pub application_name: Option<String>,
    /// Client encoding
    pub client_encoding: String,
    /// Server encoding
    pub server_encoding: String,
    /// Timezone
    pub timezone: String,
    /// Search path
    pub search_path: Vec<String>,
    /// DateStyle
    pub datestyle: String,
    /// IntervalStyle
    pub intervalstyle: String,
    /// Custom SET parameters
    pub custom_parameters: HashMap<String, String>,
    /// Session-local temporary tables
    pub temp_tables: Vec<TempTableInfo>,
    /// Prepared statements
    pub prepared_statements: HashMap<String, PreparedStatementInfo>,
    /// Tracked session-level `SET` / `RESET` statements captured for replay
    /// on cross-proxy reconnect restore.
    #[serde(default)]
    pub guc_statements: Vec<String>,
    /// Session created timestamp
    pub created_at: chrono::DateTime<chrono::Utc>,
    /// Last activity timestamp
    pub last_activity: chrono::DateTime<chrono::Utc>,
    /// Original node
    pub original_node: NodeId,
}

/// Temporary table information
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct TempTableInfo {
    /// Table name
    pub name: String,
    /// Schema (usually pg_temp_N)
    pub schema: String,
    /// Column definitions
    pub columns: Vec<ColumnDef>,
    /// Has data that needs migration
    pub has_data: bool,
    /// Row count (if known)
    pub row_count: Option<u64>,
}

/// Column definition
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct ColumnDef {
    /// Column name
    pub name: String,
    /// Column type
    pub data_type: String,
    /// Is nullable
    pub nullable: bool,
    /// Default value expression
    pub default_expr: Option<String>,
}

/// Prepared statement information
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct PreparedStatementInfo {
    /// Statement name
    pub name: String,
    /// SQL query
    pub query: String,
    /// Parameter types
    pub param_types: Vec<String>,
    /// Created timestamp
    pub created_at: chrono::DateTime<chrono::Utc>,
}

impl SessionState {
    /// Create a new session state
    pub fn new(session_id: Uuid, user: String, database: String, node: NodeId) -> Self {
        Self {
            session_id,
            user,
            database,
            application_name: None,
            client_encoding: "UTF8".to_string(),
            server_encoding: "UTF8".to_string(),
            timezone: "UTC".to_string(),
            search_path: vec!["public".to_string()],
            datestyle: "ISO, MDY".to_string(),
            intervalstyle: "postgres".to_string(),
            custom_parameters: HashMap::new(),
            temp_tables: Vec::new(),
            prepared_statements: HashMap::new(),
            guc_statements: Vec::new(),
            created_at: chrono::Utc::now(),
            last_activity: chrono::Utc::now(),
            original_node: node,
        }
    }

    /// Set a custom parameter
    pub fn set_parameter(&mut self, name: String, value: String) {
        // Handle well-known parameters
        match name.to_lowercase().as_str() {
            "timezone" => self.timezone = value,
            "search_path" => {
                self.search_path = value.split(',').map(|s| s.trim().to_string()).collect()
            }
            "client_encoding" => self.client_encoding = value,
            "datestyle" => self.datestyle = value,
            "intervalstyle" => self.intervalstyle = value,
            "application_name" => self.application_name = Some(value),
            _ => {
                self.custom_parameters.insert(name, value);
            }
        }
        self.last_activity = chrono::Utc::now();
    }

    /// Get a parameter value
    pub fn get_parameter(&self, name: &str) -> Option<String> {
        match name.to_lowercase().as_str() {
            "timezone" => Some(self.timezone.clone()),
            "search_path" => Some(self.search_path.join(", ")),
            "client_encoding" => Some(self.client_encoding.clone()),
            "server_encoding" => Some(self.server_encoding.clone()),
            "datestyle" => Some(self.datestyle.clone()),
            "intervalstyle" => Some(self.intervalstyle.clone()),
            "application_name" => self.application_name.clone(),
            _ => self.custom_parameters.get(name).cloned(),
        }
    }

    /// Add a prepared statement
    pub fn add_prepared_statement(&mut self, info: PreparedStatementInfo) {
        self.prepared_statements.insert(info.name.clone(), info);
        self.last_activity = chrono::Utc::now();
    }

    /// Remove a prepared statement
    pub fn remove_prepared_statement(&mut self, name: &str) {
        self.prepared_statements.remove(name);
    }

    /// Add a temp table
    pub fn add_temp_table(&mut self, info: TempTableInfo) {
        self.temp_tables.push(info);
        self.last_activity = chrono::Utc::now();
    }

    /// The statements that restore this session's parameters: one
    /// `SELECT pg_catalog.set_config(name, value, false)` per parameter
    /// (timezone, search_path, client_encoding, datestyle, intervalstyle,
    /// application_name when set, then the custom ones).
    pub fn parameter_restore_statements(&self) -> Vec<String> {
        let mut statements = vec![
            set_config_statement("timezone", &self.timezone),
            set_config_statement("search_path", &self.search_path.join(", ")),
            set_config_statement("client_encoding", &self.client_encoding),
            set_config_statement("datestyle", &self.datestyle),
            set_config_statement("intervalstyle", &self.intervalstyle),
        ];
        if let Some(ref app_name) = self.application_name {
            statements.push(set_config_statement("application_name", app_name));
        }
        for (name, value) in &self.custom_parameters {
            statements.push(set_config_statement(name, value));
        }
        statements
    }

    /// The `PREPARE` statements that recreate this session's prepared
    /// statements.
    pub fn prepared_restore_statements(&self) -> Vec<String> {
        self.prepared_statements
            .values()
            .map(|prep| {
                if prep.param_types.is_empty() {
                    format!(
                        "PREPARE {} AS {}",
                        prepared_name_sql(&prep.name),
                        prep.query
                    )
                } else {
                    format!(
                        "PREPARE {} ({}) AS {}",
                        prepared_name_sql(&prep.name),
                        prep.param_types.join(", "),
                        prep.query
                    )
                }
            })
            .collect()
    }

    /// Parameter then prepared-statement restore statements, in the order
    /// [`SessionMigrate::migrate_session`] runs them.
    pub fn generate_restore_statements(&self) -> Vec<String> {
        let mut statements = self.parameter_restore_statements();
        statements.extend(self.prepared_restore_statements());
        statements
    }
}

/// Session migration result
#[derive(Debug, Clone)]
pub struct SessionMigrateResult {
    /// Session ID
    pub session_id: Uuid,
    /// Every restore statement succeeded on the target connection
    pub success: bool,
    /// Target node
    pub target_node: NodeId,
    /// Session parameters restored
    pub parameters_restored: usize,
    /// Prepared statements restored
    pub prepared_statements_restored: usize,
    /// Temp tables recreated (schema only)
    pub temp_tables_migrated: usize,
    /// Temp tables not recreated because the migration failed first
    pub temp_tables_failed: usize,
    /// Migration time (ms)
    pub duration_ms: u64,
    /// Error (if failed)
    pub error: Option<String>,
}

/// Signed session record exchanged between `[fleet]` peers alongside a
/// [`crate::lsn::ResumeToken`]. Nothing is restored from it.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct SessionHandoffBundle {
    /// The session. The daemon fills in its id, user, database and node only.
    pub state: SessionState,
    /// Encoded `helios.resume_token` (`ht1.<payload>[.<hmac>]`) binding the handoff
    /// to a minimum causal LSN and issue timestamp.
    pub resume_token: String,
}

impl SessionHandoffBundle {
    /// Build a handoff bundle signed with `secret` (when configured).
    pub fn seal(state: SessionState, min_lsn: u64, secret: Option<&str>) -> Self {
        let resume_token = crate::lsn::ResumeToken::new(min_lsn, state.database.clone())
            .with_session_id(state.session_id)
            .encode(secret);
        Self {
            state,
            resume_token,
        }
    }

    /// Verify the embedded [`crate::lsn::ResumeToken`] signature and TTL window,
    /// returning the session state and verified minimum causal LSN.
    pub fn open(&self, secret: Option<&str>, max_age_secs: u64) -> Result<(SessionState, u64)> {
        let token = crate::lsn::ResumeToken::decode_and_verify(&self.resume_token, secret)
            .map_err(|e| {
                ProxyError::SessionMigration(format!("invalid handoff resume token: {e}"))
            })?;
        let now_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as u64;
        let max_age_ms = max_age_secs.saturating_mul(1000);
        if max_age_secs > 0
            && token.issued_ms > 0
            && now_ms.saturating_sub(token.issued_ms) > max_age_ms
        {
            return Err(ProxyError::SessionMigration(format!(
                "handoff resume token expired (age > {}s)",
                max_age_secs
            )));
        }
        if !token.db.is_empty() && token.db != self.state.database {
            return Err(ProxyError::SessionMigration(format!(
                "handoff resume token database {:?} does not match session database {:?}",
                token.db, self.state.database
            )));
        }
        Ok((self.state.clone(), token.min_lsn))
    }
}

/// Sessions other proxies handed over, each with expiry instant and verified `min_lsn`.
#[derive(Default)]
struct ReceivedSessions {
    sessions: HashMap<Uuid, (Instant, SessionState, u64)>,
    /// When expired sessions were last looked for.
    purged: Option<Instant>,
}

impl ReceivedSessions {
    /// Drop the sessions whose time is over. Looks through them at most once
    /// a second, however many sessions arrive.
    fn purge(&mut self) {
        let now = Instant::now();
        if self
            .purged
            .is_none_or(|at| now.duration_since(at) >= Duration::from_secs(1))
        {
            self.sessions.retain(|_, (until, _, _)| *until > now);
            self.purged = Some(now);
        }
    }
}

/// Session Migrate Manager
pub struct SessionMigrate {
    /// Saved session states
    sessions: Arc<RwLock<HashMap<Uuid, SessionState>>>,
    /// Sessions received from peers, apart from this proxy's own: they are
    /// not handed on, and they expire.
    received: RwLock<ReceivedSessions>,
    /// Whether session migration is enabled
    enabled: bool,
    /// Migrate temp tables (expensive)
    migrate_temp_tables: bool,
    /// Maximum sessions to track
    max_sessions: usize,
}

impl SessionMigrate {
    /// Create a new session migrate manager
    pub fn new() -> Self {
        Self {
            sessions: Arc::new(RwLock::new(HashMap::new())),
            received: RwLock::default(),
            enabled: true,
            migrate_temp_tables: false, // Disabled by default (expensive)
            max_sessions: 10000,
        }
    }

    /// Configure max sessions
    pub fn with_max_sessions(mut self, max: usize) -> Self {
        self.max_sessions = max;
        self
    }

    /// Enable/disable temp table migration
    pub fn with_temp_table_migration(mut self, enabled: bool) -> Self {
        self.migrate_temp_tables = enabled;
        self
    }

    /// Enable or disable session migration
    pub fn set_enabled(&mut self, enabled: bool) {
        self.enabled = enabled;
    }

    /// Whether session migration is enabled.
    pub fn is_enabled(&self) -> bool {
        self.enabled
    }

    /// Export this proxy's own tracked sessions as signed
    /// [`SessionHandoffBundle`]s for cross-proxy handoff over `[fleet]`.
    pub async fn export_all_bundles(
        &self,
        min_lsn: u64,
        secret: Option<&str>,
    ) -> Vec<SessionHandoffBundle> {
        if !self.enabled {
            return Vec::new();
        }
        self.sessions
            .read()
            .values()
            .cloned()
            .map(|state| SessionHandoffBundle::seal(state, min_lsn, secret))
            .collect()
    }

    /// Keep a verified session snapshot from a peer proxy for `keep`. At most
    /// `max_sessions` are kept, not counting this proxy's own sessions. The
    /// same session again replaces the snapshot, not the time it is kept.
    pub async fn import_session(&self, state: SessionState, keep: Duration) -> Result<()> {
        self.import_session_with_lsn(state, 0, keep).await
    }

    /// Keep a verified session snapshot and its minimum causal LSN from a peer
    /// proxy for `keep`.
    pub async fn import_session_with_lsn(
        &self,
        state: SessionState,
        min_lsn: u64,
        keep: Duration,
    ) -> Result<()> {
        if !self.enabled {
            return Err(ProxyError::SessionMigration(
                "session migration is disabled".to_string(),
            ));
        }
        self.check_temp_tables(&state)?;
        let mut received = self.received.write();
        received.purge();
        if let Some((_, known, known_lsn)) = received.sessions.get_mut(&state.session_id) {
            *known = state;
            *known_lsn = (*known_lsn).max(min_lsn);
            return Ok(());
        }
        if received.sessions.len() >= self.max_sessions {
            return Err(ProxyError::SessionMigration(format!(
                "Maximum sessions ({}) exceeded",
                self.max_sessions
            )));
        }
        // A lifetime past what the clock can hold is a century.
        let now = Instant::now();
        let until = now
            .checked_add(keep)
            .unwrap_or_else(|| now + Duration::from_secs(100 * 365 * 86_400));
        received
            .sessions
            .insert(state.session_id, (until, state, min_lsn));
        Ok(())
    }

    /// The session `session_id` a peer handed over, while it is kept.
    pub async fn received_session(&self, session_id: &Uuid) -> Option<SessionState> {
        let received = self.received.read();
        let (until, state, _) = received.sessions.get(session_id)?;
        (*until > Instant::now()).then(|| state.clone())
    }

    /// Claim and remove a peer-migrated session once post-auth `(user, database)`
    /// match the stored snapshot. A mismatch returns `None` without evicting
    /// the legitimate owner's entry.
    pub fn take_received_session(
        &self,
        session_id: &Uuid,
        user: &str,
        database: &str,
    ) -> Option<(SessionState, u64)> {
        let mut received = self.received.write();
        received.purge();
        let now = Instant::now();
        let matches = match received.sessions.get(session_id) {
            Some((until, state, _)) if *until > now => {
                state.user == user && state.database == database
            }
            Some(_) => {
                received.sessions.remove(session_id);
                return None;
            }
            None => return None,
        };
        if !matches {
            return None;
        }
        received
            .sessions
            .remove(session_id)
            .map(|(_, state, min_lsn)| (state, min_lsn))
    }

    /// Drop the sessions from peers whose time is over (called periodically).
    pub fn purge_received(&self) {
        self.received.write().purge();
    }

    /// Current number of session records: those of this proxy, and those
    /// received from peers that are still kept.
    pub fn tracked_sessions_approx(&self) -> usize {
        let now = Instant::now();
        let received = self.received.read();
        let kept = received
            .sessions
            .values()
            .filter(|(until, _, _)| *until > now);
        self.sessions.read().len() + kept.count()
    }

    /// Register a new session
    pub async fn register_session(&self, state: SessionState) -> Result<()> {
        if !self.enabled {
            return Ok(());
        }

        let session_id = state.session_id;

        // Check limit
        {
            let sessions = self.sessions.read();
            if sessions.len() >= self.max_sessions && !sessions.contains_key(&session_id) {
                return Err(ProxyError::SessionMigration(format!(
                    "Maximum sessions ({}) exceeded",
                    self.max_sessions
                )));
            }
        }

        self.sessions.write().insert(session_id, state);
        tracing::debug!("Registered session {:?}", session_id);

        Ok(())
    }

    /// Update session parameter
    pub async fn set_parameter(&self, session_id: Uuid, name: String, value: String) -> Result<()> {
        if !self.enabled {
            return Ok(());
        }

        let mut sessions = self.sessions.write();
        let session = sessions.get_mut(&session_id).ok_or_else(|| {
            ProxyError::SessionMigration(format!("Session {:?} not found", session_id))
        })?;

        session.set_parameter(name, value);
        Ok(())
    }

    /// Add prepared statement to session
    pub async fn add_prepared_statement(
        &self,
        session_id: Uuid,
        info: PreparedStatementInfo,
    ) -> Result<()> {
        if !self.enabled {
            return Ok(());
        }

        let mut sessions = self.sessions.write();
        let session = sessions.get_mut(&session_id).ok_or_else(|| {
            ProxyError::SessionMigration(format!("Session {:?} not found", session_id))
        })?;

        session.add_prepared_statement(info);
        Ok(())
    }

    /// Remove prepared statement from session
    pub async fn remove_prepared_statement(&self, session_id: Uuid, name: &str) -> Result<()> {
        if !self.enabled {
            return Ok(());
        }

        let mut sessions = self.sessions.write();
        if let Some(session) = sessions.get_mut(&session_id) {
            session.remove_prepared_statement(name);
        }
        Ok(())
    }

    /// Add temp table to session
    pub async fn add_temp_table(&self, session_id: Uuid, info: TempTableInfo) -> Result<()> {
        if !self.enabled {
            return Ok(());
        }

        let mut sessions = self.sessions.write();
        let session = sessions.get_mut(&session_id).ok_or_else(|| {
            ProxyError::SessionMigration(format!("Session {:?} not found", session_id))
        })?;

        session.add_temp_table(info);
        Ok(())
    }

    /// Get session state
    pub async fn get_session(&self, session_id: &Uuid) -> Option<SessionState> {
        self.sessions.read().get(session_id).cloned()
    }

    /// Close session
    pub async fn close_session(&self, session_id: &Uuid) {
        self.forget_session(session_id);
    }

    /// [`Self::close_session`] from code that cannot wait, such as a `Drop`.
    pub(crate) fn forget_session(&self, session_id: &Uuid) {
        self.sessions.write().remove(session_id);
        tracing::debug!("Closed session {:?}", session_id);
    }

    /// Restore the saved session `session_id` on `client`, the connection
    /// the session continues on at `target_node` after a failover: its
    /// parameters ([`SessionState::parameter_restore_statements`]), its
    /// prepared statements, then (with temp-table migration enabled) the
    /// schema of each temp table ([`temp_table_restore_statement`]), run
    /// in that order. Session state lives on a connection, so it is
    /// restored on the caller's connection, never on one of its own.
    ///
    /// `Err`, before anything is sent, when migration is disabled, the
    /// session is unknown, or its temp tables cannot be carried over:
    /// temp-table migration is disabled, or a table holds rows (they died
    /// with the failed node and are not recreated). A statement the
    /// backend refuses stops the migration and is reported in the result
    /// (`success: false`, `error`); `client` then holds a partial session
    /// and must be discarded, and the session keeps its original node.
    pub async fn migrate_session(
        &self,
        session_id: Uuid,
        target_node: NodeId,
        client: &mut BackendClient,
    ) -> Result<SessionMigrateResult> {
        let start = std::time::Instant::now();

        if !self.enabled {
            return Err(ProxyError::SessionMigration(
                "session migration is disabled".to_string(),
            ));
        }
        let session = self.get_session(&session_id).await.ok_or_else(|| {
            ProxyError::SessionMigration(format!("Session {:?} not found", session_id))
        })?;
        self.check_temp_tables(&session)?;

        let parameters = session.parameter_restore_statements();
        let prepared = session.prepared_restore_statements();
        let temp_tables: Vec<String> = if self.migrate_temp_tables {
            session
                .temp_tables
                .iter()
                .map(temp_table_restore_statement)
                .collect()
        } else {
            Vec::new()
        };

        let mut counts = [0usize; 3];
        let mut failure = None;
        'restore: for (kind, statements) in [&parameters, &prepared, &temp_tables]
            .into_iter()
            .enumerate()
        {
            for stmt in statements {
                if let Err(e) = client.execute(stmt).await {
                    failure = Some(format!("{}: {}", stmt, e));
                    break 'restore;
                }
                counts[kind] += 1;
            }
        }
        let [parameters_restored, prepared_statements_restored, temp_tables_migrated] = counts;
        let duration_ms = start.elapsed().as_millis() as u64;

        if let Some(error) = failure {
            tracing::error!(
                "Failed to migrate session {:?} to node {:?}: {}",
                session_id,
                target_node,
                error
            );
            return Ok(SessionMigrateResult {
                session_id,
                success: false,
                target_node,
                parameters_restored,
                prepared_statements_restored,
                temp_tables_migrated,
                temp_tables_failed: temp_tables.len() - temp_tables_migrated,
                duration_ms,
                error: Some(error),
            });
        }

        {
            let mut sessions = self.sessions.write();
            if let Some(s) = sessions.get_mut(&session_id) {
                s.original_node = target_node;
                s.last_activity = chrono::Utc::now();
            }
        }

        tracing::info!(
            "Migrated session {:?} to node {:?}: {} params, {} prepared, {} temp tables, {}ms",
            session_id,
            target_node,
            parameters_restored,
            prepared_statements_restored,
            temp_tables_migrated,
            duration_ms
        );

        Ok(SessionMigrateResult {
            session_id,
            success: true,
            target_node,
            parameters_restored,
            prepared_statements_restored,
            temp_tables_migrated,
            temp_tables_failed: 0,
            duration_ms,
            error: None,
        })
    }

    /// Refuse a migration that would silently lose temp tables: with
    /// temp-table migration disabled any temp table is lost, and a table
    /// holding rows cannot be recreated faithfully (only its schema can;
    /// the rows lived on the failed node — journal writes into it and use
    /// failover replay instead).
    fn check_temp_tables(&self, session: &SessionState) -> Result<()> {
        let names = |tables: Vec<&TempTableInfo>| {
            tables
                .iter()
                .map(|t| t.name.as_str())
                .collect::<Vec<_>>()
                .join(", ")
        };
        if !self.migrate_temp_tables && !session.temp_tables.is_empty() {
            return Err(ProxyError::SessionMigration(format!(
                "session {:?} has temp tables ({}) and temp-table migration is disabled",
                session.session_id,
                names(session.temp_tables.iter().collect())
            )));
        }
        let with_rows: Vec<&TempTableInfo> =
            session.temp_tables.iter().filter(|t| t.has_data).collect();
        if !with_rows.is_empty() {
            return Err(ProxyError::SessionMigration(format!(
                "session {:?} temp tables ({}) hold rows that cannot be migrated from the \
                 failed node; only their schema could be recreated",
                session.session_id,
                names(with_rows)
            )));
        }
        Ok(())
    }

    /// Get statistics
    pub async fn stats(&self) -> SessionMigrateStats {
        let sessions = self.sessions.read();

        let total_prepared: usize = sessions.values().map(|s| s.prepared_statements.len()).sum();

        let total_temp_tables: usize = sessions.values().map(|s| s.temp_tables.len()).sum();

        SessionMigrateStats {
            active_sessions: sessions.len(),
            total_prepared_statements: total_prepared,
            total_temp_tables,
            enabled: self.enabled,
            temp_table_migration_enabled: self.migrate_temp_tables,
        }
    }
}

impl Default for SessionMigrate {
    fn default() -> Self {
        Self::new()
    }
}

/// Session migrate statistics
#[derive(Debug, Clone)]
pub struct SessionMigrateStats {
    /// Active sessions tracked
    pub active_sessions: usize,
    /// Total prepared statements across sessions
    pub total_prepared_statements: usize,
    /// Total temp tables across sessions
    pub total_temp_tables: usize,
    /// Whether session migration is enabled
    pub enabled: bool,
    /// Whether temp table migration is enabled
    pub temp_table_migration_enabled: bool,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_session_state_new() {
        let session_id = Uuid::new_v4();
        let node_id = NodeId::new();
        let state = SessionState::new(session_id, "user".to_string(), "db".to_string(), node_id);

        assert_eq!(state.user, "user");
        assert_eq!(state.database, "db");
        assert_eq!(state.timezone, "UTC");
        assert_eq!(state.search_path, vec!["public"]);
    }

    #[test]
    fn test_set_get_parameter() {
        let mut state = SessionState::new(
            Uuid::new_v4(),
            "user".to_string(),
            "db".to_string(),
            NodeId::new(),
        );

        state.set_parameter("timezone".to_string(), "America/New_York".to_string());
        assert_eq!(
            state.get_parameter("timezone"),
            Some("America/New_York".to_string())
        );

        state.set_parameter("custom_param".to_string(), "custom_value".to_string());
        assert_eq!(
            state.get_parameter("custom_param"),
            Some("custom_value".to_string())
        );
    }

    #[test]
    fn test_generate_restore_statements() {
        let mut state = SessionState::new(
            Uuid::new_v4(),
            "user".to_string(),
            "db".to_string(),
            NodeId::new(),
        );

        state.set_parameter("timezone".to_string(), "UTC".to_string());
        state.add_prepared_statement(PreparedStatementInfo {
            name: "my_query".to_string(),
            query: "SELECT * FROM users WHERE id = $1".to_string(),
            param_types: vec!["integer".to_string()],
            created_at: chrono::Utc::now(),
        });

        let statements = state.generate_restore_statements();

        assert!(statements.iter().any(|s| s.contains("timezone")));
        assert!(statements
            .iter()
            .any(|s| s == "PREPARE my_query (integer) AS SELECT * FROM users WHERE id = $1"));
    }

    /// Parameter values and names are SQL literals, so list values, dotted
    /// custom names, quotes and backslashes reach the target unchanged.
    #[test]
    fn test_parameter_restore_statements_quote_values() {
        let mut state = SessionState::new(
            Uuid::new_v4(),
            "user".to_string(),
            "db".to_string(),
            NodeId::new(),
        );
        state.set_parameter("search_path".to_string(), "\"$user\", public".to_string());
        state.set_parameter("application_name".to_string(), "o'brien".to_string());
        state.set_parameter("myapp.tenant".to_string(), "a\\b".to_string());

        let statements = state.parameter_restore_statements();
        assert_eq!(
            statements[0],
            "SELECT pg_catalog.set_config('timezone', 'UTC', false)"
        );
        assert!(statements.contains(
            &"SELECT pg_catalog.set_config('search_path', '\"$user\", public', false)".to_string()
        ));
        assert!(statements.contains(
            &"SELECT pg_catalog.set_config('application_name', 'o''brien', false)".to_string()
        ));
        assert!(statements.contains(
            &"SELECT pg_catalog.set_config('myapp.tenant', E'a\\\\b', false)".to_string()
        ));
        assert_eq!(statements.len(), 7);
    }

    /// A prepared-statement name that PostgreSQL would fold or reject
    /// unquoted is quoted, so the recorded name is recreated exactly.
    #[test]
    fn test_prepared_restore_statements_quote_unusual_names() {
        let mut state = SessionState::new(
            Uuid::new_v4(),
            "user".to_string(),
            "db".to_string(),
            NodeId::new(),
        );
        state.add_prepared_statement(PreparedStatementInfo {
            name: "S_1".to_string(),
            query: "SELECT 1".to_string(),
            param_types: vec![],
            created_at: chrono::Utc::now(),
        });
        assert_eq!(
            state.prepared_restore_statements(),
            vec!["PREPARE \"S_1\" AS SELECT 1".to_string()]
        );
    }

    #[test]
    fn test_temp_table_restore_statement() {
        let table = TempTableInfo {
            name: "scratch".to_string(),
            schema: "pg_temp_3".to_string(),
            columns: vec![
                ColumnDef {
                    name: "id".to_string(),
                    data_type: "integer".to_string(),
                    nullable: false,
                    default_expr: None,
                },
                ColumnDef {
                    name: "note".to_string(),
                    data_type: "text".to_string(),
                    nullable: true,
                    default_expr: Some("'x'".to_string()),
                },
            ],
            has_data: false,
            row_count: None,
        };
        assert_eq!(
            temp_table_restore_statement(&table),
            "CREATE TEMP TABLE IF NOT EXISTS \"scratch\" (\"id\" integer NOT NULL, \"note\" text DEFAULT 'x')"
        );
    }

    #[tokio::test]
    async fn test_register_session() {
        let migrate = SessionMigrate::new();
        let session_id = Uuid::new_v4();
        let state = SessionState::new(
            session_id,
            "user".to_string(),
            "db".to_string(),
            NodeId::new(),
        );

        migrate.register_session(state).await.unwrap();

        let session = migrate.get_session(&session_id).await;
        assert!(session.is_some());
    }

    #[tokio::test]
    async fn test_set_parameter() {
        let migrate = SessionMigrate::new();
        let session_id = Uuid::new_v4();
        let state = SessionState::new(
            session_id,
            "user".to_string(),
            "db".to_string(),
            NodeId::new(),
        );

        migrate.register_session(state).await.unwrap();
        migrate
            .set_parameter(
                session_id,
                "timezone".to_string(),
                "Europe/London".to_string(),
            )
            .await
            .unwrap();

        let session = migrate.get_session(&session_id).await.unwrap();
        assert_eq!(session.timezone, "Europe/London");
    }

    use crate::backend::BackendClient;
    use crate::upgrade_orchestrator::test_backend::{Reply, ScriptedPg};

    fn temp_table(name: &str, has_data: bool) -> TempTableInfo {
        TempTableInfo {
            name: name.to_string(),
            schema: "pg_temp_3".to_string(),
            columns: vec![ColumnDef {
                name: "id".to_string(),
                data_type: "integer".to_string(),
                nullable: true,
                default_expr: None,
            }],
            has_data,
            row_count: None,
        }
    }

    /// A fake backend accepting everything except statements containing
    /// `refuse`, and a client connected to it.
    async fn backend(refuse: &'static str) -> (ScriptedPg, BackendClient) {
        let pg = ScriptedPg::spawn(move |q| {
            if q.contains(refuse) {
                Reply::Error(format!("refused: {q}"))
            } else {
                Reply::Command("OK")
            }
        })
        .await;
        let client = BackendClient::connect(&pg.config()).await.unwrap();
        (pg, client)
    }

    #[tokio::test]
    async fn test_migrate_session_restores_on_the_given_connection() {
        let migrate = SessionMigrate::new().with_temp_table_migration(true);
        let session_id = Uuid::new_v4();
        let mut state = SessionState::new(
            session_id,
            "user".to_string(),
            "db".to_string(),
            NodeId::new(),
        );
        state.add_prepared_statement(PreparedStatementInfo {
            name: "q".to_string(),
            query: "SELECT 1".to_string(),
            param_types: vec![],
            created_at: chrono::Utc::now(),
        });
        state.add_temp_table(temp_table("scratch", false));
        migrate.register_session(state).await.unwrap();

        let (pg, mut client) = backend("never").await;
        let target = NodeId::new();
        let result = migrate
            .migrate_session(session_id, target, &mut client)
            .await
            .unwrap();

        assert!(result.success, "{:?}", result.error);
        assert_eq!(result.parameters_restored, 5);
        assert_eq!(result.prepared_statements_restored, 1);
        assert_eq!(result.temp_tables_migrated, 1);
        assert_eq!(result.temp_tables_failed, 0);
        let seen = pg.seen();
        assert_eq!(seen.len(), 7);
        assert!(seen[0].starts_with("SELECT pg_catalog.set_config('timezone'"));
        assert_eq!(seen[5], "PREPARE q AS SELECT 1");
        assert!(seen[6].starts_with("CREATE TEMP TABLE IF NOT EXISTS \"scratch\""));
        // The session now lives on the target node.
        let session = migrate.get_session(&session_id).await.unwrap();
        assert_eq!(session.original_node, target);
        client.close().await;
    }

    /// A statement the target refuses stops the migration: the result
    /// reports the failure and the session keeps its original node.
    #[tokio::test]
    async fn test_migrate_session_reports_a_refused_statement() {
        let migrate = SessionMigrate::new().with_temp_table_migration(true);
        let session_id = Uuid::new_v4();
        let origin = NodeId::new();
        let mut state = SessionState::new(session_id, "user".to_string(), "db".to_string(), origin);
        state.set_parameter("work_mem".to_string(), "bogus".to_string());
        state.add_temp_table(temp_table("scratch", false));
        migrate.register_session(state).await.unwrap();

        let (pg, mut client) = backend("work_mem").await;
        let result = migrate
            .migrate_session(session_id, NodeId::new(), &mut client)
            .await
            .unwrap();

        assert!(!result.success);
        assert!(result.error.as_deref().unwrap().contains("refused"));
        assert_eq!(result.parameters_restored, 5);
        assert_eq!(result.temp_tables_migrated, 0);
        assert_eq!(result.temp_tables_failed, 1);
        // Nothing ran after the refusal.
        assert_eq!(pg.seen().len(), 6);
        let session = migrate.get_session(&session_id).await.unwrap();
        assert_eq!(session.original_node, origin);
        client.close().await;
    }

    /// Temp tables that cannot be carried over refuse the migration before
    /// anything is sent: with temp-table migration disabled, and for a
    /// table holding rows.
    #[tokio::test]
    async fn test_migrate_session_refuses_to_lose_temp_tables() {
        let session_id = Uuid::new_v4();
        let mut state = SessionState::new(
            session_id,
            "user".to_string(),
            "db".to_string(),
            NodeId::new(),
        );
        state.add_temp_table(temp_table("scratch", false));
        let disabled = SessionMigrate::new();
        disabled.register_session(state.clone()).await.unwrap();
        let (pg, mut client) = backend("never").await;
        let err = disabled
            .migrate_session(session_id, NodeId::new(), &mut client)
            .await
            .unwrap_err();
        assert!(
            err.to_string().contains("temp-table migration is disabled"),
            "{err}"
        );

        state.add_temp_table(temp_table("filled", true));
        let enabled = SessionMigrate::new().with_temp_table_migration(true);
        enabled.register_session(state).await.unwrap();
        let err = enabled
            .migrate_session(session_id, NodeId::new(), &mut client)
            .await
            .unwrap_err();
        assert!(err.to_string().contains("filled"), "{err}");
        assert!(err.to_string().contains("hold rows"), "{err}");
        assert!(pg.seen().is_empty());
        client.close().await;
    }

    #[tokio::test]
    async fn test_migrate_session_disabled_or_unknown_fails() {
        let (pg, mut client) = backend("never").await;
        let mut migrate = SessionMigrate::new();
        let err = migrate
            .migrate_session(Uuid::new_v4(), NodeId::new(), &mut client)
            .await
            .unwrap_err();
        assert!(err.to_string().contains("not found"), "{err}");
        migrate.set_enabled(false);
        let err = migrate
            .migrate_session(Uuid::new_v4(), NodeId::new(), &mut client)
            .await
            .unwrap_err();
        assert!(err.to_string().contains("disabled"), "{err}");
        assert!(pg.seen().is_empty());
        client.close().await;
    }

    #[tokio::test]
    async fn test_close_session() {
        let migrate = SessionMigrate::new();
        let session_id = Uuid::new_v4();
        let state = SessionState::new(
            session_id,
            "user".to_string(),
            "db".to_string(),
            NodeId::new(),
        );

        migrate.register_session(state).await.unwrap();
        migrate.close_session(&session_id).await;

        assert!(migrate.get_session(&session_id).await.is_none());
    }

    #[tokio::test]
    async fn test_stats() {
        let migrate = SessionMigrate::new();
        let session_id = Uuid::new_v4();
        let mut state = SessionState::new(
            session_id,
            "user".to_string(),
            "db".to_string(),
            NodeId::new(),
        );

        state.add_prepared_statement(PreparedStatementInfo {
            name: "ps1".to_string(),
            query: "SELECT 1".to_string(),
            param_types: vec![],
            created_at: chrono::Utc::now(),
        });

        migrate.register_session(state).await.unwrap();

        let stats = migrate.stats().await;
        assert_eq!(stats.active_sessions, 1);
        assert_eq!(stats.total_prepared_statements, 1);
    }

    #[tokio::test]
    async fn handoff_bundle_verifies_resume_token_and_rejects_tamper_or_expiry() {
        let session_id = Uuid::new_v4();
        let mut state =
            SessionState::new(session_id, "alice".into(), "appdb".into(), NodeId::new());
        state.set_parameter("timezone".into(), "Europe/Berlin".into());
        let bundle = SessionHandoffBundle::seal(state, 0x42, Some("fleet-secret"));

        let (opened, min_lsn) = bundle.open(Some("fleet-secret"), 300).unwrap();
        assert_eq!(opened.session_id, session_id);
        assert_eq!(opened.timezone, "Europe/Berlin");
        assert_eq!(min_lsn, 0x42);

        // Wrong secret fails closed.
        assert!(bundle.open(Some("wrong-secret"), 300).is_err());

        // Mismatched database fails closed.
        let mut mismatched = bundle.clone();
        mismatched.state.database = "otherdb".into();
        assert!(mismatched.open(Some("fleet-secret"), 300).is_err());

        // Expired token fails closed.
        let mut stale_tok = crate::lsn::ResumeToken::new(0x42, "appdb".into());
        stale_tok.issued_ms = stale_tok.issued_ms.saturating_sub(600_000);
        let expired = SessionHandoffBundle {
            state: bundle.state.clone(),
            resume_token: stale_tok.encode(Some("fleet-secret")),
        };
        assert!(expired.open(Some("fleet-secret"), 300).is_err());

        // Import into target manager.
        let target = SessionMigrate::new();
        let keep = Duration::from_secs(300);
        target.import_session(opened, keep).await.unwrap();
        assert!(target.received_session(&session_id).await.is_some());
    }

    /// Sessions a peer handed over are not this proxy's to hand on: two
    /// proxies restarted in turn would pass them to each other for ever. They
    /// take no room from its own, and go once their time is up.
    #[tokio::test]
    async fn received_sessions_expire_and_are_not_handed_on() {
        let migrate = SessionMigrate::new().with_max_sessions(2);
        let session = || {
            SessionState::new(
                Uuid::new_v4(),
                "alice".into(),
                "appdb".into(),
                NodeId::new(),
            )
        };
        let keep = Duration::from_secs(300);
        let first = session();
        migrate.import_session(first.clone(), keep).await.unwrap();
        migrate.import_session(session(), keep).await.unwrap();
        assert!(migrate.import_session(session(), keep).await.is_err());
        // The same session again needs no more room.
        migrate.import_session(first.clone(), keep).await.unwrap();

        let own = session();
        migrate.register_session(own.clone()).await.unwrap();
        let handed_on = migrate.export_all_bundles(0, None).await;
        assert_eq!(handed_on.len(), 1);
        assert_eq!(handed_on[0].state.session_id, own.session_id);
        assert_eq!(migrate.tracked_sessions_approx(), 3);

        // Nothing is kept for longer than asked, or counted then, and a copy
        // of a session does not extend its time.
        let short = Duration::from_millis(400);
        let migrate = SessionMigrate::new().with_max_sessions(1);
        migrate.import_session(first.clone(), short).await.unwrap();
        migrate.import_session(first.clone(), keep).await.unwrap();
        assert!(migrate.received_session(&first.session_id).await.is_some());
        tokio::time::sleep(short).await;
        assert!(migrate.received_session(&first.session_id).await.is_none());
        assert_eq!(migrate.tracked_sessions_approx(), 0);
        // Looked for once a second, so that a full store costs nothing more.
        assert!(migrate.import_session(session(), keep).await.is_err());
        migrate.received.write().purged = None;
        migrate.purge_received();
        assert!(migrate.received.read().sessions.is_empty());
        migrate.import_session(session(), keep).await.unwrap();
    }

    #[tokio::test]
    async fn take_received_session_verifies_identity_preserves_lsn_and_is_single_use() {
        let migrate = SessionMigrate::new();
        let mut state = SessionState::new(
            Uuid::new_v4(),
            "alice".into(),
            "appdb".into(),
            NodeId::new(),
        );
        state.guc_statements = vec!["SET work_mem = '16MB'".into()];
        let sid = state.session_id;
        migrate
            .import_session_with_lsn(state, 0x99, Duration::from_secs(60))
            .await
            .unwrap();

        // Legacy token without session_id still decodes cleanly.
        let legacy_json = r#"{"min_lsn":66,"db":"appdb","issued_ms":123}"#;
        let legacy: crate::lsn::ResumeToken = serde_json::from_str(legacy_json).unwrap();
        assert_eq!(legacy.session_id, None);
        assert_eq!(legacy.min_lsn, 66);

        // Wrong user or wrong database fails without consuming the legitimate entry.
        assert!(migrate
            .take_received_session(&sid, "mallory", "appdb")
            .is_none());
        assert!(migrate
            .take_received_session(&sid, "alice", "otherdb")
            .is_none());

        // Matching (user, database) claims once and preserves min_lsn + guc_statements.
        let (claimed, min_lsn) = migrate
            .take_received_session(&sid, "alice", "appdb")
            .expect("legitimate owner must claim migrated session");
        assert_eq!(min_lsn, 0x99);
        assert_eq!(claimed.guc_statements, vec!["SET work_mem = '16MB'"]);

        // Single-use: second claim returns None.
        assert!(migrate
            .take_received_session(&sid, "alice", "appdb")
            .is_none());
    }
}
