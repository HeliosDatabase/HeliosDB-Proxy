//! Branch database provisioning for PostgreSQL backends.
//!
//! The proxy issues `CREATE DATABASE <branch> TEMPLATE <base>` (and the matching
//! `DROP DATABASE`) over its admin maintenance connection. PostgreSQL implements
//! this as a full copy of the template database, so creation time and disk use
//! grow with the template's size. PostgreSQL also refuses the call while any
//! other session is connected to the template, so the base database must be
//! idle when a branch is created. This is not an instant copy-on-write clone.
//!
//! HeliosDB-Nano does not use this path. Nano selects a branch per connection:
//! a client connects with the startup parameter `database=<db>@<branch>`. The
//! proxy relays startup parameters unchanged, and its pool key, query-cache
//! identity and transaction-replay re-homing all key on `database`, so branches
//! stay separate without any proxy-side provisioning. Nano branches are created
//! on the Nano server (`CREATE DATABASE BRANCH <name> FROM <parent>`), which
//! needs a Nano build with per-connection branch support.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use crate::backend::types::TextValue;
use crate::backend::{tls::default_client_config, BackendClient, BackendConfig, TlsMode};
use crate::config::BranchConfig;

fn admin_cfg(cfg: &BranchConfig) -> BackendConfig {
    BackendConfig {
        host: cfg.backend_host.clone(),
        port: cfg.backend_port,
        user: cfg.admin_user.clone(),
        password: cfg.admin_password.clone(),
        database: Some(cfg.admin_database.clone()),
        application_name: Some("heliosproxy-branch".to_string()),
        tls_mode: TlsMode::Disable,
        connect_timeout: Duration::from_secs(5),
        query_timeout: Duration::from_secs(120),
        tls_config: default_client_config(),
    }
}

/// A database identifier must be a simple `[A-Za-z_][A-Za-z0-9_]*` name. We
/// validate (rather than escape) because `CREATE DATABASE` cannot be
/// parameterised, so a strict allowlist is the safe path.
pub(crate) fn valid_ident(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 63
        && name
            .chars()
            .next()
            .map(|c| c.is_ascii_alphabetic() || c == '_')
            .unwrap_or(false)
        && name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
}

/// Validate a governed sandbox branch name (`[A-Za-z0-9_-]{1,63}`), strictly
/// preventing SQL injection in unparameterizable `CREATE/DROP DATABASE` DDL.
pub fn valid_branch_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 63
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
}

/// Active target returned by [`BranchManager::switch`].
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct BranchTarget {
    /// Active branch name (`None` when reset to the base database).
    pub branch: Option<String>,
    /// Base template database.
    pub base_database: String,
    /// Effective `BackendConfig.database` target (`<branch>` for PostgreSQL,
    /// `<base>@<branch>` for HeliosDB-Nano).
    pub target_database: String,
    /// `<base>@<branch>` notation used by HeliosDB-Nano startup parameters.
    pub nano_target: Option<String>,
}

/// Determine from backend startup `ParameterStatus` pairs whether the server is HeliosDB-Nano/Full.
pub(crate) fn is_nano_server_params(params: &HashMap<String, String>) -> bool {
    params.keys().any(|k| k.starts_with("hdb_"))
        || params
            .get("server_version")
            .is_some_and(|v| v.to_ascii_lowercase().contains("heliosdb"))
}

pub(crate) fn is_nano_client(client: &BackendClient) -> bool {
    is_nano_server_params(&client.server_parameters)
}

/// Resolve `(base_database, parent_branch)` for Nano branch creation.
///
/// MCP/API callers historically pass a template database name (e.g. `"postgres"`)
/// in `base`. When that equals `cfg_base_db` and `cfg_base_branch != cfg_base_db`,
/// treat it as referencing the configured parent branch (typically `"main"`).
fn resolve_nano_parent<'a>(
    cfg_base_db: &'a str,
    cfg_base_branch: &'a str,
    base: Option<&'a str>,
) -> (&'a str, &'a str) {
    match base.map(str::trim).filter(|s| !s.is_empty()) {
        None => (cfg_base_db, cfg_base_branch),
        Some(raw) => {
            if let Some((db, br)) = raw.split_once('@') {
                (
                    if db.is_empty() { cfg_base_db } else { db },
                    if br.is_empty() { cfg_base_branch } else { br },
                )
            } else if raw == cfg_base_db && cfg_base_db != cfg_base_branch {
                (raw, cfg_base_branch)
            } else {
                (cfg_base_db, raw)
            }
        }
    }
}

fn build_create_branch_sql(is_nano: bool, name: &str, target: &str) -> String {
    if is_nano {
        // HeliosDB-Nano's `parse_create_branch_clauses` reads the `FROM` token verbatim
        // without stripping double quotes, and `name` is already validated against `[A-Za-z0-9_-]`.
        format!("CREATE DATABASE BRANCH {name} FROM {target}")
    } else {
        format!("CREATE DATABASE \"{name}\" TEMPLATE \"{target}\"")
    }
}

fn build_drop_branch_sql(is_nano: bool, name: &str) -> String {
    if is_nano {
        // HeliosDB-Nano's `parse_drop_branch_sql` does not strip double quotes from `<name>`.
        format!("DROP DATABASE BRANCH IF EXISTS {name}")
    } else {
        format!("DROP DATABASE IF EXISTS \"{name}\"")
    }
}

fn extract_branch_list_rows(is_nano: bool, rows: Vec<Vec<TextValue>>) -> Vec<String> {
    rows.into_iter()
        .filter_map(|row| {
            if is_nano {
                if let Some(TextValue::Text(state)) = row.get(4) {
                    if !state.eq_ignore_ascii_case("active") {
                        return None;
                    }
                }
            }
            match row.into_iter().next() {
                Some(TextValue::Text(s)) if !s.is_empty() => Some(s),
                _ => None,
            }
        })
        .collect()
}

fn list_branches_query(is_nano: bool) -> &'static str {
    if is_nano {
        "SHOW BRANCHES"
    } else {
        "SELECT datname FROM pg_database \
         WHERE datistemplate = false AND datname NOT IN ('postgres','template0','template1') \
         ORDER BY datname"
    }
}

fn is_protected_target(cfg: &BranchConfig, is_nano: bool, name: &str) -> bool {
    matches!(name, "postgres" | "template0" | "template1")
        || name == cfg.base_database
        || name == cfg.admin_database
        || (is_nano && (name == "main" || name == cfg.base_branch))
}

/// Governed AI branch-sandbox manager (`D3`) backing MCP `branch_*` tools.
#[derive(Debug)]
pub struct BranchManager {
    config: BranchConfig,
    detected_nano: AtomicBool,
    tls: Option<(
        crate::backend::TlsMode,
        std::sync::Arc<rustls::ClientConfig>,
    )>,
    active: dashmap::DashMap<String, Option<String>>,
}

impl BranchManager {
    /// Create a new `BranchManager` from `[branch]`.
    pub fn new(config: BranchConfig) -> Self {
        let initial_nano = config.route_mode == crate::config::BranchRouteMode::Nano;
        Self {
            config,
            detected_nano: AtomicBool::new(initial_nano),
            tls: None,
            active: dashmap::DashMap::new(),
        }
    }

    fn effective_is_nano(&self) -> bool {
        self.config.route_mode == crate::config::BranchRouteMode::Nano
            || self.detected_nano.load(Ordering::Acquire)
    }

    /// Attach backend TLS settings (`[tls] backend_tls_mode`).
    pub fn with_tls(
        mut self,
        mode: crate::backend::TlsMode,
        tls_config: std::sync::Arc<rustls::ClientConfig>,
    ) -> Self {
        self.tls = Some((mode, tls_config));
        self
    }

    /// Underlying `[branch]` configuration.
    pub fn config(&self) -> &BranchConfig {
        &self.config
    }

    fn dial_cfg(&self) -> BackendConfig {
        let mut cfg = admin_cfg(&self.config);
        if let Some((mode, ref tls_cfg)) = self.tls {
            cfg.tls_mode = mode;
            cfg.tls_config = tls_cfg.clone();
        }
        cfg
    }

    fn check_allowed(&self, name: &str) -> Result<(), String> {
        if !valid_branch_name(name) {
            return Err(format!(
                "invalid branch name {name:?} (must match [A-Za-z0-9_-]{{1,63}})"
            ));
        }
        if !self.config.route_allow.is_empty() && !self.config.route_allow.iter().any(|a| a == name)
        {
            return Err(format!("branch {name:?} is not in [branch] route_allow"));
        }
        Ok(())
    }

    /// Effective database target string for `branch` (or `base` when `None`).
    pub fn format_target(&self, branch: Option<&str>, fallback_base: Option<&str>) -> BranchTarget {
        let base = fallback_base
            .filter(|s| !s.is_empty())
            .unwrap_or(&self.config.base_database)
            .to_string();
        match branch.filter(|b| !b.is_empty()) {
            None => BranchTarget {
                branch: None,
                target_database: base.clone(),
                base_database: base,
                nano_target: None,
            },
            Some(b) => {
                let nano = format!("{base}@{b}");
                let target_database = if self.effective_is_nano() {
                    nano.clone()
                } else {
                    b.to_string()
                };
                BranchTarget {
                    branch: Some(b.to_string()),
                    base_database: base,
                    target_database,
                    nano_target: Some(nano),
                }
            }
        }
    }

    /// Create a sandbox branch `name` from `base` (or `config.base_database` / `config.base_branch`).
    pub async fn create(&self, name: &str, base: Option<&str>) -> Result<BranchTarget, String> {
        self.check_allowed(name)?;
        let mut c = BackendClient::connect(&self.dial_cfg())
            .await
            .map_err(|e| format!("admin connect: {e}"))?;
        if is_nano_client(&c) {
            self.detected_nano.store(true, Ordering::Release);
        }
        let is_nano = self.effective_is_nano();
        let (base_db, target_ref) = if is_nano {
            resolve_nano_parent(&self.config.base_database, &self.config.base_branch, base)
        } else {
            let db = base
                .filter(|s| !s.is_empty())
                .unwrap_or(&self.config.base_database);
            (db, db)
        };
        if !valid_branch_name(base_db) || !valid_branch_name(target_ref) {
            c.close().await;
            return Err(format!(
                "invalid base/parent {target_ref:?} (must match [A-Za-z0-9_-]{{1,63}})"
            ));
        }
        let sql = build_create_branch_sql(is_nano, name, target_ref);
        let r = c
            .execute(&sql)
            .await
            .map_err(|e| format!("create branch: {e}"));
        c.close().await;
        r?;
        Ok(self.format_target(Some(name), Some(base_db)))
    }

    /// List existing branches/databases on the backend.
    pub async fn list(&self) -> Result<Vec<String>, String> {
        let mut c = BackendClient::connect(&self.dial_cfg())
            .await
            .map_err(|e| format!("admin connect: {e}"))?;
        if is_nano_client(&c) {
            self.detected_nano.store(true, Ordering::Release);
        }
        let is_nano = self.effective_is_nano();
        let res = c
            .simple_query(list_branches_query(is_nano))
            .await
            .map_err(|e| format!("list branches: {e}"));
        c.close().await;
        let res = res?;
        Ok(extract_branch_list_rows(is_nano, res.rows))
    }

    /// Switch `owner`'s active sandbox branch (`""` or `"main"` / `base_database` resets to base).
    pub fn switch(
        &self,
        owner: &str,
        name: Option<&str>,
        fallback_base: Option<&str>,
    ) -> Result<BranchTarget, String> {
        let base = fallback_base
            .filter(|s| !s.is_empty())
            .unwrap_or(&self.config.base_database);
        let is_nano = self.effective_is_nano();
        match name.map(str::trim).filter(|s| !s.is_empty()) {
            None => {
                self.active.remove(owner);
                Ok(self.format_target(None, Some(base)))
            }
            Some(b) if b == base || (is_nano && (b == self.config.base_branch || b == "main")) => {
                self.active.remove(owner);
                Ok(self.format_target(None, Some(base)))
            }
            Some(b) => {
                self.check_allowed(b)?;
                self.active.insert(owner.to_string(), Some(b.to_string()));
                Ok(self.format_target(Some(b), Some(base)))
            }
        }
    }

    /// Current active branch for `owner`, if switched.
    pub fn active_branch(&self, owner: &str) -> Option<String> {
        self.active.get(owner).and_then(|v| v.clone())
    }

    /// Resolve effective database for an MCP tool call given optional per-call
    /// `branch_arg` or `owner`'s switched active branch.
    pub fn resolve_database(
        &self,
        owner: &str,
        branch_arg: Option<&str>,
        fallback_db: Option<&str>,
    ) -> Result<Option<String>, String> {
        if let Some(explicit) = branch_arg.map(str::trim).filter(|s| !s.is_empty()) {
            let base = fallback_db
                .filter(|s| !s.is_empty())
                .unwrap_or(&self.config.base_database);
            if explicit == base
                || (self.effective_is_nano()
                    && (explicit == self.config.base_branch || explicit == "main"))
            {
                return Ok(Some(base.to_string()));
            }
            self.check_allowed(explicit)?;
            return Ok(Some(
                self.format_target(Some(explicit), fallback_db)
                    .target_database,
            ));
        }
        if let Some(active) = self.active_branch(owner) {
            return Ok(Some(
                self.format_target(Some(&active), fallback_db)
                    .target_database,
            ));
        }
        Ok(fallback_db.map(str::to_string))
    }

    /// Drop sandbox branch `name` (refusing protected base/system databases and `"main"` on Nano).
    pub async fn drop(&self, name: &str) -> Result<(), String> {
        self.check_allowed(name)?;
        if is_protected_target(&self.config, self.effective_is_nano(), name) {
            return Err(format!(
                "refusing to drop protected database/branch {name:?}"
            ));
        }
        let mut c = BackendClient::connect(&self.dial_cfg())
            .await
            .map_err(|e| format!("admin connect: {e}"))?;
        if is_nano_client(&c) {
            self.detected_nano.store(true, Ordering::Release);
        }
        let is_nano = self.effective_is_nano();
        if is_protected_target(&self.config, is_nano, name) {
            c.close().await;
            return Err(format!(
                "refusing to drop protected database/branch {name:?}"
            ));
        }
        let sql = build_drop_branch_sql(is_nano, name);
        let r = c
            .execute(&sql)
            .await
            .map_err(|e| format!("drop branch: {e}"));
        c.close().await;
        r?;
        self.active
            .retain(|_, active| active.as_deref() != Some(name));
        Ok(())
    }
}

/// Create a branch database/branch from `base` (or the configured default).
pub async fn create(cfg: &BranchConfig, name: &str, base: Option<&str>) -> Result<(), String> {
    if !valid_ident(name) {
        return Err(format!(
            "invalid branch name '{}' (use [A-Za-z_][A-Za-z0-9_]*)",
            name
        ));
    }
    if let Some(b) = base {
        if !valid_ident(b) {
            return Err(format!("invalid base name '{}'", b));
        }
    } else if !valid_ident(&cfg.base_database) {
        return Err(format!("invalid base name '{}'", cfg.base_database));
    }
    let mut c = BackendClient::connect(&admin_cfg(cfg))
        .await
        .map_err(|e| format!("admin connect: {}", e))?;
    let is_nano = cfg.route_mode == crate::config::BranchRouteMode::Nano || is_nano_client(&c);
    let target = if is_nano {
        let (_, parent) = resolve_nano_parent(&cfg.base_database, &cfg.base_branch, base);
        if !valid_branch_name(parent) {
            c.close().await;
            return Err(format!("invalid parent branch '{}'", parent));
        }
        parent
    } else {
        base.unwrap_or(&cfg.base_database)
    };
    let sql = build_create_branch_sql(is_nano, name, target);
    let r = c
        .execute(&sql)
        .await
        .map_err(|e| format!("create branch: {}", e));
    c.close().await;
    r.map(|_| ())
}

/// Drop a branch database or Nano branch.
pub async fn drop(cfg: &BranchConfig, name: &str) -> Result<(), String> {
    if !valid_ident(name) {
        return Err(format!("invalid branch name '{}'", name));
    }
    let is_cfg_nano = cfg.route_mode == crate::config::BranchRouteMode::Nano;
    if is_protected_target(cfg, is_cfg_nano, name) {
        return Err(format!(
            "refusing to drop protected database/branch {name:?}"
        ));
    }
    let mut c = BackendClient::connect(&admin_cfg(cfg))
        .await
        .map_err(|e| format!("admin connect: {}", e))?;
    let is_nano = is_cfg_nano || is_nano_client(&c);
    if is_protected_target(cfg, is_nano, name) {
        c.close().await;
        return Err(format!(
            "refusing to drop protected database/branch {name:?}"
        ));
    }
    let r = c
        .execute(&build_drop_branch_sql(is_nano, name))
        .await
        .map_err(|e| format!("drop branch: {}", e));
    c.close().await;
    r.map(|_| ())
}

/// List user databases (PG) or active branches (`SHOW BRANCHES` on Nano).
pub async fn list(cfg: &BranchConfig) -> Result<Vec<String>, String> {
    let mut c = BackendClient::connect(&admin_cfg(cfg))
        .await
        .map_err(|e| format!("admin connect: {}", e))?;
    let is_nano = cfg.route_mode == crate::config::BranchRouteMode::Nano || is_nano_client(&c);
    let res = c
        .simple_query(list_branches_query(is_nano))
        .await
        .map_err(|e| format!("list branches: {}", e));
    c.close().await;
    let res = res?;
    Ok(extract_branch_list_rows(is_nano, res.rows))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ident_validation() {
        assert!(valid_ident("feature_x"));
        assert!(valid_ident("_b1"));
        assert!(!valid_ident("1bad"));
        assert!(!valid_ident("drop;table"));
        assert!(!valid_ident("a b"));
        assert!(!valid_ident(""));
        assert!(!valid_ident("\"inject\""));
    }

    #[test]
    fn nano_branch_sql_and_parent_resolution() {
        assert_eq!(
            resolve_nano_parent("postgres", "main", None),
            ("postgres", "main")
        );
        assert_eq!(
            resolve_nano_parent("postgres", "main", Some("postgres")),
            ("postgres", "main")
        );
        assert_eq!(
            resolve_nano_parent("postgres", "main", Some("dev")),
            ("postgres", "dev")
        );
        assert_eq!(
            resolve_nano_parent("postgres", "main", Some("app@dev")),
            ("app", "dev")
        );
        assert_eq!(
            build_create_branch_sql(true, "feat-1", "main"),
            "CREATE DATABASE BRANCH feat-1 FROM main"
        );
        assert_eq!(
            build_create_branch_sql(false, "feat_1", "postgres"),
            "CREATE DATABASE \"feat_1\" TEMPLATE \"postgres\""
        );
        assert_eq!(
            build_drop_branch_sql(true, "feat-1"),
            "DROP DATABASE BRANCH IF EXISTS feat-1"
        );
        assert_eq!(
            build_drop_branch_sql(false, "feat_1"),
            "DROP DATABASE IF EXISTS \"feat_1\""
        );
    }

    #[test]
    fn nano_detection_list_filtering_and_protection() {
        let mut hdb_params = HashMap::new();
        hdb_params.insert("hdb_shard_id".to_string(), "shard-0".to_string());
        assert!(is_nano_server_params(&hdb_params));

        let mut ver_params = HashMap::new();
        ver_params.insert(
            "server_version".to_string(),
            "18.0 (HeliosDB-Nano 5.0.0)".to_string(),
        );
        assert!(is_nano_server_params(&ver_params));

        let mut pg_params = HashMap::new();
        pg_params.insert("server_version".to_string(), "18.4".to_string());
        assert!(!is_nano_server_params(&pg_params));

        let rows = vec![
            vec![
                TextValue::Text("main".into()),
                TextValue::Text("0".into()),
                TextValue::Null,
                TextValue::Null,
                TextValue::Text("Active".into()),
            ],
            vec![
                TextValue::Text("old-br".into()),
                TextValue::Text("1".into()),
                TextValue::Text("main".into()),
                TextValue::Null,
                TextValue::Text("Dropped at 2026-12-09".into()),
            ],
            vec![
                TextValue::Text("feat-1".into()),
                TextValue::Text("2".into()),
                TextValue::Text("main".into()),
                TextValue::Null,
                TextValue::Text("Active".into()),
            ],
        ];
        assert_eq!(extract_branch_list_rows(true, rows), vec!["main", "feat-1"]);

        let mut cfg = BranchConfig::default();
        assert!(!is_protected_target(&cfg, false, "main"));
        assert!(is_protected_target(&cfg, true, "main"));
        cfg.base_branch = "trunk".into();
        assert!(is_protected_target(&cfg, true, "trunk"));

        cfg.route_mode = crate::config::BranchRouteMode::Nano;
        let mgr = BranchManager::new(cfg);
        assert_eq!(
            mgr.switch("u1", Some("feat-1"), None)
                .unwrap()
                .target_database,
            "postgres@feat-1"
        );
        assert_eq!(mgr.switch("u1", Some("main"), None).unwrap().branch, None);
    }
}
