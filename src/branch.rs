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

/// Governed AI branch-sandbox manager (`D3`) backing MCP `branch_*` tools.
#[derive(Debug)]
pub struct BranchManager {
    config: BranchConfig,
    tls: Option<(
        crate::backend::TlsMode,
        std::sync::Arc<rustls::ClientConfig>,
    )>,
    active: dashmap::DashMap<String, Option<String>>,
}

impl BranchManager {
    /// Create a new `BranchManager` from `[branch]`.
    pub fn new(config: BranchConfig) -> Self {
        Self {
            config,
            tls: None,
            active: dashmap::DashMap::new(),
        }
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
                let target_database = match self.config.route_mode {
                    crate::config::BranchRouteMode::Database => b.to_string(),
                    crate::config::BranchRouteMode::Nano => nano.clone(),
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

    /// Create a sandbox branch `name` from `base` (or `config.base_database`).
    pub async fn create(&self, name: &str, base: Option<&str>) -> Result<BranchTarget, String> {
        self.check_allowed(name)?;
        let base_db = base
            .filter(|s| !s.is_empty())
            .unwrap_or(&self.config.base_database);
        if !valid_branch_name(base_db) {
            return Err(format!(
                "invalid base database {base_db:?} (must match [A-Za-z0-9_-]{{1,63}})"
            ));
        }
        let mut c = BackendClient::connect(&self.dial_cfg())
            .await
            .map_err(|e| format!("admin connect: {e}"))?;
        let sql = match self.config.route_mode {
            crate::config::BranchRouteMode::Database => {
                format!("CREATE DATABASE \"{name}\" TEMPLATE \"{base_db}\"")
            }
            crate::config::BranchRouteMode::Nano => {
                format!("CREATE DATABASE BRANCH \"{name}\" FROM \"{base_db}\"")
            }
        };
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
        let res = c
            .simple_query(
                "SELECT datname FROM pg_database \
                 WHERE datistemplate = false AND datname NOT IN ('postgres','template0','template1') \
                 ORDER BY datname",
            )
            .await
            .map_err(|e| format!("list branches: {e}"));
        c.close().await;
        let res = res?;
        Ok(res
            .rows
            .into_iter()
            .filter_map(|row| match row.into_iter().next() {
                Some(TextValue::Text(s)) => Some(s),
                _ => None,
            })
            .collect())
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
        match name.map(str::trim).filter(|s| !s.is_empty()) {
            None => {
                self.active.remove(owner);
                Ok(self.format_target(None, Some(base)))
            }
            Some(b) if b == base => {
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

    /// Drop sandbox branch `name` (refusing protected base/system databases).
    pub async fn drop(&self, name: &str) -> Result<(), String> {
        self.check_allowed(name)?;
        if matches!(name, "postgres" | "template0" | "template1")
            || name == self.config.base_database
            || name == self.config.admin_database
        {
            return Err(format!("refusing to drop protected database {name:?}"));
        }
        let mut c = BackendClient::connect(&self.dial_cfg())
            .await
            .map_err(|e| format!("admin connect: {e}"))?;
        let sql = match self.config.route_mode {
            crate::config::BranchRouteMode::Database => {
                format!("DROP DATABASE IF EXISTS \"{name}\"")
            }
            crate::config::BranchRouteMode::Nano => {
                format!("DROP DATABASE BRANCH IF EXISTS \"{name}\"")
            }
        };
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

/// Create a branch database from `base` (or the configured default).
pub async fn create(cfg: &BranchConfig, name: &str, base: Option<&str>) -> Result<(), String> {
    let base = base.unwrap_or(&cfg.base_database);
    if !valid_ident(name) {
        return Err(format!(
            "invalid branch name '{}' (use [A-Za-z_][A-Za-z0-9_]*)",
            name
        ));
    }
    if !valid_ident(base) {
        return Err(format!("invalid base name '{}'", base));
    }
    let mut c = BackendClient::connect(&admin_cfg(cfg))
        .await
        .map_err(|e| format!("admin connect: {}", e))?;
    let sql = format!("CREATE DATABASE \"{}\" TEMPLATE \"{}\"", name, base);
    let r = c
        .execute(&sql)
        .await
        .map_err(|e| format!("create branch: {}", e));
    c.close().await;
    r.map(|_| ())
}

/// Drop a branch database.
pub async fn drop(cfg: &BranchConfig, name: &str) -> Result<(), String> {
    if !valid_ident(name) {
        return Err(format!("invalid branch name '{}'", name));
    }
    let mut c = BackendClient::connect(&admin_cfg(cfg))
        .await
        .map_err(|e| format!("admin connect: {}", e))?;
    let r = c
        .execute(&format!("DROP DATABASE IF EXISTS \"{}\"", name))
        .await
        .map_err(|e| format!("drop branch: {}", e));
    c.close().await;
    r.map(|_| ())
}

/// List user databases (excludes templates + the built-in maintenance DBs).
pub async fn list(cfg: &BranchConfig) -> Result<Vec<String>, String> {
    let mut c = BackendClient::connect(&admin_cfg(cfg))
        .await
        .map_err(|e| format!("admin connect: {}", e))?;
    let res = c
        .simple_query(
            "SELECT datname FROM pg_database \
             WHERE datistemplate = false AND datname NOT IN ('postgres','template0','template1') \
             ORDER BY datname",
        )
        .await
        .map_err(|e| format!("list branches: {}", e));
    c.close().await;
    let res = res?;
    Ok(res
        .rows
        .into_iter()
        .filter_map(|row| match row.into_iter().next() {
            Some(TextValue::Text(s)) => Some(s),
            _ => None,
        })
        .collect())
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
}
