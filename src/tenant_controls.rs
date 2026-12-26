//! Runtime per-tenant controls, cache-tier overrides, and atomic `TenantQuota`
//! persistence (`SUP-113`, `SUP-118`, `SUP-120`).
//!
//! - [`TenantQuota`] models one tenant's runtime quotas, rate-limit override,
//!   and cache tier using field names aligned with `proxy.toml` (with serde
//!   aliases for legacy/variant admin names).
//! - [`TenantQuotaState`] persists runtime changes atomically (`0600`, sibling
//!   temp file + `fsync` + `rename`) and reloads them at startup so admin
//!   changes survive restarts.
//! - [`TenantRuntimeControls`] provides a single-atomic-load fast path for the
//!   data path (`src/server/policy.rs`) to enforce per-tenant cache tiers live.

use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU8, Ordering};

use parking_lot::RwLock;
use serde::{Deserialize, Serialize};

use crate::config::{
    MultiTenancyToml, ProxyConfig, RateLimitExceededAction, RateLimitOverrideToml, TenantCacheTier,
    TenantSpec,
};
use crate::{ProxyError, Result};

/// Schema version of the persisted `TenantQuotaState` JSON file.
pub const TENANT_QUOTA_STATE_SCHEMA_VERSION: u32 = 1;

/// Per-tenant rate-limit override aligned with `[[rate_limit.overrides]]`
/// (`SUP-113`, `SUP-120`).
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct TenantRateLimitQuota {
    /// Queries per second (`[[rate_limit.overrides]] qps`).
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        alias = "default_qps",
        alias = "rate_limit_qps"
    )]
    pub qps: Option<u32>,
    /// Burst capacity (`[[rate_limit.overrides]] burst`).
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        alias = "default_burst",
        alias = "rate_limit_burst"
    )]
    pub burst: Option<u32>,
    /// Maximum in-flight concurrent requests (`[[rate_limit.overrides]] max_concurrent`).
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        alias = "default_concurrency",
        alias = "rate_limit_max_concurrent"
    )]
    pub max_concurrent: Option<u32>,
    /// Action when limit is exceeded (`[[rate_limit.overrides]] on_limit`).
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        alias = "exceeded_action",
        alias = "rate_limit_on_limit"
    )]
    pub on_limit: Option<RateLimitExceededAction>,
}

impl TenantRateLimitQuota {
    /// True when no override fields are set.
    pub fn is_empty(&self) -> bool {
        self.qps.is_none()
            && self.burst.is_none()
            && self.max_concurrent.is_none()
            && self.on_limit.is_none()
    }

    /// Validate rate-limit override invariants matching `RateLimitToml::validate`.
    pub fn validate(&self) -> std::result::Result<(), String> {
        if self.qps == Some(0) || self.burst == Some(0) {
            return Err("qps and burst must be >= 1".to_string());
        }
        Ok(())
    }

    /// Convert to a `[[rate_limit.overrides]]` entry keyed by `tenant:<id>`.
    pub fn to_override_toml(&self, tenant_id: &str) -> RateLimitOverrideToml {
        RateLimitOverrideToml {
            key: tenant_rate_limit_key(tenant_id),
            qps: self.qps,
            burst: self.burst,
            max_concurrent: self.max_concurrent,
            on_limit: self.on_limit,
        }
    }

    /// Extract from a `[[rate_limit.overrides]]` entry.
    pub fn from_override_toml(entry: &RateLimitOverrideToml) -> Self {
        Self {
            qps: entry.qps,
            burst: entry.burst,
            max_concurrent: entry.max_concurrent,
            on_limit: entry.on_limit,
        }
    }
}

/// Canonical `[[rate_limit.overrides]]` key for `tenant_id`.
pub fn tenant_rate_limit_key(tenant_id: &str) -> String {
    format!("tenant:{tenant_id}")
}

/// Per-tenant runtime quota, rate-limit, and cache-tier record (`SUP-113`,
/// `SUP-118`, `SUP-120`).
///
/// Field names match `proxy.toml` (`[[multi_tenancy.tenant_settings]]`,
/// `[multi_tenancy]`, and `[[rate_limit.overrides]]`), with serde aliases
/// preserving older or variant admin spellings.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct TenantQuota {
    /// Tenant identifier (`id` canonical; `tenant` / `tenant_id` accepted).
    #[serde(alias = "tenant", alias = "tenant_id")]
    pub id: String,
    /// Client-session cap (`max_clients` / `tenant_max_clients`).
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        alias = "max_clients_per_tenant"
    )]
    pub max_clients: Option<usize>,
    /// Active-query cap (`max_active_queries` / `tenant_max_active_queries`).
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        alias = "max_active_queries_per_tenant"
    )]
    pub max_active_queries: Option<usize>,
    /// Transaction-replay byte budget (`max_replay_bytes` / `tenant_max_replay_bytes`).
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        alias = "max_replay_bytes_per_tenant"
    )]
    pub max_replay_bytes: Option<usize>,
    /// Recovery-journal byte budget (`max_journal_bytes` / `tenant_max_journal_bytes`).
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        alias = "max_journal_bytes_per_tenant"
    )]
    pub max_journal_bytes: Option<usize>,
    /// Per-tenant cache tier (`cache_tier` / `tenant_cache_tiers`).
    #[serde(default, skip_serializing_if = "Option::is_none", alias = "tier")]
    pub cache_tier: Option<TenantCacheTier>,
    /// Per-tenant rate-limit override (`[[rate_limit.overrides]]` for `tenant:<id>`).
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        alias = "rate_limits"
    )]
    pub rate_limit: Option<TenantRateLimitQuota>,
}

impl TenantQuota {
    /// True when no quota, cache-tier, or rate-limit fields are populated.
    pub fn is_empty(&self) -> bool {
        self.max_clients.is_none()
            && self.max_active_queries.is_none()
            && self.max_replay_bytes.is_none()
            && self.max_journal_bytes.is_none()
            && self.cache_tier.is_none()
            && self
                .rate_limit
                .as_ref()
                .is_none_or(TenantRateLimitQuota::is_empty)
    }

    /// Apply this quota onto `config`, mutating `multi_tenancy` and
    /// `rate_limit.overrides` in place. Returns a human-readable list of
    /// applied changes.
    pub fn apply_to_config(
        &self,
        config: &mut ProxyConfig,
        require_known_tenant: bool,
    ) -> std::result::Result<Vec<String>, String> {
        if self.id.is_empty() {
            return Err("tenant id must not be empty".to_string());
        }
        if let Some(ref rl) = self.rate_limit {
            rl.validate()?;
        }
        let max_permits = tokio::sync::Semaphore::MAX_PERMITS;
        if self.max_clients.is_some_and(|v| v > max_permits) {
            return Err(format!("max_clients must be <= {max_permits}"));
        }
        if self.max_active_queries.is_some_and(|v| v > max_permits) {
            return Err(format!("max_active_queries must be <= {max_permits}"));
        }

        let knows = config.multi_tenancy.knows(&self.id);
        let touches_mt = self.max_clients.is_some()
            || self.max_active_queries.is_some()
            || self.max_replay_bytes.is_some()
            || self.max_journal_bytes.is_some()
            || self.cache_tier.is_some();

        if require_known_tenant && touches_mt && !knows {
            return Err(format!("unknown tenant id {:?}", self.id));
        }

        let mut changes = Vec::new();
        if knows && touches_mt {
            if let Some(spec) = config
                .multi_tenancy
                .tenant_settings
                .iter_mut()
                .find(|s| s.id == self.id)
            {
                apply_quota_to_spec(&mut changes, spec, self);
                // Avoid duplicate-key validation errors against the maps.
                if self.max_clients.is_some() {
                    config.multi_tenancy.tenant_max_clients.remove(&self.id);
                }
                if self.max_active_queries.is_some() {
                    config
                        .multi_tenancy
                        .tenant_max_active_queries
                        .remove(&self.id);
                }
                if self.max_replay_bytes.is_some() {
                    config
                        .multi_tenancy
                        .tenant_max_replay_bytes
                        .remove(&self.id);
                }
                if self.max_journal_bytes.is_some() {
                    config
                        .multi_tenancy
                        .tenant_max_journal_bytes
                        .remove(&self.id);
                }
                if self.cache_tier.is_some() {
                    config.multi_tenancy.tenant_cache_tiers.remove(&self.id);
                }
            } else {
                if let Some(mc) = self.max_clients {
                    let prev = config.multi_tenancy.client_cap(&self.id);
                    if prev != mc {
                        changes.push(format!("tenant[{}].max_clients: {prev} -> {mc}", self.id));
                    }
                    config
                        .multi_tenancy
                        .tenant_max_clients
                        .insert(self.id.clone(), mc);
                }
                if let Some(maq) = self.max_active_queries {
                    let prev = config.multi_tenancy.active_query_cap(&self.id);
                    if prev != maq {
                        changes.push(format!(
                            "tenant[{}].max_active_queries: {prev} -> {maq}",
                            self.id
                        ));
                    }
                    config
                        .multi_tenancy
                        .tenant_max_active_queries
                        .insert(self.id.clone(), maq);
                }
                if let Some(mrb) = self.max_replay_bytes {
                    let prev = config.multi_tenancy.replay_byte_cap(&self.id);
                    if prev != mrb {
                        changes.push(format!(
                            "tenant[{}].max_replay_bytes: {prev} -> {mrb}",
                            self.id
                        ));
                    }
                    config
                        .multi_tenancy
                        .tenant_max_replay_bytes
                        .insert(self.id.clone(), mrb);
                }
                if let Some(mjb) = self.max_journal_bytes {
                    let prev = config.multi_tenancy.journal_byte_cap(&self.id);
                    if prev != mjb {
                        changes.push(format!(
                            "tenant[{}].max_journal_bytes: {prev} -> {mjb}",
                            self.id
                        ));
                    }
                    config
                        .multi_tenancy
                        .tenant_max_journal_bytes
                        .insert(self.id.clone(), mjb);
                }
                if let Some(tier) = self.cache_tier {
                    let prev = config.multi_tenancy.cache_tier(&self.id);
                    if prev != tier {
                        changes.push(format!("tenant[{}].cache_tier: {prev} -> {tier}", self.id));
                    }
                    config
                        .multi_tenancy
                        .tenant_cache_tiers
                        .insert(self.id.clone(), tier);
                }
            }
        }

        if let Some(ref rl) = self.rate_limit {
            let key = tenant_rate_limit_key(&self.id);
            if rl.is_empty() {
                let before = config.rate_limit.overrides.len();
                config.rate_limit.overrides.retain(|o| o.key != key);
                if config.rate_limit.overrides.len() != before {
                    changes.push(format!("tenant[{}].rate_limit: cleared", self.id));
                }
            } else {
                let entry = rl.to_override_toml(&self.id);
                if let Some(existing) = config
                    .rate_limit
                    .overrides
                    .iter_mut()
                    .find(|o| o.key == key)
                {
                    if *existing != entry {
                        changes.push(format!("tenant[{}].rate_limit: updated", self.id));
                        *existing = entry;
                    }
                } else {
                    changes.push(format!("tenant[{}].rate_limit: set", self.id));
                    config.rate_limit.overrides.push(entry);
                }
            }
        }

        Ok(changes)
    }
}

fn apply_quota_to_spec(changes: &mut Vec<String>, spec: &mut TenantSpec, q: &TenantQuota) {
    if let Some(mc) = q.max_clients {
        let prev = spec.max_clients.unwrap_or(0);
        if prev != mc {
            changes.push(format!("tenant[{}].max_clients: {prev} -> {mc}", q.id));
        }
        spec.max_clients = Some(mc);
    }
    if let Some(maq) = q.max_active_queries {
        let prev = spec.max_active_queries.unwrap_or(0);
        if prev != maq {
            changes.push(format!(
                "tenant[{}].max_active_queries: {prev} -> {maq}",
                q.id
            ));
        }
        spec.max_active_queries = Some(maq);
    }
    if let Some(mrb) = q.max_replay_bytes {
        let prev = spec.max_replay_bytes.unwrap_or(0);
        if prev != mrb {
            changes.push(format!(
                "tenant[{}].max_replay_bytes: {prev} -> {mrb}",
                q.id
            ));
        }
        spec.max_replay_bytes = Some(mrb);
    }
    if let Some(mjb) = q.max_journal_bytes {
        let prev = spec.max_journal_bytes.unwrap_or(0);
        if prev != mjb {
            changes.push(format!(
                "tenant[{}].max_journal_bytes: {prev} -> {mjb}",
                q.id
            ));
        }
        spec.max_journal_bytes = Some(mjb);
    }
    if let Some(tier) = q.cache_tier {
        let prev = spec.cache_tier.unwrap_or_default();
        if prev != tier {
            changes.push(format!("tenant[{}].cache_tier: {prev} -> {tier}", q.id));
        }
        spec.cache_tier = Some(tier);
    }
}

/// On-disk persisted state for runtime `TenantQuota` overrides (`SUP-118`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TenantQuotaState {
    pub schema_version: u32,
    #[serde(default)]
    pub tenants: BTreeMap<String, TenantQuota>,
}

impl Default for TenantQuotaState {
    fn default() -> Self {
        Self {
            schema_version: TENANT_QUOTA_STATE_SCHEMA_VERSION,
            tenants: BTreeMap::new(),
        }
    }
}

impl TenantQuotaState {
    /// Extract all known tenants' effective quotas, cache tiers, and
    /// `tenant:<id>` rate-limit overrides from `config`.
    pub fn from_config(config: &ProxyConfig) -> Self {
        let mut tenants = BTreeMap::new();
        let mt = &config.multi_tenancy;
        for id in mt.tenant_ids() {
            let rl_key = tenant_rate_limit_key(id);
            let rate_limit = config
                .rate_limit
                .overrides
                .iter()
                .find(|o| o.key == rl_key)
                .map(TenantRateLimitQuota::from_override_toml);
            tenants.insert(
                id.to_string(),
                TenantQuota {
                    id: id.to_string(),
                    max_clients: Some(mt.client_cap(id)),
                    max_active_queries: Some(mt.active_query_cap(id)),
                    max_replay_bytes: Some(mt.replay_byte_cap(id)),
                    max_journal_bytes: Some(mt.journal_byte_cap(id)),
                    cache_tier: Some(mt.cache_tier(id)),
                    rate_limit,
                },
            );
        }
        // Also capture any `tenant:<id>` rate-limit overrides for dynamic tenants.
        for ov in &config.rate_limit.overrides {
            if let Some(id) = ov.key.strip_prefix("tenant:") {
                if !id.is_empty() && !tenants.contains_key(id) {
                    tenants.insert(
                        id.to_string(),
                        TenantQuota {
                            id: id.to_string(),
                            rate_limit: Some(TenantRateLimitQuota::from_override_toml(ov)),
                            ..Default::default()
                        },
                    );
                }
            }
        }
        Self {
            schema_version: TENANT_QUOTA_STATE_SCHEMA_VERSION,
            tenants,
        }
    }

    /// Load a persisted quota state file if it exists (`Ok(None)` if absent).
    pub fn load(path: &Path) -> Result<Option<Self>> {
        let raw = match std::fs::read_to_string(path) {
            Ok(s) => s,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(e) => {
                return Err(ProxyError::Config(format!(
                    "failed to read tenant quota state {}: {e}",
                    path.display()
                )))
            }
        };
        let mut state: Self = serde_json::from_str(&raw).map_err(|e| {
            ProxyError::Config(format!(
                "invalid tenant quota state JSON in {}: {e}",
                path.display()
            ))
        })?;
        if state.schema_version != TENANT_QUOTA_STATE_SCHEMA_VERSION {
            return Err(ProxyError::Config(format!(
                "unsupported tenant quota state schema_version {} in {} (expected {})",
                state.schema_version,
                path.display(),
                TENANT_QUOTA_STATE_SCHEMA_VERSION
            )));
        }
        for (key, quota) in &mut state.tenants {
            if quota.id.is_empty() {
                quota.id = key.clone();
            } else if quota.id != *key {
                return Err(ProxyError::Config(format!(
                    "tenant quota state {}: entry key {:?} does not match id {:?}",
                    path.display(),
                    key,
                    quota.id
                )));
            }
        }
        Ok(Some(state))
    }

    /// Atomically write the quota state to `path` using a `0600` sibling temp
    /// file, `sync_all`, and `rename`.
    pub fn save_atomic(&self, path: &Path) -> Result<()> {
        use std::io::Write;
        let parent = path
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."));
        if !parent.exists() {
            std::fs::create_dir_all(parent).map_err(|e| {
                ProxyError::Config(format!(
                    "failed to create parent directory for tenant quota state {}: {e}",
                    path.display()
                ))
            })?;
        }
        let mut payload = serde_json::to_string_pretty(self)?;
        payload.push('\n');

        let tmp_name = format!(
            ".{}.quota.{}.tmp",
            path.file_name()
                .and_then(|n| n.to_str())
                .unwrap_or("tenant-quotas.json"),
            uuid::Uuid::new_v4()
        );
        let tmp_path = parent.join(tmp_name);

        let write_res = (|| -> std::io::Result<()> {
            let mut opts = std::fs::OpenOptions::new();
            opts.create_new(true).write(true);
            #[cfg(unix)]
            {
                use std::os::unix::fs::OpenOptionsExt;
                opts.mode(0o600);
            }
            let mut file = opts.open(&tmp_path)?;
            file.write_all(payload.as_bytes())?;
            file.sync_all()?;
            Ok(())
        })();

        if let Err(e) = write_res {
            let _ = std::fs::remove_file(&tmp_path);
            return Err(ProxyError::Config(format!(
                "failed writing temp tenant quota state {}: {e}",
                tmp_path.display()
            )));
        }
        if let Err(e) = std::fs::rename(&tmp_path, path) {
            let _ = std::fs::remove_file(&tmp_path);
            return Err(ProxyError::Config(format!(
                "failed replacing tenant quota state {}: {e}",
                path.display()
            )));
        }
        Ok(())
    }

    /// Apply all persisted tenant entries onto `config`. Unknown tenants for
    /// `[multi_tenancy]` caps are skipped with a warning so removing a tenant
    /// from `proxy.toml` does not brick startup.
    pub fn apply_to_config(&self, config: &mut ProxyConfig) -> Result<usize> {
        let mut applied = 0usize;
        for (id, quota) in &self.tenants {
            if !config.multi_tenancy.knows(id) && quota.rate_limit.is_none() {
                tracing::warn!(
                    tenant = %id,
                    "skipping persisted tenant quota for tenant not configured in [multi_tenancy]"
                );
                continue;
            }
            let changes = quota.apply_to_config(config, false).map_err(|e| {
                ProxyError::Config(format!("persisted tenant quota for {id:?}: {e}"))
            })?;
            if !changes.is_empty() || config.multi_tenancy.knows(id) || quota.rate_limit.is_some() {
                applied += 1;
            }
        }
        config.validate()?;
        Ok(applied)
    }
}

/// Load and apply persisted `TenantQuotaState` from
/// `config.multi_tenancy.quota_state_path` (if configured and present on disk).
pub fn apply_persisted_state(config: &mut ProxyConfig) -> Result<usize> {
    let Some(path_str) = config.multi_tenancy.quota_state_path.clone() else {
        return Ok(0);
    };
    let Some(state) = TenantQuotaState::load(Path::new(&path_str))? else {
        return Ok(0);
    };
    state.apply_to_config(config)
}

/// Persist the current tenant quotas, cache tiers, and `tenant:<id>` rate-limit
/// overrides from `config` if `multi_tenancy.quota_state_path` is configured.
/// Returns `Ok(true)` if written to disk, `Ok(false)` if no state path is set.
pub fn persist_config_quotas(config: &ProxyConfig) -> Result<bool> {
    let Some(path_str) = config.multi_tenancy.quota_state_path.as_deref() else {
        return Ok(false);
    };
    let state = TenantQuotaState::from_config(config);
    state.save_atomic(Path::new(path_str))?;
    Ok(true)
}

/// Lock-free-fast-path runtime holder for per-tenant cache-tier policies
/// (`SUP-113`), shared between `ServerState` (data path) and `AdminState`.
#[derive(Debug)]
pub struct TenantRuntimeControls {
    default_tier: AtomicU8,
    /// True iff `default_tier != All` OR any per-tenant entry is `!= All`.
    /// When `false`, the data path skips locking completely (1 relaxed load).
    has_restrictions: AtomicBool,
    tiers: RwLock<HashMap<String, TenantCacheTier>>,
    quota_state_path: RwLock<Option<PathBuf>>,
}

impl Default for TenantRuntimeControls {
    fn default() -> Self {
        Self {
            default_tier: AtomicU8::new(TenantCacheTier::All.as_u8()),
            has_restrictions: AtomicBool::new(false),
            tiers: RwLock::new(HashMap::new()),
            quota_state_path: RwLock::new(None),
        }
    }
}

impl TenantRuntimeControls {
    /// Construct from initial `ProxyConfig`.
    pub fn from_config(config: &ProxyConfig) -> Self {
        let controls = Self::default();
        controls.sync_from_multi_tenancy(&config.multi_tenancy);
        controls
    }

    /// Synchronize default tier, per-tenant tiers, and state path from
    /// `[multi_tenancy]`.
    pub fn sync_from_multi_tenancy(&self, mt: &MultiTenancyToml) {
        let mut map = HashMap::new();
        for id in mt.tenant_ids() {
            let tier = mt.cache_tier(id);
            if tier != mt.default_cache_tier {
                map.insert(id.to_string(), tier);
            }
        }
        let restricted = mt.default_cache_tier != TenantCacheTier::All
            || map.values().any(|&t| t != TenantCacheTier::All);
        self.default_tier
            .store(mt.default_cache_tier.as_u8(), Ordering::Relaxed);
        *self.tiers.write() = map;
        self.has_restrictions.store(restricted, Ordering::Release);
        *self.quota_state_path.write() = mt.quota_state_path.as_deref().map(PathBuf::from);
    }

    /// Default cache tier in force.
    pub fn default_tier(&self) -> TenantCacheTier {
        TenantCacheTier::from_u8(self.default_tier.load(Ordering::Relaxed))
    }

    /// Resolve effective cache tier for `tenant` (`None` = session without a
    /// pinned tenant).
    ///
    /// Fast path when every tenant uses `TenantCacheTier::All`: one relaxed
    /// atomic load, zero locks, zero hash lookups.
    #[inline]
    pub fn effective_tier(&self, tenant: Option<&str>) -> TenantCacheTier {
        if !self.has_restrictions.load(Ordering::Acquire) {
            return TenantCacheTier::All;
        }
        let default = self.default_tier();
        let Some(id) = tenant else {
            return default;
        };
        self.tiers.read().get(id).copied().unwrap_or(default)
    }

    /// Update a single tenant's cache tier live (`None` clears the override).
    pub fn set_cache_tier(&self, tenant: &str, tier: Option<TenantCacheTier>) {
        let mut map = self.tiers.write();
        match tier {
            Some(t) => {
                map.insert(tenant.to_string(), t);
            }
            None => {
                map.remove(tenant);
            }
        }
        let restricted = self.default_tier() != TenantCacheTier::All
            || map.values().any(|&t| t != TenantCacheTier::All);
        self.has_restrictions.store(restricted, Ordering::Release);
    }

    /// Snapshot of all explicit per-tenant cache-tier overrides.
    pub fn overrides_snapshot(&self) -> BTreeMap<String, TenantCacheTier> {
        self.tiers
            .read()
            .iter()
            .map(|(k, &v)| (k.clone(), v))
            .collect()
    }

    /// Configured quota state path, if any.
    pub fn quota_state_path(&self) -> Option<PathBuf> {
        self.quota_state_path.read().clone()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_tmp;

    fn sample_config_with_tenants() -> ProxyConfig {
        let mut cfg = ProxyConfig::default();
        cfg.add_node("127.0.0.1:5432", "primary").unwrap();
        cfg.multi_tenancy.enabled = true;
        cfg.multi_tenancy.tenants = vec!["acme".into(), "globex".into()];
        cfg.multi_tenancy.max_clients_per_tenant = 10;
        cfg.multi_tenancy.max_active_queries_per_tenant = 5;
        cfg.multi_tenancy.max_replay_bytes_per_tenant = 1024;
        cfg.multi_tenancy.max_journal_bytes_per_tenant = 2048;
        cfg
    }

    #[test]
    fn quota_state_saves_atomically_with_0600_and_survives_restart() {
        let tmp = test_tmp::tempdir();
        let state_path = tmp.path().join("nested").join("tenant-quotas.json");

        let mut cfg = sample_config_with_tenants();
        cfg.multi_tenancy.quota_state_path = Some(state_path.to_string_lossy().into_owned());

        let quota = TenantQuota {
            id: "acme".into(),
            max_clients: Some(42),
            max_active_queries: Some(12),
            max_replay_bytes: Some(8192),
            max_journal_bytes: Some(16384),
            cache_tier: Some(TenantCacheTier::L1Only),
            rate_limit: Some(TenantRateLimitQuota {
                qps: Some(250),
                burst: Some(500),
                max_concurrent: Some(16),
                on_limit: Some(RateLimitExceededAction::Queue),
            }),
        };
        quota.apply_to_config(&mut cfg, true).unwrap();
        assert!(persist_config_quotas(&cfg).unwrap());
        assert!(state_path.exists());

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(&state_path).unwrap().permissions().mode() & 0o777;
            assert_eq!(mode, 0o600, "quota state file must be mode 0600");
        }

        // Simulate restart: load fresh config with only base defaults + quota_state_path.
        let mut restarted = sample_config_with_tenants();
        restarted.multi_tenancy.quota_state_path = Some(state_path.to_string_lossy().into_owned());
        let applied = restarted.apply_persisted_tenant_quotas().unwrap();
        assert_eq!(applied, 2);
        assert_eq!(restarted.multi_tenancy.client_cap("acme"), 42);
        assert_eq!(restarted.multi_tenancy.active_query_cap("acme"), 12);
        assert_eq!(restarted.multi_tenancy.replay_byte_cap("acme"), 8192);
        assert_eq!(restarted.multi_tenancy.journal_byte_cap("acme"), 16384);
        assert_eq!(
            restarted.multi_tenancy.cache_tier("acme"),
            TenantCacheTier::L1Only
        );
        let ov = restarted
            .rate_limit
            .overrides
            .iter()
            .find(|o| o.key == "tenant:acme")
            .expect("persisted rate limit override restored");
        assert_eq!(ov.qps, Some(250));
        assert_eq!(ov.burst, Some(500));
        assert_eq!(ov.max_concurrent, Some(16));
        assert_eq!(ov.on_limit, Some(RateLimitExceededAction::Queue));
    }

    #[test]
    fn quota_state_missing_file_is_noop_and_corrupt_file_errors() {
        let tmp = test_tmp::tempdir();
        let missing = tmp.path().join("absent.json");
        let mut cfg = sample_config_with_tenants();
        cfg.multi_tenancy.quota_state_path = Some(missing.to_string_lossy().into_owned());
        assert_eq!(cfg.apply_persisted_tenant_quotas().unwrap(), 0);

        let corrupt = tmp.path().join("corrupt.json");
        std::fs::write(&corrupt, "{ not json").unwrap();
        cfg.multi_tenancy.quota_state_path = Some(corrupt.to_string_lossy().into_owned());
        assert!(cfg.apply_persisted_tenant_quotas().is_err());
    }

    #[test]
    fn contract_alignment_accepts_canonical_and_legacy_aliases() {
        let raw = r#"{
            "tenant_id": "acme",
            "max_clients_per_tenant": 25,
            "max_active_queries_per_tenant": 7,
            "max_replay_bytes_per_tenant": 4096,
            "max_journal_bytes_per_tenant": 8192,
            "tier": "bypass",
            "rate_limits": {
                "default_qps": 90,
                "default_burst": 180,
                "default_concurrency": 6,
                "exceeded_action": "reject"
            }
        }"#;
        let parsed: TenantQuota = serde_json::from_str(raw).unwrap();
        assert_eq!(parsed.id, "acme");
        assert_eq!(parsed.max_clients, Some(25));
        assert_eq!(parsed.max_active_queries, Some(7));
        assert_eq!(parsed.max_replay_bytes, Some(4096));
        assert_eq!(parsed.max_journal_bytes, Some(8192));
        assert_eq!(parsed.cache_tier, Some(TenantCacheTier::Disabled));
        let rl = parsed.rate_limit.as_ref().unwrap();
        assert_eq!(rl.qps, Some(90));
        assert_eq!(rl.burst, Some(180));
        assert_eq!(rl.max_concurrent, Some(6));
        assert_eq!(rl.on_limit, Some(RateLimitExceededAction::Reject));

        // Serialization always emits canonical config-aligned names.
        let canonical = serde_json::to_value(&parsed).unwrap();
        assert_eq!(canonical["id"], "acme");
        assert_eq!(canonical["max_clients"], 25);
        assert_eq!(canonical["cache_tier"], "disabled");
        assert_eq!(canonical["rate_limit"]["qps"], 90);
        assert_eq!(canonical["rate_limit"]["on_limit"], "reject");
    }

    #[test]
    fn runtime_controls_fast_path_and_live_updates() {
        let cfg = sample_config_with_tenants();
        let controls = TenantRuntimeControls::from_config(&cfg);
        assert_eq!(controls.effective_tier(Some("acme")), TenantCacheTier::All);
        assert_eq!(controls.effective_tier(None), TenantCacheTier::All);

        controls.set_cache_tier("acme", Some(TenantCacheTier::Disabled));
        assert_eq!(
            controls.effective_tier(Some("acme")),
            TenantCacheTier::Disabled
        );
        assert_eq!(
            controls.effective_tier(Some("globex")),
            TenantCacheTier::All
        );

        controls.set_cache_tier("acme", None);
        assert_eq!(controls.effective_tier(Some("acme")), TenantCacheTier::All);
    }
}
