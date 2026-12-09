//! Live on-the-fly hot control plane (`GET/POST /api/admin/tune`, `POST /api/admin/tune/undo`).
//!
//! Applies tunable configuration patches live to in-memory runtime structures
//! (`Persist: false`, default on `Enter` in `heliosdb-proxy top`), or applies
//! AND surgically persists touched TOML keys to `proxy.toml` atomically
//! (`Persist: true`, triggered on `Ctrl+S`), keeping a bounded undo stack.

use super::{AdminState, ConfigSnapshot};
use crate::config::{
    ProxyConfig, RateLimitExceededAction, StandbyReads, Strategy, TenantSpec, TrMode,
};
use chrono::Utc;
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::Arc;

const MAX_TUNE_HISTORY: usize = 32;

/// Request body for `POST /api/admin/tune`.
#[derive(Debug, Clone, Deserialize, Default)]
#[serde(default)]
pub struct TuneRequest {
    #[serde(flatten)]
    pub patch: TunePatch,
    /// When `false` (default), apply ephemerally in RAM only (reverts on restart).
    /// When `true`, also patch and atomically write the running `proxy.toml`.
    pub persist: bool,
}

/// Optional per-tenant live cap patch.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct TenantCapPatch {
    pub id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_clients: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_active_queries: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_replay_bytes: Option<usize>,
}

/// Partial patch over runtime-tunable parameters. Only `Some(...)` fields are
/// modified; `None` fields stay unchanged.
#[derive(Debug, Clone, Serialize, Deserialize, Default, PartialEq)]
#[serde(default)]
pub struct TunePatch {
    // ── Routing & HA ───────────────────────────────────────────────────────
    pub read_write_split: Option<bool>,
    pub read_strategy: Option<Strategy>,
    pub standby_reads: Option<StandbyReads>,
    pub read_your_writes_ms: Option<u64>,
    pub latency_threshold_ms: Option<u64>,
    pub lag_routing_enabled: Option<bool>,
    pub max_lag_bytes: Option<u64>,
    pub ryw_window_ms: Option<u64>,
    pub write_timeout_secs: Option<u64>,
    pub tr_enabled: Option<bool>,
    pub tr_mode: Option<TrMode>,
    pub health_check_interval_secs: Option<u64>,

    // ── Rate Limiting & Multi-Tenancy ─────────────────────────────────────
    pub rate_limit_qps: Option<u32>,
    pub rate_limit_burst: Option<u32>,
    pub rate_limit_max_concurrent: Option<u32>,
    pub rate_limit_on_limit: Option<String>,
    pub tenant_caps: Option<Vec<TenantCapPatch>>,

    // ── Circuit Breaker ────────────────────────────────────────────────────
    pub circuit_failure_threshold: Option<u32>,
    pub circuit_open_secs: Option<u64>,
    pub circuit_adaptive_enabled: Option<bool>,
    pub circuit_adaptive_sigma: Option<f64>,

    // ── Cache & Analytics ──────────────────────────────────────────────────
    pub max_cacheable_response_bytes: Option<usize>,
    pub slow_query_ms: Option<u64>,
    pub analytics_sample_rate: Option<f64>,
    pub expose_query_text: Option<bool>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TenantCapSnapshot {
    pub id: String,
    pub max_clients: usize,
    pub max_active_queries: usize,
    pub max_replay_bytes: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TuneCurrentSnapshot {
    pub read_write_split: bool,
    pub read_strategy: Strategy,
    pub standby_reads: StandbyReads,
    pub read_your_writes_ms: u64,
    pub latency_threshold_ms: u64,
    pub lag_routing_enabled: bool,
    pub max_lag_bytes: u64,
    pub ryw_window_ms: u64,
    pub write_timeout_secs: u64,
    pub tr_enabled: bool,
    pub tr_mode: TrMode,
    pub health_check_interval_secs: u64,
    pub rate_limit_enabled: bool,
    pub rate_limit_qps: u32,
    pub rate_limit_burst: u32,
    pub rate_limit_max_concurrent: u32,
    pub rate_limit_on_limit: RateLimitExceededAction,
    pub circuit_breaker_enabled: bool,
    pub circuit_failure_threshold: u32,
    pub circuit_open_secs: u64,
    pub circuit_adaptive_enabled: bool,
    pub circuit_adaptive_sigma: f64,
    pub max_cacheable_response_bytes: usize,
    pub analytics_enabled: bool,
    pub slow_query_ms: u64,
    pub analytics_sample_rate: f64,
    pub expose_query_text: bool,
    pub tenants: Vec<TenantCapSnapshot>,
}

#[derive(Debug, Clone, Serialize)]
pub struct TuneHistorySummary {
    pub id: u64,
    pub applied_at: String,
    pub persisted: bool,
    pub changes: Vec<String>,
    pub config_sha256: String,
}

struct TuneHistoryEntry {
    id: u64,
    applied_at: String,
    changes: Vec<String>,
    persisted: bool,
    prev_config: ProxyConfig,
    prev_raw_toml: Option<String>,
    config_sha256: String,
}

/// Bounded undo ring + optional `proxy.toml` disk path attached to `AdminState`.
pub struct TuneHistory {
    entries: Mutex<TuneHistoryState>,
}

struct TuneHistoryState {
    next_id: u64,
    ring: VecDeque<TuneHistoryEntry>,
}

impl Default for TuneHistory {
    fn default() -> Self {
        Self::new()
    }
}

impl TuneHistory {
    pub fn new() -> Self {
        Self {
            entries: Mutex::new(TuneHistoryState {
                next_id: 1,
                ring: VecDeque::with_capacity(MAX_TUNE_HISTORY),
            }),
        }
    }

    fn push(
        &self,
        changes: Vec<String>,
        persisted: bool,
        prev_config: ProxyConfig,
        prev_raw_toml: Option<String>,
        config_sha256: String,
    ) -> u64 {
        let mut g = self.entries.lock();
        let id = g.next_id;
        g.next_id += 1;
        if g.ring.len() >= MAX_TUNE_HISTORY {
            g.ring.pop_front();
        }
        g.ring.push_back(TuneHistoryEntry {
            id,
            applied_at: Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true),
            changes,
            persisted,
            prev_config,
            prev_raw_toml,
            config_sha256,
        });
        id
    }

    fn pop(&self) -> Option<TuneHistoryEntry> {
        self.entries.lock().ring.pop_back()
    }

    fn restore(&self, entry: TuneHistoryEntry) {
        let mut g = self.entries.lock();
        if g.ring.len() >= MAX_TUNE_HISTORY {
            g.ring.pop_front();
        }
        g.ring.push_back(entry);
    }

    fn summaries(&self, limit: usize) -> Vec<TuneHistorySummary> {
        let g = self.entries.lock();
        g.ring
            .iter()
            .rev()
            .take(limit)
            .map(|e| TuneHistorySummary {
                id: e.id,
                applied_at: e.applied_at.clone(),
                persisted: e.persisted,
                changes: e.changes.clone(),
                config_sha256: e.config_sha256.clone(),
            })
            .collect()
    }

    fn len(&self) -> usize {
        self.entries.lock().ring.len()
    }
}

impl TunePatch {
    /// True if no fields are set in this patch.
    pub fn is_empty(&self) -> bool {
        self.read_write_split.is_none()
            && self.read_strategy.is_none()
            && self.standby_reads.is_none()
            && self.read_your_writes_ms.is_none()
            && self.latency_threshold_ms.is_none()
            && self.lag_routing_enabled.is_none()
            && self.max_lag_bytes.is_none()
            && self.ryw_window_ms.is_none()
            && self.write_timeout_secs.is_none()
            && self.tr_enabled.is_none()
            && self.tr_mode.is_none()
            && self.health_check_interval_secs.is_none()
            && self.rate_limit_qps.is_none()
            && self.rate_limit_burst.is_none()
            && self.rate_limit_max_concurrent.is_none()
            && self.rate_limit_on_limit.is_none()
            && self.tenant_caps.as_ref().is_none_or(Vec::is_empty)
            && self.circuit_failure_threshold.is_none()
            && self.circuit_open_secs.is_none()
            && self.circuit_adaptive_enabled.is_none()
            && self.circuit_adaptive_sigma.is_none()
            && self.max_cacheable_response_bytes.is_none()
            && self.slow_query_ms.is_none()
            && self.analytics_sample_rate.is_none()
            && self.expose_query_text.is_none()
    }
}

fn parse_exceeded_action(raw: &str) -> std::result::Result<RateLimitExceededAction, String> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "reject" => Ok(RateLimitExceededAction::Reject),
        "queue" => Ok(RateLimitExceededAction::Queue),
        "throttle" => Ok(RateLimitExceededAction::Throttle),
        other => Err(format!(
            "rate_limit_on_limit must be 'reject', 'queue', or 'throttle', got {other:?}"
        )),
    }
}

fn validate_patch(patch: &TunePatch) -> std::result::Result<(), String> {
    if patch.rate_limit_qps == Some(0) {
        return Err("rate_limit_qps must be >= 1".to_string());
    }
    if patch.rate_limit_burst == Some(0) {
        return Err("rate_limit_burst must be >= 1".to_string());
    }
    if let Some(ref action) = patch.rate_limit_on_limit {
        parse_exceeded_action(action)?;
    }
    if patch.circuit_failure_threshold == Some(0) {
        return Err("circuit_failure_threshold must be >= 1".to_string());
    }
    if let Some(sigma) = patch.circuit_adaptive_sigma {
        if !sigma.is_finite() || sigma < 0.0 {
            return Err("circuit_adaptive_sigma must be finite and >= 0".to_string());
        }
    }
    if patch.write_timeout_secs == Some(0) {
        return Err("write_timeout_secs must be >= 1".to_string());
    }
    if patch.health_check_interval_secs == Some(0) {
        return Err("health.check_interval_secs must be >= 1".to_string());
    }
    if patch.max_cacheable_response_bytes == Some(0) {
        return Err("max_cacheable_response_bytes must be >= 1".to_string());
    }
    if let Some(rate) = patch.analytics_sample_rate {
        if !rate.is_finite() || !(0.0..=1.0).contains(&rate) {
            return Err("analytics_sample_rate must be between 0.0 and 1.0".to_string());
        }
    }
    Ok(())
}

/// Apply `patch` onto a cloned `ProxyConfig`, returning a human-readable list of
/// changed keys. Validates both patch invariants and `ProxyConfig::validate()`.
pub fn apply_patch_to_config(
    cfg: &mut ProxyConfig,
    patch: &TunePatch,
) -> std::result::Result<Vec<String>, String> {
    validate_patch(patch)?;
    let mut changes = Vec::new();

    if let Some(v) = patch.read_write_split {
        if cfg.load_balancer.read_write_split != v {
            changes.push(format!(
                "load_balancer.read_write_split: {} -> {v}",
                cfg.load_balancer.read_write_split
            ));
            cfg.load_balancer.read_write_split = v;
        }
    }
    if let Some(v) = patch.read_strategy {
        if cfg.load_balancer.read_strategy != v {
            changes.push(format!(
                "load_balancer.read_strategy: {:?} -> {:?}",
                cfg.load_balancer.read_strategy, v
            ));
            cfg.load_balancer.read_strategy = v;
        }
    }
    if let Some(v) = patch.standby_reads {
        if cfg.load_balancer.standby_reads != v {
            changes.push(format!(
                "load_balancer.standby_reads: {:?} -> {:?}",
                cfg.load_balancer.standby_reads, v
            ));
            cfg.load_balancer.standby_reads = v;
        }
    }
    if let Some(v) = patch.read_your_writes_ms {
        if cfg.load_balancer.read_your_writes_ms != v {
            changes.push(format!(
                "load_balancer.read_your_writes_ms: {} -> {v}",
                cfg.load_balancer.read_your_writes_ms
            ));
            cfg.load_balancer.read_your_writes_ms = v;
        }
    }
    if let Some(v) = patch.latency_threshold_ms {
        if cfg.load_balancer.latency_threshold_ms != v {
            changes.push(format!(
                "load_balancer.latency_threshold_ms: {} -> {v}",
                cfg.load_balancer.latency_threshold_ms
            ));
            cfg.load_balancer.latency_threshold_ms = v;
        }
    }
    if let Some(v) = patch.lag_routing_enabled {
        if cfg.lag_routing.enabled != v {
            changes.push(format!(
                "lag_routing.enabled: {} -> {v}",
                cfg.lag_routing.enabled
            ));
            cfg.lag_routing.enabled = v;
        }
    }
    if let Some(v) = patch.max_lag_bytes {
        if cfg.lag_routing.max_lag_bytes != v {
            changes.push(format!(
                "lag_routing.max_lag_bytes: {} -> {v}",
                cfg.lag_routing.max_lag_bytes
            ));
            cfg.lag_routing.max_lag_bytes = v;
        }
    }
    if let Some(v) = patch.ryw_window_ms {
        if cfg.lag_routing.ryw_window_ms != v {
            changes.push(format!(
                "lag_routing.ryw_window_ms: {} -> {v}",
                cfg.lag_routing.ryw_window_ms
            ));
            cfg.lag_routing.ryw_window_ms = v;
        }
    }
    if let Some(v) = patch.write_timeout_secs {
        if cfg.write_timeout_secs != v {
            changes.push(format!(
                "write_timeout_secs: {} -> {v}",
                cfg.write_timeout_secs
            ));
            cfg.write_timeout_secs = v;
        }
    }
    if let Some(v) = patch.tr_enabled {
        if cfg.tr_enabled != v {
            changes.push(format!("tr_enabled: {} -> {v}", cfg.tr_enabled));
            cfg.tr_enabled = v;
        }
    }
    if let Some(v) = patch.tr_mode {
        if cfg.tr_mode != v {
            changes.push(format!("tr_mode: {:?} -> {:?}", cfg.tr_mode, v));
            cfg.tr_mode = v;
        }
    }
    if let Some(v) = patch.health_check_interval_secs {
        if cfg.health.check_interval_secs != v {
            changes.push(format!(
                "health.check_interval_secs: {} -> {v}",
                cfg.health.check_interval_secs
            ));
            cfg.health.check_interval_secs = v;
        }
    }

    if let Some(v) = patch.rate_limit_qps {
        if cfg.rate_limit.default_qps != v {
            changes.push(format!(
                "rate_limit.default_qps: {} -> {v}",
                cfg.rate_limit.default_qps
            ));
            cfg.rate_limit.default_qps = v;
        }
    }
    if let Some(v) = patch.rate_limit_burst {
        if cfg.rate_limit.default_burst != v {
            changes.push(format!(
                "rate_limit.default_burst: {} -> {v}",
                cfg.rate_limit.default_burst
            ));
            cfg.rate_limit.default_burst = v;
        }
    }
    if let Some(v) = patch.rate_limit_max_concurrent {
        if cfg.rate_limit.max_concurrent != v {
            changes.push(format!(
                "rate_limit.max_concurrent: {} -> {v}",
                cfg.rate_limit.max_concurrent
            ));
            cfg.rate_limit.max_concurrent = v;
        }
    }
    if let Some(ref raw_action) = patch.rate_limit_on_limit {
        let parsed = parse_exceeded_action(raw_action)?;
        if cfg.rate_limit.on_limit != parsed {
            changes.push(format!(
                "rate_limit.on_limit: {:?} -> {:?}",
                cfg.rate_limit.on_limit, parsed
            ));
            cfg.rate_limit.on_limit = parsed;
        }
    }

    if let Some(ref cap_patches) = patch.tenant_caps {
        for cp in cap_patches {
            if !cfg.multi_tenancy.knows(&cp.id) {
                return Err(format!("unknown tenant id {:?}", cp.id));
            }
            if let Some(spec) = cfg
                .multi_tenancy
                .tenant_settings
                .iter_mut()
                .find(|s| s.id == cp.id)
            {
                apply_cap_to_spec(&mut changes, spec, cp);
            } else {
                if let Some(mc) = cp.max_clients {
                    let prev = cfg
                        .multi_tenancy
                        .tenant_max_clients
                        .get(&cp.id)
                        .copied()
                        .unwrap_or(cfg.multi_tenancy.max_clients_per_tenant);
                    if prev != mc {
                        changes.push(format!("tenant[{}].max_clients: {prev} -> {mc}", cp.id));
                        cfg.multi_tenancy
                            .tenant_max_clients
                            .insert(cp.id.clone(), mc);
                    }
                }
                if let Some(maq) = cp.max_active_queries {
                    let prev = cfg
                        .multi_tenancy
                        .tenant_max_active_queries
                        .get(&cp.id)
                        .copied()
                        .unwrap_or(cfg.multi_tenancy.max_active_queries_per_tenant);
                    if prev != maq {
                        changes.push(format!(
                            "tenant[{}].max_active_queries: {prev} -> {maq}",
                            cp.id
                        ));
                        cfg.multi_tenancy
                            .tenant_max_active_queries
                            .insert(cp.id.clone(), maq);
                    }
                }
                if let Some(mrb) = cp.max_replay_bytes {
                    let prev = cfg
                        .multi_tenancy
                        .tenant_max_replay_bytes
                        .get(&cp.id)
                        .copied()
                        .unwrap_or(cfg.multi_tenancy.max_replay_bytes_per_tenant);
                    if prev != mrb {
                        changes.push(format!(
                            "tenant[{}].max_replay_bytes: {prev} -> {mrb}",
                            cp.id
                        ));
                        cfg.multi_tenancy
                            .tenant_max_replay_bytes
                            .insert(cp.id.clone(), mrb);
                    }
                }
            }
        }
    }

    if let Some(v) = patch.circuit_failure_threshold {
        if cfg.circuit_breaker.failure_threshold != v {
            changes.push(format!(
                "circuit_breaker.failure_threshold: {} -> {v}",
                cfg.circuit_breaker.failure_threshold
            ));
            cfg.circuit_breaker.failure_threshold = v;
        }
    }
    if let Some(v) = patch.circuit_open_secs {
        if cfg.circuit_breaker.open_secs != v {
            changes.push(format!(
                "circuit_breaker.open_secs: {} -> {v}",
                cfg.circuit_breaker.open_secs
            ));
            cfg.circuit_breaker.open_secs = v;
        }
    }
    if let Some(v) = patch.circuit_adaptive_enabled {
        if cfg.circuit_breaker.adaptive_enabled != v {
            changes.push(format!(
                "circuit_breaker.adaptive_enabled: {} -> {v}",
                cfg.circuit_breaker.adaptive_enabled
            ));
            cfg.circuit_breaker.adaptive_enabled = v;
        }
    }
    if let Some(v) = patch.circuit_adaptive_sigma {
        if (cfg.circuit_breaker.adaptive_sigma - v).abs() > f64::EPSILON {
            changes.push(format!(
                "circuit_breaker.adaptive_sigma: {} -> {v}",
                cfg.circuit_breaker.adaptive_sigma
            ));
            cfg.circuit_breaker.adaptive_sigma = v;
        }
    }

    if let Some(v) = patch.max_cacheable_response_bytes {
        if cfg.cache.max_cacheable_response_bytes != v {
            changes.push(format!(
                "cache.max_cacheable_response_bytes: {} -> {v}",
                cfg.cache.max_cacheable_response_bytes
            ));
            cfg.cache.max_cacheable_response_bytes = v;
        }
    }
    if let Some(v) = patch.slow_query_ms {
        let cur = cfg.analytics.effective_slow_query_ms();
        if cur != v {
            changes.push(format!("analytics.slow_query_ms: {cur} -> {v}"));
        }
        cfg.analytics.slow_query_ms = v;
        if cfg.analytics.slow_query.threshold_ms.is_some() {
            cfg.analytics.slow_query.threshold_ms = Some(v);
        }
    }
    if let Some(v) = patch.analytics_sample_rate {
        let enable_sampling = v < 1.0;
        if (cfg.analytics.sampling.rate - v).abs() > f64::EPSILON
            || cfg.analytics.sampling.enabled != enable_sampling
        {
            changes.push(format!(
                "analytics.sampling.rate: {} -> {v}",
                cfg.analytics.sampling.rate
            ));
        }
        cfg.analytics.sampling.rate = v;
        cfg.analytics.sampling.enabled = enable_sampling;
    }
    if let Some(v) = patch.expose_query_text {
        if cfg.analytics.expose_query_text != v {
            changes.push(format!(
                "analytics.expose_query_text: {} -> {v}",
                cfg.analytics.expose_query_text
            ));
            cfg.analytics.expose_query_text = v;
        }
    }

    cfg.validate().map_err(|e| e.to_string())?;
    Ok(changes)
}

fn apply_cap_to_spec(changes: &mut Vec<String>, spec: &mut TenantSpec, cp: &TenantCapPatch) {
    if let Some(mc) = cp.max_clients {
        let prev = spec.max_clients.unwrap_or(0);
        if prev != mc {
            changes.push(format!("tenant[{}].max_clients: {prev} -> {mc}", cp.id));
            spec.max_clients = Some(mc);
        }
    }
    if let Some(maq) = cp.max_active_queries {
        let prev = spec.max_active_queries.unwrap_or(0);
        if prev != maq {
            changes.push(format!(
                "tenant[{}].max_active_queries: {prev} -> {maq}",
                cp.id
            ));
            spec.max_active_queries = Some(maq);
        }
    }
    if let Some(mrb) = cp.max_replay_bytes {
        let prev = spec.max_replay_bytes.unwrap_or(0);
        if prev != mrb {
            changes.push(format!(
                "tenant[{}].max_replay_bytes: {prev} -> {mrb}",
                cp.id
            ));
            spec.max_replay_bytes = Some(mrb);
        }
    }
}

/// Surgically apply ONLY the patched fields onto the parsed `toml::Value` tree so
/// unrelated sections, `${ENV}` placeholders, and skipped secrets stay intact.
pub fn patch_raw_toml(raw: &str, patch: &TunePatch) -> std::result::Result<String, String> {
    let mut doc: toml::Value =
        toml::from_str(raw).map_err(|e| format!("failed to parse proxy.toml: {e}"))?;
    let root = doc
        .as_table_mut()
        .ok_or_else(|| "proxy.toml root must be a TOML table".to_string())?;

    let ensure_table = |tbl: &mut toml::map::Map<String, toml::Value>,
                        name: &str|
     -> std::result::Result<(), String> {
        match tbl.get(name) {
            Some(toml::Value::Table(_)) => Ok(()),
            Some(_) => Err(format!("TOML key [{name}] exists but is not a table")),
            None => {
                tbl.insert(name.to_string(), toml::Value::Table(Default::default()));
                Ok(())
            }
        }
    };

    if let Some(v) = patch.write_timeout_secs {
        root.insert("write_timeout_secs".into(), toml::Value::Integer(v as i64));
    }
    if let Some(v) = patch.tr_enabled {
        root.insert("tr_enabled".into(), toml::Value::Boolean(v));
    }
    if let Some(v) = patch.tr_mode {
        if let Ok(toml::Value::String(s)) = toml::Value::try_from(v) {
            root.insert("tr_mode".into(), toml::Value::String(s));
        }
    }

    if patch.read_write_split.is_some()
        || patch.read_strategy.is_some()
        || patch.standby_reads.is_some()
        || patch.read_your_writes_ms.is_some()
        || patch.latency_threshold_ms.is_some()
    {
        ensure_table(root, "load_balancer")?;
        if let Some(toml::Value::Table(lb)) = root.get_mut("load_balancer") {
            if let Some(v) = patch.read_write_split {
                lb.insert("read_write_split".into(), toml::Value::Boolean(v));
            }
            if let Some(v) = patch.read_strategy {
                if let Ok(val) = toml::Value::try_from(v) {
                    lb.insert("read_strategy".into(), val);
                }
            }
            if let Some(v) = patch.standby_reads {
                if let Ok(val) = toml::Value::try_from(v) {
                    lb.insert("standby_reads".into(), val);
                }
            }
            if let Some(v) = patch.read_your_writes_ms {
                lb.insert("read_your_writes_ms".into(), toml::Value::Integer(v as i64));
            }
            if let Some(v) = patch.latency_threshold_ms {
                lb.insert(
                    "latency_threshold_ms".into(),
                    toml::Value::Integer(v as i64),
                );
            }
        }
    }

    if patch.lag_routing_enabled.is_some()
        || patch.max_lag_bytes.is_some()
        || patch.ryw_window_ms.is_some()
    {
        ensure_table(root, "lag_routing")?;
        if let Some(toml::Value::Table(lr)) = root.get_mut("lag_routing") {
            if let Some(v) = patch.lag_routing_enabled {
                lr.insert("enabled".into(), toml::Value::Boolean(v));
            }
            if let Some(v) = patch.max_lag_bytes {
                lr.insert("max_lag_bytes".into(), toml::Value::Integer(v as i64));
            }
            if let Some(v) = patch.ryw_window_ms {
                lr.insert("ryw_window_ms".into(), toml::Value::Integer(v as i64));
            }
        }
    }

    if let Some(v) = patch.health_check_interval_secs {
        ensure_table(root, "health")?;
        if let Some(toml::Value::Table(h)) = root.get_mut("health") {
            h.insert("check_interval_secs".into(), toml::Value::Integer(v as i64));
        }
    }

    if patch.rate_limit_qps.is_some()
        || patch.rate_limit_burst.is_some()
        || patch.rate_limit_max_concurrent.is_some()
        || patch.rate_limit_on_limit.is_some()
    {
        ensure_table(root, "rate_limit")?;
        if let Some(toml::Value::Table(rl)) = root.get_mut("rate_limit") {
            if let Some(v) = patch.rate_limit_qps {
                rl.insert("default_qps".into(), toml::Value::Integer(v as i64));
            }
            if let Some(v) = patch.rate_limit_burst {
                rl.insert("default_burst".into(), toml::Value::Integer(v as i64));
            }
            if let Some(v) = patch.rate_limit_max_concurrent {
                let key = if rl.contains_key("default_concurrency")
                    && !rl.contains_key("max_concurrent")
                {
                    "default_concurrency"
                } else {
                    "max_concurrent"
                };
                rl.insert(key.into(), toml::Value::Integer(v as i64));
            }
            if let Some(ref action_str) = patch.rate_limit_on_limit {
                let action = parse_exceeded_action(action_str)?;
                if let Ok(val) = toml::Value::try_from(action) {
                    let key = if rl.contains_key("exceeded_action") && !rl.contains_key("on_limit")
                    {
                        "exceeded_action"
                    } else {
                        "on_limit"
                    };
                    rl.insert(key.into(), val);
                }
            }
        }
    }

    if let Some(ref cap_patches) = patch.tenant_caps {
        ensure_table(root, "multi_tenancy")?;
        if let Some(toml::Value::Table(mt)) = root.get_mut("multi_tenancy") {
            for cp in cap_patches {
                let mut updated_settings = false;
                if let Some(toml::Value::Array(arr)) = mt.get_mut("tenant_settings") {
                    for entry in arr.iter_mut() {
                        if let Some(tbl) = entry.as_table_mut() {
                            if tbl.get("id").and_then(|v| v.as_str()) == Some(cp.id.as_str()) {
                                if let Some(mc) = cp.max_clients {
                                    tbl.insert(
                                        "max_clients".into(),
                                        toml::Value::Integer(mc as i64),
                                    );
                                }
                                if let Some(maq) = cp.max_active_queries {
                                    tbl.insert(
                                        "max_active_queries".into(),
                                        toml::Value::Integer(maq as i64),
                                    );
                                }
                                if let Some(mrb) = cp.max_replay_bytes {
                                    tbl.insert(
                                        "max_replay_bytes".into(),
                                        toml::Value::Integer(mrb as i64),
                                    );
                                }
                                updated_settings = true;
                                break;
                            }
                        }
                    }
                }
                if !updated_settings {
                    for (sub_table, val) in [
                        ("tenant_max_clients", cp.max_clients),
                        ("tenant_max_active_queries", cp.max_active_queries),
                        ("tenant_max_replay_bytes", cp.max_replay_bytes),
                    ] {
                        if let Some(v) = val {
                            ensure_table(mt, sub_table)?;
                            if let Some(toml::Value::Table(sub)) = mt.get_mut(sub_table) {
                                sub.insert(cp.id.clone(), toml::Value::Integer(v as i64));
                            }
                        }
                    }
                }
            }
        }
    }

    if patch.circuit_failure_threshold.is_some()
        || patch.circuit_open_secs.is_some()
        || patch.circuit_adaptive_enabled.is_some()
        || patch.circuit_adaptive_sigma.is_some()
    {
        ensure_table(root, "circuit_breaker")?;
        if let Some(toml::Value::Table(cb)) = root.get_mut("circuit_breaker") {
            if let Some(v) = patch.circuit_failure_threshold {
                cb.insert("failure_threshold".into(), toml::Value::Integer(v as i64));
            }
            if let Some(v) = patch.circuit_open_secs {
                let key = if cb.contains_key("cooldown_secs") && !cb.contains_key("open_secs") {
                    "cooldown_secs"
                } else {
                    "open_secs"
                };
                cb.insert(key.into(), toml::Value::Integer(v as i64));
            }
            if let Some(v) = patch.circuit_adaptive_enabled {
                cb.insert("adaptive_enabled".into(), toml::Value::Boolean(v));
            }
            if let Some(v) = patch.circuit_adaptive_sigma {
                cb.insert("adaptive_sigma".into(), toml::Value::Float(v));
            }
        }
    }

    if let Some(v) = patch.max_cacheable_response_bytes {
        ensure_table(root, "cache")?;
        if let Some(toml::Value::Table(c)) = root.get_mut("cache") {
            c.insert(
                "max_cacheable_response_bytes".into(),
                toml::Value::Integer(v as i64),
            );
        }
    }

    if patch.slow_query_ms.is_some()
        || patch.analytics_sample_rate.is_some()
        || patch.expose_query_text.is_some()
    {
        ensure_table(root, "analytics")?;
        if let Some(toml::Value::Table(a)) = root.get_mut("analytics") {
            if let Some(v) = patch.slow_query_ms {
                a.insert("slow_query_ms".into(), toml::Value::Integer(v as i64));
                if let Some(toml::Value::Table(sq)) = a.get_mut("slow_query") {
                    if sq.contains_key("threshold_ms") {
                        sq.insert("threshold_ms".into(), toml::Value::Integer(v as i64));
                    }
                }
            }
            if let Some(v) = patch.analytics_sample_rate {
                ensure_table(a, "sampling")?;
                if let Some(toml::Value::Table(s)) = a.get_mut("sampling") {
                    s.insert("enabled".into(), toml::Value::Boolean(v < 1.0));
                    s.insert("rate".into(), toml::Value::Float(v));
                }
            }
            if let Some(v) = patch.expose_query_text {
                a.insert("expose_query_text".into(), toml::Value::Boolean(v));
            }
        }
    }

    let rendered =
        toml::to_string_pretty(&doc).map_err(|e| format!("failed to serialize proxy.toml: {e}"))?;
    ProxyConfig::from_toml_str(&rendered).map_err(|e| format!("persisted config invalid: {e}"))?;
    Ok(rendered)
}

fn atomic_write_toml(path: &Path, contents: &str) -> std::result::Result<(), String> {
    use std::io::Write;
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    let tmp_name = format!(
        ".{}.tune.{}.tmp",
        path.file_name()
            .and_then(|n| n.to_str())
            .unwrap_or("proxy.toml"),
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
        file.write_all(contents.as_bytes())?;
        file.sync_all()?;
        Ok(())
    })();

    if let Err(e) = write_res {
        let _ = std::fs::remove_file(&tmp_path);
        return Err(format!(
            "failed writing temp config {}: {e}",
            tmp_path.display()
        ));
    }
    if let Err(e) = std::fs::rename(&tmp_path, path) {
        let _ = std::fs::remove_file(&tmp_path);
        return Err(format!("failed replacing {}: {e}", path.display()));
    }
    Ok(())
}

/// Snapshot current tunable values for `GET /api/admin/tune`.
pub fn current_snapshot(cfg: &ProxyConfig) -> TuneCurrentSnapshot {
    let mt = &cfg.multi_tenancy;
    let mut tenants_map: BTreeMap<String, TenantCapSnapshot> = BTreeMap::new();
    for id in mt.tenant_ids() {
        let spec = mt.tenant_settings.iter().find(|s| s.id == id);
        let max_clients = spec
            .and_then(|s| s.max_clients)
            .or_else(|| mt.tenant_max_clients.get(id).copied())
            .unwrap_or(mt.max_clients_per_tenant);
        let max_active_queries = spec
            .and_then(|s| s.max_active_queries)
            .or_else(|| mt.tenant_max_active_queries.get(id).copied())
            .unwrap_or(mt.max_active_queries_per_tenant);
        let max_replay_bytes = spec
            .and_then(|s| s.max_replay_bytes)
            .or_else(|| mt.tenant_max_replay_bytes.get(id).copied())
            .unwrap_or(mt.max_replay_bytes_per_tenant);
        tenants_map.insert(
            id.to_string(),
            TenantCapSnapshot {
                id: id.to_string(),
                max_clients,
                max_active_queries,
                max_replay_bytes,
            },
        );
    }

    TuneCurrentSnapshot {
        read_write_split: cfg.load_balancer.read_write_split,
        read_strategy: cfg.load_balancer.read_strategy,
        standby_reads: cfg.load_balancer.standby_reads,
        read_your_writes_ms: cfg.load_balancer.read_your_writes_ms,
        latency_threshold_ms: cfg.load_balancer.latency_threshold_ms,
        lag_routing_enabled: cfg.lag_routing.enabled,
        max_lag_bytes: cfg.lag_routing.max_lag_bytes,
        ryw_window_ms: cfg.lag_routing.ryw_window_ms,
        write_timeout_secs: cfg.write_timeout_secs,
        tr_enabled: cfg.tr_enabled,
        tr_mode: cfg.effective_tr_mode(),
        health_check_interval_secs: cfg.health.check_interval_secs,
        rate_limit_enabled: cfg.rate_limit.enabled,
        rate_limit_qps: cfg.rate_limit.default_qps,
        rate_limit_burst: cfg.rate_limit.default_burst,
        rate_limit_max_concurrent: cfg.rate_limit.max_concurrent,
        rate_limit_on_limit: cfg.rate_limit.on_limit,
        circuit_breaker_enabled: cfg.circuit_breaker.enabled,
        circuit_failure_threshold: cfg.circuit_breaker.failure_threshold,
        circuit_open_secs: cfg.circuit_breaker.open_secs,
        circuit_adaptive_enabled: cfg.circuit_breaker.adaptive_enabled,
        circuit_adaptive_sigma: cfg.circuit_breaker.adaptive_sigma,
        max_cacheable_response_bytes: cfg.cache.max_cacheable_response_bytes,
        analytics_enabled: cfg.analytics.enabled,
        slow_query_ms: cfg.analytics.effective_slow_query_ms(),
        analytics_sample_rate: cfg.analytics.sampling.rate,
        expose_query_text: cfg.analytics.expose_query_text,
        tenants: tenants_map.into_values().collect(),
    }
}

async fn commit_next_config(
    state: &Arc<AdminState>,
    next_config: ProxyConfig,
) -> std::result::Result<(bool, String), String> {
    if let Some(cb) = state.tune_control.read().await.clone() {
        return cb(next_config).await;
    }

    // Standalone AdminState fallback (primarily tests without full ProxyServer).
    next_config.validate().map_err(|e| e.to_string())?;
    let current = state.proxy_config.read().await.clone().unwrap_or_default();
    if let Some(slots) = state.tenant_slots.read().await.clone() {
        if next_config.multi_tenancy != current.multi_tenancy {
            slots.reload_caps(&current.multi_tenancy, &next_config.multi_tenancy)?;
        }
    }
    #[cfg(feature = "rate-limiting")]
    if let Some(limiter) = state.rate_limiter.read().await.clone() {
        limiter.update_config(next_config.rate_limit.to_rate_limit_config());
    }
    #[cfg(feature = "circuit-breaker")]
    if let Some(cb) = state.circuit_breaker.read().await.clone() {
        cb.update_config(
            next_config
                .circuit_breaker
                .to_manager_config(&next_config.nodes),
        );
    }
    #[cfg(feature = "query-analytics")]
    if let Some(analytics) = state.analytics.read().await.clone() {
        analytics
            .update_config(next_config.analytics.to_analytics_config())
            .map_err(|e| e.to_string())?;
    }
    let sha = next_config.canonical_sha256();
    *state.config_snapshot.write().await = ConfigSnapshot::from_config(&next_config);
    state.set_proxy_config(next_config).await;
    state.db_vitals_cache.invalidate().await;
    Ok((true, sha))
}

impl ConfigSnapshot {
    pub(crate) fn from_config(config: &ProxyConfig) -> Self {
        super::AdminState::config_snapshot_from(config)
    }
}

/// `GET /api/admin/tune` handler.
pub async fn handle_tune_get(state: &Arc<AdminState>) -> (u16, serde_json::Value) {
    let cfg = state.proxy_config.read().await.clone().unwrap_or_default();
    let config_path: Option<PathBuf> = state.config_path.read().await.clone();
    let can_persist = config_path.is_some();
    let history = state.tune_history.summaries(10);
    let undo_depth = state.tune_history.len();
    (
        200,
        serde_json::json!({
            "config_sha256": cfg.canonical_sha256(),
            "can_persist": can_persist,
            "config_path": config_path.map(|p| p.display().to_string()),
            "can_undo": undo_depth > 0,
            "undo_depth": undo_depth,
            "current": current_snapshot(&cfg),
            "history": history,
        }),
    )
}

/// `POST /api/admin/tune` handler.
pub async fn handle_tune_post(
    body: Option<&str>,
    state: &Arc<AdminState>,
) -> (u16, serde_json::Value) {
    let Some(body) = body.filter(|b| !b.trim().is_empty()) else {
        return (
            400,
            serde_json::json!({ "error": "missing JSON tune body" }),
        );
    };
    let req: TuneRequest = match serde_json::from_str(body) {
        Ok(r) => r,
        Err(e) => {
            return (
                400,
                serde_json::json!({ "error": format!("invalid tune JSON: {e}") }),
            )
        }
    };

    let Some(current) = state.proxy_config.read().await.clone() else {
        return (
            503,
            serde_json::json!({ "error": "proxy config not attached to admin state" }),
        );
    };

    let mut next_cfg = current.clone();
    let changes = match apply_patch_to_config(&mut next_cfg, &req.patch) {
        Ok(c) => c,
        Err(e) => return (400, serde_json::json!({ "error": e })),
    };

    let mut prev_raw_toml = None;
    let mut rendered_toml = None;
    let mut disk_path: Option<PathBuf> = None;

    if req.persist {
        let Some(path) = state.config_path.read().await.clone() else {
            return (
                400,
                serde_json::json!({
                    "error": "cannot persist: proxy was started without a config file (-c/--config); omit persist (use Enter for ephemeral live tune)"
                }),
            );
        };
        let raw = match std::fs::read_to_string(&path) {
            Ok(s) => s,
            Err(e) => {
                return (
                    500,
                    serde_json::json!({ "error": format!("failed to read {}: {e}", path.display()) }),
                )
            }
        };
        let patched = match patch_raw_toml(&raw, &req.patch) {
            Ok(p) => p,
            Err(e) => return (400, serde_json::json!({ "error": e })),
        };
        prev_raw_toml = Some(raw);
        rendered_toml = Some(patched);
        disk_path = Some(path);
    }

    if changes.is_empty() && !req.persist {
        return (
            200,
            serde_json::json!({
                "ok": true,
                "changed": false,
                "persisted": false,
                "changes": [],
                "config_sha256": current.canonical_sha256(),
                "current": current_snapshot(&current),
            }),
        );
    }

    if let (Some(path), Some(contents)) = (&disk_path, &rendered_toml) {
        if let Err(e) = atomic_write_toml(path, contents) {
            return (500, serde_json::json!({ "error": e }));
        }
    }

    match commit_next_config(state, next_cfg.clone()).await {
        Ok((_, sha)) => {
            let entry_id = state.tune_history.push(
                changes.clone(),
                req.persist,
                current,
                prev_raw_toml,
                sha.clone(),
            );
            (
                200,
                serde_json::json!({
                    "ok": true,
                    "changed": !changes.is_empty(),
                    "persisted": req.persist,
                    "history_id": entry_id,
                    "changes": changes,
                    "config_sha256": sha,
                    "can_undo": true,
                    "current": current_snapshot(&state.proxy_config.read().await.clone().unwrap_or(next_cfg)),
                }),
            )
        }
        Err(e) => {
            // Roll back disk file if we wrote it and live apply failed.
            if let (Some(path), Some(orig)) = (&disk_path, &prev_raw_toml) {
                let _ = atomic_write_toml(path, orig);
            }
            (400, serde_json::json!({ "error": e }))
        }
    }
}

/// `POST /api/admin/tune/undo` handler.
pub async fn handle_tune_undo(state: &Arc<AdminState>) -> (u16, serde_json::Value) {
    let Some(entry) = state.tune_history.pop() else {
        return (
            404,
            serde_json::json!({ "error": "tune undo stack is empty" }),
        );
    };

    if entry.persisted {
        if let (Some(path), Some(orig_raw)) = (
            state.config_path.read().await.clone(),
            entry.prev_raw_toml.as_ref(),
        ) {
            if let Err(e) = atomic_write_toml(&path, orig_raw) {
                state.tune_history.restore(entry);
                return (500, serde_json::json!({ "error": e }));
            }
        }
    }

    match commit_next_config(state, entry.prev_config.clone()).await {
        Ok((_, sha)) => (
            200,
            serde_json::json!({
                "ok": true,
                "undone_id": entry.id,
                "persisted": entry.persisted,
                "reverted_changes": entry.changes,
                "config_sha256": sha,
                "can_undo": state.tune_history.len() > 0,
                "current": current_snapshot(&state.proxy_config.read().await.clone().unwrap_or(entry.prev_config)),
            }),
        ),
        Err(e) => {
            state.tune_history.restore(entry);
            (500, serde_json::json!({ "error": e }))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_tmp;

    #[tokio::test]
    async fn ephemeral_tune_and_undo_preserve_disk_and_revert_sha() {
        let tmp = test_tmp::tempdir();
        let cfg_path = tmp.path().join("proxy.toml");
        let original_toml = r#"
listen_address = "127.0.0.1:5432"
admin_address = "127.0.0.1:9090"
tr_enabled = true

[[nodes]]
host = "127.0.0.1"
port = 5432
role = "primary"

[load_balancer]
read_strategy = "round_robin"
read_write_split = true

[lag_routing]
enabled = true
max_lag_bytes = 8388608
causal_token_secret = "top-secret-never-lost"
"#;
        std::fs::write(&cfg_path, original_toml).unwrap();
        let cfg = ProxyConfig::from_file(cfg_path.to_str().unwrap()).unwrap();
        let orig_sha = cfg.canonical_sha256();
        let state = Arc::new(AdminState::from_initial_config(&cfg));
        state.with_config_path(Some(cfg_path.clone())).await;

        let patch_json = serde_json::json!({
            "read_strategy": "least_connections",
            "max_lag_bytes": 16777216u64,
            "persist": false
        })
        .to_string();
        let (code, body) = handle_tune_post(Some(&patch_json), &state).await;
        assert_eq!(code, 200, "unexpected error: {body}");
        assert_eq!(body["persisted"], false);
        assert_eq!(body["current"]["read_strategy"], "least_connections");
        assert_eq!(body["current"]["max_lag_bytes"], 16_777_216);
        assert_ne!(body["config_sha256"], orig_sha);
        // Disk remains untouched!
        assert_eq!(std::fs::read_to_string(&cfg_path).unwrap(), original_toml);

        // Undo restores exact prior config and hash.
        let (ucode, ubody) = handle_tune_undo(&state).await;
        assert_eq!(ucode, 200);
        assert_eq!(ubody["config_sha256"], orig_sha);
        assert_eq!(ubody["current"]["read_strategy"], "round_robin");
    }

    #[tokio::test]
    async fn persisted_tune_ctrl_s_keeps_secrets_and_undo_restores_file() {
        let tmp = test_tmp::tempdir();
        let cfg_path = tmp.path().join("proxy.toml");
        let original_toml = r#"
listen_address = "127.0.0.1:5432"
admin_address = "127.0.0.1:9090"

[[nodes]]
host = "127.0.0.1"
port = 5432
role = "primary"

[lag_routing]
enabled = true
max_lag_bytes = 8388608
causal_token_secret = "super-secret-token"

[admin.db_vitals]
user = "monitor"
password = "vitals-password"
"#;
        std::fs::write(&cfg_path, original_toml).unwrap();
        let cfg = ProxyConfig::from_file(cfg_path.to_str().unwrap()).unwrap();
        let orig_sha = cfg.canonical_sha256();
        let state = Arc::new(AdminState::from_initial_config(&cfg));
        state.with_config_path(Some(cfg_path.clone())).await;

        let req = serde_json::json!({
            "max_lag_bytes": 33554432u64,
            "write_timeout_secs": 45,
            "persist": true
        })
        .to_string();
        let (code, body) = handle_tune_post(Some(&req), &state).await;
        assert_eq!(code, 200, "unexpected error: {body}");
        assert_eq!(body["persisted"], true);

        let disk_after = std::fs::read_to_string(&cfg_path).unwrap();
        assert!(
            disk_after.contains("super-secret-token"),
            "lost secret in {disk_after}"
        );
        assert!(
            disk_after.contains("vitals-password"),
            "lost db_vitals secret in {disk_after}"
        );
        assert!(
            disk_after.contains("33554432"),
            "missing updated lag in {disk_after}"
        );
        let reloaded = ProxyConfig::from_file(cfg_path.to_str().unwrap()).unwrap();
        assert_eq!(reloaded.lag_routing.max_lag_bytes, 33_554_432);
        assert_eq!(reloaded.write_timeout_secs, 45);

        let (ucode, ubody) = handle_tune_undo(&state).await;
        assert_eq!(ucode, 200);
        assert_eq!(ubody["config_sha256"], orig_sha);
        assert_eq!(std::fs::read_to_string(&cfg_path).unwrap(), original_toml);
    }

    #[tokio::test]
    async fn invalid_patch_returns_400_and_persist_without_file_fails() {
        let mut cfg = ProxyConfig::default();
        cfg.add_node("127.0.0.1:5432", "primary").unwrap();
        let state = Arc::new(AdminState::from_initial_config(&cfg));

        let bad = serde_json::json!({ "rate_limit_qps": 0 }).to_string();
        let (code, _) = handle_tune_post(Some(&bad), &state).await;
        assert_eq!(code, 400);

        let no_file = serde_json::json!({ "write_timeout_secs": 20, "persist": true }).to_string();
        let (code2, body2) = handle_tune_post(Some(&no_file), &state).await;
        assert_eq!(code2, 400);
        assert!(body2["error"]
            .as_str()
            .unwrap()
            .contains("without a config file"));
    }
}
