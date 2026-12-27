//! Runtime per-tenant admin controls (`SUP-113`, `SUP-118`, `SUP-120`).
//!
//! Token-gated endpoints (behind the admin Bearer gate like all `/api/*` routes):
//! - `GET  /api/tenants` (alias `/api/admin/tenants`)
//! - `GET  /api/tenants/<id>` (aliases `/api/admin/tenants/<id>`, `/api/tenants/<id>/quota`)
//! - `POST`/`PUT /api/tenants/<id>` (aliases `/api/tenants/<id>/quota`, `/api/tenants/<id>/quotas`)
//! - `GET`/`POST`/`PUT /api/tenants/<id>/rate_limit` (alias `/rate-limit`)
//! - `GET`/`POST`/`PUT /api/tenants/<id>/cache_tier` (alias `/cache-tier`)
//!
//! All canonical JSON field names align with `proxy.toml` (`id`, `max_clients`,
//! `max_active_queries`, `max_replay_bytes`, `max_journal_bytes`, `cache_tier`,
//! `rate_limit.{qps,burst,max_concurrent,on_limit}`), while accepting legacy /
//! variant aliases on input.

use std::collections::BTreeSet;
use std::sync::Arc;

use serde::{Deserialize, Serialize};

use super::tune;
use super::AdminState;
use crate::config::{ProxyConfig, RateLimitExceededAction, TenantCacheTier};
use crate::tenant_controls::{
    persist_config_quotas, tenant_rate_limit_key, TenantQuota, TenantRateLimitQuota,
};

/// Contract-aligned rate-limit view for one tenant.
#[derive(Debug, Clone, Serialize)]
pub struct TenantRateLimitView {
    pub key: String,
    pub overridden: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub override_config: Option<TenantRateLimitQuota>,
    pub qps: u32,
    pub burst: u32,
    pub max_concurrent: u32,
    pub on_limit: RateLimitExceededAction,
}

/// Contract-aligned per-tenant control snapshot.
#[derive(Debug, Clone, Serialize)]
pub struct TenantControlSnapshot {
    pub id: String,
    pub max_clients: usize,
    pub max_active_queries: usize,
    pub max_replay_bytes: usize,
    pub max_journal_bytes: usize,
    pub cache_tier: TenantCacheTier,
    pub cache_tier_overridden: bool,
    pub rate_limit: TenantRateLimitView,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub latency: Option<serde_json::Value>,
}

/// Body for `POST`/`PUT /api/tenants/<id>/rate_limit`.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default)]
struct TenantRateLimitRequest {
    #[serde(flatten)]
    quota: TenantRateLimitQuota,
    #[serde(default, alias = "reset")]
    clear: bool,
}

/// Body for `POST`/`PUT /api/tenants/<id>/cache_tier`.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default)]
struct TenantCacheTierRequest {
    #[serde(default, alias = "tier")]
    cache_tier: Option<TenantCacheTier>,
    #[serde(default, alias = "reset")]
    clear: bool,
}

/// Dispatch all `/api/tenants*` and `/api/admin/tenants*` requests.
pub(super) async fn handle_tenant_request(
    method: &str,
    path: &str,
    body: Option<&str>,
    state: &Arc<AdminState>,
) -> (u16, serde_json::Value) {
    let path_only = path.split('?').next().unwrap_or(path);
    let tail = path_only
        .strip_prefix("/api/tenants")
        .or_else(|| path_only.strip_prefix("/api/admin/tenants"))
        .unwrap_or("");
    let tail = tail.trim_start_matches('/');

    if tail.is_empty() {
        return match method {
            "GET" => handle_list_tenants(state).await,
            _ => (
                405,
                serde_json::json!({ "error": "method not allowed on /api/tenants" }),
            ),
        };
    }

    let (tenant_id, sub) = match tail.split_once('/') {
        Some((id, rest)) => (id, rest),
        None => (tail, ""),
    };

    if tenant_id.is_empty() || tenant_id.contains(['\0', '\\']) {
        return (400, serde_json::json!({ "error": "invalid tenant id" }));
    }

    match (method, sub) {
        ("GET", "" | "quota" | "quotas") => handle_get_tenant(tenant_id, state).await,
        ("POST" | "PUT", "" | "quota" | "quotas") => {
            handle_set_tenant_quota(tenant_id, body, state).await
        }
        ("GET", "rate_limit" | "rate-limit") => {
            handle_get_tenant_rate_limit(tenant_id, state).await
        }
        ("POST" | "PUT", "rate_limit" | "rate-limit") => {
            handle_set_tenant_rate_limit(tenant_id, body, state).await
        }
        ("GET", "cache_tier" | "cache-tier") => {
            handle_get_tenant_cache_tier(tenant_id, state).await
        }
        ("POST" | "PUT", "cache_tier" | "cache-tier") => {
            handle_set_tenant_cache_tier(tenant_id, body, state).await
        }
        _ => (
            404,
            serde_json::json!({ "error": format!("unknown tenant admin endpoint: {path_only}") }),
        ),
    }
}

fn rate_limit_view(cfg: &ProxyConfig, tenant_id: &str) -> TenantRateLimitView {
    let key = tenant_rate_limit_key(tenant_id);
    let ov = cfg
        .rate_limit
        .overrides
        .iter()
        .find(|o| o.key == key)
        .map(TenantRateLimitQuota::from_override_toml);
    let overridden = ov.is_some();
    let qps = ov
        .as_ref()
        .and_then(|o| o.qps)
        .unwrap_or(cfg.rate_limit.default_qps);
    let burst = ov
        .as_ref()
        .and_then(|o| o.burst)
        .unwrap_or(cfg.rate_limit.default_burst);
    let max_concurrent = ov
        .as_ref()
        .and_then(|o| o.max_concurrent)
        .unwrap_or(cfg.rate_limit.max_concurrent);
    let on_limit = ov
        .as_ref()
        .and_then(|o| o.on_limit)
        .unwrap_or(cfg.rate_limit.on_limit);
    TenantRateLimitView {
        key,
        overridden,
        override_config: ov,
        qps,
        burst,
        max_concurrent,
        on_limit,
    }
}

async fn tenant_snapshot(
    cfg: &ProxyConfig,
    tenant_id: &str,
    state: &Arc<AdminState>,
) -> TenantControlSnapshot {
    let mt = &cfg.multi_tenancy;
    let cache_tier = if let Some(controls) = state.tenant_controls.read().await.as_ref() {
        controls.effective_tier(Some(tenant_id))
    } else {
        mt.cache_tier(tenant_id)
    };
    let cache_tier_overridden = mt
        .spec(tenant_id)
        .and_then(|s| s.cache_tier)
        .or_else(|| mt.tenant_cache_tiers.get(tenant_id).copied())
        .is_some();
    let latency = state
        .tenant_latency
        .read()
        .await
        .as_ref()
        .and_then(|tl| tl.tenant_snapshot(tenant_id))
        .map(|s| {
            serde_json::json!({
                "bounds_us": s.bounds_us,
                "cumulative": s.cumulative,
                "sum_us": s.sum_us,
                "count": s.count(),
            })
        });
    TenantControlSnapshot {
        id: tenant_id.to_string(),
        max_clients: mt.client_cap(tenant_id),
        max_active_queries: mt.active_query_cap(tenant_id),
        max_replay_bytes: mt.replay_byte_cap(tenant_id),
        max_journal_bytes: mt.journal_byte_cap(tenant_id),
        cache_tier,
        cache_tier_overridden,
        rate_limit: rate_limit_view(cfg, tenant_id),
        latency,
    }
}

fn known_or_overridden_ids(cfg: &ProxyConfig) -> BTreeSet<String> {
    let mut ids: BTreeSet<String> = cfg.multi_tenancy.tenant_ids().map(str::to_string).collect();
    for ov in &cfg.rate_limit.overrides {
        if let Some(id) = ov.key.strip_prefix("tenant:") {
            if !id.is_empty() {
                ids.insert(id.to_string());
            }
        }
    }
    ids
}

async fn handle_list_tenants(state: &Arc<AdminState>) -> (u16, serde_json::Value) {
    let cfg = state.proxy_config.read().await.clone().unwrap_or_default();
    let ids = known_or_overridden_ids(&cfg);
    let mut tenants = Vec::with_capacity(ids.len());
    for id in &ids {
        tenants.push(tenant_snapshot(&cfg, id, state).await);
    }
    (
        200,
        serde_json::json!({
            "enabled": cfg.multi_tenancy.enabled,
            "default_cache_tier": cfg.multi_tenancy.default_cache_tier,
            "quota_state_path": cfg.multi_tenancy.quota_state_path,
            "count": tenants.len(),
            "tenants": tenants,
        }),
    )
}

async fn handle_get_tenant(tenant_id: &str, state: &Arc<AdminState>) -> (u16, serde_json::Value) {
    let cfg = state.proxy_config.read().await.clone().unwrap_or_default();
    let known = known_or_overridden_ids(&cfg);
    if !known.contains(tenant_id) {
        return (
            404,
            serde_json::json!({ "error": format!("unknown tenant id {tenant_id:?}") }),
        );
    }
    let snap = tenant_snapshot(&cfg, tenant_id, state).await;
    match serde_json::to_value(snap) {
        Ok(v) => (200, v),
        Err(e) => (500, serde_json::json!({ "error": e.to_string() })),
    }
}

async fn handle_get_tenant_rate_limit(
    tenant_id: &str,
    state: &Arc<AdminState>,
) -> (u16, serde_json::Value) {
    let cfg = state.proxy_config.read().await.clone().unwrap_or_default();
    let view = rate_limit_view(&cfg, tenant_id);
    (
        200,
        serde_json::json!({
            "id": tenant_id,
            "rate_limit_enabled": cfg.rate_limit.enabled,
            "key": view.key,
            "overridden": view.overridden,
            "override_config": view.override_config,
            "qps": view.qps,
            "burst": view.burst,
            "max_concurrent": view.max_concurrent,
            "on_limit": view.on_limit,
        }),
    )
}

async fn handle_set_tenant_rate_limit(
    tenant_id: &str,
    body: Option<&str>,
    state: &Arc<AdminState>,
) -> (u16, serde_json::Value) {
    let Some(body) = body.filter(|b| !b.trim().is_empty()) else {
        return (
            400,
            serde_json::json!({ "error": "missing JSON body for tenant rate_limit" }),
        );
    };
    let req: TenantRateLimitRequest = match serde_json::from_str(body) {
        Ok(r) => r,
        Err(e) => {
            return (
                400,
                serde_json::json!({ "error": format!("invalid rate_limit JSON: {e}") }),
            )
        }
    };
    if !req.clear && req.quota.is_empty() {
        return (
            400,
            serde_json::json!({
                "error": "rate_limit update must set at least one of qps, burst, max_concurrent, on_limit (or clear = true)"
            }),
        );
    }
    let Some(current) = state.proxy_config.read().await.clone() else {
        return (
            503,
            serde_json::json!({ "error": "proxy config not attached to admin state" }),
        );
    };
    let mut next_cfg = current;
    let quota = TenantQuota {
        id: tenant_id.to_string(),
        rate_limit: Some(if req.clear {
            TenantRateLimitQuota::default()
        } else {
            req.quota
        }),
        ..Default::default()
    };
    let changes = match quota.apply_to_config(&mut next_cfg, false) {
        Ok(c) => c,
        Err(e) => return (400, serde_json::json!({ "error": e })),
    };
    if let Err(e) = next_cfg.validate() {
        return (400, serde_json::json!({ "error": e.to_string() }));
    }
    let persisted = match persist_config_quotas(&next_cfg) {
        Ok(p) => p,
        Err(e) => return (500, serde_json::json!({ "error": e.to_string() })),
    };
    match tune::commit_next_config(state, next_cfg.clone()).await {
        Ok((_, sha)) => {
            let live_cfg = state.proxy_config.read().await.clone().unwrap_or(next_cfg);
            let view = rate_limit_view(&live_cfg, tenant_id);
            (
                200,
                serde_json::json!({
                    "ok": true,
                    "id": tenant_id,
                    "persisted": persisted,
                    "changes": changes,
                    "config_sha256": sha,
                    "rate_limit": view,
                }),
            )
        }
        Err(e) => (400, serde_json::json!({ "error": e })),
    }
}

async fn handle_get_tenant_cache_tier(
    tenant_id: &str,
    state: &Arc<AdminState>,
) -> (u16, serde_json::Value) {
    let cfg = state.proxy_config.read().await.clone().unwrap_or_default();
    let known = known_or_overridden_ids(&cfg);
    if cfg.multi_tenancy.enabled && !known.is_empty() && !known.contains(tenant_id) {
        return (
            404,
            serde_json::json!({ "error": format!("unknown tenant id {tenant_id:?}") }),
        );
    }
    let effective = if let Some(controls) = state.tenant_controls.read().await.as_ref() {
        controls.effective_tier(Some(tenant_id))
    } else {
        cfg.multi_tenancy.cache_tier(tenant_id)
    };
    let overridden = cfg
        .multi_tenancy
        .spec(tenant_id)
        .and_then(|s| s.cache_tier)
        .or_else(|| cfg.multi_tenancy.tenant_cache_tiers.get(tenant_id).copied())
        .is_some();
    (
        200,
        serde_json::json!({
            "id": tenant_id,
            "cache_tier": effective,
            "default_cache_tier": cfg.multi_tenancy.default_cache_tier,
            "overridden": overridden,
        }),
    )
}

async fn handle_set_tenant_cache_tier(
    tenant_id: &str,
    body: Option<&str>,
    state: &Arc<AdminState>,
) -> (u16, serde_json::Value) {
    let Some(body) = body.filter(|b| !b.trim().is_empty()) else {
        return (
            400,
            serde_json::json!({ "error": "missing JSON body for tenant cache_tier" }),
        );
    };
    let req: TenantCacheTierRequest = match serde_json::from_str(body) {
        Ok(r) => r,
        Err(e) => {
            return (
                400,
                serde_json::json!({ "error": format!("invalid cache_tier JSON: {e}") }),
            )
        }
    };
    let Some(current) = state.proxy_config.read().await.clone() else {
        return (
            503,
            serde_json::json!({ "error": "proxy config not attached to admin state" }),
        );
    };
    if !current.multi_tenancy.knows(tenant_id) {
        return (
            404,
            serde_json::json!({ "error": format!("unknown tenant id {tenant_id:?}") }),
        );
    }
    let mut next_cfg = current;
    let mut changes = Vec::new();
    let cleared = req.clear || req.cache_tier.is_none();
    if cleared {
        if let Some(spec) = next_cfg
            .multi_tenancy
            .tenant_settings
            .iter_mut()
            .find(|s| s.id == tenant_id)
        {
            if spec.cache_tier.take().is_some() {
                changes.push(format!("tenant[{tenant_id}].cache_tier: cleared"));
            }
        }
        if next_cfg
            .multi_tenancy
            .tenant_cache_tiers
            .remove(tenant_id)
            .is_some()
        {
            changes.push(format!("tenant[{tenant_id}].cache_tier: cleared"));
        }
    } else if let Some(tier) = req.cache_tier {
        let quota = TenantQuota {
            id: tenant_id.to_string(),
            cache_tier: Some(tier),
            ..Default::default()
        };
        changes = match quota.apply_to_config(&mut next_cfg, true) {
            Ok(c) => c,
            Err(e) => return (400, serde_json::json!({ "error": e })),
        };
    }
    if let Err(e) = next_cfg.validate() {
        return (400, serde_json::json!({ "error": e.to_string() }));
    }
    let persisted = match persist_config_quotas(&next_cfg) {
        Ok(p) => p,
        Err(e) => return (500, serde_json::json!({ "error": e.to_string() })),
    };
    match tune::commit_next_config(state, next_cfg.clone()).await {
        Ok((_, sha)) => {
            let live_cfg = state.proxy_config.read().await.clone().unwrap_or(next_cfg);
            let effective = live_cfg.multi_tenancy.cache_tier(tenant_id);
            (
                200,
                serde_json::json!({
                    "ok": true,
                    "id": tenant_id,
                    "cache_tier": effective,
                    "overridden": !cleared,
                    "persisted": persisted,
                    "changes": changes,
                    "config_sha256": sha,
                }),
            )
        }
        Err(e) => (400, serde_json::json!({ "error": e })),
    }
}

async fn handle_set_tenant_quota(
    tenant_id: &str,
    body: Option<&str>,
    state: &Arc<AdminState>,
) -> (u16, serde_json::Value) {
    let Some(body) = body.filter(|b| !b.trim().is_empty()) else {
        return (
            400,
            serde_json::json!({ "error": "missing JSON body for tenant quota" }),
        );
    };
    let mut quota: TenantQuota = match serde_json::from_str(body) {
        Ok(q) => q,
        Err(e) => {
            return (
                400,
                serde_json::json!({ "error": format!("invalid tenant quota JSON: {e}") }),
            )
        }
    };
    if !quota.id.is_empty() && quota.id != tenant_id {
        return (
            400,
            serde_json::json!({
                "error": format!(
                    "body tenant id {:?} does not match path tenant id {:?}",
                    quota.id, tenant_id
                )
            }),
        );
    }
    quota.id = tenant_id.to_string();
    if quota.is_empty() {
        return (
            400,
            serde_json::json!({ "error": "tenant quota patch sets no fields" }),
        );
    }
    let Some(current) = state.proxy_config.read().await.clone() else {
        return (
            503,
            serde_json::json!({ "error": "proxy config not attached to admin state" }),
        );
    };
    let mut next_cfg = current;
    let changes = match quota.apply_to_config(&mut next_cfg, true) {
        Ok(c) => c,
        Err(e) => return (400, serde_json::json!({ "error": e })),
    };
    if let Err(e) = next_cfg.validate() {
        return (400, serde_json::json!({ "error": e.to_string() }));
    }
    let persisted = match persist_config_quotas(&next_cfg) {
        Ok(p) => p,
        Err(e) => return (500, serde_json::json!({ "error": e.to_string() })),
    };
    match tune::commit_next_config(state, next_cfg.clone()).await {
        Ok((_, sha)) => {
            let live_cfg = state.proxy_config.read().await.clone().unwrap_or(next_cfg);
            let snap = tenant_snapshot(&live_cfg, tenant_id, state).await;
            (
                200,
                serde_json::json!({
                    "ok": true,
                    "persisted": persisted,
                    "changes": changes,
                    "config_sha256": sha,
                    "tenant": snap,
                }),
            )
        }
        Err(e) => (400, serde_json::json!({ "error": e })),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::admin::{AdminResponse, AdminServer};
    use crate::metrics_hist::TenantLatency;
    use crate::tenant_controls::TenantRuntimeControls;
    use crate::tenant_slots::TenantSlots;
    use crate::test_tmp;
    use std::time::Duration;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    fn multi_tenant_config(quota_path: Option<String>) -> ProxyConfig {
        let mut cfg = ProxyConfig::default();
        cfg.add_node("127.0.0.1:5432", "primary").unwrap();
        cfg.multi_tenancy.enabled = true;
        cfg.multi_tenancy.tenants = vec!["acme".into(), "globex".into()];
        cfg.multi_tenancy.max_clients_per_tenant = 10;
        cfg.multi_tenancy.max_active_queries_per_tenant = 5;
        cfg.multi_tenancy.max_replay_bytes_per_tenant = 4096;
        cfg.multi_tenancy.max_journal_bytes_per_tenant = 8192;
        cfg.multi_tenancy.quota_state_path = quota_path;
        cfg.multi_tenancy.latency_histogram = true;
        cfg.multi_tenancy.latency_max_tenants = 2;
        cfg.rate_limit.enabled = true;
        cfg.rate_limit.key_by = crate::config::RateLimitKeyBy::Tenant;
        cfg.rate_limit.default_qps = 100;
        cfg.rate_limit.default_burst = 100;
        cfg
    }

    async fn tenant_admin_state(cfg: &ProxyConfig) -> Arc<AdminState> {
        let state = Arc::new(AdminState::from_initial_config(cfg));
        state
            .with_tenant_slots(Arc::new(TenantSlots::from_config(cfg)))
            .await;
        state
            .with_tenant_controls(Arc::new(TenantRuntimeControls::from_config(cfg)))
            .await;
        #[cfg(feature = "rate-limiting")]
        {
            let limiter = Arc::new(crate::rate_limit::RateLimiter::new(
                cfg.rate_limit.to_rate_limit_config(),
            ));
            state.with_rate_limiter(limiter).await;
        }
        let tl = Arc::new(TenantLatency::new(
            &[1.0, 10.0, 100.0],
            cfg.multi_tenancy.latency_max_tenants,
        ));
        tl.preregister(cfg.multi_tenancy.tenant_ids());
        state.with_tenant_latency(tl).await;
        state
    }

    async fn send_http(state: Arc<AdminState>, raw_req: &str) -> String {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let (stream, peer) = listener.accept().await.unwrap();
            let _ = AdminServer::handle_connection(stream, peer, state).await;
        });
        let mut client = tokio::net::TcpStream::connect(addr).await.unwrap();
        client.write_all(raw_req.as_bytes()).await.unwrap();
        let mut resp = Vec::new();
        client.read_to_end(&mut resp).await.unwrap();
        String::from_utf8_lossy(&resp).into_owned()
    }

    #[tokio::test]
    async fn sup113_rate_limit_and_cache_tier_admin_controls_apply_live_and_are_token_gated() {
        let cfg = multi_tenant_config(None);
        let state = tenant_admin_state(&cfg).await;
        state.with_auth_token(Some("admin-secret".into())).await;

        // Missing Bearer token -> 401 on GET and POST.
        let unauth = send_http(
            state.clone(),
            "GET /api/tenants/acme/rate_limit HTTP/1.1\r\nHost: localhost\r\n\r\n",
        )
        .await;
        assert!(unauth.starts_with("HTTP/1.1 401"), "got: {unauth}");

        // Valid Bearer token -> 200.
        let auth_get = send_http(
            state.clone(),
            "GET /api/tenants/acme/cache_tier HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer admin-secret\r\n\r\n",
        )
        .await;
        assert!(auth_get.starts_with("HTTP/1.1 200"), "got: {auth_get}");
        assert!(auth_get.contains("\"cache_tier\":\"all\""));

        // Set per-tenant rate limit via POST /api/tenants/acme/rate_limit.
        let (code, body) = AdminServer::route_request(
            "POST",
            "/api/tenants/acme/rate_limit",
            Some(r#"{"qps": 25, "burst": 50, "max_concurrent": 4, "on_limit": "reject"}"#),
            &state,
        )
        .await
        .unwrap();
        assert_eq!(code, 200, "unexpected error: {body}");
        assert_eq!(body["rate_limit"]["key"], "tenant:acme");
        assert_eq!(body["rate_limit"]["overridden"], true);
        assert_eq!(body["rate_limit"]["qps"], 25);
        assert_eq!(body["rate_limit"]["burst"], 50);
        assert_eq!(body["rate_limit"]["max_concurrent"], 4);
        assert_eq!(body["rate_limit"]["on_limit"], "reject");

        // Live RateLimiter reflects the override immediately.
        #[cfg(feature = "rate-limiting")]
        {
            let limiter = state.rate_limiter.read().await.clone().unwrap();
            let live = limiter.config();
            let ov = live
                .overrides
                .get(&crate::rate_limit::LimiterKey::tenant("acme"))
                .expect("live limiter has tenant:acme override");
            assert_eq!(ov.qps, Some(25));
            assert_eq!(ov.burst, Some(50));
            assert_eq!(ov.max_concurrent, Some(4));
        }

        // Clear per-tenant rate limit via hyphenated alias /rate-limit.
        let (code, cleared) = AdminServer::route_request(
            "POST",
            "/api/tenants/acme/rate-limit",
            Some(r#"{"clear": true}"#),
            &state,
        )
        .await
        .unwrap();
        assert_eq!(code, 200, "unexpected error: {cleared}");
        assert_eq!(cleared["rate_limit"]["overridden"], false);
        assert_eq!(cleared["rate_limit"]["qps"], 100);

        // Set per-tenant cache tier via POST /api/tenants/acme/cache_tier.
        let (code, body) = AdminServer::route_request(
            "POST",
            "/api/tenants/acme/cache_tier",
            Some(r#"{"cache_tier": "disabled"}"#),
            &state,
        )
        .await
        .unwrap();
        assert_eq!(code, 200, "unexpected error: {body}");
        assert_eq!(body["cache_tier"], "disabled");
        assert_eq!(body["overridden"], true);

        let controls = state.tenant_controls.read().await.clone().unwrap();
        assert_eq!(
            controls.effective_tier(Some("acme")),
            TenantCacheTier::Disabled
        );
        assert_eq!(
            controls.effective_tier(Some("globex")),
            TenantCacheTier::All
        );

        // Clear cache tier via hyphenated alias /cache-tier.
        let (code, body) = AdminServer::route_request(
            "POST",
            "/api/tenants/acme/cache-tier",
            Some(r#"{"clear": true}"#),
            &state,
        )
        .await
        .unwrap();
        assert_eq!(code, 200, "unexpected error: {body}");
        assert_eq!(body["cache_tier"], "all");
        assert_eq!(body["overridden"], false);
        assert_eq!(controls.effective_tier(Some("acme")), TenantCacheTier::All);
    }

    #[tokio::test]
    async fn sup115_per_tenant_latency_histogram_in_stats_metrics_and_prometheus() {
        let cfg = multi_tenant_config(None);
        let state = tenant_admin_state(&cfg).await;
        {
            let tl = state.tenant_latency.read().await.clone().unwrap();
            tl.record("acme", Duration::from_micros(500));
            tl.record("acme", Duration::from_millis(5));
            tl.record("globex", Duration::from_millis(20));
            // Third tenant exceeds latency_max_tenants = 2 -> folds into _overflow.
            tl.record("extra-tenant", Duration::from_millis(50));
        }

        // Exposed in GET /api/stats under tenants section.
        let (code, stats) = AdminServer::route_request("GET", "/api/stats", None, &state)
            .await
            .unwrap();
        assert_eq!(code, 200);
        let items = stats["tenants"]["items"].as_array().unwrap();
        let acme = items.iter().find(|t| t["tenant"] == "acme").unwrap();
        assert_eq!(acme["latency"]["count"], 2);
        assert_eq!(
            acme["latency"]["cumulative"],
            serde_json::json!([1, 2, 2, 2])
        );
        let globex = items.iter().find(|t| t["tenant"] == "globex").unwrap();
        assert_eq!(globex["latency"]["count"], 1);
        assert_eq!(stats["tenants"]["latency_overflow"]["count"], 1);

        // Exposed in GET /metrics/prometheus with bounded tenant label.
        let resp = AdminServer::dispatch_request("GET", "/metrics/prometheus", None, &state)
            .await
            .unwrap();
        let AdminResponse::Text { status, body, .. } = resp else {
            panic!("expected Prometheus text response");
        };
        assert_eq!(status, 200);
        assert!(body.contains(
            "heliosdb_proxy_tenant_statement_duration_seconds_count{tenant=\"acme\"} 2\n"
        ));
        assert!(body.contains(
            "heliosdb_proxy_tenant_statement_duration_seconds_count{tenant=\"globex\"} 1\n"
        ));
        assert!(body.contains(
            "heliosdb_proxy_tenant_statement_duration_seconds_count{tenant=\"_overflow\"} 1\n"
        ));
        assert!(!body.contains("tenant=\"extra-tenant\""));
    }

    #[tokio::test]
    async fn sup118_and_sup120_quota_updates_persist_atomically_and_align_contracts() {
        let tmp = test_tmp::tempdir();
        let quota_file = tmp.path().join("quotas.json");
        let cfg = multi_tenant_config(Some(quota_file.to_string_lossy().into_owned()));
        let state = tenant_admin_state(&cfg).await;

        // Use legacy alias names (SUP-120) on POST /api/tenants/acme/quota.
        let (code, body) = AdminServer::route_request(
            "POST",
            "/api/tenants/acme/quota",
            Some(
                r#"{
                    "max_clients_per_tenant": 25,
                    "max_active_queries_per_tenant": 8,
                    "max_replay_bytes_per_tenant": 16384,
                    "max_journal_bytes_per_tenant": 32768,
                    "tier": "shared_only",
                    "rate_limits": {
                        "default_qps": 40,
                        "default_burst": 80,
                        "default_concurrency": 6,
                        "exceeded_action": "queue"
                    }
                }"#,
            ),
            &state,
        )
        .await
        .unwrap();
        assert_eq!(code, 200, "unexpected error: {body}");
        assert_eq!(body["persisted"], true);
        // Response always emits canonical config-aligned contract names.
        let tenant = &body["tenant"];
        assert_eq!(tenant["id"], "acme");
        assert_eq!(tenant["max_clients"], 25);
        assert_eq!(tenant["max_active_queries"], 8);
        assert_eq!(tenant["max_replay_bytes"], 16384);
        assert_eq!(tenant["max_journal_bytes"], 32768);
        assert_eq!(tenant["cache_tier"], "shared_only");
        assert_eq!(tenant["rate_limit"]["qps"], 40);
        assert_eq!(tenant["rate_limit"]["burst"], 80);
        assert_eq!(tenant["rate_limit"]["max_concurrent"], 6);
        assert_eq!(tenant["rate_limit"]["on_limit"], "queue");

        // Verify state file exists with 0600 permissions and survives ProxyServer restart.
        assert!(quota_file.exists());
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(&quota_file).unwrap().permissions().mode() & 0o777;
            assert_eq!(mode, 0o600);
        }

        let mut fresh_cfg = multi_tenant_config(Some(quota_file.to_string_lossy().into_owned()));
        let restored = fresh_cfg.apply_persisted_tenant_quotas().unwrap();
        assert_eq!(restored, 2);
        assert_eq!(fresh_cfg.multi_tenancy.client_cap("acme"), 25);
        assert_eq!(fresh_cfg.multi_tenancy.active_query_cap("acme"), 8);
        assert_eq!(fresh_cfg.multi_tenancy.replay_byte_cap("acme"), 16384);
        assert_eq!(fresh_cfg.multi_tenancy.journal_byte_cap("acme"), 32768);
        assert_eq!(
            fresh_cfg.multi_tenancy.cache_tier("acme"),
            TenantCacheTier::SharedOnly
        );

        // GET /api/tenants lists all tenants with canonical names.
        let (code, list) = AdminServer::route_request("GET", "/api/tenants", None, &state)
            .await
            .unwrap();
        assert_eq!(code, 200);
        assert_eq!(list["count"], 2);

        // /api/admin/tune also accepts contract-aligned aliases (tenant_quotas + rate_limit_default_qps).
        let (tcode, tbody) = AdminServer::route_request(
            "POST",
            "/api/admin/tune",
            Some(
                r#"{
                    "rate_limit_default_qps": 150,
                    "tenant_quotas": [{"tenant": "globex", "max_clients": 18, "cache_tier": "l1_only"}]
                }"#,
            ),
            &state,
        )
        .await
        .unwrap();
        assert_eq!(tcode, 200, "tune failed: {tbody}");
        assert_eq!(tbody["current"]["rate_limit_qps"], 150);
    }
}
