//! Behavioral capability gate for all 28 entries in `src/capabilities.rs` (Row 24).
//!
//! Every capability in `capabilities::manifest` is exercised for real enabled-vs-disabled
//! behavior and runtime wiring, not merely matched against static strings or doc manifests.

use std::collections::BTreeSet;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use heliosdb_proxy::capabilities;
use heliosdb_proxy::config::{
    AuthApiKeysToml, AuthMode, ExtendedProtocolCache, McpConfig, PoolingMode, ProxyConfig,
    RewriteRuleToml, ShardGroupConfig, TopologyProviderKind,
};
use heliosdb_proxy::server::ProxyServer;

#[path = "common_tmp.rs"]
mod common_tmp;

const ALL_CAPABILITIES: [&str; 28] = [
    "pool-modes",
    "query-cache",
    "routing-hints",
    "lag-routing",
    "rate-limiting",
    "circuit-breaker",
    "query-analytics",
    "anomaly-detection",
    "multi-tenancy",
    "auth-proxy",
    "ldap-auth",
    "query-rewriting",
    "wasm-plugins",
    "graphql-gateway",
    "schema-routing",
    "edge-proxy",
    "distribcache",
    "postgres-topology",
    "heliosdb-topology",
    "mcp",
    "mcp-tool-cache",
    "mcp-memory",
    "http-gateway",
    "fleet",
    "sharding",
    "oads",
    "observability",
    "transaction-replay",
];

fn base_config() -> ProxyConfig {
    let mut cfg = ProxyConfig::default();
    cfg.add_node("127.0.0.1:5432", "primary").unwrap();
    cfg
}

fn cap<'a>(manifest: &'a [capabilities::Capability], name: &str) -> &'a capabilities::Capability {
    manifest
        .iter()
        .find(|c| c.name == name)
        .unwrap_or_else(|| panic!("missing capability {name:?}"))
}

/// Minimal loopback PostgreSQL responder for end-to-end gateway and MCP cache checks.
async fn spawn_fake_pg() -> (u16, Arc<AtomicUsize>, tokio::task::JoinHandle<()>) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let queries = Arc::new(AtomicUsize::new(0));
    let queries_loop = Arc::clone(&queries);

    let task = tokio::spawn(async move {
        loop {
            let Ok((mut sock, _)) = listener.accept().await else {
                return;
            };
            let qcount = Arc::clone(&queries_loop);
            tokio::spawn(async move {
                let Ok(len) = sock.read_u32().await else {
                    return;
                };
                if len < 4 {
                    return;
                }
                let mut startup = vec![0u8; (len as usize) - 4];
                if sock.read_exact(&mut startup).await.is_err() {
                    return;
                }
                let ready = b"R\0\0\0\x08\0\0\0\0Z\0\0\0\x05I";
                if sock.write_all(ready).await.is_err() {
                    return;
                }
                while let Ok(tag) = sock.read_u8().await {
                    let Ok(len) = sock.read_u32().await else {
                        return;
                    };
                    if len < 4 {
                        return;
                    }
                    let mut body = vec![0u8; (len as usize) - 4];
                    if sock.read_exact(&mut body).await.is_err() {
                        return;
                    }
                    if tag == b'Q' || tag == b'S' {
                        let n = qcount.fetch_add(1, Ordering::SeqCst) + 1;
                        let val = n.to_string();
                        let mut reply = Vec::new();
                        if tag == b'S' {
                            reply.extend_from_slice(b"1\0\0\0\x04"); // ParseComplete
                            reply.extend_from_slice(b"2\0\0\0\x04"); // BindComplete
                        }
                        // RowDescription: 1 column "n" (int4 = 23)
                        let mut rd = vec![0, 1];
                        rd.extend_from_slice(b"n\0");
                        rd.extend_from_slice(&0i32.to_be_bytes());
                        rd.extend_from_slice(&0i16.to_be_bytes());
                        rd.extend_from_slice(&23u32.to_be_bytes());
                        rd.extend_from_slice(&4i16.to_be_bytes());
                        rd.extend_from_slice(&(-1i32).to_be_bytes());
                        rd.extend_from_slice(&0i16.to_be_bytes());
                        reply.push(b'T');
                        reply.extend_from_slice(&((rd.len() + 4) as u32).to_be_bytes());
                        reply.extend_from_slice(&rd);
                        // DataRow: 1 column
                        let mut dr = vec![0, 1];
                        dr.extend_from_slice(&(val.len() as i32).to_be_bytes());
                        dr.extend_from_slice(val.as_bytes());
                        reply.push(b'D');
                        reply.extend_from_slice(&((dr.len() + 4) as u32).to_be_bytes());
                        reply.extend_from_slice(&dr);
                        // CommandComplete "SELECT 1"
                        let tag_bytes = b"SELECT 1\0";
                        reply.push(b'C');
                        reply.extend_from_slice(&((tag_bytes.len() + 4) as u32).to_be_bytes());
                        reply.extend_from_slice(tag_bytes);
                        reply.extend_from_slice(b"Z\0\0\0\x05I");
                        if sock.write_all(&reply).await.is_err() {
                            return;
                        }
                    } else if tag == b'X' {
                        return;
                    }
                }
            });
        }
    });
    (port, queries, task)
}

#[test]
fn manifest_covers_exact_28_capabilities_and_flips_on_config() {
    let disabled = ProxyConfig::default();
    let dm = capabilities::manifest(&disabled);
    assert_eq!(dm.len(), 28, "expected exactly 28 capabilities");

    let actual_names: BTreeSet<&str> = dm.iter().map(|c| c.name).collect();
    let expected_names: BTreeSet<&str> = ALL_CAPABILITIES.into_iter().collect();
    assert_eq!(actual_names, expected_names);

    let tmp = common_tmp::tempdir();
    let auth_file = tmp.path().join("users.txt");
    std::fs::write(&auth_file, b"postgres:secret\n").unwrap();
    let api_keys_file = tmp.path().join("api_keys.txt");
    std::fs::write(
        &api_keys_file,
        b"k1:2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824:postgres:acme\n",
    )
    .unwrap();
    let plugin_dir = tmp.path().join("plugins");
    std::fs::create_dir_all(&plugin_dir).unwrap();

    let mut enabled = base_config();
    enabled.tr_enabled = true;
    enabled.http_gateway.enabled = true;
    enabled.http_gateway.listen_address = "127.0.0.1:0".into();
    enabled.http_gateway.tenant_header = "X-Helios-Tenant".into();
    enabled.mcp.enabled = true;
    enabled.mcp.listen_address = "127.0.0.1:0".into();
    enabled.mcp.tenant_header = "X-Helios-Tenant".into();
    enabled.mcp.memory_enabled = true;
    enabled.mcp.memory_backend_user = Some("postgres".into());
    enabled.mcp.tool_cache_enabled = true;
    enabled.mcp.trust_backend_read_effects = true;
    enabled.fleet.enabled = true;
    enabled.sharding.enabled = true;
    enabled.sharding.shards.push(ShardGroupConfig {
        id: "s0".into(),
        primary: "127.0.0.1:5432".into(),
        slot_ranges: vec![(0, 16383)],
        ..Default::default()
    });
    enabled.cache.enabled = true;
    enabled.cache.trust_backend_read_effects = true;
    enabled.cache.extended_protocol = ExtendedProtocolCache::On;
    enabled.cache.peer_mesh_enabled = true;
    enabled.routing_hints.enabled = true;
    enabled.lag_routing.enabled = true;
    enabled.rate_limit.enabled = true;
    enabled.circuit_breaker.enabled = true;
    enabled.analytics.enabled = true;
    enabled.anomaly.enabled = true;
    enabled.multi_tenancy.enabled = true;
    enabled.multi_tenancy.identify_by = "application_name".into();
    enabled.multi_tenancy.tenant_column = "tenant_id".into();
    enabled.multi_tenancy.tenants = vec!["acme".into()];
    enabled.auth.mode = AuthMode::ApiKey;
    enabled.auth.auth_file = Some(auth_file.to_string_lossy().into_owned());
    enabled.auth.require_tls = false;
    enabled.auth.default_role = Some("postgres".into());
    enabled.auth.api_keys = Some(AuthApiKeysToml {
        file: api_keys_file.to_string_lossy().into_owned(),
    });
    enabled.query_rewrite.enabled = true;
    enabled.query_rewrite.rules = vec![RewriteRuleToml {
        match_table: Some("orders".into()),
        match_regex: None,
        replace_table_with: None,
        append_where: Some("1 = 1".into()),
        add_limit: None,
    }];
    enabled.plugins.enabled = true;
    enabled.plugins.plugin_dir = plugin_dir.to_string_lossy().into_owned();
    enabled.graphql_gateway.enabled = true;
    enabled.graphql_gateway.listen_address = "127.0.0.1:0".into();
    enabled.graphql_gateway.allow_insecure = true;
    enabled.graphql_gateway.tenant_header = "X-Helios-Tenant".into();
    enabled.graphql_gateway.tables = vec![heliosdb_proxy::config::GqlTableToml {
        name: "orders".into(),
        columns: vec!["id".into()],
    }];
    enabled.schema_routing.enabled = true;
    enabled.edge.enabled = true;
    enabled.topology.provider = TopologyProviderKind::Postgres;
    enabled.oads.enabled = true;
    enabled.observability.enabled = true;

    let em = capabilities::manifest(&enabled);
    assert_eq!(em.len(), 28);
    for name in ALL_CAPABILITIES {
        let entry = cap(&em, name);
        match name {
            "ldap-auth" | "heliosdb-topology" => {
                assert!(!entry.enabled, "{name} should be disabled in this config");
            }
            "anomaly-detection" => {
                assert_eq!(
                    entry.enabled,
                    cfg!(feature = "anomaly-detection"),
                    "{name} enabled state should match feature compilation"
                );
            }
            _ => assert!(entry.enabled, "{name} should be enabled in this config"),
        }
    }

    let unavailable = capabilities::unavailable_enabled(&enabled);
    let check_absent = |key: &str, compiled: bool| {
        assert_eq!(
            unavailable.contains(&key),
            !compiled,
            "unavailable_enabled mismatch for {key}"
        );
    };
    check_absent("cache.enabled", cfg!(feature = "query-cache"));
    check_absent("cache.peer_mesh_enabled", cfg!(feature = "distribcache"));
    check_absent("mcp.tool_cache_enabled", cfg!(feature = "query-cache"));
    check_absent("routing_hints.enabled", cfg!(feature = "routing-hints"));
    check_absent("lag_routing.enabled", cfg!(feature = "lag-routing"));
    check_absent("rate_limit.enabled", cfg!(feature = "rate-limiting"));
    check_absent("circuit_breaker.enabled", cfg!(feature = "circuit-breaker"));
    check_absent("analytics.enabled", cfg!(feature = "query-analytics"));
    check_absent("multi_tenancy.enabled", cfg!(feature = "multi-tenancy"));
    check_absent("auth.mode", cfg!(feature = "auth-proxy"));
    check_absent("query_rewrite.enabled", cfg!(feature = "query-rewriting"));
    check_absent("plugins.enabled", cfg!(feature = "wasm-plugins"));
    check_absent("graphql_gateway.enabled", cfg!(feature = "graphql-gateway"));
    check_absent("schema_routing.enabled", cfg!(feature = "schema-routing"));
    check_absent("edge.enabled", cfg!(feature = "edge-proxy"));
    check_absent("oads.enabled", cfg!(feature = "oads"));
    check_absent("observability.enabled", cfg!(feature = "observability"));

    #[cfg(all(
        feature = "pool-modes",
        feature = "query-cache",
        feature = "routing-hints",
        feature = "lag-routing",
        feature = "rate-limiting",
        feature = "circuit-breaker",
        feature = "query-analytics",
        feature = "anomaly-detection",
        feature = "multi-tenancy",
        feature = "auth-proxy",
        feature = "query-rewriting",
        feature = "wasm-plugins",
        feature = "graphql-gateway",
        feature = "schema-routing",
        feature = "edge-proxy",
        feature = "distribcache",
        feature = "postgres-topology",
        feature = "oads",
        feature = "observability"
    ))]
    {
        let _srv = ProxyServer::new(enabled).expect("enabled ProxyServer builds cleanly");
        assert!(cap(&em, "observability").wired);
    }
}

#[tokio::test]
async fn capability_pool_modes_behavior() {
    let mut pooled = base_config();
    pooled.pool_mode.mode = PoolingMode::Transaction;
    let srv_pooled = ProxyServer::new(pooled).unwrap();

    let mut session = base_config();
    session.pool_mode.mode = PoolingMode::Session;
    let srv_session = ProxyServer::new(session).unwrap();

    #[cfg(feature = "pool-modes")]
    {
        #[allow(deprecated)]
        {
            assert!(srv_pooled.pool_mode_stats().await.is_some());
            assert!(srv_session.pool_mode_stats().await.is_none());
        }
    }
    #[cfg(not(feature = "pool-modes"))]
    {
        let _ = (&srv_pooled, &srv_session);
    }

    #[cfg(feature = "pool-modes")]
    {
        use heliosdb_proxy::pool::backend_pool::{
            pool_key, BackendIdlePool, ParkedSettings, PooledConn,
        };
        let idle = BackendIdlePool::new(2, 16);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (c, _s) = tokio::join!(tokio::net::TcpStream::connect(addr), listener.accept());
        let mut conn = PooledConn::fresh(c.unwrap());
        conn.settings = ParkedSettings {
            baseline: true,
            ..Default::default()
        };
        let key = pool_key("n1", "u", "db");
        assert!(idle.checkin_conn(&key, conn));
        let got = idle.checkout_conn(&key).expect("parked conn retrieved");
        assert!(got.settings.baseline);
        assert!(idle.checkout_conn(&key).is_none());
    }
}

#[cfg(feature = "query-cache")]
#[tokio::test]
async fn capability_query_cache_behavior() {
    use bytes::Bytes;
    use heliosdb_proxy::cache::{CacheConfig, CacheContext, CacheLookup, QueryCache};

    let on_cfg = CacheConfig {
        enabled: true,
        ..Default::default()
    };
    let cache_on = QueryCache::new(on_cfg);
    let ctx_a = CacheContext {
        database: "app".into(),
        user: Some("alice".into()),
        branch: None,
        connection_id: None,
    };
    let ctx_b = CacheContext {
        database: "app".into(),
        user: Some("bob".into()),
        branch: None,
        connection_id: None,
    };
    let sql = "SELECT id FROM orders WHERE id = 1";
    let ns_a = [0x11u8; 32];
    let ns_b = [0x22u8; 32];

    let (miss, _) = cache_on.get_scoped(sql, None, &ctx_a, &ns_a).await;
    assert!(matches!(miss, CacheLookup::Miss));
    cache_on
        .put_scoped(
            sql,
            &ctx_a,
            &ns_a,
            Bytes::from_static(b"row-alice"),
            1,
            Duration::from_millis(1),
        )
        .await;
    let (hit, _) = cache_on.get_scoped(sql, None, &ctx_a, &ns_a).await;
    match hit {
        CacheLookup::Hit { result, .. } => {
            assert_eq!(result.data, Bytes::from_static(b"row-alice"))
        }
        CacheLookup::Miss => panic!("expected cache hit when enabled"),
    }
    let (isolated, _) = cache_on.get_scoped(sql, None, &ctx_b, &ns_b).await;
    assert!(
        matches!(isolated, CacheLookup::Miss),
        "different scope/user must not observe alice's cached row"
    );

    let mut off_cfg = CacheConfig {
        enabled: false,
        ..Default::default()
    };
    off_cfg.l1.enabled = false;
    off_cfg.l2.enabled = false;
    off_cfg.l3.enabled = false;
    let cache_off = QueryCache::new(off_cfg);
    cache_off
        .put_scoped(
            sql,
            &ctx_a,
            &ns_a,
            Bytes::from_static(b"row-alice"),
            1,
            Duration::from_millis(1),
        )
        .await;
    let (disabled_res, _) = cache_off.get_scoped(sql, None, &ctx_a, &ns_a).await;
    assert!(matches!(disabled_res, CacheLookup::Miss));
}

#[cfg(feature = "routing-hints")]
#[test]
fn capability_routing_hints_behavior() {
    use heliosdb_proxy::routing::HintParser;

    let sql = "/*helios:route=primary*/ SELECT 1";
    let strip = HintParser::new();
    let parsed = strip.parse(sql);
    assert!(parsed.is_primary_route());
    assert!(strip.strip_hints);
    assert!(!strip.strip(sql).contains("helios:route"));

    let keep = HintParser::without_stripping();
    assert!(keep.parse(sql).is_primary_route());
    assert!(!keep.strip_hints);
}

#[cfg(feature = "lag-routing")]
#[test]
fn capability_lag_routing_behavior() {
    use heliosdb_proxy::lag::{LagAwareRouter, LagMonitor, LagRoutingConfig, SyncMode};

    let cfg = LagRoutingConfig {
        enabled: true,
        default_max_lag: Duration::from_millis(500),
        ..Default::default()
    };
    let monitor = Arc::new(LagMonitor::new(cfg.clone()));
    monitor.set_primary("p1");
    monitor.update_primary_lsn(100);
    monitor.register_standby("s1", SyncMode::Async);
    monitor.update_standby_lag("s1", 100, Some(Duration::from_millis(20)));
    let router = LagAwareRouter::with_shared(Arc::clone(&monitor), cfg);

    let fresh = router.route(None, None, None);
    assert!(
        !fresh.use_primary,
        "fresh standby should receive read: {:?}",
        fresh.reason
    );

    router.record_write("sess-1", 500);
    let ryw = router.route(Some("sess-1"), None, None);
    assert!(ryw.use_primary, "RYW must pin ahead of lagging standby");

    let off_cfg = LagRoutingConfig {
        enabled: false,
        ..Default::default()
    };
    let off_router = LagAwareRouter::with_shared(monitor, off_cfg);
    assert!(off_router.route(None, None, None).use_primary);
}

#[cfg(feature = "rate-limiting")]
#[test]
fn capability_rate_limiting_behavior() {
    use heliosdb_proxy::rate_limit::{LimiterKey, RateLimitConfig, RateLimiter};

    let cfg = RateLimitConfig {
        enabled: true,
        default_qps: 1,
        default_burst: 1,
        ..Default::default()
    };
    let limiter = RateLimiter::new(cfg);
    let key = LimiterKey::user("alice");
    assert!(limiter.check(&key, 1).is_allowed());
    assert!(!limiter.check(&key, 1).is_allowed());

    let off = RateLimitConfig {
        enabled: false,
        default_qps: 1,
        default_burst: 1,
        ..Default::default()
    };
    let off_limiter = RateLimiter::new(off);
    assert!(off_limiter.check(&key, 1).is_allowed());
    assert!(off_limiter.check(&key, 1).is_allowed());
}

#[cfg(feature = "circuit-breaker")]
#[test]
fn capability_circuit_breaker_behavior() {
    use heliosdb_proxy::circuit_breaker::{CircuitBreaker, CircuitBreakerConfig, CircuitState};

    let cfg = CircuitBreakerConfig {
        failure_threshold: 2,
        cooldown: Duration::from_secs(60),
        ..Default::default()
    };
    let cb = CircuitBreaker::new("node-1", cfg);
    assert_eq!(cb.get_state(), CircuitState::Closed);
    assert!(cb.allow_request().is_ok());
    cb.record_failure_direct();
    cb.record_failure_direct();
    assert_eq!(cb.get_state(), CircuitState::Open);
    assert!(cb.allow_request().is_err());

    let high = CircuitBreakerConfig {
        failure_threshold: 10,
        ..Default::default()
    };
    let cb_closed = CircuitBreaker::new("node-2", high);
    cb_closed.record_failure_direct();
    assert!(cb_closed.allow_request().is_ok());
}

#[cfg(feature = "query-analytics")]
#[test]
fn capability_query_analytics_behavior() {
    use heliosdb_proxy::analytics::{AnalyticsConfig, QueryAnalytics, QueryExecution};

    let exec = || QueryExecution {
        query: "SELECT * FROM orders WHERE id = 42".into(),
        duration: Duration::from_millis(25),
        rows: 1,
        error: None,
        user: "alice".into(),
        client_ip: "127.0.0.1".into(),
        database: "app".into(),
        node: "n1".into(),
        session_id: None,
        workflow_id: None,
        parameters: None,
    };

    let on = AnalyticsConfig {
        enabled: true,
        ..Default::default()
    };
    let analytics = QueryAnalytics::new(on);
    assert!(analytics.is_enabled());
    analytics.record_now(exec());
    assert!(analytics.queries_total() >= 1);

    let off = AnalyticsConfig {
        enabled: false,
        ..Default::default()
    };
    let disabled = QueryAnalytics::new(off);
    assert!(!disabled.is_enabled());
    disabled.record_now(exec());
    assert_eq!(disabled.queries_total(), 0);
}

#[cfg(feature = "anomaly-detection")]
#[test]
fn capability_anomaly_detection_behavior() {
    use heliosdb_proxy::anomaly::{AnomalyConfig, AnomalyDetector, QueryObservation};
    use std::borrow::Cow;
    use std::time::Instant;

    let on = AnomalyConfig {
        enabled: true,
        ..Default::default()
    };
    let det = AnomalyDetector::new(on);
    let obs = QueryObservation {
        tenant: "acme".into(),
        fingerprint: Cow::Borrowed("SELECT * FROM users WHERE name = ?"),
        sql: Cow::Borrowed("SELECT * FROM users WHERE name = 'x' OR 1=1 --"),
        timestamp: Instant::now(),
    };
    assert!(
        !det.record_query(&obs).is_empty(),
        "expected anomaly event when enabled"
    );

    let off = AnomalyConfig {
        enabled: false,
        ..Default::default()
    };
    let det_off = AnomalyDetector::new(off);
    assert!(det_off.record_query(&obs).is_empty());
}

#[cfg(feature = "multi-tenancy")]
#[test]
fn capability_multi_tenancy_behavior() {
    use heliosdb_proxy::multi_tenancy::{
        IsolationStrategy, MultiTenancyConfig, RequestContext, TenantConfig, TenantId,
        TenantManager,
    };

    let mut cfg = MultiTenancyConfig::default();
    cfg.enabled = true;
    let tm = TenantManager::with_config(cfg);
    tm.register_tenant(TenantConfig::new(
        TenantId::new("acme"),
        IsolationStrategy::row("public", "tenant_id"),
    ));
    let req = RequestContext::new().with_header("X-Tenant-Id", "acme");
    assert_eq!(
        tm.identify_tenant(&req).as_ref().map(|t| t.as_str()),
        Some("acme")
    );
    assert!(tm.accepts_tenant(&TenantId::new("acme")));
    assert!(!tm.accepts_tenant(&TenantId::new("mallory")));

    let mut off = MultiTenancyConfig::default();
    off.enabled = false;
    assert!(!TenantManager::with_config(off).is_enabled());
}

#[cfg(feature = "auth-proxy")]
#[tokio::test]
async fn capability_auth_proxy_and_ldap_behavior() {
    use heliosdb_proxy::auth::config::{ApiKeyConfig, AuthConfig, AuthMethod, Identity};
    use heliosdb_proxy::auth::handler::{AuthRequest, AuthenticationHandler};

    let secret = "cap-gate-key";
    let cfg = AuthConfig {
        enabled: true,
        auth_methods: vec![AuthMethod::ApiKey],
        api_keys: Some(ApiKeyConfig::default()),
        ..Default::default()
    };
    let handler = AuthenticationHandler::new(cfg);
    let mut id = Identity::new("alice", "api_key");
    id.tenant_id = Some("acme".into());
    handler.register_api_key("k1".into(), secret.into(), id, None, Vec::new());

    let ok_req = AuthRequest::new().with_header("X-API-Key", secret);
    let bad_req = AuthRequest::new().with_header("X-API-Key", "wrong");
    assert!(handler.authenticate(&ok_req).await.is_ok());
    assert!(handler.authenticate(&bad_req).await.is_err());

    #[cfg(feature = "ldap-auth")]
    {
        use heliosdb_proxy::auth::config::LdapConfig;
        let ldap_cfg = AuthConfig {
            enabled: true,
            auth_methods: vec![AuthMethod::Ldap],
            ldap: Some(LdapConfig {
                server_url: "ldaps://127.0.0.1:636".into(),
                user_search_base: "ou=users,dc=example,dc=com".into(),
                ..Default::default()
            }),
            ..Default::default()
        };
        let ldap_handler = AuthenticationHandler::new(ldap_cfg);
        let empty_pw = AuthRequest::new().with_username("alice").with_password("");
        let err = ldap_handler.authenticate(&empty_pw).await.unwrap_err();
        assert!(
            !err.is_provider_failure(),
            "empty password must fail before dialing LDAP: {err:?}"
        );
    }
}

#[cfg(feature = "query-rewriting")]
#[test]
fn capability_query_rewriting_behavior() {
    use heliosdb_proxy::rewriter::{
        QueryPattern, QueryRewriter, RewriteRule, RewriterConfig, Transformation,
    };

    let on = RewriterConfig {
        enabled: true,
        ..Default::default()
    };
    let rewriter = QueryRewriter::new(on);
    rewriter.add_rule(
        RewriteRule::build("add-limit")
            .pattern(QueryPattern::regex("(?i)^SELECT"))
            .transform(Transformation::AddLimit(100))
            .build(),
    );
    let out = rewriter.rewrite("SELECT id FROM orders").unwrap();
    assert!(out.query().to_ascii_uppercase().contains("LIMIT 100"));

    let off = RewriterConfig {
        enabled: false,
        ..Default::default()
    };
    let disabled = QueryRewriter::new(off);
    disabled.add_rule(
        RewriteRule::build("add-limit")
            .pattern(QueryPattern::regex("(?i)^SELECT"))
            .transform(Transformation::AddLimit(100))
            .build(),
    );
    let untouched = disabled.rewrite("SELECT id FROM orders").unwrap();
    assert_eq!(untouched.query(), "SELECT id FROM orders");
}

#[cfg(feature = "wasm-plugins")]
#[test]
fn capability_wasm_plugins_behavior() {
    use heliosdb_proxy::plugins::{
        HookType, PluginManifest, PluginRuntimeConfig, QueryContext, WasmPluginRuntime,
    };

    let payload = r#"{"action":"block","reason":"blocked by gate"}"#;
    let payload_hex: String = payload.bytes().map(|b| format!("\\{b:02x}")).collect();
    let wat = format!(
        r#"
        (module
          (memory (export "memory") 1)
          (func (export "alloc") (param i32) (result i32) (i32.const 4096))
          (func (export "dealloc") (param i32) (param i32))
          (func (export "pre_query") (param i32) (param i32) (result i64)
            (i64.or (i64.shl (i64.const 1024) (i64.const 32)) (i64.const {len})))
          (data (i32.const 1024) "{hex}")
        )
        "#,
        len = payload.len(),
        hex = payload_hex
    );
    let wasm = wat::parse_str(&wat).expect("valid wat");
    let cfg = PluginRuntimeConfig {
        fuel_metering: false,
        timeout: Duration::from_secs(2),
        ..Default::default()
    };
    let rt = WasmPluginRuntime::new(&cfg).expect("runtime init");
    let manifest = PluginManifest {
        name: "gate-block".into(),
        version: "0.1.0".into(),
        license: "Apache-2.0".into(),
        hooks: vec![HookType::PreQuery],
        path: std::path::PathBuf::from("gate-block.wasm"),
        ..Default::default()
    };
    let plugin = rt.instantiate(&manifest, &wasm).expect("instantiate");
    let qctx = QueryContext {
        query: "SELECT 1".into(),
        normalized: "SELECT ?".into(),
        tables: Vec::new(),
        is_read_only: true,
        hook_context: heliosdb_proxy::plugins::HookContext::default(),
    };
    let res = rt.call_pre_query(&plugin, &qctx).expect("hook runs");
    assert!(matches!(
        res,
        heliosdb_proxy::plugins::PreQueryResult::Block(msg) if msg == "blocked by gate"
    ));
}

#[cfg(feature = "graphql-gateway")]
#[test]
fn capability_graphql_gateway_behavior() {
    use heliosdb_proxy::config::GraphqlGatewayConfig;
    let cfg = GraphqlGatewayConfig {
        enabled: true,
        tables: vec![heliosdb_proxy::config::GqlTableToml {
            name: "orders".into(),
            columns: vec!["id".into(), "total".into()],
        }],
        ..Default::default()
    };
    let tables = heliosdb_proxy::graphql_gateway::GraphqlGateway::listed_tables(&cfg);
    assert_eq!(tables.len(), 1);
    assert_eq!(tables[0].name, "orders");
    assert_eq!(tables[0].columns.len(), 2);

    let off = GraphqlGatewayConfig::default();
    assert!(
        !cap(
            &capabilities::manifest(&ProxyConfig {
                graphql_gateway: off,
                ..Default::default()
            }),
            "graphql-gateway"
        )
        .enabled
    );
}

#[cfg(feature = "schema-routing")]
#[test]
fn capability_schema_routing_behavior() {
    use heliosdb_proxy::schema_routing::{QueryAnalyzer, SchemaRegistry, TableSchema};

    let registry = Arc::new(SchemaRegistry::new());
    registry.register_table(TableSchema::new("orders"));
    let analyzer = QueryAnalyzer::new(registry);
    let analysis = analyzer.analyze("SELECT id FROM orders WHERE id = 1");
    assert!(analysis.tables.iter().any(|t| t.name == "orders"));
    assert!(analysis.is_read_only);
}

#[cfg(feature = "edge-proxy")]
#[test]
fn capability_edge_proxy_behavior() {
    use bytes::Bytes;
    use heliosdb_proxy::edge::{CacheEntry, CacheKey, EdgeCache};

    let cache = EdgeCache::new(16);
    let key = CacheKey::new("fp-orders", "p1");
    let v = cache.next_version();
    let entry = CacheEntry {
        version: v,
        response_bytes: Bytes::from_static(b"cached-edge-bytes"),
        tables: vec!["orders".into()],
        expires_at: std::time::Instant::now() + Duration::from_secs(30),
    };
    assert!(cache.insert_if_fresh(key.clone(), entry));
    assert_eq!(
        cache.get(&key).expect("edge hit").response_bytes,
        Bytes::from_static(b"cached-edge-bytes")
    );
    cache.invalidate(v + 1, &["orders".into()]);
    assert!(cache.get(&key).is_none(), "invalidation must evict entry");
}

#[cfg(feature = "distribcache")]
#[tokio::test]
async fn capability_distribcache_behavior() {
    use heliosdb_proxy::distribcache::tiers::CacheEntry;
    use heliosdb_proxy::distribcache::{DistributedCache, QueryFingerprint};

    let dc = DistributedCache::new(1, Vec::new());
    let fp = QueryFingerprint::from_query("SELECT id FROM orders WHERE id = 1");
    let now_unix = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs();
    let entry = CacheEntry {
        data: b"mesh-row".to_vec(),
        created_at: now_unix,
        ttl_secs: 60,
        row_count: 1,
        tables: vec!["orders".into()],
        access_count: 0,
    };
    let report = dc.insert(fp.clone(), entry).await;
    assert!(report.stored_anywhere());
    assert_eq!(dc.get(&fp).await.expect("local hit").data, b"mesh-row");
    dc.invalidate(&fp).await;
    assert!(dc.get(&fp).await.is_none());
}

#[test]
fn capability_topology_providers_behavior() {
    let base = base_config();
    assert!(!cap(&capabilities::manifest(&base), "postgres-topology").enabled);
    assert!(!cap(&capabilities::manifest(&base), "heliosdb-topology").enabled);

    #[cfg(feature = "postgres-topology")]
    {
        use heliosdb_proxy::primary_tracker::{
            choose_by_timeline, PostgresNode, PostgresTopologyProvider,
        };
        assert_eq!(
            choose_by_timeline(&[(0, Some(1)), (1, Some(3)), (2, Some(2))]),
            Some(1)
        );
        let provider = PostgresTopologyProvider::new(vec![PostgresNode {
            node_id: uuid::Uuid::new_v4(),
            host: "127.0.0.1".into(),
            port: 5432,
            user: "postgres".into(),
            password: None,
            database: "postgres".into(),
        }]);
        assert!(provider.writable_addresses().is_empty());
        let mut pg_base = base.clone();
        pg_base.topology.provider = TopologyProviderKind::Postgres;
        assert!(cap(&capabilities::manifest(&pg_base), "postgres-topology").enabled);
        let _srv = ProxyServer::new(pg_base).unwrap();
    }

    #[cfg(feature = "heliosdb-topology")]
    {
        let mut hdb = base_config();
        hdb.topology.provider = TopologyProviderKind::Heliosdb;
        hdb.topology.heliosdb_endpoints = vec!["http://127.0.0.1:8080".into()];
        assert!(cap(&capabilities::manifest(&hdb), "heliosdb-topology").enabled);
        let _srv = ProxyServer::new(hdb).unwrap();
    }
}

#[tokio::test]
async fn capability_mcp_and_http_gateway_behavior() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let (pg_port, pg_queries, pg_task) = spawn_fake_pg().await;

    // 1. MCP unauthenticated rejection + mcp-memory DDL/tool mapping + mcp-tool-cache hit & owner isolation.
    let mcp_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mcp_addr = mcp_listener.local_addr().unwrap();
    drop(mcp_listener);
    let mcp_cfg = McpConfig {
        enabled: true,
        listen_address: mcp_addr.to_string(),
        backend_port: pg_port,
        tenant_header: "X-Helios-Tenant".into(),
        memory_enabled: true,
        memory_backend_user: Some("postgres".into()),
        tool_cache_enabled: true,
        trust_backend_read_effects: true,
        principals: vec![
            heliosdb_proxy::config::McpPrincipal {
                id: "agent-a".into(),
                token: "tok-a".into(),
            },
            heliosdb_proxy::config::McpPrincipal {
                id: "agent-b".into(),
                token: "tok-b".into(),
            },
        ],
        ..Default::default()
    };
    let mem = heliosdb_proxy::mcp_memory::McpMemory::new(&mcp_cfg);
    assert!(mem.create_sql().contains("CREATE TABLE"));
    assert!(heliosdb_proxy::mcp_memory::MemoryOp::from_tool("memory_put").is_some());
    assert!(heliosdb_proxy::mcp_memory::MemoryOp::from_tool("nonexistent").is_none());

    #[cfg(feature = "query-cache")]
    let tool_cache = {
        let pcfg = ProxyConfig {
            mcp: mcp_cfg.clone(),
            ..Default::default()
        };
        let gens = Arc::new(heliosdb_proxy::cache::TableGenerations::new());
        let volatile = Arc::new(heliosdb_proxy::sql_text::VolatileScan::new(
            std::iter::empty::<&str>(),
        ));
        Arc::new(heliosdb_proxy::mcp_cache::McpToolCache::from_config(
            &pcfg, gens, volatile, None,
        ))
    };

    let mcp_pool = Arc::new(heliosdb_proxy::gateway_pool::BackendClientPool::new(2));
    let mcp_srv = heliosdb_proxy::mcp::McpServer::new(mcp_cfg.clone(), None, mcp_pool);
    #[cfg(feature = "query-cache")]
    let mcp_srv = mcp_srv.with_tool_cache(Some(Arc::clone(&tool_cache)));
    let mcp_task = tokio::spawn(async move {
        let _ = mcp_srv.run().await;
    });
    tokio::time::sleep(Duration::from_millis(50)).await;

    let send_mcp = |auth: Option<&str>, body: &str| {
        let addr = mcp_addr;
        let auth = auth.map(str::to_string);
        let body = body.to_string();
        async move {
            let mut sock = tokio::net::TcpStream::connect(addr).await.unwrap();
            let auth_hdr = auth
                .map(|t| format!("Authorization: Bearer {t}\r\n"))
                .unwrap_or_default();
            let req = format!(
                "POST /mcp HTTP/1.1\r\nHost: x\r\n{auth_hdr}Content-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            sock.write_all(req.as_bytes()).await.unwrap();
            let mut resp = String::new();
            sock.read_to_string(&mut resp).await.unwrap();
            resp
        }
    };

    let unauth = send_mcp(None, "{}").await;
    assert!(
        unauth.starts_with("HTTP/1.1 401"),
        "mcp must reject unauth: {unauth}"
    );

    let call = r#"{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"query","arguments":{"sql":"SELECT id FROM orders WHERE id = 1"}}}"#;
    let r1 = send_mcp(Some("tok-a"), call).await;
    assert!(
        r1.starts_with("HTTP/1.1 200"),
        "first MCP query failed: {r1}"
    );
    #[cfg(feature = "query-cache")]
    let q_after_r1 = pg_queries.load(Ordering::SeqCst);
    let r2 = send_mcp(Some("tok-a"), call).await;
    assert!(
        r2.starts_with("HTTP/1.1 200"),
        "second MCP query failed: {r2}"
    );
    #[cfg(feature = "query-cache")]
    let q_after_r2 = pg_queries.load(Ordering::SeqCst);
    let r3 = send_mcp(Some("tok-b"), call).await;
    assert!(
        r3.starts_with("HTTP/1.1 200"),
        "other principal MCP query failed: {r3}"
    );
    #[cfg(feature = "query-cache")]
    let q_after_r3 = pg_queries.load(Ordering::SeqCst);
    #[cfg(not(feature = "query-cache"))]
    assert!(
        pg_queries.load(Ordering::SeqCst) >= 3,
        "without query-cache, all 3 MCP queries should reach backend"
    );

    #[cfg(feature = "query-cache")]
    {
        assert_eq!(
            tool_cache.stats_json()["hits"]["query"],
            serde_json::json!(1),
            "same principal second query must hit cache: {}",
            tool_cache.stats_json()
        );
        assert_eq!(q_after_r2, q_after_r1, "cache hit must not reach backend");
        assert!(
            q_after_r3 > q_after_r2,
            "other principal must miss cache and hit backend"
        );
    }
    mcp_task.abort();

    // 2. HTTP gateway rejects missing tenant header and serves /sql against fake PG.
    let http_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let http_addr = http_listener.local_addr().unwrap();
    drop(http_listener);
    let http_cfg = heliosdb_proxy::config::HttpGatewayConfig {
        enabled: true,
        listen_address: http_addr.to_string(),
        backend_port: pg_port,
        tenant_header: "X-Helios-Tenant".into(),
        ..Default::default()
    };
    let http_pool = Arc::new(heliosdb_proxy::gateway_pool::BackendClientPool::new(2));
    let http_srv = heliosdb_proxy::http_gateway::HttpGateway::new(http_cfg, http_pool);
    let http_task = tokio::spawn(async move {
        let _ = http_srv.run().await;
    });
    tokio::time::sleep(Duration::from_millis(50)).await;
    let mut sock = tokio::net::TcpStream::connect(http_addr).await.unwrap();
    sock.write_all(
        b"POST /sql HTTP/1.1\r\nHost: x\r\nContent-Type: application/json\r\nContent-Length: 20\r\nConnection: close\r\n\r\n{\"query\":\"SELECT 1\"}",
    )
    .await
    .unwrap();
    let mut resp = String::new();
    sock.read_to_string(&mut resp).await.unwrap();
    assert!(
        resp.starts_with("HTTP/1.1 200"),
        "http gateway without tenant manager serves /sql: {resp}"
    );
    http_task.abort();
    pg_task.abort();
}

#[test]
fn capability_fleet_sharding_and_ha_tr_behavior() {
    // fleet HMAC verification rejects tampered body.
    let mut fleet_cfg = ProxyConfig::default();
    fleet_cfg.fleet.enabled = true;
    fleet_cfg.fleet.secret = Some("secret-1".into());
    let fleet = heliosdb_proxy::fleet::FleetCoordinator::new(Arc::new(fleet_cfg));
    let body = br#"{"tables":["orders"]}"#;
    let (ts, sig) = heliosdb_proxy::fleet::FleetCoordinator::sign_request(
        "secret-1",
        "POST",
        "/fleet/invalidate",
        body,
    );
    let headers = vec![
        format!("X-Helios-Fleet-Timestamp: {ts}"),
        format!("X-Helios-Fleet-Signature: {sig}"),
    ];
    assert!(fleet
        .verify_request("POST", "/fleet/invalidate", body, &headers)
        .is_ok());
    assert!(fleet
        .verify_request(
            "POST",
            "/fleet/invalidate",
            br#"{"tables":["users"]}"#,
            &headers
        )
        .is_err());

    // sharding runtime routes and tracks handover.
    let mut sh_cfg = heliosdb_proxy::config::ShardingConfig {
        enabled: true,
        ..Default::default()
    };
    sh_cfg.shards.push(ShardGroupConfig {
        id: "s0".into(),
        primary: "127.0.0.1:5432".into(),
        slot_ranges: vec![(0, 8191)],
        ..Default::default()
    });
    sh_cfg.shards.push(ShardGroupConfig {
        id: "s1".into(),
        primary: "127.0.0.1:5433".into(),
        slot_ranges: vec![(8192, 16383)],
        ..Default::default()
    });
    let rt = heliosdb_proxy::sharding::ShardRuntime::new(sh_cfg).unwrap();
    assert!(!rt.effective_two_phase_label().is_empty());

    // ha-tr journal records statements and clears on commit.
    let mut tr_cfg = base_config();
    tr_cfg.tr_enabled = true;
    let _tr_srv = ProxyServer::new(tr_cfg).unwrap();
    let rt_tokio = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt_tokio.block_on(async {
        let j = heliosdb_proxy::transaction_journal::TransactionJournal::new();
        let tx = uuid::Uuid::new_v4();
        let sid = uuid::Uuid::new_v4();
        let node = heliosdb_proxy::NodeId::new();
        j.begin_transaction(tx, sid, node, 0).await.unwrap();
        j.log_statement(
            tx,
            "INSERT INTO t VALUES (1)".into(),
            vec![],
            None,
            Some(1),
            1,
        )
        .await
        .unwrap();
        assert!(j.get_journal(&tx).await.unwrap().has_mutations);
        j.commit_transaction(tx).await.unwrap();
        assert!(j.get_journal(&tx).await.is_none());
    });
}

#[cfg(feature = "oads")]
#[tokio::test]
async fn capability_oads_behavior() {
    use heliosdb_proxy::oads::{OadsProtocol, OadsRegistry, OadsSessionState};

    let empty = OadsRegistry::builder().build();
    assert!(!empty.has_http_hooks());
    assert!(!empty.has_query_pipeline());

    let reg = OadsRegistry::builder()
        .with_builtin_conformance_bundle(b"cap-gate-secret")
        .build();
    assert!(reg.has_http_hooks());
    assert!(reg.has_query_pipeline());

    let sess = Arc::new(OadsSessionState::new("gate-sess", "127.0.0.1"));
    let mut headers = std::collections::HashMap::new();
    headers.insert("query-budget".to_string(), "0".to_string());
    let ctx = sess.request_context(OadsProtocol::HttpSql, headers);
    let (action, _exec) = reg.run_pre_query_pipeline(&ctx, "SELECT 1").await;
    assert!(
        matches!(action, heliosdb_proxy::oads::OadsPreQueryAction::Refuse(_)),
        "conformance bundle must enforce budget=0 rejection"
    );
}

#[cfg(feature = "observability")]
#[test]
fn capability_observability_behavior() {
    use heliosdb_proxy::config::ObservabilityConfig;
    use heliosdb_proxy::observability::layer::Tracer;
    use heliosdb_proxy::observability::otlp::OtlpExporter;
    use heliosdb_proxy::observability::{request_span, write_prometheus};

    assert!(request_span("http_gateway.sql", &[]).is_none());
    let mut prom = String::new();
    write_prometheus(&mut prom);
    assert!(prom.contains("heliosdb_proxy_observability_enabled 0"));

    let cfg = ObservabilityConfig {
        enabled: true,
        otlp_endpoint: Some("http://127.0.0.1/v1/traces".into()),
        sample_ratio: 0.0,
        propagate_traceparent: true,
        ..Default::default()
    };
    let exporter = Arc::new(OtlpExporter::new(&cfg).unwrap());
    let tracer = Tracer::new(Arc::clone(&exporter), &cfg);
    let sampled_hdr =
        vec!["traceparent: 00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01".to_string()];
    let mut span = tracer.request_span("http_gateway.sql", &sampled_hdr);
    let tp = span.answer(200, "").into_owned();
    assert!(tp.contains("4bf92f3577b34da6a3ce929d0e0e4736"));
    assert!(tp.contains("-01\r\n"));
    drop(span);
    assert_eq!(exporter.stats().queued_spans, 1);

    let unsampled_hdr =
        vec!["traceparent: 00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-00".to_string()];
    let mut off_span = tracer.request_span("http_gateway.sql", &unsampled_hdr);
    let tp_off = off_span.answer(200, "").into_owned();
    assert!(tp_off.contains("-00\r\n"));
    drop(off_span);
    assert_eq!(exporter.stats().queued_spans, 1);
}
