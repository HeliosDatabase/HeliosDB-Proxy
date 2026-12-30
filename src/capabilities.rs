//! Capabilities manifest and opt-in strict configuration (D-05).
//!
//! Every advertised subsystem should be able to answer three questions:
//! is it **compiled** into this binary, is it **enabled** by `proxy.toml`, and
//! is it actually **wired** (a runtime call path exists)? Settings that promise
//! behavior the binary cannot deliver (e.g. `[cache] enabled = true` on a build
//! without the `query-cache` feature) are silent today; `strict_config = true`
//! turns them into startup errors and `GET /capabilities` makes the state
//! inspectable.

use serde::Serialize;

use crate::config::{ProxyConfig, TopologyProviderKind};

/// One subsystem's build/runtime state.
#[derive(Debug, Clone, Serialize)]
pub struct Capability {
    /// Feature/subsystem name (matches the cargo feature where one exists).
    pub name: &'static str,
    /// Compiled into this binary.
    pub compiled: bool,
    /// Switched on by the current configuration.
    pub enabled: bool,
    /// A runtime call path exists for it (library-only modules are `false`).
    pub wired: bool,
    /// Optional caveat, e.g. a deprecated no-op.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub note: Option<&'static str>,
}

/// Build the capabilities manifest for `config`.
pub fn manifest(config: &ProxyConfig) -> Vec<Capability> {
    let c = |name: &'static str,
             compiled: bool,
             enabled: bool,
             wired: bool,
             note: Option<&'static str>| Capability {
        name,
        compiled,
        enabled,
        wired,
        note,
    };

    vec![
        c(
            "pool-modes",
            cfg!(feature = "pool-modes"),
            cfg!(feature = "pool-modes"),
            cfg!(feature = "pool-modes"),
            None,
        ),
        c(
            "query-cache",
            cfg!(feature = "query-cache"),
            config.cache.enabled,
            cfg!(feature = "query-cache"),
            None,
        ),
        c(
            "routing-hints",
            cfg!(feature = "routing-hints"),
            config.routing_hints.enabled,
            cfg!(feature = "routing-hints"),
            None,
        ),
        c(
            "lag-routing",
            cfg!(feature = "lag-routing"),
            config.lag_routing.enabled,
            cfg!(feature = "lag-routing"),
            None,
        ),
        c(
            "rate-limiting",
            cfg!(feature = "rate-limiting"),
            config.rate_limit.enabled,
            cfg!(feature = "rate-limiting"),
            None,
        ),
        c(
            "circuit-breaker",
            cfg!(feature = "circuit-breaker"),
            config.circuit_breaker.enabled,
            cfg!(feature = "circuit-breaker"),
            None,
        ),
        c(
            "query-analytics",
            cfg!(feature = "query-analytics"),
            config.analytics.enabled,
            cfg!(feature = "query-analytics"),
            None,
        ),
        c(
            "anomaly-detection",
            cfg!(feature = "anomaly-detection"),
            config.anomaly.enabled && cfg!(feature = "anomaly-detection"),
            cfg!(feature = "anomaly-detection"),
            None,
        ),
        c(
            "multi-tenancy",
            cfg!(feature = "multi-tenancy"),
            config.multi_tenancy.enabled,
            cfg!(feature = "multi-tenancy"),
            None,
        ),
        c(
            "auth-proxy",
            cfg!(feature = "auth-proxy"),
            config.auth.mode.is_identity(),
            cfg!(feature = "auth-proxy"),
            Some("[auth] mode = \"jwt\" | \"oauth\" | \"api_key\" | \"ldap\" | \"cert\"; SCRAM-SHA-256 ships in core ([auth] mode = \"scram\")"),
        ),
        c(
            "ldap-auth",
            cfg!(feature = "ldap-auth"),
            config.auth.mode == crate::config::AuthMode::Ldap,
            cfg!(feature = "ldap-auth"),
            Some("[auth] mode = \"ldap\" (search-then-bind)"),
        ),
        c(
            "query-rewriting",
            cfg!(feature = "query-rewriting"),
            config.query_rewrite.enabled,
            cfg!(feature = "query-rewriting"),
            None,
        ),
        c(
            "wasm-plugins",
            cfg!(feature = "wasm-plugins"),
            config.plugins.enabled,
            cfg!(feature = "wasm-plugins"),
            None,
        ),
        c(
            "graphql-gateway",
            cfg!(feature = "graphql-gateway"),
            config.graphql_gateway.enabled,
            cfg!(feature = "graphql-gateway"),
            None,
        ),
        c(
            "schema-routing",
            cfg!(feature = "schema-routing"),
            config.schema_routing.enabled,
            cfg!(feature = "schema-routing"),
            None,
        ),
        c(
            "edge-proxy",
            cfg!(feature = "edge-proxy"),
            config.edge.enabled,
            cfg!(feature = "edge-proxy"),
            None,
        ),
        c(
            "distribcache",
            cfg!(feature = "distribcache"),
            config.cache.enabled && config.cache.peer_mesh_enabled,
            cfg!(feature = "distribcache"),
            Some("peer cache mesh ([cache] peer_mesh_enabled = true; uses L2 peer wire sync)"),
        ),
        c(
            "postgres-topology",
            cfg!(feature = "postgres-topology"),
            matches!(
                config.topology.provider,
                TopologyProviderKind::Postgres | TopologyProviderKind::Patroni
            ),
            cfg!(feature = "postgres-topology"),
            None,
        ),
        c(
            "heliosdb-topology",
            cfg!(feature = "heliosdb-topology"),
            config.topology.provider == TopologyProviderKind::Heliosdb,
            cfg!(feature = "heliosdb-topology"),
            Some("native HeliosDB endpoint topology polling ([topology] provider = \"heliosdb\")"),
        ),
        c("mcp", true, config.mcp.enabled, true, None),
        c(
            "mcp-tool-cache",
            cfg!(feature = "query-cache"),
            config.mcp.tool_cache_on(),
            cfg!(feature = "query-cache"),
            Some("[mcp] tool_cache_enabled; needs the query-cache feature"),
        ),
        c(
            "mcp-memory",
            true,
            config.mcp.memory_on(),
            true,
            Some("[mcp] memory_enabled; rows of [mcp] memory_table on the MCP backend"),
        ),
        c(
            "http-gateway",
            true,
            config.http_gateway.enabled,
            true,
            None,
        ),
        c(
            "fleet",
            true,
            config.fleet.enabled,
            true,
            None,
        ),
        c(
            "sharding",
            true,
            config.sharding.enabled,
            true,
            None,
        ),
        c(
            "oads",
            cfg!(feature = "oads"),
            config.oads.enabled,
            cfg!(feature = "oads"),
            Some("[oads] enabled = true; 9 built-in opt-in engines (SpecTX, TrustTags, DataLease, ContractSQL, SemCacheWire, GhostBranch, BudgetSQL, CausalTrace, ShadowCut) plus 2 external hook traits (AgentWasm, MeshSync)"),
        ),
        c(
            "observability",
            cfg!(feature = "observability"),
            config.observability.enabled,
            cfg!(feature = "observability"),
            Some("[observability] enabled = true; OTLP/HTTP JSON spans per HTTP /sql, GraphQL and MCP gateway request with W3C traceparent propagation; PG-wire client/shard span and per-node/shard timing helpers are available (daemon relay hookup pending)"),
        ),
        c(
            "transaction-replay",
            true,
            config.tr_enabled,
            true,
            Some("always compiled; toggled at runtime by tr_enabled / tr_mode (replaced removed ha-tr feature in 4.0.0)"),
        ),
    ]
}

/// Enabled-but-not-compiled subsystems (D-05 strict mode). Each entry names the
/// config key path whose promise the binary cannot keep.
pub fn unavailable_enabled(config: &ProxyConfig) -> Vec<&'static str> {
    // (config key path, enabled now, compiled into this build)
    let checks: [(&'static str, bool, bool); 24] = [
        (
            "cache.enabled",
            config.cache.enabled,
            cfg!(feature = "query-cache"),
        ),
        (
            "cache.semantic_enabled",
            config.cache.enabled && config.cache.semantic_enabled,
            cfg!(feature = "query-cache"),
        ),
        (
            "cache.l2_compression",
            config.cache.enabled
                && config.cache.l2_compression != crate::config::CacheCompression::None,
            cfg!(feature = "query-cache"),
        ),
        (
            "cache.refresh_ahead_ratio",
            config.cache.enabled && config.cache.refresh_ahead_ratio > 0.0,
            cfg!(feature = "query-cache"),
        ),
        (
            "cache.heatmap_enabled",
            config.cache.enabled && config.cache.heatmap_enabled,
            cfg!(feature = "query-cache"),
        ),
        (
            "mcp.tool_cache_enabled",
            config.mcp.tool_cache_on(),
            cfg!(feature = "query-cache"),
        ),
        (
            "routing_hints.enabled",
            config.routing_hints.enabled,
            cfg!(feature = "routing-hints"),
        ),
        (
            "lag_routing.enabled",
            config.lag_routing.enabled,
            cfg!(feature = "lag-routing"),
        ),
        (
            "rate_limit.enabled",
            config.rate_limit.enabled,
            cfg!(feature = "rate-limiting"),
        ),
        (
            "circuit_breaker.enabled",
            config.circuit_breaker.enabled,
            cfg!(feature = "circuit-breaker"),
        ),
        (
            "analytics.enabled",
            config.analytics.enabled,
            cfg!(feature = "query-analytics"),
        ),
        (
            "multi_tenancy.enabled",
            config.multi_tenancy.enabled,
            cfg!(feature = "multi-tenancy"),
        ),
        (
            "auth.mode",
            config.auth.mode.is_identity() && config.auth.mode != crate::config::AuthMode::Ldap,
            cfg!(feature = "auth-proxy"),
        ),
        (
            "query_rewrite.enabled",
            config.query_rewrite.enabled,
            cfg!(feature = "query-rewriting"),
        ),
        (
            "plugins.enabled",
            config.plugins.enabled,
            cfg!(feature = "wasm-plugins"),
        ),
        (
            "graphql_gateway.enabled",
            config.graphql_gateway.enabled,
            cfg!(feature = "graphql-gateway"),
        ),
        (
            "schema_routing.enabled",
            config.schema_routing.enabled,
            cfg!(feature = "schema-routing"),
        ),
        (
            "cache.peer_mesh_enabled",
            config.cache.enabled && config.cache.peer_mesh_enabled,
            cfg!(feature = "distribcache"),
        ),
        (
            "edge.enabled",
            config.edge.enabled,
            cfg!(feature = "edge-proxy"),
        ),
        (
            "topology.provider",
            matches!(
                config.topology.provider,
                TopologyProviderKind::Postgres | TopologyProviderKind::Patroni
            ),
            cfg!(feature = "postgres-topology"),
        ),
        (
            "topology.provider",
            config.topology.provider == TopologyProviderKind::Heliosdb,
            cfg!(feature = "heliosdb-topology"),
        ),
        (
            "auth.mode",
            config.auth.mode == crate::config::AuthMode::Ldap,
            cfg!(feature = "ldap-auth"),
        ),
        (
            "observability.enabled",
            config.observability.enabled,
            cfg!(feature = "observability"),
        ),
        ("oads.enabled", config.oads.enabled, cfg!(feature = "oads")),
    ];
    checks
        .iter()
        .filter(|(_, enabled, compiled)| *enabled && !*compiled)
        .map(|(key, _, _)| *key)
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn manifest_matches_the_build_and_config() {
        let config = ProxyConfig::default();
        let m = manifest(&config);

        let get = |name: &str| m.iter().find(|c| c.name == name).expect(name);

        // Compiled flags mirror the cargo features.
        assert_eq!(get("pool-modes").compiled, cfg!(feature = "pool-modes"));
        assert_eq!(get("query-cache").compiled, cfg!(feature = "query-cache"));
        // `observability` is wired when its cargo feature is compiled in and
        // disabled by default in config.
        let obs = get("observability");
        assert_eq!(obs.compiled, cfg!(feature = "observability"));
        assert!(!obs.enabled);
        assert_eq!(obs.wired, cfg!(feature = "observability"));
        // transaction-replay replaces the removed ha-tr no-op in 4.0.0.
        let tr = get("transaction-replay");
        assert!(tr.compiled && tr.enabled && tr.wired);
        // Disabled-by-default subsystems report enabled = false.
        assert!(!get("query-cache").enabled);
        assert!(!get("edge-proxy").enabled);
        // Every entry has a unique name.
        let mut names: Vec<&str> = m.iter().map(|c| c.name).collect();
        names.sort_unstable();
        let before = names.len();
        names.dedup();
        assert_eq!(before, names.len(), "duplicate capability names");
    }

    #[test]
    fn unavailable_enabled_reports_disabled_build_promises() {
        // With `all-features` nothing is unavailable; with a reduced build the
        // enabled flags above would be reported. Assert the invariant that it
        // never reports a compiled feature.
        let mut config = ProxyConfig::default();
        config.cache.enabled = true;
        let unavailable = unavailable_enabled(&config);
        if cfg!(feature = "query-cache") {
            assert!(
                !unavailable.contains(&"cache.enabled"),
                "compiled features must not be reported unavailable"
            );
        } else {
            assert!(unavailable.contains(&"cache.enabled"));
        }
        // The semantic tier is promised only with the cache itself.
        assert!(!unavailable.contains(&"cache.semantic_enabled"));
        config.cache.semantic_enabled = true;
        let unavailable = unavailable_enabled(&config);
        assert_eq!(
            unavailable.contains(&"cache.semantic_enabled"),
            !cfg!(feature = "query-cache")
        );
        config.cache.enabled = false;
        assert!(!unavailable_enabled(&config).contains(&"cache.semantic_enabled"));
        // So is L2 compression, and only when a codec is chosen.
        config.cache.enabled = true;
        assert!(!unavailable_enabled(&config).contains(&"cache.l2_compression"));
        config.cache.l2_compression = crate::config::CacheCompression::Zstd;
        assert_eq!(
            unavailable_enabled(&config).contains(&"cache.l2_compression"),
            !cfg!(feature = "query-cache")
        );
        config.cache.enabled = false;
        assert!(!unavailable_enabled(&config).contains(&"cache.l2_compression"));
        // So is refresh-ahead.
        config.cache.refresh_ahead_ratio = 0.8;
        assert!(!unavailable_enabled(&config).contains(&"cache.refresh_ahead_ratio"));
        config.cache.enabled = true;
        assert_eq!(
            unavailable_enabled(&config).contains(&"cache.refresh_ahead_ratio"),
            !cfg!(feature = "query-cache")
        );
        config.cache.enabled = false;
        // So is the heatmap.
        config.cache.heatmap_enabled = true;
        assert!(!unavailable_enabled(&config).contains(&"cache.heatmap_enabled"));
        config.cache.enabled = true;
        assert_eq!(
            unavailable_enabled(&config).contains(&"cache.heatmap_enabled"),
            !cfg!(feature = "query-cache")
        );
        // The MCP tool cache, only with the MCP gateway.
        config.mcp.tool_cache_enabled = true;
        assert!(!unavailable_enabled(&config).contains(&"mcp.tool_cache_enabled"));
        config.mcp.enabled = true;
        // Result caching is enabled only after the operator trusts backend
        // read effects under the C-06 contract.
        config.mcp.trust_backend_read_effects = true;
        assert_eq!(
            unavailable_enabled(&config).contains(&"mcp.tool_cache_enabled"),
            !cfg!(feature = "query-cache")
        );
        let m = manifest(&config);
        let row = m.iter().find(|c| c.name == "mcp-tool-cache").unwrap();
        assert!(row.enabled);
        assert_eq!(row.compiled, cfg!(feature = "query-cache"));
        config.observability.enabled = true;
        assert_eq!(
            unavailable_enabled(&config).contains(&"observability.enabled"),
            !cfg!(feature = "observability")
        );
        config.observability.enabled = false;
        // The memory tools: in every build, on with [mcp] and memory_enabled.
        let row = |c: &ProxyConfig| {
            let m = manifest(c);
            let r = m.iter().find(|c| c.name == "mcp-memory").unwrap();
            (r.compiled, r.enabled, r.wired)
        };
        assert_eq!(row(&config), (true, false, true));
        config.mcp.memory_enabled = true;
        assert_eq!(row(&config), (true, true, true));
        config.mcp.enabled = false;
        assert_eq!(row(&config), (true, false, true));
    }

    #[test]
    fn capabilities_truth_for_library_only_and_core_scram_and_anomaly_toggle() {
        use crate::config::AuthMode;

        let mut config = ProxyConfig::default();
        let m = manifest(&config);
        let get = |name: &str| m.iter().find(|c| c.name == name).expect(name);

        // `distribcache`, `heliosdb-topology`, `auth-proxy`, and `ldap-auth`
        // are wired when their cargo features are compiled in.
        assert_eq!(get("ldap-auth").wired, cfg!(feature = "ldap-auth"));
        assert!(!get("ldap-auth").enabled);
        assert_eq!(
            get("heliosdb-topology").wired,
            cfg!(feature = "heliosdb-topology")
        );
        assert!(!get("heliosdb-topology").enabled);
        assert_eq!(get("distribcache").wired, cfg!(feature = "distribcache"));
        assert_eq!(get("auth-proxy").wired, cfg!(feature = "auth-proxy"));
        assert!(!get("auth-proxy").enabled);

        config.auth.mode = AuthMode::Jwt;
        let m_jwt = manifest(&config);
        assert!(
            m_jwt
                .iter()
                .find(|c| c.name == "auth-proxy")
                .unwrap()
                .enabled
        );
        assert_eq!(
            unavailable_enabled(&config).contains(&"auth.mode"),
            !cfg!(feature = "auth-proxy")
        );

        config.auth.mode = AuthMode::Ldap;
        let m_ldap = manifest(&config);
        assert!(
            m_ldap
                .iter()
                .find(|c| c.name == "auth-proxy")
                .unwrap()
                .enabled
        );
        assert!(
            m_ldap
                .iter()
                .find(|c| c.name == "ldap-auth")
                .unwrap()
                .enabled
        );
        assert_eq!(
            unavailable_enabled(&config).contains(&"auth.mode"),
            !cfg!(feature = "ldap-auth")
        );

        config.auth.mode = AuthMode::Passthrough;

        // Anomaly detection defaults to enabled when compiled in, and turns
        // off when `config.anomaly.enabled = false`. Default config never
        // triggers `unavailable_enabled` on reduced builds.
        assert_eq!(
            get("anomaly-detection").enabled,
            cfg!(feature = "anomaly-detection")
        );
        assert!(!unavailable_enabled(&config).contains(&"anomaly.enabled"));

        config.anomaly.enabled = false;
        let m_off = manifest(&config);
        assert!(
            !m_off
                .iter()
                .find(|c| c.name == "anomaly-detection")
                .unwrap()
                .enabled
        );

        // SCRAM-SHA-256 is compiled in core (`auth_scram`), so `mode = "scram"`
        // must never report `auth-proxy` unavailable on reduced builds.
        config.auth.mode = AuthMode::Scram;
        config.auth.auth_file = Some("/etc/helios/users.txt".into());
        let unavailable = unavailable_enabled(&config);
        assert!(!unavailable.contains(&"auth.mode"));
        assert!(!unavailable.contains(&"auth_proxy"));
    }

    #[test]
    fn manifest_exhaustively_matches_expected_wired_truth() {
        let m = manifest(&ProxyConfig::default());
        assert_eq!(m.len(), 28, "expected 28 capability rows in manifest");
        for cap in &m {
            let expected_wired = match cap.name {
                "pool-modes" => cfg!(feature = "pool-modes"),
                "query-cache" => cfg!(feature = "query-cache"),
                "routing-hints" => cfg!(feature = "routing-hints"),
                "lag-routing" => cfg!(feature = "lag-routing"),
                "rate-limiting" => cfg!(feature = "rate-limiting"),
                "circuit-breaker" => cfg!(feature = "circuit-breaker"),
                "query-analytics" => cfg!(feature = "query-analytics"),
                "anomaly-detection" => cfg!(feature = "anomaly-detection"),
                "multi-tenancy" => cfg!(feature = "multi-tenancy"),
                "auth-proxy" => cfg!(feature = "auth-proxy"),
                "ldap-auth" => cfg!(feature = "ldap-auth"),
                "query-rewriting" => cfg!(feature = "query-rewriting"),
                "wasm-plugins" => cfg!(feature = "wasm-plugins"),
                "graphql-gateway" => cfg!(feature = "graphql-gateway"),
                "schema-routing" => cfg!(feature = "schema-routing"),
                "edge-proxy" => cfg!(feature = "edge-proxy"),
                "postgres-topology" => cfg!(feature = "postgres-topology"),
                "heliosdb-topology" => cfg!(feature = "heliosdb-topology"),
                "distribcache" => cfg!(feature = "distribcache"),
                "mcp-tool-cache" => cfg!(feature = "query-cache"),
                "mcp" | "mcp-memory" | "http-gateway" | "fleet" | "transaction-replay"
                | "sharding" => true,
                "oads" => cfg!(feature = "oads"),
                "observability" => cfg!(feature = "observability"),
                other => panic!("unexpected capability in manifest: {other}"),
            };
            assert_eq!(
                cap.wired, expected_wired,
                "capability {:?} wired mismatch",
                cap.name
            );
        }
    }

    #[derive(Debug, serde::Deserialize)]
    struct ClaimMapEntry {
        capability: String,
        wired_when_compiled: bool,
        runtime_hook: String,
        test_files: Vec<String>,
        test_targets: Vec<String>,
    }

    #[test]
    fn v01_claim_map_covers_every_wired_capability_with_real_files() {
        use std::collections::{BTreeMap, BTreeSet};
        use std::path::Path;

        let root = Path::new(env!("CARGO_MANIFEST_DIR"));
        let doc_path = root.join("docs/internal/V-01-claim-map.md");
        let doc = std::fs::read_to_string(&doc_path)
            .unwrap_or_else(|e| panic!("failed to read {}: {e}", doc_path.display()));
        let start = doc
            .find("```json\n")
            .expect("V-01-claim-map.md must contain a fenced ```json manifest")
            + "```json\n".len();
        let end = doc[start..]
            .find("\n```")
            .map(|rel| start + rel)
            .expect("V-01-claim-map.md JSON manifest must have closing fence");
        let entries: Vec<ClaimMapEntry> =
            serde_json::from_str(&doc[start..end]).expect("invalid JSON in V-01-claim-map.md");

        let mut by_name = BTreeMap::new();
        for entry in &entries {
            assert!(
                by_name.insert(entry.capability.as_str(), entry).is_none(),
                "duplicate capability {:?} in V-01-claim-map.md",
                entry.capability
            );
            assert!(
                !entry.runtime_hook.trim().is_empty(),
                "capability {:?} must specify runtime_hook",
                entry.capability
            );
            assert!(
                !entry.test_files.is_empty(),
                "capability {:?} must list at least one existing test file",
                entry.capability
            );
            assert!(
                !entry.test_targets.is_empty(),
                "capability {:?} must list at least one test target",
                entry.capability
            );

            let mut contents = String::new();
            for rel in &entry.test_files {
                let p = root.join(rel);
                assert!(
                    p.is_file(),
                    "capability {:?} names missing file {:?} in V-01-claim-map.md",
                    entry.capability,
                    rel
                );
                let text = std::fs::read_to_string(&p)
                    .unwrap_or_else(|e| panic!("failed reading {rel}: {e}"));
                contents.push_str(&text);
                contents.push('\n');
            }
            for target in &entry.test_targets {
                assert!(
                    contents.contains(target),
                    "capability {:?} test target {:?} not found in {:?}",
                    entry.capability,
                    target,
                    entry.test_files
                );
            }
        }

        let m = manifest(&ProxyConfig::default());
        let manifest_names: BTreeSet<&str> = m.iter().map(|c| c.name).collect();
        let claim_names: BTreeSet<&str> = by_name.keys().copied().collect();
        assert_eq!(
            manifest_names, claim_names,
            "V-01-claim-map.md must match the exact capability set in src/capabilities.rs"
        );
        for cap in &m {
            if cap.wired {
                let entry = by_name[cap.name];
                assert!(
                    entry.wired_when_compiled,
                    "capability {:?} reports wired=true in manifest but false in V-01-claim-map.md",
                    cap.name
                );
            }
        }
    }
}
