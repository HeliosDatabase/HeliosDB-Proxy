//! Deterministic release manifest generator (`WEB-53`, `WEB-58`, `WEB-60`,
//! `W63`, `W78`, `W93`).
//!
//! Emits byte-deterministic JSON and Markdown artifacts describing:
//! - Every `ProxyConfig` TOML key path, its resolved value type, and its
//!   default value (derived directly from `crate::config::known_config_keys()`
//!   and `ProxyConfig::default()` so `heliosdb-proxy check --strict` and the
//!   website reference cannot drift).
//! - Every compiled feature/capability from `crate::capabilities::manifest`.
//! - The embedded operator skill count and sorted skill names from
//!   `crate::skills::EMBEDDED_SKILLS`.
//!
//! Output is strictly byte-deterministic: sorted keys, fixed field order, no
//! timestamps, no host-local paths.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

use crate::config::{
    known_config_keys, AuthApiKeysToml, AuthCertToml, AuthJwtToml, AuthLdapToml, AuthOAuthToml,
    BackendTlsMode, CacheTableToml, CircuitBreakerNodeToml, DependencyResolution, GqlTableToml,
    HbaAction, HbaRule, KeyFamily, KeylessWritePolicy, McpPrincipal, NodeConfig, NodeRole,
    PoolModeOverrideConfig, ProxyConfig, RateLimitExceededAction, RateLimitOverrideToml,
    RewriteRuleToml, RoleMapRule, SchemaRoutingRuleToml, SchemaRoutingTableToml, ShardFunction,
    ShardGroupConfig, ShardKeyColumn, ShardedTableConfig, TableShardClass, TenantCacheTier,
    TenantIsolation, TenantSpec, TlsConfig, TwoPhaseCommitMode,
};
use crate::{ProxyError, Result};

/// Schema version for the emitted JSON manifests.
pub const RELEASE_MANIFEST_SCHEMA_VERSION: u32 = 1;

/// One configuration key entry in the released config reference.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ConfigKeyEntry {
    /// Dotted TOML key path matching `ProxyConfig::known_config_keys()`.
    pub key: String,
    /// Top-level table/section name (`""` for root keys).
    pub section: String,
    /// TOML value type (`boolean`, `integer`, `float`, `string`, `array`, `table`, `secret`).
    #[serde(rename = "type")]
    pub value_type: String,
    /// Default value from `ProxyConfig::default()` (`null` if optional or array-element key).
    pub default: serde_json::Value,
    /// True when the key is emitted by `ProxyConfig::default()`.
    pub in_default: bool,
}

/// One subsystem capability entry derived from `crate::capabilities::manifest`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FeatureEntry {
    pub name: String,
    pub compiled: bool,
    pub wired: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
}

/// Embedded operator skill metadata derived from `crate::skills::EMBEDDED_SKILLS`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SkillsManifest {
    pub count: usize,
    pub names: Vec<String>,
}

/// Complete deterministic release manifest for this build.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ReleaseManifest {
    pub schema_version: u32,
    pub package: String,
    pub version: String,
    pub config_key_count: usize,
    pub config_keys: Vec<ConfigKeyEntry>,
    pub compiled_feature_count: usize,
    pub compiled_features: Vec<String>,
    pub capabilities: Vec<FeatureEntry>,
    pub skills: SkillsManifest,
}

/// Standalone config-reference JSON document (`config-reference.json`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ConfigReferenceDocument {
    pub schema_version: u32,
    pub package: String,
    pub version: String,
    pub key_count: usize,
    pub keys: Vec<ConfigKeyEntry>,
}

/// Standalone compiled-capabilities & skills JSON document (`capabilities.json`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CapabilitiesDocument {
    pub schema_version: u32,
    pub package: String,
    pub version: String,
    pub compiled_feature_count: usize,
    pub compiled_features: Vec<String>,
    pub capabilities: Vec<FeatureEntry>,
    pub skills: SkillsManifest,
}

/// Paths written by [`write_manifest_bundle`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ManifestBundlePaths {
    pub release_manifest_json: PathBuf,
    pub release_manifest_md: PathBuf,
    pub config_reference_json: PathBuf,
    pub config_reference_md: PathBuf,
    pub capabilities_json: PathBuf,
}

/// Build the complete deterministic release manifest for this binary.
pub fn build_manifest() -> ReleaseManifest {
    let config_keys = collect_config_keys();

    let mut capabilities: Vec<FeatureEntry> =
        crate::capabilities::manifest(&ProxyConfig::default())
            .into_iter()
            .map(|c| FeatureEntry {
                name: c.name.to_string(),
                compiled: c.compiled,
                wired: c.wired,
                note: c.note.map(str::to_string),
            })
            .collect();
    capabilities.sort_by(|a, b| a.name.cmp(&b.name));

    let compiled_features: Vec<String> = capabilities
        .iter()
        .filter(|c| c.compiled)
        .map(|c| c.name.clone())
        .collect();

    let skill_names = crate::skills::embedded_skill_names();
    let skills = SkillsManifest {
        count: skill_names.len(),
        names: skill_names,
    };

    ReleaseManifest {
        schema_version: RELEASE_MANIFEST_SCHEMA_VERSION,
        package: env!("CARGO_PKG_NAME").to_string(),
        version: crate::VERSION.to_string(),
        config_key_count: config_keys.len(),
        config_keys,
        compiled_feature_count: compiled_features.len(),
        compiled_features,
        capabilities,
        skills,
    }
}

/// Build the standalone config-reference view from a [`ReleaseManifest`].
pub fn config_reference(manifest: &ReleaseManifest) -> ConfigReferenceDocument {
    ConfigReferenceDocument {
        schema_version: manifest.schema_version,
        package: manifest.package.clone(),
        version: manifest.version.clone(),
        key_count: manifest.config_key_count,
        keys: manifest.config_keys.clone(),
    }
}

/// Build the standalone capabilities & skills view from a [`ReleaseManifest`].
pub fn capabilities_document(manifest: &ReleaseManifest) -> CapabilitiesDocument {
    CapabilitiesDocument {
        schema_version: manifest.schema_version,
        package: manifest.package.clone(),
        version: manifest.version.clone(),
        compiled_feature_count: manifest.compiled_feature_count,
        compiled_features: manifest.compiled_features.clone(),
        capabilities: manifest.capabilities.clone(),
        skills: manifest.skills.clone(),
    }
}

/// Render any serializable manifest value as byte-deterministic pretty JSON
/// (trailing `\n`, all nested map keys sorted).
pub fn render_json<T: Serialize>(value: &T) -> Result<String> {
    let raw = serde_json::to_value(value)?;
    let canonical = canonicalize_json(raw);
    let mut text = serde_json::to_string_pretty(&canonical)?;
    text.push('\n');
    Ok(text)
}

/// Render the full release manifest as deterministic GitHub-Flavored Markdown.
pub fn render_markdown(manifest: &ReleaseManifest) -> String {
    use std::fmt::Write as _;
    let mut out = String::new();
    let _ = writeln!(
        out,
        "# {} v{} Release Manifest\n",
        manifest.package, manifest.version
    );
    let _ = writeln!(out, "| Metric | Value |");
    let _ = writeln!(out, "| --- | --- |");
    let _ = writeln!(out, "| Schema Version | `{}` |", manifest.schema_version);
    let _ = writeln!(out, "| Package | `{}` |", manifest.package);
    let _ = writeln!(out, "| Version | `{}` |", manifest.version);
    let _ = writeln!(out, "| Config Keys | `{}` |", manifest.config_key_count);
    let _ = writeln!(
        out,
        "| Compiled Features | `{}` / `{}` |",
        manifest.compiled_feature_count,
        manifest.capabilities.len()
    );
    let _ = writeln!(out, "| Embedded Skills | `{}` |\n", manifest.skills.count);

    let _ = writeln!(out, "## Compiled Features & Capabilities\n");
    let _ = writeln!(out, "| Feature | Compiled | Wired | Notes |");
    let _ = writeln!(out, "| --- | --- | --- | --- |");
    for cap in &manifest.capabilities {
        let note = cap.note.as_deref().map(escape_md_cell).unwrap_or_default();
        let _ = writeln!(
            out,
            "| `{}` | `{}` | `{}` | {} |",
            cap.name, cap.compiled, cap.wired, note
        );
    }

    let _ = writeln!(
        out,
        "\n## Embedded Operator Skills ({})\n",
        manifest.skills.count
    );
    for name in &manifest.skills.names {
        let _ = writeln!(out, "- `{name}`");
    }

    let _ = writeln!(out);
    out.push_str(&render_config_reference_markdown(manifest));
    out
}

/// Render the standalone configuration key reference as deterministic Markdown.
pub fn render_config_reference_markdown(manifest: &ReleaseManifest) -> String {
    use std::fmt::Write as _;
    let mut out = String::new();
    let _ = writeln!(
        out,
        "## Configuration Reference ({} keys)\n",
        manifest.config_key_count
    );
    let _ = writeln!(out, "| Key | Type | Default | In Default Config |");
    let _ = writeln!(out, "| --- | --- | --- | --- |");
    for entry in &manifest.config_keys {
        let default_str = format_default_md(&entry.default);
        let _ = writeln!(
            out,
            "| `{}` | `{}` | {} | `{}` |",
            entry.key, entry.value_type, default_str, entry.in_default
        );
    }
    out
}

/// Write the complete deterministic release manifest bundle into `out_dir`.
pub fn write_manifest_bundle(out_dir: &Path) -> Result<ManifestBundlePaths> {
    if !out_dir.exists() {
        std::fs::create_dir_all(out_dir).map_err(|e| {
            ProxyError::Config(format!(
                "failed to create manifest output directory {}: {e}",
                out_dir.display()
            ))
        })?;
    }

    let manifest = build_manifest();
    let paths = ManifestBundlePaths {
        release_manifest_json: out_dir.join("release-manifest.json"),
        release_manifest_md: out_dir.join("release-manifest.md"),
        config_reference_json: out_dir.join("config-reference.json"),
        config_reference_md: out_dir.join("config-reference.md"),
        capabilities_json: out_dir.join("capabilities.json"),
    };

    let manifest_json = render_json(&manifest)?;
    let manifest_md = render_markdown(&manifest);
    let config_json = render_json(&config_reference(&manifest))?;
    let mut config_md = format!(
        "# {} v{} Configuration Reference\n\n",
        manifest.package, manifest.version
    );
    config_md.push_str(&render_config_reference_markdown(&manifest));
    let caps_json = render_json(&capabilities_document(&manifest))?;

    for (path, content) in [
        (&paths.release_manifest_json, manifest_json.as_bytes()),
        (&paths.release_manifest_md, manifest_md.as_bytes()),
        (&paths.config_reference_json, config_json.as_bytes()),
        (&paths.config_reference_md, config_md.as_bytes()),
        (&paths.capabilities_json, caps_json.as_bytes()),
    ] {
        std::fs::write(path, content).map_err(|e| {
            ProxyError::Config(format!("failed writing manifest {}: {e}", path.display()))
        })?;
    }

    Ok(paths)
}

fn collect_config_keys() -> Vec<ConfigKeyEntry> {
    let known: BTreeSet<String> = known_config_keys();

    let mut default_meta: BTreeMap<String, (String, serde_json::Value)> = BTreeMap::new();
    if let Ok(default_val) = toml::Value::try_from(ProxyConfig::default()) {
        walk_toml_defaults("", &default_val, &mut default_meta);
    }

    let mut populated_types: BTreeMap<String, String> = BTreeMap::new();
    if let Ok(pop_val) = toml::Value::try_from(sample_populated_config()) {
        walk_toml_types("", &pop_val, &mut populated_types);
    }

    let mut entries = Vec::with_capacity(known.len());
    for key in known {
        let section = key
            .split_once('.')
            .map(|(sec, _)| sec.to_string())
            .unwrap_or_default();
        if let Some((value_type, default)) = default_meta.get(&key) {
            entries.push(ConfigKeyEntry {
                key,
                section,
                value_type: value_type.clone(),
                default: default.clone(),
                in_default: true,
            });
        } else {
            let value_type = populated_types
                .get(&key)
                .cloned()
                .or_else(|| fallback_type_for_unserialized_key(&key).map(str::to_string))
                .unwrap_or_else(|| "unknown".to_string());
            entries.push(ConfigKeyEntry {
                key,
                section,
                value_type,
                default: serde_json::Value::Null,
                in_default: false,
            });
        }
    }
    entries
}

fn toml_type_name(v: &toml::Value) -> &'static str {
    match v {
        toml::Value::String(_) => "string",
        toml::Value::Integer(_) => "integer",
        toml::Value::Float(_) => "float",
        toml::Value::Boolean(_) => "boolean",
        toml::Value::Datetime(_) => "datetime",
        toml::Value::Array(_) => "array",
        toml::Value::Table(_) => "table",
    }
}

fn toml_to_json(v: &toml::Value) -> serde_json::Value {
    match v {
        toml::Value::String(s) => serde_json::Value::String(s.clone()),
        toml::Value::Integer(i) => serde_json::Value::from(*i),
        toml::Value::Float(f) => serde_json::Number::from_f64(*f)
            .map(serde_json::Value::Number)
            .unwrap_or(serde_json::Value::Null),
        toml::Value::Boolean(b) => serde_json::Value::Bool(*b),
        toml::Value::Datetime(d) => serde_json::Value::String(d.to_string()),
        toml::Value::Array(items) => {
            serde_json::Value::Array(items.iter().map(toml_to_json).collect())
        }
        toml::Value::Table(table) => {
            let mut map = serde_json::Map::new();
            let sorted: BTreeMap<&String, &toml::Value> = table.iter().collect();
            for (k, child) in sorted {
                map.insert(k.clone(), toml_to_json(child));
            }
            serde_json::Value::Object(map)
        }
    }
}

fn walk_toml_defaults(
    prefix: &str,
    value: &toml::Value,
    out: &mut BTreeMap<String, (String, serde_json::Value)>,
) {
    match value {
        toml::Value::Table(table) => {
            for (key, child) in table {
                let path = if prefix.is_empty() {
                    key.clone()
                } else {
                    format!("{prefix}.{key}")
                };
                let ty = toml_type_name(child).to_string();
                let default = match child {
                    toml::Value::Table(t) if !t.is_empty() => {
                        serde_json::Value::Object(serde_json::Map::new())
                    }
                    _ => toml_to_json(child),
                };
                out.insert(path.clone(), (ty, default));
                walk_toml_defaults(&path, child, out);
            }
        }
        toml::Value::Array(items) => {
            for item in items {
                walk_toml_defaults(prefix, item, out);
            }
        }
        _ => {}
    }
}

fn walk_toml_types(prefix: &str, value: &toml::Value, out: &mut BTreeMap<String, String>) {
    match value {
        toml::Value::Table(table) => {
            for (key, child) in table {
                let path = if prefix.is_empty() {
                    key.clone()
                } else {
                    format!("{prefix}.{key}")
                };
                out.entry(path.clone())
                    .or_insert_with(|| toml_type_name(child).to_string());
                walk_toml_types(&path, child, out);
            }
        }
        toml::Value::Array(items) => {
            for item in items {
                walk_toml_types(prefix, item, out);
            }
        }
        _ => {}
    }
}

/// Explicit types for fields marked `#[serde(skip_serializing)]` (secrets) or
/// accepted serde aliases that are not emitted when serializing `ProxyConfig`.
fn fallback_type_for_unserialized_key(key: &str) -> Option<&'static str> {
    match key {
        // Secrets (`#[serde(skip_serializing)]`)
        "admin_token"
        | "health.password"
        | "topology.password"
        | "branch.admin_password"
        | "schema_routing.discovery_password"
        | "mirror.backend_password"
        | "mirror.source_password"
        | "http_gateway.backend_password"
        | "http_gateway.auth_token"
        | "graphql_gateway.backend_password"
        | "graphql_gateway.auth_token"
        | "mcp.backend_password"
        | "mcp.auth_token"
        | "mcp.principals.token"
        | "mcp.memory_backend_password"
        | "lag_routing.causal_token_secret"
        | "cache.peer_mesh_secret"
        | "fleet.secret"
        | "admin.db_vitals.password" => Some("secret"),
        // Map of secret/custom headers (`#[serde(skip_serializing)]`)
        "observability.headers" => Some("table"),
        // Optional / alias keys not emitted by Serialize
        "anomaly.enabled"
        | "http_gateway.allow_insecure"
        | "graphql_gateway.allow_insecure"
        | "mcp.allow_insecure"
        | "rate_limit.cost_estimation_enabled" => Some("boolean"),
        "rate_limit.default_concurrency"
        | "circuit_breaker.cooldown_secs"
        | "circuit_breaker.half_open_success_threshold"
        | "limits.max_concurrent_replays_per_node" => Some("integer"),
        "load_balancer.write_strategy"
        | "pool_mode.prepared_statement_mode"
        | "rate_limit.exceeded_action"
        | "rate_limit.overrides.exceeded_action"
        | "sharding.hash_mode" => Some("string"),
        _ => None,
    }
}

/// Construct a `ProxyConfig` with every optional section and array-table item
/// populated so TOML serialization reveals the exact field types for keys
/// absent from `ProxyConfig::default()`.
fn sample_populated_config() -> ProxyConfig {
    let mut full = ProxyConfig {
        admin_token: Some("redacted".into()),
        tls: Some(TlsConfig {
            enabled: true,
            cert_path: "cert.pem".into(),
            key_path: "key.pem".into(),
            ca_path: Some("ca.pem".into()),
            require_client_cert: true,
            backend_tls_mode: BackendTlsMode::Prefer,
            backend_ca_path: Some("bca.pem".into()),
        }),
        ..Default::default()
    };
    full.health.user = Some("u".into());
    full.health.password = Some("p".into());
    full.health.database = Some("d".into());
    full.admin.db_vitals.user = Some("vu".into());
    full.admin.db_vitals.password = Some("vp".into());
    full.admin.db_vitals.database = Some("vd".into());
    full.topology.password = Some("tp".into());
    full.topology
        .heliosdb_endpoints
        .push("http://127.0.0.1:8080".into());
    full.observability.otlp_endpoint = Some("http://127.0.0.1:4318/v1/traces".into());
    full.observability.deployment_environment = Some("prod".into());
    full.auth.auth_file = Some("users.txt".into());
    full.auth.default_role = Some("reader".into());
    full.auth.tenant_claim = Some("tenant".into());
    full.auth.role_map.push(RoleMapRule {
        role: "reader".into(),
        group: Some("devs".into()),
        claim: Some("dept".into()),
        value: Some("eng".into()),
        scope: Some("read".into()),
        email_domain: Some("example.com".into()),
        tenant: Some("acme".into()),
        user: Some("alice".into()),
    });
    full.auth.jwt = Some(AuthJwtToml {
        issuers: vec!["https://idp.example.com".into()],
        audience: Some("proxy".into()),
        algorithms: vec!["RS256".into()],
        jwks_url: Some("https://idp.example.com/.well-known/jwks.json".into()),
        jwks_file: Some("jwks.json".into()),
        hs256_secret_file: Some("hs256.key".into()),
        jwks_refresh_secs: 300,
        jwks_min_refresh_secs: 30,
        clock_skew_secs: 60,
        max_age_secs: 3600,
        user_claim: "sub".into(),
        roles_claim: "roles".into(),
        groups_claim: "groups".into(),
        ca_path: Some("ca.pem".into()),
    });
    full.auth.oauth = Some(AuthOAuthToml {
        introspection_url: "https://idp.example.com/introspect".into(),
        client_id: "proxy".into(),
        client_secret_file: Some("oauth.secret".into()),
        issuer: Some("https://idp.example.com".into()),
        audience: Some("proxy".into()),
        required_scopes: vec!["db:read".into()],
        ca_path: Some("ca.pem".into()),
    });
    full.auth.api_keys = Some(AuthApiKeysToml {
        file: "api-keys.toml".into(),
    });
    full.auth.ldap = Some(AuthLdapToml {
        server_url: "ldaps://ldap.example.com:636".into(),
        bind_dn: Some("cn=proxy,dc=example,dc=com".into()),
        bind_password_file: Some("ldap.pass".into()),
        user_search_base: "ou=users,dc=example,dc=com".into(),
        user_filter: "(uid={username})".into(),
        group_attribute: "memberOf".into(),
        starttls: false,
        ca_path: Some("ca.pem".into()),
    });
    full.auth.cert = Some(AuthCertToml::default());
    full.auto_promote.promote_url = Some("http://127.0.0.1:8008/promote".into());
    full.plugins.trust_root = Some("/etc/helios/keys".into());
    full.branch.admin_password = Some("bp".into());

    let mut node = NodeConfig::new("db", 5432);
    node.role = NodeRole::Primary;
    node.name = Some("n1".into());
    node.priority = Some(10);
    node.tls_sni = Some("db.internal".into());
    node.tags.push("vector".into());
    full.nodes.push(node);

    full.schema_routing.discovery_user = Some("disc".into());
    full.schema_routing.discovery_password = Some("dp".into());
    full.schema_routing.discovery_database = Some("dd".into());
    full.schema_routing.tables.push(SchemaRoutingTableToml {
        name: "events".into(),
        workload: "olap".into(),
        preferred_node: "n1".into(),
    });
    full.schema_routing.rules.push(SchemaRoutingRuleToml {
        pattern: Some("^SELECT".into()),
        table: Some("events".into()),
        workload: Some("olap".into()),
        target: "n1".into(),
        priority: 10,
    });
    full.hba.push(HbaRule {
        action: HbaAction::Allow,
        user: "all".into(),
        database: "all".into(),
        address: "all".into(),
    });
    full.agent_contracts
        .push(crate::agent_contract::AgentContract {
            id: "c1".into(),
            read_only: true,
            allowed_verbs: Some(vec!["SELECT".into()]),
            allowed_tables: Some(vec!["orders".into()]),
            denied_tables: vec!["secrets".into()],
            require_predicate_on: vec![crate::agent_contract::PredicateRule {
                table: "orders".into(),
                column: "tenant_id".into(),
            }],
            require_limit: true,
            max_rows: Some(100),
            allow_branch_tools: true,
        });
    full.cache.dependency_resolution = Some(DependencyResolution::Catalog);
    full.cache.warm_queries.push("SELECT 1".into());
    full.cache.warm_database = Some("postgres".into());
    full.cache.peer_mesh_listen = Some("127.0.0.1:19100".into());
    full.cache.peer_mesh_secret = Some("example-peer-mesh-secret".into());
    full.cache.peer_mesh_peers.push("127.0.0.1:19101".into());
    full.auto_promote.state_path = Some(std::path::PathBuf::from(
        "/var/lib/helios/auto-promote-votes.json",
    ));
    full.cache.tables.push(CacheTableToml {
        name: "orders".into(),
        ttl_secs: Some(60),
        exclude: false,
    });
    full.fleet.node_id = Some("proxy-1".into());
    full.fleet.peers.push("http://127.0.0.1:9091".into());
    full.fleet.secret = Some("s".into());
    full.fleet.secret_file = Some("/etc/helios/fleet.key".into());
    full.sharding.two_phase_commit_mode = Some(TwoPhaseCommitMode::Auto);
    full.sharding.two_phase_journal_dir = Some("/var/lib/helios/2pc".into());
    full.sharding.home_shard = Some("s0".into());
    full.sharding.handover_state_path = Some("/var/lib/helios/handover-state.json".into());
    full.sharding.shards.push(ShardGroupConfig {
        id: "s0".into(),
        primary: "127.0.0.1:5432".into(),
        replicas: vec!["127.0.0.1:5433".into()],
        slot_ranges: vec![(0, 16383)],
        list_values: vec!["free".into()],
        range_bounds: Some(("a".into(), "z".into())),
        region: Some("us-east".into()),
        tenants: vec!["acme".into()],
        schemas: vec!["public".into()],
        authority_epoch: 1,
    });
    full.sharding.tables.push(ShardedTableConfig {
        name: "orders".into(),
        class: TableShardClass::Sharded,
        key_columns: vec![ShardKeyColumn {
            name: "id".into(),
            family: KeyFamily::Integer,
        }],
        columns: vec!["id".into(), "region".into()],
        function: Some(ShardFunction::HdbSlotV1),
        keyless_write: Some(KeylessWritePolicy::Refuse),
        colocation_group: Some("core".into()),
        residency_column: Some("region".into()),
    });
    full.query_rewrite.rules.push(RewriteRuleToml {
        match_table: Some("orders".into()),
        match_regex: Some("^SELECT".into()),
        replace_table_with: Some("orders_v2".into()),
        append_where: Some("1=1".into()),
        add_limit: Some(50),
    });
    full.mirror.backend_database = Some("md".into());
    full.mirror.source_database = Some("sd".into());
    full.http_gateway.backend_database = Some("hd".into());
    full.graphql_gateway.backend_database = Some("gd".into());
    full.graphql_gateway.tables.push(GqlTableToml {
        name: "orders".into(),
        columns: vec!["id".into()],
    });
    full.mcp.backend_database = Some("md".into());
    full.mcp.contract = Some("c1".into());
    full.mcp.principals.push(McpPrincipal {
        id: "agent1".into(),
        token: "t1".into(),
    });
    full.mcp.memory_backend_user = Some("mem".into());
    full.batch.tables.push("public.events".into());
    full.multi_tenancy.quota_state_path = Some("/var/lib/helios/tenant-quotas.json".into());
    full.multi_tenancy.tenant_settings.push(TenantSpec {
        id: "acme".into(),
        isolation: TenantIsolation::Schema,
        schema: Some("acme_s".into()),
        database: Some("acme_db".into()),
        branch: Some("acme_br".into()),
        max_clients: Some(10),
        max_active_queries: Some(5),
        max_replay_bytes: Some(1024),
        max_journal_bytes: Some(2048),
        pool_max_idle: Some(2),
        pool_max_connections: Some(4),
        cache_tier: Some(TenantCacheTier::L1Only),
        reset_on_owner_change: Some(true),
        skip_clean_reset: Some(false),
    });
    full.pool_mode.overrides.push(PoolModeOverrideConfig {
        name: "fast-app".into(),
        database: Some("app".into()),
        user: Some("app_user".into()),
        tenant: Some("acme".into()),
        reset_on_owner_change: Some(true),
        skip_clean_reset: Some(false),
    });
    full.rate_limit.overrides.push(RateLimitOverrideToml {
        key: "user:alice".into(),
        qps: Some(50),
        burst: Some(100),
        max_concurrent: Some(4),
        on_limit: Some(RateLimitExceededAction::Queue),
    });
    full.circuit_breaker.nodes.push(CircuitBreakerNodeToml {
        node: "n1".into(),
        failure_threshold: Some(5),
        failure_window_secs: Some(30),
        open_secs: Some(10),
        success_threshold: Some(2),
        half_open_max_probes: Some(2),
    });
    full.analytics.slow_query.threshold_ms = Some(500);
    full.analytics.slow_query.log_file = Some("/var/log/heliosproxy/slow.log".into());
    full
}

fn canonicalize_json(value: serde_json::Value) -> serde_json::Value {
    match value {
        serde_json::Value::Array(items) => {
            serde_json::Value::Array(items.into_iter().map(canonicalize_json).collect())
        }
        serde_json::Value::Object(map) => {
            let sorted: BTreeMap<String, serde_json::Value> = map
                .into_iter()
                .map(|(k, v)| (k, canonicalize_json(v)))
                .collect();
            let mut out = serde_json::Map::new();
            for (k, v) in sorted {
                out.insert(k, v);
            }
            serde_json::Value::Object(out)
        }
        other => other,
    }
}

fn escape_md_cell(s: &str) -> String {
    s.replace('|', "\\|").replace('\n', " ")
}

fn format_default_md(v: &serde_json::Value) -> String {
    match v {
        serde_json::Value::Null => "*unset*".to_string(),
        _ => {
            let s = serde_json::to_string(v).unwrap_or_else(|_| "null".to_string());
            format!("`{}`", escape_md_cell(&s))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_tmp;

    #[test]
    fn manifest_is_byte_deterministic_across_runs_and_output_dirs() {
        let m1 = build_manifest();
        let m2 = build_manifest();
        assert_eq!(m1, m2);

        let j1 = render_json(&m1).unwrap();
        let j2 = render_json(&m2).unwrap();
        assert_eq!(j1.as_bytes(), j2.as_bytes(), "JSON must be byte-identical");

        let md1 = render_markdown(&m1);
        let md2 = render_markdown(&m2);
        assert_eq!(
            md1.as_bytes(),
            md2.as_bytes(),
            "Markdown must be byte-identical"
        );

        let dir_a = test_tmp::tempdir();
        let dir_b = test_tmp::tempdir();
        let p_a = write_manifest_bundle(dir_a.path()).unwrap();
        let p_b = write_manifest_bundle(dir_b.path()).unwrap();

        for (a, b) in [
            (&p_a.release_manifest_json, &p_b.release_manifest_json),
            (&p_a.release_manifest_md, &p_b.release_manifest_md),
            (&p_a.config_reference_json, &p_b.config_reference_json),
            (&p_a.config_reference_md, &p_b.config_reference_md),
            (&p_a.capabilities_json, &p_b.capabilities_json),
        ] {
            assert_eq!(
                std::fs::read(a).unwrap(),
                std::fs::read(b).unwrap(),
                "bundle file {} differed across output dirs",
                a.file_name().unwrap().to_string_lossy()
            );
        }
    }

    #[test]
    fn manifest_matches_config_parser_capabilities_and_skills_without_drift() {
        let m = build_manifest();
        assert_eq!(m.schema_version, RELEASE_MANIFEST_SCHEMA_VERSION);
        assert_eq!(m.version, crate::VERSION);

        // Exact key parity with known_config_keys(), strictly sorted, zero unknowns.
        let expected_keys: Vec<String> = known_config_keys().into_iter().collect();
        let actual_keys: Vec<String> = m.config_keys.iter().map(|e| e.key.clone()).collect();
        assert_eq!(
            actual_keys, expected_keys,
            "manifest config keys drifted from config::known_config_keys()"
        );
        assert_eq!(m.config_key_count, expected_keys.len());

        let unknown_types: Vec<&str> = m
            .config_keys
            .iter()
            .filter(|e| e.value_type == "unknown")
            .map(|e| e.key.as_str())
            .collect();
        assert!(
            unknown_types.is_empty(),
            "every config key must resolve a concrete type, got unknown for: {unknown_types:?}"
        );

        // Exact feature/capability parity with capabilities::manifest().
        let expected_caps: BTreeSet<&str> = crate::capabilities::manifest(&ProxyConfig::default())
            .into_iter()
            .map(|c| c.name)
            .collect();
        let actual_caps: BTreeSet<&str> = m.capabilities.iter().map(|c| c.name.as_str()).collect();
        assert_eq!(actual_caps, expected_caps);
        assert_eq!(m.compiled_feature_count, m.compiled_features.len());

        // Exact embedded skill parity with skills::embedded_skill_names().
        assert_eq!(m.skills.count, crate::skills::embedded_skill_count());
        assert_eq!(m.skills.names, crate::skills::embedded_skill_names());
        assert!(m.skills.count >= 25);

        // Round-trip serialized default config through strict parser with zero ignored keys.
        let default_toml = toml::to_string(&ProxyConfig::default()).unwrap();
        let (_cfg, ignored) =
            crate::config::deserialize_reporting_ignored_paths(&default_toml).unwrap();
        assert!(
            ignored.is_empty(),
            "serialized default ProxyConfig had ignored keys: {ignored:?}"
        );
    }
}
