//! Daemon schema & vector routing service (`[schema_routing] enabled`).
//!
//! Combines:
//! - Lock-free [`RouteRegistry`] (`ArcSwap`) merged from configured
//!   `[[schema_routing.tables]]` and catalog snapshots loaded via the unified
//!   `src/catalog/` service (`discover_catalog` + [`UnsupportedTracker`] so
//!   non-PostgreSQL engines like HeliosDB-Nano never spam `WARN` logs).
//! - Explicit `[[schema_routing.rules]]` evaluated in descending `priority`
//!   order.
//! - Allocation-free lexical workload & pgvector distance-operator scanning
//!   ([`super::lexical`]), preserving backward compatibility when the registry
//!   is empty.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use arc_swap::ArcSwap;
use regex::Regex;

use super::discovery::{DiscoveryConfig, SchemaDiscovery};
use super::lexical;
use crate::catalog::{CatalogError, TableMeta, UnsupportedTracker};
use crate::config::{schema_workload_class, SchemaRoutingToml, SchemaWorkload};

const UNSUPPORTED_TTL: Duration = Duration::from_secs(3600);
const UNSUPPORTED_MAX_NODES: usize = 256;

/// Target node class selected by schema routing.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum SchemaTarget {
    /// Analytics nodes (`tags = ["analytics"]` and `analytics_node`).
    Analytics,
    /// Vector nodes (`tags = ["vector"]`).
    Vector,
}

impl SchemaTarget {
    /// Config / Prometheus label spelling (`"analytics"` or `"vector"`).
    pub fn as_str(self) -> &'static str {
        match self {
            SchemaTarget::Analytics => "analytics",
            SchemaTarget::Vector => "vector",
        }
    }
}

/// Explicit target from a matching `[[schema_routing.rules]]` entry when not
/// `Analytics` or `Vector`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SchemaRuleOverride {
    /// Route to primary.
    Primary,
    /// Route to any read-eligible replica (standard read offload).
    Read,
    /// Route to nodes carrying a custom tag (`tag:<name>`).
    Tag(Arc<str>),
    /// Route to a specific named/addressed node.
    Node(Arc<str>),
}

/// Routing decision produced for a single read statement.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct SchemaDecision {
    /// Preferred node (`[[schema_routing.tables]] preferred_node` or rule node).
    pub preferred: Option<Arc<str>>,
    /// Workload class target (`analytics` or `vector`).
    pub target: Option<SchemaTarget>,
    /// Explicit rule override (`primary`, `read`, `tag:<name>`, or node).
    pub rule_override: Option<SchemaRuleOverride>,
}

impl SchemaDecision {
    /// Whether no routing preference or target was selected.
    pub fn is_empty(&self) -> bool {
        self.preferred.is_none() && self.target.is_none() && self.rule_override.is_none()
    }
}

/// Classification stored in [`RouteRegistry`] for one relation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableClass {
    /// Effective workload class.
    pub workload: SchemaWorkload,
    /// Catalog row estimate, when discovered.
    pub rows: Option<u64>,
    /// Holds pgvector column/index or configured `vector` workload.
    pub vector: bool,
    /// Configured preferred node, if any.
    pub preferred: Option<Arc<str>>,
}

/// Admin API entry for `GET /api/schema_routing` / `GET /api/schema-routing/tables`.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct RegistryEntry {
    /// Schema name when known (`null` for unmatched unqualified config entry).
    pub schema: Option<String>,
    /// Table name.
    pub name: String,
    /// `oltp`, `olap`, `htap`, `vector`, or `mixed`.
    pub workload: &'static str,
    /// Catalog row estimate.
    pub rows: Option<u64>,
    /// Whether the relation holds vectors.
    pub vector: bool,
    /// Configured preferred node.
    pub preferred_node: Option<String>,
    /// `"config"`, `"discovered"`, or `"config+discovered"`.
    pub source: &'static str,
}

fn workload_label(w: SchemaWorkload) -> &'static str {
    match w {
        SchemaWorkload::Oltp => "oltp",
        SchemaWorkload::Olap => "olap",
        SchemaWorkload::Htap => "htap",
        SchemaWorkload::Vector => "vector",
        SchemaWorkload::Mixed => "mixed",
    }
}

/// Lock-free immutable snapshot of table routing metadata.
#[derive(Debug, Default)]
pub struct RouteRegistry {
    qualified: HashMap<Box<str>, TableClass>,
    searched: HashMap<Box<str>, TableClass>,
    any_schema: HashMap<Box<str>, TableClass>,
    any_preferred: bool,
    any_olap_class: bool,
    entries: Vec<RegistryEntry>,
}

#[derive(Debug, Clone)]
struct StaticTable {
    schema: Option<String>,
    name: String,
    workload: SchemaWorkload,
    preferred: Option<Arc<str>>,
}

/// Discovered relation summary fed into [`RouteRegistry`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DiscoveredTable {
    /// Schema (`pg_namespace.nspname`).
    pub schema: String,
    /// Relation (`pg_class.relname`).
    pub name: String,
    /// Estimated live rows.
    pub rows: u64,
    /// Whether the relation holds pgvector columns or indexes.
    pub vector: bool,
}

impl From<&TableMeta> for DiscoveredTable {
    fn from(meta: &TableMeta) -> Self {
        Self {
            schema: meta.schema.clone(),
            name: meta.name.clone(),
            rows: meta.rows,
            vector: meta.has_vectors(),
        }
    }
}

const MAX_LOOKUP_NAME_BYTES: usize = 3 * 63 + 2;

impl RouteRegistry {
    fn build(statics: &[StaticTable], discovered: &[DiscoveredTable], schemas: &[String]) -> Self {
        let mut reg = RouteRegistry::default();
        let mut matched = vec![false; statics.len()];
        let rank = |schema: &str| {
            schemas
                .iter()
                .position(|s| s.eq_ignore_ascii_case(schema))
                .unwrap_or(usize::MAX)
        };
        let mut ordered: Vec<&DiscoveredTable> = discovered.iter().collect();
        ordered.sort_by_key(|t| (rank(&t.schema), t.schema.clone(), t.name.clone()));
        for table in ordered {
            let schema = table.schema.to_ascii_lowercase();
            let name = table.name.to_ascii_lowercase();
            let configured = statics
                .iter()
                .position(|s| s.schema.as_deref() == Some(schema.as_str()) && s.name == name)
                .or_else(|| {
                    statics
                        .iter()
                        .position(|s| s.schema.is_none() && s.name == name)
                });
            if let Some(i) = configured {
                matched[i] = true;
            }
            let fixed = configured.map(|i| &statics[i]);
            let workload = match fixed {
                Some(s) if s.workload != SchemaWorkload::Mixed => s.workload,
                _ if table.vector => SchemaWorkload::Vector,
                _ => SchemaWorkload::Mixed,
            };
            let class = TableClass {
                workload,
                rows: Some(table.rows),
                vector: table.vector || workload == SchemaWorkload::Vector,
                preferred: fixed.and_then(|s| s.preferred.clone()),
            };
            reg.note(&class);
            reg.entries.push(RegistryEntry {
                schema: Some(table.schema.clone()),
                name: table.name.clone(),
                workload: workload_label(class.workload),
                rows: class.rows,
                vector: class.vector,
                preferred_node: class.preferred.as_deref().map(str::to_string),
                source: if fixed.is_some() {
                    "config+discovered"
                } else {
                    "discovered"
                },
            });
            reg.searched
                .entry(name.clone().into_boxed_str())
                .or_insert_with(|| class.clone());
            reg.qualified
                .insert(format!("{schema}.{name}").into_boxed_str(), class);
        }
        for (table, _) in statics.iter().zip(&matched).filter(|(_, m)| !**m) {
            let class = TableClass {
                workload: table.workload,
                rows: None,
                vector: table.workload == SchemaWorkload::Vector,
                preferred: table.preferred.clone(),
            };
            reg.note(&class);
            reg.entries.push(RegistryEntry {
                schema: table.schema.clone(),
                name: table.name.clone(),
                workload: workload_label(class.workload),
                rows: None,
                vector: class.vector,
                preferred_node: class.preferred.as_deref().map(str::to_string),
                source: "config",
            });
            match &table.schema {
                Some(schema) => {
                    reg.qualified
                        .insert(format!("{schema}.{}", table.name).into_boxed_str(), class);
                }
                None => {
                    reg.any_schema
                        .insert(table.name.clone().into_boxed_str(), class);
                }
            }
        }
        reg
    }

    fn note(&mut self, class: &TableClass) {
        self.any_preferred |= class.preferred.is_some();
        self.any_olap_class |= class.workload == SchemaWorkload::Olap;
    }

    /// Whether the registry holds zero tables (routing falls back to lexical).
    pub fn is_empty(&self) -> bool {
        self.qualified.is_empty() && self.searched.is_empty() && self.any_schema.is_empty()
    }

    /// Number of registered tables.
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    /// Admin table entries.
    pub fn entries(&self) -> &[RegistryEntry] {
        &self.entries
    }

    /// Allocation-free case-insensitive lookup of `t`, `s.t`, or `db.s.t`.
    pub fn lookup(&self, name: &str) -> Option<&TableClass> {
        let mut buf = [0u8; MAX_LOOKUP_NAME_BYTES];
        let mut len = 0;
        for b in name.bytes().filter(|b| !b.is_ascii_whitespace()) {
            *buf.get_mut(len)? = b.to_ascii_lowercase();
            len += 1;
        }
        let lowered = std::str::from_utf8(&buf[..len]).ok()?;
        let mut parts = lowered.rsplitn(3, '.');
        let table = parts.next()?;
        match parts.next() {
            Some(schema) => {
                let qualified = &lowered[lowered.len() - schema.len() - 1 - table.len()..];
                self.qualified
                    .get(qualified)
                    .or_else(|| self.any_schema.get(table))
            }
            None => self
                .searched
                .get(table)
                .or_else(|| self.any_schema.get(table)),
        }
    }
}

#[derive(Debug, Clone)]
enum CompiledRuleTarget {
    Analytics,
    Vector,
    Primary,
    Read,
    Tag(Arc<str>),
    Node(Arc<str>),
}

#[derive(Debug)]
struct CompiledRule {
    pattern: Option<Regex>,
    table: Option<(Option<String>, String)>,
    workload: Option<SchemaWorkload>,
    target: CompiledRuleTarget,
}

impl CompiledRule {
    fn from_toml(rule: &crate::config::SchemaRoutingRuleToml) -> Option<Self> {
        let target_raw = rule.target.trim();
        if target_raw.is_empty() {
            return None;
        }
        let pattern = match rule.pattern.as_deref().filter(|p| !p.is_empty()) {
            Some(pat) => Some(Regex::new(pat).ok()?),
            None => None,
        };
        let table = rule
            .table
            .as_deref()
            .map(str::trim)
            .filter(|t| !t.is_empty())
            .map(|spelled| {
                let low = spelled.to_ascii_lowercase();
                match low.rsplit_once('.') {
                    Some((s, n)) => (Some(s.trim().to_string()), n.trim().to_string()),
                    None => (None, low),
                }
            });
        let workload = match rule
            .workload
            .as_deref()
            .map(str::trim)
            .filter(|w| !w.is_empty())
        {
            Some(w) => Some(schema_workload_class(w)?),
            None => None,
        };
        if pattern.is_none() && table.is_none() && workload.is_none() {
            return None;
        }
        let target = if target_raw.eq_ignore_ascii_case("analytics") {
            CompiledRuleTarget::Analytics
        } else if target_raw.eq_ignore_ascii_case("vector") {
            CompiledRuleTarget::Vector
        } else if target_raw.eq_ignore_ascii_case("primary") {
            CompiledRuleTarget::Primary
        } else if target_raw.eq_ignore_ascii_case("read") {
            CompiledRuleTarget::Read
        } else if let Some(tag) = target_raw.strip_prefix("tag:") {
            CompiledRuleTarget::Tag(Arc::from(tag))
        } else {
            CompiledRuleTarget::Node(Arc::from(target_raw))
        };
        Some(Self {
            pattern,
            table,
            workload,
            target,
        })
    }

    fn matches(&self, sql: &str, lex: lexical::Lexical, registry: &RouteRegistry) -> bool {
        if let Some(re) = &self.pattern {
            if !re.is_match(sql) {
                return false;
            }
        }
        if self.table.is_none() && self.workload.is_none() {
            return true;
        }
        let mut table_ok = self.table.is_none();
        let mut workload_ok = match self.workload {
            None => true,
            Some(SchemaWorkload::Olap) => lex.analytical,
            Some(SchemaWorkload::Vector) => lex.vector_operator,
            Some(_) => false,
        };
        for raw in crate::sql_relations::table_names(&crate::sql_relations::RELATION_PATTERN, sql) {
            if let Some((want_schema, want_table)) = &self.table {
                let cleaned: String = raw
                    .bytes()
                    .filter(|b| !b.is_ascii_whitespace())
                    .map(|b| b.to_ascii_lowercase() as char)
                    .collect();
                let mut parts = cleaned.rsplitn(3, '.');
                let got_table = parts.next().unwrap_or("");
                let got_schema = parts.next();
                if got_table == want_table
                    && (want_schema.is_none() || got_schema == want_schema.as_deref())
                {
                    table_ok = true;
                }
            }
            if let Some(want_w) = self.workload {
                if registry.lookup(raw).is_some_and(|c| c.workload == want_w) {
                    workload_ok = true;
                }
            }
        }
        table_ok && workload_ok
    }

    fn to_decision(&self) -> SchemaDecision {
        match &self.target {
            CompiledRuleTarget::Analytics => SchemaDecision {
                preferred: None,
                target: Some(SchemaTarget::Analytics),
                rule_override: None,
            },
            CompiledRuleTarget::Vector => SchemaDecision {
                preferred: None,
                target: Some(SchemaTarget::Vector),
                rule_override: None,
            },
            CompiledRuleTarget::Primary => SchemaDecision {
                preferred: None,
                target: None,
                rule_override: Some(SchemaRuleOverride::Primary),
            },
            CompiledRuleTarget::Read => SchemaDecision {
                preferred: None,
                target: None,
                rule_override: Some(SchemaRuleOverride::Read),
            },
            CompiledRuleTarget::Tag(tag) => SchemaDecision {
                preferred: None,
                target: None,
                rule_override: Some(SchemaRuleOverride::Tag(tag.clone())),
            },
            CompiledRuleTarget::Node(node) => SchemaDecision {
                preferred: Some(node.clone()),
                target: None,
                rule_override: Some(SchemaRuleOverride::Node(node.clone())),
            },
        }
    }
}

/// Discovery status reported on `/api/schema_routing` and `/api/stats`.
#[derive(Debug, Clone, Default, serde::Serialize)]
pub struct DiscoveryStatus {
    /// Discovery runs (`discover = true` and credentials configured).
    pub enabled: bool,
    /// Reason discovery is disabled, if `!enabled`.
    pub disabled_reason: Option<String>,
    /// Total discovery attempts since startup.
    pub attempts: u64,
    /// RFC 3339 timestamp of the last successful discovery.
    pub last_success: Option<String>,
    /// Node (`host:port`) targeted by the last discovery attempt.
    pub last_node: Option<String>,
    /// Duration of the last discovery attempt in milliseconds.
    pub last_duration_ms: Option<u64>,
    /// Error from the last failed discovery, cleared on success.
    pub last_error: Option<String>,
    /// Whether the backend reported unsupported PostgreSQL system catalogs.
    pub backend_unsupported: bool,
    /// Number of relations loaded in the last successful discovery.
    pub discovered_tables: usize,
}

#[derive(Debug, Default)]
struct Counters {
    analytics: AtomicU64,
    vector: AtomicU64,
    preferred: AtomicU64,
    rules: AtomicU64,
    ddl_signals: AtomicU64,
    refreshes_ok: AtomicU64,
    refreshes_failed: AtomicU64,
    refreshes_unsupported: AtomicU64,
}

#[derive(Debug, Clone)]
struct Settings {
    olap_min_rows: u64,
    route_vector: bool,
    refresh_interval: Duration,
    ddl_refresh_delay: Duration,
    discovery_timeout: Duration,
    schemas: Vec<String>,
}

/// Credentials used by background catalog discovery.
#[derive(Debug, Clone)]
pub struct DiscoveryLogin {
    /// Role name.
    pub user: String,
    /// Optional password.
    pub password: Option<String>,
    /// Optional database name.
    pub database: Option<String>,
}

impl DiscoveryLogin {
    /// Resolve discovery login from `[schema_routing]` falling back to `[health]`.
    pub fn from_config(config: &crate::config::ProxyConfig) -> Option<Self> {
        let s = &config.schema_routing;
        let database = s
            .discovery_database
            .clone()
            .or_else(|| config.health.database.clone());
        match &s.discovery_user {
            Some(user) => Some(Self {
                user: user.clone(),
                password: s.discovery_password.clone(),
                database,
            }),
            None => config.health.user.as_ref().map(|user| Self {
                user: user.clone(),
                password: config.health.password.clone(),
                database,
            }),
        }
    }
}

/// Daemon schema & vector routing service.
pub struct SchemaRoutingService {
    settings: Settings,
    statics: Vec<StaticTable>,
    rules: Vec<CompiledRule>,
    registry: ArcSwap<RouteRegistry>,
    discovery: Option<(SchemaDiscovery, DiscoveryLogin)>,
    disabled_reason: Option<String>,
    unsupported: UnsupportedTracker<String>,
    unsupported_epoch: AtomicU64,
    ddl: tokio::sync::Notify,
    refresh: tokio::sync::Notify,
    status: parking_lot::Mutex<DiscoveryStatus>,
    attempts: tokio::sync::watch::Sender<u64>,
    started: AtomicU64,
    counters: Counters,
}

impl SchemaRoutingService {
    /// Build a service from `[schema_routing]` and resolved credentials.
    pub fn new(config: &SchemaRoutingToml, login: Option<DiscoveryLogin>) -> Self {
        let statics: Vec<StaticTable> = config
            .tables
            .iter()
            .map(|t| {
                let spelled = t.name.trim().to_ascii_lowercase();
                let (schema, name) = match spelled.rsplit_once('.') {
                    Some((schema, name)) => {
                        (Some(schema.trim().to_string()), name.trim().to_string())
                    }
                    None => (None, spelled),
                };
                StaticTable {
                    schema,
                    name,
                    workload: schema_workload_class(&t.workload).unwrap_or(SchemaWorkload::Mixed),
                    preferred: (!t.preferred_node.is_empty())
                        .then(|| Arc::from(t.preferred_node.as_str())),
                }
            })
            .collect();
        let mut indexed_rules: Vec<(usize, i32, CompiledRule)> = config
            .rules
            .iter()
            .enumerate()
            .filter_map(|(idx, r)| CompiledRule::from_toml(r).map(|c| (idx, r.priority, c)))
            .collect();
        indexed_rules.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
        let rules: Vec<CompiledRule> = indexed_rules.into_iter().map(|(_, _, r)| r).collect();

        let settings = Settings {
            olap_min_rows: config.olap_min_rows,
            route_vector: config.route_vector,
            refresh_interval: Duration::from_secs(config.refresh_interval_secs.max(1)),
            ddl_refresh_delay: Duration::from_millis(config.ddl_refresh_delay_ms),
            discovery_timeout: Duration::from_millis(config.discovery_timeout_ms.max(1)),
            schemas: config.discovery_schemas.clone(),
        };
        let (discovery, disabled_reason) = match (config.discover, login) {
            (false, _) => (None, Some("[schema_routing] discover = false".to_string())),
            (true, None) => (
                None,
                Some(
                    "no credentials: set [schema_routing] discovery_user or [health] user"
                        .to_string(),
                ),
            ),
            (true, Some(login)) => {
                let discovery = SchemaDiscovery::new(DiscoveryConfig {
                    schemas: config.discovery_schemas.clone(),
                    max_tables: config.discovery_max_tables,
                    infer_access_patterns: false,
                    infer_temperature: false,
                    discover_relationships: false,
                    ..DiscoveryConfig::default()
                });
                (Some((discovery, login)), None)
            }
        };
        let registry = RouteRegistry::build(&statics, &[], &settings.schemas);
        let status = DiscoveryStatus {
            enabled: discovery.is_some(),
            disabled_reason: disabled_reason.clone(),
            ..DiscoveryStatus::default()
        };
        Self {
            settings,
            statics,
            rules,
            registry: ArcSwap::from_pointee(registry),
            discovery,
            disabled_reason,
            unsupported: UnsupportedTracker::new(UNSUPPORTED_TTL, UNSUPPORTED_MAX_NODES),
            unsupported_epoch: AtomicU64::new(0),
            ddl: tokio::sync::Notify::new(),
            refresh: tokio::sync::Notify::new(),
            status: parking_lot::Mutex::new(status),
            attempts: tokio::sync::watch::channel(0).0,
            started: AtomicU64::new(0),
            counters: Counters::default(),
        }
    }

    /// Current immutable [`RouteRegistry`].
    pub fn registry(&self) -> arc_swap::Guard<Arc<RouteRegistry>> {
        self.registry.load()
    }

    /// Whether background catalog discovery is enabled.
    pub fn discovers(&self) -> bool {
        self.discovery.is_some()
    }

    /// Reason discovery is disabled, if off.
    pub fn discovery_disabled_reason(&self) -> Option<&str> {
        self.disabled_reason.as_deref()
    }

    /// Configured periodic discovery interval.
    pub fn refresh_interval(&self) -> Duration {
        self.settings.refresh_interval
    }

    /// Debounce window after DDL before running discovery.
    pub fn ddl_refresh_delay(&self) -> Duration {
        self.settings.ddl_refresh_delay
    }

    /// Discovery timeout per attempt.
    pub fn discovery_timeout(&self) -> Duration {
        self.settings.discovery_timeout
    }

    /// Evaluate routing for `sql` and increment Prometheus counters.
    pub fn route(&self, sql: &str) -> Option<SchemaDecision> {
        let decision = self.decide(sql, &self.registry.load())?;
        if decision.rule_override.is_some() {
            self.counters.rules.fetch_add(1, Ordering::Relaxed);
        }
        if decision.preferred.is_some() {
            self.counters.preferred.fetch_add(1, Ordering::Relaxed);
        }
        match decision.target {
            Some(SchemaTarget::Analytics) => {
                self.counters.analytics.fetch_add(1, Ordering::Relaxed);
            }
            Some(SchemaTarget::Vector) => {
                self.counters.vector.fetch_add(1, Ordering::Relaxed);
            }
            None => {}
        }
        Some(decision)
    }

    /// Evaluate routing for `sql` without incrementing request counters (used
    /// by `EXPLAIN (HELIOS)` and `/api/schema_routing/analyze`).
    pub fn preview(&self, sql: &str) -> Option<SchemaDecision> {
        self.decide(sql, &self.registry.load())
    }

    fn decide(&self, sql: &str, registry: &RouteRegistry) -> Option<SchemaDecision> {
        let lex = lexical::scan(sql);
        for rule in &self.rules {
            if rule.matches(sql, lex, registry) {
                return Some(rule.to_decision());
            }
        }
        if registry.is_empty() {
            let target = if self.settings.route_vector && lex.vector_search() {
                Some(SchemaTarget::Vector)
            } else if lex.analytical {
                Some(SchemaTarget::Analytics)
            } else {
                None
            };
            return target.map(|target| SchemaDecision {
                preferred: None,
                target: Some(target),
                rule_override: None,
            });
        }
        if !(lex.analytical
            || lex.vector_operator
            || registry.any_preferred
            || registry.any_olap_class)
        {
            return None;
        }
        let mut preferred = None;
        let (mut olap_class, mut big, mut vector) = (false, false, false);
        for name in crate::sql_relations::table_names(&crate::sql_relations::RELATION_PATTERN, sql)
        {
            let Some(class) = registry.lookup(name) else {
                continue;
            };
            if preferred.is_none() {
                preferred = class.preferred.clone();
            }
            olap_class |= class.workload == SchemaWorkload::Olap;
            big |= class.workload != SchemaWorkload::Oltp
                && class
                    .rows
                    .is_some_and(|rows| rows >= self.settings.olap_min_rows);
            vector |= class.vector;
        }
        let target = if self.settings.route_vector && lex.vector_operator && vector {
            Some(SchemaTarget::Vector)
        } else if olap_class || (lex.analytical && big) {
            Some(SchemaTarget::Analytics)
        } else {
            None
        };
        let decision = SchemaDecision {
            preferred,
            target,
            rule_override: None,
        };
        (!decision.is_empty()).then_some(decision)
    }

    /// Analyze `sql` for `POST /api/schema_routing/analyze`.
    pub fn analyze_json(&self, sql: &str) -> serde_json::Value {
        let registry = self.registry.load();
        let lex = lexical::scan(sql);
        let tables: Vec<serde_json::Value> =
            crate::sql_relations::table_names(&crate::sql_relations::RELATION_PATTERN, sql)
                .map(|name| match registry.lookup(name) {
                    Some(class) => serde_json::json!({
                        "name": name,
                        "known": true,
                        "workload": workload_label(class.workload),
                        "rows": class.rows,
                        "vector": class.vector,
                        "preferred_node": class.preferred.as_deref(),
                    }),
                    None => serde_json::json!({ "name": name, "known": false }),
                })
                .collect();
        let decision = self.decide(sql, &registry).unwrap_or_default();
        serde_json::json!({
            "analytical": lex.analytical,
            "vector_operator": lex.vector_operator,
            "order_by": lex.order_by,
            "registry_empty": registry.is_empty(),
            "tables": tables,
            "target": decision.target.map(SchemaTarget::as_str),
            "preferred_node": decision.preferred.as_deref(),
            "olap_min_rows": self.settings.olap_min_rows,
        })
    }

    /// Note a relayed statement; DDL wakes background discovery.
    pub fn note_statement(&self, sql: &str) {
        if self.discovery.is_none() {
            return;
        }
        if starts_ddl(sql)
            || sql
                .match_indices(';')
                .any(|(at, _)| starts_ddl(&sql[at + 1..]))
        {
            self.counters.ddl_signals.fetch_add(1, Ordering::Relaxed);
            self.ddl.notify_one();
        }
    }

    /// Signal DDL directly (e.g. when `TableGenerations::global_generation()` advances).
    pub fn note_ddl_generation(&self) {
        if self.discovery.is_some() {
            self.counters.ddl_signals.fetch_add(1, Ordering::Relaxed);
            self.ddl.notify_one();
        }
    }

    /// Wait for a DDL signal.
    pub async fn ddl_noted(&self) {
        self.ddl.notified().await
    }

    /// Wait for an explicit refresh signal.
    pub async fn refresh_requested(&self) {
        self.refresh.notified().await
    }

    /// Trigger an immediate refresh (invalidating cached unsupported TTL so an
    /// operator-requested refresh re-probes) and wait up to `timeout`.
    pub async fn refresh_and_wait(&self, timeout: Duration) -> Option<DiscoveryStatus> {
        if self.discovery.is_none() {
            return Some(self.status());
        }
        self.unsupported_epoch.fetch_add(1, Ordering::SeqCst);
        let mut attempts = self.attempts.subscribe();
        let target = self.started.load(Ordering::SeqCst) + 1;
        self.refresh.notify_one();
        let finished = tokio::time::timeout(timeout, async {
            while *attempts.borrow_and_update() < target {
                if attempts.changed().await.is_err() {
                    return;
                }
            }
        })
        .await;
        finished.ok().map(|()| self.status())
    }

    /// Discover catalog metadata on `host:port` via `src/catalog::discover_catalog`.
    /// Non-PostgreSQL backends (such as HeliosDB-Nano) are tracked via
    /// [`UnsupportedTracker`] so repeated refresh cycles never spam `WARN` logs.
    pub async fn discover_on(&self, host: &str, port: u16) -> Result<usize, String> {
        let Some((discovery, login)) = self.discovery.as_ref() else {
            return Err(self
                .disabled_reason
                .clone()
                .unwrap_or_else(|| "discovery is off".to_string()));
        };
        let node_key = format!("{host}:{port}");
        let epoch = self.unsupported_epoch.load(Ordering::Relaxed);
        let now = Instant::now();
        if let Some(cached_reason) = self.unsupported.reason(&node_key, epoch, now) {
            self.started.fetch_add(1, Ordering::SeqCst);
            self.counters
                .refreshes_unsupported
                .fetch_add(1, Ordering::Relaxed);
            {
                let mut status = self.status.lock();
                status.attempts += 1;
                status.last_node = Some(node_key);
                status.last_duration_ms = Some(0);
                status.backend_unsupported = true;
                status.last_error = Some(cached_reason.clone());
            }
            self.attempts.send_modify(|n| *n += 1);
            return Err(cached_reason);
        }

        self.started.fetch_add(1, Ordering::SeqCst);
        let started = Instant::now();
        let backend = crate::backend::BackendConfig {
            host: host.to_string(),
            port,
            user: login.user.clone(),
            password: login.password.clone(),
            database: login.database.clone(),
            application_name: Some("heliosdb-proxy-schema-discovery".to_string()),
            tls_mode: crate::backend::TlsMode::Prefer,
            connect_timeout: self.settings.discovery_timeout,
            query_timeout: self.settings.discovery_timeout,
            tls_config: crate::backend::tls::default_client_config(),
        };
        let outcome = tokio::time::timeout(
            self.settings.discovery_timeout,
            discovery.discover_catalog_with(&backend),
        )
        .await;
        let elapsed = started.elapsed();

        let result = match outcome {
            Ok(Ok(snapshot)) => {
                self.unsupported.clear_key(&node_key);
                let discovered: Vec<DiscoveredTable> =
                    snapshot.tables.iter().map(DiscoveredTable::from).collect();
                let count = discovered.len();
                self.install(&discovered);
                self.counters.refreshes_ok.fetch_add(1, Ordering::Relaxed);
                let mut status = self.status.lock();
                status.last_success = Some(chrono::Utc::now().to_rfc3339());
                status.last_error = None;
                status.backend_unsupported = false;
                status.discovered_tables = count;
                Ok(count)
            }
            Ok(Err(CatalogError::Unsupported(u))) => {
                let reason = u.to_string();
                let first_warn =
                    self.unsupported
                        .record(node_key.clone(), epoch, Instant::now(), &reason);
                if first_warn {
                    tracing::warn!(
                        node = %node_key,
                        reason = %u.reason,
                        "schema_routing: backend does not support PostgreSQL system catalogs; \
                         keeping lexical/static routing (further warnings suppressed)"
                    );
                } else {
                    tracing::debug!(node = %node_key, reason = %u.reason, "schema_routing catalog still unsupported");
                }
                self.counters
                    .refreshes_unsupported
                    .fetch_add(1, Ordering::Relaxed);
                let mut status = self.status.lock();
                status.backend_unsupported = true;
                status.last_error = Some(reason.clone());
                Err(reason)
            }
            Ok(Err(err)) => {
                let reason = err.to_string();
                tracing::warn!(node = %node_key, error = %reason, "schema_routing catalog discovery failed");
                self.counters
                    .refreshes_failed
                    .fetch_add(1, Ordering::Relaxed);
                let mut status = self.status.lock();
                status.last_error = Some(reason.clone());
                Err(reason)
            }
            Err(_) => {
                let reason = format!(
                    "discovery on {node_key} exceeded {} ms",
                    self.settings.discovery_timeout.as_millis()
                );
                tracing::warn!(node = %node_key, "{reason}");
                self.counters
                    .refreshes_failed
                    .fetch_add(1, Ordering::Relaxed);
                let mut status = self.status.lock();
                status.last_error = Some(reason.clone());
                Err(reason)
            }
        };
        {
            let mut status = self.status.lock();
            status.attempts += 1;
            status.last_node = Some(node_key);
            status.last_duration_ms = Some(elapsed.as_millis() as u64);
        }
        self.attempts.send_modify(|n| *n += 1);
        result
    }

    /// Record a skipped discovery cycle when no healthy node was reachable.
    pub fn note_discovery_skipped(&self, reason: &str) {
        self.started.fetch_add(1, Ordering::SeqCst);
        self.counters
            .refreshes_failed
            .fetch_add(1, Ordering::Relaxed);
        {
            let mut status = self.status.lock();
            status.attempts += 1;
            status.last_error = Some(reason.to_string());
        }
        self.attempts.send_modify(|n| *n += 1);
    }

    /// Replace the active [`RouteRegistry`] with configured tables merged with `discovered`.
    pub fn install(&self, discovered: &[DiscoveredTable]) {
        self.registry.store(Arc::new(RouteRegistry::build(
            &self.statics,
            discovered,
            &self.settings.schemas,
        )));
    }

    /// Snapshot of discovery status.
    pub fn status(&self) -> DiscoveryStatus {
        self.status.lock().clone()
    }

    /// Payload for `GET /api/schema_routing` and `GET /api/schema-routing/tables`.
    pub fn tables_json(&self) -> serde_json::Value {
        let registry = self.registry.load();
        serde_json::json!({
            "tables": registry.entries(),
            "total": registry.len(),
            "rules": self.rules.len(),
            "olap_min_rows": self.settings.olap_min_rows,
            "route_vector": self.settings.route_vector,
            "discovery": self.status(),
            "stats": self.stats_json(),
        })
    }

    /// Counters for `/metrics` and `/api/stats`.
    pub fn stats_json(&self) -> serde_json::Value {
        let c = &self.counters;
        serde_json::json!({
            "decisions": {
                "analytics": c.analytics.load(Ordering::Relaxed),
                "vector": c.vector.load(Ordering::Relaxed),
                "preferred": c.preferred.load(Ordering::Relaxed),
                "rules": c.rules.load(Ordering::Relaxed),
            },
            "ddl_signals": c.ddl_signals.load(Ordering::Relaxed),
            "refreshes": {
                "ok": c.refreshes_ok.load(Ordering::Relaxed),
                "failed": c.refreshes_failed.load(Ordering::Relaxed),
                "unsupported": c.refreshes_unsupported.load(Ordering::Relaxed),
            },
            "tables": self.registry.load().len(),
        })
    }

    /// Counters tuple `(analytics, vector, preferred, rules, ddl_signals, ok, failed, unsupported, tables)`
    /// for typed `/api/stats` reporting.
    pub fn stats_snapshot(&self) -> SchemaRoutingStatsSnapshot {
        let c = &self.counters;
        let status = self.status.lock();
        SchemaRoutingStatsSnapshot {
            analytics_decisions: c.analytics.load(Ordering::Relaxed),
            vector_decisions: c.vector.load(Ordering::Relaxed),
            preferred_decisions: c.preferred.load(Ordering::Relaxed),
            rule_decisions: c.rules.load(Ordering::Relaxed),
            ddl_signals: c.ddl_signals.load(Ordering::Relaxed),
            refreshes_ok: c.refreshes_ok.load(Ordering::Relaxed),
            refreshes_failed: c.refreshes_failed.load(Ordering::Relaxed),
            refreshes_unsupported: c.refreshes_unsupported.load(Ordering::Relaxed),
            tables: self.registry.load().len() as u64,
            discovery_enabled: status.enabled,
            backend_unsupported: status.backend_unsupported,
        }
    }

    /// Append Prometheus lines for schema routing.
    pub fn write_prometheus(&self, out: &mut String) {
        use std::fmt::Write as _;
        let c = &self.counters;
        let decisions = "heliosdb_proxy_schema_routing_decisions_total";
        let _ = writeln!(
            out,
            "# HELP {decisions} Reads schema routing sent toward a node class, rule, or preferred node\n# TYPE {decisions} counter"
        );
        for (target, value) in [
            ("analytics", &c.analytics),
            ("vector", &c.vector),
            ("preferred", &c.preferred),
            ("rule", &c.rules),
        ] {
            let _ = writeln!(
                out,
                "{decisions}{{target=\"{target}\"}} {}",
                value.load(Ordering::Relaxed)
            );
        }
        let refreshes = "heliosdb_proxy_schema_routing_discoveries_total";
        let _ = writeln!(
            out,
            "# HELP {refreshes} Catalog discoveries by outcome\n# TYPE {refreshes} counter"
        );
        for (outcome, value) in [
            ("ok", &c.refreshes_ok),
            ("failed", &c.refreshes_failed),
            ("unsupported", &c.refreshes_unsupported),
        ] {
            let _ = writeln!(
                out,
                "{refreshes}{{outcome=\"{outcome}\"}} {}",
                value.load(Ordering::Relaxed)
            );
        }
        for (name, help, kind, value) in [
            (
                "heliosdb_proxy_schema_routing_ddl_signals_total",
                "DDL statements or generation advances that woke discovery",
                "counter",
                c.ddl_signals.load(Ordering::Relaxed),
            ),
            (
                "heliosdb_proxy_schema_routing_tables",
                "Tables the schema routing registry knows",
                "gauge",
                self.registry.load().len() as u64,
            ),
        ] {
            let _ = writeln!(
                out,
                "# HELP {name} {help}\n# TYPE {name} {kind}\n{name} {value}"
            );
        }
    }
}

/// Typed snapshot of `SchemaRoutingService` counters for `GET /api/stats`.
#[derive(Debug, Clone, Copy, Default)]
pub struct SchemaRoutingStatsSnapshot {
    pub analytics_decisions: u64,
    pub vector_decisions: u64,
    pub preferred_decisions: u64,
    pub rule_decisions: u64,
    pub ddl_signals: u64,
    pub refreshes_ok: u64,
    pub refreshes_failed: u64,
    pub refreshes_unsupported: u64,
    pub tables: u64,
    pub discovery_enabled: bool,
    pub backend_unsupported: bool,
}

fn starts_ddl(sql: &str) -> bool {
    const DDL: &[&str] = &["CREATE", "ALTER", "DROP", "COMMENT", "TRUNCATE", "IMPORT"];
    let head = crate::protocol::skip_leading_comments(sql).trim_start();
    DDL.iter().any(|kw| {
        crate::protocol::starts_with_ci(head, kw)
            && head
                .as_bytes()
                .get(kw.len())
                .is_none_or(|b| !b.is_ascii_alphanumeric() && *b != b'_')
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{SchemaRoutingRuleToml, SchemaRoutingTableToml};

    fn service(tables: &[(&str, &str, &str)]) -> SchemaRoutingService {
        let config = SchemaRoutingToml {
            enabled: true,
            tables: tables
                .iter()
                .map(|(name, workload, node)| SchemaRoutingTableToml {
                    name: name.to_string(),
                    workload: workload.to_string(),
                    preferred_node: node.to_string(),
                })
                .collect(),
            olap_min_rows: 1_000,
            ..SchemaRoutingToml::default()
        };
        SchemaRoutingService::new(&config, None)
    }

    #[test]
    fn empty_registry_preserves_backward_compatible_lexical_routing() {
        let svc = service(&[]);
        assert!(svc.registry().is_empty());
        assert_eq!(
            svc.route("SELECT count(*) FROM events").unwrap().target,
            Some(SchemaTarget::Analytics)
        );
        assert_eq!(
            svc.route("SELECT id FROM docs ORDER BY emb <=> $1 LIMIT 5")
                .unwrap()
                .target,
            Some(SchemaTarget::Vector)
        );
        assert!(svc.route("SELECT id FROM docs WHERE id = 1").is_none());
    }

    #[test]
    fn populated_registry_routes_by_table_size_vector_and_preferred_node() {
        let svc = service(&[
            ("hot_orders", "oltp", "read-fast"),
            ("fact_sales", "olap", ""),
        ]);
        svc.install(&[
            DiscoveredTable {
                schema: "public".into(),
                name: "big_events".into(),
                rows: 50_000,
                vector: false,
            },
            DiscoveredTable {
                schema: "public".into(),
                name: "small_lookup".into(),
                rows: 10,
                vector: false,
            },
            DiscoveredTable {
                schema: "public".into(),
                name: "chunks".into(),
                rows: 200,
                vector: true,
            },
        ]);

        let hot = svc.route("SELECT count(*) FROM hot_orders").unwrap();
        assert_eq!(hot.preferred.as_deref(), Some("read-fast"));
        assert_eq!(hot.target, None, "oltp override prevents OLAP offload");

        assert_eq!(
            svc.route("SELECT * FROM fact_sales WHERE id = 1")
                .unwrap()
                .target,
            Some(SchemaTarget::Analytics)
        );
        assert_eq!(
            svc.route("SELECT count(*) FROM big_events").unwrap().target,
            Some(SchemaTarget::Analytics)
        );
        assert!(svc.route("SELECT count(*) FROM small_lookup").is_none());
        assert_eq!(
            svc.route("SELECT id FROM chunks WHERE emb <-> '[1,2]' < 0.2")
                .unwrap()
                .target,
            Some(SchemaTarget::Vector)
        );
    }

    #[test]
    fn explicit_rules_override_in_priority_order() {
        let config = SchemaRoutingToml {
            enabled: true,
            rules: vec![
                SchemaRoutingRuleToml {
                    pattern: Some("(?i)FROM\\s+analytics\\.".into()),
                    table: None,
                    workload: None,
                    target: "olap-low".into(),
                    priority: 10,
                },
                SchemaRoutingRuleToml {
                    pattern: Some("(?i)FROM\\s+analytics\\.vip".into()),
                    table: None,
                    workload: None,
                    target: "olap-high".into(),
                    priority: 100,
                },
            ],
            ..SchemaRoutingToml::default()
        };
        let svc = SchemaRoutingService::new(&config, None);
        assert_eq!(
            svc.route("SELECT * FROM analytics.vip")
                .unwrap()
                .preferred
                .as_deref(),
            Some("olap-high")
        );
        assert_eq!(
            svc.route("SELECT * FROM analytics.daily")
                .unwrap()
                .preferred
                .as_deref(),
            Some("olap-low")
        );
    }
}
