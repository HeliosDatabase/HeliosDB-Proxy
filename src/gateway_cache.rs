//! Result caching on the gateways (HTTP `/sql`, GraphQL, MCP): shared
//! eligibility predicate, domain-separated keys, outcome metrics, and
//! `PX-F05` catalog dependency resolution (`views`, `RLS`, `partitions`).

use std::sync::atomic::{AtomicU64, Ordering};

use crate::gateway_policy::GatewayKind;

/// How one gateway request left the result cache.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum CacheOutcome {
    /// Served from the cache without touching a backend.
    Hit,
    /// Looked up and not found: the backend answered (stored when eligible).
    Miss,
    /// Not looked up: ineligible statement, hint skip, causal LSN pin, or
    /// fresh request.
    Bypass,
}

impl CacheOutcome {
    /// Number of outcomes.
    pub const COUNT: usize = 3;
    /// Every outcome, in label order.
    pub const ALL: [CacheOutcome; CacheOutcome::COUNT] =
        [CacheOutcome::Hit, CacheOutcome::Miss, CacheOutcome::Bypass];

    /// Label (`hit`, `miss`, `bypass`) used in Prometheus metrics, HTTP
    /// `X-Helios-Cache`, and GraphQL `extensions.cache`.
    pub const fn as_str(self) -> &'static str {
        match self {
            CacheOutcome::Hit => "hit",
            CacheOutcome::Miss => "miss",
            CacheOutcome::Bypass => "bypass",
        }
    }

    const fn index(self) -> usize {
        match self {
            CacheOutcome::Hit => 0,
            CacheOutcome::Miss => 1,
            CacheOutcome::Bypass => 2,
        }
    }
}

/// Per-gateway outcome counters, indexed by [`GatewayKind::index`] then
/// [`CacheOutcome`].
static OUTCOMES: [[AtomicU64; CacheOutcome::COUNT]; GatewayKind::COUNT] = [
    [AtomicU64::new(0), AtomicU64::new(0), AtomicU64::new(0)],
    [AtomicU64::new(0), AtomicU64::new(0), AtomicU64::new(0)],
    [AtomicU64::new(0), AtomicU64::new(0), AtomicU64::new(0)],
];

/// Count one `gateway` request that left the cache as `outcome`.
#[cfg(any(
    test,
    feature = "query-cache",
    feature = "edge-proxy",
    feature = "graphql-gateway"
))]
pub fn record(gateway: GatewayKind, outcome: CacheOutcome) {
    OUTCOMES[gateway.index()][outcome.index()].fetch_add(1, Ordering::Relaxed);
}

/// Total `gateway` requests that left the cache as `outcome` since startup.
pub fn outcomes_total(gateway: GatewayKind, outcome: CacheOutcome) -> u64 {
    OUTCOMES[gateway.index()][outcome.index()].load(Ordering::Relaxed)
}

/// Write `heliosdb_proxy_gateway_cache_requests_total` Prometheus lines.
pub fn write_prometheus(out: &mut String) {
    use std::fmt::Write as _;
    let name = "heliosdb_proxy_gateway_cache_requests_total";
    let _ = writeln!(
        out,
        "# HELP {name} Gateway requests by how they left the result cache (hit: served \
         from it; miss: looked up, the backend answered; bypass: not looked up)"
    );
    let _ = writeln!(out, "# TYPE {name} counter");
    for gateway in GatewayKind::ALL {
        for outcome in CacheOutcome::ALL {
            let _ = writeln!(
                out,
                "{name}{{gateway=\"{}\",outcome=\"{}\"}} {}",
                gateway.as_str(),
                outcome.as_str(),
                outcomes_total(gateway, outcome)
            );
        }
    }
}

/// Gateway cache counters as a JSON object for `/metrics`.
pub fn stats_json() -> serde_json::Value {
    let mut out = serde_json::Map::new();
    for gateway in GatewayKind::ALL {
        let mut counts = serde_json::Map::new();
        for outcome in CacheOutcome::ALL {
            counts.insert(
                outcome.as_str().to_string(),
                outcomes_total(gateway, outcome).into(),
            );
        }
        out.insert(gateway.as_str().to_string(), counts.into());
    }
    out.into()
}

/// Why a statement is not eligible for a gateway's result cache.
#[cfg(any(
    feature = "query-cache",
    feature = "edge-proxy",
    feature = "graphql-gateway"
))]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Ineligible {
    /// Names a system catalog (`pg_catalog`, `information_schema`, `pg_*`).
    SystemCatalog,
    /// Comment holds a time-travel clause (`AS OF`, `VERSIONS BETWEEN`).
    TimeTravel,
    /// Backend-ambiguous SQL text.
    Ambiguous,
    /// Names a `[cache] exclude_tables` relation.
    Excluded,
    /// Names a relation via a double-quoted identifier.
    QuotedRelation,
    /// Not a single plain `SELECT` (write, DDL, `WITH`, `SELECT INTO`, multi-statement).
    NotPlainRead,
    /// Volatile function/literal or locking clause (`FOR UPDATE`).
    Volatile,
    /// Invokes a function call.
    Calls,
    /// `trust_backend_read_effects` is off and statement is not a literal scalar `SELECT`.
    Untrusted,
    /// Backend does not support catalog dependency resolution and `dependency_resolution_unsupported` is not `"names"`.
    UnsupportedDependencies,
    /// Relation dependency set could not be resolved or is opaque/overflowing.
    UnresolvableDependencies,
}

#[cfg(any(
    feature = "query-cache",
    feature = "edge-proxy",
    feature = "graphql-gateway"
))]
impl Ineligible {
    /// Machine-readable snake_case reason label (used in `EXPLAIN (HELIOS)` and diagnostics).
    pub const fn as_str(self) -> &'static str {
        match self {
            Ineligible::SystemCatalog => "system_catalog",
            Ineligible::TimeTravel => "time_travel_comment",
            Ineligible::Ambiguous => "ambiguous_text",
            Ineligible::Excluded => "excluded_table",
            Ineligible::QuotedRelation => "quoted_relation",
            Ineligible::NotPlainRead => "not_plain_read",
            Ineligible::Volatile => "volatile_call",
            Ineligible::Calls => "function_call",
            Ineligible::Untrusted => "trust_backend_read_effects_off",
            Ineligible::UnsupportedDependencies => "dependency_resolution_unsupported",
            Ineligible::UnresolvableDependencies => "unresolvable_dependencies",
        }
    }
}

#[cfg(feature = "query-cache")]
pub use rules::{CacheRules, GatewayDepCache, GatewayKey, GatewayLookup, GatewayResultCache};

#[cfg(feature = "query-cache")]
mod rules {
    use std::num::NonZeroUsize;
    use std::sync::Arc;
    use std::time::{Duration, Instant};

    use bytes::Bytes;
    use parking_lot::Mutex;

    use super::{record, CacheOutcome, Ineligible};
    use crate::backend::{BackendClient, ParamValue};
    use crate::cache::{CacheContext, CacheLookup, QueryCache, QueryPrep};
    use crate::catalog::{
        resolve_relation_dependencies_with, CatalogError, Resolution, UnsupportedTracker,
    };
    use crate::config::{CacheToml, DependencyResolution, DependencyResolutionUnsupported};
    use crate::gateway_policy::GatewayKind;
    use crate::sql_text::{TableExclusions, VolatileScan};

    /// Shared eligibility predicate applied by HTTP `/sql`, GraphQL, and MCP.
    #[derive(Clone)]
    pub struct CacheRules {
        volatile: Arc<VolatileScan>,
        exclusions: Option<Arc<TableExclusions>>,
        trusted: bool,
    }

    impl CacheRules {
        /// Construct cache eligibility rules over `volatile`, `exclusions`, and `trusted`.
        pub fn new(
            volatile: Arc<VolatileScan>,
            exclusions: Option<Arc<TableExclusions>>,
            trusted: bool,
        ) -> Self {
            Self {
                volatile,
                exclusions,
                trusted,
            }
        }

        /// Whether `sql` may be looked up and stored, or why it is refused.
        pub fn verdict(&self, sql: &str) -> Result<(), Ineligible> {
            use crate::sql_text::CacheRefusal;
            if let Some(refusal) = crate::sql_text::cache_refusal(sql, self.exclusions.as_deref()) {
                return Err(match refusal {
                    CacheRefusal::SystemCatalog => Ineligible::SystemCatalog,
                    CacheRefusal::TimeTravelComment => Ineligible::TimeTravel,
                    CacheRefusal::AmbiguousText => Ineligible::Ambiguous,
                    CacheRefusal::ExcludedTable => Ineligible::Excluded,
                });
            }
            if crate::sql_text::quoted_relation(sql) {
                return Err(Ineligible::QuotedRelation);
            }
            if !crate::server::ProxyServer::is_cacheable_read_sql_with(sql, &self.volatile) {
                let select = crate::protocol::starts_with_ci(sql.trim_start(), "SELECT");
                return Err(if select && self.volatile.refuses(sql) {
                    Ineligible::Volatile
                } else {
                    Ineligible::NotPlainRead
                });
            }
            if memchr::memchr2(b'(', 0, sql.as_bytes()).is_some()
                && !matches!(
                    crate::replay_sql::all_calls_satisfy(sql, |word| {
                        !word.quoted
                            && [
                                "AS", "IN", "EXISTS", "OVER", "FILTER", "CAST", "ROW", "AND", "OR",
                                "NOT", "WHERE", "ON", "HAVING", "WHEN", "THEN", "ELSE",
                            ]
                            .iter()
                            .any(|kw| word.text.eq_ignore_ascii_case(kw))
                    }),
                    Ok(true)
                )
            {
                return Err(Ineligible::Calls);
            }
            if !self.trusted && !crate::replay_sql::literal_scalar_select(sql) {
                return Err(Ineligible::Untrusted);
            }
            Ok(())
        }
    }

    #[derive(Debug, Clone)]
    struct DepEntry {
        resolution: Resolution,
        epoch: u64,
        at: Instant,
    }

    impl DepEntry {
        fn fresh(&self, epoch: u64, now: Instant, ttl: Duration) -> bool {
            self.epoch == epoch && now.saturating_duration_since(self.at) < ttl
        }
    }

    enum DepCheck {
        NamesOnly,
        Bypass(Ineligible),
        Fresh {
            known: Vec<String>,
        },
        NeedsResolve {
            known: Vec<String>,
            pending: Vec<String>,
            ctes: Vec<String>,
        },
    }

    type DepCacheKey = ([u8; 32], Box<str>);

    /// TTL + `TableGenerations::global_generation()`-stamped cache of
    /// `pg_rewrite`/`pg_depend`/`pg_policy`/`pg_inherits` relation dependencies
    /// for `GatewayResultCache` (`PX-F05`).
    pub struct GatewayDepCache {
        ttl: Duration,
        max_deps: usize,
        unsupported_mode: DependencyResolutionUnsupported,
        unsupported: UnsupportedTracker<[u8; 32]>,
        entries: Mutex<lru::LruCache<DepCacheKey, DepEntry>>,
    }

    impl GatewayDepCache {
        /// Create a gateway dependency resolver cache.
        pub fn new(
            ttl: Duration,
            max_entries: usize,
            max_deps: usize,
            unsupported_mode: DependencyResolutionUnsupported,
        ) -> Self {
            let cap = NonZeroUsize::new(max_entries.max(1)).unwrap_or(NonZeroUsize::MIN);
            Self {
                ttl,
                max_deps: max_deps.max(1),
                unsupported_mode,
                unsupported: UnsupportedTracker::new(ttl, max_entries.clamp(64, 4096)),
                entries: Mutex::new(lru::LruCache::new(cap)),
            }
        }

        /// Build a shared [`GatewayDepCache`] from `[cache]` when
        /// `dependency_resolution = "catalog"`.
        pub fn from_cache_config(cfg: &CacheToml) -> Option<Arc<Self>> {
            match cfg.effective_dependency_resolution() {
                DependencyResolution::Catalog => Some(Arc::new(Self::new(
                    Duration::from_secs(cfg.dependency_resolution_ttl_secs),
                    cfg.dependency_resolution_max_entries,
                    cfg.max_dependency_tables,
                    cfg.dependency_resolution_unsupported,
                ))),
                DependencyResolution::Off => None,
            }
        }

        fn inspect(&self, scope: &[u8; 32], sql: &str, epoch: u64, now: Instant) -> DepCheck {
            let read = crate::sql_text::read_spellings(sql);
            let non_cte_empty = read.spellings.iter().all(|sp| read.is_local_cte(sp));
            if non_cte_empty && !read.unresolvable {
                return DepCheck::NamesOnly;
            }
            if self.unsupported.is_unsupported(scope, epoch, now) {
                return match self.unsupported_mode {
                    DependencyResolutionUnsupported::Names => {
                        if read.unresolvable {
                            DepCheck::Bypass(Ineligible::UnresolvableDependencies)
                        } else {
                            DepCheck::NamesOnly
                        }
                    }
                    DependencyResolutionUnsupported::Bypass
                    | DependencyResolutionUnsupported::Refuse => {
                        DepCheck::Bypass(Ineligible::UnsupportedDependencies)
                    }
                };
            }
            if read.unresolvable {
                return DepCheck::Bypass(Ineligible::UnresolvableDependencies);
            }
            let mut known = Vec::new();
            let mut pending = Vec::new();
            let mut opaque_or_overflow = false;
            {
                let mut map = self.entries.lock();
                for spelling in &read.spellings {
                    if read.is_local_cte(spelling) {
                        continue;
                    }
                    let key = (*scope, Box::from(spelling.as_str()));
                    match map.get(&key) {
                        Some(entry) if entry.fresh(epoch, now, self.ttl) => {
                            known.extend(entry.resolution.deps.iter().cloned());
                            opaque_or_overflow |=
                                entry.resolution.opaque || entry.resolution.overflow;
                        }
                        _ => {
                            pending.push(spelling.clone());
                        }
                    }
                }
            }
            if opaque_or_overflow {
                return DepCheck::Bypass(Ineligible::UnresolvableDependencies);
            }
            known.sort_unstable();
            known.dedup();
            if pending.is_empty() {
                DepCheck::Fresh { known }
            } else {
                DepCheck::NeedsResolve {
                    known,
                    pending,
                    ctes: read.ctes,
                }
            }
        }
    }

    /// Per-request domain-separated cache key inputs beyond the SQL text.
    #[derive(Debug, Clone, Copy, Default)]
    pub struct GatewayKey<'a> {
        /// Verified request principal (from `RequestIdentity.user` / `[auth]` / token), if any.
        pub principal: Option<&'a str>,
        /// Resolved tenant (`tenant_header` / `tenant_binding`), if any.
        pub tenant: Option<&'a str>,
        /// Bound query parameters, in order.
        pub params: &'a [ParamValue],
        /// Gateway-specific response shape discriminator (e.g. `array_mode`, GraphQL schema generation).
        pub shape: &'a [u8],
    }

    /// One gateway's handle to the daemon's [`QueryCache`].
    #[derive(Clone)]
    pub struct GatewayResultCache {
        gateway: GatewayKind,
        cache: Arc<QueryCache>,
        rules: CacheRules,
        context: CacheContext,
        identity: [u8; 32],
        ttl_secs: Option<u64>,
        ttl_hint: Option<Arc<str>>,
        dep_cache: Option<Arc<GatewayDepCache>>,
    }

    /// Lookup result from [`GatewayResultCache`].
    pub enum GatewayLookup {
        /// Cached JSON payload (and, in unit tests, the primary LSN observed
        /// when the entry was produced, `0` when unknown).
        Hit {
            data: Bytes,
            #[cfg(test)]
            lsn: u64,
        },
        /// Cache miss: execute on the backend, call [`GatewayResultCache::resolve_miss_dependencies`]
        /// before running the statement, and pass this ticket to [`GatewayResultCache::store_at_lsn`].
        Miss(Box<StoreTicket>),
        /// Bypassed without consulting or populating the cache.
        Bypass,
    }

    #[derive(Debug)]
    struct PendingDeps {
        known: Vec<String>,
        pending: Vec<String>,
        ctes: Vec<String>,
        epoch: u64,
    }

    /// Miss preparation ticket carrying the pre-fetch C-02 generation snapshot.
    pub struct StoreTicket {
        context: CacheContext,
        prep: QueryPrep,
        pending_deps: Option<PendingDeps>,
        abort_store: bool,
    }

    impl GatewayResultCache {
        /// Create `gateway`'s view of `cache` under `rules` for backend `(host, port, user, database)`.
        pub fn new(
            gateway: GatewayKind,
            cache: Arc<QueryCache>,
            rules: CacheRules,
            backend: (&str, u16, &str, Option<&str>),
        ) -> Self {
            use sha2::{Digest, Sha256};
            let (host, port, user, database) = backend;
            let mut hasher = Sha256::new();
            hasher.update(b"heliosdb-proxy-gateway-cache-v2");
            field(&mut hasher, gateway.as_str().as_bytes());
            field(&mut hasher, host.as_bytes());
            hasher.update(port.to_be_bytes());
            field(&mut hasher, user.as_bytes());
            field(&mut hasher, database.unwrap_or("").as_bytes());
            Self {
                gateway,
                cache,
                rules,
                context: CacheContext {
                    database: database.unwrap_or_default().to_string(),
                    user: Some(user.to_string()),
                    branch: None,
                    connection_id: None,
                },
                identity: hasher.finalize().into(),
                ttl_secs: None,
                ttl_hint: None,
                dep_cache: None,
            }
        }

        /// Cap cached entry lifetime to `ttl` (shorter `[cache]` / table TTLs still apply).
        #[cfg(feature = "graphql-gateway")]
        pub fn with_max_ttl(mut self, ttl: Duration) -> Self {
            let secs = ttl.as_secs().max(1);
            self.ttl_secs = Some(secs);
            self.ttl_hint = Some(Arc::from(format!("/*helios:cache_ttl={secs}*/")));
            self
        }

        /// Attach `PX-F05` catalog dependency resolution (`views`, `RLS`, `partitions`).
        pub fn with_dependency_resolver(mut self, resolver: Option<Arc<GatewayDepCache>>) -> Self {
            self.dep_cache = resolver;
            self
        }

        /// Domain-separated 32-byte SHA-256 namespace for `key`.
        pub fn namespace(&self, key: &GatewayKey<'_>) -> [u8; 32] {
            use sha2::{Digest, Sha256};
            let mut hasher = Sha256::new();
            hasher.update(self.identity);
            for part in [key.principal, key.tenant] {
                match part {
                    Some(value) => {
                        hasher.update([1]);
                        field(&mut hasher, value.as_bytes());
                    }
                    None => hasher.update([0]),
                }
            }
            field(&mut hasher, key.shape);
            hasher.update((key.params.len() as u64).to_be_bytes());
            for param in key.params {
                match param {
                    ParamValue::Null => hasher.update([0]),
                    ParamValue::Bool(value) => hasher.update([1, u8::from(*value)]),
                    ParamValue::Int(value) => {
                        hasher.update([2]);
                        hasher.update(value.to_be_bytes());
                    }
                    ParamValue::Float(value) => {
                        hasher.update([3]);
                        hasher.update(value.to_bits().to_be_bytes());
                    }
                    ParamValue::Text(value) => {
                        hasher.update([4]);
                        field(&mut hasher, value.as_bytes());
                    }
                    ParamValue::Lsn(value) => {
                        hasher.update([5]);
                        field(&mut hasher, value.as_bytes());
                    }
                }
            }
            hasher.finalize().into()
        }

        /// Look up `sql` under `key`, recording `hit`, `miss`, or `bypass`.
        #[cfg(any(test, feature = "graphql-gateway"))]
        pub async fn lookup(&self, sql: &str, key: &GatewayKey<'_>) -> GatewayLookup {
            self.lookup_hinted(sql, key, self.ttl_secs, self.ttl_hint.as_deref(), None)
                .await
        }

        /// Look up `sql` under `key`, serving a cached entry only when its
        /// observed LSN is at least `min_lsn` (when `Some`); otherwise treat
        /// the stale entry as a miss and refresh.
        pub async fn lookup_with_min_lsn(
            &self,
            sql: &str,
            key: &GatewayKey<'_>,
            min_lsn: Option<u64>,
        ) -> GatewayLookup {
            self.lookup_hinted(sql, key, self.ttl_secs, self.ttl_hint.as_deref(), min_lsn)
                .await
        }

        /// Look up `sql` under `key` with an explicit per-call `ttl` cap.
        #[cfg(feature = "graphql-gateway")]
        pub async fn lookup_capped(
            &self,
            sql: &str,
            key: &GatewayKey<'_>,
            ttl: Duration,
        ) -> GatewayLookup {
            self.lookup_capped_with_min_lsn(sql, key, ttl, None).await
        }

        /// Look up `sql` under `key` with an explicit per-call `ttl` cap and
        /// optional causal `min_lsn` floor.
        #[cfg(feature = "graphql-gateway")]
        pub async fn lookup_capped_with_min_lsn(
            &self,
            sql: &str,
            key: &GatewayKey<'_>,
            ttl: Duration,
            min_lsn: Option<u64>,
        ) -> GatewayLookup {
            let secs = ttl.as_secs().max(1);
            let secs = self.ttl_secs.map_or(secs, |cap| cap.min(secs));
            let hint = format!("/*helios:cache_ttl={secs}*/");
            self.lookup_hinted(sql, key, Some(secs), Some(&hint), min_lsn)
                .await
        }

        async fn lookup_hinted(
            &self,
            sql: &str,
            key: &GatewayKey<'_>,
            ttl_secs: Option<u64>,
            hint: Option<&str>,
            min_lsn: Option<u64>,
        ) -> GatewayLookup {
            if let Err(_why) = self.rules.verdict(sql) {
                record(self.gateway, CacheOutcome::Bypass);
                return GatewayLookup::Bypass;
            }

            let epoch = self.cache.generations().global_generation();
            let now = Instant::now();
            let mut known_deps: Vec<String> = Vec::new();
            let mut pending_deps: Option<PendingDeps> = None;

            if let Some(dep_cache) = &self.dep_cache {
                match dep_cache.inspect(&self.identity, sql, epoch, now) {
                    DepCheck::NamesOnly => {}
                    DepCheck::Bypass(_why) => {
                        record(self.gateway, CacheOutcome::Bypass);
                        return GatewayLookup::Bypass;
                    }
                    DepCheck::Fresh { known } => {
                        known_deps = known;
                    }
                    DepCheck::NeedsResolve {
                        known,
                        pending,
                        ctes,
                    } => {
                        pending_deps = Some(PendingDeps {
                            known,
                            pending,
                            ctes,
                            epoch,
                        });
                    }
                }
            }

            let namespace = self.namespace(key);
            let refresh_hint: Option<String> = if pending_deps.is_some() {
                Some(match ttl_secs {
                    Some(secs) => format!("/*helios:cache_ttl={secs},cache_refresh*/"),
                    None => "/*helios:cache_refresh*/".to_string(),
                })
            } else {
                None
            };
            let effective_hint = refresh_hint.as_deref().or(hint);

            let (lookup, mut prep) = self
                .cache
                .get_scoped(sql, effective_hint, &self.context, &namespace)
                .await;

            if pending_deps.is_none() {
                if let CacheLookup::Hit { result, .. } = lookup {
                    let covers_all = known_deps.iter().all(|d| result.tables.contains(d));
                    if covers_all {
                        if let Some((entry_lsn, data)) = decode_entry_payload(result.data) {
                            if min_lsn.is_none_or(|req| entry_lsn >= req) {
                                record(self.gateway, CacheOutcome::Hit);
                                return GatewayLookup::Hit {
                                    data,
                                    #[cfg(test)]
                                    lsn: entry_lsn,
                                };
                            }
                        }
                    }
                    // Existing entry predates resolved dependencies or was produced
                    // below the caller's requested min_lsn; force a miss prep to refresh.
                    let force_hint = match ttl_secs {
                        Some(secs) => format!("/*helios:cache_ttl={secs},cache_refresh*/"),
                        None => "/*helios:cache_refresh*/".to_string(),
                    };
                    let (_, fresh_prep) = self
                        .cache
                        .get_scoped(sql, Some(&force_hint), &self.context, &namespace)
                        .await;
                    prep = fresh_prep;
                }
            }

            if !prep.storable() {
                record(self.gateway, CacheOutcome::Bypass);
                return GatewayLookup::Bypass;
            }

            if pending_deps.is_none()
                && !known_deps.is_empty()
                && !self.cache.add_resolved_dependencies(&mut prep, &known_deps)
            {
                record(self.gateway, CacheOutcome::Bypass);
                return GatewayLookup::Bypass;
            }

            record(self.gateway, CacheOutcome::Miss);
            GatewayLookup::Miss(Box::new(StoreTicket {
                context: self.context.clone(),
                prep,
                pending_deps,
                abort_store: false,
            }))
        }

        /// Resolve any uncached view/RLS/partition dependencies on `client`
        /// BEFORE running the read query so `ticket` snapshots the C-02 write
        /// generations of every underlying base relation.
        pub async fn resolve_miss_dependencies(
            &self,
            client: &mut BackendClient,
            ticket: &mut StoreTicket,
        ) {
            let Some(pending) = ticket.pending_deps.take() else {
                return;
            };
            let Some(dep_cache) = &self.dep_cache else {
                return;
            };
            match resolve_relation_dependencies_with(
                client,
                &pending.pending,
                &pending.ctes,
                dep_cache.max_deps,
            )
            .await
            {
                Ok(resolutions) => {
                    let now = Instant::now();
                    dep_cache.unsupported.clear_key(&self.identity);
                    let mut all_deps = pending.known;
                    let mut bad = false;
                    {
                        let mut map = dep_cache.entries.lock();
                        for (spelling, resolution) in pending.pending.into_iter().zip(resolutions) {
                            bad |= resolution.opaque || resolution.overflow;
                            all_deps.extend(resolution.deps.iter().cloned());
                            map.put(
                                (self.identity, Box::from(spelling.as_str())),
                                DepEntry {
                                    resolution,
                                    epoch: pending.epoch,
                                    at: now,
                                },
                            );
                        }
                    }
                    if bad {
                        ticket.abort_store = true;
                        return;
                    }
                    all_deps.sort_unstable();
                    all_deps.dedup();
                    if !self
                        .cache
                        .add_resolved_dependencies(&mut ticket.prep, &all_deps)
                    {
                        ticket.abort_store = true;
                    }
                }
                Err(CatalogError::Unsupported(u)) => {
                    let now = Instant::now();
                    if dep_cache.unsupported.record(
                        self.identity,
                        pending.epoch,
                        now,
                        u.to_string(),
                    ) {
                        tracing::warn!(
                            gateway = self.gateway.as_str(),
                            reason = %u,
                            "gateway result cache catalog dependency resolution is unsupported on this backend"
                        );
                    }
                    if dep_cache.unsupported_mode != DependencyResolutionUnsupported::Names {
                        ticket.abort_store = true;
                    }
                }
                Err(_) => {
                    ticket.abort_store = true;
                }
            }
        }

        /// Store the fetched JSON payload `data` (`rows` rows) for `sql` using `ticket`.
        ///
        /// Equivalent to [`Self::store_at_lsn`] with `lsn = 0` (unknown primary LSN).
        #[cfg(any(test, feature = "graphql-gateway"))]
        pub async fn store(&self, sql: &str, ticket: Box<StoreTicket>, data: Bytes, rows: usize) {
            self.store_at_lsn(sql, ticket, data, rows, 0).await;
        }

        /// Store the fetched JSON payload `data` (`rows` rows) for `sql` using
        /// `ticket`, stamped with the primary LSN `lsn` observed before the
        /// query executed (`0` when unknown).
        pub async fn store_at_lsn(
            &self,
            sql: &str,
            ticket: Box<StoreTicket>,
            data: Bytes,
            rows: usize,
            lsn: u64,
        ) {
            let ticket = *ticket;
            if ticket.abort_store || ticket.pending_deps.is_some() {
                ticket.prep.end_flight();
                return;
            }
            self.cache
                .put_prepared(
                    sql,
                    &ticket.context,
                    &ticket.prep,
                    encode_entry_payload(lsn, data),
                    rows,
                    Duration::ZERO,
                )
                .await;
        }

        /// Note that the backend reported a HeliosDB `server_version`.
        pub fn note_heliosdb_backend(&self) {
            self.cache.note_heliosdb_backend();
        }
    }

    const LSN_PREFIX_LEN: usize = std::mem::size_of::<u64>();

    pub(super) fn encode_entry_payload(lsn: u64, data: Bytes) -> Bytes {
        let mut buf = bytes::BytesMut::with_capacity(LSN_PREFIX_LEN + data.len());
        buf.extend_from_slice(&lsn.to_be_bytes());
        buf.extend_from_slice(&data);
        buf.freeze()
    }

    pub(super) fn decode_entry_payload(raw: Bytes) -> Option<(u64, Bytes)> {
        if raw.len() < LSN_PREFIX_LEN {
            return None;
        }
        let lsn = u64::from_be_bytes(raw[..LSN_PREFIX_LEN].try_into().ok()?);
        Some((lsn, raw.slice(LSN_PREFIX_LEN..)))
    }

    fn field(hasher: &mut sha2::Sha256, bytes: &[u8]) {
        use sha2::Digest;
        hasher.update((bytes.len() as u64).to_be_bytes());
        hasher.update(bytes);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn outcomes_are_counted_per_gateway_and_exported() {
        let before = outcomes_total(GatewayKind::Graphql, CacheOutcome::Bypass);
        record(GatewayKind::Graphql, CacheOutcome::Bypass);
        assert!(outcomes_total(GatewayKind::Graphql, CacheOutcome::Bypass) > before);
        let mut out = String::new();
        write_prometheus(&mut out);
        for gateway in ["http", "mcp", "graphql"] {
            for outcome in ["hit", "miss", "bypass"] {
                assert!(
                    out.contains(&format!(
                        "heliosdb_proxy_gateway_cache_requests_total{{gateway=\"{gateway}\",outcome=\"{outcome}\"}} "
                    )),
                    "{gateway}/{outcome}: {out}"
                );
            }
        }
        let json = stats_json();
        assert!(json["graphql"]["bypass"].as_u64().unwrap() > before);
        assert!(json["http"]["hit"].is_u64());
    }

    #[cfg(feature = "query-cache")]
    #[test]
    fn shared_predicate_refuses_unsafe_sql_and_admits_trusted_reads() {
        use std::sync::Arc;
        let rules = CacheRules::new(
            Arc::new(crate::sql_text::VolatileScan::new(["my_clock"])),
            Some(Arc::new(crate::sql_text::TableExclusions::new(["secrets"]))),
            true,
        );
        assert_eq!(rules.verdict("SELECT id FROM orders WHERE id = 1"), Ok(()));
        assert_eq!(
            rules.verdict("SELECT id FROM orders WHERE \"id\" IN ($1, $2) AND (id = 1 OR id = 2)"),
            Ok(())
        );
        assert_eq!(rules.verdict("SELECT \"Id\" FROM orders"), Ok(()));
        for (sql, why) in [
            ("SELECT * FROM secrets", Ineligible::Excluded),
            ("SELECT relname FROM pg_class", Ineligible::SystemCatalog),
            (
                "SELECT * FROM orders /* as of now */",
                Ineligible::TimeTravel,
            ),
            ("UPDATE orders SET x = 1", Ineligible::NotPlainRead),
            ("SELECT * FROM orders; SELECT 1", Ineligible::NotPlainRead),
            ("SELECT now(), id FROM orders", Ineligible::Volatile),
            ("SELECT my_clock()", Ineligible::Volatile),
            ("SELECT lower(name) FROM orders", Ineligible::Calls),
            ("SELECT \"in\"(1) FROM orders", Ineligible::Calls),
            ("SELECT \"id\" FROM \"Orders\"", Ineligible::QuotedRelation),
            ("SELECT o.id FROM app.\"kv\" o", Ineligible::QuotedRelation),
        ] {
            assert_eq!(rules.verdict(sql), Err(why), "{sql}");
        }
        let strict = CacheRules::new(
            Arc::new(crate::sql_text::VolatileScan::new(
                std::iter::empty::<&str>(),
            )),
            None,
            false,
        );
        assert_eq!(strict.verdict("SELECT 1"), Ok(()));
        assert_eq!(
            strict.verdict("SELECT id FROM orders"),
            Err(Ineligible::Untrusted)
        );
    }

    #[cfg(feature = "query-cache")]
    #[tokio::test]
    async fn view_dependency_resolution_invalidates_gateway_cache_on_base_table_write() {
        use crate::backend::{BackendClient, BackendConfig, TlsMode};
        use crate::cache::{CacheConfig, QueryCache};
        use crate::catalog::RESOLVER_TAG;
        use crate::config::DependencyResolutionUnsupported;
        use crate::gateway_fake_pg::{FakePg, FakeResponse};
        use std::sync::Arc;
        use std::time::Duration;

        let fake = FakePg::spawn_scripted(|sql, _params| {
            if sql.starts_with(RESOLVER_TAG) {
                FakeResponse::Rows {
                    columns: vec![
                        ("ord", 20),
                        ("spelling", 25),
                        ("root", 26),
                        ("relkind", 18),
                        ("relrowsecurity", 16),
                        ("deps", 1009),
                        ("opaque", 1009),
                    ],
                    rows: vec![vec![
                        Some("1".into()),
                        Some("orders_v".into()),
                        Some("20001".into()),
                        Some("v".into()),
                        Some("f".into()),
                        Some("{public.orders,orders}".into()),
                        Some("{}".into()),
                    ]],
                    tag: "SELECT 1",
                }
            } else {
                FakeResponse::Rows {
                    columns: vec![("id", 23)],
                    rows: vec![vec![Some("42".into())]],
                    tag: "SELECT 1",
                }
            }
        })
        .await;

        let qc = Arc::new(QueryCache::new(CacheConfig::default()));
        let rules = CacheRules::new(
            Arc::new(crate::sql_text::VolatileScan::new(
                std::iter::empty::<&str>(),
            )),
            None,
            true,
        );
        let dep_cache = Arc::new(GatewayDepCache::new(
            Duration::from_secs(300),
            256,
            64,
            DependencyResolutionUnsupported::Bypass,
        ));
        let gw_cache = GatewayResultCache::new(
            GatewayKind::Http,
            qc.clone(),
            rules,
            ("127.0.0.1", fake.port(), "postgres", Some("app")),
        )
        .with_dependency_resolver(Some(dep_cache));

        let key = GatewayKey {
            principal: Some("alice"),
            tenant: Some("t1"),
            params: &[],
            shape: b"object",
        };
        let view_sql = "SELECT id FROM orders_v WHERE id = 42";

        // 1. Cold miss: resolves `orders_v -> orders` and stores result.
        let mut ticket = match gw_cache.lookup(view_sql, &key).await {
            GatewayLookup::Miss(t) => t,
            other => panic!(
                "expected Miss, got {}",
                matches!(other, GatewayLookup::Hit { .. })
            ),
        };
        let mut client = BackendClient::connect(&BackendConfig {
            host: "127.0.0.1".into(),
            port: fake.port(),
            user: "postgres".into(),
            password: None,
            database: Some("app".into()),
            application_name: None,
            tls_mode: TlsMode::Disable,
            connect_timeout: Duration::from_secs(5),
            query_timeout: Duration::from_secs(5),
            tls_config: crate::backend::tls::default_client_config(),
        })
        .await
        .unwrap();
        gw_cache
            .resolve_miss_dependencies(&mut client, &mut ticket)
            .await;
        gw_cache
            .store(
                view_sql,
                ticket,
                bytes::Bytes::from_static(b"{\"rows\":[42]}"),
                1,
            )
            .await;

        // 2. Subsequent lookup with same principal/tenant is a Hit (zero backend calls!).
        assert!(matches!(
            gw_cache.lookup(view_sql, &key).await,
            GatewayLookup::Hit { .. }
        ));

        // 3. Different principal is isolated (Miss, not Hit!).
        let bob_key = GatewayKey {
            principal: Some("bob"),
            ..key
        };
        assert!(matches!(
            gw_cache.lookup(view_sql, &bob_key).await,
            GatewayLookup::Miss(_)
        ));

        // 4. Write to underlying base table `orders` invalidates cached `orders_v` read!
        qc.generations()
            .note_write("UPDATE orders SET total = 99 WHERE id = 42");
        assert!(
            matches!(
                gw_cache.lookup(view_sql, &key).await,
                GatewayLookup::Miss(_)
            ),
            "write to base table `orders` must invalidate cached view `orders_v`"
        );
    }

    #[cfg(feature = "query-cache")]
    #[tokio::test]
    async fn lsn_stamped_entries_hit_at_or_below_lsn_and_refresh_above() {
        use crate::cache::{CacheConfig, QueryCache};
        use std::sync::Arc;

        // Framing round-trip and malformed-payload rejection.
        let framed = rules::encode_entry_payload(
            0x1234_5678_9abc_def0,
            bytes::Bytes::from_static(b"{\"ok\":true}"),
        );
        assert_eq!(framed.len(), 8 + 11);
        assert_eq!(
            rules::decode_entry_payload(framed),
            Some((
                0x1234_5678_9abc_def0,
                bytes::Bytes::from_static(b"{\"ok\":true}")
            ))
        );
        assert_eq!(
            rules::decode_entry_payload(bytes::Bytes::from_static(b"short")),
            None
        );

        let qc = Arc::new(QueryCache::new(CacheConfig::default()));
        let rules = CacheRules::new(
            Arc::new(crate::sql_text::VolatileScan::new(
                std::iter::empty::<&str>(),
            )),
            None,
            true,
        );
        let http_cache = GatewayResultCache::new(
            GatewayKind::Http,
            qc.clone(),
            rules.clone(),
            ("127.0.0.1", 5432, "postgres", Some("app")),
        );
        let key = GatewayKey {
            principal: Some("alice"),
            tenant: Some("acme"),
            params: &[],
            shape: b"object",
        };
        let sql = "SELECT id FROM items WHERE id = 1";

        // 1. Cold miss -> store at LSN 0x1000.
        let ticket = match http_cache.lookup_with_min_lsn(sql, &key, None).await {
            GatewayLookup::Miss(t) => t,
            _ => panic!("expected cold miss"),
        };
        http_cache
            .store_at_lsn(
                sql,
                ticket,
                bytes::Bytes::from_static(b"{\"v\":1}"),
                1,
                0x1000,
            )
            .await;

        // 2. Lookup with None, min_lsn < 0x1000, and min_lsn == 0x1000 all HIT
        //    and return the unprefixed JSON payload.
        for req_lsn in [None, Some(0), Some(0x0fff), Some(0x1000)] {
            match http_cache.lookup_with_min_lsn(sql, &key, req_lsn).await {
                GatewayLookup::Hit { data, lsn, .. } => {
                    assert_eq!(lsn, 0x1000, "req_lsn={req_lsn:?}");
                    assert_eq!(&data[..], b"{\"v\":1}", "req_lsn={req_lsn:?}");
                }
                _ => panic!("expected hit for req_lsn={req_lsn:?}"),
            }
        }

        // 3. Lookup with min_lsn > 0x1000 MISSES and yields a storable refresh ticket.
        let refresh_ticket = match http_cache
            .lookup_with_min_lsn(sql, &key, Some(0x2000))
            .await
        {
            GatewayLookup::Miss(t) => t,
            _ => panic!("expected miss when entry_lsn (0x1000) < min_lsn (0x2000)"),
        };
        http_cache
            .store_at_lsn(
                sql,
                refresh_ticket,
                bytes::Bytes::from_static(b"{\"v\":2}"),
                1,
                0x2000,
            )
            .await;

        // 4. Lookup with min_lsn == 0x2000 now HITS with the refreshed payload.
        match http_cache
            .lookup_with_min_lsn(sql, &key, Some(0x2000))
            .await
        {
            GatewayLookup::Hit { data, lsn, .. } => {
                assert_eq!(lsn, 0x2000);
                assert_eq!(&data[..], b"{\"v\":2}");
            }
            _ => panic!("expected hit after refresh to 0x2000"),
        }

        // 5. Transparent GraphQL `store` (LSN = 0) + `lookup` round-trips payload
        //    cleanly and refuses `min_lsn > 0` (fail-closed when entry LSN is unknown).
        let gql_cache = GatewayResultCache::new(
            GatewayKind::Graphql,
            qc,
            rules,
            ("127.0.0.1", 5432, "postgres", Some("app")),
        );
        let gql_ticket = match gql_cache.lookup(sql, &key).await {
            GatewayLookup::Miss(t) => t,
            _ => panic!("expected graphql cold miss"),
        };
        gql_cache
            .store(
                sql,
                gql_ticket,
                bytes::Bytes::from_static(b"[{\"id\":1}]"),
                1,
            )
            .await;
        match gql_cache.lookup(sql, &key).await {
            GatewayLookup::Hit { data, lsn, .. } => {
                assert_eq!(lsn, 0);
                assert_eq!(&data[..], b"[{\"id\":1}]");
            }
            _ => panic!("expected graphql hit"),
        }
        assert!(
            matches!(
                gql_cache.lookup_with_min_lsn(sql, &key, Some(1)).await,
                GatewayLookup::Miss(_)
            ),
            "unknown-LSN (0) entry must not satisfy a positive min_lsn"
        );
    }
}
