//! Catalog dependency resolution for the query cache and `[edge]` cache
//! (`[cache] dependency_resolution = "catalog"`, `PX-F05`).
//!
//! Uses [`crate::catalog::ResolverQuery`] and [`crate::catalog::ResolverParser`]
//! to discover base relations behind views, RLS policies, and partition trees,
//! caching per-scope resolutions in a 64-way sharded [`DependencyMap`] stamped
//! with the global DDL/wildcard epoch and deduplicating unsupported-backend
//! warnings via [`crate::catalog::UnsupportedTracker`].

use super::*;
use crate::catalog::{Resolution, ResolverQuery, ResolverReply, UnsupportedTracker};
use crate::config::DependencyResolutionUnsupported;
use parking_lot::Mutex;
use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash, Hasher};
use std::num::NonZeroUsize;
use std::sync::atomic::AtomicU64;
use std::time::Instant;

/// Number of independent LRU mutex stripes when `max_entries >= STRIPE_COUNT`.
const STRIPE_COUNT: usize = 64;

#[derive(Debug, Clone)]
struct MapEntry {
    resolution: Resolution,
    epoch: u64,
    at: Instant,
}

impl MapEntry {
    fn fresh(&self, epoch: u64, now: Instant, ttl: Duration) -> bool {
        self.epoch == epoch && now.saturating_duration_since(self.at) < ttl
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct MapKey {
    scope: [u8; 32],
    spelling: Box<str>,
}

/// Lookup classification for one read query's relation spellings.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ReadOutcome {
    /// No catalog resolution required (table-free pure query, or unsupported
    /// scope configured with `dependency_resolution_unsupported = "names"`).
    Names,
    /// Query references an unresolvable identifier or calls an unallowlisted
    /// outer function: only cacheable when `/*helios:cache_tables=...*/` declares
    /// explicit table dependencies.
    Unresolvable,
    /// Scope's backend lacks catalog support and `"bypass"` is configured.
    Unsupported,
    /// Scope's backend lacks catalog support and `"refuse"` is configured:
    /// refuse the relation read with SQLSTATE `0A000`.
    RefuseUnsupported,
    /// Planned resolution state from `DependencyMap`.
    Planned(ReadPlan),
}

/// Known and pending relation dependencies at lookup time.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ReadPlan {
    /// Sorted, deduplicated dependency keys currently known (or guessed from a
    /// stale entry while re-validating).
    pub(crate) known: Vec<String>,
    /// Non-CTE spellings requiring a catalog `ResolverQuery` round-trip.
    pub(crate) pending: Vec<String>,
    /// True when any resolved dependency or outer function call is opaque.
    pub(crate) opaque: bool,
    /// True when any relation's dependency count exceeded `max_dependency_tables`.
    pub(crate) overflow: bool,
}

/// Outcome of recording a `ResolverReply` in [`DependencyMap`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct Recorded {
    pub(crate) deps: Vec<String>,
    pub(crate) opaque: bool,
    pub(crate) overflow: bool,
    /// True when a relation re-resolved in the **same** epoch gained new
    /// dependencies or became opaque/overflowing (DDL outside the proxy).
    pub(crate) changed: bool,
}

/// Sharded per-(scope, spelling) cache of catalog dependency resolutions.
pub(crate) struct DependencyMap {
    ttl: Duration,
    max_deps: usize,
    unsupported: DependencyResolutionUnsupported,
    unsupported_scopes: UnsupportedTracker<[u8; 32]>,
    stripes: Box<[Mutex<lru::LruCache<MapKey, MapEntry>>]>,
}

impl std::fmt::Debug for DependencyMap {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DependencyMap")
            .field("ttl", &self.ttl)
            .field("max_deps", &self.max_deps)
            .field("unsupported", &self.unsupported)
            .field("stripes", &self.stripes.len())
            .finish()
    }
}

impl DependencyMap {
    /// Construct a sharded `DependencyMap`.
    pub(crate) fn new(
        ttl: Duration,
        max_entries: usize,
        max_deps: usize,
        unsupported: DependencyResolutionUnsupported,
    ) -> Self {
        let total = max_entries.max(1);
        let stripe_count = if total >= STRIPE_COUNT {
            STRIPE_COUNT
        } else {
            1
        };
        let base = total / stripe_count;
        let rem = total % stripe_count;
        let stripes: Vec<Mutex<lru::LruCache<MapKey, MapEntry>>> = (0..stripe_count)
            .map(|idx| {
                let cap = base + usize::from(idx < rem);
                Mutex::new(lru::LruCache::new(
                    NonZeroUsize::new(cap).unwrap_or(NonZeroUsize::MIN),
                ))
            })
            .collect();
        Self {
            ttl,
            max_deps,
            unsupported,
            unsupported_scopes: UnsupportedTracker::new(ttl, total.clamp(64, 4096)),
            stripes: stripes.into_boxed_slice(),
        }
    }

    pub(crate) fn max_deps(&self) -> usize {
        self.max_deps
    }

    pub(crate) fn unsupported_mode(&self) -> DependencyResolutionUnsupported {
        self.unsupported
    }

    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.stripes.iter().map(|s| s.lock().len()).sum()
    }

    fn stripe_for(&self, key: &MapKey) -> &Mutex<lru::LruCache<MapKey, MapEntry>> {
        if self.stripes.len() == 1 {
            return &self.stripes[0];
        }
        let mut hasher = DefaultHasher::new();
        key.hash(&mut hasher);
        let idx = (hasher.finish() as usize) % self.stripes.len();
        &self.stripes[idx]
    }

    /// Plan dependency lookup for `spellings` in `scope` at `(epoch, now)`.
    /// `outer_impure` indicates the query invokes a function outside the pure
    /// immutable built-in allowlist + `tr_read_functions`.
    pub(crate) fn plan(
        &self,
        scope: &[u8; 32],
        spellings: &crate::sql_text::ReadSpellings,
        outer_impure: bool,
        epoch: u64,
        now: Instant,
    ) -> ReadOutcome {
        let non_cte_empty = spellings
            .spellings
            .iter()
            .all(|sp| spellings.is_local_cte(sp));
        if non_cte_empty && !spellings.unresolvable {
            if outer_impure {
                DEPENDENCY_METRICS.opaque.fetch_add(1, Ordering::Relaxed);
                return ReadOutcome::Unresolvable;
            }
            return ReadOutcome::Names;
        }

        if self.unsupported_scopes.is_unsupported(scope, epoch, now) {
            DEPENDENCY_METRICS
                .unsupported_reads
                .fetch_add(1, Ordering::Relaxed);
            return match self.unsupported {
                DependencyResolutionUnsupported::Bypass => ReadOutcome::Unsupported,
                DependencyResolutionUnsupported::Names => {
                    if outer_impure {
                        DEPENDENCY_METRICS.opaque.fetch_add(1, Ordering::Relaxed);
                        ReadOutcome::Unresolvable
                    } else {
                        ReadOutcome::Names
                    }
                }
                DependencyResolutionUnsupported::Refuse => ReadOutcome::RefuseUnsupported,
            };
        }

        if spellings.unresolvable {
            DEPENDENCY_METRICS
                .unresolvable
                .fetch_add(1, Ordering::Relaxed);
            return ReadOutcome::Unresolvable;
        }

        let mut plan = ReadPlan {
            known: Vec::new(),
            pending: Vec::new(),
            opaque: outer_impure,
            overflow: false,
        };

        for spelling in &spellings.spellings {
            if spellings.is_local_cte(spelling) {
                continue;
            }
            let key = MapKey {
                scope: *scope,
                spelling: Box::from(spelling.as_str()),
            };
            let mut stripe = self.stripe_for(&key).lock();
            match stripe.get(&key) {
                Some(entry) => {
                    plan.known.extend(entry.resolution.deps.iter().cloned());
                    if entry.fresh(epoch, now, self.ttl) {
                        DEPENDENCY_METRICS.map_hits.fetch_add(1, Ordering::Relaxed);
                        plan.opaque |= entry.resolution.opaque;
                        plan.overflow |= entry.resolution.overflow;
                    } else {
                        DEPENDENCY_METRICS
                            .map_misses
                            .fetch_add(1, Ordering::Relaxed);
                        plan.pending.push(spelling.clone());
                    }
                }
                None => {
                    DEPENDENCY_METRICS
                        .map_misses
                        .fetch_add(1, Ordering::Relaxed);
                    plan.pending.push(spelling.clone());
                }
            }
        }

        plan.known.sort_unstable();
        plan.known.dedup();
        if plan.opaque {
            DEPENDENCY_METRICS.opaque.fetch_add(1, Ordering::Relaxed);
        }
        if plan.overflow {
            DEPENDENCY_METRICS.overflow.fetch_add(1, Ordering::Relaxed);
        }
        ReadOutcome::Planned(plan)
    }

    /// Record a `ResolverReply` for `query` in `scope`.
    ///
    /// Returns:
    /// - `Some(Ok(Recorded))` on a valid catalog resolution,
    /// - `Some(Err(first_warn))` when the backend is unsupported (`first_warn`
    ///   is `true` only on the first unsupported detection for `scope`),
    /// - `None` on a transient per-query error.
    pub(crate) fn record(
        &self,
        scope: &[u8; 32],
        query: &ResolverQuery,
        reply: &ResolverReply,
        epoch: u64,
        now: Instant,
    ) -> Option<std::result::Result<Recorded, bool>> {
        match reply {
            ResolverReply::Resolved(resolutions) => {
                self.unsupported_scopes.clear_key(scope);
                let mut recorded = Recorded::default();
                let mut evicted = 0u64;
                for (spelling, resolution) in query.spellings().iter().zip(resolutions) {
                    recorded.deps.extend(resolution.deps.iter().cloned());
                    recorded.opaque |= resolution.opaque;
                    recorded.overflow |= resolution.overflow;
                    if query.is_local_cte(spelling) {
                        continue;
                    }
                    let key = MapKey {
                        scope: *scope,
                        spelling: Box::from(spelling.as_str()),
                    };
                    let mut stripe = self.stripe_for(&key).lock();
                    if let Some(previous) = stripe.peek(&key) {
                        recorded.changed |=
                            previous.epoch == epoch && !resolution.within(&previous.resolution);
                    }
                    evicted += push_entry(
                        &mut stripe,
                        key,
                        MapEntry {
                            resolution: resolution.clone(),
                            epoch,
                            at: now,
                        },
                    );
                }
                if evicted > 0 {
                    DEPENDENCY_METRICS
                        .evictions
                        .fetch_add(evicted, Ordering::Relaxed);
                }
                recorded.deps.sort_unstable();
                recorded.deps.dedup();
                Some(Ok(recorded))
            }
            ResolverReply::Unsupported(why) => {
                let first_warn = self
                    .unsupported_scopes
                    .record(*scope, epoch, now, why.clone());
                Some(Err(first_warn))
            }
            ResolverReply::Failed(_) => None,
        }
    }
}

fn push_entry(entries: &mut lru::LruCache<MapKey, MapEntry>, key: MapKey, entry: MapEntry) -> u64 {
    match entries.push(key, entry) {
        Some((old, _)) => u64::from(!entries.contains(&old)),
        None => 0,
    }
}

/// Process-wide dependency-resolution counters exposed on `/metrics`,
/// `/metrics/prometheus`, and `GET /api/stats`.
pub(crate) struct DependencyMetrics {
    pub(crate) resolutions: AtomicU64,
    pub(crate) unsupported: AtomicU64,
    pub(crate) failed: AtomicU64,
    pub(crate) map_hits: AtomicU64,
    pub(crate) map_misses: AtomicU64,
    pub(crate) fills_dropped: AtomicU64,
    pub(crate) opaque: AtomicU64,
    pub(crate) unresolvable: AtomicU64,
    pub(crate) unsupported_reads: AtomicU64,
    pub(crate) overflow: AtomicU64,
    pub(crate) changes: AtomicU64,
    pub(crate) evictions: AtomicU64,
}

pub(crate) static DEPENDENCY_METRICS: DependencyMetrics = DependencyMetrics {
    resolutions: AtomicU64::new(0),
    unsupported: AtomicU64::new(0),
    failed: AtomicU64::new(0),
    map_hits: AtomicU64::new(0),
    map_misses: AtomicU64::new(0),
    fills_dropped: AtomicU64::new(0),
    opaque: AtomicU64::new(0),
    unresolvable: AtomicU64::new(0),
    unsupported_reads: AtomicU64::new(0),
    overflow: AtomicU64::new(0),
    changes: AtomicU64::new(0),
    evictions: AtomicU64::new(0),
};

#[derive(Debug, Clone, Copy, Default)]
pub struct DependencyMetricsSnapshot {
    pub resolutions: u64,
    pub unsupported: u64,
    pub failed: u64,
    pub map_hits: u64,
    pub map_misses: u64,
    pub fills_dropped: u64,
    pub opaque: u64,
    pub unresolvable: u64,
    pub unsupported_reads: u64,
    pub overflow: u64,
    pub changes: u64,
    pub evictions: u64,
}

impl DependencyMetrics {
    pub(crate) fn snapshot(&self) -> DependencyMetricsSnapshot {
        let v = |c: &AtomicU64| c.load(Ordering::Relaxed);
        DependencyMetricsSnapshot {
            resolutions: v(&self.resolutions),
            unsupported: v(&self.unsupported),
            failed: v(&self.failed),
            map_hits: v(&self.map_hits),
            map_misses: v(&self.map_misses),
            fills_dropped: v(&self.fills_dropped),
            opaque: v(&self.opaque),
            unresolvable: v(&self.unresolvable),
            unsupported_reads: v(&self.unsupported_reads),
            overflow: v(&self.overflow),
            changes: v(&self.changes),
            evictions: v(&self.evictions),
        }
    }

    fn counters(&self) -> [(&'static str, &'static str, u64); 12] {
        let s = self.snapshot();
        [
            (
                "heliosdb_proxy_cache_dependency_resolutions_total",
                "Dependency resolver statements run (dependency_resolution = catalog)",
                s.resolutions,
            ),
            (
                "heliosdb_proxy_cache_dependency_unsupported_total",
                "Resolver replies that marked a backend scope unsupported for dependency_resolution_ttl_secs",
                s.unsupported,
            ),
            (
                "heliosdb_proxy_cache_dependency_failed_total",
                "Resolver errors about one run only: the read was not stored",
                s.failed,
            ),
            (
                "heliosdb_proxy_cache_dependency_map_hits_total",
                "Relation spellings a cache miss found resolved in the current epoch",
                s.map_hits,
            ),
            (
                "heliosdb_proxy_cache_dependency_map_misses_total",
                "Relation spellings a cache miss found unresolved, past the TTL or from an earlier epoch",
                s.map_misses,
            ),
            (
                "heliosdb_proxy_cache_dependency_fills_dropped_total",
                "Query cache fills not stored because their resolution, learnt at the store, added dependencies",
                s.fills_dropped,
            ),
            (
                "heliosdb_proxy_cache_dependency_opaque_total",
                "Reads whose relations or outer functions resolve to something writes cannot retire (not stored without cache_tables)",
                s.opaque,
            ),
            (
                "heliosdb_proxy_cache_dependency_unresolvable_total",
                "Reads naming a relation the resolver cannot be given (not stored without cache_tables)",
                s.unresolvable,
            ),
            (
                "heliosdb_proxy_cache_dependency_unsupported_reads_total",
                "Reads of a backend scope that cannot run the resolver (bypassed, named, or refused)",
                s.unsupported_reads,
            ),
            (
                "heliosdb_proxy_cache_dependency_overflow_total",
                "Reads depending on more relations than max_dependency_tables (not stored)",
                s.overflow,
            ),
            (
                "heliosdb_proxy_cache_dependency_changes_total",
                "Resolutions that changed without DDL through the proxy: every cached result was retired",
                s.changes,
            ),
            (
                "heliosdb_proxy_cache_dependency_evictions_total",
                "Resolutions dropped to stay within dependency_resolution_max_entries",
                s.evictions,
            ),
        ]
    }
}

/// Snapshot of process-wide dependency resolver counters.
pub fn dependency_metrics_snapshot() -> DependencyMetricsSnapshot {
    DEPENDENCY_METRICS.snapshot()
}

/// Append dependency-resolver Prometheus metrics to `output`.
pub(crate) fn write_dependency_prometheus(output: &mut String) {
    use std::fmt::Write as _;
    for (name, help, value) in DEPENDENCY_METRICS.counters() {
        let _ = writeln!(
            output,
            "# HELP {name} {help}\n# TYPE {name} counter\n{name} {value}"
        );
    }
}

/// Serialize dependency-resolver counters for `GET /metrics`.
pub(crate) fn dependency_stats_json() -> serde_json::Value {
    serde_json::Value::Object(
        DEPENDENCY_METRICS
            .counters()
            .iter()
            .map(|(name, _, value)| {
                let key = name
                    .trim_start_matches("heliosdb_proxy_cache_dependency_")
                    .trim_end_matches("_total");
                (key.to_string(), serde_json::Value::from(*value))
            })
            .collect(),
    )
}

/// Per-miss dependency resolution handle from lookup through post-miss store.
#[derive(Debug)]
pub(crate) struct DepsLookup {
    scope: [u8; 32],
    epoch: u64,
    outcome: ReadOutcome,
    query: Option<ResolverQuery>,
}

/// Post-miss store decision after settling any pending catalog resolution.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum DepsStore {
    Store { resolved: Vec<String>, opaque: bool },
    Refuse,
}

impl DepsLookup {
    pub(crate) fn resolver(&self) -> Option<&ResolverQuery> {
        self.query.as_ref()
    }

    pub(crate) fn is_refuse_unsupported(&self) -> bool {
        self.outcome == ReadOutcome::RefuseUnsupported
    }

    #[cfg(feature = "query-cache")]
    pub(crate) fn apply_query(
        &self,
        cache: &crate::cache::QueryCache,
        prep: &mut crate::cache::QueryPrep,
    ) -> bool {
        match &self.outcome {
            ReadOutcome::Names => true,
            ReadOutcome::Unsupported | ReadOutcome::RefuseUnsupported => false,
            ReadOutcome::Unresolvable => prep.declares_dependencies(),
            ReadOutcome::Planned(plan) => {
                !plan.overflow
                    && (!plan.opaque || prep.declares_dependencies())
                    && cache.add_resolved_dependencies(prep, &plan.known)
            }
        }
    }

    #[cfg(feature = "edge-proxy")]
    pub(crate) fn apply_edge(&self, tables: &mut Vec<String>) -> bool {
        match &self.outcome {
            ReadOutcome::Names => true,
            ReadOutcome::Unsupported
            | ReadOutcome::RefuseUnsupported
            | ReadOutcome::Unresolvable => false,
            ReadOutcome::Planned(plan) => {
                if plan.overflow || plan.opaque {
                    return false;
                }
                merge_tables(tables, &plan.known);
                true
            }
        }
    }
}

#[cfg(feature = "edge-proxy")]
pub(crate) fn merge_tables(tables: &mut Vec<String>, names: &[String]) {
    for name in names {
        if !tables.contains(name) {
            tables.push(name.clone());
        }
    }
}

impl DepsStore {
    #[cfg(feature = "query-cache")]
    pub(crate) fn query_may_store(
        &self,
        cache: &crate::cache::QueryCache,
        prep: &crate::cache::QueryPrep,
    ) -> bool {
        match self {
            DepsStore::Refuse => false,
            DepsStore::Store { resolved, opaque } => {
                if *opaque && !prep.declares_dependencies() {
                    return false;
                }
                if cache.prep_covers(prep, resolved) {
                    return true;
                }
                DEPENDENCY_METRICS
                    .fills_dropped
                    .fetch_add(1, Ordering::Relaxed);
                false
            }
        }
    }

    #[cfg(feature = "edge-proxy")]
    pub(crate) fn edge_may_store(&self, tables: &mut Vec<String>) -> bool {
        match self {
            DepsStore::Refuse | DepsStore::Store { opaque: true, .. } => false,
            DepsStore::Store { resolved, .. } => {
                merge_tables(tables, resolved);
                true
            }
        }
    }
}

/// Wire frame pair (`ErrorResponse` `0A000` + `ReadyForQuery('I')`) returned
/// when `dependency_resolution_unsupported = "refuse"` rejects a relation read.
pub(crate) fn unsupported_refuse_frames() -> Vec<u8> {
    let mut err_body = Vec::new();
    err_body.extend_from_slice(b"SERROR\0VERROR\0C0A000\0M");
    err_body.extend_from_slice(
        b"cache dependency resolution requires PostgreSQL system catalogs \
          (dependency_resolution_unsupported = refuse)\0\0",
    );
    let mut out = Vec::with_capacity(err_body.len() + 11);
    out.push(b'E');
    out.extend_from_slice(&((err_body.len() + 4) as u32).to_be_bytes());
    out.extend_from_slice(&err_body);
    out.extend_from_slice(b"Z\0\0\0\x05I");
    out
}

impl ProxyServer {
    /// Combined global epoch of whole-cache invalidations (`TableGenerations`
    /// global generation + `EdgeCache` wildcard invalidations).
    pub(super) fn cache_deps_epoch(state: &ServerState) -> u64 {
        let mut epoch = 0u64;
        #[cfg(feature = "query-cache")]
        {
            epoch = epoch.wrapping_add(
                state
                    .table_generations
                    .as_ref()
                    .map_or(0, |g| g.global_generation()),
            );
        }
        #[cfg(feature = "edge-proxy")]
        {
            epoch = epoch.wrapping_add(state.edge_cache.wildcard_invalidations());
        }
        epoch
    }

    /// Look up known/pending catalog dependencies for `sql` in `scope`.
    pub(super) fn cache_deps_lookup(
        state: &ServerState,
        sql: &str,
        scope: &[u8; 32],
    ) -> Option<DepsLookup> {
        let map = state.cache_deps.as_ref()?;
        let epoch = Self::cache_deps_epoch(state);
        let read = crate::sql_text::read_spellings(sql);
        let outer_impure =
            !crate::sql_text::outer_calls_allowlisted(sql, |f| state.tr_read_policy.allows_call(f));
        let outcome = map.plan(scope, &read, outer_impure, epoch, Instant::now());
        let query = match &outcome {
            ReadOutcome::Planned(plan) if !plan.pending.is_empty() => Some(
                ResolverQuery::with_ctes(plan.pending.clone(), read.ctes, map.max_deps()),
            ),
            _ => None,
        };
        Some(DepsLookup {
            scope: *scope,
            epoch,
            outcome,
            query,
        })
    }

    /// Pre-flight resolve any pending spellings on `backend` when
    /// `dependency_resolution_unsupported = "refuse"`, returning `true` when
    /// the backend lacks catalog support and the read MUST be refused with
    /// `0A000` before forwarding the business query.
    pub(super) async fn cache_deps_preflight_refuse(
        client: &mut ClientStream,
        backend: &mut BackendConn,
        session: &ClientSession,
        state: &ServerState,
        config: &ProxyConfig,
        node: &str,
        lookup: &mut Option<DepsLookup>,
    ) -> Result<bool> {
        let Some(current) = lookup.as_ref() else {
            return Ok(false);
        };
        if current.is_refuse_unsupported() {
            return Ok(true);
        }
        let Some(map) = state.cache_deps.as_ref() else {
            return Ok(false);
        };
        if map.unsupported_mode() != DependencyResolutionUnsupported::Refuse {
            return Ok(false);
        }
        let Some(query) = current.resolver().cloned() else {
            return Ok(false);
        };
        let (_, reply) =
            Self::cache_backend_exchange(client, backend, session, state, node, Some(&query))
                .await?;
        let store = Self::cache_deps_settle(state, config, current, reply).await;
        if map
            .unsupported_scopes
            .is_unsupported(&current.scope, current.epoch, Instant::now())
        {
            DEPENDENCY_METRICS
                .unsupported_reads
                .fetch_add(1, Ordering::Relaxed);
            return Ok(true);
        }
        // Refresh lookup from the newly populated DependencyMap so the first
        // fill on a supported PostgreSQL backend already has full dependencies!
        let _ = store;
        if let Some(prev) = lookup.take() {
            *lookup = Some(DepsLookup {
                scope: prev.scope,
                epoch: prev.epoch,
                outcome: match store {
                    DepsStore::Store { resolved, opaque } => ReadOutcome::Planned(ReadPlan {
                        known: {
                            let mut known = match prev.outcome {
                                ReadOutcome::Planned(p) => p.known,
                                _ => Vec::new(),
                            };
                            for r in resolved {
                                if !known.contains(&r) {
                                    known.push(r);
                                }
                            }
                            known.sort_unstable();
                            known.dedup();
                            known
                        },
                        pending: Vec::new(),
                        opaque,
                        overflow: false,
                    }),
                    DepsStore::Refuse => ReadOutcome::Unsupported,
                },
                query: None,
            });
        }
        Ok(false)
    }

    /// Settle a miss's pending catalog resolution after receiving `reply`.
    pub(super) async fn cache_deps_settle(
        state: &ServerState,
        config: &ProxyConfig,
        lookup: &DepsLookup,
        reply: Option<ResolverReply>,
    ) -> DepsStore {
        let plan = match &lookup.outcome {
            ReadOutcome::Names => {
                return DepsStore::Store {
                    resolved: Vec::new(),
                    opaque: false,
                }
            }
            ReadOutcome::Unresolvable => {
                return DepsStore::Store {
                    resolved: Vec::new(),
                    opaque: true,
                }
            }
            ReadOutcome::Unsupported | ReadOutcome::RefuseUnsupported => return DepsStore::Refuse,
            ReadOutcome::Planned(plan) => plan,
        };
        let Some(query) = lookup.query.as_ref() else {
            return DepsStore::Store {
                resolved: Vec::new(),
                opaque: plan.opaque,
            };
        };
        let Some(reply) = reply else {
            return DepsStore::Refuse;
        };
        let Some(map) = state.cache_deps.as_ref() else {
            return DepsStore::Refuse;
        };
        DEPENDENCY_METRICS
            .resolutions
            .fetch_add(1, Ordering::Relaxed);
        match map.record(&lookup.scope, query, &reply, lookup.epoch, Instant::now()) {
            Some(Ok(recorded)) => {
                if recorded.changed {
                    DEPENDENCY_METRICS.changes.fetch_add(1, Ordering::Relaxed);
                    tracing::warn!(
                        target: "helios::cache",
                        "a relation's dependencies changed without DDL through the proxy: \
                         every cached result is retired"
                    );
                    Self::cache_deps_retire_everything(state, config).await;
                    return DepsStore::Refuse;
                }
                if recorded.opaque {
                    DEPENDENCY_METRICS.opaque.fetch_add(1, Ordering::Relaxed);
                }
                if recorded.overflow || plan.overflow {
                    DEPENDENCY_METRICS.overflow.fetch_add(1, Ordering::Relaxed);
                    return DepsStore::Refuse;
                }
                DepsStore::Store {
                    resolved: recorded.deps,
                    opaque: recorded.opaque || plan.opaque,
                }
            }
            Some(Err(first_warn)) => {
                DEPENDENCY_METRICS
                    .unsupported
                    .fetch_add(1, Ordering::Relaxed);
                if first_warn {
                    if let ResolverReply::Unsupported(why) = &reply {
                        tracing::warn!(
                            target: "helios::cache",
                            why = %why,
                            mode = map.unsupported.as_str(),
                            ttl_secs = map.ttl.as_secs(),
                            "the backend cannot run the cache dependency resolver: this backend \
                             scope's reads of relations are {} until the resolution is retried",
                            match map.unsupported {
                                DependencyResolutionUnsupported::Bypass => "not cached",
                                DependencyResolutionUnsupported::Names => {
                                    "cached by the relations they name"
                                }
                                DependencyResolutionUnsupported::Refuse => "refused with 0A000",
                            }
                        );
                    }
                }
                match map.unsupported {
                    DependencyResolutionUnsupported::Bypass
                    | DependencyResolutionUnsupported::Refuse => DepsStore::Refuse,
                    DependencyResolutionUnsupported::Names => DepsStore::Store {
                        resolved: Vec::new(),
                        opaque: plan.opaque,
                    },
                }
            }
            None => {
                DEPENDENCY_METRICS.failed.fetch_add(1, Ordering::Relaxed);
                if let ResolverReply::Failed(code) = &reply {
                    tracing::debug!(
                        target: "helios::cache",
                        sqlstate = %code,
                        "cache dependency resolver failed: the read is not stored"
                    );
                }
                DepsStore::Refuse
            }
        }
    }

    async fn cache_deps_retire_everything(state: &ServerState, config: &ProxyConfig) {
        #[cfg(feature = "query-cache")]
        match (state.query_cache.as_ref(), state.table_generations.as_ref()) {
            (Some(cache), _) => cache.invalidate_all(),
            (None, Some(generations)) => generations.invalidate_all(),
            (None, None) => {}
        }
        #[cfg(feature = "edge-proxy")]
        if config.edge.enabled {
            Self::edge_invalidate_write(state, config, Vec::new()).await;
        }
        #[cfg(not(feature = "edge-proxy"))]
        let _ = config;
    }
}

/// Synthetic backend helpers for in-process server unit tests.
#[cfg(test)]
pub(crate) mod test_support {
    use crate::catalog::{RESOLVER_COLUMNS, RESOLVER_TAG};

    pub(crate) fn is_resolver(sql: &str) -> bool {
        sql.starts_with(RESOLVER_TAG)
    }

    pub(crate) fn spellings(sql: &str) -> Vec<String> {
        let list = &sql[sql.find("ARRAY[").expect("the spellings") + "ARRAY[".len()..];
        let mut out = Vec::new();
        let mut chars = list.chars().peekable();
        while chars.next() == Some('\'') {
            let mut spelling = String::new();
            loop {
                match chars.next().expect("a closed literal") {
                    '\'' if chars.peek() == Some(&'\'') => {
                        chars.next();
                        spelling.push('\'');
                    }
                    '\'' => break,
                    c => spelling.push(c),
                }
            }
            out.push(spelling);
            if chars.next() != Some(',') {
                break;
            }
        }
        out
    }

    fn frame(tag: u8, body: &[u8]) -> Vec<u8> {
        let mut out = vec![tag];
        out.extend_from_slice(&((body.len() + 4) as u32).to_be_bytes());
        out.extend_from_slice(body);
        out
    }

    fn array(items: &[String]) -> String {
        let quoted: Vec<String> = items
            .iter()
            .map(|i| format!("\"{}\"", i.replace('\\', "\\\\").replace('"', "\\\"")))
            .collect();
        format!("{{{}}}", quoted.join(","))
    }

    pub(crate) fn reply(
        sql: &str,
        status: u8,
        resolve: impl Fn(&str) -> Option<(Vec<String>, Vec<String>)>,
    ) -> Vec<u8> {
        let mut description = (RESOLVER_COLUMNS.len() as u16).to_be_bytes().to_vec();
        for (name, oid) in RESOLVER_COLUMNS {
            description.extend_from_slice(name.as_bytes());
            description.push(0);
            description.extend_from_slice(&0u32.to_be_bytes());
            description.extend_from_slice(&0u16.to_be_bytes());
            description.extend_from_slice(&oid.to_be_bytes());
            description.extend_from_slice(&(-1i16).to_be_bytes());
            description.extend_from_slice(&(-1i32).to_be_bytes());
            description.extend_from_slice(&0u16.to_be_bytes());
        }
        let mut out = frame(b'T', &description);
        let spellings = spellings(sql);
        for (n, spelling) in spellings.iter().enumerate() {
            let resolved = resolve(spelling);
            let ord = (n + 1).to_string();
            let deps = resolved.as_ref().map(|(deps, _)| array(deps));
            let opaque = resolved
                .as_ref()
                .filter(|(_, reasons)| !reasons.is_empty())
                .map(|(_, reasons)| array(reasons));
            let fields: [Option<&str>; 7] = [
                Some(ord.as_str()),
                Some(spelling.as_str()),
                resolved.as_ref().map(|_| "16385"),
                resolved.as_ref().map(|_| "r"),
                resolved.as_ref().map(|_| "f"),
                deps.as_deref(),
                opaque.as_deref(),
            ];
            let mut row = (fields.len() as u16).to_be_bytes().to_vec();
            for field in fields {
                match field {
                    Some(text) => {
                        row.extend_from_slice(&(text.len() as i32).to_be_bytes());
                        row.extend_from_slice(text.as_bytes());
                    }
                    None => row.extend_from_slice(&(-1i32).to_be_bytes()),
                }
            }
            out.extend(frame(b'D', &row));
        }
        out.extend(frame(
            b'C',
            format!("SELECT {}\0", spellings.len()).as_bytes(),
        ));
        out.extend(frame(b'Z', &[status]));
        out
    }

    pub(crate) fn relation(spelling: &str) -> String {
        let last = spelling.rsplit('.').next().unwrap_or(spelling);
        last.trim_matches('"').replace("\"\"", "\"")
    }

    #[cfg(feature = "multi-tenancy")]
    pub(crate) fn conventional(sql: &str, status: u8) -> Vec<u8> {
        reply(sql, status, |spelling| {
            let name = relation(spelling);
            Some(match name.strip_suffix("_v") {
                Some(base) => (vec![name.clone(), base.to_string()], Vec::new()),
                None if name.ends_with("_fn") => {
                    (vec![name.clone()], vec!["function f()".to_string()])
                }
                None => (vec![name], Vec::new()),
            })
        })
    }

    pub(crate) fn plain_tables(sql: &str, status: u8) -> Vec<u8> {
        reply(sql, status, |spelling| {
            Some((vec![relation(spelling)], Vec::new()))
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sql_text::ReadSpellings;

    fn spellings(list: &[&str]) -> ReadSpellings {
        ReadSpellings {
            spellings: list.iter().map(|s| (*s).to_string()).collect(),
            ctes: Vec::new(),
            unresolvable: false,
        }
    }

    fn names(list: &[&str]) -> Arc<[String]> {
        list.iter().map(|s| (*s).to_string()).collect()
    }

    fn resolved(deps: &[&str], opaque: bool) -> Resolution {
        Resolution {
            deps: names(deps),
            opaque,
            overflow: false,
        }
    }

    fn map(
        ttl_secs: u64,
        max_entries: usize,
        mode: DependencyResolutionUnsupported,
    ) -> DependencyMap {
        DependencyMap::new(Duration::from_secs(ttl_secs), max_entries, 64, mode)
    }

    #[test]
    fn sharded_map_scopes_epochs_ages_and_skips_local_ctes() {
        let m = map(60, 4096, DependencyResolutionUnsupported::Bypass);
        assert_eq!(m.stripes.len(), STRIPE_COUNT);
        let (a, b) = ([1u8; 32], [2u8; 32]);
        let t0 = Instant::now();
        let read = ReadSpellings {
            spellings: vec!["v".into(), "local_cte".into(), "t".into()],
            ctes: vec!["local_cte".into()],
            unresolvable: false,
        };
        let ReadOutcome::Planned(plan) = m.plan(&a, &read, false, 7, t0) else {
            panic!()
        };
        assert_eq!(plan.pending, ["v", "t"], "local CTE must not enter pending");
        let query = ResolverQuery::with_ctes(plan.pending.clone(), read.ctes.clone(), 64);
        let reply = ResolverReply::Resolved(vec![
            resolved(&["base", "v"], false),
            resolved(&["t"], false),
        ]);
        let recorded = m.record(&a, &query, &reply, 7, t0).unwrap().unwrap();
        assert_eq!(recorded.deps, ["base", "t", "v"]);
        assert!(!recorded.changed);

        let fresh = ReadOutcome::Planned(ReadPlan {
            known: vec!["base".into(), "t".into(), "v".into()],
            pending: vec![],
            opaque: false,
            overflow: false,
        });
        assert_eq!(
            m.plan(&a, &read, false, 7, t0 + Duration::from_secs(59)),
            fresh
        );
        let ReadOutcome::Planned(other) = m.plan(&b, &read, false, 7, t0) else {
            panic!()
        };
        assert_eq!(other.pending, ["v", "t"]);
    }

    #[test]
    fn unsupported_scope_handles_bypass_names_and_refuse_with_single_warn() {
        for (mode, expected) in [
            (
                DependencyResolutionUnsupported::Bypass,
                ReadOutcome::Unsupported,
            ),
            (DependencyResolutionUnsupported::Names, ReadOutcome::Names),
            (
                DependencyResolutionUnsupported::Refuse,
                ReadOutcome::RefuseUnsupported,
            ),
        ] {
            let m = map(30, 128, mode);
            let scope = [4u8; 32];
            let read = spellings(&["v"]);
            let query = ResolverQuery::new(vec!["v".into()], 64);
            let t0 = Instant::now();
            // First unsupported reply -> first_warn == true.
            assert_eq!(
                m.record(
                    &scope,
                    &query,
                    &ResolverReply::Unsupported("SQLSTATE 42P01".into()),
                    1,
                    t0
                ),
                Some(Err(true))
            );
            // Second unsupported reply (even after TTL) -> first_warn == false!
            assert_eq!(
                m.record(
                    &scope,
                    &query,
                    &ResolverReply::Unsupported("SQLSTATE 42P01".into()),
                    1,
                    t0 + Duration::from_secs(31)
                ),
                Some(Err(false))
            );
            assert_eq!(
                m.plan(&scope, &read, false, 1, t0 + Duration::from_secs(40)),
                expected
            );
        }
    }

    #[test]
    fn small_capacity_map_evicts_lru_deterministically() {
        let m = map(60, 2, DependencyResolutionUnsupported::Bypass);
        let scope = [5u8; 32];
        let t0 = Instant::now();
        for name in ["a", "b", "c"] {
            let query = ResolverQuery::new(vec![name.into()], 64);
            let reply = ResolverReply::Resolved(vec![resolved(&[name], false)]);
            m.record(&scope, &query, &reply, 1, t0).unwrap().unwrap();
        }
        assert_eq!(m.len(), 2);
        let ReadOutcome::Planned(plan) = m.plan(&scope, &spellings(&["a"]), false, 1, t0) else {
            panic!()
        };
        assert_eq!(plan.pending, ["a"]);
    }

    #[test]
    fn outer_impure_call_blocks_unhinted_tableless_and_relation_reads() {
        let m = map(60, 128, DependencyResolutionUnsupported::Bypass);
        let scope = [9u8; 32];
        let t0 = Instant::now();
        assert_eq!(
            m.plan(&scope, &spellings(&[]), true, 1, t0),
            ReadOutcome::Unresolvable
        );
        let ReadOutcome::Planned(plan) = m.plan(&scope, &spellings(&["users"]), true, 1, t0) else {
            panic!()
        };
        assert!(plan.opaque);
    }
}
