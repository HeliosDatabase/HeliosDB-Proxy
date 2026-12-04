//! Sharding intelligence (`PX-W09` `S5`):
//! - Lock-free 16,384-slot hit histograms & shard skew calculation (Gini + max/median ratio)
//! - Count-Min hot-key sketch & candidate shard-key / colocation recommender
//! - Dry-run what-if simulator against candidate `[sharding]` topologies

use crate::config::ShardingConfig;
use dashmap::DashMap;
use serde::Serialize;
use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicU64, Ordering};

use super::extractor::{RoutePlan, RouteReason, RoutingPlanCache};
use super::hash::{xxh64, HDB_SLOT_COUNT};
use super::map::ShardMapSnapshot;

const CMS_ROWS: usize = 4;
const CMS_COLS: usize = 512;

/// Traffic-driven shard advisor, skew analyzer, and dry-run what-if evaluator.
pub struct ShardAdvisor {
    slot_hits: Box<[AtomicU64; HDB_SLOT_COUNT as usize]>,
    reason_counts: DashMap<String, AtomicU64>,
    shard_requests: DashMap<String, AtomicU64>,
    tenant_requests: DashMap<String, AtomicU64>,
    /// Candidate `(table, col)` -> `(would_be_single_shard, total_seen)`
    candidate_cols: DashMap<(String, String), (AtomicU64, AtomicU64)>,
    /// Co-occurring table pairs in JOINs / transactions -> count
    cooccurrence: DashMap<(String, String), AtomicU64>,
    /// Count-Min sketch for hot-key frequency without unbounded memory.
    cms: [[AtomicU64; CMS_COLS]; CMS_ROWS],
    /// Top recent hot keys observed `(table, key_desc) -> count` (capped cleanly).
    hot_keys: DashMap<(String, String), AtomicU64>,
    total_queries: AtomicU64,
    fanout_queries: AtomicU64,
    refused_queries: AtomicU64,
}

impl Default for ShardAdvisor {
    fn default() -> Self {
        Self::new()
    }
}

impl ShardAdvisor {
    pub fn new() -> Self {
        let slots_vec: Vec<AtomicU64> = (0..HDB_SLOT_COUNT as usize)
            .map(|_| AtomicU64::new(0))
            .collect();
        let slot_hits: Box<[AtomicU64; HDB_SLOT_COUNT as usize]> = slots_vec
            .into_boxed_slice()
            .try_into()
            .expect("exact 16384 length");
        let cms: [[AtomicU64; CMS_COLS]; CMS_ROWS] =
            std::array::from_fn(|_| std::array::from_fn(|_| AtomicU64::new(0)));
        Self {
            slot_hits,
            reason_counts: DashMap::new(),
            shard_requests: DashMap::new(),
            tenant_requests: DashMap::new(),
            candidate_cols: DashMap::new(),
            cooccurrence: DashMap::new(),
            cms,
            hot_keys: DashMap::new(),
            total_queries: AtomicU64::new(0),
            fanout_queries: AtomicU64::new(0),
            refused_queries: AtomicU64::new(0),
        }
    }

    pub fn total_queries(&self) -> u64 {
        self.total_queries.load(Ordering::Relaxed)
    }

    pub fn fanout_queries(&self) -> u64 {
        self.fanout_queries.load(Ordering::Relaxed)
    }

    pub fn refused_queries(&self) -> u64 {
        self.refused_queries.load(Ordering::Relaxed)
    }

    /// Record one routing decision onto lock-free counters & Count-Min sketch.
    pub fn record(&self, plan: &RoutePlan, tenant: Option<&str>) {
        self.total_queries.fetch_add(1, Ordering::Relaxed);
        self.reason_counts
            .entry(plan.reason().as_str().to_string())
            .or_insert_with(|| AtomicU64::new(0))
            .fetch_add(1, Ordering::Relaxed);

        if let Some(t) = tenant {
            if !t.is_empty() {
                self.tenant_requests
                    .entry(t.to_string())
                    .or_insert_with(|| AtomicU64::new(0))
                    .fetch_add(1, Ordering::Relaxed);
            }
        }

        match plan {
            RoutePlan::SingleShard {
                shard_id,
                slot,
                table,
                ..
            } => {
                self.shard_requests
                    .entry(shard_id.clone())
                    .or_insert_with(|| AtomicU64::new(0))
                    .fetch_add(1, Ordering::Relaxed);
                if let Some(s) = slot {
                    if let Some(cell) = self.slot_hits.get(*s as usize) {
                        cell.fetch_add(1, Ordering::Relaxed);
                    }
                    let tbl = table.as_deref().unwrap_or("_");
                    let key_desc = format!("slot:{s}");
                    self.record_cms(tbl, &key_desc);
                }
            }
            RoutePlan::ScatterRead { .. }
            | RoutePlan::BroadcastWrite { .. }
            | RoutePlan::DdlFanOut { .. }
            | RoutePlan::MultiRowInsertSplit { .. }
            | RoutePlan::CopySplit { .. } => {
                self.fanout_queries.fetch_add(1, Ordering::Relaxed);
            }
            RoutePlan::Refuse { .. } => {
                self.refused_queries.fetch_add(1, Ordering::Relaxed);
            }
            RoutePlan::Passthrough => {}
        }
    }

    /// Feed SQL predicate / join evidence for candidate key & colocation recommendations.
    pub fn observe_sql_shape(
        &self,
        table: &str,
        pred_cols: &[String],
        joined_tables: &[String],
        is_single_shard: bool,
    ) {
        for c in pred_cols {
            let entry = self
                .candidate_cols
                .entry((table.to_string(), c.clone()))
                .or_insert_with(|| (AtomicU64::new(0), AtomicU64::new(0)));
            if is_single_shard {
                entry.0.fetch_add(1, Ordering::Relaxed);
            }
            entry.1.fetch_add(1, Ordering::Relaxed);
        }
        if joined_tables.len() >= 2 {
            let mut sorted = joined_tables.to_vec();
            sorted.sort();
            sorted.dedup();
            for i in 0..sorted.len() {
                for j in (i + 1)..sorted.len() {
                    self.cooccurrence
                        .entry((sorted[i].clone(), sorted[j].clone()))
                        .or_insert_with(|| AtomicU64::new(0))
                        .fetch_add(1, Ordering::Relaxed);
                }
            }
        }
    }

    fn record_cms(&self, table: &str, key_desc: &str) {
        let composite = format!("{table}:{key_desc}");
        let mut min_est = u64::MAX;
        for (row_idx, row) in self.cms.iter().enumerate() {
            let h = xxh64(row_idx as u64 + 1, composite.as_bytes());
            let bucket = (h as usize) % CMS_COLS;
            let v = row[bucket].fetch_add(1, Ordering::Relaxed) + 1;
            min_est = min_est.min(v);
        }
        if min_est >= 4 && self.hot_keys.len() < 1024 {
            self.hot_keys
                .entry((table.to_string(), key_desc.to_string()))
                .or_insert_with(|| AtomicU64::new(0))
                .store(min_est, Ordering::Relaxed);
        }
    }

    /// Compute skew & hot-slot report (`GET /api/sharding/skew`).
    pub fn skew_report(&self, snap: &ShardMapSnapshot) -> SkewReport {
        let mut per_shard_counts: Vec<ShardSkewEntry> = snap
            .shards
            .iter()
            .map(|s| {
                let reqs = self
                    .shard_requests
                    .get(&s.id)
                    .map(|v| v.load(Ordering::Relaxed))
                    .unwrap_or(0);
                let slot_count: usize = s
                    .slot_ranges
                    .iter()
                    .map(|&(a, b)| (b as usize).saturating_sub(a as usize) + 1)
                    .sum();
                ShardSkewEntry {
                    shard_id: s.id.clone(),
                    requests: reqs,
                    slot_count,
                }
            })
            .collect();

        per_shard_counts.sort_by_key(|b| std::cmp::Reverse(b.requests));
        let vals: Vec<f64> = per_shard_counts.iter().map(|e| e.requests as f64).collect();
        let max_v = vals.iter().copied().fold(0.0f64, f64::max);
        let median_v = median_f64(&vals);
        let max_to_median_ratio = if median_v > 0.0 {
            max_v / median_v
        } else {
            1.0
        };
        let gini = gini_coefficient(&vals);

        let mut top_slots: Vec<(u16, u64)> = self
            .slot_hits
            .iter()
            .enumerate()
            .filter_map(|(slot, cnt)| {
                let c = cnt.load(Ordering::Relaxed);
                (c > 0).then_some((slot as u16, c))
            })
            .collect();
        top_slots.sort_by_key(|b| std::cmp::Reverse(b.1));
        top_slots.truncate(16);

        let mut hot_tenants: Vec<(String, u64)> = self
            .tenant_requests
            .iter()
            .map(|e| (e.key().clone(), e.value().load(Ordering::Relaxed)))
            .collect();
        hot_tenants.sort_by_key(|b| std::cmp::Reverse(b.1));
        hot_tenants.truncate(16);

        SkewReport {
            total_queries: self.total_queries(),
            fanout_queries: self.fanout_queries(),
            refused_queries: self.refused_queries(),
            gini_coefficient: gini,
            max_to_median_ratio,
            per_shard: per_shard_counts,
            top_slots,
            hot_tenants,
        }
    }

    /// Generate candidate shard keys & colocation group recommendations (`GET /api/sharding/advisor`).
    pub fn advisor_report(&self) -> AdvisorReport {
        let mut candidates: Vec<CandidateKeyRecommendation> = self
            .candidate_cols
            .iter()
            .map(|e| {
                let (table, column) = e.key().clone();
                let single = e.value().0.load(Ordering::Relaxed);
                let total = e.value().1.load(Ordering::Relaxed).max(1);
                CandidateKeyRecommendation {
                    table,
                    column,
                    single_shard_hits: single,
                    total_hits: total,
                    single_shard_ratio: (single as f64) / (total as f64),
                }
            })
            .collect();
        candidates.sort_by(|a, b| {
            b.single_shard_hits
                .cmp(&a.single_shard_hits)
                .then_with(|| b.single_shard_ratio.total_cmp(&a.single_shard_ratio))
        });

        let mut colocations: Vec<ColocationRecommendation> = self
            .cooccurrence
            .iter()
            .map(|e| ColocationRecommendation {
                table_a: e.key().0.clone(),
                table_b: e.key().1.clone(),
                co_occurrences: e.value().load(Ordering::Relaxed),
            })
            .collect();
        colocations.sort_by_key(|b| std::cmp::Reverse(b.co_occurrences));

        let mut hot: Vec<(String, String, u64)> = self
            .hot_keys
            .iter()
            .map(|e| {
                (
                    e.key().0.clone(),
                    e.key().1.clone(),
                    e.value().load(Ordering::Relaxed),
                )
            })
            .collect();
        hot.sort_by_key(|b| std::cmp::Reverse(b.2));
        hot.truncate(16);

        let reason_breakdown: BTreeMap<String, u64> = self
            .reason_counts
            .iter()
            .map(|e| (e.key().clone(), e.value().load(Ordering::Relaxed)))
            .collect();

        AdvisorReport {
            total_queries: self.total_queries(),
            fanout_queries: self.fanout_queries(),
            refused_queries: self.refused_queries(),
            candidate_keys: candidates,
            colocation_recommendations: colocations,
            hot_keys: hot,
            reason_breakdown,
        }
    }

    /// Run an offline zero-write dry-run simulation of `queries` against `candidate_cfg` (`POST /api/sharding/what_if`).
    pub fn what_if(&self, candidate_cfg: &ShardingConfig, queries: &[String]) -> WhatIfReport {
        let snap = ShardMapSnapshot::from_config(candidate_cfg);
        let cache = RoutingPlanCache::new();
        let mut single_shard = 0u64;
        let mut scatter_fanout = 0u64;
        let mut refused = 0u64;
        let mut passthrough = 0u64;
        let mut per_shard: HashMap<String, u64> = HashMap::new();
        let mut reasons: BTreeMap<String, u64> = BTreeMap::new();

        for q in queries {
            let plan = cache.plan(q, &[], &snap, None, None);
            *reasons
                .entry(plan.reason().as_str().to_string())
                .or_insert(0) += 1;
            match plan {
                RoutePlan::SingleShard { shard_id, .. } => {
                    single_shard += 1;
                    *per_shard.entry(shard_id).or_insert(0) += 1;
                }
                RoutePlan::ScatterRead { shard_indices, .. }
                | RoutePlan::BroadcastWrite { shard_indices, .. }
                | RoutePlan::DdlFanOut { shard_indices, .. } => {
                    scatter_fanout += 1;
                    for idx in shard_indices {
                        if let Some(s) = snap.shards.get(idx) {
                            *per_shard.entry(s.id.clone()).or_insert(0) += 1;
                        }
                    }
                }
                RoutePlan::MultiRowInsertSplit { per_shard_rows, .. } => {
                    scatter_fanout += 1;
                    for &idx in per_shard_rows.keys() {
                        if let Some(s) = snap.shards.get(idx) {
                            *per_shard.entry(s.id.clone()).or_insert(0) += 1;
                        }
                    }
                }
                RoutePlan::CopySplit { .. } => {
                    scatter_fanout += 1;
                }
                RoutePlan::Refuse { .. } => refused += 1,
                RoutePlan::Passthrough => passthrough += 1,
            }
        }

        let total = queries.len() as u64;
        let single_shard_pct = if total > 0 {
            (single_shard as f64) * 100.0 / (total as f64)
        } else {
            0.0
        };

        // Ensure RouteReason stays referenced cleanly.
        let _ = RouteReason::KeyFoundSql;

        WhatIfReport {
            total_queries: total,
            single_shard,
            scatter_fanout,
            refused,
            passthrough,
            single_shard_pct,
            per_shard,
            reasons,
        }
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct ShardSkewEntry {
    pub shard_id: String,
    pub requests: u64,
    pub slot_count: usize,
}

#[derive(Debug, Clone, Serialize)]
pub struct SkewReport {
    pub total_queries: u64,
    pub fanout_queries: u64,
    pub refused_queries: u64,
    pub gini_coefficient: f64,
    pub max_to_median_ratio: f64,
    pub per_shard: Vec<ShardSkewEntry>,
    pub top_slots: Vec<(u16, u64)>,
    pub hot_tenants: Vec<(String, u64)>,
}

#[derive(Debug, Clone, Serialize)]
pub struct CandidateKeyRecommendation {
    pub table: String,
    pub column: String,
    pub single_shard_hits: u64,
    pub total_hits: u64,
    pub single_shard_ratio: f64,
}

#[derive(Debug, Clone, Serialize)]
pub struct ColocationRecommendation {
    pub table_a: String,
    pub table_b: String,
    pub co_occurrences: u64,
}

#[derive(Debug, Clone, Serialize)]
pub struct AdvisorReport {
    pub total_queries: u64,
    pub fanout_queries: u64,
    pub refused_queries: u64,
    pub candidate_keys: Vec<CandidateKeyRecommendation>,
    pub colocation_recommendations: Vec<ColocationRecommendation>,
    pub hot_keys: Vec<(String, String, u64)>,
    pub reason_breakdown: BTreeMap<String, u64>,
}

#[derive(Debug, Clone, Serialize)]
pub struct WhatIfReport {
    pub total_queries: u64,
    pub single_shard: u64,
    pub scatter_fanout: u64,
    pub refused: u64,
    pub passthrough: u64,
    pub single_shard_pct: f64,
    pub per_shard: HashMap<String, u64>,
    pub reasons: BTreeMap<String, u64>,
}

fn median_f64(vals: &[f64]) -> f64 {
    if vals.is_empty() {
        return 0.0;
    }
    let mut s = vals.to_vec();
    s.sort_by(f64::total_cmp);
    let mid = s.len() / 2;
    if s.len() % 2 == 1 {
        s[mid]
    } else {
        (s[mid - 1] + s[mid]) * 0.5
    }
}

fn gini_coefficient(vals: &[f64]) -> f64 {
    let n = vals.len();
    if n == 0 {
        return 0.0;
    }
    let sum: f64 = vals.iter().sum();
    if sum <= 0.0 {
        return 0.0;
    }
    let mut sorted = vals.to_vec();
    sorted.sort_by(f64::total_cmp);
    let mut weighted = 0.0;
    for (i, &x) in sorted.iter().enumerate() {
        weighted += ((i + 1) as f64) * x;
    }
    (2.0 * weighted) / ((n as f64) * sum) - ((n + 1) as f64) / (n as f64)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{
        KeyFamily, ShardGroupConfig, ShardKeyColumn, ShardedTableConfig, TableShardClass,
    };

    #[test]
    fn advisor_tracks_skew_recommendations_and_what_if_replay() {
        let mut cfg = ShardingConfig {
            enabled: true,
            ..Default::default()
        };
        cfg.shards = vec![
            ShardGroupConfig {
                id: "s0".into(),
                primary: "127.0.0.1:5431".into(),
                slot_ranges: vec![(0, 8191)],
                ..Default::default()
            },
            ShardGroupConfig {
                id: "s1".into(),
                primary: "127.0.0.1:5432".into(),
                slot_ranges: vec![(8192, 16383)],
                ..Default::default()
            },
        ];
        cfg.tables = vec![ShardedTableConfig {
            name: "orders".into(),
            class: TableShardClass::Sharded,
            key_columns: vec![ShardKeyColumn {
                name: "customer_id".into(),
                family: KeyFamily::Integer,
            }],
            ..Default::default()
        }];
        let advisor = ShardAdvisor::new();
        advisor.observe_sql_shape(
            "orders",
            &["customer_id".into()],
            &["orders".into(), "order_items".into()],
            true,
        );

        let queries = vec![
            "SELECT * FROM orders WHERE customer_id = 42".into(),
            "SELECT * FROM orders".into(),
            "UPDATE orders SET total = 1".into(),
        ];
        let wif = advisor.what_if(&cfg, &queries);
        assert_eq!(wif.total_queries, 3);
        assert_eq!(wif.single_shard, 1);
        assert_eq!(wif.scatter_fanout, 1);
        assert_eq!(wif.refused, 1);

        let snap = ShardMapSnapshot::from_config(&cfg);
        let plan = RoutingPlanCache::new().plan(&queries[0], &[], &snap, None, None);
        for _ in 0..5 {
            advisor.record(&plan, Some("acme"));
        }
        let skew = advisor.skew_report(&snap);
        assert!(skew.gini_coefficient > 0.0);
        assert!(!skew.top_slots.is_empty());

        let adv = advisor.advisor_report();
        assert_eq!(adv.candidate_keys[0].column, "customer_id");
        assert_eq!(adv.colocation_recommendations[0].co_occurrences, 1);
    }
}
