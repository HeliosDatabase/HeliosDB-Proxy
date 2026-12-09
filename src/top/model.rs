//! Telemetry domain model, rate deltas, alarm evaluation, sparklines, and DVR ring buffer.

use crate::admin::db_vitals::{ClusterDbVitals, DbVitalsResponse, NodeDbVitals};
use crate::admin::tune::TuneCurrentSnapshot;
use crate::top::canvas::HealthGrade;
use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::time::Instant;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum AlarmSeverity {
    Info,
    Warning,
    Critical,
}

#[derive(Debug, Clone)]
pub struct SpotlightAlarm {
    pub severity: AlarmSeverity,
    pub source: String,
    pub message: String,
}

#[derive(Debug, Clone, Default)]
pub struct ProxyNodeInfo {
    pub address: String,
    pub role: String,
    pub enabled: bool,
    pub healthy: bool,
    pub write_leader: bool,
    pub latency_ms: f64,
    pub failure_count: u32,
    pub lag_bytes: Option<u64>,
    pub primary_lsn: Option<String>,
    pub replay_lsn: Option<String>,
    pub circuit: Option<String>,
    pub override_kind: Option<String>,
    pub conns_in_use: Option<usize>,
    pub conns_limit: Option<usize>,
    pub last_error: Option<String>,
}

#[derive(Debug, Clone, Default)]
pub struct TenantSummaryInfo {
    pub tenant: String,
    pub sessions_active: usize,
    pub sessions_limit: usize,
    pub queries_active: usize,
    pub queries_limit: usize,
    pub replay_bytes: usize,
    pub replay_limit: usize,
    pub refusals_total: u64,
}

#[derive(Debug, Clone, Default)]
pub struct ShardSummary {
    pub id: String,
    pub primary: String,
    pub replicas: Vec<String>,
    pub slot_count: u32,
    pub writable: bool,
    pub is_nano: bool,
    pub authority_epoch: u64,
    pub queries: u64,
    pub share_pct: f64,
}

#[derive(Debug, Clone, Default)]
pub struct ShardingSummary {
    pub enabled: bool,
    pub backend_engine: String,
    pub two_phase_mode: String,
    pub map_version: u64,
    pub requests_total: u64,
    pub fanout_queries_total: u64,
    pub replica_reads_total: u64,
    pub scatter_qps: f64,
    pub in_doubt_2pc: usize,
    pub handover_ranges_active: usize,
    pub handover_holds_total: u64,
    pub gini_coefficient: f64,
    pub max_to_median_ratio: f64,
    pub shards: Vec<ShardSummary>,
}

#[derive(Debug, Clone, Default)]
pub struct FleetSummary {
    pub enabled: bool,
    pub node_id: String,
    pub config_sha256: String,
    pub draining: bool,
    pub peer_count: usize,
    pub quorum_size: usize,
}

#[derive(Debug, Clone, Default)]
pub struct TopQueryEntry {
    pub fingerprint: String,
    pub normalized: String,
    pub operation: String,
    pub calls: u64,
    pub total_ms: f64,
    pub avg_ms: f64,
    pub p50_ms: f64,
    pub p90_ms: f64,
    pub p99_ms: f64,
    pub rows: u64,
    pub errors: u64,
}

#[derive(Debug, Clone, Default)]
pub struct SlowQueryEntry {
    pub duration_ms: f64,
    pub query: String,
    pub user: String,
    pub database: String,
    pub node: String,
    pub rows: u64,
}

#[derive(Debug, Clone, Default)]
pub struct PatternAlertEntry {
    pub kind: String,
    pub severity: String,
    pub description: String,
    pub occurrences: u64,
}

#[derive(Debug, Clone, Default)]
pub struct HeatmapTableEntry {
    pub table: String,
    pub hits: u64,
    pub misses: u64,
    pub writes: u64,
    pub hit_ratio: f64,
}

#[derive(Debug, Clone, Default)]
pub struct AnomalyEventEntry {
    pub kind: String,
    pub severity: String,
    pub detail: String,
}

#[derive(Debug, Clone)]
pub struct TuneStateSummary {
    pub config_sha256: String,
    pub can_persist: bool,
    pub config_path: Option<String>,
    pub can_undo: bool,
    pub undo_depth: usize,
    pub current: TuneCurrentSnapshot,
}

#[derive(Debug, Clone, Default)]
pub struct ProxySample {
    pub endpoint: String,
    pub node_id: String,
    pub reachable: bool,
    pub error: Option<String>,
    pub proxy_version: String,
    pub uptime_secs: u64,
    pub config_sha256: String,
    pub draining: bool,
    pub tr_enabled: bool,
    pub tr_mode: String,
    pub load_balancer: String,
    pub write_leader: Option<String>,

    // Live derived rates (/sec)
    pub total_qps: f64,
    pub cache_hit_qps: f64,
    pub offload_read_qps: f64,
    pub primary_qps: f64,
    pub rate_limited_qps: f64,
    pub bytes_in_per_sec: f64,
    pub bytes_out_per_sec: f64,

    // Raw monotonic totals (for cluster deltas & DVR)
    pub queries_total: u64,
    pub cache_hits_total: u64,
    pub reads_offloaded_total: u64,
    pub rate_limited_total: u64,

    // Subsystems
    pub cache_enabled: bool,
    pub cache_hit_ratio: f64,
    pub cache_l1_bytes: u64,
    pub cache_l2_bytes: u64,
    pub cache_l3_bytes: u64,
    pub cache_evictions_total: u64,
    pub single_flight_collapsed_total: u64,

    pub http_enabled: bool,
    pub http_idle: usize,
    pub graphql_enabled: bool,
    pub graphql_idle: usize,
    pub mcp_enabled: bool,
    pub mcp_idle: usize,
    pub mcp_tool_cache_hits: u64,

    pub sessions_active: u64,
    pub sessions_open: u64,
    pub sessions_waiting: u64,

    pub pool_enabled: bool,
    pub pool_mode: String,
    pub pool_max_size: u32,
    pub pool_idle: usize,
    pub pool_reuses_total: u64,
    pub pool_parked_total: u64,

    pub rate_limit_enabled: bool,
    pub rate_limit_qps_cap: u32,
    pub rate_limit_waiting: u64,
    pub rate_limit_decisions: BTreeMap<String, u64>,

    pub circuit_enabled: bool,
    pub circuit_open_nodes: usize,
    pub circuit_half_open_nodes: usize,
    pub circuit_fast_fails_total: u64,

    pub switchover_state: String,
    pub switchover_reason: Option<String>,
    pub switchover_held_requests: usize,
    pub switchover_held_for_ms: Option<u64>,
    pub switchover_holds_total: u64,

    pub tr_failovers_total: u64,
    pub tr_replayed_total: u64,
    pub tr_replay_failures_total: u64,
    pub tr_journal_committed: u64,
    pub tr_journal_statements: u64,

    // SQL analytics & workload execution factors
    pub analytics_enabled: bool,
    pub sql_avg_ms: f64,
    pub sql_p50_ms: f64,
    pub sql_p90_ms: f64,
    pub sql_p99_ms: f64,
    pub sql_errors_total: u64,
    pub sql_slow_total: u64,
    pub select_calls_total: u64,
    pub dml_calls_total: u64,
    pub read_sql_pct: f64,
    pub node_sql_stats: HashMap<String, (u64, f64)>,

    // Cache efficacy & churn factors
    pub cache_misses_total: u64,
    pub cache_puts_total: u64,
    pub cache_skips_total: u64,
    pub cache_invalidations_total: u64,
    pub cache_compression_saved_bytes: u64,
    pub cache_not_cached_oversize: u64,
    pub cache_not_cached_excluded: u64,
    pub cache_miss_qps: f64,
    pub cache_inval_per_sec: f64,
    pub cache_skip_qps: f64,

    // Pool multiplexing & admission contention factors
    pub backend_conns_in_use: usize,
    pub backend_conns_limit: usize,
    pub backend_slot_waits_total: u64,
    pub backend_slot_refusals_total: u64,
    pub pool_acquire_timeouts_total: u64,
    pub pool_topped_up_total: u64,
    pub pool_reuse_ratio: f64,
    pub pool_reuse_per_sec: f64,
    pub sessions_rejected_total: u64,
    pub admission_waited_total: u64,
    pub admission_timeouts_total: u64,

    pub avg_node_latency_ms: f64,
    pub max_node_latency_ms: f64,

    pub nodes: Vec<ProxyNodeInfo>,
    pub tenants: Vec<TenantSummaryInfo>,
    pub sharding: Option<ShardingSummary>,
    pub fleet: Option<FleetSummary>,
    pub db_vitals: Option<DbVitalsResponse>,

    // Drilldown caches
    pub top_queries: Vec<TopQueryEntry>,
    pub slow_queries: Vec<SlowQueryEntry>,
    pub patterns: Vec<PatternAlertEntry>,
    pub cache_heatmap: Vec<HeatmapTableEntry>,
    pub cache_recommendations: Vec<String>,
    pub anomalies: Vec<AnomalyEventEntry>,
    pub tune_state: Option<TuneStateSummary>,
}

impl ProxySample {
    /// Whether this proxy currently has at least one healthy/writable write target.
    pub fn has_write_target(&self) -> bool {
        if self.write_leader.is_some() {
            return true;
        }
        if self.nodes.iter().any(|n| n.write_leader && n.healthy) {
            return true;
        }
        self.sharding
            .as_ref()
            .is_some_and(|s| s.enabled && s.shards.iter().any(|sh| sh.writable))
    }
}

/// Monotonic baseline across polls for one proxy endpoint.
#[derive(Debug, Clone)]
pub struct PrevProxyCounters {
    pub sampled_at: Instant,
    pub queries_total: u64,
    pub cache_hits_total: u64,
    pub cache_misses_total: u64,
    pub cache_invalidations_total: u64,
    pub cache_skips_total: u64,
    pub reads_offloaded_total: u64,
    pub rate_limited_total: u64,
    pub bytes_received_total: u64,
    pub bytes_sent_total: u64,
    pub fanout_queries_total: u64,
    pub sharding_requests_total: u64,
    pub pool_reuses_total: u64,
    pub analytics_queries_total: u64,
    pub analytics_time_us: u64,
    pub last_total_qps: f64,
    pub last_cache_hit_qps: f64,
    pub last_offload_qps: f64,
    pub last_primary_qps: f64,
    pub last_bytes_in_per_sec: f64,
    pub last_bytes_out_per_sec: f64,
}

#[derive(Debug, Clone)]
pub struct PerfFactor {
    pub name: &'static str,
    pub grade: HealthGrade,
    pub summary: String,
    pub ratio: f64,
}

#[derive(Debug, Clone)]
pub struct ScopeViewData {
    pub is_multi_fleet: bool,
    pub scope_label: String,
    pub total_qps: f64,
    pub cache_hit_qps: f64,
    pub offload_qps: f64,
    pub primary_qps: f64,
    pub rate_limited_qps: f64,
    pub bytes_in_per_sec: f64,
    pub bytes_out_per_sec: f64,
    pub sessions_open: u64,
    pub sessions_active: u64,
    pub sessions_waiting: u64,
    pub sessions_rejected_total: u64,
    pub backend_in_use: usize,
    pub backend_limit: usize,
    pub pool_idle: usize,
    pub pool_reuses_total: u64,
    pub pool_reuse_ratio: f64,
    pub pool_acquire_timeouts_total: u64,
    pub backend_slot_waits_total: u64,
    pub sql_avg_ms: f64,
    pub sql_p50_ms: f64,
    pub sql_p99_ms: f64,
    pub avg_rtt_ms: f64,
    pub slow_queries_total: u64,
    pub sql_errors_total: u64,
    pub read_sql_pct: f64,
    pub cache_enabled: bool,
    pub cache_hit_ratio: f64,
    pub cache_bytes: u64,
    pub cache_inval_per_sec: f64,
    pub cache_miss_qps: f64,
    pub cache_skip_qps: f64,
    pub max_wal_lag_bytes: u64,
    pub db_cluster: ClusterDbVitals,
    pub db_nodes: Vec<NodeDbVitals>,
    pub headline_grade: HealthGrade,
    pub headline: String,
    pub factors: Vec<PerfFactor>,
}

#[derive(Debug, Clone)]
pub struct ClusterFrame {
    pub captured_at: String,
    pub proxies: Vec<ProxySample>,
    pub direct_db_vitals: Vec<NodeDbVitals>,
    pub config_in_sync: bool,
    pub distinct_hashes: Vec<String>,

    // Cluster-wide or focused aggregates
    pub agg_qps: f64,
    pub agg_cache_hit_qps: f64,
    pub agg_offload_qps: f64,
    pub agg_primary_qps: f64,
    pub agg_rate_limited_qps: f64,
    pub agg_bytes_in_per_sec: f64,
    pub agg_bytes_out_per_sec: f64,
    pub agg_sessions_open: u64,
    pub agg_sessions_active: u64,
    pub agg_sessions_waiting: u64,
    pub agg_cache_hit_ratio: f64,
    pub agg_cache_bytes: u64,
    pub agg_cache_inval_per_sec: f64,
    pub agg_cache_miss_qps: f64,
    pub agg_cache_skip_qps: f64,
    pub agg_avg_latency_ms: f64,
    pub agg_sql_avg_ms: f64,
    pub agg_sql_p50_ms: f64,
    pub agg_sql_p99_ms: f64,
    pub agg_pool_reuse_ratio: f64,
    pub agg_backend_in_use: usize,
    pub agg_max_wal_lag_bytes: u64,

    pub db_cluster: ClusterDbVitals,
    pub db_nodes: Vec<NodeDbVitals>,
    pub alarms: Vec<SpotlightAlarm>,
}

impl ClusterFrame {
    /// Recompute aggregates and Spotlight severity alarms for `focus`
    /// (`None` = whole cluster, `Some(i)` = proxy `i`).
    pub fn build(
        captured_at: String,
        proxies: Vec<ProxySample>,
        direct_db_vitals: Vec<NodeDbVitals>,
        focus: Option<usize>,
    ) -> Self {
        let hashes: BTreeSet<String> = proxies
            .iter()
            .filter(|p| p.reachable && !p.config_sha256.is_empty())
            .map(|p| p.config_sha256.clone())
            .collect();
        let config_in_sync = hashes.len() <= 1;
        let distinct_hashes: Vec<String> = hashes.into_iter().collect();

        let selected: Vec<&ProxySample> = match focus {
            Some(idx) if idx < proxies.len() => vec![&proxies[idx]],
            _ => proxies.iter().collect(),
        };

        let mut agg_qps = 0.0;
        let mut agg_cache_hit_qps = 0.0;
        let mut agg_offload_qps = 0.0;
        let mut agg_primary_qps = 0.0;
        let mut agg_rate_limited_qps = 0.0;
        let mut agg_bytes_in_per_sec = 0.0;
        let mut agg_bytes_out_per_sec = 0.0;
        let mut agg_sessions_open = 0u64;
        let mut agg_sessions_active = 0u64;
        let mut agg_sessions_waiting = 0u64;
        let mut agg_cache_bytes = 0u64;
        let mut agg_cache_inval_per_sec = 0.0;
        let mut agg_cache_miss_qps = 0.0;
        let mut agg_cache_skip_qps = 0.0;
        let mut lat_sum = 0.0;
        let mut lat_count = 0usize;
        let mut sql_avg_sum = 0.0;
        let mut sql_p50_sum = 0.0;
        let mut sql_weight = 0.0;
        let mut agg_sql_p99_ms = 0.0_f64;
        let mut reuse_w_sum = 0.0;
        let mut reuse_w = 0.0;
        let mut agg_backend_in_use = 0usize;
        let mut agg_max_wal_lag_bytes = 0u64;

        let mut weighted_hit_sum = 0.0;
        let mut hit_weight = 0.0;

        let mut db_by_addr: BTreeMap<String, NodeDbVitals> = BTreeMap::new();
        for n in &direct_db_vitals {
            db_by_addr.insert(n.address.clone(), n.clone());
        }

        let mut alarms = Vec::new();
        if !config_in_sync && proxies.len() > 1 {
            alarms.push(SpotlightAlarm {
                severity: AlarmSeverity::Warning,
                source: "fleet".into(),
                message: format!(
                    "Config drift detected ({} distinct hashes across proxies)",
                    distinct_hashes.len()
                ),
            });
        }

        for p in &proxies {
            if !p.reachable {
                alarms.push(SpotlightAlarm {
                    severity: AlarmSeverity::Critical,
                    source: p.endpoint.clone(),
                    message: p
                        .error
                        .clone()
                        .unwrap_or_else(|| "Admin endpoint unreachable".to_string()),
                });
            }
        }

        for p in &selected {
            agg_qps += p.total_qps;
            agg_cache_hit_qps += p.cache_hit_qps;
            agg_offload_qps += p.offload_read_qps;
            agg_primary_qps += p.primary_qps;
            agg_rate_limited_qps += p.rate_limited_qps;
            agg_bytes_in_per_sec += p.bytes_in_per_sec;
            agg_bytes_out_per_sec += p.bytes_out_per_sec;
            agg_sessions_open += p.sessions_open;
            agg_sessions_active += p.sessions_active;
            agg_sessions_waiting += p.sessions_waiting;
            agg_cache_bytes = agg_cache_bytes
                .saturating_add(p.cache_l1_bytes + p.cache_l2_bytes + p.cache_l3_bytes);
            agg_cache_inval_per_sec += p.cache_inval_per_sec;
            agg_cache_miss_qps += p.cache_miss_qps;
            agg_cache_skip_qps += p.cache_skip_qps;
            agg_backend_in_use = agg_backend_in_use.saturating_add(p.backend_conns_in_use);
            if p.avg_node_latency_ms > 0.0 {
                lat_sum += p.avg_node_latency_ms;
                lat_count += 1;
            }
            if p.sql_avg_ms > 0.0 || p.sql_p99_ms > 0.0 {
                let w = p.total_qps.max(1.0);
                sql_avg_sum += p.sql_avg_ms * w;
                sql_p50_sum += p.sql_p50_ms * w;
                sql_weight += w;
                agg_sql_p99_ms = agg_sql_p99_ms.max(p.sql_p99_ms);
            }
            if p.pool_enabled || p.pool_reuses_total > 0 {
                let rw = (p.pool_reuses_total + p.pool_topped_up_total).max(1) as f64;
                reuse_w_sum += p.pool_reuse_ratio * rw;
                reuse_w += rw;
            }
            if p.cache_enabled {
                let w = (p.cache_hit_qps + p.total_qps).max(1.0);
                weighted_hit_sum += p.cache_hit_ratio * w;
                hit_weight += w;
            }
            for n in &p.nodes {
                if let Some(lag) = n.lag_bytes {
                    agg_max_wal_lag_bytes = agg_max_wal_lag_bytes.max(lag);
                }
            }
            if let Some(ref dv) = p.db_vitals {
                for dn in &dv.nodes {
                    db_by_addr
                        .entry(dn.address.clone())
                        .or_insert_with(|| dn.clone());
                }
            }

            if p.draining {
                alarms.push(SpotlightAlarm {
                    severity: AlarmSeverity::Info,
                    source: p.endpoint.clone(),
                    message: format!("Proxy draining (open conns: {})", p.sessions_open),
                });
            }
            if p.switchover_state.eq_ignore_ascii_case("holding") {
                alarms.push(SpotlightAlarm {
                    severity: AlarmSeverity::Warning,
                    source: p.endpoint.clone(),
                    message: format!(
                        "Switchover write-hold active ({} held)",
                        p.switchover_held_requests
                    ),
                });
            }
            if p.circuit_open_nodes > 0 {
                alarms.push(SpotlightAlarm {
                    severity: AlarmSeverity::Critical,
                    source: p.endpoint.clone(),
                    message: format!("{} node circuit breaker(s) OPEN", p.circuit_open_nodes),
                });
            }
            if p.sessions_waiting > 0 || p.rate_limit_waiting > 0 {
                alarms.push(SpotlightAlarm {
                    severity: AlarmSeverity::Warning,
                    source: p.endpoint.clone(),
                    message: format!(
                        "Queueing active (admission={}, rl_wait={})",
                        p.sessions_waiting, p.rate_limit_waiting
                    ),
                });
            }
            if p.reachable && !p.has_write_target() {
                alarms.push(SpotlightAlarm {
                    severity: AlarmSeverity::Critical,
                    source: p.endpoint.clone(),
                    message: "No healthy write leader in routing snapshot".to_string(),
                });
            }
            let max_lag_limit = p
                .tune_state
                .as_ref()
                .map(|t| t.current.max_lag_bytes)
                .unwrap_or(0);
            for n in &p.nodes {
                if !n.healthy {
                    alarms.push(SpotlightAlarm {
                        severity: AlarmSeverity::Critical,
                        source: format!("{} ({})", n.address, p.node_id),
                        message: n
                            .last_error
                            .clone()
                            .unwrap_or_else(|| "Backend node UNHEALTHY".to_string()),
                    });
                } else if let Some(lag) = n.lag_bytes {
                    if (max_lag_limit > 0 && lag > max_lag_limit) || lag > 8 * 1024 * 1024 {
                        alarms.push(SpotlightAlarm {
                            severity: AlarmSeverity::Warning,
                            source: n.address.clone(),
                            message: format!("Replica WAL lag {}", format_bytes(lag)),
                        });
                    }
                }
            }
        }

        let db_nodes: Vec<NodeDbVitals> = db_by_addr.into_values().collect();
        let db_env = crate::admin::db_vitals::build_response(db_nodes.clone(), 0, false);
        let db_cluster = db_env.cluster;
        agg_max_wal_lag_bytes =
            agg_max_wal_lag_bytes.max(db_cluster.max_replica_lag_bytes.max(0) as u64);

        if db_cluster.lock_waiting_sessions > 0 {
            alarms.push(SpotlightAlarm {
                severity: AlarmSeverity::Warning,
                source: "database".into(),
                message: format!(
                    "{} DB backend(s) waiting on locks (max query {} ms)",
                    db_cluster.lock_waiting_sessions, db_cluster.max_query_age_ms
                ),
            });
        }

        alarms.sort_by_key(|a| std::cmp::Reverse(a.severity));

        Self {
            captured_at,
            proxies,
            direct_db_vitals,
            config_in_sync,
            distinct_hashes,
            agg_qps,
            agg_cache_hit_qps,
            agg_offload_qps,
            agg_primary_qps,
            agg_rate_limited_qps,
            agg_bytes_in_per_sec,
            agg_bytes_out_per_sec,
            agg_sessions_open,
            agg_sessions_active,
            agg_sessions_waiting,
            agg_cache_hit_ratio: if hit_weight > 0.0 {
                weighted_hit_sum / hit_weight
            } else {
                0.0
            },
            agg_cache_bytes,
            agg_cache_inval_per_sec,
            agg_cache_miss_qps,
            agg_cache_skip_qps,
            agg_avg_latency_ms: if lat_count > 0 {
                lat_sum / lat_count as f64
            } else {
                0.0
            },
            agg_sql_avg_ms: if sql_weight > 0.0 {
                sql_avg_sum / sql_weight
            } else {
                0.0
            },
            agg_sql_p50_ms: if sql_weight > 0.0 {
                sql_p50_sum / sql_weight
            } else {
                0.0
            },
            agg_sql_p99_ms,
            agg_pool_reuse_ratio: if reuse_w > 0.0 {
                reuse_w_sum / reuse_w
            } else {
                0.0
            },
            agg_backend_in_use,
            agg_max_wal_lag_bytes,
            db_cluster,
            db_nodes,
            alarms,
        }
    }

    /// Compute reconciled scope metrics and graded performance factors for
    /// either `Some(idx)` (single proxy), `None` with 1 proxy, or multi-proxy fleet.
    pub fn diagnose_scope(&self, focus: Option<usize>) -> ScopeViewData {
        let single_proxy_idx = match focus {
            Some(i) if i < self.proxies.len() => Some(i),
            _ if self.proxies.len() == 1 => Some(0),
            _ => None,
        };
        let is_multi_fleet = single_proxy_idx.is_none() && self.proxies.len() > 1;
        let scoped: Vec<&ProxySample> = match single_proxy_idx {
            Some(i) => vec![&self.proxies[i]],
            None => self.proxies.iter().collect(),
        };
        let scope_label = match single_proxy_idx {
            Some(i) => self.proxies[i].node_id.clone(),
            None => format!("FLEET ({} proxies)", self.proxies.len()),
        };

        let mut total_qps = 0.0;
        let mut cache_hit_qps = 0.0;
        let mut offload_qps = 0.0;
        let mut primary_qps = 0.0;
        let mut rate_limited_qps = 0.0;
        let mut bytes_in_per_sec = 0.0;
        let mut bytes_out_per_sec = 0.0;
        let mut sessions_open = 0u64;
        let mut sessions_active = 0u64;
        let mut sessions_waiting = 0u64;
        let mut sessions_rejected_total = 0u64;
        let mut backend_in_use = 0usize;
        let mut backend_limit = 0usize;
        let mut pool_idle = 0usize;
        let mut pool_reuses_total = 0u64;
        let mut pool_acquire_timeouts_total = 0u64;
        let mut backend_slot_waits_total = 0u64;
        let mut slow_queries_total = 0u64;
        let mut sql_errors_total = 0u64;
        let mut cache_enabled = false;
        let mut cache_bytes = 0u64;
        let mut cache_inval_per_sec = 0.0;
        let mut cache_miss_qps = 0.0;
        let mut cache_skip_qps = 0.0;
        let mut max_wal_lag_bytes = 0u64;

        let mut hit_sum = 0.0;
        let mut hit_w = 0.0;
        let mut rtt_sum = 0.0;
        let mut rtt_cnt = 0usize;
        let mut sql_avg_sum = 0.0;
        let mut sql_p50_sum = 0.0;
        let mut sql_w = 0.0;
        let mut sql_p99_ms = 0.0_f64;
        let mut reuse_sum = 0.0;
        let mut reuse_w = 0.0;
        let mut select_calls = 0u64;
        let mut dml_calls = 0u64;

        for p in &scoped {
            total_qps += p.total_qps;
            cache_hit_qps += p.cache_hit_qps;
            offload_qps += p.offload_read_qps;
            primary_qps += p.primary_qps;
            rate_limited_qps += p.rate_limited_qps;
            bytes_in_per_sec += p.bytes_in_per_sec;
            bytes_out_per_sec += p.bytes_out_per_sec;
            sessions_open += p.sessions_open;
            sessions_active += p.sessions_active;
            sessions_waiting += p.sessions_waiting;
            sessions_rejected_total += p.sessions_rejected_total;
            backend_in_use += p.backend_conns_in_use;
            backend_limit += p.backend_conns_limit;
            pool_idle += p.pool_idle;
            pool_reuses_total += p.pool_reuses_total;
            pool_acquire_timeouts_total += p.pool_acquire_timeouts_total;
            backend_slot_waits_total += p.backend_slot_waits_total;
            slow_queries_total += p.sql_slow_total;
            sql_errors_total += p.sql_errors_total;
            cache_enabled |= p.cache_enabled;
            cache_bytes =
                cache_bytes.saturating_add(p.cache_l1_bytes + p.cache_l2_bytes + p.cache_l3_bytes);
            cache_inval_per_sec += p.cache_inval_per_sec;
            cache_miss_qps += p.cache_miss_qps;
            cache_skip_qps += p.cache_skip_qps;
            select_calls += p.select_calls_total;
            dml_calls += p.dml_calls_total;

            if p.cache_enabled {
                let w = (p.cache_hit_qps + p.total_qps).max(1.0);
                hit_sum += p.cache_hit_ratio * w;
                hit_w += w;
            }
            if p.avg_node_latency_ms > 0.0 {
                rtt_sum += p.avg_node_latency_ms;
                rtt_cnt += 1;
            }
            if p.sql_avg_ms > 0.0 || p.sql_p99_ms > 0.0 {
                let w = p.total_qps.max(1.0);
                sql_avg_sum += p.sql_avg_ms * w;
                sql_p50_sum += p.sql_p50_ms * w;
                sql_w += w;
                sql_p99_ms = sql_p99_ms.max(p.sql_p99_ms);
            }
            if p.pool_enabled || p.pool_reuses_total > 0 {
                let rw = (p.pool_reuses_total + p.pool_topped_up_total).max(1) as f64;
                reuse_sum += p.pool_reuse_ratio * rw;
                reuse_w += rw;
            }
            for n in &p.nodes {
                if let Some(lag) = n.lag_bytes {
                    max_wal_lag_bytes = max_wal_lag_bytes.max(lag);
                }
            }
        }

        let cache_hit_ratio = if hit_w > 0.0 { hit_sum / hit_w } else { 0.0 };
        let avg_rtt_ms = if rtt_cnt > 0 {
            rtt_sum / rtt_cnt as f64
        } else {
            0.0
        };
        let sql_avg_ms = if sql_w > 0.0 {
            sql_avg_sum / sql_w
        } else {
            0.0
        };
        let sql_p50_ms = if sql_w > 0.0 {
            sql_p50_sum / sql_w
        } else {
            0.0
        };
        let pool_reuse_ratio = if reuse_w > 0.0 {
            reuse_sum / reuse_w
        } else {
            0.0
        };
        let read_sql_pct = if select_calls + dml_calls > 0 {
            (select_calls as f64 / (select_calls + dml_calls) as f64) * 100.0
        } else if scoped.len() == 1 {
            scoped[0].read_sql_pct
        } else {
            0.0
        };

        let db_nodes: Vec<NodeDbVitals> = if is_multi_fleet {
            self.db_nodes.clone()
        } else {
            let mut db_by_addr: BTreeMap<String, NodeDbVitals> = BTreeMap::new();
            let full_map: HashMap<&str, &NodeDbVitals> = self
                .db_nodes
                .iter()
                .map(|n| (n.address.as_str(), n))
                .collect();
            for p in &scoped {
                if let Some(ref dv) = p.db_vitals {
                    for dn in &dv.nodes {
                        db_by_addr
                            .entry(dn.address.clone())
                            .or_insert_with(|| dn.clone());
                    }
                }
                for n in &p.nodes {
                    if !db_by_addr.contains_key(&n.address) {
                        if let Some(dn) = full_map.get(n.address.as_str()) {
                            db_by_addr.insert(n.address.clone(), (*dn).clone());
                        }
                    }
                }
                if let Some(ref sh) = p.sharding {
                    for s in &sh.shards {
                        for addr in std::iter::once(&s.primary).chain(s.replicas.iter()) {
                            if !db_by_addr.contains_key(addr) {
                                if let Some(dn) = full_map.get(addr.as_str()) {
                                    db_by_addr.insert(addr.clone(), (*dn).clone());
                                }
                            }
                        }
                    }
                }
            }
            if self.proxies.len() == 1 {
                for n in &self.direct_db_vitals {
                    db_by_addr
                        .entry(n.address.clone())
                        .or_insert_with(|| n.clone());
                }
            }
            db_by_addr.into_values().collect()
        };

        let db_cluster =
            crate::admin::db_vitals::build_response(db_nodes.clone(), 0, false).cluster;
        max_wal_lag_bytes = max_wal_lag_bytes.max(db_cluster.max_replica_lag_bytes.max(0) as u64);

        // Compute 5 graded Performance Factors
        let mut factors = Vec::with_capacity(5);

        // Factor 1: SQL Execution Latency vs Network RTT
        let lat_grade = if sql_avg_ms >= 60.0 || sql_p99_ms >= 200.0 {
            HealthGrade::Critical
        } else if sql_avg_ms >= 15.0 || sql_p99_ms >= 50.0 {
            HealthGrade::Warning
        } else if total_qps < 0.5 && sql_avg_ms == 0.0 {
            HealthGrade::IdleOrHold
        } else {
            HealthGrade::Nominal
        };
        let lat_summary = if sql_avg_ms > 0.0 || sql_p99_ms > 0.0 {
            format!("{sql_avg_ms:.1}ms avg | p99 {sql_p99_ms:.1} | RTT {avg_rtt_ms:.1}")
        } else if avg_rtt_ms > 0.0 {
            format!("RTT {avg_rtt_ms:.1}ms (awaiting SQL)")
        } else {
            "no samples yet".to_string()
        };
        factors.push(PerfFactor {
            name: "SQL Lat ",
            grade: lat_grade,
            summary: lat_summary,
            ratio: (1.0 - (sql_avg_ms / 100.0)).clamp(0.0, 1.0),
        });

        // Factor 2: Scaling / Routing (Sharding balance or Replica Read-Offload)
        let sharded: Vec<&ShardingSummary> = scoped
            .iter()
            .filter_map(|p| p.sharding.as_ref().filter(|s| s.enabled))
            .collect();
        let any_down_leader = scoped.iter().any(|p| p.reachable && !p.has_write_target());
        let replicas_up = scoped
            .iter()
            .flat_map(|p| p.nodes.iter())
            .filter(|n| !(n.write_leader || n.role.eq_ignore_ascii_case("primary")))
            .filter(|n| n.healthy && n.enabled)
            .count();
        let offload_pct = if total_qps > 0.5 {
            (offload_qps / total_qps * 100.0).clamp(0.0, 100.0)
        } else {
            0.0
        };
        let (route_grade, route_summary, route_ratio) = if !sharded.is_empty() && !is_multi_fleet {
            let n_sh: usize = sharded.iter().map(|s| s.shards.len()).sum();
            let gini = sharded
                .iter()
                .map(|s| s.gini_coefficient)
                .fold(0.0_f64, f64::max);
            let in_doubt: usize = sharded.iter().map(|s| s.in_doubt_2pc).sum();
            let scat: f64 = sharded.iter().map(|s| s.scatter_qps).sum();
            let g = if in_doubt > 0 {
                HealthGrade::Critical
            } else if gini > 0.20 {
                HealthGrade::Warning
            } else {
                HealthGrade::Nominal
            };
            (
                g,
                format!("{n_sh} shd | Gini {gini:.2} | Scat {}", format_rate(scat)),
                (1.0 - gini).clamp(0.0, 1.0),
            )
        } else {
            let g = if any_down_leader {
                HealthGrade::Critical
            } else if replicas_up > 0
                && read_sql_pct > 25.0
                && total_qps > 10.0
                && offload_pct < 5.0
            {
                HealthGrade::Warning
            } else {
                HealthGrade::Nominal
            };
            let sum = if replicas_up > 0 {
                format!(
                    "RO {offload_pct:.0}% ({replicas_up} rep) | {} R/W",
                    if read_sql_pct > 0.0 {
                        format!("{read_sql_pct:.0}%R")
                    } else {
                        "split".to_string()
                    }
                )
            } else if !sharded.is_empty() {
                format!(
                    "{} sharded + {} direct",
                    sharded.len(),
                    scoped.len().saturating_sub(sharded.len())
                )
            } else {
                format!(
                    "Direct/Pri ({})",
                    scoped
                        .first()
                        .map_or("static", |p| p.load_balancer.as_str())
                )
            };
            (
                g,
                sum,
                if replicas_up > 0 {
                    (offload_pct / 100.0).clamp(0.15, 1.0)
                } else {
                    0.9
                },
            )
        };
        factors.push(PerfFactor {
            name: "Routing ",
            grade: route_grade,
            summary: route_summary,
            ratio: route_ratio,
        });

        // Factor 3: Query Cache efficacy vs Write Invalidation churn
        let (cache_grade, cache_summary, cache_ratio) = if !cache_enabled {
            (
                HealthGrade::IdleOrHold,
                "OFF (queries pass through)".to_string(),
                0.0,
            )
        } else {
            let hit_pct = cache_hit_ratio * 100.0;
            let grade = if total_qps >= 5.0 && cache_hit_ratio < 0.10 {
                HealthGrade::Warning
            } else {
                HealthGrade::Nominal
            };
            let summary = if cache_inval_per_sec >= 1.0 && cache_hit_ratio < 0.15 {
                format!(
                    "{hit_pct:.0}% hit | {} inval/s churn",
                    format_rate(cache_inval_per_sec).trim_end_matches("/s")
                )
            } else if cache_skip_qps >= 1.0 && cache_hit_ratio < 0.15 {
                format!(
                    "{hit_pct:.0}% hit | {} skip/s bypass",
                    format_rate(cache_skip_qps).trim_end_matches("/s")
                )
            } else {
                format!("{hit_pct:.0}% hit ({})", format_rate(cache_hit_qps))
            };
            (grade, summary, cache_hit_ratio.clamp(0.0, 1.0))
        };
        factors.push(PerfFactor {
            name: "Cache   ",
            grade: cache_grade,
            summary: cache_summary,
            ratio: cache_ratio,
        });

        // Factor 4: Connection Pool Multiplexing & Queues
        let total_waits = sessions_waiting + backend_slot_waits_total + pool_acquire_timeouts_total;
        let pool_grade = if sessions_rejected_total > 0 || backend_slot_waits_total > 50 {
            HealthGrade::Critical
        } else if sessions_waiting > 0 || pool_acquire_timeouts_total > 0 {
            HealthGrade::Warning
        } else if sessions_open == 0 && backend_in_use == 0 {
            HealthGrade::IdleOrHold
        } else {
            HealthGrade::Nominal
        };
        let pool_summary = if backend_limit > 0 {
            format!(
                "{sessions_open}->{backend_in_use}/{backend_limit}b | {:.0}% reuse | {pool_idle}i",
                pool_reuse_ratio * 100.0
            )
        } else {
            format!(
                "{sessions_open}c->{backend_in_use}a/{pool_idle}i | {:.0}% reuse",
                pool_reuse_ratio * 100.0
            )
        };
        factors.push(PerfFactor {
            name: "PoolMux ",
            grade: pool_grade,
            summary: pool_summary,
            ratio: if sessions_waiting > 0 {
                0.35
            } else {
                pool_reuse_ratio.clamp(0.2, 1.0)
            },
        });

        // Factor 5: Database Engine Waits / I/O / WAL Lag
        let db_waits = db_cluster.lock_waiting_sessions + db_cluster.io_waiting_sessions;
        let buf_str = db_cluster
            .buffer_hit_ratio
            .map_or_else(|| "--".to_string(), |r| format!("{:.1}%", r * 100.0));
        let (db_grade, db_summary, db_ratio) =
            if db_cluster.nodes_total > 0 && db_cluster.nodes_reachable == 0 {
                (
                    HealthGrade::Critical,
                    "ALL DB NODES UNREACHABLE".into(),
                    0.0,
                )
            } else if db_cluster.deadlocks_total > 0
                || (db_cluster.lock_waiting_sessions >= 4 && sql_avg_ms >= 50.0)
            {
                (
                    HealthGrade::Critical,
                    format!(
                        "{} ({}ms max) | dl {}",
                        db_cluster.top_wait_event.as_deref().unwrap_or("lock wait"),
                        db_cluster.max_query_age_ms,
                        db_cluster.deadlocks_total
                    ),
                    0.2,
                )
            } else if db_waits > 0
                || max_wal_lag_bytes > 8 * 1024 * 1024
                || db_cluster.idle_in_tx_sessions > 3
                || db_cluster.buffer_hit_ratio.is_some_and(|r| r < 0.90)
            {
                let msg = if let Some(ref ev) = db_cluster.top_wait_event {
                    format!(
                        "{ev} | max {}ms | Buf {buf_str}",
                        db_cluster.max_query_age_ms
                    )
                } else if max_wal_lag_bytes > 8 * 1024 * 1024 {
                    format!(
                        "WAL lag {} | Buf {buf_str}",
                        format_bytes(max_wal_lag_bytes)
                    )
                } else {
                    format!(
                        "{db_waits} waits | {} itx | Buf {buf_str}",
                        db_cluster.idle_in_tx_sessions
                    )
                };
                (HealthGrade::Warning, msg, 0.55)
            } else if db_cluster.nodes_reachable > 0 {
                let msg = if db_cluster.commit_tps > 0.5 {
                    format!(
                        "TPS {}/s | Buf {buf_str}",
                        format_rate(db_cluster.commit_tps).trim_end_matches("/s")
                    )
                } else if db_cluster.blks_hit_per_sec > 0.5 {
                    format!(
                        "BlkHit {} | Buf {buf_str}",
                        format_rate(db_cluster.blks_hit_per_sec)
                    )
                } else {
                    format!(
                        "{}a/{}i sess | Buf {buf_str}",
                        db_cluster.active_sessions, db_cluster.idle_sessions
                    )
                };
                (
                    HealthGrade::Nominal,
                    msg,
                    db_cluster.buffer_hit_ratio.unwrap_or(1.0).clamp(0.0, 1.0),
                )
            } else {
                (
                    HealthGrade::IdleOrHold,
                    "proxy-only (no db vitals)".to_string(),
                    0.5,
                )
            };
        factors.push(PerfFactor {
            name: "DB Eng  ",
            grade: db_grade,
            summary: db_summary,
            ratio: db_ratio,
        });

        // Synthesize Top Bottleneck / Status Headline
        let unreachable_proxies = scoped.iter().filter(|p| !p.reachable).count();
        let open_circuits: usize = scoped.iter().map(|p| p.circuit_open_nodes).sum();
        let (headline_grade, headline) = if unreachable_proxies > 0 {
            (
                HealthGrade::Critical,
                format!("OUTAGE: {unreachable_proxies} proxy endpoint(s) unreachable"),
            )
        } else if open_circuits > 0 {
            (
                HealthGrade::Critical,
                format!("BREAKER OPEN: {open_circuits} backend node(s) circuit-tripped"),
            )
        } else if any_down_leader {
            (
                HealthGrade::Critical,
                "NO WRITE LEADER: primary backend unavailable in routing table".to_string(),
            )
        } else if db_waits > 0 && (sql_avg_ms >= 15.0 || db_cluster.lock_waiting_sessions > 0) {
            let g = if db_cluster.lock_waiting_sessions >= 4 && sql_avg_ms >= 50.0 {
                HealthGrade::Critical
            } else {
                HealthGrade::Warning
            };
            let ev = db_cluster
                .top_wait_event
                .as_deref()
                .unwrap_or("DB lock/IO wait");
            (
                g,
                format!(
                    "BOTTLENECK: DB contention ({ev}, {db_waits} waits, max {}ms) -> SQL {sql_avg_ms:.1}ms avg / {sql_p99_ms:.1}ms p99",
                    db_cluster.max_query_age_ms
                ),
            )
        } else if sql_avg_ms >= 15.0 || sql_p99_ms >= 50.0 {
            let g = if sql_avg_ms >= 60.0 || sql_p99_ms >= 200.0 {
                HealthGrade::Critical
            } else {
                HealthGrade::Warning
            };
            (
                g,
                format!(
                    "LATENCY: SQL avg {sql_avg_ms:.1}ms / p99 {sql_p99_ms:.1}ms vs {avg_rtt_ms:.1}ms RTT — check [F4] SlowSQL"
                ),
            )
        } else if max_wal_lag_bytes > 8 * 1024 * 1024 {
            (
                HealthGrade::Warning,
                format!(
                    "REPLICATION LAG: {} behind primary (check read-split threshold)",
                    format_bytes(max_wal_lag_bytes)
                ),
            )
        } else if total_waits > 0 && sessions_waiting > 0 {
            (
                HealthGrade::Warning,
                format!(
                    "QUEUEING: {sessions_waiting} client(s) waiting admission ({sessions_open} open)"
                ),
            )
        } else if rate_limited_qps > 0.1 {
            (
                HealthGrade::Warning,
                format!(
                    "RATE LIMITING: {} dropped/queued at proxy guard",
                    format_rate(rate_limited_qps)
                ),
            )
        } else if cache_enabled
            && total_qps >= 10.0
            && cache_hit_ratio < 0.10
            && cache_inval_per_sec >= 1.0
        {
            (
                HealthGrade::Warning,
                format!(
                    "CACHE WRITE-CHURN: {:.0}% hit ({} inval/s) | {} | SQL {sql_avg_ms:.1}ms / p99 {sql_p99_ms:.1}ms",
                    cache_hit_ratio * 100.0,
                    format_rate(cache_inval_per_sec).trim_end_matches("/s"),
                    format_rate(total_qps)
                ),
            )
        } else if total_qps >= 0.5 {
            let mode = if !sharded.is_empty() && !is_multi_fleet {
                format!(
                    "Sharded ({} shd)",
                    sharded.iter().map(|s| s.shards.len()).sum::<usize>()
                )
            } else if offload_qps > 0.5 {
                format!("R/W Split ({offload_pct:.0}% RO)")
            } else if is_multi_fleet {
                format!("Fleet ({} clusters)", self.proxies.len())
            } else {
                "Direct Path".to_string()
            };
            let lat_part = if sql_avg_ms > 0.0 {
                format!("SQL {sql_avg_ms:.1}ms avg / {sql_p99_ms:.1}ms p99")
            } else {
                format!("RTT {avg_rtt_ms:.1}ms")
            };
            (
                HealthGrade::Nominal,
                format!(
                    "NOMINAL [{mode}]: {} | {lat_part} | DB Buf {buf_str}",
                    format_rate(total_qps)
                ),
            )
        } else {
            (
                HealthGrade::IdleOrHold,
                format!(
                    "IDLE [{scope_label}]: {sessions_open} open | Probe RTT {avg_rtt_ms:.1}ms | DB Buf {buf_str}"
                ),
            )
        };

        ScopeViewData {
            is_multi_fleet,
            scope_label,
            total_qps,
            cache_hit_qps,
            offload_qps,
            primary_qps,
            rate_limited_qps,
            bytes_in_per_sec,
            bytes_out_per_sec,
            sessions_open,
            sessions_active,
            sessions_waiting,
            sessions_rejected_total,
            backend_in_use,
            backend_limit,
            pool_idle,
            pool_reuses_total,
            pool_reuse_ratio,
            pool_acquire_timeouts_total,
            backend_slot_waits_total,
            sql_avg_ms,
            sql_p50_ms,
            sql_p99_ms,
            avg_rtt_ms,
            slow_queries_total,
            sql_errors_total,
            read_sql_pct,
            cache_enabled,
            cache_hit_ratio,
            cache_bytes,
            cache_inval_per_sec,
            cache_miss_qps,
            cache_skip_qps,
            max_wal_lag_bytes,
            db_cluster,
            db_nodes,
            headline_grade,
            headline,
            factors,
        }
    }
}

/// 60-sample rolling sparklines for the Spotlight Home footer.
#[derive(Debug, Clone, Default)]
pub struct SparklineHistory {
    pub max_len: usize,
    pub proxy_qps: Vec<f64>,
    pub db_commit_tps: Vec<f64>,
    pub latency_ms: Vec<f64>,
    pub cache_hit_pct: Vec<f64>,
    pub db_buf_hit_pct: Vec<f64>,
    pub max_wal_lag_mb: Vec<f64>,
}

impl SparklineHistory {
    pub fn new(max_len: usize) -> Self {
        Self {
            max_len: max_len.max(16),
            ..Default::default()
        }
    }

    pub fn push_frame(&mut self, f: &ClusterFrame) {
        let cap = self.max_len;
        let push = |v: &mut Vec<f64>, val: f64| {
            if v.len() >= cap {
                v.remove(0);
            }
            v.push(val);
        };
        push(&mut self.proxy_qps, f.agg_qps);
        push(&mut self.db_commit_tps, f.db_cluster.commit_tps);
        push(
            &mut self.latency_ms,
            if f.agg_sql_avg_ms > 0.0 {
                f.agg_sql_avg_ms
            } else {
                f.agg_avg_latency_ms
            },
        );
        push(&mut self.cache_hit_pct, f.agg_cache_hit_ratio * 100.0);
        push(
            &mut self.db_buf_hit_pct,
            f.db_cluster.buffer_hit_ratio.unwrap_or(0.0) * 100.0,
        );
        push(
            &mut self.max_wal_lag_mb,
            f.agg_max_wal_lag_bytes as f64 / (1024.0 * 1024.0),
        );
    }
}

/// In-memory DVR incident playback ring buffer (default 900s = 15 minutes).
pub struct DvrRingBuffer {
    cap: usize,
    frames: VecDeque<ClusterFrame>,
    pub paused: bool,
    /// `0` = live head, `N` = `N` samples behind live head.
    pub offset_from_head: usize,
}

impl DvrRingBuffer {
    pub fn new(cap: usize) -> Self {
        let cap = cap.max(1);
        Self {
            cap,
            frames: VecDeque::with_capacity(cap.min(256)),
            paused: false,
            offset_from_head: 0,
        }
    }

    pub fn push(&mut self, frame: ClusterFrame) {
        if self.frames.len() >= self.cap {
            self.frames.pop_front();
        }
        self.frames.push_back(frame);
        if self.paused {
            self.offset_from_head =
                (self.offset_from_head + 1).min(self.frames.len().saturating_sub(1));
        } else {
            self.offset_from_head = 0;
        }
    }

    pub fn toggle_pause(&mut self) {
        self.paused = !self.paused;
        if !self.paused {
            self.offset_from_head = 0;
        }
    }

    pub fn snap_live(&mut self) {
        self.paused = false;
        self.offset_from_head = 0;
    }

    pub fn step_back(&mut self, n: usize) {
        if self.frames.is_empty() {
            return;
        }
        self.paused = true;
        self.offset_from_head =
            (self.offset_from_head + n).min(self.frames.len().saturating_sub(1));
    }

    pub fn step_forward(&mut self, n: usize) {
        if self.frames.is_empty() {
            return;
        }
        if n >= self.offset_from_head {
            self.offset_from_head = 0;
        } else {
            self.offset_from_head -= n;
        }
    }

    pub fn len(&self) -> usize {
        self.frames.len()
    }

    pub fn is_empty(&self) -> bool {
        self.frames.is_empty()
    }

    pub fn active_frame(&self) -> Option<&ClusterFrame> {
        let len = self.frames.len();
        if len == 0 {
            return None;
        }
        let idx = len.saturating_sub(1 + self.offset_from_head);
        self.frames.get(idx)
    }

    pub fn latest_frame(&self) -> Option<&ClusterFrame> {
        self.frames.back()
    }
}

pub fn format_rate(v: f64) -> String {
    if !v.is_finite() || v <= 0.0 {
        return "0/s".to_string();
    }
    if v >= 1_000_000.0 {
        format!("{:.1}M/s", v / 1_000_000.0)
    } else if v >= 1_000.0 {
        format!("{:.1}k/s", v / 1_000.0)
    } else if v >= 100.0 {
        format!("{:.0}/s", v)
    } else {
        format!("{:.1}/s", v)
    }
}

pub fn format_bytes(b: u64) -> String {
    const KB: f64 = 1024.0;
    const MB: f64 = KB * 1024.0;
    const GB: f64 = MB * 1024.0;
    let f = b as f64;
    if f >= GB {
        format!("{:.1}GB", f / GB)
    } else if f >= MB {
        format!("{:.1}MB", f / MB)
    } else if f >= KB {
        format!("{:.0}KB", f / KB)
    } else {
        format!("{b}B")
    }
}

pub fn format_duration_secs(secs: u64) -> String {
    let d = secs / 86_400;
    let h = (secs % 86_400) / 3600;
    let m = (secs % 3600) / 60;
    let s = secs % 60;
    if d > 0 {
        format!("{d}d {h:02}h")
    } else if h > 0 {
        format!("{h}h {m:02}m")
    } else {
        format!("{m}m {s:02}s")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dvr_ring_buffer_pauses_rewinds_and_snaps_to_live() {
        let mut dvr = DvrRingBuffer::new(5);
        for i in 0..7 {
            let p = ProxySample {
                endpoint: format!("p-{i}"),
                reachable: true,
                total_qps: (i as f64) * 100.0,
                ..Default::default()
            };
            let frame = ClusterFrame::build(format!("t{i}"), vec![p], Vec::new(), None);
            dvr.push(frame);
        }
        assert_eq!(dvr.len(), 5);
        assert_eq!(dvr.active_frame().unwrap().agg_qps, 600.0);

        dvr.step_back(2);
        assert!(dvr.paused);
        assert_eq!(dvr.active_frame().unwrap().agg_qps, 400.0);

        dvr.step_forward(1);
        assert_eq!(dvr.active_frame().unwrap().agg_qps, 500.0);

        dvr.snap_live();
        assert!(!dvr.paused);
        assert_eq!(dvr.active_frame().unwrap().agg_qps, 600.0);
    }
}
