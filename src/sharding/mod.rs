//! Intelligent Sharding Engine (`PX-W09`, Phases `S0`–`S5`).
//!
//! Designed with zero hot-path overhead for unsharded deployments:
//! `ServerState::sharding` is `Option<Arc<ShardRuntime>>` (`None` when
//! `[sharding] enabled = false`), costing only an atomic branch prediction miss
//! = 0 on unsharded traffic.

pub mod advisor;
pub mod extractor;
pub mod hash;
pub mod map;
pub mod merge;
pub mod write_coord;

pub use advisor::ShardAdvisor;
pub use extractor::{BindValue, RoutePlan, RouteReason, RoutingPlanCache};
pub use hash::{hdb_slot_v1, pg_hash_slot, KeyDatum};
pub use map::{
    parse_hd001_redirect, parse_shard_error_fields, ShardBackendError, ShardMap, ShardMapSnapshot,
};
pub use merge::{execute_scatter_gather, merge_shard_results, MergedQueryResult, ScatterPlan};
pub use write_coord::{
    build_per_shard_inserts, execute_copy_split, split_copy_rows_by_shard, CopySplitTarget,
    RangeMoveFollower, ShardCopyRows, ShardingSqlError, TwoPhaseCoordinator, TwoPhaseFaultPoint,
};

use crate::backend::{BackendConfig, TlsMode};
use crate::config::ShardingConfig;
use crate::switchover_buffer::SwitchoverGate;
use parking_lot::Mutex;
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

/// Metrics exported to `/metrics/prometheus` when `[sharding]` is enabled.
#[derive(Debug, Default)]
pub struct ShardMetrics {
    pub requests_total: AtomicU64,
    pub fanout_queries_total: AtomicU64,
    pub hd001_retries_total: AtomicU64,
    pub hd002_retries_total: AtomicU64,
    pub hd003_broadcast_retries_total: AtomicU64,
    pub handover_holds_total: AtomicU64,
}

/// Top-level sharding coordinator held behind `Option<Arc<ShardRuntime>>` on `ServerState`.
pub struct ShardRuntime {
    pub config: ShardingConfig,
    pub map: Arc<ShardMap>,
    pub plans: RoutingPlanCache,
    pub two_phase: Arc<TwoPhaseCoordinator>,
    pub advisor: Arc<ShardAdvisor>,
    pub metrics: ShardMetrics,
    handover_gen: Mutex<Option<(String, u16, u16, u64)>>,
    invalidate_cb: Mutex<Option<Arc<dyn Fn() + Send + Sync>>>,
}

impl ShardRuntime {
    pub fn new(config: ShardingConfig) -> Result<Self, String> {
        let two_phase = TwoPhaseCoordinator::new(config.two_phase_journal_dir.as_deref())
            .map_err(|e| format!("failed to initialize 2PC journal: {e}"))?;
        let map = Arc::new(ShardMap::from_config(&config));
        Ok(Self {
            config,
            map,
            plans: RoutingPlanCache::new(),
            two_phase: Arc::new(two_phase),
            advisor: Arc::new(ShardAdvisor::new()),
            metrics: ShardMetrics::default(),
            handover_gen: Mutex::new(None),
            invalidate_cb: Mutex::new(None),
        })
    }

    /// Attach a cache-invalidation callback used when `S4` completes a range move.
    /// Must ONLY be called inside `spawn_admin_server` (never in `ProxyServer::new`) so
    /// fresh `ServerState` keeps strong=1 / weak=0 for `Arc::get_mut` tests.
    pub fn attach_cache_invalidator(&self, cb: Arc<dyn Fn() + Send + Sync>) {
        *self.invalidate_cb.lock() = Some(cb);
    }

    pub fn invalidate_caches(&self) {
        let cb = self.invalidate_cb.lock().clone();
        if let Some(f) = cb {
            f();
        }
    }

    pub fn begin_handover(
        &self,
        gate: &SwitchoverGate,
        shard_id: &str,
        start_slot: u16,
        end_slot: u16,
    ) -> Option<u64> {
        self.metrics
            .handover_holds_total
            .fetch_add(1, Ordering::Relaxed);
        let gen_id =
            RangeMoveFollower::begin_handover(gate, &self.map, shard_id, start_slot, end_slot);
        if let Some(g) = gen_id {
            *self.handover_gen.lock() = Some((shard_id.to_string(), start_slot, end_slot, g));
        }
        gen_id
    }

    pub fn complete_move(
        &self,
        gate: &SwitchoverGate,
        from_shard: &str,
        to_shard: &str,
        start_slot: u16,
        end_slot: u16,
    ) -> Result<u64, String> {
        let gen_id = {
            let mut guard = self.handover_gen.lock();
            let g = guard
                .as_ref()
                .filter(|(id, a, b, _)| id == from_shard && *a == start_slot && *b == end_slot)
                .map(|(_, _, _, g)| *g);
            if g.is_some() {
                *guard = None;
            }
            g
        };
        let new_ver = RangeMoveFollower::complete_move(
            gate, &self.map, from_shard, to_shard, start_slot, end_slot, gen_id,
        )?;
        self.invalidate_caches();
        Ok(new_ver)
    }

    /// Build [`BackendConfig`] descriptors for target shard indices using the session's credentials.
    pub fn shard_backend_configs(
        &self,
        indices: &[usize],
        user: &str,
        password: Option<&str>,
        database: Option<&str>,
        tls_mode: TlsMode,
        tls_config: Arc<rustls::ClientConfig>,
    ) -> HashMap<usize, (String, BackendConfig)> {
        let snap = self.map.snapshot();
        let mut out = HashMap::with_capacity(indices.len());
        let timeout = Duration::from_millis(self.config.max_scatter_wait_ms.max(100));
        for &idx in indices {
            let Some(s) = snap.shards.get(idx) else {
                continue;
            };
            let Some((host, port_str)) = s.primary.rsplit_once(':') else {
                continue;
            };
            let Ok(port) = port_str.parse::<u16>() else {
                continue;
            };
            out.insert(
                idx,
                (
                    s.id.clone(),
                    BackendConfig {
                        host: host.to_string(),
                        port,
                        user: user.to_string(),
                        password: password.map(str::to_string),
                        database: database.map(str::to_string),
                        application_name: Some("heliosdb-proxy-shard".into()),
                        tls_mode,
                        connect_timeout: timeout,
                        query_timeout: timeout,
                        tls_config: tls_config.clone(),
                    },
                ),
            );
        }
        out
    }

    pub fn format_prometheus(&self, out: &mut String) {
        use std::fmt::Write as _;
        let snap = self.map.snapshot();
        let skew = self.advisor.skew_report(&snap);
        let _ = writeln!(
            out,
            "# HELP helios_shard_map_version Current active shard map version"
        );
        let _ = writeln!(out, "# TYPE helios_shard_map_version gauge");
        let _ = writeln!(out, "helios_shard_map_version {}", snap.version);
        let _ = writeln!(
            out,
            "# HELP helios_shard_fanout_queries_total Total scatter-gather/fan-out shard queries"
        );
        let _ = writeln!(out, "# TYPE helios_shard_fanout_queries_total counter");
        let _ = writeln!(
            out,
            "helios_shard_fanout_queries_total {}",
            self.metrics.fanout_queries_total.load(Ordering::Relaxed)
        );
        let _ = writeln!(
            out,
            "# HELP helios_shard_2pc_in_doubt Active in-doubt 2PC transactions"
        );
        let _ = writeln!(out, "# TYPE helios_shard_2pc_in_doubt gauge");
        let _ = writeln!(
            out,
            "helios_shard_2pc_in_doubt {}",
            self.two_phase.in_doubt_count()
        );
        let _ = writeln!(
            out,
            "# HELP helios_shard_slot_skew_ratio Max-to-median request ratio across shards"
        );
        let _ = writeln!(out, "# TYPE helios_shard_slot_skew_ratio gauge");
        let _ = writeln!(
            out,
            "helios_shard_slot_skew_ratio {:.4}",
            skew.max_to_median_ratio
        );
        let _ = writeln!(
            out,
            "# HELP helios_shard_requests_total Sharded requests routed per shard"
        );
        let _ = writeln!(out, "# TYPE helios_shard_requests_total counter");
        for entry in &skew.per_shard {
            let _ = writeln!(
                out,
                "helios_shard_requests_total{{shard=\"{}\"}} {}",
                entry.shard_id, entry.requests
            );
        }
        let _ = writeln!(
            out,
            "helios_shard_retries_total{{code=\"HD001\"}} {}",
            self.metrics.hd001_retries_total.load(Ordering::Relaxed)
        );
        let _ = writeln!(
            out,
            "helios_shard_retries_total{{code=\"HD002\"}} {}",
            self.metrics.hd002_retries_total.load(Ordering::Relaxed)
        );
        let _ = writeln!(
            out,
            "helios_shard_retries_total{{code=\"HD003\"}} {}",
            self.metrics
                .hd003_broadcast_retries_total
                .load(Ordering::Relaxed)
        );
    }
}
