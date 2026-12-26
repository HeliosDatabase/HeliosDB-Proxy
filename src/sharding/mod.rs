//! Intelligent Sharding Engine (`PX-W09`, Phases `S0`–`S5`).
//!
//! Designed with zero hot-path overhead for unsharded deployments:
//! `ServerState::sharding` is `Option<Arc<ShardRuntime>>` (`None` when
//! `[sharding] enabled = false`), costing only an atomic branch prediction miss
//! = 0 on unsharded traffic.

pub mod advisor;
pub mod copy_split;
pub mod extractor;
pub mod hash;
pub mod map;
pub mod merge;
pub mod pg_binary;
pub mod replication;
pub mod stream_merge;
pub mod write_coord;

pub use advisor::ShardAdvisor;
pub use copy_split::{
    build_shard_copy_sql, encode_binary_copy_tuple, extract_copy_error_line,
    make_binary_copy_header, parse_copy_format, split_binary_copy_by_shard, BinaryShardCopyStream,
    CopyFormat, RoutedCopyRow, ShardRowMap, StreamingCopyConfig, StreamingCopySplitter,
    COPY_STREAM_FLUSH_BYTES, PG_BINARY_COPY_SIGNATURE, PG_BINARY_COPY_TRAILER,
};
pub use extractor::{BindValue, RoutePlan, RouteReason, RoutingPlanCache};
pub use hash::{hdb_slot_v1, pg_hash_slot, KeyDatum, ShardHashMode};
pub use map::{
    parse_hd001_redirect, parse_shard_error_fields, pick_home_shard, ShardBackendError, ShardMap,
    ShardMapSnapshot,
};
pub use merge::{execute_scatter_gather, merge_shard_results, MergedQueryResult, ScatterPlan};
pub use pg_binary::{
    array_elem_oid, cmp_pg_text, decode_binary_array_payload, decode_binary_to_text,
    encode_binary_array_payload, parse_pg_array_text, parse_pg_date_days,
    parse_pg_timestamp_micros, put_binary_cell, supports_binary_oid, NumericSign, PgArray,
    PgInterval, PgNumeric, PgTimeTz,
};
pub use replication::{
    ShardGroupReplicationStatus, ShardMemberProbe, ShardMemberRole, ShardMemberState,
    ShardPollOutcome, ShardReplicationConfig, ShardReplicationGroup, ShardReplicationManager,
};
pub use stream_merge::{
    stream_merge_shards, MergeMemoryTracker, MergeRowSink, PgWireRowSink, PgWireShardStream,
    ShardRowSource, ShardStreamError, StreamMergeError, StreamMergeStats, VecRowSink, VecRowSource,
};
pub use write_coord::{
    build_per_shard_inserts, execute_binary_copy_split, execute_copy_split,
    split_copy_rows_by_shard, split_copy_rows_by_shard_with_mode, CopySplitTarget,
    RangeMoveFollower, ShardCopyRows, ShardingSqlError, TwoPhaseCoordinator, TwoPhaseFaultPoint,
};

use crate::backend::{BackendConfig, TlsMode};
use crate::config::{ShardingConfig, TwoPhaseCommitMode};
use crate::switchover_buffer::SwitchoverGate;
use parking_lot::Mutex;
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

/// Metrics exported to `/metrics/prometheus` when `[sharding]` is enabled.
#[derive(Debug, Default)]
pub struct ShardMetrics {
    pub requests_total: AtomicU64,
    pub fanout_queries_total: AtomicU64,
    pub replica_reads_total: AtomicU64,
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
    pub replication: Arc<ShardReplicationManager>,
    pub metrics: ShardMetrics,
    handover_gen: Mutex<Option<(String, u16, u16, u64)>>,
    invalidate_cb: Mutex<Option<Arc<dyn Fn() + Send + Sync>>>,
    logged_nano_1pc_negotiation: AtomicBool,
}

impl ShardRuntime {
    pub fn new(config: ShardingConfig) -> Result<Self, String> {
        let two_phase = TwoPhaseCoordinator::new(config.two_phase_journal_dir.as_deref())
            .map_err(|e| format!("failed to initialize 2PC journal: {e}"))?;
        let map = Arc::new(ShardMap::from_config(&config));
        let replication = Arc::new(ShardReplicationManager::from_snapshot(&map.snapshot()));
        Ok(Self {
            config,
            map,
            plans: RoutingPlanCache::new(),
            two_phase: Arc::new(two_phase),
            advisor: Arc::new(ShardAdvisor::new()),
            replication,
            metrics: ShardMetrics::default(),
            handover_gen: Mutex::new(None),
            invalidate_cb: Mutex::new(None),
            logged_nano_1pc_negotiation: AtomicBool::new(false),
        })
    }

    /// Builder selecting the fixed home shard for unlisted tables, sequences, and
    /// advisory locks (`None` selects the shard with the lowest ID).
    pub fn with_home_shard(self, home_shard: Option<&str>) -> Result<Self, String> {
        self.map.set_home_shard(home_shard)?;
        Ok(self)
    }

    /// Update the fixed home shard preference on the live shard map.
    pub fn set_home_shard(&self, home_shard: Option<&str>) -> Result<(), String> {
        self.map.set_home_shard(home_shard)
    }

    /// Effective home shard ID (`None` only when no shards are configured).
    pub fn home_shard_id(&self) -> Option<String> {
        self.map.snapshot().home().map(|s| s.id.clone())
    }

    /// Builder configuring per-shard replication group polling and conflict policy.
    pub fn with_replication_config(self, cfg: ShardReplicationConfig) -> Self {
        self.replication.set_config(cfg);
        self
    }

    /// Builder selecting the shard key canonicalization mode (`LegacyV1` default in 3.6.0;
    /// opt-in `StrictV2` via `[sharding] hash_mode = "strict_v2"`).
    pub fn with_hash_mode(self, mode: ShardHashMode) -> Self {
        self.map.set_hash_mode(mode);
        self
    }

    /// Update the active shard key canonicalization mode on the live shard map snapshot.
    pub fn set_hash_mode(&self, mode: ShardHashMode) {
        self.map.set_hash_mode(mode);
    }

    /// Active shard key canonicalization mode.
    pub fn hash_mode(&self) -> ShardHashMode {
        self.map.hash_mode()
    }

    fn note_nano_1pc_negotiation(&self) {
        if !self
            .logged_nano_1pc_negotiation
            .swap(true, Ordering::Relaxed)
        {
            tracing::info!(
                "[sharding] HeliosDB-Nano shards detected without SQL PREPARE TRANSACTION; \
                 auto-negotiating atomic-per-shard 1PC execution (set two_phase_commit_mode = \"on\" \
                 to fail fast instead)"
            );
        }
    }

    /// Resolve whether 2PC (`PREPARE TRANSACTION`) should be used for target shard indices.
    pub fn resolve_two_phase_for_shards(
        &self,
        indices: &[usize],
    ) -> Result<bool, (&'static str, String)> {
        match self.config.resolved_two_phase_mode() {
            TwoPhaseCommitMode::Off => Ok(false),
            TwoPhaseCommitMode::Auto => {
                let snap = self.map.snapshot();
                let lacks_2pc = indices
                    .iter()
                    .filter_map(|&idx| snap.shards.get(idx))
                    .any(|s| s.is_nano && !s.supports_2pc);
                if lacks_2pc {
                    self.note_nano_1pc_negotiation();
                    Ok(false)
                } else {
                    Ok(true)
                }
            }
            TwoPhaseCommitMode::On => {
                let snap = self.map.snapshot();
                if let Some(shard) = indices
                    .iter()
                    .filter_map(|&idx| snap.shards.get(idx))
                    .find(|s| s.is_nano && !s.supports_2pc)
                {
                    Err((
                        "0A000",
                        format!(
                            "HeliosDB-Nano shard {:?} does not support SQL PREPARE TRANSACTION; \
                             set [sharding] two_phase_commit_mode = \"auto\" or two_phase_commit = false",
                            shard.id
                        ),
                    ))
                } else {
                    Ok(true)
                }
            }
        }
    }

    /// Resolve whether 2PC (`PREPARE TRANSACTION`) should be used for target shard addresses.
    pub fn resolve_two_phase_for_addrs(
        &self,
        addrs: &[String],
    ) -> Result<bool, (&'static str, String)> {
        let snap = self.map.snapshot();
        let indices: Vec<usize> = addrs
            .iter()
            .filter_map(|addr| snap.addr_to_shard.get(addr).copied())
            .collect();
        self.resolve_two_phase_for_shards(&indices)
    }

    /// Effective 2PC status string surfaced by `/api/sharding/status` and `top`.
    pub fn effective_two_phase_label(&self) -> &'static str {
        let snap = self.map.snapshot();
        let any_lacks_2pc = snap.shards.iter().any(|s| s.is_nano && !s.supports_2pc);
        match self.config.resolved_two_phase_mode() {
            TwoPhaseCommitMode::Off => "off",
            TwoPhaseCommitMode::Auto if any_lacks_2pc => "auto_1pc_nano",
            TwoPhaseCommitMode::Auto => "2pc",
            TwoPhaseCommitMode::On => "strict_2pc",
        }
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
        for &idx in indices {
            let Some(s) = snap.shards.get(idx) else {
                continue;
            };
            let login = self.backend_config(
                &s.primary,
                user,
                password,
                database,
                tls_mode,
                tls_config.clone(),
            );
            if let Some(login) = login {
                out.insert(idx, (s.id.clone(), login));
            }
        }
        out
    }

    /// How to reach the shard node at `addr` with this login; `None` when
    /// `addr` is not `host:port`.
    pub(crate) fn backend_config(
        &self,
        addr: &str,
        user: &str,
        password: Option<&str>,
        database: Option<&str>,
        tls_mode: TlsMode,
        tls_config: Arc<rustls::ClientConfig>,
    ) -> Option<BackendConfig> {
        let (host, port) = addr.rsplit_once(':')?;
        let timeout = Duration::from_millis(self.config.max_scatter_wait_ms.max(100));
        Some(BackendConfig {
            host: host.to_string(),
            port: port.parse().ok()?,
            user: user.to_string(),
            password: password.map(str::to_string),
            database: database.map(str::to_string),
            application_name: Some("heliosdb-proxy-shard".into()),
            tls_mode,
            connect_timeout: timeout,
            query_timeout: timeout,
            tls_config,
        })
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
            "# HELP helios_shard_replica_reads_total Sharded reads offloaded to shard standbys/replicas"
        );
        let _ = writeln!(out, "# TYPE helios_shard_replica_reads_total counter");
        let _ = writeln!(
            out,
            "helios_shard_replica_reads_total {}",
            self.metrics.replica_reads_total.load(Ordering::Relaxed)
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
        self.replication.format_prometheus(out);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::ShardGroupConfig;

    fn mk_runtime(two_phase: bool, mode: Option<TwoPhaseCommitMode>) -> ShardRuntime {
        let cfg = ShardingConfig {
            enabled: true,
            two_phase_commit: two_phase,
            two_phase_commit_mode: mode,
            shards: vec![ShardGroupConfig {
                id: "s0".into(),
                primary: "127.0.0.1:5431".into(),
                slot_ranges: vec![(0, 16383)],
                ..Default::default()
            }],
            ..Default::default()
        };
        ShardRuntime::new(cfg).unwrap()
    }

    #[test]
    fn resolve_two_phase_negotiates_nano_auto_and_strict_on() {
        let rt_auto = mk_runtime(true, None);
        // PG backend with hdb_shard_id mock param keeps 2PC enabled.
        rt_auto
            .map
            .observe_parameter_status("127.0.0.1:5431", "server_version", "18.4");
        rt_auto
            .map
            .observe_parameter_status("127.0.0.1:5431", "hdb_shard_id", "s0");
        assert_eq!(rt_auto.resolve_two_phase_for_shards(&[0]), Ok(true));
        assert_eq!(rt_auto.effective_two_phase_label(), "2pc");

        // Real HeliosDB-Nano backend auto-negotiates 1PC atomic-per-shard.
        rt_auto.map.observe_parameter_status(
            "127.0.0.1:5431",
            "server_version",
            "16.0 (HeliosDB Nano 5.0.0)",
        );
        assert_eq!(rt_auto.resolve_two_phase_for_shards(&[0]), Ok(false));
        assert_eq!(rt_auto.effective_two_phase_label(), "auto_1pc_nano");

        let rt_strict = mk_runtime(true, Some(TwoPhaseCommitMode::On));
        rt_strict.map.observe_parameter_status(
            "127.0.0.1:5431",
            "server_version",
            "16.0 (HeliosDB Nano 5.0.0)",
        );
        let err = rt_strict.resolve_two_phase_for_shards(&[0]).unwrap_err();
        assert_eq!(err.0, "0A000");

        let rt_off = mk_runtime(false, Some(TwoPhaseCommitMode::Off));
        assert_eq!(rt_off.resolve_two_phase_for_shards(&[0]), Ok(false));
        assert_eq!(rt_off.effective_two_phase_label(), "off");
    }
}
