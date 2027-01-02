//! Intelligent Sharding Engine (`PX-W09`, Phases `S0`–`S5`).
//!
//! Designed with zero hot-path overhead for unsharded deployments:
//! `ServerState::sharding` is `Option<Arc<ShardRuntime>>` (`None` when
//! `[sharding] enabled = false`), costing only an atomic branch prediction miss
//! = 0 on unsharded traffic.

pub mod advisor;
pub mod copy_split;
pub mod extractor;
pub mod handover;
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
pub use handover::{
    FinalizeRequest, HandoverError, HandoverManager, HandoverPhase, HandoverWaitOutcome,
    RangeHandover, RestoredOwnership, SlotRange,
};
pub use hash::{hdb_slot_v1, pg_hash_slot, KeyDatum, ShardHashMode};
pub use map::{
    parse_hd001_epoch, parse_hd001_redirect, parse_shard_error_fields, pick_home_shard,
    Hd001Reason, PlannedSlotMove, ShardBackendError, ShardMap, ShardMapSnapshot,
};
pub use merge::{
    check_unsupported_scatter_sql, execute_scatter_gather, merge_shard_results, MergedQueryResult,
    ScatterPlan,
};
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
    build_per_shard_inserts, build_per_shard_inserts_with_suffix, execute_binary_copy_split,
    execute_copy_split, renumber_shard_insert_params, split_copy_rows_by_shard,
    split_copy_rows_by_shard_with_mode, CopySplitTarget, FinalizeMove, RangeMoveFollower,
    ShardCopyRows, ShardParamStmt, ShardWriteOutcome, ShardingSqlError, TwoPhaseCoordinator,
    TwoPhaseFaultPoint,
};

use crate::backend::{BackendClient, BackendConfig, TlsMode};
use crate::config::{KeyFamily, ProxyConfig, ShardingConfig, TwoPhaseCommitMode};
use crate::switchover_buffer::SwitchoverGate;
use dashmap::DashMap;
use parking_lot::Mutex;
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Weak};
use std::time::Duration;
use uuid::Uuid;

/// Per-session shard control state stored out-of-band on [`ShardRuntime`] using
/// a `Weak` reference to avoid retaining dropped sessions or altering `ClientSession`.
#[derive(Default)]
pub struct SessionShardExtras {
    /// Saved pre-transaction `shard_override` when `SET LOCAL helios.shard` ran in a tx.
    pub saved_shard_override: Option<Option<String>>,
    /// Saved pre-transaction `tenant_override` when `SET LOCAL helios.tenant` ran in a tx.
    pub saved_tenant_override: Option<Option<String>>,
    /// Single-shard cursors declared in this session: normalized name -> `(shard_idx, addr)`.
    pub cursors: HashMap<String, (usize, String)>,
}

struct SessionShardEntry {
    owner: Weak<crate::server::ClientSession>,
    extras: SessionShardExtras,
}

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
    pub handover_finalized_total: AtomicU64,
    pub handover_aborts_total: AtomicU64,
    pub handover_timeouts_total: AtomicU64,
}

/// Top-level sharding coordinator held behind `Option<Arc<ShardRuntime>>` on `ServerState`.
pub struct ShardRuntime {
    pub config: ShardingConfig,
    pub map: Arc<ShardMap>,
    pub plans: RoutingPlanCache,
    pub two_phase: Arc<TwoPhaseCoordinator>,
    pub advisor: Arc<ShardAdvisor>,
    pub replication: Arc<ShardReplicationManager>,
    pub handover: Arc<HandoverManager>,
    pub metrics: ShardMetrics,
    session_extras: DashMap<Uuid, SessionShardEntry>,
    invalidate_cb: Mutex<Option<Arc<dyn Fn() + Send + Sync>>>,
    logged_nano_1pc_negotiation: AtomicBool,
}

impl ShardRuntime {
    pub fn new(config: ShardingConfig) -> Result<Self, String> {
        let log_cfg = write_coord::CoordLogConfig::from_sharding(&config);
        let two_phase =
            TwoPhaseCoordinator::with_config(config.two_phase_journal_dir.as_deref(), log_cfg)
                .map_err(|e| format!("failed to initialize 2PC journal: {e}"))?;
        let map = Arc::new(ShardMap::from_config(&config));
        let replication = Arc::new(ShardReplicationManager::from_snapshot(&map.snapshot()));
        let handover = Arc::new(HandoverManager::in_memory(map.version()));
        Ok(Self {
            config,
            map,
            plans: RoutingPlanCache::new(),
            two_phase: Arc::new(two_phase),
            advisor: Arc::new(ShardAdvisor::new()),
            replication,
            handover,
            metrics: ShardMetrics::default(),
            session_extras: DashMap::new(),
            invalidate_cb: Mutex::new(None),
            logged_nano_1pc_negotiation: AtomicBool::new(false),
        })
    }

    /// Mutate out-of-band sharding state for `session`, opportunistically pruning
    /// entries for disconnected sessions.
    pub fn with_session_extras_mut<R>(
        &self,
        session: &Arc<crate::server::ClientSession>,
        f: impl FnOnce(&mut SessionShardExtras) -> R,
    ) -> R {
        if self.session_extras.len() >= 64 {
            self.session_extras
                .retain(|_, entry| entry.owner.strong_count() > 0);
        }
        let mut entry =
            self.session_extras
                .entry(session.id)
                .or_insert_with(|| SessionShardEntry {
                    owner: Arc::downgrade(session),
                    extras: SessionShardExtras::default(),
                });
        f(&mut entry.extras)
    }

    /// Read out-of-band sharding state for `session` if present.
    pub fn with_session_extras<R>(
        &self,
        session_id: Uuid,
        f: impl FnOnce(&SessionShardExtras) -> R,
    ) -> Option<R> {
        self.session_extras.get(&session_id).map(|e| f(&e.extras))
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

    /// Attach a durable state file to the handover state machine, reloading any
    /// persisted confirmed slot ownership and in-flight handovers from disk.
    pub fn with_handover_state_path(mut self, path: impl Into<PathBuf>) -> Result<Self, String> {
        let (mgr, restored) = HandoverManager::with_state_path(path, self.map.version())
            .map_err(|e| format!("failed to load handover state: {e}"))?;
        if let Some(restored) = restored {
            self.map.restore_confirmed_ownership(
                &restored.shard_slots,
                &restored.shard_epochs,
                restored.confirmed_map_version,
                restored.active_handover_ranges,
            );
        }
        self.handover = Arc::new(mgr);
        Ok(self)
    }

    /// Re-arm `SwitchoverGate` from any persisted in-flight (`Holding` / `Cutover`)
    /// handovers after a process restart.
    pub fn rearm_handover_gate(&self, gate: &SwitchoverGate) {
        RangeMoveFollower::rearm_gate(gate, &self.handover);
    }

    /// Builder selecting the shard key canonicalization mode (`LegacyV1` default in 3.6.0;
    /// opt-in `StrictV2` via `[sharding] hash_mode = "strict_v2"`).
    pub fn with_hash_mode(self, mode: ShardHashMode) -> Self {
        self.map.set_hash_mode(mode);
        self
    }

    /// Resolve `KeyFamily::Auto` on hash-sharded tables from live backend column
    /// metadata (`hdb_shard_keys` on HeliosDB-Nano, `RowDescription` OID via
    /// `SELECT <col> FROM <table> LIMIT 0` on PostgreSQL) and apply them to the
    /// live [`ShardMap`]. Fails closed if any column cannot be resolved or if
    /// reachable shards disagree.
    pub async fn resolve_startup_key_families(
        &self,
        config: &ProxyConfig,
        tls_config: Arc<rustls::ClientConfig>,
    ) -> Result<usize, String> {
        let user = config
            .health
            .user
            .clone()
            .unwrap_or_else(|| config.topology.user.clone());
        let password = config
            .health
            .password
            .clone()
            .or_else(|| config.topology.password.clone())
            .or_else(|| std::env::var("PGPASSWORD").ok());
        let database = config
            .health
            .database
            .clone()
            .unwrap_or_else(|| config.topology.database.clone());
        let resolved = resolve_key_families_from_shards(
            &self.config,
            Some(&self.map),
            &user,
            password.as_deref(),
            Some(database.as_str()),
            config.backend_tls_mode(),
            tls_config,
            |addr| config.node_tls_sni(addr).map(str::to_string),
            Duration::from_millis(self.config.max_scatter_wait_ms.max(2000)),
        )
        .await?;
        let updated = self.map.apply_resolved_key_families(&resolved);
        for ((tbl, col), fam) in &resolved {
            tracing::info!(
                table = %tbl,
                column = %col,
                family = %map::key_family_label(*fam),
                "[sharding] resolved key_columns family = \"auto\" from backend schema"
            );
        }
        Ok(updated)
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

    /// Explicit `Idle -> Preparing` handover transition.
    pub fn prepare_handover(
        &self,
        from_shard: &str,
        to_shard: Option<&str>,
        start_slot: u16,
        end_slot: u16,
        reason: Option<&str>,
    ) -> Result<RangeHandover, HandoverError> {
        let range = SlotRange::new(start_slot, end_slot)?;
        RangeMoveFollower::prepare(
            &self.handover,
            &self.map,
            from_shard,
            to_shard,
            range,
            reason,
        )
    }

    /// Explicit `Preparing -> Holding` handover transition, engaging the slot-scoped
    /// switchover hold gate.
    pub fn begin_holding(
        &self,
        gate: &SwitchoverGate,
        start_slot: u16,
        end_slot: u16,
        expected_generation: Option<u64>,
    ) -> Result<RangeHandover, HandoverError> {
        let range = SlotRange::new(start_slot, end_slot)?;
        let rec = RangeMoveFollower::enter_holding(
            gate,
            &self.handover,
            &self.map,
            range,
            expected_generation,
        )?;
        self.metrics
            .handover_holds_total
            .fetch_add(1, Ordering::Relaxed);
        Ok(rec)
    }

    /// Explicit `Holding -> Cutover` handover transition.
    pub fn begin_cutover(
        &self,
        to_shard: &str,
        start_slot: u16,
        end_slot: u16,
        expected_generation: Option<u64>,
    ) -> Result<RangeHandover, HandoverError> {
        let range = SlotRange::new(start_slot, end_slot)?;
        RangeMoveFollower::enter_cutover(
            &self.handover,
            &self.map,
            to_shard,
            range,
            expected_generation,
        )
    }

    /// Explicit `Cutover -> Finalized` handover confirmation: persists the new
    /// ownership atomically, switches `ShardMap`, wakes held writers onto the new
    /// owner, releases the gate, and invalidates caches.
    pub fn finalize_handover(
        &self,
        gate: &SwitchoverGate,
        req: FinalizeMove<'_>,
    ) -> Result<RangeHandover, HandoverError> {
        let rec = RangeMoveFollower::finalize(gate, &self.handover, &self.map, req)?;
        self.metrics
            .handover_finalized_total
            .fetch_add(1, Ordering::Relaxed);
        self.invalidate_caches();
        Ok(rec)
    }

    /// Explicit `Preparing | Holding | Cutover -> Aborted` transition: preserves the
    /// old shard owner, wakes held writers back onto `from_shard`, releases the gate,
    /// and invalidates caches.
    pub fn abort_handover(
        &self,
        gate: &SwitchoverGate,
        start_slot: u16,
        end_slot: u16,
        expected_generation: Option<u64>,
        reason: Option<&str>,
    ) -> Result<RangeHandover, HandoverError> {
        let range = SlotRange::new(start_slot, end_slot)?;
        let rec = RangeMoveFollower::abort(
            gate,
            &self.handover,
            &self.map,
            range,
            expected_generation,
            reason,
        )?;
        self.metrics
            .handover_aborts_total
            .fetch_add(1, Ordering::Relaxed);
        self.invalidate_caches();
        Ok(rec)
    }

    /// Feed a backend `HD001` error into the handover state machine: fences map
    /// version/epoch monotonically and advances `Preparing -> Holding` if an active
    /// prepared move reports `handover` / `importing` / `exporting`.
    pub fn observe_hd001_signal(
        &self,
        gate: &SwitchoverGate,
        shard_id: &str,
        slot: Option<u16>,
        reason: Hd001Reason,
        map_version: Option<u64>,
        authority_epoch: Option<u64>,
    ) {
        if let Some(v) = map_version {
            self.handover.fence_map_version(v);
        }
        if let Some(ep) = authority_epoch {
            self.handover.fence_shard_epoch(shard_id, ep);
        }
        if let Some(s) = slot {
            if reason.is_transient_handover() {
                if let Some(active) = self.handover.active_for_slot(s) {
                    if active.phase == HandoverPhase::Preparing
                        && RangeMoveFollower::enter_holding(
                            gate,
                            &self.handover,
                            &self.map,
                            active.range,
                            Some(active.generation),
                        )
                        .is_ok()
                    {
                        self.metrics
                            .handover_holds_total
                            .fetch_add(1, Ordering::Relaxed);
                    }
                }
            }
        }
    }

    /// Feed a backend `HD002` pin-mismatch error into the handover state machine to
    /// fence older map versions and shard epochs monotonically.
    pub fn observe_hd002_signal(
        &self,
        shard_id: &str,
        map_version: Option<u64>,
        authority_epoch: Option<u64>,
    ) {
        if let Some(v) = map_version {
            self.handover.fence_map_version(v);
        }
        if let Some(ep) = authority_epoch {
            self.handover.fence_shard_epoch(shard_id, ep);
        }
    }

    /// Two-step handover hold entry used by `POST /api/sharding/map` (`action = "begin_handover"`).
    /// Drives `Idle -> Preparing -> Holding` (or `Preparing -> Holding` if already prepared)
    /// through the durable handover state machine and returns the monotonic generation.
    pub fn begin_handover(
        &self,
        gate: &SwitchoverGate,
        shard_id: &str,
        start_slot: u16,
        end_slot: u16,
    ) -> Option<u64> {
        let range = SlotRange::new(start_slot, end_slot).ok()?;
        let needs_prepare = match self.handover.get(range) {
            Some(existing) if existing.phase == HandoverPhase::Preparing => {
                if existing.from_shard != shard_id {
                    return None;
                }
                false
            }
            Some(existing) if existing.phase.is_in_flight() => return None,
            _ => true,
        };
        let expected_gen = if needs_prepare {
            let prep = RangeMoveFollower::prepare(
                &self.handover,
                &self.map,
                shard_id,
                None,
                range,
                Some("begin_handover"),
            )
            .ok()?;
            Some(prep.generation)
        } else {
            self.handover.get(range).map(|r| r.generation)
        };
        let held =
            RangeMoveFollower::enter_holding(gate, &self.handover, &self.map, range, expected_gen)
                .ok()?;
        self.metrics
            .handover_holds_total
            .fetch_add(1, Ordering::Relaxed);
        Some(held.generation)
    }

    /// Two-step handover completion used by `POST /api/sharding/map` (`action = "complete_move"`).
    /// Steps the range legally through any remaining intermediate phases up to
    /// `Cutover -> Finalized`, persists atomically, updates `ShardMap`, releases held
    /// writes onto `to_shard`, and invalidates caches.
    pub fn complete_move(
        &self,
        gate: &SwitchoverGate,
        from_shard: &str,
        to_shard: &str,
        start_slot: u16,
        end_slot: u16,
    ) -> Result<u64, String> {
        let range = SlotRange::new(start_slot, end_slot).map_err(|e| e.to_string())?;
        let existing = self.handover.get(range);
        let cur_phase = match &existing {
            Some(rec) if rec.phase.is_in_flight() => {
                if rec.from_shard != from_shard {
                    return Err(HandoverError::SourceShardMismatch {
                        range,
                        expected: rec.from_shard.clone(),
                        actual: from_shard.to_string(),
                    }
                    .to_string());
                }
                rec.phase
            }
            _ => HandoverPhase::Idle,
        };

        let mut last_gen = existing
            .as_ref()
            .filter(|r| r.phase.is_in_flight())
            .map(|r| r.generation);

        if cur_phase == HandoverPhase::Idle {
            let prep = RangeMoveFollower::prepare(
                &self.handover,
                &self.map,
                from_shard,
                Some(to_shard),
                range,
                Some("complete_move"),
            )
            .map_err(|e| e.to_string())?;
            last_gen = Some(prep.generation);
        }
        if matches!(cur_phase, HandoverPhase::Idle | HandoverPhase::Preparing) {
            let held =
                RangeMoveFollower::enter_holding(gate, &self.handover, &self.map, range, last_gen)
                    .map_err(|e| e.to_string())?;
            last_gen = Some(held.generation);
        }
        if matches!(
            cur_phase,
            HandoverPhase::Idle | HandoverPhase::Preparing | HandoverPhase::Holding
        ) {
            let cut = RangeMoveFollower::enter_cutover(
                &self.handover,
                &self.map,
                to_shard,
                range,
                last_gen,
            )
            .map_err(|e| e.to_string())?;
            last_gen = Some(cut.generation);
        }

        let finalized = RangeMoveFollower::finalize(
            gate,
            &self.handover,
            &self.map,
            FinalizeMove {
                to_shard,
                range,
                expected_generation: last_gen,
                confirmed_map_version: None,
                confirmed_authority_epoch: None,
            },
        )
        .map_err(|e| e.to_string())?;

        self.metrics
            .handover_finalized_total
            .fetch_add(1, Ordering::Relaxed);
        self.invalidate_caches();
        Ok(finalized.map_version)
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
        let _ = writeln!(
            out,
            "# HELP helios_shard_handover_active_ranges Active in-flight slot range handovers"
        );
        let _ = writeln!(out, "# TYPE helios_shard_handover_active_ranges gauge");
        let _ = writeln!(
            out,
            "helios_shard_handover_active_ranges {}",
            self.handover.active_ranges().len()
        );
        let _ = writeln!(
            out,
            "# HELP helios_shard_handover_generation Monotonic slot handover state-machine generation"
        );
        let _ = writeln!(out, "# TYPE helios_shard_handover_generation gauge");
        let _ = writeln!(
            out,
            "helios_shard_handover_generation {}",
            self.handover.monotonic_generation()
        );
        let _ = writeln!(
            out,
            "helios_shard_handover_holds_total {}",
            self.metrics.handover_holds_total.load(Ordering::Relaxed)
        );
        let _ = writeln!(
            out,
            "helios_shard_handover_finalized_total {}",
            self.metrics
                .handover_finalized_total
                .load(Ordering::Relaxed)
        );
        let _ = writeln!(
            out,
            "helios_shard_handover_aborts_total {}",
            self.metrics.handover_aborts_total.load(Ordering::Relaxed)
        );
        let _ = writeln!(
            out,
            "helios_shard_handover_timeouts_total {}",
            self.metrics.handover_timeouts_total.load(Ordering::Relaxed)
        );
    }
}

fn quote_probe_table_sql(raw: &str) -> Result<String, String> {
    let parts: Vec<String> = raw
        .split('.')
        .map(|seg| seg.trim().trim_matches('"'))
        .filter(|seg| !seg.is_empty())
        .map(|seg| format!("\"{}\"", seg.replace('"', "\"\"")))
        .collect();
    if parts.is_empty() {
        return Err(format!("invalid empty shard table name {raw:?}"));
    }
    Ok(parts.join("."))
}

fn quote_probe_ident_sql(raw: &str) -> String {
    format!("\"{}\"", raw.trim().trim_matches('"').replace('"', "\"\""))
}

/// Probe configured shard primaries to resolve `KeyFamily::Auto` on hash-sharded
/// tables (`HdbSlotV1` / `PgHash`).
///
/// - On HeliosDB-Nano (`server_version` contains `heliosdb`), queries
///   `SELECT table_schema, table_name, column_name, key_family FROM hdb_shard_keys`,
///   falling back to `SELECT "<col>" FROM <table> LIMIT 0` if the table is not
///   listed in `hdb_shard_keys`.
/// - On PostgreSQL, runs `SELECT "<col>" FROM <table> LIMIT 0` and maps
///   `RowDescription.columns[0].type_oid` via [`map::pg_oid_to_key_family`].
/// - Fails closed with a clear error when any `hash` + `auto` column cannot be
///   resolved or when two reachable shards disagree on its family.
#[allow(clippy::too_many_arguments)]
pub async fn resolve_key_families_from_shards<F>(
    cfg: &ShardingConfig,
    map: Option<&ShardMap>,
    user: &str,
    password: Option<&str>,
    database: Option<&str>,
    tls_mode: TlsMode,
    tls_config: Arc<rustls::ClientConfig>,
    sni_for: F,
    timeout: Duration,
) -> Result<HashMap<(String, String), KeyFamily>, String>
where
    F: Fn(&str) -> Option<String>,
{
    let mut needed: Vec<(String, String, String, Option<String>)> = Vec::new();
    for tbl in &cfg.tables {
        if tbl.class != crate::config::TableShardClass::Sharded {
            continue;
        }
        let func = tbl.function.unwrap_or(cfg.default_function);
        if !matches!(
            func,
            crate::config::ShardFunction::HdbSlotV1 | crate::config::ShardFunction::PgHash
        ) {
            continue;
        }
        let norm_tbl = map::normalize_ident(&tbl.name);
        let schema_hint = map::extract_schema_name(&tbl.name);
        for kc in &tbl.key_columns {
            if kc.family == KeyFamily::Auto {
                let norm_col = map::normalize_ident(&kc.name);
                if !needed
                    .iter()
                    .any(|(nt, nc, _, _)| nt == &norm_tbl && nc == &norm_col)
                {
                    needed.push((
                        norm_tbl.clone(),
                        norm_col,
                        tbl.name.clone(),
                        schema_hint.clone(),
                    ));
                }
            }
        }
    }
    if needed.is_empty() {
        return Ok(HashMap::new());
    }
    if user.trim().is_empty() {
        let cols: Vec<String> = needed
            .iter()
            .map(|(t, c, _, _)| format!("{t}.{c}"))
            .collect();
        return Err(format!(
            "cannot resolve [sharding] hash key column family = \"auto\" for [{}]: \
             no backend credentials configured (set [health] user/database or specify \
             explicit family = \"text\" / \"integer\" / etc. in [[sharding.tables.key_columns]])",
            cols.join(", ")
        ));
    }

    let mut resolved: HashMap<(String, String), (KeyFamily, String, &'static str)> = HashMap::new();
    let mut errors_by_key: HashMap<(String, String), Vec<String>> = HashMap::new();
    let mut reachable_shards = 0usize;

    for shard in &cfg.shards {
        let Some((host, port_str)) = shard.primary.rsplit_once(':') else {
            for (t, c, _, _) in &needed {
                errors_by_key
                    .entry((t.clone(), c.clone()))
                    .or_default()
                    .push(format!(
                        "{}: invalid primary address {:?}",
                        shard.id, shard.primary
                    ));
            }
            continue;
        };
        let Ok(port) = port_str.parse::<u16>() else {
            for (t, c, _, _) in &needed {
                errors_by_key
                    .entry((t.clone(), c.clone()))
                    .or_default()
                    .push(format!("{}: invalid port in {:?}", shard.id, shard.primary));
            }
            continue;
        };
        let bcfg = BackendConfig {
            host: host.to_string(),
            port,
            user: user.to_string(),
            password: password.map(str::to_string),
            database: database
                .filter(|d| !d.trim().is_empty())
                .map(str::to_string),
            application_name: Some("heliosdb-proxy-shard-probe".into()),
            tls_mode,
            connect_timeout: timeout,
            query_timeout: timeout,
            tls_config: tls_config.clone(),
        };
        let sni = sni_for(&bcfg.address());
        let mut client = match BackendClient::connect_with_sni(&bcfg, sni.as_deref()).await {
            Ok(c) => c,
            Err(e) => {
                for (t, c, _, _) in &needed {
                    errors_by_key
                        .entry((t.clone(), c.clone()))
                        .or_default()
                        .push(format!(
                            "{} ({}): connect failed: {e}",
                            shard.id, shard.primary
                        ));
                }
                continue;
            }
        };
        reachable_shards += 1;

        let server_version = client
            .server_parameters
            .get("server_version")
            .cloned()
            .unwrap_or_default();
        let is_nano = crate::protocol::contains_ci(&server_version, "heliosdb");
        if let (Some(m), false) = (map, server_version.is_empty()) {
            m.observe_parameter_status(&shard.primary, "server_version", &server_version);
        }

        // On HeliosDB-Nano, read canonical declared families from `hdb_shard_keys`.
        let mut nano_rows: HashMap<(Option<String>, String, String), String> = HashMap::new();
        let mut nano_by_tbl: HashMap<(String, String), String> = HashMap::new();
        if is_nano {
            match client
                .simple_query(
                    "SELECT table_schema, table_name, column_name, key_family FROM hdb_shard_keys",
                )
                .await
            {
                Ok(res) => {
                    for row in res.rows {
                        let schema = row
                            .first()
                            .and_then(|v| v.as_str())
                            .map(|s| s.trim().to_ascii_lowercase());
                        let tbl = row
                            .get(1)
                            .and_then(|v| v.as_str())
                            .map(map::normalize_ident)
                            .unwrap_or_default();
                        let col = row
                            .get(2)
                            .and_then(|v| v.as_str())
                            .map(map::normalize_ident)
                            .unwrap_or_default();
                        let fam = row
                            .get(3)
                            .and_then(|v| v.as_str())
                            .map(|s| s.trim().to_string())
                            .unwrap_or_default();
                        if !tbl.is_empty() && !col.is_empty() {
                            nano_rows.insert((schema, tbl.clone(), col.clone()), fam.clone());
                            nano_by_tbl.entry((tbl, col)).or_insert(fam);
                        }
                    }
                }
                Err(e) => {
                    tracing::debug!(
                        shard = %shard.id,
                        error = %e,
                        "[sharding] hdb_shard_keys query failed on Nano shard; falling back to LIMIT 0 OID probe"
                    );
                }
            }
        }

        for (norm_tbl, norm_col, raw_tbl, schema_hint) in &needed {
            let key = (norm_tbl.clone(), norm_col.clone());
            let mut found: Option<(KeyFamily, &'static str)> = None;

            if is_nano {
                let nano_fam = schema_hint
                    .as_ref()
                    .and_then(|sh| {
                        nano_rows.get(&(Some(sh.clone()), norm_tbl.clone(), norm_col.clone()))
                    })
                    .or_else(|| nano_by_tbl.get(&key));
                if let Some(raw_fam) = nano_fam {
                    match map::parse_nano_key_family(raw_fam) {
                        Some(fam) => found = Some((fam, "hdb_shard_keys")),
                        None => {
                            client.close().await;
                            return Err(format!(
                                "cannot resolve [sharding] key column {norm_tbl}.{norm_col} on Nano shard {}: \
                                 unsupported hdb_shard_keys.key_family {raw_fam:?}; set an explicit \
                                 family in [[sharding.tables.key_columns]]",
                                shard.id
                            ));
                        }
                    }
                }
            }

            if found.is_none() {
                let tbl_sql = match quote_probe_table_sql(raw_tbl) {
                    Ok(q) => q,
                    Err(e) => {
                        client.close().await;
                        return Err(e);
                    }
                };
                let col_sql = quote_probe_ident_sql(norm_col);
                let sql = format!("SELECT {col_sql} FROM {tbl_sql} LIMIT 0");
                match client.simple_query(&sql).await {
                    Ok(res) => match res.columns.first() {
                        Some(col_meta) => match map::pg_oid_to_key_family(col_meta.type_oid) {
                            Some(fam) => found = Some((fam, "RowDescription OID")),
                            None => {
                                client.close().await;
                                return Err(format!(
                                    "cannot resolve [sharding] key column {norm_tbl}.{norm_col} on shard {}: \
                                     unsupported PostgreSQL type OID {}; set an explicit family in \
                                     [[sharding.tables.key_columns]]",
                                    shard.id, col_meta.type_oid
                                ));
                            }
                        },
                        None => {
                            errors_by_key
                                .entry(key.clone())
                                .or_default()
                                .push(format!("{}: LIMIT 0 returned no column metadata", shard.id));
                        }
                    },
                    Err(e) => {
                        errors_by_key
                            .entry(key.clone())
                            .or_default()
                            .push(format!("{}: {sql} failed: {e}", shard.id));
                    }
                }
            }

            if let Some((fam, src)) = found {
                if let Some((prev_fam, prev_shard, prev_src)) = resolved.get(&key) {
                    if *prev_fam != fam {
                        client.close().await;
                        return Err(format!(
                            "conflicting shard key type for {norm_tbl}.{norm_col} across shards: \
                             {prev_shard} ({prev_src}) reports {}, but {} ({src}) reports {}; \
                             fix schema drift or set explicit family in [[sharding.tables.key_columns]]",
                            map::key_family_label(*prev_fam),
                            shard.id,
                            map::key_family_label(fam)
                        ));
                    }
                } else {
                    resolved.insert(key, (fam, shard.id.clone(), src));
                }
            }
        }

        client.close().await;
    }

    let mut missing = Vec::new();
    for (norm_tbl, norm_col, _, _) in &needed {
        let key = (norm_tbl.clone(), norm_col.clone());
        if !resolved.contains_key(&key) {
            let detail = errors_by_key
                .get(&key)
                .map(|v| v.join("; "))
                .unwrap_or_else(|| "no shard returned metadata".to_string());
            missing.push(format!("{norm_tbl}.{norm_col} ({detail})"));
        }
    }
    if !missing.is_empty() {
        return Err(format!(
            "cannot resolve [sharding] hash key column(s) with family = \"auto\" \
             ({reachable_shards}/{} shard(s) reachable): {}; configure [health] user/database \
             credentials so startup can inspect the schema, ensure the table exists on a shard, \
             or set an explicit family = \"text\" / \"integer\" / etc. in [[sharding.tables.key_columns]]",
            cfg.shards.len(),
            missing.join(" | ")
        ));
    }

    Ok(resolved
        .into_iter()
        .map(|(k, (fam, _, _))| (k, fam))
        .collect())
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
