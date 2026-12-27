//! Wave 2 Row 27: Durable slot-range handover state machine, 100-move crash/restart
//! fault-injection simulation, PG-wire timer-expiry/confirm/abort/timeout enforcement,
//! and HD001–HD003 recovery drills (plus ready-to-run `#[ignore]` live Nano drill).

#[path = "common_tmp.rs"]
mod common_tmp;

use heliosdb_proxy::config::{
    KeyFamily, ProxyConfig, ShardFunction, ShardGroupConfig, ShardKeyColumn, ShardedTableConfig,
    ShardingConfig, TableShardClass,
};
use heliosdb_proxy::server::ProxyServer;
use heliosdb_proxy::sharding::{
    hdb_slot_v1, FinalizeMove, HandoverError, HandoverPhase, HandoverWaitOutcome, KeyDatum,
    ShardRuntime, SlotRange,
};
use heliosdb_proxy::switchover_buffer::{BufferConfig, HoldError, SwitchoverGate};
use parking_lot::Mutex;
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

// =============================================================================
// Part 1: 100-Move Deterministic Fault-Injection Test with Crash/Restart
// =============================================================================

#[derive(Debug, Clone)]
struct WriteRecord {
    shard: String,
    map_version: u64,
    phase_at_dispatch: HandoverPhase,
    cluster_owner_at_receipt: String,
    cluster_version_at_receipt: u64,
}

struct MockClusterInner {
    owner: String,
    map_version: u64,
    /// True once `Holding` begins for the current move until `Finalized` or `Aborted`.
    holding_active: bool,
    /// The old owner during an active move.
    old_owner: Option<String>,
    /// Writes accepted per write_id (must be length 1 for every acknowledged write).
    accepted: BTreeMap<u64, Vec<WriteRecord>>,
    /// Any violation where a write dispatched after `Holding` reached the old owner
    /// on a non-aborted move.
    old_owner_violations: Vec<String>,
    /// Disjoint-slot writes completed unblocked during moves.
    disjoint_writes: u64,
}

struct MockShardCluster {
    inner: Mutex<MockClusterInner>,
}

enum ClusterWriteResult {
    Ack {
        shard: String,
        map_version: u64,
    },
    /// Simulates Nano rejecting an already-in-flight write that arrived at the old
    /// shard right as the shard entered `Holding` (not acknowledged; writer retries).
    Hd001Handover,
}

impl MockShardCluster {
    fn new(initial_owner: &str, initial_version: u64) -> Self {
        Self {
            inner: Mutex::new(MockClusterInner {
                owner: initial_owner.to_string(),
                map_version: initial_version,
                holding_active: false,
                old_owner: None,
                accepted: BTreeMap::new(),
                old_owner_violations: Vec::new(),
                disjoint_writes: 0,
            }),
        }
    }

    fn begin_holding_barrier(&self, old_owner: &str) {
        let mut g = self.inner.lock();
        g.holding_active = true;
        g.old_owner = Some(old_owner.to_string());
    }

    fn commit_cutover(&self, new_owner: &str, new_version: u64) {
        let mut g = self.inner.lock();
        g.owner = new_owner.to_string();
        g.map_version = new_version;
        g.holding_active = false;
        g.old_owner = None;
    }

    fn abort_move(&self) {
        let mut g = self.inner.lock();
        g.holding_active = false;
        g.old_owner = None;
    }

    fn deliver_migrating_write(
        &self,
        write_id: u64,
        target_shard: &str,
        routed_version: u64,
        dispatched_phase: HandoverPhase,
        saw_holding_active: bool,
    ) -> ClusterWriteResult {
        let mut g = self.inner.lock();
        if g.holding_active {
            if g.old_owner.as_deref() == Some(target_shard) {
                if saw_holding_active {
                    let cluster_ver = g.map_version;
                    g.old_owner_violations.push(format!(
                        "write {write_id} reached old owner {target_shard} AFTER Holding began \
                         (routed_version={routed_version}, cluster_version={cluster_ver})"
                    ));
                }
                return ClusterWriteResult::Hd001Handover;
            }
            return ClusterWriteResult::Hd001Handover;
        }
        if target_shard != g.owner || routed_version != g.map_version {
            // Stale-map write raced with cutover completion; backend refuses with HD001.
            return ClusterWriteResult::Hd001Handover;
        }
        let rec = WriteRecord {
            shard: target_shard.to_string(),
            map_version: routed_version,
            phase_at_dispatch: dispatched_phase,
            cluster_owner_at_receipt: g.owner.clone(),
            cluster_version_at_receipt: g.map_version,
        };
        g.accepted.entry(write_id).or_default().push(rec);
        ClusterWriteResult::Ack {
            shard: target_shard.to_string(),
            map_version: routed_version,
        }
    }

    fn deliver_disjoint_write(&self) {
        self.inner.lock().disjoint_writes += 1;
    }
}

fn two_shard_config() -> ShardingConfig {
    ShardingConfig {
        enabled: true,
        default_function: ShardFunction::HdbSlotV1,
        shards: vec![
            ShardGroupConfig {
                id: "s0".into(),
                primary: "127.0.0.1:15431".into(),
                slot_ranges: vec![(0, 8191)],
                ..Default::default()
            },
            ShardGroupConfig {
                id: "s1".into(),
                primary: "127.0.0.1:15432".into(),
                slot_ranges: vec![(8192, 16383)],
                ..Default::default()
            },
        ],
        tables: vec![ShardedTableConfig {
            name: "orders".into(),
            class: TableShardClass::Sharded,
            key_columns: vec![ShardKeyColumn {
                name: "tenant_id".into(),
                family: KeyFamily::Text,
            }],
            ..Default::default()
        }],
        ..Default::default()
    }
}

fn short_timer_gate(max_hold_ms: u64) -> Arc<SwitchoverGate> {
    Arc::new(SwitchoverGate::new(BufferConfig {
        buffer_timeout: Duration::from_millis(max_hold_ms),
        max_buffered_queries: 1024,
        ..Default::default()
    }))
}

#[derive(Clone)]
struct LiveRuntimeHandle {
    runtime: Arc<ShardRuntime>,
    gate: Arc<SwitchoverGate>,
    /// Monotonic counter bumped whenever the orchestrator enters Holding on a move
    /// (lets writers prove they never leak to the old owner once Holding is entered).
    holding_epoch: Arc<AtomicU64>,
    /// Signalled when this proxy instance simulates a `kill -9` crash so parked
    /// writers drop the dead handle and reconnect to the restarted runtime.
    crashed_flag: Arc<AtomicBool>,
    crashed_notify: Arc<tokio::sync::Notify>,
}

/// Deterministic fault-injection test:
/// - Moves slot range `0..=1023` 100 times (`80` Finalized + `20` Aborted) under
///   6 concurrent writers (migrating slot `500` + disjoint slot `12000`).
/// - Configures a short `SwitchoverGate` timer (`max_hold_ms = 12ms`) and sleeps past
///   it during `Holding` so the gate timer expires repeatedly while moves are in flight.
/// - Drops `ShardRuntime` + `SwitchoverGate` and reloads state from disk at EVERY
///   lifecycle phase (`Preparing`, `Holding`, `Cutover`, and post-`Finalized`/`Aborted`).
/// - Asserts:
///   1. Every acknowledged write landed **exactly once** on the owner valid at its map version.
///   2. **Zero** writes reached the old owner after `Holding` began unless the move was `Aborted`.
///   3. Disjoint-slot writes continued unblocked throughout.
///   4. Generations and map versions remained strictly monotonic across all 100 moves & restarts.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn handover_100_moves_under_concurrent_writes_with_crash_restart_at_every_phase() {
    let dir = common_tmp::tempdir();
    let state_path = dir.path().join("handover_state.json");
    let base_cfg = two_shard_config();
    let migrating_range = SlotRange::new(0, 1023).unwrap();
    let migrating_slot: u16 = 500;
    let disjoint_slot: u16 = 12000;

    let initial_rt = Arc::new(
        ShardRuntime::new(base_cfg.clone())
            .unwrap()
            .with_handover_state_path(&state_path)
            .unwrap(),
    );
    let initial_gate = short_timer_gate(12);
    let holding_epoch = Arc::new(AtomicU64::new(0));

    let live = Arc::new(parking_lot::RwLock::new(LiveRuntimeHandle {
        runtime: initial_rt,
        gate: initial_gate,
        holding_epoch: holding_epoch.clone(),
        crashed_flag: Arc::new(AtomicBool::new(false)),
        crashed_notify: Arc::new(tokio::sync::Notify::new()),
    }));
    let cluster = Arc::new(MockShardCluster::new("s0", 1));
    let stop = Arc::new(AtomicBool::new(false));
    let next_write_id = Arc::new(AtomicU64::new(1));
    let acknowledged = Arc::new(Mutex::new(Vec::<(u64, String, u64)>::new()));
    let timed_out_refusals = Arc::new(AtomicU64::new(0));

    // Spawn 4 concurrent writers targeting the migrating slot and 2 targeting a disjoint slot.
    let mut workers = Vec::new();
    for _ in 0..4 {
        let live = live.clone();
        let cluster = cluster.clone();
        let stop = stop.clone();
        let next_id = next_write_id.clone();
        let acks = acknowledged.clone();
        let refusals = timed_out_refusals.clone();
        workers.push(tokio::spawn(async move {
            while !stop.load(Ordering::Relaxed) {
                let wid = next_id.fetch_add(1, Ordering::Relaxed);
                let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
                loop {
                    let handle = live.read().clone();
                    if handle.crashed_flag.load(Ordering::Acquire) {
                        tokio::task::yield_now().await;
                        continue;
                    }
                    let snap0 = handle.runtime.map.snapshot();
                    let initial_idx = snap0.shard_for_slot(migrating_slot).unwrap();
                    let initial_shard = snap0.shards[initial_idx].id.clone();

                    // Step 1: engage SwitchoverGate (may auto-expire at 12ms!).
                    match handle.gate.hold_for_slot(
                        deadline,
                        Some(&initial_shard),
                        Some(migrating_slot),
                    ) {
                        Ok(mut permit) => {
                            let crashed = handle.crashed_notify.notified();
                            tokio::pin!(crashed);
                            crashed.as_mut().enable();
                            if handle.crashed_flag.load(Ordering::Acquire) {
                                continue;
                            }
                            tokio::select! {
                                _ = permit.wait() => {}
                                _ = crashed => {
                                    // Simulated kill -9: reconnect to restarted runtime.
                                    continue;
                                }
                            }
                        }
                        Err(HoldError::NotHolding) => {}
                        Err(HoldError::Full) => {
                            refusals.fetch_add(1, Ordering::Relaxed);
                            break;
                        }
                    }

                    // Step 2: consult durable HandoverManager (MUST keep holding after gate expiry).
                    let saw_holding_before = handle.holding_epoch.load(Ordering::Acquire);
                    let crashed = handle.crashed_notify.notified();
                    tokio::pin!(crashed);
                    crashed.as_mut().enable();
                    if handle.crashed_flag.load(Ordering::Acquire) {
                        continue;
                    }
                    let wait_out = tokio::select! {
                        out = handle.runtime.handover.wait_if_in_flight(migrating_slot, deadline) => Some(out),
                        _ = crashed => None,
                    };
                    let Some(wait_out) = wait_out else {
                        // Simulated kill -9 during hold: reconnect to reloaded runtime.
                        continue;
                    };
                    match wait_out {
                        HandoverWaitOutcome::TimedOut { .. } => {
                            refusals.fetch_add(1, Ordering::Relaxed);
                            break;
                        }
                        HandoverWaitOutcome::Clear
                        | HandoverWaitOutcome::Finalized { .. }
                        | HandoverWaitOutcome::Aborted { .. } => {}
                    }
                    if handle.crashed_flag.load(Ordering::Acquire) {
                        continue;
                    }

                    // Step 3: re-snapshot phase & map AFTER state machine cleared.
                    let dispatched_phase = handle
                        .runtime
                        .handover
                        .get(migrating_range)
                        .map(|r| r.phase)
                        .unwrap_or(HandoverPhase::Idle);
                    if dispatched_phase.is_in_flight() {
                        // Another move started immediately; hold on it before dispatching.
                        continue;
                    }
                    let snap = handle.runtime.map.snapshot();
                    let idx = snap.shard_for_slot(migrating_slot).unwrap();
                    let target_shard = snap.shards[idx].id.clone();
                    let saw_holding_now = handle.holding_epoch.load(Ordering::Acquire);

                    match cluster.deliver_migrating_write(
                        wid,
                        &target_shard,
                        snap.version,
                        dispatched_phase,
                        saw_holding_before == saw_holding_now && saw_holding_now > 0,
                    ) {
                        ClusterWriteResult::Ack { shard, map_version } => {
                            acks.lock().push((wid, shard, map_version));
                            break;
                        }
                        ClusterWriteResult::Hd001Handover => {
                            // Mid-flight write raced with Holding entry: retry cleanly.
                            if tokio::time::Instant::now() >= deadline {
                                refusals.fetch_add(1, Ordering::Relaxed);
                                break;
                            }
                            tokio::task::yield_now().await;
                        }
                    }
                }
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        }));
    }

    for _ in 0..2 {
        let live = live.clone();
        let cluster = cluster.clone();
        let stop = stop.clone();
        workers.push(tokio::spawn(async move {
            while !stop.load(Ordering::Relaxed) {
                let handle = live.read().clone();
                let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
                match handle
                    .gate
                    .hold_for_slot(deadline, Some("s1"), Some(disjoint_slot))
                {
                    Err(HoldError::NotHolding) => {}
                    Ok(mut permit) => {
                        // A release racing between `holds_requests()` and `current_hold()`
                        // can yield an immediately-open permit; it must resolve at once.
                        let outcome =
                            tokio::time::timeout(Duration::from_millis(15), permit.wait())
                                .await
                                .expect("disjoint slot must never block on migrating range hold");
                        assert_eq!(
                            outcome,
                            heliosdb_proxy::switchover_buffer::HoldOutcome::Released
                        );
                    }
                    Err(HoldError::Full) => {
                        panic!("disjoint slot must not be refused by migrating range hold");
                    }
                }
                assert_eq!(
                    handle
                        .runtime
                        .handover
                        .wait_if_in_flight(disjoint_slot, deadline)
                        .await,
                    HandoverWaitOutcome::Clear
                );
                cluster.deliver_disjoint_write();
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
        }));
    }

    let crash_and_reload = |live: &Arc<parking_lot::RwLock<LiveRuntimeHandle>>,
                            base_cfg: &ShardingConfig,
                            state_path: &std::path::Path,
                            holding_epoch: &Arc<AtomicU64>|
     -> (Arc<ShardRuntime>, Arc<SwitchoverGate>) {
        // Drop old runtime & gate, reload strictly from disk state file + static config.
        let reloaded_rt = Arc::new(
            ShardRuntime::new(base_cfg.clone())
                .unwrap()
                .with_handover_state_path(state_path)
                .unwrap(),
        );
        let fresh_gate = short_timer_gate(12);
        reloaded_rt.rearm_handover_gate(&fresh_gate);
        let prev = std::mem::replace(
            &mut *live.write(),
            LiveRuntimeHandle {
                runtime: reloaded_rt.clone(),
                gate: fresh_gate.clone(),
                holding_epoch: holding_epoch.clone(),
                crashed_flag: Arc::new(AtomicBool::new(false)),
                crashed_notify: Arc::new(tokio::sync::Notify::new()),
            },
        );
        prev.crashed_flag.store(true, Ordering::Release);
        prev.crashed_notify.notify_waiters();
        drop(prev);
        (reloaded_rt, fresh_gate)
    };

    let mut cur_owner = "s0".to_string();
    let mut prev_gen = 0u64;
    let mut prev_ver = 1u64;
    let mut finalized_count = 0usize;
    let mut aborted_count = 0usize;

    for move_idx in 0..100usize {
        let next_owner = if cur_owner == "s0" { "s1" } else { "s0" }.to_string();
        let should_abort = move_idx % 5 == 4;
        let crash_phase = move_idx % 4; // 0=Preparing, 1=Holding, 2=Cutover, 3=Terminal

        let (mut rt, mut gate) = {
            let h = live.read();
            (h.runtime.clone(), h.gate.clone())
        };

        // 1. Idle -> Preparing
        let prep = rt
            .prepare_handover(
                &cur_owner,
                Some(&next_owner),
                migrating_range.start,
                migrating_range.end,
                Some("fault_injection_100"),
            )
            .unwrap();
        assert_eq!(prep.phase, HandoverPhase::Preparing);
        assert!(prep.generation > prev_gen);
        prev_gen = prep.generation;

        if crash_phase == 0 {
            (rt, gate) = crash_and_reload(&live, &base_cfg, &state_path, &holding_epoch);
            let reloaded = rt.handover.get(migrating_range).unwrap();
            assert_eq!(reloaded.phase, HandoverPhase::Preparing);
            assert_eq!(reloaded.generation, prev_gen);
        }

        if should_abort && move_idx % 15 == 4 {
            // Abort from Preparing.
            let ab = rt
                .abort_handover(
                    &gate,
                    migrating_range.start,
                    migrating_range.end,
                    Some(prev_gen),
                    Some("abort_from_preparing"),
                )
                .unwrap();
            assert_eq!(ab.phase, HandoverPhase::Aborted);
            assert!(ab.generation > prev_gen);
            prev_gen = ab.generation;
            aborted_count += 1;
            continue;
        }

        // 2. Preparing -> Holding
        let held = rt
            .begin_holding(
                &gate,
                migrating_range.start,
                migrating_range.end,
                Some(prev_gen),
            )
            .unwrap();
        assert_eq!(held.phase, HandoverPhase::Holding);
        assert!(held.generation > prev_gen);
        prev_gen = held.generation;
        cluster.begin_holding_barrier(&cur_owner);
        holding_epoch.fetch_add(1, Ordering::Release);

        // Periodically wait longer than SwitchoverGate max_hold_ms (12ms) to prove
        // writes stay held on HandoverManager and NEVER fall back to the old owner!
        if move_idx % 10 == 0 {
            tokio::time::sleep(Duration::from_millis(22)).await;
        } else {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }

        if crash_phase == 1 {
            (rt, gate) = crash_and_reload(&live, &base_cfg, &state_path, &holding_epoch);
            let reloaded = rt.handover.get(migrating_range).unwrap();
            assert_eq!(reloaded.phase, HandoverPhase::Holding);
            assert_eq!(reloaded.generation, prev_gen);
        }

        if should_abort && move_idx % 15 == 9 {
            // Abort from Holding: writes release back to old owner (`cur_owner`).
            cluster.abort_move();
            let ab = rt
                .abort_handover(
                    &gate,
                    migrating_range.start,
                    migrating_range.end,
                    Some(prev_gen),
                    Some("abort_from_holding"),
                )
                .unwrap();
            assert_eq!(ab.phase, HandoverPhase::Aborted);
            assert!(ab.generation > prev_gen);
            prev_gen = ab.generation;
            aborted_count += 1;
            tokio::time::sleep(Duration::from_millis(3)).await;
            continue;
        }

        // 3. Holding -> Cutover
        let cut = rt
            .begin_cutover(
                &next_owner,
                migrating_range.start,
                migrating_range.end,
                Some(prev_gen),
            )
            .unwrap();
        assert_eq!(cut.phase, HandoverPhase::Cutover);
        assert!(cut.generation > prev_gen);
        prev_gen = cut.generation;

        if crash_phase == 2 {
            (rt, gate) = crash_and_reload(&live, &base_cfg, &state_path, &holding_epoch);
            let reloaded = rt.handover.get(migrating_range).unwrap();
            assert_eq!(reloaded.phase, HandoverPhase::Cutover);
            assert_eq!(reloaded.generation, prev_gen);
        }

        if should_abort {
            // Abort from Cutover: rollback ownership to old owner.
            cluster.abort_move();
            let ab = rt
                .abort_handover(
                    &gate,
                    migrating_range.start,
                    migrating_range.end,
                    Some(prev_gen),
                    Some("abort_from_cutover"),
                )
                .unwrap();
            assert_eq!(ab.phase, HandoverPhase::Aborted);
            assert!(ab.generation > prev_gen);
            prev_gen = ab.generation;
            aborted_count += 1;
            tokio::time::sleep(Duration::from_millis(3)).await;
            continue;
        }

        // 4. Cutover -> Finalized (explicit confirmation with strictly newer version)
        let target_ver = prev_ver + 1;
        cluster.commit_cutover(&next_owner, target_ver);
        let fin = rt
            .finalize_handover(
                &gate,
                FinalizeMove {
                    to_shard: &next_owner,
                    range: migrating_range,
                    expected_generation: Some(prev_gen),
                    confirmed_map_version: Some(target_ver),
                    confirmed_authority_epoch: None,
                },
            )
            .unwrap();
        assert_eq!(fin.phase, HandoverPhase::Finalized);
        assert!(fin.generation > prev_gen);
        assert_eq!(fin.map_version, target_ver);
        prev_gen = fin.generation;
        prev_ver = target_ver;
        cur_owner = next_owner;
        finalized_count += 1;

        if crash_phase == 3 {
            let (reloaded_rt, _) = crash_and_reload(&live, &base_cfg, &state_path, &holding_epoch);
            let snap = reloaded_rt.map.snapshot();
            let restored_idx = snap.shard_for_slot(migrating_slot).unwrap();
            assert_eq!(
                snap.shards[restored_idx].id, cur_owner,
                "reloaded ShardMap must preserve confirmed owner after Finalized crash"
            );
            assert_eq!(snap.version, prev_ver);
            assert_eq!(reloaded_rt.handover.monotonic_generation(), prev_gen);
        }

        tokio::time::sleep(Duration::from_millis(3)).await;
    }

    stop.store(true, Ordering::Relaxed);
    for w in workers {
        w.await.unwrap();
    }

    assert_eq!(finalized_count, 80);
    assert_eq!(aborted_count, 20);
    assert_eq!(
        timed_out_refusals.load(Ordering::Relaxed),
        0,
        "all 100 moves completed well within 2s write_timeout"
    );

    let acks = acknowledged.lock();
    assert!(
        acks.len() >= 50,
        "expected substantial concurrent acknowledged writes during 100 moves, got {}",
        acks.len()
    );

    let g = cluster.inner.lock();
    assert!(
        g.old_owner_violations.is_empty(),
        "writes leaked to old owner after Holding began: {:?}",
        g.old_owner_violations
    );
    assert!(
        g.disjoint_writes > 0,
        "disjoint slot writes should have executed freely during moves"
    );

    // Every acknowledged write must have landed EXACTLY ONCE on the exact owner valid at its map version.
    for (wid, ack_shard, ack_ver) in acks.iter() {
        let recs = g
            .accepted
            .get(wid)
            .expect("acknowledged write must exist in cluster log");
        assert_eq!(
            recs.len(),
            1,
            "acknowledged write {wid} must land exactly once, got {}",
            recs.len()
        );
        let rec = &recs[0];
        assert_eq!(&rec.shard, ack_shard);
        assert_eq!(rec.map_version, *ack_ver);
        assert_eq!(rec.shard, rec.cluster_owner_at_receipt);
        assert_eq!(rec.map_version, rec.cluster_version_at_receipt);
        assert!(
            !rec.phase_at_dispatch.is_in_flight(),
            "write {wid} dispatched while phase was still {:?}",
            rec.phase_at_dispatch
        );
    }

    // Verify illegal/regressive transitions remain rejected on the reloaded durable runtime
    // (move_idx = 99 had `99 % 5 == 4`, so its terminal phase is `Aborted`).
    let final_rt = ShardRuntime::new(base_cfg)
        .unwrap()
        .with_handover_state_path(&state_path)
        .unwrap();
    assert_eq!(final_rt.handover.monotonic_generation(), prev_gen);
    assert_eq!(final_rt.map.version(), prev_ver);
    assert!(matches!(
        final_rt.handover.enter_holding(migrating_range, None, None),
        Err(HandoverError::IllegalTransition {
            from: HandoverPhase::Aborted,
            to: HandoverPhase::Holding,
            ..
        })
    ));
}

// =============================================================================
// Part 2: Real PG-Wire Mock Shards (Timer Expiry, Timeout 57P03, Extended, HD001-HD003)
// =============================================================================

#[derive(Debug, Clone)]
enum MockFault {
    Hd001 {
        slot: u16,
        version: u64,
        reason: &'static str,
        new_shard: Option<String>,
    },
    Hd002 {
        version: u64,
        epoch: u64,
    },
    Hd003 {
        table: String,
    },
}

#[derive(Default)]
struct MockPgShardState {
    queries: Vec<(String, bool)>,
    faults: VecDeque<MockFault>,
}

struct MockPgShard {
    addr: SocketAddr,
    state: Arc<Mutex<MockPgShardState>>,
    handle: tokio::task::JoinHandle<()>,
}

impl Drop for MockPgShard {
    fn drop(&mut self) {
        self.handle.abort();
    }
}

fn pg_frame(tag: u8, payload: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(5 + payload.len());
    out.push(tag);
    out.extend_from_slice(&((payload.len() + 4) as u32).to_be_bytes());
    out.extend_from_slice(payload);
    out
}

fn pg_error(code: &str, msg: &str, detail: &str, table: Option<&str>) -> Vec<u8> {
    let mut p = Vec::new();
    p.extend_from_slice(b"SERROR\0VERROR\0C");
    p.extend_from_slice(code.as_bytes());
    p.push(0);
    p.push(b'M');
    p.extend_from_slice(msg.as_bytes());
    p.push(0);
    if !detail.is_empty() {
        p.push(b'D');
        p.extend_from_slice(detail.as_bytes());
        p.push(0);
    }
    if let Some(t) = table {
        p.push(b't');
        p.extend_from_slice(t.as_bytes());
        p.push(0);
    }
    p.push(0);
    pg_frame(b'E', &p)
}

fn pg_param_status(k: &str, v: &str) -> Vec<u8> {
    let mut p = Vec::new();
    p.extend_from_slice(k.as_bytes());
    p.push(0);
    p.extend_from_slice(v.as_bytes());
    p.push(0);
    pg_frame(b'S', &p)
}

fn pg_single_row(col: &str, val: &str, tag: &str) -> Vec<u8> {
    let mut out = Vec::new();
    let mut rd = Vec::new();
    rd.extend_from_slice(&1i16.to_be_bytes());
    rd.extend_from_slice(col.as_bytes());
    rd.push(0);
    rd.extend_from_slice(&0i32.to_be_bytes());
    rd.extend_from_slice(&0i16.to_be_bytes());
    rd.extend_from_slice(&25i32.to_be_bytes());
    rd.extend_from_slice(&(-1i16).to_be_bytes());
    rd.extend_from_slice(&(-1i32).to_be_bytes());
    rd.extend_from_slice(&0i16.to_be_bytes());
    out.extend_from_slice(&pg_frame(b'T', &rd));

    let mut dr = Vec::new();
    dr.extend_from_slice(&1i16.to_be_bytes());
    dr.extend_from_slice(&(val.len() as i32).to_be_bytes());
    dr.extend_from_slice(val.as_bytes());
    out.extend_from_slice(&pg_frame(b'D', &dr));

    let mut cc = tag.as_bytes().to_vec();
    cc.push(0);
    out.extend_from_slice(&pg_frame(b'C', &cc));
    out
}

fn pg_cmd_complete(tag: &str) -> Vec<u8> {
    let mut cc = tag.as_bytes().to_vec();
    cc.push(0);
    pg_frame(b'C', &cc)
}

fn pg_rfq(status: u8) -> Vec<u8> {
    pg_frame(b'Z', &[status])
}

async fn spawn_mock_pg_shard(shard_id: &'static str, nano: bool) -> MockPgShard {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let state = Arc::new(Mutex::new(MockPgShardState::default()));
    let state_bg = state.clone();

    let handle = tokio::spawn(async move {
        while let Ok((mut sock, _)) = listener.accept().await {
            let st = state_bg.clone();
            tokio::spawn(async move {
                // Read PG startup packet (handle optional SSLRequest).
                loop {
                    let mut len_buf = [0u8; 4];
                    if sock.read_exact(&mut len_buf).await.is_err() {
                        return;
                    }
                    let len = u32::from_be_bytes(len_buf) as usize;
                    if !(4..=65536).contains(&len) {
                        return;
                    }
                    let mut body = vec![0u8; len - 4];
                    if sock.read_exact(&mut body).await.is_err() {
                        return;
                    }
                    if len == 8 && body == [0x04, 0xd2, 0x16, 0x2f] {
                        let _ = sock.write_all(b"N").await;
                        continue;
                    }
                    break;
                }

                let mut hello = Vec::new();
                hello.extend_from_slice(&pg_frame(b'R', &0i32.to_be_bytes()));
                hello.extend_from_slice(&pg_param_status(
                    "server_version",
                    if nano {
                        "16.0 (HeliosDB-Nano 5.0.0)"
                    } else {
                        "18.4"
                    },
                ));
                hello.extend_from_slice(&pg_param_status("hdb_shard_id", shard_id));
                hello.extend_from_slice(&pg_param_status("hdb_writable", "on"));
                hello.extend_from_slice(&pg_frame(b'K', &[0, 0, 0, 1, 0, 0, 0, 2]));
                hello.extend_from_slice(&pg_rfq(b'I'));
                if sock.write_all(&hello).await.is_err() {
                    return;
                }

                let mut in_tx = false;
                let mut broadcast_guc = false;
                let mut prepared: HashMap<String, String> = HashMap::new();
                let mut bound_sql: Option<String> = None;

                loop {
                    let mut hdr = [0u8; 5];
                    if sock.read_exact(&mut hdr).await.is_err() {
                        return;
                    }
                    let tag = hdr[0];
                    let len = u32::from_be_bytes([hdr[1], hdr[2], hdr[3], hdr[4]]) as usize;
                    if len < 4 {
                        return;
                    }
                    let mut body = vec![0u8; len - 4];
                    if sock.read_exact(&mut body).await.is_err() {
                        return;
                    }
                    match tag {
                        b'X' => return,
                        b'Q' => {
                            let sql =
                                String::from_utf8_lossy(body.strip_suffix(&[0]).unwrap_or(&body))
                                    .trim()
                                    .to_string();
                            let upper = sql.to_ascii_uppercase();
                            let mut out = Vec::new();
                            if upper == "SELECT 1"
                                || upper.contains("PG_IS_IN_RECOVERY")
                                || upper.contains("HELIOSDB_REQUIRE_READY")
                            {
                                out.extend_from_slice(&pg_single_row("ok", "f", "SELECT 1"));
                                out.extend_from_slice(&pg_rfq(if in_tx { b'T' } else { b'I' }));
                            } else if upper.starts_with("BEGIN") {
                                in_tx = true;
                                if upper.contains("HDB.REFERENCE_BROADCAST") {
                                    broadcast_guc = true;
                                    out.extend_from_slice(&pg_cmd_complete("BEGIN"));
                                    out.extend_from_slice(&pg_cmd_complete("SET"));
                                } else {
                                    out.extend_from_slice(&pg_cmd_complete("BEGIN"));
                                }
                                out.extend_from_slice(&pg_rfq(b'T'));
                            } else if upper.starts_with("SET LOCAL HDB.REFERENCE_BROADCAST") {
                                broadcast_guc = true;
                                out.extend_from_slice(&pg_cmd_complete("SET"));
                                out.extend_from_slice(&pg_rfq(if in_tx { b'T' } else { b'I' }));
                            } else if upper == "COMMIT" {
                                in_tx = false;
                                broadcast_guc = false;
                                out.extend_from_slice(&pg_cmd_complete("COMMIT"));
                                out.extend_from_slice(&pg_rfq(b'I'));
                            } else if upper == "ROLLBACK" {
                                in_tx = false;
                                broadcast_guc = false;
                                out.extend_from_slice(&pg_cmd_complete("ROLLBACK"));
                                out.extend_from_slice(&pg_rfq(b'I'));
                            } else {
                                let fault = {
                                    let mut g = st.lock();
                                    g.queries.push((sql.clone(), broadcast_guc));
                                    g.faults.pop_front()
                                };
                                if let Some(f) = fault {
                                    let err_frame = match f {
                                        MockFault::Hd001 {
                                            slot,
                                            version,
                                            reason,
                                            new_shard,
                                        } => {
                                            let mut detail = format!(
                                                "slot={slot} shard_map_version={version} reason={reason}"
                                            );
                                            if let Some(ns) = new_shard {
                                                detail.push_str(&format!(" new_shard={ns}"));
                                            }
                                            pg_error("HD001", "slot refused", &detail, Some("orders"))
                                        }
                                        MockFault::Hd002 { version, epoch } => pg_error(
                                            "HD002",
                                            "stale shard pin",
                                            &format!(
                                                "shard_map_version={version} authority_epoch={epoch}"
                                            ),
                                            None,
                                        ),
                                        MockFault::Hd003 { table } => pg_error(
                                            "HD003",
                                            "reference broadcast required",
                                            "reference_version=4",
                                            Some(&table),
                                        ),
                                    };
                                    out.extend_from_slice(&err_frame);
                                    out.extend_from_slice(&pg_rfq(if in_tx { b'E' } else { b'I' }));
                                } else if upper.starts_with("SELECT") {
                                    out.extend_from_slice(&pg_single_row(
                                        "shard", shard_id, "SELECT 1",
                                    ));
                                    out.extend_from_slice(&pg_rfq(if in_tx { b'T' } else { b'I' }));
                                } else {
                                    out.extend_from_slice(&pg_cmd_complete("INSERT 0 1"));
                                    out.extend_from_slice(&pg_rfq(if in_tx { b'T' } else { b'I' }));
                                }
                            }
                            if sock.write_all(&out).await.is_err() {
                                return;
                            }
                        }
                        b'P' => {
                            let nul1 = body.iter().position(|&b| b == 0).unwrap_or(0);
                            let name = String::from_utf8_lossy(&body[..nul1]).to_string();
                            let rest = &body[(nul1 + 1).min(body.len())..];
                            let nul2 = rest.iter().position(|&b| b == 0).unwrap_or(rest.len());
                            let sql = String::from_utf8_lossy(&rest[..nul2]).to_string();
                            prepared.insert(name, sql);
                            if sock.write_all(&pg_frame(b'1', &[])).await.is_err() {
                                return;
                            }
                        }
                        b'B' => {
                            let nul1 = body.iter().position(|&b| b == 0).unwrap_or(0);
                            let rest = &body[(nul1 + 1).min(body.len())..];
                            let nul2 = rest.iter().position(|&b| b == 0).unwrap_or(rest.len());
                            let stmt_name = String::from_utf8_lossy(&rest[..nul2]).to_string();
                            bound_sql = prepared.get(&stmt_name).cloned();
                            if sock.write_all(&pg_frame(b'2', &[])).await.is_err() {
                                return;
                            }
                        }
                        b'D' => {
                            let frame = pg_frame(b'n', &[]);
                            if sock.write_all(&frame).await.is_err() {
                                return;
                            }
                        }
                        b'E' => {
                            if let Some(sql) = bound_sql.clone() {
                                st.lock().queries.push((sql, broadcast_guc));
                            }
                            if sock
                                .write_all(&pg_cmd_complete("INSERT 0 1"))
                                .await
                                .is_err()
                            {
                                return;
                            }
                        }
                        b'S' => {
                            let frame = pg_rfq(if in_tx { b'T' } else { b'I' });
                            if sock.write_all(&frame).await.is_err() {
                                return;
                            }
                        }
                        _ => {}
                    }
                }
            });
        }
    });

    MockPgShard {
        addr,
        state,
        handle,
    }
}

struct SimpleReply {
    tag: Option<String>,
    rows: Vec<String>,
    error_code: Option<String>,
    error_msg: Option<String>,
}

async fn pg_connect(port: u16) -> TcpStream {
    let mut s = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
    let mut payload = Vec::new();
    payload.extend_from_slice(&196608u32.to_be_bytes());
    payload.extend_from_slice(b"user\0postgres\0database\0appdb\0\0");
    let total = (payload.len() + 4) as u32;
    let mut packet = Vec::with_capacity(payload.len() + 4);
    packet.extend_from_slice(&total.to_be_bytes());
    packet.extend_from_slice(&payload);
    s.write_all(&packet).await.unwrap();
    s.flush().await.unwrap();
    let _ = pg_read_until_rfq(&mut s).await;
    s
}

async fn pg_read_until_rfq(s: &mut TcpStream) -> SimpleReply {
    let mut rep = SimpleReply {
        tag: None,
        rows: Vec::new(),
        error_code: None,
        error_msg: None,
    };
    loop {
        let mut hdr = [0u8; 5];
        s.read_exact(&mut hdr).await.unwrap();
        let len = u32::from_be_bytes([hdr[1], hdr[2], hdr[3], hdr[4]]) as usize;
        let mut body = vec![0u8; len - 4];
        s.read_exact(&mut body).await.unwrap();
        match hdr[0] {
            b'C' => {
                rep.tag = Some(
                    String::from_utf8_lossy(body.strip_suffix(&[0]).unwrap_or(&body)).to_string(),
                );
            }
            b'D' if body.len() >= 6 => {
                let vlen = i32::from_be_bytes([body[2], body[3], body[4], body[5]]) as usize;
                if body.len() >= 6 + vlen {
                    rep.rows
                        .push(String::from_utf8_lossy(&body[6..6 + vlen]).to_string());
                }
            }
            b'E' => {
                let mut pos = 0usize;
                while pos < body.len() && body[pos] != 0 {
                    let f = body[pos];
                    pos += 1;
                    let end = body[pos..]
                        .iter()
                        .position(|&b| b == 0)
                        .map(|i| pos + i)
                        .unwrap_or(body.len());
                    let val = String::from_utf8_lossy(&body[pos..end]).to_string();
                    pos = (end + 1).min(body.len());
                    if f == b'C' {
                        rep.error_code = Some(val);
                    } else if f == b'M' {
                        rep.error_msg = Some(val);
                    }
                }
            }
            b'Z' => break,
            _ => {}
        }
    }
    rep
}

async fn pg_query_simple(s: &mut TcpStream, sql: &str) -> SimpleReply {
    let mut p = sql.as_bytes().to_vec();
    p.push(0);
    s.write_all(&pg_frame(b'Q', &p)).await.unwrap();
    s.flush().await.unwrap();
    pg_read_until_rfq(s).await
}

async fn pg_exec_extended_insert(s: &mut TcpStream, sql: &str, param_text: &str) -> SimpleReply {
    let mut batch = Vec::new();
    // Parse unnamed statement
    let mut parse = Vec::new();
    parse.push(0);
    parse.extend_from_slice(sql.as_bytes());
    parse.push(0);
    parse.extend_from_slice(&0i16.to_be_bytes());
    batch.extend_from_slice(&pg_frame(b'P', &parse));

    // Bind unnamed portal with 1 text param
    let mut bind = Vec::new();
    bind.push(0);
    bind.push(0);
    bind.extend_from_slice(&0i16.to_be_bytes());
    bind.extend_from_slice(&1i16.to_be_bytes());
    bind.extend_from_slice(&(param_text.len() as i32).to_be_bytes());
    bind.extend_from_slice(param_text.as_bytes());
    bind.extend_from_slice(&0i16.to_be_bytes());
    batch.extend_from_slice(&pg_frame(b'B', &bind));

    // Execute unnamed portal
    let mut exec = Vec::new();
    exec.push(0);
    exec.extend_from_slice(&0i32.to_be_bytes());
    batch.extend_from_slice(&pg_frame(b'E', &exec));

    // Sync
    batch.extend_from_slice(&pg_frame(b'S', &[]));

    s.write_all(&batch).await.unwrap();
    s.flush().await.unwrap();
    pg_read_until_rfq(s).await
}

fn free_port() -> u16 {
    let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    l.local_addr().unwrap().port()
}

fn find_key_for_slot_range(lo: u16, hi: u16) -> (String, u16) {
    for i in 0..10_000 {
        let k = format!("w2-tenant-{i}");
        let (_, slot) = hdb_slot_v1(&[KeyDatum::Text {
            value: k.clone(),
            char_trimmed: false,
        }])
        .unwrap();
        if slot >= lo && slot <= hi {
            return (k, slot);
        }
    }
    panic!("no key found in {lo}..={hi}");
}

async fn start_proxy_for_shards(
    s0: SocketAddr,
    s1: SocketAddr,
    max_hold_ms: u64,
    write_timeout_secs: u64,
    reference_broadcast_guc: bool,
) -> (u16, u16, Arc<ProxyServer>, tokio::task::JoinHandle<()>) {
    let pg_port = free_port();
    let admin_port = free_port();

    let mut cfg = ProxyConfig {
        listen_address: format!("127.0.0.1:{pg_port}"),
        admin_address: format!("127.0.0.1:{admin_port}"),
        tr_enabled: false,
        write_timeout_secs,
        sharding: ShardingConfig {
            enabled: true,
            default_function: ShardFunction::HdbSlotV1,
            two_phase_commit: true,
            reference_broadcast_guc,
            shards: vec![
                ShardGroupConfig {
                    id: "s0".into(),
                    primary: s0.to_string(),
                    slot_ranges: vec![(0, 8191)],
                    ..Default::default()
                },
                ShardGroupConfig {
                    id: "s1".into(),
                    primary: s1.to_string(),
                    slot_ranges: vec![(8192, 16383)],
                    ..Default::default()
                },
            ],
            tables: vec![
                ShardedTableConfig {
                    name: "orders".into(),
                    class: TableShardClass::Sharded,
                    key_columns: vec![ShardKeyColumn {
                        name: "tenant_id".into(),
                        family: KeyFamily::Text,
                    }],
                    ..Default::default()
                },
                ShardedTableConfig {
                    name: "currencies".into(),
                    class: TableShardClass::Reference,
                    ..Default::default()
                },
            ],
            ..Default::default()
        },
        ..Default::default()
    };
    cfg.add_node(&s0.to_string(), "primary").unwrap();
    cfg.add_node(&s1.to_string(), "primary").unwrap();
    cfg.switchover.max_hold_ms = max_hold_ms;
    cfg.switchover.release_jitter_ms = 0;
    cfg.health.check_interval_secs = 60;

    let server = Arc::new(ProxyServer::new(cfg).unwrap());
    let srv_bg = server.clone();
    let handle = tokio::spawn(async move {
        let _ = srv_bg.run().await;
    });

    // Wait for both PG listener and admin listener to come up.
    let http = reqwest::Client::new();
    for _ in 0..100 {
        if http
            .get(format!("http://127.0.0.1:{admin_port}/health"))
            .send()
            .await
            .is_ok()
            && TcpStream::connect(("127.0.0.1", pg_port)).await.is_ok()
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    (pg_port, admin_port, server, handle)
}

#[tokio::test]
async fn pg_wire_handover_never_falls_back_after_gate_expiry_simple_extended_and_timeout() {
    let s0 = spawn_mock_pg_shard("s0", true).await;
    let s1 = spawn_mock_pg_shard("s1", true).await;
    let (key_s0, slot_s0) = find_key_for_slot_range(0, 8191);

    // Short SwitchoverGate timer (70ms), longer write_timeout (3s).
    let (pg_port, admin_port, server, handle) =
        start_proxy_for_shards(s0.addr, s1.addr, 70, 3, true).await;
    let http = reqwest::Client::new();
    let admin = format!("http://127.0.0.1:{admin_port}");

    // 1. Begin handover for slot_s0 on s0 -> sends simple write AND extended write.
    let bh = http
        .post(format!("{admin}/api/sharding/map"))
        .json(&serde_json::json!({
            "action": "begin_handover",
            "shard_id": "s0",
            "start_slot": slot_s0,
            "end_slot": slot_s0,
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(bh.status(), 200);

    let mut cli_simple = pg_connect(pg_port).await;
    let mut cli_ext = pg_connect(pg_port).await;
    let simple_done = Arc::new(AtomicBool::new(false));
    let ext_done = Arc::new(AtomicBool::new(false));

    let simple_done_bg = simple_done.clone();
    let simple_sql = format!("INSERT INTO orders (tenant_id, id) VALUES ('{key_s0}', 501)");
    let simple_task = tokio::spawn(async move {
        let r = pg_query_simple(&mut cli_simple, &simple_sql).await;
        simple_done_bg.store(true, Ordering::SeqCst);
        r
    });

    let ext_done_bg = ext_done.clone();
    let key_ext = key_s0.clone();
    let ext_task = tokio::spawn(async move {
        let r = pg_exec_extended_insert(
            &mut cli_ext,
            "INSERT INTO orders (tenant_id, id) VALUES ($1, 502)",
            &key_ext,
        )
        .await;
        ext_done_bg.store(true, Ordering::SeqCst);
        r
    });

    // Wait well PAST SwitchoverGate max_hold_ms (70ms -> wait 220ms)!
    // Previously this fell back to s0; with the handover state machine, BOTH must stay held.
    tokio::time::sleep(Duration::from_millis(220)).await;
    assert!(
        !simple_done.load(Ordering::SeqCst),
        "simple write must remain held after SwitchoverGate max_hold_ms expires"
    );
    assert!(
        !ext_done.load(Ordering::SeqCst),
        "extended write must remain held after SwitchoverGate max_hold_ms expires"
    );
    assert!(
        !s0.state
            .lock()
            .queries
            .iter()
            .any(|(q, _)| q.contains("501") || q.contains("502")),
        "old owner s0 must NEVER receive held writes after gate timer expiry"
    );

    // Complete/confirm move to s1 -> both writes release and land on s1!
    let cm = http
        .post(format!("{admin}/api/sharding/map"))
        .json(&serde_json::json!({
            "action": "complete_move",
            "from_shard": "s0",
            "to_shard": "s1",
            "start_slot": slot_s0,
            "end_slot": slot_s0,
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(cm.status(), 200);

    let simple_r = simple_task.await.unwrap();
    let ext_r = ext_task.await.unwrap();
    assert_eq!(simple_r.error_code, None, "simple write must succeed on s1");
    assert_eq!(ext_r.error_code, None, "extended write must succeed on s1");
    assert!(
        !s0.state
            .lock()
            .queries
            .iter()
            .any(|(q, _)| q.contains("501") || q.contains("502")),
        "old owner s0 must STILL have zero copies of held writes"
    );
    assert!(
        s1.state
            .lock()
            .queries
            .iter()
            .any(|(q, _)| q.contains("501")),
        "simple write must have landed on new owner s1"
    );
    assert!(
        s1.state
            .lock()
            .queries
            .iter()
            .any(|(q, _)| q.contains("502")),
        "extended write must have landed on new owner s1"
    );

    server.shutdown();
    handle.abort();

    // 2. Separate proxy with write_timeout_secs = 1 and max_hold_ms = 50:
    //    When move NEVER completes, held write refuses with retryable SQLSTATE 57P03
    //    and NEVER falls back to s0.
    let s0_to = spawn_mock_pg_shard("s0", true).await;
    let s1_to = spawn_mock_pg_shard("s1", true).await;
    let (pg_to, admin_to, srv_to, handle_to) =
        start_proxy_for_shards(s0_to.addr, s1_to.addr, 50, 1, true).await;
    let bh2 = http
        .post(format!("http://127.0.0.1:{admin_to}/api/sharding/map"))
        .json(&serde_json::json!({
            "action": "begin_handover",
            "shard_id": "s0",
            "start_slot": slot_s0,
            "end_slot": slot_s0,
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(bh2.status(), 200);

    let mut cli_to = pg_connect(pg_to).await;
    let to_reply = pg_query_simple(
        &mut cli_to,
        &format!("INSERT INTO orders (tenant_id, id) VALUES ('{key_s0}', 601)"),
    )
    .await;
    assert_eq!(
        to_reply.error_code.as_deref(),
        Some("57P03"),
        "unresolved handover past write_timeout must refuse with retryable 57P03, got {:?}",
        to_reply.error_msg
    );
    assert!(
        !s0_to
            .state
            .lock()
            .queries
            .iter()
            .any(|(q, _)| q.contains("601")),
        "old owner s0 must NEVER receive timed-out write"
    );

    srv_to.shutdown();
    handle_to.abort();
}

#[tokio::test]
async fn pg_wire_hd001_hd002_hd003_recovery_and_in_tx_preservation() {
    let s0 = spawn_mock_pg_shard("s0", true).await;
    let s1 = spawn_mock_pg_shard("s1", true).await;
    let (key_s0, slot_s0) = find_key_for_slot_range(0, 8191);
    let (pg_port, admin_port, server, handle) =
        start_proxy_for_shards(s0.addr, s1.addr, 500, 3, true).await;

    let mut cli = pg_connect(pg_port).await;

    // 1. HD001 reason=exporting (no redirect) -> transient backoff + retry succeeds on s0.
    s0.state.lock().faults.push_back(MockFault::Hd001 {
        slot: slot_s0,
        version: 4,
        reason: "exporting",
        new_shard: None,
    });
    let r_exp = pg_query_simple(
        &mut cli,
        &format!("SELECT * FROM orders WHERE tenant_id = '{key_s0}'"),
    )
    .await;
    assert_eq!(r_exp.error_code, None);
    assert_eq!(r_exp.rows, vec!["s0"]);

    // 2. HD001 reason=importing (no redirect) -> transient backoff + retry succeeds on s0.
    s0.state.lock().faults.push_back(MockFault::Hd001 {
        slot: slot_s0,
        version: 5,
        reason: "importing",
        new_shard: None,
    });
    let r_imp = pg_query_simple(
        &mut cli,
        &format!("SELECT * FROM orders WHERE tenant_id = '{key_s0}'"),
    )
    .await;
    assert_eq!(r_imp.error_code, None);
    assert_eq!(r_imp.rows, vec!["s0"]);

    // 3. HD001 reason=retained WITHOUT redirect -> must NOT blindly re-send write to old owner!
    let before_retained = s0.state.lock().queries.len();
    s0.state.lock().faults.push_back(MockFault::Hd001 {
        slot: slot_s0,
        version: 6,
        reason: "retained",
        new_shard: None,
    });
    let r_ret = pg_query_simple(
        &mut cli,
        &format!("INSERT INTO orders (tenant_id, id) VALUES ('{key_s0}', 701)"),
    )
    .await;
    assert_eq!(r_ret.error_code.as_deref(), Some("HD001"));
    assert_eq!(
        s0.state.lock().queries.len(),
        before_retained + 1,
        "retained HD001 without redirect must not re-send write to old owner"
    );

    // 4. HD001 reason=not_owned WITH new_shard=s1 -> refreshes map & retries once on s1!
    s0.state.lock().faults.push_back(MockFault::Hd001 {
        slot: slot_s0,
        version: 8,
        reason: "not_owned",
        new_shard: Some("s1".into()),
    });
    let r_no = pg_query_simple(
        &mut cli,
        &format!("SELECT * FROM orders WHERE tenant_id = '{key_s0}'"),
    )
    .await;
    assert_eq!(r_no.error_code, None);
    assert_eq!(r_no.rows, vec!["s1"]);

    // 5. HD002 stale map/epoch -> refreshes map version & shard authority_epoch, retries once!
    s1.state.lock().faults.push_back(MockFault::Hd002 {
        version: 19,
        epoch: 7,
    });
    let r_hd2 = pg_query_simple(
        &mut cli,
        &format!("SELECT * FROM orders WHERE tenant_id = '{key_s0}'"),
    )
    .await;
    assert_eq!(r_hd2.error_code, None);
    assert_eq!(r_hd2.rows, vec!["s1"]);

    let status: serde_json::Value = reqwest::Client::new()
        .get(format!("http://127.0.0.1:{admin_port}/api/sharding/status"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(
        status["shard_map_version"].as_u64().unwrap() >= 19,
        "HD002 must refresh shard_map_version >= 19, got {status}"
    );
    let s1_epoch = status["shards"]
        .as_array()
        .unwrap()
        .iter()
        .find(|s| s["id"] == "s1")
        .unwrap()["authority_epoch"]
        .as_u64()
        .unwrap();
    assert!(
        s1_epoch >= 7,
        "HD002 must bump s1 authority_epoch >= 7, got {s1_epoch}"
    );

    // 6. HD003 on a single-shard write -> automatically re-runs as reference broadcaster!
    s1.state.lock().faults.push_back(MockFault::Hd003 {
        table: "orders".into(),
    });
    let r_hd3 = pg_query_simple(
        &mut cli,
        &format!("INSERT INTO orders (tenant_id, id) VALUES ('{key_s0}', 808)"),
    )
    .await;
    assert_eq!(
        r_hd3.error_code, None,
        "HD003 outside tx with reference_broadcast_guc=true must re-run as broadcaster, got {:?}",
        r_hd3.error_msg
    );
    assert!(
        s0.state
            .lock()
            .queries
            .iter()
            .any(|(q, bc)| q.contains("808") && *bc),
        "HD003 broadcaster retry must reach s0 with hdb.reference_broadcast=on"
    );
    assert!(
        s1.state
            .lock()
            .queries
            .iter()
            .any(|(q, bc)| q.contains("808") && *bc),
        "HD003 broadcaster retry must reach s1 with hdb.reference_broadcast=on"
    );

    // 7. In-tx preservation: inside BEGIN, HD001 / HD002 / HD003 are NOT retried silently.
    assert_eq!(
        pg_query_simple(&mut cli, "BEGIN").await.tag.as_deref(),
        Some("BEGIN")
    );
    s1.state.lock().faults.push_back(MockFault::Hd002 {
        version: 22,
        epoch: 9,
    });
    let tx_hd2 = pg_query_simple(
        &mut cli,
        &format!("INSERT INTO orders (tenant_id, id) VALUES ('{key_s0}', 909)"),
    )
    .await;
    assert_eq!(
        tx_hd2.error_code.as_deref(),
        Some("HD002"),
        "in-tx HD002 must surface directly to client without silent retry"
    );
    let _ = pg_query_simple(&mut cli, "ROLLBACK").await;

    server.shutdown();
    handle.abort();

    // 8. HD003 with reference_broadcast_guc = false -> clear HD003 error.
    let s0_no_bc = spawn_mock_pg_shard("s0", true).await;
    let s1_no_bc = spawn_mock_pg_shard("s1", true).await;
    let (pg_nb, _admin_nb, srv_nb, handle_nb) =
        start_proxy_for_shards(s0_no_bc.addr, s1_no_bc.addr, 500, 2, false).await;
    let mut cli_nb = pg_connect(pg_nb).await;
    s0_no_bc.state.lock().faults.push_back(MockFault::Hd003 {
        table: "orders".into(),
    });
    let r_nb = pg_query_simple(
        &mut cli_nb,
        &format!("INSERT INTO orders (tenant_id, id) VALUES ('{key_s0}', 809)"),
    )
    .await;
    assert_eq!(r_nb.error_code.as_deref(), Some("HD003"));
    assert!(
        r_nb.error_msg
            .as_deref()
            .unwrap_or("")
            .contains("reference_broadcast_guc"),
        "expected clear HD003 error mentioning reference_broadcast_guc, got {:?}",
        r_nb.error_msg
    );

    srv_nb.shutdown();
    handle_nb.abort();
}

// =============================================================================
// Part 3: Ready-to-Run Live HeliosDB-Nano HD001–HD003 Staged Drill (`#[ignore]`)
// =============================================================================

/// Ready-to-run staged live drill against a 2-shard HeliosDB-Nano cluster covering
/// live slot handover (`Preparing -> Holding -> Cutover -> Finalized | Aborted`),
/// gate-timer expiry non-fallback, and live `HD001` / `HD002` / `HD003` handling.
///
/// Do NOT run without live HeliosDB-Nano shards. Configure via environment variables:
/// - `HELIOS_NANO_SHARD0_ADDR` (required, e.g. `127.0.0.1:54320`): shard `s0` primary `host:port`
/// - `HELIOS_NANO_SHARD1_ADDR` (required, e.g. `127.0.0.1:54321`): shard `s1` primary `host:port`
/// - `HELIOS_NANO_USER` (default `postgres`)
/// - `HELIOS_NANO_PASSWORD` (optional)
/// - `HELIOS_NANO_DB` (default `postgres`)
/// - `HELIOS_NANO_TABLE` (default `handover_drill_orders`, sharded on `tenant_id` text)
/// - `HELIOS_NANO_REF_TABLE` (default `handover_drill_ref`, reference table for `HD003`)
/// - `HELIOS_NANO_DRILL_SLOT_RANGE` (default `0..1023`, inclusive range moved during Stage 2)
///
/// Run manually:
/// `HELIOS_NANO_SHARD0_ADDR=... HELIOS_NANO_SHARD1_ADDR=... cargo test --test sharding_wave2_handover live_nano_hd001_hd002_hd003_staged_drill -- --ignored --nocapture`
#[tokio::test]
#[ignore = "requires live 2-shard HeliosDB-Nano cluster configured via HELIOS_NANO_* env vars"]
async fn live_nano_hd001_hd002_hd003_staged_drill() {
    let s0_addr = std::env::var("HELIOS_NANO_SHARD0_ADDR")
        .expect("set HELIOS_NANO_SHARD0_ADDR=host:port for shard s0");
    let s1_addr = std::env::var("HELIOS_NANO_SHARD1_ADDR")
        .expect("set HELIOS_NANO_SHARD1_ADDR=host:port for shard s1");
    let user = std::env::var("HELIOS_NANO_USER").unwrap_or_else(|_| "postgres".into());
    let password = std::env::var("HELIOS_NANO_PASSWORD").ok();
    let database = std::env::var("HELIOS_NANO_DB").unwrap_or_else(|_| "postgres".into());
    let table =
        std::env::var("HELIOS_NANO_TABLE").unwrap_or_else(|_| "handover_drill_orders".into());
    let ref_table =
        std::env::var("HELIOS_NANO_REF_TABLE").unwrap_or_else(|_| "handover_drill_ref".into());

    let dir = common_tmp::tempdir();
    let state_path = dir.path().join("nano_handover_state.json");

    let pg_port = free_port();
    let admin_port = free_port();

    let mut cfg = ProxyConfig {
        listen_address: format!("127.0.0.1:{pg_port}"),
        admin_address: format!("127.0.0.1:{admin_port}"),
        tr_enabled: false,
        write_timeout_secs: 5,
        sharding: ShardingConfig {
            enabled: true,
            default_function: ShardFunction::HdbSlotV1,
            two_phase_commit: true,
            reference_broadcast_guc: true,
            shards: vec![
                ShardGroupConfig {
                    id: "s0".into(),
                    primary: s0_addr.clone(),
                    slot_ranges: vec![(0, 8191)],
                    ..Default::default()
                },
                ShardGroupConfig {
                    id: "s1".into(),
                    primary: s1_addr.clone(),
                    slot_ranges: vec![(8192, 16383)],
                    ..Default::default()
                },
            ],
            tables: vec![
                ShardedTableConfig {
                    name: table.clone(),
                    class: TableShardClass::Sharded,
                    key_columns: vec![ShardKeyColumn {
                        name: "tenant_id".into(),
                        family: KeyFamily::Text,
                    }],
                    ..Default::default()
                },
                ShardedTableConfig {
                    name: ref_table.clone(),
                    class: TableShardClass::Reference,
                    ..Default::default()
                },
            ],
            ..Default::default()
        },
        ..Default::default()
    };
    cfg.add_node(&s0_addr, "primary").unwrap();
    cfg.add_node(&s1_addr, "primary").unwrap();
    cfg.switchover.max_hold_ms = 250;
    cfg.switchover.release_jitter_ms = 0;

    // Stage 0: Verify durable handover state initialization & reload against the live cluster config.
    {
        let rt = ShardRuntime::new(cfg.sharding.clone())
            .unwrap()
            .with_handover_state_path(&state_path)
            .unwrap();
        assert_eq!(rt.map.version(), 1);
    }

    let server = Arc::new(ProxyServer::new(cfg).unwrap());
    let srv_bg = server.clone();
    let srv_handle = tokio::spawn(async move {
        let _ = srv_bg.run().await;
    });

    let http = reqwest::Client::new();
    let admin = format!("http://127.0.0.1:{admin_port}");
    for _ in 0..100 {
        if http.get(format!("{admin}/health")).send().await.is_ok() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    let conn_str = match &password {
        Some(pw) => format!(
            "host=127.0.0.1 port={pg_port} user={user} password={pw} dbname={database} sslmode=disable"
        ),
        None => format!(
            "host=127.0.0.1 port={pg_port} user={user} dbname={database} sslmode=disable"
        ),
    };
    let (client, connection) = tokio_postgres::connect(&conn_str, tokio_postgres::NoTls)
        .await
        .expect("connect to proxy fronting live Nano shards");
    let conn_task = tokio::spawn(async move {
        let _ = connection.await;
    });

    // Stage 1: Baseline DDL + reference table write (exercises HD003 broadcaster path on Nano).
    client
        .batch_execute(&format!(
            "CREATE TABLE IF NOT EXISTS {table} (tenant_id TEXT NOT NULL, seq BIGINT NOT NULL)"
        ))
        .await
        .expect("create drill table");
    client
        .batch_execute(&format!(
            "CREATE TABLE IF NOT EXISTS {ref_table} (code TEXT PRIMARY KEY)"
        ))
        .await
        .expect("create drill reference table");
    client
        .simple_query(&format!(
            "INSERT INTO {ref_table} (code) VALUES ('DRILL') ON CONFLICT DO NOTHING"
        ))
        .await
        .expect("reference broadcast write (HD003-safe)");

    // Stage 2: Slot handover hold across max_hold_ms (250ms) -> complete_move.
    let (drill_key, drill_slot) = find_key_for_slot_range(0, 1023);
    let bh = http
        .post(format!("{admin}/api/sharding/map"))
        .json(&serde_json::json!({
            "action": "begin_handover",
            "shard_id": "s0",
            "start_slot": drill_slot,
            "end_slot": drill_slot,
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(bh.status(), 200);

    let (write_client, write_conn) = tokio_postgres::connect(&conn_str, tokio_postgres::NoTls)
        .await
        .expect("connect second client for held write");
    let write_conn_task = tokio::spawn(async move {
        let _ = write_conn.await;
    });
    let write_sql = format!("INSERT INTO {table} (tenant_id, seq) VALUES ('{drill_key}', 1)");
    let held_done = Arc::new(AtomicBool::new(false));
    let held_done_bg = held_done.clone();
    let held_task = tokio::spawn(async move {
        let res = write_client.simple_query(&write_sql).await;
        held_done_bg.store(true, Ordering::SeqCst);
        res
    });

    // Sleep past max_hold_ms=250ms to confirm write stays held rather than falling back to s0.
    tokio::time::sleep(Duration::from_millis(400)).await;
    assert!(
        !held_done.load(Ordering::SeqCst),
        "live Nano drill: write must remain held past max_hold_ms until confirmed"
    );

    let cm = http
        .post(format!("{admin}/api/sharding/map"))
        .json(&serde_json::json!({
            "action": "complete_move",
            "from_shard": "s0",
            "to_shard": "s1",
            "start_slot": drill_slot,
            "end_slot": drill_slot,
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(cm.status(), 200);

    // After cutover, the held write either succeeds on s1 (if Nano also moved the slot)
    // or receives HD001 from Nano if the cluster did not relocate the slot.
    let _ = held_task.await.unwrap();

    // Stage 3: Inspect `/api/sharding/status` & `/metrics/prometheus` for HD001/HD002/HD003 counters.
    let status: serde_json::Value = http
        .get(format!("{admin}/api/sharding/status"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(status["enabled"], true);

    let prom = http
        .get(format!("{admin}/metrics/prometheus"))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(prom.contains("helios_shard_handover_holds_total"));
    assert!(prom.contains("helios_shard_retries_total{code=\"HD001\"}"));
    assert!(prom.contains("helios_shard_retries_total{code=\"HD002\"}"));
    assert!(prom.contains("helios_shard_retries_total{code=\"HD003\"}"));

    write_conn_task.abort();
    conn_task.abort();
    server.shutdown();
    srv_handle.abort();
}
