//! Per-shard primary/standby replication groups.
//!
//! Each configured shard owns an isolated [`ShardReplicationGroup`] backed by
//! its own [`PrimaryTracker`], monotonic timeline and retired-leader fence, and
//! strictly shard-local standby list. A promotion, split-brain conflict, or
//! standby outage on one shard never leaks into or disturbs any other shard.

use crate::backend::{BackendClient, BackendConfig};
use crate::primary_tracker::{choose_by_timeline, PrimaryTracker};
use crate::sharding::map::{ShardGroupState, ShardMap, ShardMapSnapshot};
use parking_lot::{Mutex, RwLock};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use uuid::Uuid;

fn default_true() -> bool {
    true
}

fn default_poll_interval_ms() -> u64 {
    1_000
}

fn default_probe_timeout_ms() -> u64 {
    2_000
}

/// Tunable replication-tracking parameters for sharded clusters.
///
/// Embedded cleanly inside `ShardRuntime` (and optionally wired into
/// `[sharding.replication]` in `proxy.toml`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShardReplicationConfig {
    /// Interval between per-shard primary/standby probes in milliseconds.
    #[serde(default = "default_poll_interval_ms")]
    pub poll_interval_ms: u64,
    /// Per-node connect/query timeout for replication probes in milliseconds.
    #[serde(default = "default_probe_timeout_ms")]
    pub probe_timeout_ms: u64,
    /// Fail closed on writes to a shard whose members report conflicting write
    /// authority with tied or unknown timelines.
    #[serde(default = "default_true")]
    pub fail_closed_on_conflict: bool,
    /// Automatically follow a promoted standby on a strictly newer timeline or
    /// after the prior primary is no longer writable.
    #[serde(default = "default_true")]
    pub auto_follow_promotion: bool,
}

impl Default for ShardReplicationConfig {
    fn default() -> Self {
        Self {
            poll_interval_ms: default_poll_interval_ms(),
            probe_timeout_ms: default_probe_timeout_ms(),
            fail_closed_on_conflict: true,
            auto_follow_promotion: true,
        }
    }
}

/// Observed role of one member within its shard's replication group.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ShardMemberRole {
    Primary,
    Standby,
    RetiredOldPrimary,
    Unreachable,
    Conflict,
}

/// Result of probing one member of a shard replication group.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShardMemberProbe {
    pub addr: String,
    /// `Some(false)` = writable primary, `Some(true)` = standby in recovery, `None` = unreachable.
    pub in_recovery: Option<bool>,
    /// Database timeline id (`pg_control_checkpoint().timeline_id` or Nano epoch).
    pub timeline: Option<u64>,
    /// Standby replay LSN if reported.
    pub replay_lsn: Option<u64>,
    /// Primary current WAL LSN if reported.
    pub primary_lsn: Option<u64>,
    /// Computed replication lag in bytes if known.
    pub lag_bytes: Option<u64>,
    /// Whether the probe connected and answered cleanly.
    pub healthy: bool,
}

impl ShardMemberProbe {
    /// Convenience constructor for a healthy writable primary probe.
    pub fn primary(addr: impl Into<String>, timeline: Option<u64>) -> Self {
        Self {
            addr: addr.into(),
            in_recovery: Some(false),
            timeline,
            replay_lsn: None,
            primary_lsn: None,
            lag_bytes: None,
            healthy: true,
        }
    }

    /// Convenience constructor for a healthy read-only standby probe.
    pub fn standby(addr: impl Into<String>, timeline: Option<u64>, lag_bytes: Option<u64>) -> Self {
        Self {
            addr: addr.into(),
            in_recovery: Some(true),
            timeline,
            replay_lsn: None,
            primary_lsn: None,
            lag_bytes,
            healthy: true,
        }
    }

    /// Convenience constructor for an unreachable / crashed member.
    pub fn unreachable(addr: impl Into<String>) -> Self {
        Self {
            addr: addr.into(),
            in_recovery: None,
            timeline: None,
            replay_lsn: None,
            primary_lsn: None,
            lag_bytes: None,
            healthy: false,
        }
    }
}

/// Last known state of a single member inside a shard replication group.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShardMemberState {
    pub addr: String,
    pub role: ShardMemberRole,
    pub in_recovery: Option<bool>,
    pub timeline: Option<u64>,
    pub replay_lsn: Option<u64>,
    pub primary_lsn: Option<u64>,
    pub lag_bytes: Option<u64>,
    pub healthy: bool,
}

/// Outcome of applying a poll round to one shard's replication group.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ShardPollOutcome {
    /// Current primary remained valid with no leader change.
    Unchanged {
        primary: String,
        timeline: Option<u64>,
    },
    /// A standby belonging to this shard was promoted to primary.
    Promoted {
        old_primary: Option<String>,
        new_primary: String,
        timeline: Option<u64>,
        epoch: u64,
        map_version: u64,
    },
    /// A stale or retired writable candidate was rejected by the monotonic timeline fence.
    RejectedStale {
        candidate: String,
        timeline: Option<u64>,
        fenced_floor: Option<u64>,
    },
    /// Multiple members reported writable without a strictly winning timeline; shard fenced.
    FencedConflict { timeline_floor: Option<u64> },
    /// No member of this shard reported writable in this round.
    NoWritablePrimary,
}

/// Serializable status snapshot of one shard's replication group.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ShardGroupReplicationStatus {
    pub shard_id: String,
    pub current_primary: Option<String>,
    pub eligible_standbys: Vec<String>,
    pub authority_epoch: u64,
    pub fenced_timeline: Option<u64>,
    pub writable: bool,
    pub conflict_unresolved: bool,
    pub promotions_total: u64,
    pub rejected_stale_reports_total: u64,
    pub conflicts_total: u64,
    pub foreign_probes_ignored_total: u64,
    pub members: Vec<ShardMemberState>,
}

/// Monotonic timeline and retired-leader fence scoped strictly to one shard.
#[derive(Debug, Default)]
struct ShardTimelineFence {
    highest_timeline: u64,
    conflict_floor: Option<u64>,
    conflict_unresolved: bool,
    retired_primaries: HashMap<String, Option<u64>>,
    rejected_stale_total: u64,
}

impl ShardTimelineFence {
    fn floor(&self) -> Option<u64> {
        (self.highest_timeline > 0).then_some(self.highest_timeline)
    }

    fn observe_conflict(&mut self, max_timeline: Option<u64>) {
        if let Some(t) = max_timeline {
            if t > self.highest_timeline {
                self.highest_timeline = t;
            }
        }
        let floor = max_timeline
            .unwrap_or(self.highest_timeline)
            .max(self.highest_timeline);
        self.conflict_floor = Some(self.conflict_floor.map_or(floor, |p| p.max(floor)));
        self.conflict_unresolved = true;
    }

    fn check_and_record(&mut self, addr: &str, timeline: Option<u64>) -> bool {
        if self.conflict_unresolved {
            let floor = self.conflict_floor.unwrap_or(self.highest_timeline);
            match timeline {
                Some(t) if t > floor => {
                    self.highest_timeline = t;
                    self.conflict_floor = None;
                    self.conflict_unresolved = false;
                    self.retired_primaries.remove(addr);
                    return true;
                }
                _ => {
                    self.rejected_stale_total = self.rejected_stale_total.saturating_add(1);
                    return false;
                }
            }
        }
        if let Some(&retired_tl) = self.retired_primaries.get(addr) {
            let floor = retired_tl
                .unwrap_or(self.highest_timeline)
                .max(self.highest_timeline);
            match timeline {
                Some(t) if t > floor => {
                    self.highest_timeline = t;
                    self.retired_primaries.remove(addr);
                    return true;
                }
                _ => {
                    self.rejected_stale_total = self.rejected_stale_total.saturating_add(1);
                    return false;
                }
            }
        }
        if self.highest_timeline == 0 {
            if let Some(t) = timeline {
                if t > 0 {
                    self.highest_timeline = t;
                }
            }
            return true;
        }
        match timeline {
            Some(t) if t >= self.highest_timeline => {
                self.highest_timeline = t;
                true
            }
            _ => {
                self.rejected_stale_total = self.rejected_stale_total.saturating_add(1);
                false
            }
        }
    }

    fn retire(&mut self, old_addr: &str, old_timeline: Option<u64>) {
        let floor = old_timeline.or_else(|| self.floor());
        self.retired_primaries
            .entry(old_addr.to_string())
            .and_modify(|prev| {
                *prev = match (*prev, floor) {
                    (Some(a), Some(b)) => Some(a.max(b)),
                    (None, b) => b,
                    (a, None) => a,
                };
            })
            .or_insert(floor);
    }

    fn override_floor(&mut self, new_floor: u64) {
        self.highest_timeline = new_floor;
        self.conflict_floor = None;
        self.conflict_unresolved = false;
        self.retired_primaries.clear();
    }
}

#[derive(Debug)]
struct GroupInner {
    members: Vec<(Uuid, String)>,
    current_primary: Option<String>,
    current_timeline: Option<u64>,
    authority_epoch: u64,
    writable: bool,
    fence: ShardTimelineFence,
    member_states: BTreeMap<String, ShardMemberState>,
    has_probed: bool,
    promotions_total: u64,
    conflicts_total: u64,
    foreign_probes_ignored_total: u64,
}

impl GroupInner {
    fn node_id_for(&self, addr: &str) -> Option<Uuid> {
        self.members
            .iter()
            .find(|(_, a)| a == addr)
            .map(|(id, _)| *id)
    }

    fn contains_member(&self, addr: &str) -> bool {
        self.members.iter().any(|(_, a)| a == addr)
    }

    fn eligible_standbys_vec(&self) -> Vec<String> {
        let cur_p = self.current_primary.as_deref();
        let floor = self.fence.floor();
        self.members
            .iter()
            .filter_map(|(_, addr)| {
                if cur_p == Some(addr.as_str()) {
                    return None;
                }
                let st = self.member_states.get(addr)?;
                if !st.healthy || st.in_recovery != Some(true) {
                    return None;
                }
                if let (Some(tl), Some(fl)) = (st.timeline, floor) {
                    if tl < fl {
                        return None;
                    }
                }
                Some(addr.clone())
            })
            .collect()
    }
}

/// Isolated replication group for a single shard (`primary` + its own `replicas`).
pub struct ShardReplicationGroup {
    shard_id: String,
    tracker: Arc<PrimaryTracker>,
    inner: Mutex<GroupInner>,
}

impl ShardReplicationGroup {
    pub fn new(shard: &ShardGroupState) -> Self {
        let tracker = Arc::new(PrimaryTracker::new_standalone());
        let mut members = Vec::with_capacity(1 + shard.replicas.len());
        let mut member_states = BTreeMap::new();

        let primary_id = Uuid::new_v4();
        members.push((primary_id, shard.primary.clone()));
        member_states.insert(
            shard.primary.clone(),
            ShardMemberState {
                addr: shard.primary.clone(),
                role: ShardMemberRole::Primary,
                in_recovery: Some(false),
                timeline: None,
                replay_lsn: None,
                primary_lsn: None,
                lag_bytes: None,
                healthy: true,
            },
        );
        tracker.set_primary(primary_id, shard.primary.clone());
        tracker.confirm_primary();

        for rep in &shard.replicas {
            if members.iter().any(|(_, a)| a == rep) {
                continue;
            }
            members.push((Uuid::new_v4(), rep.clone()));
            member_states.insert(
                rep.clone(),
                ShardMemberState {
                    addr: rep.clone(),
                    role: ShardMemberRole::Standby,
                    in_recovery: Some(true),
                    timeline: None,
                    replay_lsn: None,
                    primary_lsn: None,
                    lag_bytes: None,
                    healthy: true,
                },
            );
        }

        Self {
            shard_id: shard.id.clone(),
            tracker,
            inner: Mutex::new(GroupInner {
                members,
                current_primary: Some(shard.primary.clone()),
                current_timeline: None,
                authority_epoch: shard.authority_epoch.max(1),
                writable: shard.writable,
                fence: ShardTimelineFence::default(),
                member_states,
                has_probed: false,
                promotions_total: 0,
                conflicts_total: 0,
                foreign_probes_ignored_total: 0,
            }),
        }
    }

    pub fn shard_id(&self) -> &str {
        &self.shard_id
    }

    /// Underlying per-shard [`PrimaryTracker`] instance.
    pub fn primary_tracker(&self) -> Arc<PrimaryTracker> {
        Arc::clone(&self.tracker)
    }

    /// Synchronize configured membership when a shard map update adds/removes replicas
    /// without ever lowering the monotonic timeline fence or authority epoch.
    pub fn sync_from_shard_state(&self, shard: &ShardGroupState) {
        let mut g = self.inner.lock();
        let mut wanted = Vec::with_capacity(1 + shard.replicas.len());
        wanted.push(shard.primary.clone());
        for rep in &shard.replicas {
            if !wanted.contains(rep) {
                wanted.push(rep.clone());
            }
        }
        g.members.retain(|(_, a)| wanted.contains(a));
        for addr in &wanted {
            if !g.contains_member(addr) {
                let id = Uuid::new_v4();
                g.members.push((id, addr.clone()));
                g.member_states
                    .entry(addr.clone())
                    .or_insert_with(|| ShardMemberState {
                        addr: addr.clone(),
                        role: if *addr == shard.primary {
                            ShardMemberRole::Primary
                        } else {
                            ShardMemberRole::Standby
                        },
                        in_recovery: Some(*addr != shard.primary),
                        timeline: None,
                        replay_lsn: None,
                        primary_lsn: None,
                        lag_bytes: None,
                        healthy: true,
                    });
            }
        }
        g.member_states.retain(|a, _| wanted.contains(a));
        g.authority_epoch = g.authority_epoch.max(shard.authority_epoch);
        if !g.has_probed {
            g.current_primary = Some(shard.primary.clone());
            g.writable = shard.writable;
            if let Some(pid) = g.node_id_for(&shard.primary) {
                if self.tracker.get_primary_address().as_deref() != Some(shard.primary.as_str()) {
                    self.tracker.set_primary(pid, shard.primary.clone());
                    self.tracker.confirm_primary();
                }
            }
        }
    }

    pub fn is_member(&self, addr: &str) -> bool {
        self.inner.lock().contains_member(addr)
    }

    pub fn members(&self) -> Vec<String> {
        self.inner
            .lock()
            .members
            .iter()
            .map(|(_, a)| a.clone())
            .collect()
    }

    pub fn current_primary(&self) -> Option<String> {
        self.inner.lock().current_primary.clone()
    }

    pub fn authority_epoch(&self) -> u64 {
        self.inner.lock().authority_epoch
    }

    pub fn fenced_timeline(&self) -> Option<u64> {
        self.inner.lock().fence.floor()
    }

    pub fn is_writable(&self) -> bool {
        let g = self.inner.lock();
        g.writable && !g.fence.conflict_unresolved && g.current_primary.is_some()
    }

    /// Reason writes to this shard must fail closed, or `None` when write authority is healthy.
    pub fn fenced_reason(&self) -> Option<String> {
        let g = self.inner.lock();
        if g.fence.conflict_unresolved {
            return Some(format!(
                "shard {:?} has conflicting writable primaries with no strictly higher timeline (floor {:?}); writes fenced",
                self.shard_id,
                g.fence.floor()
            ));
        }
        if g.has_probed && (!g.writable || g.current_primary.is_none()) {
            return Some(format!(
                "shard {:?} currently has no valid writable primary (authority fenced or primary unreachable)",
                self.shard_id
            ));
        }
        None
    }

    /// Standbys of THIS shard verified eligible for read offload.
    ///
    /// Returns `None` before the first probe round so static deployments keep using
    /// configured `shard.replicas` + health-checker state unchanged. Once probed, returns
    /// `Some(standbys)` strictly scoped to healthy in-recovery members of this shard.
    pub fn eligible_standbys(&self) -> Option<Vec<String>> {
        let g = self.inner.lock();
        if !g.has_probed {
            return None;
        }
        Some(g.eligible_standbys_vec())
    }

    /// Apply one round of member probes strictly for this shard under monotonic
    /// timeline and retired-leader fencing. Any probe whose address does not belong
    /// to this shard is ignored so cross-shard bleed is impossible.
    pub fn apply_probe_round(
        &self,
        probes: &[ShardMemberProbe],
        map: &ShardMap,
        fail_closed_on_conflict: bool,
        auto_follow_promotion: bool,
    ) -> ShardPollOutcome {
        let mut g = self.inner.lock();
        g.has_probed = true;

        let mut writable_candidates: Vec<(usize, Option<u64>, String)> = Vec::new();
        for probe in probes {
            let Some(member_idx) = g.members.iter().position(|(_, a)| a == &probe.addr) else {
                g.foreign_probes_ignored_total = g.foreign_probes_ignored_total.saturating_add(1);
                tracing::debug!(
                    shard = %self.shard_id,
                    foreign_addr = %probe.addr,
                    "ignoring replication probe for address outside shard group"
                );
                continue;
            };
            let role = if !probe.healthy || probe.in_recovery.is_none() {
                ShardMemberRole::Unreachable
            } else if probe.in_recovery == Some(true) {
                ShardMemberRole::Standby
            } else {
                writable_candidates.push((member_idx, probe.timeline, probe.addr.clone()));
                ShardMemberRole::Primary
            };
            g.member_states.insert(
                probe.addr.clone(),
                ShardMemberState {
                    addr: probe.addr.clone(),
                    role,
                    in_recovery: probe.in_recovery,
                    timeline: probe.timeline,
                    replay_lsn: probe.replay_lsn,
                    primary_lsn: probe.primary_lsn,
                    lag_bytes: probe.lag_bytes,
                    healthy: probe.healthy,
                },
            );
        }

        let outcome = match writable_candidates.as_slice() {
            [] => {
                // No member reported writable. Never fall back to a retired primary.
                g.writable = false;
                g.current_primary = None;
                self.tracker.clear_primary();
                let _ = map.set_shard_writable_by_id(&self.shard_id, false);
                ShardPollOutcome::NoWritablePrimary
            }
            [(member_idx, timeline, addr)] => {
                if !auto_follow_promotion
                    && g.current_primary.as_deref().is_some_and(|cur| cur != addr)
                {
                    return ShardPollOutcome::Unchanged {
                        primary: g.current_primary.clone().unwrap_or_default(),
                        timeline: g.current_timeline,
                    };
                }
                if !g.fence.check_and_record(addr, *timeline) {
                    if let Some(st) = g.member_states.get_mut(addr) {
                        st.role = ShardMemberRole::RetiredOldPrimary;
                    }
                    let floor = g.fence.floor();
                    if g.current_primary.as_deref() == Some(addr.as_str()) {
                        g.current_primary = None;
                        g.writable = false;
                        self.tracker.clear_primary();
                        let _ = map.set_shard_writable_by_id(&self.shard_id, false);
                    }
                    return ShardPollOutcome::RejectedStale {
                        candidate: addr.clone(),
                        timeline: *timeline,
                        fenced_floor: floor,
                    };
                }
                let old_primary = g.current_primary.clone();
                let old_timeline = g.current_timeline;
                let node_id = g.members[*member_idx].0;
                let changed = old_primary.as_deref() != Some(addr.as_str());
                if changed {
                    if let Some(ref old) = old_primary {
                        g.fence.retire(old, old_timeline);
                        if let Some(st) = g.member_states.get_mut(old) {
                            if st.in_recovery != Some(true) {
                                st.role = ShardMemberRole::RetiredOldPrimary;
                            }
                        }
                    }
                    g.current_primary = Some(addr.clone());
                    g.current_timeline = *timeline;
                    g.authority_epoch = g.authority_epoch.saturating_add(1);
                    g.writable = true;
                    g.promotions_total = g.promotions_total.saturating_add(1);
                    let next_epoch = g.authority_epoch;
                    self.tracker.set_primary(node_id, addr.clone());
                    self.tracker.confirm_primary();
                    let map_version =
                        match map.promote_shard_primary(&self.shard_id, addr, next_epoch) {
                            Ok(v) => v,
                            Err(e) => {
                                tracing::warn!(
                                    shard = %self.shard_id,
                                    new_primary = %addr,
                                    error = %e,
                                    "failed to publish shard promotion to shard map"
                                );
                                map.version()
                            }
                        };
                    ShardPollOutcome::Promoted {
                        old_primary,
                        new_primary: addr.clone(),
                        timeline: *timeline,
                        epoch: next_epoch,
                        map_version,
                    }
                } else {
                    g.current_timeline = (*timeline).or(g.current_timeline);
                    if !g.writable {
                        g.writable = true;
                        let _ = map.set_shard_writable_by_id(&self.shard_id, true);
                    }
                    ShardPollOutcome::Unchanged {
                        primary: addr.clone(),
                        timeline: g.current_timeline,
                    }
                }
            }
            many => {
                g.conflicts_total = g.conflicts_total.saturating_add(1);
                let choices: Vec<(usize, Option<u64>)> =
                    many.iter().map(|(idx, tl, _)| (*idx, *tl)).collect();
                let max_tl = many.iter().filter_map(|(_, tl, _)| *tl).max();
                if let Some(winner_member_idx) = choose_by_timeline(&choices) {
                    let (winner_addr, winner_tl) = many
                        .iter()
                        .find(|(idx, _, _)| *idx == winner_member_idx)
                        .map(|(_, tl, a)| (a.clone(), *tl))
                        .unwrap();
                    if g.fence.check_and_record(&winner_addr, winner_tl) {
                        let old_primary = g.current_primary.clone();
                        let old_timeline = g.current_timeline;
                        for (_, loser_tl, loser_addr) in many {
                            if loser_addr != &winner_addr {
                                g.fence.retire(loser_addr, *loser_tl);
                                if let Some(st) = g.member_states.get_mut(loser_addr) {
                                    st.role = ShardMemberRole::RetiredOldPrimary;
                                }
                            }
                        }
                        if let Some(ref old) = old_primary {
                            if old != &winner_addr {
                                g.fence.retire(old, old_timeline);
                            }
                        }
                        let changed = old_primary.as_deref() != Some(winner_addr.as_str());
                        g.current_primary = Some(winner_addr.clone());
                        g.current_timeline = winner_tl;
                        g.writable = true;
                        let winner_id = g.members[winner_member_idx].0;
                        if changed {
                            g.authority_epoch = g.authority_epoch.saturating_add(1);
                            g.promotions_total = g.promotions_total.saturating_add(1);
                            let next_epoch = g.authority_epoch;
                            self.tracker.set_primary(winner_id, winner_addr.clone());
                            self.tracker.confirm_primary();
                            let map_version = map
                                .promote_shard_primary(&self.shard_id, &winner_addr, next_epoch)
                                .unwrap_or_else(|_| map.version());
                            return ShardPollOutcome::Promoted {
                                old_primary,
                                new_primary: winner_addr,
                                timeline: winner_tl,
                                epoch: next_epoch,
                                map_version,
                            };
                        }
                        let _ = map.set_shard_writable_by_id(&self.shard_id, true);
                        return ShardPollOutcome::Unchanged {
                            primary: winner_addr,
                            timeline: winner_tl,
                        };
                    }
                }
                // Unresolved split-brain within this shard: fence writes for THIS shard only.
                g.fence.observe_conflict(max_tl);
                for (_, _, conflict_addr) in many {
                    if let Some(st) = g.member_states.get_mut(conflict_addr) {
                        st.role = ShardMemberRole::Conflict;
                    }
                }
                if fail_closed_on_conflict {
                    g.current_primary = None;
                    g.writable = false;
                    self.tracker.clear_primary();
                    let _ = map.set_shard_writable_by_id(&self.shard_id, false);
                }
                ShardPollOutcome::FencedConflict {
                    timeline_floor: g.fence.floor(),
                }
            }
        };

        outcome
    }

    /// Operator recovery override: reset this shard's monotonic timeline and
    /// retired-leader fence to `new_floor`, leaving all other shards untouched.
    pub fn override_timeline_floor(&self, new_floor: u64, reason: &str, map: &ShardMap) {
        let mut g = self.inner.lock();
        let old_floor = g.fence.highest_timeline;
        g.fence.override_floor(new_floor);
        g.writable = g.current_primary.is_some();
        if g.writable {
            let _ = map.set_shard_writable_by_id(&self.shard_id, true);
        }
        self.tracker.override_timeline_floor(new_floor, reason);
        tracing::warn!(
            shard = %self.shard_id,
            old_floor,
            new_floor,
            reason,
            "shard replication group: operator overrode timeline fence floor"
        );
    }

    /// Connect to each member of THIS shard and probe `pg_is_in_recovery()` plus
    /// `pg_control_checkpoint().timeline_id`, then feed the results into
    /// [`Self::apply_probe_round`].
    pub async fn probe_live<F>(
        &self,
        cfg_for_addr: F,
        map: &ShardMap,
        fail_closed_on_conflict: bool,
        auto_follow_promotion: bool,
    ) -> ShardPollOutcome
    where
        F: Fn(&str) -> Option<(BackendConfig, Option<String>)>,
    {
        let addrs = self.members();
        let mut probes = Vec::with_capacity(addrs.len());
        for addr in addrs {
            let Some((cfg, sni)) = cfg_for_addr(&addr) else {
                probes.push(ShardMemberProbe::unreachable(addr));
                continue;
            };
            probes.push(probe_single_shard_member(&addr, &cfg, sni.as_deref()).await);
        }
        self.apply_probe_round(&probes, map, fail_closed_on_conflict, auto_follow_promotion)
    }

    pub fn snapshot_status(&self) -> ShardGroupReplicationStatus {
        let g = self.inner.lock();
        let eligible_standbys = if g.has_probed {
            g.eligible_standbys_vec()
        } else {
            let cur_p = g.current_primary.as_deref();
            g.members
                .iter()
                .filter(|(_, a)| cur_p != Some(a.as_str()))
                .map(|(_, a)| a.clone())
                .collect()
        };
        ShardGroupReplicationStatus {
            shard_id: self.shard_id.clone(),
            current_primary: g.current_primary.clone(),
            eligible_standbys,
            authority_epoch: g.authority_epoch,
            fenced_timeline: g.fence.floor(),
            writable: g.writable && !g.fence.conflict_unresolved && g.current_primary.is_some(),
            conflict_unresolved: g.fence.conflict_unresolved,
            promotions_total: g.promotions_total,
            rejected_stale_reports_total: g.fence.rejected_stale_total,
            conflicts_total: g.conflicts_total,
            foreign_probes_ignored_total: g.foreign_probes_ignored_total,
            members: g.member_states.values().cloned().collect(),
        }
    }
}

/// Probe one shard node (`pg_is_in_recovery()` + best-effort `timeline_id` and WAL LSN).
async fn probe_single_shard_member(
    addr: &str,
    cfg: &BackendConfig,
    sni: Option<&str>,
) -> ShardMemberProbe {
    let Ok(mut client) = BackendClient::connect_with_sni(cfg, sni).await else {
        return ShardMemberProbe::unreachable(addr);
    };
    let in_recovery = match client.query_scalar("SELECT pg_is_in_recovery()").await {
        Ok(v) => match v.as_bool("pg_is_in_recovery") {
            Ok(Some(b)) => b,
            _ => {
                client.close().await;
                return ShardMemberProbe::unreachable(addr);
            }
        },
        Err(_) => {
            client.close().await;
            return ShardMemberProbe::unreachable(addr);
        }
    };
    let timeline = if !in_recovery {
        client
            .query_scalar("SELECT timeline_id::bigint FROM pg_control_checkpoint()")
            .await
            .ok()
            .and_then(|v| v.as_i64("timeline_id").ok().flatten())
            .and_then(|t| (t > 0).then_some(t as u64))
    } else {
        None
    };
    client.close().await;
    ShardMemberProbe {
        addr: addr.to_string(),
        in_recovery: Some(in_recovery),
        timeline,
        replay_lsn: None,
        primary_lsn: None,
        lag_bytes: None,
        healthy: true,
    }
}

/// Manages all per-shard replication groups inside a [`crate::sharding::ShardRuntime`].
pub struct ShardReplicationManager {
    groups: RwLock<BTreeMap<String, Arc<ShardReplicationGroup>>>,
    config: RwLock<ShardReplicationConfig>,
}

impl ShardReplicationManager {
    pub fn from_snapshot(snap: &ShardMapSnapshot) -> Self {
        let mut groups = BTreeMap::new();
        for shard in &snap.shards {
            groups.insert(
                shard.id.clone(),
                Arc::new(ShardReplicationGroup::new(shard)),
            );
        }
        Self {
            groups: RwLock::new(groups),
            config: RwLock::new(ShardReplicationConfig::default()),
        }
    }

    pub fn set_config(&self, cfg: ShardReplicationConfig) {
        *self.config.write() = cfg;
    }

    pub fn config(&self) -> ShardReplicationConfig {
        self.config.read().clone()
    }

    /// Reconcile replication groups with an updated [`ShardMapSnapshot`], preserving
    /// monotonic timeline fences for existing shards.
    pub fn sync_from_snapshot(&self, snap: &ShardMapSnapshot) {
        let mut groups = self.groups.write();
        let active_ids: HashMap<&str, &ShardGroupState> =
            snap.shards.iter().map(|s| (s.id.as_str(), s)).collect();
        groups.retain(|id, _| active_ids.contains_key(id.as_str()));
        for shard in &snap.shards {
            if let Some(existing) = groups.get(&shard.id) {
                existing.sync_from_shard_state(shard);
            } else {
                groups.insert(
                    shard.id.clone(),
                    Arc::new(ShardReplicationGroup::new(shard)),
                );
            }
        }
    }

    pub fn group(&self, shard_id: &str) -> Option<Arc<ShardReplicationGroup>> {
        self.groups.read().get(shard_id).cloned()
    }

    pub fn shard_ids(&self) -> Vec<String> {
        self.groups.read().keys().cloned().collect()
    }

    pub fn any_has_replicas(&self) -> bool {
        self.groups.read().values().any(|g| g.members().len() > 1)
    }

    /// Apply a probe round to one shard's replication group.
    pub fn apply_shard_probes(
        &self,
        shard_id: &str,
        probes: &[ShardMemberProbe],
        map: &ShardMap,
    ) -> Result<ShardPollOutcome, String> {
        let group = self
            .group(shard_id)
            .ok_or_else(|| format!("unknown shard {shard_id:?}"))?;
        let cfg = self.config();
        Ok(group.apply_probe_round(
            probes,
            map,
            cfg.fail_closed_on_conflict,
            cfg.auto_follow_promotion,
        ))
    }

    /// Explicitly promote a standby of `shard_id` through its monotonic timeline fence
    /// and update `map` atomically. Refuses any address that does not belong to `shard_id`.
    pub fn promote_shard(
        &self,
        shard_id: &str,
        new_primary: &str,
        timeline: Option<u64>,
        map: &ShardMap,
    ) -> Result<ShardPollOutcome, String> {
        let group = self
            .group(shard_id)
            .ok_or_else(|| format!("unknown shard {shard_id:?}"))?;
        if !group.is_member(new_primary) {
            return Err(format!(
                "{new_primary} does not belong to shard {shard_id:?}; cross-shard promotion refused"
            ));
        }
        let members = group.members();
        let probes: Vec<ShardMemberProbe> = members
            .into_iter()
            .map(|addr| {
                if addr == new_primary {
                    ShardMemberProbe::primary(addr, timeline)
                } else {
                    ShardMemberProbe::unreachable(addr)
                }
            })
            .collect();
        let cfg = self.config();
        Ok(group.apply_probe_round(&probes, map, cfg.fail_closed_on_conflict, true))
    }

    /// Eligible read standbys strictly belonging to `shard_id`, or `None` if this
    /// shard has not yet been probed.
    pub fn eligible_standbys(&self, shard_id: &str) -> Option<Vec<String>> {
        self.group(shard_id)?.eligible_standbys()
    }

    /// True if `addr` is a registered member of `shard_id`.
    pub fn is_member_of_shard(&self, shard_id: &str, addr: &str) -> bool {
        self.group(shard_id).is_some_and(|g| g.is_member(addr))
    }

    /// Reason writes to `shard_id` must fail closed, or `None` when healthy.
    pub fn fenced_reason(&self, shard_id: &str) -> Option<String> {
        self.group(shard_id)?.fenced_reason()
    }

    /// Operator override of one shard's monotonic timeline fence floor.
    pub fn override_timeline_floor(
        &self,
        shard_id: &str,
        new_floor: u64,
        reason: &str,
        map: &ShardMap,
    ) -> Result<(), String> {
        let group = self
            .group(shard_id)
            .ok_or_else(|| format!("unknown shard {shard_id:?}"))?;
        group.override_timeline_floor(new_floor, reason, map);
        Ok(())
    }

    /// Probe every shard that has at least one standby (or all shards when `include_single_node`),
    /// returning per-shard outcomes.
    pub async fn poll_all_shards<F>(
        &self,
        include_single_node: bool,
        cfg_for_addr: F,
        map: &ShardMap,
    ) -> Vec<(String, ShardPollOutcome)>
    where
        F: Fn(&str) -> Option<(BackendConfig, Option<String>)>,
    {
        let cfg = self.config();
        let groups: Vec<Arc<ShardReplicationGroup>> =
            self.groups.read().values().cloned().collect();
        let mut results = Vec::with_capacity(groups.len());
        for group in groups {
            if !include_single_node && group.members().len() <= 1 {
                continue;
            }
            let out = group
                .probe_live(
                    &cfg_for_addr,
                    map,
                    cfg.fail_closed_on_conflict,
                    cfg.auto_follow_promotion,
                )
                .await;
            results.push((group.shard_id().to_string(), out));
        }
        results
    }

    /// JSON view of all per-shard replication groups for `/api/sharding/status`.
    pub fn status_json(&self) -> serde_json::Value {
        let list: Vec<ShardGroupReplicationStatus> = self
            .groups
            .read()
            .values()
            .map(|g| g.snapshot_status())
            .collect();
        serde_json::to_value(list).unwrap_or_else(|_| serde_json::json!([]))
    }

    /// Prometheus metrics per shard replication group.
    pub fn format_prometheus(&self, out: &mut String) {
        use std::fmt::Write as _;
        let groups: Vec<ShardGroupReplicationStatus> = self
            .groups
            .read()
            .values()
            .map(|g| g.snapshot_status())
            .collect();
        if groups.is_empty() {
            return;
        }
        let _ = writeln!(
            out,
            "# HELP helios_shard_replication_promotions_total Primary promotions observed per shard group"
        );
        let _ = writeln!(
            out,
            "# TYPE helios_shard_replication_promotions_total counter"
        );
        for g in &groups {
            let _ = writeln!(
                out,
                "helios_shard_replication_promotions_total{{shard=\"{}\"}} {}",
                g.shard_id, g.promotions_total
            );
        }
        let _ = writeln!(
            out,
            "# HELP helios_shard_replication_fenced_timeline Highest monotonic timeline accepted per shard group"
        );
        let _ = writeln!(out, "# TYPE helios_shard_replication_fenced_timeline gauge");
        for g in &groups {
            let _ = writeln!(
                out,
                "helios_shard_replication_fenced_timeline{{shard=\"{}\"}} {}",
                g.shard_id,
                g.fenced_timeline.unwrap_or(0)
            );
        }
        let _ = writeln!(
            out,
            "# HELP helios_shard_replication_rejected_stale_total Stale or older-timeline primary reports rejected per shard group"
        );
        let _ = writeln!(
            out,
            "# TYPE helios_shard_replication_rejected_stale_total counter"
        );
        for g in &groups {
            let _ = writeln!(
                out,
                "helios_shard_replication_rejected_stale_total{{shard=\"{}\"}} {}",
                g.shard_id, g.rejected_stale_reports_total
            );
        }
        let _ = writeln!(
            out,
            "# HELP helios_shard_replication_conflicts_total Split-brain authority conflicts observed per shard group"
        );
        let _ = writeln!(
            out,
            "# TYPE helios_shard_replication_conflicts_total counter"
        );
        for g in &groups {
            let _ = writeln!(
                out,
                "helios_shard_replication_conflicts_total{{shard=\"{}\"}} {}",
                g.shard_id, g.conflicts_total
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{ShardGroupConfig, ShardingConfig};

    fn two_shard_cfg() -> ShardingConfig {
        ShardingConfig {
            enabled: true,
            shards: vec![
                ShardGroupConfig {
                    id: "s0".into(),
                    primary: "127.0.0.1:5401".into(),
                    replicas: vec!["127.0.0.1:5402".into()],
                    slot_ranges: vec![(0, 8191)],
                    ..Default::default()
                },
                ShardGroupConfig {
                    id: "s1".into(),
                    primary: "127.0.0.1:5411".into(),
                    replicas: vec!["127.0.0.1:5412".into()],
                    slot_ranges: vec![(8192, 16383)],
                    ..Default::default()
                },
            ],
            ..Default::default()
        }
    }

    #[test]
    fn per_shard_promotion_fences_old_timeline_without_cross_shard_bleed() {
        let cfg = two_shard_cfg();
        let map = ShardMap::from_config(&cfg);
        let mgr = ShardReplicationManager::from_snapshot(&map.snapshot());

        // Initial healthy poll on both shards (timeline 1).
        let o0 = mgr
            .apply_shard_probes(
                "s0",
                &[
                    ShardMemberProbe::primary("127.0.0.1:5401", Some(1)),
                    ShardMemberProbe::standby("127.0.0.1:5402", Some(1), Some(0)),
                ],
                &map,
            )
            .unwrap();
        assert!(
            matches!(o0, ShardPollOutcome::Unchanged { ref primary, .. } if primary == "127.0.0.1:5401")
        );
        let o1 = mgr
            .apply_shard_probes(
                "s1",
                &[
                    ShardMemberProbe::primary("127.0.0.1:5411", Some(1)),
                    ShardMemberProbe::standby("127.0.0.1:5412", Some(1), Some(0)),
                ],
                &map,
            )
            .unwrap();
        assert!(
            matches!(o1, ShardPollOutcome::Unchanged { ref primary, .. } if primary == "127.0.0.1:5411")
        );

        // Promote s0's standby (5402) to timeline 2 while old primary (5401) is unreachable.
        let promoted = mgr
            .apply_shard_probes(
                "s0",
                &[
                    ShardMemberProbe::unreachable("127.0.0.1:5401"),
                    ShardMemberProbe::primary("127.0.0.1:5402", Some(2)),
                ],
                &map,
            )
            .unwrap();
        match promoted {
            ShardPollOutcome::Promoted {
                old_primary,
                new_primary,
                timeline,
                epoch,
                ..
            } => {
                assert_eq!(old_primary.as_deref(), Some("127.0.0.1:5401"));
                assert_eq!(new_primary, "127.0.0.1:5402");
                assert_eq!(timeline, Some(2));
                assert_eq!(epoch, 2);
            }
            other => panic!("expected promotion on s0, got {other:?}"),
        }

        // Verify ShardMap and PrimaryTracker updated ONLY s0; s1 untouched.
        let snap = map.snapshot();
        assert_eq!(snap.shards[0].primary, "127.0.0.1:5402");
        assert_eq!(snap.shards[0].authority_epoch, 2);
        assert_eq!(snap.shards[1].primary, "127.0.0.1:5411");
        assert_eq!(snap.shards[1].authority_epoch, 1);
        assert_eq!(
            mgr.group("s0")
                .unwrap()
                .primary_tracker()
                .get_primary_address()
                .as_deref(),
            Some("127.0.0.1:5402")
        );
        assert_eq!(
            mgr.group("s1")
                .unwrap()
                .primary_tracker()
                .get_primary_address()
                .as_deref(),
            Some("127.0.0.1:5411")
        );

        // One missed poll of 5402 where stale old primary 5401 answers on timeline 1 MUST be rejected!
        let stale = mgr
            .apply_shard_probes(
                "s0",
                &[
                    ShardMemberProbe::primary("127.0.0.1:5401", Some(1)),
                    ShardMemberProbe::unreachable("127.0.0.1:5402"),
                ],
                &map,
            )
            .unwrap();
        assert!(matches!(
            stale,
            ShardPollOutcome::RejectedStale {
                ref candidate,
                timeline: Some(1),
                fenced_floor: Some(2),
            } if candidate == "127.0.0.1:5401"
        ));
        assert_eq!(map.snapshot().shards[0].primary, "127.0.0.1:5402");
        // Retired old primary is NOT an eligible read standby while claiming writable.
        assert!(mgr.eligible_standbys("s0").unwrap().is_empty());
        // s1's standby remains eligible with zero cross-shard bleed.
        assert_eq!(
            mgr.eligible_standbys("s1").unwrap(),
            vec!["127.0.0.1:5412".to_string()]
        );

        // Foreign probe for s1's node passed to s0 is ignored, and cross-shard promotion fails.
        let err = mgr.promote_shard("s0", "127.0.0.1:5412", Some(3), &map);
        assert!(err.is_err());
        let _ = mgr
            .apply_shard_probes(
                "s0",
                &[
                    ShardMemberProbe::primary("127.0.0.1:5411", Some(99)),
                    ShardMemberProbe::primary("127.0.0.1:5402", Some(2)),
                ],
                &map,
            )
            .unwrap();
        let st0 = mgr.group("s0").unwrap().snapshot_status();
        assert_eq!(st0.foreign_probes_ignored_total, 1);
        assert_eq!(st0.current_primary.as_deref(), Some("127.0.0.1:5402"));
    }

    #[test]
    fn split_brain_conflict_fences_only_affected_shard_until_higher_timeline_or_override() {
        let cfg = two_shard_cfg();
        let map = ShardMap::from_config(&cfg);
        let mgr = ShardReplicationManager::from_snapshot(&map.snapshot());

        // Tied timelines on s0 -> s0 fenced, s1 stays writable.
        let conflict = mgr
            .apply_shard_probes(
                "s0",
                &[
                    ShardMemberProbe::primary("127.0.0.1:5401", Some(2)),
                    ShardMemberProbe::primary("127.0.0.1:5402", Some(2)),
                ],
                &map,
            )
            .unwrap();
        assert!(matches!(
            conflict,
            ShardPollOutcome::FencedConflict {
                timeline_floor: Some(2)
            }
        ));
        assert!(mgr.fenced_reason("s0").is_some());
        assert!(!map.snapshot().shards[0].writable);
        assert!(mgr.fenced_reason("s1").is_none());
        assert!(map.snapshot().shards[1].writable);

        // Timeline 2 cannot clear conflict; timeline 3 clears it.
        let still_fenced = mgr
            .apply_shard_probes(
                "s0",
                &[
                    ShardMemberProbe::unreachable("127.0.0.1:5401"),
                    ShardMemberProbe::primary("127.0.0.1:5402", Some(2)),
                ],
                &map,
            )
            .unwrap();
        assert!(matches!(
            still_fenced,
            ShardPollOutcome::RejectedStale { .. }
        ));

        let resolved = mgr
            .apply_shard_probes(
                "s0",
                &[
                    ShardMemberProbe::unreachable("127.0.0.1:5401"),
                    ShardMemberProbe::primary("127.0.0.1:5402", Some(3)),
                ],
                &map,
            )
            .unwrap();
        assert!(matches!(
            resolved,
            ShardPollOutcome::Promoted {
                ref new_primary,
                timeline: Some(3),
                ..
            } if new_primary == "127.0.0.1:5402"
        ));
        assert!(mgr.fenced_reason("s0").is_none());
        assert!(map.snapshot().shards[0].writable);

        // Operator override clears a subsequent conflict floor.
        let _ = mgr
            .apply_shard_probes(
                "s0",
                &[
                    ShardMemberProbe::primary("127.0.0.1:5401", Some(4)),
                    ShardMemberProbe::primary("127.0.0.1:5402", Some(4)),
                ],
                &map,
            )
            .unwrap();
        assert!(mgr.fenced_reason("s0").is_some());
        mgr.override_timeline_floor("s0", 1, "operator rebuild", &map)
            .unwrap();
        let after_override = mgr
            .apply_shard_probes(
                "s0",
                &[
                    ShardMemberProbe::primary("127.0.0.1:5401", Some(2)),
                    ShardMemberProbe::standby("127.0.0.1:5402", Some(2), Some(0)),
                ],
                &map,
            )
            .unwrap();
        assert!(matches!(after_override, ShardPollOutcome::Promoted { .. }));
        assert_eq!(map.snapshot().shards[0].primary, "127.0.0.1:5401");
        assert_eq!(
            mgr.eligible_standbys("s0").unwrap(),
            vec!["127.0.0.1:5402".to_string()]
        );
    }
}
