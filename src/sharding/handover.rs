//! Durable, monotonic per-range slot handover state machine (`PX-W09` `S4`).
//!
//! Tracks live slot-range migrations through an explicit monotonic lifecycle:
//!
//! `Idle -> Preparing -> Holding -> Cutover -> Finalized | Aborted`
//!
//! Every state transition advances a strictly monotonic `generation` counter and,
//! when a state file path is configured, is persisted atomically (`write` +
//! `fsync` + `rename` + parent-dir `fsync`) before becoming visible in memory.
//! Illegal or regressive transitions (skipping phases, moving backwards, stale
//! generation/map-version/authority-epoch, or overlapping active ranges) are
//! rejected fail-closed.
//!
//! While a range is in flight (`Preparing`, `Holding`, or `Cutover`), writes
//! targeting any slot in that range wait on [`HandoverManager::wait_if_in_flight`]
//! up to the request's `write_timeout` even if the `SwitchoverGate` timer
//! (`[switchover] max_hold_ms`) has already expired. Held writes are released
//! ONLY upon explicit confirmation (`Finalized`, routing to the new owner at the
//! confirmed map version/epoch) or explicit `Aborted` (routing back to the old
//! owner); otherwise they are refused with a retryable SQLSTATE (`57P03`) and
//! never fall back silently to the old owner.

use crate::sharding::hash::HDB_SLOT_COUNT;
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fmt;
use std::io::Write as _;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use thiserror::Error;
use tokio::sync::Notify;

const PERSIST_SCHEMA_VERSION: u32 = 1;

/// Inclusive hash-slot range `[start, end]` within `0..16384`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct SlotRange {
    pub start: u16,
    pub end: u16,
}

impl SlotRange {
    /// Construct and validate an inclusive slot range `start..=end`.
    pub fn new(start: u16, end: u16) -> Result<Self, HandoverError> {
        if start > end || end >= HDB_SLOT_COUNT as u16 {
            return Err(HandoverError::InvalidSlotRange { start, end });
        }
        Ok(Self { start, end })
    }

    /// Construct a single-slot range `slot..=slot`.
    pub fn single(slot: u16) -> Result<Self, HandoverError> {
        Self::new(slot, slot)
    }

    /// Whether `slot` falls within `self.start..=self.end`.
    #[inline]
    pub fn contains(self, slot: u16) -> bool {
        slot >= self.start && slot <= self.end
    }

    /// Whether two inclusive ranges share at least one slot.
    #[inline]
    pub fn overlaps(self, other: Self) -> bool {
        self.start <= other.end && other.start <= self.end
    }
}

impl fmt::Display for SlotRange {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}..={}", self.start, self.end)
    }
}

/// Monotonic per-range handover lifecycle phase.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HandoverPhase {
    Idle,
    Preparing,
    Holding,
    Cutover,
    Finalized,
    Aborted,
}

impl HandoverPhase {
    /// Stable lowercase identifier for logs, JSON status, and CLI output.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Idle => "idle",
            Self::Preparing => "preparing",
            Self::Holding => "holding",
            Self::Cutover => "cutover",
            Self::Finalized => "finalized",
            Self::Aborted => "aborted",
        }
    }

    /// True while a slot move is actively in flight and writes must be held.
    #[inline]
    pub fn is_in_flight(self) -> bool {
        matches!(self, Self::Preparing | Self::Holding | Self::Cutover)
    }

    /// True when the move has reached a terminal state (`Finalized` or `Aborted`).
    #[inline]
    pub fn is_terminal(self) -> bool {
        matches!(self, Self::Finalized | Self::Aborted)
    }

    /// Exact legal state-transition matrix.
    pub fn can_transition_to(self, next: Self) -> bool {
        matches!(
            (self, next),
            (Self::Idle, Self::Preparing)
                | (Self::Preparing, Self::Holding)
                | (Self::Preparing, Self::Aborted)
                | (Self::Holding, Self::Cutover)
                | (Self::Holding, Self::Aborted)
                | (Self::Cutover, Self::Finalized)
                | (Self::Cutover, Self::Aborted)
        )
    }
}

impl fmt::Display for HandoverPhase {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Errors rejected by the handover state machine or its durable store.
#[derive(Debug, Error)]
pub enum HandoverError {
    #[error("invalid slot range {start}..={end} (must satisfy start <= end < {HDB_SLOT_COUNT})")]
    InvalidSlotRange { start: u16, end: u16 },

    #[error("invalid shard specification: {message}")]
    InvalidShard { message: String },

    #[error("illegal handover transition for range {range}: {from} -> {to}")]
    IllegalTransition {
        range: SlotRange,
        from: HandoverPhase,
        to: HandoverPhase,
    },

    #[error("slot range {requested} overlaps active handover {active} (phase={phase})")]
    OverlappingActiveRange {
        requested: SlotRange,
        active: SlotRange,
        phase: HandoverPhase,
    },

    #[error("generation mismatch for range {range}: expected {expected}, actual {actual}")]
    GenerationMismatch {
        range: SlotRange,
        expected: u64,
        actual: u64,
    },

    #[error("stale or regressive shard_map_version {provided} (minimum required: {minimum})")]
    StaleMapVersion { provided: u64, minimum: u64 },

    #[error("stale or regressive authority_epoch {provided} (minimum required: {minimum})")]
    StaleAuthorityEpoch { provided: u64, minimum: u64 },

    #[error("target shard mismatch for range {range}: expected {expected:?}, got {actual:?}")]
    TargetShardMismatch {
        range: SlotRange,
        expected: String,
        actual: String,
    },

    #[error("source shard mismatch for range {range}: expected {expected:?}, got {actual:?}")]
    SourceShardMismatch {
        range: SlotRange,
        expected: String,
        actual: String,
    },

    #[error("handover state I/O error at {path}: {source}")]
    Io {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },

    #[error("corrupt handover state file {path}: {message}")]
    CorruptState { path: PathBuf, message: String },

    #[error("failed to serialize handover state: {0}")]
    Serialization(String),
}

/// Per-range handover state record persisted across restarts.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RangeHandover {
    pub range: SlotRange,
    pub from_shard: String,
    #[serde(default)]
    pub to_shard: Option<String>,
    pub phase: HandoverPhase,
    /// Strictly monotonic transition generation across the entire manager.
    pub generation: u64,
    /// Generation at which this move entered `Preparing`.
    pub start_generation: u64,
    /// Shard map version active when this move entered `Preparing`.
    pub start_map_version: u64,
    /// Current (or confirmed final) shard map version for this move.
    pub map_version: u64,
    /// Current (or confirmed final) shard authority epoch for this move.
    pub authority_epoch: u64,
    /// Runtime-only `SwitchoverGate` generation associated with `Holding`.
    #[serde(skip)]
    pub gate_generation: Option<u64>,
    /// Optional human/diagnostic reason (e.g. operator note, abort reason, HD001 cause).
    #[serde(default)]
    pub reason: Option<String>,
}

/// Outcome returned by [`HandoverManager::wait_if_in_flight`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HandoverWaitOutcome {
    /// No active handover covers the target slot.
    Clear,
    /// The active handover was explicitly confirmed as `Finalized`; caller must
    /// re-snapshot `ShardMap` at `confirmed_map_version` and route to `to_shard`.
    Finalized {
        generation: u64,
        to_shard: String,
        confirmed_map_version: u64,
        authority_epoch: u64,
    },
    /// The active handover was explicitly `Aborted`; caller may proceed on `from_shard`.
    Aborted { generation: u64, from_shard: String },
    /// `write_timeout` expired while the handover remained in flight; caller
    /// MUST refuse the statement with a retryable SQLSTATE and NEVER fall back
    /// to the old owner.
    TimedOut {
        phase: HandoverPhase,
        generation: u64,
        range: SlotRange,
    },
}

/// Confirmed shard ownership and in-flight hold ranges restored from disk on startup.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RestoredOwnership {
    pub shard_slots: BTreeMap<String, Vec<(u16, u16)>>,
    pub shard_epochs: BTreeMap<String, u64>,
    pub confirmed_map_version: u64,
    pub active_handover_ranges: Vec<(String, u16, u16)>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct PersistedHandoverState {
    schema_version: u32,
    monotonic_generation: u64,
    confirmed_map_version: u64,
    #[serde(default)]
    confirmed_shard_slots: BTreeMap<String, Vec<(u16, u16)>>,
    #[serde(default)]
    confirmed_shard_epochs: BTreeMap<String, u64>,
    ranges: Vec<RangeHandover>,
}

#[derive(Debug, Clone)]
struct HandoverStateInner {
    monotonic_generation: u64,
    confirmed_map_version: u64,
    confirmed_shard_slots: BTreeMap<String, Vec<(u16, u16)>>,
    confirmed_shard_epochs: BTreeMap<String, u64>,
    ranges: BTreeMap<SlotRange, RangeHandover>,
}

impl HandoverStateInner {
    fn new(initial_map_version: u64) -> Self {
        Self {
            monotonic_generation: 0,
            confirmed_map_version: initial_map_version,
            confirmed_shard_slots: BTreeMap::new(),
            confirmed_shard_epochs: BTreeMap::new(),
            ranges: BTreeMap::new(),
        }
    }

    fn active_count(&self) -> usize {
        self.ranges
            .values()
            .filter(|r| r.phase.is_in_flight())
            .count()
    }

    fn active_for_slot(&self, slot: u16) -> Option<&RangeHandover> {
        self.ranges
            .values()
            .find(|r| r.phase.is_in_flight() && r.range.contains(slot))
    }

    fn active_handover_tuples(&self) -> Vec<(String, u16, u16)> {
        self.ranges
            .values()
            .filter(|r| r.phase.is_in_flight())
            .map(|r| (r.from_shard.clone(), r.range.start, r.range.end))
            .collect()
    }

    fn to_persisted(&self) -> PersistedHandoverState {
        PersistedHandoverState {
            schema_version: PERSIST_SCHEMA_VERSION,
            monotonic_generation: self.monotonic_generation,
            confirmed_map_version: self.confirmed_map_version,
            confirmed_shard_slots: self.confirmed_shard_slots.clone(),
            confirmed_shard_epochs: self.confirmed_shard_epochs.clone(),
            ranges: self.ranges.values().cloned().collect(),
        }
    }

    fn from_persisted(
        path: &Path,
        raw: PersistedHandoverState,
        initial_map_version: u64,
    ) -> Result<Self, HandoverError> {
        if raw.schema_version != PERSIST_SCHEMA_VERSION {
            return Err(HandoverError::CorruptState {
                path: path.to_path_buf(),
                message: format!(
                    "unsupported schema_version {} (expected {PERSIST_SCHEMA_VERSION})",
                    raw.schema_version
                ),
            });
        }
        let mut ranges = BTreeMap::new();
        let mut active_ranges: Vec<SlotRange> = Vec::new();
        for rec in raw.ranges {
            SlotRange::new(rec.range.start, rec.range.end).map_err(|e| {
                HandoverError::CorruptState {
                    path: path.to_path_buf(),
                    message: e.to_string(),
                }
            })?;
            if rec.generation > raw.monotonic_generation
                || rec.start_generation > rec.generation
                || rec.from_shard.trim().is_empty()
            {
                return Err(HandoverError::CorruptState {
                    path: path.to_path_buf(),
                    message: format!(
                        "inconsistent record for range {} (gen={}, start_gen={}, max={})",
                        rec.range, rec.generation, rec.start_generation, raw.monotonic_generation
                    ),
                });
            }
            if rec.phase.is_in_flight() {
                if let Some(prev) = active_ranges.iter().find(|r| r.overlaps(rec.range)) {
                    return Err(HandoverError::CorruptState {
                        path: path.to_path_buf(),
                        message: format!("overlapping active ranges {} and {}", prev, rec.range),
                    });
                }
                active_ranges.push(rec.range);
            }
            ranges.insert(rec.range, rec);
        }
        Ok(Self {
            monotonic_generation: raw.monotonic_generation,
            confirmed_map_version: raw.confirmed_map_version.max(initial_map_version),
            confirmed_shard_slots: raw.confirmed_shard_slots,
            confirmed_shard_epochs: raw.confirmed_shard_epochs,
            ranges,
        })
    }
}

/// Explicit map-version and authority-epoch confirmation payload for
/// `Cutover -> Finalized`.
#[derive(Debug, Clone)]
pub struct FinalizeRequest<'a> {
    pub range: SlotRange,
    pub to_shard: &'a str,
    pub expected_generation: Option<u64>,
    pub confirmed_map_version: u64,
    pub confirmed_authority_epoch: u64,
    pub confirmed_shard_slots: Option<BTreeMap<String, Vec<(u16, u16)>>>,
    pub confirmed_shard_epochs: Option<BTreeMap<String, u64>>,
}

/// Thread-safe, crash-durable per-range handover coordinator.
pub struct HandoverManager {
    inner: Mutex<HandoverStateInner>,
    active_count: AtomicUsize,
    notify: Notify,
    state_path: Option<PathBuf>,
}

impl HandoverManager {
    /// Create an in-memory handover manager (no disk persistence).
    pub fn in_memory(initial_map_version: u64) -> Self {
        Self {
            inner: Mutex::new(HandoverStateInner::new(initial_map_version)),
            active_count: AtomicUsize::new(0),
            notify: Notify::new(),
            state_path: None,
        }
    }

    /// Create a durable handover manager backed by `path`, reloading any
    /// previously persisted state atomically on startup.
    pub fn with_state_path(
        path: impl Into<PathBuf>,
        initial_map_version: u64,
    ) -> Result<(Self, Option<RestoredOwnership>), HandoverError> {
        let path = path.into();
        if path.exists() {
            let bytes = std::fs::read(&path).map_err(|e| HandoverError::Io {
                path: path.clone(),
                source: e,
            })?;
            let persisted: PersistedHandoverState =
                serde_json::from_slice(&bytes).map_err(|e| HandoverError::CorruptState {
                    path: path.clone(),
                    message: e.to_string(),
                })?;
            let inner = HandoverStateInner::from_persisted(&path, persisted, initial_map_version)?;
            let active = inner.active_count();
            let restored = RestoredOwnership {
                shard_slots: inner.confirmed_shard_slots.clone(),
                shard_epochs: inner.confirmed_shard_epochs.clone(),
                confirmed_map_version: inner.confirmed_map_version,
                active_handover_ranges: inner.active_handover_tuples(),
            };
            let mgr = Self {
                inner: Mutex::new(inner),
                active_count: AtomicUsize::new(active),
                notify: Notify::new(),
                state_path: Some(path),
            };
            Ok((mgr, Some(restored)))
        } else {
            let mgr = Self {
                inner: Mutex::new(HandoverStateInner::new(initial_map_version)),
                active_count: AtomicUsize::new(0),
                notify: Notify::new(),
                state_path: Some(path),
            };
            Ok((mgr, None))
        }
    }

    /// Configured durable state path, if any.
    pub fn state_path(&self) -> Option<&Path> {
        self.state_path.as_deref()
    }

    /// Lock-free hot-path check: true when at least one slot range is in
    /// `Preparing`, `Holding`, or `Cutover`.
    #[inline]
    pub fn has_active_handovers(&self) -> bool {
        self.active_count.load(Ordering::Acquire) > 0
    }

    /// Highest strictly monotonic generation emitted so far.
    pub fn monotonic_generation(&self) -> u64 {
        self.inner.lock().monotonic_generation
    }

    /// Highest confirmed or fenced shard map version observed so far.
    pub fn confirmed_map_version(&self) -> u64 {
        self.inner.lock().confirmed_map_version
    }

    /// Lookup the latest handover record for an exact `SlotRange`.
    pub fn get(&self, range: SlotRange) -> Option<RangeHandover> {
        self.inner.lock().ranges.get(&range).cloned()
    }

    /// Lookup any active (`Preparing | Holding | Cutover`) handover covering `slot`.
    pub fn active_for_slot(&self, slot: u16) -> Option<RangeHandover> {
        if !self.has_active_handovers() {
            return None;
        }
        self.inner.lock().active_for_slot(slot).cloned()
    }

    /// Snapshot all currently active (`Preparing | Holding | Cutover`) range handovers.
    pub fn active_ranges(&self) -> Vec<RangeHandover> {
        if !self.has_active_handovers() {
            return Vec::new();
        }
        self.inner
            .lock()
            .ranges
            .values()
            .filter(|r| r.phase.is_in_flight())
            .cloned()
            .collect()
    }

    /// Active in-flight ranges formatted as `(from_shard, start, end)` tuples
    /// for `ShardMapSnapshot::handover_ranges`.
    pub fn active_handover_tuples(&self) -> Vec<(String, u16, u16)> {
        self.inner.lock().active_handover_tuples()
    }

    /// Snapshot all tracked ranges (active plus latest terminal state per range).
    pub fn all_ranges(&self) -> Vec<RangeHandover> {
        self.inner.lock().ranges.values().cloned().collect()
    }

    /// Monotonically fence `confirmed_map_version` upwards (e.g. from `HD001`/`HD002`
    /// or `ParameterStatus`), preventing older map versions from being accepted.
    pub fn fence_map_version(&self, min_version: u64) -> u64 {
        let mut inner = self.inner.lock();
        if min_version > inner.confirmed_map_version {
            inner.confirmed_map_version = min_version;
        }
        inner.confirmed_map_version
    }

    /// Monotonically fence a shard's authority epoch upwards (e.g. from `HD002`).
    pub fn fence_shard_epoch(&self, shard_id: &str, min_epoch: u64) -> u64 {
        let mut inner = self.inner.lock();
        let entry = inner
            .confirmed_shard_epochs
            .entry(shard_id.to_string())
            .or_insert(0);
        if min_epoch > *entry {
            *entry = min_epoch;
        }
        *entry
    }

    /// Validate a standalone phase transition against the legal matrix.
    pub fn validate_transition(
        range: SlotRange,
        from: HandoverPhase,
        to: HandoverPhase,
    ) -> Result<(), HandoverError> {
        if from.can_transition_to(to) {
            Ok(())
        } else {
            Err(HandoverError::IllegalTransition { range, from, to })
        }
    }

    /// Transition `Idle -> Preparing` for `range`.
    ///
    /// A previously `Finalized` or `Aborted` range starts a fresh move cycle
    /// from `Idle -> Preparing` with a strictly higher monotonic generation.
    pub fn prepare(
        &self,
        range: SlotRange,
        from_shard: &str,
        to_shard: Option<&str>,
        map_version: u64,
        authority_epoch: u64,
        reason: Option<&str>,
    ) -> Result<RangeHandover, HandoverError> {
        let from_trimmed = from_shard.trim();
        if from_trimmed.is_empty() {
            return Err(HandoverError::InvalidShard {
                message: "from_shard must not be empty".into(),
            });
        }
        let to_clean = match to_shard {
            Some(t) => {
                let tt = t.trim();
                if tt.is_empty() {
                    return Err(HandoverError::InvalidShard {
                        message: "to_shard must not be empty".into(),
                    });
                }
                if tt == from_trimmed {
                    return Err(HandoverError::InvalidShard {
                        message: format!(
                            "from_shard and to_shard must differ (both {from_trimmed:?})"
                        ),
                    });
                }
                Some(tt.to_string())
            }
            None => None,
        };

        let mut inner = self.inner.lock();
        if map_version < inner.confirmed_map_version {
            return Err(HandoverError::StaleMapVersion {
                provided: map_version,
                minimum: inner.confirmed_map_version,
            });
        }
        if let Some(&fenced_epoch) = inner.confirmed_shard_epochs.get(from_trimmed) {
            if authority_epoch < fenced_epoch {
                return Err(HandoverError::StaleAuthorityEpoch {
                    provided: authority_epoch,
                    minimum: fenced_epoch,
                });
            }
        }
        for existing in inner.ranges.values() {
            if existing.phase.is_in_flight() && existing.range.overlaps(range) {
                if existing.range == range {
                    return Err(HandoverError::IllegalTransition {
                        range,
                        from: existing.phase,
                        to: HandoverPhase::Preparing,
                    });
                }
                return Err(HandoverError::OverlappingActiveRange {
                    requested: range,
                    active: existing.range,
                    phase: existing.phase,
                });
            }
        }

        let mut candidate = inner.clone();
        candidate.monotonic_generation += 1;
        let gen = candidate.monotonic_generation;
        let rec = RangeHandover {
            range,
            from_shard: from_trimmed.to_string(),
            to_shard: to_clean,
            phase: HandoverPhase::Preparing,
            generation: gen,
            start_generation: gen,
            start_map_version: map_version,
            map_version,
            authority_epoch,
            gate_generation: None,
            reason: reason.map(str::to_string),
        };
        candidate.ranges.insert(range, rec.clone());
        self.persist_if_configured(&candidate)?;
        *inner = candidate;
        self.active_count
            .store(inner.active_count(), Ordering::Release);
        drop(inner);
        self.notify.notify_waiters();
        Ok(rec)
    }

    /// Transition `Preparing -> Holding` for `range`, optionally running
    /// `arm_gate` once durability succeeds so no orphaned gate hold is left on error.
    pub fn enter_holding_with<F>(
        &self,
        range: SlotRange,
        expected_generation: Option<u64>,
        arm_gate: F,
    ) -> Result<RangeHandover, HandoverError>
    where
        F: FnOnce(&RangeHandover) -> Option<u64>,
    {
        let mut inner = self.inner.lock();
        let existing = inner
            .ranges
            .get(&range)
            .ok_or(HandoverError::IllegalTransition {
                range,
                from: HandoverPhase::Idle,
                to: HandoverPhase::Holding,
            })?;
        Self::validate_transition(range, existing.phase, HandoverPhase::Holding)?;
        if let Some(exp) = expected_generation {
            if exp != existing.generation {
                return Err(HandoverError::GenerationMismatch {
                    range,
                    expected: exp,
                    actual: existing.generation,
                });
            }
        }

        let mut candidate = inner.clone();
        candidate.monotonic_generation += 1;
        let next_gen = candidate.monotonic_generation;
        let entry = candidate
            .ranges
            .get_mut(&range)
            .expect("range validated above");
        entry.phase = HandoverPhase::Holding;
        entry.generation = next_gen;
        let mut rec = entry.clone();

        self.persist_if_configured(&candidate)?;
        let gate_gen = arm_gate(&rec);
        rec.gate_generation = gate_gen;
        if let Some(e) = candidate.ranges.get_mut(&range) {
            e.gate_generation = gate_gen;
        }
        *inner = candidate;
        self.active_count
            .store(inner.active_count(), Ordering::Release);
        drop(inner);
        self.notify.notify_waiters();
        Ok(rec)
    }

    /// Transition `Preparing -> Holding` with an already-obtained gate generation.
    pub fn enter_holding(
        &self,
        range: SlotRange,
        expected_generation: Option<u64>,
        gate_generation: Option<u64>,
    ) -> Result<RangeHandover, HandoverError> {
        self.enter_holding_with(range, expected_generation, |_| gate_generation)
    }

    /// Transition `Holding -> Cutover` for `range`.
    pub fn enter_cutover(
        &self,
        range: SlotRange,
        to_shard: &str,
        expected_generation: Option<u64>,
        map_version: u64,
        authority_epoch: u64,
    ) -> Result<RangeHandover, HandoverError> {
        let to_trimmed = to_shard.trim();
        if to_trimmed.is_empty() {
            return Err(HandoverError::InvalidShard {
                message: "to_shard must not be empty".into(),
            });
        }

        let mut inner = self.inner.lock();
        let existing = inner
            .ranges
            .get(&range)
            .ok_or(HandoverError::IllegalTransition {
                range,
                from: HandoverPhase::Idle,
                to: HandoverPhase::Cutover,
            })?;
        Self::validate_transition(range, existing.phase, HandoverPhase::Cutover)?;
        if let Some(exp) = expected_generation {
            if exp != existing.generation {
                return Err(HandoverError::GenerationMismatch {
                    range,
                    expected: exp,
                    actual: existing.generation,
                });
            }
        }
        if to_trimmed == existing.from_shard {
            return Err(HandoverError::InvalidShard {
                message: format!(
                    "cutover target {to_trimmed:?} must differ from source {:?}",
                    existing.from_shard
                ),
            });
        }
        if let Some(ref planned_to) = existing.to_shard {
            if planned_to != to_trimmed {
                return Err(HandoverError::TargetShardMismatch {
                    range,
                    expected: planned_to.clone(),
                    actual: to_trimmed.to_string(),
                });
            }
        }
        let min_ver = existing.map_version.max(inner.confirmed_map_version);
        if map_version < min_ver {
            return Err(HandoverError::StaleMapVersion {
                provided: map_version,
                minimum: min_ver,
            });
        }
        let min_epoch = existing.authority_epoch.max(
            inner
                .confirmed_shard_epochs
                .get(to_trimmed)
                .copied()
                .unwrap_or(0),
        );
        if authority_epoch < min_epoch {
            return Err(HandoverError::StaleAuthorityEpoch {
                provided: authority_epoch,
                minimum: min_epoch,
            });
        }

        let mut candidate = inner.clone();
        candidate.monotonic_generation += 1;
        let next_gen = candidate.monotonic_generation;
        let entry = candidate
            .ranges
            .get_mut(&range)
            .expect("range validated above");
        entry.phase = HandoverPhase::Cutover;
        entry.generation = next_gen;
        entry.to_shard = Some(to_trimmed.to_string());
        entry.map_version = map_version;
        entry.authority_epoch = authority_epoch;
        let rec = entry.clone();

        self.persist_if_configured(&candidate)?;
        *inner = candidate;
        self.active_count
            .store(inner.active_count(), Ordering::Release);
        drop(inner);
        self.notify.notify_waiters();
        Ok(rec)
    }

    /// Transition `Cutover -> Finalized` with explicit map-version and authority-epoch
    /// confirmation, persisting atomically BEFORE invoking `apply_map` and waking
    /// held writers.
    pub fn finalize_with<F>(
        &self,
        req: FinalizeRequest<'_>,
        apply_map: F,
    ) -> Result<RangeHandover, HandoverError>
    where
        F: FnOnce(),
    {
        let FinalizeRequest {
            range,
            to_shard,
            expected_generation,
            confirmed_map_version,
            confirmed_authority_epoch,
            confirmed_shard_slots,
            confirmed_shard_epochs,
        } = req;
        let to_trimmed = to_shard.trim();
        if to_trimmed.is_empty() {
            return Err(HandoverError::InvalidShard {
                message: "to_shard must not be empty".into(),
            });
        }

        let mut inner = self.inner.lock();
        let existing = inner
            .ranges
            .get(&range)
            .ok_or(HandoverError::IllegalTransition {
                range,
                from: HandoverPhase::Idle,
                to: HandoverPhase::Finalized,
            })?;
        Self::validate_transition(range, existing.phase, HandoverPhase::Finalized)?;
        if let Some(exp) = expected_generation {
            if exp != existing.generation {
                return Err(HandoverError::GenerationMismatch {
                    range,
                    expected: exp,
                    actual: existing.generation,
                });
            }
        }
        if let Some(ref cutover_to) = existing.to_shard {
            if cutover_to != to_trimmed {
                return Err(HandoverError::TargetShardMismatch {
                    range,
                    expected: cutover_to.clone(),
                    actual: to_trimmed.to_string(),
                });
            }
        } else if to_trimmed == existing.from_shard {
            return Err(HandoverError::InvalidShard {
                message: format!(
                    "finalized target {to_trimmed:?} must differ from source {:?}",
                    existing.from_shard
                ),
            });
        }

        // Finalization MUST confirm a strictly newer map version than the version
        // active when the move began and never regress below any observed/fenced version.
        let min_ver = existing
            .start_map_version
            .saturating_add(1)
            .max(existing.map_version)
            .max(inner.confirmed_map_version);
        if confirmed_map_version < min_ver {
            return Err(HandoverError::StaleMapVersion {
                provided: confirmed_map_version,
                minimum: min_ver,
            });
        }
        let min_epoch = existing.authority_epoch.max(
            inner
                .confirmed_shard_epochs
                .get(to_trimmed)
                .copied()
                .unwrap_or(0),
        );
        if confirmed_authority_epoch < min_epoch {
            return Err(HandoverError::StaleAuthorityEpoch {
                provided: confirmed_authority_epoch,
                minimum: min_epoch,
            });
        }

        let mut candidate = inner.clone();
        candidate.monotonic_generation += 1;
        let next_gen = candidate.monotonic_generation;
        candidate.confirmed_map_version =
            candidate.confirmed_map_version.max(confirmed_map_version);
        if let Some(slots) = confirmed_shard_slots {
            candidate.confirmed_shard_slots = slots;
        }
        if let Some(epochs) = confirmed_shard_epochs {
            for (sid, ep) in epochs {
                let e = candidate.confirmed_shard_epochs.entry(sid).or_insert(0);
                if ep > *e {
                    *e = ep;
                }
            }
        }
        let to_ep = candidate
            .confirmed_shard_epochs
            .entry(to_trimmed.to_string())
            .or_insert(0);
        if confirmed_authority_epoch > *to_ep {
            *to_ep = confirmed_authority_epoch;
        }

        let entry = candidate
            .ranges
            .get_mut(&range)
            .expect("range validated above");
        entry.phase = HandoverPhase::Finalized;
        entry.generation = next_gen;
        entry.to_shard = Some(to_trimmed.to_string());
        entry.map_version = confirmed_map_version;
        entry.authority_epoch = confirmed_authority_epoch;
        let rec = entry.clone();

        // Persist durability barrier FIRST; only mutate in-memory ShardMap +
        // handover state + notify waiters once disk persistence succeeded.
        self.persist_if_configured(&candidate)?;
        apply_map();
        *inner = candidate;
        self.active_count
            .store(inner.active_count(), Ordering::Release);
        drop(inner);
        self.notify.notify_waiters();
        Ok(rec)
    }

    /// Convenience `Cutover -> Finalized` transition without an external map callback.
    pub fn finalize(
        &self,
        range: SlotRange,
        to_shard: &str,
        expected_generation: Option<u64>,
        confirmed_map_version: u64,
        confirmed_authority_epoch: u64,
    ) -> Result<RangeHandover, HandoverError> {
        self.finalize_with(
            FinalizeRequest {
                range,
                to_shard,
                expected_generation,
                confirmed_map_version,
                confirmed_authority_epoch,
                confirmed_shard_slots: None,
                confirmed_shard_epochs: None,
            },
            || {},
        )
    }

    /// Transition `Preparing | Holding | Cutover -> Aborted` for `range`,
    /// releasing held writes back to the old owner (`from_shard`).
    pub fn abort(
        &self,
        range: SlotRange,
        expected_generation: Option<u64>,
        reason: Option<&str>,
    ) -> Result<RangeHandover, HandoverError> {
        let mut inner = self.inner.lock();
        let existing = inner
            .ranges
            .get(&range)
            .ok_or(HandoverError::IllegalTransition {
                range,
                from: HandoverPhase::Idle,
                to: HandoverPhase::Aborted,
            })?;
        Self::validate_transition(range, existing.phase, HandoverPhase::Aborted)?;
        if let Some(exp) = expected_generation {
            if exp != existing.generation {
                return Err(HandoverError::GenerationMismatch {
                    range,
                    expected: exp,
                    actual: existing.generation,
                });
            }
        }

        let mut candidate = inner.clone();
        candidate.monotonic_generation += 1;
        let next_gen = candidate.monotonic_generation;
        let entry = candidate
            .ranges
            .get_mut(&range)
            .expect("range validated above");
        entry.phase = HandoverPhase::Aborted;
        entry.generation = next_gen;
        if let Some(r) = reason {
            entry.reason = Some(r.to_string());
        }
        let rec = entry.clone();

        self.persist_if_configured(&candidate)?;
        *inner = candidate;
        self.active_count
            .store(inner.active_count(), Ordering::Release);
        drop(inner);
        self.notify.notify_waiters();
        Ok(rec)
    }

    /// Record a `SwitchoverGate` generation on an already-`Holding` range (e.g.
    /// when re-arming the gate after a process restart).
    pub fn set_gate_generation(&self, range: SlotRange, gate_generation: Option<u64>) {
        let mut inner = self.inner.lock();
        if let Some(entry) = inner.ranges.get_mut(&range) {
            if entry.phase.is_in_flight() {
                entry.gate_generation = gate_generation;
            }
        }
    }

    /// Wait while `slot` is covered by any in-flight handover (`Preparing`,
    /// `Holding`, or `Cutover`) up to `deadline`.
    ///
    /// Fast path when no handover is active: one atomic load, zero locks.
    pub async fn wait_if_in_flight(
        &self,
        slot: u16,
        deadline: tokio::time::Instant,
    ) -> HandoverWaitOutcome {
        if !self.has_active_handovers() {
            return HandoverWaitOutcome::Clear;
        }
        let mut tracked: Option<(SlotRange, u64)> = None;
        loop {
            // Register waiter BEFORE inspecting state so no transition can wake
            // between the state check and awaiting `notified`.
            let notified = self.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();

            {
                let inner = self.inner.lock();
                if let Some(active) = inner.active_for_slot(slot) {
                    tracked = Some((active.range, active.start_generation));
                    if tokio::time::Instant::now() >= deadline {
                        return HandoverWaitOutcome::TimedOut {
                            phase: active.phase,
                            generation: active.generation,
                            range: active.range,
                        };
                    }
                } else if let Some((range, start_gen)) = tracked {
                    if let Some(rec) = inner.ranges.get(&range) {
                        if rec.start_generation == start_gen {
                            match rec.phase {
                                HandoverPhase::Finalized => {
                                    return HandoverWaitOutcome::Finalized {
                                        generation: rec.generation,
                                        to_shard: rec.to_shard.clone().unwrap_or_default(),
                                        confirmed_map_version: rec.map_version,
                                        authority_epoch: rec.authority_epoch,
                                    };
                                }
                                HandoverPhase::Aborted => {
                                    return HandoverWaitOutcome::Aborted {
                                        generation: rec.generation,
                                        from_shard: rec.from_shard.clone(),
                                    };
                                }
                                _ => {}
                            }
                        }
                    }
                    return HandoverWaitOutcome::Clear;
                } else {
                    return HandoverWaitOutcome::Clear;
                }
            }

            tokio::select! {
                _ = notified => {}
                _ = tokio::time::sleep_until(deadline) => {
                    let inner = self.inner.lock();
                    if let Some(active) = inner.active_for_slot(slot) {
                        return HandoverWaitOutcome::TimedOut {
                            phase: active.phase,
                            generation: active.generation,
                            range: active.range,
                        };
                    }
                    // Transitioned right as the timer elapsed; re-loop to observe outcome.
                }
            }
        }
    }

    /// JSON diagnostic snapshot for `/api/sharding/status` and CLI inspection.
    pub fn status_json(&self) -> serde_json::Value {
        let inner = self.inner.lock();
        let active: Vec<&RangeHandover> = inner
            .ranges
            .values()
            .filter(|r| r.phase.is_in_flight())
            .collect();
        let all: Vec<&RangeHandover> = inner.ranges.values().collect();
        serde_json::json!({
            "monotonic_generation": inner.monotonic_generation,
            "confirmed_map_version": inner.confirmed_map_version,
            "active_count": active.len(),
            "durable": self.state_path.is_some(),
            "active": active,
            "ranges": all,
        })
    }

    fn persist_if_configured(&self, candidate: &HandoverStateInner) -> Result<(), HandoverError> {
        let Some(ref path) = self.state_path else {
            return Ok(());
        };
        persist_atomic(path, &candidate.to_persisted())
    }
}

fn persist_atomic(path: &Path, state: &PersistedHandoverState) -> Result<(), HandoverError> {
    if let Some(parent) = path.parent() {
        if !parent.as_os_str().is_empty() {
            std::fs::create_dir_all(parent).map_err(|e| HandoverError::Io {
                path: parent.to_path_buf(),
                source: e,
            })?;
        }
    }
    let bytes = serde_json::to_vec_pretty(state)
        .map_err(|e| HandoverError::Serialization(e.to_string()))?;
    let base = path
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("handover.json");
    let tmp_name = format!(
        ".{base}.tmp.{}.{}",
        std::process::id(),
        state.monotonic_generation
    );
    let tmp_path = match path.parent() {
        Some(p) if !p.as_os_str().is_empty() => p.join(tmp_name),
        _ => PathBuf::from(tmp_name),
    };
    {
        let mut f = std::fs::OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(&tmp_path)
            .map_err(|e| HandoverError::Io {
                path: tmp_path.clone(),
                source: e,
            })?;
        f.write_all(&bytes).map_err(|e| HandoverError::Io {
            path: tmp_path.clone(),
            source: e,
        })?;
        f.sync_all().map_err(|e| HandoverError::Io {
            path: tmp_path.clone(),
            source: e,
        })?;
    }
    std::fs::rename(&tmp_path, path).map_err(|e| HandoverError::Io {
        path: path.to_path_buf(),
        source: e,
    })?;
    if let Some(parent) = path.parent() {
        if !parent.as_os_str().is_empty() {
            if let Ok(dir) = std::fs::File::open(parent) {
                let _ = dir.sync_all();
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use std::time::Duration;

    #[test]
    fn legal_transitions_advance_monotonically_and_reject_illegal_or_regressive() {
        let mgr = HandoverManager::in_memory(1);
        let r = SlotRange::new(0, 1023).unwrap();

        // Cannot skip Idle -> Holding / Cutover / Finalized / Aborted.
        assert!(matches!(
            mgr.enter_holding(r, None, None),
            Err(HandoverError::IllegalTransition {
                from: HandoverPhase::Idle,
                to: HandoverPhase::Holding,
                ..
            })
        ));
        assert!(matches!(
            mgr.enter_cutover(r, "s1", None, 1, 1),
            Err(HandoverError::IllegalTransition {
                from: HandoverPhase::Idle,
                to: HandoverPhase::Cutover,
                ..
            })
        ));
        assert!(matches!(
            mgr.finalize(r, "s1", None, 2, 1),
            Err(HandoverError::IllegalTransition {
                from: HandoverPhase::Idle,
                to: HandoverPhase::Finalized,
                ..
            })
        ));
        assert!(matches!(
            mgr.abort(r, None, None),
            Err(HandoverError::IllegalTransition {
                from: HandoverPhase::Idle,
                to: HandoverPhase::Aborted,
                ..
            })
        ));

        // Idle -> Preparing
        let p = mgr
            .prepare(r, "s0", Some("s1"), 1, 1, Some("move1"))
            .unwrap();
        assert_eq!(p.phase, HandoverPhase::Preparing);
        assert_eq!(p.generation, 1);
        assert!(mgr.has_active_handovers());

        // Cannot skip Preparing -> Cutover or Preparing -> Finalized, nor overlap.
        assert!(matches!(
            mgr.enter_cutover(r, "s1", Some(p.generation), 1, 1),
            Err(HandoverError::IllegalTransition {
                from: HandoverPhase::Preparing,
                to: HandoverPhase::Cutover,
                ..
            })
        ));
        assert!(matches!(
            mgr.prepare(
                SlotRange::new(500, 1500).unwrap(),
                "s0",
                Some("s1"),
                1,
                1,
                None
            ),
            Err(HandoverError::OverlappingActiveRange { .. })
        ));

        // Preparing -> Holding (wrong generation rejected)
        assert!(matches!(
            mgr.enter_holding(r, Some(99), None),
            Err(HandoverError::GenerationMismatch { .. })
        ));
        let h = mgr.enter_holding(r, Some(p.generation), Some(7)).unwrap();
        assert_eq!(h.phase, HandoverPhase::Holding);
        assert_eq!(h.generation, 2);
        assert_eq!(h.gate_generation, Some(7));

        // Cannot skip Holding -> Finalized or regress Holding -> Preparing.
        assert!(matches!(
            mgr.finalize(r, "s1", Some(h.generation), 2, 2),
            Err(HandoverError::IllegalTransition {
                from: HandoverPhase::Holding,
                to: HandoverPhase::Finalized,
                ..
            })
        ));
        assert!(matches!(
            mgr.prepare(r, "s0", Some("s1"), 1, 1, None),
            Err(HandoverError::IllegalTransition {
                from: HandoverPhase::Holding,
                to: HandoverPhase::Preparing,
                ..
            })
        ));

        // Holding -> Cutover (wrong target rejected)
        assert!(matches!(
            mgr.enter_cutover(r, "s2", Some(h.generation), 1, 1),
            Err(HandoverError::TargetShardMismatch { .. })
        ));
        let c = mgr
            .enter_cutover(r, "s1", Some(h.generation), 1, 1)
            .unwrap();
        assert_eq!(c.phase, HandoverPhase::Cutover);
        assert_eq!(c.generation, 3);

        // Cutover -> Finalized rejects stale map version (<= start_map_version).
        assert!(matches!(
            mgr.finalize(r, "s1", Some(c.generation), 1, 2),
            Err(HandoverError::StaleMapVersion { .. })
        ));
        let f = mgr.finalize(r, "s1", Some(c.generation), 2, 2).unwrap();
        assert_eq!(f.phase, HandoverPhase::Finalized);
        assert_eq!(f.generation, 4);
        assert!(!mgr.has_active_handovers());

        // Terminal state cannot abort or finalize again.
        assert!(matches!(
            mgr.abort(r, Some(f.generation), None),
            Err(HandoverError::IllegalTransition {
                from: HandoverPhase::Finalized,
                to: HandoverPhase::Aborted,
                ..
            })
        ));
        assert!(matches!(
            mgr.finalize(r, "s1", Some(f.generation), 3, 3),
            Err(HandoverError::IllegalTransition {
                from: HandoverPhase::Finalized,
                to: HandoverPhase::Finalized,
                ..
            })
        ));

        // Starting a second move on the same range succeeds with strictly higher generation.
        let p2 = mgr
            .prepare(r, "s1", Some("s0"), 2, 2, Some("move2"))
            .unwrap();
        assert_eq!(p2.generation, 5);
        let a2 = mgr
            .abort(r, Some(p2.generation), Some("cancelled"))
            .unwrap();
        assert_eq!(a2.phase, HandoverPhase::Aborted);
        assert_eq!(a2.generation, 6);
        assert!(!mgr.has_active_handovers());
    }

    #[test]
    fn persistence_reloads_across_restart_and_preserves_monotonic_generation() {
        let dir = crate::test_tmp::tempdir();
        let path = dir.path().join("handover_state.json");
        let r = SlotRange::new(100, 199).unwrap();

        {
            let (mgr, restored) = HandoverManager::with_state_path(&path, 1).unwrap();
            assert!(restored.is_none());
            let p = mgr.prepare(r, "s0", Some("s1"), 1, 1, None).unwrap();
            let _h = mgr.enter_holding(r, Some(p.generation), None).unwrap();
        }

        // Reload after crash during Holding: still active, generation monotonic.
        {
            let (mgr, restored) = HandoverManager::with_state_path(&path, 1).unwrap();
            let restored = restored.expect("state reloaded");
            assert_eq!(
                restored.active_handover_ranges,
                vec![("s0".into(), 100, 199)]
            );
            assert!(mgr.has_active_handovers());
            assert_eq!(mgr.monotonic_generation(), 2);
            let cur = mgr.active_for_slot(150).unwrap();
            assert_eq!(cur.phase, HandoverPhase::Holding);
            let c = mgr
                .enter_cutover(r, "s1", Some(cur.generation), 1, 1)
                .unwrap();
            assert_eq!(c.generation, 3);
            let f = mgr.finalize(r, "s1", Some(c.generation), 2, 2).unwrap();
            assert_eq!(f.generation, 4);
        }

        // Reload after Finalized: inactive, map version & generation preserved.
        let (mgr, restored) = HandoverManager::with_state_path(&path, 1).unwrap();
        let restored = restored.expect("finalized state reloaded");
        assert!(restored.active_handover_ranges.is_empty());
        assert_eq!(restored.confirmed_map_version, 2);
        assert!(!mgr.has_active_handovers());
        assert_eq!(mgr.monotonic_generation(), 4);
    }

    #[tokio::test]
    async fn wait_if_in_flight_releases_only_on_finalize_abort_or_timeout() {
        let mgr = Arc::new(HandoverManager::in_memory(1));
        let r = SlotRange::new(0, 63).unwrap();

        // 1. Timeout while still in Holding (never returns Clear/old owner).
        let p = mgr.prepare(r, "s0", Some("s1"), 1, 1, None).unwrap();
        let h = mgr.enter_holding(r, Some(p.generation), None).unwrap();
        let deadline = tokio::time::Instant::now() + Duration::from_millis(40);
        let out = mgr.wait_if_in_flight(10, deadline).await;
        assert_eq!(
            out,
            HandoverWaitOutcome::TimedOut {
                phase: HandoverPhase::Holding,
                generation: h.generation,
                range: r,
            }
        );

        // 2. Wakes on Cutover -> Finalized and reports confirmed version + target.
        let mgr_bg = mgr.clone();
        let waiter = tokio::spawn(async move {
            let dl = tokio::time::Instant::now() + Duration::from_secs(2);
            mgr_bg.wait_if_in_flight(10, dl).await
        });
        tokio::time::sleep(Duration::from_millis(20)).await;
        let c = mgr
            .enter_cutover(r, "s1", Some(h.generation), 1, 1)
            .unwrap();
        // Still Cutover: waiter must remain blocked.
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert!(!waiter.is_finished());
        let f = mgr.finalize(r, "s1", Some(c.generation), 2, 2).unwrap();
        assert_eq!(
            waiter.await.unwrap(),
            HandoverWaitOutcome::Finalized {
                generation: f.generation,
                to_shard: "s1".into(),
                confirmed_map_version: 2,
                authority_epoch: 2,
            }
        );

        // 3. Wakes on explicit Abort and reports old owner.
        let p2 = mgr.prepare(r, "s1", Some("s0"), 2, 2, None).unwrap();
        let mgr_bg2 = mgr.clone();
        let waiter2 = tokio::spawn(async move {
            let dl = tokio::time::Instant::now() + Duration::from_secs(2);
            mgr_bg2.wait_if_in_flight(10, dl).await
        });
        tokio::time::sleep(Duration::from_millis(20)).await;
        let ab = mgr.abort(r, Some(p2.generation), Some("aborted")).unwrap();
        assert_eq!(
            waiter2.await.unwrap(),
            HandoverWaitOutcome::Aborted {
                generation: ab.generation,
                from_shard: "s1".into(),
            }
        );
    }
}
