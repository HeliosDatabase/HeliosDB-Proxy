//! Unified barrier for planned primary moves (switchover, cutover, upgrade).
//!
//! Coordinates manual switchovers (`POST /api/switchover`), migration cutovers
//! (`POST /api/migration/cutover`), and major-version upgrade cutovers
//! ([`crate::upgrade_orchestrator::UpgradeOrchestrator`]) behind a single
//! [`SwitchoverBuffer`] hold gate with generation-scoped release, conflict
//! detection between concurrent planned moves, and RAII release on drop.

use std::sync::Arc;

use parking_lot::Mutex;

use crate::switchover_buffer::{HoldReason, HoldScope, ReleaseCause, SwitchoverBuffer};

/// Which planned primary-move workflow holds the switchover barrier.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum PlannedMoveKind {
    /// Manual operator switchover (`POST /api/switchover`).
    Switchover,
    /// Traffic-mirror migration cutover (`POST /api/migration/cutover`).
    Cutover,
    /// Zero-downtime major-version upgrade cutover (`UpgradeOrchestrator`).
    Upgrade,
}

impl PlannedMoveKind {
    /// The hold reason applied on [`SwitchoverBuffer`].
    pub fn hold_reason(self) -> HoldReason {
        match self {
            PlannedMoveKind::Switchover => HoldReason::Manual,
            PlannedMoveKind::Cutover | PlannedMoveKind::Upgrade => HoldReason::Cutover,
        }
    }

    /// The release cause recorded when this move releases its hold.
    pub fn release_cause(self) -> ReleaseCause {
        match self {
            PlannedMoveKind::Switchover => ReleaseCause::Manual,
            PlannedMoveKind::Cutover | PlannedMoveKind::Upgrade => ReleaseCause::Cutover,
        }
    }

    /// Lower-case name for logs and errors.
    pub fn as_str(self) -> &'static str {
        match self {
            PlannedMoveKind::Switchover => "switchover",
            PlannedMoveKind::Cutover => "cutover",
            PlannedMoveKind::Upgrade => "upgrade",
        }
    }
}

/// Returned when a planned move tries to acquire a barrier already owned by
/// another conflicting planned move.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BarrierConflict {
    pub active: PlannedMoveKind,
    pub requested: PlannedMoveKind,
}

impl std::fmt::Display for BarrierConflict {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "cannot begin planned {} move while {} move holds the barrier",
            self.requested.as_str(),
            self.active.as_str()
        )
    }
}

impl std::error::Error for BarrierConflict {}

type ActiveBarrier = Arc<Mutex<Option<(PlannedMoveKind, Option<u64>)>>>;

/// RAII ticket owning one planned primary-move hold on [`PlannedMoveBarrier`].
///
/// Releasing (or dropping) a ticket releases only the exact hold generation it
/// acquired (or, when joining an existing hold, only if the active hold still
/// matches its [`HoldReason`]), so a finishing cutover or upgrade never drops a
/// stronger manual operator hold.
pub struct BarrierTicket {
    gate: Arc<SwitchoverBuffer>,
    active: ActiveBarrier,
    kind: PlannedMoveKind,
    generation: Option<u64>,
    released: bool,
}

impl BarrierTicket {
    /// Which planned move owns this ticket.
    pub fn kind(&self) -> PlannedMoveKind {
        self.kind
    }

    /// Hold generation acquired on the underlying [`SwitchoverBuffer`], or
    /// `None` if this ticket joined an already-active hold.
    pub fn generation(&self) -> Option<u64> {
        self.generation
    }

    /// Release this ticket's hold cleanly. Idempotent.
    pub fn release(&mut self) -> bool {
        if self.released {
            return false;
        }
        self.released = true;
        let released = match self.generation {
            Some(g) => {
                // Only release our generation if a stronger operator hold has
                // not escalated it (e.g. Manual > Cutover).
                if self.gate.hold_status().reason == Some(self.kind.hold_reason()) {
                    self.gate.release_generation(g, self.kind.release_cause())
                } else {
                    false
                }
            }
            None => self
                .gate
                .release_if_reason(self.kind.hold_reason(), self.kind.release_cause()),
        };
        let mut active = self.active.lock();
        if *active == Some((self.kind, self.generation)) {
            *active = None;
        }
        released
    }

    /// Release this ticket's hold and fail every queued buffered query with
    /// `reason` unless a stronger operator hold kept the gate closed.
    /// Idempotent for the hold release.
    pub fn abort(&mut self, reason: &str) -> bool {
        let released = self.release();
        if !self.gate.is_buffering() {
            self.gate.fail_all(reason);
        }
        released
    }
}

impl Drop for BarrierTicket {
    fn drop(&mut self) {
        let _ = self.release();
    }
}

/// Shared coordinator unifying switchover, migration cutover, and upgrade
/// barriers over a single [`SwitchoverBuffer`].
#[derive(Clone)]
pub struct PlannedMoveBarrier {
    gate: Arc<SwitchoverBuffer>,
    active: ActiveBarrier,
}

impl PlannedMoveBarrier {
    /// Wrap an existing [`SwitchoverBuffer`].
    pub fn new(gate: Arc<SwitchoverBuffer>) -> Self {
        Self {
            gate,
            active: Arc::new(Mutex::new(None)),
        }
    }

    /// Underlying hold gate shared with the wire request path.
    pub fn gate(&self) -> &Arc<SwitchoverBuffer> {
        &self.gate
    }

    /// The planned move currently holding this barrier, if any.
    pub fn active_move(&self) -> Option<PlannedMoveKind> {
        let mut active = self.active.lock();
        if let Some((kind, hold_gen)) = *active {
            let status = self.gate.hold_status();
            let still_held = status.state == crate::switchover_buffer::BufferState::Buffering
                && hold_gen.is_none_or(|g| status.generation == g);
            if !still_held {
                *active = None;
                return None;
            }
            return Some(kind);
        }
        None
    }

    /// Acquire the planned-move barrier for `(kind, scope)`.
    ///
    /// Rejects conflicting concurrent `Cutover` / `Upgrade` moves so two
    /// automated primary moves cannot interleave or release each other's hold.
    /// An operator [`PlannedMoveKind::Switchover`] may escalate an active
    /// lower-priority hold (`HoldReason::Manual > HoldReason::Cutover`).
    pub fn try_begin(
        &self,
        kind: PlannedMoveKind,
        scope: HoldScope,
    ) -> std::result::Result<BarrierTicket, BarrierConflict> {
        let mut active = self.active.lock();
        if let Some((existing, hold_gen)) = *active {
            let status = self.gate.hold_status();
            let still_held = status.state == crate::switchover_buffer::BufferState::Buffering
                && hold_gen.is_none_or(|g| status.generation == g);
            if !still_held {
                *active = None;
            } else if kind != PlannedMoveKind::Switchover || existing == PlannedMoveKind::Switchover
            {
                return Err(BarrierConflict {
                    active: existing,
                    requested: kind,
                });
            }
        }
        let generation = self.gate.begin_hold_scoped(kind.hold_reason(), scope);
        *active = Some((kind, generation));
        Ok(BarrierTicket {
            gate: self.gate.clone(),
            active: self.active.clone(),
            kind,
            generation,
            released: false,
        })
    }

    /// Acquire the barrier, execute `f`, and release the exact ticket
    /// generation when `f` completes (or if cancelled / panics).
    pub async fn run_under_barrier<F, T>(
        &self,
        kind: PlannedMoveKind,
        scope: HoldScope,
        f: F,
    ) -> std::result::Result<T, BarrierConflict>
    where
        F: std::future::Future<Output = T>,
    {
        let mut ticket = self.try_begin(kind, scope)?;
        let out = f.await;
        let _ = ticket.release();
        Ok(out)
    }
}
