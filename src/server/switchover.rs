//! The switchover hold gate (W05-1) and the waits for a write target.
//!
//! - The gate: while a hold is active ([`crate::switchover_buffer`]), a new
//!   request that starts outside a transaction and outside an open cycle,
//!   and is not provably a pure read-only single statement (or any request,
//!   with `[switchover] hold_reads`), waits in its own session before it is
//!   routed: before the session's re-home check and target choice, so a
//!   request released after the write leader moved is re-homed (its settings
//!   restored) and sent to the new leader, never to the old one. Statements
//!   inside a transaction keep going to their node. The check is one atomic
//!   load (`closed.load(Ordering::Acquire)`) while no hold is active.
//! - Triggers: `POST /api/switchover`, a cutover's `hold_ms`, `[auto_promote]`
//!   (`HoldReason::Promotion`), a routing publication that moves the leader
//!   (release) or loses it (opt-in hold), a provider's primary change
//!   (release), and the maximum hold age (`max_hold_ms`).
//! - The waits for a write target, a startup node, or a transaction-replay
//!   replacement sleep a configured full-jitter backoff, and wake early
//!   (after a bounded jitter) when the routing view publishes a change.

use super::*;
use crate::config::SwitchoverToml;
use crate::routing_snapshot::PublishOutcome;
use crate::switchover_buffer::{
    is_pure_readonly_single_statement, BufferConfig, HoldError, HoldOutcome, HoldReason, HoldScope,
    ReleaseCause, SwitchoverBuffer,
};
use crate::upgrade_orchestrator::{
    BarrierConflict, BarrierTicket, PlannedMoveBarrier, PlannedMoveKind,
};

/// SQLSTATE of a request whose hold outlasted `write_timeout_secs`
/// (`cannot_connect_now`): it was not run, and the session goes on.
pub(super) const HOLD_TIMEOUT_SQLSTATE: &str = "57P03";

/// SQLSTATE of a request refused because `[switchover] max_held_requests`
/// requests are held already (`configuration_limit_exceeded`, as the rate
/// limiter's refusals).
pub(super) const HOLD_FULL_SQLSTATE: &str = "53400";

/// The resolved `[switchover]` section and the gate it drives.
pub(super) struct Switchover {
    /// The hold gate, shared with the admin API and gateways.
    pub(super) gate: Arc<SwitchoverBuffer>,
    /// Unified barrier coordinating switchover, cutover, and upgrade moves.
    pub(super) barrier: PlannedMoveBarrier,
    pub(super) hold_reads: bool,
    auto_hold_on_leader_loss: bool,
    pub(super) release_jitter_ms: u64,
    backoff_base_ms: u64,
    backoff_cap_ms: u64,
    /// `standby_redial_ms`.
    pub(super) standby_redial: Duration,
}

impl Switchover {
    pub(super) fn from_config(c: &SwitchoverToml, latency_buckets_ms: &[f64]) -> Self {
        let gate = Arc::new(
            SwitchoverBuffer::new(BufferConfig {
                buffer_timeout: Duration::from_millis(c.max_hold_ms),
                max_buffered_queries: c.max_held_requests,
                ..BufferConfig::default()
            })
            .with_latency_buckets(latency_buckets_ms),
        );
        let barrier = PlannedMoveBarrier::new(gate.clone());
        Self {
            gate,
            barrier,
            hold_reads: c.hold_reads,
            auto_hold_on_leader_loss: c.auto_hold_on_leader_loss,
            release_jitter_ms: c.release_jitter_ms,
            backoff_base_ms: c.reconnect_backoff_base_ms.max(1),
            backoff_cap_ms: c.reconnect_backoff_cap_ms.max(1),
            standby_redial: Duration::from_millis(c.standby_redial_ms.max(1)),
        }
    }

    /// Full-jitter exponential backoff (H-05): the window starts at
    /// `reconnect_backoff_base_ms`, doubles per attempt up to
    /// `reconnect_backoff_cap_ms`, and the pause is uniform in it, mixed with
    /// a per-session seed so a fleet waking after the same failover does not
    /// stampede the promoted primary in lockstep. Deterministic per `(seed,
    /// attempt)`.
    pub(super) fn backoff(&self, attempt: u32, seed: u64) -> Duration {
        Self::jittered_backoff(self.backoff_base_ms, self.backoff_cap_ms, attempt, seed)
    }

    /// [`Self::backoff`] for given bounds.
    pub(super) fn jittered_backoff(base_ms: u64, cap_ms: u64, attempt: u32, seed: u64) -> Duration {
        let window = base_ms
            .saturating_mul(1u64.checked_shl(attempt).unwrap_or(u64::MAX))
            .clamp(1, cap_ms.max(1));
        Duration::from_millis(
            splitmix64(seed ^ (attempt as u64).wrapping_mul(0x9e37_79b9_7f4a_7c15)) % window + 1,
        )
    }

    /// A random pause in `0..=release_jitter_ms`, per `(seed, salt)`.
    pub(super) fn jitter(&self, seed: u64, salt: u64) -> Duration {
        if self.release_jitter_ms == 0 {
            return Duration::ZERO;
        }
        Duration::from_millis(
            splitmix64(seed ^ salt.wrapping_mul(0xa076_1d64_78bd_642f))
                % (self.release_jitter_ms + 1),
        )
    }
}

impl ProxyServer {
    /// Acquire the unified planned primary-move barrier (`Switchover`,
    /// `Cutover`, or `Upgrade`) over this server's shared switchover gate.
    #[allow(dead_code)]
    pub(super) fn begin_planned_move(
        state: &ServerState,
        kind: PlannedMoveKind,
        scope: HoldScope,
    ) -> std::result::Result<BarrierTicket, BarrierConflict> {
        state.switchover.barrier.try_begin(kind, scope)
    }

    /// Run a planned primary-move closure under the unified barrier, releasing
    /// only the acquired ticket generation on completion or cancellation.
    #[allow(dead_code)]
    pub(super) async fn run_planned_move<F, T>(
        state: &ServerState,
        kind: PlannedMoveKind,
        scope: HoldScope,
        f: F,
    ) -> std::result::Result<T, BarrierConflict>
    where
        F: std::future::Future<Output = T>,
    {
        state
            .switchover
            .barrier
            .run_under_barrier(kind, scope, f)
            .await
    }

    /// The configured reconnect backoff (`[switchover]
    /// reconnect_backoff_base_ms` / `reconnect_backoff_cap_ms`): see
    /// [`Switchover::backoff`].
    pub(super) fn switchover_backoff(state: &ServerState, attempt: u32, seed: u64) -> Duration {
        state.switchover.backoff(attempt, seed)
    }

    /// Sleep `pause`, capped at `deadline`, or less: a routing publication
    /// wakes the wait at once, and the session then sleeps a bounded random
    /// jitter (`release_jitter_ms`, never past the end of `pause`) before it
    /// looks again, so the sessions a publication wakes do not all retry in
    /// the same instant. `changes` must have been taken before the condition
    /// the caller waits for was last checked, so a publication in between is
    /// not missed.
    pub(super) async fn routing_pause(
        state: &ServerState,
        changes: &mut tokio::sync::watch::Receiver<u64>,
        pause: Duration,
        seed: u64,
        attempt: u32,
        deadline: tokio::time::Instant,
    ) {
        let now = tokio::time::Instant::now();
        let until = (now + pause).min(deadline);
        tokio::select! {
            changed = changes.changed() => {
                if changed.is_err() {
                    tokio::time::sleep_until(until).await;
                    return;
                }
                let jitter = state.switchover.jitter(seed, attempt as u64);
                if !jitter.is_zero() {
                    tokio::time::sleep_until((tokio::time::Instant::now() + jitter).min(until))
                        .await;
                }
            }
            _ = tokio::time::sleep_until(until) => {}
        }
    }

    /// Whether a simple request may write, as the hold gate reads it: a
    /// FunctionCall always; otherwise any Query that is not provably a pure
    /// read-only single UTF-8 statement (`PX-W05` complete write classification).
    pub(super) fn gate_simple_may_write(fcall: bool, sql: Option<&str>) -> bool {
        fcall || sql.is_none_or(|sql| !is_pure_readonly_single_statement(sql))
    }

    /// Whether an extended batch may write, as the hold gate reads it: one
    /// of its `Parse`s (or the held-aside unnamed `Parse`) is not provably a
    /// pure read-only single statement, it `Bind`s a named statement whose
    /// registered text is not pure read-only, it `Bind`s an unknown statement,
    /// or it `Execute`s a portal that was not bound within this batch.
    pub(super) fn gate_batch_may_write(
        batch: &[u8],
        held_unnamed: Option<&[u8]>,
        registry: &HashMap<String, bytes::Bytes>,
    ) -> bool {
        let writes = |payload: &[u8]| {
            Self::parse_name_and_text(payload).is_none_or(|(_, text)| {
                std::str::from_utf8(text)
                    .ok()
                    .is_none_or(|sql| !is_pure_readonly_single_statement(sql))
            })
        };
        let mut parsed_unnamed = false;
        if let Some(parse) = held_unnamed {
            if parse.len() < 5 || writes(&parse[5..]) {
                return true;
            }
            parsed_unnamed = true;
        }
        let mut bound_unnamed_portal = false;
        let mut bound_portals: Vec<&[u8]> = Vec::new();
        let mut at = 0usize;
        while let Some(head) = batch.get(at..at + 5) {
            let len = u32::from_be_bytes([head[1], head[2], head[3], head[4]]) as usize;
            if len < 4 {
                return true;
            }
            let Some(frame_end) = at.checked_add(1 + len) else {
                return true;
            };
            let Some(payload) = batch.get(at + 5..frame_end) else {
                return true;
            };
            match head[0] {
                b'P' => {
                    if writes(payload) {
                        return true;
                    }
                    parsed_unnamed |= payload.first() == Some(&0);
                }
                b'B' => {
                    let Some(portal_end) = memchr::memchr(0, payload) else {
                        return true;
                    };
                    let portal = &payload[..portal_end];
                    match Self::bind_stmt_ref(payload) {
                        Some(name) => {
                            if registry
                                .get(name)
                                .is_none_or(|parse| parse.len() < 5 || writes(&parse[5..]))
                            {
                                return true;
                            }
                        }
                        None if parsed_unnamed => {}
                        None => return true,
                    }
                    if portal.is_empty() {
                        bound_unnamed_portal = true;
                    } else if !bound_portals.contains(&portal) {
                        bound_portals.push(portal);
                    }
                }
                b'E' => {
                    let Some(portal_end) = memchr::memchr(0, payload) else {
                        return true;
                    };
                    let portal = &payload[..portal_end];
                    if portal.is_empty() {
                        if !bound_unnamed_portal {
                            return true;
                        }
                    } else if !bound_portals.contains(&portal) {
                        return true;
                    }
                }
                b'C' => {
                    if let Some((&kind, rest)) = payload.split_first() {
                        if let Some(end) = memchr::memchr(0, rest) {
                            let target = &rest[..end];
                            match kind {
                                b'S' if target.is_empty() => parsed_unnamed = false,
                                b'P' if target.is_empty() => bound_unnamed_portal = false,
                                b'P' => bound_portals.retain(|p| *p != target),
                                _ => {}
                            }
                        }
                    }
                }
                _ => {}
            }
            at = frame_end;
        }
        at != batch.len()
    }

    /// The hold gate for a request that starts outside a transaction and
    /// outside any open cycle (the callers check the cycle; the hold flag
    /// first, so with no hold active this is never called). Returns the
    /// `ErrorResponse` to answer it with when it must not go on: the hold is
    /// full, or it did not end within `write_timeout_secs`. A request that
    /// may not write passes unless `hold_reads`.
    pub(super) async fn switchover_gate(
        may_write: bool,
        session: &ClientSession,
        state: &ServerState,
        config: &ProxyConfig,
    ) -> Option<Vec<u8>> {
        let sw = &state.switchover;
        if !(may_write || sw.hold_reads) || session.in_transaction.load(Ordering::Relaxed) {
            return None;
        }
        if state.sharding.is_some()
            && matches!(
                sw.gate.hold_status().scope,
                Some(crate::switchover_buffer::HoldScope::ShardRange { .. })
            )
        {
            // Defer slot-scoped S4 handover holds until `sharding_relay` resolves `(shard_id, slot)`,
            // so queries on disjoint slots/shards are never blocked by `gate.hold(deadline)`.
            return None;
        }
        let deadline = tokio::time::Instant::now() + config.write_timeout();
        let mut permit = match sw.gate.hold(deadline) {
            Ok(permit) => permit,
            Err(HoldError::NotHolding) => return None,
            Err(HoldError::Full) => {
                tracing::warn!(
                    client = %session.client_addr,
                    "switchover hold full ([switchover] max_held_requests): request refused"
                );
                return Some(Self::create_error_response(
                    HOLD_FULL_SQLSTATE,
                    "too many requests are held for a switchover ([switchover] \
                     max_held_requests); the statement was not run",
                ));
            }
        };
        match permit.wait().await {
            HoldOutcome::Released => {
                let held_for = permit.held_for();
                drop(permit);
                tracing::debug!(
                    target: "helios::switchover",
                    held_ms = held_for.as_millis() as u64,
                    "held request released"
                );
                let jitter = sw.jitter(session.id.as_u128() as u64, held_for.as_nanos() as u64);
                if !jitter.is_zero() {
                    tokio::time::sleep_until((tokio::time::Instant::now() + jitter).min(deadline))
                        .await;
                }
                None
            }
            HoldOutcome::TimedOut => Some(Self::create_error_response(
                HOLD_TIMEOUT_SQLSTATE,
                "a switchover hold did not end within write_timeout_secs; the statement was \
                 not run",
            )),
        }
    }

    /// Slot-scoped variant of [`Self::switchover_gate`] for `PX-W09` `S4` handover holds:
    /// holds ONLY when the target `(shard_id, slot)` falls inside the active `HoldScope::ShardRange`.
    /// Returns `Ok(true)` if the request was held and released (caller should re-snapshot map),
    /// `Ok(false)` if not held, or `Err(error_response_bytes)` if full/timed out.
    pub(super) async fn switchover_gate_for_slot(
        may_write: bool,
        shard_id: Option<&str>,
        slot: Option<u16>,
        session: &ClientSession,
        state: &ServerState,
        config: &ProxyConfig,
    ) -> std::result::Result<bool, Vec<u8>> {
        let sw = &state.switchover;
        if !(may_write || sw.hold_reads) || session.in_transaction.load(Ordering::Relaxed) {
            return Ok(false);
        }
        let deadline = tokio::time::Instant::now() + config.write_timeout();
        let mut permit = match sw.gate.hold_for_slot(deadline, shard_id, slot) {
            Ok(permit) => permit,
            Err(HoldError::NotHolding) => return Ok(false),
            Err(HoldError::Full) => {
                tracing::warn!(
                    client = %session.client_addr,
                    "switchover slot hold full ([switchover] max_held_requests): request refused"
                );
                return Err(Self::create_error_response(
                    HOLD_FULL_SQLSTATE,
                    "too many requests are held for a shard range handover \
                     ([switchover] max_held_requests); the statement was not run",
                ));
            }
        };
        match permit.wait().await {
            HoldOutcome::Released => {
                let held_for = permit.held_for();
                drop(permit);
                tracing::debug!(
                    target: "helios::switchover",
                    shard = shard_id.unwrap_or("-"),
                    slot = slot.unwrap_or(u16::MAX),
                    held_ms = held_for.as_millis() as u64,
                    "held shard-range request released"
                );
                let jitter = sw.jitter(session.id.as_u128() as u64, held_for.as_nanos() as u64);
                if !jitter.is_zero() {
                    tokio::time::sleep_until((tokio::time::Instant::now() + jitter).min(deadline))
                        .await;
                }
                Ok(true)
            }
            HoldOutcome::TimedOut => Err(Self::create_error_response(
                HOLD_TIMEOUT_SQLSTATE,
                "a shard range handover hold did not end within write_timeout_secs; the \
                 statement was not run",
            )),
        }
    }

    /// Answer a request the gate refused: its `ErrorResponse`, then (when
    /// the client waits for one) `ReadyForQuery` with the status the backend
    /// last reported (nothing reached it). Returns the bytes written.
    pub(super) async fn answer_gate_refusal(
        client: &mut ClientStream,
        session: &ClientSession,
        mut response: Vec<u8>,
        with_ready: bool,
    ) -> Result<u64> {
        if with_ready {
            response.extend_from_slice(&Self::create_ready_for_query(
                session.last_rfq_status.load(Ordering::Relaxed),
            ));
        }
        client
            .write_all(&response)
            .await
            .map_err(|e| ProxyError::Network(format!("Client write error: {}", e)))?;
        Ok(response.len() as u64)
    }

    /// Transaction replay is about to choose a replacement backend while a
    /// hold is active: wait for the hold to end (or for `deadline`), so the
    /// replacement is the promoted primary and nothing is re-sent to the old
    /// one. A full hold does not stop the recovery.
    pub(super) async fn await_switchover(state: &ServerState, deadline: tokio::time::Instant) {
        if let Ok(mut permit) = state.switchover.gate.hold(deadline) {
            let _ = permit.wait().await;
        }
    }

    /// Apply a routing publication to the hold: a leader that moved to
    /// another node ends any hold (the switchover happened); a leader that
    /// is back ends a hold begun because it was lost; and, with
    /// `auto_hold_on_leader_loss`, a lost leader begins one. Called after
    /// the snapshot is stored, so a released request routes by it.
    pub(super) fn switchover_on_publish(state: &ServerState, outcome: &PublishOutcome) {
        let sw = &state.switchover;
        if sw.gate.is_buffering() {
            if outcome.moved.is_some() {
                sw.gate.release_for(ReleaseCause::PrimaryChanged);
            } else if outcome.has_leader {
                sw.gate
                    .release_if_reason(HoldReason::LeaderLost, ReleaseCause::LeaderRestored);
            }
        }
        if outcome.lost && sw.auto_hold_on_leader_loss {
            sw.gate.begin_hold(HoldReason::LeaderLost);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn unified_planned_move_barrier_coordinates_switchover_cutover_and_upgrade() {
        let cfg = ProxyConfig::default();
        let server = ProxyServer::new(cfg).unwrap();
        let state = &server.state;

        // Run a cutover under the unified barrier; gate closes during closure
        // and re-opens cleanly after completion.
        let ran = ProxyServer::run_planned_move(
            state,
            PlannedMoveKind::Cutover,
            HoldScope::Global,
            async {
                assert!(state.switchover.gate.is_buffering());
                assert_eq!(
                    state.switchover.gate.hold_status().reason,
                    Some(HoldReason::Cutover)
                );
                // Conflicting upgrade is rejected while cutover owns barrier.
                let conflict = ProxyServer::begin_planned_move(
                    state,
                    PlannedMoveKind::Upgrade,
                    HoldScope::Global,
                )
                .err()
                .expect("upgrade must conflict with cutover");
                assert_eq!(conflict.active, PlannedMoveKind::Cutover);
                42
            },
        )
        .await
        .unwrap();
        assert_eq!(ran, 42);
        assert!(!state.switchover.gate.is_buffering());

        // Manual switchover hold is acquired and released cleanly.
        let mut sw =
            ProxyServer::begin_planned_move(state, PlannedMoveKind::Switchover, HoldScope::Global)
                .unwrap();
        assert_eq!(
            state.switchover.gate.hold_status().reason,
            Some(HoldReason::Manual)
        );
        assert!(sw.release());
        assert!(!state.switchover.gate.is_buffering());
    }
}
