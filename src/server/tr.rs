use super::*;
use crate::metrics_hist::ReplayRefusal;

// ---------------------------------------------------------------------------
// In-session Transaction Replay (`tr_mode`)
//
// Transparent failover of a LIVE client session when its backend connection
// fails: the forward path reports the fault (`BackendFault`), a pure decision
// table (`tr_decide`) picks an action from the configured `TrMode`, and a thin
// async orchestrator (`tr_handle_fault`) executes it — reconnecting to a
// healthy primary, restoring session state, replaying the recorded explicit
// transaction and/or re-executing the interrupted request, or returning ONE
// well-formed `ErrorResponse` instead of dropping the socket.
//
// Hard rules encoded in the table: a write whose outcome is unknown is never
// re-executed except as part of `transaction` mode's replay of an UNCOMMITTED
// transaction (the original copy died uncommitted with the old backend), and
// a COMMIT whose outcome is unknown is never retried.
// ---------------------------------------------------------------------------

/// Part of the error of a statement of the session (a `SET`, one of its
/// transaction) that the proxy ran on another connection and that the backend
/// refused there. The backend itself is well.
pub(super) const REPLAY_REFUSED_MARKER: &str = "backend rejected replayed statement";

/// Where a backend fault struck relative to the in-flight request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum FaultPhase {
    /// Dispatch has not begun (e.g. connect failure or an idle socket loss),
    /// or a single Query frame was not completely delivered. Never use this
    /// for a failed extended-batch write: complete prefix frames may have run.
    NotDelivered,
    /// Dispatch was attempted, or the response was lost before ReadyForQuery.
    /// The backend may have processed the whole request or complete prefix
    /// frames of an extended batch; write_all failure does not establish zero delivery.
    OutcomeUnknown,
}

/// What the client has already seen from the interrupted response.
#[derive(Debug, Clone, Copy, Default)]
pub(super) struct ResponseProgress {
    pub(super) bytes: u64,
    /// A CommandComplete or ErrorResponse was already published. Neither may be
    /// followed by a synthesized frame: a second ErrorResponse has no legal
    /// place, and an ErrorResponse after a CommandComplete would report failure
    /// for a statement the backend actually finished — a client that then
    /// retries an INSERT double-applies it. The socket closes instead, which is
    /// the one report a client cannot misread as "the statement did not run".
    pub(super) terminal: bool,
    /// Flush forwarding may have ended inside a frame.
    pub(super) raw: bool,
}

#[derive(Debug)]
pub(super) struct ResponseFailure {
    pub(super) error: ProxyError,
    pub(super) progress: ResponseProgress,
    pub(super) class: crate::FailureClass,
}

impl std::fmt::Display for ResponseFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.error)
    }
}

/// A backend fault reported by the forward path to the session loop.
#[derive(Debug, Clone)]
pub(super) struct BackendFault {
    /// Address of the backend that failed.
    pub(super) node: String,
    pub(super) phase: FaultPhase,
    pub(super) progress: ResponseProgress,
    /// Populated by recovery after classifying the whole interrupted request.
    pub(super) kind: Option<StmtKind>,
    /// Structured classification of the failure (populated at fault origin).
    pub(super) class: crate::FailureClass,
    /// Human-readable cause (used in the client-visible error message).
    pub(super) error: String,
}

impl BackendFault {
    /// Record a fault into `slot` — unless the error is client-side (the client
    /// went away; there is nothing to recover for and the caller propagates).
    pub(super) fn set(
        slot: &mut Option<BackendFault>,
        node: &str,
        phase: FaultPhase,
        err: &ProxyError,
    ) {
        let class = ProxyServer::classify_proxy_error(err);
        if class.is_client_error() {
            return;
        }
        *slot = Some(BackendFault {
            node: node.to_string(),
            phase,
            progress: ResponseProgress::default(),
            kind: None,
            class,
            error: err.to_string(),
        });
    }

    pub(super) fn set_response(
        slot: &mut Option<BackendFault>,
        node: &str,
        failure: &ResponseFailure,
    ) {
        if failure.class.is_client_error() {
            return;
        }
        *slot = Some(BackendFault {
            node: node.to_string(),
            phase: FaultPhase::OutcomeUnknown,
            progress: failure.progress,
            kind: None,
            class: failure.class,
            error: failure.error.to_string(),
        });
    }
}

/// Fine-grained reasons why Transaction Replay refused to transparently
/// continue a session after a backend fault. Complements
/// `metrics_hist::ReplayRefusal` with explicit sub-reasons under a bounded
/// Prometheus label set.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(usize)]
pub(crate) enum TrRefusalReason {
    CopyInProgress = 0,
    OutcomeUnknown = 1,
    TimeoutOrWait = 2,
    NonFaultRefusal = 3,
    ModeDisabled = 4,
    CapExceeded = 5,
    TxNotReplayable = 6,
    IncompleteResponse = 7,
    ReplayDiverged = 8,
    ReplayCapTimeout = 9,
    DeadlineExceeded = 10,
    BackendUnavailable = 11,
}

impl TrRefusalReason {
    pub(crate) const ALL: [Self; 12] = [
        Self::CopyInProgress,
        Self::OutcomeUnknown,
        Self::TimeoutOrWait,
        Self::NonFaultRefusal,
        Self::ModeDisabled,
        Self::CapExceeded,
        Self::TxNotReplayable,
        Self::IncompleteResponse,
        Self::ReplayDiverged,
        Self::ReplayCapTimeout,
        Self::DeadlineExceeded,
        Self::BackendUnavailable,
    ];

    pub(crate) const fn label(self) -> &'static str {
        match self {
            Self::CopyInProgress => "copy_in_progress",
            Self::OutcomeUnknown => "outcome_unknown",
            Self::TimeoutOrWait => "timeout_or_wait",
            Self::NonFaultRefusal => "non_fault_refusal",
            Self::ModeDisabled => "mode_disabled",
            Self::CapExceeded => "cap_exceeded",
            Self::TxNotReplayable => "tx_not_replayable",
            Self::IncompleteResponse => "incomplete_response",
            Self::ReplayDiverged => "replay_diverged",
            Self::ReplayCapTimeout => "replay_cap_timeout",
            Self::DeadlineExceeded => "deadline_exceeded",
            Self::BackendUnavailable => "backend_unavailable",
        }
    }

    const fn index(self) -> usize {
        self as usize
    }
}

/// Low-overhead relaxed atomic counters breaking down Transaction Replay
/// refusals by explicit reason.
#[derive(Debug, Default)]
pub(crate) struct TrRefusalCounters {
    counts: [std::sync::atomic::AtomicU64; TrRefusalReason::ALL.len()],
}

impl TrRefusalCounters {
    pub(crate) fn record(&self, reason: TrRefusalReason) {
        self.counts[reason.index()].fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn get(&self, reason: TrRefusalReason) -> u64 {
        self.counts[reason.index()].load(Ordering::Relaxed)
    }

    #[cfg(test)]
    pub(crate) fn total(&self) -> u64 {
        TrRefusalReason::ALL.iter().map(|r| self.get(*r)).sum()
    }

    pub(crate) fn snapshot(&self) -> std::collections::BTreeMap<&'static str, u64> {
        TrRefusalReason::ALL
            .iter()
            .map(|r| (r.label(), self.get(*r)))
            .collect()
    }

    pub(crate) fn to_json(&self) -> serde_json::Value {
        let map: serde_json::Map<String, serde_json::Value> = self
            .snapshot()
            .into_iter()
            .map(|(k, v)| (k.to_string(), v.into()))
            .collect();
        serde_json::Value::Object(map)
    }

    pub(crate) fn write_prometheus(&self, out: &mut String) {
        use std::fmt::Write as _;
        let _ = writeln!(
            out,
            "# HELP heliosdb_proxy_tr_refusal_details_total Transaction Replay refusals broken down by explicit reason"
        );
        let _ = writeln!(
            out,
            "# TYPE heliosdb_proxy_tr_refusal_details_total counter"
        );
        for reason in TrRefusalReason::ALL {
            let _ = writeln!(
                out,
                "heliosdb_proxy_tr_refusal_details_total{{reason=\"{}\"}} {}",
                reason.label(),
                self.get(reason)
            );
        }
    }
}

/// Coarse classification of the statement a fault interrupted (and of every
/// statement recorded inside an explicit transaction).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum StmtKind {
    /// Side-effect-free read: `SELECT`/read-only `WITH`/`VALUES`/`TABLE`/`SHOW`/
    /// `COPY ... TO`/plain `EXPLAIN`.
    Read,
    /// Modifies data or schema (or may: data-modifying CTE, `COPY ... FROM`,
    /// `CALL`/`DO`/`EXECUTE`, `SELECT ... INTO`, a multi-statement string).
    Write,
    /// Makes a transaction durable: `COMMIT`/`END`/`PREPARE TRANSACTION`/
    /// `COMMIT PREPARED` (or a multi-statement string that may contain one).
    Commit,
    /// Idempotent session/transaction control with no data effect: `BEGIN`/
    /// `START`, `SAVEPOINT`, `RELEASE`, `ROLLBACK [TO]`, `ABORT`, `SET`/`RESET`,
    /// `DISCARD`, the empty query.
    Control,
    /// Anything else (`LISTEN`/`NOTIFY`, `LOCK`, cursors, `EXPLAIN ANALYZE`,
    /// `SELECT nextval(...)`, unknown verbs): conservatively treated like a
    /// write for re-execution purposes.
    Other,
}

/// What the proxy does about a backend fault (see `tr_decide`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum TrAction {
    /// A response may be complete or mid-frame: close without appending bytes.
    CloseIncompleteResponse,
    /// Send `ErrorResponse(sqlstate)` + `ReadyForQuery`, then close the client.
    CloseWithError(&'static str),
    /// Re-home the session on a healthy primary, send ONE
    /// `ErrorResponse(sqlstate)` + `ReadyForQuery` for the in-flight request
    /// (aborting the client-visible transaction if inside one) and keep
    /// serving the session.
    ErrorAndContinue(&'static str),
    /// Re-home the session and transparently re-execute the in-flight request.
    Reexecute,
    /// Re-home the session, replay the recorded explicit transaction from its
    /// `BEGIN` (responses discarded), then re-execute the in-flight request
    /// inside it.
    ReplayThenReexecute,
}

/// An extended-protocol batch as the client loop accumulated it, borrowed:
/// what forwarding, TR recording and TR re-execution read.
#[derive(Clone, Copy)]
pub(super) struct ExtBatch<'a> {
    /// The frames up to and including the Sync/Flush. `Bytes`, so TR
    /// recording keeps it without a copy (`tr_after_extended`).
    pub(super) batch: &'a bytes::Bytes,
    /// The SQL the batch routes or records by: the forward call passes the
    /// routing SQL `client_loop` computed for it; recording and re-execution
    /// pass the batch's first Parse SQL.
    pub(super) route_sql: Option<&'a str>,
    /// Sync-terminated (else Flush).
    pub(super) wait_ready: bool,
    /// Named statements the batch's own Parses define.
    pub(super) defines: &'a [String],
    /// The held unnamed Parse and its signature.
    pub(super) unnamed: Option<&'a (bytes::Bytes, bytes::Bytes)>,
    /// The unnamed statement the client holds and no backend does (a
    /// plugin's cached result answered its Parse), when the batch binds the
    /// unnamed statement without a Parse of its own: the backend is given
    /// it out of band before the batch, and it counts as the batch's held
    /// Parse for the journal and Transaction Replay.
    pub(super) reparked: Option<&'a (bytes::Bytes, bytes::Bytes)>,
    /// Memoized lexical facts for the session's named prepared statements,
    /// when available.
    pub(super) stmt_facts: Option<&'a HashMap<String, Arc<PreparedStmtFacts>>>,
    /// Memoized lexical facts for the session's active unnamed statement when
    /// the batch has no unnamed `Parse` of its own.
    pub(super) unnamed_facts: Option<&'a PreparedStmtFacts>,
    /// The session's prior cycle's unnamed `Parse` (`plugin_unnamed` or
    /// `session_unnamed_parse`), so a `Bind` of `""` before any unnamed `Parse`
    /// in the batch resolves its statement even when `reparked` is unset.
    pub(super) prior_unnamed: Option<&'a (bytes::Bytes, bytes::Bytes)>,
}

/// The request a fault interrupted, borrowed so it can be re-executed.
pub(super) enum InFlight<'a> {
    Simple(&'a Message),
    Extended {
        ext: ExtBatch<'a>,
        /// Referenced named statements, borrowed from the batch's set.
        /// `forward_extended_batch` excludes the batch's own definitions before
        /// re-preparing missing names on the replacement connection.
        reprepare: &'a [String],
    },
}

/// The client loop's state a TR recovery (`tr_handle_fault`) works on. Holds
/// `&mut tr`, so it never carries a `ReadRouting` (which borrows `tr.gucs`).
pub(super) struct TrRecovery<'a> {
    pub(super) client: &'a mut ClientStream,
    pub(super) conns: &'a mut ConnMap,
    /// Written by the recovery (the replacement node, or `None`).
    pub(super) current_node: &'a mut Option<String>,
    pub(super) tr: &'a mut TrSession,
    /// The node whose connection holds the session's open extended cycle
    /// (read only while one is open: `tr.ext_dispatched`,
    /// `tr.ext_copy_end`). It can differ from the faulted node: a hint
    /// holds the cycle on a standby while the session's home moves, or dies
    /// idle.
    pub(super) cycle_node: Option<&'a str>,
    /// The session's statement registry (replay and re-prepare read it).
    pub(super) registry: &'a HashMap<String, bytes::Bytes>,
    pub(super) session: &'a Arc<ClientSession>,
    pub(super) state: &'a Arc<ServerState>,
    pub(super) config: &'a ProxyConfig,
}

/// Why a transaction replay failed.
pub(super) enum ReplayFailure {
    /// Waiting for a per-node fair replay permit timed out (`PX-S03`).
    CapTimeout(crate::node_slots::ReplayTimeout),
    /// The replacement backend's socket failed mid-replay.
    Backend(ProxyError),
    /// A replayed statement was rejected (or re-prepare rejected).
    Statement(String),
}

/// Flush-terminated extended-protocol frames of the cycle in progress,
/// accumulated until its `Sync` completes and the cycle is recorded as ONE
/// replay entry (a Flush yields no `ReadyForQuery`, so a replay must send the
/// whole cycle before draining once).
pub(super) struct TrExtCycle {
    pub(super) frames: BytesMut,
    pub(super) unnamed_parse: Option<bytes::Bytes>,
    pub(super) defines: Vec<String>,
    pub(super) refs: Vec<String>,
    pub(super) route_sql: Option<String>,
    /// The frames retained so far may write (ac858d61400b): `select` mode's
    /// tenant replay check found so. A cycle's classification only grows as
    /// frames are added, so this holds for the rest of the cycle and later
    /// chunks are not rescanned.
    pub(super) may_write: bool,
}

/// TR-08: a named statement the backend acknowledged — the batch that
/// `Parse`d it reached `ReadyForQuery` without an error.
#[derive(Debug, Clone)]
pub(super) struct AckedStmt {
    /// The client's encoded `Parse` (shared with the session registry).
    pub(super) parse: bytes::Bytes,
    /// Replay-safety classification of its SQL.
    pub(super) kind: StmtKind,
}

/// TR-08: what earlier protocol cycles established, for classifying a cycle
/// that `Bind`s a statement or `Execute`s a portal it does not define itself.
#[derive(Clone, Copy)]
pub(super) struct PriorCycles<'p> {
    /// Acknowledged named statements of the session.
    pub(super) statements: &'p HashMap<String, AckedStmt>,
    /// Named portals bound by earlier cycles of the open transaction.
    pub(super) portals: &'p HashMap<String, StmtKind>,
    /// When set, an acknowledged statement counts only while the session
    /// registry still holds the same `Parse`: re-executing an interrupted
    /// batch re-prepares from the registry, so both must agree.
    pub(super) registry: Option<&'p HashMap<String, bytes::Bytes>>,
}

/// TR-08: what a cycle scan learned besides its classification.
#[derive(Debug, Default)]
pub(super) struct CycleScan {
    /// Statements the cycle uses from earlier cycles, in first-use order.
    pub(super) outside: Vec<String>,
    /// The cycle's named-portal `Bind`s (`Some(kind)`) and `Close`s (`None`),
    /// in wire order.
    pub(super) portal_updates: Vec<(String, Option<StmtKind>)>,
}

/// Per-session, loop-local state for in-session TR (no locks: only the
/// session's own task touches it).
pub(super) struct TrSession {
    /// Record statements of explicit transactions (`select`/`transaction`).
    pub(super) record_tx: bool,
    /// Track session `SET`/`RESET` for restore (`tr_mode != none`).
    pub(super) track_gucs: bool,
    /// Committed session-level `SET` statements to replay on a new backend, in
    /// order, one per DISTINCT variable (a later `SET` of the same variable
    /// replaces the earlier one), bounded by `[limits]
    /// tr_max_session_set_statements`.
    pub(super) gucs: Vec<String>,
    /// Bumped on every change of `gucs`: read offload mirrors the set onto a
    /// standby connection only when that connection is behind it.
    pub(super) guc_epoch: u64,
    /// Tracking stopped at the cap — the restore would be incomplete, so a
    /// failover is refused rather than re-homing with partial state.
    pub(super) guc_cap_hit: bool,
    /// The tracked set makes SERIALIZABLE the session's default isolation
    /// level: a standby refuses such reads, so they are not offloaded.
    pub(super) serializable_default: bool,
    /// GUC operations issued inside the current explicit transaction, applied
    /// to `gucs` in order only if the transaction COMMITs. PostgreSQL rolls
    /// `SET`/`RESET`/`RESET ALL` back with the transaction, so must we.
    pub(super) pending_tx_gucs: Vec<GucOp>,
    /// Open savepoints of the current transaction: (name, length of
    /// `pending_tx_gucs` when it was taken). `ROLLBACK TO` truncates to it.
    pub(super) tx_savepoints: Vec<(String, usize)>,
    /// The current transaction may have changed settings the proxy could
    /// not follow (see `ext_set`): if it commits, `gucs_unknown`.
    pub(super) tx_gucs_unknown: bool,
    /// The session's settings may differ from `gucs` in ways the proxy
    /// could not follow: its reads stay home and a failover is refused
    /// rather than restoring part of its state. `DISCARD ALL` clears it.
    pub(super) gucs_unknown: bool,
    /// The session's backend socket died while idle: the next request is a
    /// not-delivered fault against this node.
    pub(super) lost_backend: Option<String>,
    /// The client-visible transaction was aborted by a failover: every
    /// statement except a transaction end is answered with 25P02 until the
    /// client issues ROLLBACK/COMMIT (which ends it as a ROLLBACK), so no
    /// statement of the dead transaction leaks into autocommit on the new
    /// backend.
    pub(super) tx_aborted: bool,
    /// `ReadyForQuery` status before the statement being recorded.
    pub(super) prev_status: u8,
    pub(super) ext_cycle: Option<TrExtCycle>,
    /// An open Flush cycle exceeded its recording budget before any RFQ.
    pub(super) ext_cycle_dropped: bool,
    /// A Flush has dispatched part of the current cycle, regardless of TR mode.
    pub(super) ext_dispatched: bool,
    /// The last fault recovery (`tr_handle_fault`) sent the request on to a
    /// replacement backend (re-execution). `false` when it answered the
    /// request with an error instead: nothing of it reached a backend then,
    /// so it opens no cycle there although the session now uses the
    /// replacement.
    pub(super) fault_resent: bool,
    /// An extended-protocol COPY ended (CopyDone: `Some(true)`, CopyFail:
    /// `Some(false)`) and its cycle awaits the client's Sync, regardless of
    /// TR mode: until then the backend holds the COPY's implicit transaction
    /// open, so a request continuing it is part of an open cycle (the
    /// recovery never runs it alone on a replacement connection).
    pub(super) ext_copy_end: Option<bool>,
    /// Completed statements before this COPY end; only a later completion
    /// acknowledges its end and starts the client final-Sync deadline.
    pub(super) ext_copy_end_completions: u32,
    /// TR-08: the session's acknowledged named statements. A later cycle that
    /// `Bind`s one is classified (and replayed) from here instead of being
    /// refused as opaque. A name an errored batch `Parse`d or `Close`d, or any
    /// name after a SQL `DEALLOCATE`/`DISCARD`/`PREPARE`, is dropped: what the
    /// backend holds under it is uncertain, so a reference to it still
    /// refuses. Bounded by the session's prepared-statement cap.
    pub(super) acked: HashMap<String, AckedStmt>,
    /// TR-08: named portals bound by completed cycles of the open transaction,
    /// with the kind of the statement bound. Replaying the binding cycle
    /// recreates the portal; cleared when the transaction ends.
    pub(super) tx_portals: HashMap<String, StmtKind>,
    /// The cycle a simple-protocol query is read as (kept for its buffers).
    pub(super) simple_cycle: ExtSetCycle,
    /// The next simple-query response was synthesized by the proxy (the
    /// aborted-transaction emulation): nothing ran, no setting changed.
    pub(super) skip_settings: bool,
    /// A simple query that yielded for COPY, to read at the drain.
    pub(super) copy_query: Option<bytes::Bytes>,
    /// State only the session's backend has (temporary objects, held
    /// cursors, SQL prepared statements, LISTEN, advisory locks): a re-home
    /// that cannot recreate it is refused (see `session_bound`).
    pub(super) bound: super::session_bound::Bound,
    /// Config policy (`[tr]`) controlling selective restoration of unpopulated
    /// temporary tables and non-volatile `WITH HOLD` cursors (`PX-S01`).
    pub(super) restore_temp_tables: bool,
    pub(super) restore_cursors: bool,
    pub(super) max_cursors_per_session: usize,
    /// Tracked schema-only temp tables: `(lower_name, ddl, pending_in_tx)`.
    pub(super) temp_tables: Vec<(String, String, bool)>,
    pub(super) temp_seen_restorable: bool,
    pub(super) temp_has_data: bool,
    pub(super) temp_unrestorable: bool,
    /// Tracked read-only non-volatile `WITH HOLD` cursors: `(state, pending_in_tx)`.
    pub(super) held_cursors: Vec<(crate::cursor_restore::CursorState, bool)>,
    pub(super) cursor_seen_restorable: bool,
    pub(super) cursor_unrestorable: bool,
    /// Row 37 (`[commit_outcome]`): 128-bit token inserted in the active
    /// transaction immediately before forwarding a plain `COMMIT`.
    pub(super) inflight_commit_token: Option<std::num::NonZeroU128>,
}

#[derive(Clone)]
pub(super) struct SessionObjTok {
    ident: String,
    quoted: bool,
    start: usize,
    end: usize,
}

impl SessionObjTok {
    fn eq_ci(&self, kw: &str) -> bool {
        !self.quoted && self.ident.eq_ignore_ascii_case(kw)
    }
}

impl TrSession {
    #[cfg(test)]
    pub(super) fn new(mode: TrMode) -> Self {
        Self::with_tr_config(mode, &crate::config::TrConfig::default())
    }

    pub(super) fn with_tr_config(mode: TrMode, cfg: &crate::config::TrConfig) -> Self {
        Self {
            record_tx: matches!(mode, TrMode::Select | TrMode::Transaction),
            track_gucs: mode != TrMode::None,
            gucs: Vec::new(),
            guc_epoch: 0,
            guc_cap_hit: false,
            serializable_default: false,
            pending_tx_gucs: Vec::new(),
            tx_savepoints: Vec::new(),
            tx_gucs_unknown: false,
            gucs_unknown: false,
            lost_backend: None,
            tx_aborted: false,
            prev_status: b'I',
            ext_cycle: None,
            ext_cycle_dropped: false,
            ext_dispatched: false,
            fault_resent: false,
            ext_copy_end: None,
            ext_copy_end_completions: 0,
            acked: HashMap::new(),
            tx_portals: HashMap::new(),
            simple_cycle: ExtSetCycle::default(),
            skip_settings: false,
            copy_query: None,
            bound: super::session_bound::Bound::default(),
            restore_temp_tables: cfg.restore_temp_tables,
            restore_cursors: cfg.restore_cursors,
            max_cursors_per_session: cfg.max_cursors_per_session,
            temp_tables: Vec::new(),
            temp_seen_restorable: false,
            temp_has_data: false,
            temp_unrestorable: false,
            held_cursors: Vec::new(),
            cursor_seen_restorable: false,
            cursor_unrestorable: false,
            inflight_commit_token: None,
        }
    }
}

impl ProxyServer {
    /// Unlike a single Query frame, a partially written extended batch may
    /// contain complete Execute/Sync frames. `write_all` and its timeout do not
    /// report a trustworthy zero-delivery guarantee (including buffered TLS).
    /// Conservatively preserve uncertainty even if the first write fails.
    #[cfg(test)]
    pub(super) async fn tr_write_batch<W: tokio::io::AsyncWrite + Unpin>(
        stream: &mut W,
        batch: &[u8],
        write_timeout: Duration,
    ) -> std::result::Result<(), (ProxyError, FaultPhase)> {
        let write = async {
            stream.write_all(batch).await?;
            stream.flush().await
        };
        let message = match tokio::time::timeout(write_timeout, write).await {
            Ok(Ok(())) => return Ok(()),
            Ok(Err(e)) => format!("Backend write error: {}", e),
            Err(_) => "Backend write timeout".to_string(),
        };
        Err((ProxyError::Network(message), FaultPhase::OutcomeUnknown))
    }

    /// Publish the TR-06 observation of the response that just completed with
    /// the transaction `status` (or clear it when none was taken) for the
    /// recorder to attach to its entry. With a transaction open whose `BEGIN`
    /// was not observed there is nothing a replay could be compared with.
    pub(super) fn note_observation(session: &ClientSession, status: u8, obs: Option<&Observation>) {
        let (digest, unverifiable) = match obs {
            Some(o) if o.in_transaction => match o.finish() {
                Some(d) => (d, false),
                None => (0, true),
            },
            Some(_) => (0, status != b'I'),
            None => (0, false),
        };
        session
            .last_response_digest
            .store(digest, Ordering::Relaxed);
        session
            .last_response_unverifiable
            .store(unverifiable, Ordering::Relaxed);
    }

    /// A transaction whose isolation level pins a snapshot cannot be replayed:
    /// re-running it on another backend cannot reproduce that snapshot.
    /// Detects an explicit level on BEGIN/START TRANSACTION or a later SET
    /// TRANSACTION, and a session `default_transaction_isolation` above READ
    /// COMMITTED tracked in the restore set.
    pub(super) fn tr_snapshot_sensitive(sql: &str, gucs: &[String]) -> bool {
        let strict = |t: &str| {
            Self::contains_word_ci(t, "isolation")
                && (Self::contains_word_ci(t, "serializable")
                    || Self::contains_word_ci(t, "repeatable"))
        };
        let head = crate::protocol::skip_leading_comments(sql);
        let opens = crate::protocol::starts_with_ci(head, "BEGIN")
            || crate::protocol::starts_with_ci(head, "START");
        if opens && strict(sql) {
            return true;
        }
        if crate::protocol::starts_with_ci(head, "SET")
            && Self::contains_word_ci(sql, "transaction")
            && (strict(sql) || Self::contains_word_ci(sql, "snapshot"))
        {
            return true;
        }
        if opens && !Self::contains_word_ci(sql, "isolation") {
            // Inherits the session default.
            return gucs.iter().any(|g| {
                Self::tr_sets_default_isolation(g)
                    && (Self::contains_word_ci(g, "serializable")
                        || Self::contains_word_ci(g, "repeatable"))
            });
        }
        false
    }

    /// Record the `ReadyForQuery` that closed a response: the hot-path
    /// `in_transaction` flag plus the raw status byte and whether the response
    /// carried an `ErrorResponse` (both read by the in-session TR bookkeeping).
    pub(super) fn note_ready_for_query(session: &ClientSession, status: u8, had_error: bool) {
        let st = TransactionStatus::from_byte(status);
        session.in_transaction.store(
            st != TransactionStatus::Idle,
            std::sync::atomic::Ordering::Relaxed,
        );
        session
            .last_rfq_status
            .store(st.to_byte(), std::sync::atomic::Ordering::Relaxed);
        session
            .last_response_error
            .store(had_error, std::sync::atomic::Ordering::Relaxed);
    }

    /// The pure in-session TR decision table. `in_tx` is the client-visible
    /// transaction state BEFORE the interrupted statement; `tx_has_writes` /
    /// `tx_replayable` describe the recorded transaction (irrelevant when
    /// `!in_tx`); `kind` classifies the interrupted statement.
    pub(super) fn tr_decide(
        mode: TrMode,
        phase: FaultPhase,
        in_tx: bool,
        tx_has_writes: bool,
        tx_replayable: bool,
        kind: StmtKind,
    ) -> TrAction {
        use TrAction::*;
        if mode == TrMode::None {
            return CloseWithError("57P01");
        }
        // Safe to run again even if the backend already ran it once.
        let idempotent = matches!(kind, StmtKind::Read | StmtKind::Control);
        // Can the recorded transaction be reproduced on the new backend in
        // this mode? `select` only ever replays READ-ONLY transactions (no
        // effect can be doubled); `transaction` replays any uncommitted one.
        let can_replay = tx_replayable
            && match mode {
                TrMode::Select => !tx_has_writes,
                TrMode::Transaction => true,
                TrMode::None | TrMode::Session => false,
            };
        match phase {
            FaultPhase::NotDelivered => {
                if !in_tx {
                    // Never ran, no transaction context lost: just run it.
                    return Reexecute;
                }
                // The transaction died with the old backend; the statement
                // itself never ran.
                if can_replay {
                    ReplayThenReexecute
                } else {
                    ErrorAndContinue("57P01")
                }
            }
            FaultPhase::OutcomeUnknown => {
                if mode == TrMode::Session {
                    return ErrorAndContinue("08007");
                }
                if !in_tx {
                    // Autocommit: a write may have been applied — never redo it.
                    return if idempotent {
                        Reexecute
                    } else {
                        ErrorAndContinue("08007")
                    };
                }
                // Inside an explicit transaction the old copy died UNCOMMITTED,
                // so nothing was applied — unless the in-flight statement was
                // the COMMIT itself, which may have landed.
                if kind == StmtKind::Commit {
                    return ErrorAndContinue("08007");
                }
                if can_replay {
                    ReplayThenReexecute
                } else {
                    ErrorAndContinue("08007")
                }
            }
        }
    }

    /// Never concatenate a replayed response to bytes already seen by the
    /// client. Complete row frames can be followed by one error; terminal
    /// responses and raw Flush fragments must end with a socket close. The
    /// `raw`/`terminal` tests are deliberately independent of the byte count:
    /// both already imply bytes were written, and predicating the close on that
    /// would leave the invariant resting on a coincidence of two other
    /// functions rather than on the flags themselves.
    pub(super) fn tr_response_action(
        action: TrAction,
        progress: ResponseProgress,
        prior_flush: bool,
    ) -> TrAction {
        if prior_flush || progress.raw || progress.terminal {
            return TrAction::CloseIncompleteResponse;
        }
        if progress.bytes > 0
            && matches!(action, TrAction::Reexecute | TrAction::ReplayThenReexecute)
        {
            return TrAction::ErrorAndContinue("08007");
        }
        action
    }

    /// Case-insensitive keyword prefix with an identifier boundary after it
    /// (`SET x` matches `SET`, `SETTINGS` does not).
    pub(super) fn starts_with_word_ci(s: &str, word: &str) -> bool {
        crate::protocol::starts_with_ci(s, word)
            && s.as_bytes()
                .get(word.len())
                .map(|&c| !(c.is_ascii_alphanumeric() || c == b'_'))
                .unwrap_or(true)
    }

    /// TR-03: can this read-shaped statement be re-executed on an unknown
    /// outcome? Only if every call-shaped token is explicitly operator-listed
    /// as side-effect-free, no quoted identifier
    /// is called (its case is opaque to the policy), and the statement does not
    /// select INTO or consume a sequence. Anything else is `Other`: it may have
    /// run once already, so the proxy will not run it again.
    pub(super) fn tr_read_eligible(core: &str, policy: &TrReadPolicy) -> bool {
        if Self::contains_word_ci(core, "into") {
            return false;
        }
        crate::replay_sql::all_calls_satisfy(core, |w| !w.quoted && policy.allows_call(w.text))
            .unwrap_or(false)
    }

    /// Classify one client statement for in-session TR (see `StmtKind`).
    /// Conservative by construction: anything not positively recognised as a
    /// read or as idempotent control is treated as a possible write.
    pub(super) fn tr_classify(sql: &str, policy: &TrReadPolicy) -> StmtKind {
        Self::tr_routing_classify(sql, policy)
    }

    /// Read-shape/direct-call classifier kept independent of replay admission.
    pub(super) fn tr_routing_classify(sql: &str, policy: &TrReadPolicy) -> StmtKind {
        let Ok(boundaries) = crate::replay_sql::boundaries(sql) else {
            // The session's lexical rules or malformed input make commit
            // boundaries uncertain. Never replay a possibly durable outcome.
            return StmtKind::Commit;
        };
        if boundaries.may_commit {
            return StmtKind::Commit;
        }
        // Preserve the existing read/control eligibility restrictions. The
        // lexical guard strengthens commit detection; it must not silently
        // broaden the read subset before the volatility work in TR-03.
        let t = sql.trim();
        let core = t.strip_suffix(';').unwrap_or(t).trim_end();
        if core.is_empty() {
            return StmtKind::Control;
        }
        if core.contains(';') {
            // Multi-statement string: opaque. If it may end a transaction it
            // must never be retried on an unknown outcome.
            return if Self::contains_word_ci(core, "commit")
                || Self::contains_word_ci(core, "end")
                || Self::contains_word_ci(core, "prepare")
            {
                StmtKind::Commit
            } else {
                StmtKind::Write
            };
        }
        let kw = |w: &str| Self::starts_with_word_ci(core, w);
        if kw("COMMIT") || kw("END") || kw("PREPARE TRANSACTION") {
            return StmtKind::Commit;
        }
        if kw("BEGIN")
            || kw("START")
            || kw("SAVEPOINT")
            || kw("RELEASE")
            || kw("ROLLBACK")
            || kw("ABORT")
            || kw("SET")
            || kw("RESET")
            || kw("DISCARD")
        {
            return StmtKind::Control;
        }
        if kw("SELECT") || kw("VALUES") || kw("TABLE") {
            return if Self::tr_read_eligible(core, policy) {
                StmtKind::Read
            } else {
                StmtKind::Other
            };
        }
        if kw("SHOW") {
            return StmtKind::Read;
        }
        if kw("WITH") {
            return if Self::contains_word_ci(core, "insert")
                || Self::contains_word_ci(core, "update")
                || Self::contains_word_ci(core, "delete")
                || Self::contains_word_ci(core, "merge")
            {
                StmtKind::Write
            } else if Self::tr_read_eligible(core, policy) {
                StmtKind::Read
            } else {
                StmtKind::Other
            };
        }
        if kw("COPY") {
            return if Self::contains_word_ci(core, "from") {
                StmtKind::Write
            } else if Self::tr_read_eligible(core, policy) {
                StmtKind::Read
            } else {
                StmtKind::Other
            };
        }
        if kw("EXPLAIN") {
            return if Self::contains_word_ci(core, "analyze")
                || Self::contains_word_ci(core, "analyse")
                || !Self::tr_read_eligible(core, policy)
            {
                StmtKind::Other
            } else {
                StmtKind::Read
            };
        }
        if kw("INSERT")
            || kw("UPDATE")
            || kw("DELETE")
            || kw("MERGE")
            || kw("CREATE")
            || kw("DROP")
            || kw("ALTER")
            || kw("TRUNCATE")
            || kw("GRANT")
            || kw("REVOKE")
            || kw("VACUUM")
            || kw("REINDEX")
            || kw("CLUSTER")
            || kw("CALL")
            || kw("DO")
            || kw("EXECUTE")
            || kw("REFRESH")
            || kw("IMPORT")
            || kw("COMMENT")
            || kw("SECURITY")
            || kw("ANALYZE")
        {
            return StmtKind::Write;
        }
        StmtKind::Other
    }

    /// A single-statement transaction end the aborted-transaction emulation
    /// accepts: `ROLLBACK`/`ABORT`/`COMMIT`/`END` (optionally `WORK`/
    /// `TRANSACTION`) — not `ROLLBACK TO`, not `* PREPARED`, not `AND CHAIN`.
    pub(super) fn tr_ends_transaction(sql: &str) -> bool {
        let Some(w) = Self::tr_lead_words(sql, 3) else {
            return false;
        };
        let kw = |i: usize, k: &str| Self::tr_word_is(sql, &w, i, k);
        if !(kw(0, "ROLLBACK") || kw(0, "ABORT") || kw(0, "COMMIT") || kw(0, "END")) {
            return false;
        }
        match w.len() {
            1 => true,
            2 => kw(1, "WORK") || kw(1, "TRANSACTION"),
            _ => false,
        }
    }

    /// The answers (without a ReadyForQuery) to an extended `batch` that does
    /// no more than prepare, bind and run the end of the transaction the proxy
    /// aborted, and whether it ran it. As in PostgreSQL's failed transaction,
    /// a `COMMIT` is answered `ROLLBACK`: the backend that replaced the lost
    /// one has no transaction and would answer `COMMIT`. `None` for any other
    /// batch. `held`: the unnamed `Parse` kept ahead of the batch; `text`: the
    /// SQL of the session's statement of that name.
    pub(super) fn aborted_end_reply<'a>(
        batch: &[u8],
        held: Option<&[u8]>,
        text: impl Fn(&str) -> Option<&'a str>,
    ) -> Option<(Vec<u8>, bool)> {
        use super::frames::{next_frontend_frame as frame, split_cstring as cstring};
        const PARSE_COMPLETE: [u8; 5] = [b'1', 0, 0, 0, 4];
        const NO_DATA: [u8; 5] = [b'n', 0, 0, 0, 4];
        let ends = |name: &[u8]| {
            let name = std::str::from_utf8(name).ok()?;
            text(name).filter(|sql| Self::tr_ends_transaction(sql))
        };
        let mut reply = Vec::new();
        let (mut names_end, mut ended) = (false, false);
        let mut portals: Vec<&[u8]> = Vec::new();
        if let Some(parse) = held {
            Self::parse_msg_sql(parse).filter(|sql| Self::tr_ends_transaction(sql))?;
            reply.extend_from_slice(&PARSE_COMPLETE);
            names_end = true;
        }
        let mut rest = batch;
        while !rest.is_empty() {
            let (tag, body) = frame(&mut rest)?;
            // What follows the end in its cycle would run: not answered here.
            if ended && !matches!(tag, b'C' | b'H' | b'S') {
                return None;
            }
            match tag {
                b'P' => {
                    let (_, sql) = cstring(body)?;
                    let sql = std::str::from_utf8(cstring(sql)?.0).ok()?;
                    if !Self::tr_ends_transaction(sql) {
                        return None;
                    }
                    reply.extend_from_slice(&PARSE_COMPLETE);
                    names_end = true;
                }
                b'B' => {
                    let (portal, body) = cstring(body)?;
                    ends(cstring(body)?.0)?;
                    portals.push(portal);
                    reply.extend_from_slice(&[b'2', 0, 0, 0, 4]);
                    names_end = true;
                }
                b'D' => {
                    let (kind, name) = body.split_first()?;
                    let name = cstring(name)?.0;
                    if *kind == b'S' {
                        ends(name)?;
                        // It takes no parameters.
                        reply.extend_from_slice(&[b't', 0, 0, 0, 6, 0, 0]);
                    } else if !portals.contains(&name) {
                        return None;
                    }
                    reply.extend_from_slice(&NO_DATA);
                    names_end = true;
                }
                b'E' => {
                    if !portals.contains(&cstring(body)?.0) {
                        return None;
                    }
                    reply.extend_from_slice(&Self::create_command_complete("ROLLBACK"));
                    ended = true;
                }
                b'C' => reply.extend_from_slice(&[b'3', 0, 0, 0, 4]),
                b'H' | b'S' => {}
                _ => return None,
            }
        }
        names_end.then_some((reply, ended))
    }

    /// Is this simple-protocol statement a session-level GUC change worth
    /// replaying onto a replacement backend? `SET LOCAL` / `SET TRANSACTION` /
    /// `SET CONSTRAINTS` are transaction-scoped and excluded.
    pub(super) fn tr_is_session_set(sql: &str) -> bool {
        let t = sql.trim();
        let core = t.strip_suffix(';').unwrap_or(t).trim_end();
        if !crate::replay_sql::single_statement(core) {
            return false;
        }
        let Some(w) = Self::tr_lead_words(core, 2) else {
            return false;
        };
        let kw = |i: usize, k: &str| Self::tr_word_is(core, &w, i, k);
        if kw(0, "RESET") {
            return true;
        }
        kw(0, "SET") && !(kw(1, "LOCAL") || kw(1, "TRANSACTION") || kw(1, "CONSTRAINTS"))
    }

    /// `RESET ALL` or `DISCARD ALL` (exactly those two words, comments aside).
    pub(super) fn tr_reset_all_op(sql: &str) -> Option<GucOp> {
        let w = Self::tr_lead_words(sql, 3)?;
        let kw = |i: usize, k: &str| Self::tr_word_is(sql, &w, i, k);
        if w.len() != 2 || !kw(1, "ALL") {
            None
        } else if kw(0, "RESET") {
            Some(GucOp::ResetAll)
        } else if kw(0, "DISCARD") {
            Some(GucOp::DiscardAll)
        } else {
            None
        }
    }

    /// The first `n` words of `sql` outside comments, string literals,
    /// dollar quotes and the like, as (byte offset, length, quoted) — quoted
    /// identifiers keep their quotes. `None` when the text does not lex (an
    /// unterminated literal or comment, which PostgreSQL rejects).
    pub(super) fn tr_lead_words(sql: &str, n: usize) -> Option<Vec<(usize, usize, bool)>> {
        let base = sql.as_ptr() as usize;
        let mut out = Vec::with_capacity(n);
        crate::replay_sql::words(sql, |w| {
            out.push((w.text.as_ptr() as usize - base, w.text.len(), w.quoted));
            out.len() < n
        })
        .ok()?;
        Some(out)
    }

    /// Whether word `i` of `words` (from [`Self::tr_lead_words`] over `sql`)
    /// is the unquoted keyword `k`.
    pub(super) fn tr_word_is(sql: &str, words: &[(usize, usize, bool)], i: usize, k: &str) -> bool {
        words
            .get(i)
            .is_some_and(|&(at, len, quoted)| !quoted && sql[at..at + len].eq_ignore_ascii_case(k))
    }

    /// The query bytes of a `Parse` payload (name cstring, query cstring,
    /// parameter types), without UTF-8 validation.
    pub(super) fn parse_payload_sql_bytes(payload: &[u8]) -> Option<&[u8]> {
        let name_end = payload.iter().position(|&b| b == 0)?;
        let q = &payload[name_end + 1..];
        Some(&q[..q.iter().position(|&b| b == 0)?])
    }

    /// [`Self::parse_payload_sql_bytes`] of an encoded `Parse` message.
    pub(super) fn parse_msg_sql_bytes(parse_bytes: &[u8]) -> Option<&[u8]> {
        Self::parse_payload_sql_bytes(parse_bytes.get(5..)?)
    }

    /// The leading cstring of a message payload (the portal of a `Bind` or
    /// an `Execute`), without its NUL.
    pub(super) fn leading_cstring(payload: &[u8]) -> &[u8] {
        &payload[..payload
            .iter()
            .position(|&b| b == 0)
            .unwrap_or(payload.len())]
    }

    /// SQL text of an encoded `Parse` message (5-byte header, name cstring,
    /// query cstring).
    pub(super) fn parse_msg_sql(parse_bytes: &[u8]) -> Option<&str> {
        let body = parse_bytes.get(5..)?;
        let name_end = body.iter().position(|&b| b == 0)?;
        crate::protocol::query_text(&body[name_end + 1..])
    }

    /// [`Self::tr_extended_cycle_scan`] of one batch with no earlier cycles:
    /// every reference outside the batch is opaque.
    #[cfg(test)]
    pub(super) fn tr_extended_kind(
        batch: &[u8],
        unnamed: Option<&[u8]>,
        max_bindings: usize,
        policy: &TrReadPolicy,
    ) -> StmtKind {
        Self::tr_extended_cycle_scan(&[batch], unnamed, max_bindings, policy, None, None)
    }

    /// [`Self::tr_extended_cycle_scan`] of one batch, with the statements and
    /// portals earlier cycles established (TR-08).
    pub(super) fn tr_extended_kind_prior(
        batch: &[u8],
        unnamed: Option<&[u8]>,
        max_bindings: usize,
        policy: &TrReadPolicy,
        prior: PriorCycles<'_>,
    ) -> StmtKind {
        Self::tr_extended_cycle_scan(&[batch], unnamed, max_bindings, policy, Some(prior), None)
    }

    /// Classify every Execute of a cycle in wire order, preserving Bind-time
    /// statement identity (replacing a Parse does not change an already bound
    /// portal). Borrow names from the bounded batches; never decode or rewrite
    /// Bind values. Without `prior`, references outside the cycle are opaque:
    /// a reference may be a COMMIT and cannot authorize recovery.
    ///
    /// With `prior` (TR-08), a
    /// `Bind` of a statement the cycle has not defined (or closed) resolves
    /// to the acknowledged statement of that name, and an `Execute` of a
    /// portal it has not bound to an earlier cycle's portal; a name that is
    /// not there stays opaque. A cycle that uses an earlier cycle's statement
    /// and then re-`Parse`s that name is opaque too: replaying it would have
    /// to restore both definitions in order. `scan` collects the outside
    /// statements used and the named-portal changes.
    pub(super) fn tr_extended_cycle_scan(
        batches: &[&[u8]],
        unnamed: Option<&[u8]>,
        max_bindings: usize,
        policy: &TrReadPolicy,
        prior: Option<PriorCycles<'_>>,
        mut scan: Option<&mut CycleScan>,
    ) -> StmtKind {
        let statement_kind = |sql: &str| Self::tr_parse_kind(sql, policy);
        fn cstring<'a>(body: &mut &'a [u8]) -> Option<&'a [u8]> {
            let end = memchr::memchr(0, body)?;
            let value = &body[..end];
            *body = &body[end + 1..];
            Some(value)
        }
        // `None` values: closed in this cycle (never resolved from `prior`).
        let mut statements = HashMap::<&[u8], Option<StmtKind>>::new();
        let mut portals = HashMap::<&[u8], Option<StmtKind>>::new();
        // Statements this cycle used from `prior` (TR-08).
        let mut used_prior: Vec<&[u8]> = Vec::new();
        // The common unnamed Parse/Bind/Execute shape needs no map allocation.
        let mut unnamed_statement = None;
        let mut unnamed_portal = None;
        if let Some(parse) = unnamed {
            let Some(sql) = Self::parse_msg_sql(parse) else {
                return StmtKind::Commit;
            };
            unnamed_statement = Some(statement_kind(sql));
        }
        let mut kind = StmtKind::Control;
        for batch in batches {
            let mut rest = *batch;
            while !rest.is_empty() {
                let Some(header) = rest.get(..5) else {
                    return StmtKind::Commit;
                };
                let len = u32::from_be_bytes(header[1..5].try_into().unwrap()) as usize;
                if len < 4 {
                    return StmtKind::Commit;
                }
                let Some(frame_len) = len.checked_add(1) else {
                    return StmtKind::Commit;
                };
                let Some(mut body) = rest.get(5..frame_len) else {
                    return StmtKind::Commit;
                };
                match header[0] {
                    b'P' => {
                        let Some(name) = cstring(&mut body) else {
                            return StmtKind::Commit;
                        };
                        let Some(sql) =
                            cstring(&mut body).and_then(|b| std::str::from_utf8(b).ok())
                        else {
                            return StmtKind::Commit;
                        };
                        if name.is_empty() {
                            unnamed_statement = Some(statement_kind(sql));
                        } else {
                            if used_prior.contains(&name) {
                                return StmtKind::Commit;
                            }
                            if statements.len() >= max_bindings && !statements.contains_key(name) {
                                return StmtKind::Commit;
                            }
                            statements.insert(name, Some(statement_kind(sql)));
                        }
                    }
                    b'B' => {
                        let Some(portal) = cstring(&mut body) else {
                            return StmtKind::Commit;
                        };
                        let Some(name) = cstring(&mut body) else {
                            return StmtKind::Commit;
                        };
                        let bound_kind = if name.is_empty() {
                            unnamed_statement
                        } else {
                            match statements.get(name) {
                                Some(defined) => *defined,
                                None => Self::tr_prior_statement(
                                    prior,
                                    name,
                                    &mut used_prior,
                                    scan.as_deref_mut(),
                                ),
                            }
                        }
                        .unwrap_or(StmtKind::Commit);
                        if portal.is_empty() {
                            unnamed_portal = Some(bound_kind);
                        } else {
                            if portals.len() >= max_bindings && !portals.contains_key(portal) {
                                return StmtKind::Commit;
                            }
                            portals.insert(portal, Some(bound_kind));
                            if let Some(s) = scan.as_deref_mut() {
                                s.portal_updates.push((
                                    String::from_utf8_lossy(portal).into_owned(),
                                    Some(bound_kind),
                                ));
                            }
                        }
                    }
                    b'E' => {
                        let Some(portal) = cstring(&mut body) else {
                            return StmtKind::Commit;
                        };
                        let k = if portal.is_empty() {
                            unnamed_portal
                        } else {
                            match portals.get(portal) {
                                Some(bound) => *bound,
                                None => prior.and_then(|p| {
                                    std::str::from_utf8(portal)
                                        .ok()
                                        .and_then(|n| p.portals.get(n).copied())
                                }),
                            }
                        }
                        .unwrap_or(StmtKind::Commit);
                        kind = match (kind, k) {
                            (StmtKind::Commit, _) | (_, StmtKind::Commit) => {
                                return StmtKind::Commit
                            }
                            (StmtKind::Write | StmtKind::Other, _)
                            | (_, StmtKind::Write | StmtKind::Other) => StmtKind::Write,
                            (StmtKind::Read, _) | (_, StmtKind::Read) => StmtKind::Read,
                            _ => StmtKind::Control,
                        };
                    }
                    b'C' => {
                        let Some((&target, mut name)) = body.split_first() else {
                            return StmtKind::Commit;
                        };
                        let Some(name) = cstring(&mut name) else {
                            return StmtKind::Commit;
                        };
                        match target {
                            b'S' if name.is_empty() => unnamed_statement = None,
                            b'P' if name.is_empty() => unnamed_portal = None,
                            b'S' => {
                                statements.insert(name, None);
                            }
                            b'P' => {
                                portals.insert(name, None);
                                if let Some(s) = scan.as_deref_mut() {
                                    s.portal_updates
                                        .push((String::from_utf8_lossy(name).into_owned(), None));
                                }
                            }
                            _ => return StmtKind::Commit,
                        }
                    }
                    b'D' => {
                        // A Describe of an earlier cycle's statement needs it
                        // on the replacement backend too.
                        if let (Some(b'S'), Some(name)) = (
                            body.first().copied(),
                            body.get(1..).and_then(|mut b| cstring(&mut b)),
                        ) {
                            if !name.is_empty() && !statements.contains_key(name) {
                                Self::tr_prior_statement(
                                    prior,
                                    name,
                                    &mut used_prior,
                                    scan.as_deref_mut(),
                                );
                            }
                        }
                    }
                    b'H' | b'S' => {}
                    _ => return StmtKind::Commit,
                }
                rest = &rest[frame_len..];
            }
        }
        kind
    }

    /// Replay-safety kind of a `Parse`d statement's SQL. ROLLBACK can expose
    /// subsequent Executes to autocommit, so it counts as a commit boundary.
    /// Reads and writes need no second lexical pass; only possible controls do.
    pub(super) fn tr_parse_kind(sql: &str, policy: &TrReadPolicy) -> StmtKind {
        let kind = ProxyServer::tr_classify(sql, policy);
        if matches!(kind, StmtKind::Control | StmtKind::Other) {
            if let Ok(boundaries) = crate::replay_sql::boundaries(sql) {
                if ProxyServer::starts_with_word_ci(boundaries.head, "ROLLBACK")
                    || ProxyServer::starts_with_word_ci(boundaries.head, "ABORT")
                {
                    return StmtKind::Commit;
                }
            }
        }
        kind
    }

    /// SQL that can create, drop or replace a named statement behind the
    /// protocol's back (`PREPARE`, `DEALLOCATE`, `DISCARD ALL`). Matches the
    /// words anywhere: a false match only forgets acknowledged statements.
    pub(super) fn tr_touches_statements(sql: &str) -> bool {
        Self::contains_word_ci(sql, "deallocate")
            || Self::contains_word_ci(sql, "discard")
            || Self::contains_word_ci(sql, "prepare")
    }

    /// TR-08: bring the acknowledged statements up to date with a cycle that
    /// just reached `ReadyForQuery`, in wire order. A named `Parse` is
    /// acknowledged with the registry's copy of it (the client's latest
    /// `Parse` of that name, which must be this very frame) unless the cycle
    /// failed, in which case the name is forgotten: the backend may hold the
    /// old definition, the new one, or none. A `Close` of a statement
    /// forgets it. SQL that manages statements itself, or a frame that does
    /// not parse, forgets every name.
    pub(super) fn tr_note_definitions(
        acked: &mut HashMap<String, AckedStmt>,
        batches: &[&[u8]],
        registry: &HashMap<String, bytes::Bytes>,
        had_error: bool,
        policy: &TrReadPolicy,
    ) {
        fn cstring<'a>(body: &mut &'a [u8]) -> Option<&'a [u8]> {
            let end = memchr::memchr(0, body)?;
            let value = &body[..end];
            *body = &body[end + 1..];
            Some(value)
        }
        let mut forget_all = false;
        'frames: for batch in batches {
            let mut rest = *batch;
            while !rest.is_empty() {
                let frame = rest
                    .get(1..5)
                    .map(|l| u32::from_be_bytes(l.try_into().unwrap()) as usize)
                    .filter(|&len| len >= 4)
                    .and_then(|len| rest.get(..len + 1));
                let Some(frame) = frame else {
                    forget_all = true;
                    break 'frames;
                };
                let mut body = &frame[5..];
                match frame[0] {
                    b'P' => {
                        let (Some(name), Some(sql)) = (
                            cstring(&mut body).and_then(|n| std::str::from_utf8(n).ok()),
                            cstring(&mut body).and_then(|s| std::str::from_utf8(s).ok()),
                        ) else {
                            forget_all = true;
                            break 'frames;
                        };
                        if Self::tr_touches_statements(sql) {
                            forget_all = true;
                        }
                        if !name.is_empty() {
                            match registry.get(name) {
                                Some(parse) if !had_error && parse[..] == *frame => {
                                    acked.insert(
                                        name.to_string(),
                                        AckedStmt {
                                            parse: parse.clone(),
                                            kind: Self::tr_parse_kind(sql, policy),
                                        },
                                    );
                                }
                                _ => {
                                    acked.remove(name);
                                }
                            }
                        }
                    }
                    b'C' => {
                        if let (Some(b'S'), Some(name)) = (
                            body.first().copied(),
                            body.get(1..).and_then(|mut b| cstring(&mut b)),
                        ) {
                            if let Ok(name) = std::str::from_utf8(name) {
                                acked.remove(name);
                            }
                        }
                    }
                    _ => {}
                }
                rest = &rest[frame.len()..];
            }
        }
        if forget_all {
            acked.clear();
        }
    }

    /// Resolve a statement an earlier cycle defined (TR-08): its kind, noting
    /// the first use in `used` and `scan`. `None` (opaque) without `prior` or
    /// when the session holds no acknowledged statement of that name.
    fn tr_prior_statement<'a>(
        prior: Option<PriorCycles<'_>>,
        name: &'a [u8],
        used: &mut Vec<&'a [u8]>,
        scan: Option<&mut CycleScan>,
    ) -> Option<StmtKind> {
        let text = std::str::from_utf8(name).ok()?;
        let prior = prior?;
        let acked = prior.statements.get(text)?;
        if prior
            .registry
            .is_some_and(|r| r.get(text) != Some(&acked.parse))
        {
            return None;
        }
        if !used.contains(&name) {
            used.push(name);
            if let Some(s) = scan {
                s.outside.push(text.to_string());
            }
        }
        Some(acked.kind)
    }

    /// Representative SQL for logging/bookkeeping only. Never use routing SQL
    /// as a recovery safety decision; a batch can execute several statements.
    pub(super) fn tr_extended_sql<'a>(
        route_sql: Option<&'a str>,
        refs: &[String],
        registry: &'a HashMap<String, bytes::Bytes>,
    ) -> Option<&'a str> {
        route_sql.or_else(|| {
            refs.iter()
                .find_map(|n| registry.get(n).and_then(|b| Self::parse_msg_sql(b)))
        })
    }

    /// The variable a session `SET`/`RESET` statement addresses, lowercased, so
    /// repeated `SET`s of one variable share a slot and `RESET` can find it.
    /// Special forms map to the GUC they set: `TIME ZONE` -> `timezone`,
    /// `SCHEMA` -> `search_path`, `NAMES` -> `client_encoding`, `SESSION
    /// AUTHORIZATION` -> `session_authorization`, `SEED` -> `seed`, `ROLE` ->
    /// `role`. `SET SESSION CHARACTERISTICS` has no single GUC and keys on the
    /// whole phrase.
    pub(super) fn tr_guc_name(sql: &str) -> Option<String> {
        let w = Self::tr_lead_words(sql, 4)?;
        let kw = |i: usize, k: &str| Self::tr_word_is(sql, &w, i, k);
        if !(kw(0, "SET") || kw(0, "RESET")) {
            return None;
        }
        let mut i = 1;
        if kw(1, "SESSION") {
            if kw(2, "AUTHORIZATION") {
                return Some("session_authorization".to_string());
            }
            if kw(2, "CHARACTERISTICS") {
                return Some("session characteristics".to_string());
            }
            i = 2;
        }
        let special = [
            ("SCHEMA", "search_path"),
            ("NAMES", "client_encoding"),
            ("SEED", "seed"),
            ("ROLE", "role"),
        ];
        if kw(i, "TIME") && kw(i + 1, "ZONE") {
            return Some("timezone".to_string());
        }
        if kw(i, "XML") && kw(i + 1, "OPTION") {
            return Some("xmloption".to_string());
        }
        if let Some((_, name)) = special.iter().find(|(k, _)| kw(i, k)) {
            return Some(name.to_string());
        }
        // Parse the (possibly quoted and/or dotted) GUC identifier (`"app"."tenant"`,
        // `"statement_timeout"`, `app.tenant`) up to `=`, `TO`, `DEFAULT`, `;`,
        // a comment, or whitespace not bordering `.`.
        let &(at, _, _) = w.get(i)?;
        let tail = &sql[at..];
        let bytes = tail.as_bytes();
        let mut pos = 0usize;
        let mut normalized = String::new();
        loop {
            while pos < bytes.len() && bytes[pos].is_ascii_whitespace() {
                pos += 1;
            }
            if pos >= bytes.len() {
                break;
            }
            if bytes[pos] == b'"' {
                pos += 1;
                let mut seg = String::new();
                let mut closed = false;
                while pos < bytes.len() {
                    if bytes[pos] == b'"' {
                        pos += 1;
                        if bytes.get(pos) == Some(&b'"') {
                            seg.push('"');
                            pos += 1;
                        } else {
                            closed = true;
                            break;
                        }
                    } else {
                        let ch = tail[pos..].chars().next()?;
                        seg.push(ch.to_ascii_lowercase());
                        pos += ch.len_utf8();
                    }
                }
                if !closed || seg.is_empty() {
                    return None;
                }
                normalized.push_str(&seg);
            } else {
                let start = pos;
                while pos < bytes.len() {
                    let b = bytes[pos];
                    if b.is_ascii_whitespace()
                        || matches!(b, b'=' | b';' | b'\'' | b'.' | b'"')
                        || bytes[pos..].starts_with(b"/*")
                        || bytes[pos..].starts_with(b"--")
                    {
                        break;
                    }
                    pos += 1;
                }
                let seg = &tail[start..pos];
                if seg.is_empty() {
                    return None;
                }
                normalized.push_str(&seg.to_ascii_lowercase());
            }
            let saved = pos;
            while pos < bytes.len() && bytes[pos].is_ascii_whitespace() {
                pos += 1;
            }
            if bytes.get(pos) == Some(&b'.') {
                normalized.push('.');
                pos += 1;
            } else {
                let _ = saved;
                break;
            }
        }
        (!normalized.is_empty() && normalized != "all").then_some(normalized)
    }

    /// Whether a tracked `SET` sets the default isolation level
    /// (`default_transaction_isolation` or `SET SESSION CHARACTERISTICS`).
    pub(super) fn tr_sets_default_isolation(sql: &str) -> bool {
        matches!(
            Self::tr_guc_name(sql).as_deref(),
            Some("default_transaction_isolation" | "session characteristics")
        )
    }

    /// Whether the tracked set makes SERIALIZABLE the default isolation
    /// level. PostgreSQL refuses such a session's reads on a hot standby
    /// ("cannot use serializable mode in a hot standby").
    pub(super) fn tr_serializable_default(gucs: &[String]) -> bool {
        gucs.iter().any(|g| {
            Self::tr_sets_default_isolation(g) && Self::contains_word_ci(g, "serializable")
        })
    }

    /// Whether a session is blocked from offloading reads to a standby due to
    /// `SERIALIZABLE` default isolation (either explicit via `SET` or inherited from
    /// backend startup). CockroachDB handles `SERIALIZABLE` reads natively across nodes.
    pub(super) fn standby_blocked_by_serializable(session: &ClientSession, tr: &TrSession) -> bool {
        if session
            .cockroach_backend
            .load(std::sync::atomic::Ordering::Relaxed)
        {
            return false;
        }
        tr.serializable_default
            || (session
                .startup_serializable
                .load(std::sync::atomic::Ordering::Relaxed)
                && !tr.gucs.iter().any(|g| Self::tr_sets_default_isolation(g)))
    }

    /// Snapshot sensitivity including startup `default_transaction_isolation` when
    /// not overridden by a session-level `SET`.
    pub(super) fn tr_session_snapshot_sensitive(
        session: &ClientSession,
        sql: &str,
        gucs: &[String],
    ) -> bool {
        Self::tr_snapshot_sensitive(sql, gucs)
            || (session
                .startup_snapshot_sensitive
                .load(std::sync::atomic::Ordering::Relaxed)
                && !gucs.iter().any(|g| Self::tr_sets_default_isolation(g)))
    }

    /// Whether a `SET` changes the current role or the session
    /// authorization, which PostgreSQL's `RESET ALL` does not reset.
    pub(super) fn tr_is_role_set(sql: &str) -> bool {
        matches!(
            Self::tr_guc_name(sql).as_deref(),
            Some("role" | "session_authorization")
        )
    }

    /// Whether a tracked set changes the role or the session authorization.
    pub(super) fn tr_sets_role(gucs: &[String]) -> bool {
        gucs.iter().any(|g| Self::tr_is_role_set(g))
    }

    /// Apply a `SET` to the committed restore set: deduplicate any prior
    /// statement for the same variable while moving the updated assignment to
    /// the end so chronological ordering (e.g. `SET ROLE` privilege changes)
    /// is preserved, or append it honouring the cap (`PX-S01`).
    pub(super) fn tr_apply_set(tr: &mut TrSession, sql: &str, state: &Arc<ServerState>) {
        let name = Self::tr_guc_name(sql);
        if name.as_deref() == Some("session_authorization") {
            // PostgreSQL's SET SESSION AUTHORIZATION also ends a SET ROLE;
            // a later SET ROLE is then appended after it, in restore order.
            Self::tr_apply_reset(tr, "role");
        }
        if let Some(name) = name.as_deref() {
            if let Some(slot) = tr
                .gucs
                .iter()
                .position(|g| Self::tr_guc_name(g).as_deref() == Some(name))
            {
                tr.gucs.remove(slot);
                tr.gucs.push(sql.to_string());
                return;
            }
        }
        Self::tr_push_guc(tr, sql, state);
    }

    /// Append a deferred `GucOp` inside an open transaction, deduplicating
    /// repeated `GucOp::Set` of the same variable within the active savepoint
    /// frame so `ROLLBACK TO savepoint` truncation indices stay exact while
    /// repeated `SET statement_timeout` calls inside a transaction stay O(1)
    /// in space (`PX-S01`).
    pub(super) fn tr_defer_guc_op(tr: &mut TrSession, op: GucOp) {
        if let GucOp::Set(ref sql) = op {
            if let Some(name) = Self::tr_guc_name(sql) {
                let floor = tr.tx_savepoints.last().map_or(0, |&(_, idx)| idx);
                if let Some(rel) = tr.pending_tx_gucs[floor..].iter().position(|existing| {
                    matches!(existing, GucOp::Set(prev) if Self::tr_guc_name(prev).as_deref() == Some(name.as_str()))
                }) {
                    tr.pending_tx_gucs.remove(floor + rel);
                }
            }
        }
        tr.pending_tx_gucs.push(op);
    }

    /// Apply a `RESET <name>` to the committed restore set. `RESET SESSION
    /// AUTHORIZATION` also ends a `SET ROLE`.
    pub(super) fn tr_apply_reset(tr: &mut TrSession, name: &str) {
        let role_too = name == "session_authorization";
        tr.gucs.retain(|g| {
            let n = Self::tr_guc_name(g);
            n.as_deref() != Some(name) && !(role_too && n.as_deref() == Some("role"))
        });
    }

    /// Whether a statement, after any leading comments, is a `SET`, `RESET`
    /// or `DISCARD`: a prefix test over raw bytes, no UTF-8 validation
    /// (per-`Parse` cost).
    pub(super) fn tr_is_set_like_bytes(sql: &[u8]) -> bool {
        crate::protocol::leads_with_keyword(sql, "SET")
            || crate::protocol::leads_with_keyword(sql, "RESET")
            || crate::protocol::leads_with_keyword(sql, "DISCARD")
            || crate::protocol::leads_with_keyword(sql, "USE")
    }

    /// How a statement an extended-protocol cycle binds (or a simple query
    /// runs) bears on the session's settings (see `ext_set`): for an
    /// ordinary statement, one comment skip, a few prefix compares and one
    /// byte search for `set_config` (per-`Bind` cost).
    pub(super) fn tr_bound(sql: &[u8]) -> Bound {
        let head = crate::protocol::skip_leading_comments_bytes(sql);
        let kw = |k: &str| crate::protocol::leads_with_keyword(head, k);
        if kw("USE") {
            return Bound::Untracked;
        }
        let set_like = kw("SET") || kw("RESET") || kw("DISCARD");
        let tx_like = || {
            [
                "BEGIN",
                "START",
                "COMMIT",
                "END",
                "ROLLBACK",
                "ABORT",
                "SAVEPOINT",
                "RELEASE",
                "PREPARE",
            ]
            .into_iter()
            .any(kw)
        };
        let set_like_or_tx = set_like || tx_like();
        let plain = || {
            if kw("CALL") || kw("DO") {
                Bound::CommitPoint
            } else {
                Bound::Other
            }
        };
        if !set_like_or_tx
            && (memchr::memchr(b'(', sql).is_none()
                || !crate::protocol::contains_ci_bytes(sql, "set_config"))
        {
            // One comment skip, a few prefix compares, and a memchr for `(`.
            return plain();
        }
        // Not UTF-8 (a client_encoding such as LATIN1): read the statement's
        // shape with replacement characters; its text cannot be recorded.
        let text = String::from_utf8_lossy(sql);
        let exact = matches!(text, std::borrow::Cow::Borrowed(_));
        let untrackable = || Bound::Set(String::new());
        // `set_config(name, value, false)` changes a session setting the
        // proxy cannot record.
        let set_config = |q: &str| (!set_like && Self::tr_sets_config(q)).then(untrackable);
        if !set_like_or_tx {
            return set_config(&text).unwrap_or_else(plain);
        }
        if !set_like {
            return match Self::tr_tx_verb(&text) {
                Some(v) => {
                    // Only savepoint statements need their text (the name),
                    // which replacement characters could make collide.
                    let keep =
                        matches!(v, TxVerb::Savepoint | TxVerb::Release | TxVerb::RollbackTo);
                    match (keep, exact) {
                        (false, _) => Bound::Tx(v, String::new()),
                        (true, true) => Bound::Tx(v, text.into_owned()),
                        (true, false) => Bound::Unknown,
                    }
                }
                // `PREPARE p AS ... set_config(..., false)`: EXECUTE p sets it
                // later, whatever becomes of this transaction.
                None if Self::tr_sets_config(&text) => Bound::Untracked,
                None => Bound::Other,
            };
        }
        if Self::tr_reset_all_op(crate::protocol::skip_leading_comments(&text))
            == Some(GucOp::DiscardAll)
        {
            return Bound::DiscardAll(text.into_owned());
        }
        match Self::tr_session_level(&text) {
            Some(true) if exact => Bound::Set(text.into_owned()),
            Some(true) => untrackable(),
            Some(false) => Bound::Other,
            None => Bound::Unknown,
        }
    }

    /// Whether `sql` calls `set_config(name, value, is_local)` with an
    /// `is_local` other than the literal `true`: a session-level change the
    /// proxy cannot record.
    pub(super) fn tr_sets_config(sql: &str) -> bool {
        if sql.contains('\\') {
            // The two backslash readings may see different calls.
            return crate::protocol::contains_ci(sql, "set_config");
        }
        let base = sql.as_ptr() as usize;
        let mut session = false;
        let scanned = crate::replay_sql::words(sql, |w| {
            if w.call && !w.quoted && w.text.eq_ignore_ascii_case("set_config") {
                let end = w.text.as_ptr() as usize - base + w.text.len();
                if !Self::tr_set_config_is_local(&sql[end..]) {
                    session = true;
                    return false;
                }
            }
            true
        });
        session || scanned.is_err()
    }

    /// Whether the argument list at the start of `args`, `(name, value,
    /// is_local)`, has the literal `true` as `is_local`. Anything it cannot
    /// read (dollar quotes, comments, backslashes) counts as session-level.
    fn tr_set_config_is_local(args: &str) -> bool {
        let b = args.as_bytes();
        let Some(open) = b.iter().position(|&c| c == b'(') else {
            return false;
        };
        let (mut depth, mut commas, mut start, mut i) = (0usize, 0usize, open + 1, open + 1);
        while i < b.len() {
            match b[i] {
                quote @ (b'\'' | b'"') => {
                    i += 1;
                    while i < b.len() && !(b[i] == quote && b.get(i + 1) != Some(&quote)) {
                        i += if b[i] == quote { 2 } else { 1 };
                    }
                }
                // A parameter (`$1`) is fine, a dollar quote is not read.
                b'$' if b.get(i + 1).is_some_and(u8::is_ascii_digit) => {}
                b'$' | b'\\' => return false,
                b'-' if b.get(i + 1) == Some(&b'-') => return false,
                b'/' if b.get(i + 1) == Some(&b'*') => return false,
                b'(' => depth += 1,
                b')' if depth > 0 => depth -= 1,
                b')' => {
                    let third = args[start..i].trim();
                    return commas == 2
                        && ["true", "'true'", "'t'"]
                            .iter()
                            .any(|t| third.eq_ignore_ascii_case(t));
                }
                b',' if depth == 0 => {
                    commas += 1;
                    start = i + 1;
                }
                _ => {}
            }
            i += 1;
        }
        false
    }

    /// Whether a SET-like statement changes the session's settings: a `SET`
    /// other than `SET LOCAL` / `SET TRANSACTION` / `SET CONSTRAINTS`, a
    /// `RESET`, or `DISCARD ALL` (other `DISCARD`s change no setting).
    /// `None` when it does not lex.
    pub(super) fn tr_session_level(sql: &str) -> Option<bool> {
        let w = Self::tr_lead_words(sql, 2)?;
        let kw = |i: usize, k: &str| Self::tr_word_is(sql, &w, i, k);
        Some(if kw(0, "RESET") {
            true
        } else if kw(0, "DISCARD") {
            kw(1, "ALL")
        } else {
            kw(0, "SET")
                && !(kw(1, "LOCAL")
                    || kw(1, "TRANSACTION")
                    || kw(1, "CONSTRAINTS")
                    || kw(1, "CLUSTER"))
        })
    }

    /// The transaction-control verb of `sql` (comments aside), if it is a
    /// transaction-control statement of this session's transaction (`COMMIT
    /// PREPARED` and `ROLLBACK PREPARED` are not).
    pub(super) fn tr_tx_verb(sql: &str) -> Option<TxVerb> {
        let Some(w) = Self::tr_lead_words(sql, 6) else {
            // PostgreSQL rejects what does not lex; read nothing into it.
            return Some(TxVerb::Opaque);
        };
        let kw = |i: usize, k: &str| Self::tr_word_is(sql, &w, i, k);
        // `... AND CHAIN` starts the next transaction at once.
        let chained = (1..w.len()).any(|i| kw(i, "CHAIN") && !kw(i - 1, "NO"));
        if kw(0, "BEGIN") || (kw(0, "START") && kw(1, "TRANSACTION")) {
            Some(TxVerb::Begin)
        } else if kw(0, "SAVEPOINT") {
            Some(TxVerb::Savepoint)
        } else if kw(0, "RELEASE") {
            Some(TxVerb::Release)
        } else if kw(0, "COMMIT") || kw(0, "END") {
            (!kw(1, "PREPARED")).then_some(if chained {
                TxVerb::CommitChain
            } else {
                TxVerb::Commit
            })
        } else if kw(0, "ROLLBACK") || kw(0, "ABORT") {
            let to = if kw(1, "WORK") || kw(1, "TRANSACTION") {
                2
            } else {
                1
            };
            Some(if kw(1, "PREPARED") {
                return None;
            } else if kw(to, "TO") {
                TxVerb::RollbackTo
            } else if chained {
                TxVerb::RollbackChain
            } else {
                TxVerb::Rollback
            })
        } else if kw(0, "PREPARE") && kw(1, "TRANSACTION") {
            Some(TxVerb::Prepare)
        } else {
            None
        }
    }

    /// The session-GUC effect of `sql`, which may carry comments: `RESET
    /// ALL` / `DISCARD ALL`; a session `SET` or `RESET` of one variable, kept
    /// without its leading comments. `None` for anything else (`SET LOCAL`,
    /// `SET TRANSACTION`, other `DISCARD`s, several statements).
    pub(super) fn tr_guc_op(sql: &str) -> Option<GucOp> {
        let core = crate::protocol::skip_leading_comments(sql);
        if let Some(op) = Self::tr_reset_all_op(core) {
            Some(op)
        } else if !Self::tr_is_session_set(core) {
            None
        } else if Self::starts_with_word_ci(core, "RESET") {
            Self::tr_guc_name(core).map(GucOp::Reset)
        } else {
            Some(GucOp::Set(core.to_string()))
        }
    }

    /// Whether `sql` (which `stmt_leaves_session_state` marked dirty) leaves
    /// ONLY tracked session-level GUC state (`SET` / `RESET` / `RESET ALL`)
    /// alongside session-neutral statements (`D2`).
    #[cfg(feature = "pool-modes")]
    pub(super) fn is_pure_tracked_guc_query(sql: &str) -> bool {
        let t = sql.trim();
        let core = t.strip_suffix(';').unwrap_or(t).trim_end();
        let is_guc = |s: &str| {
            matches!(
                Self::tr_guc_op(s),
                Some(GucOp::Set(_) | GucOp::Reset(_) | GucOp::ResetAll)
            )
        };
        if !core.contains(';') {
            return is_guc(sql);
        }
        match crate::replay_sql::split_statements(sql) {
            Ok(stmts) => {
                !stmts.is_empty()
                    && stmts
                        .iter()
                        .all(|s| !Self::stmt_leaves_session_state(s) || is_guc(s))
            }
            Err(_) => false,
        }
    }

    /// Synchronize [`ClientSession::guc_snapshot`] with `tr` whenever
    /// `tr.guc_epoch` or tracking validity changes (`D2` & `[batch]`).
    #[inline]
    pub(super) fn sync_session_gucs(
        tr: &TrSession,
        session: &ClientSession,
        last: &mut (u64, bool),
    ) {
        let valid = tr.track_gucs && !tr.gucs_unknown && !tr.guc_cap_hit;
        if *last == (tr.guc_epoch, valid) {
            return;
        }
        *last = (tr.guc_epoch, valid);
        #[cfg(any(feature = "pool-modes", feature = "query-cache"))]
        let guc_digest = if valid {
            super::session::SessionGucSnapshot::digest_of(&tr.gucs)
        } else {
            [0; 32]
        };
        #[cfg(feature = "pool-modes")]
        let has_role = valid && Self::tr_sets_role(&tr.gucs);
        let gucs: Arc<[String]> = if valid && !tr.gucs.is_empty() {
            Arc::from(tr.gucs.as_slice())
        } else {
            Arc::from(&[][..])
        };
        *session.guc_snapshot.lock() = super::session::SessionGucSnapshot {
            #[cfg(any(feature = "pool-modes", feature = "query-cache"))]
            guc_digest,
            gucs,
            #[cfg(feature = "pool-modes")]
            has_role,
            valid,
        };
        // The journal's source identity records these settings.
        session.invalidate_journal_identity();
    }

    /// Track `SET [SESSION | LOCAL] helios.min_lsn = '...'` and `RESET` /
    /// `DISCARD ALL` statements on `session` (`D1` / `PX-S02`).
    pub(super) fn observe_helios_min_lsn_sql(sql: &str, session: &ClientSession) {
        let bytes = sql.as_bytes();
        if bytes.len() < 9 {
            return;
        }
        // Fast O(1) leading-keyword reject for ordinary single-statement SQL
        // (`SELECT`, `INSERT`, `UPDATE`, `DELETE`, `BEGIN`, `COMMIT`, `END`)
        // without scanning the full query body.
        let trimmed = sql.trim_ascii();
        let has_multi =
            memchr::memchr(b';', trimmed.as_bytes()).is_some_and(|pos| pos + 1 < trimmed.len());
        if !has_multi {
            let tb = trimmed.as_bytes();
            if let Some(&b0) = tb.first() {
                if b0 != b'-' && b0 != b'/' {
                    let c0 = b0 | 0x20;
                    if c0 != b's' && c0 != b'r' && c0 != b'd' {
                        return;
                    }
                    if c0 == b's'
                        && (tb.len() < 4
                            || !tb[..3].eq_ignore_ascii_case(b"set")
                            || tb[3].is_ascii_alphanumeric()
                            || tb[3] == b'_')
                    {
                        return;
                    }
                }
            }
        }
        let mentions_relevant = crate::protocol::contains_ci_bytes(bytes, "helios")
            || crate::protocol::contains_ci_bytes(bytes, "reset ")
            || crate::protocol::contains_ci_bytes(bytes, "discard");
        if !mentions_relevant {
            return;
        }
        let apply_one = |stmt: &str| {
            let core = crate::protocol::skip_leading_comments(stmt)
                .trim()
                .trim_end_matches(';')
                .trim_end();
            if core.is_empty() {
                return;
            }
            if matches!(
                Self::tr_reset_all_op(core),
                Some(GucOp::ResetAll | GucOp::DiscardAll)
            ) {
                session.required_min_lsn.store(0, Ordering::Release);
                session.explicit_min_lsn.store(false, Ordering::Release);
                return;
            }
            if Self::starts_with_word_ci(core, "RESET")
                && Self::tr_guc_name(core).as_deref() == Some("helios.min_lsn")
            {
                session.required_min_lsn.store(0, Ordering::Release);
                session.explicit_min_lsn.store(false, Ordering::Release);
                return;
            }
            if !Self::starts_with_word_ci(core, "SET") {
                return;
            }
            let lower = core.to_ascii_lowercase();
            let Some(pos) = lower.find("helios.min_lsn") else {
                return;
            };
            let rest = core[pos + "helios.min_lsn".len()..].trim_start();
            let val_part = if let Some(after_eq) = rest.strip_prefix('=') {
                after_eq.trim()
            } else if crate::protocol::starts_with_ci(rest, "to") {
                rest[2..].trim()
            } else {
                return;
            };
            if val_part.eq_ignore_ascii_case("default") {
                session.required_min_lsn.store(0, Ordering::Release);
                session.explicit_min_lsn.store(false, Ordering::Release);
                return;
            }
            let unquoted = val_part
                .strip_prefix('\'')
                .and_then(|s| s.strip_suffix('\''))
                .unwrap_or(val_part)
                .trim();
            if let Some(lsn) = crate::lsn::parse_lsn(unquoted).filter(|&v| v > 0) {
                session.required_min_lsn.fetch_max(lsn, Ordering::AcqRel);
                session.explicit_min_lsn.store(true, Ordering::Release);
            }
        };
        if !sql.contains(';') {
            apply_one(sql);
        } else if let Ok(stmts) = crate::replay_sql::split_statements(sql) {
            for s in stmts {
                apply_one(s);
            }
        }
    }

    /// Apply one deferred transaction op at COMMIT.
    pub(super) fn tr_apply_guc_op(tr: &mut TrSession, op: GucOp, state: &Arc<ServerState>) {
        tr.guc_epoch += 1;
        match op {
            GucOp::Set(sql) => Self::tr_apply_set(tr, &sql, state),
            GucOp::Reset(name) => Self::tr_apply_reset(tr, &name),
            GucOp::ResetAll => {
                // PostgreSQL's RESET ALL keeps the role and the session
                // authorization (never dropped at the cap, so it is lifted).
                tr.gucs.retain(|g| Self::tr_is_role_set(g));
                tr.guc_cap_hit = false;
            }
            GucOp::DiscardAll => {
                tr.gucs.clear();
                tr.guc_cap_hit = false;
                tr.gucs_unknown = false;
            }
        }
        tr.serializable_default = Self::tr_serializable_default(&tr.gucs);
    }

    /// `SAVEPOINT s` / `RELEASE [SAVEPOINT] s` / `ROLLBACK [WORK |
    /// TRANSACTION] TO [SAVEPOINT] s` bookkeeping for deferred GUC ops, for a
    /// statement that succeeded. Names are read like PostgreSQL reads them:
    /// comments aside, unquoted names fold to lowercase, quoted ones keep
    /// their case. At most `cap` savepoints are tracked; past it the records
    /// start over. A `ROLLBACK TO` a savepoint the proxy has no record of
    /// undid an unknown share of the deferred ops: the transaction's
    /// settings become unknown.
    pub(super) fn tr_note_savepoint(tr: &mut TrSession, sql: &str, cap: usize) {
        let unknown_rollback = |tr: &mut TrSession| {
            if !tr.pending_tx_gucs.is_empty() {
                tr.tx_gucs_unknown = true;
            }
        };
        let Some(w) = Self::tr_lead_words(sql, 6) else {
            unknown_rollback(tr);
            return;
        };
        let kw = |i: usize, k: &str| Self::tr_word_is(sql, &w, i, k);
        let name = |i: usize| {
            w.get(i).map(|&(at, len, quoted)| {
                let t = &sql[at..at + len];
                if quoted {
                    t[1..t.len() - 1].replace("\"\"", "\"")
                } else {
                    t.to_ascii_lowercase()
                }
            })
        };
        // The noise word `SAVEPOINT`, unless it is the name itself.
        let skip_noise = |i: usize| {
            if kw(i, "SAVEPOINT") && w.len() > i + 1 {
                i + 1
            } else {
                i
            }
        };
        if kw(0, "SAVEPOINT") {
            if let Some(n) = name(1) {
                if tr.tx_savepoints.len() >= cap {
                    // A ROLLBACK TO a dropped record finds none.
                    tr.tx_savepoints.clear();
                }
                tr.tx_savepoints.push((n, tr.pending_tx_gucs.len()));
            }
        } else if kw(0, "RELEASE") {
            if let Some(n) = name(skip_noise(1)) {
                // Release destroys the savepoint and every later one; the ops
                // made since stay part of the transaction.
                if let Some(i) = tr.tx_savepoints.iter().rposition(|(s, _)| *s == n) {
                    tr.tx_savepoints.truncate(i);
                }
            }
        } else if kw(0, "ROLLBACK") {
            let to = if kw(1, "WORK") || kw(1, "TRANSACTION") {
                2
            } else {
                1
            };
            if !kw(to, "TO") {
                return;
            }
            let found = name(skip_noise(to + 1))
                .and_then(|n| tr.tx_savepoints.iter().rposition(|(s, _)| *s == n));
            match found {
                // Undo the ops made after the savepoint; the savepoint itself
                // survives, later ones are destroyed.
                Some(i) => {
                    let len = tr.tx_savepoints[i].1;
                    tr.pending_tx_gucs.truncate(len);
                    tr.tx_savepoints.truncate(i + 1);
                }
                None => unknown_rollback(tr),
            }
        }
    }

    /// Deferred settings bookkeeping of a transaction is still open.
    pub(super) fn tr_tx_settings_open(tr: &TrSession) -> bool {
        tr.tx_gucs_unknown || !tr.pending_tx_gucs.is_empty() || !tr.tx_savepoints.is_empty()
    }

    /// The open transaction ended: committed (`Some(true)`), rolled back
    /// (`Some(false)`), or with an outcome the proxy cannot tell (`None`).
    /// Its deferred settings apply only if it committed.
    pub(super) fn tr_settle_tx(
        tr: &mut TrSession,
        committed: Option<bool>,
        session: &Arc<ClientSession>,
        state: &Arc<ServerState>,
    ) {
        let pending = std::mem::take(&mut tr.pending_tx_gucs);
        let tainted = std::mem::take(&mut tr.tx_gucs_unknown);
        tr.tx_savepoints.clear();
        match committed {
            Some(true) => {
                for op in pending {
                    Self::tr_apply_guc_op(tr, op, state);
                }
                if tainted {
                    Self::tr_gucs_unknown(tr, session, state);
                }
            }
            Some(false) => {}
            None => {
                if tainted || !pending.is_empty() {
                    Self::tr_gucs_unknown(tr, session, state);
                }
            }
        }
    }

    /// The session's settings may now differ from the tracked set in ways
    /// the proxy could not follow: keep its reads home and refuse a
    /// failover rather than restore part of its state.
    pub(super) fn tr_gucs_unknown(
        tr: &mut TrSession,
        session: &Arc<ClientSession>,
        state: &Arc<ServerState>,
    ) {
        session.reads_pinned.store(true, Ordering::Relaxed);
        if !tr.gucs_unknown {
            tr.gucs_unknown = true;
            state
                .metrics
                .tr
                .session_set_untracked
                .fetch_add(1, Ordering::Relaxed);
            tracing::warn!(
                target: "helios::tr",
                "in-session TR: the session changed settings in a way the proxy cannot follow; \
                 its reads stay on its home node and a failover will be refused"
            );
        }
    }

    /// What a simple-protocol query did to the session's settings. Its
    /// statements are read in order like an extended-protocol cycle: a
    /// multi-statement query runs in one implicit transaction unless it
    /// controls it (see `ext_set`), which covers pool resets such as
    /// Npgsql's `SET SESSION AUTHORIZATION DEFAULT;RESET ALL;...`. A query
    /// with no `;` but a trailing one is one statement, read with a few
    /// prefix compares. `sql` is the query text, or its bytes when it is not
    /// UTF-8 (a `client_encoding` such as LATIN1): then no `SET` in it can be
    /// recorded.
    pub(super) fn tr_simple_settings(
        tr: &mut TrSession,
        sql: &[u8],
        b: ExtSetBoundary,
        session: &Arc<ClientSession>,
        state: &Arc<ServerState>,
    ) {
        let sql = sql.strip_suffix(&[0]).unwrap_or(sql);
        let core = sql.trim_ascii_end();
        let single = memchr::memchr(b';', core).is_none_or(|i| i + 1 == core.len());
        if single {
            let bound = Self::tr_bound(sql);
            // Fast path: a single idle, non-setting, non-tx statement (e.g.
            // autocommit SELECT/INSERT/UPDATE/DELETE) leaves session settings
            // untouched — skip `ExtSetCycle` allocation/bookkeeping entirely.
            if matches!(bound, Bound::Other)
                && b.before == b'I'
                && b.after == b'I'
                && !tr.simple_cycle.is_open()
            {
                if Self::tr_tx_settings_open(tr) {
                    Self::tr_settle_tx(tr, None, session, state);
                }
                return;
            }
            let mut cycle = std::mem::take(&mut tr.simple_cycle);
            cycle.set_limit(state.limits.tr_max_cycle_statements);
            match bound {
                // PostgreSQL parses the whole query first: one it rejects
                // ran nothing.
                Bound::Unknown if b.failed => {}
                one => {
                    cycle.on_bind(b"", one);
                    cycle.on_execute(b"");
                }
            }
            let outcome = cycle.at_boundary(b);
            tr.simple_cycle = cycle;
            Self::tr_ext_set_outcome(tr, outcome, b.after == b'I', session, state);
            return;
        }
        let mut cycle = std::mem::take(&mut tr.simple_cycle);
        cycle.set_limit(state.limits.tr_max_cycle_statements);
        let mut run = |bound: Bound| {
            cycle.on_bind(b"", bound);
            cycle.on_execute(b"");
        };
        {
            let text = String::from_utf8_lossy(sql);
            let lossy = matches!(text, std::borrow::Cow::Owned(_));
            match crate::replay_sql::split_statements(&text) {
                // Not UTF-8: in multi-byte encodings whose trail bytes can be
                // `;`, a backslash or part of a dollar tag, the lossy text
                // may split where the server does not. Only a query whose
                // every piece is plainly irrelevant is trusted.
                Ok(statements) if lossy => {
                    let relevant = statements
                        .iter()
                        .any(|q| !matches!(Self::tr_bound(q.as_bytes()), Bound::Other));
                    if relevant {
                        run(Bound::Unknown);
                    }
                }
                Ok(statements) => {
                    for statement in statements {
                        run(Self::tr_bound(statement.as_bytes()));
                    }
                }
                Err(crate::replay_sql::Unsplit::Unlexable) if b.failed => {}
                // Which statements ran depends on the session's reading of
                // backslashes (or on a lexer disagreement): anything did.
                Err(_) => run(Bound::Unknown),
            }
        }
        let outcome = cycle.at_boundary(b);
        tr.simple_cycle = cycle;
        Self::tr_ext_set_outcome(tr, outcome, b.after == b'I', session, state);
    }

    /// Apply what an extended-protocol cycle (or a multi-statement query) did
    /// to the session's settings (see `ext_set`). `idle_after_sync`: the
    /// cycle reached a backend and ended in an idle ReadyForQuery. Returns
    /// whether the proxy's record of the session's prepared statements calls
    /// for keeping its reads home.
    pub(super) fn tr_ext_set_outcome(
        tr: &mut TrSession,
        outcome: ExtSetOutcome,
        idle_after_sync: bool,
        session: &Arc<ClientSession>,
        state: &Arc<ServerState>,
    ) -> bool {
        for op in outcome.ops {
            match op {
                SettingsOp::Apply(sql) => {
                    Self::observe_helios_min_lsn_sql(&sql, session);
                    match Self::tr_guc_op(&sql) {
                        Some(op) => Self::tr_apply_guc_op(tr, op, state),
                        // A session-level SET the proxy cannot record.
                        None => Self::tr_gucs_unknown(tr, session, state),
                    }
                }
                SettingsOp::Defer(sql) => match Self::tr_guc_op(&sql) {
                    Some(op) => Self::tr_defer_guc_op(tr, op),
                    None => tr.tx_gucs_unknown = true,
                },
                SettingsOp::Savepoint(sql) => Self::tr_note_savepoint(
                    tr,
                    crate::protocol::skip_leading_comments(&sql),
                    state.limits.tr_max_tracked_savepoints,
                ),
                SettingsOp::End(committed) => Self::tr_settle_tx(tr, committed, session, state),
                SettingsOp::Taint {
                    settings,
                    savepoints,
                } => {
                    // Unseen savepoint statements may have undone deferred
                    // ops (ROLLBACK TO) and leave later ones unmatched.
                    if settings || (savepoints && !tr.pending_tx_gucs.is_empty()) {
                        tr.tx_gucs_unknown = true;
                    }
                    if savepoints {
                        tr.tx_savepoints.clear();
                    }
                }
                SettingsOp::Unknown => {
                    tr.pending_tx_gucs.clear();
                    tr.tx_savepoints.clear();
                    tr.tx_gucs_unknown = false;
                    Self::tr_gucs_unknown(tr, session, state);
                }
            }
        }
        if idle_after_sync && Self::tr_tx_settings_open(tr) {
            // The transaction ended where the cycle did not show it end.
            Self::tr_settle_tx(tr, None, session, state);
        }
        outcome.pin
    }

    /// Before re-homing: an incomplete restore set is not something to hand
    /// the client silently. Refuse the failover instead (surfaces as `08006`
    /// "session state could not be restored").
    pub(super) fn tr_restore_preflight(tr: &TrSession, replays_transaction: bool) -> Result<()> {
        // Tracked settings — plus, when configured and proven safe, schema-only
        // temporary tables and read-only non-volatile WITH HOLD cursors — are
        // restored here; everything else must not be left behind.
        let mut bound = tr.bound.blocking(replays_transaction, true);
        if (bound & super::session_bound::TEMP_OBJECTS) != 0
            && tr.restore_temp_tables
            && !tr.temp_has_data
            && !tr.temp_unrestorable
            && tr.temp_seen_restorable
        {
            bound &= !super::session_bound::TEMP_OBJECTS;
        }
        if (bound & super::session_bound::HELD_CURSOR) != 0
            && tr.restore_cursors
            && !tr.cursor_unrestorable
            && tr.cursor_seen_restorable
        {
            bound &= !super::session_bound::HELD_CURSOR;
        }
        if bound != 0 {
            return Err(ProxyError::Protocol(format!(
                "the session held {} on the failed backend, which a replacement backend \
                 cannot be given; reconnect and recreate them (DISCARD ALL clears what \
                 the proxy counts)",
                super::session_bound::describe(bound)
            )));
        }
        if tr.gucs_unknown {
            return Err(ProxyError::Protocol(
                "the session changed settings in a way the proxy cannot follow (see \
                 tr_session_set_untracked_total); the session state cannot be restored \
                 on a replacement backend"
                    .to_string(),
            ));
        }
        if tr.guc_cap_hit {
            return Err(ProxyError::Protocol(
                "session SET tracking exceeded [limits] tr_max_session_set_statements; \
                 the session state cannot be restored on a replacement backend"
                    .to_string(),
            ));
        }
        Ok(())
    }

    /// Volatile-function recognizer available regardless of cache features.
    pub(super) fn tr_volatile_scan(state: &ServerState) -> &crate::sql_text::VolatileScan {
        #[cfg(any(feature = "query-cache", feature = "edge-proxy"))]
        {
            &state.volatile_scan
        }
        #[cfg(not(any(feature = "query-cache", feature = "edge-proxy")))]
        {
            let _ = state;
            crate::sql_text::VolatileScan::builtin()
        }
    }

    /// Generate backend DDL / cursor statements to restore session-bound
    /// schema-only temp tables and held cursors before optional transaction
    /// replay (`PX-S01`).
    pub(super) fn tr_session_object_restore_statements(
        tr: &TrSession,
        replays_transaction: bool,
    ) -> Result<Vec<String>> {
        let mut out = Vec::new();
        if tr.restore_temp_tables && !tr.temp_has_data && !tr.temp_unrestorable {
            for (_, ddl, pending) in &tr.temp_tables {
                if !(*pending && replays_transaction) {
                    out.push(ddl.clone());
                }
            }
        }
        if tr.restore_cursors && !tr.cursor_unrestorable {
            for (cursor, pending) in &tr.held_cursors {
                if !(*pending && replays_transaction) {
                    out.extend(crate::cursor_restore::restore_statements(
                        cursor,
                        replays_transaction && *pending,
                    )?);
                }
            }
        }
        Ok(out)
    }

    /// Update tracked schema-only temp tables and `WITH HOLD` cursors after a
    /// delivered client query/batch (`PX-S01`).
    pub(super) fn tr_note_session_objects(
        tr: &mut TrSession,
        sql: &str,
        volatile: &crate::sql_text::VolatileScan,
        status_before: u8,
        status_after: u8,
        failed: bool,
    ) {
        if !tr.restore_temp_tables && !tr.restore_cursors {
            return;
        }
        let in_tx = status_before != b'I' || status_after != b'I';
        if failed {
            if crate::protocol::contains_ci(sql, "temp")
                || Self::sql_targets_any_temp(sql, &tr.temp_tables)
            {
                tr.temp_unrestorable = true;
            }
            if crate::protocol::contains_ci(sql, "hold")
                || crate::protocol::contains_ci(sql, "fetch")
                || crate::protocol::contains_ci(sql, "move")
                || crate::protocol::contains_ci(sql, "close")
            {
                tr.cursor_unrestorable = true;
            }
            if status_before != b'I' && status_after == b'I' {
                tr.temp_tables.retain(|(_, _, p)| !*p);
                tr.held_cursors.retain(|(_, p)| !*p);
            }
            return;
        }

        let statements = match crate::replay_sql::split_statements(sql) {
            Ok(v) => v,
            Err(_) => {
                if !tr.temp_tables.is_empty() || crate::protocol::contains_ci(sql, "temp") {
                    tr.temp_unrestorable = true;
                }
                if !tr.held_cursors.is_empty() || crate::protocol::contains_ci(sql, "hold") {
                    tr.cursor_unrestorable = true;
                }
                return;
            }
        };

        for stmt in statements {
            let trimmed = stmt.trim().trim_end_matches(';').trim();
            if trimmed.is_empty() {
                continue;
            }
            Self::tr_note_one_session_stmt(tr, trimmed, volatile, in_tx);
        }

        if status_after == b'I' {
            for (_, _, pending) in &mut tr.temp_tables {
                *pending = false;
            }
            for (_, pending) in &mut tr.held_cursors {
                *pending = false;
            }
        }
    }

    fn tr_note_one_session_stmt(
        tr: &mut TrSession,
        stmt: &str,
        volatile: &crate::sql_text::VolatileScan,
        in_tx: bool,
    ) {
        let base = stmt.as_ptr() as usize;
        let mut toks: Vec<SessionObjTok> = Vec::new();
        let _ = crate::replay_sql::words(stmt, |w| {
            let unquoted = if w.quoted {
                w.text
                    .strip_prefix('"')
                    .and_then(|s| s.strip_suffix('"'))
                    .unwrap_or(w.text)
                    .replace("\"\"", "\"")
            } else {
                w.text.to_ascii_lowercase()
            };
            let start = w.text.as_ptr() as usize - base;
            toks.push(SessionObjTok {
                ident: unquoted,
                quoted: w.quoted,
                start,
                end: start + w.text.len(),
            });
            toks.len() < 256
        });
        if toks.is_empty() {
            return;
        }
        let is_kw = |idx: usize, kw: &str| toks.get(idx).is_some_and(|t| t.eq_ci(kw));

        if is_kw(0, "DISCARD") {
            if is_kw(1, "ALL") && !in_tx {
                tr.temp_tables.clear();
                tr.temp_seen_restorable = false;
                tr.temp_has_data = false;
                tr.temp_unrestorable = false;
                tr.held_cursors.clear();
                tr.cursor_seen_restorable = false;
                tr.cursor_unrestorable = false;
            } else if (is_kw(1, "TEMP") || is_kw(1, "TEMPORARY")) && !in_tx {
                tr.temp_tables.clear();
                tr.temp_seen_restorable = false;
                tr.temp_has_data = false;
                tr.temp_unrestorable = false;
            }
            return;
        }
        if (is_kw(0, "ROLLBACK") && !is_kw(1, "TO")) || is_kw(0, "ABORT") {
            tr.temp_tables.retain(|(_, _, p)| !*p);
            tr.held_cursors.retain(|(_, p)| !*p);
            return;
        }

        if tr.restore_temp_tables {
            if is_kw(0, "CREATE") {
                if let Some((is_temp, is_table, name, after_name_off)) =
                    Self::parse_create_temp_header(&toks)
                {
                    if is_temp {
                        if !is_table
                            || Self::has_top_level_populate_or_commit(&stmt[after_name_off..])
                        {
                            tr.temp_has_data = true;
                            tr.temp_unrestorable = true;
                        } else {
                            if let Some(slot) =
                                tr.temp_tables.iter_mut().find(|(n, _, _)| n == &name)
                            {
                                slot.1 = stmt.to_string();
                                slot.2 = in_tx;
                            } else {
                                tr.temp_tables.push((name, stmt.to_string(), in_tx));
                            }
                            tr.temp_seen_restorable = true;
                        }
                        return;
                    }
                }
            }
            if is_kw(0, "DROP") && is_kw(1, "TABLE") && !in_tx {
                let mut i = 2;
                if is_kw(i, "IF") && is_kw(i + 1, "EXISTS") {
                    i += 2;
                }
                if is_kw(i, "pg_temp") && i + 1 < toks.len() {
                    i += 1;
                }
                if let Some(tok) = toks.get(i) {
                    tr.temp_tables.retain(|(n, _, _)| n != &tok.ident);
                } else if !tr.temp_tables.is_empty() {
                    tr.temp_unrestorable = true;
                }
                return;
            }
            if crate::server::session_bound::selects_into_temporary(stmt) {
                tr.temp_has_data = true;
                return;
            }
            if Self::sql_targets_any_temp(stmt, &tr.temp_tables) {
                tr.temp_has_data = true;
                return;
            }
        }

        if tr.restore_cursors {
            if is_kw(0, "CLOSE") && !in_tx {
                if is_kw(1, "ALL") {
                    tr.held_cursors.clear();
                    tr.cursor_seen_restorable = false;
                    tr.cursor_unrestorable = false;
                } else if let Some(name) = toks.get(1) {
                    tr.held_cursors
                        .retain(|(c, _)| !c.name.eq_ignore_ascii_case(&name.ident));
                }
                return;
            }
            if is_kw(0, "DECLARE") {
                Self::note_declare_cursor(tr, stmt, &toks, volatile, in_tx);
                return;
            }
            if is_kw(0, "FETCH") || is_kw(0, "MOVE") {
                Self::note_fetch_or_move(tr, stmt, &toks, is_kw(0, "MOVE"));
            }
        }
    }

    fn parse_create_temp_header(toks: &[SessionObjTok]) -> Option<(bool, bool, String, usize)> {
        let mut i = 1;
        if toks.get(i).is_some_and(|t| t.eq_ci("OR"))
            && toks.get(i + 1).is_some_and(|t| t.eq_ci("REPLACE"))
        {
            i += 2;
        }
        if toks
            .get(i)
            .is_some_and(|t| t.eq_ci("LOCAL") || t.eq_ci("GLOBAL"))
        {
            i += 1;
        }
        let explicit_temp = toks
            .get(i)
            .is_some_and(|t| t.eq_ci("TEMP") || t.eq_ci("TEMPORARY"));
        if explicit_temp {
            i += 1;
        }
        let is_table = toks.get(i).is_some_and(|t| t.eq_ci("TABLE"));
        if !is_table {
            return if explicit_temp {
                Some((
                    true,
                    false,
                    String::new(),
                    toks.get(i).map_or(0, |t| t.start),
                ))
            } else {
                None
            };
        }
        i += 1;
        if toks.get(i).is_some_and(|t| t.eq_ci("IF"))
            && toks.get(i + 1).is_some_and(|t| t.eq_ci("NOT"))
            && toks.get(i + 2).is_some_and(|t| t.eq_ci("EXISTS"))
        {
            i += 3;
        }
        let schema_temp = toks.get(i).is_some_and(|t| {
            let s = t.ident.as_str();
            s == "pg_temp"
                || (s.starts_with("pg_temp_") && s[8..].bytes().all(|b| b.is_ascii_digit()))
        }) && toks.get(i + 1).is_some();
        if schema_temp {
            i += 1;
        }
        if !explicit_temp && !schema_temp {
            return None;
        }
        let name_tok = toks.get(i)?;
        Some((true, true, name_tok.ident.clone(), name_tok.end))
    }

    /// Whether the rest of a `CREATE TEMP TABLE name` fills the table, says
    /// what a commit does to it, or has no column list: such a table is not
    /// restored. A `--` comment ends at the first `\n` or `\r`.
    fn has_top_level_populate_or_commit(tail: &str) -> bool {
        let mut depth = 0usize;
        let bytes = tail.as_bytes();
        let mut i = 0;
        let mut saw_col_list = false;
        while i < bytes.len() {
            match bytes[i] {
                b'\'' => {
                    i += 1;
                    while i < bytes.len() {
                        if bytes[i] == b'\'' {
                            i += 1;
                            if i < bytes.len() && bytes[i] == b'\'' {
                                i += 1;
                                continue;
                            }
                            break;
                        }
                        i += 1;
                    }
                }
                b'"' => {
                    i += 1;
                    while i < bytes.len() {
                        if bytes[i] == b'"' {
                            i += 1;
                            if i < bytes.len() && bytes[i] == b'"' {
                                i += 1;
                                continue;
                            }
                            break;
                        }
                        i += 1;
                    }
                }
                b'-' if bytes.get(i + 1) == Some(&b'-') => {
                    while i < bytes.len() && !matches!(bytes[i], b'\n' | b'\r') {
                        i += 1;
                    }
                }
                b'/' if bytes.get(i + 1) == Some(&b'*') => {
                    i += 2;
                    while i + 1 < bytes.len() && !(bytes[i] == b'*' && bytes[i + 1] == b'/') {
                        i += 1;
                    }
                    i += 2;
                }
                b'(' => {
                    depth += 1;
                    saw_col_list = true;
                    i += 1;
                }
                b')' => {
                    depth = depth.saturating_sub(1);
                    i += 1;
                }
                b if depth == 0 && crate::replay_sql::ident_start(b) => {
                    let start = i;
                    i += 1;
                    while i < bytes.len() && crate::replay_sql::ident_cont(bytes[i]) {
                        i += 1;
                    }
                    let word = &tail[start..i];
                    if word.eq_ignore_ascii_case("AS")
                        || word.eq_ignore_ascii_case("SELECT")
                        || word.eq_ignore_ascii_case("VALUES")
                        || word.eq_ignore_ascii_case("EXECUTE")
                        || word.eq_ignore_ascii_case("ON")
                    {
                        return true;
                    }
                }
                _ => i += 1,
            }
        }
        !saw_col_list
    }

    fn sql_targets_any_temp(sql: &str, temp_tables: &[(String, String, bool)]) -> bool {
        if temp_tables.is_empty() {
            return false;
        }
        let mut first_kw: Option<String> = None;
        let mut expect_target = false;
        let mut saw_with_dml = false;
        let mut copy_from = false;
        let mut hit = false;
        let mut prev_pg_temp = false;
        let _ = crate::replay_sql::words(sql, |w| {
            let ident = if w.quoted {
                w.text
                    .strip_prefix('"')
                    .and_then(|s| s.strip_suffix('"'))
                    .unwrap_or(w.text)
                    .replace("\"\"", "\"")
            } else {
                w.text.to_ascii_lowercase()
            };
            if first_kw.is_none() {
                first_kw = Some(ident.clone());
                if !w.quoted && matches!(ident.as_str(), "update" | "copy" | "truncate") {
                    expect_target = true;
                }
                return true;
            }
            if !w.quoted {
                if matches!(ident.as_str(), "insert" | "update" | "delete" | "merge")
                    && first_kw.as_deref() == Some("with")
                {
                    saw_with_dml = true;
                }
                if expect_target {
                    if matches!(ident.as_str(), "only" | "table" | "into" | "from") {
                        return true;
                    }
                } else if matches!(
                    (first_kw.as_deref(), ident.as_str()),
                    (Some("insert"), "into") | (Some("delete"), "from") | (Some("merge"), "into")
                ) {
                    expect_target = true;
                    return true;
                }
                if first_kw.as_deref() == Some("copy") && ident == "from" {
                    copy_from = true;
                }
                if ident == "pg_temp"
                    || (ident.starts_with("pg_temp_")
                        && ident[8..].bytes().all(|b| b.is_ascii_digit()))
                {
                    prev_pg_temp = true;
                    return true;
                }
            }
            let is_temp = temp_tables.iter().any(|(n, _, _)| n == &ident);
            if expect_target {
                if is_temp {
                    hit = true;
                    if first_kw.as_deref() != Some("copy") {
                        return false;
                    }
                }
                prev_pg_temp = false;
                if !matches!(first_kw.as_deref(), Some("copy" | "truncate")) {
                    expect_target = false;
                }
                return true;
            }
            if saw_with_dml && is_temp {
                hit = true;
                return false;
            }
            prev_pg_temp = false;
            let _ = prev_pg_temp;
            true
        });
        if first_kw.as_deref() == Some("copy") {
            return hit && copy_from;
        }
        hit
    }

    fn note_declare_cursor(
        tr: &mut TrSession,
        stmt: &str,
        toks: &[SessionObjTok],
        volatile: &crate::sql_text::VolatileScan,
        in_tx: bool,
    ) {
        let Some(name_tok) = toks.get(1) else {
            return;
        };
        let mut cursor_idx = None;
        let mut for_idx = None;
        let mut has_with_hold = false;
        let mut has_without_hold = false;
        let mut scrollable = false;
        for i in 2..toks.len() {
            if toks[i].eq_ci("CURSOR") && cursor_idx.is_none() {
                cursor_idx = Some(i);
            }
            if cursor_idx.is_none() && toks[i].eq_ci("SCROLL") {
                let is_no_scroll = i > 0 && toks[i - 1].eq_ci("NO");
                if !is_no_scroll {
                    scrollable = true;
                }
            }
            if let Some(ci) = cursor_idx {
                if i > ci && toks[i].eq_ci("HOLD") {
                    if toks[i - 1].eq_ci("WITHOUT") {
                        has_without_hold = true;
                    } else if toks[i - 1].eq_ci("WITH") {
                        has_with_hold = true;
                    }
                }
                if toks[i].eq_ci("FOR") {
                    for_idx = Some(i);
                    break;
                }
            }
        }
        if !has_with_hold || has_without_hold {
            return;
        }
        let Some(fi) = for_idx else {
            tr.cursor_unrestorable = true;
            return;
        };
        let query = stmt[toks[fi].end..].trim();
        let existing = tr
            .held_cursors
            .iter()
            .position(|(c, _)| c.name.eq_ignore_ascii_case(&name_tok.ident));
        let at_cap = existing.is_none() && tr.held_cursors.len() >= tr.max_cursors_per_session;
        if query.is_empty()
            || query.contains('$')
            || at_cap
            || volatile.refuses(query)
            || !crate::switchover_buffer::is_pure_readonly_single_statement(query)
        {
            tr.cursor_unrestorable = true;
            return;
        }
        let st = crate::cursor_restore::CursorState {
            name: name_tok.ident.clone(),
            session_id: uuid::Uuid::nil(),
            query: query.to_string(),
            parameters: Vec::new(),
            total_rows: None,
            position: 0,
            scrollable,
            with_hold: true,
            direction: if scrollable {
                crate::cursor_restore::CursorDirection::Both
            } else {
                crate::cursor_restore::CursorDirection::Forward
            },
            fetch_size: 1,
            created_at: chrono::Utc::now(),
            last_fetch: None,
            closed: false,
        };
        match existing {
            Some(idx) => tr.held_cursors[idx] = (st, in_tx),
            None => tr.held_cursors.push((st, in_tx)),
        }
        tr.cursor_seen_restorable = true;
    }

    fn note_fetch_or_move(tr: &mut TrSession, stmt: &str, toks: &[SessionObjTok], is_move: bool) {
        if tr.held_cursors.is_empty() {
            return;
        }
        let is_from_in = |i: usize| {
            toks.get(i)
                .is_some_and(|t| t.eq_ci("FROM") || t.eq_ci("IN"))
        };
        let gap_trimmed = |left_idx: usize, right_idx: usize| -> Option<&str> {
            let l = toks.get(left_idx)?;
            let r = toks.get(right_idx)?;
            stmt.get(l.end..r.start).map(str::trim)
        };
        let mut absolute = false;
        let delta: u64;
        let name_idx: usize;

        if toks.get(1).is_some_and(|t| t.eq_ci("NEXT")) {
            if !gap_trimmed(0, 1).is_some_and(str::is_empty) {
                tr.cursor_unrestorable = true;
                return;
            }
            delta = 1;
            name_idx = if is_from_in(2) { 3 } else { 2 };
        } else if toks.get(1).is_some_and(|t| t.eq_ci("FORWARD")) {
            let Some(gap) = gap_trimmed(1, 2) else {
                tr.cursor_unrestorable = true;
                return;
            };
            delta = if gap.is_empty() {
                1
            } else if let Ok(n) = gap.parse::<u64>() {
                n
            } else {
                tr.cursor_unrestorable = true;
                return;
            };
            name_idx = if is_from_in(2) { 3 } else { 2 };
        } else if is_move && toks.get(1).is_some_and(|t| t.eq_ci("ABSOLUTE")) {
            let Some(gap) = gap_trimmed(1, 2) else {
                tr.cursor_unrestorable = true;
                return;
            };
            let Ok(n) = gap.parse::<u64>() else {
                tr.cursor_unrestorable = true;
                return;
            };
            absolute = true;
            delta = n;
            name_idx = if is_from_in(2) { 3 } else { 2 };
        } else {
            // `FETCH [n] [FROM|IN] name`
            let Some(gap) = gap_trimmed(0, 1) else {
                tr.cursor_unrestorable = true;
                return;
            };
            delta = if gap.is_empty() {
                1
            } else if let Ok(n) = gap.parse::<u64>() {
                n
            } else {
                tr.cursor_unrestorable = true;
                return;
            };
            name_idx = if is_from_in(1) { 2 } else { 1 };
        }

        let Some(name_tok) = toks.get(name_idx) else {
            tr.cursor_unrestorable = true;
            return;
        };
        if toks.len() > name_idx + 1 {
            tr.cursor_unrestorable = true;
            return;
        }
        let Some((cursor, _)) = tr
            .held_cursors
            .iter_mut()
            .find(|(c, _)| c.name.eq_ignore_ascii_case(&name_tok.ident))
        else {
            tr.cursor_unrestorable = true;
            return;
        };
        if absolute {
            cursor.position = delta;
        } else {
            cursor.position = cursor.position.saturating_add(delta);
        }
    }

    /// Append one tracked session `SET`, honouring the cap. The role and the
    /// session authorization are one slot each and always fit: `RESET ALL`
    /// keeps them, so it could not lift the cap if one had been dropped.
    pub(super) fn tr_push_guc(tr: &mut TrSession, sql: &str, state: &Arc<ServerState>) {
        let role = Self::tr_is_role_set(sql);
        if tr.guc_cap_hit && !role {
            return;
        }
        if tr.gucs.len() >= state.limits.tr_max_session_set_statements && !role {
            tr.guc_cap_hit = true;
            state
                .metrics
                .tr
                .session_set_cap_exceeded
                .fetch_add(1, Ordering::Relaxed);
            tracing::warn!(
                limit = state.limits.tr_max_session_set_statements,
                "in-session TR: session SET tracking cap reached; failover restore will be incomplete"
            );
            return;
        }
        tr.gucs.push(sql.to_string());
    }

    /// Per-response in-session TR bookkeeping, run after every fully relayed
    /// simple-query or extended-protocol response. `sql` is the client's
    /// statement text (extended: the batch's resolved SQL); `entry` builds
    /// the replay record and is only invoked while inside an explicit
    /// transaction in `select`/`transaction` mode. `extended_kind` supplies
    /// the whole cycle's safety classification; None denotes simple protocol
    /// and enables GUC tracking here (the client loop tracks extended-protocol
    /// SETs and transaction ends itself, see `ext_set`).
    ///
    /// Hot-path cost outside a transaction for a one-statement simple query
    /// that is not a `SET` or transaction control: a few prefix compares and
    /// one byte search, no allocation, no lock. A multi-statement query is
    /// lexed once (see `tr_simple_settings`).
    pub(super) async fn tr_after_response(
        tr: &mut TrSession,
        sql: Option<&str>,
        extended_kind: Option<StmtKind>,
        entry: impl FnOnce() -> StatementLog,
        entry_bytes: usize,
        session: &Arc<ClientSession>,
        state: &Arc<ServerState>,
    ) {
        if !tr.record_tx && !tr.track_gucs {
            return;
        }
        // A COPY that yielded for client data has no ReadyForQuery yet; the
        // cycle is finished (and the status refreshed) by the CopyDone drain.
        if session
            .copy_in_progress
            .load(std::sync::atomic::Ordering::Relaxed)
        {
            if tr.track_gucs && extended_kind.is_none() && !std::mem::take(&mut tr.skip_settings) {
                // A simple query that yielded for COPY: its statements are
                // read once the COPY drains to ReadyForQuery.
                // (Text that is not UTF-8 is stashed by `tr_after_simple`.)
                tr.copy_query = sql.map(|q| bytes::Bytes::copy_from_slice(q.as_bytes()));
            }
            if tr.record_tx {
                let mut ts = session.tx_state.write().await;
                if tr.prev_status != b'I' || ts.in_transaction {
                    // A COPY inside the transaction: its data is not recorded.
                    ts.non_replayable = true;
                    ts.statements = Vec::new();
                    ts.replay_bytes = 0;
                    session.tenant_replay_release();
                }
            }
            return;
        }
        let status = session
            .last_rfq_status
            .load(std::sync::atomic::Ordering::Relaxed);
        let had_error = session
            .last_response_error
            .load(std::sync::atomic::Ordering::Relaxed);
        let prev_status = tr.prev_status;
        tr.prev_status = status;
        let now_in_tx = status != b'I';
        let was_in_tx = prev_status != b'I';
        let query = sql;
        let sql = sql.unwrap_or("");
        // Classify lazily: only needed inside a transaction or for a SET.
        let simple = extended_kind.is_none();
        let mut kind_cache = extended_kind;
        let kind = |kind_cache: &mut Option<StmtKind>| -> StmtKind {
            *kind_cache.get_or_insert_with(|| Self::tr_classify(sql, &state.tr_read_policy))
        };

        // --- session GUC tracking (simple protocol; the client loop tracks
        // extended-protocol cycles itself) ---
        if tr.track_gucs && simple && !std::mem::take(&mut tr.skip_settings) {
            let (completed, errored) = Self::tally(session);
            let b = ExtSetBoundary {
                sync: true,
                forwarded: true,
                before: prev_status,
                after: status,
                failed: had_error || errored,
                copying: false,
                completed,
                simple: true,
            };
            // (Text that is not UTF-8 is read by `tr_after_simple`.)
            if let Some(q) = query {
                Self::tr_simple_settings(tr, q.as_bytes(), b, session, state);
            }
        }

        // --- explicit-transaction statement recording ---
        if !now_in_tx {
            session.tr_replay_tainted.store(false, Ordering::Relaxed);
        }
        if (!now_in_tx || !was_in_tx) && !tr.tx_portals.is_empty() {
            // Portals die with the transaction that bound them (TR-08).
            tr.tx_portals.clear();
        }
        if !tr.record_tx || (!now_in_tx && !was_in_tx) {
            return;
        }
        let mut ts = session.tx_state.write().await;
        // Every exit leaves the tenant charge equal to the chargeable
        // `replay_bytes` (ac858d61400b): the settle below covers each reset
        // and the growth.
        'record: {
            if !now_in_tx {
                // Transaction over (COMMIT/ROLLBACK/implicit): release the record.
                *ts = TransactionState::default();
                break 'record;
            }
            if !was_in_tx {
                // Idle -> InTx: this statement opened the transaction.
                *ts = TransactionState::default();
                ts.in_transaction = true;
                ts.tx_id = Some(Uuid::new_v4());
                ts.read_only = true;
            }
            let k = kind(&mut kind_cache);
            if !matches!(k, StmtKind::Read | StmtKind::Control) {
                ts.has_writes = true;
                ts.read_only = false;
            }
            let tainted = session
                .tr_replay_tainted
                .swap(false, std::sync::atomic::Ordering::Relaxed);
            if status == b'E' || tainted || k == StmtKind::Commit {
                // A failed transaction can only be rolled back; a transformed
                // statement's recorded text is not what executed.
                ts.non_replayable = true;
            }
            if ts.non_replayable {
                if !ts.statements.is_empty() {
                    ts.statements = Vec::new();
                    ts.replay_bytes = 0;
                }
                break 'record;
            }
            let over_session = ts.statements.len() >= state.limits.tr_max_replay_statements
                || ts.replay_bytes.saturating_add(entry_bytes) > state.limits.tr_max_replay_bytes;
            // ac858d61400b: the tenant's replay-byte budget, shared by all its
            // sessions, is reserved before the statement is retained (one CAS).
            if over_session
                || !session.tenant_replay_reserve(&ts, ts.replay_bytes.saturating_add(entry_bytes))
            {
                ts.non_replayable = true;
                ts.replay_cap_exceeded = true;
                ts.statements = Vec::new();
                ts.replay_bytes = 0;
                if over_session {
                    state
                        .metrics
                        .tr
                        .replay_cap_exceeded
                        .fetch_add(1, Ordering::Relaxed);
                    tracing::debug!(
                        target: "helios::tr",
                        "transaction exceeded [limits] tr_max_replay_statements/bytes; marked non-replayable"
                    );
                } else {
                    tracing::debug!(
                        target: "helios::tr",
                        "transaction exceeded its tenant's [multi_tenancy] replay-byte budget; marked non-replayable"
                    );
                }
                break 'record;
            }
            // TR-06: a statement executed inside the transaction must carry a
            // verifiable observation, or the transaction cannot be replayed.
            // For the request that opened it this is what followed its BEGIN.
            let mut logged = entry();
            if session
                .last_response_unverifiable
                .swap(false, std::sync::atomic::Ordering::Relaxed)
            {
                ts.non_replayable = true;
                ts.statements = Vec::new();
                ts.replay_bytes = 0;
                tracing::debug!(
                    target: "helios::tr",
                    "response not observed whole (over [limits] tr_max_observation_bytes, or its BEGIN was not seen); transaction marked non-replayable"
                );
                break 'record;
            }
            let d = session
                .last_response_digest
                .swap(0, std::sync::atomic::Ordering::Relaxed);
            logged.result_checksum = (d != 0).then_some(d);
            if !sql.is_empty() && Self::tr_session_snapshot_sensitive(session, sql, &tr.gucs) {
                ts.non_replayable = true;
                ts.statements = Vec::new();
                ts.replay_bytes = 0;
                break 'record;
            }
            ts.statements.push(logged);
            ts.replay_bytes += entry_bytes;
        }
        session.tenant_replay_settle(&ts);
    }

    /// A statement or batch the proxy refused before any backend (rate limit,
    /// open circuit, route-plugin Block) ran nothing: it is not recorded and
    /// does not change the transaction's replay record or its session
    /// settings (d7350c9b1c93). Only an open extended prefix is settled here:
    /// its statements did run, so the transaction can no longer be replayed.
    pub(super) fn tr_discard_refused(tr: &mut TrSession, session: &Arc<ClientSession>) {
        let open = tr.ext_cycle.take().is_some();
        if std::mem::take(&mut tr.ext_cycle_dropped) || open {
            session.tr_replay_tainted.store(true, Ordering::Relaxed);
        }
    }

    /// Bookkeeping after a simple-query response.
    #[cfg(test)]
    pub(super) async fn tr_after_simple(
        tr: &mut TrSession,
        msg: &Message,
        session: &Arc<ClientSession>,
        state: &Arc<ServerState>,
    ) {
        let sql = Self::simple_request_sql(msg);
        Self::tr_after_simple_with_sql(tr, msg, sql, session, state).await;
    }

    /// Bookkeeping after a simple-query response, reusing a caller-validated
    /// SQL slice so the hot path does not re-scan and re-validate UTF-8.
    pub(super) async fn tr_after_simple_with_sql(
        tr: &mut TrSession,
        msg: &Message,
        sql: Option<&str>,
        session: &Arc<ClientSession>,
        state: &Arc<ServerState>,
    ) {
        let incomplete_cycle = tr.ext_cycle.take().is_some();
        if std::mem::take(&mut tr.ext_cycle_dropped) || incomplete_cycle {
            // A simple Query can follow a Flush without Sync. The current
            // entry cannot represent that earlier extended prefix, so never
            // replay a transaction from this incomplete history.
            session.tr_replay_tainted.store(true, Ordering::Relaxed);
        }
        if sql.is_none() {
            // Text that is not UTF-8 cannot be recorded, so a transaction it
            // is part of cannot be run again.
            session.tr_replay_tainted.store(true, Ordering::Relaxed);
        }
        // Not UTF-8 (a client_encoding such as LATIN1): `tr_after_response`
        // cannot read its settings; they are read below from the raw bytes.
        // A FunctionCall's payload is not SQL at all.
        let raw = sql.is_none()
            && msg.msg_type == MessageType::Query
            && tr.track_gucs
            && !tr.skip_settings;
        let before = tr.prev_status;
        if !tr.acked.is_empty() && sql.is_none_or(Self::tr_touches_statements) {
            // PREPARE / DEALLOCATE / DISCARD ALL act on named statements
            // behind the protocol's back (TR-08).
            tr.acked.clear();
        }
        let bytes = sql.map(|s| s.len()).unwrap_or(0);
        Self::tr_after_response(
            tr,
            sql,
            None,
            || StatementLog {
                sql: sql.unwrap_or("").to_string(),
                params: Vec::new(),
                result_checksum: None,
                executed_at: chrono::Utc::now(),
                extended: None,
            },
            bytes,
            session,
            state,
        )
        .await;
        if raw {
            if session.copy_in_progress.load(Ordering::Relaxed) {
                // Read at the drain, like a UTF-8 query that yielded for COPY.
                tr.copy_query = Some(bytes::Bytes::copy_from_slice(&msg.payload));
            } else {
                let (completed, errored) = Self::tally(session);
                let b = ExtSetBoundary {
                    sync: true,
                    forwarded: true,
                    before,
                    after: tr.prev_status,
                    failed: session.last_response_error.load(Ordering::Relaxed) || errored,
                    copying: false,
                    completed,
                    simple: true,
                };
                Self::tr_simple_settings(tr, &msg.payload, b, session, state);
            }
        }
        if !session.copy_in_progress.load(Ordering::Relaxed) {
            // The query's response is in (a COPY's is read at its drain).
            Self::tally_reset(session);
        }
    }

    /// Bookkeeping after an extended-protocol batch. A Flush-terminated batch
    /// is accumulated into the open cycle; the Sync-terminated batch closes
    /// the cycle and records it as one replay entry.
    pub(super) async fn tr_after_extended(
        tr: &mut TrSession,
        ext: ExtBatch<'_>,
        refs: &[String],
        registry: &HashMap<String, bytes::Bytes>,
        session: &Arc<ClientSession>,
        state: &Arc<ServerState>,
    ) {
        let ExtBatch {
            batch,
            route_sql,
            wait_ready,
            defines,
            unnamed,
            reparked,
            ..
        } = ext;
        let unnamed = unnamed.or(reparked);
        if !tr.record_tx {
            return;
        }
        // A Flush may open BEGIN while the last RFQ still says Idle. Retain
        // that bounded prefix until Sync establishes the transaction state.
        let in_tx_context = tr.prev_status != b'I'
            || session
                .in_transaction
                .load(std::sync::atomic::Ordering::Relaxed);
        // TR-08: did the cycle fail, as far as the acknowledged statements
        // are concerned? An error answering a Flush-terminated chunk never
        // reaches the Sync's response (the backend skips to the Sync), so a
        // cycle with Flush chunks is treated as failed: its Parses are
        // forgotten, never acknowledged. A chunk whose frames were not
        // retained hides its Parses and Closes altogether: forget every name.
        // A cycle that yielded for COPY has no ReadyForQuery yet: the backend
        // may never reach its later Parses (CopyFail skips to the Sync).
        let uncertain = session
            .last_response_error
            .load(std::sync::atomic::Ordering::Relaxed)
            || tr.ext_cycle.is_some()
            || session
                .copy_in_progress
                .load(std::sync::atomic::Ordering::Relaxed);
        if wait_ready && tr.ext_cycle_dropped {
            tr.acked.clear();
        }
        if !in_tx_context && wait_ready {
            if !tr.acked.is_empty()
                || !defines.is_empty()
                || tr.ext_cycle.as_ref().is_some_and(|c| !c.defines.is_empty())
            {
                let cycle = tr.ext_cycle.as_ref();
                Self::tr_note_definitions(
                    &mut tr.acked,
                    &[
                        cycle.map_or(&[][..], |c| &c.frames[..]),
                        unnamed.map_or(&[][..], |(p, _)| &p[..]),
                        batch,
                    ],
                    registry,
                    uncertain,
                    &state.tr_read_policy,
                );
            }
            tr.ext_cycle = None;
            if std::mem::take(&mut tr.ext_cycle_dropped) {
                let mut ts = session.tx_state.write().await;
                *ts = TransactionState::default();
                session.tenant_replay_release();
            }
            return;
        }
        if !wait_ready {
            // A client can issue arbitrarily many Flushes without a Sync.
            // Apply the replay budget before retaining each chunk, rather
            // than only when the completed cycle becomes a history entry.
            let mut ts = session.tx_state.write().await;
            // The retained frames plus this chunk may write (`may_write`).
            let mut cycle_writes = false;
            let retained = tr.ext_cycle.as_ref().map_or(0, |c| {
                c.frames
                    .len()
                    .saturating_add(c.unnamed_parse.as_ref().map_or(0, |p| p.len()))
            });
            let projected = ts
                .replay_bytes
                .saturating_add(retained)
                .saturating_add(batch.len())
                .saturating_add(unnamed.map_or(0, |(p, _)| p.len()));
            if !ts.non_replayable {
                let over_session = projected > state.limits.tr_max_replay_bytes
                    || ts.statements.len() >= state.limits.tr_max_replay_statements;
                // The tenant budget is checked here and charged when the Sync
                // records the cycle (ac858d61400b). Only inside a transaction:
                // an autocommit chunk holds no tenant bytes, and dropping it
                // would forget every acknowledged statement at its Sync. A
                // chunk that opens a transaction is charged (or refused) by
                // the Sync's strict reserve. In `select` mode a transaction
                // with writes is never replayed and is charged nothing, but
                // `has_writes` is set only when the Sync records the cycle: a
                // chunk that may write is classified here as its Sync will
                // classify the cycle, and is never refused by the budget.
                // That scan reads the whole retained cycle, so it runs only
                // when the budget check fails, and its "may write" is kept
                // for the rest of the cycle. A transaction the `[limits]` cap
                // already made non-replayable is not checked (nor counted as
                // a tenant refusal).
                let tenant_over = !over_session
                    && in_tx_context
                    && !session.tenant_replay_fits(&ts, projected, || {
                        if tr.ext_cycle.as_ref().is_some_and(|c| c.may_write) {
                            cycle_writes = true;
                            return true;
                        }
                        let prior = Some(PriorCycles {
                            statements: &tr.acked,
                            portals: &tr.tx_portals,
                            registry: None,
                        });
                        let kind = match &tr.ext_cycle {
                            Some(c) => Self::tr_extended_cycle_scan(
                                &[
                                    &c.frames,
                                    unnamed.map_or(&[][..], |(p, _)| p.as_ref()),
                                    batch,
                                ],
                                c.unnamed_parse.as_deref(),
                                state.limits.max_prepared_statements,
                                &state.tr_read_policy,
                                prior,
                                None,
                            ),
                            None => Self::tr_extended_cycle_scan(
                                &[batch],
                                unnamed.map(|(p, _)| p.as_ref()),
                                state.limits.max_prepared_statements,
                                &state.tr_read_policy,
                                prior,
                                None,
                            ),
                        };
                        cycle_writes = !matches!(kind, StmtKind::Read | StmtKind::Control);
                        cycle_writes
                    });
                if over_session || tenant_over {
                    ts.non_replayable = true;
                    ts.replay_cap_exceeded = true;
                    ts.statements = Vec::new();
                    ts.replay_bytes = 0;
                    session.tenant_replay_release();
                    if over_session {
                        state
                            .metrics
                            .tr
                            .replay_cap_exceeded
                            .fetch_add(1, Ordering::Relaxed);
                    }
                }
            }
            if ts.non_replayable {
                tr.ext_cycle = None;
                tr.ext_cycle_dropped = true;
                return;
            }
            drop(ts);
            let first_chunk = tr.ext_cycle.is_none();
            let cycle = tr.ext_cycle.get_or_insert_with(|| TrExtCycle {
                frames: BytesMut::new(),
                unnamed_parse: None,
                defines: Vec::new(),
                refs: Vec::new(),
                route_sql: None,
                may_write: false,
            });
            cycle.may_write |= cycle_writes;
            if let Some((p, _)) = unnamed {
                if first_chunk {
                    cycle.unnamed_parse = Some(p.clone());
                } else {
                    // A later optimized Parse replaces the unnamed statement
                    // at this point, after earlier Binds/Executes and Flushes.
                    cycle.frames.extend_from_slice(p);
                }
            }
            cycle.frames.extend_from_slice(batch);
            cycle.defines.extend(defines.iter().cloned());
            cycle.refs.extend(refs.iter().cloned());
            if cycle.route_sql.is_none() {
                cycle.route_sql = route_sql.map(|s| s.to_string());
            }
            return;
        }
        let cycle = tr.ext_cycle.take();
        let dropped = std::mem::take(&mut tr.ext_cycle_dropped);
        let cycle_route: Option<String> = cycle.as_ref().and_then(|c| c.route_sql.clone());
        let resolved = Self::tr_extended_sql(route_sql.or(cycle_route.as_deref()), refs, registry);
        // The first held Parse remains a prefix; every later held Parse is
        // retained at its actual position between chunks.
        let unnamed_len = cycle
            .as_ref()
            .and_then(|c| c.unnamed_parse.as_ref().map(|p| p.len()))
            .unwrap_or(0)
            .saturating_add(unnamed.map_or(0, |(p, _)| p.len()));
        // TR-08: classify against the statements and portals established
        // BEFORE this cycle, then learn what the cycle itself defined.
        let mut scan = CycleScan::default();
        let prior = PriorCycles {
            statements: &tr.acked,
            portals: &tr.tx_portals,
            registry: None,
        };
        let kind = match &cycle {
            _ if dropped => StmtKind::Commit,
            Some(c) => Self::tr_extended_cycle_scan(
                &[
                    &c.frames,
                    unnamed.map_or(&[][..], |(p, _)| p.as_ref()),
                    batch,
                ],
                c.unnamed_parse.as_deref(),
                state.limits.max_prepared_statements,
                &state.tr_read_policy,
                Some(prior),
                Some(&mut scan),
            ),
            None => Self::tr_extended_cycle_scan(
                &[batch],
                unnamed.map(|(p, _)| p.as_ref()),
                state.limits.max_prepared_statements,
                &state.tr_read_policy,
                Some(prior),
                Some(&mut scan),
            ),
        };
        // The definitions the replay restores before re-sending the cycle.
        let outside: Vec<(String, bytes::Bytes)> = scan
            .outside
            .into_iter()
            .filter_map(|name| {
                let parse = tr.acked.get(&name)?.parse.clone();
                Some((name, parse))
            })
            .collect();
        Self::tr_note_definitions(
            &mut tr.acked,
            &[
                cycle.as_ref().map_or(&[][..], |c| &c.frames[..]),
                unnamed.map_or(&[][..], |(p, _)| &p[..]),
                batch,
            ],
            registry,
            uncertain,
            &state.tr_read_policy,
        );
        let entry_bytes = batch
            .len()
            .saturating_add(cycle.as_ref().map_or(0, |c| c.frames.len()))
            .saturating_add(unnamed_len)
            .saturating_add(outside.iter().map(|(n, p)| n.len() + p.len()).sum());
        Self::tr_after_response(
            tr,
            resolved,
            Some(kind),
            || {
                let (frames, unnamed_parse, mut all_defines, mut all_refs) = match cycle {
                    Some(mut c) => {
                        if let Some((p, _)) = unnamed {
                            c.frames.extend_from_slice(p);
                        }
                        c.frames.extend_from_slice(batch);
                        (c.frames.freeze(), c.unnamed_parse, c.defines, c.refs)
                    }
                    None => (
                        batch.clone(),
                        unnamed.map(|(p, _)| p.clone()),
                        Vec::new(),
                        Vec::new(),
                    ),
                };
                all_defines.extend(defines.iter().cloned());
                all_refs.extend(refs.iter().cloned());
                StatementLog {
                    sql: resolved.unwrap_or("").to_string(),
                    params: Vec::new(),
                    result_checksum: None,
                    executed_at: chrono::Utc::now(),
                    extended: Some(ExtendedBatchLog {
                        frames,
                        unnamed_parse,
                        defines: all_defines,
                        refs: all_refs,
                        outside,
                    }),
                }
            },
            entry_bytes,
            session,
            state,
        )
        .await;
        // Named portals live until the transaction ends; a later cycle may
        // Execute one this cycle bound (TR-08).
        if !scan.portal_updates.is_empty()
            && !uncertain
            && session
                .last_rfq_status
                .load(std::sync::atomic::Ordering::Relaxed)
                == b'T'
        {
            for (portal, bound) in scan.portal_updates {
                match bound {
                    // Past the cap a later Execute of the portal stays opaque.
                    Some(k)
                        if tr.tx_portals.len() < state.limits.max_prepared_statements
                            || tr.tx_portals.contains_key(&portal) =>
                    {
                        tr.tx_portals.insert(portal, k);
                    }
                    Some(_) => {}
                    None => {
                        tr.tx_portals.remove(&portal);
                    }
                }
            }
        }
    }

    /// Finish the bookkeeping for a COPY cycle once its CopyDone/CopyFail
    /// drained to `ReadyForQuery`: refresh the status baseline and, if the
    /// COPY ran inside an explicit transaction, mark it non-replayable (its
    /// data stream is not recorded).
    pub(super) async fn tr_after_copy_drain(
        tr: &mut TrSession,
        session: &Arc<ClientSession>,
        state: &Arc<ServerState>,
    ) {
        let status = session
            .last_rfq_status
            .load(std::sync::atomic::Ordering::Relaxed);
        let before = std::mem::replace(&mut tr.prev_status, status);
        if let Some(query) = tr.copy_query.take() {
            // The simple query that yielded for COPY, read now that its
            // ReadyForQuery is in.
            let (completed, errored) = Self::tally(session);
            let b = ExtSetBoundary {
                sync: true,
                forwarded: true,
                before,
                after: status,
                failed: session
                    .last_response_error
                    .load(std::sync::atomic::Ordering::Relaxed)
                    || errored,
                copying: false,
                completed,
                simple: true,
            };
            Self::tr_simple_settings(tr, &query, b, session, state);
        }
        Self::tally_reset(session);
        if status == b'I' {
            // The COPY's statement may have ended the transaction (TR-08).
            tr.tx_portals.clear();
            if Self::tr_tx_settings_open(tr) {
                Self::tr_settle_tx(tr, None, session, state);
            }
        }
        if !tr.record_tx {
            return;
        }
        let mut ts = session.tx_state.write().await;
        if status == b'I' {
            *ts = TransactionState::default();
        } else {
            ts.in_transaction = true;
            ts.non_replayable = true;
            ts.has_writes = true;
            ts.read_only = false;
            ts.statements = Vec::new();
            ts.replay_bytes = 0;
        }
        session.tenant_replay_release();
    }

    /// Build `CommandComplete(tag)`.
    pub(super) fn create_command_complete(tag: &str) -> Vec<u8> {
        crate::protocol::CommandComplete {
            tag: tag.to_string(),
        }
        .encode()
        .encode()
        .to_vec()
    }

    /// Write `ErrorResponse(code, message)` (+ `ReadyForQuery` when
    /// `with_ready`, status `E` inside a transaction else `I`) to the client.
    /// Returns bytes written.
    pub(super) async fn tr_send_error(
        client: &mut ClientStream,
        code: &str,
        message: &str,
        in_tx: bool,
        with_ready: bool,
    ) -> Result<u64> {
        let mut resp = Self::create_error_response(code, message);
        if with_ready {
            resp.extend_from_slice(&Self::create_ready_for_query(if in_tx {
                b'E'
            } else {
                b'I'
            }));
        }
        client
            .write_all(&resp)
            .await
            .map_err(|e| ProxyError::client_error(format!("Client write error: {}", e)))?;
        Ok(resp.len() as u64)
    }

    /// Read and discard backend frames up to and including one `ReadyForQuery`.
    /// Returns `(status byte, saw ErrorResponse)`. Every read is bounded by
    /// `read_timeout`. A COPY-in request from the backend cannot be satisfied
    /// here and is an error.
    pub(super) async fn drain_until_ready<S: AsyncReadExt + Unpin>(
        backend: &mut S,
        read_timeout: Duration,
        max_frame_bytes: usize,
        mut observe: Option<&mut Observation>,
    ) -> Result<(u8, bool)> {
        let mut buf = BytesMut::with_capacity(4096);
        let mut had_error = false;
        loop {
            let mut consumed = 0usize;
            let mut ready: Option<u8> = None;
            loop {
                let rem = &buf[consumed..];
                let Some(len) = backend_frame_len(rem, max_frame_bytes)? else {
                    break;
                };
                if rem.len() < len + 1 {
                    break;
                }
                let mtype = rem[0];
                let frame_total = len + 1;
                if let Some(obs) = observe.as_deref_mut() {
                    obs.note(&rem[..frame_total]);
                }
                consumed += frame_total;
                match mtype {
                    b'E' => had_error = true,
                    b'G' | b'W' => {
                        return Err(ProxyError::Protocol(
                            "backend requested COPY data during replay".to_string(),
                        ))
                    }
                    b'Z' => {
                        ready = Some(if frame_total >= 6 { rem[5] } else { b'I' });
                        break;
                    }
                    _ => {}
                }
            }
            let _ = buf.split_to(consumed);
            if let Some(status) = ready {
                return Ok((status, had_error));
            }
            buf.reserve(4096);
            let n = tokio::time::timeout(read_timeout, backend.read_buf(&mut buf))
                .await
                .map_err(|_| ProxyError::timeout_wait("replay drain read timeout"))?
                .map_err(|e| ProxyError::Network(format!("replay drain read error: {}", e)))?;
            if n == 0 {
                return Err(ProxyError::Connection(
                    "backend closed during replay".to_string(),
                ));
            }
        }
    }

    /// Run one simple-query statement on a backend socket and discard its
    /// response. `Err(Protocol)` if the backend rejected it; `Err(Network|
    /// Connection)` on a socket failure.
    pub(super) async fn tr_run_discard<S: AsyncReadExt + AsyncWriteExt + Unpin>(
        backend: &mut S,
        sql: &str,
        write_timeout: Duration,
        read_timeout: Duration,
        max_frame_bytes: usize,
        expected: Option<(u64, Observation)>,
    ) -> Result<u8> {
        let msg = crate::protocol::QueryMessage {
            query: sql.to_string(),
        }
        .encode()
        .encode();
        tokio::time::timeout(write_timeout, backend.write_all(&msg))
            .await
            .map_err(|_| ProxyError::timeout_wait("replay write timeout"))?
            .map_err(|e| ProxyError::Network(format!("replay write error: {}", e)))?;
        let (want, mut obs) = expected.unzip();
        let (status, had_error) =
            Self::drain_until_ready(backend, read_timeout, max_frame_bytes, obs.as_mut()).await?;
        if had_error {
            return Err(ProxyError::replay_statement_refused(format!(
                "{REPLAY_REFUSED_MARKER}: {}",
                Self::tr_short_sql(sql)
            )));
        }
        if let (Some(want), Some(obs)) = (want, obs.as_ref()) {
            if obs.finish() != Some(want) {
                return Err(ProxyError::replay_statement_refused(format!(
                    "replayed statement returned a different result than the client observed: {}",
                    Self::tr_short_sql(sql)
                )));
            }
        }
        Ok(status)
    }

    /// Statement text abbreviated for log/error messages.
    pub(super) fn tr_short_sql(sql: &str) -> String {
        let t = sql.trim();
        if t.len() <= 80 {
            t.to_string()
        } else {
            let mut end = 80;
            while !t.is_char_boundary(end) {
                end -= 1;
            }
            format!("{}...", &t[..end])
        }
    }

    /// Restore session-level state on a freshly dialed replacement
    /// connection: replay the tracked `SET`/`RESET` statements in order.
    /// Returns how many were replayed. `Err(Protocol)` if the backend rejected
    /// one (the session cannot be faithfully restored); `Err(Network|Connection)`
    /// on a socket failure.
    pub(super) async fn tr_restore_session_state<S: AsyncReadExt + AsyncWriteExt + Unpin>(
        backend: &mut S,
        gucs: &[String],
        write_timeout: Duration,
        read_timeout: Duration,
        max_frame_bytes: usize,
    ) -> Result<usize> {
        for sql in gucs {
            Self::tr_run_discard(
                backend,
                sql,
                write_timeout,
                read_timeout,
                max_frame_bytes,
                None,
            )
            .await?;
        }
        Ok(gucs.len())
    }

    /// Bring a socket that took mirrored settings back to its defaults:
    /// `RESET ALL`, plus `RESET SESSION AUTHORIZATION` and `RESET ROLE` when
    /// the mirrored set changed them (`RESET ALL` leaves both in place).
    pub(super) async fn tr_reset_mirrored<S: AsyncReadExt + AsyncWriteExt + Unpin>(
        backend: &mut S,
        role: bool,
        write_timeout: Duration,
        read_timeout: Duration,
        max_frame_bytes: usize,
    ) -> Result<()> {
        let resets: &[&str] = if role {
            &["RESET ALL", "RESET SESSION AUTHORIZATION", "RESET ROLE"]
        } else {
            &["RESET ALL"]
        };
        for sql in resets {
            Self::tr_run_discard(
                backend,
                sql,
                write_timeout,
                read_timeout,
                max_frame_bytes,
                None,
            )
            .await?;
        }
        Ok(())
    }

    /// Wait until the pool holds a connection to `node` for the session's
    /// identity, or the routing changes. A session whose password the proxy
    /// does not hold (pass-through authentication) can be served only by a
    /// connection that a client logged in on, once its session releases it.
    /// `false` at `deadline`, and where no connections are pooled.
    async fn await_parked_conn(
        node: &str,
        session: &Arc<ClientSession>,
        state: &Arc<ServerState>,
        changes: &mut tokio::sync::watch::Receiver<u64>,
        deadline: tokio::time::Instant,
    ) -> bool {
        #[cfg(feature = "pool-modes")]
        if let Some(pool) = state.backend_pool.as_ref() {
            let key = Self::pool_key_for(node, session).await;
            while pool.idle_count_for(&key) == 0 {
                let now = tokio::time::Instant::now();
                if now >= deadline {
                    return false;
                }
                let look_again = (now + state.switchover.standby_redial).min(deadline);
                tokio::select! {
                    changed = changes.changed() => return changed.is_ok(),
                    _ = tokio::time::sleep_until(look_again) => {}
                }
            }
            return true;
        }
        let _ = (node, session, state, changes, deadline);
        false
    }

    /// Re-home the session: wait for a healthy primary (bounded by
    /// `write_timeout_secs`), dial it (startup params re-sent by
    /// `ensure_conn`), restore the tracked session GUCs, and make it the
    /// session's current node. A node that fails to connect or whose socket
    /// dies during restore is demoted and the wait continues until the
    /// deadline; a backend that *rejects* a restore statement aborts at once.
    pub(super) async fn tr_acquire_replacement(
        conns: &mut ConnMap,
        tr: &TrSession,
        session: &Arc<ClientSession>,
        state: &Arc<ServerState>,
        config: &ProxyConfig,
        deadline: tokio::time::Instant,
        replays_transaction: bool,
    ) -> Result<String> {
        let expired = || ProxyError::timeout_wait("recovery deadline exceeded");
        // The request's responses now come from two backends (and a replay
        // in between): its tally is not whole.
        session.cycle_counted.store(false, Ordering::Relaxed);
        // A switchover hold (W05-1): the replacement is chosen once it ends,
        // so nothing of the session is re-sent to the old primary.
        if state.switchover.gate.holds_requests() {
            Self::await_switchover(state, deadline).await;
        }
        // `[switchover] standby_redial_ms` between dials, cut short by a
        // routing publication (after a bounded jitter).
        let pause = state.switchover.standby_redial;
        let seed = session.id.as_u128() as u64;
        let mut attempt: u32 = 0;
        let mut changes = state.routing.subscribe();
        let mut parked_until = None;
        loop {
            let node = Self::select_primary_until(session, state, config, deadline).await?;
            // Routing can retain another node's socket with an unpublished
            // Flush/watch tail. Internal restore reads require a fresh frame
            // boundary; discard that socket rather than consume its suffix as
            // the reply to a restore statement (cancelling what that cycle
            // may still be running there).
            if conns
                .get(&node)
                .is_some_and(|bc| !bc.response_buf.is_empty())
            {
                Self::abandon_conn(conns, &node, session, state).await;
            }
            // A restore that failed on the socket: the connection is dropped
            // (its restore statement cancelled) once the fault is recorded.
            let mut restore_failed = false;
            let err = match tokio::time::timeout_at(
                deadline,
                Self::ensure_conn(conns, &node, session, config, state),
            )
            .await
            .unwrap_or_else(|_| Err(expired()))
            {
                Ok(()) if conns.get(&node).is_some_and(|bc| bc.hot_standby) => {
                    // The topology already names this node the primary, but its
                    // server still reports hot standby: a promotion is in
                    // progress (Patroni takes the leader lock before PostgreSQL
                    // leaves recovery), and a replayed write would fail
                    // read-only. Not a fault: redial until the promotion has
                    // completed, within the recovery deadline.
                    conns.remove(&node);
                    tracing::info!(
                        target: "helios::tr",
                        node = %node,
                        "replacement still in hot standby (promotion in progress); waiting"
                    );
                    if tokio::time::Instant::now() >= deadline {
                        return Err(ProxyError::Network(format!(
                            "{node} still in hot standby at the recovery deadline"
                        )));
                    }
                    Self::routing_pause(state, &mut changes, pause, seed, attempt, deadline).await;
                    attempt = attempt.saturating_add(1);
                    continue;
                }
                Ok(()) => {
                    let bc = conns.get_mut(&node).expect("just ensured");
                    Self::tr_restore_preflight(tr, replays_transaction)?;
                    let extra_stmts =
                        Self::tr_session_object_restore_statements(tr, replays_transaction)?;
                    #[cfg(feature = "pool-modes")]
                    let has_extra = !extra_stmts.is_empty();
                    #[cfg(feature = "pool-modes")]
                    let already_synced = !tr.gucs.is_empty()
                        && bc.applied_guc_digest
                            == super::session::SessionGucSnapshot::digest_of(&tr.gucs);
                    #[cfg(not(feature = "pool-modes"))]
                    let already_synced = false;
                    let (wt, rt, mf) = (
                        state.limits.backend_write_timeout,
                        state.limits.backend_read_timeout,
                        state.limits.max_backend_frame_bytes,
                    );
                    // A socket that took mirrored settings for offloaded
                    // reads may carry an older set: start from its defaults.
                    let mirrored = bc.gucs_synced.is_some();
                    let role = bc.gucs_role;
                    match tokio::time::timeout_at(deadline, async {
                        let gucs_n = if already_synced && !mirrored {
                            tr.gucs.len()
                        } else {
                            if mirrored {
                                Self::tr_reset_mirrored(&mut bc.stream, role, wt, rt, mf).await?;
                            }
                            Self::tr_restore_session_state(&mut bc.stream, &tr.gucs, wt, rt, mf)
                                .await?
                        };
                        for stmt in &extra_stmts {
                            Self::tr_run_discard(&mut bc.stream, stmt, wt, rt, mf, None).await?;
                        }
                        Ok(gucs_n)
                    })
                    .await
                    .unwrap_or_else(|_| Err(expired()))
                    {
                        Ok(n) => {
                            if (mirrored || n > 0) && !already_synced {
                                bc.unnamed_destroyed();
                            }
                            bc.gucs_synced = None;
                            bc.gucs_role = false;
                            #[cfg(feature = "pool-modes")]
                            if n > 0 || has_extra {
                                bc.dirty = true;
                            }
                            *session.current_node.write().await = Some(node.clone());
                            state.metrics.tr.failovers.fetch_add(1, Ordering::Relaxed);
                            tracing::info!(
                                target: "helios::tr",
                                node = %node,
                                restored_sets = n,
                                incomplete = tr.guc_cap_hit,
                                "in-session failover: session re-homed"
                            );
                            return Ok(node);
                        }
                        Err(
                            e @ (ProxyError::Protocol(_)
                            | ProxyError::Classified {
                                class: crate::FailureClass::ReplayStatementRefused,
                                ..
                            }),
                        ) => {
                            return Err(e);
                        }
                        Err(e) => {
                            restore_failed = true;
                            e
                        }
                    }
                }
                Err(e @ ProxyError::Auth(_)) => {
                    // Long enough for a burst. After a restart of the primary
                    // no connection of this login is left, and only a client
                    // that logs in again brings one: this one has to.
                    let until = *parked_until.get_or_insert_with(|| {
                        deadline.min(tokio::time::Instant::now() + config.health.check_interval())
                    });
                    if e.to_string().contains(super::auth::NO_CREDENTIAL_MARKER)
                        && Self::await_parked_conn(&node, session, state, &mut changes, until).await
                    {
                        continue;
                    }
                    return Err(e);
                }
                Err(e) => e,
            };
            Self::record_backend_failure_class(
                state,
                &node,
                Self::classify_proxy_error(&err),
                &err.to_string(),
            );
            if restore_failed {
                Self::abandon_conn(conns, &node, session, state).await;
            }
            if tokio::time::Instant::now() >= deadline {
                return Err(err);
            }
            changes.borrow_and_update();
            Self::routing_pause(state, &mut changes, pause, seed, attempt, deadline).await;
            attempt = attempt.saturating_add(1);
        }
    }

    /// Whether replaying `entries` may take a session-level advisory lock on
    /// the replacement ([`Self::takes_session_lock`]):
    /// such a lock outlives the replayed transaction's end, a ROLLBACK
    /// included. A text scan of everything the replay sends — each simple
    /// statement, each cycle's frames and held-aside unnamed `Parse`, and the
    /// `Parse`s it redefines or re-prepares — so a literal can match too
    /// (conservative).
    pub(super) fn tr_replay_takes_session_lock(
        entries: &[StatementLog],
        registry: &HashMap<String, bytes::Bytes>,
    ) -> bool {
        let locks = Self::takes_session_lock;
        entries.iter().any(|st| match &st.extended {
            None => locks(st.sql.as_bytes()),
            Some(ext) => {
                locks(&ext.frames)
                    || ext.unnamed_parse.as_deref().is_some_and(locks)
                    || ext.outside.iter().any(|(_, p)| locks(p))
                    || ext
                        .refs
                        .iter()
                        .filter_map(|name| registry.get(name))
                        .any(|p| locks(p))
            }
        })
    }

    /// Replay a recorded explicit transaction on `node`'s connection,
    /// discarding every response. Named statements a cycle references are
    /// re-prepared from the registry unless an earlier replayed cycle (or the
    /// connection) already holds them. Leaves the connection inside the
    /// replayed (uncommitted) transaction on success.
    pub(super) async fn tr_replay_transaction(
        conns: &mut ConnMap,
        node: &str,
        entries: &[StatementLog],
        registry: &HashMap<String, bytes::Bytes>,
        state: &Arc<ServerState>,
    ) -> std::result::Result<(), ReplayFailure> {
        let bc = conns.get_mut(node).ok_or_else(|| {
            ReplayFailure::Backend(ProxyError::Connection("no connection".into()))
        })?;
        if !bc.response_buf.is_empty() {
            return Err(ReplayFailure::Backend(ProxyError::Protocol(
                "cannot replay on a connection with an unpublished response frame".into(),
            )));
        }
        let wt = state.limits.backend_write_timeout;
        let rt = state.limits.backend_read_timeout;
        let mf = state.limits.max_backend_frame_bytes;
        let ob = state.limits.tr_max_observation_bytes;
        let total = entries.len();
        for (i, st) in entries.iter().enumerate() {
            // The first entry is the request that opened the transaction.
            let expected = st.result_checksum.map(|want| {
                let observation = if i == 0 {
                    Observation::from_begin(ob)
                } else {
                    Observation::new(ob)
                };
                (want, observation)
            });
            let status = match &st.extended {
                None => {
                    // A simple Query, even one the backend rejects.
                    bc.unnamed_destroyed();
                    Self::tr_run_discard(&mut bc.stream, &st.sql, wt, rt, mf, expected)
                        .await
                        .map_err(|e| match e {
                            ProxyError::Protocol(_)
                            | ProxyError::Classified {
                                class: crate::FailureClass::ReplayStatementRefused,
                                ..
                            } => ReplayFailure::Statement(format!(
                                "statement {}/{} rejected: {}",
                                i + 1,
                                total,
                                Self::tr_short_sql(&st.sql)
                            )),
                            other => ReplayFailure::Backend(other),
                        })?
                }
                Some(ext) => {
                    // F2: names the session closed through another
                    // connection may still be defined on this one.
                    if !bc.stale.is_empty() {
                        for name in ext.refs.iter().chain(&ext.defines) {
                            if !bc.stale.remove(name) {
                                continue;
                            }
                            Self::close_statement(
                                &mut bc.stream,
                                name,
                                state.limits.reprepare_timeout,
                                mf,
                            )
                            .await
                            .map_err(|e| match e {
                                ProxyError::Protocol(_) => ReplayFailure::Statement(format!(
                                    "close of statement '{}' rejected",
                                    name
                                )),
                                other => ReplayFailure::Backend(other),
                            })?;
                        }
                    }
                    // TR-08: statements earlier cycles prepared, exactly as
                    // the backend acknowledged them when this cycle ran.
                    for (name, parse) in &ext.outside {
                        Self::tr_redefine_statement(&mut bc.stream, name, parse, wt, rt, mf)
                            .await
                            .map_err(|e| match e {
                                ProxyError::Protocol(_) => ReplayFailure::Statement(format!(
                                    "re-prepare of statement '{}' rejected",
                                    name
                                )),
                                other => ReplayFailure::Backend(other),
                            })?;
                        bc.stale.remove(name);
                        bc.prepared.insert(name.clone());
                    }
                    for name in &ext.refs {
                        if bc.prepared.contains(name) || ext.defines.contains(name) {
                            continue;
                        }
                        let Some(parse_bytes) = registry.get(name) else {
                            continue;
                        };
                        Self::reprepare_statement(
                            &mut bc.stream,
                            parse_bytes,
                            state.limits.reprepare_timeout,
                            state.limits.max_backend_frame_bytes,
                        )
                        .await
                        .map_err(|e| match e {
                            ProxyError::Protocol(_) => ReplayFailure::Statement(format!(
                                "re-prepare of statement '{}' rejected",
                                name
                            )),
                            other => ReplayFailure::Backend(other),
                        })?;
                        bc.prepared.insert(name.clone());
                    }
                    let mut wire = Vec::with_capacity(
                        ext.frames.len() + ext.unnamed_parse.as_ref().map(|p| p.len()).unwrap_or(0),
                    );
                    if let Some(p) = &ext.unnamed_parse {
                        wire.extend_from_slice(p);
                    }
                    wire.extend_from_slice(&ext.frames);
                    tokio::time::timeout(wt, bc.stream.write_all(&wire))
                        .await
                        .map_err(|_| {
                            ReplayFailure::Backend(ProxyError::timeout_wait("replay write timeout"))
                        })?
                        .map_err(|e| {
                            ReplayFailure::Backend(ProxyError::Network(format!(
                                "replay write error: {}",
                                e
                            )))
                        })?;
                    let (want, mut obs) = expected.unzip();
                    let (status, had_error) =
                        Self::drain_until_ready(&mut bc.stream, rt, mf, obs.as_mut())
                            .await
                            .map_err(ReplayFailure::Backend)?;
                    if let (Some(want), Some(o)) = (want, obs.as_ref()) {
                        if o.finish() != Some(want) {
                            return Err(ReplayFailure::Statement(format!(
                                "extended batch {}/{} returned a different result than the client observed",
                                i + 1,
                                total
                            )));
                        }
                    }
                    if had_error {
                        return Err(ReplayFailure::Statement(format!(
                            "extended batch {}/{} rejected: {}",
                            i + 1,
                            total,
                            Self::tr_short_sql(&st.sql)
                        )));
                    }
                    for d in &ext.defines {
                        bc.prepared.insert(d.clone());
                    }
                    // The cycle may have (re)defined the unnamed statement.
                    bc.unnamed_sig = None;
                    status
                }
            };
            // Every recorded entry left its transaction open. One that does not
            // here would let the rest commit statement by statement.
            if status != b'T' {
                return Err(ReplayFailure::Statement(format!(
                    "statement {}/{} left the transaction {}",
                    i + 1,
                    total,
                    if status == b'E' {
                        "in the failed state"
                    } else {
                        "closed"
                    }
                )));
            }
        }
        Ok(())
    }

    /// TR-09: how many bytes of the response to the request being forwarded
    /// may be held until its ReadyForQuery: `[limits]
    /// tr_buffer_small_reads_bytes` for a read the proxy may re-execute
    /// (`kind` is `Read`) under `tr_mode = "select"`/`"transaction"`, else 0.
    /// `kind` is only evaluated when holding is configured.
    pub(super) fn tr_hold_bytes(
        session: &ClientSession,
        state: &ServerState,
        kind: impl FnOnce() -> StmtKind,
    ) -> usize {
        let limit = state.limits.tr_buffer_small_reads;
        if limit == 0
            || !matches!(session.tr_mode, TrMode::Select | TrMode::Transaction)
            || kind() != StmtKind::Read
        {
            return 0;
        }
        limit
    }

    /// TR-08: make `name` on a replacement connection exactly `parse`:
    /// `Close` whatever the connection holds under that name, `Parse` it again
    /// and `Sync`. Inside the replayed transaction block the Sync commits
    /// nothing. `Err(Protocol)` if the backend rejects either.
    pub(super) async fn tr_redefine_statement<S: AsyncReadExt + AsyncWriteExt + Unpin>(
        backend: &mut S,
        name: &str,
        parse: &[u8],
        write_timeout: Duration,
        read_timeout: Duration,
        max_frame_bytes: usize,
    ) -> Result<()> {
        let mut wire = Vec::with_capacity(parse.len() + name.len() + 16);
        Self::push_close_statement(&mut wire, name);
        wire.extend_from_slice(parse);
        wire.extend_from_slice(&[b'S', 0, 0, 0, 4]);
        tokio::time::timeout(write_timeout, backend.write_all(&wire))
            .await
            .map_err(|_| ProxyError::timeout_wait("Backend write timeout: re-prepare"))?
            .map_err(|e| ProxyError::Network(format!("re-prepare write error: {}", e)))?;
        let (_, had_error) =
            Self::drain_until_ready(backend, read_timeout, max_frame_bytes, None).await?;
        if had_error {
            return Err(ProxyError::Protocol(
                "re-prepare rejected by backend".to_string(),
            ));
        }
        Ok(())
    }

    /// Drop the session's recorded transaction (it died with the backend).
    pub(super) async fn tr_clear_tx(session: &Arc<ClientSession>) {
        let mut ts = session.tx_state.write().await;
        *ts = TransactionState::default();
        session.tenant_replay_release();
    }

    /// Routing found no healthy node within `write_timeout_secs`: tell the
    /// client (08006) instead of dropping the socket. The caller closes.
    pub(super) async fn send_no_healthy_nodes(
        client: &mut ClientStream,
        session: &Arc<ClientSession>,
        with_ready: bool,
    ) {
        let in_tx = session
            .in_transaction
            .load(std::sync::atomic::Ordering::Relaxed);
        let _ = Self::tr_send_error(
            client,
            "08006",
            "no healthy backend node available within write_timeout; connection closed",
            in_tx,
            with_ready,
        )
        .await;
    }

    /// Execute the in-session TR recovery for a backend fault. Returns
    /// `Ok(Some(forward_result))` when the session continues (the request was
    /// re-executed or answered with an error: `tr.fault_resent` tells which),
    /// `Ok(None)` when the client connection must be closed, `Err` only when
    /// the CLIENT socket failed.
    pub(super) async fn tr_handle_fault(
        rec: TrRecovery<'_>,
        mut fault: BackendFault,
        inflight: InFlight<'_>,
    ) -> Result<Option<(Option<String>, u64)>> {
        let TrRecovery {
            client,
            conns,
            current_node,
            tr,
            cycle_node,
            registry,
            session,
            state,
            config,
        } = rec;
        // Set only by a re-execution that reached the replacement.
        tr.fault_resent = false;
        // Consume any pre-COMMIT commit-outcome token immediately so it can
        // never leak into a later statement or fault.
        let commit_token = tr.inflight_commit_token.take();
        // TR-06: ONE deadline for the whole recovery — primary wait, connect and
        // auth, session restore, replay — instead of per-phase timeouts that
        // could add up well beyond `write_timeout_secs`.
        let deadline = tokio::time::Instant::now() + config.write_timeout();
        // What the lost backend ran of the request is not all counted.
        session.cycle_counted.store(false, Ordering::Relaxed);
        // P-03: fault seen -> replacement connected, and replay duration.
        let fault_seen = std::time::Instant::now();
        let mode = session.tr_mode;
        let in_tx = session
            .in_transaction
            .load(std::sync::atomic::Ordering::Relaxed);
        let copying = session
            .copy_in_progress
            .load(std::sync::atomic::Ordering::Relaxed);
        let (kind, wait_ready) = match &inflight {
            // A FunctionCall has no text: like a Query that is not UTF-8,
            // its outcome once delivered is never assumed.
            InFlight::Simple(msg) => (
                Self::simple_request_sql(msg)
                    .map(|sql| Self::tr_classify(sql, &state.tr_read_policy))
                    .unwrap_or(StmtKind::Commit),
                true,
            ),
            InFlight::Extended {
                ext:
                    ExtBatch {
                        batch,
                        wait_ready,
                        unnamed,
                        reparked,
                        ..
                    },
                ..
            } => (
                // TR-08: a Bind of a statement an earlier cycle prepared is
                // classified by its acknowledged SQL, as long as the
                // registry (which re-execution re-prepares from) agrees.
                Self::tr_extended_kind_prior(
                    batch,
                    unnamed.or(*reparked).map(|(p, _)| p.as_ref()),
                    state.limits.max_prepared_statements,
                    &state.tr_read_policy,
                    PriorCycles {
                        statements: &tr.acked,
                        portals: &tr.tx_portals,
                        registry: Some(registry),
                    },
                ),
                *wait_ready,
            ),
        };
        // The request continues an extended COPY that ended without its Sync
        // (`ext_copy_end`): the COPY's rows sit in the lost connection's open
        // implicit transaction, which this Sync (or a Query in its place)
        // would have committed. Part of the cycle ran there and died
        // uncommitted, so the request is a write whose outcome is unknown,
        // never re-run alone on a replacement connection (whose bare
        // ReadyForQuery would tell the client its COPY completed).
        let copy_open = tr.ext_copy_end.is_some();
        let kind = if copy_open && kind != StmtKind::Commit {
            StmtKind::Write
        } else {
            kind
        };
        fault.kind = Some(kind);
        let (tx_has_writes, tx_replayable, tx_cap_exceeded) = {
            let ts = session.tx_state.read().await;
            (
                ts.has_writes,
                !ts.non_replayable && !ts.statements.is_empty(),
                ts.replay_cap_exceeded,
            )
        };
        // Why a non-continuing action refuses, for the P-03 refusal counter.
        let not_replayable = if tx_cap_exceeded {
            ReplayRefusal::CapExceeded
        } else {
            ReplayRefusal::NotReplayable
        };
        let prior_flush = tr.ext_dispatched;
        if prior_flush || copy_open {
            // The current chunk may be unsent, but earlier Executes in this
            // cycle may already have run (or even committed), and an ended
            // extended COPY has run.
            fault.phase = FaultPhase::OutcomeUnknown;
        }
        let mut action = if copying {
            // The COPY data stream is unrecoverable in every mode.
            TrAction::CloseWithError("08006")
        } else {
            Self::tr_decide(mode, fault.phase, in_tx, tx_has_writes, tx_replayable, kind)
        };
        // A backend read timeout does not establish that execution stopped.
        // A login that did not succeed does: nothing was sent.
        let mut downgraded_reason: Option<TrRefusalReason> = None;
        if !fault.class.proves_not_executed()
            && matches!(action, TrAction::Reexecute | TrAction::ReplayThenReexecute)
        {
            downgraded_reason = Some(if fault.class == crate::FailureClass::TimeoutOrWait {
                TrRefusalReason::TimeoutOrWait
            } else {
                TrRefusalReason::NonFaultRefusal
            });
            action = TrAction::ErrorAndContinue(match fault.phase {
                FaultPhase::NotDelivered => "57P01",
                FaultPhase::OutcomeUnknown => "08007",
            });
        }
        let non_continuing_detail = if copying {
            TrRefusalReason::CopyInProgress
        } else if let Some(reason) = downgraded_reason {
            reason
        } else if tx_cap_exceeded {
            TrRefusalReason::CapExceeded
        } else if matches!(mode, TrMode::None)
            || (matches!(mode, TrMode::Select)
                && (tx_has_writes || !matches!(kind, StmtKind::Read)))
        {
            TrRefusalReason::ModeDisabled
        } else if in_tx && !tx_replayable {
            TrRefusalReason::TxNotReplayable
        } else {
            TrRefusalReason::OutcomeUnknown
        };
        action = Self::tr_response_action(action, fault.progress, prior_flush);
        state
            .metrics
            .bytes_sent
            .fetch_add(fault.progress.bytes, Ordering::Relaxed);
        tr.ext_cycle = None;
        tr.ext_cycle_dropped = false;
        tr.ext_dispatched = false;
        tracing::warn!(
            target: "helios::tr",
            node = %fault.node,
            error = %fault.error,
            phase = ?fault.phase,
            mode = ?mode,
            in_tx,
            kind = ?kind,
            action = ?action,
            "backend fault on a live session"
        );
        // ac858d61400b: the recovery forgets the session's open cycle, and
        // nothing of it is continued, whatever it decides. On the faulted
        // node that cycle's connection is already gone, but the fault can be
        // another node's: a session's home that moved, or died idle, while a
        // hint held the cycle on a standby. What the cycle dispatched may
        // still run on its own connection, so it is cancelled and closed
        // here, while the session still holds its tenant permit. Once
        // forgotten, the session's end (`cancel_open_cycle`) no longer sees
        // it, and would drop that connection unannounced, its statement
        // running on outside the cap until it next writes.
        if prior_flush || copy_open {
            Self::abandon_cycle_conn(conns, cycle_node, session, state).await;
        }
        let phase_desc = match fault.phase {
            FaultPhase::NotDelivered => "before the statement was delivered",
            FaultPhase::OutcomeUnknown => "while the statement was in flight (outcome unknown)",
        };

        // A replay recreates what the open transaction made on the
        // replacement; any other re-home does not.
        let replays_transaction = action == TrAction::ReplayThenReexecute;
        if let Some(token) = commit_token {
            if config.commit_outcome.enabled
                && fault.phase == FaultPhase::OutcomeUnknown
                && fault.class == crate::FailureClass::NodeFault
                && in_tx
                && kind == StmtKind::Commit
                && !copying
                && !copy_open
                && !prior_flush
                && !fault.progress.terminal
                && !fault.progress.raw
                && fault.progress.bytes == 0
            {
                return Box::pin(Self::tr_resolve_commit_outcome(
                    TrRecovery {
                        client,
                        conns,
                        current_node,
                        tr,
                        cycle_node,
                        registry,
                        session,
                        state,
                        config,
                    },
                    fault,
                    inflight,
                    token,
                    tx_replayable,
                    wait_ready,
                    deadline,
                    fault_seen,
                ))
                .await;
            }
        }
        match action {
            TrAction::CloseIncompleteResponse => {
                state.latency.failover_duration.record(fault_seen.elapsed());
                state.latency.record_refusal(not_replayable);
                state
                    .tr_refusal_counters
                    .record(TrRefusalReason::IncompleteResponse);
                Self::tr_clear_tx(session).await;
                Ok(None)
            }
            TrAction::CloseWithError(code) => {
                state.latency.failover_duration.record(fault_seen.elapsed());
                state.latency.record_refusal(not_replayable);
                state.tr_refusal_counters.record(non_continuing_detail);
                let message = if copying {
                    format!(
                        "backend {} failed during COPY ({}); connection closed",
                        fault.node, fault.error
                    )
                } else {
                    format!(
                        "backend {} failed {} ({}); closing connection (tr_mode = {:?})",
                        fault.node, phase_desc, fault.error, mode
                    )
                };
                let _ = Self::tr_send_error(client, code, &message, in_tx, wait_ready).await;
                Self::tr_clear_tx(session).await;
                Ok(None)
            }
            TrAction::ErrorAndContinue(code) => {
                state.latency.record_refusal(if code == "08007" {
                    ReplayRefusal::OutcomeUnknown
                } else {
                    not_replayable
                });
                state.tr_refusal_counters.record(
                    if code == "08007" && downgraded_reason.is_none() {
                        TrRefusalReason::OutcomeUnknown
                    } else {
                        non_continuing_detail
                    },
                );
                let node = match Self::tr_acquire_replacement(
                    conns,
                    tr,
                    session,
                    state,
                    config,
                    deadline,
                    replays_transaction,
                )
                .await
                {
                    Ok(n) => n,
                    Err(e) => {
                        state.latency.failover_duration.record(fault_seen.elapsed());
                        return Self::tr_fail_no_replacement(
                            client, &fault, &e, in_tx, wait_ready, session,
                        )
                        .await;
                    }
                };
                state
                    .latency
                    .failover_reconnect
                    .record(fault_seen.elapsed());
                state.latency.failover_duration.record(fault_seen.elapsed());
                let message = format!(
                    "backend {} failed {} ({}){}",
                    fault.node,
                    phase_desc,
                    fault.error,
                    if code == "08007" {
                        "; outcome unknown — verify the database outcome before retrying"
                    } else if in_tx {
                        "; the transaction was aborted — ROLLBACK and retry"
                    } else {
                        ""
                    }
                );
                if code == "08007" {
                    state
                        .metrics
                        .tr
                        .unknown_outcome_errors
                        .fetch_add(1, Ordering::Relaxed);
                }
                let sent = Self::tr_send_error(client, code, &message, in_tx, wait_ready).await?;
                Self::tr_enter_aborted(tr, in_tx, session).await;
                *current_node = Some(node.clone());
                Ok(Some((Some(node), sent)))
            }
            TrAction::Reexecute | TrAction::ReplayThenReexecute => {
                let node = match Self::tr_acquire_replacement(
                    conns,
                    tr,
                    session,
                    state,
                    config,
                    deadline,
                    replays_transaction,
                )
                .await
                {
                    Ok(n) => n,
                    Err(e) => {
                        state.latency.failover_duration.record(fault_seen.elapsed());
                        let deadline_hit = tokio::time::Instant::now() >= deadline;
                        state.latency.record_refusal(if deadline_hit {
                            ReplayRefusal::Deadline
                        } else {
                            ReplayRefusal::BackendUnavailable
                        });
                        state.tr_refusal_counters.record(if deadline_hit {
                            TrRefusalReason::DeadlineExceeded
                        } else {
                            TrRefusalReason::BackendUnavailable
                        });
                        return Self::tr_fail_no_replacement(
                            client, &fault, &e, in_tx, wait_ready, session,
                        )
                        .await;
                    }
                };
                state
                    .latency
                    .failover_reconnect
                    .record(fault_seen.elapsed());
                if action == TrAction::ReplayThenReexecute {
                    let entries = session.tx_state.read().await.statements.clone();
                    let tenant = session.with_anomaly_tenant(|t| t.to_string());
                    let replay_started = std::time::Instant::now();
                    let replayed = match state
                        .node_slots
                        .acquire_replay(
                            &node,
                            &tenant,
                            deadline.saturating_duration_since(tokio::time::Instant::now()),
                        )
                        .await
                    {
                        Ok((_replay_permit, waited)) => {
                            if let Some(w) = waited {
                                state.latency.replay_queue_wait.record(w);
                            }
                            tokio::time::timeout_at(
                                deadline,
                                Self::tr_replay_transaction(
                                    conns, &node, &entries, registry, state,
                                ),
                            )
                            .await
                            .unwrap_or_else(|_| {
                                Err(ReplayFailure::Backend(ProxyError::timeout_wait(
                                    "recovery deadline exceeded during replay",
                                )))
                            })
                        }
                        Err(cap_timeout) => {
                            state
                                .latency
                                .replay_queue_wait
                                .record(replay_started.elapsed());
                            Err(ReplayFailure::CapTimeout(cap_timeout))
                        }
                    };
                    state.latency.tr_replay.record(replay_started.elapsed());
                    state.latency.failover_duration.record(fault_seen.elapsed());
                    // ac858d61400b: a session-level advisory lock the
                    // transaction took is held again by the replacement, even
                    // after a divergence's ROLLBACK, so the session keeps its
                    // tenant permit while it keeps that connection (see
                    // `session_locks_held`). A replacement the replay lost is
                    // dropped below, and a replay refused at the cap never ran
                    // a single statement on `bc`.
                    if !matches!(replayed, Err(ReplayFailure::CapTimeout(_)))
                        && session.tenant_budget().is_some_and(|b| b.has_query_cap())
                        && Self::tr_replay_takes_session_lock(&entries, registry)
                    {
                        if let Some(bc) = conns.get_mut(&node) {
                            bc.session_locks = true;
                        }
                    }
                    match replayed {
                        Ok(()) => {
                            state
                                .metrics
                                .tr
                                .transactions_replayed
                                .fetch_add(1, Ordering::Relaxed);
                            tracing::info!(
                                target: "helios::tr",
                                node = %node,
                                statements = entries.len(),
                                "transaction replayed on new backend"
                            );
                        }
                        Err(failure) => {
                            state
                                .metrics
                                .tr
                                .replay_failures
                                .fetch_add(1, Ordering::Relaxed);
                            let (coarse, detail_reason) = match &failure {
                                ReplayFailure::CapTimeout(_) => {
                                    (ReplayRefusal::Deadline, TrRefusalReason::ReplayCapTimeout)
                                }
                                ReplayFailure::Statement(_) => {
                                    (ReplayRefusal::Diverged, TrRefusalReason::ReplayDiverged)
                                }
                                ReplayFailure::Backend(_)
                                    if tokio::time::Instant::now() >= deadline =>
                                {
                                    (ReplayRefusal::Deadline, TrRefusalReason::DeadlineExceeded)
                                }
                                ReplayFailure::Backend(_) => (
                                    ReplayRefusal::BackendUnavailable,
                                    TrRefusalReason::BackendUnavailable,
                                ),
                            };
                            state.latency.record_refusal(coarse);
                            state.tr_refusal_counters.record(detail_reason);
                            let detail = match failure {
                                ReplayFailure::CapTimeout(t) => t.to_string(),
                                ReplayFailure::Statement(d) => {
                                    // Leave the new backend clean.
                                    if let Some(bc) = conns.get_mut(&node) {
                                        bc.unnamed_destroyed();
                                        let _ = Self::tr_run_discard(
                                            &mut bc.stream,
                                            "ROLLBACK",
                                            state.limits.backend_write_timeout,
                                            state.limits.backend_read_timeout,
                                            state.limits.max_backend_frame_bytes,
                                            None,
                                        )
                                        .await;
                                    }
                                    d
                                }
                                ReplayFailure::Backend(e) => {
                                    Self::record_backend_failure_class(
                                        state,
                                        &node,
                                        Self::classify_proxy_error(&e),
                                        &e.to_string(),
                                    );
                                    Self::abandon_conn(conns, &node, session, state).await;
                                    format!("replacement backend {} failed: {}", node, e)
                                }
                            };
                            let message =
                                format!("transaction replay failed after failover: {}", detail);
                            let sent =
                                Self::tr_send_error(client, "40001", &message, in_tx, wait_ready)
                                    .await?;
                            Self::tr_enter_aborted(tr, in_tx, session).await;
                            let cur = conns.contains_key(&node).then(|| node.clone());
                            *current_node = cur.clone();
                            return Ok(Some((cur, sent)));
                        }
                    }
                } else {
                    state.latency.failover_duration.record(fault_seen.elapsed());
                }
                state
                    .metrics
                    .tr
                    .statements_reexecuted
                    .fetch_add(1, Ordering::Relaxed);
                *current_node = Some(node.clone());
                // Any held frames tallied on the dead backend (for example a
                // `57P01` ErrorResponse buffered under `tr_buffer_small_reads_bytes`
                // before the socket closed, never shown to the client) died
                // with that backend: clear the partial response tally while
                // preserving `cycle_counted` before re-executing on `node`.
                session.cycle_completions.store(0, Ordering::Relaxed);
                session.cycle_errored.store(false, Ordering::Relaxed);
                Observation::take_early(session);
                let mut second: Option<BackendFault> = None;
                let fwd = ForwardCtx {
                    client,
                    conns,
                    current_node: Some(node.as_str()),
                    reads: &ReadRouting::OFF,
                    session,
                    state,
                    config,
                    fault: &mut second,
                    // The cycle the failed backend held died with it: the
                    // re-execution is checked like any request.
                    continues_cycle: None,
                };
                let r = match inflight {
                    InFlight::Simple(msg) if msg.msg_type == MessageType::FunctionCall => {
                        Self::forward_function_call(fwd, msg).await
                    }
                    InFlight::Simple(msg) => Self::forward_simple_query(fwd, msg).await,
                    InFlight::Extended { ext, reprepare } => {
                        Self::forward_extended_batch(
                            fwd,
                            ext,
                            reprepare,
                            registry,
                            Self::tr_hold_bytes(session, state, || kind),
                            // Re-executed on the replacement the recovery
                            // chose; the batch holds the statements as the
                            // hooks left them.
                            &RouteOverride::None,
                        )
                        .await
                    }
                };
                match r {
                    Ok(v) => {
                        // Refused before the replacement (rate limit, open
                        // circuit), it reached no backend either.
                        tr.fault_resent = v.0.is_some();
                        Ok(Some(v))
                    }
                    Err(e) => {
                        let Some(f2) = second else {
                            // Client-side failure: nothing left to do.
                            return Err(e);
                        };
                        state
                            .metrics
                            .bytes_sent
                            .fetch_add(f2.progress.bytes, Ordering::Relaxed);
                        if Self::tr_response_action(
                            TrAction::ErrorAndContinue("08006"),
                            f2.progress,
                            false,
                        ) == TrAction::CloseIncompleteResponse
                        {
                            Self::tr_clear_tx(session).await;
                            return Ok(None);
                        }
                        // The replacement failed too: give this request up
                        // with one error rather than cascading recoveries.
                        tracing::warn!(
                            target: "helios::tr",
                            node = %f2.node,
                            error = %f2.error,
                            "replacement backend failed during re-execution"
                        );
                        let message = format!(
                            "backend {} failed during failover re-execution ({}); verify the database outcome before retrying",
                            f2.node, f2.error,
                        );
                        let code = if f2.phase == FaultPhase::OutcomeUnknown {
                            "08007"
                        } else {
                            "08006"
                        };
                        let sent =
                            Self::tr_send_error(client, code, &message, in_tx, wait_ready).await?;
                        Self::tr_enter_aborted(tr, in_tx, session).await;
                        *current_node = None;
                        Ok(Some((None, sent)))
                    }
                }
            }
        }
    }

    /// No healthy primary within `write_timeout_secs` (or the session state
    /// could not be restored): tell the client and close.
    pub(super) async fn tr_fail_no_replacement(
        client: &mut ClientStream,
        fault: &BackendFault,
        err: &ProxyError,
        in_tx: bool,
        wait_ready: bool,
        session: &Arc<ClientSession>,
    ) -> Result<Option<(Option<String>, u64)>> {
        let message = match err {
            ProxyError::Protocol(_)
            | ProxyError::Classified {
                class: crate::FailureClass::ReplayStatementRefused,
                ..
            } => format!(
                "backend {} failed ({}); session state could not be restored on the new primary: {}",
                fault.node, fault.error, err
            ),
            ProxyError::Auth(_) => format!(
                "backend {} failed ({}); the proxy could not authenticate to the replacement primary: {}",
                fault.node, fault.error, err
            ),
            _ => format!(
                "backend {} failed ({}); no healthy primary became available within write_timeout: {}",
                fault.node, fault.error, err
            ),
        };
        // An autocommit INSERT whose response was lost may already be durable,
        // exactly like a lost COMMIT: the client must be told to verify rather
        // than shown a bare connection failure it would reasonably retry. Only
        // reads and pure control statements can claim nothing was decided.
        let uncertain = fault.phase == FaultPhase::OutcomeUnknown
            && !matches!(fault.kind, Some(StmtKind::Read) | Some(StmtKind::Control));
        let (code, message) = if uncertain {
            (
                "08007",
                format!("{message}; verify the database outcome before retrying"),
            )
        } else {
            ("08006", message)
        };
        let _ = Self::tr_send_error(client, code, &message, in_tx, wait_ready).await;
        Self::tr_clear_tx(session).await;
        Ok(None)
    }

    /// After an error was returned for the in-flight request: the recorded
    /// transaction is gone; if the client believes it is inside one, enter
    /// the aborted-transaction emulation until it ends it.
    pub(super) async fn tr_enter_aborted(
        tr: &mut TrSession,
        in_tx: bool,
        session: &Arc<ClientSession>,
    ) {
        Self::tr_clear_tx(session).await;
        tr.pending_tx_gucs.clear();
        tr.tx_savepoints.clear();
        tr.tx_gucs_unknown = false;
        tr.temp_tables.retain(|(_, _, p)| !*p);
        tr.held_cursors.retain(|(_, p)| !*p);
        // What the lost transaction made vanished with it (what survives a
        // rollback refused this re-home).
        tr.bound.transaction_lost();
        // The response the client just saw ended with ErrorResponse + RFQ.
        Self::note_ready_for_query(session, if in_tx { b'E' } else { b'I' }, true);
        Self::journal_discard(session, if in_tx { b'E' } else { b'I' });
        if in_tx {
            tr.tx_aborted = true;
        }
    }
}

#[cfg(test)]
mod tr_stage1b_tests {
    use super::*;

    fn wire(tag: u8, body: &[u8]) -> Vec<u8> {
        let mut out = vec![tag];
        out.extend_from_slice(&((body.len() + 4) as u32).to_be_bytes());
        out.extend_from_slice(body);
        out
    }

    fn cstring(s: &str) -> Vec<u8> {
        let mut out = s.as_bytes().to_vec();
        out.push(0);
        out
    }

    /// The words after a comment that a carriage return ends still count.
    #[test]
    fn a_temp_table_filled_after_a_comment_is_seen_as_filled() {
        let filled = ProxyServer::has_top_level_populate_or_commit;
        for end in ["\n", "\r", "\r\n"] {
            assert!(filled(&format!(" (a) -- x{end} AS SELECT 1")), "{end:?}");
            assert!(!filled(&format!(" (a int) -- AS SELECT 1{end}")), "{end:?}");
        }
    }

    #[test]
    fn repeated_sets_deduplicate_in_chronological_order_and_normalize_quoted_names() {
        let mut cfg = ProxyConfig::default();
        cfg.add_node("127.0.0.1:15432", "primary").unwrap();
        cfg.limits.tr_max_session_set_statements = 4;
        let server = ProxyServer::new(cfg).unwrap();
        let mut tr = TrSession::new(TrMode::Session);

        // Quoted/dotted custom GUC names & XML OPTION normalize identically
        assert_eq!(
            ProxyServer::tr_guc_name("SET \"App\".\"Tenant\" = 'acme'").as_deref(),
            Some("app.tenant")
        );
        assert_eq!(
            ProxyServer::tr_guc_name("SET XML OPTION CONTENT").as_deref(),
            Some("xmloption")
        );

        // 1,000 repeated `SET statement_timeout` updates (in varying quote/case forms)
        // never overflow `tr_max_session_set_statements = 4`.
        for i in 0..1000 {
            let sql = if i % 2 == 0 {
                format!("SET statement_timeout = '{}ms'", i + 1)
            } else {
                format!("SET \"statement_timeout\" TO '{}ms'", i + 1)
            };
            ProxyServer::tr_apply_set(&mut tr, &sql, &server.state);
        }
        assert!(!tr.guc_cap_hit);
        assert_eq!(tr.gucs, vec!["SET \"statement_timeout\" TO '1000ms'"]);

        // Chronological order preserved on privilege drop:
        // SET ROLE admin -> SET log_statement = 'all' -> SET ROLE app_user
        let mut tr2 = TrSession::new(TrMode::Session);
        ProxyServer::tr_apply_set(&mut tr2, "SET ROLE admin", &server.state);
        ProxyServer::tr_apply_set(&mut tr2, "SET log_statement = 'all'", &server.state);
        ProxyServer::tr_apply_set(&mut tr2, "SET ROLE app_user", &server.state);
        assert_eq!(
            tr2.gucs,
            vec![
                "SET log_statement = 'all'".to_string(),
                "SET ROLE app_user".to_string(),
            ]
        );

        // Savepoint-scoped transaction deduplication preserves exact ROLLBACK TO index
        let mut tr3 = TrSession::new(TrMode::Session);
        for i in 0..500 {
            ProxyServer::tr_defer_guc_op(
                &mut tr3,
                GucOp::Set(format!("SET statement_timeout = '{i}ms'")),
            );
        }
        assert_eq!(tr3.pending_tx_gucs.len(), 1);
        ProxyServer::tr_note_savepoint(&mut tr3, "SAVEPOINT sp1", 16);
        for i in 500..1000 {
            ProxyServer::tr_defer_guc_op(
                &mut tr3,
                GucOp::Set(format!("SET statement_timeout = '{i}ms'")),
            );
        }
        assert_eq!(tr3.pending_tx_gucs.len(), 2);
        ProxyServer::tr_note_savepoint(&mut tr3, "ROLLBACK TO SAVEPOINT sp1", 16);
        assert_eq!(
            tr3.pending_tx_gucs,
            vec![GucOp::Set("SET statement_timeout = '499ms'".to_string())]
        );
    }

    #[test]
    fn multibyte_set_statements_are_read_like_ascii_ones() {
        let name_len = |sql: &str| ProxyServer::tr_guc_name(sql).map(|n| n.len());
        for base in [
            "SET app.tenant = 'acme'",
            "SET SESSION app.tenant TO 'acme'",
            "RESET app.tenant",
        ] {
            for (text, twin) in crate::protocol::multibyte_twins(base) {
                assert_eq!(name_len(&text), name_len(&twin), "{text}");
            }
        }
        assert_eq!(
            ProxyServer::tr_guc_name("SET app.société = 'x'").as_deref(),
            Some("app.société")
        );

        let session = ClientSession::new_for_test();
        let min_lsn_after = |sql: &str| {
            session.required_min_lsn.store(0, Ordering::Release);
            ProxyServer::observe_helios_min_lsn_sql(sql, &session);
            session.required_min_lsn.load(Ordering::Acquire)
        };
        for (text, twin) in crate::protocol::multibyte_twins("SET helios.min_lsn TO '0/16'") {
            let (got, want) = (min_lsn_after(&text), min_lsn_after(&twin));
            // A letter right behind the keyword makes another word of it,
            // which PostgreSQL refuses.
            if text.starts_with("SET ") {
                assert_eq!(got, want, "{text}");
            }
        }
    }

    #[tokio::test]
    async fn prior_cycle_unnamed_parse_reexecutes_cleanly_on_replacement_backend() {
        for error in [
            "backend connection closed while the session was idle".to_string(),
            // Nothing was sent over a connection that did not come to be.
            format!(
                "user 'app', but {}",
                super::super::auth::NO_CREDENTIAL_MARKER
            ),
            format!("{} (28P01)", super::super::auth::LOGIN_REFUSED_MARKER),
        ] {
            reexecutes_a_batch_not_delivered_for(error).await;
        }
    }

    async fn reexecutes_a_batch_not_delivered_for(error: String) {
        let repl = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let repl_addr = repl.local_addr().unwrap().to_string();

        let backend_task = tokio::spawn(async move {
            let (mut s, _) = repl.accept().await.unwrap();
            // Startup packet -> AuthOk + RFQ('I')
            let len = s.read_u32().await.unwrap() as usize;
            let mut startup = vec![0u8; len - 4];
            s.read_exact(&mut startup).await.unwrap();
            s.write_all(&[wire(b'R', &[0; 4]), wire(b'Z', b"I")].concat())
                .await
                .unwrap();

            // Expect `Parse("", "SELECT 7")` pipelined ahead of the batch (Row 13:
            // no separate Flush between ahead-of-batch Parse and Sync-terminated batch).
            let mut head = [0u8; 5];
            s.read_exact(&mut head).await.unwrap();
            assert_eq!(head[0], b'P');
            let plen = u32::from_be_bytes(head[1..].try_into().unwrap()) as usize;
            let mut pbody = vec![0u8; plen - 4];
            s.read_exact(&mut pbody).await.unwrap();

            // Expect re-executed `Bind("", "") + Execute("", 0) + Sync`
            let mut batch_buf = [0u8; 13 + 10 + 5];
            s.read_exact(&mut batch_buf).await.unwrap();
            assert_eq!(batch_buf[0], b'B');
            s.write_all(
                &[
                    wire(b'1', &[]),
                    wire(b'2', &[]),
                    wire(b'C', b"SELECT 1\0"),
                    wire(b'Z', b"I"),
                ]
                .concat(),
            )
            .await
            .unwrap();
        });

        let mut cfg = ProxyConfig::default();
        cfg.add_node(&repl_addr, "primary").unwrap();
        let server = ProxyServer::new(cfg.clone()).unwrap();
        let session = ClientSession::new_for_test();
        let mut conns = ConnMap::default();
        let mut current_node = Some("dead:5432".to_string());
        let mut tr = TrSession::new(TrMode::Select);
        let registry = HashMap::new();

        let parse_payload = [cstring(""), cstring("SELECT 7"), vec![0, 0]].concat();
        let parse_msg = bytes::Bytes::from(wire(b'P', &parse_payload));
        let parse_sig = bytes::Bytes::copy_from_slice(&parse_payload[1..]);
        let session_unnamed = (parse_msg, parse_sig);

        let batch = bytes::Bytes::from(
            [wire(b'B', &[0; 8]), wire(b'E', &[0; 5]), wire(b'S', &[])].concat(),
        );
        let client_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let client_addr = client_listener.local_addr().unwrap();
        let (accepted, connected) =
            tokio::join!(client_listener.accept(), TcpStream::connect(client_addr));
        let (client_sock, mut client_peer) = (accepted.unwrap().0, connected.unwrap());
        let mut client = ClientStream::Plain(client_sock);

        let res = ProxyServer::tr_handle_fault(
            TrRecovery {
                client: &mut client,
                conns: &mut conns,
                current_node: &mut current_node,
                tr: &mut tr,
                cycle_node: None,
                registry: &registry,
                session: &session,
                state: &server.state,
                config: &cfg,
            },
            BackendFault {
                node: "dead:5432".to_string(),
                phase: FaultPhase::NotDelivered,
                progress: ResponseProgress::default(),
                kind: None,
                class: crate::FailureClass::NodeFault,
                error,
            },
            InFlight::Extended {
                ext: ExtBatch {
                    batch: &batch,
                    route_sql: None,
                    wait_ready: true,
                    defines: &[],
                    unnamed: None,
                    reparked: Some(&session_unnamed),
                    stmt_facts: None,
                    unnamed_facts: None,
                    prior_unnamed: None,
                },
                reprepare: &[],
            },
        )
        .await
        .unwrap()
        .expect("session continues via Reexecute");

        assert_eq!(res.0.as_deref(), Some(repl_addr.as_str()));
        assert!(tr.fault_resent);
        let timed = server.state.latency.failover_duration.snapshot();
        assert_eq!(timed.count(), 1);
        drop(client);
        let mut received = Vec::new();
        client_peer.read_to_end(&mut received).await.unwrap();
        assert_eq!(
            received,
            [wire(b'2', &[]), wire(b'C', b"SELECT 1\0"), wire(b'Z', b"I"),].concat()
        );
        backend_task.await.unwrap();
    }

    /// Where a recovery with 30 seconds left takes the session, and after how
    /// long.
    #[cfg(feature = "pool-modes")]
    async fn timed_replacement(
        server: &ProxyServer,
        cfg: &ProxyConfig,
        session: &Arc<ClientSession>,
        conns: &mut ConnMap,
    ) -> (Result<String>, Duration) {
        let started = tokio::time::Instant::now();
        let deadline = started + Duration::from_secs(30);
        let tr = TrSession::new(TrMode::Session);
        let node = ProxyServer::tr_acquire_replacement(
            conns,
            &tr,
            session,
            &server.state,
            cfg,
            deadline,
            false,
        )
        .await;
        (node, started.elapsed())
    }

    /// With pass-through authentication only a connection that a client logged
    /// in on can serve a session. One that another session releases soon is
    /// waited for; when none is left, a client has to log in again, so the
    /// session ends instead of holding its client up to the deadline.
    #[cfg(feature = "pool-modes")]
    #[tokio::test]
    async fn a_login_without_a_password_waits_for_a_released_connection_only_briefly() {
        let backend = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = backend.local_addr().unwrap().to_string();
        tokio::spawn(async move {
            while let Ok((mut s, _)) = backend.accept().await {
                tokio::spawn(async move {
                    let len = s.read_u32().await.unwrap() as usize;
                    s.read_exact(&mut vec![0u8; len - 4]).await.unwrap();
                    // Asks for a password, then waits for it.
                    s.write_all(&wire(b'R', &[0, 0, 0, 3])).await.unwrap();
                    let _ = s.read_u8().await;
                });
            }
        });
        let mut cfg = ProxyConfig::default();
        cfg.add_node(&addr, "primary").unwrap();
        cfg.pool_mode.mode = crate::config::PoolingMode::Transaction;
        cfg.health.check_interval_secs = 1;
        let server = ProxyServer::new(cfg.clone()).unwrap();
        let session = ClientSession::new_for_test();
        let mut conns = ConnMap::default();
        let (node, waited) = timed_replacement(&server, &cfg, &session, &mut conns).await;
        assert!(matches!(node, Err(ProxyError::Auth(_))), "{node:?}");
        let (least, most) = (Duration::from_secs(1), Duration::from_secs(10));
        assert!(waited >= least && waited < most, "{waited:?}");

        let other = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let (accepted, connected) = tokio::join!(
            other.accept(),
            TcpStream::connect(other.local_addr().unwrap())
        );
        let _peer = accepted.unwrap();
        let released = crate::pool::PooledBackendConn {
            stream: crate::backend::Stream::Plain(connected.unwrap()),
            slot: None,
            tenant_slot: None,
            backend_key: None,
            peer: None,
            settings: crate::pool::ParkedSettings::default(),
            opened_at: std::time::Instant::now(),
        };
        let key = ProxyServer::pool_key_for(&addr, &session).await;
        let pool = server.state.backend_pool.as_ref().unwrap();
        let ((node, _), parked) = tokio::join!(
            timed_replacement(&server, &cfg, &session, &mut conns),
            async {
                tokio::time::sleep(Duration::from_millis(200)).await;
                pool.checkin_backend_capped(&key, released, 4)
            }
        );
        assert!(parked);
        assert_eq!(node.unwrap(), addr);
        assert!(conns.contains_key(&addr));
    }

    /// A primary restarted after a crash refuses every login until its own
    /// recovery is done. The session waits for it up to the deadline.
    #[cfg(feature = "pool-modes")]
    #[tokio::test]
    async fn a_primary_that_is_starting_up_is_waited_for() {
        let backend = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = backend.local_addr().unwrap().to_string();
        let refused = Arc::new(std::sync::atomic::AtomicU32::new(0));
        let count = Arc::clone(&refused);
        tokio::spawn(async move {
            let mut served = Vec::new();
            while let Ok((mut s, _)) = backend.accept().await {
                let len = s.read_u32().await.unwrap() as usize;
                s.read_exact(&mut vec![0u8; len - 4]).await.unwrap();
                let answer = if len == 8 {
                    b"N".to_vec() // The SSLRequest of a health check.
                } else if count.load(Ordering::Relaxed) < 2 {
                    count.fetch_add(1, Ordering::Relaxed);
                    wire(
                        b'E',
                        b"SFATAL\0C57P03\0Mthe database system is starting up\0\0",
                    )
                } else {
                    [wire(b'R', &[0; 4]), wire(b'Z', b"I")].concat()
                };
                s.write_all(&answer).await.unwrap();
                served.push(s);
            }
        });
        let mut cfg = ProxyConfig::default();
        cfg.add_node(&addr, "primary").unwrap();
        cfg.health.success_threshold = 1;
        let server = ProxyServer::new(cfg.clone()).unwrap();
        let (state, node) = (Arc::clone(&server.state), addr.clone());
        let health_checks = tokio::spawn(async move {
            loop {
                ProxyServer::probe_node_now(&state, &node).await;
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        });
        let session = ClientSession::new_for_test();
        let mut conns = ConnMap::default();
        let (node, waited) = timed_replacement(&server, &cfg, &session, &mut conns).await;
        health_checks.abort();
        assert_eq!(node.unwrap(), addr, "after {waited:?}");
        assert_eq!(refused.load(Ordering::Relaxed), 2);
        assert!(conns.contains_key(&addr));
    }

    /// `failover_duration` counts every recovery once, also those that end
    /// the session: it was closed at once, or no replacement was found.
    #[tokio::test]
    async fn a_recovery_that_ends_the_session_is_timed_once() {
        use tokio::io::AsyncReadExt;
        use tokio::net::TcpListener;

        let mut cfg = ProxyConfig::default();
        cfg.add_node("127.0.0.1:1", "primary").unwrap();
        let server = ProxyServer::new(cfg.clone()).unwrap();
        // No node to move to, and no time to wait for one.
        cfg.nodes.clear();
        cfg.write_timeout_secs = 0;
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let q = Message::new(
            MessageType::Query,
            bytes::BytesMut::from(&b"INSERT INTO t VALUES (7)\0"[..]),
        );
        let (whole, raw) = (
            ResponseProgress::default(),
            ResponseProgress {
                raw: true,
                ..ResponseProgress::default()
            },
        );
        for (recoveries, (phase, progress, copying, told)) in (1..).zip([
            (FaultPhase::OutcomeUnknown, raw, false, ""),
            (FaultPhase::OutcomeUnknown, whole, true, "during COPY"),
            (FaultPhase::OutcomeUnknown, whole, false, "08007"),
            (FaultPhase::NotDelivered, whole, false, "08006"),
        ]) {
            let (accepted, connected) = tokio::join!(listener.accept(), TcpStream::connect(addr));
            let mut client = ClientStream::Plain(accepted.unwrap().0);
            let session = ClientSession::new_for_test();
            session.copy_in_progress.store(copying, Ordering::Relaxed);
            let end = ProxyServer::tr_handle_fault(
                TrRecovery {
                    client: &mut client,
                    conns: &mut ConnMap::default(),
                    current_node: &mut Some("dead:5432".to_string()),
                    tr: &mut TrSession::new(TrMode::Session),
                    cycle_node: None,
                    registry: &HashMap::new(),
                    session: &session,
                    state: &server.state,
                    config: &cfg,
                },
                BackendFault {
                    node: "dead:5432".to_string(),
                    phase,
                    progress,
                    kind: None,
                    class: crate::FailureClass::NodeFault,
                    error: "backend connection closed while the session was idle".to_string(),
                },
                InFlight::Simple(&q),
            )
            .await
            .unwrap();
            assert!(end.is_none(), "{told}");
            drop(client);
            let mut received = Vec::new();
            connected.unwrap().read_to_end(&mut received).await.unwrap();
            assert_eq!(received.is_empty(), told.is_empty());
            let received = String::from_utf8_lossy(&received);
            assert!(received.contains(told), "{received}");
            let timed = server.state.latency.failover_duration.snapshot();
            assert_eq!(timed.count(), recoveries, "{told}");
        }
    }

    async fn read_simple_query(s: &mut TcpStream) -> String {
        use tokio::io::AsyncReadExt;
        let mut hdr = [0u8; 5];
        s.read_exact(&mut hdr).await.unwrap();
        assert_eq!(hdr[0], b'Q');
        let len = u32::from_be_bytes([hdr[1], hdr[2], hdr[3], hdr[4]]) as usize;
        let mut body = vec![0u8; len - 4];
        s.read_exact(&mut body).await.unwrap();
        String::from_utf8_lossy(&body[..body.len().saturating_sub(1)]).to_string()
    }

    #[tokio::test]
    async fn px_s01_unpopulated_temp_table_restores_across_failover() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let repl_addr = listener.local_addr().unwrap().to_string();
        let backend_task = tokio::spawn(async move {
            let (mut s, _) = listener.accept().await.unwrap();
            let mut len_buf = [0u8; 4];
            s.read_exact(&mut len_buf).await.unwrap();
            let startup_len = u32::from_be_bytes(len_buf) as usize;
            let mut startup_body = vec![0u8; startup_len - 4];
            s.read_exact(&mut startup_body).await.unwrap();
            s.write_all(&[wire(b'R', &0u32.to_be_bytes()), wire(b'Z', b"I")].concat())
                .await
                .unwrap();

            let q1 = read_simple_query(&mut s).await;
            assert_eq!(q1, "CREATE TEMP TABLE tmp_items (id int)");
            s.write_all(&[wire(b'C', b"CREATE TABLE\0"), wire(b'Z', b"I")].concat())
                .await
                .unwrap();

            let q2 = read_simple_query(&mut s).await;
            assert_eq!(q2, "SELECT 7");
            s.write_all(&[wire(b'C', b"SELECT 1\0"), wire(b'Z', b"I")].concat())
                .await
                .unwrap();
        });

        let mut cfg = ProxyConfig::default();
        cfg.add_node(&repl_addr, "primary").unwrap();
        cfg.tr.restore_temp_tables = true;
        let server = ProxyServer::new(cfg.clone()).unwrap();
        let session = ClientSession::new_for_test();
        let mut conns = ConnMap::default();
        let mut current_node = Some("dead:5432".to_string());
        let mut tr = TrSession::with_tr_config(TrMode::Select, &cfg.tr);
        let registry = HashMap::new();

        let ddl = "CREATE TEMP TABLE tmp_items (id int)";
        tr.bound
            .apply(super::session_bound::text_effect(ddl), b'I', b'I', false);
        ProxyServer::tr_note_session_objects(
            &mut tr,
            ddl,
            crate::sql_text::VolatileScan::builtin(),
            b'I',
            b'I',
            false,
        );

        let client_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let client_addr = client_listener.local_addr().unwrap();
        let (accepted, connected) =
            tokio::join!(client_listener.accept(), TcpStream::connect(client_addr));
        let (client_sock, mut client_peer) = (accepted.unwrap().0, connected.unwrap());
        let mut client = ClientStream::Plain(client_sock);

        let q = Message::new(
            MessageType::Query,
            bytes::BytesMut::from(&b"SELECT 7\0"[..]),
        );
        let res = ProxyServer::tr_handle_fault(
            TrRecovery {
                client: &mut client,
                conns: &mut conns,
                current_node: &mut current_node,
                tr: &mut tr,
                cycle_node: None,
                registry: &registry,
                session: &session,
                state: &server.state,
                config: &cfg,
            },
            BackendFault {
                node: "dead:5432".to_string(),
                phase: FaultPhase::NotDelivered,
                progress: ResponseProgress::default(),
                kind: None,
                class: crate::FailureClass::NodeFault,
                error: "backend connection closed while the session was idle".to_string(),
            },
            InFlight::Simple(&q),
        )
        .await
        .unwrap()
        .expect("session continues via Reexecute after recreating empty temp table");

        assert_eq!(res.0.as_deref(), Some(repl_addr.as_str()));
        drop(client);
        let mut received = Vec::new();
        client_peer.read_to_end(&mut received).await.unwrap();
        assert_eq!(
            received,
            [wire(b'C', b"SELECT 1\0"), wire(b'Z', b"I")].concat()
        );
        backend_task.await.unwrap();
    }

    #[test]
    fn px_s01_populated_temp_table_and_volatile_cursor_fail_closed() {
        let cfg = crate::config::TrConfig {
            restore_temp_tables: true,
            restore_cursors: true,
            max_cursors_per_session: 16,
        };

        let mut tr_temp = TrSession::with_tr_config(TrMode::Transaction, &cfg);
        let ddl = "CREATE TEMP TABLE tmp_items (id int)";
        tr_temp
            .bound
            .apply(super::session_bound::text_effect(ddl), b'I', b'I', false);
        ProxyServer::tr_note_session_objects(
            &mut tr_temp,
            ddl,
            crate::sql_text::VolatileScan::builtin(),
            b'I',
            b'I',
            false,
        );
        assert!(ProxyServer::tr_restore_preflight(&tr_temp, false).is_ok());

        let ins = "INSERT INTO tmp_items VALUES (1)";
        tr_temp
            .bound
            .apply(super::session_bound::text_effect(ins), b'I', b'I', false);
        ProxyServer::tr_note_session_objects(
            &mut tr_temp,
            ins,
            crate::sql_text::VolatileScan::builtin(),
            b'I',
            b'I',
            false,
        );
        assert!(ProxyServer::tr_restore_preflight(&tr_temp, false).is_err());

        let mut tr_cur = TrSession::with_tr_config(TrMode::Transaction, &cfg);
        let decl = "DECLARE c CURSOR WITH HOLD FOR SELECT id FROM items ORDER BY id";
        tr_cur
            .bound
            .apply(super::session_bound::text_effect(decl), b'I', b'I', false);
        ProxyServer::tr_note_session_objects(
            &mut tr_cur,
            decl,
            crate::sql_text::VolatileScan::builtin(),
            b'I',
            b'I',
            false,
        );
        ProxyServer::tr_note_session_objects(
            &mut tr_cur,
            "FETCH FORWARD 2 FROM c",
            crate::sql_text::VolatileScan::builtin(),
            b'I',
            b'I',
            false,
        );
        assert!(ProxyServer::tr_restore_preflight(&tr_cur, false).is_ok());
        assert_eq!(
            ProxyServer::tr_session_object_restore_statements(&tr_cur, false).unwrap(),
            vec![
                "DECLARE \"c\" NO SCROLL CURSOR WITH HOLD FOR SELECT id FROM items ORDER BY id",
                "MOVE FORWARD 2 IN \"c\"",
            ]
        );

        let mut tr_vol = TrSession::with_tr_config(TrMode::Transaction, &cfg);
        let vol_decl = "DECLARE vc CURSOR WITH HOLD FOR SELECT random()";
        tr_vol.bound.apply(
            super::session_bound::text_effect(vol_decl),
            b'I',
            b'I',
            false,
        );
        ProxyServer::tr_note_session_objects(
            &mut tr_vol,
            vol_decl,
            crate::sql_text::VolatileScan::builtin(),
            b'I',
            b'I',
            false,
        );
        assert!(ProxyServer::tr_restore_preflight(&tr_vol, false).is_err());
    }
}
