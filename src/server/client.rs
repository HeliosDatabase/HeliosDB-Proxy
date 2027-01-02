use super::*;

use crate::tenant_slots::{QueryHold, QueryWait, TenantBudget, TenantQueryRefusal};

/// What the name of every function taking a session-level advisory lock
/// contains (`pg_advisory_lock`, `pg_try_advisory_lock_shared`, ...): the
/// cheap prefilter of [`ProxyServer::takes_session_lock`], before its
/// whole-word match.
const SESSION_LOCK_STEM: &str = "advisory_lock";

/// How the slow path of a tenant's active-query gate ended (ac858d61400b).
pub(super) enum QueryGateWait<'g> {
    /// A permit came free (`true`: after a wait).
    Admitted(tokio::sync::SemaphorePermit<'g>, bool),
    /// A single-statement simple-protocol `COMMIT PREPARED` /
    /// `ROLLBACK PREPARED`: runs without a permit.
    Exempt,
    /// No permit within `active_query_wait_ms`: 53300.
    Refused(TenantQueryRefusal),
    /// A CancelRequest named the session during the slow path (the wait, or
    /// the parking before it): 57014.
    Cancelled,
    /// The client went away during the wait: the session ends.
    ClientGone,
}

/// What the slow path of the active-query gate works with: the session's
/// client stream and read buffer (bytes that arrive during a wait are kept),
/// its backend connections (parked before a wait, probed after one) and the
/// loop state a probe that finds the backend gone updates.
pub(super) struct GateCtx<'a, 'g> {
    pub(super) gate: &'g TenantBudget,
    pub(super) client: &'a mut ClientStream,
    pub(super) buffer: &'a mut BytesMut,
    pub(super) conns: &'a mut ConnMap,
    pub(super) tr: &'a mut TrSession,
    /// The session's home node and current node.
    pub(super) nodes: [&'a mut Option<String>; 2],
    /// The node whose connection holds the session's open extended cycle,
    /// when one is open (see `park_idle_conns`).
    pub(super) cycle_node: Option<&'a str>,
    pub(super) offload_on: bool,
    pub(super) session: &'a Arc<ClientSession>,
    pub(super) state: &'a Arc<ServerState>,
    pub(super) config: &'a ProxyConfig,
}

/// The query-loop state of one session that outlives every exit from the
/// loop (`ProxyServer::client_loop`): its cached backend connections, its TR
/// state (the open extended cycle among it), the node holding that cycle,
/// and its hold on its tenant's active-query cap. Dropped in that order, so
/// the permit returns after the connections close.
pub(super) struct SessionHeld<'a> {
    pub(super) conns: ConnMap,
    pub(super) tr: Box<TrSession>,
    pub(super) cycle_node: Option<String>,
    pub(super) hold: Option<QueryHold<'a>>,
}

/// Cold undo buffers for `Parse` frames received during `tr.tx_aborted`
/// emulation, heap-allocated only when a failover leaves the transaction
/// aborted so steady-state sessions keep only an 8-byte `Option<Box<_>>`.
#[derive(Default)]
struct AbortedTxUndo {
    registry: Vec<(String, Option<bytes::Bytes>)>,
    #[cfg(feature = "edge-proxy")]
    edge: Vec<(String, Option<Option<Vec<String>>>)>,
    facts: Vec<(String, Option<Arc<PreparedStmtFacts>>)>,
    unnamed_facts: Option<Option<Arc<PreparedStmtFacts>>>,
    unnamed_parse: Option<Option<(bytes::Bytes, bytes::Bytes)>>,
}

/// What the session's open extended cycle does to its session-level advisory
/// locks with a statement that releases them all (`pg_advisory_unlock_all()`,
/// `DISCARD ALL`). Such a statement runs at an Execute of the portal bound to
/// it, not at its Bind, and the session's tally of completions tells whether
/// it succeeded. PostgreSQL releases the locks then and there, whatever
/// becomes of the rest of the cycle.
#[derive(Default)]
struct CycleUnlocks {
    /// The portals bound to such a statement and not executed yet.
    portals: Vec<String>,
    /// The cycle's Executes, and how many of them its backend was sent.
    executes: u32,
    sent: u32,
    /// The first Execute that runs such a statement, from 1 (0: none does).
    first: u32,
}

impl CycleUnlocks {
    /// A Bind, of a statement that `releases` the locks or of another one.
    /// Portals beyond `cap` are not followed: their unlock does not count.
    fn on_bind(&mut self, payload: &[u8], releases: bool, cap: usize) {
        let Ok(portal) = std::str::from_utf8(ProxyServer::leading_cstring(payload)) else {
            return;
        };
        if releases {
            ProxyServer::remember_batch_name(&mut self.portals, portal, cap);
        } else {
            ProxyServer::forget_batch_close(&mut self.portals, portal);
        }
    }

    /// An Execute. A portal executed a second time runs nothing anew.
    fn on_execute(&mut self, payload: &[u8]) {
        self.executes += 1;
        let portal = ProxyServer::leading_cstring(payload);
        if let Some(i) = self.portals.iter().position(|p| p.as_bytes() == portal) {
            self.portals.swap_remove(i);
            if self.first == 0 {
                self.first = self.executes;
            }
        }
    }

    /// The batch that ends here was sent to the backend, or dropped before
    /// it. One that also takes such a lock is taken to leave it held.
    fn on_boundary(&mut self, sent: bool, takes_locks: bool) {
        if sent {
            self.sent = self.executes;
        } else {
            self.executes = self.sent;
            self.portals.clear();
        }
        if takes_locks || self.first > self.sent {
            self.first = 0;
        }
    }

    /// Whether such a statement succeeded, once the cycle's Sync is answered.
    fn succeeded(&self, session: &ClientSession) -> bool {
        self.first != 0
            && match ProxyServer::tally(session) {
                (Some(completed), _) => completed >= self.first,
                // Not every answer was counted: only a cycle that ended
                // without an error proves it.
                (None, _) => {
                    !session.cycle_errored.load(Ordering::Relaxed)
                        && !session.copy_in_progress.load(Ordering::Relaxed)
                }
            }
    }

    /// A simple Query ended the cycle: whether such a statement had succeeded
    /// in it. PostgreSQL skips a Query behind an error, so an answered one
    /// proves that everything sent before it succeeded. What the client has
    /// not flushed yet runs after the Query, as a cycle of its own.
    fn ended_by_query(&mut self) -> bool {
        let succeeded = self.first != 0 && self.first <= self.sent;
        self.first = self.first.saturating_sub(self.sent);
        self.executes -= self.sent;
        self.sent = 0;
        succeeded
    }
}

/// The refusal of a transaction block under statement pooling.
const STATEMENT_POOLING_TRANSACTION: &str =
    "transaction blocks are not allowed in statement pooling mode ([pool_mode] mode = \
     \"statement\"): every statement runs on its own; use transaction pooling for \
     transactions";

/// Where a `COMMIT PREPARED` / `ROLLBACK PREPARED` that found its tenant's
/// active-query cap full is, in the one cycle shape that proves it runs
/// nothing else ([`ProxyServer::tenant_gate_exempt`]): the statement Parsed
/// unnamed in the cycle (no declared parameter types) or a registered named
/// one, bound to the unnamed portal with no parameter (result format codes,
/// which a utility statement ignores, may be given), optionally described,
/// executed once without a row limit, then `Sync`. Such a cycle runs past the
/// cap: it can only release prepared-transaction locks that permit holders
/// may be blocked on. PostgreSQL accepts no parameter in these statements, so
/// there is no parameterised form. The statement is read after the statement
/// hooks, as it will run.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum CompletionStep {
    /// After the unnamed `Parse("", _)`: an optional statement
    /// `Describe('S', "")` or its `Bind("", "")`.
    DescribeStmtOrBind,
    /// After `Describe('S', "")`: its `Bind("", "")`.
    Bind,
    /// After the `Bind`: a `Describe` of the portal, or the `Execute`.
    DescribeOrExecute,
    /// After the `Describe`: the `Execute`.
    Execute,
    /// After the `Execute`: the `Sync`.
    Sync,
    /// The `Sync` arrived: proven.
    Done,
}

impl CompletionStep {
    /// The candidate a cycle's first message starts for `predicate`, if it
    /// starts one. Supports unnamed `Parse`s (with optional statement
    /// `Describe`) and `Bind`s of registered named statements.
    pub(super) fn start_with<F>(
        msg: &Message,
        registry: &HashMap<String, bytes::Bytes>,
        predicate: F,
    ) -> Option<Self>
    where
        F: FnOnce(&str) -> bool,
    {
        match msg.msg_type {
            MessageType::Parse => {
                let (name, text) = ProxyServer::parse_name_and_text(&msg.payload)?;
                let declared = msg.payload.get(name.len() + text.len() + 2..)?;
                (name.is_empty() && declared == [0, 0] && Self::exempt_bytes(text, predicate))
                    .then_some(Self::DescribeStmtOrBind)
            }
            MessageType::Bind => {
                // A registered named statement; the text of an unnamed one
                // Parsed in an earlier cycle is not guaranteed across pooled
                // connections or prior partial cycles.
                let stmt = Self::unnamed_portal_bind(&msg.payload)?;
                let parse =
                    registry.get(std::str::from_utf8(stmt).ok().filter(|s| !s.is_empty())?)?;
                Self::exempt_bytes(ProxyServer::parse_msg_sql_bytes(parse)?, predicate)
                    .then_some(Self::DescribeOrExecute)
            }
            _ => None,
        }
    }

    /// The candidate a cycle's first message starts for the tenant
    /// active-query gate (`COMMIT PREPARED` / `ROLLBACK PREPARED`).
    pub(super) fn start(msg: &Message, registry: &HashMap<String, bytes::Bytes>) -> Option<Self> {
        Self::start_with(msg, registry, ProxyServer::tenant_gate_exempt)
    }

    /// The step after `msg`, `None` when `msg` does not continue the shape.
    pub(super) fn next(self, msg: &Message) -> Option<Self> {
        match (self, &msg.msg_type) {
            (Self::DescribeStmtOrBind, MessageType::Describe) => {
                (msg.payload.as_ref() == b"S\0").then_some(Self::Bind)
            }
            (Self::DescribeStmtOrBind | Self::Bind, MessageType::Bind) => {
                Self::unnamed_portal_bind(&msg.payload)
                    .filter(|stmt| stmt.is_empty())
                    .map(|_| Self::DescribeOrExecute)
            }
            (Self::DescribeOrExecute, MessageType::Describe) => {
                (msg.payload.as_ref() == b"P\0").then_some(Self::Execute)
            }
            (Self::DescribeOrExecute | Self::Execute, MessageType::Execute) => {
                (msg.payload.as_ref() == [0; 5]).then_some(Self::Sync)
            }
            (Self::Sync, MessageType::Sync) => msg.payload.is_empty().then_some(Self::Done),
            _ => None,
        }
    }

    /// Prove a raw wire batch (with optional held-aside `Parse` frame) matches
    /// the standalone single-statement completion shape for `predicate`.
    #[cfg(any(feature = "rate-limiting", test))]
    pub(super) fn prove_wire<F>(
        batch: &[u8],
        held_parse: Option<&[u8]>,
        registry: &HashMap<String, bytes::Bytes>,
        predicate: F,
    ) -> bool
    where
        F: FnOnce(&str) -> bool,
    {
        fn next_wire_msg(input: &mut &[u8]) -> Option<Message> {
            let (&tag, rest) = input.split_first()?;
            let len = u32::from_be_bytes(rest.get(..4)?.try_into().ok()?) as usize;
            if len < 4 {
                return None;
            }
            let (whole, left) = rest.split_at_checked(len)?;
            *input = left;
            let msg_type = match tag {
                b'P' => MessageType::Parse,
                b'B' => MessageType::Bind,
                b'D' => MessageType::Describe,
                b'E' => MessageType::Execute,
                b'S' => MessageType::Sync,
                _ => return None,
            };
            Some(Message::new(msg_type, BytesMut::from(&whole[4..])))
        }

        let mut rest = batch;
        let mut step = if let Some(mut held) = held_parse {
            let Some(first) = next_wire_msg(&mut held) else {
                return false;
            };
            if !held.is_empty() {
                return false;
            }
            Self::start_with(&first, registry, predicate)
        } else {
            let Some(first) = next_wire_msg(&mut rest) else {
                return false;
            };
            Self::start_with(&first, registry, predicate)
        };
        while !rest.is_empty() {
            let Some(cur) = step else {
                return false;
            };
            let Some(msg) = next_wire_msg(&mut rest) else {
                return false;
            };
            step = cur.next(&msg);
        }
        matches!(step, Some(Self::Done))
    }

    fn exempt_bytes<F>(text: &[u8], predicate: F) -> bool
    where
        F: FnOnce(&str) -> bool,
    {
        std::str::from_utf8(text).is_ok_and(|sql| !sql.contains('\\') && predicate(sql))
    }

    /// The statement a `Bind` binds to the unnamed portal with no parameter
    /// format code and no parameter value, its result format codes each text
    /// or binary; `None` for any other `Bind`.
    fn unnamed_portal_bind(payload: &[u8]) -> Option<&[u8]> {
        let portal_end = memchr::memchr(0, payload)?;
        if portal_end != 0 {
            return None;
        }
        let rest = &payload[1..];
        let stmt_end = memchr::memchr(0, rest)?;
        let after = rest[stmt_end + 1..].strip_prefix(&[0, 0, 0, 0])?;
        let (count, codes) = after.split_first_chunk::<2>()?;
        let count = usize::from(u16::from_be_bytes(*count));
        (codes.len() == 2 * count && codes.chunks(2).all(|c| c == [0, 0] || c == [0, 1]))
            .then_some(&rest[..stmt_end])
    }
}

impl ProxyServer {
    #[cfg(feature = "oads")]
    #[inline(never)]
    async fn run_oads_simple_query(
        stream: &mut ClientStream,
        msg: Message,
        query_end: usize,
        state: &Arc<ServerState>,
        session: &Arc<ClientSession>,
    ) -> Result<(Message, usize, bool)> {
        let Some(reg) = state.load_oads() else {
            return Ok((msg, query_end, false));
        };
        let rfq_status = session.last_rfq_status.load(Ordering::Relaxed);
        let Some(sql_str) = std::str::from_utf8(&msg.payload[..query_end]).ok() else {
            return Ok((msg, query_end, false));
        };
        if let Some(guc) = crate::oads::maybe_handle_oads_guc(sql_str, session.oads_session()) {
            let bytes = match guc {
                crate::oads::OadsGucOutcome::Reply(synth) => synth.encode_pg_wire(rfq_status),
                crate::oads::OadsGucOutcome::Refuse(refusal) => {
                    refusal.encode_pg_error("ERROR", Some(rfq_status))
                }
            };
            stream
                .write_all(&bytes)
                .await
                .map_err(|e| ProxyError::client_error(format!("Client write error: {e}")))?;
            state
                .metrics
                .bytes_sent
                .fetch_add(bytes.len() as u64, Ordering::Relaxed);
            return Ok((msg, query_end, true));
        }
        if !reg.has_query_pipeline() {
            return Ok((msg, query_end, false));
        }
        let ctx = session
            .oads_session()
            .request_context(crate::oads::OadsProtocol::PgSimple, HashMap::new());
        let (action, exec) = reg.run_pre_query_pipeline(&ctx, sql_str).await;
        match action {
            crate::oads::OadsPreQueryAction::Refuse(refusal) => {
                let bytes = refusal.encode_pg_error("ERROR", Some(rfq_status));
                stream
                    .write_all(&bytes)
                    .await
                    .map_err(|e| ProxyError::client_error(format!("Client write error: {e}")))?;
                state
                    .metrics
                    .bytes_sent
                    .fetch_add(bytes.len() as u64, Ordering::Relaxed);
                Ok((msg, query_end, true))
            }
            crate::oads::OadsPreQueryAction::Reply(synth) => {
                let bytes = synth.encode_pg_wire(rfq_status);
                stream
                    .write_all(&bytes)
                    .await
                    .map_err(|e| ProxyError::client_error(format!("Client write error: {e}")))?;
                state
                    .metrics
                    .bytes_sent
                    .fetch_add(bytes.len() as u64, Ordering::Relaxed);
                let outcome = crate::oads::OadsQueryOutcome {
                    sql: exec.effective_sql.clone(),
                    tables: exec.tables.clone(),
                    command_tag: synth.command_tag.clone(),
                    rows: synth.rows.len() as u64,
                    elapsed_us: 0,
                    lsn: state.latest_primary_lsn.load(Ordering::Acquire),
                    error: None,
                };
                let _ = reg.finish_query_pipeline(&ctx, exec, &outcome).await;
                Ok((msg, query_end, true))
            }
            crate::oads::OadsPreQueryAction::Rewrite(new_sql) => {
                session
                    .oads_session()
                    .set_current_statement(exec.effective_sql.clone(), exec.tables.clone());
                *session.oads_session().active_exec.write() = Some(exec);
                session.tr_replay_tainted.store(true, Ordering::Relaxed);
                let mut payload = BytesMut::with_capacity(new_sql.len() + 1);
                payload.extend_from_slice(new_sql.as_bytes());
                payload.put_u8(0);
                let new_end = new_sql.len();
                Ok((Message::new(MessageType::Query, payload), new_end, false))
            }
            crate::oads::OadsPreQueryAction::RouteBranch(branch) => {
                *session.oads_session().pending_branch.write() = Some(branch);
                session
                    .oads_session()
                    .set_current_statement(exec.effective_sql.clone(), exec.tables.clone());
                *session.oads_session().active_exec.write() = Some(exec);
                Ok((msg, query_end, false))
            }
            crate::oads::OadsPreQueryAction::Forward => {
                if Self::is_write_query(&exec.effective_sql) {
                    reg.invalidate_sem_cache_tables(&exec.tables);
                }
                session
                    .oads_session()
                    .set_current_statement(exec.effective_sql.clone(), exec.tables.clone());
                *session.oads_session().active_exec.write() = Some(exec);
                Ok((msg, query_end, false))
            }
        }
    }
    /// Claim and restore a migrated session (tracked GUCs + `min_lsn`) on
    /// reconnect, and register this live session for future `SIGUSR2` drain
    /// handoffs. Kept out-of-line so disabled sessions incur zero frame growth.
    #[inline(never)]
    async fn session_migrate_on_connect(
        sm: &Arc<crate::session_migrate::SessionMigrate>,
        session: &Arc<ClientSession>,
        state: &Arc<ServerState>,
        current_node_ref: Option<&str>,
        conns: &mut ConnMap,
    ) -> Vec<String> {
        let (user, database, resume_sid) = {
            let mut vars = session.variables.write().await;
            let resume_sid = vars
                .remove("__helios.resume_session_id")
                .and_then(|s| uuid::Uuid::parse_str(&s).ok());
            (
                session
                    .verified_user_id()
                    .map(str::to_owned)
                    .or_else(|| vars.get("user").cloned())
                    .unwrap_or_default(),
                vars.get("database").cloned().unwrap_or_default(),
                resume_sid,
            )
        };
        let mut restored_gucs = Vec::new();
        if let Some(sid) = resume_sid {
            if let Some((migrated, min_lsn)) = sm.take_received_session(&sid, &user, &database) {
                if min_lsn > 0 {
                    session
                        .required_min_lsn
                        .fetch_max(min_lsn, Ordering::AcqRel);
                    session.explicit_min_lsn.store(true, Ordering::Release);
                }
                if !migrated.guc_statements.is_empty() {
                    if let Some(node) = current_node_ref {
                        if let Some(bc) = conns.get_mut(node) {
                            let wt = state.limits.backend_write_timeout;
                            let rt = state.limits.backend_read_timeout;
                            let mf = state.limits.max_backend_frame_bytes;
                            if let Err(e) = Self::tr_restore_session_state(
                                &mut bc.stream,
                                &migrated.guc_statements,
                                wt,
                                rt,
                                mf,
                            )
                            .await
                            {
                                tracing::warn!(
                                    session_id = %session.id,
                                    source_session_id = %sid,
                                    error = %e,
                                    "could not replay migrated session GUCs on reconnect"
                                );
                            } else {
                                restored_gucs = migrated.guc_statements;
                            }
                        } else {
                            restored_gucs = migrated.guc_statements;
                        }
                    } else {
                        restored_gucs = migrated.guc_statements;
                    }
                }
            }
        }
        let node_id = current_node_ref
            .map(crate::journal_capture::node_id_for_backend)
            .unwrap_or_default();
        let mut reg_state =
            crate::session_migrate::SessionState::new(session.id, user, database, node_id);
        reg_state.guc_statements = restored_gucs.clone();
        let _ = sm.register_session(reg_state).await;
        restored_gucs
    }

    /// PostgreSQL `ErrorResponse` bytes for a connection refused because the
    /// `[limits] max_client_connections` cap is saturated.
    ///
    /// SQLSTATE `53300` (`too_many_connections`) with PostgreSQL's own severity
    /// and wording (`FATAL`, `sorry, too many clients already`), so an
    /// off-the-shelf driver marks the connection dead and reports the same
    /// condition it would report against a PostgreSQL server at
    /// `max_connections` instead of seeing a bare TCP reset. Factored out so it
    /// can be asserted on without a socket.
    pub(super) fn over_capacity_error_bytes() -> Vec<u8> {
        Self::create_fatal_response("53300", "sorry, too many clients already")
    }

    /// Admission control for a client connection whose first startup-phase
    /// message has just been classified.
    ///
    /// `Ok(slot)` admits the connection (`None` = no cap configured, the
    /// default); `Err(())` means the cap is saturated and the caller must
    /// answer with [`Self::over_capacity_error_bytes`] and close.
    ///
    /// A `CancelRequest` NEVER consumes a slot: it always arrives as its own
    /// throwaway connection, it is answered without ever becoming a session,
    /// and refusing it would make query cancellation impossible exactly when
    /// the proxy is saturated — PostgreSQL likewise handles cancels in the
    /// postmaster without taking a `max_connections` slot.
    pub(super) async fn admit_client_slot_packet(
        state: &Arc<ServerState>,
        first: &StartupPacket,
    ) -> std::result::Result<Option<tokio::sync::OwnedSemaphorePermit>, ()> {
        Self::admit_client_slot_inner(state, matches!(first, StartupPacket::CancelRequest(_))).await
    }

    #[allow(dead_code)]
    pub(super) async fn admit_client_slot(
        state: &Arc<ServerState>,
        first: &StartupMessage,
    ) -> std::result::Result<Option<tokio::sync::OwnedSemaphorePermit>, ()> {
        Self::admit_client_slot_inner(state, matches!(first, StartupMessage::CancelRequest { .. }))
            .await
    }

    async fn admit_client_slot_inner(
        state: &Arc<ServerState>,
        is_cancel: bool,
    ) -> std::result::Result<Option<tokio::sync::OwnedSemaphorePermit>, ()> {
        if is_cancel {
            return Ok(None);
        }
        let Some(sem) = state.client_slots.as_ref() else {
            return Ok(None);
        };
        match state.limits.client_admission_wait {
            // Pre-H-05 behaviour: refuse immediately at the cap.
            None => match Arc::clone(sem).try_acquire_owned() {
                Ok(permit) => Ok(Some(permit)),
                Err(_) => {
                    state
                        .metrics
                        .connections_rejected
                        .fetch_add(1, Ordering::Relaxed);
                    Err(())
                }
            },
            // Bounded fair queue (H-05): wait up to the configured budget for
            // a permit before refusing, so a reconnect burst is absorbed
            // instead of answered with a wall of 53300s.
            Some(wait) => match Arc::clone(sem).try_acquire_owned() {
                Ok(permit) => Ok(Some(permit)),
                Err(tokio::sync::TryAcquireError::NoPermits) => {
                    state
                        .metrics
                        .admission_waited
                        .fetch_add(1, Ordering::Relaxed);
                    let waiting = std::time::Instant::now();
                    state
                        .metrics
                        .admission_queue_depth
                        .fetch_add(1, Ordering::Relaxed);
                    let acquired =
                        tokio::time::timeout(wait, Arc::clone(sem).acquire_owned()).await;
                    state
                        .metrics
                        .admission_queue_depth
                        .fetch_sub(1, Ordering::Relaxed);
                    state.latency.admission_wait.record(waiting.elapsed());
                    match acquired {
                        Ok(Ok(permit)) => Ok(Some(permit)),
                        _ => {
                            state
                                .metrics
                                .admission_timeouts
                                .fetch_add(1, Ordering::Relaxed);
                            state
                                .metrics
                                .connections_rejected
                                .fetch_add(1, Ordering::Relaxed);
                            Err(())
                        }
                    }
                }
                Err(tokio::sync::TryAcquireError::Closed) => {
                    state
                        .metrics
                        .connections_rejected
                        .fetch_add(1, Ordering::Relaxed);
                    Err(())
                }
            },
        }
    }

    /// Tell a client the proxy is at its connection cap, then close the stream.
    ///
    /// Bounded by the configured client write timeout, so a client that never
    /// reads cannot pin this task and the session slot it is being refused:
    /// worst case the frame is dropped and the connection closed anyway.
    pub(super) async fn refuse_over_capacity(stream: &mut ClientStream, write_timeout: Duration) {
        Self::refuse_with(stream, &Self::over_capacity_error_bytes(), write_timeout).await;
    }

    /// Send `msg` (a FATAL `ErrorResponse`) and close, bounded like
    /// [`Self::refuse_over_capacity`].
    pub(super) async fn refuse_with(
        stream: &mut ClientStream,
        msg: &[u8],
        write_timeout: Duration,
    ) {
        let _ = tokio::time::timeout(write_timeout, async {
            let _ = stream.write_all(msg).await;
            let _ = stream.flush().await;
            let _ = stream.shutdown().await;
        })
        .await;
    }

    /// Per-tenant admission (H-05): take the session's slot under its
    /// tenant's client cap, read from the startup packet, before the
    /// process-wide slot, so sessions queued at their tenant's cap never hold
    /// process-wide capacity. Waits like [`Self::admit_client_slot`]
    /// (`[limits] client_admission_wait_secs`). `Ok(None)`: no cap applies
    /// (no capped tenant named, a `CancelRequest`, or no `multi-tenancy`).
    pub(super) async fn admit_tenant_slot_packet(
        state: &Arc<ServerState>,
        first: &StartupPacket,
    ) -> std::result::Result<
        Option<tokio::sync::OwnedSemaphorePermit>,
        crate::tenant_slots::TenantRefusal,
    > {
        let params = match first {
            StartupPacket::Startup { params, .. } => Some(params),
            _ => None,
        };
        Self::admit_tenant_slot_params(state, params).await
    }

    #[allow(dead_code)]
    pub(super) async fn admit_tenant_slot(
        state: &Arc<ServerState>,
        first: &StartupMessage,
    ) -> std::result::Result<
        Option<tokio::sync::OwnedSemaphorePermit>,
        crate::tenant_slots::TenantRefusal,
    > {
        let params = match first {
            StartupMessage::Startup { params, .. } => Some(params),
            _ => None,
        };
        Self::admit_tenant_slot_params(state, params).await
    }

    async fn admit_tenant_slot_params(
        state: &Arc<ServerState>,
        params: Option<&HashMap<String, String>>,
    ) -> std::result::Result<
        Option<tokio::sync::OwnedSemaphorePermit>,
        crate::tenant_slots::TenantRefusal,
    > {
        let Some(params) = params else {
            return Ok(None);
        };
        if state.tenant_slots.is_empty() {
            return Ok(None);
        }
        let Some(tenant) = state.tenant_slots.tenant_of(params) else {
            return Ok(None);
        };
        let wait = state.limits.client_admission_wait;
        if wait.is_some() {
            state
                .metrics
                .admission_queue_depth
                .fetch_add(1, Ordering::Relaxed);
        }
        let acquired = state.tenant_slots.acquire(tenant, wait).await;
        if wait.is_some() {
            state
                .metrics
                .admission_queue_depth
                .fetch_sub(1, Ordering::Relaxed);
        }
        match acquired {
            Ok((slot, waited)) => {
                if let Some(w) = waited {
                    state.latency.admission_wait.record(w);
                }
                Ok(slot)
            }
            Err(refusal) => {
                state
                    .metrics
                    .connections_rejected
                    .fetch_add(1, Ordering::Relaxed);
                Err(refusal)
            }
        }
    }

    /// ac858d61400b: attach the request budgets of the tenant the startup
    /// packet names (its active-query cap, its replay-byte budget) to the
    /// session. Sessions of a tenant without one get nothing, so their
    /// request path never touches a budget.
    pub(super) fn attach_tenant_budget_packet(
        state: &ServerState,
        session: &ClientSession,
        first: &StartupPacket,
    ) {
        if let StartupPacket::Startup { params, .. } = first {
            Self::attach_tenant_budget_params(state, session, params);
        }
    }

    #[allow(dead_code)]
    pub(super) fn attach_tenant_budget(
        state: &ServerState,
        session: &ClientSession,
        first: &StartupMessage,
    ) {
        if let StartupMessage::Startup { params, .. } = first {
            Self::attach_tenant_budget_params(state, session, params);
        }
    }

    fn attach_tenant_budget_params(
        state: &ServerState,
        session: &ClientSession,
        params: &HashMap<String, String>,
    ) {
        if let Some(b) = state.tenant_slots.budget_of(params) {
            let _ = session
                .tenant_charge
                .set(crate::tenant_slots::TenantCharge::new(Arc::clone(b)));
            session.invalidate_journal_identity();
        }
    }

    /// W07: pin the session to the known tenant its startup packet names
    /// (its isolation, pool and caps hold for the session's life, whatever
    /// its startup parameters are rewritten to), and take the slot its
    /// startup connection will hold under the tenant's
    /// `pool_max_connections`. `Err`: the tenant stayed at that cap for the
    /// whole `[limits] backend_slot_wait_ms` (the caller refuses with 53300).
    pub(super) async fn pin_tenant_packet(
        state: &ServerState,
        session: &ClientSession,
        first: &StartupPacket,
    ) -> std::result::Result<(), String> {
        let StartupPacket::Startup { params, .. } = first else {
            return Ok(());
        };
        Self::pin_tenant_params(state, session, params).await
    }

    #[allow(dead_code)]
    pub(super) async fn pin_tenant(
        state: &ServerState,
        session: &ClientSession,
        first: &StartupMessage,
    ) -> std::result::Result<(), String> {
        let StartupMessage::Startup { params, .. } = first else {
            return Ok(());
        };
        Self::pin_tenant_params(state, session, params).await
    }

    async fn pin_tenant_params(
        state: &ServerState,
        session: &ClientSession,
        params: &HashMap<String, String>,
    ) -> std::result::Result<(), String> {
        let Some(plan) = state.tenant_slots.identify(params) else {
            return Ok(());
        };
        let _ = session.tenant.set(Arc::clone(plan));
        let slot = match Self::acquire_tenant_pool_slot(session, state).await {
            Ok(slot) => slot,
            Err(ProxyError::PoolExhausted(reason)) => return Err(reason),
            Err(e) => return Err(e.to_string()),
        };
        *session.startup_tenant_slot.lock() = slot;
        Ok(())
    }

    /// Post-authentication tenant admission for proxy-terminated auth modes
    /// (`scram`, `jwt`, `oauth`, `api_key`, `ldap`, `cert`). Acquires the
    /// verified tenant's client cap (`max_clients_per_tenant`), attaches its
    /// `TenantBudget`, and pins its W07 `TenantPlan` + `pool_max_connections`
    /// slot. Writes FATAL `53300` and returns `false` if a cap refuses.
    pub(super) async fn admit_post_auth_tenant(
        client_stream: &mut ClientStream,
        session: &Arc<ClientSession>,
        state: &Arc<ServerState>,
        params: &HashMap<String, String>,
        claim_tenant: Option<&str>,
        error_response_started: &mut bool,
    ) -> bool {
        let capped_tenant = match claim_tenant {
            Some(id) => state
                .tenant_slots
                .plan_for_id(id)
                .map(|p| p.id())
                .or(Some(id)),
            None => state.tenant_slots.tenant_of(params),
        };
        if !state.tenant_slots.is_empty() {
            if let Some(tenant) = capped_tenant {
                let wait = state.limits.client_admission_wait;
                if wait.is_some() {
                    state
                        .metrics
                        .admission_queue_depth
                        .fetch_add(1, Ordering::Relaxed);
                }
                let acquired = state.tenant_slots.acquire(tenant, wait).await;
                if wait.is_some() {
                    state
                        .metrics
                        .admission_queue_depth
                        .fetch_sub(1, Ordering::Relaxed);
                }
                match acquired {
                    Ok((slot, waited)) => {
                        if let Some(w) = waited {
                            state.latency.admission_wait.record(w);
                        }
                        *session.tenant_client_slot.lock() = slot;
                    }
                    Err(refusal) => {
                        state
                            .metrics
                            .connections_rejected
                            .fetch_add(1, Ordering::Relaxed);
                        tracing::warn!(
                            client = %session.client_addr,
                            tenant = %refusal.tenant,
                            limit = refusal.limit,
                            "tenant client cap reached after auth; refusing connection"
                        );
                        let frame = Self::create_fatal_response("53300", &refusal.to_string());
                        *error_response_started = true;
                        let _ = client_stream.write_all(&frame).await;
                        return false;
                    }
                }
            }
        }

        let budget = match claim_tenant {
            Some(id) => state.tenant_slots.budget(id).or_else(|| {
                state
                    .tenant_slots
                    .plan_for_id(id)
                    .and_then(|p| state.tenant_slots.budget(p.id()))
            }),
            None => state.tenant_slots.budget_of(params),
        };
        if let Some(b) = budget {
            let _ = session
                .tenant_charge
                .set(crate::tenant_slots::TenantCharge::new(Arc::clone(b)));
            session.invalidate_journal_identity();
        }

        let plan = match claim_tenant {
            Some(id) => state.tenant_slots.plan_for_id(id).cloned().or_else(|| {
                (!state.tenant_slots.has_configured_tenants())
                    .then(|| crate::tenant_slots::TenantPlan::ad_hoc_row(id))
            }),
            None => state.tenant_slots.identify(params).cloned(),
        };
        if let Some(plan) = plan {
            let _ = session.tenant.set(plan);
            match Self::acquire_tenant_pool_slot(session, state).await {
                Ok(slot) => {
                    *session.startup_tenant_slot.lock() = slot;
                }
                Err(err) => {
                    let reason = match err {
                        ProxyError::PoolExhausted(msg) => msg,
                        other => other.to_string(),
                    };
                    tracing::warn!(
                        client = %session.client_addr,
                        reason = %reason,
                        "tenant pool_max_connections reached after auth; refusing connection"
                    );
                    let frame = Self::create_fatal_response("53300", &reason);
                    *error_response_started = true;
                    let _ = client_stream.write_all(&frame).await;
                    return false;
                }
            }
        }
        true
    }

    /// PostgreSQL `ErrorResponse` bytes for a session terminated by the
    /// `[limits] client_idle_timeout_secs` idle-session timeout.
    ///
    /// SQLSTATE `57P05` (`idle_session_timeout`) with PostgreSQL's own severity
    /// and wording (`FATAL`), so a driver marks the connection dead instead of
    /// trying to continue on it and then hitting a bare EOF.
    pub(super) fn idle_session_timeout_error_bytes() -> Vec<u8> {
        Self::create_fatal_response(
            "57P05",
            "terminating connection due to idle-session timeout",
        )
    }

    /// Tell a client its session is being reclaimed by the idle-session
    /// timeout. The caller then leaves the query loop, which closes the
    /// connection through the normal teardown path.
    ///
    /// The write is bounded by the configured client write timeout: a client
    /// that has stopped reading (a zero receive window, a vanished host —
    /// precisely the stall this timeout exists to reclaim) must not be able to
    /// pin the connection task, its session-map entry and its connection slot
    /// forever on the goodbye frame.
    pub(super) async fn terminate_idle_session(
        stream: &mut ClientStream,
        state: &Arc<ServerState>,
        session: &Arc<ClientSession>,
    ) {
        tracing::debug!(
            client = %session.client_addr,
            in_transaction = session
                .in_transaction
                .load(std::sync::atomic::Ordering::Relaxed),
            timeout_secs = state
                .limits
                .client_idle_timeout
                .map(|d| d.as_secs())
                .unwrap_or(0),
            "terminating idle client session (idle-session timeout)"
        );
        let emsg = Self::idle_session_timeout_error_bytes();
        let _ = tokio::time::timeout(state.limits.client_write_timeout, async {
            let _ = stream.write_all(&emsg).await;
            let _ = stream.flush().await;
        })
        .await;
    }

    /// PostgreSQL `ErrorResponse` bytes for a session terminated idle inside
    /// a transaction: SQLSTATE `25P03` (`idle_in_transaction_session_timeout`)
    /// with PostgreSQL's severity and wording.
    pub(super) fn idle_in_transaction_timeout_error_bytes() -> Vec<u8> {
        Self::create_fatal_response(
            "25P03",
            "terminating connection due to idle-in-transaction timeout",
        )
    }

    /// `[multi_tenancy] idle_permit_timeout_ms` (ac858d61400b): tell a client
    /// that sat idle holding one of its tenant's active-query permits (in a
    /// transaction, holding session-level advisory locks, or behind a
    /// plugin-blocked Query that left an extended cycle open) why its session
    /// ends: 25P03 in a transaction, 57P05 otherwise. Bounded like
    /// [`Self::terminate_idle_session`]; the caller leaves the query loop,
    /// which returns the permit.
    pub(super) async fn terminate_idle_permit_session(
        stream: &mut ClientStream,
        state: &Arc<ServerState>,
        session: &Arc<ClientSession>,
    ) {
        let in_tx = session
            .in_transaction
            .load(std::sync::atomic::Ordering::Relaxed);
        tracing::warn!(
            target: "helios::tenant",
            client = %session.client_addr,
            tenant = session.tenant_budget().map_or("", |b| b.tenant()),
            in_transaction = in_tx,
            "terminating a session idle while holding its tenant's active-query permit (idle_permit_timeout_ms)"
        );
        let emsg = if in_tx {
            Self::idle_in_transaction_timeout_error_bytes()
        } else {
            Self::idle_session_timeout_error_bytes()
        };
        let _ = tokio::time::timeout(state.limits.client_write_timeout, async {
            let _ = stream.write_all(&emsg).await;
            let _ = stream.flush().await;
        })
        .await;
    }

    /// The backend connection holding the extended cycle the session's
    /// client is still in died while the session waited for that client
    /// (ac858d61400b), which may be waiting for answers no backend will give:
    /// tell it its session ends (FATAL 08006), bounded like
    /// [`Self::terminate_idle_session`]. The caller leaves the query loop,
    /// which returns the session's tenant permit.
    pub(super) async fn end_session_with_lost_cycle(
        stream: &mut ClientStream,
        state: &Arc<ServerState>,
        session: &Arc<ClientSession>,
        node: &str,
    ) {
        tracing::warn!(
            target: "helios::tr",
            client = %session.client_addr,
            node = %node,
            "backend connection holding the session's open extended-protocol cycle lost while its client waited; closing the session"
        );
        let emsg = Self::create_fatal_response(
            "08006",
            &format!(
                "backend {node} connection lost while an extended-protocol cycle was open on it (its outcome is unknown); connection closed"
            ),
        );
        let _ = tokio::time::timeout(state.limits.client_write_timeout, async {
            let _ = stream.write_all(&emsg).await;
            let _ = stream.flush().await;
        })
        .await;
    }

    /// Whether the backend answered the end of the session's extended COPY
    /// (`tr.ext_copy_end`): its CommandComplete, or the error that failed
    /// it, relayed by the idle watch into the request tally. Only completions
    /// after this COPY end count: earlier statements in its Flush cycle can
    /// already have completed while COPY still does backend work.
    pub(super) fn copy_end_answered(session: &ClientSession, completions_before: u32) -> bool {
        session
            .cycle_completions
            .load(std::sync::atomic::Ordering::Relaxed)
            != completions_before
            || session
                .cycle_errored
                .load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Return the session's active-query permit once the session is idle
    /// again (ac858d61400b): no transaction, no COPY, no extended cycle open
    /// or partly received (`cycle_open`), and no session-level advisory lock
    /// held. Called after the pool parked the connection, so the waiter the
    /// permit wakes finds it there.
    pub(super) fn tenant_query_release_if_idle(
        hold: &mut Option<QueryHold<'_>>,
        session: &ClientSession,
        cycle_open: bool,
        holds_session_locks: bool,
    ) {
        if let Some(h) = hold {
            if h.is_held()
                && !cycle_open
                && !holds_session_locks
                && !session
                    .in_transaction
                    .load(std::sync::atomic::Ordering::Relaxed)
                && !session
                    .copy_in_progress
                    .load(std::sync::atomic::Ordering::Relaxed)
            {
                h.release();
            }
        }
    }

    /// A single-statement `COMMIT PREPARED` / `ROLLBACK PREPARED`: it can
    /// only release prepared-transaction locks that permit holders may be
    /// blocked on, so it runs past its tenant's active-query cap.
    pub(super) fn tenant_gate_exempt(sql: &str) -> bool {
        let core = sql.trim_ascii_end();
        let single = memchr::memchr(b';', core.as_bytes()).is_none_or(|i| i + 1 == core.len());
        if !single {
            return false;
        }
        let Some(words) = Self::tr_lead_words(sql, 2) else {
            return false;
        };
        (Self::tr_word_is(sql, &words, 0, "COMMIT") || Self::tr_word_is(sql, &words, 0, "ROLLBACK"))
            && Self::tr_word_is(sql, &words, 1, "PREPARED")
    }

    /// A single statement that opens a transaction block (`BEGIN`, `START
    /// TRANSACTION`): refused under statement pooling. A multi-statement text
    /// is not (`BEGIN; ...; COMMIT;` runs whole in one request); one that
    /// leaves a block open ends its session afterwards.
    pub(super) fn opens_transaction_block(sql: &str) -> bool {
        let core = sql.trim_ascii_end();
        let single = memchr::memchr(b';', core.as_bytes()).is_none_or(|i| i + 1 == core.len());
        if !single {
            return false;
        }
        let Some(words) = Self::tr_lead_words(sql, 2) else {
            return false;
        };
        Self::tr_word_is(sql, &words, 0, "BEGIN")
            || (Self::tr_word_is(sql, &words, 0, "START")
                && Self::tr_word_is(sql, &words, 1, "TRANSACTION"))
    }

    /// A single transaction-ending statement (`COMMIT`, `END`, `ROLLBACK`,
    /// `ABORT`; their 2PC forms too): exempt from the `[rate_limit]
    /// max_concurrent` cap, so a session can always end its transaction even
    /// while its bucket is at the cap.
    #[cfg(feature = "rate-limiting")]
    pub(super) fn tx_end_exempt(sql: &str) -> bool {
        if let Some(&b) = sql.as_bytes().first() {
            if b.is_ascii_alphabetic() && !matches!(b | 0x20, b'c' | b'e' | b'r' | b'a') {
                return false;
            }
        }
        let core = sql.trim_ascii_end();
        let single = memchr::memchr(b';', core.as_bytes()).is_none_or(|i| i + 1 == core.len());
        if !single {
            return false;
        }
        let Some(words) = Self::tr_lead_words(sql, 1) else {
            return false;
        };
        ["COMMIT", "END", "ROLLBACK", "ABORT"]
            .iter()
            .any(|k| Self::tr_word_is(sql, &words, 0, k))
    }

    /// Exempt only a proved standalone transaction-ending execution (`PX-F06`),
    /// unified with [`CompletionStep`] so unnamed, named, described, and
    /// post-hook `COMMIT` / `END` / `ROLLBACK` / `ABORT` / `COMMIT PREPARED` /
    /// `ROLLBACK PREPARED` cycles are all recognized consistently.
    #[cfg(feature = "rate-limiting")]
    pub(super) fn tx_end_batch_exempt_with_registry(
        batch: &[u8],
        held_parse: Option<&[u8]>,
        registry: &HashMap<String, bytes::Bytes>,
    ) -> bool {
        CompletionStep::prove_wire(batch, held_parse, registry, Self::tx_end_exempt)
    }

    /// Track session-level advisory locks under session pooling (they
    /// outlive ReadyForQuery 'I', so their holder keeps its active-query
    /// permit): a statement taking one ([`Self::takes_session_lock`]) sets
    /// `holds`; a call of `pg_advisory_unlock_all()`
    /// ([`Self::calls_unlock_all`]) or `DISCARD ALL` that succeeded clears
    /// it. `_xact_` locks end with their transaction and do not count. Called
    /// only for a simple query a backend answered, with the mark of the
    /// connection that answered it (`BackendConn::session_locks`):
    /// `last_response_error` describes that answer. A query waiting for its
    /// client's COPY data clears nothing: what follows the COPY has yet to
    /// run.
    pub(super) fn note_session_locks(holds: &mut bool, sql: &str, session: &ClientSession) {
        if Self::takes_session_lock(sql.as_bytes()) {
            *holds = true;
        } else if *holds
            && !session
                .last_response_error
                .load(std::sync::atomic::Ordering::Relaxed)
            && !session.copy_in_progress.load(Ordering::Relaxed)
            && Self::releases_session_locks(sql)
        {
            *holds = false;
        }
    }

    /// Whether `sql`, when it succeeds, ends every session-level advisory
    /// lock of its connection: a call of `pg_advisory_unlock_all()`
    /// ([`Self::calls_unlock_all`]) or `DISCARD ALL`.
    pub(super) fn releases_session_locks(sql: &str) -> bool {
        Self::calls_unlock_all(sql)
            || Self::tr_lead_words(sql, 2).is_some_and(|w| {
                Self::tr_word_is(sql, &w, 0, "DISCARD") && Self::tr_word_is(sql, &w, 1, "ALL")
            })
    }

    /// Whether `sql` (a statement's text, or the protocol frames carrying
    /// it) may take a session-level advisory lock: it names one of the
    /// functions that take one, `pg_advisory_lock`, `pg_advisory_lock_shared`,
    /// `pg_try_advisory_lock` or `pg_try_advisory_lock_shared`, as a whole
    /// word (in any case). Anywhere in the text, string literals and comments
    /// included: a `DO` block's body, or a query string a function runs, can
    /// take one, so a name there counts (conservative). Other text that
    /// merely contains `advisory_lock` (a table `job_advisory_locks`, a column
    /// `advisory_lock_id`, a literal `'advisory_lock'`) takes none. The
    /// `_xact_` variants end with their transaction and are not matched.
    #[inline]
    pub(super) fn takes_session_lock(sql: &[u8]) -> bool {
        crate::protocol::contains_ci_bytes(sql, SESSION_LOCK_STEM)
            && Self::names_session_lock_function(sql)
    }

    /// The whole-word match behind [`Self::takes_session_lock`], once the
    /// text is known to contain [`SESSION_LOCK_STEM`]: each occurrence of the
    /// stem preceded by `pg_` or `pg_try_` and followed by nothing or
    /// `_shared`, with no identifier byte (a letter, digit, `_`, `$` or a
    /// non-ASCII byte, as PostgreSQL's identifiers have) on either side.
    #[cold]
    #[inline(never)]
    fn names_session_lock_function(sql: &[u8]) -> bool {
        const PREFIXES: [&[u8]; 2] = [b"pg_try_", b"pg_"];
        const SHARED: &[u8] = b"_shared";
        let stem = SESSION_LOCK_STEM.as_bytes();
        let ident = |c: u8| c.is_ascii_alphanumeric() || c == b'_' || c == b'$' || c >= 0x80;
        let word_ends = |at: usize| sql.get(at).is_none_or(|&c| !ident(c));
        let mut pos = 0;
        while let Some(off) = memchr::memchr2(b'a', b'A', &sql[pos..]) {
            let at = pos + off;
            pos = at + 1;
            if !sql
                .get(at..at + stem.len())
                .is_some_and(|w| w.eq_ignore_ascii_case(stem))
            {
                continue;
            }
            let starts_word = PREFIXES.iter().any(|prefix| {
                at.checked_sub(prefix.len()).is_some_and(|start| {
                    sql[start..at].eq_ignore_ascii_case(prefix)
                        && (start == 0 || !ident(sql[start - 1]))
                })
            });
            let end = at + stem.len();
            let shared = sql
                .get(end..end + SHARED.len())
                .is_some_and(|t| t.eq_ignore_ascii_case(SHARED));
            if starts_word && (word_ends(end) || (shared && word_ends(end + SHARED.len()))) {
                return true;
            }
        }
        false
    }

    /// Whether `sql` calls `pg_advisory_unlock_all()`, which ends every
    /// session-level advisory lock of its connection: the function's name as
    /// an unquoted word followed by `(`, outside string literals, quoted
    /// identifiers, dollar quotes and comments, in a `SELECT` or `VALUES`
    /// statement. Another statement can succeed without running the call it
    /// names (`EXPLAIN`, `PREPARE`, `DECLARE`, an unused `WITH` query). Where
    /// the call cannot be told (a backslash, which an escape string may use to
    /// hide a quote; a text the scan refuses) the locks are taken to be still
    /// held (conservative), as they are for a name inside a literal or a `DO`
    /// block.
    pub(super) fn calls_unlock_all(sql: &str) -> bool {
        if !crate::protocol::contains_ci(sql, "advisory_unlock_all") || sql.contains('\\') {
            return false;
        }
        crate::replay_sql::split_statements(sql)
            .is_ok_and(|all| all.into_iter().any(Self::statement_calls_unlock_all))
    }

    /// [`Self::calls_unlock_all`] for one statement.
    fn statement_calls_unlock_all(sql: &str) -> bool {
        let mut runs_calls: Option<bool> = None;
        let mut calls = false;
        let _ = crate::replay_sql::words(sql, |w| {
            // Decided by the statement's first word.
            let runs = *runs_calls.get_or_insert_with(|| {
                let is = |keyword: &str| !w.quoted && w.text.eq_ignore_ascii_case(keyword);
                is("SELECT") || is("VALUES")
            });
            calls = runs
                && w.call
                && !w.quoted
                && w.text.eq_ignore_ascii_case("pg_advisory_unlock_all");
            runs && !calls
        });
        calls
    }

    /// Whether the session holds session-level advisory locks that keep its
    /// active-query permit (`track`: a capped tenant under session pooling):
    /// one of its cached backend connections took one
    /// (`BackendConn::session_locks`). Locks a lost or replaced connection
    /// held ended with it, so they no longer count.
    pub(super) fn session_locks_held(track: bool, conns: &ConnMap) -> bool {
        track && conns.values().any(|bc| bc.session_locks)
    }

    /// Whether the session's open extended cycle keeps its active-query
    /// permit (the `cycle_open` part of [`Self::tenant_query_release_if_idle`]):
    /// a partly received one (`pending`, `held_unnamed`: `partial`), or one
    /// the backend holds open (a Flush dispatched part of it, or an extended
    /// COPY awaits its Sync). A cycle a refusal left open behind its client's
    /// ReadyForQuery (`refused_open`) keeps it only while the connection
    /// holding it (`cycle_node`, never parked while the cycle is open) is
    /// cached: one the session lost died with that connection, the backend
    /// rolled it back, and its idle client holds nothing but the fault its
    /// next request reports.
    pub(super) fn cycle_keeps_permit(
        partial: bool,
        tr: &TrSession,
        refused_open: bool,
        cycle_node: Option<&str>,
        conns: &ConnMap,
    ) -> bool {
        partial
            || ((tr.ext_dispatched || tr.ext_copy_end.is_some())
                && (!refused_open || cycle_node.is_none_or(|n| conns.contains_key(n))))
    }

    /// Park every idle backend connection of the session under
    /// transaction/statement pooling, so a request waiting at (or refused
    /// by) its tenant's active-query cap holds no backend connection or node
    /// slot, and on disconnect a later same-identity client can reuse them.
    /// Anything mid-transaction is left alone, and so is the connection
    /// holding the session's open extended cycle (a Flush dispatched part of
    /// it, or an extended COPY awaits its Sync: `tr.ext_dispatched`,
    /// `tr.ext_copy_end`, on `cycle_node`; any connection while that node is
    /// unknown). A reset sent into that cycle would run inside it, and commit
    /// what the client never Synced, or wait out the reset's drain timeout
    /// behind a failed chunk the backend skips to the Sync. At the session's
    /// end it is dropped with the session (closed: the backend rolls the
    /// cycle back), as a connection mid-transaction is.
    #[cfg(feature = "pool-modes")]
    async fn park_idle_conns(
        conns: &mut ConnMap,
        tr: &TrSession,
        cycle_node: Option<&str>,
        session: &Arc<ClientSession>,
        state: &Arc<ServerState>,
        config: &ProxyConfig,
    ) {
        if state.backend_pool.is_none() {
            return;
        }
        let cycle_open = tr.ext_dispatched || tr.ext_copy_end.is_some();
        let nodes: Vec<String> = conns.keys().cloned().collect();
        for node in nodes {
            if cycle_open && cycle_node.is_none_or(|c| c == node) {
                continue;
            }
            Self::release_to_pool_if_idle(conns, Some(node.as_str()), session, state, config).await;
            #[cfg(feature = "query-cache")]
            if !conns.contains_key(&node) {
                session.on_lease_pool_reset_if_tainted();
            }
        }
    }

    /// Release what a statement used, once it ended with no cycle open: the
    /// connection of its node and, after one that ran on several shards,
    /// theirs too. A session holds no backend connection while it is idle.
    #[cfg(feature = "pool-modes")]
    async fn release_used_conns(
        conns: &mut ConnMap,
        node: Option<&str>,
        session: &Arc<ClientSession>,
        state: &Arc<ServerState>,
        config: &ProxyConfig,
    ) {
        if state.backend_pool.is_none() && state.sharding.is_none() {
            return;
        }
        if state.sharding.is_none() {
            Self::release_to_pool_if_idle(conns, node, session, state, config).await;
            #[cfg(feature = "query-cache")]
            if node.is_none_or(|n| !conns.contains_key(n)) {
                session.on_lease_pool_reset_if_tainted();
            }
            return;
        }
        // The transaction these shards took part in ended without the proxy
        // ending it on each: closed, a connection takes its part with it.
        let closed = {
            let mut tx = session.sharded_tx();
            if tx.participants.len() > 1 && !session.in_transaction.load(Ordering::Relaxed) {
                std::mem::take(&mut tx.participants)
            } else {
                Vec::new()
            }
        };
        for (part, _) in &closed {
            conns.remove(part);
        }
        let only_that = conns.len() < 2 && node.is_none_or(|node| conns.contains_key(node));
        if state.backend_pool.is_none() || only_that {
            Self::release_to_pool_if_idle(conns, node, session, state, config).await;
            #[cfg(feature = "query-cache")]
            if node.is_none_or(|n| !conns.contains_key(n)) {
                session.on_lease_pool_reset_if_tainted();
            }
            return;
        }
        // Side by side: each reset is a round trip to another server.
        let nodes: Vec<String> = conns.keys().cloned().collect();
        let releases = nodes.into_iter().filter_map(|node| {
            let mut one = ConnMap::default();
            one.insert(node.clone(), conns.remove(&node)?);
            Some(async move {
                Self::release_to_pool_if_idle(&mut one, Some(&node), session, state, config).await;
                // Kept: the session is in a transaction or a COPY.
                one.remove(&node).map(|kept| (node, kept))
            })
        });
        let kept = Box::pin(crate::sharding::write_coord::join_all_futures(
            releases.collect(),
        ))
        .await;
        for (node, conn) in kept.into_iter().flatten() {
            conns.insert(node, conn);
        }
    }

    /// The backend connection the idle watch covers: the session's current
    /// node or, with read offload, its home node (it holds the session's
    /// state) even while the last request ran on a standby. While an
    /// extended cycle its client is still in is open (`cycle`: a `Flush`
    /// dispatched part of it, or an extended COPY's end awaits its `Sync`),
    /// the connection holding that cycle, wherever routing sent it (a
    /// `route=standby` hint, a node hint): the rest of its results reach the
    /// client only through this watch, and the client waits for them before
    /// it sends anything else. With `watch_copy`, watch during COPY too so
    /// backend cancellation can disarm the input deadline. Otherwise COPY
    /// keeps the default client-only wait. None without a cached connection.
    fn watch_target<'n>(
        conns: &ConnMap,
        home_node: Option<&'n str>,
        current_node: Option<&'n str>,
        cycle: Option<&'n str>,
        offload_on: bool,
        session: &ClientSession,
        watch_copy: bool,
    ) -> Option<&'n str> {
        if !watch_copy
            && session
                .copy_in_progress
                .load(std::sync::atomic::Ordering::Relaxed)
        {
            None
        } else if let Some(node) = cycle.filter(|node| conns.contains_key(*node)) {
            Some(node)
        } else if offload_on {
            home_node
                .filter(|node| conns.contains_key(*node))
                .or_else(|| current_node.filter(|node| conns.contains_key(*node)))
        } else {
            current_node.filter(|node| conns.contains_key(*node))
        }
    }

    /// The watched backend connection died while the session was idle (its
    /// entry is gone from `conns`): carry the loss into the next request
    /// when it matters, and forget the node as home/current (`nodes`).
    fn note_watched_gone(
        gone: String,
        watching_home: bool,
        tr: &mut TrSession,
        session: &ClientSession,
        nodes: [&mut Option<String>; 2],
    ) {
        let [home_node, current_node] = nodes;
        if home_node.as_deref() == Some(gone.as_str()) {
            *home_node = None;
        }
        if current_node.as_deref() == Some(gone.as_str()) {
            *current_node = None;
        }
        // F3: dropping the dead cached connection is enough only with
        // `tr_mode = none` outside a transaction (the next query simply
        // redials, as before). Otherwise the loss must be carried into
        // the next request as a not-delivered backend fault against
        // this node: a transaction that was open died with the socket
        // (it must NOT silently continue in autocommit on a fresh
        // connection), and session state (SETs) has to be restored on
        // the replacement connection. `tr_handle_fault` picks this up.
        // A standby socket used only for offloaded reads is simply
        // forgotten.
        // Under `tr_mode = none` a session holding state only that backend
        // had (settings, temporary objects, cursors, prepared statements,
        // LISTEN, advisory locks) does not quietly continue without it on a
        // redial either: its next request reports the loss and closes.
        if watching_home
            && (session.tr_mode != TrMode::None
                || tr.ext_dispatched
                || session
                    .in_transaction
                    .load(std::sync::atomic::Ordering::Relaxed)
                || tr.bound.blocking(false, false) != 0)
        {
            tr.lost_backend = Some(gone);
        }
    }

    /// One non-blocking read of the watched backend connection after a wait
    /// at the tenant's active-query cap: frames that arrived meanwhile are
    /// relayed as by the idle watch, and a backend that ended (EOF, its own
    /// FATAL, a read error) is removed from `conns`. Returns whether it is
    /// gone, so the request takes the not-delivered path instead of failing
    /// on a dead socket.
    async fn probe_watched_backend(
        stream: &mut ClientStream,
        conns: &mut ConnMap,
        node: &str,
        state: &Arc<ServerState>,
        watch: IdleWatch<'_>,
    ) -> Result<bool> {
        let Some(bc) = conns.get_mut(node) else {
            return Ok(false);
        };
        if bc.response_buf.is_empty() && bc.response_buf.capacity() < 2048 {
            bc.response_buf.reserve(2048);
        } else if !bc.response_buf.is_empty() {
            bc.response_buf.reserve(4096);
        }
        let gone = match bc.stream.try_read_buf(&mut bc.response_buf) {
            Ok(0) => true,
            Ok(_) => {
                let (sent, ended) =
                    Self::forward_idle_backend_frames(stream, &mut bc.response_buf, state, watch)
                        .await?;
                state
                    .metrics
                    .bytes_sent
                    .fetch_add(sent as u64, Ordering::Relaxed);
                ended
            }
            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => false,
            Err(e) => {
                tracing::debug!(node = %node, error = %e, "backend read error after a tenant active-query wait; dropping cached connection");
                true
            }
        };
        if gone {
            conns.remove(node);
        }
        Ok(gone)
    }

    /// Wait FIFO for one of the tenant's active-query permits, racing a
    /// CancelRequest for the session's wait registered under its
    /// BackendKeyData (`waiter`: the key and the session's own wait a cancel
    /// claims) and the client going away. Client bytes that arrive meanwhile
    /// are appended to `buffer` (up to `[limits] max_pending_bytes`) and
    /// decoded afterwards. The backend watch is deliberately not raced: its
    /// frame relay writes to the client and is not cancel-safe.
    #[allow(dead_code)]
    pub(super) async fn wait_tenant_query_permit<'g>(
        gate: &'g TenantBudget,
        stream: &mut ClientStream,
        buffer: &mut BytesMut,
        waiter: Option<((u32, u32), Arc<QueryWait>)>,
        state: &ServerState,
    ) -> QueryGateWait<'g> {
        let waiter = waiter
            .map(|((pid, key), w)| (crate::protocol::CancelKeyData::from_legacy(pid, key), w));
        Self::wait_tenant_query_permit_v32(gate, stream, buffer, waiter, state).await
    }

    pub(super) async fn wait_tenant_query_permit_v32<'g>(
        gate: &'g TenantBudget,
        stream: &mut ClientStream,
        buffer: &mut BytesMut,
        waiter: Option<(crate::protocol::CancelKeyData, Arc<QueryWait>)>,
        state: &ServerState,
    ) -> QueryGateWait<'g> {
        let mut outcome = {
            // Every wait goes into the wait histogram when it ends: admitted,
            // refused at its timeout, cancelled or abandoned.
            let wait = gate.wait_query(&state.latency.tenant_query_wait);
            tokio::pin!(wait);
            let cancelled = async {
                match &waiter {
                    Some((_, w)) => w.cancelled().await,
                    None => std::future::pending::<()>().await,
                }
            };
            tokio::pin!(cancelled);
            let mut reading = true;
            loop {
                if buffer.capacity().saturating_sub(buffer.len()) < 2048 {
                    buffer.reserve(4096);
                }
                tokio::select! {
                    biased;
                    // First: a cancel that arrived before the wait (while the
                    // session parked its connections) ends it without
                    // touching the semaphore.
                    () = &mut cancelled => break QueryGateWait::Cancelled,
                    r = &mut wait => break match r {
                        Ok((p, waited)) => QueryGateWait::Admitted(p, waited.is_some()),
                        Err(r) => QueryGateWait::Refused(r),
                    },
                    r = stream.read_buf(buffer), if reading => match r {
                        Ok(0) | Err(_) => break QueryGateWait::ClientGone,
                        Ok(n) => {
                            super::worker_local::record_bytes_received(&state.metrics, n as u64);
                            reading = buffer.len() <= state.limits.max_pending_bytes;
                        }
                    },
                }
            }
        };
        if let Some((k, w)) = &waiter {
            // Only this session's own entry goes; whether a cancel claimed
            // it is its own flag (another session relayed the same key keeps
            // its wait, and never cancels this one).
            if state.tenant_slots.unregister_query_wait_v32(k, w)
                && matches!(outcome, QueryGateWait::Admitted(..))
            {
                // A CancelRequest claimed this wait first: the permit goes
                // back and the request is cancelled, never admitted. A
                // refusal or a client gone stands (nothing left to cancel).
                outcome = QueryGateWait::Cancelled;
            }
        }
        // Counted once the outcome is final, so the counters match what the
        // client was told.
        match outcome {
            QueryGateWait::Admitted(..) => gate.note_query_admitted(),
            QueryGateWait::Cancelled | QueryGateWait::ClientGone => gate.note_wait_cancelled(),
            QueryGateWait::Refused(_) | QueryGateWait::Exempt => {}
        }
        outcome
    }

    /// The active-query gate's slow path, after the one-CAS fast path found
    /// the tenant at its cap: the 2PC exemption (simple protocol only:
    /// `simple_sql`), registering the wait for a CancelRequest, parking the
    /// session's idle connections, the FIFO wait, and after a wait one probe
    /// of the watched backend.
    pub(super) async fn gate_slow_path<'g>(
        ctx: GateCtx<'_, 'g>,
        simple_sql: Option<&str>,
    ) -> Result<QueryGateWait<'g>> {
        let GateCtx {
            gate,
            client,
            buffer,
            conns,
            tr,
            nodes: [home_node, current_node],
            cycle_node,
            offload_on,
            session,
            state,
            config,
        } = ctx;
        if simple_sql.is_some_and(Self::tenant_gate_exempt) {
            return Ok(QueryGateWait::Exempt);
        }
        // Registered before the parking: a CancelRequest at any point of the
        // slow path ends the wait, never reaching a backend connection the
        // session is parking (or has parked for another session).
        let waiter = session
            .cancel_key
            .get()
            .map(|k| (k.clone(), state.tenant_slots.register_query_wait_v32(k)));
        #[cfg(feature = "pool-modes")]
        Self::park_idle_conns(conns, tr, cycle_node, session, state, config).await;
        #[cfg(not(feature = "pool-modes"))]
        let _ = (cycle_node, config);
        let outcome = Self::wait_tenant_query_permit_v32(gate, client, buffer, waiter, state).await;
        if matches!(outcome, QueryGateWait::Admitted(_, true)) && tr.lost_backend.is_none() {
            // A request is gated only with no cycle its client is still in
            // open: such a cycle keeps the session's permit.
            let watch_node = Self::watch_target(
                conns,
                home_node.as_deref(),
                current_node.as_deref(),
                None,
                offload_on,
                session,
                false,
            )
            .map(str::to_string);
            if let Some(node) = watch_node {
                let watching_home = !offload_on || home_node.as_deref() == Some(node.as_str());
                let watch = IdleWatch {
                    session,
                    keep_session: session.tr_mode != TrMode::None || !watching_home,
                    copy_end_wait: None,
                    drain: false,
                };
                if Self::probe_watched_backend(client, conns, &node, state, watch).await? {
                    Self::note_watched_gone(
                        node,
                        watching_home,
                        tr,
                        session,
                        [home_node, current_node],
                    );
                }
            }
        }
        Ok(outcome)
    }

    /// Answer a request refused at its tenant's active-query cap (53300) or
    /// cancelled while waiting (57014). The simple protocol also gets
    /// ReadyForQuery 'I' (refusals happen only idle, outside a transaction);
    /// an extended cycle gets the ErrorResponse at once and is then discarded
    /// up to its Sync.
    pub(super) async fn write_query_refusal(
        stream: &mut ClientStream,
        state: &ServerState,
        outcome: QueryGateWait<'_>,
        simple: bool,
    ) -> Result<()> {
        let mut resp = match outcome {
            QueryGateWait::Refused(r) => {
                tracing::debug!(
                    target: "helios::tenant",
                    tenant = %r.tenant,
                    limit = r.limit,
                    "tenant active-query cap reached; request refused"
                );
                // Every refusal is logged at debug; a warning at each power
                // of two bounds the volume.
                if r.nth.is_power_of_two() {
                    tracing::warn!(
                        target: "helios::tenant",
                        tenant = %r.tenant,
                        limit = r.limit,
                        refusals = r.nth,
                        "tenant active-query cap reached; requests refused so far: {}",
                        r.nth
                    );
                }
                Self::create_error_response("53300", &r.to_string())
            }
            QueryGateWait::Cancelled => {
                Self::create_error_response("57014", "canceling statement due to user request")
            }
            QueryGateWait::Admitted(..) | QueryGateWait::Exempt | QueryGateWait::ClientGone => {
                return Ok(());
            }
        };
        if simple {
            resp.extend_from_slice(&Self::create_ready_for_query(b'I'));
        }
        stream
            .write_all(&resp)
            .await
            .map_err(|e| ProxyError::client_error(format!("Client write error: {}", e)))?;
        super::worker_local::record_bytes_sent(&state.metrics, resp.len() as u64);
        if simple {
            // An extended cycle is counted at its Sync.
            super::worker_local::record_query_completed(&state.metrics);
        }
        Ok(())
    }

    /// The session's unnamed statement (and with `which.portal` its unnamed
    /// portal) was destroyed by a request that reached none of `conns`: each
    /// closes what it still holds of them before a later batch could use it
    /// (see [`UnnamedStale`]).
    pub(super) fn orphan_unnamed(conns: &mut ConnMap, which: UnnamedStale) {
        for bc in conns.values_mut() {
            bc.unnamed_stale.statement |= which.statement;
            bc.unnamed_stale.portal |= which.portal;
        }
    }

    /// The batch that ran on `node` replaced or closed the session's unnamed
    /// statement: every other shard drops the older one it may still hold, so
    /// no later batch runs that one.
    fn orphan_unnamed_elsewhere(conns: &mut ConnMap, node: Option<&str>) {
        for (addr, bc) in conns.iter_mut() {
            bc.unnamed_stale.statement |= Some(addr.as_str()) != node;
        }
    }

    /// Enable TCP keepalive on an accepted client socket (`[limits]
    /// client_tcp_keepalive_secs`, ac858d61400b): once a client that vanished
    /// without a FIN or RST leaves the probes unanswered, the session's
    /// pending read fails and the session ends, returning what it held (its
    /// tenant active-query permit, its client slot, its backend
    /// connections). Without it such a session waits on its client until
    /// the proxy restarts. Best-effort: a socket that refuses the option is
    /// served without it.
    fn set_client_keepalive(stream: &TcpStream, addr: SocketAddr, limits: &ResolvedLimits) {
        let Some(every) = limits.client_tcp_keepalive else {
            return;
        };
        let keepalive = socket2::TcpKeepalive::new().with_time(every);
        #[cfg(any(
            target_os = "android",
            target_os = "freebsd",
            target_os = "linux",
            target_os = "macos",
            target_os = "netbsd",
            target_os = "windows",
        ))]
        let keepalive = keepalive.with_interval(every);
        if let Err(e) = socket2::SockRef::from(stream).set_tcp_keepalive(&keepalive) {
            tracing::debug!(client = %addr, error = %e, "could not enable TCP keepalive on a client connection");
        }
    }

    /// Handle a client connection
    pub(super) async fn handle_client(
        stream: TcpStream,
        addr: SocketAddr,
        state: Arc<ServerState>,
        config: Arc<ProxyConfig>,
        _shutdown_tx: broadcast::Sender<()>,
    ) -> Result<()> {
        tracing::debug!("New client connection from {}", addr);
        Self::set_client_keepalive(&stream, addr, &state.limits);

        // Create session
        let session_id = Uuid::new_v4();
        let session = Arc::new(ClientSession {
            id: session_id,
            client_addr: addr,
            client_ip_str: addr.ip().to_string(),
            session_id_str: session_id.to_string(),
            current_node: RwLock::new(None),
            in_transaction: std::sync::atomic::AtomicBool::new(false),
            copy_in_progress: std::sync::atomic::AtomicBool::new(false),
            last_rfq_status: std::sync::atomic::AtomicU8::new(b'I'),
            last_response_error: std::sync::atomic::AtomicBool::new(false),
            cycle_completions: std::sync::atomic::AtomicU32::new(0),
            cycle_errored: std::sync::atomic::AtomicBool::new(false),
            cycle_counted: std::sync::atomic::AtomicBool::new(true),
            last_response_digest: std::sync::atomic::AtomicU64::new(0),
            last_response_unverifiable: std::sync::atomic::AtomicBool::new(false),
            early_observation: std::sync::Mutex::new(None),
            tr_replay_tainted: std::sync::atomic::AtomicBool::new(false),
            backend_credential: RwLock::new(None),
            #[cfg(feature = "query-cache")]
            tx_cache_stage: std::sync::Mutex::new(TxCacheStage::default()),
            #[cfg(feature = "query-cache")]
            cache_unseen_write: std::sync::atomic::AtomicBool::new(false),
            journal_response_prefix: std::sync::Mutex::new(None),
            journal_response_pending: std::sync::atomic::AtomicBool::new(false),
            journal: std::sync::Mutex::new(crate::journal_capture::SessionCapture::new(
                config.journal.max_statement_bytes,
            )),
            journal_armed: std::sync::atomic::AtomicBool::new(false),
            journal_cycle_dirty: std::sync::atomic::AtomicBool::new(false),
            journal_open: std::sync::atomic::AtomicBool::new(false),
            tx_state: RwLock::new(TransactionState::default()),
            variables: RwLock::new(HashMap::new()),
            #[cfg(feature = "pool-modes")]
            startup_pool_suffix: std::sync::OnceLock::new(),
            #[cfg(feature = "pool-modes")]
            reset_policy: std::sync::atomic::AtomicU8::new(0),
            created_at: chrono::Utc::now(),
            tr_mode: config.effective_tr_mode(),
            #[cfg(feature = "lag-routing")]
            last_write_at: RwLock::new(None),
            #[cfg(feature = "pool-modes")]
            pool_client_id: ClientId::new(),
            #[cfg(feature = "wasm-plugins")]
            plugin_identity: RwLock::new(None),
            #[cfg(feature = "wasm-plugins")]
            plugin_context: std::sync::OnceLock::new(),
            #[cfg(feature = "query-cache")]
            cache_ineligible: std::sync::atomic::AtomicBool::new(false),
            #[cfg(feature = "query-cache")]
            lease_cache: Default::default(),
            #[cfg(feature = "query-cache")]
            lease_pending_clear: std::sync::atomic::AtomicBool::new(false),
            #[cfg(any(feature = "query-cache", feature = "edge-proxy"))]
            parameter_changes: std::sync::atomic::AtomicU64::new(0),
            #[cfg(any(feature = "query-cache", feature = "edge-proxy"))]
            cache_startup_namespace: std::sync::OnceLock::new(),
            branch_blockers: std::sync::atomic::AtomicU8::new(0),
            branch_home: std::sync::OnceLock::new(),
            #[cfg(feature = "query-cache")]
            cache_effective_namespace: std::sync::Mutex::new(None),
            #[cfg(feature = "edge-proxy")]
            edge_ineligible: std::sync::atomic::AtomicBool::new(false),
            #[cfg(feature = "edge-proxy")]
            pending_edge_copy_tables: std::sync::Mutex::new(None),
            #[cfg(feature = "rate-limiting")]
            rate_limit_key: std::sync::OnceLock::new(),
            #[cfg(feature = "rate-limiting")]
            rate_permit: parking_lot::Mutex::new(None),
            #[cfg(feature = "rate-limiting")]
            rate_permit_held: std::sync::atomic::AtomicBool::new(false),
            journal_identity: parking_lot::Mutex::new(Default::default()),
            journal_identity_generation: std::sync::atomic::AtomicU64::new(1),
            journal_identity_resolved: std::sync::atomic::AtomicU64::new(0),
            startup_slot: parking_lot::Mutex::new(None),
            tenant: std::sync::OnceLock::new(),
            startup_tenant_slot: parking_lot::Mutex::new(None),
            tenant_client_slot: parking_lot::Mutex::new(None),
            #[cfg(feature = "auth-proxy")]
            auth_identity: std::sync::OnceLock::new(),
            #[cfg(feature = "pool-modes")]
            stale_lease: std::sync::atomic::AtomicBool::new(false),
            #[cfg(feature = "pool-modes")]
            fresh_dial: std::sync::atomic::AtomicBool::new(false),
            sql_prepared: parking_lot::Mutex::new(Default::default()),
            sql_prepared_live: std::sync::atomic::AtomicBool::new(false),
            reads_pinned: std::sync::atomic::AtomicBool::new(false),
            read_node: parking_lot::Mutex::new(None),
            last_write: parking_lot::Mutex::new(None),
            tenant_charge: std::sync::OnceLock::new(),
            cancel_key: std::sync::OnceLock::new(),
            cancels: Default::default(),
            drain_waker: parking_lot::Mutex::new(None),
            batch_eligible: std::sync::atomic::AtomicBool::new(false),
            required_min_lsn: std::sync::atomic::AtomicU64::new(0),
            explicit_min_lsn: std::sync::atomic::AtomicBool::new(false),
            query_min_lsn: std::sync::atomic::AtomicU64::new(0),
            guc_snapshot: parking_lot::Mutex::new(Default::default()),
            cockroach_backend: std::sync::atomic::AtomicBool::new(false),
            startup_serializable: std::sync::atomic::AtomicBool::new(false),
            startup_snapshot_sensitive: std::sync::atomic::AtomicBool::new(false),
            database_switched: std::sync::atomic::AtomicBool::new(false),
            shard_override: parking_lot::Mutex::new(None),
            tenant_override: parking_lot::Mutex::new(None),
            pending_sharded_copy: parking_lot::Mutex::new(None),
            sharded_tx: Default::default(),
            flush_settled: std::sync::atomic::AtomicBool::new(false),
            #[cfg(any(feature = "query-analytics", feature = "circuit-breaker"))]
            response_error_code: std::sync::atomic::AtomicU64::new(0),
            #[cfg(feature = "query-analytics")]
            response_rows: std::sync::atomic::AtomicU64::new(0),
            #[cfg(feature = "oads")]
            oads_session: std::sync::OnceLock::new(),
        });

        // Register the session, then attach an RAII guard that deregisters it on
        // ANY exit from here on — a normal return OR a panic unwind. Before this,
        // a panic anywhere in negotiation/startup/the query loop leaked the
        // ClientSession entry forever, inflating the active-session gauge and
        // stalling every graceful drain to its full timeout. The guard also
        // owns the rest of the per-connection teardown (metric + L1 cache) so it
        // too runs unconditionally.
        state.sessions.insert(session.id, session.clone());
        let mut _session_guard = SessionGuard {
            state: state.clone(),
            session_id: session.id,
            // Filled in below, once admission control has run: the guard owns
            // the slot so it is returned on every exit path, panics included.
            _client_slot: None,
            _tenant_slot: None,
        };

        // Negotiate client TLS (if the client sent SSLRequest). Produces a
        // ClientStream that is plaintext or TLS-wrapped; the rest of the
        // session is written against that single stream type. `pre` carries
        // a first startup/cancel message already read while peeking.
        //
        // Bound the pre-auth negotiation (first-message read + TLS handshake) in
        // time: a client that connects and then stalls must not pin this task
        // and its session-map slot indefinitely (slow-loris). ONE deadline
        // covers the handshake *and* the first startup message read below, so
        // the TLS path is bounded by the same budget as the plaintext one. The
        // query loop that follows is intentionally NOT under this deadline.
        let handshake_deadline = tokio::time::Instant::now() + state.limits.startup_timeout;
        let negotiated = match tokio::time::timeout_at(
            handshake_deadline,
            Box::pin(Self::negotiate_client_tls(stream, &state)),
        )
        .await
        {
            Ok(r) => r,
            Err(_) => {
                tracing::debug!(client = %addr, "pre-auth negotiation timed out; closing");
                Err(ProxyError::Connection(
                    "startup negotiation timeout".to_string(),
                ))
            }
        };
        let result = match negotiated {
            Ok((mut client_stream, pre)) => {
                // Resolve the first startup-phase message before anything else:
                // admission control ([limits] max_client_connections) must be
                // able to tell a real `Startup` from a `CancelRequest`, and on
                // the TLS path that message only arrives after the handshake, so
                // it is read here (inside the same pre-auth deadline) rather
                // than inside `handle_startup`. `buffer` carries any bytes read
                // past it into the query loop.
                let mut buffer = BytesMut::with_capacity(2048);
                let mut first = match pre {
                    Some(msg) => Ok(Some(msg)),
                    None => match tokio::time::timeout_at(
                        handshake_deadline,
                        Box::pin(Self::read_startup_packet(&mut client_stream, &mut buffer)),
                    )
                    .await
                    {
                        Ok(r) => r,
                        Err(_) => {
                            tracing::debug!(client = %addr, "startup message timed out; closing");
                            Err(ProxyError::Connection(
                                "startup negotiation timeout".to_string(),
                            ))
                        }
                    },
                };
                if let Ok(Some(msg)) = first.as_mut() {
                    Self::lift_startup_packet(msg, &config);
                }
                let mut admitted_msg: Option<StartupPacket> = None;
                let admit_res: Result<()> = match first {
                    // Client closed before sending a complete startup message.
                    Ok(None) => Ok(()),
                    // Accepted just before the drain closed the listener: end
                    // it now rather than authenticate a session the drain
                    // ends next. A cancel request is still served: it may be
                    // what lets an in-flight statement finish.
                    Ok(Some(msg))
                        if state.draining.load(std::sync::atomic::Ordering::SeqCst)
                            && !matches!(msg, StartupPacket::CancelRequest(_)) =>
                    {
                        state
                            .metrics
                            .policy
                            .sessions_drained
                            .fetch_add(1, Ordering::Relaxed);
                        Box::pin(Self::refuse_with(
                            &mut client_stream,
                            &Self::shutdown_error_bytes(),
                            state.limits.client_write_timeout,
                        ))
                        .await;
                        Ok(())
                    }
                    Ok(Some(msg)) if state.is_proxy_auth_boundary() => {
                        match Box::pin(Self::admit_client_slot_packet(&state, &msg)).await {
                            Ok(slot) => {
                                _session_guard._client_slot = slot;
                                admitted_msg = Some(msg);
                                Ok(())
                            }
                            Err(()) => {
                                tracing::warn!(
                                    client = %addr,
                                    "client connection cap reached; refusing connection"
                                );
                                Box::pin(Self::refuse_over_capacity(
                                    &mut client_stream,
                                    state.limits.client_write_timeout,
                                ))
                                .await;
                                Ok(())
                            }
                        }
                    }
                    Ok(Some(msg)) => {
                        match Box::pin(Self::admit_tenant_slot_packet(&state, &msg)).await {
                            Err(refusal) => {
                                tracing::warn!(
                                    client = %addr,
                                    tenant = %refusal.tenant,
                                    limit = refusal.limit,
                                    "tenant client cap reached; refusing connection"
                                );
                                Box::pin(Self::refuse_with(
                                    &mut client_stream,
                                    &Self::create_fatal_response("53300", &refusal.to_string()),
                                    state.limits.client_write_timeout,
                                ))
                                .await;
                                Ok(())
                            }
                            Ok(tenant_slot) => {
                                match Box::pin(Self::admit_client_slot_packet(&state, &msg)).await {
                                    Ok(slot) => {
                                        _session_guard._tenant_slot = tenant_slot;
                                        _session_guard._client_slot = slot;
                                        Self::attach_tenant_budget_packet(&state, &session, &msg);
                                        // W07: the session's tenant, for its life, and
                                        // the startup connection's slot under the
                                        // tenant's `pool_max_connections`.
                                        match Box::pin(Self::pin_tenant_packet(
                                            &state, &session, &msg,
                                        ))
                                        .await
                                        {
                                            Err(refusal) => {
                                                tracing::warn!(
                                                    client = %addr,
                                                    reason = %refusal,
                                                    "tenant pool_max_connections reached; refusing connection"
                                                );
                                                Box::pin(Self::refuse_with(
                                                    &mut client_stream,
                                                    &Self::create_fatal_response("53300", &refusal),
                                                    state.limits.client_write_timeout,
                                                ))
                                                .await;
                                                Ok(())
                                            }
                                            Ok(()) => {
                                                admitted_msg = Some(msg);
                                                Ok(())
                                            }
                                        }
                                    }
                                    Err(()) => {
                                        tracing::warn!(
                                            client = %addr,
                                            "client connection cap reached; refusing connection"
                                        );
                                        Box::pin(Self::refuse_over_capacity(
                                            &mut client_stream,
                                            state.limits.client_write_timeout,
                                        ))
                                        .await;
                                        Ok(())
                                    }
                                }
                            }
                        }
                    }
                    Err(e) => Err(e),
                };
                match (admit_res, admitted_msg) {
                    (Ok(()), Some(msg)) => {
                        Self::client_loop(
                            &mut client_stream,
                            Some(msg),
                            buffer,
                            &session,
                            &state,
                            &config,
                        )
                        .await
                    }
                    (r, _) => r,
                }
            }
            Err(e) => Err(e),
        };

        // TR-07: a transaction still open when the session ends is rolled
        // back by the backend; drop its active journal.
        Box::pin(Self::journal_close(&session, &state)).await;

        // Session deregistration, the connections-closed metric, and the L1
        // cache reclaim are all handled by `_session_guard`'s Drop (which runs
        // here on the normal path and on an unwind), so nothing is required here.
        result
    }

    /// Deadline for the client's next message, or `None` when this session must
    /// not be reclaimed by the idle-session timeout right now.
    ///
    /// PostgreSQL's `idle_session_timeout` only applies to a session that is
    /// genuinely waiting for a NEW command, so the deadline is armed only at a
    /// true message boundary:
    ///
    /// * not while `buffer` still holds a partially received message — a client
    ///   trickling a large message is slow, not idle, and killing it would
    ///   truncate a legitimate statement;
    /// * not while the session is inside a `COPY FROM STDIN` — a COPY producer
    ///   that pauses longer than the timeout would otherwise be killed
    ///   mid-stream and the bulk load aborted. COPY instead uses its separate
    ///   `copy_idle_timeout_secs`, including while a frame is partly received.
    ///
    /// `None` is also returned when the timeout is disabled (the default), in
    /// which case the read below is unbounded exactly as it was before the key
    /// existed.
    pub(super) fn client_idle_deadline(
        state: &ServerState,
        buffer: &BytesMut,
        session: &ClientSession,
    ) -> Option<tokio::time::Instant> {
        if session
            .copy_in_progress
            .load(std::sync::atomic::Ordering::Relaxed)
        {
            // A stalled partial CopyData frame is still stalled input. This
            // clock resets only after a client read, not on backend notices.
            let timeout = state.limits.copy_idle_timeout?;
            // After the backend's COPY error it owes RFQ (or awaits Sync),
            // not more client input. Keep the lease pinned without this timer.
            if session
                .cycle_errored
                .load(std::sync::atomic::Ordering::Relaxed)
            {
                return None;
            }
            return Some(tokio::time::Instant::now() + timeout);
        }
        let idle = state.limits.client_idle_timeout?;
        if !buffer.is_empty() {
            return None;
        }
        Some(tokio::time::Instant::now() + idle)
    }

    /// PostgreSQL `ErrorResponse` bytes for a session the shutdown drain ends:
    /// SQLSTATE `57P01` (`admin_shutdown`), severity `FATAL`, which a driver
    /// treats as a lost connection to open again.
    pub(super) fn shutdown_error_bytes() -> Vec<u8> {
        Self::create_fatal_response(
            "57P01",
            "terminating connection: the proxy is shutting down",
        )
    }

    /// Tell a client the shutdown drain is ending its session (it has
    /// nothing in flight). The caller then leaves the query loop, which
    /// closes the connection through the normal teardown path. The write is
    /// bounded like `terminate_idle_session`'s.
    pub(super) async fn terminate_for_shutdown(
        stream: &mut ClientStream,
        state: &Arc<ServerState>,
        session: &Arc<ClientSession>,
    ) {
        tracing::debug!(client = %session.client_addr, "ending session (shutdown drain)");
        state
            .metrics
            .policy
            .sessions_drained
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let emsg = Self::shutdown_error_bytes();
        let _ = tokio::time::timeout(state.limits.client_write_timeout, async {
            let _ = stream.write_all(&emsg).await;
            let _ = stream.flush().await;
        })
        .await;
    }

    /// [`Self::read_client_bytes`], ended early with [`ClientRead::Draining`]
    /// when the shutdown drain begins while `watch.drain` allows it. A read
    /// that already has bytes wins.
    pub(super) async fn read_client_or_drain(
        stream: &mut ClientStream,
        buffer: &mut BytesMut,
        idle_deadline: Option<tokio::time::Instant>,
        state: &Arc<ServerState>,
        watch: IdleWatch<'_>,
    ) -> Result<ClientRead> {
        if !watch.drain {
            return Self::read_client_bytes(stream, buffer, idle_deadline).await;
        }
        tokio::select! {
            biased;
            read = Self::read_client_bytes(stream, buffer, idle_deadline) => read,
            _ = (DrainSignal { state, session: watch.session }) => Ok(ClientRead::Draining),
        }
    }

    /// Read the client's next message into `buffer`, optionally under an
    /// idle-session deadline.
    pub(super) async fn read_client_bytes(
        stream: &mut ClientStream,
        buffer: &mut BytesMut,
        idle_deadline: Option<tokio::time::Instant>,
    ) -> Result<ClientRead> {
        let read = match idle_deadline {
            Some(deadline) => {
                match tokio::time::timeout_at(deadline, stream.read_buf(buffer)).await {
                    Ok(r) => r,
                    Err(_) => return Ok(ClientRead::IdleTimeout),
                }
            }
            None => stream.read_buf(buffer).await,
        };
        Ok(ClientRead::Bytes(read.map_err(|e| {
            ProxyError::Network(format!("Read error: {}", e))
        })?))
    }

    /// Length of the longest prefix of `buf` made up of WHOLE backend frames.
    ///
    /// A backend message is a 1-byte tag followed by a 4-byte big-endian length
    /// that counts itself, so one frame occupies `1 + len` bytes. Returns an
    /// error for a length below the 4-byte minimum: that is a malformed frame,
    /// and treating it as "incomplete" would stall reassembly until the session
    /// buffer cap instead of surfacing the fault (H-07).
    pub(super) fn complete_frame_prefix(buf: &[u8], max_frame_bytes: usize) -> Result<usize> {
        let mut off = 0usize;
        while let Some(len) = backend_frame_len(&buf[off..], max_frame_bytes)? {
            let end = off + 1 + len;
            if end > buf.len() {
                break;
            }
            off = end;
        }
        Ok(off)
    }

    /// Offset of the first FATAL/PANIC `ErrorResponse` among the complete
    /// frames `buf[..whole]`, if any. Read while the session is idle, such a
    /// frame is the backend announcing its own end (`pg_terminate_backend`, a
    /// fast shutdown, `idle_session_timeout`).
    pub(super) fn idle_termination_offset(buf: &[u8], whole: usize) -> Option<usize> {
        let mut off = 0usize;
        while off + 5 <= whole {
            let len = u32::from_be_bytes([buf[off + 1], buf[off + 2], buf[off + 3], buf[off + 4]])
                as usize;
            let end = (off + 1 + len).min(whole);
            if buf[off] == b'E' && Self::error_ends_session(&buf[off + 5..end]) {
                return Some(off);
            }
            off = end;
        }
        None
    }

    /// Whether an `ErrorResponse` body's severity (`V`, else `S`) is FATAL or
    /// PANIC.
    pub(super) fn error_ends_session(mut fields: &[u8]) -> bool {
        let mut severity: Option<&[u8]> = None;
        while let Some((&code, tail)) = fields.split_first() {
            if code == 0 {
                break;
            }
            let Some(nul) = memchr::memchr(0, tail) else {
                break;
            };
            let value = &tail[..nul];
            if code == b'V' {
                severity = Some(value);
                break;
            }
            if code == b'S' && severity.is_none() {
                severity = Some(value);
            }
            fields = &tail[nul + 1..];
        }
        severity.is_some_and(|s| s == b"FATAL" || s == b"PANIC")
    }

    /// Before a request: when the session's home is no longer the write
    /// leader (see `home_moved`), drop its connection and forget it as home
    /// (`nodes`: the home and current node). Under transaction replay, or
    /// inside a transaction, the session re-homes like one whose home was
    /// lost while idle (replay restores its settings or refuses; an open
    /// transaction is reported lost). Otherwise the next connection simply
    /// goes to the leader, as after any lost backend. A cycle a Flush left
    /// open on the old home (or an extended COPY's end) may still be running
    /// there, so its connection is cancelled before it is dropped
    /// (`abandon_conn`).
    fn check_home_moved(
        conns: &ConnMap,
        home_node: Option<&str>,
        current_node: Option<&str>,
        offload_on: bool,
        state: &ServerState,
        config: &ProxyConfig,
    ) -> Option<String> {
        let watched = if offload_on { home_node } else { current_node };
        Self::home_moved(conns, watched, state, config)
    }

    async fn apply_rehome(
        moved: String,
        conns: &mut ConnMap,
        nodes: [&mut Option<String>; 2],
        tr: &mut TrSession,
        session: &ClientSession,
        state: &ServerState,
    ) {
        let [home_node, current_node] = nodes;
        if tr.ext_dispatched || tr.ext_copy_end.is_some() {
            Self::abandon_conn(conns, &moved, session, state).await;
        } else {
            conns.remove(&moved);
        }
        tracing::info!(
            target: "helios::tr",
            node = %moved,
            "session home is no longer the write leader: re-homing"
        );
        for node in [home_node, current_node] {
            if node.as_deref() == Some(moved.as_str()) {
                *node = None;
            }
        }
        // As after an idle loss: state only the old home had ends a
        // `tr_mode = none` session rather than staying behind unnoticed.
        if session.tr_mode != TrMode::None
            || tr.ext_dispatched
            || session
                .in_transaction
                .load(std::sync::atomic::Ordering::Relaxed)
            || tr.bound.blocking(false, false) != 0
        {
            tr.lost_backend = Some(moved);
        }
    }

    /// A COPY drained to its ReadyForQuery (`done`: it ended with CopyDone,
    /// not CopyFail): settle its bookkeeping and, for COPY ... FROM, fire the
    /// deferred edge invalidation now that its rows are visible.
    async fn copy_drained(
        tr: &mut TrSession,
        done: bool,
        session: &Arc<ClientSession>,
        state: &Arc<ServerState>,
        config: &ProxyConfig,
    ) {
        Self::tr_after_copy_drain(tr, session, state).await;
        #[cfg(feature = "edge-proxy")]
        if config.edge.enabled {
            let stashed = session
                .pending_edge_copy_tables
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .take();
            // CopyFail loaded nothing: the stash is just cleared.
            if let (Some(tables), true) = (stashed, done) {
                Box::pin(Self::edge_invalidate_write(state, config, tables)).await;
            }
        }
        #[cfg(not(feature = "edge-proxy"))]
        let _ = (done, config);
    }

    /// [`Self::forward_buffered_backend_frames`] for the idle watch. With
    /// `keep_session` (the session's TR re-homes it: `tr_mode != none`),
    /// frames up to a backend's own FATAL/PANIC are forwarded; that frame and
    /// everything after it are dropped and `true` reports the backend gone.
    /// The proxy keeps the client session (it redials, restores the session's
    /// state and, in a transaction, replays), so the client must not be told
    /// the session ended: a driver that sees an unsolicited FATAL closes its
    /// connection. Without `keep_session` nothing is restored, and the FATAL
    /// is the client's notice that its session state is gone: it is forwarded.
    async fn forward_idle_backend_frames(
        stream: &mut ClientStream,
        buf: &mut BytesMut,
        state: &Arc<ServerState>,
        watch: IdleWatch<'_>,
    ) -> Result<(usize, bool)> {
        let IdleWatch {
            session,
            keep_session,
            ..
        } = watch;
        let whole = Self::complete_frame_prefix(buf, state.limits.max_backend_frame_bytes)?;
        let cut = if keep_session {
            Self::idle_termination_offset(buf, whole)
        } else {
            None
        };
        let Some(cut) = cut else {
            return Ok((
                Self::forward_buffered_backend_frames(stream, buf, session, state).await?,
                false,
            ));
        };
        let mut head = buf.split_to(cut);
        let sent = Self::forward_buffered_backend_frames(stream, &mut head, session, state).await?;
        buf.clear();
        Ok((sent, true))
    }

    fn copy_wait_changed(
        session: &ClientSession,
        copying_before: bool,
        error_before: bool,
        end_answered_before: Option<(u32, bool)>,
    ) -> bool {
        let copying = session
            .copy_in_progress
            .load(std::sync::atomic::Ordering::Relaxed);
        end_answered_before.is_some_and(|(completions, before)| {
            before != Self::copy_end_answered(session, completions)
        }) || copying != copying_before
            || (copying
                && session
                    .cycle_errored
                    .load(std::sync::atomic::Ordering::Relaxed)
                    != error_before)
    }

    /// Wait for the client's next message.
    ///
    /// When `watch_node` names a cached backend connection, that socket is
    /// watched at the same time so unsolicited backend traffic (LISTEN/NOTIFY
    /// notifications, NoticeResponse, ParameterStatus, the delayed tail of a
    /// `Flush` response) is relayed to the client promptly instead of sitting
    /// unread until the next query, and a backend that dies while the session is
    /// idle is noticed at once — in which case its entry is removed from `conns`
    /// (the session survives; the next query redials) and the wait ends with
    /// [`ClientRead::BackendGone`], so the caller can settle at once what died
    /// with it (a tenant permit only it kept) before waiting on the client
    /// alone.
    ///
    /// `idle_deadline` is the session's idle-session deadline; relaying async
    /// backend traffic to an idle client is not client activity, so the deadline
    /// is NOT re-armed while doing so.
    pub(super) async fn read_next_client_message(
        stream: &mut ClientStream,
        buffer: &mut BytesMut,
        conns: &mut ConnMap,
        watch_node: Option<&str>,
        idle_deadline: Option<tokio::time::Instant>,
        state: &Arc<ServerState>,
        watch: IdleWatch<'_>,
    ) -> Result<ClientRead> {
        let Some(node) = watch_node else {
            return Self::read_client_or_drain(stream, buffer, idle_deadline, state, watch).await;
        };
        let watch_copy = state.limits.copy_idle_timeout.is_some();
        let copying_before = watch_copy
            && watch
                .session
                .copy_in_progress
                .load(std::sync::atomic::Ordering::Relaxed);
        let copy_error_before = watch_copy
            && watch
                .session
                .cycle_errored
                .load(std::sync::atomic::Ordering::Relaxed);
        let copy_end_before = watch
            .copy_end_wait
            .filter(|_| watch_copy)
            .map(|completions| {
                (
                    completions,
                    Self::copy_end_answered(watch.session, completions),
                )
            });
        // Built once, outside the watch loop: a `select!` evaluates even a
        // disabled branch's expression, so an inline `sleep_until` would
        // construct a timer on every relay iteration — and with no idle timeout
        // configured (the default) this future never registers one at all.
        let idle_wait = async move {
            match idle_deadline {
                Some(deadline) => tokio::time::sleep_until(deadline).await,
                None => std::future::pending::<()>().await,
            }
        };
        tokio::pin!(idle_wait);
        let mut drain_wait = DrainSignal {
            state,
            session: watch.session,
        };
        loop {
            let mut backend_gone = false;
            let mut client_bytes: Option<usize> = None;
            // Every relay of this socket shares its unpublished frame tail.
            {
                let bc = conns.get_mut(node).expect("watch_node is in conns");
                let (sent, ended) = if bc.response_buf.is_empty() {
                    (0, false)
                } else {
                    Self::forward_idle_backend_frames(stream, &mut bc.response_buf, state, watch)
                        .await?
                };
                if sent > 0 {
                    super::worker_local::record_bytes_sent(&state.metrics, sent as u64);
                }
                // Row 21: keep idle backend watch buffers compact (`<= 2 KiB`)
                // instead of pinning 16 KiB on every sleeping session.
                if bc.response_buf.is_empty() {
                    if bc.response_buf.capacity() > 4096 {
                        bc.response_buf = BytesMut::with_capacity(2048);
                    } else if bc.response_buf.capacity() < 2048 {
                        bc.response_buf.reserve(2048);
                    }
                } else if bc
                    .response_buf
                    .capacity()
                    .saturating_sub(bc.response_buf.len())
                    < 1024
                {
                    bc.response_buf.reserve(4096);
                }
                if ended {
                    backend_gone = true;
                } else if watch_copy
                    && Self::copy_wait_changed(
                        watch.session,
                        copying_before,
                        copy_error_before,
                        copy_end_before,
                    )
                {
                    // The frame may already have been buffered on entry.
                    // Do not enter an unarmed select before the caller sees it.
                    return Ok(ClientRead::CopyStateChanged);
                } else {
                    tokio::select! {
                        r = stream.read_buf(buffer) => {
                            client_bytes = Some(r.map_err(|e| {
                                ProxyError::Network(format!("Read error: {}", e))
                            })?);
                        }
                        _ = &mut idle_wait => return Ok(ClientRead::IdleTimeout),
                        _ = &mut drain_wait, if watch.drain => return Ok(ClientRead::Draining),
                        r = bc.stream.read_buf(&mut bc.response_buf) => match r {
                            Ok(0) => backend_gone = true,
                            Ok(_) => {
                                // Publish only COMPLETE frames. A truncated frame is
                                // unrecoverable: the client blocks waiting for the
                                // rest, and nothing may ever be injected after it —
                                // not an ErrorResponse, and certainly not the rows of
                                // a re-executed statement, which would be appended to
                                // whatever the partial frame turns out to be.
                                let (sent, ended) = Self::forward_idle_backend_frames(stream, &mut bc.response_buf, state, watch).await?;
                                super::worker_local::record_bytes_sent(&state.metrics, sent as u64);
                                if ended {
                                    tracing::debug!(node = %node, "backend ended the session while idle (FATAL); dropping cached connection");
                                    backend_gone = true;
                                }
                            }
                            Err(e) => {
                                tracing::debug!(node = %node, error = %e, "backend read error while idle; dropping cached connection");
                                backend_gone = true;
                            }
                        },
                    }
                }
            }
            if backend_gone {
                // Drop the dead cached connection but keep the client session
                // alive — the next query redials. (Mid-transaction the next
                // forward fails and surfaces the error.) Any partially received
                // frame dies with it: it was never published, so the client
                // stream stays frame-aligned and a synthesized error or a
                // re-executed statement can still be written safely.
                conns.remove(node);
                return Ok(ClientRead::BackendGone);
            }
            if let Some(cn) = client_bytes {
                return Ok(ClientRead::Bytes(cn));
            }
            if watch_copy
                && Self::copy_wait_changed(
                    watch.session,
                    copying_before,
                    copy_error_before,
                    copy_end_before,
                )
            {
                // A delayed CopyInResponse can arrive after Flush returned:
                // the caller had no COPY timer to arm before this watch.
                // Ordinary backend notices do not change or reset a deadline.
                return Ok(ClientRead::CopyStateChanged);
            }
            // Otherwise we relayed async backend bytes; keep watching.
        }
    }

    /// Main client processing loop with full PostgreSQL protocol handling
    /// ([`Self::serve_client`]), and what follows every exit from it, a
    /// `return`, an error or the end of the loop alike (ac858d61400b): the
    /// session's backend connections, its TR state, the node holding its
    /// open extended cycle and its tenant active-query permit live here, so
    /// a cycle still open on a backend when the session ends (its client
    /// gone, or terminated, after a `Flush` dispatched an `Execute`, or
    /// after an extended COPY's end) is cancelled there
    /// ([`Self::cancel_open_cycle`]) before the permit returns. Dropping the
    /// socket alone would leave the statement running outside the cap until
    /// it next writes.
    pub(super) async fn client_loop(
        stream: &mut ClientStream,
        pre: Option<StartupPacket>,
        buffer: BytesMut,
        session: &Arc<ClientSession>,
        state: &Arc<ServerState>,
        config: &ProxyConfig,
    ) -> Result<()> {
        let mut held = SessionHeld {
            conns: ConnMap::default(),
            tr: Box::new(TrSession::with_tr_config(session.tr_mode, &config.tr)),
            cycle_node: None,
            hold: session
                .tenant_budget()
                .filter(|b| b.has_query_cap())
                .map(QueryHold::new),
        };
        let result =
            Self::serve_client(stream, pre, buffer, session, state, config, &mut held).await;
        Box::pin(Self::cancel_open_cycle(&mut held, session, state)).await;
        Box::pin(Self::rollback_abandoned_lite_tx(
            &mut held.conns,
            &held.tr,
            held.cycle_node.as_deref(),
            session,
            state,
        ))
        .await;
        // `[rate_limit] max_concurrent`: the session's request ends with it.
        #[cfg(feature = "rate-limiting")]
        session.release_rate_permit();
        result
    }

    /// The session ends with an extended cycle open on a backend connection
    /// (`tr.ext_dispatched`: a `Flush` dispatched part of it; or
    /// `tr.ext_copy_end`: an extended COPY ended and its `Sync` is owed):
    /// what that cycle runs (an `Execute` a pipelining client flushed, the
    /// end of a COPY) may still be executing there. Close that connection
    /// (`cycle_node`, or every one while it is unknown) after cancelling it
    /// (`abandon_conn`), before the session's tenant permit returns. A
    /// connection the session lost has nothing left to cancel.
    async fn cancel_open_cycle(
        held: &mut SessionHeld<'_>,
        session: &ClientSession,
        state: &ServerState,
    ) {
        if !held.tr.ext_dispatched && held.tr.ext_copy_end.is_none() {
            return;
        }
        Self::abandon_cycle_conn(&mut held.conns, held.cycle_node.as_deref(), session, state).await;
    }

    /// Close the connection holding the session's open extended cycle
    /// (`cycle_node`, or every cached one while it is unknown) after
    /// cancelling what that cycle may still run there (`abandon_conn`). A
    /// connection already gone has nothing left to cancel.
    pub(super) async fn abandon_cycle_conn(
        conns: &mut ConnMap,
        cycle_node: Option<&str>,
        session: &ClientSession,
        state: &ServerState,
    ) {
        let nodes: Vec<String> = match cycle_node {
            Some(node) => vec![node.to_string()],
            None => conns.keys().cloned().collect(),
        };
        for node in nodes {
            Box::pin(Self::abandon_conn(conns, &node, session, state)).await;
        }
    }

    /// The session's query loop, from its startup: see [`Self::client_loop`],
    /// which owns `held`.
    async fn serve_client(
        stream: &mut ClientStream,
        pre: Option<StartupPacket>,
        mut buffer: BytesMut,
        session: &Arc<ClientSession>,
        state: &Arc<ServerState>,
        config: &ProxyConfig,
        held: &mut SessionHeld<'_>,
    ) -> Result<()> {
        let SessionHeld {
            conns,
            tr,
            cycle_node,
            hold,
        } = held;
        let tr: &mut TrSession = tr;
        let codec = ProtocolCodec::new();

        // Handle startup phase. The session keeps a per-node cache of
        // authenticated backend connections (`conns`) instead of a single
        // stream: when read/write routing moves a session between primary
        // and standby it now reuses the already-authenticated connection to
        // each node rather than dropping the socket and paying a fresh TCP
        // connect + startup + SCRAM handshake on every switch (Batch C).
        // Connections are authenticated with the client's own credentials
        // (auth is pass-through). In Transaction/Statement pooling mode they
        // are returned to a shared, identity-keyed idle pool at each
        // transaction boundary (DISCARD ALL reset on release) and reused by the
        // next same-identity acquisition — see `release_to_pool_if_idle` /
        // `ensure_conn`. The first connection of a session is still
        // established through the authenticated startup path; drawing the
        // startup connection from the pool (to reduce *concurrent* backend
        // connections below the client count) additionally needs
        // proxy-terminated backend auth and is the documented next increment.
        // (`conns` lives in `client_loop`, which outlives every exit from here.)
        // Bound the startup/authentication exchange in time (the TLS path reads
        // the real startup packet here, after negotiation). A client that opens
        // the connection but never completes startup must not hold the task and
        // its session slot open indefinitely.
        // A startup handler may already have relayed or emitted a terminal
        // ErrorResponse. Keep that fact outside the timed future: cancellation
        // during its write must not append a second frame to a partial error.
        let mut startup_error_started = false;
        let startup_result = match tokio::time::timeout(
            state.limits.startup_timeout,
            Box::pin(Self::handle_startup(
                stream,
                &mut buffer,
                pre,
                session,
                state,
                config,
                &mut startup_error_started,
            )),
        )
        .await
        {
            Ok(r) => r,
            Err(_) => Err(ProxyError::Connection("startup timeout".to_string())),
        };
        #[cfg(feature = "pool-modes")]
        let mut _deferred_session_guard: Option<crate::pool::DeferredSessionGuard> = None;
        let mut current_node: Option<String> = match startup_result {
            Ok(super::auth::StartupOutcome::Connected(stream_conn, node_addr)) => {
                let slot = session.startup_slot.lock().take();
                let mut bc = BackendConn::with_slot(*stream_conn, slot);
                // The BackendKeyData relayed to the client at startup is
                // this socket's.
                bc.backend_key = session.cancel_key.get().cloned();
                // W07: the slot taken at admission under the tenant's
                // `pool_max_connections`, and its `search_path` when it is
                // set on every acquired connection.
                bc._tenant_slot = session.startup_tenant_slot.lock().take();
                if let Some(plan) = session.tenant.get() {
                    if let Some(pool) = plan.pool() {
                        pool.note_dial();
                    }
                    if let Some(set) = plan.set_on_acquire() {
                        if let Err(e) =
                            Box::pin(Self::apply_search_path(&mut bc, &set, state)).await
                        {
                            tracing::warn!(tenant = plan.id(), error = %e, "could not set the tenant's search_path; closing the session");
                            Box::pin(Self::refuse_with(
                                stream,
                                &Self::create_fatal_response(
                                    "08006",
                                    &format!("the tenant's search_path could not be set: {e}"),
                                ),
                                state.limits.client_write_timeout,
                            ))
                            .await;
                            return Ok(());
                        }
                    }
                }
                Self::hold_conn(conns, &node_addr, bc, session);
                // Row 18 Step 1: release the clean startup connection into the
                // bounded idle pool immediately so idle clients do not pin
                // dedicated backend sockets before their first statement.
                #[cfg(feature = "pool-modes")]
                if config.pool_mode.pooled()
                    && config.pool_mode.deferred_backend_checkout
                    && state.backend_pool.is_some()
                {
                    _deferred_session_guard = Box::pin(Self::release_startup_conn_to_pool(
                        conns, &node_addr, session, state, config,
                    ))
                    .await;
                }
                Some(node_addr)
            }
            #[cfg(feature = "pool-modes")]
            Ok(super::auth::StartupOutcome::Deferred(node_addr)) => {
                // Row 18 Step 2: proxy-authenticated login succeeded without
                // opening any backend socket; `conns` stays empty until the
                // first statement checks out or dials on demand.
                _deferred_session_guard = Self::admit_deferred_session(&node_addr, state);
                Some(node_addr)
            }
            Ok(super::auth::StartupOutcome::Done) => {
                // SSL rejected or cancel request, connection should close
                return Ok(());
            }
            Err(e) => {
                tracing::error!("Startup failed: {}", e);
                if !startup_error_started {
                    let err_msg =
                        Self::create_error_response("08006", &format!("Startup failed: {}", e));
                    let _ = stream.write_all(&err_msg).await;
                }
                return Err(e);
            }
        };

        // Main query loop.
        //
        // Two wire shapes are handled. Simple-query (`Query`) messages are
        // self-contained: route, forward, and stream the response back
        // frame-by-frame until ReadyForQuery. Extended-protocol messages
        // (`Parse`/`Bind`/`Describe`/`Execute`/`Close`) carry no response of
        // their own until the client sends `Sync` (or `Flush`), so they are
        // accumulated into `pending` and forwarded as one batch at that
        // boundary — this is what stops the per-message 30s backend-read
        // timeout that made every prepared-statement driver unusable. The
        // routing decision for an extended batch is taken from the SQL in its
        // first `Parse`; a batch with no `Parse` (a re-`Bind`/`Execute` of a
        // named prepared statement) stays on the connection the statement was
        // prepared on.
        let mut pending = BytesMut::new();
        let mut pending_route_sql: Option<String> = None;
        // Prepared-statement tracking (Batch F.4). `stmt_registry` is the
        // session's canonical record of every *named* `Parse` the client has
        // issued (name -> full Parse message bytes) so the proxy can re-prepare
        // a statement on any backend connection that is missing it. `batch_*`
        // accumulate, for the in-flight extended batch, which named statements
        // it defines (Parse), references (Bind/Describe-S), and closes
        // (Close-S) — resolved at the Sync/Flush boundary.
        let mut stmt_registry: HashMap<String, bytes::Bytes> = HashMap::new();
        // Running sum of the bytes held in `stmt_registry`, kept in step with
        // it so the aggregate-size cap is O(1) per Parse (see MAX_PREPARED_BYTES).
        let mut stmt_registry_bytes: usize = 0;
        let mut batch_defines: Vec<String> = Vec::new();
        let mut batch_refs: Vec<String> = Vec::new();
        let mut batch_closes: Vec<String> = Vec::new();
        // The names the in-flight batch Closed and did not Parse again after
        // the Close: what it leaves closed. Wire order matters here, so it is
        // tracked per message, and like `batch_defines` it spans the batch's
        // Flush-terminated parts until the Sync (F2).
        let mut batch_left_closed: Vec<String> = Vec::new();
        // Registry writes (name, previous value) of Parses that arrived while
        // the aborted-transaction emulation was active: allocated only if
        // failover leaves `tr.tx_aborted` set (TR-08 review F1).
        let mut aborted_undo: Option<Box<AbortedTxUndo>> = None;
        // Edge invalidation metadata for extended-protocol statements,
        // memoized at Parse time (name -> Some(tables) when the statement is
        // DML, None when read-only) so steady-state Bind/Execute cycles of a
        // prepared write cost a map lookup, not a regex pass. The unnamed
        // statement gets its own slot; `edge_batch_bound_unnamed` records
        // whether the in-flight batch Bind-referenced it. Resolved into an
        // invalidation at the Sync boundary.
        #[cfg(feature = "edge-proxy")]
        let mut edge_stmt_meta: HashMap<String, Option<Vec<String>>> = HashMap::new();
        #[cfg(feature = "edge-proxy")]
        let mut edge_unnamed_meta: Option<Vec<String>> = None;
        #[cfg(feature = "edge-proxy")]
        let mut edge_batch_bound_unnamed = false;
        // Unnamed-`Parse` promotion (Batch H). `held_unnamed` parks an unnamed
        // Parse that is the FIRST message of a batch (so the batch stays the
        // clean Parse→Bind→…→Sync shape) — it is NOT appended to `pending`; the
        // decision to forward or skip it is taken at the batch boundary once the
        // target connection is known. Holds (full Parse message, signature).
        let promote_unnamed = config.optimize_unnamed_parse;
        let mut held_unnamed: Option<(bytes::Bytes, bytes::Bytes)> = None;
        // The unnamed statement a plugin's cached result answered (its Parse
        // and signature): the client holds it, no backend does. A later
        // cycle that binds it without a Parse gives the backend that
        // statement first (`ExtBatch::reparked`). Gone at the client's next
        // unnamed Parse, simple Query or Close of the unnamed statement.
        let mut plugin_unnamed: Option<(bytes::Bytes, bytes::Bytes)> = None;
        // In-session Transaction Replay state (`tr_mode`, in `tr`): tracked
        // session SETs, the lost-while-idle backend, the aborted-transaction
        // emulation and the open extended-protocol cycle. See
        // `tr_handle_fault`.
        // ac858d61400b: the session's hold on its tenant's active-query cap
        // (`hold`; `None`: no cap, no await and no lock per request), and an
        // extended cycle being discarded to its Sync after a refusal or a
        // cancel. Session-level advisory locks keep a permit under session
        // pooling: they are marked on the backend connection that took them
        // (`session_locks_held`).
        let mut cycle_refused = false;
        // A completion candidate has no permit and reaches no backend. Keep
        // its original wire frames aside until a complete P/B/E/S proof, so
        // TCP fragmentation cannot change admission and rejected candidates
        // leave registry, promotion and transaction state untouched.
        let mut deferred_completion: Option<(BytesMut, CompletionStep)> = None;
        let mut proved_completion = false;
        let mut declined_completion = false;
        // The first message handled again after a completion candidate was
        // set aside passed the statement hooks (and the anomaly detector)
        // before it was: they do not see it twice.
        let mut hooks_passed_once = false;
        // A Sync or Query was answered (ReadyForQuery) without reaching the
        // backend while a cycle stays open there (`tr.ext_dispatched`,
        // `tr.ext_copy_end`): only a plugin Block refuses a request that
        // continues such a cycle. The client is idle then, so a permit holder
        // counts as idle and `idle_permit_timeout_ms` bounds it, although the
        // permit stays held until a later request settles the cycle, or the
        // connection holding it is lost (`cycle_keeps_permit`).
        let mut refused_open = false;
        // The reverse: a Flush-terminated batch was answered (an error)
        // without reaching a backend — an empty rate-limit bucket, an open
        // circuit, the aborted-transaction emulation, a failed replacement.
        // Nothing of its cycle is open there, but the client got no
        // ReadyForQuery and still owes the cycle's Sync: it is mid-cycle, not
        // an idle permit holder, until that Sync arrives. As PostgreSQL skips
        // to the Sync after an error, the rest of the cycle is discarded up
        // to it (`cycle_refused`), so nothing the client pipelined behind the
        // error runs, or commits at that Sync; the Sync arm answers the Sync.
        // So is the rest of a cycle that the aborted-transaction emulation
        // answered with an error.
        let mut refused_flush = false;
        #[cfg(feature = "pool-modes")]
        let session_pooling = state.backend_pool.is_none();
        #[cfg(not(feature = "pool-modes"))]
        let session_pooling = true;
        // Statement pooling: the backend connection returns to the pool after
        // every statement, so no transaction block may stay open across
        // statements (as in PgBouncer's statement mode).
        #[cfg(feature = "pool-modes")]
        let statement_pooling =
            !session_pooling && config.pool_mode.mode == crate::config::PoolingMode::Statement;
        #[cfg(not(feature = "pool-modes"))]
        let statement_pooling = false;
        let track_session_locks = hold.is_some() && session_pooling;
        // The extended batch being accumulated takes a session-level advisory
        // lock (a `Parse` of one, a `Bind` of a named one): the connection it
        // reaches is marked at its Flush or Sync.
        let mut batch_locks = false;
        // ...and the statements of the open cycle that release them all: the
        // mark goes only once one of them succeeded.
        let mut unlocks = CycleUnlocks::default();
        // What the batch's statements do to the state only the session's
        // backend has (`session_bound`), in order.
        let mut batch_bound = super::session_bound::Effect::default();
        // A statement of the batch may prepare, deallocate or discard SQL
        // `PREPARE`d statements (`[pool_mode] prepared_statement_mode =
        // "track"`, pooled modes): its effects are read once it ran.
        let mut batch_prepares = false;
        // Memoized lexical facts per prepared statement (`Arc<PreparedStmtFacts>`),
        // built once at `Parse` time so repeated `Bind`s never re-parse wire frames
        // or re-scan stored SQL text (`tr_bound`, `session_bound`, advisory locks,
        // write routing, standby-read safety).
        let mut stmt_facts: HashMap<String, Arc<PreparedStmtFacts>> = HashMap::new();
        let mut unnamed_facts: Option<Arc<PreparedStmtFacts>> = None;
        // Session-level tracking of the last delivered unnamed `Parse` (full
        // `Parse` frame + signature) so `TrAction::Reexecute` and write-forced
        // standby moves can classify and re-prepare `""` across extended cycles
        // (`PX-S01`, `PX-F11`).
        let mut session_unnamed_parse: Option<(bytes::Bytes, bytes::Bytes)> = None;
        let mut pending_unnamed_parse: Option<(bytes::Bytes, bytes::Bytes)> = None;
        let mut batch_closed_unnamed = false;
        let mut cycle_route = CycleRoute::default();
        // Read offload (`[load_balancer] standby_reads`): on when reads may
        // leave the primary and a standby can serve them. Mirroring the
        // session's settings onto standby connections needs the SET tracker.
        let offload_on = config.load_balancer.offloads_reads()
            && (state.authoritative_topology
                || config.nodes.iter().any(|n| {
                    n.enabled && matches!(n.role, NodeRole::Standby | NodeRole::ReadReplica)
                }));
        #[cfg(feature = "pool-modes")]
        let multiplex_gucs =
            state.backend_pool.is_some() && config.pool_mode.multiplex_session_settings;
        #[cfg(not(feature = "pool-modes"))]
        let multiplex_gucs = false;
        #[cfg(feature = "pool-modes")]
        let owner_reset_gucs = state.backend_pool.is_some()
            && (session.reset_on_owner_change()
                || config
                    .pool_mode
                    .overrides
                    .iter()
                    .any(|o| o.database.is_some() && o.reset_on_owner_change == Some(true)));
        #[cfg(not(feature = "pool-modes"))]
        let owner_reset_gucs = false;
        tr.track_gucs |= offload_on
            || state.batcher.is_some()
            || multiplex_gucs
            || owner_reset_gucs
            || state.session_migrate.is_some();
        let mut synced_guc_state: (u64, bool) = (
            tr.guc_epoch,
            tr.track_gucs && !tr.gucs_unknown && !tr.guc_cap_hit,
        );
        if let Some(sm) = state.session_migrate.as_ref() {
            let restored = Box::pin(Self::session_migrate_on_connect(
                sm,
                session,
                state,
                current_node.as_deref(),
                conns,
            ))
            .await;
            if !restored.is_empty() {
                tr.gucs.extend(restored);
                tr.guc_epoch = tr.guc_epoch.wrapping_add(1);
                synced_guc_state = (
                    tr.guc_epoch,
                    tr.track_gucs && !tr.gucs_unknown && !tr.guc_cap_hit,
                );
            }
        }
        if synced_guc_state.1 {
            session.guc_snapshot.lock().valid = true;
        }
        let ryw = Duration::from_millis(config.load_balancer.read_your_writes_ms);
        // Extended batches under read offload: every statement the in-flight
        // batch executes is a standby-safe read; a Flush part of it was
        // already forwarded (a chain stays where it started); this batch
        // Parsed the unnamed statement.
        let mut batch_reads = true;
        let mut batch_flushed = false;
        let mut batch_parsed_unnamed = false;
        // The batch Binds the unnamed statement; the node holding the client's
        // unnamed statement (where its last unnamed Parse ran); the session's
        // home node (where its last non-offloaded request ran), which the idle
        // watch covers while the session sits on a standby.
        let mut batch_binds_unnamed = false;
        let mut unnamed_node: Option<String> = None;
        let mut home_node: Option<String> = current_node.clone();
        // Extended-protocol SET tracking (`ext_set`): the open cycle, and
        // what the client's unnamed statement is (it outlives the cycle that
        // Parsed it).
        let mut ext_set = ExtSetCycle::with_limit(state.limits.tr_max_cycle_statements);
        // The client's last request was extended-protocol (so a COPY it
        // started is too); such a COPY's end waiting for the client's Sync
        // is `tr.ext_copy_end`.
        let mut ext_copy = false;
        // A COPY whose backend connection was gone when the client's COPY
        // frames arrived: its CopyDone/CopyFail is answered (57000), while
        // one outside any COPY is ignored, as PostgreSQL ignores it.
        let mut copy_lost = false;
        let mut unnamed_bound = Bound::Other;
        // `cycle_node`: the node whose connection holds the open cycle
        // (`tr.ext_dispatched`, `tr.ext_copy_end`), set whenever one opens: a
        // request continuing it goes there whatever routing would pick
        // (`OpenCycle`). Read only while a cycle is open.
        // The extended batch being accumulated has an Execute (it runs
        // statements of its own: see `OpenCycle::runs`).
        let mut batch_executes = false;
        // Statement hooks on the extended protocol (`ext_hooks`): the plugin
        // hooks, the rewrite rules and the tenant row filter a simple Query
        // passes. Off (no call per message) when none is configured.
        let ext_hooks_on = Self::extended_hooks_on(state);
        let mut ext_hooks = ExtHooks::new();
        loop {
            // Statement pooling: a statement that opened a transaction block
            // anyway (one the refusal of `BEGIN` below cannot see, such as a
            // multi-statement query that ends with one) ends the session, as
            // PgBouncer's statement mode does: its connection is closed, not
            // parked, so the backend rolls the transaction back.
            if statement_pooling
                && session
                    .in_transaction
                    .load(std::sync::atomic::Ordering::Relaxed)
            {
                tracing::info!(
                    client = %session.client_addr,
                    "transaction block under statement pooling; closing the session"
                );
                Box::pin(Self::refuse_with(
                    stream,
                    &Self::create_fatal_response("0A000", STATEMENT_POOLING_TRANSACTION),
                    state.limits.client_write_timeout,
                ))
                .await;
                return Ok(());
            }
            // Read the client's next message directly into the accumulation
            // buffer (no intermediate zeroed scratch, no extra copy). `read_buf`
            // appends into `buffer`'s spare capacity and advances its length.
            //
            // While waiting, ALSO watch the session's current backend connection
            // so unsolicited backend traffic — LISTEN/NOTIFY notifications,
            // NoticeResponse, ParameterStatus, and the delayed tail of a `Flush`
            // response — is relayed to the client promptly instead of sitting
            // unread until the next query, and a backend that dies while the
            // session is idle is noticed at once. At the top of the loop the
            // backend is always quiescent (every query response is fully drained
            // before we return here), so any bytes it produces are out-of-band
            // and are relayed verbatim. A mid-COPY backend is excluded — it is
            // legitimately awaiting CopyData, which the client drives.
            // Row 21: keep idle client read buffers compact (`<= 2 KiB`) so
            // thousands of idle connections do not each pin a 16 KiB buffer;
            // grow to 16 KiB automatically while accumulating a large frame.
            if buffer.is_empty() {
                if buffer.capacity() > 4096 {
                    buffer = BytesMut::with_capacity(2048);
                } else if buffer.capacity() < 2048 {
                    buffer.reserve(2048);
                }
            } else if buffer.capacity().saturating_sub(buffer.len()) < 1024 {
                buffer.reserve(16384);
            }
            // `[rate_limit] max_concurrent`: the request this session ran is
            // over once its ReadyForQuery is relayed, so its in-flight slot
            // returns before the next message is read. A Flush-dispatched
            // cycle, or a COPY, is still in flight and keeps it.
            #[cfg(feature = "rate-limiting")]
            if !tr.ext_dispatched
                && tr.ext_copy_end.is_none()
                && !session
                    .copy_in_progress
                    .load(std::sync::atomic::Ordering::Relaxed)
            {
                session.release_rate_permit();
            }
            // Idle-session deadline — armed only when this session is genuinely
            // waiting for a NEW command (see `client_idle_deadline`), i.e. never
            // mid-COPY and never with a partially received message pending.
            // `None` (the default, `client_idle_timeout_secs = 0`) leaves every
            // read unbounded exactly as before.
            // Extended COPY still owns an implicit transaction after its
            // completion/error, until the client sends the final Sync. Only
            // start that clock once the backend answered; its computation time
            // is not stalled client input. A simple COPY error owes backend RFQ.
            let copy_waiting_sync = (ext_copy
                && session.copy_in_progress.load(Ordering::Relaxed)
                && session.cycle_errored.load(Ordering::Relaxed))
                || (tr.ext_copy_end.is_some()
                    && Self::copy_end_answered(session, tr.ext_copy_end_completions));
            let copy_sync_deadline = copy_waiting_sync
                .then_some(state.limits.copy_idle_timeout)
                .flatten()
                .map(|timeout| tokio::time::Instant::now() + timeout);
            let client_deadline =
                copy_sync_deadline.or_else(|| Self::client_idle_deadline(state, &buffer, session));
            // ac858d61400b: a permit holder waiting for its client with
            // nothing in flight is idle (in a transaction, holding
            // session-level advisory locks, or behind a refusal that left a
            // cycle, or a COPY in copy-in, open on the backend): counted, and
            // terminated after `idle_permit_timeout_ms` when that deadline
            // comes first. A client that still owes a cycle's Sync is not
            // (`refused_flush`), nor one streaming a COPY.
            let permit_deadline = match hold.as_mut() {
                Some(h) => {
                    let idle = h.is_held()
                        && buffer.is_empty()
                        && pending.is_empty()
                        && held_unnamed.is_none()
                        && !refused_flush
                        && (refused_open || (!tr.ext_dispatched && tr.ext_copy_end.is_none()))
                        && (refused_open
                            || !session
                                .copy_in_progress
                                .load(std::sync::atomic::Ordering::Relaxed));
                    h.set_idle(idle);
                    if idle {
                        h.budget()
                            .idle_permit_timeout()
                            .map(|t| tokio::time::Instant::now() + t)
                    } else {
                        None
                    }
                }
                None => None,
            };
            let mut permit_first =
                permit_deadline.is_some_and(|p| client_deadline.is_none_or(|g| p <= g));
            let idle_deadline = if permit_first {
                permit_deadline
            } else {
                client_deadline
            };
            // Borrowed, not cloned (Fix S4): the watch target is the session's
            // current node (with read offload, its home node; the node holding
            // an open cycle its client is still in, while there is one), so
            // cloning the node key into a fresh `String` on every
            // client-message wait was pure hot-path overhead.
            let watch_node: Option<&str> = Self::watch_target(
                conns,
                home_node.as_deref(),
                current_node.as_deref(),
                cycle_node
                    .as_deref()
                    .filter(|_| !refused_open && (tr.ext_dispatched || tr.ext_copy_end.is_some())),
                offload_on,
                session,
                state.limits.copy_idle_timeout.is_some(),
            );
            // Only the home socket's loss is the session's: a standby socket
            // used for offloaded reads holds nothing the session cannot rebuild,
            // so its FATAL is not forwarded and its loss is silent.
            let watching_home = !offload_on || watch_node == home_node.as_deref();
            // ac858d61400b: the watched connection holds the cycle its
            // client is still in (a Flush dispatched part of it, or an
            // extended COPY awaits its Sync), whose answers reach the client
            // only through this watch. Its loss is settled below; its own
            // FATAL is never relayed then, as the proxy tells the client once.
            let cycle_watched = !refused_open
                && (tr.ext_dispatched || tr.ext_copy_end.is_some())
                && watch_node.is_some_and(|w| cycle_node.as_deref() == Some(w));
            // Shutdown drain (SIGTERM / SIGINT): the session ends here when
            // nothing of it is in flight (no transaction, no COPY, no cycle
            // open on a backend or owed a Sync, no partly received request).
            // One that began earlier ends it now; one that begins during
            // the wait below ends that wait.
            let drain_safe = buffer.is_empty()
                && pending.is_empty()
                && held_unnamed.is_none()
                && deferred_completion.is_none()
                && !cycle_refused
                && !refused_flush
                && !refused_open
                && !tr.ext_dispatched
                && tr.ext_copy_end.is_none()
                && !tr.tx_aborted
                && !session.copy_in_progress.load(Ordering::Relaxed)
                && !session.in_transaction.load(Ordering::Relaxed)
                && session.last_rfq_status.load(Ordering::Relaxed) == b'I';
            if drain_safe && state.draining.load(Ordering::Relaxed) {
                Box::pin(Self::terminate_for_shutdown(stream, state, session)).await;
                break;
            }
            let idle_watch = IdleWatch {
                session,
                keep_session: cycle_watched || session.tr_mode != TrMode::None || !watching_home,
                copy_end_wait: tr.ext_copy_end.map(|_| tr.ext_copy_end_completions),
                drain: drain_safe,
            };
            let mut read = Self::read_next_client_message(
                stream,
                &mut buffer,
                conns,
                watch_node,
                idle_deadline,
                state,
                idle_watch,
            )
            .await?;
            if read == ClientRead::CopyStateChanged {
                if !session
                    .copy_in_progress
                    .load(std::sync::atomic::Ordering::Relaxed)
                    && tr.copy_query.is_some()
                {
                    Box::pin(Self::copy_drained(tr, false, session, state, config)).await;
                }
                continue;
            }
            if read == ClientRead::BackendGone {
                if session
                    .copy_in_progress
                    .load(std::sync::atomic::Ordering::Relaxed)
                {
                    Box::pin(Self::refuse_with(
                        stream,
                        &Self::create_fatal_response(
                            "08006",
                            "backend connection lost during COPY; connection closed",
                        ),
                        state.limits.client_write_timeout,
                    ))
                    .await;
                    break;
                }
                // ac858d61400b: the lost connection held the cycle its client
                // is still in, and the client may be waiting for answers it
                // will never get: the rest of a Flush-dispatched cycle's
                // results, which only the watch relays, or the answer to its
                // extended COPY's end, which the backend never gave. The
                // proxy would wait for the client in turn, holding the
                // tenant's permit. A Flush-dispatched cycle is lost for good
                // (a fault on it at the next message closes the session:
                // `tr_response_action`), and so is the COPY's (its rows died
                // uncommitted): the session ends now, its client told why,
                // and the permit returns. A client whose COPY end was
                // answered owes only the Sync, which the fault path settles.
                if let Some(node) = watch_node.filter(|_| {
                    cycle_watched
                        && (tr.ext_dispatched
                            || !Self::copy_end_answered(session, tr.ext_copy_end_completions))
                }) {
                    Box::pin(Self::end_session_with_lost_cycle(
                        stream, state, session, node,
                    ))
                    .await;
                    break;
                }
                // `read_next_client_message` dropped the watched backend
                // connection, which died while the session was idle; the
                // session survives and the next query redials. Recorded here
                // rather than inside `read_next_client_message` (where O2/S4
                // moved the watch loop) because the helper is session-agnostic
                // — it takes no `&ClientSession` and owns no `TrSession` — and
                // the missing `conns` entry reconstructs the same signal
                // losslessly (see `note_watched_gone`).
                if let Some(gone) = watch_node.map(str::to_string) {
                    Self::note_watched_gone(
                        gone,
                        watching_home,
                        tr,
                        session,
                        [&mut home_node, &mut current_node],
                    );
                }
                // ac858d61400b: what kept the permit of a session idle since
                // its last request may have died with that connection (its
                // session-level advisory locks, a cycle a refusal left open
                // on it), so it returns now, not at the client's next
                // message; a transaction (which the next request may replay)
                // or a cycle the client is still in keeps it. The wait goes
                // on, on the client alone, under the deadlines already armed:
                // a returned permit takes its own along.
                Self::tenant_query_release_if_idle(
                    hold,
                    session,
                    Self::cycle_keeps_permit(
                        !pending.is_empty() || held_unnamed.is_some(),
                        tr,
                        refused_open,
                        cycle_node.as_deref(),
                        conns,
                    ),
                    Self::session_locks_held(track_session_locks, conns),
                );
                permit_first &= hold.as_ref().is_some_and(|h| h.is_held());
                let deadline = if permit_first {
                    idle_deadline
                } else {
                    client_deadline
                };
                read = Self::read_client_or_drain(stream, &mut buffer, deadline, state, idle_watch)
                    .await?;
            }
            let n: usize = match read {
                ClientRead::Bytes(n) => n,
                ClientRead::Draining => {
                    // Only a wait at a drain-safe point is ended (`drain_safe`).
                    Box::pin(Self::terminate_for_shutdown(stream, state, session)).await;
                    break;
                }
                ClientRead::IdleTimeout if permit_first => {
                    // `[multi_tenancy] idle_permit_timeout_ms`: the permit
                    // returns when the loop ends (after the teardown parking).
                    if let Some(h) = hold.as_ref() {
                        h.budget().note_idle_permit_timeout();
                    }
                    Box::pin(Self::terminate_idle_permit_session(stream, state, session)).await;
                    break;
                }
                ClientRead::IdleTimeout
                    if session
                        .copy_in_progress
                        .load(std::sync::atomic::Ordering::Relaxed)
                        || copy_sync_deadline.is_some() =>
                {
                    state
                        .metrics
                        .policy
                        .copy_input_timeouts
                        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    tracing::warn!(client = %session.client_addr, "COPY input stalled; ending session");
                    Box::pin(Self::refuse_with(
                        stream,
                        &Self::create_fatal_response(
                            "57014",
                            "terminating connection due to COPY input timeout",
                        ),
                        state.limits.client_write_timeout,
                    ))
                    .await;
                    // COPY input accepted by the socket may still be running
                    // on the backend. Cancel and drop its connection before
                    // returning the tenant permit, for simple COPY too.
                    Box::pin(Self::abandon_cycle_conn(
                        conns,
                        current_node.as_deref(),
                        session,
                        state,
                    ))
                    .await;
                    break;
                }
                ClientRead::IdleTimeout => {
                    // PostgreSQL's `idle_session_timeout` behaviour: tell the
                    // client why, then close. A session idle INSIDE an open
                    // transaction is terminated too — PostgreSQL splits that
                    // case out into the separate
                    // `idle_in_transaction_session_timeout` GUC, which this
                    // proxy does not implement. Leaving the loop (rather than
                    // returning here) keeps the normal teardown path, so under
                    // transaction/statement pooling the session's still-idle
                    // backend connections are parked for reuse as usual. A
                    // client in the middle of a Flush-split cycle gets no
                    // message; one a refusal answered is idle like any other.
                    if !tr.ext_dispatched || refused_open {
                        Box::pin(Self::terminate_idle_session(stream, state, session)).await;
                    }
                    break;
                }
                // Settled above: `read_client_bytes` never ends with it.
                ClientRead::BackendGone | ClientRead::CopyStateChanged => {
                    unreachable!("handled above")
                }
            };
            if let Some(h) = hold.as_mut() {
                h.set_idle(false);
            }

            if n == 0 {
                // Client disconnected
                break;
            }

            super::worker_local::record_bytes_received(&state.metrics, n as u64);

            // Bound a single in-flight message: refuse before the accumulation
            // buffer for one (possibly malicious) oversized frame can exhaust
            // memory. A legitimate client never needs a single >64 MiB message.
            if buffer.len().saturating_add(
                deferred_completion
                    .as_ref()
                    .map_or(0, |(wire, _)| wire.len()),
            ) > state.limits.max_pending_bytes
            {
                let emsg =
                    Self::create_error_response("53400", "message exceeds per-session size limit");
                let _ = stream.write_all(&emsg).await;
                let _ = stream.write_all(&Self::create_ready_for_query(b'I')).await;
                tracing::warn!(
                    client = %session.client_addr,
                    bytes = buffer.len(),
                    "inbound message exceeds size cap; closing connection"
                );
                return Ok(());
            }

            // Process all complete messages in buffer
            while let Some(msg) = codec.decode_message(&mut buffer)? {
                if cycle_refused {
                    // PostgreSQL's extended-query error recovery: after the
                    // cycle's ErrorResponse everything up to Sync is ignored
                    // (Flush and Query included); Sync gets ReadyForQuery.
                    // The backend never saw the cycle.
                    match msg.msg_type {
                        MessageType::Terminate => return Ok(()),
                        // A Flush batch of the cycle was answered with an
                        // error before it reached any backend
                        // (`refused_flush`): the Sync arm answers this Sync
                        // the same way (`cycle_refused` tells it), settling
                        // what the cycle left recorded and returning its
                        // permit.
                        MessageType::Sync if refused_flush => {}
                        MessageType::Sync => {
                            cycle_refused = false;
                            let rfq = Self::create_ready_for_query(b'I');
                            stream.write_all(&rfq).await.map_err(|e| {
                                ProxyError::client_error(format!("Client write error: {}", e))
                            })?;
                            super::worker_local::record_bytes_sent(
                                &state.metrics,
                                rfq.len() as u64,
                            );
                            super::worker_local::record_query_completed(&state.metrics);
                            continue;
                        }
                        _ => continue,
                    }
                }
                if let Some((mut wire, step)) = deferred_completion.take() {
                    if msg.msg_type == MessageType::Terminate {
                        return Ok(());
                    }
                    let next = step.next(&msg);
                    msg.encode_into(&mut wire);
                    match next {
                        Some(CompletionStep::Done) | None => {
                            // Re-enter ordinary handling from the cycle's
                            // first message. A declined proof must encounter
                            // normal admission once, rather than starting the
                            // same candidate again.
                            proved_completion = next.is_some();
                            declined_completion = next.is_none();
                            hooks_passed_once = true;
                            wire.extend_from_slice(&buffer);
                            buffer = wire;
                        }
                        Some(step) => deferred_completion = Some((wire, step)),
                    }
                    continue;
                }
                // A Parse, and a Bind that executes a statement of an earlier
                // cycle, pass the statement hooks before anything of them is
                // recorded. A rewrite replaces the Parse the proxy registers
                // and forwards. A refusal refuses the cycle: the message
                // becomes a Flush that the boundary below answers with the
                // hook's ErrorResponse, like any Flush batch refused before a
                // backend (what the proxy holds of the cycle is dropped, the
                // rest is discarded to its Sync, which gets ReadyForQuery).
                // A refused statement is never registered, so no later Bind
                // can re-prepare it.
                let mut hook_refusal: Option<(Vec<u8>, bool)> = None;
                let hooks_due = !std::mem::take(&mut hooks_passed_once);
                // Statement pooling: a `Parse` of `BEGIN` / `START TRANSACTION`
                // refuses its cycle (0A000), as a hook refusal does.
                let msg = if statement_pooling
                    && msg.msg_type == MessageType::Parse
                    && Self::parse_name_and_text(&msg.payload)
                        .and_then(|(_, text)| std::str::from_utf8(text).ok())
                        .is_some_and(Self::opens_transaction_block)
                {
                    if tr.ext_dispatched
                        || tr.ext_copy_end.is_some()
                        || session.copy_in_progress.load(Ordering::Relaxed)
                    {
                        Box::pin(Self::refuse_with(
                            stream,
                            &Self::create_fatal_response("0A000", STATEMENT_POOLING_TRANSACTION),
                            state.limits.client_write_timeout,
                        ))
                        .await;
                        return Ok(());
                    }
                    hook_refusal = Some((
                        Self::create_error_response("0A000", STATEMENT_POOLING_TRANSACTION),
                        msg.payload.first() == Some(&0),
                    ));
                    Message::empty(MessageType::Flush)
                } else {
                    msg
                };
                // `[pool_mode] prepared_statement_mode` (transaction /
                // statement pooling): a named Parse, or one of a SQL PREPARE,
                // is refused under "disable"; under "track" a SQL PREPARE the
                // session's registry has no room for is. The cycle is
                // refused like a hook refusal (discarded to its Sync).
                let prepare_refusal = (hook_refusal.is_none()
                    && msg.msg_type == MessageType::Parse
                    && config.pool_mode.pooled())
                .then(|| Self::parse_name_and_text(&msg.payload))
                .flatten()
                .and_then(|(name, text)| {
                    if !name.is_empty() && Self::named_parse_refused(config) {
                        return Some((
                            super::sql_prepared::DISABLED_SQLSTATE,
                            super::sql_prepared::DISABLED_MESSAGE.to_string(),
                        ));
                    }
                    let sql = std::str::from_utf8(text).ok()?;
                    Self::sql_prepare_refusal(sql, session, state, config)
                });
                let msg = match prepare_refusal {
                    Some((sqlstate, ref reason)) => {
                        if tr.ext_dispatched
                            || tr.ext_copy_end.is_some()
                            || session.copy_in_progress.load(Ordering::Relaxed)
                        {
                            Box::pin(Self::refuse_with(
                                stream,
                                &Self::create_fatal_response(sqlstate, reason),
                                state.limits.client_write_timeout,
                            ))
                            .await;
                            return Ok(());
                        }
                        hook_refusal = Some((
                            Self::create_error_response(sqlstate, reason),
                            msg.payload.first() == Some(&0),
                        ));
                        Message::empty(MessageType::Flush)
                    }
                    None => msg,
                };
                let msg = if ext_hooks_on
                    && hooks_due
                    && hook_refusal.is_none()
                    && (msg.msg_type == MessageType::Parse
                        || (msg.msg_type == MessageType::Bind && Self::execution_hooks_on(state)))
                {
                    match Box::pin(ext_hooks.on_message(
                        &msg,
                        &batch_defines,
                        &stmt_registry,
                        tr.tx_aborted,
                        session,
                        state,
                    ))
                    .await
                    {
                        StmtGate::Pass => msg,
                        StmtGate::Rewrite(sql) => Self::parse_with_sql(&msg, &sql),
                        StmtGate::Refuse { sqlstate, reason } => {
                            if tr.ext_dispatched
                                || tr.ext_copy_end.is_some()
                                || session.copy_in_progress.load(Ordering::Relaxed)
                            {
                                // Part of the cycle already runs on a
                                // backend, which would commit it at the
                                // client's Sync whatever the client is told
                                // here. Closing the session ends that cycle
                                // unfinished (`cancel_open_cycle`).
                                Box::pin(Self::refuse_with(
                                    stream,
                                    &Self::create_fatal_response(
                                        sqlstate.as_ref(),
                                        &format!(
                                            "{reason}; the cycle it belongs to is already open on the backend: connection closed"
                                        ),
                                    ),
                                    state.limits.client_write_timeout,
                                ))
                                .await;
                                return Ok(());
                            }
                            let unnamed_parse = msg.msg_type == MessageType::Parse
                                && msg.payload.first() == Some(&0);
                            hook_refusal = Some((
                                Self::create_error_response(sqlstate.as_ref(), &reason),
                                unnamed_parse,
                            ));
                            Message::empty(MessageType::Flush)
                        }
                    }
                } else {
                    msg
                };
                match msg.msg_type {
                    MessageType::Terminate => return Ok(()),

                    // ---- Simple query protocol ----
                    // A legacy FunctionCall is answered like a simple Query
                    // (a reply, then ReadyForQuery) and takes the same path
                    // as a request with no SQL text: no hook, rewrite or
                    // cache reads it, and `forward_function_call` decides by
                    // function OID whether it reaches a backend
                    // (`function_call`).
                    MessageType::Query | MessageType::FunctionCall => {
                        let fcall = (msg.msg_type == MessageType::FunctionCall)
                            .then(|| FunctionCallClass::of_message(config.function_call, &msg));
                        // Validate the complete request body before hooks,
                        // rewrites, cache answers or admission exemptions can
                        // interpret only its prefix. Closing avoids fabricating
                        // an idle/transaction status for a malformed request.
                        let query_end = if fcall.is_some() {
                            super::fastpath::function_call_oid(&msg.payload).map(|_| 0)
                        } else {
                            crate::protocol::simple_query_payload_end(&msg.payload)
                        };
                        let Some(query_end) = query_end else {
                            Box::pin(Self::refuse_with(
                                stream,
                                &Self::create_fatal_response(
                                    "08P01",
                                    if fcall.is_some() {
                                        "invalid FunctionCall payload"
                                    } else {
                                        "invalid simple Query payload"
                                    },
                                ),
                                state.limits.client_write_timeout,
                            ))
                            .await;
                            return Ok(());
                        };
                        // A fresh tally for the query's response (see
                        // `ClientSession::cycle_completions`).
                        Self::tally_reset(session);
                        ext_copy = false;
                        // A COPY lost before its end is over (PostgreSQL ends
                        // copy-in at any other message).
                        copy_lost = false;
                        // The query continues a cycle the backend holds open
                        // (a Flush dispatched part of it, or an extended COPY
                        // awaits its Sync): it is part of a request admitted
                        // already, so it goes to the connection holding the
                        // cycle (`cycle_node`) and is never refused by the
                        // rate limiter (which paces it) or an open circuit,
                        // nor answered from a cache; that backend's reply
                        // settles the cycle. Until it reaches the backend the
                        // cycle stays open behind the query's ReadyForQuery
                        // (`refused_open`). So does a query that arrives in
                        // copy-in (`copy_in`): PostgreSQL ends the COPY at it,
                        // failing the COPY without running it, so it goes to
                        // the COPY's own connection (`current_node`), whose
                        // ReadyForQuery ends the session's COPY.
                        let cycle_open = tr.ext_dispatched || tr.ext_copy_end.is_some();
                        let copy_in = session
                            .copy_in_progress
                            .load(std::sync::atomic::Ordering::Relaxed);
                        let continues_cycle = cycle_open || copy_in;
                        refused_open = continues_cycle;
                        // Whatever answers the query ends with ReadyForQuery.
                        refused_flush = false;
                        // PostgreSQL destroys the unnamed statement, and the
                        // unnamed portal, at every simple Query before it runs
                        // anything: however this one ends (refused, answered
                        // by a cache or a plugin, or run), the session has
                        // neither afterwards. The socket it reaches destroys
                        // its own (`forward_simple_query`); the others close
                        // theirs before a later batch could use them. Only
                        // while the cycle this query continues stays open (a
                        // plugin Block) are that cycle's own later batches not
                        // checked, and what they bind is unknown. A partly
                        // received cycle reaches the backend after the query,
                        // its own unnamed Parse included: what it binds is
                        // still recorded.
                        // A FunctionCall destroys neither.
                        if fcall.is_none() {
                            plugin_unnamed = None;
                            Self::orphan_unnamed(
                                conns,
                                UnnamedStale::query(
                                    session
                                        .last_rfq_status
                                        .load(std::sync::atomic::Ordering::Relaxed)
                                        != b'I',
                                ),
                            );
                            if pending.is_empty() && held_unnamed.is_none() {
                                unnamed_bound = if continues_cycle {
                                    Bound::Unknown
                                } else {
                                    Bound::Other
                                };
                                unnamed_node = None;
                                unnamed_facts = None;
                                session_unnamed_parse = None;
                                ext_hooks.clear_unnamed();
                            }
                        }
                        if tr.ext_copy_end.is_some() {
                            // An extended COPY ended without the Sync that
                            // settles it (libpq and tokio-postgres always send
                            // one): its completion may precede the query's
                            // response, and its transaction is not replayable.
                            // The query settles it once it reaches the backend
                            // (below); blocked before that by a plugin, the
                            // backend still awaits the Sync.
                            session
                                .cycle_counted
                                .store(false, std::sync::atomic::Ordering::Relaxed);
                            session
                                .tr_replay_tainted
                                .store(true, std::sync::atomic::Ordering::Relaxed);
                        }
                        if tr.track_gucs && ext_set.is_open() {
                            // Output the cycle produced may still precede the
                            // query's own response.
                            session
                                .cycle_counted
                                .store(false, std::sync::atomic::Ordering::Relaxed);
                            // A Query after a Flush leaves the extended cycle
                            // without its Sync: settle what may have run of it.
                            let outcome = ext_set.interrupt(
                                session
                                    .last_rfq_status
                                    .load(std::sync::atomic::Ordering::Relaxed),
                            );
                            if Self::tr_ext_set_outcome(tr, outcome, false, session, state)
                                && offload_on
                            {
                                session
                                    .reads_pinned
                                    .store(true, std::sync::atomic::Ordering::Relaxed);
                            }
                        }
                        // Only decode UTF-8 before hooks when a pre-hook gate
                        // (`statement_hooks_active` or `statement_pooling`)
                        // actually needs it; on the default path, `query_sql`
                        // below is the sole UTF-8 validation per statement.
                        #[cfg(any(
                            feature = "wasm-plugins",
                            feature = "multi-tenancy",
                            feature = "query-rewriting",
                            feature = "oads"
                        ))]
                        let need_hook_utf8 =
                            ext_hooks_on && fcall.is_none() && Self::statement_hooks_active(state);
                        #[cfg(not(any(
                            feature = "wasm-plugins",
                            feature = "multi-tenancy",
                            feature = "query-rewriting",
                            feature = "oads"
                        )))]
                        let need_hook_utf8 = false;
                        let need_stmt_pool_utf8 = statement_pooling && fcall.is_none();
                        let pre_hook_sql = if need_hook_utf8 || need_stmt_pool_utf8 {
                            std::str::from_utf8(&msg.payload[..query_end]).ok()
                        } else {
                            None
                        };
                        // A statement whose text is not UTF-8 cannot be read by
                        // the plugins, rewrite rules or tenant row filter: while
                        // one of them is active it is refused (22021) rather
                        // than passed through them unread (`ext_hooks`).
                        let unreadable = need_hook_utf8 && pre_hook_sql.is_none();
                        // Statement pooling: a lone `BEGIN` / `START
                        // TRANSACTION` is refused (0A000) and the session
                        // goes on.
                        let opens_block = need_stmt_pool_utf8
                            && pre_hook_sql.is_some_and(Self::opens_transaction_block);

                        // OADS simple-query hook seam (`oads.*` GUCs, SpecTX, TrustTags,
                        // DataLease, ContractSQL, SemCacheWire, BudgetSQL, CausalTrace, SemanticSQL).
                        #[cfg(feature = "oads")]
                        let (msg, query_end, oads_answered) = if state.oads_active()
                            && fcall.is_none()
                            && !continues_cycle
                            && !opens_block
                            && prepare_refusal.is_none()
                            && !unreadable
                        {
                            Box::pin(Self::run_oads_simple_query(
                                stream, msg, query_end, state, session,
                            ))
                            .await?
                        } else {
                            (msg, query_end, false)
                        };
                        #[cfg(not(feature = "oads"))]
                        let oads_answered = false;

                        // Keep one borrowed view of the SQL for the local
                        // refusal, admission, mirror, recovery, and tracking
                        // paths below.
                        let msg = msg;
                        let mut replaced_msg: Option<Message> = None;
                        let mut query_end = query_end;
                        let initial_query_sql = if fcall.is_some() {
                            None
                        } else {
                            std::str::from_utf8(&msg.payload[..query_end]).ok()
                        };

                        // `[pool_mode] prepared_statement_mode` (transaction /
                        // statement pooling): a SQL PREPARE is refused under
                        // "disable", and under "track" when the session's
                        // registry has no room for it (never a query that
                        // continues a cycle: only its backend settles it).
                        let prepare_refusal = initial_query_sql
                            .filter(|_| !continues_cycle)
                            .and_then(|sql| Self::sql_prepare_refusal(sql, session, state, config));
                        // Local pre-dispatch refusals (OADS synthetic reply,
                        // statement pooling, disabled PREPARE, unreadable UTF-8).
                        let mut answered = if oads_answered {
                            true
                        } else if opens_block {
                            let sent = Box::pin(Self::write_statement_refusal(
                                stream,
                                session,
                                "0A000",
                                STATEMENT_POOLING_TRANSACTION,
                            ))
                            .await?;
                            super::worker_local::record_bytes_sent(&state.metrics, sent);
                            true
                        } else if let Some((sqlstate, reason)) = prepare_refusal.as_ref() {
                            let sent = Box::pin(Self::write_statement_refusal(
                                stream, session, sqlstate, reason,
                            ))
                            .await?;
                            super::worker_local::record_bytes_sent(&state.metrics, sent);
                            true
                        } else if unreadable {
                            #[cfg(any(
                                feature = "wasm-plugins",
                                feature = "multi-tenancy",
                                feature = "query-rewriting",
                                feature = "oads"
                            ))]
                            {
                                let sent = Box::pin(Self::write_statement_refusal(
                                    stream,
                                    session,
                                    super::ext_hooks::UNREADABLE_SQLSTATE,
                                    super::ext_hooks::UNREADABLE_STATEMENT,
                                ))
                                .await?;
                                super::worker_local::record_bytes_sent(&state.metrics, sent);
                                true
                            }
                            #[cfg(not(any(
                                feature = "wasm-plugins",
                                feature = "multi-tenancy",
                                feature = "query-rewriting",
                                feature = "oads"
                            )))]
                            {
                                unreachable!("unreadable is always false without statement hooks")
                            }
                        } else {
                            false
                        };
                        // Unified statement admission (Row 23) runs here ahead
                        // of the tenant active-query gate, mirror, and idle
                        // lost-backend check so refused or plugin-cached
                        // queries never take a tenant permit, reach the mirror,
                        // or close on an idle backend disconnect. Zero-cost
                        // bypass when `any_policy_active(state)` is false.
                        let mut pre_admitted: Option<super::relay::PreAdmittedSimple> = None;
                        if !answered
                            && fcall.is_none()
                            && super::admission::any_policy_active(state)
                        {
                            if let Some(raw_sql) = initial_query_sql {
                                if !super::relay::may_be_proxy_control_sql(
                                    raw_sql,
                                    continues_cycle,
                                    state,
                                ) {
                                    // Run Stages 1–4 (anomaly -> plugins -> rewrite -> tenant)
                                    // ahead of `hold`, mirror, and `tr.lost_backend`, deferring
                                    // Stage 5 (`[rate_limit]`) to `forward_simple_query_inner`
                                    // (mirroring extended-protocol `Parse` -> `Sync`) so tenant
                                    // active-query caps (`53300`) keep precedence over rate
                                    // limits (`53400`) and failover replay never double-charges.
                                    if state.sharding.is_none()
                                        && !super::admission::any_transform_policy_active(state)
                                    {
                                        #[cfg(feature = "anomaly-detection")]
                                        if !raw_sql.is_empty() {
                                            Self::record_anomaly_sql(raw_sql, state, session);
                                        }
                                        pre_admitted = Some(super::relay::PreAdmittedSimple {
                                            route: RouteOverride::None,
                                            #[cfg(feature = "query-cache")]
                                            original_sql: None,
                                        });
                                    } else {
                                        let rl_mode = super::admission::RateLimitMode::Defer;
                                        let admitted =
                                            if state.sharding.is_some() && !continues_cycle {
                                                Box::pin(super::admission::admit_sharded_statement(
                                                    raw_sql, session, state, config, rl_mode,
                                                ))
                                                .await
                                            } else {
                                                Box::pin(super::admission::admit_pg_statement(
                                                    super::admission::AdmissionEntryPoint::PgSimple,
                                                    raw_sql,
                                                    session,
                                                    state,
                                                    config,
                                                    rl_mode,
                                                ))
                                                .await
                                            };
                                        match admitted {
                                            Ok(admitted) => {
                                                #[cfg(feature = "wasm-plugins")]
                                                if !continues_cycle {
                                                    if let Some(bytes) = admitted.cached.as_deref()
                                                    {
                                                        let status = session.last_rfq_status.load(
                                                            std::sync::atomic::Ordering::Relaxed,
                                                        );
                                                        match Self::synthesise_cached_response(
                                                            bytes, status,
                                                        ) {
                                                            Ok(reply) => {
                                                                stream
                                                                    .write_all(&reply)
                                                                    .await
                                                                    .map_err(|e| {
                                                                        ProxyError::Network(
                                                                            format!(
                                                                                "Write error: {}",
                                                                                e
                                                                            ),
                                                                        )
                                                                    })?;
                                                                super::worker_local::record_bytes_sent(
                                                                    &state.metrics,
                                                                    reply.len() as u64,
                                                                );
                                                                answered = true;
                                                            }
                                                            Err(e) => {
                                                                tracing::warn!(
                                                                    error = %e,
                                                                    "failed to synthesise cached response; falling back to backend"
                                                                );
                                                            }
                                                        }
                                                    }
                                                }
                                                if !answered {
                                                    let sql_changed = admitted.sql_changed();
                                                    let route = admitted.route;
                                                    if admitted.rewritten_by_rule {
                                                        session.cycle_counted.store(
                                                            false,
                                                            std::sync::atomic::Ordering::Relaxed,
                                                        );
                                                    }
                                                    let replaced = if sql_changed {
                                                        session.tr_replay_tainted.store(
                                                            true,
                                                            std::sync::atomic::Ordering::Relaxed,
                                                        );
                                                        let orig = raw_sql.to_string();
                                                        let encoded =
                                                            crate::protocol::QueryMessage {
                                                                query: admitted.sql.into_owned(),
                                                            }
                                                            .encode();
                                                        Some((encoded, orig))
                                                    } else {
                                                        None
                                                    };
                                                    #[cfg(feature = "query-cache")]
                                                    let original_sql =
                                                        if let Some((encoded, orig)) = replaced {
                                                            query_end = encoded.payload.len() - 1;
                                                            replaced_msg = Some(encoded);
                                                            Some(orig)
                                                        } else {
                                                            None
                                                        };
                                                    #[cfg(not(feature = "query-cache"))]
                                                    if let Some((encoded, _orig)) = replaced {
                                                        query_end = encoded.payload.len() - 1;
                                                        replaced_msg = Some(encoded);
                                                    }
                                                    pre_admitted =
                                                        Some(super::relay::PreAdmittedSimple {
                                                            route,
                                                            #[cfg(feature = "query-cache")]
                                                            original_sql,
                                                        });
                                                }
                                            }
                                            Err(refusal) => {
                                                let sent = Box::pin(Self::write_statement_refusal(
                                                    stream,
                                                    session,
                                                    refusal.sqlstate(),
                                                    &refusal.message,
                                                ))
                                                .await?;
                                                super::worker_local::record_bytes_sent(
                                                    &state.metrics,
                                                    sent,
                                                );
                                                answered = true;
                                            }
                                        }
                                    }
                                }
                            }
                        }
                        let active_msg = replaced_msg.as_ref().unwrap_or(&msg);
                        let query_sql = if fcall.is_some() {
                            None
                        } else if replaced_msg.is_some() {
                            std::str::from_utf8(&active_msg.payload[..query_end]).ok()
                        } else {
                            initial_query_sql
                        };
                        if answered {
                            super::worker_local::record_query_completed(&state.metrics);
                            // The client is idle again (ReadyForQuery). A
                            // permit the session still holds returns, after
                            // the pool parked the connection, as after any
                            // answered query, unless the session is not idle
                            // (a transaction, a cycle still open on the
                            // backend). A Query after a Flush batch refused
                            // before any backend never gets here: it is
                            // discarded with the rest of that cycle.
                            #[cfg(feature = "pool-modes")]
                            if !tr.ext_dispatched && tr.ext_copy_end.is_none() {
                                Self::release_to_pool_if_idle(
                                    conns,
                                    current_node.as_deref(),
                                    session,
                                    state,
                                    config,
                                )
                                .await;
                            }
                            Self::tenant_query_release_if_idle(
                                hold,
                                session,
                                Self::cycle_keeps_permit(
                                    !pending.is_empty() || held_unnamed.is_some(),
                                    tr,
                                    refused_open,
                                    cycle_node.as_deref(),
                                    conns,
                                ),
                                Self::session_locks_held(track_session_locks, conns),
                            );
                            continue;
                        }

                        // ac858d61400b: a request that starts while the
                        // session is idle takes one of its tenant's
                        // active-query permits (refused requests are never
                        // mirrored). Inside a transaction the session already
                        // holds one. A FunctionCall the configured mode
                        // refuses is answered below without one.
                        if let Some(h) = hold.as_mut() {
                            if !h.is_held()
                                && fcall != Some(FunctionCallClass::Refused)
                                && !session
                                    .in_transaction
                                    .load(std::sync::atomic::Ordering::Relaxed)
                            {
                                let gate = h.budget();
                                match gate.try_acquire_query() {
                                    Some(p) => h.hold(p),
                                    None => match Box::pin(Self::gate_slow_path(
                                        GateCtx {
                                            gate,
                                            client: stream,
                                            buffer: &mut buffer,
                                            conns,
                                            tr,
                                            nodes: [&mut home_node, &mut current_node],
                                            cycle_node: cycle_node.as_deref(),
                                            offload_on,
                                            session,
                                            state,
                                            config,
                                        },
                                        query_sql,
                                    ))
                                    .await?
                                    {
                                        QueryGateWait::Admitted(p, _) => h.hold(p),
                                        QueryGateWait::Exempt => {}
                                        QueryGateWait::ClientGone => return Ok(()),
                                        refused => {
                                            // Nothing ran: the status stays 'I'.
                                            Box::pin(Self::write_query_refusal(
                                                stream, state, refused, true,
                                            ))
                                            .await?;
                                            continue;
                                        }
                                    },
                                }
                            }
                        }

                        // [switchover] hold gate (W05-1): a request that may
                        // write waits here while a hold is active, before
                        // mirror.offer, the re-home check and the routing, so
                        // one released after the leader moved is re-homed and
                        // sent to the new primary (and mirror queues drain
                        // cleanly during cutover). One atomic load while idle.
                        if state.switchover.gate.holds_requests()
                            && !continues_cycle
                            && !tr.tx_aborted
                            && fcall != Some(FunctionCallClass::Refused)
                        {
                            if let Some(refusal) = Box::pin(Self::switchover_gate(
                                Self::gate_simple_may_write(fcall.is_some(), query_sql),
                                session,
                                state,
                                config,
                            ))
                            .await
                            {
                                let sent = Box::pin(Self::answer_gate_refusal(
                                    stream, session, refusal, true,
                                ))
                                .await?;
                                super::worker_local::record_bytes_sent(&state.metrics, sent);
                                super::worker_local::record_query_completed(&state.metrics);
                                #[cfg(feature = "pool-modes")]
                                if !tr.ext_dispatched && tr.ext_copy_end.is_none() {
                                    Self::release_to_pool_if_idle(
                                        conns,
                                        current_node.as_deref(),
                                        session,
                                        state,
                                        config,
                                    )
                                    .await;
                                }
                                Self::tenant_query_release_if_idle(
                                    hold,
                                    session,
                                    Self::cycle_keeps_permit(
                                        !pending.is_empty() || held_unnamed.is_some(),
                                        tr,
                                        refused_open,
                                        cycle_node.as_deref(),
                                        conns,
                                    ),
                                    Self::session_locks_held(track_session_locks, conns),
                                );
                                continue;
                            }
                        }

                        // Traffic mirror: offer the (final, post-rewrite)
                        // statement to the secondary backend. Non-blocking —
                        // never delays the client path. After a migration
                        // cutover the statement itself goes there.
                        let mirror = state.mirror.as_ref();
                        if let Some(mirror) = mirror.filter(|_| state.cutover.load().is_none()) {
                            let missed = match query_sql {
                                Some(sql) => {
                                    let is_write = Self::is_write_query(sql);
                                    mirror.offer(sql, is_write);
                                    !is_write
                                        && mirror.writes_only()
                                        && match Self::tr_classify(sql, &state.tr_read_policy) {
                                            StmtKind::Write => true,
                                            // `BEGIN; INSERT ...; COMMIT`
                                            StmtKind::Commit => {
                                                !crate::replay_sql::single_statement(sql)
                                            }
                                            _ => false,
                                        }
                                }
                                None => true,
                            };
                            mirror.note_unmirrored(usize::from(missed));
                        }

                        // Aborted-transaction emulation after an in-session
                        // failover: the client's transaction died with the old
                        // backend, so until it ends the transaction every other
                        // statement is refused exactly as PostgreSQL would
                        // (25P02) — never run in autocommit on the new backend.
                        if tr.tx_aborted {
                            let pending_non_empty = !pending.is_empty() || held_unnamed.is_some();
                            let cycle_node_ref = cycle_node.as_deref();
                            Box::pin(async {
                                let sql = query_sql.unwrap_or("");
                                let mut resp = if Self::tr_ends_transaction(sql) {
                                    tr.tx_aborted = false;
                                    Self::note_ready_for_query(session, b'I', false);
                                    Self::journal_discard(session, b'I');
                                    let mut r = Self::create_command_complete("ROLLBACK");
                                    r.extend_from_slice(&Self::create_ready_for_query(b'I'));
                                    r
                                } else {
                                    Self::note_ready_for_query(session, b'E', true);
                                    Self::journal_discard(session, b'E');
                                    let mut r = Self::create_error_response(
                                        "25P02",
                                        "current transaction is aborted, commands ignored until end of transaction block (aborted by proxy failover)",
                                    );
                                    r.extend_from_slice(&Self::create_ready_for_query(b'E'));
                                    r
                                };
                                stream.write_all(&resp).await.map_err(|e| {
                                    ProxyError::client_error(format!("Client write error: {}", e))
                                })?;
                                // Nothing reached a backend: no setting changed.
                                tr.skip_settings = true;
                                Self::tr_after_simple_with_sql(
                                    tr, active_msg, query_sql, session, state,
                                )
                                .await;
                                // Whatever the lost backend had open died with it.
                                tr.ext_dispatched = false;
                                tr.ext_copy_end = None;
                                refused_open = false;
                                super::worker_local::record_bytes_sent(
                                    &state.metrics,
                                    resp.len() as u64,
                                );
                                super::worker_local::record_query_completed(&state.metrics);
                                // A synthesized ROLLBACK ended the transaction:
                                // under transaction/statement pooling the
                                // replacement connection is parked first (a 25P02
                                // leaves the session in its transaction, and it is
                                // kept), then the tenant permit returns.
                                #[cfg(feature = "pool-modes")]
                                Self::release_to_pool_if_idle(
                                    conns,
                                    current_node.as_deref(),
                                    session,
                                    state,
                                    config,
                                )
                                .await;
                                Self::tenant_query_release_if_idle(
                                    hold,
                                    session,
                                    Self::cycle_keeps_permit(
                                        pending_non_empty,
                                        tr,
                                        refused_open,
                                        cycle_node_ref,
                                        conns,
                                    ),
                                    Self::session_locks_held(track_session_locks, conns),
                                );
                                resp.clear();
                                Ok::<(), ProxyError>(())
                            })
                            .await?;
                            continue;
                        }

                        #[cfg(feature = "wasm-plugins")]
                        let forward_start = state
                            .plugin_manager
                            .as_ref()
                            .is_some_and(|pm| pm.has_hook(HookType::PostQuery))
                            .then(std::time::Instant::now);
                        let mut fault: Option<BackendFault> = None;
                        // Read offload: a statement that leaves connection-local
                        // state keeps the session's reads on its home node.
                        if offload_on
                            && !session
                                .reads_pinned
                                .load(std::sync::atomic::Ordering::Relaxed)
                            && query_sql.is_some_and(Self::pins_reads)
                        {
                            session
                                .reads_pinned
                                .store(true, std::sync::atomic::Ordering::Relaxed);
                        }
                        if let Some(moved) = Self::check_home_moved(
                            conns,
                            home_node.as_deref(),
                            current_node.as_deref(),
                            offload_on,
                            state,
                            config,
                        ) {
                            Box::pin(Self::apply_rehome(
                                moved,
                                conns,
                                [&mut home_node, &mut current_node],
                                tr,
                                session,
                                state,
                            ))
                            .await;
                        }
                        let status_before_request = session
                            .last_rfq_status
                            .load(std::sync::atomic::Ordering::Relaxed);
                        let fr = match tr.lost_backend.take() {
                            // The session's backend died while idle: the request
                            // was certainly not delivered anywhere.
                            Some(lost) => {
                                fault = Some(BackendFault {
                                    node: lost,
                                    phase: FaultPhase::NotDelivered,
                                    progress: ResponseProgress::default(),
                                    kind: None,
                                    class: crate::FailureClass::NodeFault,
                                    error: "backend connection closed while the session was idle"
                                        .to_string(),
                                });
                                Err(ProxyError::Connection(
                                    "backend connection lost".to_string(),
                                ))
                            }
                            None => {
                                // What a branch move would leave behind.
                                session.branch_blockers.store(
                                    tr.bound.blocking(false, false),
                                    std::sync::atomic::Ordering::Relaxed,
                                );
                                // [batch] (W05-3): whether this INSERT may be
                                // coalesced, as far as only this loop knows.
                                if state.batcher.is_some() {
                                    session.batch_eligible.store(
                                        Self::batch_eligible_of(
                                            tr,
                                            fcall.is_none()
                                                && !continues_cycle
                                                && pending.is_empty()
                                                && held_unnamed.is_none()
                                                && status_before_request == b'I',
                                            query_sql,
                                        ),
                                        std::sync::atomic::Ordering::Relaxed,
                                    );
                                }
                                let stamp_err = if config.commit_outcome.enabled
                                    && config.effective_tr_mode() == TrMode::Transaction
                                    && state.sharding.is_none()
                                    && status_before_request == b'T'
                                    && fcall.is_none()
                                    && !tr.tx_aborted
                                    && !tr.ext_dispatched
                                    && tr.ext_copy_end.is_none()
                                    && query_sql
                                        .is_some_and(super::commit_outcome::is_plain_commit_sql)
                                {
                                    Box::pin(Self::stamp_simple_commit_cold(
                                        conns,
                                        current_node.as_deref(),
                                        tr,
                                        session,
                                        state,
                                        config,
                                    ))
                                    .await
                                } else {
                                    None
                                };
                                if let Some((node_owned, e)) = stamp_err {
                                    fault = Some(BackendFault {
                                        node: node_owned,
                                        phase: FaultPhase::NotDelivered,
                                        progress: ResponseProgress::default(),
                                        kind: Some(StmtKind::Commit),
                                        class: crate::FailureClass::NodeFault,
                                        error: e.to_string(),
                                    });
                                    Err(e)
                                } else {
                                    let fwd = ForwardCtx {
                                        client: stream,
                                        conns,
                                        current_node: current_node.as_deref(),
                                        reads: &ReadRouting {
                                            offload_on,
                                            may_offload: offload_on
                                                && !tr.guc_cap_hit
                                                && !Self::standby_blocked_by_serializable(
                                                    session, tr,
                                                )
                                                && !session
                                                    .reads_pinned
                                                    .load(std::sync::atomic::Ordering::Relaxed),
                                            batch_reads: false,
                                            batch_whole: true,
                                            gucs: &tr.gucs,
                                            guc_epoch: tr.guc_epoch,
                                            read_your_writes: ryw,
                                        },
                                        session,
                                        state,
                                        config,
                                        fault: &mut fault,
                                        continues_cycle: cycle_node
                                            .as_deref()
                                            .filter(|_| cycle_open)
                                            .or_else(|| current_node.as_deref().filter(|_| copy_in))
                                            .map(|node| OpenCycle { node, runs: true }),
                                    };
                                    if fcall.is_some() {
                                        Box::pin(Self::forward_function_call(fwd, active_msg)).await
                                    } else {
                                        let r = Self::forward_simple_query_prevalidated_sql(
                                            fwd,
                                            active_msg,
                                            query_end,
                                            query_sql,
                                            pre_admitted.as_ref(),
                                        )
                                        .await;
                                        if config.commit_outcome.enabled && r.is_ok() {
                                            tr.inflight_commit_token = None;
                                        }
                                        r
                                    }
                                }
                            }
                        };
                        #[cfg(feature = "wasm-plugins")]
                        if let Some(started) = forward_start {
                            Self::fire_post_query_hook(
                                active_msg,
                                session,
                                state,
                                &fr,
                                started.elapsed(),
                            );
                        }
                        // The backend that held the session's open cycle failed
                        // (the recovery cleared `ext_dispatched`).
                        let mut faulted = false;
                        let (used_node, sent) = match fr {
                            Ok(v) => v,
                            Err(e) => match fault.take() {
                                Some(f) => {
                                    faulted = true;
                                    match Box::pin(Self::tr_handle_fault(
                                        TrRecovery {
                                            client: stream,
                                            conns,
                                            current_node: &mut current_node,
                                            tr,
                                            cycle_node: cycle_node.as_deref(),
                                            registry: &stmt_registry,
                                            session,
                                            state,
                                            config,
                                        },
                                        f,
                                        InFlight::Simple(active_msg),
                                    ))
                                    .await?
                                    {
                                        Some(v) => v,
                                        None => return Ok(()),
                                    }
                                }
                                None => {
                                    if matches!(e, ProxyError::NoHealthyNodes) {
                                        if tr.ext_dispatched {
                                            return Ok(());
                                        }
                                        Box::pin(Self::send_no_healthy_nodes(
                                            stream, session, true,
                                        ))
                                        .await;
                                        return Ok(());
                                    }
                                    return Err(e);
                                }
                            },
                        };
                        if offload_on {
                            Self::note_home(
                                &mut home_node,
                                used_node.as_deref(),
                                session,
                                state,
                                config,
                            );
                        }
                        // The query ends a cycle the backend holds open (one a
                        // Flush dispatched, or an extended COPY awaiting its
                        // Sync) only when it reached that backend (a query
                        // continuing a cycle goes nowhere else: `OpenCycle`),
                        // or that backend failed. Blocked before it by a route
                        // plugin, it leaves the cycle open there: the permit
                        // stays held and the connection pinned until a later
                        // request settles it, and the session idles meanwhile
                        // (`refused_open`). After a fault the query reached a
                        // backend only when the recovery re-ran it there: one
                        // the recovery answered with an error (the session
                        // moved to the replacement all the same) ran nowhere.
                        let reached = used_node.is_some() && (!faulted || tr.fault_resent);
                        let settled = faulted || reached;
                        // Refused before any backend (rate limit, open circuit,
                        // route-plugin Block): nothing ran, so nothing is recorded.
                        let refused = !faulted && used_node.is_none();
                        if let Some(n) = used_node {
                            current_node = Some(n);
                        }
                        // The query ended the COPY it reached in copy-in (its
                        // ReadyForQuery is in): the COPY failed and loaded
                        // nothing, as at a CopyFail.
                        if copy_in
                            && reached
                            && !session
                                .copy_in_progress
                                .load(std::sync::atomic::Ordering::Relaxed)
                        {
                            Box::pin(Self::copy_drained(tr, false, session, state, config)).await;
                        }
                        // `[pool_mode] prepared_statement_mode = "track"`: what
                        // the query's statements did to the session's
                        // SQL-prepared statements, read before the tally of
                        // its completions is reset.
                        if reached && config.pool_mode.pooled() {
                            if let Some(sql) =
                                query_sql.filter(|sql| super::sql_prepared::may_change(sql))
                            {
                                let (completed, _) = Self::tally(session);
                                Self::note_sql_prepares(
                                    conns,
                                    current_node.as_deref(),
                                    &super::sql_prepared::statements(sql),
                                    completed,
                                    session,
                                    state,
                                    config,
                                );
                            }
                        }
                        if refused {
                            Self::tr_discard_refused(tr, session);
                            if !session
                                .copy_in_progress
                                .load(std::sync::atomic::Ordering::Relaxed)
                            {
                                Self::tally_reset(session);
                            }
                        } else {
                            if reached
                                && !tr.track_gucs
                                && !session.last_response_error.load(Ordering::Relaxed)
                            {
                                if let Some(sql) = query_sql {
                                    Self::observe_helios_min_lsn_sql(sql, session);
                                }
                            }
                            Self::tr_after_simple_with_sql(
                                tr, active_msg, query_sql, session, state,
                            )
                            .await;
                        }
                        Self::sync_session_gucs(tr, session, &mut synced_guc_state);
                        if settled {
                            tr.ext_dispatched = false;
                            tr.ext_copy_end = None;
                            refused_open = false;
                        }
                        // Only a statement a backend answered can have taken
                        // or released a session-level lock, on the connection
                        // that answered it: one refused or answered before any
                        // backend (rate limit, open circuit, route-plugin
                        // Block, a cache hit, a failover's error) left them as
                        // they were, and `last_response_error` still describes
                        // an earlier reply. Locks of a connection the session
                        // lost died with it.
                        // An arbitrary function called by OID
                        // (`function_call = "any"`) may have taken one.
                        // What ran of a cycle the query ended came first.
                        if track_session_locks && reached {
                            let unlocked = unlocks.ended_by_query() && !copy_in;
                            if let Some(bc) = current_node.as_ref().and_then(|n| conns.get_mut(n)) {
                                if unlocked {
                                    bc.session_locks = false;
                                }
                                if let Some(sql) = query_sql {
                                    Self::note_session_locks(&mut bc.session_locks, sql, session);
                                } else if fcall == Some(FunctionCallClass::Unknown) {
                                    bc.session_locks = true;
                                }
                            }
                        }
                        // State only this backend has (temporary objects, held
                        // cursors, SQL prepared statements, LISTEN, advisory
                        // locks): a failover that cannot recreate it ends the
                        // session instead (`session_bound`).
                        if reached {
                            let effect = match query_sql {
                                Some(sql) => super::session_bound::text_effect(sql),
                                None if fcall == Some(FunctionCallClass::Unknown) => {
                                    super::session_bound::any_function_effect()
                                }
                                None => super::session_bound::Effect::default(),
                            };
                            if (effect.sets & super::session_bound::SETTINGS) != 0
                                && !session
                                    .last_response_error
                                    .load(std::sync::atomic::Ordering::Relaxed)
                                && query_sql.is_some_and(|s| {
                                    crate::protocol::leads_with_keyword(
                                        crate::protocol::skip_leading_comments(s).as_bytes(),
                                        "USE",
                                    )
                                })
                            {
                                session
                                    .database_switched
                                    .store(true, std::sync::atomic::Ordering::Relaxed);
                                session
                                    .reads_pinned
                                    .store(true, std::sync::atomic::Ordering::Relaxed);
                            }
                            #[cfg(feature = "pool-modes")]
                            if !session_pooling
                                && (session.reset_on_owner_change()
                                    || session.skip_clean_reset()
                                    || config.pool_mode.multiplex_session_settings)
                            {
                                Self::note_simple_owner_dirty_cold(
                                    conns,
                                    current_node.as_deref(),
                                    effect,
                                    fcall,
                                    query_sql,
                                    copy_in,
                                    session,
                                    config,
                                );
                            }
                            tr.bound.apply(
                                effect,
                                status_before_request,
                                session
                                    .last_rfq_status
                                    .load(std::sync::atomic::Ordering::Relaxed),
                                // What follows a COPY has yet to run.
                                session.last_response_error.load(Ordering::Relaxed)
                                    || session.copy_in_progress.load(Ordering::Relaxed),
                            );
                            if let Some(sql) = query_sql {
                                Self::tr_note_session_objects(
                                    tr,
                                    sql,
                                    Self::tr_volatile_scan(state),
                                    status_before_request,
                                    session
                                        .last_rfq_status
                                        .load(std::sync::atomic::Ordering::Relaxed),
                                    session
                                        .last_response_error
                                        .load(std::sync::atomic::Ordering::Relaxed),
                                );
                            }
                        }
                        // Transaction/Statement pooling: park the connection
                        // back to the shared pool once the session is idle
                        // (never with a cycle still open on it).
                        #[cfg(feature = "pool-modes")]
                        if (!session_pooling || state.sharding.is_some())
                            && !tr.ext_dispatched
                            && tr.ext_copy_end.is_none()
                        {
                            Self::release_used_conns(
                                conns,
                                current_node.as_deref(),
                                session,
                                state,
                                config,
                            )
                            .await;
                        }
                        // ...then return the tenant permit, so the waiter it
                        // wakes finds the connection parked. A partly
                        // received extended cycle keeps it.
                        Self::tenant_query_release_if_idle(
                            hold,
                            session,
                            Self::cycle_keeps_permit(
                                !pending.is_empty() || held_unnamed.is_some(),
                                tr,
                                refused_open,
                                cycle_node.as_deref(),
                                conns,
                            ),
                            Self::session_locks_held(track_session_locks, conns),
                        );
                        super::worker_local::record_bytes_sent(&state.metrics, sent);
                        super::worker_local::record_query_completed(&state.metrics);
                    }

                    // ---- Extended query protocol: accumulate until Sync/Flush ----
                    MessageType::Parse
                    | MessageType::Bind
                    | MessageType::Describe
                    | MessageType::Execute
                    | MessageType::Close => {
                        if pending.is_empty() && held_unnamed.is_none() && !tr.ext_dispatched {
                            let proved = std::mem::take(&mut proved_completion);
                            let declined = std::mem::take(&mut declined_completion);
                            // ac858d61400b: the cycle's first message takes
                            // one of the tenant's active-query permits, before
                            // anything of the cycle is recorded, so a refusal
                            // leaves nothing to undo.
                            if let Some(h) = hold.as_mut() {
                                if !h.is_held()
                                    && !session
                                        .in_transaction
                                        .load(std::sync::atomic::Ordering::Relaxed)
                                {
                                    let gate = h.budget();
                                    match gate.try_acquire_query() {
                                        Some(p) => h.hold(p),
                                        None if proved => {}
                                        None => {
                                            // A completion candidate (COMMIT /
                                            // ROLLBACK PREPARED) is set aside
                                            // until its whole cycle proves it.
                                            let candidate = (!declined
                                                && tr.ext_copy_end.is_none()
                                                && !session
                                                    .copy_in_progress
                                                    .load(std::sync::atomic::Ordering::Relaxed))
                                            .then(|| CompletionStep::start(&msg, &stmt_registry))
                                            .flatten();
                                            if let Some(step) = candidate {
                                                deferred_completion = Some((msg.encode(), step));
                                                continue;
                                            }
                                            match Box::pin(Self::gate_slow_path(
                                                GateCtx {
                                                    gate,
                                                    client: stream,
                                                    buffer: &mut buffer,
                                                    conns,
                                                    tr,
                                                    nodes: [&mut home_node, &mut current_node],
                                                    cycle_node: cycle_node.as_deref(),
                                                    offload_on,
                                                    session,
                                                    state,
                                                    config,
                                                },
                                                None,
                                            ))
                                            .await?
                                            {
                                                QueryGateWait::Admitted(p, _) => h.hold(p),
                                                QueryGateWait::Exempt => {}
                                                QueryGateWait::ClientGone => return Ok(()),
                                                refused => {
                                                    // The ErrorResponse goes out at
                                                    // once; this message is the
                                                    // first of the discarded cycle.
                                                    Box::pin(Self::write_query_refusal(
                                                        stream, state, refused, false,
                                                    ))
                                                    .await?;
                                                    // PostgreSQL destroys the
                                                    // unnamed statement before it
                                                    // parses an unnamed Parse, so
                                                    // even one that fails leaves
                                                    // none.
                                                    if msg.msg_type == MessageType::Parse
                                                        && Self::parse_stmt_name(&msg.payload)
                                                            .is_empty()
                                                    {
                                                        Self::orphan_unnamed(
                                                            conns,
                                                            UnnamedStale::STATEMENT,
                                                        );
                                                        unnamed_bound = Bound::Other;
                                                        unnamed_node = None;
                                                        unnamed_facts = None;
                                                        session_unnamed_parse = None;
                                                        ext_hooks.clear_unnamed();
                                                    }
                                                    cycle_refused = true;
                                                    continue;
                                                }
                                            }
                                        }
                                    }
                                }
                            }
                            // A new cycle: a fresh tally for its responses.
                            Self::tally_reset(session);
                            copy_lost = false;
                            if tr.ext_copy_end.is_some() {
                                // An extended COPY's completion may still be
                                // in flight ahead of them.
                                session
                                    .cycle_counted
                                    .store(false, std::sync::atomic::Ordering::Relaxed);
                            }
                        }
                        // Whether this message is appended to `pending`. An
                        // unnamed Parse held aside for promotion is the lone
                        // exception (resolved at the batch boundary).
                        let mut add_to_pending = true;
                        match msg.msg_type {
                            MessageType::Parse => {
                                // Register named statements so they can be
                                // re-prepared on a different backend later, and
                                // memoize lexical facts once per definition.
                                let name = Self::parse_stmt_name(&msg.payload);
                                let unnamed = name.is_empty();
                                let parsed_facts =
                                    PreparedStmtFacts::from_parse_payload(&msg.payload);
                                if unnamed {
                                    plugin_unnamed = None;
                                    batch_closed_unnamed = false;
                                    batch_parsed_unnamed = true;
                                }
                                if tr.track_gucs {
                                    let replaced = if unnamed {
                                        matches!(unnamed_bound, Bound::Set(_) | Bound::Unknown)
                                    } else {
                                        stmt_facts.get(name).is_some_and(|f| f.is_set_like())
                                    };
                                    ext_set.on_parse(
                                        !unnamed,
                                        parsed_facts.is_set_like(),
                                        replaced,
                                    );
                                    if unnamed {
                                        unnamed_bound = parsed_facts.tr_bound().clone();
                                    }
                                }
                                if unnamed {
                                    if tr.tx_aborted {
                                        let undo =
                                            aborted_undo.get_or_insert_with(Default::default);
                                        if undo.unnamed_facts.is_none() {
                                            undo.unnamed_facts = Some(unnamed_facts.clone());
                                        }
                                        if undo.unnamed_parse.is_none() {
                                            undo.unnamed_parse =
                                                Some(session_unnamed_parse.clone());
                                        }
                                    }
                                    unnamed_facts = Some(Arc::clone(&parsed_facts));
                                } else {
                                    let name = name.to_string();
                                    let existed = stmt_registry.contains_key(&name);
                                    // Cap distinct prepared statements per session so a
                                    // client issuing unbounded named `Parse`s can't grow
                                    // `stmt_registry` without limit.
                                    if !existed
                                        && stmt_registry.len()
                                            >= state.limits.max_prepared_statements
                                    {
                                        let emsg = Self::create_error_response(
                                            "54000",
                                            "too many prepared statements for this session",
                                        );
                                        let _ = stream.write_all(&emsg).await;
                                        let _ = stream
                                            .write_all(&Self::create_ready_for_query(b'I'))
                                            .await;
                                        tracing::warn!(
                                            client = %session.client_addr,
                                            limit = state.limits.max_prepared_statements,
                                            "prepared-statement cap exceeded; closing connection"
                                        );
                                        return Ok(());
                                    }
                                    let encoded = msg.encode().freeze();
                                    // Bound the AGGREGATE bytes retained, not just the
                                    // count: a (possibly re-Parsed) statement that would
                                    // push the session over the byte cap is refused.
                                    let old_len =
                                        stmt_registry.get(&name).map(|b| b.len()).unwrap_or(0);
                                    let projected =
                                        stmt_registry_bytes.saturating_sub(old_len) + encoded.len();
                                    if projected > state.limits.max_prepared_bytes {
                                        let emsg = Self::create_error_response(
                                            "54000",
                                            "prepared-statement memory limit exceeded for this session",
                                        );
                                        let _ = stream.write_all(&emsg).await;
                                        let _ = stream
                                            .write_all(&Self::create_ready_for_query(b'I'))
                                            .await;
                                        tracing::warn!(
                                            client = %session.client_addr,
                                            limit = state.limits.max_prepared_bytes,
                                            "prepared-statement byte cap exceeded; closing connection"
                                        );
                                        return Ok(());
                                    }
                                    let previous = stmt_registry.insert(name.clone(), encoded);
                                    let previous_facts =
                                        stmt_facts.insert(name.clone(), Arc::clone(&parsed_facts));
                                    if tr.tx_aborted {
                                        let undo =
                                            aborted_undo.get_or_insert_with(Default::default);
                                        undo.registry.push((name.clone(), previous));
                                        undo.facts.push((name.clone(), previous_facts));
                                    }
                                    stmt_registry_bytes = projected;
                                    Self::remember_batch_name(
                                        &mut batch_defines,
                                        &name,
                                        state.limits.max_prepared_statements,
                                    );
                                    Self::forget_batch_close(&mut batch_left_closed, &name);
                                }
                                cycle_route.observe_parse(&parsed_facts, state);
                                // A session-level advisory lock keeps the
                                // tenant permit (session pooling) once the
                                // batch reaches a backend (`batch_locks`).
                                // A release counts once it ran, not when it
                                // is prepared or bound (`CycleUnlocks`).
                                if track_session_locks
                                    && !batch_locks
                                    && parsed_facts.takes_advisory_lock()
                                {
                                    batch_locks = true;
                                }
                                batch_bound = batch_bound.then(parsed_facts.session_bound_effect());
                                batch_prepares |=
                                    config.pool_mode.pooled() && parsed_facts.prepares();
                                if pending_route_sql.is_none() {
                                    if let Some(q) = parsed_facts.sql().filter(|q| !q.is_empty()) {
                                        pending_route_sql = Some(q.to_string());
                                    }
                                }
                                // Parse can change session context before a later
                                // simple query; update per-lease cache state immediately.
                                #[cfg(feature = "query-cache")]
                                if state.query_cache.is_some() {
                                    if let Some(q) = parsed_facts.sql() {
                                        session.note_lease_statement_before(q);
                                    } else {
                                        session.taint_lease_cache(
                                            crate::cache::IneligibilityReason::ContextControl,
                                        );
                                    }
                                }
                                // Edge invalidation metadata: classify every
                                // Parse'd statement ONCE (is it DML? which
                                // tables?) so Sync-time invalidation of
                                // re-executed prepared writes is a map hit.
                                // Extended-protocol statements can dirty
                                // session state too (JDBC-style SET) — the
                                // sticky edge-ineligibility flag must catch
                                // them, not just simple-protocol text.
                                #[cfg(feature = "edge-proxy")]
                                if config.edge.enabled {
                                    if let Some(q) = parsed_facts.sql() {
                                        if !session
                                            .edge_ineligible
                                            .load(std::sync::atomic::Ordering::Relaxed)
                                            && (Self::stmt_leaves_session_state(q)
                                                || Self::cache_context_may_change(q))
                                        {
                                            session
                                                .edge_ineligible
                                                .store(true, std::sync::atomic::Ordering::Relaxed);
                                        }
                                        let meta = if Self::is_edge_dml_sql(q) {
                                            Some(crate::edge::fingerprint::write_tables(q))
                                        } else if Self::is_edge_procedural_sql(q)
                                            || Self::is_edge_txn_end_sql(q)
                                        {
                                            // Opaque write (EXECUTE/CALL/DO) or a
                                            // COMMIT/END that makes in-transaction
                                            // writes visible — memoize as the
                                            // empty-set wildcard so the batch's
                                            // Sync hook full-flushes.
                                            Some(Vec::new())
                                        } else {
                                            None
                                        };
                                        if unnamed {
                                            edge_unnamed_meta = meta;
                                        } else {
                                            let key =
                                                Self::parse_stmt_name(&msg.payload).to_string();
                                            if tr.tx_aborted {
                                                let previous =
                                                    edge_stmt_meta.insert(key.clone(), meta);
                                                aborted_undo
                                                    .get_or_insert_with(Default::default)
                                                    .edge
                                                    .push((key, previous));
                                            } else {
                                                edge_stmt_meta.insert(key, meta);
                                            }
                                        }
                                    }
                                }
                                // Read offload: a batch is offloaded only when
                                // every statement it Parses is a standby-safe
                                // read; a statement that leaves connection-local
                                // state pins the session's reads to its home
                                // (SET/RESET/DISCARD are decided at the Sync).
                                if offload_on {
                                    if batch_reads
                                        && !parsed_facts.standby_read(&state.tr_read_policy)
                                    {
                                        batch_reads = false;
                                    }
                                    if parsed_facts.sql().is_some_and(Self::pins_reads) {
                                        session
                                            .reads_pinned
                                            .store(true, std::sync::atomic::Ordering::Relaxed);
                                    }
                                }
                                // Promotion: park an unnamed Parse that opens a
                                // fresh batch. Its signature is the payload after
                                // the empty statement-name NUL (query + param
                                // types). Anything that breaks the clean shape
                                // (a second Parse, a non-empty `pending`) un-parks
                                // it back into `pending` to preserve wire order.
                                // PostgreSQL gives `'now'` and `'today'` their
                                // value at the Parse: such a one always goes out.
                                if promote_unnamed
                                    && unnamed
                                    && pending.is_empty()
                                    && held_unnamed.is_none()
                                    && !crate::sql_text::has_clock_literal(&msg.payload)
                                {
                                    let sig = bytes::Bytes::copy_from_slice(&msg.payload[1..]);
                                    let encoded = msg.encode().freeze();
                                    pending_unnamed_parse = Some((encoded.clone(), sig.clone()));
                                    held_unnamed = Some((encoded, sig));
                                    add_to_pending = false;
                                } else {
                                    if let Some((held_msg, _)) = held_unnamed.take() {
                                        let mut combined =
                                            BytesMut::with_capacity(held_msg.len() + pending.len());
                                        combined.extend_from_slice(&held_msg);
                                        combined.extend_from_slice(&pending);
                                        pending = combined;
                                    }
                                    if unnamed {
                                        let sig = bytes::Bytes::copy_from_slice(&msg.payload[1..]);
                                        pending_unnamed_parse = Some((msg.encode().freeze(), sig));
                                    }
                                }
                            }
                            MessageType::Bind => {
                                let stmt_ref = Self::bind_stmt_ref(&msg.payload);
                                if stmt_ref.is_none() {
                                    batch_binds_unnamed = true;
                                }
                                let bound_facts = match stmt_ref {
                                    Some(name) => stmt_facts.get(name),
                                    None => unnamed_facts.as_ref(),
                                };
                                cycle_route.observe_bind(bound_facts);
                                if tr.track_gucs {
                                    let bound = match stmt_ref {
                                        Some(_) => bound_facts
                                            .map_or(Bound::Unknown, |f| f.tr_bound().clone()),
                                        None => unnamed_bound.clone(),
                                    };
                                    ext_set.on_bind(Self::leading_cstring(&msg.payload), bound);
                                }
                                if offload_on && batch_reads {
                                    batch_reads = match stmt_ref {
                                        Some(_) => bound_facts
                                            .is_some_and(|f| f.standby_read(&state.tr_read_policy)),
                                        // The unnamed statement: only this
                                        // batch's own (classified) Parse.
                                        None => batch_parsed_unnamed,
                                    };
                                }
                                // Session-level advisory lock acquire / release
                                // across both named and unnamed statements (`PX-F06`).
                                if track_session_locks {
                                    batch_locks |=
                                        bound_facts.is_some_and(|f| f.takes_advisory_lock());
                                    unlocks.on_bind(
                                        &msg.payload,
                                        bound_facts.is_some_and(|f| f.releases_session_locks()),
                                        state.limits.max_prepared_statements,
                                    );
                                }
                                // A statement of an earlier cycle runs again:
                                // what it does counts again.
                                let from_earlier_cycle = match stmt_ref {
                                    Some(name) => !batch_defines.iter().any(|d| d == name),
                                    None => !batch_parsed_unnamed,
                                };
                                if from_earlier_cycle {
                                    if let Some(f) = bound_facts {
                                        batch_bound = batch_bound.then(f.session_bound_effect());
                                        batch_prepares |= config.pool_mode.pooled() && f.prepares();
                                    }
                                }
                                // Unnamed statement: not tracked in
                                // batch_refs, but the edge invalidation must
                                // still see its execution.
                                #[cfg(feature = "edge-proxy")]
                                if stmt_ref.is_none() {
                                    edge_batch_bound_unnamed = true;
                                }
                                if let Some(name) = stmt_ref {
                                    Self::remember_batch_name(
                                        &mut batch_refs,
                                        name,
                                        state.limits.max_prepared_statements,
                                    );
                                }
                            }
                            MessageType::Describe => {
                                if tr.track_gucs {
                                    ext_set.on_other_message();
                                }
                                if let Some(name) = Self::stmt_kind_name(&msg.payload) {
                                    Self::remember_batch_name(
                                        &mut batch_refs,
                                        name,
                                        state.limits.max_prepared_statements,
                                    );
                                } else if state.sharding.is_some()
                                    && msg.payload.starts_with(b"S\0")
                                {
                                    // Like a Bind of it: the shard that is
                                    // asked needs the statement.
                                    batch_binds_unnamed = true;
                                }
                            }
                            MessageType::Execute => {
                                if tr.track_gucs {
                                    ext_set.on_execute(Self::leading_cstring(&msg.payload));
                                }
                                if track_session_locks {
                                    unlocks.on_execute(&msg.payload);
                                }
                            }
                            MessageType::Close => {
                                if tr.track_gucs {
                                    ext_set.on_other_message();
                                }
                                if msg.payload.starts_with(b"S\0") {
                                    plugin_unnamed = None;
                                    batch_closed_unnamed = true;
                                    pending_unnamed_parse = None;
                                }
                                if let Some(name) = Self::stmt_kind_name(&msg.payload) {
                                    Self::remember_batch_name(
                                        &mut batch_closes,
                                        name,
                                        state.limits.max_prepared_statements,
                                    );
                                    Self::remember_batch_name(
                                        &mut batch_left_closed,
                                        name,
                                        state.limits.max_prepared_statements,
                                    );
                                }
                            }
                            _ => {}
                        }
                        if add_to_pending {
                            batch_executes |= msg.msg_type == MessageType::Execute;
                            msg.encode_into(&mut pending);
                        }
                    }

                    // ---- Extended batch boundary ----
                    MessageType::Sync | MessageType::Flush => {
                        // ac858d61400b: a bare Flush with no extended cycle open
                        // has nothing to flush: at an idle boundary (in a
                        // transaction or not) the backend has sent everything
                        // up to its last ReadyForQuery, in copy-in it ignores
                        // a Flush, and PostgreSQL answers nothing either way.
                        // Every session consumes it here. It runs nothing, so
                        // nothing may refuse it (a rate limit, an open circuit,
                        // a lost backend's recovery): a refused Flush would
                        // leave its client owing a Sync it never sends, and
                        // discard the requests after it. Forwarded, it would
                        // make the next request look like the continuation of
                        // a cycle nothing opened (no cache, no refusal, pinned
                        // to that node). A capped session, with or without its
                        // permit, could neither dispatch a cycle without the
                        // permit nor look mid-cycle (and so escape
                        // `idle_permit_timeout_ms`). Nor behind a cycle a
                        // refusal left open (`refused_open`): its client was
                        // answered ReadyForQuery, so to it the Flush is an idle
                        // one, and whatever that backend still holds of the
                        // cycle reaches it with the request that settles it.
                        if msg.msg_type == MessageType::Flush
                            && pending.is_empty()
                            && held_unnamed.is_none()
                            && hook_refusal.is_none()
                            && (refused_open || (!tr.ext_dispatched && tr.ext_copy_end.is_none()))
                        {
                            continue;
                        }
                        let wait_ready = msg.msg_type == MessageType::Sync;
                        // This Sync ends a cycle discarded after one of its
                        // Flush batches was answered with an error before it
                        // reached any backend (`refused_flush`): it reaches
                        // none either, and is answered as one refused there.
                        let ends_refused = std::mem::take(&mut cycle_refused);
                        // The batch continues a cycle the backend holds open
                        // (an earlier Flush dispatched part of it, or an
                        // extended COPY awaits this Sync): part of a request
                        // admitted already, it goes to the connection holding
                        // the cycle (`cycle_node`) and is never refused by the
                        // rate limiter (which paces one that executes
                        // anything: `runs`) or an open circuit, so that
                        // backend's own reply settles the cycle and what the
                        // client is told matches what the backend did. So
                        // does a batch that arrives in copy-in (`copy_in`):
                        // PostgreSQL ends the COPY at it (see the simple
                        // Query's), on the COPY's own connection.
                        let continues_cycle = tr.ext_dispatched || tr.ext_copy_end.is_some();
                        let copy_in = session
                            .copy_in_progress
                            .load(std::sync::atomic::Ordering::Relaxed);
                        let runs = std::mem::take(&mut batch_executes);
                        let takes_locks = std::mem::take(&mut batch_locks);
                        let bound_effect = std::mem::take(&mut batch_bound);
                        let prepares = std::mem::take(&mut batch_prepares);
                        let status_before = session
                            .last_rfq_status
                            .load(std::sync::atomic::Ordering::Relaxed);
                        msg.encode_into(&mut pending);
                        let batch = pending.split().freeze();
                        // Row 22: bidirectional pipelined relay for consecutive
                        // extended-protocol `Sync` cycles already queued in
                        // `buffer` (short-circuit before cache/policy probes when empty).
                        let can_pipeline_sync = wait_ready && !buffer.is_empty() && {
                            let cache_open_for_pipe = {
                                #[cfg(any(feature = "query-cache", feature = "edge-proxy"))]
                                {
                                    Self::extended_cache_open(session, state, config)
                                }
                                #[cfg(not(any(feature = "query-cache", feature = "edge-proxy")))]
                                {
                                    false
                                }
                            };
                            let rate_or_obs_active = {
                                #[cfg(feature = "rate-limiting")]
                                let rl = state.rate_limiter.is_some();
                                #[cfg(not(feature = "rate-limiting"))]
                                let rl = false;
                                #[cfg(feature = "query-analytics")]
                                let qa = state.analytics.is_some();
                                #[cfg(not(feature = "query-analytics"))]
                                let qa = false;
                                #[cfg(feature = "circuit-breaker")]
                                let cb = state.circuit_breaker.is_some();
                                #[cfg(not(feature = "circuit-breaker"))]
                                let cb = false;
                                #[cfg(feature = "oads")]
                                let oads = state.load_oads().is_some();
                                #[cfg(not(feature = "oads"))]
                                let oads = false;
                                #[cfg(feature = "edge-proxy")]
                                let edge = config.edge.enabled;
                                #[cfg(not(feature = "edge-proxy"))]
                                let edge = false;
                                #[cfg(feature = "wasm-plugins")]
                                let wp = state.plugin_manager.is_some();
                                #[cfg(not(feature = "wasm-plugins"))]
                                let wp = false;
                                #[cfg(feature = "query-rewriting")]
                                let rw = state.rewriter.is_some();
                                #[cfg(not(feature = "query-rewriting"))]
                                let rw = false;
                                #[cfg(feature = "multi-tenancy")]
                                let mt = state.tenant_manager.is_some();
                                #[cfg(not(feature = "multi-tenancy"))]
                                let mt = false;
                                rl || qa || cb || oads || edge || wp || rw || mt
                            };
                            !continues_cycle
                                && !copy_in
                                && !ends_refused
                                && !tr.tx_aborted
                                && !refused_open
                                && !refused_flush
                                && !cycle_refused
                                && hook_refusal.is_none()
                                && state.sharding.is_none()
                                && state.mirror.is_none()
                                && !statement_pooling
                                && !offload_on
                                && !session.in_transaction.load(Ordering::Relaxed)
                                && status_before == b'I'
                                && hold.is_none()
                                && !track_session_locks
                                && !session.sql_prepared_live.load(Ordering::Relaxed)
                                && {
                                    #[cfg(feature = "pool-modes")]
                                    {
                                        session_pooling || !session.reset_on_owner_change()
                                    }
                                    #[cfg(not(feature = "pool-modes"))]
                                    {
                                        true
                                    }
                                }
                                && !cache_open_for_pipe
                                && !rate_or_obs_active
                                && !tr.restore_temp_tables
                                && !tr.restore_cursors
                                && config.journal.dir.is_empty()
                                && !session.journal_armed.load(Ordering::Relaxed)
                                && !Self::cache_needs_capture(state)
                                && bound_effect.sets == 0
                                && bound_effect.clears == 0
                                && !prepares
                                && !takes_locks
                                && Self::cycle_is_pipeline_safe(
                                    &batch,
                                    held_unnamed.as_ref().map(|(m, _)| &m[..]),
                                    &stmt_facts,
                                    unnamed_facts.as_deref(),
                                )
                                && Self::peek_has_second_pipeline_cycle(&buffer, &stmt_facts)
                        };
                        if can_pipeline_sync {
                            let first_cycle = super::relay::PipelinedSyncCycle {
                                wire: batch,
                                unnamed: held_unnamed.take().map(|(m, _)| m),
                                defines: std::mem::take(&mut batch_defines),
                                refs: std::mem::take(&mut batch_refs),
                                closes: std::mem::take(&mut batch_closes),
                                left_closed: std::mem::take(&mut batch_left_closed),
                                parses_unnamed: batch_parsed_unnamed,
                            };
                            let used_node = Box::pin(Self::relay_pipelined_sync_cycles(
                                super::relay::PipelineSyncCtx {
                                    client: stream,
                                    buffer: &mut buffer,
                                    conns,
                                    current_node: current_node.as_deref(),
                                    stmt_registry: &mut stmt_registry,
                                    stmt_registry_bytes: &mut stmt_registry_bytes,
                                    stmt_facts: &mut stmt_facts,
                                    unnamed_facts: &mut unnamed_facts,
                                    session_unnamed_parse: &mut session_unnamed_parse,
                                },
                                first_cycle,
                                session,
                                state,
                                config,
                            ))
                            .await?;
                            if used_node.is_some() {
                                current_node = used_node;
                            }
                            #[cfg(feature = "pool-modes")]
                            if (!session_pooling || state.sharding.is_some())
                                && !tr.ext_dispatched
                                && tr.ext_copy_end.is_none()
                            {
                                Self::release_used_conns(
                                    conns,
                                    current_node.as_deref(),
                                    session,
                                    state,
                                    config,
                                )
                                .await;
                            }
                            pending_route_sql = None;
                            pending_unnamed_parse = None;
                            batch_closed_unnamed = false;
                            batch_parsed_unnamed = false;
                            batch_binds_unnamed = false;
                            batch_flushed = false;
                            cycle_route = CycleRoute::default();
                            ext_hooks.end_cycle();
                            batch_reads = true;
                            aborted_undo = None;
                            ext_hooks.clear_aborted_undo();
                            Self::tally_reset(session);
                            continue;
                        }
                        // The batch opens with an unnamed Parse: the one the
                        // promotion held aside, or its first frame.
                        // ...or a statement hook refused the cycle at one.
                        let leads_unnamed_parse = held_unnamed.is_some()
                            || (batch.first() == Some(&b'P') && batch.get(5) == Some(&0))
                            || hook_refusal.as_ref().is_some_and(|(_, unnamed)| *unnamed);
                        // Forwarding borrows the referenced names and excludes
                        // this batch's own definitions when it needs to prepare
                        // them. Keep the original set for recording/recovery,
                        // without cloning every name at each boundary.
                        // Aborted-transaction emulation (see the simple-query
                        // path): the proxy answers a transaction end with
                        // `ROLLBACK`; anything else is refused with 25P02. A bare
                        // Sync just yields the failed-transaction ReadyForQuery.
                        let mut skip_forward = false;
                        let mut emulated_error = false;
                        // (A statement hook's refusal is answered below: the
                        // emulation answers the Sync that follows it.)
                        if tr.tx_aborted && hook_refusal.is_none() {
                            skip_forward = true;
                            Box::pin(async {
                                let end = Self::aborted_end_reply(
                                    &batch,
                                    held_unnamed.as_ref().map(|(parse, _)| &parse[..]),
                                    |name| {
                                        if name.is_empty() {
                                            return unnamed_facts.as_ref().and_then(|f| f.sql());
                                        }
                                        stmt_facts.get(name).and_then(|f| f.sql())
                                    },
                                );
                                if let Some((mut resp, ended)) = end {
                                    if ended {
                                        tr.tx_aborted = false;
                                        tr.prev_status = b'I';
                                        Self::note_ready_for_query(session, b'I', false);
                                        Self::journal_discard(session, b'I');
                                    }
                                    // Whatever the lost backend had open died with it.
                                    tr.ext_dispatched = false;
                                    tr.ext_copy_end = None;
                                    refused_open = false;
                                    if wait_ready {
                                        let status = if ended { b'I' } else { b'E' };
                                        Self::note_ready_for_query(session, status, false);
                                        resp.extend_from_slice(&Self::create_ready_for_query(status));
                                    }
                                    stream.write_all(&resp).await.map_err(|e| {
                                        ProxyError::client_error(format!("Client write error: {}", e))
                                    })?;
                                    super::worker_local::record_bytes_sent(
                                        &state.metrics,
                                        resp.len() as u64,
                                    );
                                    // The session has the statements it prepared
                                    // and closed here; no backend saw either, so
                                    // each drops its own copy before the next use.
                                    for name in &batch_left_closed {
                                        if let Some(removed) = stmt_registry.remove(name) {
                                            stmt_registry_bytes =
                                                stmt_registry_bytes.saturating_sub(removed.len());
                                        }
                                        ext_hooks.forget(name);
                                        stmt_facts.remove(name);
                                    }
                                    Self::note_statement_closes(conns, None, &batch_closes, &[]);
                                    Self::note_statement_closes(conns, None, &batch_defines, &[]);
                                    held_unnamed = None;
                                    let parsed = pending_unnamed_parse.take();
                                    Self::orphan_unnamed(
                                        conns,
                                        UnnamedStale {
                                            statement: parsed.is_some() || batch_closed_unnamed,
                                            portal: true,
                                        },
                                    );
                                    if parsed.is_some() {
                                        session_unnamed_parse.clone_from(&parsed);
                                        plugin_unnamed = parsed;
                                        unnamed_bound = Bound::Other;
                                        unnamed_node = None;
                                    } else if batch_closed_unnamed {
                                        session_unnamed_parse = None;
                                        unnamed_facts = None;
                                        ext_hooks.clear_unnamed();
                                    }
                                    batch_closed_unnamed = false;
                                } else {
                                    let bare_sync = batch.len() == 5 && batch[0] == b'S';
                                    let mut resp = Vec::new();
                                    emulated_error = !bare_sync;
                                    if !bare_sync {
                                        resp.extend_from_slice(&Self::create_error_response(
                                            "25P02",
                                            "current transaction is aborted, commands ignored until end of transaction block (aborted by proxy failover)",
                                        ));
                                    }
                                    if wait_ready {
                                        resp.extend_from_slice(&Self::create_ready_for_query(b'E'));
                                        Self::note_ready_for_query(session, b'E', !bare_sync);
                                        Self::journal_discard(session, b'E');
                                    }
                                    if !resp.is_empty() {
                                        stream.write_all(&resp).await.map_err(|e| {
                                            ProxyError::client_error(format!(
                                                "Client write error: {}",
                                                e
                                            ))
                                        })?;
                                        state
                                            .metrics
                                            .bytes_sent
                                            .fetch_add(resp.len() as u64, Ordering::Relaxed);
                                    }
                                    held_unnamed = None;
                                    pending_unnamed_parse = None;
                                    batch_closed_unnamed = false;
                                    // Nothing was closed on the backend: forget the
                                    // batch's Close requests without pruning.
                                    batch_closes.clear();
                                    batch_left_closed.clear();
                                    // ...and nothing was Parsed: the backend kept
                                    // the definitions the registry must keep too.
                                    if let Some(undo) = aborted_undo.take() {
                                        let undo = *undo;
                                        if !undo.facts.is_empty() {
                                            Self::undo_map_writes(&mut stmt_facts, undo.facts);
                                        }
                                        if let Some(prev) = undo.unnamed_facts {
                                            unnamed_facts = prev;
                                        }
                                        if let Some(prev) = undo.unnamed_parse {
                                            session_unnamed_parse = prev;
                                        }
                                        if !undo.registry.is_empty() {
                                            Self::undo_map_writes(
                                                &mut stmt_registry,
                                                undo.registry,
                                            );
                                            stmt_registry_bytes =
                                                stmt_registry.values().map(|b| b.len()).sum();
                                        }
                                        #[cfg(feature = "edge-proxy")]
                                        Self::undo_map_writes(&mut edge_stmt_meta, undo.edge);
                                    }
                                    ext_hooks.rollback_aborted();
                                }
                                Ok::<(), ProxyError>(())
                            })
                            .await?;
                        }
                        aborted_undo = None;
                        ext_hooks.clear_aborted_undo();
                        // The backend that held the session's open cycle failed
                        // (the recovery cleared `ext_dispatched`).
                        let mut faulted = false;
                        let mut move_off_unnamed_home = false;
                        // A pre-query plugin's cached result answers a cycle
                        // that is one execution it can stand for (see
                        // `plugin_cycle_reply`), before any backend.
                        // The reply, and the unnamed Parse the client sent
                        // with the cycle.
                        #[cfg(feature = "wasm-plugins")]
                        let mut plugin_reply: Option<
                            super::ext_hooks::PluginCycleAnswer,
                        > = if wait_ready
                            && !continues_cycle
                            && !copy_in
                            && !skip_forward
                            && !ends_refused
                            && hook_refusal.is_none()
                        {
                            ext_hooks
                                .cached()
                                .and_then(|answer| {
                                    Self::plugin_cycle_reply(
                                        answer,
                                        &batch,
                                        held_unnamed.as_ref(),
                                        &stmt_registry,
                                        status_before,
                                    )
                                })
                                .map(|r| (r.reply, r.parsed_unnamed))
                        } else {
                            None
                        };
                        #[cfg(not(feature = "wasm-plugins"))]
                        let mut plugin_reply: Option<
                            super::ext_hooks::PluginCycleAnswer,
                        > = None;
                        // The post-query plugin hook fires once per cycle a
                        // Sync ended, for the statement it routes by; not for
                        // a cycle answered here (a hook's refusal, the 25P02
                        // emulation, a plugin's cached result), as a simple
                        // Query a plugin blocks or answers fires none.
                        #[cfg(feature = "wasm-plugins")]
                        let post_query = state
                            .plugin_manager
                            .as_ref()
                            .filter(|pm| {
                                wait_ready
                                    && plugin_reply.is_none()
                                    && !skip_forward
                                    && !ends_refused
                                    && pm.has_hook(HookType::PostQuery)
                            })
                            .map(|pm| (pm, std::time::Instant::now()));
                        #[cfg(feature = "oads")]
                        let mut oads_reply = if ext_hooks.has_oads_reply()
                            && wait_ready
                            && !continues_cycle
                            && !copy_in
                            && !skip_forward
                            && !ends_refused
                            && hook_refusal.is_none()
                            && plugin_reply.is_none()
                        {
                            ext_hooks.build_oads_extended_reply(
                                &batch,
                                held_unnamed.is_some(),
                                status_before,
                            )
                        } else {
                            None
                        };
                        #[cfg(not(feature = "oads"))]
                        let mut oads_reply: Option<Vec<u8>> = None;
                        // [switchover] hold gate (W05-1), as for a simple
                        // Query: a new cycle that may write waits here, before
                        // the re-home check and the routing.
                        let held_refusal = if state.switchover.gate.holds_requests()
                            && !skip_forward
                            && hook_refusal.is_none()
                            && !ends_refused
                            && plugin_reply.is_none()
                            && oads_reply.is_none()
                            && !continues_cycle
                            && !copy_in
                        {
                            let effective_unnamed = held_unnamed
                                .as_ref()
                                .or(plugin_unnamed.as_ref())
                                .or(session_unnamed_parse.as_ref())
                                .map(|(p, _)| p.as_ref());
                            Box::pin(Self::switchover_gate(
                                Self::gate_batch_may_write(
                                    &batch,
                                    effective_unnamed,
                                    &stmt_registry,
                                ),
                                session,
                                state,
                                config,
                            ))
                            .await
                        } else {
                            None
                        };
                        let (used_node, sent) = if skip_forward {
                            (None, 0)
                        } else if let Some(refusal) = held_refusal {
                            // Nothing of the batch reaches a backend; a Flush
                            // batch gets no ReadyForQuery.
                            let sent = Box::pin(Self::answer_gate_refusal(
                                stream, session, refusal, wait_ready,
                            ))
                            .await?;
                            (None, sent)
                        } else if let Some((refusal, _)) = hook_refusal.take() {
                            // A statement hook refused the cycle at this
                            // point: nothing of the batch reaches a backend.
                            stream.write_all(&refusal).await.map_err(|e| {
                                ProxyError::client_error(format!("Client write error: {}", e))
                            })?;
                            (None, refusal.len() as u64)
                        } else if ends_refused {
                            // Nothing of the cycle reached a backend: its
                            // status is the last one relayed.
                            let rfq = Self::create_ready_for_query(
                                session
                                    .last_rfq_status
                                    .load(std::sync::atomic::Ordering::Relaxed),
                            );
                            stream.write_all(&rfq).await.map_err(|e| {
                                ProxyError::client_error(format!("Client write error: {}", e))
                            })?;
                            (None, rfq.len() as u64)
                        } else if let Some((reply, parsed_unnamed)) = plugin_reply.take() {
                            // Answered by a plugin: no backend saw the cycle.
                            stream.write_all(&reply).await.map_err(|e| {
                                ProxyError::client_error(format!("Client write error: {}", e))
                            })?;
                            // The client's unnamed portal is the plugin's now
                            // (its unnamed statement too when it sent the
                            // Parse: see `leads_unnamed_parse` below): what
                            // the backends hold of them is closed before a
                            // later cycle could use it.
                            Self::orphan_unnamed(
                                conns,
                                UnnamedStale {
                                    statement: false,
                                    portal: true,
                                },
                            );
                            if let Some(parse) = parsed_unnamed {
                                session_unnamed_parse = Some(parse.clone());
                                plugin_unnamed = Some(parse);
                            }
                            (None, reply.len() as u64)
                        } else if let Some(reply) = oads_reply.take() {
                            // Answered synthetically by an OADS hook.
                            stream.write_all(&reply).await.map_err(|e| {
                                ProxyError::client_error(format!("Client write error: {}", e))
                            })?;
                            Self::orphan_unnamed(
                                conns,
                                UnnamedStale {
                                    statement: false,
                                    portal: true,
                                },
                            );
                            (None, reply.len() as u64)
                        } else {
                            let mut fault: Option<BackendFault> = None;
                            if let Some(moved) = Self::check_home_moved(
                                conns,
                                home_node.as_deref(),
                                current_node.as_deref(),
                                offload_on,
                                state,
                                config,
                            ) {
                                Box::pin(Self::apply_rehome(
                                    moved,
                                    conns,
                                    [&mut home_node, &mut current_node],
                                    tr,
                                    session,
                                    state,
                                ))
                                .await;
                            }
                            let fr = match tr.lost_backend.take() {
                                Some(lost) => {
                                    fault = Some(BackendFault {
                                        node: lost,
                                        phase: FaultPhase::NotDelivered,
                                        progress: ResponseProgress::default(),
                                        kind: None,
                                        class: crate::FailureClass::NodeFault,
                                        error:
                                            "backend connection closed while the session was idle"
                                                .to_string(),
                                    });
                                    Err(ProxyError::Connection(
                                        "backend connection lost".to_string(),
                                    ))
                                }
                                None => {
                                    // TR-09: classified only when holding
                                    // is configured.
                                    let hold = Self::tr_hold_bytes(session, state, || {
                                        Self::tr_extended_kind_prior(
                                            &batch,
                                            held_unnamed.as_ref().map(|(p, _)| p.as_ref()),
                                            state.limits.max_prepared_statements,
                                            &state.tr_read_policy,
                                            PriorCycles {
                                                statements: &tr.acked,
                                                portals: &tr.tx_portals,
                                                registry: Some(&stmt_registry),
                                            },
                                        )
                                    });
                                    // A batch with no Parse that executes named
                                    // statements routes by the first one's SQL,
                                    // so a prepared write never runs on a
                                    // standby the session last read from.
                                    // A batch that Binds the unnamed statement
                                    // without Parsing it runs where that
                                    // statement lives.
                                    let unnamed_home = (offload_on
                                        && !cycle_route.has_write
                                        && batch_binds_unnamed
                                        && !batch_parsed_unnamed)
                                        .then(|| unnamed_node.clone())
                                        .flatten();
                                    move_off_unnamed_home = offload_on
                                        && cycle_route.has_write
                                        && batch_binds_unnamed
                                        && !batch_parsed_unnamed
                                        && unnamed_node.is_some()
                                        && unnamed_node != home_node;
                                    // A cycle with no Parse is routed by the
                                    // first prepared statement it executes
                                    // under read offload or when the route
                                    // plugin answered; `cycle_route` separately
                                    // carries any write/hint across the cycle
                                    // (`PX-F11`) without allocating `String`.
                                    let ref_route_sql: Option<&str> = if (offload_on
                                        || ext_hooks.routes())
                                        && pending_route_sql.is_none()
                                        && !batch_parsed_unnamed
                                    {
                                        batch_refs
                                            .first()
                                            .and_then(|n| {
                                                stmt_facts.get(n).and_then(|f| f.sql()).or_else(
                                                    || {
                                                        stmt_registry
                                                            .get(n)
                                                            .and_then(|b| Self::parse_msg_sql(b))
                                                    },
                                                )
                                            })
                                            .or_else(|| {
                                                batch_binds_unnamed
                                                    .then(|| {
                                                        unnamed_facts.as_ref().and_then(|f| f.sql())
                                                    })
                                                    .flatten()
                                            })
                                    } else {
                                        None
                                    };
                                    // What a branch move would leave behind.
                                    session.branch_blockers.store(
                                        tr.bound.blocking(false, false),
                                        std::sync::atomic::Ordering::Relaxed,
                                    );
                                    let (route_sql, route_from) = match unnamed_home.as_deref() {
                                        Some(node) => (None, Some(node)),
                                        None => (
                                            pending_route_sql.as_deref().or(ref_route_sql),
                                            current_node.as_deref(),
                                        ),
                                    };
                                    let mut force_repark_unnamed = false;
                                    let stamp_err = if config.commit_outcome.enabled
                                        && config.effective_tr_mode() == TrMode::Transaction
                                        && state.sharding.is_none()
                                        && status_before == b'T'
                                        && wait_ready
                                        && !batch_flushed
                                        && !continues_cycle
                                        && !copy_in
                                        && !tr.tx_aborted
                                        && !tr.ext_dispatched
                                        && tr.ext_copy_end.is_none()
                                    {
                                        Box::pin(Self::stamp_extended_commit_cold(
                                            conns,
                                            route_from,
                                            &batch,
                                            &stmt_registry,
                                            held_unnamed
                                                .as_ref()
                                                .or(plugin_unnamed.as_ref())
                                                .or(session_unnamed_parse.as_ref()),
                                            &mut force_repark_unnamed,
                                            tr,
                                            session,
                                            state,
                                            config,
                                        ))
                                        .await
                                    } else {
                                        None
                                    };
                                    if let Some((node_owned, e)) = stamp_err {
                                        fault = Some(BackendFault {
                                            node: node_owned,
                                            phase: FaultPhase::NotDelivered,
                                            progress: ResponseProgress::default(),
                                            kind: Some(StmtKind::Commit),
                                            class: crate::FailureClass::NodeFault,
                                            error: e.to_string(),
                                        });
                                        Err(e)
                                    } else {
                                        let commit_hold = if tr.inflight_commit_token.is_some() {
                                            hold.max(4096)
                                        } else {
                                            hold
                                        };
                                        let r = Self::forward_extended_batch_with_cycle(
                                            ForwardCtx {
                                                client: stream,
                                                conns,
                                                current_node: route_from,
                                                reads: &ReadRouting {
                                                    offload_on,
                                                    may_offload: offload_on
                                                        && !tr.guc_cap_hit
                                                        && !Self::standby_blocked_by_serializable(
                                                            session, tr,
                                                        )
                                                        && !session.reads_pinned.load(
                                                            std::sync::atomic::Ordering::Relaxed,
                                                        ),
                                                    batch_reads,
                                                    batch_whole: wait_ready && !batch_flushed,
                                                    gucs: &tr.gucs,
                                                    guc_epoch: tr.guc_epoch,
                                                    read_your_writes: ryw,
                                                },
                                                session,
                                                state,
                                                config,
                                                fault: &mut fault,
                                                continues_cycle: cycle_node
                                                    .as_deref()
                                                    .filter(|_| continues_cycle)
                                                    .or_else(|| {
                                                        current_node.as_deref().filter(|_| copy_in)
                                                    })
                                                    .map(|node| OpenCycle { node, runs }),
                                            },
                                            ExtBatch {
                                                batch: &batch,
                                                route_sql,
                                                wait_ready,
                                                defines: &batch_defines,
                                                unnamed: held_unnamed.as_ref(),
                                                reparked: (batch_binds_unnamed
                                                    && !batch_parsed_unnamed
                                                    && held_unnamed.is_none())
                                                .then(|| {
                                                    plugin_unnamed.as_ref().or_else(|| {
                                                        // A shard that does not hold it
                                                        // is given the statement first.
                                                        session_unnamed_parse.as_ref().filter(
                                                            |_| {
                                                                force_repark_unnamed
                                                                    || move_off_unnamed_home
                                                                    || state.sharding.is_some()
                                                            },
                                                        )
                                                    })
                                                })
                                                .flatten(),
                                                stmt_facts: Some(&stmt_facts),
                                                unnamed_facts: (!batch_parsed_unnamed)
                                                    .then_some(unnamed_facts.as_deref())
                                                    .flatten(),
                                                prior_unnamed: plugin_unnamed
                                                    .as_ref()
                                                    .or(session_unnamed_parse.as_ref()),
                                            },
                                            &batch_refs,
                                            &stmt_registry,
                                            commit_hold,
                                            &ext_hooks.route,
                                            if wait_ready {
                                                std::mem::take(&mut cycle_route)
                                            } else {
                                                cycle_route.clone()
                                            },
                                        )
                                        .await;
                                        if config.commit_outcome.enabled && r.is_ok() {
                                            tr.inflight_commit_token = None;
                                        }
                                        r
                                    }
                                }
                            };
                            match fr {
                                Ok(v) => v,
                                Err(e) => match fault.take() {
                                    Some(f) => {
                                        faulted = true;
                                        match Box::pin(Self::tr_handle_fault(
                                            TrRecovery {
                                                client: stream,
                                                conns,
                                                current_node: &mut current_node,
                                                tr,
                                                cycle_node: cycle_node.as_deref(),
                                                registry: &stmt_registry,
                                                session,
                                                state,
                                                config,
                                            },
                                            f,
                                            InFlight::Extended {
                                                ext: ExtBatch {
                                                    batch: &batch,
                                                    // Not the text of a statement prepared
                                                    // earlier: a node hint in it would send
                                                    // the batch back to the failed node.
                                                    route_sql: pending_route_sql.as_deref(),
                                                    wait_ready,
                                                    defines: &batch_defines,
                                                    unnamed: held_unnamed.as_ref(),
                                                    reparked: (batch_binds_unnamed
                                                        && !batch_parsed_unnamed
                                                        && held_unnamed.is_none())
                                                    .then(|| {
                                                        plugin_unnamed
                                                            .as_ref()
                                                            .or(session_unnamed_parse.as_ref())
                                                    })
                                                    .flatten(),
                                                    stmt_facts: Some(&stmt_facts),
                                                    unnamed_facts: (!batch_parsed_unnamed)
                                                        .then_some(unnamed_facts.as_deref())
                                                        .flatten(),
                                                    prior_unnamed: plugin_unnamed
                                                        .as_ref()
                                                        .or(session_unnamed_parse.as_ref()),
                                                },
                                                reprepare: &batch_refs,
                                            },
                                        ))
                                        .await?
                                        {
                                            Some(v) => v,
                                            None => return Ok(()),
                                        }
                                    }
                                    None => {
                                        if matches!(e, ProxyError::NoHealthyNodes) {
                                            if tr.ext_dispatched {
                                                return Ok(());
                                            }
                                            Box::pin(Self::send_no_healthy_nodes(
                                                stream, session, wait_ready,
                                            ))
                                            .await;
                                            return Ok(());
                                        }
                                        return Err(e);
                                    }
                                },
                            }
                        };
                        #[cfg(feature = "wasm-plugins")]
                        if let Some((pm, started)) = post_query {
                            let sql = pending_route_sql.as_deref().or_else(|| {
                                batch_refs
                                    .first()
                                    .and_then(|n| stmt_registry.get(n))
                                    .and_then(|b| Self::parse_msg_sql(b))
                            });
                            if let Some(sql) = sql {
                                Self::fire_post_query_sql(
                                    pm,
                                    sql,
                                    session,
                                    &Ok((used_node.clone(), sent)),
                                    started.elapsed(),
                                );
                            }
                        }
                        if used_node.is_none() {
                            // Refused before it reached a backend (rate limit,
                            // open circuit, a statement hook, failed
                            // replacement): as on the 25P02 path above,
                            // nothing was closed (F2).
                            batch_closes.clear();
                            batch_left_closed.clear();
                            // ...but PostgreSQL destroys the unnamed statement
                            // before it parses an unnamed Parse, so a batch
                            // refused at one (its first message) leaves none.
                            if leads_unnamed_parse {
                                Self::orphan_unnamed(conns, UnnamedStale::STATEMENT);
                                unnamed_bound = Bound::Other;
                                unnamed_node = None;
                                if plugin_unnamed.is_none() {
                                    unnamed_facts = None;
                                    session_unnamed_parse = None;
                                    ext_hooks.clear_unnamed();
                                }
                            }
                        }
                        if offload_on {
                            Self::note_home(
                                &mut home_node,
                                used_node.as_deref(),
                                session,
                                state,
                                config,
                            );
                            if batch_parsed_unnamed
                                || (move_off_unnamed_home && used_node.is_some() && !skip_forward)
                            {
                                if let Some(n) = used_node.as_ref() {
                                    unnamed_node = Some(n.clone());
                                }
                            }
                        }
                        let forwarded = used_node.is_some() && !skip_forward;
                        // The batch reached a backend that answers it: after a
                        // fault, only when the recovery re-sent it. One the
                        // recovery answered with an error (the session moved
                        // to the replacement all the same) reached none.
                        let delivered = forwarded && (!faulted || tr.fault_resent);
                        if let Some(n) = used_node {
                            current_node = Some(n);
                        }
                        // With sharding, a Flush batch that only prepares is
                        // ended on its shard at once: from here on it counts
                        // as one that a Sync ended, and the next statement is
                        // routed by itself. The client got no ReadyForQuery.
                        let settled = state.sharding.is_some()
                            && session.flush_settled.swap(false, Ordering::Relaxed)
                            && !wait_ready
                            && delivered;
                        let (batch, wait_ready) = if settled {
                            (Self::flush_as_sync(&batch), true)
                        } else {
                            (batch, wait_ready)
                        };
                        let settled_failed =
                            settled && session.cycle_errored.load(Ordering::Relaxed);
                        if state.sharding.is_some()
                            && delivered
                            && (pending_unnamed_parse.is_some() || batch_closed_unnamed)
                        {
                            Self::orphan_unnamed_elsewhere(conns, current_node.as_deref());
                        }
                        // What the batch's statements did to the session's
                        // SQL-prepared statements (`track`), read from the
                        // statements its Executes ran and its tally.
                        if delivered && prepares {
                            let ran = super::sql_prepared::executed_texts(
                                &batch,
                                held_unnamed.as_ref().map(|(parse, _)| &parse[..]),
                                &stmt_registry,
                            );
                            let ran: Vec<&str> = ran.iter().map(String::as_str).collect();
                            let (completed, _) = Self::tally(session);
                            Self::note_sql_prepares(
                                conns,
                                current_node.as_deref(),
                                &ran,
                                completed,
                                session,
                                state,
                                config,
                            );
                        }
                        // Autocommit Sync-terminated extended writes are offered
                        // via `offer_extended_batch_committed` in `relay.rs`;
                        // Flush-split or in-transaction extended writes remain
                        // unmirrored until full tx staging is active.
                        let mirror = state.mirror.as_ref().filter(|_| {
                            delivered
                                && runs
                                && state.cutover.load().is_none()
                                && !session.cycle_errored.load(Ordering::Relaxed)
                                && (!wait_ready || session.in_transaction.load(Ordering::Relaxed))
                        });
                        if let Some(mirror) = mirror {
                            let ran = super::sql_prepared::executed_texts(
                                &batch,
                                held_unnamed
                                    .as_ref()
                                    .or(session_unnamed_parse.as_ref())
                                    .map(|(parse, _)| &parse[..]),
                                &stmt_registry,
                            );
                            let writes = ran.iter().filter(|sql| {
                                Self::tr_classify(sql, &state.tr_read_policy) == StmtKind::Write
                            });
                            mirror.note_unmirrored(writes.count());
                        }
                        // What the batch did to state only the session's
                        // backend has: a Flush leaves its cycle open (inside
                        // an implicit transaction), its Sync settles it.
                        if delivered {
                            if (bound_effect.sets & super::session_bound::SETTINGS) != 0
                                && !session
                                    .cycle_errored
                                    .load(std::sync::atomic::Ordering::Relaxed)
                            {
                                let executed = super::sql_prepared::executed_texts(
                                    &batch,
                                    held_unnamed.as_ref().map(|(parse, _)| &parse[..]),
                                    &stmt_registry,
                                );
                                if executed.iter().any(|s| {
                                    crate::protocol::leads_with_keyword(
                                        crate::protocol::skip_leading_comments(s).as_bytes(),
                                        "USE",
                                    )
                                }) {
                                    session
                                        .database_switched
                                        .store(true, std::sync::atomic::Ordering::Relaxed);
                                    session
                                        .reads_pinned
                                        .store(true, std::sync::atomic::Ordering::Relaxed);
                                }
                            }
                            let ext_status_after = if wait_ready {
                                session
                                    .last_rfq_status
                                    .load(std::sync::atomic::Ordering::Relaxed)
                            } else {
                                b'T'
                            };
                            let ext_failed = session.cycle_errored.load(Ordering::Relaxed);
                            // A statement clears marks where it is executed,
                            // not where it is parsed or bound.
                            let bound_effect = if bound_effect.clears == 0 {
                                bound_effect
                            } else {
                                let earlier = session_unnamed_parse
                                    .as_ref()
                                    .filter(|_| !batch_parsed_unnamed);
                                let ran = super::sql_prepared::executed_texts(
                                    &batch,
                                    held_unnamed
                                        .as_ref()
                                        .or(earlier)
                                        .map(|(parse, _)| &parse[..]),
                                    &stmt_registry,
                                );
                                bound_effect.executed(&ran)
                            };
                            #[cfg(feature = "pool-modes")]
                            if !session_pooling
                                && (session.reset_on_owner_change()
                                    || session.skip_clean_reset()
                                    || config.pool_mode.multiplex_session_settings)
                            {
                                let earlier = session_unnamed_parse
                                    .as_ref()
                                    .filter(|_| !batch_parsed_unnamed);
                                let unnamed_parse = held_unnamed
                                    .as_ref()
                                    .or(earlier)
                                    .map(|(parse, _)| &parse[..]);
                                Self::note_extended_owner_dirty_cold(
                                    conns,
                                    current_node.as_deref(),
                                    bound_effect,
                                    wait_ready,
                                    ext_failed,
                                    &batch,
                                    unnamed_parse,
                                    &stmt_registry,
                                    session,
                                    config,
                                );
                            }
                            tr.bound.apply(
                                bound_effect,
                                status_before,
                                ext_status_after,
                                ext_failed || session.copy_in_progress.load(Ordering::Relaxed),
                            );
                            if tr.restore_temp_tables || tr.restore_cursors {
                                let executed = super::sql_prepared::executed_texts(
                                    &batch,
                                    held_unnamed.as_ref().map(|(parse, _)| &parse[..]),
                                    &stmt_registry,
                                );
                                for stmt in executed {
                                    Self::tr_note_session_objects(
                                        tr,
                                        &stmt,
                                        Self::tr_volatile_scan(state),
                                        status_before,
                                        ext_status_after,
                                        ext_failed,
                                    );
                                }
                            }
                            // Update `session_unnamed_parse` only after
                            // `bound_effect`, `note_extended_owner_dirty_cold`,
                            // and `tr_note_session_objects` have consumed the
                            // prior batch's unnamed Parse when this batch
                            // closes `""` (`Bind("") + Execute + Close("")`).
                            if let Some(p) = pending_unnamed_parse.take() {
                                session_unnamed_parse = Some(p);
                                batch_closed_unnamed = false;
                            } else if batch_closed_unnamed {
                                session_unnamed_parse = None;
                                unnamed_facts = None;
                                ext_hooks.clear_unnamed();
                                batch_closed_unnamed = false;
                            }
                        }
                        // A session-level advisory lock the batch takes is
                        // held by the connection it reached (one refused or
                        // answered before any backend took none, and one cut
                        // short by a fault died with that connection).
                        if track_session_locks {
                            unlocks.on_boundary(delivered, takes_locks);
                        }
                        if takes_locks && delivered {
                            if let Some(bc) = current_node.as_ref().and_then(|n| conns.get_mut(n)) {
                                bc.session_locks = true;
                            }
                        } else if wait_ready && delivered && unlocks.succeeded(session) {
                            // `pg_advisory_unlock_all()` or `DISCARD ALL` ran:
                            // the connection that answered holds no
                            // session-level lock. Read at the Sync only, as
                            // answers to a Flush may still be on their way.
                            if let Some(bc) = current_node.as_ref().and_then(|n| conns.get_mut(n)) {
                                bc.session_locks = false;
                            }
                        }
                        // Extended-protocol SETs (JDBC, Npgsql and tokio-postgres
                        // send `SET` this way) and transaction ends, tracked
                        // like the simple protocol's where the cycle can be
                        // read statement by statement (see `ext_set`).
                        let status_after = session
                            .last_rfq_status
                            .load(std::sync::atomic::Ordering::Relaxed);
                        let copying = session
                            .copy_in_progress
                            .load(std::sync::atomic::Ordering::Relaxed);
                        if copying {
                            // This cycle's COPY drain is not a simple query's.
                            tr.copy_query = None;
                        }
                        // A COPY that follows is the extended protocol's.
                        ext_copy = true;
                        let skip_ext_set = if tr.skip_settings {
                            tr.skip_settings = false;
                            true
                        } else {
                            false
                        };
                        if tr.track_gucs {
                            let (completed, errored) = Self::tally(session);
                            let outcome = ext_set.at_boundary(ExtSetBoundary {
                                sync: wait_ready,
                                forwarded: forwarded && !skip_ext_set,
                                before: status_before,
                                after: status_after,
                                failed: session
                                    .last_response_error
                                    .load(std::sync::atomic::Ordering::Relaxed)
                                    || errored,
                                copying,
                                completed,
                                simple: false,
                            });
                            let idle_after_sync =
                                wait_ready && forwarded && !copying && status_after == b'I';
                            if !skip_ext_set
                                && Self::tr_ext_set_outcome(
                                    tr,
                                    outcome,
                                    idle_after_sync,
                                    session,
                                    state,
                                )
                                && offload_on
                            {
                                session
                                    .reads_pinned
                                    .store(true, std::sync::atomic::Ordering::Relaxed);
                            }
                        } else if delivered
                            && wait_ready
                            && !copying
                            && !session.last_response_error.load(Ordering::Relaxed)
                        {
                            if let Some(sql) = pending_route_sql.as_deref() {
                                Self::observe_helios_min_lsn_sql(sql, session);
                            }
                        }
                        // The batch ended the COPY it reached in copy-in (its
                        // ReadyForQuery is in): the COPY failed and loaded
                        // nothing, as at a CopyFail.
                        if copy_in && delivered && !copying {
                            Box::pin(Self::copy_drained(tr, false, session, state, config)).await;
                        }
                        if !skip_forward {
                            if forwarded || faulted {
                                // Only a recorded transaction's history needs
                                // the text of a statement prepared earlier.
                                let records = tr.record_tx
                                    && (!wait_ready
                                        || tr.prev_status != b'I'
                                        || session.in_transaction.load(Ordering::Relaxed));
                                Self::tr_after_extended(
                                    tr,
                                    ExtBatch {
                                        batch: &batch,
                                        route_sql: pending_route_sql.as_deref().or_else(|| {
                                            if !records {
                                                return None;
                                            }
                                            batch_refs
                                                .first()
                                                .and_then(|n| {
                                                    stmt_facts.get(n).and_then(|f| f.sql()).or_else(
                                                        || {
                                                            stmt_registry.get(n).and_then(|b| {
                                                                Self::parse_msg_sql(b)
                                                            })
                                                        },
                                                    )
                                                })
                                                .or_else(|| {
                                                    batch_binds_unnamed
                                                        .then(|| {
                                                            unnamed_facts
                                                                .as_ref()
                                                                .and_then(|f| f.sql())
                                                        })
                                                        .flatten()
                                                })
                                        }),
                                        wait_ready,
                                        defines: &batch_defines,
                                        unnamed: held_unnamed.as_ref(),
                                        reparked: (batch_binds_unnamed
                                            && !batch_parsed_unnamed
                                            && held_unnamed.is_none())
                                        .then(|| {
                                            plugin_unnamed.as_ref().or_else(|| {
                                                session_unnamed_parse.as_ref().filter(|_| {
                                                    faulted
                                                        || move_off_unnamed_home
                                                        || state.sharding.is_some()
                                                })
                                            })
                                        })
                                        .flatten(),
                                        stmt_facts: None,
                                        unnamed_facts: None,
                                        prior_unnamed: None,
                                    },
                                    &batch_refs,
                                    &stmt_registry,
                                    session,
                                    state,
                                )
                                .await;
                            } else {
                                // Refused before any backend (rate limit, open
                                // circuit): the batch ran nothing, so it is not
                                // recorded nor its names acknowledged.
                                Self::tr_discard_refused(tr, session);
                            }
                            // The backend the cycle reached was given the unnamed
                            // statement a plugin had answered: it holds it now.
                            if let Some((_, sig)) = plugin_unnamed.as_ref() {
                                if forwarded
                                    && current_node
                                        .as_ref()
                                        .and_then(|n| conns.get(n))
                                        .is_some_and(|bc| {
                                            bc.unnamed_sig.as_ref() == Some(sig)
                                                && !bc.unnamed_stale.statement
                                        })
                                {
                                    plugin_unnamed = None;
                                }
                            }
                            // Only a batch that reached the backend moves its
                            // cycle on there: a Flush leaves it open (on the
                            // node recorded in `cycle_node`), a Sync ends it. A
                            // batch continuing an open cycle is never refused
                            // before it nor sent elsewhere (`continues_cycle`);
                            // a fault already cleared it (that backend is gone),
                            // and a batch the recovery answered without
                            // re-sending it opens none (`delivered`).
                            if delivered {
                                tr.ext_dispatched = !wait_ready;
                                if tr.ext_dispatched {
                                    cycle_node.clone_from(&current_node);
                                }
                            }
                            if wait_ready && forwarded && !copying {
                                // The status baseline the simple protocol's
                                // tracking compares against, in every TR mode.
                                tr.prev_status = status_after;
                            }
                        }
                        held_unnamed = None;
                        if wait_ready {
                            // This Sync's ReadyForQuery ends an extended COPY
                            // when it reached the backend (it continues the
                            // COPY's cycle, so no refusal stops it). One that
                            // failed (or the 25P02 emulation's lost one)
                            // awaits none.
                            if forwarded || faulted || skip_forward {
                                if let Some(done) = tr.ext_copy_end.take() {
                                    if forwarded && !copying {
                                        Box::pin(Self::copy_drained(
                                            tr, done, session, state, config,
                                        ))
                                        .await;
                                    }
                                }
                            }
                            // The cycle ended: a fresh tally for the next one.
                            Self::tally_reset(session);
                        } else if faulted {
                            // A fault on a Flush batch: the connection holding
                            // the session's cycle is gone. When that cycle is
                            // an extended COPY whose end awaits its Sync, the
                            // COPY's uncommitted rows died with it, so nothing
                            // of the cycle is open on any backend: the Sync the
                            // client still owes is answered without one
                            // (`refused_flush`) and leaves the session idle,
                            // its permit returns and, under pooling, the
                            // replacement connection is parked.
                            tr.ext_copy_end = None;
                        }
                        if forwarded || faulted {
                            // The client is in a cycle the backend answers
                            // again, not idle behind a refusal.
                            refused_open = false;
                        }
                        // A Flush batch answered without reaching a backend
                        // (a fault's recovery error included) leaves its
                        // client owing the cycle's Sync; a Sync, or a batch a
                        // backend took (`tr.ext_dispatched` then), settles
                        // that.
                        // So does one that failed on its shard and was ended
                        // there.
                        refused_flush = settled_failed || (!wait_ready && !delivered);
                        // The client was told its cycle failed there: the
                        // rest of it, up to that Sync, is discarded, as
                        // PostgreSQL skips to the Sync after an error. A later
                        // chunk never runs (nor commits at the Sync) behind
                        // the error, and the cycle gets that one error. What
                        // the aborted-transaction emulation answered without
                        // an error (the end of the transaction) goes on.
                        if refused_flush && (!skip_forward || emulated_error) {
                            cycle_refused = true;
                        }
                        Self::sync_session_gucs(tr, session, &mut synced_guc_state);
                        // A `Sync` is the extended-protocol transaction/statement
                        // boundary (it yields ReadyForQuery); a `Flush` is not, so
                        // only a Sync triggers a pool release, and never while
                        // the backend still holds a cycle open.
                        #[cfg(feature = "pool-modes")]
                        if (!session_pooling || state.sharding.is_some())
                            && wait_ready
                            && !tr.ext_dispatched
                            && tr.ext_copy_end.is_none()
                        {
                            Self::release_used_conns(
                                conns,
                                current_node.as_deref(),
                                session,
                                state,
                                config,
                            )
                            .await;
                        }
                        // ...then the tenant permit (park first, then release).
                        if wait_ready {
                            Self::tenant_query_release_if_idle(
                                hold,
                                session,
                                Self::cycle_keeps_permit(
                                    !pending.is_empty() || held_unnamed.is_some(),
                                    tr,
                                    refused_open,
                                    cycle_node.as_deref(),
                                    conns,
                                ),
                                Self::session_locks_held(track_session_locks, conns),
                            );
                        }
                        super::worker_local::record_bytes_sent(&state.metrics, sent);
                        // Extended-protocol writes drove zero edge invalidation
                        // before this hook — prepared-statement drivers
                        // (JDBC/Npgsql/asyncpg) would leave every edge stale
                        // until TTL. Union the tables of the batch's referenced
                        // DML statements (memoized at Parse) and invalidate/
                        // broadcast exactly like the simple path. Errors inside
                        // the batch only over-invalidate — safe. A COPY ... FROM
                        // batch is deferred to its CopyDone drain (rows visible
                        // then). Runs BEFORE the batch_closes drain below, so an
                        // execute-then-Close batch still sees its statement's
                        // metadata; only Sync-terminated batches fire (a pure
                        // Flush pipeline accumulates refs until its Sync).
                        #[cfg(feature = "edge-proxy")]
                        if wait_ready && config.edge.enabled && !config.tr_enabled {
                            if let Some(tables) = Self::edge_extended_batch_tables(
                                &batch_refs,
                                edge_batch_bound_unnamed,
                                &edge_stmt_meta,
                                &edge_unnamed_meta,
                            ) {
                                if session
                                    .copy_in_progress
                                    .load(std::sync::atomic::Ordering::Relaxed)
                                {
                                    *session
                                        .pending_edge_copy_tables
                                        .lock()
                                        .unwrap_or_else(|e| e.into_inner()) = Some(tables);
                                } else {
                                    Box::pin(Self::edge_invalidate_write(state, config, tables))
                                        .await;
                                }
                            }
                            edge_batch_bound_unnamed = false;
                        }
                        // Statements the batch left closed are deallocated —
                        // forget their canonical Parse so they are never
                        // re-prepared. A name Closed and then Parsed again in
                        // the batch keeps its new definition (F2).
                        for name in &batch_left_closed {
                            if let Some(removed) = stmt_registry.remove(name) {
                                stmt_registry_bytes =
                                    stmt_registry_bytes.saturating_sub(removed.len());
                            }
                            ext_hooks.forget(name);
                            stmt_facts.remove(name);
                        }
                        // ...and the session's other backend connections may
                        // still hold their own copies (F2).
                        Self::note_statement_closes(
                            conns,
                            current_node.as_deref(),
                            &batch_closes,
                            &batch_left_closed,
                        );
                        #[cfg(feature = "pool-modes")]
                        if !session_pooling
                            && session.reset_on_owner_change()
                            && !batch_left_closed.is_empty()
                            && session.cycle_errored.load(Ordering::Relaxed)
                        {
                            if let Some(bc) = current_node.as_ref().and_then(|n| conns.get_mut(n)) {
                                for name in &batch_left_closed {
                                    bc.stale.insert(name.clone());
                                }
                            }
                        }
                        #[cfg(not(feature = "edge-proxy"))]
                        batch_closes.clear();
                        // Edge builds also prune per-statement invalidation metadata
                        // — but that metadata is consumed by the Sync-time hook ABOVE
                        // (which runs first) and must survive a Close seen at an
                        // earlier Flush of the same batch, and a name Closed then
                        // re-Parsed in this batch must keep its FRESH meta. So the
                        // close queue is drained only at the Sync (re-noting its
                        // names at each boundary is idempotent), and edge meta is
                        // removed there only for names not redefined this batch.
                        // Retaining meta for a genuinely-closed name is safe: a later
                        // re-Parse overwrites it, and a stale entry only ever
                        // over-invalidates.
                        #[cfg(feature = "edge-proxy")]
                        {
                            if wait_ready {
                                for name in Self::edge_meta_prunable(&batch_closes, &batch_defines)
                                {
                                    edge_stmt_meta.remove(name);
                                }
                                batch_closes.clear();
                            }
                        }
                        if wait_ready {
                            // Sync ends the extended cycle; reset routing so the
                            // next Parse can re-route. Flush leaves it intact so
                            // the rest of the in-flight sequence stays put.
                            pending_route_sql = None;
                            pending_unnamed_parse = None;
                            batch_closed_unnamed = false;
                            // (A Sync refused before the backend leaves its
                            // cycle open there.)
                            if track_session_locks && !tr.ext_dispatched {
                                unlocks = CycleUnlocks::default();
                            }
                            cycle_route = CycleRoute::default();
                            ext_hooks.end_cycle();
                            batch_defines.clear();
                            batch_refs.clear();
                            batch_left_closed.clear();
                            batch_reads = true;
                            // A Sync continuing an open cycle always reaches
                            // the backend (`continues_cycle`): none is left open.
                            batch_flushed = false;
                            batch_parsed_unnamed = false;
                            batch_binds_unnamed = false;
                            // (The client's own Sync counts the request.)
                            if !settled {
                                super::worker_local::record_query_completed(&state.metrics);
                            }
                        } else if !skip_forward {
                            batch_flushed = true;
                        }
                    }

                    // ---- COPY sub-protocol (client -> backend) ----
                    MessageType::CopyData | MessageType::CopyDone | MessageType::CopyFail => {
                        let copy_done_exit = Box::pin(async {
                            if state.sharding.is_some() && Self::has_pending_sharded_copy(session) {
                                Box::pin(Self::handle_sharded_copy_msg_in_tx(
                                    stream,
                                    conns,
                                    current_node.as_deref(),
                                    &msg,
                                    session,
                                    state,
                                    config,
                                ))
                                .await?;
                                return Ok::<bool, ProxyError>(false);
                            }
                            let is_copy_end = matches!(
                                msg.msg_type,
                                MessageType::CopyDone | MessageType::CopyFail
                            );
                            // Only a COPY in progress ends: PostgreSQL ignores a
                            // stray CopyDone/CopyFail outside copy-in, so it ends
                            // no extended COPY (no `tr.ext_copy_end`, which would let
                            // a bare Flush through and dispatch a cycle without its
                            // tenant permit) and drains no response.
                            let ends_copy = is_copy_end
                                && session
                                    .copy_in_progress
                                    .load(std::sync::atomic::Ordering::Relaxed);
                            let conn = current_node.as_ref().and_then(|n| conns.get_mut(n));
                            match conn {
                                Some(b) => {
                                    let mut copy_message = msg.encode();
                                    if ends_copy
                                        && ext_copy
                                        && state.limits.copy_idle_timeout.is_some()
                                    {
                                        // PostgreSQL can buffer CommandComplete after
                                        // CopyDone until Flush/Sync. Request its reply
                                        // without ending the implicit transaction, so
                                        // the final-Sync timer starts after backend
                                        // work completes rather than staying unarmed.
                                        copy_message.extend_from_slice(&[b'H', 0, 0, 0, 4]);
                                    }
                                    if let Err(e) = b.stream.write_all(&copy_message).await {
                                        // The backend died mid-COPY: the data stream
                                        // cannot be recovered in any tr_mode — one
                                        // error, then close (never a bare drop).
                                        let node = current_node.clone().unwrap_or_default();
                                        let err = format!("Backend copy write error: {}", e);
                                        Self::record_backend_failure_class(
                                            state,
                                            &node,
                                            crate::FailureClass::NodeFault,
                                            &err,
                                        );
                                        Box::pin(Self::abandon_conn(conns, &node, session, state))
                                            .await;
                                        session
                                            .copy_in_progress
                                            .store(false, std::sync::atomic::Ordering::Relaxed);
                                        // The query that started the COPY never drains.
                                        tr.copy_query = None;
                                        let in_tx = session
                                            .in_transaction
                                            .load(std::sync::atomic::Ordering::Relaxed);
                                        let _ = Self::tr_send_error(
                                            stream,
                                            "08006",
                                            &format!(
                                                "backend {} failed during COPY ({}); connection closed",
                                                node, err
                                            ),
                                            in_tx,
                                            true,
                                        )
                                        .await;
                                        return Ok(true);
                                    }
                                    if ends_copy && ext_copy {
                                        tr.ext_copy_end_completions =
                                            session.cycle_completions.load(Ordering::Relaxed);
                                        // An extended-protocol COPY: the backend
                                        // ignored the cycle's Sync during copy-in, so
                                        // the ReadyForQuery answers the client's next
                                        // Sync (libpq and tokio-postgres send one
                                        // after CopyDone). Waiting for it here would
                                        // stall until that Sync, which is not read.
                                        session
                                            .copy_in_progress
                                            .store(false, std::sync::atomic::Ordering::Relaxed);
                                        ext_copy = false;
                                        tr.ext_copy_end =
                                            Some(matches!(msg.msg_type, MessageType::CopyDone));
                                        cycle_node.clone_from(&current_node);
                                    } else if ends_copy {
                                        let node = current_node.clone().unwrap();
                                        // Cleared before the drain: a query with a
                                        // second COPY makes the relay set it again
                                        // when it yields for that one.
                                        session
                                            .copy_in_progress
                                            .store(false, std::sync::atomic::Ordering::Relaxed);
                                        let r = Self::stream_until_ready_buffered(
                                            stream,
                                            &mut b.stream,
                                            &mut b.response_buf,
                                            session,
                                            state,
                                            0,
                                        )
                                        .await;
                                        // Drained back to ReadyForQuery, unless the
                                        // relay yielded for the next COPY: then the
                                        // session is still mid-COPY.
                                        let copying_on = r.is_ok()
                                            && session
                                                .copy_in_progress
                                                .load(std::sync::atomic::Ordering::Relaxed);
                                        if !copying_on {
                                            session
                                                .copy_in_progress
                                                .store(false, std::sync::atomic::Ordering::Relaxed);
                                        }
                                        match r {
                                            Ok(sent) if copying_on => {
                                                state
                                                    .metrics
                                                    .bytes_sent
                                                    .fetch_add(sent, Ordering::Relaxed);
                                            }
                                            Ok(sent) => {
                                                Box::pin(Self::copy_drained(
                                                    tr,
                                                    matches!(msg.msg_type, MessageType::CopyDone),
                                                    session,
                                                    state,
                                                    config,
                                                ))
                                                .await;
                                                state
                                                    .metrics
                                                    .bytes_sent
                                                    .fetch_add(sent, Ordering::Relaxed);
                                            }
                                            Err(e) => {
                                                let err = e.to_string();
                                                let client_gone = e.class.is_client_error();
                                                let ended = e.progress.terminal || e.progress.raw;
                                                if !client_gone && !ended {
                                                    Self::record_backend_failure_class(
                                                        state, &node, e.class, &err,
                                                    );
                                                }
                                                Box::pin(Self::abandon_conn(
                                                    conns, &node, session, state,
                                                ))
                                                .await;
                                                if client_gone {
                                                    return Err(e.error);
                                                }
                                                if ended {
                                                    return Ok(true);
                                                }
                                                // Backend fault mid-COPY drain: tell the
                                                // client (08006) and close — every tr_mode.
                                                let in_tx = session
                                                    .in_transaction
                                                    .load(std::sync::atomic::Ordering::Relaxed);
                                                let _ = Self::tr_send_error(
                                                    stream,
                                                    "08006",
                                                    &format!(
                                                        "backend {} failed during COPY ({}); connection closed",
                                                        node, err
                                                    ),
                                                    in_tx,
                                                    true,
                                                )
                                                .await;
                                                return Ok(true);
                                            }
                                        }
                                    }
                                }
                                None => {
                                    // The client is streaming COPY frames but the
                                    // backend connection is gone (dropped/redialed).
                                    // Silently discarding them hangs the client
                                    // forever; instead tell it the copy failed and
                                    // return it to a clean idle state. Only a COPY
                                    // in progress, though: a session idle under
                                    // transaction/statement pooling has no
                                    // connection, and a stray CopyData/CopyDone/
                                    // CopyFail there (pgx sends CopyDone after a
                                    // COPY that failed or was refused at once) is
                                    // ignored, as PostgreSQL ignores it; an answer
                                    // would put every later reply one behind.
                                    if session
                                        .copy_in_progress
                                        .load(std::sync::atomic::Ordering::Relaxed)
                                    {
                                        session
                                            .copy_in_progress
                                            .store(false, std::sync::atomic::Ordering::Relaxed);
                                        // Its CopyDone/CopyFail, now or after more
                                        // CopyData, is told the COPY failed.
                                        copy_lost = true;
                                        // The query that started the COPY never drains.
                                        tr.copy_query = None;
                                        // The COPY aborted — nothing loaded — so discard any
                                        // deferred invalidation stash, else it would later
                                        // fire against an unrelated COPY's drain.
                                        #[cfg(feature = "edge-proxy")]
                                        {
                                            *session
                                                .pending_edge_copy_tables
                                                .lock()
                                                .unwrap_or_else(|e| e.into_inner()) = None;
                                        }
                                    }
                                    if is_copy_end && std::mem::take(&mut copy_lost) {
                                        let emsg = Self::create_error_response(
                                            "57000",
                                            "COPY aborted: backend connection lost",
                                        );
                                        let _ = stream.write_all(&emsg).await;
                                        // An extended COPY's ReadyForQuery answers
                                        // the client's next Sync.
                                        if !std::mem::take(&mut ext_copy) {
                                            let _ = stream
                                                .write_all(&Self::create_ready_for_query(b'I'))
                                                .await;
                                        }
                                    }
                                }
                            }
                            // A COPY that drained to ReadyForQuery may leave the
                            // session idle; an extended COPY keeps the permit
                            // until the Sync that settles it (`tr.ext_copy_end`).
                            if is_copy_end {
                                Self::sync_session_gucs(tr, session, &mut synced_guc_state);
                                // Transaction/Statement pooling: park the
                                // connection once the session is idle (never
                                // mid-COPY, mid-transaction or with a cycle still
                                // open on it)...
                                #[cfg(feature = "pool-modes")]
                                if !tr.ext_dispatched && tr.ext_copy_end.is_none() {
                                    Self::release_to_pool_if_idle(
                                        conns,
                                        current_node.as_deref(),
                                        session,
                                        state,
                                        config,
                                    )
                                    .await;
                                }
                                // ...then return the tenant permit, so the waiter
                                // it wakes finds the connection parked.
                                Self::tenant_query_release_if_idle(
                                    hold,
                                    session,
                                    Self::cycle_keeps_permit(
                                        !pending.is_empty() || held_unnamed.is_some(),
                                        tr,
                                        refused_open,
                                        cycle_node.as_deref(),
                                        conns,
                                    ),
                                    Self::session_locks_held(track_session_locks, conns),
                                );
                            }
                            Ok(false)
                        })
                        .await?;
                        if copy_done_exit {
                            return Ok(());
                        }
                    }

                    // Unknown and backend-only messages are protocol errors:
                    // nothing of them reaches a backend. End the session: a
                    // fabricated ReadyForQuery could mask an open
                    // transaction, COPY or extended cycle.
                    _ => {
                        Box::pin(Self::refuse_with(
                            stream,
                            &Self::create_fatal_response(
                                "08P01",
                                "unexpected frontend message type",
                            ),
                            state.limits.client_write_timeout,
                        ))
                        .await;
                        return Ok(());
                    }
                }
            }

            // Bound un-flushed extended-protocol accumulation: a client must
            // reach a Sync/Flush boundary before this many bytes pile up in
            // `pending` (otherwise a never-syncing client grows it unbounded).
            if pending.len() > state.limits.max_pending_bytes {
                let emsg = Self::create_error_response(
                    "53400",
                    "un-flushed extended-protocol buffer exceeds per-session limit",
                );
                let _ = stream.write_all(&emsg).await;
                let _ = stream.write_all(&Self::create_ready_for_query(b'I')).await;
                tracing::warn!(
                    client = %session.client_addr,
                    pending = pending.len(),
                    "pending extended-protocol buffer cap exceeded; closing connection"
                );
                return Ok(());
            }
        }

        // On disconnect, park this session's still-idle connections so a later
        // same-identity client can reuse them (cross-client pooling). Anything
        // mid-transaction, or holding an extended cycle still open on the
        // backend (a Flush dispatched part of it, or an extended COPY awaits
        // its Sync), is left to drop (closed → backend rolls back). The
        // tenant permit (`hold`) returns after this, when the loop ends.
        #[cfg(feature = "pool-modes")]
        Box::pin(Self::park_idle_conns(
            conns,
            tr,
            cycle_node.as_deref(),
            session,
            state,
            config,
        ))
        .await;

        Ok(())
    }

    #[cold]
    #[inline(never)]
    async fn stamp_simple_commit_cold(
        conns: &mut ConnMap,
        current_node: Option<&str>,
        tr: &mut TrSession,
        session: &Arc<ClientSession>,
        state: &Arc<ServerState>,
        config: &ProxyConfig,
    ) -> Option<(String, ProxyError)> {
        if !session.tx_state.read().await.has_writes {
            return None;
        }
        let node = current_node?;
        let bc = conns.get_mut(node).filter(|b| !b.hot_standby)?;
        let token = super::commit_outcome::next_commit_token();
        let outcome = super::commit_outcome::stamp_commit_outcome(
            &mut bc.stream,
            &config.commit_outcome.table,
            token,
            state.limits.backend_write_timeout,
            state.limits.backend_read_timeout,
            state.limits.max_backend_frame_bytes,
        )
        .await;
        bc.unnamed_destroyed();
        match outcome {
            super::commit_outcome::StampOutcome::Stamped => {
                tr.inflight_commit_token = Some(token);
                state
                    .metrics
                    .tr
                    .commit_outcome_stamped
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                None
            }
            super::commit_outcome::StampOutcome::NodeFault(e) => {
                let node_owned = node.to_string();
                Self::record_backend_failure_class(
                    state,
                    &node_owned,
                    Self::classify_proxy_error(&e),
                    &e.to_string(),
                );
                Self::abandon_conn(conns, &node_owned, session, state).await;
                Some((node_owned, e))
            }
            super::commit_outcome::StampOutcome::SqlError(msg) => {
                tracing::warn!(
                    target: "helios::tr",
                    node,
                    error = %msg,
                    "commit-outcome stamp returned SQL error; proceeding without token"
                );
                None
            }
        }
    }

    #[cold]
    #[inline(never)]
    #[allow(clippy::too_many_arguments)]
    async fn stamp_extended_commit_cold(
        conns: &mut ConnMap,
        route_from: Option<&str>,
        batch: &[u8],
        stmt_registry: &HashMap<String, bytes::Bytes>,
        prior_unnamed: Option<&(bytes::Bytes, bytes::Bytes)>,
        force_repark_unnamed: &mut bool,
        tr: &mut TrSession,
        session: &Arc<ClientSession>,
        state: &Arc<ServerState>,
        config: &ProxyConfig,
    ) -> Option<(String, ProxyError)> {
        if !super::commit_outcome::is_plain_commit_extended_batch(
            batch,
            stmt_registry,
            prior_unnamed,
        ) {
            return None;
        }
        if !session.tx_state.read().await.has_writes {
            return None;
        }
        let node = route_from?;
        let bc = conns.get_mut(node).filter(|b| !b.hot_standby)?;
        if super::commit_outcome::extended_batch_binds_prior_unnamed(batch) {
            *force_repark_unnamed = true;
        }
        let token = super::commit_outcome::next_commit_token();
        let outcome = super::commit_outcome::stamp_commit_outcome(
            &mut bc.stream,
            &config.commit_outcome.table,
            token,
            state.limits.backend_write_timeout,
            state.limits.backend_read_timeout,
            state.limits.max_backend_frame_bytes,
        )
        .await;
        bc.unnamed_destroyed();
        match outcome {
            super::commit_outcome::StampOutcome::Stamped => {
                tr.inflight_commit_token = Some(token);
                state
                    .metrics
                    .tr
                    .commit_outcome_stamped
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                None
            }
            super::commit_outcome::StampOutcome::NodeFault(e) => {
                let node_owned = node.to_string();
                Self::record_backend_failure_class(
                    state,
                    &node_owned,
                    Self::classify_proxy_error(&e),
                    &e.to_string(),
                );
                Self::abandon_conn(conns, &node_owned, session, state).await;
                Some((node_owned, e))
            }
            super::commit_outcome::StampOutcome::SqlError(msg) => {
                tracing::warn!(
                    target: "helios::tr",
                    node,
                    error = %msg,
                    "commit-outcome stamp returned SQL error; proceeding without token"
                );
                None
            }
        }
    }

    #[cfg(feature = "pool-modes")]
    #[inline(never)]
    #[allow(clippy::too_many_arguments)]
    fn note_simple_owner_dirty_cold(
        conns: &mut ConnMap,
        current_node: Option<&str>,
        effect: super::session_bound::Effect,
        fcall: Option<FunctionCallClass>,
        query_sql: Option<&str>,
        copy_in: bool,
        session: &Arc<ClientSession>,
        config: &ProxyConfig,
    ) {
        const NON_GUC_MASK: u8 = super::session_bound::TEMP_OBJECTS
            | super::session_bound::HELD_CURSOR
            | super::session_bound::SQL_PREPARED
            | super::session_bound::LISTENING;
        if let Some(bc) = current_node.and_then(|n| conns.get_mut(n)) {
            if !bc.non_guc_dirty
                && ((effect.sets & NON_GUC_MASK) != 0
                    || fcall == Some(FunctionCallClass::Unknown)
                    || ((effect.sets & super::session_bound::SETTINGS) != 0
                        && (!config.pool_mode.multiplex_session_settings
                            || query_sql.is_some_and(Self::tr_sets_config))))
            {
                bc.dirty = true;
                bc.non_guc_dirty = true;
            } else if !bc.dirty && (effect.sets & super::session_bound::SETTINGS) != 0 {
                bc.dirty = true;
            }
            if (!bc.dirty || !bc.non_guc_dirty || !bc.owner_role_changed)
                && query_sql.is_some_and(Self::sql_may_call_opaque_function)
            {
                bc.dirty = true;
                bc.non_guc_dirty = true;
                bc.owner_role_changed = true;
            } else if (!bc.dirty || !bc.non_guc_dirty)
                && query_sql.is_some_and(Self::stmt_leaves_session_state)
            {
                bc.dirty = true;
                if !(bc.non_guc_dirty
                    || config.pool_mode.multiplex_session_settings
                        && query_sql.is_some_and(Self::is_pure_tracked_guc_query))
                {
                    bc.non_guc_dirty = true;
                }
            }
            if (effect.sets & super::session_bound::ADVISORY_LOCK) != 0
                || fcall == Some(FunctionCallClass::Unknown)
            {
                bc.session_locks = true;
            } else if !copy_in
                && !session.last_response_error.load(Ordering::Relaxed)
                && (effect.clears & super::session_bound::ADVISORY_LOCK) != 0
                && (effect.sequential & super::session_bound::ADVISORY_LOCK) == 0
            {
                bc.session_locks = false;
            }
        }
    }

    #[cfg(feature = "pool-modes")]
    #[inline(never)]
    #[allow(clippy::too_many_arguments)]
    fn note_extended_owner_dirty_cold(
        conns: &mut ConnMap,
        current_node: Option<&str>,
        bound_effect: super::session_bound::Effect,
        wait_ready: bool,
        ext_failed: bool,
        batch: &[u8],
        unnamed_parse: Option<&[u8]>,
        stmt_registry: &HashMap<String, bytes::Bytes>,
        session: &Arc<ClientSession>,
        config: &ProxyConfig,
    ) {
        const NON_GUC_MASK: u8 = super::session_bound::TEMP_OBJECTS
            | super::session_bound::HELD_CURSOR
            | super::session_bound::SQL_PREPARED
            | super::session_bound::LISTENING;
        if let Some(bc) = current_node.and_then(|n| conns.get_mut(n)) {
            if !bc.non_guc_dirty
                && ((bound_effect.sets & NON_GUC_MASK) != 0
                    || ((bound_effect.sets & super::session_bound::SETTINGS) != 0
                        && (!config.pool_mode.multiplex_session_settings
                            || !session.guc_snapshot.lock().valid)))
            {
                bc.dirty = true;
                bc.non_guc_dirty = true;
            } else if !bc.dirty && (bound_effect.sets & super::session_bound::SETTINGS) != 0 {
                bc.dirty = true;
            }
            if !bc.dirty || !bc.non_guc_dirty || !bc.owner_role_changed {
                let executed =
                    super::sql_prepared::executed_texts(batch, unnamed_parse, stmt_registry);
                for sql in &executed {
                    if Self::sql_may_call_opaque_function(sql) {
                        bc.dirty = true;
                        bc.non_guc_dirty = true;
                        bc.owner_role_changed = true;
                        break;
                    }
                    if Self::stmt_leaves_session_state(sql) {
                        bc.dirty = true;
                        if !(bc.non_guc_dirty
                            || config.pool_mode.multiplex_session_settings
                                && Self::is_pure_tracked_guc_query(sql))
                        {
                            bc.non_guc_dirty = true;
                        }
                    }
                }
            }
            if (bound_effect.sets & super::session_bound::ADVISORY_LOCK) != 0 {
                bc.session_locks = true;
            } else if wait_ready
                && !ext_failed
                && (bound_effect.clears & super::session_bound::ADVISORY_LOCK) != 0
                && (bound_effect.sequential & super::session_bound::ADVISORY_LOCK) == 0
            {
                bc.session_locks = false;
            }
        }
    }
}

#[cfg(test)]
mod client_unit_tests {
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

    fn parse_frame(name: &str, sql: &str) -> Vec<u8> {
        wire(b'P', &[cstring(name), cstring(sql), vec![0, 0]].concat())
    }

    fn describe_stmt_frame(name: &str) -> Vec<u8> {
        wire(b'D', &[b"S".to_vec(), cstring(name)].concat())
    }

    fn describe_portal_frame(portal: &str) -> Vec<u8> {
        wire(b'D', &[b"P".to_vec(), cstring(portal)].concat())
    }

    fn bind_frame(portal: &str, stmt: &str) -> Vec<u8> {
        wire(b'B', &[cstring(portal), cstring(stmt), vec![0; 6]].concat())
    }

    fn execute_frame(portal: &str, max_rows: u32) -> Vec<u8> {
        wire(
            b'E',
            &[cstring(portal), max_rows.to_be_bytes().to_vec()].concat(),
        )
    }

    fn sync_frame() -> Vec<u8> {
        wire(b'S', &[])
    }

    /// A simple Query proves only what was sent before it, and a batch dropped
    /// before the backend leaves nothing behind.
    #[test]
    fn a_query_settles_only_the_sent_part_of_a_cycle() {
        let mut unlocks = CycleUnlocks::default();
        unlocks.on_bind(b"\0\0", false, 8);
        unlocks.on_execute(b"\0");
        unlocks.on_boundary(true, false);
        // Received, not flushed yet: it runs after the Query.
        unlocks.on_bind(b"p\0\0", true, 8);
        unlocks.on_execute(b"p\0");
        assert!(!unlocks.ended_by_query());
        assert_eq!((unlocks.executes, unlocks.sent, unlocks.first), (1, 0, 1));
        unlocks.on_boundary(true, false);
        assert!(unlocks.ended_by_query());
        assert!(!unlocks.ended_by_query(), "counted once");

        unlocks.on_bind(b"p\0\0", true, 8);
        unlocks.on_boundary(false, false);
        unlocks.on_execute(b"p\0");
        unlocks.on_boundary(true, false);
        assert!(!unlocks.ended_by_query(), "its Bind was dropped");
    }

    #[test]
    fn completion_step_proves_unnamed_described_and_registered_cycles() {
        let mut registry = HashMap::new();
        registry.insert(
            "cp1".to_string(),
            bytes::Bytes::from(parse_frame("cp1", "COMMIT PREPARED 'gx1'")),
        );

        // Unnamed Parse + statement Describe + Bind + portal Describe + Execute + Sync
        let unnamed_described = [
            parse_frame("", "ROLLBACK PREPARED 'gx2'"),
            describe_stmt_frame(""),
            bind_frame("", ""),
            describe_portal_frame(""),
            execute_frame("", 0),
            sync_frame(),
        ]
        .concat();
        assert!(CompletionStep::prove_wire(
            &unnamed_described,
            None,
            &registry,
            ProxyServer::tenant_gate_exempt,
        ));

        // Registered named statement Bind + portal Describe + Execute + Sync
        let bound_named = [
            bind_frame("", "cp1"),
            describe_portal_frame(""),
            execute_frame("", 0),
            sync_frame(),
        ]
        .concat();
        assert!(CompletionStep::prove_wire(
            &bound_named,
            None,
            &registry,
            ProxyServer::tenant_gate_exempt,
        ));

        // Fresh named Parse definition stays gated (mutates stmt_registry)
        let fresh_named = [
            parse_frame("cp2", "ROLLBACK PREPARED 'gx2'"),
            bind_frame("", "cp2"),
            execute_frame("", 0),
            sync_frame(),
        ]
        .concat();
        assert!(!CompletionStep::prove_wire(
            &fresh_named,
            None,
            &registry,
            ProxyServer::tenant_gate_exempt,
        ));

        // Earlier-cycle unnamed statement Bind without fresh Parse stays gated
        let bound_unnamed = [bind_frame("", ""), execute_frame("", 0), sync_frame()].concat();
        assert!(!CompletionStep::prove_wire(
            &bound_unnamed,
            None,
            &registry,
            ProxyServer::tenant_gate_exempt,
        ));

        // Rejects mismatched Bind name or smuggled second statement
        let mismatched = [
            parse_frame("", "COMMIT PREPARED 'gx2'"),
            bind_frame("", "cp1"),
            execute_frame("", 0),
            sync_frame(),
        ]
        .concat();
        assert!(!CompletionStep::prove_wire(
            &mismatched,
            None,
            &registry,
            ProxyServer::tenant_gate_exempt,
        ));

        let multi = [
            parse_frame("", "COMMIT PREPARED 'gx2'"),
            parse_frame("evil", "SELECT 1"),
            bind_frame("", ""),
            execute_frame("", 0),
            sync_frame(),
        ]
        .concat();
        assert!(!CompletionStep::prove_wire(
            &multi,
            None,
            &registry,
            ProxyServer::tenant_gate_exempt,
        ));
    }

    #[cfg(feature = "rate-limiting")]
    #[test]
    fn tx_end_batch_exempt_covers_named_described_and_promoted_cycles() {
        let mut registry = HashMap::new();
        registry.insert(
            "commit_stmt".to_string(),
            bytes::Bytes::from(parse_frame("commit_stmt", "COMMIT")),
        );
        registry.insert(
            "select_stmt".to_string(),
            bytes::Bytes::from(parse_frame("select_stmt", "SELECT 1")),
        );

        // Promoted unnamed Parse + Describe('P', "") + Execute + Sync
        let held = parse_frame("", "ROLLBACK");
        let promoted_tail = [
            bind_frame("", ""),
            describe_portal_frame(""),
            execute_frame("", 0),
            sync_frame(),
        ]
        .concat();
        assert!(ProxyServer::tx_end_batch_exempt_with_registry(
            &promoted_tail,
            Some(&held),
            &registry,
        ));

        // Named registered statement Bind + Execute + Sync
        let reg_commit = [
            bind_frame("", "commit_stmt"),
            execute_frame("", 0),
            sync_frame(),
        ]
        .concat();
        assert!(ProxyServer::tx_end_batch_exempt_with_registry(
            &reg_commit,
            None,
            &registry,
        ));

        // Non-tx-end named statement is NOT exempt
        let reg_select = [
            bind_frame("", "select_stmt"),
            execute_frame("", 0),
            sync_frame(),
        ]
        .concat();
        assert!(!ProxyServer::tx_end_batch_exempt_with_registry(
            &reg_select,
            None,
            &registry,
        ));
    }
}
