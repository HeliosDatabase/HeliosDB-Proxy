//! INSERT coalescing on the relay (W05-3, `[batch]`).
//!
//! A simple-protocol `Query` that is one autocommit INSERT into a `[batch]`
//! table ([`crate::batch::parse_insert`]) joins a batch keyed by node, tenant
//! (`PX-W07`), user, database, 256-bit SHA-256 session-settings digest, table
//! and column list ([`crate::batch::Coalescer`]). The statement that opens a
//! batch leads it: once the batch is due it runs, on the leader's own backend
//! connection,
//!
//! ```text
//!   BEGIN;INSERT INTO s.t (cols) VALUES <leader's rows>, <member's rows>, ...
//!   COMMIT        (only when the INSERT reported every member's rows)
//! ```
//!
//! and every member (the leader included) then answers its own client with
//! its own `INSERT 0 n` and `ReadyForQuery`, after the same journal capture,
//! cache and edge invalidation, and RYW causal tracking as a statement relayed
//! alone. A batch that definitely did not commit (an error, a row-count
//! mismatch, a setting that changed while it ran, a connection lost before the
//! COMMIT was sent) is rolled back and each member then runs its own statement
//! as if it had never been batched, so one client's bad row fails only that
//! client. When the connection is lost after the COMMIT was sent nobody can
//! tell whether it committed: every member gets SQLSTATE 08007 (the leader
//! through transaction replay's fault handling, as any statement whose outcome
//! is unknown) and nothing is retried.

use super::*;
use crate::batch::{
    BatchKey, BatchOutcome, FallbackReason, InsertShape, Joined, MemberOutcome, SealedBatch,
};

/// SQLSTATE a member gets when the combined INSERT's COMMIT may or may not
/// have committed (`transaction_resolution_unknown`).
const UNKNOWN_OUTCOME_SQLSTATE: &str = "08007";

/// What the relay hands the coalescing step: the parts of its
/// [`ForwardCtx`] it needs.
pub(super) struct CoalesceCtx<'a> {
    pub(super) client: &'a mut ClientStream,
    pub(super) conns: &'a mut ConnMap,
    pub(super) target: &'a str,
    pub(super) reads: &'a ReadRouting<'a>,
    pub(super) session: &'a Arc<ClientSession>,
    pub(super) state: &'a Arc<ServerState>,
    pub(super) config: &'a ProxyConfig,
    pub(super) fault: &'a mut Option<BackendFault>,
}

/// A member's own statement, as its answer needs it.
#[derive(Clone, Copy)]
struct MemberStatement<'a> {
    session: &'a Arc<ClientSession>,
    state: &'a Arc<ServerState>,
    config: &'a ProxyConfig,
    target: &'a str,
    sql: &'a str,
    /// When the statement reached the coalescing step (analytics latency).
    started: std::time::Instant,
}

/// What running a batch on the leader's connection came to.
enum BatchRun {
    Committed,
    /// It definitely did not commit, and the connection is idle again.
    RolledBack(FallbackReason),
    /// The initial `BEGIN;INSERT` write failed before anything was delivered
    /// (allowing `stale_lease` redial when `test_on_acquire = false`).
    LostBeforeSend(ProxyError),
    /// The connection failed after the first write succeeded; `commit_sent`:
    /// after the `COMMIT` frame was written.
    Lost {
        commit_sent: bool,
        error: ProxyError,
    },
}

/// One reply (up to its `ReadyForQuery`) to a statement the leader sent.
#[derive(Default)]
struct BatchReply {
    tags: Vec<String>,
    error: bool,
    status: u8,
    /// A `ParameterStatus` arrived: a session setting changed.
    settings_changed: bool,
}

impl ProxyServer {
    /// The client loop's part of a request's eligibility for coalescing:
    /// the session's settings are all known (tracked, not past the cap,
    /// none changed in a way the proxy could not follow), and the request is
    /// a simple `Query` at an idle statement boundary (`eligible`) whose text
    /// starts with `INSERT`.
    pub(super) fn batch_eligible_of(tr: &TrSession, eligible: bool, sql: Option<&str>) -> bool {
        eligible
            && tr.track_gucs
            && !tr.gucs_unknown
            && !tr.guc_cap_hit
            && sql.is_some_and(|s| {
                crate::protocol::leads_with_keyword(
                    crate::protocol::skip_leading_comments(s).as_bytes(),
                    "INSERT",
                )
            })
    }

    /// Take the eligibility flag the client loop left for the request being
    /// forwarded (consumed: a re-execution after a fault is never coalesced).
    #[inline]
    pub(super) fn take_batch_eligible(session: &ClientSession, state: &ServerState) -> bool {
        state.batcher.is_some() && session.batch_eligible.swap(false, Ordering::Relaxed)
    }

    /// Coalesce the INSERT `msg` (routed to `target`) when it qualifies.
    /// `Ok(Some(..))`: answered (committed with its batch, or an unknown
    /// outcome); `Ok(None)`: run it alone now (not coalescable, a batch of
    /// one, or a batch that definitely did not commit); `Err`: a client
    /// write failed, `PoolExhausted`, `stale_lease`, or the leader's own
    /// connection failed (`fault` set, so transaction replay handles the
    /// leader's statement).
    pub(super) async fn coalesce_insert(
        cx: CoalesceCtx<'_>,
        msg: &Message,
    ) -> Result<Option<(Option<String>, u64)>> {
        let CoalesceCtx {
            client,
            conns,
            target,
            reads,
            session,
            state,
            config,
            fault,
        } = cx;
        let Some(coalescer) = state.batcher.as_ref() else {
            return Ok(None);
        };
        let Some(sql) = crate::protocol::query_text(&msg.payload) else {
            return Ok(None);
        };
        let Some(shape) = crate::batch::parse_insert(sql) else {
            return Ok(None);
        };
        if !coalescer.covers(&shape.table) || Self::mirror_stale(conns, target, reads) {
            return Ok(None);
        }
        let gucs = {
            let snap = session.guc_snapshot.lock();
            if !snap.valid {
                return Ok(None);
            }
            snap.gucs.clone()
        };
        let started = std::time::Instant::now();
        let key = {
            let vars = session.variables.read().await;
            let user = vars.get("user").cloned().unwrap_or_default();
            // PostgreSQL defaults the database to the user name.
            let database = vars
                .get("database")
                .cloned()
                .unwrap_or_else(|| user.clone());
            let settings = crate::batch::compute_settings_digest(&gucs, &vars);
            let tenant = session.tenant.get().map(|p| p.id().to_string());
            BatchKey {
                node: target.to_string(),
                tenant,
                user,
                database,
                settings,
                table: shape.table.clone(),
                columns: shape.columns.clone(),
            }
        };
        match coalescer.join(key, shape.rows, shape.values) {
            Joined::Bypass => Ok(None),
            Joined::Member(ticket) => match ticket.outcome().await {
                MemberOutcome::Committed { rows } => {
                    let member = MemberStatement {
                        session,
                        state,
                        config,
                        target,
                        sql,
                        started,
                    };
                    let sent = Self::answer_coalesced(client, &member, rows, &[]).await?;
                    Ok(Some((Some(target.to_string()), sent)))
                }
                MemberOutcome::Fallback(_) => Ok(None),
                MemberOutcome::Unknown => {
                    let sent = Self::answer_unknown_outcome(client, session, state).await?;
                    Ok(Some((None, sent)))
                }
            },
            Joined::Leader(ticket) => {
                let sealed = ticket.flush().await;
                if sealed.is_single() {
                    sealed.finish(BatchOutcome::Fallback(FallbackReason::Single));
                    return Ok(None);
                }
                Self::lead_batch(
                    CoalesceCtx {
                        client,
                        conns,
                        target,
                        reads,
                        session,
                        state,
                        config,
                        fault,
                    },
                    sql,
                    &shape,
                    sealed,
                    started,
                )
                .await
            }
        }
    }

    /// The leader runs its sealed batch on its own connection and reports
    /// the outcome to every member.
    async fn lead_batch(
        cx: CoalesceCtx<'_>,
        sql: &str,
        shape: &InsertShape<'_>,
        mut sealed: SealedBatch,
        started: std::time::Instant,
    ) -> Result<Option<(Option<String>, u64)>> {
        let CoalesceCtx {
            client,
            conns,
            target,
            session,
            state,
            config,
            fault,
            ..
        } = cx;
        if let Err(e) = Self::ensure_conn(conns, target, session, config, state).await {
            if !matches!(e, ProxyError::PoolExhausted(_)) {
                Self::record_backend_failure(state, target, &e.to_string());
                BackendFault::set(fault, target, FaultPhase::NotDelivered, &e);
            }
            sealed.finish(BatchOutcome::Fallback(FallbackReason::Connection));
            return Err(e);
        }
        let combined = sealed.combined_sql(&shape.table, &shape.columns);
        let expected = sealed.expected_rows();
        let mut relay = Vec::new();
        let run = {
            let bc = conns.get_mut(target).expect("just ensured");
            Self::run_batch(
                bc,
                &combined,
                expected,
                &mut sealed,
                session,
                state,
                &mut relay,
            )
            .await
        };
        match run {
            BatchRun::Committed => {
                // Record circuit-breaker success ONCE per leader backend
                // round-trip, never once per coalesced member!
                #[cfg(feature = "circuit-breaker")]
                Self::circuit_record(state, target, true, "");
                sealed.finish(BatchOutcome::Committed);
                let member = MemberStatement {
                    session,
                    state,
                    config,
                    target,
                    sql,
                    started,
                };
                let sent =
                    Self::answer_coalesced(client, &member, shape.rows as u64, &relay).await?;
                Ok(Some((Some(target.to_string()), sent)))
            }
            BatchRun::RolledBack(reason) => {
                tracing::debug!(
                    target: "helios::batch",
                    reason = reason.label(),
                    members = sealed.len(),
                    "coalesced INSERT rolled back; each statement runs alone"
                );
                sealed.finish(BatchOutcome::Fallback(reason));
                if !relay.is_empty() {
                    Self::write_batch_relay(client, state, &relay).await?;
                }
                Ok(None)
            }
            BatchRun::LostBeforeSend(error) => {
                sealed.finish(BatchOutcome::Fallback(FallbackReason::Connection));
                Self::send_failed(conns, target, &error, session, state);
                BackendFault::set(fault, target, FaultPhase::NotDelivered, &error);
                Self::drop_undelivered(conns, target, false, session, state).await;
                Err(error)
            }
            BatchRun::Lost { commit_sent, error } => {
                tracing::warn!(
                    target: "helios::batch",
                    node = %target,
                    commit_sent,
                    members = sealed.len(),
                    error = %error,
                    "connection lost while running a coalesced INSERT"
                );
                if commit_sent {
                    Self::invalidate_unknown_write(state, config, sql).await;
                    sealed.finish(BatchOutcome::Unknown);
                } else {
                    sealed.finish(BatchOutcome::Fallback(FallbackReason::Connection));
                }
                Self::record_backend_failure(state, target, &error.to_string());
                BackendFault::set(
                    fault,
                    target,
                    if commit_sent {
                        FaultPhase::OutcomeUnknown
                    } else {
                        FaultPhase::NotDelivered
                    },
                    &error,
                );
                Self::abandon_conn(conns, target, session, state).await;
                Err(error)
            }
        }
    }

    /// `BEGIN;INSERT …` (one Query: an error ends the string, so the INSERT
    /// never runs outside the transaction), then `COMMIT` when it reported
    /// `expected` rows, else `ROLLBACK`.
    async fn run_batch(
        bc: &mut BackendConn,
        combined: &str,
        expected: u64,
        sealed: &mut SealedBatch,
        session: &ClientSession,
        state: &ServerState,
        relay: &mut Vec<u8>,
    ) -> BatchRun {
        let lost = |commit_sent, error| BatchRun::Lost { commit_sent, error };
        match Self::complete_frame_prefix(&bc.response_buf, state.limits.max_backend_frame_bytes) {
            Ok(whole) => relay.extend_from_slice(&bc.response_buf.split_to(whole)),
            Err(e) => return lost(false, e),
        }
        bc.unnamed_destroyed();
        let mut first = String::with_capacity(combined.len() + 6);
        first.push_str("BEGIN;");
        first.push_str(combined);
        if let Err(e) = Self::batch_send(bc, &first, state).await {
            return BatchRun::LostBeforeSend(e);
        }
        // First write succeeded: no longer an unprobed pooled socket.
        bc.unprobed = false;
        let reply = match Self::batch_reply(bc, session, state, relay).await {
            Ok(reply) => reply,
            Err(e) => return lost(false, e),
        };
        let rows = (reply.tags.len() == 2 && reply.tags[0] == "BEGIN")
            .then(|| Self::insert_rows(&reply.tags[1]))
            .flatten();
        if reply.error || reply.status != b'T' || rows != Some(expected) || reply.settings_changed {
            let reason = if reply.settings_changed {
                FallbackReason::Settings
            } else if reply.error || rows.is_none() || reply.status != b'T' {
                FallbackReason::Error
            } else {
                FallbackReason::RowCount
            };
            if reply.status != b'I' {
                match Self::batch_finish_tx(bc, "ROLLBACK", session, state, relay).await {
                    Ok(r) if r.status == b'I' => {}
                    Ok(_) => {
                        return lost(
                            false,
                            ProxyError::Protocol(
                                "ROLLBACK of a coalesced INSERT left a transaction open".into(),
                            ),
                        )
                    }
                    Err(e) => return lost(false, e),
                }
            }
            return BatchRun::RolledBack(reason);
        }
        if let Err(e) = Self::batch_send(bc, "COMMIT", state).await {
            return lost(false, e);
        }
        sealed.commit_sent();
        let reply = match Self::batch_reply(bc, session, state, relay).await {
            Ok(reply) => reply,
            Err(e) => return lost(true, e),
        };
        if !reply.error && reply.status == b'I' && reply.tags == ["COMMIT"] {
            return BatchRun::Committed;
        }
        if reply.status == b'I' {
            return BatchRun::RolledBack(FallbackReason::Error);
        }
        match Self::batch_finish_tx(bc, "ROLLBACK", session, state, relay).await {
            Ok(r) if r.status == b'I' => BatchRun::RolledBack(FallbackReason::Error),
            Ok(_) => lost(
                true,
                ProxyError::Protocol("a coalesced INSERT's transaction stayed open".into()),
            ),
            Err(e) => lost(true, e),
        }
    }

    async fn batch_finish_tx(
        bc: &mut BackendConn,
        sql: &str,
        session: &ClientSession,
        state: &ServerState,
        relay: &mut Vec<u8>,
    ) -> Result<BatchReply> {
        Self::batch_send(bc, sql, state).await?;
        Self::batch_reply(bc, session, state, relay).await
    }

    async fn batch_send(bc: &mut BackendConn, sql: &str, state: &ServerState) -> Result<()> {
        let frame = crate::protocol::QueryMessage {
            query: sql.to_string(),
        }
        .encode()
        .encode();
        match tokio::time::timeout(
            state.limits.backend_write_timeout,
            bc.stream.write_all(&frame),
        )
        .await
        {
            Ok(Ok(())) => Ok(()),
            Ok(Err(e)) => Err(ProxyError::Network(format!("Backend write error: {}", e))),
            Err(_) => Err(ProxyError::Network("Backend write timeout".to_string())),
        }
    }

    async fn batch_reply(
        bc: &mut BackendConn,
        session: &ClientSession,
        state: &ServerState,
        relay: &mut Vec<u8>,
    ) -> Result<BatchReply> {
        let max_frame = state.limits.max_backend_frame_bytes;
        let deadline = state
            .limits
            .backend_response_timeout
            .map(|d| tokio::time::Instant::now() + d);
        let mut reply = BatchReply::default();
        #[cfg(not(any(feature = "query-cache", feature = "edge-proxy")))]
        let _ = session;
        loop {
            while let Some(len) = backend_frame_len(&bc.response_buf, max_frame)? {
                if bc.response_buf.len() < len + 1 {
                    break;
                }
                let frame = bc.response_buf.split_to(len + 1);
                match frame[0] {
                    b'C' => {
                        let tag = frame.get(5..frame.len() - 1).unwrap_or_default();
                        reply.tags.push(String::from_utf8_lossy(tag).into_owned());
                    }
                    b'E' => reply.error = true,
                    b'Z' => {
                        reply.status = frame.get(5).copied().unwrap_or(b'I');
                        return Ok(reply);
                    }
                    b'S' => {
                        reply.settings_changed = true;
                        relay.extend_from_slice(&frame);
                        #[cfg(any(feature = "query-cache", feature = "edge-proxy"))]
                        session.parameter_changes.fetch_add(1, Ordering::Relaxed);
                        #[cfg(feature = "query-cache")]
                        session.taint_lease_cache(
                            crate::cache::IneligibilityReason::SessionStateMutation,
                        );
                        #[cfg(feature = "edge-proxy")]
                        session.edge_ineligible.store(true, Ordering::Relaxed);
                    }
                    b'A' => relay.extend_from_slice(&frame),
                    b'G' | b'H' | b'W' => {
                        return Err(ProxyError::Protocol(
                            "backend asked for COPY data while running a coalesced INSERT".into(),
                        ))
                    }
                    _ => {}
                }
            }
            bc.response_buf.reserve(4096);
            let n = tokio::time::timeout(
                read_budget(state.limits.backend_read_timeout, deadline)?,
                bc.stream.read_buf(&mut bc.response_buf),
            )
            .await
            .map_err(|_| ProxyError::Network("Backend read timeout".to_string()))?
            .map_err(|e| ProxyError::Network(format!("Backend read error: {}", e)))?;
            if n == 0 {
                return Err(ProxyError::Connection(
                    "Backend closed mid-response".to_string(),
                ));
            }
        }
    }

    fn insert_rows(tag: &str) -> Option<u64> {
        let mut words = tag.split(' ');
        (words.next() == Some("INSERT")).then_some(())?;
        words.next()?;
        let rows = words.next()?.parse().ok()?;
        words.next().is_none().then_some(rows)
    }

    async fn write_batch_relay(
        client: &mut ClientStream,
        state: &ServerState,
        frames: &[u8],
    ) -> Result<()> {
        tokio::time::timeout(state.limits.client_write_timeout, client.write_all(frames))
            .await
            .map_err(|_| ProxyError::Network("Client write timeout".to_string()))?
            .map_err(|e| ProxyError::Network(format!("Client write error: {}", e)))?;
        state
            .metrics
            .bytes_sent
            .fetch_add(frames.len() as u64, Ordering::Relaxed);
        Ok(())
    }

    /// Answer a member whose rows committed with its batch: `prefix` (the
    /// leader's relayed frames), `INSERT 0 rows`, `ReadyForQuery 'I'`, with
    /// the journal capture, cache and edge invalidation, causal RYW watermark,
    /// and analytics accounting the relay does for a statement it streamed.
    async fn answer_coalesced(
        client: &mut ClientStream,
        member: &MemberStatement<'_>,
        rows: u64,
        prefix: &[u8],
    ) -> Result<u64> {
        let MemberStatement {
            session,
            state,
            config,
            target,
            sql,
            started,
        } = *member;
        let tag = format!("INSERT 0 {rows}");
        let mut frames = Vec::with_capacity(prefix.len() + tag.len() + 12);
        frames.extend_from_slice(prefix);
        frames.extend_from_slice(&Self::create_command_complete(&tag));
        frames.extend_from_slice(&Self::create_ready_for_query(b'I'));
        if config.tr_enabled || Self::cache_needs_capture(state) {
            Self::journal_register_simple_cycle(session, sql, true);
        }
        Self::tally_frames(session, &frames);
        let mut outcome = Some(crate::journal_capture::ResponseOutcome {
            status: b'I',
            completions: vec![crate::journal_capture::Completion::Tag(tag)],
            error: None,
        });
        let early = if Self::cache_needs_capture(state) {
            outcome
                .take()
                .and_then(|o| Self::journal_observe_sync(session, state, o))
        } else {
            None
        };
        Self::note_write_lsn(session, state, config);
        tokio::time::timeout(state.limits.client_write_timeout, client.write_all(&frames))
            .await
            .map_err(|_| ProxyError::Network("Client write timeout".to_string()))?
            .map_err(|e| ProxyError::Network(format!("Client write error: {}", e)))?;
        Self::note_ready_for_query(session, b'I', false);
        let observed = early.or_else(|| {
            outcome
                .take()
                .and_then(|o| Self::journal_observe_sync(session, state, o))
        });
        if let Some(cycle) = observed {
            Self::journal_observe_finish(session, state, cycle).await;
        }
        #[cfg(feature = "edge-proxy")]
        if config.edge.enabled && !config.tr_enabled {
            let tables = crate::edge::fingerprint::write_tables(sql);
            Self::edge_invalidate_write(state, config, tables).await;
        }
        #[cfg(feature = "query-analytics")]
        Self::record_analytics(state, session, sql, target, started.elapsed(), rows, None).await;
        let _ = (target, started);
        Ok(frames.len() as u64)
    }

    async fn answer_unknown_outcome(
        client: &mut ClientStream,
        session: &ClientSession,
        state: &ServerState,
    ) -> Result<u64> {
        let mut response = Self::create_error_response(
            UNKNOWN_OUTCOME_SQLSTATE,
            "the connection was lost while the coalesced INSERT this statement belonged to \
             was committing: whether its rows were committed is unknown",
        );
        response.extend_from_slice(&Self::create_ready_for_query(b'I'));
        Self::tally_frames(session, &response);
        tokio::time::timeout(
            state.limits.client_write_timeout,
            client.write_all(&response),
        )
        .await
        .map_err(|_| ProxyError::Network("Client write timeout".to_string()))?
        .map_err(|e| ProxyError::Network(format!("Client write error: {}", e)))?;
        Self::note_ready_for_query(session, b'I', true);
        Ok(response.len() as u64)
    }

    async fn invalidate_unknown_write(state: &ServerState, config: &ProxyConfig, sql: &str) {
        #[cfg(feature = "query-cache")]
        if let Some(generations) = state.table_generations.as_ref() {
            match generations.write_tables(sql) {
                Some(tables) => match state.query_cache.as_ref() {
                    Some(qc) => {
                        qc.mark_written(&tables);
                        qc.purge_tables(&tables).await;
                    }
                    None => generations.mark_written(&tables),
                },
                None => {
                    if let Some(qc) = state.query_cache.as_ref() {
                        qc.invalidate_all();
                    } else {
                        generations.invalidate_all();
                    }
                }
            }
        }
        #[cfg(feature = "edge-proxy")]
        if config.edge.enabled {
            Self::edge_invalidate_write(state, config, crate::edge::fingerprint::write_tables(sql))
                .await;
        }
        let _ = (state, config, sql);
    }
}
