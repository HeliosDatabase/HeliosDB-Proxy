use super::*;

impl ProxyServer {
    /// Keep bounded response metadata across Flush and COPY boundaries.
    pub(super) fn journal_stash_response(
        session: &ClientSession,
        mut completions: Vec<crate::journal_capture::Completion>,
        error: Option<(String, String)>,
        limit: usize,
    ) -> Result<()> {
        use crate::journal_capture::{Completion, ResponseOutcome};
        if completions.is_empty() && error.is_none() {
            return Ok(());
        }
        let mut held = session
            .journal_response_prefix
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let (prefix, strings) = held.get_or_insert_with(|| (ResponseOutcome::default(), 0));
        let added = Self::journal_response_strings(
            &completions,
            error.as_ref().filter(|_| prefix.error.is_none()),
        );
        let needed = prefix.completions.len().saturating_add(completions.len());
        let charge = prefix
            .completions
            .capacity()
            .max(needed)
            .saturating_mul(std::mem::size_of::<Completion>())
            .saturating_add(*strings)
            .saturating_add(added);
        if charge > limit {
            return Err(ProxyError::Protocol("journal response metadata exceeds limits.max_pending_bytes; session ended with an unverified outcome".into()));
        }
        prefix
            .completions
            .try_reserve_exact(needed.saturating_sub(prefix.completions.len()))
            .map_err(|e| {
                ProxyError::Internal(format!("journal response allocation failed: {e}"))
            })?;
        prefix.completions.append(&mut completions);
        if prefix.error.is_none() {
            prefix.error = error;
        }
        *strings = strings.saturating_add(added);
        session
            .journal_response_pending
            .store(true, Ordering::Release);
        Ok(())
    }

    /// String bytes a response's metadata retains: its completion tags and
    /// the error that would be kept.
    fn journal_response_strings(
        completions: &[crate::journal_capture::Completion],
        error: Option<&(String, String)>,
    ) -> usize {
        completions
            .iter()
            .map(|c| match c {
                crate::journal_capture::Completion::Tag(t) => t.capacity(),
                _ => 0,
            })
            .sum::<usize>()
            .saturating_add(error.map_or(0, |(c, m)| c.capacity().saturating_add(m.capacity())))
    }

    /// The `limits.max_pending_bytes` bound of [`Self::journal_stash_response`]
    /// for metadata the relay hands straight to its `ReadyForQuery`
    /// observation: a complete cycle with nothing held is charged exactly
    /// what stashing it would have charged, without the stash round trip.
    pub(super) fn journal_direct_response_fits(
        completions: &[crate::journal_capture::Completion],
        error: Option<&(String, String)>,
        limit: usize,
    ) -> Result<()> {
        let charge = completions
            .len()
            .saturating_mul(std::mem::size_of::<crate::journal_capture::Completion>())
            .saturating_add(Self::journal_response_strings(completions, error));
        if charge > limit {
            return Err(ProxyError::Protocol("journal response metadata exceeds limits.max_pending_bytes; session ended with an unverified outcome".into()));
        }
        Ok(())
    }

    fn journal_merge_response(
        session: &ClientSession,
        outcome: &mut crate::journal_capture::ResponseOutcome,
    ) {
        if !session.journal_response_pending.load(Ordering::Acquire)
            || !session
                .journal_response_pending
                .swap(false, Ordering::AcqRel)
        {
            return;
        }
        if let Some((mut prefix, _)) = session
            .journal_response_prefix
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take()
        {
            prefix.completions.append(&mut outcome.completions);
            outcome.completions = prefix.completions;
            if prefix.error.is_some() {
                outcome.error = prefix.error;
            }
        }
    }

    fn journal_clear_response(session: &ClientSession) {
        if session.journal_response_pending.load(Ordering::Acquire)
            && session
                .journal_response_pending
                .swap(false, Ordering::AcqRel)
        {
            drop(
                session
                    .journal_response_prefix
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .take(),
            );
        }
    }

    /// Register a simple-query string for capture; arms the relay when the
    /// statement's outcome matters (write, COPY, EXECUTE, transaction control).
    #[cfg(test)]
    pub(super) fn journal_register_simple(session: &ClientSession, sql: &str) {
        Self::journal_register_simple_cycle(session, sql, true);
    }

    pub(super) fn journal_register_simple_cycle(
        session: &ClientSession,
        sql: &str,
        starts_cycle: bool,
    ) {
        if starts_cycle
            && !session.journal_armed.load(Ordering::Relaxed)
            && !session.journal_cycle_dirty.load(Ordering::Relaxed)
            && !session.journal_response_pending.load(Ordering::Acquire)
            && crate::journal_capture::is_plain_untracked_simple_read(sql)
        {
            return;
        }
        Self::journal_register_string(session, starts_cycle, |cap| cap.register_simple(sql));
    }

    /// [`Self::journal_register_simple_cycle`] for a query whose text is
    /// empty or not UTF-8, from the message's `payload`.
    pub(super) fn journal_register_unreadable(
        session: &ClientSession,
        payload: &[u8],
        starts_cycle: bool,
    ) {
        let sql = Self::leading_cstring(payload);
        Self::journal_register_string(session, starts_cycle, |cap| cap.register_simple_bytes(sql));
    }

    fn journal_register_string(
        session: &ClientSession,
        starts_cycle: bool,
        register: impl FnOnce(&mut crate::journal_capture::SessionCapture) -> bool,
    ) {
        if starts_cycle {
            Self::journal_clear_response(session);
        }
        let mut cap = session.journal.lock().unwrap_or_else(|e| e.into_inner());
        if starts_cycle {
            cap.begin_cycle();
        }
        let armed = register(&mut cap);
        if starts_cycle {
            session.journal_cycle_dirty.store(armed, Ordering::Relaxed);
        } else if armed {
            session.journal_cycle_dirty.store(true, Ordering::Relaxed);
        }
        if armed {
            session.journal_armed.store(true, Ordering::Relaxed);
        }
    }

    /// Zero-lock fast path around [`Self::journal_register_batch`] for clean,
    /// `Sync`-terminated cycles that only bind named plain read-only prepared
    /// statements (no `Parse`, no `Close`, no open transaction or portal).
    pub(super) fn journal_register_batch_fast(
        session: &ClientSession,
        batch: &[u8],
        held_unnamed: Option<&[u8]>,
        starts_cycle: bool,
        flush: bool,
        reprepare: &[String],
        stmt_facts: Option<&HashMap<String, Arc<super::stmt_facts::PreparedStmtFacts>>>,
    ) {
        if starts_cycle
            && !flush
            && held_unnamed.is_none()
            && !reprepare.is_empty()
            && !session.journal_armed.load(Ordering::Relaxed)
            && !session.journal_cycle_dirty.load(Ordering::Relaxed)
            && !session.journal_response_pending.load(Ordering::Acquire)
        {
            if let Some(facts_map) = stmt_facts {
                let all_reprepare_plain = reprepare.iter().all(|name| {
                    facts_map
                        .get(name)
                        .is_some_and(|f| f.is_plain_untracked_read())
                });
                if all_reprepare_plain {
                    let mut i = 0usize;
                    let mut bypass = true;
                    while i + 5 <= batch.len() {
                        let mtype = batch[i];
                        let len = u32::from_be_bytes([
                            batch[i + 1],
                            batch[i + 2],
                            batch[i + 3],
                            batch[i + 4],
                        ]) as usize;
                        if len < 4 || i + 1 + len > batch.len() {
                            bypass = false;
                            break;
                        }
                        match mtype {
                            b'P' | b'C' => {
                                bypass = false;
                                break;
                            }
                            b'B' => {
                                let payload = &batch[i + 5..i + 1 + len];
                                let Some(name) = Self::bind_stmt_ref(payload) else {
                                    bypass = false;
                                    break;
                                };
                                if !facts_map
                                    .get(name)
                                    .is_some_and(|f| f.is_plain_untracked_read())
                                {
                                    bypass = false;
                                    break;
                                }
                            }
                            _ => {}
                        }
                        i += 1 + len;
                    }
                    if bypass && i == batch.len() {
                        return;
                    }
                }
            }
        }
        Self::journal_register_batch(session, batch, held_unnamed, starts_cycle, flush);
    }

    /// Register every `Parse` / `Bind` / `Execute` / `Close` of an extended
    /// batch (raw wire bytes), preceded by the held unnamed `Parse` message
    /// when promotion kept it off the wire but the backend still holds it.
    pub(super) fn journal_register_batch(
        session: &ClientSession,
        batch: &[u8],
        held_unnamed: Option<&[u8]>,
        starts_cycle: bool,
        flush: bool,
    ) {
        if starts_cycle {
            Self::journal_clear_response(session);
        }
        let mut cap = session.journal.lock().unwrap_or_else(|e| e.into_inner());
        if starts_cycle {
            cap.begin_cycle();
        }
        let mut executed = false;
        if let Some(msg) = held_unnamed {
            if msg.len() >= 5 && msg[0] == b'P' {
                Self::journal_note_parse(&mut cap, &msg[5..]);
            }
        }
        let mut i = 0usize;
        while i + 5 <= batch.len() {
            let mtype = batch[i];
            let len = u32::from_be_bytes([batch[i + 1], batch[i + 2], batch[i + 3], batch[i + 4]])
                as usize;
            if len < 4 || i + 1 + len > batch.len() {
                break;
            }
            let payload = &batch[i + 5..i + 1 + len];
            match mtype {
                b'P' => Self::journal_note_parse(&mut cap, payload),
                b'B' => cap.note_bind(payload),
                b'E' => {
                    executed = true;
                    let end = payload
                        .iter()
                        .position(|&b| b == 0)
                        .unwrap_or(payload.len());
                    let portal = std::str::from_utf8(&payload[..end]).unwrap_or("");
                    cap.note_execute(portal);
                }
                b'C' => cap.note_close(payload),
                _ => {}
            }
            i += 1 + len;
        }
        let dirty = cap.armed() || cap.in_transaction() || cap.has_portals();
        if starts_cycle {
            session.journal_cycle_dirty.store(dirty, Ordering::Relaxed);
        } else if dirty {
            session.journal_cycle_dirty.store(true, Ordering::Relaxed);
        }
        if cap.armed() || (flush && executed) {
            session.journal_armed.store(true, Ordering::Relaxed);
        }
    }

    /// Decode a `Parse` payload (name, query, param type OIDs) into the capture.
    pub(super) fn journal_note_parse(
        cap: &mut crate::journal_capture::SessionCapture,
        payload: &[u8],
    ) {
        let Some(n_end) = payload.iter().position(|&b| b == 0) else {
            return;
        };
        let name = std::str::from_utf8(&payload[..n_end]).unwrap_or("");
        let rest = &payload[n_end + 1..];
        let Some(q_end) = rest.iter().position(|&b| b == 0) else {
            return;
        };
        let query = &rest[..q_end];
        let mut types = Vec::new();
        let t = &rest[q_end + 1..];
        if t.len() >= 2 {
            let n = u16::from_be_bytes([t[0], t[1]]) as usize;
            let mut off = 2;
            for _ in 0..n {
                if off + 4 > t.len() {
                    break;
                }
                types.push(u32::from_be_bytes([
                    t[off],
                    t[off + 1],
                    t[off + 2],
                    t[off + 3],
                ]));
                off += 4;
            }
        }
        cap.note_parse_bytes(name, query, types);
    }

    /// Note one backend frame for the capture: `CommandComplete` tags,
    /// `PortalSuspended`, `EmptyQueryResponse` and the first `ErrorResponse`.
    pub(super) fn journal_note_frame(
        frame: &[u8],
        completions: &mut Vec<crate::journal_capture::Completion>,
        first_error: &mut Option<(String, String)>,
    ) -> Result<()> {
        use crate::journal_capture::Completion;
        match frame.first() {
            Some(b'C') => {
                let body = frame.get(5..).unwrap_or(&[]);
                let Some(tag) = body.strip_suffix(&[0]) else {
                    return Err(ProxyError::Protocol(
                        "invalid backend CommandComplete terminator".into(),
                    ));
                };
                if tag.contains(&0) {
                    return Err(ProxyError::Protocol(
                        "invalid backend CommandComplete trailing bytes".into(),
                    ));
                }
                let tag = std::str::from_utf8(tag).map_err(|_| {
                    ProxyError::Protocol("invalid backend CommandComplete UTF8".into())
                })?;
                completions.push(Completion::Tag(tag.to_owned()));
            }
            Some(b's') => completions.push(Completion::Suspended),
            Some(b'I') => completions.push(Completion::Empty),
            Some(b'E') if first_error.is_none() => {
                let mut code = String::new();
                let mut message = String::new();
                let mut body = frame.get(5..).unwrap_or(&[]);
                while let Some((&field, rest)) = body.split_first() {
                    if field == 0 {
                        break;
                    }
                    let end = rest.iter().position(|&b| b == 0).unwrap_or(rest.len());
                    let value = String::from_utf8_lossy(&rest[..end]);
                    match field {
                        b'C' => code = value.into_owned(),
                        b'M' => message = value.into_owned(),
                        _ => {}
                    }
                    body = rest.get(end + 1..).unwrap_or(&[]);
                }
                *first_error = Some((code, message));
            }
            _ => {}
        }
        Ok(())
    }

    /// Source identity of the session's current transaction for the journal.
    ///
    /// Everything but the backend is fixed once the session has started, so
    /// it is resolved once per session (and again after
    /// [`ClientSession::invalidate_journal_identity`]) instead of being
    /// looked up, formatted and allocated for every journaled cycle. The
    /// backend is compared with the session's current node on every call.
    /// The returned guard must not be held across an await.
    pub(super) async fn journal_source(
        session: &ClientSession,
    ) -> parking_lot::MappedMutexGuard<'_, crate::transaction_journal::SourceIdentity> {
        parking_lot::MutexGuard::map(Self::journal_source_with_node(session).await, |c| {
            &mut c.source
        })
    }

    async fn journal_source_with_node(
        session: &ClientSession,
    ) -> parking_lot::MutexGuard<'_, super::session::CachedJournalIdentity> {
        use std::sync::atomic::Ordering::{Acquire, Release};
        let generation = session.journal_identity_generation.load(Acquire);
        if session.journal_identity_resolved.load(Acquire) != generation {
            let (user, database, configured_tenant, settings) = {
                let vars = session.variables.read().await;
                let snapshot = session.guc_snapshot.lock().clone();
                (
                    session
                        .verified_user_id()
                        .map(str::to_owned)
                        .or_else(|| vars.get("user").cloned())
                        .unwrap_or_default(),
                    vars.get("database").cloned().unwrap_or_default(),
                    vars.get("tenant_id").cloned(),
                    journal_session_settings(&vars, &snapshot),
                )
            };
            // The startup-resolved tenant is attached once to the session's
            // shared budget or pinned TenantPlan. Prefer that canonical identity:
            // database/user/claim-based tenant configurations do not necessarily
            // populate a `tenant_id` session variable, but journal accounting
            // must still use the same tenant key that admitted the session.
            let tenant = session
                .tenant_budget()
                .map(|budget| budget.tenant().to_owned())
                .or_else(|| session.tenant.get().map(|plan| plan.id().to_owned()))
                .or(configured_tenant);
            let mut identity = session.journal_identity.lock();
            identity.source.client_addr = session.client_addr.to_string();
            identity.source.user = user;
            identity.source.database = database;
            identity.source.tenant = tenant;
            identity.source.session_settings = settings.into();
            // The generation read before the variables: a change that raced
            // this resolution leaves the identity stale for the next call.
            session.journal_identity_resolved.store(generation, Release);
        }
        let node = session.current_node.read().await;
        let backend = node.as_deref().unwrap_or_default();
        let mut identity = session.journal_identity.lock();
        if identity.source.backend != backend {
            identity.source.backend.clear();
            identity.source.backend.push_str(backend);
            identity.node_id = crate::journal_capture::node_id_for_backend(backend);
        }
        identity
    }

    /// Apply capture operations and count them. Runs under the session's
    /// capture lock and never awaits: an open explicit transaction lives in
    /// the session (`SessionCapture::active_mut`) and only a commit touches
    /// shared state (`journal_capture::apply_ops`).
    pub(super) fn journal_apply(
        state: &ServerState,
        ops: Vec<crate::journal_capture::JournalOp>,
        source: &crate::transaction_journal::SourceIdentity,
        session_id: Uuid,
        local: &mut Option<crate::transaction_journal::TransactionJournalEntry>,
    ) {
        if ops.is_empty() {
            return;
        }
        let node_id = crate::journal_capture::node_id_for_backend(&source.backend);
        Self::journal_apply_with_node(state, ops, source, node_id, session_id, local, true);
    }

    fn journal_apply_with_node(
        state: &ServerState,
        ops: Vec<crate::journal_capture::JournalOp>,
        source: &crate::transaction_journal::SourceIdentity,
        node_id: crate::NodeId,
        session_id: Uuid,
        local: &mut Option<crate::transaction_journal::TransactionJournalEntry>,
        check_tenant_budget: bool,
    ) {
        if ops.is_empty() {
            return;
        }
        let tenant_journal_budget = check_tenant_budget
            .then(|| {
                source
                    .tenant
                    .as_deref()
                    .and_then(|tenant| state.tenant_slots.budget(tenant))
                    .and_then(|budget| budget.journal_budget())
                    .cloned()
            })
            .flatten();
        let applying = std::time::Instant::now();
        let applied = crate::journal_capture::apply_ops_with_tenant_budget(
            &state.transaction_journal,
            ops,
            session_id,
            node_id,
            source,
            local,
            tenant_journal_budget.as_ref(),
        );
        state.latency.journal_apply.record(applying.elapsed());
        if applied.committed > 0 {
            state
                .metrics
                .journal_committed
                .fetch_add(applied.committed, Ordering::Relaxed);
        }
        if applied.rolled_back > 0 {
            state
                .metrics
                .journal_rolled_back
                .fetch_add(applied.rolled_back, Ordering::Relaxed);
        }
        if applied.statements > 0 {
            state
                .metrics
                .journal_statements
                .fetch_add(applied.statements, Ordering::Relaxed);
        }
    }

    /// A backend response completed (`ReadyForQuery` relayed): reconcile the
    /// capture with what the backend answered and apply the journal ops.
    #[cfg(any(feature = "query-cache", feature = "edge-proxy", test))]
    pub(super) async fn journal_observe(
        session: &ClientSession,
        state: &ServerState,
        outcome: crate::journal_capture::ResponseOutcome,
    ) {
        if let Some(cycle) = Self::journal_observe_sync(session, state, outcome) {
            Self::journal_observe_finish(session, state, cycle).await;
        }
    }

    /// Retain bounded metadata and apply only an exact extended commit prefix
    /// proven before the first ErrorResponse. `proven` counts completions in
    /// this addition, not payload bytes or an advertised future offset.
    pub(super) async fn journal_stash_proven_response(
        session: &ClientSession,
        state: &ServerState,
        completions: Vec<crate::journal_capture::Completion>,
        error: Option<(String, String)>,
        proven: usize,
    ) -> Result<usize> {
        // The relay calls this once per backend read chunk while capture is
        // armed. RowDescription/DataRow-only chunks have nothing to retain;
        // avoid taking the response-prefix mutex on that common path.
        if completions.is_empty() && error.is_none() && proven == 0 {
            return Ok(0);
        }
        let (prior, prior_prepared, failed) = {
            let held = session
                .journal_response_prefix
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            held.as_ref().map_or((0, 0, false), |(prefix, _)| {
                (prefix.completions.len(), prefix.completions.iter().filter(|c| matches!(c, crate::journal_capture::Completion::Tag(t) if t.eq_ignore_ascii_case("COMMIT PREPARED"))).count(), prefix.error.is_some())
            })
        };
        let proven = proven.min(completions.len());
        Self::journal_stash_response(session, completions, error, state.limits.max_pending_bytes)?;
        if proven == 0 || failed {
            return Ok(0);
        }
        let (ops, newly_consumed) = {
            let mut held = session
                .journal_response_prefix
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            let Some((outcome, strings)) = held.as_mut() else {
                return Ok(0);
            };
            let mut cap = session.journal.lock().unwrap_or_else(|e| e.into_inner());
            let prepared_before = outcome.completions.iter().filter(|c| matches!(c, crate::journal_capture::Completion::Tag(t) if t.eq_ignore_ascii_case("COMMIT PREPARED"))).count();
            let ops = cap.observe_committed_prefix(outcome, prior.saturating_add(proven));
            let prepared_after = outcome.completions.iter().filter(|c| matches!(c, crate::journal_capture::Completion::Tag(t) if t.eq_ignore_ascii_case("COMMIT PREPARED"))).count();
            let newly = prepared_before
                .saturating_sub(prepared_after)
                .saturating_sub(prior_prepared);
            session
                .journal_open
                .store(cap.in_transaction(), Ordering::Relaxed);
            // Retained Vec capacity remains within the existing R8 charge;
            // removing proven strings can only reduce the retained budget.
            *strings = outcome
                .completions
                .iter()
                .fold(0usize, |bytes, completion| {
                    bytes.saturating_add(match completion {
                        crate::journal_capture::Completion::Tag(tag) => tag.capacity(),
                        _ => 0,
                    })
                });
            if let Some((code, message)) = outcome.error.as_ref() {
                *strings = strings
                    .saturating_add(code.capacity())
                    .saturating_add(message.capacity());
            }
            if outcome.completions.is_empty() && outcome.error.is_none() {
                *held = None;
                session
                    .journal_response_pending
                    .store(false, Ordering::Release);
            }
            // The real RFQ still owns cycle admission and the armed flag.
            (ops, newly)
        };
        if let Some(cycle) = Self::journal_process_ops(session, state, ops) {
            // A failed client write cannot erase already committed history.
            Self::journal_observe_finish(session, state, cycle).await;
        }
        Ok(newly_consumed)
    }

    pub(super) fn journal_mark_raw_prepared(session: &ClientSession, applied: usize) {
        if applied == 0 {
            return;
        }
        let held = session
            .journal_response_prefix
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let retained = held.as_ref().map_or(0, |(outcome, _)| outcome.completions.iter().filter(|c| matches!(c, crate::journal_capture::Completion::Tag(t) if t.eq_ignore_ascii_case("COMMIT PREPARED"))).count());
        if retained > 0 {
            session
                .journal
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .note_raw_prepared_published(applied, retained);
            session.journal_cycle_dirty.store(true, Ordering::Relaxed);
        }
    }

    #[cfg(feature = "query-cache")]
    pub(super) fn journal_apply_raw_prepared(state: &ServerState) -> bool {
        if let Some(g) = state.table_generations.as_ref() {
            match state.query_cache.as_ref() {
                Some(q) => q.invalidate_all(),
                None => g.invalidate_all(),
            };
            true
        } else {
            false
        }
    }

    /// Phase 1 of observing a completed cycle, synchronous and run before
    /// the `ReadyForQuery` is forwarded: reconcile the capture with what the
    /// backend answered and move the query-cache generations of the tables
    /// the cycle wrote (C-02). `None` on the idle fast path.
    pub(super) fn journal_observe_sync(
        session: &ClientSession,
        state: &ServerState,
        mut outcome: crate::journal_capture::ResponseOutcome,
    ) -> Option<ObservedCycle> {
        Self::journal_merge_response(session, &mut outcome);
        let armed = session.journal_armed.load(Ordering::Relaxed)
            && session.journal_armed.swap(false, Ordering::Relaxed);
        // A statement the capture cannot see may have written anything
        // (`cache_unseen_write`): every cached result is retired before the
        // client has the answer, and a transaction it leaves open retires
        // everything again at its commit.
        #[cfg(feature = "query-cache")]
        if session.cache_unseen_write.load(Ordering::Relaxed)
            && session.cache_unseen_write.swap(false, Ordering::Relaxed)
        {
            if let Some(generations) = state.table_generations.as_ref() {
                match state.query_cache.as_ref() {
                    Some(qc) => qc.invalidate_all_for_unseen_write(),
                    None => generations.invalidate_all(),
                }
                if outcome.status != b'I' {
                    session
                        .tx_cache_stage
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .unknown = true;
                }
            }
        }
        // Fast path: an idle autocommit response with nothing registered and
        // no transaction being captured changes nothing.
        if !armed && outcome.status == b'I' && !session.journal_open.load(Ordering::Relaxed) {
            return None;
        }
        let ops = {
            let mut cap = session.journal.lock().unwrap_or_else(|e| e.into_inner());
            let ops = cap.observe(&outcome);
            session
                .journal_open
                .store(cap.in_transaction(), Ordering::Relaxed);
            session
                .journal_cycle_dirty
                .store(cap.has_raw_prepared(), Ordering::Relaxed);
            ops
        };
        Self::journal_process_ops(session, state, ops)
    }

    /// Apply one proven observation's cache/edge effects. The exact accepted
    /// prerequisite's existing observer body is shared, not duplicated.
    fn journal_process_ops(
        session: &ClientSession,
        state: &ServerState,
        ops: Vec<crate::journal_capture::JournalOp>,
    ) -> Option<ObservedCycle> {
        #[cfg(not(any(feature = "query-cache", feature = "edge-proxy")))]
        let _ = session;
        // The generations are the query cache's when it runs, so its
        // heatmap and invalidation index follow the write; without it (the
        // MCP tool cache alone) only the generations move.
        #[cfg(feature = "query-cache")]
        let purge = match state.table_generations.as_ref() {
            Some(generations) if !ops.is_empty() => {
                let work = {
                    let mut stage = session
                        .tx_cache_stage
                        .lock()
                        .unwrap_or_else(|e| e.into_inner());
                    Self::cache_work_from_ops(generations, &ops, &mut stage)
                };
                match state.query_cache.as_ref() {
                    Some(qc) => {
                        if work.all {
                            qc.invalidate_all();
                        }
                        qc.mark_written(&work.tables);
                        work.tables
                    }
                    None => {
                        if work.all {
                            generations.invalidate_all();
                        }
                        generations.mark_written(&work.tables);
                        Vec::new()
                    }
                }
            }
            _ => Vec::new(),
        };
        #[cfg(not(feature = "query-cache"))]
        let _ = state;
        Some(ObservedCycle {
            ops,
            #[cfg(feature = "query-cache")]
            purge,
        })
    }

    /// Finish one observation: explicit committed prefixes finish before C
    /// is published; ordinary complete cycles retain their existing ordering.
    /// Purge the L2 entries of the
    /// written tables and apply the journal ops (skipped when TR is off and
    /// the capture ran only for the cache).
    pub(super) async fn journal_observe_finish(
        session: &ClientSession,
        state: &ServerState,
        cycle: ObservedCycle,
    ) {
        if cycle.ops.is_empty() {
            #[cfg(feature = "query-cache")]
            if !cycle.purge.is_empty() {
                if let Some(qc) = state.query_cache.as_ref() {
                    qc.purge_tables(&cycle.purge).await;
                }
            }
            return;
        }
        let live_cfg = state.live_config.load();
        #[cfg(feature = "edge-proxy")]
        if live_cfg.edge.enabled
            && cycle.ops.iter().any(|op| {
                matches!(
                    op,
                    crate::journal_capture::JournalOp::Commit { .. }
                        | crate::journal_capture::JournalOp::AutoCommit { .. }
                        | crate::journal_capture::JournalOp::PreparedCommitted
                )
            })
        {
            // The journal's commit boundary is the first point where a
            // transaction's writes are durable. Unknown scope flushes all.
            Self::edge_invalidate_write(state, &live_cfg, Vec::new()).await;
        }
        #[cfg(feature = "query-cache")]
        if !cycle.purge.is_empty() {
            if let Some(qc) = state.query_cache.as_ref() {
                qc.purge_tables(&cycle.purge).await;
            }
        }
        if !live_cfg.tr_enabled {
            return;
        }
        let has_tenant_budgets = state.tenant_slots.has_budgets();
        let identity_stale = session.journal_identity_resolved.load(Ordering::Acquire)
            != session.journal_identity_generation.load(Ordering::Acquire);
        let needs_source = has_tenant_budgets
            || identity_stale
            || cycle.ops.iter().any(|op| {
                matches!(
                    op,
                    crate::journal_capture::JournalOp::Begin { .. }
                        | crate::journal_capture::JournalOp::AutoCommit { .. }
                )
            });
        if !needs_source {
            let empty_source = crate::transaction_journal::SourceIdentity::default();
            let mut cap = session.journal.lock().unwrap_or_else(|e| e.into_inner());
            Self::journal_apply_with_node(
                state,
                cycle.ops,
                &empty_source,
                crate::NodeId(Uuid::nil()),
                session.id,
                cap.active_mut(),
                false,
            );
            return;
        }
        // The source identity is the only thing that awaits; it is read
        // before the capture lock so nothing is held across an await.
        let identity = Self::journal_source_with_node(session).await;
        let mut cap = session.journal.lock().unwrap_or_else(|e| e.into_inner());
        Self::journal_apply_with_node(
            state,
            cycle.ops,
            &identity.source,
            identity.node_id,
            session.id,
            cap.active_mut(),
            has_tenant_budgets,
        );
    }

    /// Whether the journal capture must run for the caches even when TR is
    /// off: commit-aware invalidation (C-02) is driven by its ops. True
    /// whenever the write generations exist (a cache that reads them runs).
    pub(super) fn cache_needs_capture(state: &ServerState) -> bool {
        #[cfg(feature = "query-cache")]
        {
            state.table_generations.is_some()
        }
        #[cfg(not(feature = "query-cache"))]
        {
            let _ = state;
            false
        }
    }

    /// Translate one cycle's capture ops into cache invalidation (C-02).
    /// Statement-time: every successful write invalidates its tables at once
    /// (a later read must not hit a pre-write entry). Commit-time: the tables
    /// an explicit transaction staged are invalidated again when the backend
    /// reports the commit, closing the window in which another session
    /// refilled an entry from pre-commit data. A rollback drops the stage.
    /// A write whose tables cannot be read from its text invalidates
    /// everything.
    #[cfg(feature = "query-cache")]
    pub(super) fn cache_work_from_ops(
        generations: &crate::cache::TableGenerations,
        ops: &[crate::journal_capture::JournalOp],
        stage: &mut TxCacheStage,
    ) -> CacheWork {
        use crate::journal_capture::JournalOp;
        let mut work = CacheWork::default();
        let add = |tables: &mut Vec<String>, t: Vec<String>| {
            for table in t {
                if !tables.contains(&table) {
                    tables.push(table);
                }
            }
        };
        for op in ops {
            match op {
                // Inside an explicit transaction a write is only staged: no
                // other session can see it before the commit, and the
                // session's own reads are never served from the cache while
                // it is in a transaction. Marking it at statement time as well
                // cost every in-transaction statement a generation bump and a
                // purge before its ReadyForQuery (C-02 user-path gate).
                JournalOp::Log { entry, .. } => match generations.write_tables(&entry.statement) {
                    Some(t) => add(&mut stage.tables, t),
                    None => stage.unknown = true,
                },
                JournalOp::Incomplete { .. } => stage.unknown = true,
                JournalOp::AutoCommit {
                    entries,
                    incomplete,
                    ..
                } => {
                    if incomplete.is_some() {
                        work.all = true;
                    }
                    for e in entries {
                        match generations.write_tables(&e.statement) {
                            Some(t) => add(&mut work.tables, t),
                            None => work.all = true,
                        }
                    }
                }
                JournalOp::Commit { .. } => {
                    let staged = std::mem::take(&mut stage.tables);
                    add(&mut work.tables, staged);
                    if std::mem::take(&mut stage.unknown) {
                        work.all = true;
                    }
                }
                JournalOp::Rollback { .. } => {
                    stage.tables.clear();
                    stage.unknown = false;
                }
                // COMMIT PREPARED can finish a transaction prepared by a
                // different session or proxy. Its table set is unknown, so
                // invalidate every tier before forwarding ReadyForQuery.
                JournalOp::PreparedCommitted => work.all = true,
                JournalOp::Begin { .. }
                | JournalOp::Savepoint { .. }
                | JournalOp::RollbackTo { .. } => {}
            }
        }
        work
    }

    /// `journal_observe` for a relay that recorded only the status byte
    /// (the cacheable-read relay never carries a registered statement).
    #[cfg(any(feature = "query-cache", feature = "edge-proxy"))]
    pub(super) async fn journal_observe_status(session: &ClientSession, state: &ServerState) {
        let status = session.last_rfq_status.load(Ordering::Relaxed);
        Self::journal_observe(
            session,
            state,
            crate::journal_capture::ResponseOutcome::status_only(status),
        )
        .await;
    }

    /// The proxy synthesized the `ReadyForQuery` the client just saw: nothing
    /// registered for the cycle reached the backend.
    pub(super) fn journal_discard(session: &ClientSession, status: u8) {
        Self::journal_clear_response(session);
        session.journal_armed.store(false, Ordering::Relaxed);
        session.journal_cycle_dirty.store(false, Ordering::Relaxed);
        #[cfg(feature = "query-cache")]
        session.cache_unseen_write.store(false, Ordering::Relaxed);
        let mut cap = session.journal.lock().unwrap_or_else(|e| e.into_inner());
        cap.discard(status);
        // Keep the relay's fast path off until a deferred rollback has been
        // applied by the next `observe` (it only runs under the lock).
        session.journal_open.store(
            cap.in_transaction() || cap.has_deferred(),
            Ordering::Relaxed,
        );
    }

    /// The session ended.
    pub(super) async fn journal_close(session: &ClientSession, state: &ServerState) {
        #[cfg(feature = "query-cache")]
        {
            let mut stage = session
                .tx_cache_stage
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            *stage = TxCacheStage::default();
        }
        let source = Self::journal_source(session).await;
        let mut cap = session.journal.lock().unwrap_or_else(|e| e.into_inner());
        let ops = cap.close();
        session.journal_open.store(false, Ordering::Relaxed);
        Self::journal_apply(state, ops, &source, session.id, cap.active_mut());
    }

    /// Error string recorded in analytics for a backend response that carried
    /// an `ErrorResponse` frame (`note.error`), or `None` when none arrived.
    #[cfg(feature = "query-analytics")]
    pub(super) fn analytics_error(note: &super::policy::ResponseNote) -> Option<String> {
        note.error.map(|code| code.as_str().to_string())
    }

    /// Hand a forwarded query to the analytics engine. This only builds the
    /// `QueryExecution` and pushes it onto the engine's bounded queue — the
    /// fingerprinting, metrics, slow-query log and pattern detection all run
    /// on the single background consumer task (see
    /// `QueryAnalytics::start_consumer`), so the connection task never pays
    /// for them. A full queue drops the sample rather than stalling the relay.
    /// No-op when analytics is disabled.
    #[cfg(feature = "query-analytics")]
    pub(super) async fn record_analytics(
        state: &Arc<ServerState>,
        session: &Arc<ClientSession>,
        sql: &str,
        node: &str,
        duration: Duration,
        rows: u64,
        error: Option<String>,
    ) {
        let Some(analytics) = state.analytics.as_ref() else {
            return;
        };
        let (user, database) = {
            let vars = session.variables.read().await;
            (
                session
                    .verified_user_id()
                    .map(str::to_owned)
                    .or_else(|| vars.get("user").cloned())
                    .unwrap_or_default(),
                vars.get("database").cloned().unwrap_or_default(),
            )
        };
        let mut exec = crate::analytics::QueryExecution::new(sql, duration);
        exec.rows = rows as usize;
        exec.user = user;
        exec.database = database;
        // Both pre-rendered at session creation — see `ClientSession`.
        exec.client_ip = session.client_ip_str.clone();
        exec.node = node.to_string();
        exec.session_id = Some(session.session_id_str.clone());
        exec.error = error;
        analytics.record(exec);
    }

    /// The GUC name and value a tracked `SET` statement assigns (`SET
    /// search_path TO a, b` gives `("search_path", "a, b")`, `SET TIME ZONE
    /// 'UTC'` gives `("timezone", "UTC")`). `None` for a statement that is
    /// not a `SET` or whose value cannot be located.
    pub(super) fn journal_guc_setting(sql: &str) -> Option<(String, String)> {
        let name = Self::tr_guc_name(sql)?;
        let words = Self::tr_lead_words(sql, 5)?;
        let kw = |i: usize, k: &str| Self::tr_word_is(sql, &words, i, k);
        if !kw(0, "SET") {
            return None;
        }
        let end_of = |i: usize| words.get(i).map(|&(at, len, _)| at + len);
        let lead = if kw(1, "SESSION") && !kw(2, "AUTHORIZATION") && !kw(2, "CHARACTERISTICS") {
            2
        } else {
            1
        };
        let value_at = if kw(1, "SESSION") && kw(2, "AUTHORIZATION") {
            end_of(2)?
        } else if kw(1, "SESSION") && kw(2, "CHARACTERISTICS") {
            // `SET SESSION CHARACTERISTICS AS TRANSACTION <modes>`.
            end_of(if kw(3, "AS") { 3 } else { 2 })?
        } else if (kw(lead, "TIME") && kw(lead + 1, "ZONE"))
            || (kw(lead, "XML") && kw(lead + 1, "OPTION"))
        {
            end_of(lead + 1)?
        } else if ["SCHEMA", "NAMES", "SEED", "ROLE"]
            .iter()
            .any(|k| kw(lead, k))
        {
            end_of(lead)?
        } else {
            // `<name> = <value>` or `<name> TO <value>`: the first `=` outside
            // a quoted identifier, or the first unquoted `TO` after the name.
            let (start, _, _) = *words.get(lead)?;
            let bytes = sql.as_bytes();
            let mut quoted = false;
            let mut eq = None;
            for (off, &b) in bytes.iter().enumerate().skip(start) {
                match b {
                    b'"' => quoted = !quoted,
                    b'=' if !quoted => {
                        eq = Some(off + 1);
                        break;
                    }
                    b'\'' if !quoted => break,
                    _ => {}
                }
            }
            let to = (lead + 1..words.len())
                .find(|&i| kw(i, "TO"))
                .and_then(end_of);
            match (eq, to) {
                (Some(e), Some(t)) => e.min(t),
                (Some(e), None) => e,
                (None, Some(t)) => t,
                (None, None) => return None,
            }
        };
        let raw = sql.get(value_at..)?.trim().trim_end_matches(';').trim_end();
        let value = match raw.strip_prefix('\'').and_then(|r| r.strip_suffix('\'')) {
            Some(inner) if !inner.replace("''", "").contains('\'') => inner.replace("''", "'"),
            _ => raw.to_string(),
        };
        Some((name, value))
    }
}

/// Startup parameters that are not settings: the journal records identity
/// separately (`user`, `database`) and never records credentials.
fn journal_startup_param_excluded(key: &str) -> bool {
    matches!(
        key,
        "user" | "database" | "password" | "replication" | "tenant_id"
    ) || key.starts_with("helios.")
}

/// The session settings ([`crate::transaction_journal::SourceIdentity::session_settings`])
/// in effect for a journaled transaction: the client's startup parameters
/// (identity and proxy-private `helios.*` keys excluded), overridden by its
/// tracked session-level `SET`s when tracking is valid. Names are folded to
/// lower case, as PostgreSQL folds GUC names.
pub(super) fn journal_session_settings(
    vars: &HashMap<String, String>,
    snapshot: &super::session::SessionGucSnapshot,
) -> std::collections::BTreeMap<String, String> {
    let mut settings: std::collections::BTreeMap<String, String> = vars
        .iter()
        .filter(|(k, _)| !journal_startup_param_excluded(k))
        .map(|(k, v)| (k.to_ascii_lowercase(), v.clone()))
        .collect();
    if snapshot.valid {
        for sql in snapshot.gucs.iter() {
            if let Some((name, value)) = ProxyServer::journal_guc_setting(sql) {
                settings.insert(name, value);
            }
        }
    }
    settings
}

#[cfg(test)]
mod session_settings_tests {
    use super::*;

    #[test]
    fn guc_setting_parses_set_forms() {
        let cases = [
            (
                "SET search_path TO app, public",
                ("search_path", "app, public"),
            ),
            ("set statement_timeout = '5s';", ("statement_timeout", "5s")),
            ("SET SESSION work_mem TO '64MB'", ("work_mem", "64MB")),
            ("SET TIME ZONE 'UTC'", ("timezone", "UTC")),
            (
                "SET SESSION TIME ZONE 'Europe/Paris'",
                ("timezone", "Europe/Paris"),
            ),
            ("SET ROLE reporting", ("role", "reporting")),
            ("SET SCHEMA 'app'", ("search_path", "app")),
            ("SET NAMES 'UTF8'", ("client_encoding", "UTF8")),
            ("SET app.tenant = 'it''s'", ("app.tenant", "it's")),
            (
                "/* c */ SET DateStyle TO ISO, MDY",
                ("datestyle", "ISO, MDY"),
            ),
            (
                "SET SESSION AUTHORIZATION alice",
                ("session_authorization", "alice"),
            ),
        ];
        for (sql, (name, value)) in cases {
            assert_eq!(
                ProxyServer::journal_guc_setting(sql),
                Some((name.to_string(), value.to_string())),
                "{sql}"
            );
        }
        assert_eq!(ProxyServer::journal_guc_setting("SELECT 1"), None);
        assert_eq!(ProxyServer::journal_guc_setting("RESET search_path"), None);
    }

    #[test]
    fn session_settings_merge_startup_params_and_tracked_sets() {
        let vars: HashMap<String, String> = [
            ("user", "u"),
            ("database", "d"),
            ("password", "secret"),
            ("helios.resume_token", "tok"),
            ("application_name", "app"),
            ("TimeZone", "UTC"),
        ]
        .into_iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect();
        let mut snapshot = super::super::session::SessionGucSnapshot {
            gucs: Arc::from(
                &[
                    "SET TimeZone TO 'Asia/Tokyo'".to_string(),
                    "SET search_path = app".to_string(),
                ][..],
            ),
            ..Default::default()
        };
        let settings = journal_session_settings(&vars, &snapshot);
        let expected: std::collections::BTreeMap<String, String> = [
            ("application_name", "app"),
            ("search_path", "app"),
            ("timezone", "Asia/Tokyo"),
        ]
        .into_iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect();
        assert_eq!(settings, expected);

        // Untracked (invalid) SET state: only the startup parameters.
        snapshot.valid = false;
        let settings = journal_session_settings(&vars, &snapshot);
        assert_eq!(settings.get("timezone").map(String::as_str), Some("UTC"));
        assert!(!settings.contains_key("search_path"));
        assert!(!settings.contains_key("password"));
        assert!(!settings.keys().any(|k| k.starts_with("helios.")));
    }

    #[tokio::test]
    async fn journal_source_carries_session_settings_and_follows_sets() {
        let session = ClientSession::new_for_test();
        {
            let mut vars = session.variables.write().await;
            vars.insert("user".into(), "u".into());
            vars.insert("database".into(), "d".into());
            vars.insert("application_name".into(), "app".into());
        }
        {
            let source = ProxyServer::journal_source(&session).await;
            assert_eq!(source.user, "u");
            assert_eq!(
                source
                    .session_settings
                    .get("application_name")
                    .map(String::as_str),
                Some("app")
            );
            assert!(!source.session_settings.contains_key("search_path"));
        }
        // A tracked SET publishes a new snapshot and invalidates the identity.
        let tr = {
            let mut tr = super::super::tr::TrSession::new(TrMode::Session);
            tr.gucs.push("SET search_path TO app".to_string());
            tr.guc_epoch += 1;
            tr
        };
        let mut synced = (0, true);
        ProxyServer::sync_session_gucs(&tr, &session, &mut synced);
        let source = ProxyServer::journal_source(&session).await;
        assert_eq!(
            source
                .session_settings
                .get("search_path")
                .map(String::as_str),
            Some("app")
        );
    }
}
