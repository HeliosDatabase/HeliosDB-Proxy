//! Sharded query & Extended-protocol execution helpers for `ProxyServer` (`PX-W09` `S1`–`S4`).
//!
//! Every entry point is marked `#[cold]` and `#[inline(never)]` so LLVM keeps it
//! out of line from the unsharded relay hot path, preserving zero regression on
//! unsharded throughput and latency benchmarks.

use super::*;
use crate::sharding::extractor::{
    format_explain_shard_lines, parse_explain_shard, parse_pg_bind_payload,
    parse_pg_bind_result_formats, parse_pg_parse_payload, parse_set_helios_shard,
    substitute_pg_binds,
};
use crate::sharding::map::parse_hd001_redirect;
use crate::sharding::write_coord::{TwoPhaseJournalRecord, TwoPhaseRecordState};
use crate::sharding::{
    build_per_shard_inserts, execute_copy_split, execute_scatter_gather, parse_shard_error_fields,
    split_copy_rows_by_shard, BindValue, CopySplitTarget, RoutePlan, ScatterPlan,
    ShardBackendError, ShardRuntime, TwoPhaseFaultPoint,
};

/// Result of inspecting an Extended-protocol cycle under `[sharding]`.
pub(super) enum ShardedExtOutcome {
    /// Not a sharded-handled batch (passthrough to standard routing/execution).
    NotApplicable,
    /// Batch was answered directly (refusal, scatter-gather, fan-out write, or DDL).
    Handled((Option<String>, u64)),
    /// Route this batch to a specific shard backend address via standard `forward_extended_batch_once`.
    ForceTarget(String),
}

impl ProxyServer {
    #[inline]
    pub(super) fn has_pending_sharded_copy(session: &ClientSession) -> bool {
        session.pending_sharded_copy.lock().is_some()
    }

    async fn sharded_session_creds(
        session: &ClientSession,
        config: &ProxyConfig,
    ) -> (String, Option<String>, Option<String>, Option<String>) {
        let vars = session.variables.read().await;
        let user = vars
            .get("user")
            .cloned()
            .or_else(|| config.health.user.clone())
            .unwrap_or_else(|| "postgres".to_string());
        let db = vars
            .get("database")
            .cloned()
            .or_else(|| config.health.database.clone());
        let var_tenant = vars
            .get("helios.tenant")
            .or_else(|| vars.get("app.tenant_id"))
            .or_else(|| vars.get("tenant_id"))
            .cloned();
        drop(vars);
        let pass = session
            .backend_credential
            .read()
            .await
            .clone()
            .or_else(|| config.health.password.clone());
        let tenant = session
            .tenant
            .get()
            .map(|t| t.id().to_string())
            .or(var_tenant);
        (user, pass, db, tenant)
    }

    #[cold]
    #[inline(never)]
    pub(super) async fn handle_sharded_simple(
        client: &mut ClientStream,
        conns: &mut ConnMap,
        current_node: Option<&str>,
        facts: &StmtFacts<'_>,
        session: &Arc<ClientSession>,
        state: &Arc<ServerState>,
        config: &ProxyConfig,
    ) -> Result<Option<(Option<String>, u64)>> {
        let Some(sharding) = state.sharding.as_ref() else {
            return Ok(None);
        };
        let raw_sql = facts.sql;

        // 1. Handle `EXPLAIN SHARD <sql>` directly inside proxy.
        if crate::protocol::contains_ci(raw_sql, "shard") {
            if let Some(inner_sql) = parse_explain_shard(raw_sql) {
                let (_, _, _, tenant) = Self::sharded_session_creds(session, config).await;
                let override_val = session.shard_override.lock().clone();
                let snap = sharding.map.snapshot();
                let plan = sharding.plans.plan(
                    inner_sql,
                    &[],
                    &snap,
                    override_val.as_deref(),
                    tenant.as_deref(),
                );
                let lines = format_explain_shard_lines(&plan, &snap);
                let wire = Self::encode_single_text_col_result(
                    "QUERY PLAN",
                    &lines,
                    "EXPLAIN",
                    session.last_rfq_status.load(Ordering::Relaxed),
                );
                client
                    .write_all(&wire)
                    .await
                    .map_err(|e| ProxyError::Network(format!("Client write error: {e}")))?;
                return Ok(Some((None, wire.len() as u64)));
            }

            // 2. Handle `SET helios.shard = ...` / `RESET helios.shard`.
            if let Some(res) = parse_set_helios_shard(raw_sql) {
                match res {
                    Ok(Some(val)) => {
                        let snap = sharding.map.snapshot();
                        if val != "all" && !snap.by_id.contains_key(&val) {
                            let sent = Self::write_statement_refusal(
                                client,
                                session,
                                "22023",
                                &format!("unknown shard id {val:?} in helios.shard"),
                            )
                            .await?;
                            return Ok(Some((None, sent)));
                        }
                        *session.shard_override.lock() = Some(val);
                        let wire = Self::encode_tag_and_rfq(
                            "SET",
                            session.last_rfq_status.load(Ordering::Relaxed),
                        );
                        client
                            .write_all(&wire)
                            .await
                            .map_err(|e| ProxyError::Network(format!("Client write error: {e}")))?;
                        return Ok(Some((None, wire.len() as u64)));
                    }
                    Ok(None) => {
                        *session.shard_override.lock() = None;
                        let wire = Self::encode_tag_and_rfq(
                            "RESET",
                            session.last_rfq_status.load(Ordering::Relaxed),
                        );
                        client
                            .write_all(&wire)
                            .await
                            .map_err(|e| ProxyError::Network(format!("Client write error: {e}")))?;
                        return Ok(Some((None, wire.len() as u64)));
                    }
                    Err(msg) => {
                        let sent =
                            Self::write_statement_refusal(client, session, "22023", &msg).await?;
                        return Ok(Some((None, sent)));
                    }
                }
            }
        }

        // Handle `RESET helios.shard` separately if it starts with RESET.
        {
            let trimmed = crate::protocol::skip_leading_comments(raw_sql).trim();
            let stmt = trimmed.trim_end_matches(|c: char| c == ';' || c.is_ascii_whitespace());
            if stmt.len() > 5
                && stmt[..5].eq_ignore_ascii_case("RESET")
                && stmt[5..].trim().eq_ignore_ascii_case("helios.shard")
            {
                *session.shard_override.lock() = None;
                let wire = Self::encode_tag_and_rfq(
                    "RESET",
                    session.last_rfq_status.load(Ordering::Relaxed),
                );
                client
                    .write_all(&wire)
                    .await
                    .map_err(|e| ProxyError::Network(format!("Client write error: {e}")))?;
                return Ok(Some((None, wire.len() as u64)));
            }
        }

        // 3. Explicit multi-shard transaction COMMIT / ROLLBACK coordination (`S3`).
        let in_tx = session.in_transaction.load(Ordering::Relaxed);
        if in_tx {
            if let Some(is_commit) = Self::classify_tx_end(raw_sql) {
                let participants = {
                    let guard = session.sharded_tx_participants.lock();
                    guard.clone()
                };
                if participants.len() > 1 {
                    let wire = Self::finish_multi_shard_tx(
                        is_commit,
                        &participants,
                        sharding,
                        conns,
                        session,
                        state,
                    )
                    .await?;
                    session.sharded_tx_participants.lock().clear();
                    client
                        .write_all(&wire)
                        .await
                        .map_err(|e| ProxyError::Network(format!("Client write error: {e}")))?;
                    return Ok(Some((None, wire.len() as u64)));
                } else {
                    session.sharded_tx_participants.lock().clear();
                    return Ok(None);
                }
            }
        }

        let (user, pass, db, tenant) = Self::sharded_session_creds(session, config).await;
        let override_val = session.shard_override.lock().clone();
        let mut snap = sharding.map.snapshot();
        let mut plan = sharding.plans.plan(
            raw_sql,
            &[],
            &snap,
            override_val.as_deref(),
            tenant.as_deref(),
        );
        sharding
            .metrics
            .requests_total
            .fetch_add(1, Ordering::Relaxed);
        sharding.advisor.record(&plan, tenant.as_deref());

        match plan {
            RoutePlan::Passthrough => Ok(None),
            RoutePlan::Refuse {
                sqlstate, message, ..
            } => {
                let sent =
                    Self::write_statement_refusal(client, session, sqlstate, &message).await?;
                Ok(Some((None, sent)))
            }
            RoutePlan::SingleShard { .. } => {
                // Retry loop handles S4 slot-range handover holds + HD001/HD002 auto-retry once.
                for attempt in 0..2u8 {
                    let (shard_id, target_addr, slot, is_write, set_broadcaster_guc) = match &plan {
                        RoutePlan::SingleShard {
                            shard_id,
                            target_addr,
                            slot,
                            is_write,
                            set_broadcaster_guc,
                            ..
                        } => (
                            shard_id.clone(),
                            target_addr.clone(),
                            *slot,
                            *is_write,
                            *set_broadcaster_guc,
                        ),
                        RoutePlan::Refuse {
                            sqlstate, message, ..
                        } => {
                            let sent =
                                Self::write_statement_refusal(client, session, sqlstate, message)
                                    .await?;
                            return Ok(Some((None, sent)));
                        }
                        _ => break,
                    };

                    // S4: hold ONLY if target (shard_id, slot) is inside an active ShardRange hold.
                    match Self::switchover_gate_for_slot(
                        is_write || state.switchover.hold_reads,
                        Some(&shard_id),
                        slot,
                        session,
                        state,
                        config,
                    )
                    .await
                    {
                        Err(resp) => {
                            let sent =
                                Self::answer_gate_refusal(client, session, resp, true).await?;
                            return Ok(Some((None, sent)));
                        }
                        Ok(true) => {
                            snap = sharding.map.snapshot();
                            plan = sharding.plans.plan(
                                raw_sql,
                                &[],
                                &snap,
                                override_val.as_deref(),
                                tenant.as_deref(),
                            );
                            continue;
                        }
                        Ok(false) => {}
                    }

                    // Also briefly pause if database-driven handover_ranges covers this slot.
                    if let Some(s) = slot {
                        if snap.slot_in_handover(s).is_some() && attempt == 0 {
                            tokio::time::sleep(Duration::from_millis(25)).await;
                            snap = sharding.map.snapshot();
                            plan = sharding.plans.plan(
                                raw_sql,
                                &[],
                                &snap,
                                override_val.as_deref(),
                                tenant.as_deref(),
                            );
                            continue;
                        }
                    }

                    if in_tx {
                        Self::join_sharded_tx(
                            &target_addr,
                            is_write,
                            current_node,
                            sharding,
                            conns,
                            session,
                            state,
                            config,
                        )
                        .await?;
                    }

                    match Self::exec_single_shard_simple(
                        client,
                        conns,
                        &target_addr,
                        raw_sql,
                        set_broadcaster_guc && sharding.config.reference_broadcast_guc,
                        in_tx,
                        attempt == 0,
                        &shard_id,
                        sharding,
                        session,
                        state,
                        config,
                    )
                    .await?
                    {
                        SingleShardExec::Done { bytes_sent } => {
                            return Ok(Some((Some(target_addr), bytes_sent)));
                        }
                        SingleShardExec::RetryWithRedirect(explicit_target) => {
                            snap = sharding.map.snapshot();
                            plan = sharding.plans.plan(
                                raw_sql,
                                &[],
                                &snap,
                                override_val.as_deref(),
                                tenant.as_deref(),
                            );
                            if let Some(addr) = explicit_target {
                                if let RoutePlan::SingleShard {
                                    target_addr: ref mut cur,
                                    ..
                                } = plan
                                {
                                    *cur = addr;
                                }
                            }
                            continue;
                        }
                    }
                }
                // Re-routed to non-SingleShard after handover completion: recurse cleanly.
                let sent = Self::write_statement_refusal(
                    client,
                    session,
                    "HD001",
                    "shard routing exhausted retries during range handover",
                )
                .await?;
                Ok(Some((None, sent)))
            }
            RoutePlan::ScatterRead {
                ref shard_indices, ..
            } => {
                sharding
                    .metrics
                    .fanout_queries_total
                    .fetch_add(1, Ordering::Relaxed);
                let scatter_plan = ScatterPlan::compile(raw_sql);
                let cfgs = sharding.shard_backend_configs(
                    shard_indices,
                    &user,
                    pass.as_deref(),
                    db.as_deref(),
                    crate::backend::TlsMode::Disable,
                    crate::backend::tls::default_client_config(),
                );
                let targets: Vec<(String, crate::backend::BackendConfig)> = shard_indices
                    .iter()
                    .filter_map(|idx| cfgs.get(idx).cloned())
                    .collect();
                let rfq = session.last_rfq_status.load(Ordering::Relaxed);
                match execute_scatter_gather(
                    &scatter_plan,
                    targets,
                    sharding.config.max_scatter_wait_ms,
                    sharding.config.partial_results,
                    sharding.config.max_merge_memory_bytes,
                )
                .await
                {
                    Ok(merged) => {
                        let wire = merged.encode_pg_wire(&[], true, rfq);
                        client
                            .write_all(&wire)
                            .await
                            .map_err(|e| ProxyError::Network(format!("Client write error: {e}")))?;
                        Ok(Some((None, wire.len() as u64)))
                    }
                    Err((code, msg)) => {
                        let sent =
                            Self::write_statement_refusal(client, session, code, &msg).await?;
                        Ok(Some((None, sent)))
                    }
                }
            }
            RoutePlan::MultiRowInsertSplit {
                insert_prefix,
                per_shard_rows,
                ..
            } => {
                sharding
                    .metrics
                    .fanout_queries_total
                    .fetch_add(1, Ordering::Relaxed);
                let built = build_per_shard_inserts(&insert_prefix, &per_shard_rows);
                let indices: Vec<usize> = built.iter().map(|(i, _, _)| *i).collect();
                let cfgs = sharding.shard_backend_configs(
                    &indices,
                    &user,
                    pass.as_deref(),
                    db.as_deref(),
                    crate::backend::TlsMode::Disable,
                    crate::backend::tls::default_client_config(),
                );
                let mut participants = Vec::with_capacity(built.len());
                for (idx, sql_stmt, _) in built {
                    if let Some((sid, bcfg)) = cfgs.get(&idx) {
                        participants.push((sid.clone(), bcfg.clone(), vec![sql_stmt]));
                    }
                }
                match sharding
                    .two_phase
                    .execute_2pc(
                        participants,
                        sharding.config.two_phase_commit,
                        TwoPhaseFaultPoint::None,
                    )
                    .await
                {
                    Ok(rows) => {
                        let wire = Self::encode_tag_and_rfq(
                            &format!("INSERT 0 {rows}"),
                            session.last_rfq_status.load(Ordering::Relaxed),
                        );
                        client
                            .write_all(&wire)
                            .await
                            .map_err(|e| ProxyError::Network(format!("Client write error: {e}")))?;
                        Ok(Some((None, wire.len() as u64)))
                    }
                    Err((code, msg)) => {
                        let sent = Self::write_statement_refusal(
                            client,
                            session,
                            code.unwrap_or("0A000"),
                            &msg,
                        )
                        .await?;
                        Ok(Some((None, sent)))
                    }
                }
            }
            RoutePlan::BroadcastWrite {
                shard_indices,
                set_broadcaster_guc,
                ..
            } => {
                sharding
                    .metrics
                    .fanout_queries_total
                    .fetch_add(1, Ordering::Relaxed);
                Self::exec_fanout_writes(
                    client,
                    &shard_indices,
                    raw_sql,
                    set_broadcaster_guc && sharding.config.reference_broadcast_guc,
                    true,
                    &user,
                    pass.as_deref(),
                    db.as_deref(),
                    sharding,
                    session,
                )
                .await
            }
            RoutePlan::DdlFanOut { shard_indices, .. } => {
                sharding
                    .metrics
                    .fanout_queries_total
                    .fetch_add(1, Ordering::Relaxed);
                Self::exec_fanout_writes(
                    client,
                    &shard_indices,
                    raw_sql,
                    false,
                    false,
                    &user,
                    pass.as_deref(),
                    db.as_deref(),
                    sharding,
                    session,
                )
                .await
            }
            RoutePlan::CopySplit {
                table,
                columns,
                delimiter,
                has_header,
                ..
            } => {
                let ncols = if columns.is_empty() {
                    snap.table(&table)
                        .map(|t| t.key_columns.len().max(1))
                        .unwrap_or(1)
                } else {
                    columns.len().max(1)
                };
                *session.pending_sharded_copy.lock() =
                    Some(crate::server::session::PendingShardedCopy {
                        table,
                        columns,
                        delimiter,
                        has_header,
                        buf: Vec::new(),
                    });
                session.copy_in_progress.store(true, Ordering::Relaxed);
                let mut payload = BytesMut::with_capacity(3 + ncols * 2);
                payload.put_u8(0); // overall text format
                payload.put_u16(ncols as u16);
                for _ in 0..ncols {
                    payload.put_i16(0);
                }
                let mut frame = Vec::with_capacity(payload.len() + 5);
                frame.push(b'G');
                frame.extend_from_slice(&((payload.len() + 4) as u32).to_be_bytes());
                frame.extend_from_slice(&payload);
                client
                    .write_all(&frame)
                    .await
                    .map_err(|e| ProxyError::Network(format!("Client write error: {e}")))?;
                Ok(Some((None, frame.len() as u64)))
            }
        }
    }

    #[cold]
    #[inline(never)]
    #[allow(clippy::too_many_arguments)]
    pub(super) async fn handle_sharded_copy_msg(
        client: &mut ClientStream,
        msg: &Message,
        session: &Arc<ClientSession>,
        state: &Arc<ServerState>,
        config: &ProxyConfig,
    ) -> Result<()> {
        match msg.msg_type {
            MessageType::CopyData => {
                if let Some(pending) = session.pending_sharded_copy.lock().as_mut() {
                    pending.buf.extend_from_slice(&msg.payload);
                }
                Ok(())
            }
            MessageType::CopyFail => {
                *session.pending_sharded_copy.lock() = None;
                session.copy_in_progress.store(false, Ordering::Relaxed);
                let err_msg = std::str::from_utf8(&msg.payload)
                    .unwrap_or("COPY failed by client")
                    .trim_end_matches('\0');
                let sent = Self::write_statement_refusal(client, session, "57014", err_msg).await?;
                state.metrics.bytes_sent.fetch_add(sent, Ordering::Relaxed);
                Ok(())
            }
            MessageType::CopyDone => {
                let pending = session.pending_sharded_copy.lock().take();
                session.copy_in_progress.store(false, Ordering::Relaxed);
                let Some(pending) = pending else {
                    return Ok(());
                };
                let Some(sharding) = state.sharding.as_ref() else {
                    return Ok(());
                };
                let snap = sharding.map.snapshot();
                let (user, pass, db, tenant) = Self::sharded_session_creds(session, config).await;
                let Some(policy) = snap.table(&pending.table).cloned() else {
                    let sent = Self::write_statement_refusal(
                        client,
                        session,
                        "0A000",
                        &format!(
                            "COPY split failed: table {:?} is not in shard map",
                            pending.table
                        ),
                    )
                    .await?;
                    state.metrics.bytes_sent.fetch_add(sent, Ordering::Relaxed);
                    return Ok(());
                };
                let mut key_col_indices = Vec::with_capacity(policy.key_columns.len());
                for (i, kc) in policy.key_columns.iter().enumerate() {
                    let idx = if pending.columns.is_empty() {
                        i
                    } else {
                        pending
                            .columns
                            .iter()
                            .position(|c| c.eq_ignore_ascii_case(&kc.name))
                            .unwrap_or(i)
                    };
                    key_col_indices.push(idx);
                }
                let data_slice: &[u8] = if pending.has_header {
                    match pending.buf.iter().position(|&b| b == b'\n') {
                        Some(pos) => &pending.buf[pos + 1..],
                        None => &[],
                    }
                } else {
                    &pending.buf
                };
                let by_shard = match split_copy_rows_by_shard(
                    data_slice,
                    &CopySplitTarget {
                        delimiter: pending.delimiter,
                        key_col_indices: &key_col_indices,
                        key_columns: &policy.key_columns,
                        table_name: &pending.table,
                        function: policy.function,
                        snap: &snap,
                        session_tenant: tenant.as_deref(),
                    },
                ) {
                    Ok(m) => m,
                    Err((code, err)) => {
                        let sent =
                            Self::write_statement_refusal(client, session, code, &err).await?;
                        state.metrics.bytes_sent.fetch_add(sent, Ordering::Relaxed);
                        return Ok(());
                    }
                };
                let indices: Vec<usize> = by_shard.keys().copied().collect();
                let cfgs = sharding.shard_backend_configs(
                    &indices,
                    &user,
                    pass.as_deref(),
                    db.as_deref(),
                    crate::backend::TlsMode::Disable,
                    crate::backend::tls::default_client_config(),
                );
                let res = execute_copy_split(
                    &pending.table,
                    &pending.columns,
                    pending.delimiter,
                    by_shard,
                    &cfgs,
                    sharding.config.two_phase_commit,
                    &sharding.two_phase,
                )
                .await;
                match res {
                    Ok(rows) => {
                        let wire = Self::encode_tag_and_rfq(
                            &format!("COPY {rows}"),
                            session.last_rfq_status.load(Ordering::Relaxed),
                        );
                        client
                            .write_all(&wire)
                            .await
                            .map_err(|e| ProxyError::Network(format!("Client write error: {e}")))?;
                        state
                            .metrics
                            .bytes_sent
                            .fetch_add(wire.len() as u64, Ordering::Relaxed);
                    }
                    Err((code, err)) => {
                        let sent = Self::write_statement_refusal(
                            client,
                            session,
                            code.unwrap_or("0A000"),
                            &err,
                        )
                        .await?;
                        state.metrics.bytes_sent.fetch_add(sent, Ordering::Relaxed);
                    }
                }
                Ok(())
            }
            _ => Ok(()),
        }
    }

    #[cold]
    #[inline(never)]
    pub(super) async fn handle_sharded_extended(
        client: &mut ClientStream,
        ext: &ExtBatch<'_>,
        registry: &HashMap<String, bytes::Bytes>,
        session: &Arc<ClientSession>,
        state: &Arc<ServerState>,
        config: &ProxyConfig,
    ) -> Result<ShardedExtOutcome> {
        let Some(sharding) = state.sharding.as_ref() else {
            return Ok(ShardedExtOutcome::NotApplicable);
        };
        let frames = Self::walk_batch_frames(ext.batch);
        let mut parsed_sql: Option<String> = None;
        let mut parsed_oids: Vec<u32> = Vec::new();
        let mut binds: Vec<BindValue> = Vec::new();
        let mut result_formats: Vec<i16> = Vec::new();
        let mut bound_stmt_name: Option<String> = None;

        for (tag, body) in &frames {
            match *tag {
                b'P' => {
                    if let Some((_name, sql, oids)) = parse_pg_parse_payload(body) {
                        if parsed_sql.is_none() {
                            parsed_sql = Some(sql.to_string());
                            parsed_oids = oids;
                        }
                    }
                }
                b'B' => {
                    let sname = parse_pg_bind_payload(body, &[]).map(|(_, s, _)| s);
                    if let Some(ref st) = sname {
                        bound_stmt_name = Some(st.clone());
                        if parsed_sql.is_none() {
                            if st.is_empty() {
                                if let Some((pb, _)) =
                                    ext.unnamed.or(ext.reparked).or(ext.prior_unnamed)
                                {
                                    if let Some(body_slice) = pb.get(5..) {
                                        if let Some((_, sql, oids)) =
                                            parse_pg_parse_payload(body_slice)
                                        {
                                            parsed_sql = Some(sql.to_string());
                                            parsed_oids = oids;
                                        }
                                    }
                                }
                            } else if let Some(pb) = registry.get(st) {
                                if let Some(body_slice) = pb.get(5..) {
                                    if let Some((_, sql, oids)) = parse_pg_parse_payload(body_slice)
                                    {
                                        parsed_sql = Some(sql.to_string());
                                        parsed_oids = oids;
                                    }
                                }
                            }
                        }
                    }
                    if let Some((_, _, vals)) = parse_pg_bind_payload(body, &parsed_oids) {
                        if binds.is_empty() {
                            binds = vals;
                        }
                    }
                    let rfs = parse_pg_bind_result_formats(body);
                    if !rfs.is_empty() {
                        result_formats = rfs;
                    }
                }
                _ => {}
            }
        }
        if parsed_sql.is_none() {
            if let Some(sql) = ext.route_sql {
                parsed_sql = Some(sql.to_string());
            } else if let Some(ref st) = bound_stmt_name {
                if let Some(pb) = registry.get(st) {
                    if let Some(s) = Self::parse_msg_sql(pb) {
                        parsed_sql = Some(s.to_string());
                    }
                }
            }
        }
        let Some(sql) = parsed_sql else {
            return Ok(ShardedExtOutcome::NotApplicable);
        };

        let (user, pass, db, tenant) = Self::sharded_session_creds(session, config).await;
        let override_val = session.shard_override.lock().clone();
        let mut snap = sharding.map.snapshot();
        let mut plan = sharding.plans.plan(
            &sql,
            &binds,
            &snap,
            override_val.as_deref(),
            tenant.as_deref(),
        );
        sharding
            .metrics
            .requests_total
            .fetch_add(1, Ordering::Relaxed);
        sharding.advisor.record(&plan, tenant.as_deref());

        match plan {
            RoutePlan::Passthrough => Ok(ShardedExtOutcome::NotApplicable),
            RoutePlan::Refuse {
                sqlstate, message, ..
            } => {
                let mut wire = Self::create_error_response(sqlstate, &message);
                if ext.wait_ready {
                    wire.extend_from_slice(&Self::create_ready_for_query(
                        session.last_rfq_status.load(Ordering::Relaxed),
                    ));
                }
                client
                    .write_all(&wire)
                    .await
                    .map_err(|e| ProxyError::Network(format!("Client write error: {e}")))?;
                Ok(ShardedExtOutcome::Handled((None, wire.len() as u64)))
            }
            RoutePlan::SingleShard {
                shard_id,
                target_addr,
                slot,
                is_write,
                ..
            } => {
                match Self::switchover_gate_for_slot(
                    is_write || state.switchover.hold_reads,
                    Some(&shard_id),
                    slot,
                    session,
                    state,
                    config,
                )
                .await
                {
                    Err(mut resp) => {
                        if ext.wait_ready {
                            resp.extend_from_slice(&Self::create_ready_for_query(
                                session.last_rfq_status.load(Ordering::Relaxed),
                            ));
                        }
                        client
                            .write_all(&resp)
                            .await
                            .map_err(|e| ProxyError::Network(format!("Client write error: {e}")))?;
                        return Ok(ShardedExtOutcome::Handled((None, resp.len() as u64)));
                    }
                    Ok(true) => {
                        snap = sharding.map.snapshot();
                        plan = sharding.plans.plan(
                            &sql,
                            &binds,
                            &snap,
                            override_val.as_deref(),
                            tenant.as_deref(),
                        );
                        if let RoutePlan::SingleShard {
                            target_addr: new_a, ..
                        } = plan
                        {
                            return Ok(ShardedExtOutcome::ForceTarget(new_a));
                        }
                    }
                    Ok(false) => {}
                }
                Ok(ShardedExtOutcome::ForceTarget(target_addr))
            }
            RoutePlan::ScatterRead {
                ref shard_indices, ..
            } if ext.wait_ready => {
                sharding
                    .metrics
                    .fanout_queries_total
                    .fetch_add(1, Ordering::Relaxed);
                let inlined = substitute_pg_binds(&sql, &binds);
                let scatter_plan = ScatterPlan::compile(&inlined);
                let cfgs = sharding.shard_backend_configs(
                    shard_indices,
                    &user,
                    pass.as_deref(),
                    db.as_deref(),
                    crate::backend::TlsMode::Disable,
                    crate::backend::tls::default_client_config(),
                );
                let targets: Vec<(String, crate::backend::BackendConfig)> = shard_indices
                    .iter()
                    .filter_map(|idx| cfgs.get(idx).cloned())
                    .collect();
                let rfq = session.last_rfq_status.load(Ordering::Relaxed);
                match execute_scatter_gather(
                    &scatter_plan,
                    targets,
                    sharding.config.max_scatter_wait_ms,
                    sharding.config.partial_results,
                    sharding.config.max_merge_memory_bytes,
                )
                .await
                {
                    Ok(merged) => {
                        let mut reply = Vec::with_capacity(256 + merged.rows.len() * 64);
                        for (tag, body) in &frames {
                            match *tag {
                                b'P' => reply.extend_from_slice(
                                    &Message::new(MessageType::ParseComplete, BytesMut::new())
                                        .encode(),
                                ),
                                b'B' => reply.extend_from_slice(
                                    &Message::new(MessageType::BindComplete, BytesMut::new())
                                        .encode(),
                                ),
                                b'C' => reply.extend_from_slice(
                                    &Message::new(MessageType::CloseComplete, BytesMut::new())
                                        .encode(),
                                ),
                                b'D' => {
                                    let kind = body.first().copied().unwrap_or(b'P');
                                    if kind == b'S' {
                                        let mut pd =
                                            BytesMut::with_capacity(2 + parsed_oids.len() * 4);
                                        pd.put_u16(parsed_oids.len() as u16);
                                        for &oid in &parsed_oids {
                                            pd.put_u32(oid);
                                        }
                                        reply.extend_from_slice(
                                            &Message::new(MessageType::ParameterDescription, pd)
                                                .encode(),
                                        );
                                    }
                                    reply.extend_from_slice(
                                        &merged.encode_row_description(&result_formats),
                                    );
                                }
                                b'E' => {
                                    reply.extend_from_slice(
                                        &merged.encode_execute_frames(&result_formats),
                                    );
                                }
                                _ => {}
                            }
                        }
                        reply.extend_from_slice(&Self::create_ready_for_query(rfq));
                        client
                            .write_all(&reply)
                            .await
                            .map_err(|e| ProxyError::Network(format!("Client write error: {e}")))?;
                        Ok(ShardedExtOutcome::Handled((None, reply.len() as u64)))
                    }
                    Err((code, msg)) => {
                        let mut wire = Self::create_error_response(code, &msg);
                        wire.extend_from_slice(&Self::create_ready_for_query(rfq));
                        client
                            .write_all(&wire)
                            .await
                            .map_err(|e| ProxyError::Network(format!("Client write error: {e}")))?;
                        Ok(ShardedExtOutcome::Handled((None, wire.len() as u64)))
                    }
                }
            }
            RoutePlan::BroadcastWrite {
                ref shard_indices, ..
            }
            | RoutePlan::DdlFanOut {
                ref shard_indices, ..
            } if ext.wait_ready => {
                let set_guc = match &plan {
                    RoutePlan::BroadcastWrite {
                        set_broadcaster_guc,
                        ..
                    } => sharding.config.reference_broadcast_guc && *set_broadcaster_guc,
                    _ => false,
                };
                sharding
                    .metrics
                    .fanout_queries_total
                    .fetch_add(1, Ordering::Relaxed);
                let inlined = substitute_pg_binds(&sql, &binds);
                let cfgs = sharding.shard_backend_configs(
                    shard_indices,
                    &user,
                    pass.as_deref(),
                    db.as_deref(),
                    crate::backend::TlsMode::Disable,
                    crate::backend::tls::default_client_config(),
                );
                let mut participants = Vec::with_capacity(shard_indices.len());
                for idx in shard_indices {
                    if let Some((sid, bcfg)) = cfgs.get(idx) {
                        let stmts = if set_guc {
                            vec![
                                "SET LOCAL hdb.reference_broadcast = 'on'".to_string(),
                                inlined.clone(),
                            ]
                        } else {
                            vec![inlined.clone()]
                        };
                        participants.push((sid.clone(), bcfg.clone(), stmts));
                    }
                }
                let rfq = session.last_rfq_status.load(Ordering::Relaxed);
                match sharding
                    .two_phase
                    .execute_2pc(
                        participants,
                        sharding.config.two_phase_commit,
                        TwoPhaseFaultPoint::None,
                    )
                    .await
                {
                    Ok(rows) => {
                        if matches!(plan, RoutePlan::DdlFanOut { .. }) {
                            sharding.invalidate_caches();
                        }
                        let tag = Self::infer_write_command_tag(&inlined, rows);
                        let mut reply = Vec::with_capacity(64);
                        for (tag_byte, _) in &frames {
                            match *tag_byte {
                                b'P' => reply.extend_from_slice(
                                    &Message::new(MessageType::ParseComplete, BytesMut::new())
                                        .encode(),
                                ),
                                b'B' => reply.extend_from_slice(
                                    &Message::new(MessageType::BindComplete, BytesMut::new())
                                        .encode(),
                                ),
                                b'C' => reply.extend_from_slice(
                                    &Message::new(MessageType::CloseComplete, BytesMut::new())
                                        .encode(),
                                ),
                                b'D' => reply.extend_from_slice(
                                    &Message::new(MessageType::NoData, BytesMut::new()).encode(),
                                ),
                                b'E' => {
                                    let mut cc = BytesMut::from(tag.as_bytes());
                                    cc.put_u8(0);
                                    reply.extend_from_slice(
                                        &Message::new(MessageType::CommandComplete, cc).encode(),
                                    );
                                }
                                _ => {}
                            }
                        }
                        reply.extend_from_slice(&Self::create_ready_for_query(rfq));
                        client
                            .write_all(&reply)
                            .await
                            .map_err(|e| ProxyError::Network(format!("Client write error: {e}")))?;
                        Ok(ShardedExtOutcome::Handled((None, reply.len() as u64)))
                    }
                    Err((code, msg)) => {
                        let mut wire = Self::create_error_response(code.unwrap_or("0A000"), &msg);
                        wire.extend_from_slice(&Self::create_ready_for_query(rfq));
                        client
                            .write_all(&wire)
                            .await
                            .map_err(|e| ProxyError::Network(format!("Client write error: {e}")))?;
                        Ok(ShardedExtOutcome::Handled((None, wire.len() as u64)))
                    }
                }
            }
            RoutePlan::MultiRowInsertSplit { .. } if ext.wait_ready => {
                let inlined = substitute_pg_binds(&sql, &binds);
                if let RoutePlan::MultiRowInsertSplit {
                    insert_prefix,
                    per_shard_rows,
                    ..
                } = sharding.plans.plan(
                    &inlined,
                    &[],
                    &snap,
                    override_val.as_deref(),
                    tenant.as_deref(),
                ) {
                    sharding
                        .metrics
                        .fanout_queries_total
                        .fetch_add(1, Ordering::Relaxed);
                    let built = build_per_shard_inserts(&insert_prefix, &per_shard_rows);
                    let indices: Vec<usize> = built.iter().map(|(i, _, _)| *i).collect();
                    let cfgs = sharding.shard_backend_configs(
                        &indices,
                        &user,
                        pass.as_deref(),
                        db.as_deref(),
                        crate::backend::TlsMode::Disable,
                        crate::backend::tls::default_client_config(),
                    );
                    let mut participants = Vec::with_capacity(built.len());
                    for (idx, sql_stmt, _) in built {
                        if let Some((sid, bcfg)) = cfgs.get(&idx) {
                            participants.push((sid.clone(), bcfg.clone(), vec![sql_stmt]));
                        }
                    }
                    let rfq = session.last_rfq_status.load(Ordering::Relaxed);
                    match sharding
                        .two_phase
                        .execute_2pc(
                            participants,
                            sharding.config.two_phase_commit,
                            TwoPhaseFaultPoint::None,
                        )
                        .await
                    {
                        Ok(rows) => {
                            let tag = format!("INSERT 0 {rows}");
                            let mut reply = Vec::with_capacity(64);
                            for (tag_byte, _) in &frames {
                                match *tag_byte {
                                    b'P' => reply.extend_from_slice(
                                        &Message::new(MessageType::ParseComplete, BytesMut::new())
                                            .encode(),
                                    ),
                                    b'B' => reply.extend_from_slice(
                                        &Message::new(MessageType::BindComplete, BytesMut::new())
                                            .encode(),
                                    ),
                                    b'C' => reply.extend_from_slice(
                                        &Message::new(MessageType::CloseComplete, BytesMut::new())
                                            .encode(),
                                    ),
                                    b'D' => reply.extend_from_slice(
                                        &Message::new(MessageType::NoData, BytesMut::new())
                                            .encode(),
                                    ),
                                    b'E' => {
                                        let mut cc = BytesMut::from(tag.as_bytes());
                                        cc.put_u8(0);
                                        reply.extend_from_slice(
                                            &Message::new(MessageType::CommandComplete, cc)
                                                .encode(),
                                        );
                                    }
                                    _ => {}
                                }
                            }
                            reply.extend_from_slice(&Self::create_ready_for_query(rfq));
                            client.write_all(&reply).await.map_err(|e| {
                                ProxyError::Network(format!("Client write error: {e}"))
                            })?;
                            Ok(ShardedExtOutcome::Handled((None, reply.len() as u64)))
                        }
                        Err((code, msg)) => {
                            let mut wire =
                                Self::create_error_response(code.unwrap_or("0A000"), &msg);
                            wire.extend_from_slice(&Self::create_ready_for_query(rfq));
                            client.write_all(&wire).await.map_err(|e| {
                                ProxyError::Network(format!("Client write error: {e}"))
                            })?;
                            Ok(ShardedExtOutcome::Handled((None, wire.len() as u64)))
                        }
                    }
                } else {
                    Ok(ShardedExtOutcome::NotApplicable)
                }
            }
            _ => Ok(ShardedExtOutcome::NotApplicable),
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn join_sharded_tx(
        target_addr: &str,
        is_write: bool,
        current_node: Option<&str>,
        sharding: &Arc<ShardRuntime>,
        conns: &mut ConnMap,
        session: &Arc<ClientSession>,
        state: &Arc<ServerState>,
        config: &ProxyConfig,
    ) -> Result<()> {
        let need_begin;
        {
            let mut guard = session.sharded_tx_participants.lock();
            if guard.is_empty() {
                if let Some(prev) = current_node {
                    if prev != target_addr {
                        guard.push((prev.to_string(), false));
                    }
                }
            }
            if let Some(entry) = guard.iter_mut().find(|(a, _)| a == target_addr) {
                entry.1 |= is_write;
                return Ok(());
            }
            let write_count = guard.iter().filter(|(_, w)| *w).count();
            if is_write && write_count >= 1 && !sharding.config.two_phase_commit {
                return Err(ProxyError::Protocol(
                    "cross-shard write transaction refused because [sharding] two_phase_commit = false"
                        .to_string(),
                ));
            }
            need_begin = !guard.is_empty() || current_node.is_some_and(|p| p != target_addr);
            guard.push((target_addr.to_string(), is_write));
        }
        if need_begin {
            Self::ensure_conn(conns, target_addr, session, config, state).await?;
            if let Some(bc) = conns.get_mut(target_addr) {
                let raw = crate::protocol::QueryMessage {
                    query: "BEGIN".to_string(),
                }
                .encode()
                .encode();
                bc.stream
                    .write_all(&raw)
                    .await
                    .map_err(|e| ProxyError::Network(format!("sharded BEGIN error: {e}")))?;
                let _ = Self::read_complete_simple_response(
                    &mut bc.stream,
                    &mut bc.response_buf,
                    state.limits.max_backend_frame_bytes,
                    Some(state.limits.backend_read_timeout),
                )
                .await?;
            }
        }
        Ok(())
    }

    async fn finish_multi_shard_tx(
        is_commit: bool,
        participants: &[(String, bool)],
        sharding: &Arc<ShardRuntime>,
        conns: &mut ConnMap,
        session: &Arc<ClientSession>,
        state: &Arc<ServerState>,
    ) -> Result<Vec<u8>> {
        let max_b = state.limits.max_backend_frame_bytes;
        let read_to = state.limits.backend_read_timeout;
        if !is_commit {
            for (addr, _) in participants {
                if let Some(bc) = conns.get_mut(addr) {
                    let frame = crate::protocol::QueryMessage {
                        query: "ROLLBACK".to_string(),
                    }
                    .encode()
                    .encode();
                    let _ = bc.stream.write_all(&frame).await;
                    let _ = Self::read_complete_simple_response(
                        &mut bc.stream,
                        &mut bc.response_buf,
                        max_b,
                        Some(read_to),
                    )
                    .await;
                }
            }
            Self::note_ready_for_query(session, b'I', false);
            return Ok(Self::encode_tag_and_rfq("ROLLBACK", b'I'));
        }

        let write_count = participants.iter().filter(|(_, w)| *w).count();
        if write_count <= 1 || !sharding.config.two_phase_commit {
            for (addr, _) in participants {
                if let Some(bc) = conns.get_mut(addr) {
                    let frame = crate::protocol::QueryMessage {
                        query: "COMMIT".to_string(),
                    }
                    .encode()
                    .encode();
                    bc.stream
                        .write_all(&frame)
                        .await
                        .map_err(|e| ProxyError::Network(format!("sharded COMMIT error: {e}")))?;
                    let _ = Self::read_complete_simple_response(
                        &mut bc.stream,
                        &mut bc.response_buf,
                        max_b,
                        Some(read_to),
                    )
                    .await?;
                }
            }
            Self::note_ready_for_query(session, b'I', false);
            return Ok(Self::encode_tag_and_rfq("COMMIT", b'I'));
        }

        // Full 2PC across open write connections (`PREPARE TRANSACTION` -> `fsync` -> `COMMIT PREPARED`).
        let tx_id = sharding.two_phase.next_tx_id();
        let snap = sharding.map.snapshot();
        let mut gids = Vec::new();
        for (i, (addr, wrote)) in participants.iter().enumerate() {
            if *wrote {
                let sid = snap
                    .addr_to_shard
                    .get(addr)
                    .and_then(|&idx| snap.shards.get(idx))
                    .map(|s| s.id.clone())
                    .unwrap_or_else(|| addr.clone());
                gids.push((sid, format!("{tx_id}_{i}")));
            }
        }
        let _ = sharding.two_phase.append_fsync(&TwoPhaseJournalRecord {
            tx_id: tx_id.clone(),
            state: TwoPhaseRecordState::Preparing,
            participants: gids.clone(),
        });

        let mut prepared_addrs: Vec<(String, String)> = Vec::new();
        let mut prepare_failed: Option<String> = None;
        let mut gid_idx = 0usize;
        for (addr, wrote) in participants {
            if !*wrote {
                if let Some(bc) = conns.get_mut(addr) {
                    let frame = crate::protocol::QueryMessage {
                        query: "COMMIT".to_string(),
                    }
                    .encode()
                    .encode();
                    let _ = bc.stream.write_all(&frame).await;
                    let _ = Self::read_complete_simple_response(
                        &mut bc.stream,
                        &mut bc.response_buf,
                        max_b,
                        Some(read_to),
                    )
                    .await;
                }
                continue;
            }
            let gid = gids[gid_idx].1.clone();
            gid_idx += 1;
            let Some(bc) = conns.get_mut(addr) else {
                prepare_failed = Some(format!("lost backend connection to {addr} before PREPARE"));
                break;
            };
            let prep_sql = format!("PREPARE TRANSACTION '{}'", gid.replace('\'', "''"));
            let frame = crate::protocol::QueryMessage { query: prep_sql }
                .encode()
                .encode();
            if let Err(e) = bc.stream.write_all(&frame).await {
                prepare_failed = Some(format!("PREPARE write error on {addr}: {e}"));
                break;
            }
            match Self::read_complete_simple_response(
                &mut bc.stream,
                &mut bc.response_buf,
                max_b,
                Some(read_to),
            )
            .await
            {
                Ok(resp) if !resp.had_error => prepared_addrs.push((addr.clone(), gid)),
                Ok(_) => {
                    prepare_failed = Some(format!("2PC PREPARE rejected on {addr}"));
                    break;
                }
                Err(e) => {
                    prepare_failed = Some(format!("2PC PREPARE error on {addr}: {e}"));
                    break;
                }
            }
        }

        if let Some(err) = prepare_failed {
            for (addr, gid) in prepared_addrs {
                if let Some(bc) = conns.get_mut(&addr) {
                    let frame = crate::protocol::QueryMessage {
                        query: format!("ROLLBACK PREPARED '{}'", gid.replace('\'', "''")),
                    }
                    .encode()
                    .encode();
                    let _ = bc.stream.write_all(&frame).await;
                    let _ = Self::read_complete_simple_response(
                        &mut bc.stream,
                        &mut bc.response_buf,
                        max_b,
                        Some(read_to),
                    )
                    .await;
                }
            }
            let _ = sharding.two_phase.append_fsync(&TwoPhaseJournalRecord {
                tx_id,
                state: TwoPhaseRecordState::RolledBack,
                participants: gids,
            });
            Self::note_ready_for_query(session, b'I', true);
            let mut resp = Self::create_error_response("40001", &err);
            resp.extend_from_slice(&Self::create_ready_for_query(b'I'));
            return Ok(resp);
        }

        let _ = sharding.two_phase.append_fsync(&TwoPhaseJournalRecord {
            tx_id: tx_id.clone(),
            state: TwoPhaseRecordState::Committing,
            participants: gids.clone(),
        });

        for (addr, gid) in prepared_addrs {
            if let Some(bc) = conns.get_mut(&addr) {
                let frame = crate::protocol::QueryMessage {
                    query: format!("COMMIT PREPARED '{}'", gid.replace('\'', "''")),
                }
                .encode()
                .encode();
                bc.stream.write_all(&frame).await.map_err(|e| {
                    ProxyError::Network(format!("COMMIT PREPARED write error: {e}"))
                })?;
                let _ = Self::read_complete_simple_response(
                    &mut bc.stream,
                    &mut bc.response_buf,
                    max_b,
                    Some(read_to),
                )
                .await?;
            }
        }
        let _ = sharding.two_phase.append_fsync(&TwoPhaseJournalRecord {
            tx_id,
            state: TwoPhaseRecordState::Completed,
            participants: gids,
        });
        Self::note_ready_for_query(session, b'I', false);
        Ok(Self::encode_tag_and_rfq("COMMIT", b'I'))
    }

    #[allow(clippy::too_many_arguments)]
    async fn exec_single_shard_simple(
        client: &mut ClientStream,
        conns: &mut ConnMap,
        target_addr: &str,
        raw_sql: &str,
        set_broadcaster_guc: bool,
        in_tx: bool,
        can_retry_shard_err: bool,
        shard_id: &str,
        sharding: &Arc<ShardRuntime>,
        session: &Arc<ClientSession>,
        state: &Arc<ServerState>,
        config: &ProxyConfig,
    ) -> Result<SingleShardExec> {
        Self::ensure_conn(conns, target_addr, session, config, state).await?;
        let backend = conns.get_mut(target_addr).ok_or_else(|| {
            ProxyError::Connection(format!("missing connection for shard {target_addr}"))
        })?;
        let max_b = state.limits.max_backend_frame_bytes;
        let read_to = state.limits.backend_read_timeout;

        let mut began_for_guc = false;
        if set_broadcaster_guc {
            let prep = if in_tx {
                "SET LOCAL hdb.reference_broadcast = 'on'".to_string()
            } else {
                began_for_guc = true;
                "BEGIN; SET LOCAL hdb.reference_broadcast = 'on'".to_string()
            };
            let guc_frame = crate::protocol::QueryMessage { query: prep }
                .encode()
                .encode();
            backend
                .stream
                .write_all(&guc_frame)
                .await
                .map_err(|e| ProxyError::Network(format!("shard GUC write error: {e}")))?;
            let _ = Self::read_complete_simple_response(
                &mut backend.stream,
                &mut backend.response_buf,
                max_b,
                Some(read_to),
            )
            .await?;
        }

        let query_frame = crate::protocol::QueryMessage {
            query: raw_sql.to_string(),
        }
        .encode()
        .encode();
        backend
            .stream
            .write_all(&query_frame)
            .await
            .map_err(|e| ProxyError::Network(format!("shard query write error: {e}")))?;

        let resp = Self::read_complete_simple_response(
            &mut backend.stream,
            &mut backend.response_buf,
            max_b,
            Some(read_to),
        )
        .await?;

        if began_for_guc && !resp.yield_for_copy {
            let commit_sql = if resp.had_error { "ROLLBACK" } else { "COMMIT" };
            let fin_frame = crate::protocol::QueryMessage {
                query: commit_sql.to_string(),
            }
            .encode()
            .encode();
            backend
                .stream
                .write_all(&fin_frame)
                .await
                .map_err(|e| ProxyError::Network(format!("shard COMMIT write error: {e}")))?;
            let _ = Self::read_complete_simple_response(
                &mut backend.stream,
                &mut backend.response_buf,
                max_b,
                Some(read_to),
            )
            .await?;
        }

        // Observe ParameterStatus and check for HD001/HD002 shard routing errors.
        let mut redirect_owner: Option<String> = None;
        let mut should_retry = false;
        let mut has_hdb_param = false;
        let forward_hdb = config.pool.forward_hdb_params;

        let mut pos = 0usize;
        while pos + 5 <= resp.raw.len() {
            let len = u32::from_be_bytes([
                resp.raw[pos + 1],
                resp.raw[pos + 2],
                resp.raw[pos + 3],
                resp.raw[pos + 4],
            ]) as usize;
            let total = len + 1;
            let frame = &resp.raw[pos..pos + total];
            match frame[0] {
                b'S' => {
                    Self::note_parameter_status(state, target_addr, frame);
                    if !forward_hdb && Self::is_hdb_parameter_status(frame) {
                        has_hdb_param = true;
                    }
                }
                b'E' => {
                    Self::note_shard_routing_error(&state.metrics.policy, frame);
                    if let Some(err) = parse_shard_error_fields(&frame[5..]) {
                        let (_ver, is_handover) = sharding.map.record_backend_error(&err);
                        match &err {
                            ShardBackendError::SlotRefused { slot, detail, .. } => {
                                sharding
                                    .metrics
                                    .hd001_retries_total
                                    .fetch_add(1, Ordering::Relaxed);
                                let (new_shard, owner) = parse_hd001_redirect(detail);
                                if let (Some(ns), Some(s)) = (new_shard.as_deref(), *slot) {
                                    let _ = sharding.map.move_slot_range(shard_id, ns, s, s);
                                }
                                redirect_owner = owner;
                                sharding.invalidate_caches();
                                if !in_tx && can_retry_shard_err && !resp.yield_for_copy {
                                    if is_handover {
                                        tokio::time::sleep(Duration::from_millis(25)).await;
                                    }
                                    should_retry = true;
                                }
                            }
                            ShardBackendError::PinMismatch { .. } => {
                                sharding
                                    .metrics
                                    .hd002_retries_total
                                    .fetch_add(1, Ordering::Relaxed);
                                sharding.invalidate_caches();
                                if !in_tx && can_retry_shard_err && !resp.yield_for_copy {
                                    should_retry = true;
                                }
                            }
                            ShardBackendError::ReferenceBroadcastRequired { .. } => {
                                sharding
                                    .metrics
                                    .hd003_broadcast_retries_total
                                    .fetch_add(1, Ordering::Relaxed);
                            }
                        }
                    }
                }
                _ => {}
            }
            pos += total;
        }

        if should_retry {
            return Ok(SingleShardExec::RetryWithRedirect(redirect_owner));
        }

        if resp.yield_for_copy {
            session.copy_in_progress.store(true, Ordering::Relaxed);
        } else if !began_for_guc {
            Self::note_ready_for_query(session, resp.ready_status, resp.had_error);
        } else {
            Self::note_ready_for_query(session, b'I', resp.had_error);
        }

        let filtered = Self::filter_hdb_parameter_frames(&resp.raw, !has_hdb_param);
        let to_client = filtered.as_ref();
        client
            .write_all(to_client)
            .await
            .map_err(|e| ProxyError::Network(format!("Client write error: {e}")))?;
        Ok(SingleShardExec::Done {
            bytes_sent: to_client.len() as u64,
        })
    }

    #[allow(clippy::too_many_arguments)]
    async fn exec_fanout_writes(
        client: &mut ClientStream,
        shard_indices: &[usize],
        raw_sql: &str,
        set_broadcaster_guc: bool,
        is_reference_broadcast: bool,
        user: &str,
        pass: Option<&str>,
        db: Option<&str>,
        sharding: &Arc<ShardRuntime>,
        session: &Arc<ClientSession>,
    ) -> Result<Option<(Option<String>, u64)>> {
        let cfgs = sharding.shard_backend_configs(
            shard_indices,
            user,
            pass,
            db,
            crate::backend::TlsMode::Disable,
            crate::backend::tls::default_client_config(),
        );
        let mut participants = Vec::with_capacity(shard_indices.len());
        for idx in shard_indices {
            if let Some((sid, bcfg)) = cfgs.get(idx) {
                let stmts = if set_broadcaster_guc {
                    vec![
                        "SET LOCAL hdb.reference_broadcast = 'on'".to_string(),
                        raw_sql.to_string(),
                    ]
                } else {
                    vec![raw_sql.to_string()]
                };
                participants.push((sid.clone(), bcfg.clone(), stmts));
            }
        }
        match sharding
            .two_phase
            .execute_2pc(
                participants,
                sharding.config.two_phase_commit,
                TwoPhaseFaultPoint::None,
            )
            .await
        {
            Ok(rows) => {
                if !is_reference_broadcast {
                    sharding.invalidate_caches();
                }
                let tag = Self::infer_write_command_tag(raw_sql, rows);
                let wire =
                    Self::encode_tag_and_rfq(&tag, session.last_rfq_status.load(Ordering::Relaxed));
                client
                    .write_all(&wire)
                    .await
                    .map_err(|e| ProxyError::Network(format!("Client write error: {e}")))?;
                Ok(Some((None, wire.len() as u64)))
            }
            Err((code, msg)) => {
                let sent =
                    Self::write_statement_refusal(client, session, code.unwrap_or("0A000"), &msg)
                        .await?;
                Ok(Some((None, sent)))
            }
        }
    }

    async fn read_complete_simple_response(
        backend: &mut crate::backend::Stream,
        buf: &mut BytesMut,
        max_frame_bytes: usize,
        read_timeout: Option<Duration>,
    ) -> Result<SimpleResponseBuf> {
        let mut out = Vec::new();
        let mut had_error = false;
        let mut yield_for_copy = false;
        let mut ready_status = b'I';

        loop {
            let mut consumed = 0usize;
            let mut done = false;
            loop {
                let rem = &buf[consumed..];
                let Some(len) = backend_frame_len(rem, max_frame_bytes)? else {
                    break;
                };
                if rem.len() < len + 1 {
                    break;
                }
                let total = len + 1;
                let tag = rem[0];
                consumed += total;
                if tag == b'E' {
                    had_error = true;
                } else if tag == b'Z' {
                    ready_status = if total >= 6 { rem[5] } else { b'I' };
                    done = true;
                    break;
                } else if tag == b'G' || tag == b'W' {
                    yield_for_copy = true;
                    done = true;
                    break;
                }
            }
            if consumed > 0 {
                out.extend_from_slice(&buf.split_to(consumed));
            }
            if done {
                return Ok(SimpleResponseBuf {
                    raw: out,
                    had_error,
                    yield_for_copy,
                    ready_status,
                });
            }
            let read_fut = backend.read_buf(buf);
            let n = match read_timeout {
                Some(to) => tokio::time::timeout(to, read_fut)
                    .await
                    .map_err(|_| ProxyError::Network("backend shard read timeout".into()))?
                    .map_err(|e| ProxyError::Network(format!("backend shard read error: {e}")))?,
                None => read_fut
                    .await
                    .map_err(|e| ProxyError::Network(format!("backend shard read error: {e}")))?,
            };
            if n == 0 {
                return Err(ProxyError::Connection(
                    "backend shard closed connection mid-response".into(),
                ));
            }
        }
    }

    fn walk_batch_frames(raw_batch: &[u8]) -> Vec<(u8, &[u8])> {
        let mut frames = Vec::new();
        let mut pos = 0usize;
        while pos + 5 <= raw_batch.len() {
            let tag = raw_batch[pos];
            let len = u32::from_be_bytes([
                raw_batch[pos + 1],
                raw_batch[pos + 2],
                raw_batch[pos + 3],
                raw_batch[pos + 4],
            ]) as usize;
            if len < 4 || pos + 1 + len > raw_batch.len() {
                break;
            }
            frames.push((tag, &raw_batch[pos + 5..pos + 1 + len]));
            pos += 1 + len;
        }
        frames
    }

    fn classify_tx_end(sql: &str) -> Option<bool> {
        let s = crate::protocol::skip_leading_comments(sql)
            .trim()
            .trim_end_matches(|c: char| c == ';' || c.is_ascii_whitespace());
        let first = s.split_whitespace().next()?;
        if first.eq_ignore_ascii_case("COMMIT") || first.eq_ignore_ascii_case("END") {
            Some(true)
        } else if first.eq_ignore_ascii_case("ROLLBACK") || first.eq_ignore_ascii_case("ABORT") {
            if s.split_whitespace()
                .nth(1)
                .is_some_and(|w| w.eq_ignore_ascii_case("TO"))
            {
                None
            } else {
                Some(false)
            }
        } else {
            None
        }
    }

    fn infer_write_command_tag(sql: &str, rows: u64) -> String {
        let s = crate::protocol::skip_leading_comments(sql).trim();
        let kw = s.split_whitespace().next().unwrap_or("");
        if kw.eq_ignore_ascii_case("INSERT") {
            format!("INSERT 0 {rows}")
        } else if kw.eq_ignore_ascii_case("UPDATE") {
            format!("UPDATE {rows}")
        } else if kw.eq_ignore_ascii_case("DELETE") {
            format!("DELETE {rows}")
        } else if kw.eq_ignore_ascii_case("CREATE") {
            "CREATE TABLE".to_string()
        } else if kw.eq_ignore_ascii_case("ALTER") {
            "ALTER TABLE".to_string()
        } else if kw.eq_ignore_ascii_case("DROP") {
            "DROP TABLE".to_string()
        } else {
            "OK".to_string()
        }
    }

    fn encode_tag_and_rfq(tag: &str, rfq_status: u8) -> Vec<u8> {
        let mut out = Vec::with_capacity(tag.len() + 16);
        let mut cc = BytesMut::from(tag.as_bytes());
        cc.put_u8(0);
        out.extend_from_slice(&Message::new(MessageType::CommandComplete, cc).encode());
        out.extend_from_slice(&Self::create_ready_for_query(rfq_status));
        out
    }

    fn encode_single_text_col_result(
        col_name: &str,
        lines: &[String],
        tag: &str,
        rfq_status: u8,
    ) -> Vec<u8> {
        let mut reply = Vec::with_capacity(256 + lines.len() * 64);
        let mut rd = BytesMut::with_capacity(24 + col_name.len());
        rd.put_u16(1);
        rd.extend_from_slice(col_name.as_bytes());
        rd.put_u8(0);
        rd.put_i32(0);
        rd.put_i16(0);
        rd.put_u32(25);
        rd.put_i16(-1);
        rd.put_i32(-1);
        rd.put_i16(0);
        reply.extend_from_slice(&Message::new(MessageType::RowDescription, rd).encode());
        for line in lines {
            let mut dr = BytesMut::with_capacity(6 + line.len());
            dr.put_u16(1);
            dr.put_i32(line.len() as i32);
            dr.extend_from_slice(line.as_bytes());
            reply.extend_from_slice(&Message::new(MessageType::DataRow, dr).encode());
        }
        reply.extend_from_slice(&Self::encode_tag_and_rfq(tag, rfq_status));
        reply
    }
}

enum SingleShardExec {
    Done { bytes_sent: u64 },
    RetryWithRedirect(Option<String>),
}

struct SimpleResponseBuf {
    raw: Vec<u8>,
    had_error: bool,
    yield_for_copy: bool,
    ready_status: u8,
}
