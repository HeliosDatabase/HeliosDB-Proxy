//! Sharded query & Extended-protocol execution helpers for `ProxyServer` (`PX-W09` `S1`–`S4`).
//!
//! Every entry point is marked `#[cold]` and `#[inline(never)]` so LLVM keeps it
//! out of line from the unsharded relay hot path, preserving zero regression on
//! unsharded throughput and latency benchmarks.

use super::*;
use crate::backend::{decode_wire_simple_query_result, QueryResult};
use crate::server::relay::OutOfBand;
use crate::sharding::extractor::{
    columnless_write_needs_schema, format_explain_shard_lines, is_reset_or_discard_all,
    is_show_helios_tenant, parse_alter_or_drop_table, parse_create_table_columns,
    parse_explain_shard, parse_pg_bind_payload, parse_pg_bind_result_formats,
    parse_pg_parse_payload, parse_set_helios_shard, parse_set_helios_tenant,
    substitute_pg_binds_typed,
};
use crate::sharding::map::{parse_hd001_redirect, ShardGroupState};
use crate::sharding::merge::{merge_shard_results, MergedQueryResult};
use crate::sharding::write_coord::{
    join_all_futures, parse_affected_rows, TwoPhaseJournalRecord, TwoPhaseRecordState,
};
use crate::sharding::{
    build_per_shard_inserts, execute_copy_split, parse_shard_error_fields,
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
    ForceTarget {
        addr: String,
        offloaded: bool,
        fallback_primary: Option<String>,
    },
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
            .or_else(|| session.tenant_override.lock().clone())
            .or(var_tenant);
        (user, pass, db, tenant)
    }

    fn sync_ddl_table_columns(sql: &str, sharding: &Arc<ShardRuntime>) {
        if let Some((tbl, cols)) = parse_create_table_columns(sql) {
            sharding.map.set_table_columns(&tbl, cols);
        } else if let Some(tbl) = parse_alter_or_drop_table(sql) {
            sharding.map.clear_table_columns(&tbl);
        }
    }

    async fn ensure_table_columns_probed(
        raw_tbl: &str,
        creds: (&str, Option<&str>, Option<&str>),
        sharding: &Arc<ShardRuntime>,
        state: &Arc<ServerState>,
        config: &ProxyConfig,
    ) {
        if sharding.map.snapshot().shards.is_empty() {
            return;
        }
        let (user, pass, db) = creds;
        let mut quoted_parts = Vec::new();
        for seg in raw_tbl.split('.') {
            let clean = seg.trim().trim_matches('"');
            if clean.is_empty()
                || !clean
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'$')
            {
                return;
            }
            quoted_parts.push(format!("\"{clean}\""));
        }
        if quoted_parts.is_empty() {
            return;
        }
        let tls_mode = config.backend_tls_mode();
        let tls_cfg = state.backend_tls_config.load_full();
        let cfgs = sharding.shard_backend_configs(&[0], user, pass, db, tls_mode, tls_cfg);
        let Some((_, mut bcfg)) = cfgs.into_values().next() else {
            return;
        };
        bcfg.connect_timeout = std::time::Duration::from_millis(2000);
        bcfg.query_timeout = std::time::Duration::from_millis(2000);
        let Ok(mut client) = crate::backend::BackendClient::connect(&bcfg).await else {
            return;
        };
        let probe_sql = format!("SELECT * FROM {} LIMIT 0", quoted_parts.join("."));
        if let Ok(res) = client.simple_query(&probe_sql).await {
            if !res.columns.is_empty() {
                let cols: Vec<String> = res.columns.into_iter().map(|c| c.name).collect();
                sharding.map.set_table_columns(raw_tbl, cols);
            }
        }
        client.close().await;
    }

    fn build_ext_control_reply(
        frames: &[(u8, &[u8])],
        tag: &str,
        show_row: Option<(&str, &str)>,
        result_formats: &[i16],
        rfq: u8,
    ) -> Vec<u8> {
        let merged = show_row.map(|(col, val)| MergedQueryResult {
            columns: vec![crate::backend::ColumnMeta {
                name: col.to_string(),
                type_oid: 25,
            }],
            rows: vec![vec![crate::backend::TextValue::Text(val.to_string())]],
            notices: Vec::new(),
        });
        let mut out = Vec::with_capacity(64);
        for (tag_byte, body) in frames {
            match *tag_byte {
                b'P' => out.extend_from_slice(
                    &Message::new(MessageType::ParseComplete, BytesMut::new()).encode(),
                ),
                b'B' => out.extend_from_slice(
                    &Message::new(MessageType::BindComplete, BytesMut::new()).encode(),
                ),
                b'C' => out.extend_from_slice(
                    &Message::new(MessageType::CloseComplete, BytesMut::new()).encode(),
                ),
                b'D' => {
                    let kind = body.first().copied().unwrap_or(b'P');
                    if kind == b'S' {
                        let mut pd = BytesMut::with_capacity(2);
                        pd.put_u16(0);
                        out.extend_from_slice(
                            &Message::new(MessageType::ParameterDescription, pd).encode(),
                        );
                    }
                    if let Some(m) = merged.as_ref() {
                        out.extend_from_slice(&m.encode_row_description(result_formats));
                    } else {
                        out.extend_from_slice(
                            &Message::new(MessageType::NoData, BytesMut::new()).encode(),
                        );
                    }
                }
                b'E' => {
                    if let Some((_, val)) = show_row {
                        let mut dr = BytesMut::with_capacity(6 + val.len());
                        dr.put_u16(1);
                        dr.put_i32(val.len() as i32);
                        dr.extend_from_slice(val.as_bytes());
                        out.extend_from_slice(&Message::new(MessageType::DataRow, dr).encode());
                    }
                    let mut cc = BytesMut::from(tag.as_bytes());
                    cc.put_u8(0);
                    out.extend_from_slice(&Message::new(MessageType::CommandComplete, cc).encode());
                }
                _ => {}
            }
        }
        out.extend_from_slice(&Self::create_ready_for_query(rfq));
        out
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

        // 2. Handle `SET/RESET helios.shard`.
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

            if let Some(res) = parse_set_helios_shard(raw_sql) {
                let is_reset = crate::protocol::skip_leading_comments(raw_sql)
                    .trim_start()
                    .get(..5)
                    .is_some_and(|p| p.eq_ignore_ascii_case("RESET"));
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
                            if is_reset { "RESET" } else { "SET" },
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

        // 2b. Handle `SHOW helios.tenant`, `SET/RESET helios.tenant`, and clear session overrides on `RESET ALL` / `DISCARD ALL`.
        if is_show_helios_tenant(raw_sql) {
            let (_, _, _, tenant) = Self::sharded_session_creds(session, config).await;
            let wire = Self::encode_single_text_col_result(
                "helios.tenant",
                &[tenant.unwrap_or_default()],
                "SHOW",
                session.last_rfq_status.load(Ordering::Relaxed),
            );
            client
                .write_all(&wire)
                .await
                .map_err(|e| ProxyError::Network(format!("Client write error: {e}")))?;
            return Ok(Some((None, wire.len() as u64)));
        }
        if let Some(new_tenant) = parse_set_helios_tenant(raw_sql) {
            let is_reset = crate::protocol::skip_leading_comments(raw_sql)
                .trim_start()
                .get(..5)
                .is_some_and(|p| p.eq_ignore_ascii_case("RESET"));
            *session.tenant_override.lock() = new_tenant;
            let wire = Self::encode_tag_and_rfq(
                if is_reset { "RESET" } else { "SET" },
                session.last_rfq_status.load(Ordering::Relaxed),
            );
            client
                .write_all(&wire)
                .await
                .map_err(|e| ProxyError::Network(format!("Client write error: {e}")))?;
            return Ok(Some((None, wire.len() as u64)));
        }
        if is_reset_or_discard_all(raw_sql) {
            *session.tenant_override.lock() = None;
            *session.shard_override.lock() = None;
        }

        // 3. Explicit multi-shard transaction COMMIT / ROLLBACK coordination (`S3`).
        let in_tx = session.in_transaction.load(Ordering::Relaxed);
        if !in_tx {
            let mut p = session.sharded_tx_participants.lock();
            if !p.is_empty() {
                p.clear();
                session.sharded_tx_ref_guc.lock().clear();
            }
        } else if let Some(is_commit) = Self::classify_tx_end(raw_sql) {
            let participants = {
                let guard = session.sharded_tx_participants.lock();
                guard.clone()
            };
            if participants.len() > 1 {
                let lead_addr = participants.first().map(|(a, _)| a.clone());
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
                session.sharded_tx_ref_guc.lock().clear();
                client
                    .write_all(&wire)
                    .await
                    .map_err(|e| ProxyError::Network(format!("Client write error: {e}")))?;
                return Ok(Some((lead_addr, wire.len() as u64)));
            } else {
                session.sharded_tx_participants.lock().clear();
                session.sharded_tx_ref_guc.lock().clear();
                return Ok(None);
            }
        }

        let (user, pass, db, tenant) = Self::sharded_session_creds(session, config).await;
        let override_val = session.shard_override.lock().clone();
        let mut snap = sharding.map.snapshot();
        if let Some(tbl) = columnless_write_needs_schema(raw_sql, &snap) {
            Self::ensure_table_columns_probed(
                &tbl,
                (&user, pass.as_deref(), db.as_deref()),
                sharding,
                state,
                config,
            )
            .await;
            snap = sharding.map.snapshot();
        }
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
        #[cfg(feature = "query-analytics")]
        let exec_started = std::time::Instant::now();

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
                    let (shard_idx, shard_id, primary_addr, slot, is_write, set_broadcaster_guc) =
                        match &plan {
                            RoutePlan::SingleShard {
                                shard_idx,
                                shard_id,
                                target_addr,
                                slot,
                                is_write,
                                set_broadcaster_guc,
                                ..
                            } => (
                                *shard_idx,
                                shard_id.clone(),
                                target_addr.clone(),
                                *slot,
                                *is_write,
                                *set_broadcaster_guc,
                            ),
                            RoutePlan::Refuse {
                                sqlstate, message, ..
                            } => {
                                let sent = Self::write_statement_refusal(
                                    client, session, sqlstate, message,
                                )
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

                    let (mut exec_addr, mut offloaded) = if !is_write {
                        if let Some(sh_cfg) = snap.shards.get(shard_idx) {
                            Self::select_shard_read_target(
                                sh_cfg, is_write, in_tx, session, state, config, sharding,
                            )
                            .await
                        } else {
                            (primary_addr.clone(), false)
                        }
                    } else {
                        (primary_addr.clone(), false)
                    };
                    #[cfg(feature = "lag-routing")]
                    if is_write && config.lag_routing.enabled {
                        *session.last_write_at.write().await = Some(std::time::Instant::now());
                    }

                    let ref_guc = set_broadcaster_guc && sharding.config.reference_broadcast_guc;
                    if in_tx {
                        if let Err(ProxyError::Protocol(msg)) = Self::join_sharded_tx(
                            &exec_addr,
                            is_write,
                            current_node,
                            ref_guc,
                            sharding,
                            conns,
                            session,
                            state,
                            config,
                        )
                        .await
                        {
                            let sent =
                                Self::write_statement_refusal(client, session, "0A000", &msg)
                                    .await?;
                            return Ok(Some((None, sent)));
                        }
                    }

                    let exec_res = Self::exec_single_shard_simple(
                        client,
                        conns,
                        &exec_addr,
                        raw_sql,
                        ref_guc,
                        in_tx,
                        attempt == 0,
                        &shard_id,
                        sharding,
                        session,
                        state,
                        config,
                    )
                    .await;
                    let exec_outcome = match exec_res {
                        Ok(out) => out,
                        Err(e) if offloaded && exec_addr != primary_addr => {
                            tracing::debug!(
                                replica = %exec_addr,
                                primary = %primary_addr,
                                error = %e,
                                "shard replica read failed; falling back to shard primary"
                            );
                            offloaded = false;
                            exec_addr = primary_addr.clone();
                            Self::exec_single_shard_simple(
                                client,
                                conns,
                                &exec_addr,
                                raw_sql,
                                ref_guc,
                                in_tx,
                                attempt == 0,
                                &shard_id,
                                sharding,
                                session,
                                state,
                                config,
                            )
                            .await?
                        }
                        Err(e) => return Err(e),
                    };
                    match exec_outcome {
                        SingleShardExec::Done { bytes_sent } => {
                            if offloaded {
                                state
                                    .metrics
                                    .reads_offloaded
                                    .fetch_add(1, Ordering::Relaxed);
                                sharding
                                    .metrics
                                    .replica_reads_total
                                    .fetch_add(1, Ordering::Relaxed);
                            }
                            #[cfg(feature = "query-analytics")]
                            Self::record_analytics(
                                state,
                                session,
                                raw_sql,
                                &exec_addr,
                                exec_started.elapsed(),
                                0,
                                None,
                            )
                            .await;
                            return Ok(Some((Some(exec_addr), bytes_sent)));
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
                let rfq = session.last_rfq_status.load(Ordering::Relaxed);
                let (merged_res, offloaded_count) = Box::pin(Self::exec_pooled_scatter(
                    conns,
                    current_node,
                    shard_indices,
                    &scatter_plan,
                    &snap,
                    in_tx,
                    sharding,
                    session,
                    state,
                    config,
                ))
                .await;
                match merged_res {
                    Ok(merged) => {
                        if offloaded_count > 0 {
                            state
                                .metrics
                                .reads_offloaded
                                .fetch_add(1, Ordering::Relaxed);
                            sharding
                                .metrics
                                .replica_reads_total
                                .fetch_add(1, Ordering::Relaxed);
                        }
                        #[cfg(feature = "query-analytics")]
                        Self::record_analytics(
                            state,
                            session,
                            raw_sql,
                            "scatter",
                            exec_started.elapsed(),
                            merged.rows.len() as u64,
                            None,
                        )
                        .await;
                        let wire = merged.encode_pg_wire(&[], true, rfq);
                        client
                            .write_all(&wire)
                            .await
                            .map_err(|e| ProxyError::Network(format!("Client write error: {e}")))?;
                        Ok(Some((None, wire.len() as u64)))
                    }
                    Err((code, msg)) => {
                        #[cfg(feature = "query-analytics")]
                        Self::record_analytics(
                            state,
                            session,
                            raw_sql,
                            "scatter",
                            exec_started.elapsed(),
                            0,
                            Some(code.to_string()),
                        )
                        .await;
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
                let effective_2pc = match sharding.resolve_two_phase_for_shards(&indices) {
                    Ok(v) => v,
                    Err((code, msg)) => {
                        let sent =
                            Self::write_statement_refusal(client, session, code, &msg).await?;
                        return Ok(Some((None, sent)));
                    }
                };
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
                    .execute_2pc(participants, effective_2pc, TwoPhaseFaultPoint::None)
                    .await
                {
                    Ok(rows) => {
                        #[cfg(feature = "query-analytics")]
                        Self::record_analytics(
                            state,
                            session,
                            raw_sql,
                            "2pc",
                            exec_started.elapsed(),
                            rows,
                            None,
                        )
                        .await;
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
                        #[cfg(feature = "query-analytics")]
                        Self::record_analytics(
                            state,
                            session,
                            raw_sql,
                            "2pc",
                            exec_started.elapsed(),
                            0,
                            Some(code.unwrap_or("0A000").to_string()),
                        )
                        .await;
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
                let set_guc = set_broadcaster_guc && sharding.config.reference_broadcast_guc;
                let effective_2pc = match sharding.resolve_two_phase_for_shards(&shard_indices) {
                    Ok(v) => v,
                    Err((code, msg)) => {
                        let sent =
                            Self::write_statement_refusal(client, session, code, &msg).await?;
                        return Ok(Some((None, sent)));
                    }
                };
                if !effective_2pc || in_tx {
                    Box::pin(Self::exec_pooled_broadcast_simple(
                        client,
                        conns,
                        current_node,
                        &shard_indices,
                        raw_sql,
                        set_guc,
                        true,
                        in_tx,
                        sharding,
                        session,
                        state,
                        config,
                    ))
                    .await
                } else {
                    Self::exec_fanout_writes(
                        client,
                        &shard_indices,
                        raw_sql,
                        set_guc,
                        true,
                        effective_2pc,
                        &user,
                        pass.as_deref(),
                        db.as_deref(),
                        sharding,
                        session,
                    )
                    .await
                }
            }
            RoutePlan::DdlFanOut { shard_indices, .. } => {
                sharding
                    .metrics
                    .fanout_queries_total
                    .fetch_add(1, Ordering::Relaxed);
                let effective_2pc = match sharding.resolve_two_phase_for_shards(&shard_indices) {
                    Ok(v) => v,
                    Err((code, msg)) => {
                        let sent =
                            Self::write_statement_refusal(client, session, code, &msg).await?;
                        return Ok(Some((None, sent)));
                    }
                };
                if !effective_2pc || in_tx {
                    Box::pin(Self::exec_pooled_broadcast_simple(
                        client,
                        conns,
                        current_node,
                        &shard_indices,
                        raw_sql,
                        false,
                        false,
                        in_tx,
                        sharding,
                        session,
                        state,
                        config,
                    ))
                    .await
                } else {
                    Self::exec_fanout_writes(
                        client,
                        &shard_indices,
                        raw_sql,
                        false,
                        false,
                        effective_2pc,
                        &user,
                        pass.as_deref(),
                        db.as_deref(),
                        sharding,
                        session,
                    )
                    .await
                }
            }
            RoutePlan::CopySplit {
                table,
                columns,
                delimiter,
                has_header,
                ..
            } => {
                let ncols = if !columns.is_empty() {
                    columns.len().max(1)
                } else {
                    snap.table(&table)
                        .map(|t| {
                            if !t.columns.is_empty() {
                                t.columns.len()
                            } else {
                                t.key_columns.len()
                            }
                            .max(1)
                        })
                        .unwrap_or(1)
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
                let eff_cols: &[String] = if !pending.columns.is_empty() {
                    &pending.columns
                } else {
                    &policy.columns
                };
                let mut key_col_indices = Vec::with_capacity(policy.key_columns.len());
                if !policy.key_columns.is_empty() {
                    if eff_cols.is_empty() {
                        let keys: Vec<String> =
                            policy.key_columns.iter().map(|c| c.name.clone()).collect();
                        let sent = Self::write_statement_refusal(
                            client,
                            session,
                            "0A000",
                            &format!(
                                "COPY without an explicit column list refused on sharded table {:?}: \
                                 specify columns (`COPY {} (col, ...) FROM STDIN`) or configure `columns` \
                                 on [[sharding.tables]] so shard key {:?} can be resolved",
                                policy.name, policy.name, keys
                            ),
                        )
                        .await?;
                        state.metrics.bytes_sent.fetch_add(sent, Ordering::Relaxed);
                        return Ok(());
                    }
                    for kc in &policy.key_columns {
                        let Some(idx) = eff_cols
                            .iter()
                            .position(|c| c.eq_ignore_ascii_case(&kc.name))
                        else {
                            let sent = Self::write_statement_refusal(
                                client,
                                session,
                                "0A000",
                                &format!(
                                    "COPY column list on sharded table {:?} is missing shard key column {:?}",
                                    policy.name, kc.name
                                ),
                            )
                            .await?;
                            state.metrics.bytes_sent.fetch_add(sent, Ordering::Relaxed);
                            return Ok(());
                        };
                        key_col_indices.push(idx);
                    }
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
                let effective_2pc = match sharding.resolve_two_phase_for_shards(&indices) {
                    Ok(v) => v,
                    Err((code, err)) => {
                        let sent =
                            Self::write_statement_refusal(client, session, code, &err).await?;
                        state.metrics.bytes_sent.fetch_add(sent, Ordering::Relaxed);
                        return Ok(());
                    }
                };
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
                    effective_2pc,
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
    #[allow(clippy::too_many_arguments)]
    pub(super) async fn handle_sharded_extended(
        client: &mut ClientStream,
        conns: &mut ConnMap,
        current_node: Option<&str>,
        ext: &ExtBatch<'_>,
        registry: &HashMap<String, bytes::Bytes>,
        session: &Arc<ClientSession>,
        state: &Arc<ServerState>,
        config: &ProxyConfig,
    ) -> Result<ShardedExtOutcome> {
        let Some(sharding) = state.sharding.as_ref() else {
            return Ok(ShardedExtOutcome::NotApplicable);
        };
        let in_tx = session.in_transaction.load(Ordering::Relaxed);
        if !in_tx {
            let mut p = session.sharded_tx_participants.lock();
            if !p.is_empty() {
                p.clear();
                session.sharded_tx_ref_guc.lock().clear();
            }
        }
        let frames = Self::walk_batch_frames(ext.batch);
        let has_bind = frames.iter().any(|(t, _)| *t == b'B');
        let has_execute = frames.iter().any(|(t, _)| *t == b'E');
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
                        if parsed_sql.is_none() || parsed_oids.is_empty() {
                            if st.is_empty() {
                                if let Some((pb, _)) =
                                    ext.unnamed.or(ext.reparked).or(ext.prior_unnamed)
                                {
                                    if let Some(body_slice) = pb.get(5..) {
                                        if let Some((_, sql, oids)) =
                                            parse_pg_parse_payload(body_slice)
                                        {
                                            if parsed_sql.is_none() {
                                                parsed_sql = Some(sql.to_string());
                                            }
                                            if parsed_oids.is_empty() {
                                                parsed_oids = oids;
                                            }
                                        }
                                    }
                                }
                            } else if let Some(pb) = registry.get(st) {
                                if let Some(body_slice) = pb.get(5..) {
                                    if let Some((_, sql, oids)) = parse_pg_parse_payload(body_slice)
                                    {
                                        if parsed_sql.is_none() {
                                            parsed_sql = Some(sql.to_string());
                                        }
                                        if parsed_oids.is_empty() {
                                            parsed_oids = oids;
                                        }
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
                    if let Some(body_slice) = pb.get(5..) {
                        if let Some((_, sql, oids)) = parse_pg_parse_payload(body_slice) {
                            parsed_sql = Some(sql.to_string());
                            if parsed_oids.is_empty() {
                                parsed_oids = oids;
                            }
                        }
                    }
                    if parsed_sql.is_none() {
                        if let Some(s) = Self::parse_msg_sql(pb) {
                            parsed_sql = Some(s.to_string());
                        }
                    }
                }
            }
        }
        let Some(sql) = parsed_sql else {
            return Ok(ShardedExtOutcome::NotApplicable);
        };

        let snap = sharding.map.snapshot();

        // Explicit multi-shard transaction COMMIT / ROLLBACK in Extended protocol.
        if in_tx && has_execute {
            if let Some(is_commit) = Self::classify_tx_end(&sql) {
                let participants = {
                    let guard = session.sharded_tx_participants.lock();
                    guard.clone()
                };
                if participants.len() > 1 {
                    let lead_addr = participants.first().map(|(a, _)| a.clone());
                    let simple_wire = Self::finish_multi_shard_tx(
                        is_commit,
                        &participants,
                        sharding,
                        conns,
                        session,
                        state,
                    )
                    .await?;
                    session.sharded_tx_participants.lock().clear();
                    session.sharded_tx_ref_guc.lock().clear();
                    let wire = Self::build_ext_tx_end_reply(
                        &frames,
                        &simple_wire,
                        is_commit,
                        ext.wait_ready,
                    );
                    client
                        .write_all(&wire)
                        .await
                        .map_err(|e| ProxyError::Network(format!("Client write error: {e}")))?;
                    return Ok(ShardedExtOutcome::Handled((lead_addr, wire.len() as u64)));
                } else {
                    session.sharded_tx_participants.lock().clear();
                    session.sharded_tx_ref_guc.lock().clear();
                    return Ok(ShardedExtOutcome::NotApplicable);
                }
            }
        }

        // Session tenant/shard control GUCs executed over Extended protocol (`PQexecParams` / asyncpg / pgx).
        if has_execute && ext.wait_ready {
            let rfq = session.last_rfq_status.load(Ordering::Relaxed);
            if is_show_helios_tenant(&sql) {
                let (_, _, _, tenant) = Self::sharded_session_creds(session, config).await;
                let t_val = tenant.unwrap_or_default();
                let wire = Self::build_ext_control_reply(
                    &frames,
                    "SHOW",
                    Some(("helios.tenant", &t_val)),
                    &result_formats,
                    rfq,
                );
                client
                    .write_all(&wire)
                    .await
                    .map_err(|e| ProxyError::Network(format!("Client write error: {e}")))?;
                return Ok(ShardedExtOutcome::Handled((None, wire.len() as u64)));
            }
            if let Some(new_tenant) = parse_set_helios_tenant(&sql) {
                let is_reset = crate::protocol::skip_leading_comments(&sql)
                    .trim_start()
                    .get(..5)
                    .is_some_and(|p| p.eq_ignore_ascii_case("RESET"));
                *session.tenant_override.lock() = new_tenant;
                let wire = Self::build_ext_control_reply(
                    &frames,
                    if is_reset { "RESET" } else { "SET" },
                    None,
                    &result_formats,
                    rfq,
                );
                client
                    .write_all(&wire)
                    .await
                    .map_err(|e| ProxyError::Network(format!("Client write error: {e}")))?;
                return Ok(ShardedExtOutcome::Handled((None, wire.len() as u64)));
            }
            if let Some(res) = parse_set_helios_shard(&sql) {
                let is_reset = crate::protocol::skip_leading_comments(&sql)
                    .trim_start()
                    .get(..5)
                    .is_some_and(|p| p.eq_ignore_ascii_case("RESET"));
                match res {
                    Ok(Some(val)) if val != "all" && !snap.by_id.contains_key(&val) => {
                        let mut wire = Self::create_error_response(
                            "22023",
                            &format!("unknown shard id {val:?} in helios.shard"),
                        );
                        wire.extend_from_slice(&Self::create_ready_for_query(rfq));
                        client
                            .write_all(&wire)
                            .await
                            .map_err(|e| ProxyError::Network(format!("Client write error: {e}")))?;
                        return Ok(ShardedExtOutcome::Handled((None, wire.len() as u64)));
                    }
                    Ok(val_opt) => {
                        *session.shard_override.lock() = val_opt;
                        let wire = Self::build_ext_control_reply(
                            &frames,
                            if is_reset { "RESET" } else { "SET" },
                            None,
                            &result_formats,
                            rfq,
                        );
                        client
                            .write_all(&wire)
                            .await
                            .map_err(|e| ProxyError::Network(format!("Client write error: {e}")))?;
                        return Ok(ShardedExtOutcome::Handled((None, wire.len() as u64)));
                    }
                    Err(msg) => {
                        let mut wire = Self::create_error_response("22023", &msg);
                        wire.extend_from_slice(&Self::create_ready_for_query(rfq));
                        client
                            .write_all(&wire)
                            .await
                            .map_err(|e| ProxyError::Network(format!("Client write error: {e}")))?;
                        return Ok(ShardedExtOutcome::Handled((None, wire.len() as u64)));
                    }
                }
            }
            if is_reset_or_discard_all(&sql) {
                *session.tenant_override.lock() = None;
                *session.shard_override.lock() = None;
            }
        }

        // Pure prepare / describe / close batches (`PQprepare`: Parse + Describe + Sync) have no
        // bound parameters yet; forward them directly to a healthy shard primary without running
        // key extraction on empty `binds`.
        if !has_bind && !has_execute {
            if let Some(primary) = Self::pick_prepare_shard_primary(&snap, current_node) {
                return Ok(ShardedExtOutcome::ForceTarget {
                    addr: primary,
                    offloaded: false,
                    fallback_primary: None,
                });
            }
            return Ok(ShardedExtOutcome::NotApplicable);
        }

        let (user, pass, db, tenant) = Self::sharded_session_creds(session, config).await;
        let override_val = session.shard_override.lock().clone();
        let mut snap = snap;
        if let Some(tbl) = columnless_write_needs_schema(&sql, &snap) {
            Self::ensure_table_columns_probed(
                &tbl,
                (&user, pass.as_deref(), db.as_deref()),
                sharding,
                state,
                config,
            )
            .await;
            snap = sharding.map.snapshot();
        }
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
                mut shard_idx,
                mut shard_id,
                mut target_addr,
                slot,
                is_write,
                set_broadcaster_guc,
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
                            shard_idx: new_idx,
                            shard_id: new_id,
                            target_addr: new_a,
                            ..
                        } = plan
                        {
                            shard_idx = new_idx;
                            shard_id = new_id;
                            target_addr = new_a;
                        }
                    }
                    Ok(false) => {}
                }
                let _ = &shard_id;

                let ref_guc = set_broadcaster_guc && sharding.config.reference_broadcast_guc;
                if has_execute && ref_guc && ext.wait_ready {
                    let single_slice = [shard_idx];
                    return Box::pin(Self::exec_pooled_broadcast_extended(
                        client,
                        conns,
                        current_node,
                        &single_slice,
                        ext,
                        registry,
                        bound_stmt_name.as_deref(),
                        true,
                        true,
                        in_tx,
                        sharding,
                        session,
                        state,
                        config,
                        None,
                    ))
                    .await;
                }

                let (exec_addr, offloaded) = if has_execute && !is_write {
                    if let Some(sh_cfg) = snap.shards.get(shard_idx) {
                        Self::select_shard_read_target(
                            sh_cfg, is_write, in_tx, session, state, config, sharding,
                        )
                        .await
                    } else {
                        (target_addr.clone(), false)
                    }
                } else {
                    (target_addr.clone(), false)
                };

                #[cfg(feature = "lag-routing")]
                if is_write && has_execute && config.lag_routing.enabled {
                    *session.last_write_at.write().await = Some(std::time::Instant::now());
                }

                if in_tx && has_execute {
                    if let Err(ProxyError::Protocol(msg)) = Self::join_sharded_tx(
                        &exec_addr,
                        is_write,
                        current_node,
                        ref_guc,
                        sharding,
                        conns,
                        session,
                        state,
                        config,
                    )
                    .await
                    {
                        let mut wire = Self::create_error_response("0A000", &msg);
                        if ext.wait_ready {
                            wire.extend_from_slice(&Self::create_ready_for_query(
                                session.last_rfq_status.load(Ordering::Relaxed),
                            ));
                        }
                        client
                            .write_all(&wire)
                            .await
                            .map_err(|e| ProxyError::Network(format!("Client write error: {e}")))?;
                        return Ok(ShardedExtOutcome::Handled((None, wire.len() as u64)));
                    }
                }

                if offloaded {
                    sharding
                        .metrics
                        .replica_reads_total
                        .fetch_add(1, Ordering::Relaxed);
                }

                Ok(ShardedExtOutcome::ForceTarget {
                    addr: exec_addr,
                    offloaded,
                    fallback_primary: offloaded.then_some(target_addr),
                })
            }
            RoutePlan::ScatterRead {
                ref shard_indices, ..
            } if ext.wait_ready && has_execute => {
                sharding
                    .metrics
                    .fanout_queries_total
                    .fetch_add(1, Ordering::Relaxed);
                let inlined = substitute_pg_binds_typed(&sql, &binds, &parsed_oids);
                let scatter_plan = ScatterPlan::compile(&inlined);
                let rfq = session.last_rfq_status.load(Ordering::Relaxed);
                #[cfg(feature = "query-analytics")]
                let exec_started = std::time::Instant::now();
                let (merged_res, offloaded_count) = Box::pin(Self::exec_pooled_scatter(
                    conns,
                    current_node,
                    shard_indices,
                    &scatter_plan,
                    &snap,
                    in_tx,
                    sharding,
                    session,
                    state,
                    config,
                ))
                .await;
                match merged_res {
                    Ok(merged) => {
                        if offloaded_count > 0 {
                            state
                                .metrics
                                .reads_offloaded
                                .fetch_add(1, Ordering::Relaxed);
                            sharding
                                .metrics
                                .replica_reads_total
                                .fetch_add(1, Ordering::Relaxed);
                        }
                        #[cfg(feature = "query-analytics")]
                        Self::record_analytics(
                            state,
                            session,
                            &sql,
                            "scatter",
                            exec_started.elapsed(),
                            merged.rows.len() as u64,
                            None,
                        )
                        .await;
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
                        #[cfg(feature = "query-analytics")]
                        Self::record_analytics(
                            state,
                            session,
                            &sql,
                            "scatter",
                            exec_started.elapsed(),
                            0,
                            Some(code.to_string()),
                        )
                        .await;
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
            } if ext.wait_ready && has_execute => {
                let (set_guc, is_ref) = match &plan {
                    RoutePlan::BroadcastWrite {
                        set_broadcaster_guc,
                        ..
                    } => (
                        sharding.config.reference_broadcast_guc && *set_broadcaster_guc,
                        true,
                    ),
                    _ => (false, false),
                };
                sharding
                    .metrics
                    .fanout_queries_total
                    .fetch_add(1, Ordering::Relaxed);
                let rfq = session.last_rfq_status.load(Ordering::Relaxed);
                let effective_2pc = match sharding.resolve_two_phase_for_shards(shard_indices) {
                    Ok(v) => v,
                    Err((code, msg)) => {
                        let mut wire = Self::create_error_response(code, &msg);
                        wire.extend_from_slice(&Self::create_ready_for_query(rfq));
                        client
                            .write_all(&wire)
                            .await
                            .map_err(|e| ProxyError::Network(format!("Client write error: {e}")))?;
                        return Ok(ShardedExtOutcome::Handled((None, wire.len() as u64)));
                    }
                };
                if !effective_2pc || in_tx {
                    return Box::pin(Self::exec_pooled_broadcast_extended(
                        client,
                        conns,
                        current_node,
                        shard_indices,
                        ext,
                        registry,
                        bound_stmt_name.as_deref(),
                        set_guc,
                        is_ref,
                        in_tx,
                        sharding,
                        session,
                        state,
                        config,
                        Some(&sql),
                    ))
                    .await;
                }
                let inlined = substitute_pg_binds_typed(&sql, &binds, &parsed_oids);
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
                match sharding
                    .two_phase
                    .execute_2pc(participants, effective_2pc, TwoPhaseFaultPoint::None)
                    .await
                {
                    Ok(rows) => {
                        if matches!(plan, RoutePlan::DdlFanOut { .. }) {
                            sharding.invalidate_caches();
                            Self::sync_ddl_table_columns(&sql, sharding);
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
            RoutePlan::MultiRowInsertSplit { .. } if ext.wait_ready && has_execute => {
                let inlined = substitute_pg_binds_typed(&sql, &binds, &parsed_oids);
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
                    let rfq = session.last_rfq_status.load(Ordering::Relaxed);
                    let effective_2pc = match sharding.resolve_two_phase_for_shards(&indices) {
                        Ok(v) => v,
                        Err((code, msg)) => {
                            let mut wire = Self::create_error_response(code, &msg);
                            wire.extend_from_slice(&Self::create_ready_for_query(rfq));
                            client.write_all(&wire).await.map_err(|e| {
                                ProxyError::Network(format!("Client write error: {e}"))
                            })?;
                            return Ok(ShardedExtOutcome::Handled((None, wire.len() as u64)));
                        }
                    };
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
                        .execute_2pc(participants, effective_2pc, TwoPhaseFaultPoint::None)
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
            RoutePlan::ScatterRead {
                ref shard_indices, ..
            }
            | RoutePlan::BroadcastWrite {
                ref shard_indices, ..
            }
            | RoutePlan::DdlFanOut {
                ref shard_indices, ..
            } if ext.wait_ready && !has_execute => {
                let target = shard_indices
                    .iter()
                    .find_map(|&idx| snap.shards.get(idx))
                    .map(|s| s.primary.clone())
                    .or_else(|| Self::pick_prepare_shard_primary(&snap, current_node));
                if let Some(addr) = target {
                    Ok(ShardedExtOutcome::ForceTarget {
                        addr,
                        offloaded: false,
                        fallback_primary: None,
                    })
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
        is_reference_broadcast: bool,
        sharding: &Arc<ShardRuntime>,
        conns: &mut ConnMap,
        session: &Arc<ClientSession>,
        state: &Arc<ServerState>,
        config: &ProxyConfig,
    ) -> Result<()> {
        let need_begin;
        let check_addrs: Vec<String>;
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
            if is_write && write_count >= 1 && !is_reference_broadcast {
                check_addrs = guard
                    .iter()
                    .filter(|(_, w)| *w)
                    .map(|(a, _)| a.clone())
                    .chain(std::iter::once(target_addr.to_string()))
                    .collect();
            } else {
                check_addrs = Vec::new();
            }
            if !check_addrs.is_empty() {
                match sharding.resolve_two_phase_for_addrs(&check_addrs) {
                    Ok(false) => {
                        return Err(ProxyError::Protocol(
                            "cross-shard write transaction refused because 2PC is disabled \
                             (or unavailable on HeliosDB-Nano)"
                                .to_string(),
                        ));
                    }
                    Err((_code, msg)) => {
                        return Err(ProxyError::Protocol(msg));
                    }
                    Ok(true) => {}
                }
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
        let tx_aborted = session.last_rfq_status.load(Ordering::Relaxed) == b'E';
        if !is_commit || tx_aborted {
            let addrs: Vec<&str> = participants
                .iter()
                .map(|(a, _)| a.as_str())
                .filter(|a| conns.contains_key(*a))
                .collect();
            let futs: Vec<_> = conns
                .iter_mut()
                .filter(|(addr, _)| addrs.contains(&addr.as_str()))
                .map(|(_addr, bc)| async move {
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
                })
                .collect();
            let _ = join_all_futures(futs).await;
            Self::note_ready_for_query(session, b'I', false);
            return Ok(Self::encode_tag_and_rfq("ROLLBACK", b'I'));
        }

        let write_addrs: Vec<String> = participants
            .iter()
            .filter(|(_, w)| *w)
            .map(|(a, _)| a.clone())
            .collect();
        let use_2pc = if write_addrs.len() > 1 {
            sharding
                .resolve_two_phase_for_addrs(&write_addrs)
                .unwrap_or(false)
        } else {
            false
        };
        if !use_2pc {
            let addrs: Vec<&str> = participants
                .iter()
                .map(|(a, _)| a.as_str())
                .filter(|a| conns.contains_key(*a))
                .collect();
            let futs: Vec<_> = conns
                .iter_mut()
                .filter(|(addr, _)| addrs.contains(&addr.as_str()))
                .map(|(_addr, bc)| async move {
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
                    Ok::<(), ProxyError>(())
                })
                .collect();
            for res in join_all_futures(futs).await {
                res?;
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
        if let Err(e) = backend.stream.write_all(&query_frame).await {
            conns.remove(target_addr);
            return Err(ProxyError::Network(format!("shard query write error: {e}")));
        }

        let resp = match Self::read_complete_simple_response(
            &mut backend.stream,
            &mut backend.response_buf,
            max_b,
            Some(read_to),
        )
        .await
        {
            Ok(r) => r,
            Err(e) => {
                conns.remove(target_addr);
                return Err(e);
            }
        };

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
        two_phase: bool,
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
            .execute_2pc(participants, two_phase, TwoPhaseFaultPoint::None)
            .await
        {
            Ok(rows) => {
                if !is_reference_broadcast {
                    sharding.invalidate_caches();
                    Self::sync_ddl_table_columns(raw_sql, sharding);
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

    fn pick_prepare_shard_primary(
        snap: &crate::sharding::map::ShardMapSnapshot,
        current_node: Option<&str>,
    ) -> Option<String> {
        if let Some(cur) = current_node {
            if snap.shards.iter().any(|s| s.primary == cur) {
                return Some(cur.to_string());
            }
        }
        snap.shards
            .iter()
            .find(|s| s.writable)
            .or_else(|| snap.shards.first())
            .map(|s| s.primary.clone())
    }

    async fn select_shard_read_target(
        shard: &ShardGroupState,
        is_write: bool,
        in_tx: bool,
        session: &Arc<ClientSession>,
        state: &Arc<ServerState>,
        config: &ProxyConfig,
        _sharding: &Arc<ShardRuntime>,
    ) -> (String, bool) {
        if is_write || in_tx || !config.load_balancer.read_write_split || shard.replicas.is_empty()
        {
            return (shard.primary.clone(), false);
        }

        let health_snap = state.health.load();
        #[cfg(feature = "lag-routing")]
        let (min_lsn, explicit_lsn) = Self::effective_session_min_lsn(session, config);
        #[cfg(not(feature = "lag-routing"))]
        let (min_lsn, explicit_lsn) = {
            let _ = session;
            (0u64, false)
        };
        let _ = explicit_lsn;

        #[cfg(feature = "lag-routing")]
        if config.lag_routing.enabled {
            let any_replica_has_lsn = shard
                .replicas
                .iter()
                .any(|rep| health_snap.get(rep).and_then(|h| h.replay_lsn).is_some());
            let causal_active = min_lsn > 0 && (explicit_lsn || any_replica_has_lsn);
            if !causal_active {
                let last_write = *session.last_write_at.read().await;
                if Self::ryw_pins_primary(last_write, config.lag_routing.ryw_window_ms) {
                    return (shard.primary.clone(), false);
                }
            }
        }

        let sync_only = config.load_balancer.standby_reads == crate::config::StandbyReads::Sync;
        let mut eligible: Vec<(&str, u32, f64)> = Vec::with_capacity(shard.replicas.len());
        for rep in &shard.replicas {
            if state.node_overrides.is_overridden(rep) {
                continue;
            }
            let h_opt = health_snap.get(rep.as_str());
            if h_opt.is_some_and(|h| !h.healthy) {
                continue;
            }
            if sync_only
                && !config
                    .nodes
                    .iter()
                    .any(|n| n.address() == rep.as_str() && n.synchronous && n.enabled)
            {
                continue;
            }
            if min_lsn > 0 && h_opt.and_then(|h| h.replay_lsn).is_none_or(|r| r < min_lsn) {
                continue;
            }
            let lag_bytes = h_opt.and_then(|h| h.replication_lag_bytes);
            if !Self::read_eligible(state, config, rep, lag_bytes) {
                continue;
            }
            let weight = config
                .nodes
                .iter()
                .find(|n| n.address() == rep.as_str())
                .map(|n| n.weight.max(1))
                .unwrap_or(100);
            let latency_ms = h_opt.map_or(0.0, |h| h.latency_ms);
            eligible.push((rep.as_str(), weight, latency_ms));
        }
        if eligible.is_empty() {
            return (shard.primary.clone(), false);
        }
        let weights: Vec<u32> = eligible.iter().map(|(_, w, _)| *w).collect();
        let latencies: Vec<f64> = eligible.iter().map(|(_, _, l)| *l).collect();
        let idx = Self::choose_read_index(
            state,
            config,
            &eligible,
            &|item: &(&str, u32, f64)| item.0,
            &weights,
            &latencies,
        )
        .unwrap_or(0);
        (eligible[idx].0.to_string(), true)
    }

    #[allow(clippy::too_many_arguments)]
    async fn send_single_pooled_scatter(
        conns: &mut ConnMap,
        target_addr: &str,
        current_node: Option<&str>,
        in_tx: bool,
        query_bytes: &[u8],
        scatter_timeout: Duration,
        sharding: &Arc<ShardRuntime>,
        session: &Arc<ClientSession>,
        state: &Arc<ServerState>,
        config: &ProxyConfig,
    ) -> Result<SimpleResponseBuf> {
        Self::ensure_conn(conns, target_addr, session, config, state).await?;
        if in_tx {
            Self::join_sharded_tx(
                target_addr,
                false,
                current_node,
                false,
                sharding,
                conns,
                session,
                state,
                config,
            )
            .await?;
        }
        let max_b = state.limits.max_backend_frame_bytes;
        let bc = conns.get_mut(target_addr).ok_or_else(|| {
            ProxyError::Connection(format!("missing connection for shard {target_addr}"))
        })?;
        if let Err(e) = bc.stream.write_all(query_bytes).await {
            conns.remove(target_addr);
            return Err(ProxyError::Network(format!(
                "scatter shard write error: {e}"
            )));
        }
        match Self::read_complete_simple_response(
            &mut bc.stream,
            &mut bc.response_buf,
            max_b,
            Some(scatter_timeout),
        )
        .await
        {
            Ok(resp) => Ok(resp),
            Err(e) => {
                conns.remove(target_addr);
                Err(e)
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn exec_pooled_scatter(
        conns: &mut ConnMap,
        current_node: Option<&str>,
        shard_indices: &[usize],
        scatter_plan: &ScatterPlan,
        snap: &crate::sharding::map::ShardMapSnapshot,
        in_tx: bool,
        sharding: &Arc<ShardRuntime>,
        session: &Arc<ClientSession>,
        state: &Arc<ServerState>,
        config: &ProxyConfig,
    ) -> (
        std::result::Result<MergedQueryResult, (&'static str, String)>,
        usize,
    ) {
        let scatter_timeout = Duration::from_millis(sharding.config.max_scatter_wait_ms.max(50));
        let max_b = state.limits.max_backend_frame_bytes;
        let max_mem = sharding.config.max_merge_memory_bytes;
        let forward_hdb = config.pool.forward_hdb_params;
        let query_frame = crate::protocol::QueryMessage {
            query: scatter_plan.shard_sql.clone(),
        }
        .encode()
        .encode();
        let query_bytes: &[u8] = query_frame.as_ref();

        #[derive(Clone)]
        struct ScatterTarget {
            shard_id: String,
            primary_addr: String,
            exec_addr: String,
            offloaded: bool,
        }

        let mut outcomes: Vec<(String, std::result::Result<QueryResult, String>)> =
            Vec::with_capacity(shard_indices.len());
        let mut parallel_targets: Vec<ScatterTarget> = Vec::with_capacity(shard_indices.len());
        let mut overflow_targets: Vec<ScatterTarget> = Vec::new();
        let mut seen_exec_addrs = std::collections::HashSet::with_capacity(shard_indices.len());

        for &idx in shard_indices {
            let Some(s) = snap.shards.get(idx) else {
                continue;
            };
            let (mut exec_addr, mut offloaded) =
                Self::select_shard_read_target(s, false, in_tx, session, state, config, sharding)
                    .await;
            if let Err(e) = Self::ensure_conn(conns, &exec_addr, session, config, state).await {
                if offloaded && exec_addr != s.primary {
                    offloaded = false;
                    exec_addr = s.primary.clone();
                    if let Err(e2) =
                        Self::ensure_conn(conns, &exec_addr, session, config, state).await
                    {
                        outcomes.push((s.id.clone(), Err(e2.to_string())));
                        continue;
                    }
                } else {
                    outcomes.push((s.id.clone(), Err(e.to_string())));
                    continue;
                }
            }
            if in_tx {
                if let Err(e) = Self::join_sharded_tx(
                    &exec_addr,
                    false,
                    current_node,
                    false,
                    sharding,
                    conns,
                    session,
                    state,
                    config,
                )
                .await
                {
                    outcomes.push((s.id.clone(), Err(e.to_string())));
                    continue;
                }
            }
            let item = ScatterTarget {
                shard_id: s.id.clone(),
                primary_addr: s.primary.clone(),
                exec_addr: exec_addr.clone(),
                offloaded,
            };
            if seen_exec_addrs.insert(exec_addr) {
                parallel_targets.push(item);
            } else {
                overflow_targets.push(item);
            }
        }

        let mut raw_results: Vec<(ScatterTarget, Result<SimpleResponseBuf>)> =
            Vec::with_capacity(parallel_targets.len() + overflow_targets.len());
        if !parallel_targets.is_empty() {
            let mut refs: Vec<(ScatterTarget, &mut BackendConn)> =
                Vec::with_capacity(parallel_targets.len());
            {
                let mut by_addr: HashMap<String, &mut BackendConn> = conns
                    .iter_mut()
                    .filter(|(a, _)| parallel_targets.iter().any(|t| t.exec_addr == **a))
                    .map(|(a, bc)| (a.clone(), bc))
                    .collect();
                for target in &parallel_targets {
                    if let Some(bc) = by_addr.remove(&target.exec_addr) {
                        refs.push((target.clone(), bc));
                    }
                }
            }
            let futs: Vec<_> = refs
                .into_iter()
                .map(|(target, bc)| async move {
                    let io_res = match bc.stream.write_all(query_bytes).await {
                        Ok(()) => {
                            Self::read_complete_simple_response(
                                &mut bc.stream,
                                &mut bc.response_buf,
                                max_b,
                                Some(scatter_timeout),
                            )
                            .await
                        }
                        Err(e) => Err(ProxyError::Network(format!(
                            "scatter shard write error: {e}"
                        ))),
                    };
                    (target, io_res)
                })
                .collect();
            raw_results.extend(join_all_futures(futs).await);
        }

        for target in overflow_targets {
            let io_res = Self::send_single_pooled_scatter(
                conns,
                &target.exec_addr,
                current_node,
                in_tx,
                query_bytes,
                scatter_timeout,
                sharding,
                session,
                state,
                config,
            )
            .await;
            raw_results.push((target, io_res));
        }

        let mut offloaded_count = 0usize;
        for (target, io_res) in raw_results {
            let shard_id = target.shard_id;
            let primary_addr = target.primary_addr;
            let exec_addr = target.exec_addr;
            let offloaded = target.offloaded;
            let (final_addr, final_offloaded, final_res) = match io_res {
                Ok(resp) => (exec_addr, offloaded, Ok(resp)),
                Err(err) => {
                    conns.remove(&exec_addr);
                    if offloaded && exec_addr != primary_addr {
                        let fb = Self::send_single_pooled_scatter(
                            conns,
                            &primary_addr,
                            current_node,
                            in_tx,
                            query_bytes,
                            scatter_timeout,
                            sharding,
                            session,
                            state,
                            config,
                        )
                        .await;
                        (primary_addr, false, fb)
                    } else {
                        (exec_addr, offloaded, Err(err))
                    }
                }
            };
            match final_res {
                Ok(resp) => {
                    Self::observe_shard_wire_frames(
                        &resp.raw,
                        &final_addr,
                        state,
                        sharding,
                        forward_hdb,
                    );
                    let decoded = decode_wire_simple_query_result(&resp.raw, max_mem);
                    if let Err(ref msg) = decoded {
                        if msg.starts_with("53200:") {
                            return (Err(("53200", msg.clone())), offloaded_count);
                        }
                    }
                    if final_offloaded && decoded.is_ok() {
                        offloaded_count += 1;
                    }
                    outcomes.push((shard_id, decoded));
                }
                Err(e) => {
                    outcomes.push((shard_id, Err(e.to_string())));
                }
            }
        }

        (
            merge_shard_results(
                scatter_plan,
                outcomes,
                sharding.config.partial_results,
                max_mem,
            ),
            offloaded_count,
        )
    }

    fn collect_shard_primary_addrs(
        snap: &crate::sharding::map::ShardMapSnapshot,
        shard_indices: &[usize],
    ) -> Vec<String> {
        let mut addrs = Vec::with_capacity(shard_indices.len());
        for &idx in shard_indices {
            if let Some(s) = snap.shards.get(idx) {
                if !addrs.iter().any(|a| a == &s.primary) {
                    addrs.push(s.primary.clone());
                }
            }
        }
        addrs
    }

    /// Execute broadcast write futures in canonical shard order (`addrs[0]`
    /// first, then remaining shards concurrently) so concurrent `SHARD REFERENCE`
    /// transactions cannot enter cross-shard distributed lock cycles.
    async fn execute_broadcast_ordered<F>(futs: Vec<F>) -> Result<Vec<(String, SimpleResponseBuf)>>
    where
        F: std::future::Future<Output = Result<(String, SimpleResponseBuf)>>,
    {
        let mut boxed: Vec<std::pin::Pin<Box<F>>> = futs.into_iter().map(Box::pin).collect();
        let mut results = Vec::with_capacity(boxed.len());
        if !boxed.is_empty() {
            let lead_fut = boxed.remove(0);
            let lead_res = lead_fut.await?;
            let lead_had_err = lead_res.1.had_error;
            results.push(lead_res);
            if !lead_had_err && !boxed.is_empty() {
                for res in join_all_futures(boxed).await {
                    results.push(res?);
                }
            }
        }
        Ok(results)
    }

    #[allow(clippy::too_many_arguments)]
    async fn exec_pooled_broadcast_simple(
        client: &mut ClientStream,
        conns: &mut ConnMap,
        current_node: Option<&str>,
        shard_indices: &[usize],
        raw_sql: &str,
        set_broadcaster_guc: bool,
        is_reference_broadcast: bool,
        in_tx: bool,
        sharding: &Arc<ShardRuntime>,
        session: &Arc<ClientSession>,
        state: &Arc<ServerState>,
        config: &ProxyConfig,
    ) -> Result<Option<(Option<String>, u64)>> {
        let snap = sharding.map.snapshot();
        let addrs = Self::collect_shard_primary_addrs(&snap, shard_indices);
        if addrs.is_empty() {
            return Ok(None);
        }
        for addr in &addrs {
            Self::ensure_conn(conns, addr, session, config, state).await?;
            if in_tx {
                if let Err(ProxyError::Protocol(msg)) = Self::join_sharded_tx(
                    addr,
                    true,
                    current_node,
                    is_reference_broadcast,
                    sharding,
                    conns,
                    session,
                    state,
                    config,
                )
                .await
                {
                    let sent =
                        Self::write_statement_refusal(client, session, "0A000", &msg).await?;
                    return Ok(Some((None, sent)));
                }
            }
        }

        let max_b = state.limits.max_backend_frame_bytes;
        let read_to = state.limits.backend_read_timeout;
        let query_frame = crate::protocol::QueryMessage {
            query: raw_sql.to_string(),
        }
        .encode()
        .encode();
        let guc_ref_already: std::collections::HashSet<String> = if in_tx && set_broadcaster_guc {
            session.sharded_tx_ref_guc.lock().clone()
        } else {
            Default::default()
        };

        let mut refs: Vec<(String, &mut BackendConn)> = Vec::with_capacity(addrs.len());
        {
            let mut by_addr: HashMap<String, &mut BackendConn> = conns
                .iter_mut()
                .filter(|(a, _)| addrs.iter().any(|t| t == *a))
                .map(|(a, bc)| (a.clone(), bc))
                .collect();
            for addr in &addrs {
                if let Some(bc) = by_addr.remove(addr) {
                    refs.push((addr.clone(), bc));
                }
            }
        }

        let futs: Vec<_> = refs
            .into_iter()
            .map(|(addr, bc)| {
                let query_bytes: &[u8] = query_frame.as_ref();
                let need_guc = set_broadcaster_guc && (!in_tx || !guc_ref_already.contains(&addr));
                async move {
                    if need_guc {
                        if in_tx {
                            let set_f = crate::protocol::QueryMessage {
                                query: "SET LOCAL hdb.reference_broadcast = 'on'".to_string(),
                            }
                            .encode()
                            .encode();
                            bc.stream.write_all(&set_f).await.map_err(|e| {
                                ProxyError::Network(format!("shard GUC write error: {e}"))
                            })?;
                            let _ = Self::read_complete_simple_response(
                                &mut bc.stream,
                                &mut bc.response_buf,
                                max_b,
                                Some(read_to),
                            )
                            .await?;
                        } else {
                            let mut prep = crate::protocol::QueryMessage {
                                query: "BEGIN".to_string(),
                            }
                            .encode()
                            .encode();
                            prep.extend_from_slice(
                                &crate::protocol::QueryMessage {
                                    query: "SET LOCAL hdb.reference_broadcast = 'on'".to_string(),
                                }
                                .encode()
                                .encode(),
                            );
                            bc.stream.write_all(&prep).await.map_err(|e| {
                                ProxyError::Network(format!("shard BEGIN+GUC write error: {e}"))
                            })?;
                            let _ = Self::read_complete_simple_response(
                                &mut bc.stream,
                                &mut bc.response_buf,
                                max_b,
                                Some(read_to),
                            )
                            .await?;
                            let _ = Self::read_complete_simple_response(
                                &mut bc.stream,
                                &mut bc.response_buf,
                                max_b,
                                Some(read_to),
                            )
                            .await?;
                        }
                    }

                    bc.stream.write_all(query_bytes).await.map_err(|e| {
                        ProxyError::Network(format!("shard broadcast write error: {e}"))
                    })?;
                    let resp = Self::read_complete_simple_response(
                        &mut bc.stream,
                        &mut bc.response_buf,
                        max_b,
                        Some(read_to),
                    )
                    .await?;

                    if need_guc && !in_tx {
                        let fin_sql = if resp.had_error { "ROLLBACK" } else { "COMMIT" };
                        let fin_f = crate::protocol::QueryMessage {
                            query: fin_sql.to_string(),
                        }
                        .encode()
                        .encode();
                        bc.stream.write_all(&fin_f).await.map_err(|e| {
                            ProxyError::Network(format!("shard COMMIT write error: {e}"))
                        })?;
                        let _ = Self::read_complete_simple_response(
                            &mut bc.stream,
                            &mut bc.response_buf,
                            max_b,
                            Some(read_to),
                        )
                        .await?;
                    }
                    Ok::<(String, SimpleResponseBuf), ProxyError>((addr, resp))
                }
            })
            .collect();

        let results = Self::execute_broadcast_ordered(futs).await?;
        let lead_addr = addrs[0].clone();
        let mut total_rows = 0u64;
        let mut first_err: Option<(Vec<u8>, bool, u8)> = None;
        let mut any_error = false;
        let forward_hdb = config.pool.forward_hdb_params;
        for (addr, resp) in results {
            let has_hdb =
                Self::observe_shard_wire_frames(&resp.raw, &addr, state, sharding, forward_hdb);
            if resp.had_error {
                any_error = true;
                if first_err.is_none() {
                    let st = if in_tx { b'E' } else { b'I' };
                    first_err = Some((resp.raw, has_hdb, st));
                }
            } else {
                total_rows =
                    total_rows.saturating_add(Self::extract_command_complete_rows(&resp.raw));
            }
        }
        if in_tx && set_broadcaster_guc && !any_error {
            let mut g = session.sharded_tx_ref_guc.lock();
            for addr in &addrs {
                g.insert(addr.clone());
            }
        }
        if let Some((mut raw_err, has_hdb, rfq_st)) = first_err {
            Self::rewrite_trailing_rfq(&mut raw_err, rfq_st);
            Self::note_ready_for_query(session, rfq_st, true);
            let filtered = Self::filter_hdb_parameter_frames(&raw_err, !has_hdb);
            let bytes = filtered.as_ref();
            client
                .write_all(bytes)
                .await
                .map_err(|e| ProxyError::Network(format!("Client write error: {e}")))?;
            return Ok(Some((Some(lead_addr), bytes.len() as u64)));
        }

        if !is_reference_broadcast {
            sharding.invalidate_caches();
            Self::sync_ddl_table_columns(raw_sql, sharding);
        }
        let rfq_st = if in_tx { b'T' } else { b'I' };
        Self::note_ready_for_query(session, rfq_st, false);
        let tag = Self::infer_write_command_tag(raw_sql, total_rows);
        let wire = Self::encode_tag_and_rfq(&tag, rfq_st);
        client
            .write_all(&wire)
            .await
            .map_err(|e| ProxyError::Network(format!("Client write error: {e}")))?;
        Ok(Some((Some(lead_addr), wire.len() as u64)))
    }

    #[allow(clippy::too_many_arguments)]
    async fn exec_pooled_broadcast_extended(
        client: &mut ClientStream,
        conns: &mut ConnMap,
        current_node: Option<&str>,
        shard_indices: &[usize],
        ext: &ExtBatch<'_>,
        registry: &HashMap<String, bytes::Bytes>,
        bound_stmt_name: Option<&str>,
        set_broadcaster_guc: bool,
        is_reference_broadcast: bool,
        in_tx: bool,
        sharding: &Arc<ShardRuntime>,
        session: &Arc<ClientSession>,
        state: &Arc<ServerState>,
        config: &ProxyConfig,
        parsed_sql: Option<&str>,
    ) -> Result<ShardedExtOutcome> {
        let snap = sharding.map.snapshot();
        let addrs = Self::collect_shard_primary_addrs(&snap, shard_indices);
        if addrs.is_empty() {
            return Ok(ShardedExtOutcome::NotApplicable);
        }
        for addr in &addrs {
            Self::ensure_conn(conns, addr, session, config, state).await?;
            if in_tx {
                if let Err(ProxyError::Protocol(msg)) = Self::join_sharded_tx(
                    addr,
                    true,
                    current_node,
                    is_reference_broadcast,
                    sharding,
                    conns,
                    session,
                    state,
                    config,
                )
                .await
                {
                    let mut wire = Self::create_error_response("0A000", &msg);
                    wire.extend_from_slice(&Self::create_ready_for_query(
                        session.last_rfq_status.load(Ordering::Relaxed),
                    ));
                    client
                        .write_all(&wire)
                        .await
                        .map_err(|e| ProxyError::Network(format!("Client write error: {e}")))?;
                    return Ok(ShardedExtOutcome::Handled((None, wire.len() as u64)));
                }
            }
        }

        let need_reprepare = bound_stmt_name
            .filter(|s| !s.is_empty() && !ext.defines.iter().any(|d| d == *s))
            .and_then(|st| registry.get(st).map(|b| (st.to_string(), b.as_ref())));
        let guc_ref_already: std::collections::HashSet<String> = if in_tx && set_broadcaster_guc {
            session.sharded_tx_ref_guc.lock().clone()
        } else {
            Default::default()
        };
        let max_b = state.limits.max_backend_frame_bytes;
        let read_to = state.limits.backend_read_timeout;
        let reprep_to = state.limits.reprepare_timeout;
        let forward_hdb = config.pool.forward_hdb_params;

        let mut refs: Vec<(String, &mut BackendConn)> = Vec::with_capacity(addrs.len());
        {
            let mut by_addr: HashMap<String, &mut BackendConn> = conns
                .iter_mut()
                .filter(|(a, _)| addrs.iter().any(|t| t == *a))
                .map(|(a, bc)| (a.clone(), bc))
                .collect();
            for addr in &addrs {
                if let Some(bc) = by_addr.remove(addr) {
                    refs.push((addr.clone(), bc));
                }
            }
        }

        let futs: Vec<_> = refs
            .into_iter()
            .map(|(addr, bc)| {
                let need_guc = set_broadcaster_guc && (!in_tx || !guc_ref_already.contains(&addr));
                let rep = &need_reprepare;
                let reparked = ext.reparked;
                let batch_bytes = ext.batch;
                let defines = ext.defines;
                async move {
                    if let Some((st_name, parse_bytes)) = rep {
                        if bc.stale.remove(st_name) {
                            Self::close_statement(&mut bc.stream, st_name, reprep_to, max_b)
                                .await?;
                        }
                        if !bc.prepared.contains(st_name) {
                            Self::reprepare_statement(
                                &mut bc.stream,
                                parse_bytes,
                                reprep_to,
                                max_b,
                            )
                            .await?;
                            bc.prepared.insert(st_name.clone());
                        }
                    }
                    if let Some((parse_msg, sig)) = reparked {
                        if bc.unnamed_sig.as_deref() != Some(sig.as_ref()) {
                            match Self::prepare_out_of_band(
                                &mut bc.stream,
                                parse_msg,
                                reprep_to,
                                max_b,
                            )
                            .await?
                            {
                                OutOfBand::Prepared { .. } => {
                                    bc.unnamed_sig = Some(sig.clone());
                                    bc.unnamed_untracked = false;
                                }
                                OutOfBand::Refused { reply, status } => {
                                    bc.unnamed_sig = None;
                                    return Ok::<_, ProxyError>((
                                        addr,
                                        SimpleResponseBuf {
                                            raw: reply,
                                            had_error: true,
                                            yield_for_copy: false,
                                            ready_status: status,
                                        },
                                    ));
                                }
                            }
                        }
                    }
                    if need_guc {
                        if in_tx {
                            let set_f = crate::protocol::QueryMessage {
                                query: "SET LOCAL hdb.reference_broadcast = 'on'".to_string(),
                            }
                            .encode()
                            .encode();
                            bc.stream.write_all(&set_f).await.map_err(|e| {
                                ProxyError::Network(format!("shard GUC write error: {e}"))
                            })?;
                            let _ = Self::read_complete_simple_response(
                                &mut bc.stream,
                                &mut bc.response_buf,
                                max_b,
                                Some(read_to),
                            )
                            .await?;
                        } else {
                            let mut prep = crate::protocol::QueryMessage {
                                query: "BEGIN".to_string(),
                            }
                            .encode()
                            .encode();
                            prep.extend_from_slice(
                                &crate::protocol::QueryMessage {
                                    query: "SET LOCAL hdb.reference_broadcast = 'on'".to_string(),
                                }
                                .encode()
                                .encode(),
                            );
                            bc.stream.write_all(&prep).await.map_err(|e| {
                                ProxyError::Network(format!("shard BEGIN+GUC write error: {e}"))
                            })?;
                            let _ = Self::read_complete_simple_response(
                                &mut bc.stream,
                                &mut bc.response_buf,
                                max_b,
                                Some(read_to),
                            )
                            .await?;
                            let _ = Self::read_complete_simple_response(
                                &mut bc.stream,
                                &mut bc.response_buf,
                                max_b,
                                Some(read_to),
                            )
                            .await?;
                        }
                    }

                    bc.stream.write_all(batch_bytes).await.map_err(|e| {
                        ProxyError::Network(format!("shard ext broadcast write error: {e}"))
                    })?;
                    let resp = Self::read_complete_simple_response(
                        &mut bc.stream,
                        &mut bc.response_buf,
                        max_b,
                        Some(read_to),
                    )
                    .await?;
                    if !resp.had_error {
                        for d in defines {
                            bc.prepared.insert(d.clone());
                        }
                    }
                    if need_guc && !in_tx {
                        let fin_sql = if resp.had_error { "ROLLBACK" } else { "COMMIT" };
                        let fin_f = crate::protocol::QueryMessage {
                            query: fin_sql.to_string(),
                        }
                        .encode()
                        .encode();
                        bc.stream.write_all(&fin_f).await.map_err(|e| {
                            ProxyError::Network(format!("shard COMMIT write error: {e}"))
                        })?;
                        let _ = Self::read_complete_simple_response(
                            &mut bc.stream,
                            &mut bc.response_buf,
                            max_b,
                            Some(read_to),
                        )
                        .await?;
                    }
                    Ok::<(String, SimpleResponseBuf), ProxyError>((addr, resp))
                }
            })
            .collect();

        let results = Self::execute_broadcast_ordered(futs).await?;
        let lead_addr = addrs[0].clone();
        let mut first_ok: Option<(Vec<u8>, bool, u8)> = None;
        let mut first_err: Option<(Vec<u8>, bool, u8)> = None;
        for (addr, resp) in results {
            let has_hdb =
                Self::observe_shard_wire_frames(&resp.raw, &addr, state, sharding, forward_hdb);
            let client_rfq = if !in_tx && set_broadcaster_guc {
                b'I'
            } else {
                resp.ready_status
            };
            if resp.had_error {
                if first_err.is_none() {
                    first_err = Some((resp.raw, has_hdb, client_rfq));
                }
            } else if first_ok.is_none() {
                first_ok = Some((resp.raw, has_hdb, client_rfq));
            }
        }
        if in_tx && set_broadcaster_guc && first_err.is_none() {
            let mut g = session.sharded_tx_ref_guc.lock();
            for addr in &addrs {
                g.insert(addr.clone());
            }
        }
        if let Some((mut raw_err, has_hdb, rfq_st)) = first_err {
            Self::rewrite_trailing_rfq(&mut raw_err, rfq_st);
            Self::note_ready_for_query(session, rfq_st, true);
            let filtered = Self::filter_hdb_parameter_frames(&raw_err, !has_hdb);
            let out = filtered.as_ref();
            client
                .write_all(out)
                .await
                .map_err(|e| ProxyError::Network(format!("Client write error: {e}")))?;
            return Ok(ShardedExtOutcome::Handled((
                Some(lead_addr),
                out.len() as u64,
            )));
        }

        if !is_reference_broadcast {
            sharding.invalidate_caches();
            if let Some(s) = parsed_sql {
                Self::sync_ddl_table_columns(s, sharding);
            }
        }
        let (mut raw_ok, has_hdb, rfq_st) = first_ok.expect("non-empty broadcast shards");
        Self::rewrite_trailing_rfq(&mut raw_ok, rfq_st);
        Self::note_ready_for_query(session, rfq_st, false);
        let filtered = Self::filter_hdb_parameter_frames(&raw_ok, !has_hdb);
        let out = filtered.as_ref();
        client
            .write_all(out)
            .await
            .map_err(|e| ProxyError::Network(format!("Client write error: {e}")))?;
        Ok(ShardedExtOutcome::Handled((
            Some(lead_addr),
            out.len() as u64,
        )))
    }

    fn build_ext_tx_end_reply(
        frames: &[(u8, &[u8])],
        simple_wire: &[u8],
        is_commit: bool,
        wait_ready: bool,
    ) -> Vec<u8> {
        let mut out = Vec::with_capacity(64);
        let mut had_error = false;
        let mut pos = 0usize;
        while pos + 5 <= simple_wire.len() {
            let len = u32::from_be_bytes([
                simple_wire[pos + 1],
                simple_wire[pos + 2],
                simple_wire[pos + 3],
                simple_wire[pos + 4],
            ]) as usize;
            let total = len + 1;
            if pos + total > simple_wire.len() {
                break;
            }
            if simple_wire[pos] == b'E' {
                had_error = true;
                out.extend_from_slice(&simple_wire[pos..pos + total]);
                break;
            }
            pos += total;
        }
        if !had_error {
            let tag = if is_commit { "COMMIT" } else { "ROLLBACK" };
            for (tag_byte, _) in frames {
                match *tag_byte {
                    b'P' => out.extend_from_slice(
                        &Message::new(MessageType::ParseComplete, BytesMut::new()).encode(),
                    ),
                    b'B' => out.extend_from_slice(
                        &Message::new(MessageType::BindComplete, BytesMut::new()).encode(),
                    ),
                    b'C' => out.extend_from_slice(
                        &Message::new(MessageType::CloseComplete, BytesMut::new()).encode(),
                    ),
                    b'D' => out.extend_from_slice(
                        &Message::new(MessageType::NoData, BytesMut::new()).encode(),
                    ),
                    b'E' => {
                        let mut cc = BytesMut::from(tag.as_bytes());
                        cc.put_u8(0);
                        out.extend_from_slice(
                            &Message::new(MessageType::CommandComplete, cc).encode(),
                        );
                    }
                    _ => {}
                }
            }
        }
        if wait_ready {
            out.extend_from_slice(&Self::create_ready_for_query(b'I'));
        }
        out
    }

    fn observe_shard_wire_frames(
        raw: &[u8],
        target_addr: &str,
        state: &Arc<ServerState>,
        sharding: &Arc<ShardRuntime>,
        forward_hdb: bool,
    ) -> bool {
        let mut has_hdb = false;
        let mut pos = 0usize;
        while pos + 5 <= raw.len() {
            let len = u32::from_be_bytes([raw[pos + 1], raw[pos + 2], raw[pos + 3], raw[pos + 4]])
                as usize;
            let total = len + 1;
            if pos + total > raw.len() {
                break;
            }
            let frame = &raw[pos..pos + total];
            match frame[0] {
                b'S' => {
                    Self::note_parameter_status(state, target_addr, frame);
                    if !forward_hdb && Self::is_hdb_parameter_status(frame) {
                        has_hdb = true;
                    }
                }
                b'E' => {
                    Self::note_shard_routing_error(&state.metrics.policy, frame);
                    if let Some(err) = parse_shard_error_fields(&frame[5..]) {
                        let _ = sharding.map.record_backend_error(&err);
                        match &err {
                            ShardBackendError::SlotRefused { .. } => {
                                sharding
                                    .metrics
                                    .hd001_retries_total
                                    .fetch_add(1, Ordering::Relaxed);
                                sharding.invalidate_caches();
                            }
                            ShardBackendError::PinMismatch { .. } => {
                                sharding
                                    .metrics
                                    .hd002_retries_total
                                    .fetch_add(1, Ordering::Relaxed);
                                sharding.invalidate_caches();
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
        has_hdb
    }

    fn extract_command_complete_rows(raw: &[u8]) -> u64 {
        let mut total_rows = 0u64;
        let mut pos = 0usize;
        while pos + 5 <= raw.len() {
            let len = u32::from_be_bytes([raw[pos + 1], raw[pos + 2], raw[pos + 3], raw[pos + 4]])
                as usize;
            let total = len + 1;
            if pos + total > raw.len() {
                break;
            }
            if raw[pos] == b'C' {
                let tag = std::str::from_utf8(&raw[pos + 5..pos + total])
                    .unwrap_or("")
                    .trim_end_matches('\0');
                total_rows = total_rows.saturating_add(parse_affected_rows(tag));
            }
            pos += total;
        }
        total_rows
    }

    fn rewrite_trailing_rfq(raw: &mut [u8], status: u8) {
        let n = raw.len();
        if n >= 6 && raw[n - 6] == b'Z' && raw[n - 5..n - 1] == [0, 0, 0, 5] {
            raw[n - 1] = status;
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
