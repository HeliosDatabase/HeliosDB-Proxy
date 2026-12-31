//! Sharded query & Extended-protocol execution helpers for `ProxyServer` (`PX-W09` `S1`–`S4`).
//!
//! Every entry point is marked `#[cold]` and `#[inline(never)]` so LLVM keeps it
//! out of line from the unsharded relay hot path, preserving zero regression on
//! unsharded throughput and latency benchmarks.

use super::*;
use crate::backend::decode_wire_simple_query_result;
use crate::catalog::unsupported::error_sqlstate;
use crate::config::TwoPhaseCommitMode;
use crate::server::relay::OutOfBand;
use crate::sharding::copy_split::{
    build_shard_copy_sql, extract_copy_error_line, parse_copy_format, CopyFormat, ShardRowMap,
    StreamingCopyConfig, StreamingCopySplitter, COPY_STREAM_FLUSH_BYTES, PG_BINARY_COPY_TRAILER,
};
use crate::sharding::extractor::{
    columnless_write_needs_schema, format_explain_shard_lines, is_reset_or_discard_all,
    is_show_helios_tenant, parse_alter_or_drop_table, parse_create_table_columns, parse_cursor_op,
    parse_declare_cursor, parse_explain_shard, parse_pg_bind_payload, parse_pg_bind_result_formats,
    parse_pg_parse_payload, parse_set_helios_shard_scoped, parse_set_helios_tenant_scoped,
    substitute_pg_binds_typed, writes_in_with,
};
use crate::sharding::map::{parse_hd001_epoch, parse_hd001_redirect, ShardGroupState};
use crate::sharding::merge::{
    encode_row_description_frame, validate_result_formats, MergedQueryResult,
};
use crate::sharding::stream_merge::{
    stream_merge_shards, PgWireRowSink, PgWireShardStream, PrimedWireState, ShardRowSource,
    ShardStreamError, StreamMergeStats, VecRowSource,
};
use crate::sharding::write_coord::{
    commit_streamed_copy_shards, connect_copy_shard, copy_to_shards, drain_until_copy_in,
    drain_until_rfq, drain_until_rfq_with_where, end_prepared_sql, join_all_futures,
    parse_affected_rows, prepare_hint, unconfirmed_commit, with_stored_parts,
    CommittingTransaction,
};
use crate::sharding::{
    build_per_shard_inserts_with_suffix, parse_shard_error_fields, renumber_shard_insert_params,
    split_copy_rows_by_shard_with_mode, BindValue, CopySplitTarget, HandoverWaitOutcome,
    Hd001Reason, RoutePlan, RouteReason, ScatterPlan, ShardBackendError, ShardParamStmt,
    ShardRuntime, ShardWriteOutcome, TwoPhaseFaultPoint,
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

/// Unified handle over a client session's cross-shard transaction state so
/// single-shard writes, broadcast writes, split `INSERT`, and split `COPY`
/// all participate in the same client transaction object.
pub(super) struct ShardedTx<'a> {
    session: &'a Arc<ClientSession>,
}

impl<'a> ShardedTx<'a> {
    #[inline]
    pub(super) fn new(session: &'a Arc<ClientSession>) -> Self {
        Self { session }
    }

    pub(super) fn clear(&self) {
        self.session.sharded_tx_clear();
    }

    pub(super) fn clear_if_idle(&self, in_tx: bool) {
        self.session.sharded_tx_clear_if_idle(in_tx);
    }

    pub(super) fn participants(&self) -> Vec<(String, ShardUse)> {
        self.session.sharded_tx_participants().clone()
    }

    /// Execute per-shard split `INSERT` statements (optionally parameterized with raw
    /// binary/text bind frames) directly on the client's open transaction connections
    /// (`conns`) without opening extra connections or committing early.
    #[cfg(test)]
    #[allow(clippy::too_many_arguments)]
    pub(super) async fn exec_split_insert_in_tx(
        &self,
        built: &[(usize, String, Vec<usize>)],
        snap: &crate::sharding::map::ShardMapSnapshot,
        current_node: Option<&str>,
        sharding: &Arc<ShardRuntime>,
        conns: &mut ConnMap,
        state: &Arc<ServerState>,
        config: &ProxyConfig,
    ) -> std::result::Result<u64, Vec<u8>> {
        let param_built: Vec<(usize, ShardParamStmt)> = built
            .iter()
            .map(|(idx, sql, _)| (*idx, ShardParamStmt::plain(sql.clone())))
            .collect();
        self.exec_split_insert_params_in_tx(
            &param_built,
            snap,
            current_node,
            sharding,
            conns,
            state,
            config,
        )
        .await
        .map(|o| o.total_rows)
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) async fn exec_split_insert_params_in_tx(
        &self,
        built: &[(usize, ShardParamStmt)],
        snap: &crate::sharding::map::ShardMapSnapshot,
        current_node: Option<&str>,
        sharding: &Arc<ShardRuntime>,
        conns: &mut ConnMap,
        state: &Arc<ServerState>,
        config: &ProxyConfig,
    ) -> std::result::Result<ShardWriteOutcome, Vec<u8>> {
        if self.session.last_rfq_status.load(Ordering::Relaxed) == b'E' {
            return Err(ProxyServer::create_error_response(
                "25P02",
                "current transaction is aborted, commands ignored until end of transaction block",
            ));
        }
        let mut targets: Vec<(String, ShardParamStmt)> = Vec::with_capacity(built.len());
        for (idx, stmt) in built {
            let Some(shard) = snap.shards.get(*idx) else {
                ProxyServer::note_ready_for_query(self.session, b'E', true);
                return Err(ProxyServer::create_error_response(
                    "08006",
                    &format!("missing shard metadata for index {idx}"),
                ));
            };
            targets.push((shard.primary.clone(), stmt.clone()));
        }
        for (addr, _) in &targets {
            if let Err((code, msg)) = ProxyServer::join_sharded_tx(
                addr,
                ShardUse::Wrote,
                current_node,
                false,
                sharding,
                conns,
                self.session,
                state,
                config,
            )
            .await
            {
                ProxyServer::note_ready_for_query(self.session, b'E', true);
                return Err(ProxyServer::create_error_response(code, &msg));
            }
        }
        let max_frame = state.limits.max_backend_frame_bytes;
        let read_timeout = state.limits.backend_read_timeout;
        let mut stmt_map: HashMap<&str, &ShardParamStmt> =
            targets.iter().map(|(a, s)| (a.as_str(), s)).collect();
        let running: Vec<_> = conns
            .iter_mut()
            .filter_map(|(addr, conn)| Some((addr.clone(), stmt_map.remove(addr.as_str())?, conn)))
            .map(|(addr, stmt, conn)| async move {
                conn.ran_sharded();
                if !stmt.params.is_empty() {
                    conn.unnamed_destroyed();
                    let wire = ProxyServer::encode_param_exec_batch(stmt);
                    let res = async {
                        conn.stream
                            .write_all(&wire)
                            .await
                            .map_err(|e| ProxyError::Network(format!("write error: {e}")))?;
                        ProxyServer::read_complete_simple_response(
                            &mut conn.stream,
                            &mut conn.response_buf,
                            max_frame,
                            Some(read_timeout),
                        )
                        .await
                    }
                    .await;
                    (addr, res)
                } else {
                    let frame = crate::protocol::QueryMessage {
                        query: stmt.sql.clone(),
                    }
                    .encode()
                    .encode();
                    let res = async {
                        conn.stream
                            .write_all(&frame)
                            .await
                            .map_err(|e| ProxyError::Network(format!("write error: {e}")))?;
                        ProxyServer::read_complete_simple_response(
                            &mut conn.stream,
                            &mut conn.response_buf,
                            max_frame,
                            Some(read_timeout),
                        )
                        .await
                    }
                    .await;
                    (addr, res)
                }
            })
            .collect();
        let replies = join_all_futures(running).await;
        let mut outcome = ShardWriteOutcome::default();
        let mut first_err: Option<Vec<u8>> = None;
        let mut lost_addrs = Vec::new();
        for (addr, res) in replies {
            match res {
                Ok(resp) => {
                    let frames = ProxyServer::walk_batch_frames(&resp.raw);
                    if let Some((_, err)) = frames.iter().find(|(tag, _)| *tag == b'E') {
                        if first_err.is_none() {
                            first_err = Some(
                                Message::new(MessageType::ErrorResponse, BytesMut::from(*err))
                                    .encode()
                                    .to_vec(),
                            );
                        }
                        continue;
                    }
                    for (tag, body) in frames {
                        match tag {
                            b'T' if outcome.row_description.is_none() => {
                                outcome.row_description = Some(
                                    Message::new(MessageType::RowDescription, BytesMut::from(body))
                                        .encode()
                                        .to_vec(),
                                );
                            }
                            b'D' => {
                                outcome.data_rows.push(
                                    Message::new(MessageType::DataRow, BytesMut::from(body))
                                        .encode()
                                        .to_vec(),
                                );
                            }
                            b'C' => {
                                let text = std::str::from_utf8(body)
                                    .unwrap_or("")
                                    .trim_end_matches('\0');
                                outcome.total_rows =
                                    outcome.total_rows.saturating_add(parse_affected_rows(text));
                                if outcome.command_tag.is_none() {
                                    outcome.command_tag = Some(text.to_string());
                                }
                            }
                            _ => {}
                        }
                    }
                }
                Err(e) => {
                    lost_addrs.push(addr.clone());
                    if first_err.is_none() {
                        first_err = Some(ProxyServer::create_error_response(
                            "40001",
                            &format!("the connection to shard {addr} was lost ({e})"),
                        ));
                    }
                }
            }
        }
        for addr in lost_addrs {
            conns.remove(&addr);
        }
        if let Some(err_frame) = first_err {
            ProxyServer::note_ready_for_query(self.session, b'E', true);
            return Err(err_frame);
        }
        ProxyServer::note_ready_for_query(self.session, b'T', false);
        Ok(outcome)
    }

    /// Stream split `COPY ... FROM STDIN` rows directly on the client's open
    /// transaction connections (`conns`) so `ROLLBACK` / `COMMIT` cover all
    /// copied rows atomically.
    #[allow(clippy::too_many_arguments)]
    pub(super) async fn exec_copy_split_in_tx(
        &self,
        table: &str,
        columns: &[String],
        delimiter: char,
        by_shard: &std::collections::BTreeMap<usize, Vec<(usize, String)>>,
        snap: &crate::sharding::map::ShardMapSnapshot,
        current_node: Option<&str>,
        sharding: &Arc<ShardRuntime>,
        conns: &mut ConnMap,
        state: &Arc<ServerState>,
        config: &ProxyConfig,
    ) -> std::result::Result<u64, Vec<u8>> {
        if self.session.last_rfq_status.load(Ordering::Relaxed) == b'E' {
            return Err(ProxyServer::create_error_response(
                "25P02",
                "current transaction is aborted, commands ignored until end of transaction block",
            ));
        }
        let col_list = if columns.is_empty() {
            String::new()
        } else {
            format!(" ({})", columns.join(", "))
        };
        let copy_stmt = if delimiter == '\t' {
            format!("COPY {table}{col_list} FROM STDIN")
        } else {
            format!(
                "COPY {table}{col_list} FROM STDIN WITH (DELIMITER '{}')",
                delimiter.to_string().replace('\'', "''")
            )
        };
        struct CopyShardTarget<'a> {
            sid: &'a str,
            addr: &'a str,
            rows: &'a [(usize, String)],
        }
        let mut targets: Vec<CopyShardTarget<'_>> = Vec::with_capacity(by_shard.len());
        for (&shard_idx, rows) in by_shard {
            let Some(shard) = snap.shards.get(shard_idx) else {
                ProxyServer::note_ready_for_query(self.session, b'E', true);
                return Err(ProxyServer::create_error_response(
                    "08006",
                    &format!("missing shard metadata for index {shard_idx}"),
                ));
            };
            targets.push(CopyShardTarget {
                sid: &shard.id,
                addr: &shard.primary,
                rows,
            });
        }
        for target in &targets {
            if let Err((code, msg)) = ProxyServer::join_sharded_tx(
                target.addr,
                ShardUse::Wrote,
                current_node,
                false,
                sharding,
                conns,
                self.session,
                state,
                config,
            )
            .await
            {
                ProxyServer::note_ready_for_query(self.session, b'E', true);
                return Err(ProxyServer::create_error_response(code, &msg));
            }
        }
        let mut q_body = BytesMut::new();
        q_body.extend_from_slice(copy_stmt.as_bytes());
        q_body.put_u8(0);
        let q_frame = Message::new(MessageType::Query, q_body).encode();
        let copy_done = Message::new(MessageType::CopyDone, BytesMut::new()).encode();

        let mut total_rows = 0u64;
        let mut first_err: Option<(String, String)> = None;
        let mut lost_addrs: Vec<String> = Vec::new();
        for CopyShardTarget { sid, addr, rows } in targets {
            let Some(bc) = conns.get_mut(addr) else {
                lost_addrs.push(addr.to_string());
                if first_err.is_none() {
                    first_err = Some((
                        "40001".to_string(),
                        format!("missing connection for shard {sid} ({addr}) during COPY"),
                    ));
                }
                continue;
            };
            bc.unnamed_destroyed();
            bc.ran_sharded();
            if let Err(e) = bc.stream.write_all(&q_frame).await {
                lost_addrs.push(addr.to_string());
                if first_err.is_none() {
                    first_err = Some(("40001".to_string(), format!("COPY shard {sid}: {e}")));
                }
                continue;
            }
            if let Err((code, msg)) = drain_until_copy_in(&mut bc.stream).await {
                let desynced = code.is_none()
                    || code.as_deref() == Some("08P01")
                    || drain_until_rfq(&mut bc.stream).await.is_err();
                if desynced {
                    lost_addrs.push(addr.to_string());
                }
                if first_err.is_none() {
                    first_err = Some((
                        code.unwrap_or_else(|| "40001".to_string()),
                        format!("COPY shard {sid}: {msg}"),
                    ));
                }
                continue;
            }
            let mut data_buf = String::new();
            for (_, line) in rows {
                data_buf.push_str(line);
                data_buf.push('\n');
            }
            let cd =
                Message::new(MessageType::CopyData, BytesMut::from(data_buf.as_bytes())).encode();
            if let Err(e) = bc.stream.write_all(&cd).await {
                lost_addrs.push(addr.to_string());
                if first_err.is_none() {
                    first_err = Some(("40001".to_string(), format!("COPY shard {sid}: {e}")));
                }
                continue;
            }
            if let Err(e) = bc.stream.write_all(&copy_done).await {
                lost_addrs.push(addr.to_string());
                if first_err.is_none() {
                    first_err = Some(("40001".to_string(), format!("COPY shard {sid}: {e}")));
                }
                continue;
            }
            if let Err(e) = bc.stream.flush().await {
                lost_addrs.push(addr.to_string());
                if first_err.is_none() {
                    first_err = Some(("40001".to_string(), format!("COPY shard {sid}: {e}")));
                }
                continue;
            }
            let first_row = rows.first().map(|r| r.0).unwrap_or(1);
            match drain_until_rfq_with_where(&mut bc.stream).await {
                Ok(tag) => {
                    total_rows = total_rows.saturating_add(parse_affected_rows(&tag));
                }
                Err((code, msg, where_field)) => {
                    if code.is_none() {
                        lost_addrs.push(addr.to_string());
                    }
                    if first_err.is_none() {
                        let mapped = where_field
                            .as_deref()
                            .and_then(extract_copy_error_line)
                            .and_then(|line| {
                                line.checked_sub(1).and_then(|i| rows.get(i).map(|r| r.0))
                            });
                        let loc = match mapped {
                            Some(exact) => format!("at input row {exact}"),
                            None => format!("near input row {first_row}"),
                        };
                        first_err = Some((
                            code.unwrap_or_else(|| "40001".to_string()),
                            format!("COPY shard {sid} {loc}: {msg}"),
                        ));
                    }
                }
            }
        }
        for addr in lost_addrs {
            conns.remove(&addr);
        }
        if let Some((code, msg)) = first_err {
            ProxyServer::note_ready_for_query(self.session, b'E', true);
            return Err(ProxyServer::create_error_response(&code, &msg));
        }
        ProxyServer::note_ready_for_query(self.session, b'T', false);
        Ok(total_rows)
    }
}

impl ProxyServer {
    /// Active sharding runtime handle when `[sharding] enabled = true`, or `None`.
    pub fn sharding_runtime(&self) -> Option<Arc<ShardRuntime>> {
        self.state.sharding.clone()
    }

    #[inline]
    pub(super) fn has_pending_sharded_copy(session: &ClientSession) -> bool {
        session.pending_sharded_copy.lock().is_some()
    }

    async fn sharded_session_tenant(session: &ClientSession) -> Option<String> {
        if let Some(t) = session.tenant.get() {
            return Some(t.id().to_string());
        }
        if let Some(t) = session.tenant_override.lock().clone() {
            return Some(t);
        }
        let vars = session.variables.read().await;
        vars.get("helios.tenant")
            .or_else(|| vars.get("app.tenant_id"))
            .or_else(|| vars.get("tenant_id"))
            .cloned()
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
        let cfgs = Self::shard_logins(&[0], user, pass, db, sharding, state, config);
        let Some((_, mut bcfg)) = cfgs.into_values().next() else {
            return;
        };
        bcfg.connect_timeout = std::time::Duration::from_millis(2000);
        bcfg.query_timeout = std::time::Duration::from_millis(2000);
        let tls_name = config.node_tls_sni(&bcfg.address());
        let Ok(mut client) = crate::backend::BackendClient::connect_with_sni(&bcfg, tls_name).await
        else {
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

    /// Answer the statements that only concern the sharding of this session,
    /// and return the bytes sent: `EXPLAIN SHARD`, `SET` and `RESET
    /// helios.shard`, and `SET`, `RESET` and `SHOW helios.tenant`. No backend
    /// sees them, so no rewrite rule or tenant filter applies.
    #[cold]
    #[inline(never)]
    pub(super) async fn answer_shard_setting(
        client: &mut ClientStream,
        raw_sql: &str,
        sharding: &Arc<ShardRuntime>,
        session: &Arc<ClientSession>,
        _config: &ProxyConfig,
    ) -> Result<Option<u64>> {
        if crate::protocol::contains_ci(raw_sql, "shard") {
            if let Some(inner_sql) = parse_explain_shard(raw_sql) {
                let tenant = Self::sharded_session_tenant(session).await;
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
                return Ok(Some(wire.len() as u64));
            }

            if let Some((is_local, res)) = parse_set_helios_shard_scoped(raw_sql) {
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
                            return Ok(Some(sent));
                        }
                        let mut wire = Vec::new();
                        if is_local && !session.in_transaction.load(Ordering::Relaxed) {
                            wire.extend_from_slice(&Self::create_notice_response(
                                "25P01",
                                "SET LOCAL can only be used in transaction blocks",
                            ));
                        } else {
                            if is_local {
                                let prev = session.shard_override.lock().clone();
                                sharding.with_session_extras_mut(session, |extras| {
                                    if extras.saved_shard_override.is_none() {
                                        extras.saved_shard_override = Some(prev);
                                    }
                                });
                            }
                            *session.shard_override.lock() = Some(val);
                        }
                        wire.extend_from_slice(&Self::encode_tag_and_rfq(
                            "SET",
                            session.last_rfq_status.load(Ordering::Relaxed),
                        ));
                        client
                            .write_all(&wire)
                            .await
                            .map_err(|e| ProxyError::Network(format!("Client write error: {e}")))?;
                        return Ok(Some(wire.len() as u64));
                    }
                    Ok(None) => {
                        let mut wire = Vec::new();
                        if is_local && !session.in_transaction.load(Ordering::Relaxed) {
                            wire.extend_from_slice(&Self::create_notice_response(
                                "25P01",
                                "SET LOCAL can only be used in transaction blocks",
                            ));
                        } else {
                            if is_local {
                                let prev = session.shard_override.lock().clone();
                                sharding.with_session_extras_mut(session, |extras| {
                                    if extras.saved_shard_override.is_none() {
                                        extras.saved_shard_override = Some(prev);
                                    }
                                });
                            }
                            *session.shard_override.lock() = None;
                        }
                        wire.extend_from_slice(&Self::encode_tag_and_rfq(
                            if is_reset { "RESET" } else { "SET" },
                            session.last_rfq_status.load(Ordering::Relaxed),
                        ));
                        client
                            .write_all(&wire)
                            .await
                            .map_err(|e| ProxyError::Network(format!("Client write error: {e}")))?;
                        return Ok(Some(wire.len() as u64));
                    }
                    Err(msg) => {
                        let sent =
                            Self::write_statement_refusal(client, session, "22023", &msg).await?;
                        return Ok(Some(sent));
                    }
                }
            }
        }

        if is_show_helios_tenant(raw_sql) {
            let tenant = Self::sharded_session_tenant(session).await;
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
            return Ok(Some(wire.len() as u64));
        }
        if let Some((is_local, new_tenant)) = parse_set_helios_tenant_scoped(raw_sql) {
            let is_reset = crate::protocol::skip_leading_comments(raw_sql)
                .trim_start()
                .get(..5)
                .is_some_and(|p| p.eq_ignore_ascii_case("RESET"));
            let mut wire = Vec::new();
            if is_local && !session.in_transaction.load(Ordering::Relaxed) {
                wire.extend_from_slice(&Self::create_notice_response(
                    "25P01",
                    "SET LOCAL can only be used in transaction blocks",
                ));
            } else {
                if is_local {
                    let prev = session.tenant_override.lock().clone();
                    sharding.with_session_extras_mut(session, |extras| {
                        if extras.saved_tenant_override.is_none() {
                            extras.saved_tenant_override = Some(prev);
                        }
                    });
                }
                *session.tenant_override.lock() = new_tenant;
            }
            wire.extend_from_slice(&Self::encode_tag_and_rfq(
                if is_reset { "RESET" } else { "SET" },
                session.last_rfq_status.load(Ordering::Relaxed),
            ));
            client
                .write_all(&wire)
                .await
                .map_err(|e| ProxyError::Network(format!("Client write error: {e}")))?;
            return Ok(Some(wire.len() as u64));
        }
        Ok(None)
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

        if is_reset_or_discard_all(raw_sql) {
            *session.tenant_override.lock() = None;
            *session.shard_override.lock() = None;
            sharding.with_session_extras_mut(session, |extras| {
                extras.saved_shard_override = None;
                extras.saved_tenant_override = None;
                extras.cursors.clear();
            });
        }

        // 3. Explicit multi-shard transaction COMMIT / ROLLBACK coordination (`S3`).
        let tx = ShardedTx::new(session);
        let in_tx = session.in_transaction.load(Ordering::Relaxed);
        if !in_tx {
            Self::restore_local_shard_overrides(session, sharding, false);
        }
        let savepoint = Self::note_sharded_tx_statement(session, raw_sql, in_tx);
        tx.clear_if_idle(in_tx);
        if !in_tx && crate::protocol::contains_ci(raw_sql, "helios.") {
            if let Ok(stmts) = crate::replay_sql::split_statements(raw_sql) {
                if stmts.len() == 2 && Self::is_bare_begin_sql(stmts[0]) {
                    if let Some((node, wire)) = Self::exec_begin_and_helios_setting(
                        stmts[0],
                        stmts[1],
                        None,
                        conns,
                        current_node,
                        sharding,
                        session,
                        state,
                        config,
                    )
                    .await?
                    {
                        client
                            .write_all(&wire)
                            .await
                            .map_err(|e| ProxyError::Network(format!("Client write error: {e}")))?;
                        return Ok(Some((node, wire.len() as u64)));
                    }
                }
            }
        }
        if in_tx {
            if let Some(is_commit) = Self::classify_tx_end(raw_sql) {
                let participants = tx.participants();
                // An error of a read over several shards aborts the transaction
                // for the client; the shards that ran it do not know.
                let aborted = session.last_rfq_status.load(Ordering::Relaxed) == b'E'
                    && !participants.is_empty();
                let lost = Self::lost_participant(session, conns).is_some();
                if participants.len() > 1 || lost || aborted {
                    let lead_addr = participants.first().map(|(a, _)| a.clone());
                    let wire = Self::finish_multi_shard_tx(
                        is_commit,
                        &participants,
                        sharding,
                        conns,
                        session,
                        state,
                        config,
                    )
                    .await;
                    tx.clear();
                    Self::restore_local_shard_overrides(session, sharding, true);
                    client
                        .write_all(&wire)
                        .await
                        .map_err(|e| ProxyError::Network(format!("Client write error: {e}")))?;
                    return Ok(Some((lead_addr, wire.len() as u64)));
                }
                Self::restore_local_shard_overrides(session, sharding, true);
                // Open on one shard only: that one ends it (`open_tx_shard`).
                return Ok(None);
            } else if let Some(wire) =
                Self::answer_in_sharded_tx(raw_sql, savepoint, conns, session, state).await
            {
                client
                    .write_all(&wire)
                    .await
                    .map_err(|e| ProxyError::Network(format!("Client write error: {e}")))?;
                return Ok(Some((None, wire.len() as u64)));
            }
        }

        // Route FETCH / MOVE / CLOSE to the shard owning a declared single-shard cursor.
        if let Some((op, cursor_name)) = parse_cursor_op(raw_sql) {
            if op == "CLOSE_ALL" {
                sharding.with_session_extras_mut(session, |extras| extras.cursors.clear());
            } else if let Some((_, cursor_addr)) = sharding
                .with_session_extras(session.id, |e| e.cursors.get(&cursor_name).cloned())
                .flatten()
            {
                let res = Self::exec_single_shard_simple(
                    client,
                    conns,
                    SingleShardCall {
                        target_addr: &cursor_addr,
                        raw_sql,
                        set_broadcaster_guc: false,
                        in_tx,
                        routed_slot: None,
                        shard_id: "",
                        can_retry_non_transient: false,
                        can_retry_transient: false,
                        can_retry_broadcaster: false,
                    },
                    sharding,
                    session,
                    state,
                    config,
                )
                .await?;
                if op == "CLOSE" {
                    sharding.with_session_extras_mut(session, |extras| {
                        extras.cursors.remove(&cursor_name);
                    });
                }
                if let SingleShardExec::Done { bytes_sent, .. } = res {
                    return Ok(Some((Some(cursor_addr), bytes_sent)));
                }
            }
        }

        let tenant = Self::sharded_session_tenant(session).await;
        let override_val = session.shard_override.lock().clone();
        let mut snap = sharding.map.snapshot();
        if let Some(tbl) = columnless_write_needs_schema(raw_sql, &snap) {
            let (user, pass, db, _) = Self::sharded_session_creds(session, config).await;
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

        if in_tx
            && Self::ends_among_others(raw_sql)
            && !Self::stays_on_one_shard(&plan, &snap, session, current_node)
        {
            let sent =
                Self::write_statement_refusal(client, session, "0A000", END_AMONG_OTHERS).await?;
            return Ok(Some((None, sent)));
        }

        match plan {
            RoutePlan::Passthrough => {
                if let Some(node) = Self::open_tx_shard(session, current_node) {
                    Self::note_shard_use(session, &node, ShardUse::Unlisted);
                }
                Ok(None)
            }
            RoutePlan::Refuse {
                sqlstate, message, ..
            } => {
                let sent =
                    Self::write_statement_refusal(client, session, sqlstate, &message).await?;
                Ok(Some((None, sent)))
            }
            RoutePlan::SingleShard { .. } => {
                // Hold + retry loop coordinates the durable handover state machine
                // (no silent fallback to the old owner on gate timer expiry) and
                // HD001 / HD002 / HD003 recovery outside explicit transactions.
                const MAX_HOLD_REPLAN_ROUNDS: u8 = 8;
                const MAX_TRANSIENT_HD001_RETRIES: u8 = 3;
                let hold_deadline = tokio::time::Instant::now() + config.write_timeout();
                let mut hold_replan_rounds: u8 = 0;
                let mut transient_hd001_retries: u8 = 0;
                let mut non_transient_retried = false;
                let mut forced_redirect_addr: Option<String> = None;

                loop {
                    let (
                        shard_idx,
                        shard_id,
                        mut primary_addr,
                        slot,
                        is_write,
                        set_broadcaster_guc,
                    ) = match &plan {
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
                            let sent =
                                Self::write_statement_refusal(client, session, sqlstate, message)
                                    .await?;
                            return Ok(Some((None, sent)));
                        }
                        _ => break,
                    };
                    if let Some(addr) = forced_redirect_addr.take() {
                        primary_addr = addr;
                    }

                    // S4: hold ONLY if target (shard_id, slot) is inside an active
                    // SwitchoverGate ShardRange hold OR an in-flight HandoverManager phase
                    // (`Preparing` / `Holding` / `Cutover`). Writes NEVER fall back to the
                    // old owner when `[switchover] max_hold_ms` expires.
                    match Self::hold_for_slot_handover(
                        SlotHoldCtx {
                            may_hold: is_write || state.switchover.hold_reads,
                            shard_id: &shard_id,
                            slot,
                            deadline: hold_deadline,
                        },
                        sharding,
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
                            if hold_replan_rounds >= MAX_HOLD_REPLAN_ROUNDS {
                                let sent = Self::write_statement_refusal(
                                    client,
                                    session,
                                    super::switchover::HOLD_TIMEOUT_SQLSTATE,
                                    "shard slot range handover re-planning exceeded limit; retry",
                                )
                                .await?;
                                return Ok(Some((None, sent)));
                            }
                            hold_replan_rounds += 1;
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

                    // Legacy fallback: brief pause ONLY when raw `handover_ranges` was pushed
                    // via direct map update without an explicit state-machine entry.
                    if let Some(s) = slot {
                        if !in_tx
                            && (is_write || state.switchover.hold_reads)
                            && sharding.handover.active_for_slot(s).is_none()
                            && snap.slot_in_handover(s).is_some()
                            && hold_replan_rounds == 0
                        {
                            hold_replan_rounds += 1;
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
                        if let Some(reason) = sharding.replication.fenced_reason(&shard_id) {
                            let sent =
                                Self::write_statement_refusal(client, session, "57P03", &reason)
                                    .await?;
                            return Ok(Some((None, sent)));
                        }
                        (primary_addr.clone(), false)
                    };
                    #[cfg(feature = "lag-routing")]
                    if is_write && config.lag_routing.enabled {
                        *session.last_write_at.write().await = Some(std::time::Instant::now());
                    }

                    let ref_guc = set_broadcaster_guc && sharding.config.reference_broadcast_guc;
                    if in_tx {
                        if let Err((code, msg)) = Self::join_sharded_tx(
                            &exec_addr,
                            ShardUse::of(is_write),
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
                            // The statement failed, and its transaction with it.
                            Self::note_ready_for_query(session, b'E', true);
                            let sent =
                                Self::write_statement_refusal(client, session, code, &msg).await?;
                            return Ok(Some((None, sent)));
                        }
                    }

                    #[cfg(feature = "observability")]
                    let mut shard_span = crate::observability::pg_client_span(
                        "pg.query",
                        raw_sql,
                        &exec_addr,
                        Some(shard_id.as_str()),
                    );

                    let call = SingleShardCall {
                        target_addr: &exec_addr,
                        raw_sql,
                        set_broadcaster_guc: ref_guc,
                        in_tx,
                        routed_slot: slot,
                        shard_id: &shard_id,
                        can_retry_non_transient: !non_transient_retried,
                        can_retry_transient: transient_hd001_retries < MAX_TRANSIENT_HD001_RETRIES,
                        can_retry_broadcaster: true,
                    };
                    let exec_res = Self::exec_single_shard_simple(
                        client, conns, call, sharding, session, state, config,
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
                            #[cfg(feature = "observability")]
                            if let Some(ref mut span) = shard_span {
                                span.set_node(&exec_addr);
                            }
                            let fallback_call = SingleShardCall {
                                target_addr: &exec_addr,
                                raw_sql,
                                set_broadcaster_guc: ref_guc,
                                in_tx,
                                routed_slot: slot,
                                shard_id: &shard_id,
                                can_retry_non_transient: !non_transient_retried,
                                can_retry_transient: transient_hd001_retries
                                    < MAX_TRANSIENT_HD001_RETRIES,
                                can_retry_broadcaster: true,
                            };
                            match Self::exec_single_shard_simple(
                                client,
                                conns,
                                fallback_call,
                                sharding,
                                session,
                                state,
                                config,
                            )
                            .await
                            {
                                Ok(out) => out,
                                Err(err) => {
                                    #[cfg(feature = "observability")]
                                    if let Some(ref mut span) = shard_span {
                                        span.fail("shard error");
                                    }
                                    return Err(err);
                                }
                            }
                        }
                        Err(e) => {
                            #[cfg(feature = "observability")]
                            if let Some(ref mut span) = shard_span {
                                span.fail("shard error");
                            }
                            return Err(e);
                        }
                    };
                    match exec_outcome {
                        SingleShardExec::Done {
                            bytes_sent,
                            had_error,
                        } => {
                            #[cfg(feature = "observability")]
                            if let Some(ref mut span) = shard_span {
                                if had_error {
                                    span.fail("shard error");
                                } else {
                                    span.ok();
                                }
                            }
                            let _ = had_error;
                            if !had_error {
                                if let Some((cursor_name, _)) = parse_declare_cursor(raw_sql) {
                                    sharding.with_session_extras_mut(session, |extras| {
                                        extras
                                            .cursors
                                            .insert(cursor_name, (shard_idx, exec_addr.clone()));
                                    });
                                }
                            }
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
                        SingleShardExec::RetryWithRedirect {
                            explicit_target,
                            transient_handover,
                            wait_backoff,
                        } => {
                            #[cfg(feature = "observability")]
                            if let Some(ref mut span) = shard_span {
                                span.fail("shard routing retry");
                            }
                            if transient_handover {
                                transient_hd001_retries += 1;
                                if wait_backoff {
                                    let backoff = Duration::from_millis(
                                        25u64.saturating_mul(1u64 << (transient_hd001_retries - 1)),
                                    );
                                    let wake_at =
                                        (tokio::time::Instant::now() + backoff).min(hold_deadline);
                                    tokio::time::sleep_until(wake_at).await;
                                }
                            } else {
                                non_transient_retried = true;
                            }
                            snap = sharding.map.snapshot();
                            plan = sharding.plans.plan(
                                raw_sql,
                                &[],
                                &snap,
                                override_val.as_deref(),
                                tenant.as_deref(),
                            );
                            forced_redirect_addr = explicit_target;
                            continue;
                        }
                        SingleShardExec::RetryAsBroadcaster => {
                            #[cfg(feature = "observability")]
                            if let Some(ref mut span) = shard_span {
                                span.fail("shard broadcast retry");
                            }
                            sharding.invalidate_caches();
                            let all_indices: Vec<usize> = (0..snap.shards.len()).collect();
                            let effective_2pc = match sharding
                                .resolve_two_phase_for_shards(&all_indices)
                            {
                                Ok(v) => v,
                                Err((code, msg)) => {
                                    let sent =
                                        Self::write_statement_refusal(client, session, code, &msg)
                                            .await?;
                                    return Ok(Some((None, sent)));
                                }
                            };
                            if !effective_2pc {
                                return Box::pin(Self::exec_pooled_broadcast_simple(
                                    client,
                                    conns,
                                    current_node,
                                    &all_indices,
                                    raw_sql,
                                    true,
                                    true,
                                    false,
                                    sharding,
                                    session,
                                    state,
                                    config,
                                ))
                                .await;
                            }
                            let (user, pass, db, _) =
                                Self::sharded_session_creds(session, config).await;
                            return Self::exec_fanout_writes(
                                client,
                                &all_indices,
                                raw_sql,
                                true,
                                true,
                                effective_2pc,
                                &user,
                                pass.as_deref(),
                                db.as_deref(),
                                sharding,
                                session,
                                state,
                                config,
                            )
                            .await;
                        }
                        SingleShardExec::Refuse { code, message } => {
                            #[cfg(feature = "observability")]
                            if let Some(ref mut span) = shard_span {
                                span.fail("shard refusal");
                            }
                            let sent =
                                Self::write_statement_refusal(client, session, code, &message)
                                    .await?;
                            return Ok(Some((None, sent)));
                        }
                    }
                }
                // Re-routed to non-SingleShard after handover completion: refuse cleanly.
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
                let out = Box::pin(Self::exec_streaming_scatter(StreamingScatterArgs {
                    client,
                    conns,
                    current_node,
                    shard_indices,
                    scatter_plan: &scatter_plan,
                    snap: &snap,
                    in_tx,
                    result_formats: &[],
                    emit_row_description: true,
                    ext_frames: &[],
                    parsed_oids: &[],
                    rfq_status: rfq,
                    sharding,
                    session,
                    state,
                    config,
                }))
                .await?;
                if out.offloaded_count > 0 {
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
                    out.rows_emitted,
                    out.error_sqlstate,
                )
                .await;
                Ok(Some((None, out.bytes_written)))
            }
            RoutePlan::MultiRowInsertSplit {
                insert_prefix,
                insert_suffix,
                per_shard_rows,
                ..
            } => {
                sharding
                    .metrics
                    .fanout_queries_total
                    .fetch_add(1, Ordering::Relaxed);
                let built = build_per_shard_inserts_with_suffix(
                    &insert_prefix,
                    &per_shard_rows,
                    &insert_suffix,
                );
                if in_tx {
                    let param_built: Vec<(usize, ShardParamStmt)> = built
                        .iter()
                        .map(|(idx, sql_stmt, _)| (*idx, ShardParamStmt::plain(sql_stmt.clone())))
                        .collect();
                    let wire = match ShardedTx::new(session)
                        .exec_split_insert_params_in_tx(
                            &param_built,
                            &snap,
                            current_node,
                            sharding,
                            conns,
                            state,
                            config,
                        )
                        .await
                    {
                        Ok(outcome) => Self::encode_write_outcome("INSERT", &outcome, b'T'),
                        Err(mut err_frame) => {
                            err_frame.extend_from_slice(&Self::create_ready_for_query(b'E'));
                            err_frame
                        }
                    };
                    client
                        .write_all(&wire)
                        .await
                        .map_err(|e| ProxyError::Network(format!("Client write error: {e}")))?;
                    return Ok(Some((None, wire.len() as u64)));
                }
                let indices: Vec<usize> = built.iter().map(|(i, _, _)| *i).collect();
                let effective_2pc = match sharding.resolve_two_phase_for_shards(&indices) {
                    Ok(v) => v,
                    Err((code, msg)) => {
                        let sent =
                            Self::write_statement_refusal(client, session, code, &msg).await?;
                        return Ok(Some((None, sent)));
                    }
                };
                let (user, pass, db, _) = Self::sharded_session_creds(session, config).await;
                let cfgs = Self::shard_logins(
                    &indices,
                    &user,
                    pass.as_deref(),
                    db.as_deref(),
                    sharding,
                    state,
                    config,
                );
                let mut participants = Vec::with_capacity(built.len());
                for (idx, sql_stmt, _) in built {
                    if let Some((sid, bcfg)) = cfgs.get(&idx) {
                        participants.push((
                            sid.clone(),
                            bcfg.clone(),
                            vec![ShardParamStmt::plain(sql_stmt)],
                        ));
                    }
                }
                match sharding
                    .two_phase
                    .execute_on_shards_detailed(
                        participants,
                        effective_2pc,
                        false,
                        TwoPhaseFaultPoint::None,
                    )
                    .await
                {
                    Ok(outcome) => {
                        #[cfg(feature = "query-analytics")]
                        Self::record_analytics(
                            state,
                            session,
                            raw_sql,
                            "2pc",
                            exec_started.elapsed(),
                            outcome.total_rows,
                            None,
                        )
                        .await;
                        let wire = Self::encode_write_outcome(
                            "INSERT",
                            &outcome,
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
                            Some(code.as_deref().unwrap_or("0A000").to_string()),
                        )
                        .await;
                        let sent = Self::write_statement_refusal(
                            client,
                            session,
                            code.as_deref().unwrap_or("0A000"),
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
                        set_broadcaster_guc,
                        in_tx,
                        sharding,
                        session,
                        state,
                        config,
                    ))
                    .await
                } else {
                    let (user, pass, db, _) = Self::sharded_session_creds(session, config).await;
                    Self::exec_fanout_writes(
                        client,
                        &shard_indices,
                        raw_sql,
                        set_guc,
                        set_broadcaster_guc,
                        effective_2pc,
                        &user,
                        pass.as_deref(),
                        db.as_deref(),
                        sharding,
                        session,
                        state,
                        config,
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
                    let (user, pass, db, _) = Self::sharded_session_creds(session, config).await;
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
                        state,
                        config,
                    )
                    .await
                }
            }
            RoutePlan::CopySplit {
                table,
                columns,
                delimiter,
                has_header,
                is_reference,
                ..
            } => {
                let format = parse_copy_format(raw_sql);
                let Some(policy) = snap.table(&table).cloned() else {
                    let sent = Self::write_statement_refusal(
                        client,
                        session,
                        "0A000",
                        &format!("COPY split failed: table {table:?} is not in shard map"),
                    )
                    .await?;
                    return Ok(Some((None, sent)));
                };
                let eff_cols: &[String] = if !columns.is_empty() {
                    &columns
                } else {
                    &policy.columns
                };
                let mut key_col_indices = Vec::with_capacity(policy.key_columns.len());
                if !is_reference && !policy.key_columns.is_empty() {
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
                        return Ok(Some((None, sent)));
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
                            return Ok(Some((None, sent)));
                        };
                        key_col_indices.push(idx);
                    }
                }
                let ncols = if !columns.is_empty() {
                    columns.len().max(1)
                } else if !policy.columns.is_empty() {
                    policy.columns.len().max(1)
                } else {
                    policy.key_columns.len().max(1)
                };
                let copy_stmt = if is_reference {
                    raw_sql.trim().trim_end_matches(';').to_string()
                } else {
                    build_shard_copy_sql(&table, &columns, delimiter, format)
                };
                let splitter = StreamingCopySplitter::new(StreamingCopyConfig {
                    format,
                    delimiter,
                    has_header,
                    table_name: table.clone(),
                    key_columns: policy.key_columns.clone(),
                    key_col_indices,
                    function: policy.function,
                    session_tenant: tenant.clone(),
                    hash_mode: snap.hash_mode,
                    max_pending_bytes: sharding.config.max_merge_memory_bytes,
                });
                let targets = if in_tx {
                    ActiveCopyTargets::InTx(std::collections::BTreeMap::new())
                } else {
                    ActiveCopyTargets::Autocommit(std::collections::BTreeMap::new())
                };
                register_active_sharded_copy(
                    session,
                    ActiveShardedCopy {
                        owner: Arc::downgrade(session),
                        format,
                        copy_stmt,
                        snap: Arc::clone(&snap),
                        splitter,
                        targets,
                        deferred_error: None,
                        aborted_shards: false,
                        is_reference,
                        ref_guc: is_reference && sharding.config.reference_broadcast_guc,
                    },
                );
                *session.pending_sharded_copy.lock() =
                    Some(crate::server::session::PendingShardedCopy {
                        table,
                        columns,
                        delimiter,
                        has_header,
                        buf: Vec::new(),
                    });
                session.copy_in_progress.store(true, Ordering::Relaxed);
                let fmt_code: i16 = i16::from(format == CopyFormat::Binary);
                let mut payload = BytesMut::with_capacity(3 + ncols * 2);
                payload.put_u8(u8::from(format == CopyFormat::Binary));
                payload.put_u16(ncols as u16);
                for _ in 0..ncols {
                    payload.put_i16(fmt_code);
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

    /// Handles split `COPY` messages, streaming rows directly on the client's
    /// open transaction connections (or streaming 2PC connections outside a tx).
    #[cold]
    #[inline(never)]
    #[allow(clippy::too_many_arguments)]
    pub(super) async fn handle_sharded_copy_msg_in_tx(
        client: &mut ClientStream,
        conns: &mut ConnMap,
        current_node: Option<&str>,
        msg: &Message,
        session: &Arc<ClientSession>,
        state: &Arc<ServerState>,
        config: &ProxyConfig,
    ) -> Result<()> {
        Self::handle_sharded_copy_msg_inner(
            client,
            Some(conns),
            current_node,
            msg,
            session,
            state,
            config,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn handle_sharded_copy_msg_inner(
        client: &mut ClientStream,
        mut conns: Option<&mut ConnMap>,
        current_node: Option<&str>,
        msg: &Message,
        session: &Arc<ClientSession>,
        state: &Arc<ServerState>,
        config: &ProxyConfig,
    ) -> Result<()> {
        let Some(sharding) = state.sharding.as_ref() else {
            return Ok(());
        };
        let active_handle = active_sharded_copies()
            .get(&session.id)
            .map(|entry| Arc::clone(entry.value()));

        match msg.msg_type {
            MessageType::CopyData => {
                let Some(handle) = active_handle else {
                    if let Some(pending) = session.pending_sharded_copy.lock().as_mut() {
                        pending.buf.extend_from_slice(&msg.payload);
                    }
                    return Ok(());
                };
                let mut active = handle.lock().await;
                if active.deferred_error.is_some() {
                    return Ok(());
                }
                let mut routed_batch: Vec<(usize, usize, Vec<u8>)> = Vec::new();
                let snap = Arc::clone(&active.snap);
                if active.is_reference {
                    let raw = msg.payload.to_vec();
                    for idx in 0..snap.shards.len() {
                        routed_batch.push((idx, 0, raw.clone()));
                    }
                } else {
                    let feed_res = active.splitter.feed_chunk(&msg.payload, &snap, |row| {
                        routed_batch.push((
                            row.shard_idx,
                            row.client_row_num,
                            row.raw_bytes.to_vec(),
                        ));
                        Ok(())
                    });
                    if let Err((code, err)) = feed_res {
                        Self::abort_active_copy_shards(&mut active, conns.as_deref_mut()).await;
                        active.deferred_error = Some((code.to_string(), err));
                        return Ok(());
                    }
                }
                if !routed_batch.is_empty() {
                    if let Err((code, err)) = Self::dispatch_routed_copy_rows(
                        &mut active,
                        routed_batch,
                        CopyDispatchCtx {
                            conns: conns.as_deref_mut(),
                            current_node,
                            sharding,
                            session,
                            state,
                            config,
                        },
                    )
                    .await
                    {
                        Self::abort_active_copy_shards(&mut active, conns.as_deref_mut()).await;
                        active.deferred_error = Some((code, err));
                    }
                }
                Ok(())
            }
            MessageType::CopyFail => {
                *session.pending_sharded_copy.lock() = None;
                session.copy_in_progress.store(false, Ordering::Relaxed);
                if let Some((_, handle)) = active_sharded_copies().remove(&session.id) {
                    let mut active = handle.lock().await;
                    Self::abort_active_copy_shards(&mut active, conns.as_deref_mut()).await;
                }
                let err_msg = std::str::from_utf8(&msg.payload)
                    .unwrap_or("COPY failed by client")
                    .trim_end_matches('\0');
                if session.in_transaction.load(Ordering::Relaxed) {
                    Self::note_ready_for_query(session, b'E', true);
                }
                let sent = Self::write_statement_refusal(client, session, "57014", err_msg).await?;
                state.metrics.bytes_sent.fetch_add(sent, Ordering::Relaxed);
                Ok(())
            }
            MessageType::CopyDone => {
                let pending = session.pending_sharded_copy.lock().take();
                session.copy_in_progress.store(false, Ordering::Relaxed);
                let active_entry = active_sharded_copies().remove(&session.id).map(|(_, h)| h);

                if let Some(handle) = active_entry {
                    let mut active = handle.lock().await;
                    let in_tx = matches!(active.targets, ActiveCopyTargets::InTx(_));
                    if active.deferred_error.is_none() && !active.is_reference {
                        let mut tail_rows: Vec<(usize, usize, Vec<u8>)> = Vec::new();
                        let snap = Arc::clone(&active.snap);
                        let fin_res = active.splitter.finish(&snap, |row| {
                            tail_rows.push((
                                row.shard_idx,
                                row.client_row_num,
                                row.raw_bytes.to_vec(),
                            ));
                            Ok(())
                        });
                        if let Err((code, err)) = fin_res {
                            Self::abort_active_copy_shards(&mut active, conns.as_deref_mut()).await;
                            active.deferred_error = Some((code.to_string(), err));
                        } else if !tail_rows.is_empty() {
                            if let Err((code, err)) = Self::dispatch_routed_copy_rows(
                                &mut active,
                                tail_rows,
                                CopyDispatchCtx {
                                    conns: conns.as_deref_mut(),
                                    current_node,
                                    sharding,
                                    session,
                                    state,
                                    config,
                                },
                            )
                            .await
                            {
                                Self::abort_active_copy_shards(&mut active, conns.as_deref_mut())
                                    .await;
                                active.deferred_error = Some((code, err));
                            }
                        }
                    }

                    if let Some((code, err)) = active.deferred_error.take() {
                        if !active.aborted_shards {
                            Self::abort_active_copy_shards(&mut active, conns.as_deref_mut()).await;
                        }
                        if in_tx {
                            Self::note_ready_for_query(session, b'E', true);
                        }
                        let sent =
                            Self::write_statement_refusal(client, session, &code, &err).await?;
                        state.metrics.bytes_sent.fetch_add(sent, Ordering::Relaxed);
                        return Ok(());
                    }

                    let wire = Self::finish_active_copy_shards(
                        &mut active,
                        conns.as_deref_mut(),
                        sharding,
                        session,
                    )
                    .await;
                    client
                        .write_all(&wire)
                        .await
                        .map_err(|e| ProxyError::Network(format!("Client write error: {e}")))?;
                    state
                        .metrics
                        .bytes_sent
                        .fetch_add(wire.len() as u64, Ordering::Relaxed);
                    return Ok(());
                }

                // Legacy fallback path when `pending_sharded_copy` was populated directly in tests.
                let Some(pending) = pending else {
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
                let by_shard = match split_copy_rows_by_shard_with_mode(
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
                    snap.hash_mode,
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
                let in_tx = session.in_transaction.load(Ordering::Relaxed);
                if in_tx {
                    let wire = match conns {
                        Some(session_conns) => match ShardedTx::new(session)
                            .exec_copy_split_in_tx(
                                &pending.table,
                                &pending.columns,
                                pending.delimiter,
                                &by_shard,
                                &snap,
                                current_node,
                                sharding,
                                session_conns,
                                state,
                                config,
                            )
                            .await
                        {
                            Ok(rows) => Self::encode_tag_and_rfq(&format!("COPY {rows}"), b'T'),
                            Err(mut err_frame) => {
                                err_frame.extend_from_slice(&Self::create_ready_for_query(b'E'));
                                err_frame
                            }
                        },
                        None => {
                            Self::note_ready_for_query(session, b'E', true);
                            let mut err = Self::create_error_response(
                                "0A000",
                                "COPY FROM STDIN inside an explicit transaction requires session connection wiring (handle_sharded_copy_msg_in_tx)",
                            );
                            err.extend_from_slice(&Self::create_ready_for_query(b'E'));
                            err
                        }
                    };
                    client
                        .write_all(&wire)
                        .await
                        .map_err(|e| ProxyError::Network(format!("Client write error: {e}")))?;
                    state
                        .metrics
                        .bytes_sent
                        .fetch_add(wire.len() as u64, Ordering::Relaxed);
                    return Ok(());
                }
                let effective_2pc = match sharding.resolve_two_phase_for_shards(&indices) {
                    Ok(v) => v,
                    Err((code, err)) => {
                        let sent =
                            Self::write_statement_refusal(client, session, code, &err).await?;
                        state.metrics.bytes_sent.fetch_add(sent, Ordering::Relaxed);
                        return Ok(());
                    }
                };
                let cfgs = Self::shard_logins(
                    &indices,
                    &user,
                    pass.as_deref(),
                    db.as_deref(),
                    sharding,
                    state,
                    config,
                );
                let res = copy_to_shards(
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
                            code.as_deref().unwrap_or("0A000"),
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

    async fn dispatch_routed_copy_rows(
        active: &mut ActiveShardedCopy,
        rows: Vec<(usize, usize, Vec<u8>)>,
        ctx: CopyDispatchCtx<'_>,
    ) -> std::result::Result<(), (String, String)> {
        let CopyDispatchCtx {
            conns,
            current_node,
            sharding,
            session,
            state,
            config,
        } = ctx;
        let copy_stmt = active.copy_stmt.clone();
        let format = active.format;
        let bin_hdr = active.splitter.binary_header().map(ToOwned::to_owned);
        let snap = Arc::clone(&active.snap);

        match &mut active.targets {
            ActiveCopyTargets::InTx(map) => {
                let Some(session_conns) = conns else {
                    return Err((
                        "0A000".to_string(),
                        "COPY FROM STDIN inside an explicit transaction requires session connection wiring".to_string(),
                    ));
                };
                for (shard_idx, client_row_num, raw_bytes) in rows {
                    let entry = match map.entry(shard_idx) {
                        std::collections::btree_map::Entry::Occupied(o) => o.into_mut(),
                        std::collections::btree_map::Entry::Vacant(v) => {
                            let Some(shard) = snap.shards.get(shard_idx) else {
                                return Err((
                                    "08006".to_string(),
                                    format!("missing shard metadata for index {shard_idx}"),
                                ));
                            };
                            Self::join_sharded_tx(
                                &shard.primary,
                                ShardUse::Wrote,
                                current_node,
                                active.is_reference,
                                sharding,
                                session_conns,
                                session,
                                state,
                                config,
                            )
                            .await
                            .map_err(|(c, m)| (c.to_string(), m))?;
                            let Some(bc) = session_conns.get_mut(&shard.primary) else {
                                return Err((
                                    "40001".to_string(),
                                    format!(
                                        "missing connection for shard {} during COPY",
                                        shard.id
                                    ),
                                ));
                            };
                            if active.ref_guc
                                && !session.sharded_tx_ref_guc().contains(&shard.primary)
                            {
                                let set_f = crate::protocol::QueryMessage {
                                    query: "SET LOCAL hdb.reference_broadcast = 'on'".to_string(),
                                }
                                .encode()
                                .encode();
                                bc.stream.write_all(&set_f).await.map_err(|e| {
                                    ("40001".to_string(), format!("COPY shard {}: {e}", shard.id))
                                })?;
                                let _ = drain_until_rfq(&mut bc.stream).await;
                                session.sharded_tx_ref_guc().insert(shard.primary.clone());
                            }
                            bc.unnamed_destroyed();
                            bc.ran_sharded();
                            let mut q_body = BytesMut::with_capacity(copy_stmt.len() + 1);
                            q_body.extend_from_slice(copy_stmt.as_bytes());
                            q_body.put_u8(0);
                            let q_frame = Message::new(MessageType::Query, q_body).encode();
                            bc.stream.write_all(&q_frame).await.map_err(|e| {
                                ("40001".to_string(), format!("COPY shard {}: {e}", shard.id))
                            })?;
                            if let Err((code, msg)) = drain_until_copy_in(&mut bc.stream).await {
                                let desynced = code.is_none()
                                    || code.as_deref() == Some("08P01")
                                    || drain_until_rfq(&mut bc.stream).await.is_err();
                                if desynced {
                                    session_conns.remove(&shard.primary);
                                }
                                return Err((
                                    code.unwrap_or_else(|| "40001".to_string()),
                                    format!("COPY shard {}: {msg}", shard.id),
                                ));
                            }
                            let mut init_buf =
                                Vec::with_capacity(COPY_STREAM_FLUSH_BYTES.min(8192));
                            if format == CopyFormat::Binary {
                                if let Some(ref hdr) = bin_hdr {
                                    init_buf.extend_from_slice(hdr);
                                }
                            }
                            v.insert(ActiveTxCopyShard {
                                sid: shard.id.clone(),
                                addr: shard.primary.clone(),
                                buf: init_buf,
                                row_map: ShardRowMap::default(),
                            })
                        }
                    };
                    entry.row_map.record(client_row_num);
                    entry.buf.extend_from_slice(&raw_bytes);
                    if entry.buf.len() >= COPY_STREAM_FLUSH_BYTES {
                        let Some(bc) = session_conns.get_mut(&entry.addr) else {
                            return Err((
                                "40001".to_string(),
                                format!("missing connection for shard {} during COPY", entry.sid),
                            ));
                        };
                        let cd = Message::new(
                            MessageType::CopyData,
                            BytesMut::from(entry.buf.as_slice()),
                        )
                        .encode();
                        entry.buf.clear();
                        if let Err(e) = bc.stream.write_all(&cd).await {
                            session_conns.remove(&entry.addr);
                            return Err((
                                "40001".to_string(),
                                format!("COPY shard {}: {e}", entry.sid),
                            ));
                        }
                    }
                }
                Ok(())
            }
            ActiveCopyTargets::Autocommit(map) => {
                let mut creds_cache: Option<(String, Option<String>, Option<String>)> = None;
                for (shard_idx, client_row_num, raw_bytes) in rows {
                    let entry = match map.entry(shard_idx) {
                        std::collections::btree_map::Entry::Occupied(o) => o.into_mut(),
                        std::collections::btree_map::Entry::Vacant(v) => {
                            if creds_cache.is_none() {
                                let (u, p, d, _) =
                                    Self::sharded_session_creds(session, config).await;
                                creds_cache = Some((u, p, d));
                            }
                            let (user, pass, db) = creds_cache.as_ref().unwrap();
                            let mut cfgs = Self::shard_logins(
                                &[shard_idx],
                                user,
                                pass.as_deref(),
                                db.as_deref(),
                                sharding,
                                state,
                                config,
                            );
                            let Some((sid, cfg)) = cfgs.remove(&shard_idx) else {
                                return Err((
                                    "08006".to_string(),
                                    format!("missing config for shard {shard_idx}"),
                                ));
                            };
                            let wrap_in_tx = active.ref_guc
                                || sharding.config.resolved_two_phase_mode()
                                    != TwoPhaseCommitMode::Off;
                            let mut cli = connect_copy_shard(&sharding.two_phase, &cfg)
                                .await
                                .map_err(|e| {
                                    (
                                        "08006".to_string(),
                                        format!("COPY shard {sid}: connect: {e}"),
                                    )
                                })?;
                            if wrap_in_tx {
                                cli.simple_query("BEGIN").await.map_err(|e| {
                                    ("08006".to_string(), format!("COPY shard {sid}: {e}"))
                                })?;
                            }
                            if active.ref_guc {
                                cli.simple_query("SET LOCAL hdb.reference_broadcast = 'on'")
                                    .await
                                    .map_err(|e| {
                                        ("08006".to_string(), format!("COPY shard {sid}: {e}"))
                                    })?;
                            }
                            let mut q_body = BytesMut::with_capacity(copy_stmt.len() + 1);
                            q_body.extend_from_slice(copy_stmt.as_bytes());
                            q_body.put_u8(0);
                            let q_frame = Message::new(MessageType::Query, q_body).encode();
                            cli.stream_mut().write_all(&q_frame).await.map_err(|e| {
                                ("08006".to_string(), format!("COPY shard {sid}: {e}"))
                            })?;
                            if let Err((code, msg)) = drain_until_copy_in(cli.stream_mut()).await {
                                cli.close().await;
                                return Err((
                                    code.unwrap_or_else(|| "08006".to_string()),
                                    format!("COPY shard {sid}: {msg}"),
                                ));
                            }
                            let mut init_buf =
                                Vec::with_capacity(COPY_STREAM_FLUSH_BYTES.min(8192));
                            if format == CopyFormat::Binary {
                                if let Some(ref hdr) = bin_hdr {
                                    init_buf.extend_from_slice(hdr);
                                }
                            }
                            v.insert(ActiveAutoCopyShard {
                                sid,
                                cfg,
                                client: cli,
                                buf: init_buf,
                                row_map: ShardRowMap::default(),
                                in_tx: wrap_in_tx,
                            })
                        }
                    };
                    entry.row_map.record(client_row_num);
                    entry.buf.extend_from_slice(&raw_bytes);
                    if entry.buf.len() >= COPY_STREAM_FLUSH_BYTES {
                        let cd = Message::new(
                            MessageType::CopyData,
                            BytesMut::from(entry.buf.as_slice()),
                        )
                        .encode();
                        entry.buf.clear();
                        if let Err(e) = entry.client.stream_mut().write_all(&cd).await {
                            return Err((
                                "08006".to_string(),
                                format!("COPY shard {}: {e}", entry.sid),
                            ));
                        }
                    }
                }
                Ok(())
            }
        }
    }

    async fn abort_active_copy_shards(active: &mut ActiveShardedCopy, conns: Option<&mut ConnMap>) {
        if active.aborted_shards {
            return;
        }
        active.aborted_shards = true;
        let mut fail_body = BytesMut::from(&b"COPY aborted by proxy\0"[..]);
        let fail_frame = Message::new(MessageType::CopyFail, fail_body.split()).encode();
        match &mut active.targets {
            ActiveCopyTargets::InTx(map) => {
                if let Some(session_conns) = conns {
                    let mut lost = Vec::new();
                    for entry in map.values_mut() {
                        entry.buf.clear();
                        if let Some(bc) = session_conns.get_mut(&entry.addr) {
                            if bc.stream.write_all(&fail_frame).await.is_err()
                                || bc.stream.flush().await.is_err()
                                || drain_until_rfq(&mut bc.stream).await.is_err()
                            {
                                lost.push(entry.addr.clone());
                            }
                        }
                    }
                    for addr in lost {
                        session_conns.remove(&addr);
                    }
                }
                map.clear();
            }
            ActiveCopyTargets::Autocommit(map) => {
                let shards: Vec<ActiveAutoCopyShard> = std::mem::take(map).into_values().collect();
                for mut s in shards {
                    let _ = s.client.stream_mut().write_all(&fail_frame).await;
                    let _ = s.client.stream_mut().flush().await;
                    let _ = drain_until_rfq(s.client.stream_mut()).await;
                    if s.in_tx {
                        let _ = s.client.simple_query("ROLLBACK").await;
                    }
                    s.client.close().await;
                }
            }
        }
    }

    async fn finish_active_copy_shards(
        active: &mut ActiveShardedCopy,
        conns: Option<&mut ConnMap>,
        sharding: &Arc<ShardRuntime>,
        session: &Arc<ClientSession>,
    ) -> Vec<u8> {
        let is_binary = active.format == CopyFormat::Binary;
        let copy_done = Message::new(MessageType::CopyDone, BytesMut::new()).encode();

        match &mut active.targets {
            ActiveCopyTargets::InTx(map) => {
                let mut total_rows = 0u64;
                let mut first_err: Option<(String, String)> = None;
                let mut lost_addrs: Vec<String> = Vec::new();
                if let Some(session_conns) = conns {
                    for entry in map.values_mut() {
                        if is_binary && !active.is_reference {
                            entry.buf.extend_from_slice(&PG_BINARY_COPY_TRAILER);
                        }
                        let Some(bc) = session_conns.get_mut(&entry.addr) else {
                            lost_addrs.push(entry.addr.clone());
                            if first_err.is_none() {
                                first_err = Some((
                                    "40001".to_string(),
                                    format!(
                                        "missing connection for shard {} during COPY",
                                        entry.sid
                                    ),
                                ));
                            }
                            continue;
                        };
                        if !entry.buf.is_empty() {
                            let cd = Message::new(
                                MessageType::CopyData,
                                BytesMut::from(entry.buf.as_slice()),
                            )
                            .encode();
                            entry.buf.clear();
                            if let Err(e) = bc.stream.write_all(&cd).await {
                                lost_addrs.push(entry.addr.clone());
                                if first_err.is_none() {
                                    first_err = Some((
                                        "40001".to_string(),
                                        format!("COPY shard {}: {e}", entry.sid),
                                    ));
                                }
                                continue;
                            }
                        }
                        if let Err(e) = bc.stream.write_all(&copy_done).await {
                            lost_addrs.push(entry.addr.clone());
                            if first_err.is_none() {
                                first_err = Some((
                                    "40001".to_string(),
                                    format!("COPY shard {}: {e}", entry.sid),
                                ));
                            }
                            continue;
                        }
                        if let Err(e) = bc.stream.flush().await {
                            lost_addrs.push(entry.addr.clone());
                            if first_err.is_none() {
                                first_err = Some((
                                    "40001".to_string(),
                                    format!("COPY shard {}: {e}", entry.sid),
                                ));
                            }
                            continue;
                        }
                        match drain_until_rfq_with_where(&mut bc.stream).await {
                            Ok(tag) => {
                                let n = parse_affected_rows(&tag);
                                if active.is_reference {
                                    if total_rows == 0 {
                                        total_rows = n;
                                    }
                                } else {
                                    total_rows = total_rows.saturating_add(n);
                                }
                            }
                            Err((code, msg, where_field)) => {
                                if code.is_none() {
                                    lost_addrs.push(entry.addr.clone());
                                }
                                if first_err.is_none() {
                                    let (row_num, exact) = entry.row_map.resolve_client_row(
                                        where_field.as_deref().and_then(extract_copy_error_line),
                                    );
                                    let loc = if exact {
                                        format!("at input row {row_num}")
                                    } else {
                                        format!("near input row {row_num}")
                                    };
                                    first_err = Some((
                                        code.unwrap_or_else(|| "40001".to_string()),
                                        format!("COPY shard {} {loc}: {msg}", entry.sid),
                                    ));
                                }
                            }
                        }
                    }
                    for addr in lost_addrs {
                        session_conns.remove(&addr);
                    }
                }
                map.clear();
                if let Some((code, msg)) = first_err {
                    Self::note_ready_for_query(session, b'E', true);
                    let mut wire = Self::create_error_response(&code, &msg);
                    wire.extend_from_slice(&Self::create_ready_for_query(b'E'));
                    return wire;
                }
                Self::note_ready_for_query(session, b'T', false);
                Self::encode_tag_and_rfq(&format!("COPY {total_rows}"), b'T')
            }
            ActiveCopyTargets::Autocommit(map) => {
                let indices: Vec<usize> = map.keys().copied().collect();
                let shards: Vec<ActiveAutoCopyShard> = std::mem::take(map).into_values().collect();
                let mut total_rows = 0u64;
                let mut first_err: Option<(String, String)> = None;
                let mut stored_without_2pc: Vec<String> = Vec::new();
                let mut ready_to_commit: Vec<(
                    String,
                    crate::backend::BackendConfig,
                    crate::backend::BackendClient,
                )> = Vec::with_capacity(shards.len());

                let mut fail_body = BytesMut::from(&b"COPY aborted by proxy\0"[..]);
                let fail_frame = Message::new(MessageType::CopyFail, fail_body.split()).encode();
                let mut shard_iter = shards.into_iter();
                while let Some(mut s) = shard_iter.next() {
                    if is_binary && !active.is_reference {
                        s.buf.extend_from_slice(&PG_BINARY_COPY_TRAILER);
                    }
                    let mut write_err = None;
                    let mut sent_copy_done = false;
                    if !s.buf.is_empty() {
                        let cd =
                            Message::new(MessageType::CopyData, BytesMut::from(s.buf.as_slice()))
                                .encode();
                        s.buf.clear();
                        if let Err(e) = s.client.stream_mut().write_all(&cd).await {
                            write_err = Some(e.to_string());
                        }
                    }
                    if write_err.is_none() {
                        sent_copy_done = true;
                        if let Err(e) = s.client.stream_mut().write_all(&copy_done).await {
                            write_err = Some(e.to_string());
                        }
                    }
                    if write_err.is_none() {
                        if let Err(e) = s.client.stream_mut().flush().await {
                            write_err = Some(e.to_string());
                        }
                    }
                    if let Some(e) = write_err {
                        s.client.close().await;
                        if !s.in_tx {
                            let code = if sent_copy_done { "08007" } else { "08006" }.to_string();
                            let msg = with_stored_parts(
                                format!("COPY shard {}: {e}", s.sid),
                                &stored_without_2pc,
                            );
                            first_err = Some((code, msg));
                            for mut rest in shard_iter {
                                let _ = rest.client.stream_mut().write_all(&fail_frame).await;
                                let _ = rest.client.stream_mut().flush().await;
                                let _ = drain_until_rfq(rest.client.stream_mut()).await;
                                rest.client.close().await;
                            }
                            break;
                        }
                        if first_err.is_none() {
                            first_err =
                                Some(("08006".to_string(), format!("COPY shard {}: {e}", s.sid)));
                        }
                        continue;
                    }
                    match drain_until_rfq_with_where(s.client.stream_mut()).await {
                        Ok(tag) => {
                            let n = parse_affected_rows(&tag);
                            if active.is_reference {
                                if total_rows == 0 {
                                    total_rows = n;
                                }
                            } else {
                                total_rows = total_rows.saturating_add(n);
                            }
                            if s.in_tx {
                                ready_to_commit.push((s.sid, s.cfg, s.client));
                            } else {
                                s.client.close().await;
                                stored_without_2pc.push(s.sid);
                            }
                        }
                        Err((code, msg, where_field)) => {
                            if s.in_tx {
                                let _ = s.client.simple_query("ROLLBACK").await;
                            }
                            s.client.close().await;
                            let (row_num, exact) = s.row_map.resolve_client_row(
                                where_field.as_deref().and_then(extract_copy_error_line),
                            );
                            let loc = if exact {
                                format!("at input row {row_num}")
                            } else {
                                format!("near input row {row_num}")
                            };
                            if !s.in_tx {
                                let sqlstate = code.unwrap_or_else(|| "08007".to_string());
                                let full_msg = with_stored_parts(
                                    format!("COPY shard {} {loc}: {msg}", s.sid),
                                    &stored_without_2pc,
                                );
                                first_err = Some((sqlstate, full_msg));
                                for mut rest in shard_iter {
                                    let _ = rest.client.stream_mut().write_all(&fail_frame).await;
                                    let _ = rest.client.stream_mut().flush().await;
                                    let _ = drain_until_rfq(rest.client.stream_mut()).await;
                                    rest.client.close().await;
                                }
                                break;
                            }
                            if first_err.is_none() {
                                first_err = Some((
                                    code.unwrap_or_else(|| "08006".to_string()),
                                    format!("COPY shard {} {loc}: {msg}", s.sid),
                                ));
                            }
                        }
                    }
                }

                let rfq = session.last_rfq_status.load(Ordering::Relaxed);
                if let Some((code, msg)) = first_err {
                    for (_, _, mut cli) in ready_to_commit {
                        let _ = cli.simple_query("ROLLBACK").await;
                        cli.close().await;
                    }
                    let mut wire = Self::create_error_response(&code, &msg);
                    wire.extend_from_slice(&Self::create_ready_for_query(rfq));
                    return wire;
                }

                if ready_to_commit.is_empty() {
                    return Self::encode_tag_and_rfq(&format!("COPY {total_rows}"), rfq);
                }

                let effective_2pc = match sharding.resolve_two_phase_for_shards(&indices) {
                    Ok(v) => v,
                    Err((code, err)) => {
                        for (_, _, mut cli) in ready_to_commit {
                            let _ = cli.simple_query("ROLLBACK").await;
                            cli.close().await;
                        }
                        let mut wire = Self::create_error_response(code, &err);
                        wire.extend_from_slice(&Self::create_ready_for_query(rfq));
                        return wire;
                    }
                };

                match commit_streamed_copy_shards(
                    &sharding.two_phase,
                    ready_to_commit,
                    effective_2pc,
                )
                .await
                {
                    Ok(()) => Self::encode_tag_and_rfq(&format!("COPY {total_rows}"), rfq),
                    Err((code, err)) => {
                        let mut wire =
                            Self::create_error_response(code.as_deref().unwrap_or("0A000"), &err);
                        wire.extend_from_slice(&Self::create_ready_for_query(rfq));
                        wire
                    }
                }
            }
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
        let tx = ShardedTx::new(session);
        let in_tx = session.in_transaction.load(Ordering::Relaxed);
        if !in_tx {
            Self::restore_local_shard_overrides(session, sharding, false);
        }
        tx.clear_if_idle(in_tx);
        // The unnamed Parse held ahead of the batch belongs to it: the answers
        // built here count it, and every shard needs it.
        let whole;
        let with_held;
        let ext = match ext.unnamed {
            Some((parse, _)) => {
                whole = bytes::Bytes::from([&parse[..], &ext.batch[..]].concat());
                with_held = ExtBatch {
                    batch: &whole,
                    unnamed: None,
                    ..*ext
                };
                &with_held
            }
            None => ext,
        };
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
        // A transaction that failed or lost a shard runs only its end or a
        // `ROLLBACK TO`, both below. Its shards may not know that it failed:
        // no other batch reaches one, whose status would replace `E`.
        let status = session.last_rfq_status.load(Ordering::Relaxed);
        if in_tx && (status == b'E' || Self::lost_participant(session, conns).is_some()) {
            let ends = has_execute
                && parsed_sql.as_deref().is_some_and(|sql| {
                    Self::classify_tx_end(sql).is_some() || Self::rolls_back_to_savepoint(sql)
                });
            if !ends {
                let own = Self::prepares_tx_end(&frames, ext, registry, conns);
                let (mut wire, node) = match own {
                    Some(reply) => (reply, current_node.map(str::to_string)),
                    None => {
                        let error = Self::answer_in_sharded_tx("", false, conns, session, state)
                            .await
                            .unwrap_or_default();
                        (Self::build_ext_tx_reply(&frames, &error, false, b'E'), None)
                    }
                };
                if ext.wait_ready {
                    wire.extend_from_slice(&Self::create_ready_for_query(
                        session.last_rfq_status.load(Ordering::Relaxed),
                    ));
                }
                return Self::answer_batch(client, session, &wire, ext.wait_ready, node).await;
            }
        }

        let Some(sql) = parsed_sql else {
            return Ok(ShardedExtOutcome::NotApplicable);
        };

        let snap = sharding.map.snapshot();

        // Explicit multi-shard transaction COMMIT / ROLLBACK in Extended protocol.
        let mut savepoint = has_execute && Self::note_sharded_tx_statement(session, &sql, in_tx);
        // The transaction ends, or sets a savepoint, together with other
        // statements: one shard would do that for all of them.
        let mut mixed = in_tx && has_bind && Self::ends_among_others(&sql);
        if in_tx && has_execute {
            let earlier = ext.prior_unnamed.map(|(parse, _)| &parse[..]);
            let ran = super::sql_prepared::executed_texts(ext.batch, earlier, registry);
            let several = ran.len() > 1;
            if several {
                mixed = ran
                    .iter()
                    .any(|sql| Self::ends_among_others(sql) || Self::is_savepoint_statement(sql));
                savepoint = false;
            }
            if let Some(is_commit) = Self::classify_tx_end(&sql).filter(|_| !several) {
                let participants = tx.participants();
                let aborted = status == b'E' && !participants.is_empty();
                let lost = Self::lost_participant(session, conns).is_some();
                if participants.len() > 1 || lost || aborted {
                    let lead_addr = participants.first().map(|(a, _)| a.clone());
                    let simple_wire = Self::finish_multi_shard_tx(
                        is_commit,
                        &participants,
                        sharding,
                        conns,
                        session,
                        state,
                        config,
                    )
                    .await;
                    tx.clear();
                    Self::restore_local_shard_overrides(session, sharding, true);
                    let failed = session.last_response_error.load(Ordering::Relaxed);
                    let wire =
                        Self::build_ext_tx_reply(&frames, &simple_wire, ext.wait_ready, b'I');
                    let node = lead_addr.filter(|_| ext.wait_ready || !failed);
                    return Self::answer_batch(client, session, &wire, ext.wait_ready, node).await;
                }
                // Open on one shard only: that one ends it (`open_tx_shard`).
                return Ok(ShardedExtOutcome::NotApplicable);
            }
            let answered = Self::answer_in_sharded_tx(&sql, savepoint, conns, session, state).await;
            if let Some(simple_wire) = answered {
                let status = session.last_rfq_status.load(Ordering::Relaxed);
                let failed = session.last_response_error.load(Ordering::Relaxed);
                let wire = Self::build_ext_tx_reply(&frames, &simple_wire, ext.wait_ready, status);
                let node = current_node
                    .filter(|_| ext.wait_ready || !failed)
                    .map(str::to_string);
                return Self::answer_batch(client, session, &wire, ext.wait_ready, node).await;
            }
        }

        // Session tenant/shard control GUCs executed over Extended protocol (`PQexecParams` / asyncpg / pgx).
        if has_execute && ext.wait_ready {
            if !in_tx {
                let earlier = ext.prior_unnamed.map(|(parse, _)| &parse[..]);
                let ran = super::sql_prepared::executed_texts(ext.batch, earlier, registry);
                if ran.len() == 2 && Self::is_bare_begin_sql(&ran[0]) {
                    if let Some((node, wire)) = Self::exec_begin_and_helios_setting(
                        &ran[0],
                        &ran[1],
                        Some(&frames),
                        conns,
                        current_node,
                        sharding,
                        session,
                        state,
                        config,
                    )
                    .await?
                    {
                        client
                            .write_all(&wire)
                            .await
                            .map_err(|e| ProxyError::Network(format!("Client write error: {e}")))?;
                        return Ok(ShardedExtOutcome::Handled((node, wire.len() as u64)));
                    }
                }
            }
            let rfq = session.last_rfq_status.load(Ordering::Relaxed);
            if is_show_helios_tenant(&sql) {
                let tenant = Self::sharded_session_tenant(session).await;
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
            if let Some((is_local, new_tenant)) = parse_set_helios_tenant_scoped(&sql) {
                let is_reset = crate::protocol::skip_leading_comments(&sql)
                    .trim_start()
                    .get(..5)
                    .is_some_and(|p| p.eq_ignore_ascii_case("RESET"));
                let mut wire = Vec::new();
                if is_local && !session.in_transaction.load(Ordering::Relaxed) {
                    wire.extend_from_slice(&Self::create_notice_response(
                        "25P01",
                        "SET LOCAL can only be used in transaction blocks",
                    ));
                } else {
                    if is_local {
                        let prev = session.tenant_override.lock().clone();
                        sharding.with_session_extras_mut(session, |extras| {
                            if extras.saved_tenant_override.is_none() {
                                extras.saved_tenant_override = Some(prev);
                            }
                        });
                    }
                    *session.tenant_override.lock() = new_tenant;
                }
                wire.extend_from_slice(&Self::build_ext_control_reply(
                    &frames,
                    if is_reset { "RESET" } else { "SET" },
                    None,
                    &result_formats,
                    rfq,
                ));
                client
                    .write_all(&wire)
                    .await
                    .map_err(|e| ProxyError::Network(format!("Client write error: {e}")))?;
                return Ok(ShardedExtOutcome::Handled((None, wire.len() as u64)));
            }
            if let Some((is_local, res)) = parse_set_helios_shard_scoped(&sql) {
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
                        let mut wire = Vec::new();
                        if is_local && !session.in_transaction.load(Ordering::Relaxed) {
                            wire.extend_from_slice(&Self::create_notice_response(
                                "25P01",
                                "SET LOCAL can only be used in transaction blocks",
                            ));
                        } else {
                            if is_local {
                                let prev = session.shard_override.lock().clone();
                                sharding.with_session_extras_mut(session, |extras| {
                                    if extras.saved_shard_override.is_none() {
                                        extras.saved_shard_override = Some(prev);
                                    }
                                });
                            }
                            *session.shard_override.lock() = val_opt;
                        }
                        wire.extend_from_slice(&Self::build_ext_control_reply(
                            &frames,
                            if is_reset { "RESET" } else { "SET" },
                            None,
                            &result_formats,
                            rfq,
                        ));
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
                sharding.with_session_extras_mut(session, |extras| {
                    extras.saved_shard_override = None;
                    extras.saved_tenant_override = None;
                    extras.cursors.clear();
                });
            }
        }

        // Pure prepare / describe / close batches (`PQprepare`: Parse + Describe + Sync) have no
        // bound parameters yet; forward them directly to a healthy shard primary without running
        // key extraction on empty `binds`.
        if !has_bind && !has_execute {
            let open = Self::open_tx_shard(session, current_node);
            if let Some(primary) =
                open.or_else(|| Self::pick_prepare_shard_primary(&snap, current_node))
            {
                return Ok(ShardedExtOutcome::ForceTarget {
                    addr: primary,
                    offloaded: false,
                    fallback_primary: None,
                });
            }
            return Ok(ShardedExtOutcome::NotApplicable);
        }

        let tenant = Self::sharded_session_tenant(session).await;
        let override_val = session.shard_override.lock().clone();
        let mut snap = snap;
        // Prove the target shard for EVERY bound/executed statement in a multi-statement
        // Extended-protocol batch so later statements are never silently misrouted.
        match Self::prove_extended_batch_plan(
            &frames,
            ext,
            registry,
            &snap,
            sharding,
            override_val.as_deref(),
            tenant.as_deref(),
            in_tx,
            current_node,
        ) {
            BatchProof::Single => {}
            BatchProof::Passthrough => {
                if has_execute {
                    if let Some(node) = Self::open_tx_shard(session, current_node) {
                        Self::note_shard_use(session, &node, ShardUse::Unlisted);
                    }
                }
                return Ok(ShardedExtOutcome::NotApplicable);
            }
            BatchProof::Refuse(sqlstate, message) => {
                // Pre-dispatch refusal: no statement was sent to any shard, so keep
                // the client's current transaction status (`I`, `T`, or `E`) rather
                // than aborting a healthy open transaction.
                let st = status;
                Self::note_ready_for_query(session, st, true);
                let mut wire = Self::create_error_response(sqlstate, &message);
                if ext.wait_ready {
                    wire.extend_from_slice(&Self::create_ready_for_query(st));
                }
                return Self::answer_batch(client, session, &wire, ext.wait_ready, None).await;
            }
            BatchProof::SingleShard {
                mut shard_idx,
                mut shard_id,
                mut target_addr,
                slot,
                is_write,
                begin_sql,
            } => {
                if !in_tx {
                    if let Some(bsql) = begin_sql {
                        Self::note_sharded_tx_statement(session, &bsql, false);
                    }
                }
                let hold_deadline = tokio::time::Instant::now() + config.write_timeout();
                match Self::hold_for_slot_handover(
                    SlotHoldCtx {
                        may_hold: is_write || state.switchover.hold_reads,
                        shard_id: &shard_id,
                        slot,
                        deadline: hold_deadline,
                    },
                    sharding,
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
                        if let Some(s) = slot {
                            if let Some(new_idx) = snap.shard_for_slot(s) {
                                shard_idx = new_idx;
                            }
                        }
                        if let Some(s) = snap.shards.get(shard_idx) {
                            shard_id = s.id.clone();
                            target_addr = s.primary.clone();
                        }
                    }
                    Ok(false) => {}
                }
                let _ = &shard_id;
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
                    if is_write {
                        if let Some(reason) = sharding.replication.fenced_reason(&shard_id) {
                            let mut wire = Self::create_error_response("57P03", &reason);
                            if ext.wait_ready {
                                wire.extend_from_slice(&Self::create_ready_for_query(
                                    session.last_rfq_status.load(Ordering::Relaxed),
                                ));
                            }
                            client.write_all(&wire).await.map_err(|e| {
                                ProxyError::Network(format!("Client write error: {e}"))
                            })?;
                            return Ok(ShardedExtOutcome::Handled((None, wire.len() as u64)));
                        }
                    }
                    (target_addr.clone(), false)
                };
                if in_tx && (has_execute || has_bind) {
                    if let Err((code, msg)) = Self::join_sharded_tx(
                        &exec_addr,
                        ShardUse::of(is_write),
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
                        Self::note_ready_for_query(session, b'E', true);
                        let mut wire = Self::create_error_response(code, &msg);
                        if ext.wait_ready {
                            wire.extend_from_slice(&Self::create_ready_for_query(b'E'));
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
                return Ok(ShardedExtOutcome::ForceTarget {
                    addr: exec_addr,
                    offloaded,
                    fallback_primary: offloaded.then_some(target_addr),
                });
            }
        }
        if let Some(tbl) = columnless_write_needs_schema(&sql, &snap) {
            let (user, pass, db, _) = Self::sharded_session_creds(session, config).await;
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

        let copies = matches!(plan, RoutePlan::CopySplit { .. }) && snap.shards.len() > 1;
        let whole = ext.wait_ready && has_execute;
        let on_one_shard = Self::stays_on_one_shard(&plan, &snap, session, current_node);
        let placed = matches!(
            plan,
            RoutePlan::Passthrough | RoutePlan::Refuse { .. } | RoutePlan::SingleShard { .. }
        );
        // Part of it would go to one shard, and the rest of it after that.
        // (Outside a transaction a `Bind` that a Sync ends leaves nothing.)
        let split = !placed
            && !whole
            && if in_tx {
                !on_one_shard
            } else {
                !ext.wait_ready && Self::runs_on_several_shards(&plan, &snap)
            };
        let refusal = if mixed && !on_one_shard {
            Some((END_AMONG_OTHERS, status))
        } else if copies {
            Some((COPY_NEEDS_SIMPLE_QUERY, if in_tx { b'E' } else { status }))
        } else if split {
            Some((PORTAL_ON_SEVERAL_SHARDS, if in_tx { b'E' } else { status }))
        } else {
            None
        };
        if let Some((message, status)) = refusal {
            if status == b'E' {
                // Its shard does not know that the transaction failed: as a
                // participant it is rolled back, also by a COMMIT.
                if let Some(node) = Self::open_tx_shard(session, current_node) {
                    Self::note_shard_use(session, &node, ShardUse::Read);
                }
            }
            Self::note_ready_for_query(session, status, true);
            let mut wire = Self::create_error_response("0A000", message);
            if ext.wait_ready {
                wire.extend_from_slice(&Self::create_ready_for_query(status));
            }
            return Self::answer_batch(client, session, &wire, ext.wait_ready, None).await;
        }

        match plan {
            RoutePlan::Passthrough => {
                if has_execute {
                    if let Some(node) = Self::open_tx_shard(session, current_node) {
                        Self::note_shard_use(session, &node, ShardUse::Unlisted);
                    }
                }
                Ok(ShardedExtOutcome::NotApplicable)
            }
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
                let hold_deadline = tokio::time::Instant::now() + config.write_timeout();
                match Self::hold_for_slot_handover(
                    SlotHoldCtx {
                        may_hold: is_write || state.switchover.hold_reads,
                        shard_id: &shard_id,
                        slot,
                        deadline: hold_deadline,
                    },
                    sharding,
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
                        match plan {
                            RoutePlan::SingleShard {
                                shard_idx: new_idx,
                                shard_id: new_id,
                                target_addr: new_a,
                                ..
                            } => {
                                shard_idx = new_idx;
                                shard_id = new_id;
                                target_addr = new_a;
                            }
                            RoutePlan::Refuse {
                                sqlstate, message, ..
                            } => {
                                let mut wire = Self::create_error_response(sqlstate, &message);
                                if ext.wait_ready {
                                    wire.extend_from_slice(&Self::create_ready_for_query(
                                        session.last_rfq_status.load(Ordering::Relaxed),
                                    ));
                                }
                                client.write_all(&wire).await.map_err(|e| {
                                    ProxyError::Network(format!("Client write error: {e}"))
                                })?;
                                return Ok(ShardedExtOutcome::Handled((None, wire.len() as u64)));
                            }
                            _ => {}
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
                    if is_write {
                        if let Some(reason) = sharding.replication.fenced_reason(&shard_id) {
                            let mut wire = Self::create_error_response("57P03", &reason);
                            if ext.wait_ready {
                                wire.extend_from_slice(&Self::create_ready_for_query(
                                    session.last_rfq_status.load(Ordering::Relaxed),
                                ));
                            }
                            client.write_all(&wire).await.map_err(|e| {
                                ProxyError::Network(format!("Client write error: {e}"))
                            })?;
                            return Ok(ShardedExtOutcome::Handled((None, wire.len() as u64)));
                        }
                    }
                    (target_addr.clone(), false)
                };

                #[cfg(feature = "lag-routing")]
                if is_write && has_execute && config.lag_routing.enabled {
                    *session.last_write_at.write().await = Some(std::time::Instant::now());
                }

                if in_tx && (has_execute || has_bind) {
                    if let Err((code, msg)) = Self::join_sharded_tx(
                        &exec_addr,
                        ShardUse::of(is_write),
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
                        // The statement failed, and its transaction with it.
                        Self::note_ready_for_query(session, b'E', true);
                        let mut wire = Self::create_error_response(code, &msg);
                        if ext.wait_ready {
                            wire.extend_from_slice(&Self::create_ready_for_query(b'E'));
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
                let out = Box::pin(Self::exec_streaming_scatter(StreamingScatterArgs {
                    client,
                    conns,
                    current_node,
                    shard_indices,
                    scatter_plan: &scatter_plan,
                    snap: &snap,
                    in_tx,
                    result_formats: &result_formats,
                    emit_row_description: false,
                    ext_frames: &frames,
                    parsed_oids: &parsed_oids,
                    rfq_status: rfq,
                    sharding,
                    session,
                    state,
                    config,
                }))
                .await?;
                if out.offloaded_count > 0 {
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
                    out.rows_emitted,
                    out.error_sqlstate,
                )
                .await;
                Ok(ShardedExtOutcome::Handled((None, out.bytes_written)))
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
                        *set_broadcaster_guc,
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
                let mut param_stmt = renumber_shard_insert_params(&sql, &binds, &parsed_oids);
                param_stmt.result_formats = result_formats.clone();
                let (user, pass, db, _) = Self::sharded_session_creds(session, config).await;
                let cfgs = Self::shard_logins(
                    shard_indices,
                    &user,
                    pass.as_deref(),
                    db.as_deref(),
                    sharding,
                    state,
                    config,
                );
                let mut participants = Vec::with_capacity(shard_indices.len());
                for idx in shard_indices {
                    if let Some((sid, bcfg)) = cfgs.get(idx) {
                        let stmts = if set_guc {
                            vec![
                                ShardParamStmt::plain(
                                    "SET LOCAL hdb.reference_broadcast = 'on'".to_string(),
                                ),
                                param_stmt.clone(),
                            ]
                        } else {
                            vec![param_stmt.clone()]
                        };
                        participants.push((sid.clone(), bcfg.clone(), stmts));
                    }
                }
                match sharding
                    .two_phase
                    .execute_on_shards_detailed(
                        participants,
                        effective_2pc,
                        is_ref,
                        TwoPhaseFaultPoint::None,
                    )
                    .await
                {
                    Ok(outcome) => {
                        if matches!(plan, RoutePlan::DdlFanOut { .. }) {
                            sharding.invalidate_caches();
                            Self::sync_ddl_table_columns(&sql, sharding);
                        }
                        let reply = Self::encode_ext_write_outcome(&frames, &sql, &outcome, rfq);
                        client
                            .write_all(&reply)
                            .await
                            .map_err(|e| ProxyError::Network(format!("Client write error: {e}")))?;
                        Ok(ShardedExtOutcome::Handled((None, reply.len() as u64)))
                    }
                    Err((code, msg)) => {
                        let mut wire =
                            Self::create_error_response(code.as_deref().unwrap_or("0A000"), &msg);
                        wire.extend_from_slice(&Self::create_ready_for_query(rfq));
                        client
                            .write_all(&wire)
                            .await
                            .map_err(|e| ProxyError::Network(format!("Client write error: {e}")))?;
                        Ok(ShardedExtOutcome::Handled((None, wire.len() as u64)))
                    }
                }
            }
            RoutePlan::MultiRowInsertSplit {
                ref insert_prefix,
                ref insert_suffix,
                ref per_shard_rows,
                ..
            } if ext.wait_ready && has_execute => {
                // Keep original `$n` placeholders and raw Bind parameter frames
                // (OID, format code, bytes) per shard so undeclared binary text
                // parameters like `Param::binary(0, b"one")` are never mangled to hex!
                sharding
                    .metrics
                    .fanout_queries_total
                    .fetch_add(1, Ordering::Relaxed);
                let built = build_per_shard_inserts_with_suffix(
                    insert_prefix,
                    per_shard_rows,
                    insert_suffix,
                );
                let param_built: Vec<(usize, ShardParamStmt)> = built
                    .into_iter()
                    .map(|(idx, sql_stmt, _)| {
                        let mut ps = renumber_shard_insert_params(&sql_stmt, &binds, &parsed_oids);
                        ps.result_formats = result_formats.clone();
                        (idx, ps)
                    })
                    .collect();
                if in_tx {
                    let (simple_wire, rfq_out) = match ShardedTx::new(session)
                        .exec_split_insert_params_in_tx(
                            &param_built,
                            &snap,
                            current_node,
                            sharding,
                            conns,
                            state,
                            config,
                        )
                        .await
                    {
                        Ok(outcome) => {
                            let reply =
                                Self::encode_ext_write_outcome(&frames, "INSERT", &outcome, b'T');
                            client.write_all(&reply).await.map_err(|e| {
                                ProxyError::Network(format!("Client write error: {e}"))
                            })?;
                            return Ok(ShardedExtOutcome::Handled((None, reply.len() as u64)));
                        }
                        Err(err_frame) => (err_frame, b'E'),
                    };
                    let reply =
                        Self::build_ext_tx_reply(&frames, &simple_wire, ext.wait_ready, rfq_out);
                    client
                        .write_all(&reply)
                        .await
                        .map_err(|e| ProxyError::Network(format!("Client write error: {e}")))?;
                    return Ok(ShardedExtOutcome::Handled((None, reply.len() as u64)));
                }
                let indices: Vec<usize> = param_built.iter().map(|(i, _)| *i).collect();
                let rfq = session.last_rfq_status.load(Ordering::Relaxed);
                let effective_2pc = match sharding.resolve_two_phase_for_shards(&indices) {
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
                let (user, pass, db, _) = Self::sharded_session_creds(session, config).await;
                let cfgs = Self::shard_logins(
                    &indices,
                    &user,
                    pass.as_deref(),
                    db.as_deref(),
                    sharding,
                    state,
                    config,
                );
                let mut participants = Vec::with_capacity(param_built.len());
                for (idx, param_stmt) in param_built {
                    if let Some((sid, bcfg)) = cfgs.get(&idx) {
                        participants.push((sid.clone(), bcfg.clone(), vec![param_stmt]));
                    }
                }
                match sharding
                    .two_phase
                    .execute_on_shards_detailed(
                        participants,
                        effective_2pc,
                        false,
                        TwoPhaseFaultPoint::None,
                    )
                    .await
                {
                    Ok(outcome) => {
                        let reply =
                            Self::encode_ext_write_outcome(&frames, "INSERT", &outcome, rfq);
                        client
                            .write_all(&reply)
                            .await
                            .map_err(|e| ProxyError::Network(format!("Client write error: {e}")))?;
                        Ok(ShardedExtOutcome::Handled((None, reply.len() as u64)))
                    }
                    Err((code, msg)) => {
                        let mut wire =
                            Self::create_error_response(code.as_deref().unwrap_or("0A000"), &msg);
                        wire.extend_from_slice(&Self::create_ready_for_query(rfq));
                        client
                            .write_all(&wire)
                            .await
                            .map_err(|e| ProxyError::Network(format!("Client write error: {e}")))?;
                        Ok(ShardedExtOutcome::Handled((None, wire.len() as u64)))
                    }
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
            } if !whole => {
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

    /// Make the shard at `target_addr` part of the session's open transaction,
    /// with a `BEGIN` there when it is new to it. An error is the SQLSTATE and
    /// message for the client: the statement must not be sent then, because
    /// on that shard it would run outside the transaction.
    #[allow(clippy::too_many_arguments)]
    async fn join_sharded_tx(
        target_addr: &str,
        shard_use: ShardUse,
        current_node: Option<&str>,
        is_reference_broadcast: bool,
        sharding: &Arc<ShardRuntime>,
        conns: &mut ConnMap,
        session: &Arc<ClientSession>,
        state: &Arc<ServerState>,
        config: &ProxyConfig,
    ) -> std::result::Result<(), (&'static str, String)> {
        if session.last_rfq_status.load(Ordering::Relaxed) == b'E' {
            return Err((
                "25P02",
                "current transaction is aborted, commands ignored until end of transaction block"
                    .to_string(),
            ));
        }
        let (known, open, mut writers) = {
            let mut parts = session.sharded_tx_participants();
            if parts.is_empty() {
                // `BEGIN` went there.
                let begun = current_node.filter(|node| *node != target_addr);
                parts.extend(begun.map(|node| (node.to_string(), ShardUse::Read)));
            }
            let known = parts.iter().find(|(addr, _)| addr == target_addr);
            let writers: Vec<String> = parts
                .iter()
                .filter(|(addr, used)| addr != target_addr && *used == ShardUse::Wrote)
                .map(|(addr, _)| addr.clone())
                .collect();
            (known.map(|(_, used)| *used), !parts.is_empty(), writers)
        };
        if known.is_some() && !conns.contains_key(target_addr) {
            return Err((
                "40001",
                format!(
                    "the connection to shard {target_addr} was lost during the transaction; \
                     roll it back and try again"
                ),
            ));
        }
        if shard_use == ShardUse::Wrote
            && known != Some(ShardUse::Wrote)
            && !writers.is_empty()
            && !is_reference_broadcast
        {
            writers.push(target_addr.to_string());
            match sharding.resolve_two_phase_for_addrs(&writers) {
                Ok(true) => {}
                Ok(false) => {
                    return Err((
                        "0A000",
                        "cross-shard write transaction refused because 2PC is disabled \
                         (or unavailable on HeliosDB-Nano)"
                            .to_string(),
                    ));
                }
                Err(refused) => return Err(refused),
            }
        }
        if known.is_none() && open {
            if let Err(e) = Self::ensure_conn(conns, target_addr, session, config, state).await {
                let code = match e {
                    ProxyError::PoolExhausted(_) => SQLSTATE_TOO_MANY_CONNECTIONS,
                    _ => "08006",
                };
                return Err((
                    code,
                    format!("shard {target_addr} cannot join the transaction: {e}"),
                ));
            }
            let mut begin = session.sharded_tx_begin().clone();
            if begin.is_empty() {
                begin.push_str("BEGIN");
            }
            if begin.len() > MAX_SHARDED_TX_BEGIN {
                return Err((
                    "54001",
                    "the transaction has too many savepoints for another shard to join it"
                        .to_string(),
                ));
            }
            let begun = Self::run_on_shards([(target_addr, begin)], conns, state).await;
            if let Some(problem) = begun.into_iter().find_map(|(_, reply)| reply.problem()) {
                conns.remove(target_addr);
                return Err((
                    "08006",
                    format!("shard {target_addr} cannot join the transaction: {problem}"),
                ));
            }
        }
        Self::note_shard_use(session, target_addr, shard_use);
        Ok(())
    }

    /// Remember what the session's open transaction does on the shard `addr`.
    fn note_shard_use(session: &ClientSession, addr: &str, shard_use: ShardUse) {
        let mut parts = session.sharded_tx_participants();
        match parts.iter_mut().find(|(known, _)| known == addr) {
            Some((_, used)) => *used = shard_use.max(*used),
            None => parts.push((addr.to_string(), shard_use)),
        }
    }

    /// Tell the two-phase commit coordinator the TLS server names of
    /// `[[nodes]] tls_sni`: it opens connections of its own.
    pub(super) fn note_shard_tls_names(state: &ServerState, config: &ProxyConfig) {
        if let Some(sharding) = &state.sharding {
            let named = config.nodes.iter().filter_map(|node| {
                let name = config.node_tls_sni(node.address())?;
                Some((node.address().to_string(), name.to_string()))
            });
            sharding.two_phase.set_tls_names(named.collect());
        }
    }

    /// Finish the cross-shard transactions that a crash or a lost shard left
    /// prepared: at startup, and later whenever one is in doubt, every
    /// `[health] check_interval_secs`. The transactions of an earlier process
    /// are ended with the `[health]` login.
    pub(super) fn spawn_two_phase_recovery(&self) {
        let state = self.state.clone();
        let Some(sharding) = state.sharding.clone() else {
            return;
        };
        Self::note_shard_tls_names(&state, &self.config);
        self.spawn_shard_replication_monitor();
        if sharding.config.resolved_two_phase_mode() == TwoPhaseCommitMode::Off
            && sharding.config.two_phase_journal_dir.is_none()
        {
            return;
        }
        let mut shutdown = self.shutdown_tx.subscribe();
        tokio::spawn(async move {
            let mut known_problem = String::new();
            loop {
                let config = state.live_config.load_full();
                if sharding.two_phase.recovery_pending() {
                    let health = &config.health;
                    let shards: Vec<usize> = (0..sharding.map.snapshot().shards.len()).collect();
                    let mut logins = Self::shard_logins(
                        &shards,
                        health.user.as_deref().unwrap_or("postgres"),
                        health.password.as_deref(),
                        Some(health.database.as_deref().unwrap_or("postgres")),
                        &sharding,
                        &state,
                        &config,
                    );
                    let shards: Vec<_> = shards.iter().filter_map(|i| logins.remove(i)).collect();
                    match sharding.two_phase.recover_in_doubt(&shards).await {
                        Ok(ended) => {
                            if ended > 0 || !known_problem.is_empty() {
                                tracing::info!(
                                    ended,
                                    "no cross-shard transaction is left unfinished"
                                );
                            }
                            known_problem.clear();
                        }
                        // Repeated only when it changes: a shard can stay away.
                        Err(problem) if problem != known_problem => {
                            tracing::warn!(
                                %problem,
                                "cross-shard transactions cannot be finished yet; the proxy goes on trying"
                            );
                            known_problem = problem;
                        }
                        Err(_) => {}
                    }
                }
                let pause = Duration::from_secs(config.health.check_interval_secs.max(1));
                tokio::select! {
                    () = tokio::time::sleep(pause) => {}
                    _ = shutdown.recv() => return,
                }
            }
        });
    }

    /// Background per-shard replication monitor: polls each shard's primary and
    /// standbys in isolation (`ShardReplicationManager`) so primary promotions
    /// and split-brain conflicts follow monotonic timeline fencing per shard
    /// without cross-shard bleed.
    pub(super) fn spawn_shard_replication_monitor(&self) {
        let state = self.state.clone();
        let Some(sharding) = state.sharding.clone() else {
            return;
        };
        if !sharding.replication.any_has_replicas() {
            return;
        }
        let mut shutdown = self.shutdown_tx.subscribe();
        tokio::spawn(async move {
            loop {
                let config = state.live_config.load_full();
                let rep_cfg = sharding.replication.config();
                sharding
                    .replication
                    .sync_from_snapshot(&sharding.map.snapshot());
                let user = config
                    .health
                    .user
                    .as_deref()
                    .unwrap_or(&config.topology.user)
                    .to_string();
                let pass = config
                    .health
                    .password
                    .clone()
                    .or_else(|| config.topology.password.clone());
                let db = config
                    .health
                    .database
                    .as_deref()
                    .unwrap_or(&config.topology.database)
                    .to_string();
                let tls_mode = config.backend_tls_mode();
                let tls_config = state.backend_tls_config.load_full();
                let timeout = Duration::from_millis(rep_cfg.probe_timeout_ms.max(100));

                let outcomes = sharding
                    .replication
                    .poll_all_shards(
                        false,
                        |addr| {
                            let (host, port_s) = addr.rsplit_once(':')?;
                            let port: u16 = port_s.parse().ok()?;
                            let cfg = crate::backend::BackendConfig {
                                host: host.to_string(),
                                port,
                                user: user.clone(),
                                password: pass.clone(),
                                database: Some(db.clone()),
                                application_name: Some("heliosdb-proxy-shard-repl".into()),
                                tls_mode,
                                connect_timeout: timeout,
                                query_timeout: timeout,
                                tls_config: tls_config.clone(),
                            };
                            let sni = config.node_tls_sni(addr).map(str::to_string);
                            Some((cfg, sni))
                        },
                        &sharding.map,
                    )
                    .await;

                let mut changed = false;
                for (shard_id, outcome) in outcomes {
                    match outcome {
                        crate::sharding::ShardPollOutcome::Promoted {
                            old_primary,
                            new_primary,
                            timeline,
                            epoch,
                            map_version,
                        } => {
                            changed = true;
                            tracing::info!(
                                shard = %shard_id,
                                old_primary = ?old_primary,
                                new_primary = %new_primary,
                                timeline = ?timeline,
                                epoch,
                                map_version,
                                "shard replication group followed primary promotion"
                            );
                        }
                        crate::sharding::ShardPollOutcome::FencedConflict { timeline_floor } => {
                            changed = true;
                            tracing::warn!(
                                shard = %shard_id,
                                timeline_floor = ?timeline_floor,
                                "shard replication group fenced writes on authority conflict"
                            );
                        }
                        crate::sharding::ShardPollOutcome::RejectedStale {
                            candidate,
                            timeline,
                            fenced_floor,
                        } => {
                            tracing::warn!(
                                shard = %shard_id,
                                candidate = %candidate,
                                timeline = ?timeline,
                                fenced_floor = ?fenced_floor,
                                "shard replication group rejected stale primary report"
                            );
                        }
                        crate::sharding::ShardPollOutcome::Unchanged { .. }
                        | crate::sharding::ShardPollOutcome::NoWritablePrimary => {}
                    }
                }
                if changed {
                    sharding.invalidate_caches();
                }

                // Sync probed shard-member health into `state.health` so new
                // client logins stop dialing a dead primary immediately after
                // a shard group detects failure/promotion.
                let mut observed_health: Vec<(String, bool)> = Vec::new();
                for sid in sharding.replication.shard_ids() {
                    if let Some(grp) = sharding.replication.group(&sid) {
                        let st = grp.snapshot_status();
                        for m in st.members {
                            observed_health.push((m.addr, m.healthy));
                        }
                    }
                }
                if !observed_health.is_empty() {
                    let cur_health = state.health.load();
                    let needs_sync = observed_health.iter().any(|(addr, healthy)| {
                        cur_health
                            .get(addr.as_str())
                            .is_some_and(|h| h.healthy != *healthy)
                    });
                    if needs_sync {
                        let now = chrono::Utc::now();
                        let mut next = (**cur_health).clone();
                        for (addr, healthy) in observed_health {
                            if let Some(entry) = next.get_mut(&addr) {
                                entry.healthy = healthy;
                                entry.last_check = now;
                                if healthy {
                                    entry.failure_count = 0;
                                    entry.last_error = None;
                                } else {
                                    entry.failure_count = entry.failure_count.saturating_add(1);
                                }
                            }
                        }
                        state.health.store(Arc::new(next));
                    }
                }

                let pause = Duration::from_millis(rep_cfg.poll_interval_ms.max(25));
                tokio::select! {
                    () = tokio::time::sleep(pause) => {}
                    _ = shutdown.recv() => return,
                }
            }
        });
    }

    /// How this session logs in to the shards `indices`, under the `[tls]`
    /// settings for backends.
    pub(super) fn shard_logins(
        indices: &[usize],
        user: &str,
        pass: Option<&str>,
        db: Option<&str>,
        sharding: &ShardRuntime,
        state: &ServerState,
        config: &ProxyConfig,
    ) -> HashMap<usize, (String, crate::backend::BackendConfig)> {
        let tls = state.backend_tls_config.load_full();
        sharding.shard_backend_configs(indices, user, pass, db, config.backend_tls_mode(), tls)
    }

    /// End an explicit transaction that is open on several shards. The client
    /// is told `COMMIT` only when every shard confirmed it. When one of them
    /// aborted, refuses or is gone, the others are rolled back as long as none
    /// has committed, and the client gets that shard's error.
    async fn finish_multi_shard_tx(
        is_commit: bool,
        participants: &[(String, ShardUse)],
        sharding: &Arc<ShardRuntime>,
        conns: &mut ConnMap,
        session: &Arc<ClientSession>,
        state: &Arc<ServerState>,
        config: &ProxyConfig,
    ) -> Vec<u8> {
        let aborted = session.last_rfq_status.load(Ordering::Relaxed) == b'E';
        let ended = if is_commit && !aborted {
            Self::commit_shards(participants, sharding, conns, session, state, config).await
        } else {
            let all: Vec<&str> = participants.iter().map(|(a, _)| a.as_str()).collect();
            Self::roll_back_shards(&all, conns, state).await;
            Err(NotCommitted::RolledBack)
        };
        let error = match ended {
            Ok(()) => {
                Self::note_ready_for_query(session, b'I', false);
                return Self::encode_tag_and_rfq("COMMIT", b'I');
            }
            // Asked for, or PostgreSQL's answer to COMMIT after an error.
            Err(NotCommitted::RolledBack) => {
                Self::note_ready_for_query(session, b'I', false);
                return Self::encode_tag_and_rfq("ROLLBACK", b'I');
            }
            Err(NotCommitted::Refused(frame)) => frame,
            Err(NotCommitted::Failed(code, message)) => Self::create_error_response(code, &message),
        };
        Self::note_ready_for_query(session, b'I', true);
        [error, Self::create_ready_for_query(b'I')].concat()
    }

    /// Commit a transaction that is open on `participants`: first where it only
    /// read, then where it wrote, so that a shard which refuses can still have
    /// everything rolled back. Shards with statements on unlisted tables have
    /// no part in the two-phase commit; they commit last of all, just before
    /// its decision is logged.
    async fn commit_shards(
        participants: &[(String, ShardUse)],
        sharding: &Arc<ShardRuntime>,
        conns: &mut ConnMap,
        session: &Arc<ClientSession>,
        state: &Arc<ServerState>,
        config: &ProxyConfig,
    ) -> std::result::Result<(), NotCommitted> {
        let used = |wanted: ShardUse| -> Vec<String> {
            participants
                .iter()
                .filter(|(_, used)| *used == wanted)
                .map(|(addr, _)| addr.clone())
                .collect()
        };
        let writers = used(ShardUse::Wrote);
        let unlisted = used(ShardUse::Unlisted);
        let all: Vec<&str> = participants.iter().map(|(a, _)| a.as_str()).collect();

        let lost = all.iter().find(|addr| !conns.contains_key(**addr));
        let failed = match lost {
            Some(addr) => Some(NotCommitted::lost(addr, "during the transaction")),
            None => {
                let readers = used(ShardUse::Read);
                let statements = readers.iter().map(|a| (a.as_str(), "COMMIT".to_string()));
                Self::run_on_shards(statements, conns, state)
                    .await
                    .into_iter()
                    .find_map(|(addr, reply)| reply.not_done(&addr))
            }
        };
        if let Some(why) = failed {
            Self::roll_back_shards(&all, conns, state).await;
            return Err(why.nothing_stored());
        }

        let two_phase = writers.len() > 1
            && sharding
                .resolve_two_phase_for_addrs(&writers)
                .unwrap_or(false);
        if two_phase {
            return Self::commit_two_phase(
                &writers, &unlisted, sharding, conns, session, state, config,
            )
            .await;
        }
        if let Err(why) = Self::commit_each(&writers, &[], conns, state).await {
            Self::roll_back_shards(&all, conns, state).await;
            return Err(why);
        }
        Self::commit_each(&unlisted, &writers, conns, state).await
    }

    /// `COMMIT` on each of `addrs`, side by side. When one does not confirm it
    /// although others have committed (`before` names those of earlier steps),
    /// the client is told which: nothing can undo that any more.
    async fn commit_each(
        addrs: &[String],
        before: &[String],
        conns: &mut ConnMap,
        state: &Arc<ServerState>,
    ) -> std::result::Result<(), NotCommitted> {
        let statements = addrs.iter().map(|a| (a.as_str(), "COMMIT".to_string()));
        let mut committed = before.to_vec();
        let mut failed = Vec::new();
        let mut unknown = false;
        for (addr, reply) in Self::run_on_shards(statements, conns, state).await {
            unknown |= matches!(reply, ShardReply::Lost(_));
            match reply.not_done(&addr) {
                None => committed.push(addr),
                Some(why) => failed.push((addr, why)),
            }
        }
        if committed.is_empty() && !unknown {
            // Nothing is stored anywhere.
            let why = failed.into_iter().next();
            return why.map_or(Ok(()), |(_, why)| Err(why.nothing_stored()));
        }
        if failed.is_empty() {
            return Ok(());
        }
        let failed: Vec<String> = failed.into_iter().map(|(addr, _)| addr).collect();
        let mut message = format!("shard {} did not confirm COMMIT", failed.join(", "));
        if !committed.is_empty() {
            message += &format!(", but shard {} has committed", committed.join(", "));
        }
        Err(NotCommitted::Failed("08007", message))
    }

    /// Two-phase commit of the open transactions on `writers`, on the
    /// session's own connections: `PREPARE TRANSACTION` on each, `COMMIT` on
    /// the shards of `unlisted`, the decision in the coordinator's log,
    /// `COMMIT PREPARED` on each.
    async fn commit_two_phase(
        writers: &[String],
        unlisted: &[String],
        sharding: &Arc<ShardRuntime>,
        conns: &mut ConnMap,
        session: &Arc<ClientSession>,
        state: &Arc<ServerState>,
        config: &ProxyConfig,
    ) -> std::result::Result<(), NotCommitted> {
        // How to finish the parts when a connection of the session is lost.
        let (user, pass, db, _) = Self::sharded_session_creds(session, config).await;
        let snap = sharding.map.snapshot();
        let parts: Option<Vec<_>> = writers
            .iter()
            .map(|addr| {
                let id = snap
                    .addr_to_shard
                    .get(addr)
                    .and_then(|&idx| snap.shards.get(idx))
                    .map_or_else(|| addr.clone(), |s| s.id.clone());
                let login = sharding.backend_config(
                    addr,
                    &user,
                    pass.as_deref(),
                    db.as_deref(),
                    config.backend_tls_mode(),
                    state.backend_tls_config.load_full(),
                )?;
                Some((id, login))
            })
            .collect();
        let all: Vec<&str> = writers.iter().map(String::as_str).collect();
        let others: Vec<&str> = unlisted.iter().map(String::as_str).collect();
        let begun = match parts {
            Some(parts) => sharding.two_phase.begin_async(parts).await,
            None => Err(std::io::Error::other("a shard address is not host:port")),
        };
        let mut tx = match begun {
            Ok(tx) => tx,
            Err(e) => {
                Self::roll_back_shards(&[all, others].concat(), conns, state).await;
                return Err(NotCommitted::no_log(&e));
            }
        };

        let mut failed = None;
        let mut unanswered = None;
        for (i, addr) in writers.iter().enumerate() {
            let sql = format!("PREPARE TRANSACTION '{}'", tx.gid(i).replace('\'', "''"));
            let reply = Self::run_on_shards([(addr.as_str(), sql)], conns, state)
                .await
                .pop()
                .map_or_else(
                    || ShardReply::Lost("no connection".to_string()),
                    |(_, reply)| reply,
                );
            if matches!(reply, ShardReply::Lost(_)) {
                unanswered = Some(i);
            }
            if let Some(why) = reply.not_done(addr) {
                failed = Some((i, why.for_prepare().nothing_stored()));
                break;
            }
        }
        if failed.is_none() {
            if let Err(why) = Self::commit_each(unlisted, &[], conns, state).await {
                failed = Some((writers.len(), why));
            } else if let Err(err) = tx.decide_commit_async().await {
                match err {
                    crate::sharding::write_coord::DecideCommitError::Aborted(e) => {
                        let why = match NotCommitted::no_log(&e) {
                            NotCommitted::Failed(_, message) if !unlisted.is_empty() => {
                                NotCommitted::Failed(
                                    "08007",
                                    format!(
                                        "{message}, but shard {} has committed",
                                        unlisted.join(", ")
                                    ),
                                )
                            }
                            why => why,
                        };
                        failed = Some((writers.len(), why));
                    }
                    crate::sharding::write_coord::DecideCommitError::Uncertain(e) => {
                        let tx_id = tx.tx_id().to_string();
                        drop(tx);
                        return Err(NotCommitted::Failed(
                            "08007",
                            format!(
                                "cross-shard transaction {tx_id} outcome unknown: failed to persist \
                                 commit decision ({e}); prepared transactions remain in doubt for recovery"
                            ),
                        ));
                    }
                }
            }
        }
        if let Some((prepared, why)) = failed {
            let open = [&all[prepared..], &others[..]].concat();
            Self::roll_back_shards(&open, conns, state).await;
            let undone =
                Self::end_prepared_parts(tx, &all[..prepared], unanswered, false, conns, state);
            if let Err(e) = undone.await {
                tracing::warn!(
                    error = %e,
                    "a cross-shard transaction is not rolled back on every shard yet; the proxy goes on"
                );
            }
            return Err(why);
        }
        let tx_id = tx.tx_id().to_string();
        Self::end_prepared_parts(tx, &all, None, true, conns, state)
            .await
            .map_err(|e| NotCommitted::Failed("08007", unconfirmed_commit(&tx_id, &e)))
    }

    /// End the prepared parts of `tx` on `addrs` (its first participants) as
    /// decided: on the session's connections, and where one of these does not
    /// confirm it, on a new connection. What is left is finished by recovery.
    async fn end_prepared_parts(
        tx: CommittingTransaction<'_>,
        addrs: &[&str],
        unanswered: Option<usize>,
        commit: bool,
        conns: &mut ConnMap,
        state: &Arc<ServerState>,
    ) -> std::result::Result<(), String> {
        let replies = Self::run_on_shards(
            addrs
                .iter()
                .enumerate()
                .map(|(i, addr)| (*addr, end_prepared_sql(tx.gid(i), commit))),
            conns,
            state,
        )
        .await;
        let left: Vec<usize> = (0..addrs.len())
            .filter(|&i| {
                !replies
                    .iter()
                    .any(|(addr, reply)| addr == addrs[i] && matches!(reply, ShardReply::Done(_)))
            })
            .collect();
        let maybe: Vec<usize> = left
            .iter()
            .copied()
            .filter(|&i| {
                !replies.iter().any(|(addr, reply)| {
                    addr == addrs[i] && matches!(reply, ShardReply::Refused(_))
                })
            })
            .collect();
        tx.finish(&left, unanswered, &maybe).await
    }

    /// Roll back whatever is open on the session's connections to `addrs`. A
    /// connection that does not confirm it is closed, which has the same
    /// effect.
    async fn roll_back_shards(addrs: &[&str], conns: &mut ConnMap, state: &Arc<ServerState>) {
        let replies = Self::run_on_shards(
            addrs.iter().map(|addr| (*addr, "ROLLBACK".to_string())),
            conns,
            state,
        )
        .await;
        for (addr, reply) in replies {
            if !matches!(reply, ShardReply::Done(_)) {
                conns.remove(&addr);
            }
        }
    }

    /// Run one statement on the session's connection to each of these shards,
    /// side by side. A shard without a connection gives no reply. A connection
    /// that gave no complete answer is closed: the rest of the answer would be
    /// taken for that of the next statement.
    async fn run_on_shards<'a>(
        statements: impl IntoIterator<Item = (&'a str, String)>,
        conns: &mut ConnMap,
        state: &Arc<ServerState>,
    ) -> Vec<(String, ShardReply)> {
        let max_frame = state.limits.max_backend_frame_bytes;
        let read_timeout = state.limits.backend_read_timeout;
        let mut frames: HashMap<&str, (Vec<u8>, &[&str])> = statements
            .into_iter()
            .map(|(addr, query)| {
                // Only these tags are its answer; another is a late one's.
                let expected: &[&str] = match query.split(" '").next() {
                    Some("COMMIT") => &["COMMIT", "ROLLBACK"],
                    Some("ROLLBACK") => &["ROLLBACK"],
                    Some("PREPARE TRANSACTION") => &["PREPARE TRANSACTION", "ROLLBACK"],
                    Some("COMMIT PREPARED") => &["COMMIT PREPARED"],
                    Some("ROLLBACK PREPARED") => &["ROLLBACK PREPARED"],
                    _ => &[],
                };
                let query = crate::protocol::QueryMessage { query };
                (addr, (query.encode().encode().to_vec(), expected))
            })
            .collect();
        let running: Vec<_> = conns
            .iter_mut()
            .filter_map(|(addr, conn)| Some((addr.clone(), frames.remove(addr.as_str())?, conn)))
            .map(|(addr, (frame, expected), conn)| async move {
                conn.ran_sharded();
                let answer = async {
                    conn.stream
                        .write_all(&frame)
                        .await
                        .map_err(|e| ProxyError::Network(format!("write error: {e}")))?;
                    Self::read_complete_simple_response(
                        &mut conn.stream,
                        &mut conn.response_buf,
                        max_frame,
                        Some(read_timeout),
                    )
                    .await
                };
                let reply = match answer.await {
                    Ok(response) => match ShardReply::of(&response.raw) {
                        ShardReply::Done(tag)
                            if !expected.is_empty() && !expected.contains(&tag.as_str()) =>
                        {
                            ShardReply::Lost(format!("unexpected answer {tag}"))
                        }
                        reply => reply,
                    },
                    Err(e) => ShardReply::Lost(e.to_string()),
                };
                (addr, reply)
            })
            .collect();
        let replies = join_all_futures(running).await;
        for (addr, reply) in &replies {
            if matches!(reply, ShardReply::Lost(_)) {
                conns.remove(addr);
            }
        }
        replies
    }

    /// Enforce both `SwitchoverGate` (`HoldScope::ShardRange`) and the durable
    /// `HandoverManager` state machine (`Preparing` / `Holding` / `Cutover`).
    ///
    /// When `[switchover] max_hold_ms` expires while the state machine still marks
    /// the slot range in flight, this keeps holding on `HandoverManager::wait_if_in_flight`
    /// up to `ctx.deadline` (`write_timeout_secs`) and then refuses with retryable
    /// SQLSTATE `57P03` instead of falling back to the old owner.
    async fn hold_for_slot_handover(
        ctx: SlotHoldCtx<'_>,
        sharding: &Arc<ShardRuntime>,
        session: &ClientSession,
        state: &ServerState,
        config: &ProxyConfig,
    ) -> std::result::Result<bool, Vec<u8>> {
        if !ctx.may_hold || session.in_transaction.load(Ordering::Relaxed) {
            return Ok(false);
        }
        if tokio::time::Instant::now() >= ctx.deadline {
            sharding
                .metrics
                .handover_timeouts_total
                .fetch_add(1, Ordering::Relaxed);
            return Err(Self::create_error_response(
                super::switchover::HOLD_TIMEOUT_SQLSTATE,
                "shard slot range handover hold exceeded write_timeout_secs; the statement was not run",
            ));
        }

        let gate_res = tokio::time::timeout_at(
            ctx.deadline,
            Self::switchover_gate_for_slot(
                true,
                Some(ctx.shard_id),
                ctx.slot,
                session,
                state,
                config,
            ),
        )
        .await;
        let gate_held = match gate_res {
            Ok(Ok(held)) => held,
            Ok(Err(resp)) => return Err(resp),
            Err(_elapsed) => {
                sharding
                    .metrics
                    .handover_timeouts_total
                    .fetch_add(1, Ordering::Relaxed);
                return Err(Self::create_error_response(
                    super::switchover::HOLD_TIMEOUT_SQLSTATE,
                    "shard slot range handover hold exceeded write_timeout_secs; the statement was not run",
                ));
            }
        };

        let Some(slot) = ctx.slot else {
            return Ok(gate_held);
        };
        match sharding
            .handover
            .wait_if_in_flight(slot, ctx.deadline)
            .await
        {
            HandoverWaitOutcome::Clear => Ok(gate_held),
            HandoverWaitOutcome::Finalized { .. } | HandoverWaitOutcome::Aborted { .. } => Ok(true),
            HandoverWaitOutcome::TimedOut { phase, range, .. } => {
                sharding
                    .metrics
                    .handover_timeouts_total
                    .fetch_add(1, Ordering::Relaxed);
                Err(Self::create_error_response(
                    super::switchover::HOLD_TIMEOUT_SQLSTATE,
                    &format!(
                        "shard slot range {range} handover (phase={}) did not finalize or abort \
                         within write_timeout_secs; the statement was not run",
                        phase.as_str()
                    ),
                ))
            }
        }
    }

    async fn exec_single_shard_simple(
        client: &mut ClientStream,
        conns: &mut ConnMap,
        call: SingleShardCall<'_>,
        sharding: &Arc<ShardRuntime>,
        session: &Arc<ClientSession>,
        state: &Arc<ServerState>,
        config: &ProxyConfig,
    ) -> Result<SingleShardExec> {
        let SingleShardCall {
            target_addr,
            raw_sql,
            set_broadcaster_guc,
            in_tx,
            routed_slot,
            shard_id,
            can_retry_non_transient,
            can_retry_transient,
            can_retry_broadcaster,
        } = call;
        Self::ensure_conn(conns, target_addr, session, config, state).await?;
        let backend = conns.get_mut(target_addr).ok_or_else(|| {
            ProxyError::Connection(format!("missing connection for shard {target_addr}"))
        })?;
        let max_b = state.limits.max_backend_frame_bytes;
        let read_to = state.limits.backend_read_timeout;

        backend.unnamed_destroyed();
        #[cfg(feature = "pool-modes")]
        if set_broadcaster_guc || Self::stmt_leaves_session_state(raw_sql) {
            backend.ran_sharded();
        }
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

        let mut resp = match Self::read_complete_simple_response(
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
            let end = Self::read_complete_simple_response(
                &mut backend.stream,
                &mut backend.response_buf,
                max_b,
                Some(read_to),
            )
            .await?;
            // A deferred constraint fails here: nothing is stored.
            if !resp.had_error && end.had_error {
                resp = end;
            }
        }

        // Observe ParameterStatus and handle HD001 / HD002 / HD003 shard errors.
        let mut action: Option<SingleShardExec> = None;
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
                        let _ = sharding
                            .map
                            .record_backend_error_for_node(target_addr, &err);
                        match &err {
                            ShardBackendError::SlotRefused {
                                slot,
                                shard_map_version,
                                reason,
                                detail,
                                ..
                            } => {
                                sharding
                                    .metrics
                                    .hd001_retries_total
                                    .fetch_add(1, Ordering::Relaxed);
                                let effective_slot = slot.or(routed_slot);
                                sharding.observe_hd001_signal(
                                    &state.switchover.gate,
                                    shard_id,
                                    effective_slot,
                                    *reason,
                                    *shard_map_version,
                                    parse_hd001_epoch(detail),
                                );
                                let (new_shard, owner) = parse_hd001_redirect(detail);
                                let handover_active = effective_slot.is_some_and(|s| {
                                    sharding.handover.active_for_slot(s).is_some()
                                });
                                let mut moved_owner = false;
                                if let (Some(ns), Some(s)) = (new_shard.as_deref(), effective_slot)
                                {
                                    if !handover_active
                                        && ns != shard_id
                                        && sharding.map.move_slot_range(shard_id, ns, s, s).is_ok()
                                    {
                                        moved_owner = true;
                                    }
                                }
                                sharding.invalidate_caches();
                                if !in_tx && !resp.yield_for_copy {
                                    if reason.is_transient_handover() {
                                        if handover_active {
                                            // State machine holds this slot: loop back into
                                            // `hold_for_slot_handover` without arbitrary sleep.
                                            action = Some(SingleShardExec::RetryWithRedirect {
                                                explicit_target: None,
                                                transient_handover: true,
                                                wait_backoff: false,
                                            });
                                        } else if moved_owner || owner.is_some() {
                                            if can_retry_transient || can_retry_non_transient {
                                                action = Some(SingleShardExec::RetryWithRedirect {
                                                    explicit_target: owner,
                                                    transient_handover: true,
                                                    wait_backoff: false,
                                                });
                                            }
                                        } else if can_retry_transient {
                                            action = Some(SingleShardExec::RetryWithRedirect {
                                                explicit_target: None,
                                                transient_handover: true,
                                                wait_backoff: true,
                                            });
                                        }
                                    } else if *reason == Hd001Reason::Retained {
                                        // Retained old owner: only retry if handover holds the
                                        // slot or ownership actually shifted to a different target.
                                        if handover_active {
                                            action = Some(SingleShardExec::RetryWithRedirect {
                                                explicit_target: None,
                                                transient_handover: true,
                                                wait_backoff: false,
                                            });
                                        } else if can_retry_non_transient
                                            && (moved_owner
                                                || owner
                                                    .as_deref()
                                                    .is_some_and(|a| a != target_addr))
                                        {
                                            action = Some(SingleShardExec::RetryWithRedirect {
                                                explicit_target: owner,
                                                transient_handover: false,
                                                wait_backoff: false,
                                            });
                                        }
                                    } else if can_retry_non_transient {
                                        // NotOwned / MapUnset / MapUnconfirmed: refresh map & retry once.
                                        action = Some(SingleShardExec::RetryWithRedirect {
                                            explicit_target: owner,
                                            transient_handover: false,
                                            wait_backoff: false,
                                        });
                                    }
                                }
                            }
                            ShardBackendError::PinMismatch {
                                shard_map_version,
                                authority_epoch,
                                ..
                            } => {
                                sharding
                                    .metrics
                                    .hd002_retries_total
                                    .fetch_add(1, Ordering::Relaxed);
                                sharding.observe_hd002_signal(
                                    shard_id,
                                    *shard_map_version,
                                    *authority_epoch,
                                );
                                sharding.invalidate_caches();
                                if !in_tx && can_retry_non_transient && !resp.yield_for_copy {
                                    action = Some(SingleShardExec::RetryWithRedirect {
                                        explicit_target: None,
                                        transient_handover: false,
                                        wait_backoff: false,
                                    });
                                }
                            }
                            ShardBackendError::ReferenceBroadcastRequired { detail, .. } => {
                                sharding
                                    .metrics
                                    .hd003_broadcast_retries_total
                                    .fetch_add(1, Ordering::Relaxed);
                                if !in_tx
                                    && !resp.yield_for_copy
                                    && !set_broadcaster_guc
                                    && can_retry_broadcaster
                                {
                                    if sharding.config.reference_broadcast_guc {
                                        action = Some(SingleShardExec::RetryAsBroadcaster);
                                    } else {
                                        let suffix = if detail.is_empty() {
                                            String::new()
                                        } else {
                                            format!(" ({detail})")
                                        };
                                        action = Some(SingleShardExec::Refuse {
                                            code: "HD003",
                                            message: format!(
                                                "reference table write requires broadcaster mode \
                                                 ([sharding] reference_broadcast_guc = true is disabled){suffix}"
                                            ),
                                        });
                                    }
                                }
                            }
                        }
                    }
                }
                _ => {}
            }
            pos += total;
        }

        if let Some(next_action) = action {
            return Ok(next_action);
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
            had_error: resp.had_error,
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
        state: &Arc<ServerState>,
        config: &ProxyConfig,
    ) -> Result<Option<(Option<String>, u64)>> {
        let cfgs = Self::shard_logins(shard_indices, user, pass, db, sharding, state, config);
        let mut participants = Vec::with_capacity(shard_indices.len());
        for idx in shard_indices {
            if let Some((sid, bcfg)) = cfgs.get(idx) {
                let stmts = if set_broadcaster_guc {
                    vec![
                        ShardParamStmt::plain(
                            "SET LOCAL hdb.reference_broadcast = 'on'".to_string(),
                        ),
                        ShardParamStmt::plain(raw_sql.to_string()),
                    ]
                } else {
                    vec![ShardParamStmt::plain(raw_sql.to_string())]
                };
                participants.push((sid.clone(), bcfg.clone(), stmts));
            }
        }
        match sharding
            .two_phase
            .execute_on_shards_detailed(
                participants,
                two_phase,
                is_reference_broadcast,
                TwoPhaseFaultPoint::None,
            )
            .await
        {
            Ok(outcome) => {
                if !is_reference_broadcast {
                    sharding.invalidate_caches();
                    Self::sync_ddl_table_columns(raw_sql, sharding);
                }
                let wire = Self::encode_write_outcome(
                    raw_sql,
                    &outcome,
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
                    code.as_deref().unwrap_or("0A000"),
                    &msg,
                )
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
        sharding: &Arc<ShardRuntime>,
    ) -> (String, bool) {
        if is_write || in_tx || !config.load_balancer.read_write_split || shard.replicas.is_empty()
        {
            return (shard.primary.clone(), false);
        }

        let verified_standbys = sharding.replication.eligible_standbys(&shard.id);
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
            // Never route a standby read to this shard's active primary or to a
            // node that does not belong to this shard's replication group.
            if rep == &shard.primary || !sharding.replication.is_member_of_shard(&shard.id, rep) {
                continue;
            }
            if let Some(ref allowed) = verified_standbys {
                if !allowed.iter().any(|a| a == rep) {
                    continue;
                }
            }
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
        writes: bool,
        query_bytes: &[u8],
        scatter_timeout: Duration,
        sharding: &Arc<ShardRuntime>,
        session: &Arc<ClientSession>,
        state: &Arc<ServerState>,
        config: &ProxyConfig,
    ) -> Result<SimpleResponseBuf> {
        if in_tx {
            Self::join_sharded_tx(
                target_addr,
                ShardUse::of(writes),
                current_node,
                writes,
                sharding,
                conns,
                session,
                state,
                config,
            )
            .await
            .map_err(|(_, message)| ProxyError::Protocol(message))?;
        }
        Self::ensure_conn(conns, target_addr, session, config, state).await?;
        let max_b = state.limits.max_backend_frame_bytes;
        let bc = conns.get_mut(target_addr).ok_or_else(|| {
            ProxyError::Connection(format!("missing connection for shard {target_addr}"))
        })?;
        bc.ran_sharded();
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

    /// Stream-merge a cross-shard `SELECT` directly to `client` with bounded memory,
    /// preserving exact SQLSTATEs, `partial_results` semantics, replica read offload,
    /// and (when compiled with `observability`) parent `pg.scatter` + per-shard child spans.
    async fn exec_streaming_scatter<W>(
        args: StreamingScatterArgs<'_, W>,
    ) -> Result<StreamingScatterOutcome>
    where
        W: tokio::io::AsyncWrite + Unpin + Send,
    {
        let StreamingScatterArgs {
            client,
            conns,
            current_node,
            shard_indices,
            scatter_plan,
            snap,
            in_tx,
            result_formats,
            emit_row_description,
            ext_frames,
            parsed_oids,
            mut rfq_status,
            sharding,
            session,
            state,
            config,
        } = args;

        #[cfg(feature = "observability")]
        let mut scatter_span = crate::observability::pg_client_span(
            "pg.scatter",
            &scatter_plan.original_sql,
            current_node.unwrap_or(""),
            None,
        );

        let scatter_timeout = Duration::from_millis(sharding.config.max_scatter_wait_ms.max(50));
        let max_b = state.limits.max_backend_frame_bytes;
        let max_mem = sharding.config.max_merge_memory_bytes;
        let forward_hdb = config.pool.forward_hdb_params;
        let partial_policy = sharding.config.partial_results;
        let query_frame = crate::protocol::QueryMessage {
            query: scatter_plan.shard_sql.clone(),
        }
        .encode()
        .encode();
        let query_bytes: &[u8] = query_frame.as_ref();
        let writes = writes_in_with(&scatter_plan.shard_sql);

        #[derive(Clone)]
        struct ScatterTarget {
            shard_id: String,
            primary_addr: String,
            exec_addr: String,
            offloaded: bool,
        }

        let mut startup_failures: Vec<ShardStreamError> = Vec::new();
        let mut parallel_targets: Vec<ScatterTarget> = Vec::with_capacity(shard_indices.len());
        let mut overflow_targets: Vec<ScatterTarget> = Vec::new();
        let mut seen_exec_addrs = std::collections::HashSet::with_capacity(shard_indices.len());
        #[cfg(feature = "observability")]
        let mut leg_spans: HashMap<String, crate::observability::layer::ClientSpan> =
            HashMap::with_capacity(shard_indices.len());

        for &idx in shard_indices {
            let Some(s) = snap.shards.get(idx) else {
                continue;
            };
            let (mut exec_addr, mut offloaded) =
                Self::select_shard_read_target(s, writes, in_tx, session, state, config, sharding)
                    .await;
            #[cfg(feature = "observability")]
            let mut leg_span = scatter_span
                .as_ref()
                .map(|parent| parent.child_shard(&s.id, &exec_addr));

            if in_tx {
                if let Err((code, message)) = Self::join_sharded_tx(
                    &exec_addr,
                    ShardUse::of(writes),
                    current_node,
                    writes,
                    sharding,
                    conns,
                    session,
                    state,
                    config,
                )
                .await
                {
                    #[cfg(feature = "observability")]
                    if let Some(span) = leg_span.as_mut() {
                        span.fail("shard error");
                    }
                    startup_failures.push(ShardStreamError {
                        shard_id: s.id.clone(),
                        sqlstate: code.to_string(),
                        message,
                    });
                    continue;
                }
            }
            let opened =
                Self::open_conn(conns, &exec_addr, session, config, state, !offloaded).await;
            if let Err(e) = opened {
                if offloaded && exec_addr != s.primary {
                    offloaded = false;
                    exec_addr = s.primary.clone();
                    #[cfg(feature = "observability")]
                    if let Some(span) = leg_span.as_mut() {
                        span.set_node(&exec_addr);
                    }
                    if let Err(e2) =
                        Self::ensure_conn(conns, &exec_addr, session, config, state).await
                    {
                        #[cfg(feature = "observability")]
                        if let Some(span) = leg_span.as_mut() {
                            span.fail("shard error");
                        }
                        startup_failures.push(ShardStreamError {
                            shard_id: s.id.clone(),
                            sqlstate: "08006".to_string(),
                            message: e2.to_string(),
                        });
                        continue;
                    }
                } else {
                    #[cfg(feature = "observability")]
                    if let Some(span) = leg_span.as_mut() {
                        span.fail("shard error");
                    }
                    startup_failures.push(ShardStreamError {
                        shard_id: s.id.clone(),
                        sqlstate: "08006".to_string(),
                        message: e.to_string(),
                    });
                    continue;
                }
            }
            #[cfg(feature = "observability")]
            if let Some(span) = leg_span {
                leg_spans.insert(s.id.clone(), span);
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

        // Phase 1: send query and read RowDescription + first DataRow concurrently across all shards.
        let mut primed_wire: Vec<(ScatterTarget, PrimedWireState)> =
            Vec::with_capacity(parallel_targets.len());
        let mut failed_wire: Vec<(ScatterTarget, ShardStreamError, Vec<u8>, bool)> = Vec::new();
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
                    bc.ran_sharded();
                    if let Err(e) = bc.stream.write_all(query_bytes).await {
                        return (
                            target,
                            Err((
                                ShardStreamError {
                                    shard_id: String::new(),
                                    sqlstate: "08006".to_string(),
                                    message: format!("scatter shard write error: {e}"),
                                },
                                Vec::new(),
                                false,
                            )),
                        );
                    }
                    let mut stream = PgWireShardStream::new(
                        target.shard_id.clone(),
                        &mut bc.stream,
                        &mut bc.response_buf,
                        max_b,
                        scatter_timeout,
                    );
                    match stream.read_header_and_first_row().await {
                        Ok(()) => (target, Ok(stream.into_primed())),
                        Err(err) => {
                            let obs = stream.observed_control_frames().to_vec();
                            let rfq_ok = stream.reached_rfq();
                            (target, Err((err, obs, rfq_ok)))
                        }
                    }
                })
                .collect();

            for (target, res) in join_all_futures(futs).await {
                match res {
                    Ok(primed) => {
                        if !primed.observed_control_frames.is_empty() {
                            Self::observe_shard_wire_frames(
                                &primed.observed_control_frames,
                                &target.exec_addr,
                                state,
                                sharding,
                                forward_hdb,
                            );
                        }
                        primed_wire.push((target, primed));
                    }
                    Err((mut err, obs, rfq_ok)) => {
                        if err.shard_id.is_empty() {
                            err.shard_id = target.shard_id.clone();
                        }
                        if !obs.is_empty() {
                            Self::observe_shard_wire_frames(
                                &obs,
                                &target.exec_addr,
                                state,
                                sharding,
                                forward_hdb,
                            );
                        }
                        failed_wire.push((target, err, obs, rfq_ok));
                    }
                }
            }
        }

        // Remove unsynchronized connections from Phase 1 failures and apply replica -> primary fallback.
        let mut buffered_sources: Vec<(ScatterTarget, VecRowSource)> = Vec::new();
        for (target, err, _, rfq_ok) in failed_wire {
            if !rfq_ok {
                conns.remove(&target.exec_addr);
            }
            if target.offloaded && target.exec_addr != target.primary_addr {
                #[cfg(feature = "observability")]
                if let Some(span) = leg_spans.get_mut(&target.shard_id) {
                    span.set_node(&target.primary_addr);
                }
                let fb = Self::send_single_pooled_scatter(
                    conns,
                    &target.primary_addr,
                    current_node,
                    in_tx,
                    writes,
                    query_bytes,
                    scatter_timeout,
                    sharding,
                    session,
                    state,
                    config,
                )
                .await;
                match fb {
                    Ok(resp) => {
                        Self::observe_shard_wire_frames(
                            &resp.raw,
                            &target.primary_addr,
                            state,
                            sharding,
                            forward_hdb,
                        );
                        match decode_wire_simple_query_result(&resp.raw, max_mem) {
                            Ok(qr) => {
                                let fb_target = ScatterTarget {
                                    shard_id: target.shard_id.clone(),
                                    primary_addr: target.primary_addr.clone(),
                                    exec_addr: target.primary_addr,
                                    offloaded: false,
                                };
                                buffered_sources.push((
                                    fb_target,
                                    VecRowSource::new(target.shard_id, qr.columns, qr.rows),
                                ));
                            }
                            Err(msg) => {
                                #[cfg(feature = "observability")]
                                if let Some(span) = leg_spans.get_mut(&target.shard_id) {
                                    span.fail("shard error");
                                }
                                let sqlstate = if msg.starts_with("53200:") {
                                    "53200"
                                } else {
                                    "08006"
                                };
                                startup_failures.push(ShardStreamError {
                                    shard_id: target.shard_id,
                                    sqlstate: sqlstate.to_string(),
                                    message: msg,
                                });
                            }
                        }
                    }
                    Err(e) => {
                        #[cfg(feature = "observability")]
                        if let Some(span) = leg_spans.get_mut(&target.shard_id) {
                            span.fail("shard error");
                        }
                        startup_failures.push(ShardStreamError {
                            shard_id: target.shard_id,
                            sqlstate: "08006".to_string(),
                            message: e.to_string(),
                        });
                    }
                }
            } else {
                #[cfg(feature = "observability")]
                if let Some(span) = leg_spans.get_mut(&target.shard_id) {
                    span.fail("shard error");
                }
                startup_failures.push(err);
            }
        }

        // Handle rare duplicate-address overflow targets sequentially via bounded buffer.
        for target in overflow_targets {
            let io_res = Self::send_single_pooled_scatter(
                conns,
                &target.exec_addr,
                current_node,
                in_tx,
                writes,
                query_bytes,
                scatter_timeout,
                sharding,
                session,
                state,
                config,
            )
            .await;
            match io_res {
                Ok(resp) => {
                    Self::observe_shard_wire_frames(
                        &resp.raw,
                        &target.exec_addr,
                        state,
                        sharding,
                        forward_hdb,
                    );
                    match decode_wire_simple_query_result(&resp.raw, max_mem) {
                        Ok(qr) => {
                            buffered_sources.push((
                                target.clone(),
                                VecRowSource::new(target.shard_id, qr.columns, qr.rows),
                            ));
                        }
                        Err(msg) => {
                            #[cfg(feature = "observability")]
                            if let Some(span) = leg_spans.get_mut(&target.shard_id) {
                                span.fail("shard error");
                            }
                            let sqlstate = if msg.starts_with("53200:") {
                                "53200"
                            } else {
                                "08006"
                            };
                            startup_failures.push(ShardStreamError {
                                shard_id: target.shard_id,
                                sqlstate: sqlstate.to_string(),
                                message: msg,
                            });
                        }
                    }
                }
                Err(e) => {
                    #[cfg(feature = "observability")]
                    if let Some(span) = leg_spans.get_mut(&target.shard_id) {
                        span.fail("shard error");
                    }
                    startup_failures.push(ShardStreamError {
                        shard_id: target.shard_id,
                        sqlstate: "08006".to_string(),
                        message: e.to_string(),
                    });
                }
            }
        }

        // If Phase 1 already failed under PartialResultPolicy::Fail, drain/drop active wire streams
        // and send a clean ErrorResponse + ReadyForQuery before any rows hit the client.
        if !startup_failures.is_empty()
            && partial_policy == crate::config::PartialResultPolicy::Fail
        {
            let unmerged: Vec<(String, PrimedWireState)> = primed_wire
                .into_iter()
                .map(|(t, p)| (t.exec_addr, p))
                .collect();
            Self::cleanup_unmerged_primed_streams(unmerged, conns, in_tx, max_b, scatter_timeout)
                .await;
            #[cfg(feature = "observability")]
            {
                for (_, mut span) in leg_spans {
                    span.ok();
                }
                if let Some(span) = scatter_span.as_mut() {
                    span.fail("scatter error");
                }
            }
            let first = startup_failures
                .iter()
                .find(|f| f.sqlstate != "08006")
                .unwrap_or(&startup_failures[0]);
            let code = first.sqlstate.clone();
            let msg = if startup_failures.len() == 1 {
                format!(
                    "scatter-gather shard failure ({}): {}",
                    first.shard_id, first.message
                )
            } else {
                let details = startup_failures
                    .iter()
                    .map(|f| format!("{}: {}", f.shard_id, f.message))
                    .collect::<Vec<_>>()
                    .join("; ");
                format!("scatter-gather shard failure: {details}")
            };
            if in_tx {
                rfq_status = b'E';
                Self::note_ready_for_query(session, rfq_status, true);
            }
            let mut wire = Self::create_error_response(&code, &msg);
            wire.extend_from_slice(&Self::create_ready_for_query(rfq_status));
            client
                .write_all(&wire)
                .await
                .map_err(|e| ProxyError::Network(format!("Client write error: {e}")))?;
            return Ok(StreamingScatterOutcome {
                #[cfg(any(feature = "query-analytics", all(test, feature = "observability")))]
                rows_emitted: 0,
                bytes_written: wire.len() as u64,
                offloaded_count: 0,
                #[cfg(any(feature = "query-analytics", all(test, feature = "observability")))]
                error_sqlstate: Some(code),
            });
        }

        let offloaded_count = primed_wire.iter().filter(|(t, _)| t.offloaded).count()
            + buffered_sources.iter().filter(|(t, _)| t.offloaded).count();

        // Build Extended-protocol prefix (up to Execute) and trailing frames (after Execute)
        // using the first shard's columns transformed by the scatter plan.
        let (ext_prefix, ext_trailing) = if !ext_frames.is_empty() {
            let raw_cols = primed_wire
                .first()
                .map(|(_, p)| p.columns.as_slice())
                .or_else(|| buffered_sources.first().map(|(_, s)| s.columns()))
                .unwrap_or(&[]);
            let out_cols = compute_scatter_output_columns(scatter_plan, raw_cols);
            build_extended_scatter_envelopes(ext_frames, parsed_oids, &out_cols, result_formats)
        } else {
            (Vec::new(), Vec::new())
        };

        // Pre-validate Extended-protocol binary result formats before streaming rows so
        // `ParseComplete`/`BindComplete`/`RowDescription` are sent cleanly ahead of `0A000`.
        if !ext_frames.is_empty() {
            let raw_cols = primed_wire
                .first()
                .map(|(_, p)| p.columns.as_slice())
                .or_else(|| buffered_sources.first().map(|(_, s)| s.columns()))
                .unwrap_or(&[]);
            let out_cols = compute_scatter_output_columns(scatter_plan, raw_cols);
            if let Err(refusal_msg) = validate_result_formats(&out_cols, result_formats) {
                let unmerged: Vec<(String, PrimedWireState)> = primed_wire
                    .into_iter()
                    .map(|(t, p)| (t.exec_addr, p))
                    .collect();
                Self::cleanup_unmerged_primed_streams(
                    unmerged,
                    conns,
                    in_tx,
                    max_b,
                    scatter_timeout,
                )
                .await;
                #[cfg(feature = "observability")]
                {
                    for (_, mut span) in leg_spans {
                        span.ok();
                    }
                    if let Some(span) = scatter_span.as_mut() {
                        span.fail("scatter error");
                    }
                }
                let mut wire = ext_prefix;
                wire.extend_from_slice(&Self::create_error_response("0A000", &refusal_msg));
                if in_tx {
                    rfq_status = b'E';
                    Self::note_ready_for_query(session, rfq_status, true);
                }
                wire.extend_from_slice(&Self::create_ready_for_query(rfq_status));
                client
                    .write_all(&wire)
                    .await
                    .map_err(|e| ProxyError::Network(format!("Client write error: {e}")))?;
                return Ok(StreamingScatterOutcome {
                    #[cfg(any(feature = "query-analytics", all(test, feature = "observability")))]
                    rows_emitted: 0,
                    bytes_written: wire.len() as u64,
                    offloaded_count,
                    #[cfg(any(feature = "query-analytics", all(test, feature = "observability")))]
                    error_sqlstate: Some("0A000".to_string()),
                });
            }
        }

        // Phase 2: Re-attach primed wire streams to `&mut BackendConn` and stream-merge directly to client!
        let mut drop_addrs: Vec<String> = Vec::new();
        let mut observed_after: Vec<(String, Vec<u8>)> = Vec::new();
        let mut sink = PgWireRowSink::new(client, result_formats, emit_row_description);
        if !ext_prefix.is_empty() {
            sink.push_raw_prefix(&ext_prefix);
        }

        let merge_result: std::result::Result<
            StreamMergeStats,
            crate::sharding::stream_merge::StreamMergeError,
        > = {
            let mut by_addr: HashMap<String, &mut BackendConn> = conns
                .iter_mut()
                .filter(|(a, _)| primed_wire.iter().any(|(t, _)| t.exec_addr == **a))
                .map(|(a, bc)| (a.clone(), bc))
                .collect();

            let mut leg_streams: Vec<ScatterLegStream<'_>> =
                Vec::with_capacity(primed_wire.len() + buffered_sources.len());
            let mut leg_addrs: Vec<Option<String>> =
                Vec::with_capacity(primed_wire.len() + buffered_sources.len());

            for (target, primed) in primed_wire {
                if let Some(bc) = by_addr.remove(&target.exec_addr) {
                    let ws = PgWireShardStream::from_primed(
                        primed,
                        &mut bc.stream,
                        &mut bc.response_buf,
                        max_b,
                        scatter_timeout,
                    );
                    leg_streams.push(ScatterLegStream::Wire(ws));
                    leg_addrs.push(Some(target.exec_addr));
                }
            }
            for (_, vsrc) in buffered_sources {
                leg_streams.push(ScatterLegStream::Buffered(vsrc));
                leg_addrs.push(None);
            }

            let res = stream_merge_shards(
                scatter_plan,
                &mut leg_streams,
                startup_failures,
                partial_policy,
                max_mem,
                &mut sink,
            )
            .await;

            // Phase 3: Clean up each shard stream so connections stay synchronized or are closed cleanly.
            for (stream, addr_opt) in leg_streams.iter_mut().zip(leg_addrs) {
                if let ScatterLegStream::Wire(ws) = stream {
                    let addr = addr_opt.unwrap_or_default();
                    if !ws.reached_rfq() {
                        if in_tx {
                            if ws.drain_to_rfq().await.is_err() {
                                drop_addrs.push(addr.clone());
                            }
                        } else {
                            drop_addrs.push(addr.clone());
                        }
                    }
                    let obs = ws.observed_control_frames();
                    if !obs.is_empty() {
                        observed_after.push((addr, obs.to_vec()));
                    }
                }
            }
            res
        };

        for (addr, obs) in observed_after {
            Self::observe_shard_wire_frames(&obs, &addr, state, sharding, forward_hdb);
        }
        for addr in drop_addrs {
            conns.remove(&addr);
        }

        match merge_result {
            Ok(_stats) => {
                #[cfg(feature = "observability")]
                {
                    for (_, mut span) in leg_spans {
                        span.ok();
                    }
                    if let Some(span) = scatter_span.as_mut() {
                        span.ok();
                    }
                }
                let bytes_written = sink
                    .finish_ok(&ext_trailing, true, rfq_status)
                    .await
                    .map_err(|e| ProxyError::Network(format!("Client write error: {e}")))?;
                Ok(StreamingScatterOutcome {
                    #[cfg(any(feature = "query-analytics", all(test, feature = "observability")))]
                    rows_emitted: _stats.rows_emitted,
                    bytes_written,
                    offloaded_count,
                    #[cfg(any(feature = "query-analytics", all(test, feature = "observability")))]
                    error_sqlstate: None,
                })
            }
            Err(err) => {
                #[cfg(feature = "observability")]
                {
                    for (_, mut span) in leg_spans {
                        span.fail("shard error");
                    }
                    if let Some(span) = scatter_span.as_mut() {
                        span.fail("scatter error");
                    }
                }
                if in_tx {
                    rfq_status = b'E';
                    Self::note_ready_for_query(session, rfq_status, true);
                }
                let bytes_written = sink
                    .finish_error(&err.sqlstate, &err.message, true, rfq_status)
                    .await
                    .map_err(|e| ProxyError::Network(format!("Client write error: {e}")))?;
                Ok(StreamingScatterOutcome {
                    #[cfg(any(feature = "query-analytics", all(test, feature = "observability")))]
                    rows_emitted: sink.rows_written(),
                    bytes_written,
                    offloaded_count,
                    #[cfg(any(feature = "query-analytics", all(test, feature = "observability")))]
                    error_sqlstate: Some(err.sqlstate),
                })
            }
        }
    }

    async fn cleanup_unmerged_primed_streams(
        primed_wire: Vec<(String, PrimedWireState)>,
        conns: &mut ConnMap,
        in_tx: bool,
        max_b: usize,
        scatter_timeout: Duration,
    ) {
        let mut drop_addrs = Vec::new();
        for (addr, primed) in primed_wire {
            if primed.reached_rfq {
                continue;
            }
            if in_tx {
                if let Some(bc) = conns.get_mut(&addr) {
                    let mut ws = PgWireShardStream::from_primed(
                        primed,
                        &mut bc.stream,
                        &mut bc.response_buf,
                        max_b,
                        scatter_timeout,
                    );
                    if ws.drain_to_rfq().await.is_err() {
                        drop_addrs.push(addr);
                    }
                }
            } else {
                drop_addrs.push(addr);
            }
        }
        for addr in drop_addrs {
            conns.remove(&addr);
        }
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
            if in_tx {
                if let Err((code, msg)) = Self::join_sharded_tx(
                    addr,
                    ShardUse::Wrote,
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
                    Self::note_ready_for_query(session, b'E', true);
                    let sent = Self::write_statement_refusal(client, session, code, &msg).await?;
                    return Ok(Some((None, sent)));
                }
            }
            Self::ensure_conn(conns, addr, session, config, state).await?;
        }

        let max_b = state.limits.max_backend_frame_bytes;
        let read_to = state.limits.backend_read_timeout;
        let query_frame = crate::protocol::QueryMessage {
            query: raw_sql.to_string(),
        }
        .encode()
        .encode();
        let guc_ref_already: std::collections::HashSet<String> = if in_tx && set_broadcaster_guc {
            session.sharded_tx_ref_guc().clone()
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

        let use_barrier = !in_tx && addrs.len() > 1 && !Self::is_non_tx_ddl_sql(raw_sql);
        let futs: Vec<_> = refs
            .into_iter()
            .map(|(addr, bc)| {
                let query_bytes: &[u8] = query_frame.as_ref();
                let need_guc = set_broadcaster_guc && (!in_tx || !guc_ref_already.contains(&addr));
                let wrap_tx = need_guc && !in_tx || use_barrier;
                async move {
                    bc.ran_sharded();
                    if need_guc && in_tx {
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
                    } else if wrap_tx {
                        let prep_sql = if need_guc {
                            "BEGIN; SET LOCAL hdb.reference_broadcast = 'on'"
                        } else {
                            "BEGIN"
                        };
                        let prep = crate::protocol::QueryMessage {
                            query: prep_sql.to_string(),
                        }
                        .encode()
                        .encode();
                        bc.stream.write_all(&prep).await.map_err(|e| {
                            ProxyError::Network(format!("shard BEGIN write error: {e}"))
                        })?;
                        let _ = Self::read_complete_simple_response(
                            &mut bc.stream,
                            &mut bc.response_buf,
                            max_b,
                            Some(read_to),
                        )
                        .await?;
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
                    Ok::<(String, SimpleResponseBuf), ProxyError>((addr, resp))
                }
            })
            .collect();

        let results = match Self::execute_broadcast_ordered(futs).await {
            Ok(results) => results,
            Err(e) => {
                // An answer may still be on its way on any of them.
                for addr in &addrs {
                    conns.remove(addr);
                }
                return Err(e);
            }
        };
        let lead_addr = addrs[0].clone();
        let mut outcome = ShardWriteOutcome::default();
        let mut first_err: Option<(Vec<u8>, bool, u8)> = None;
        let mut any_error = false;
        let forward_hdb = config.pool.forward_hdb_params;
        for (pos, (addr, resp)) in results.into_iter().enumerate() {
            let has_hdb =
                Self::observe_shard_wire_frames(&resp.raw, &addr, state, sharding, forward_hdb);
            if resp.had_error {
                any_error = true;
                if first_err.is_none() {
                    let st = if in_tx { b'E' } else { b'I' };
                    first_err = Some((resp.raw, has_hdb, st));
                }
            } else {
                let frames = Self::walk_batch_frames(&resp.raw);
                if is_reference_broadcast {
                    if pos == 0 {
                        outcome.total_rows = Self::extract_command_complete_rows(&resp.raw);
                        for (tag, body) in frames {
                            match tag {
                                b'T' => {
                                    outcome.row_description = Some(
                                        Message::new(
                                            MessageType::RowDescription,
                                            BytesMut::from(body),
                                        )
                                        .encode()
                                        .to_vec(),
                                    );
                                }
                                b'D' => {
                                    outcome.data_rows.push(
                                        Message::new(MessageType::DataRow, BytesMut::from(body))
                                            .encode()
                                            .to_vec(),
                                    );
                                }
                                b'C' if outcome.command_tag.is_none() => {
                                    outcome.command_tag = Some(
                                        std::str::from_utf8(body)
                                            .unwrap_or("")
                                            .trim_end_matches('\0')
                                            .to_string(),
                                    );
                                }
                                _ => {}
                            }
                        }
                    }
                } else {
                    outcome.total_rows = outcome
                        .total_rows
                        .saturating_add(Self::extract_command_complete_rows(&resp.raw));
                    for (tag, body) in frames {
                        match tag {
                            b'T' if outcome.row_description.is_none() => {
                                outcome.row_description = Some(
                                    Message::new(MessageType::RowDescription, BytesMut::from(body))
                                        .encode()
                                        .to_vec(),
                                );
                            }
                            b'D' => {
                                outcome.data_rows.push(
                                    Message::new(MessageType::DataRow, BytesMut::from(body))
                                        .encode()
                                        .to_vec(),
                                );
                            }
                            b'C' if outcome.command_tag.is_none() => {
                                outcome.command_tag = Some(
                                    std::str::from_utf8(body)
                                        .unwrap_or("")
                                        .trim_end_matches('\0')
                                        .to_string(),
                                );
                            }
                            _ => {}
                        }
                    }
                }
            }
        }
        // Barrier completion: COMMIT all iff zero errors across all shards, else ROLLBACK all.
        if (set_broadcaster_guc && !in_tx) || use_barrier {
            let fin_sql = if any_error { "ROLLBACK" } else { "COMMIT" };
            let mut fin_refs: Vec<(String, &mut BackendConn)> = Vec::with_capacity(addrs.len());
            {
                let mut by_addr: HashMap<String, &mut BackendConn> = conns
                    .iter_mut()
                    .filter(|(a, _)| addrs.iter().any(|t| t == *a))
                    .map(|(a, bc)| (a.clone(), bc))
                    .collect();
                for addr in &addrs {
                    if let Some(bc) = by_addr.remove(addr) {
                        fin_refs.push((addr.clone(), bc));
                    }
                }
            }
            let fin_futs: Vec<_> = fin_refs
                .into_iter()
                .map(|(addr, bc)| async move {
                    let fin_f = crate::protocol::QueryMessage {
                        query: fin_sql.to_string(),
                    }
                    .encode()
                    .encode();
                    bc.stream.write_all(&fin_f).await.map_err(|e| {
                        ProxyError::Network(format!("shard {fin_sql} write error: {e}"))
                    })?;
                    let end = Self::read_complete_simple_response(
                        &mut bc.stream,
                        &mut bc.response_buf,
                        max_b,
                        Some(read_to),
                    )
                    .await?;
                    bc.ran_sharded();
                    Ok::<(String, SimpleResponseBuf), ProxyError>((addr, end))
                })
                .collect();
            match Self::execute_broadcast_ordered(fin_futs).await {
                Ok(fin_results) => {
                    for (_, end) in fin_results {
                        if !any_error && end.had_error {
                            any_error = true;
                            if first_err.is_none() {
                                first_err = Some((end.raw, false, b'I'));
                            }
                        }
                    }
                }
                Err(e) => {
                    for addr in &addrs {
                        conns.remove(addr);
                    }
                    return Err(e);
                }
            }
        }
        if in_tx && set_broadcaster_guc && !any_error {
            let mut g = session.sharded_tx_ref_guc();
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
        let wire = Self::encode_write_outcome(raw_sql, &outcome, rfq_st);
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
            if in_tx {
                if let Err((code, msg)) = Self::join_sharded_tx(
                    addr,
                    ShardUse::Wrote,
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
                    Self::note_ready_for_query(session, b'E', true);
                    let mut wire = Self::create_error_response(code, &msg);
                    wire.extend_from_slice(&Self::create_ready_for_query(b'E'));
                    client
                        .write_all(&wire)
                        .await
                        .map_err(|e| ProxyError::Network(format!("Client write error: {e}")))?;
                    return Ok(ShardedExtOutcome::Handled((None, wire.len() as u64)));
                }
            }
            Self::ensure_conn(conns, addr, session, config, state).await?;
        }

        let need_reprepare = bound_stmt_name
            .filter(|s| !s.is_empty() && !ext.defines.iter().any(|d| d == *s))
            .and_then(|st| registry.get(st).map(|b| (st.to_string(), b.as_ref())));
        let guc_ref_already: std::collections::HashSet<String> = if in_tx && set_broadcaster_guc {
            session.sharded_tx_ref_guc().clone()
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
                let parses_unnamed = Self::walk_batch_frames(batch_bytes)
                    .iter()
                    .any(|(tag, body)| *tag == b'P' && body.first() == Some(&0));
                // The backend refused a statement the batch needs: that is
                // this shard's answer to it.
                let refused = |reply, status| SimpleResponseBuf {
                    raw: reply,
                    had_error: true,
                    yield_for_copy: false,
                    ready_status: status,
                };
                async move {
                    if let Some((st_name, parse_bytes)) = rep {
                        if !bc.prepared.contains(st_name) {
                            let mut wire = Vec::with_capacity(parse_bytes.len());
                            if bc.stale.contains(st_name) {
                                Self::push_close_statement(&mut wire, st_name);
                            }
                            wire.extend_from_slice(parse_bytes);
                            let stream = &mut bc.stream;
                            match Self::prepare_out_of_band(stream, &wire, reprep_to, max_b).await?
                            {
                                OutOfBand::Prepared => {
                                    bc.stale.remove(st_name);
                                    bc.prepared.insert(st_name.clone());
                                }
                                OutOfBand::Refused { reply, status } => {
                                    return Ok::<_, ProxyError>((addr, refused(reply, status)));
                                }
                            }
                        }
                    }
                    if need_guc {
                        // A simple Query destroys the unnamed statement.
                        bc.unnamed_destroyed();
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
                            let prep = crate::protocol::QueryMessage {
                                query: "BEGIN; SET LOCAL hdb.reference_broadcast = 'on'"
                                    .to_string(),
                            }
                            .encode()
                            .encode();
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
                                OutOfBand::Prepared => {
                                    bc.unnamed_sig = Some(sig.clone());
                                    bc.unnamed_untracked = false;
                                }
                                OutOfBand::Refused { reply, status } => {
                                    bc.unnamed_sig = None;
                                    return Ok((addr, refused(reply, status)));
                                }
                            }
                        }
                    }
                    bc.stream.write_all(batch_bytes).await.map_err(|e| {
                        ProxyError::Network(format!("shard ext broadcast write error: {e}"))
                    })?;
                    let mut resp = Self::read_complete_simple_response(
                        &mut bc.stream,
                        &mut bc.response_buf,
                        max_b,
                        Some(read_to),
                    )
                    .await?;
                    bc.forget_cache_scope();
                    #[cfg(feature = "pool-modes")]
                    {
                        bc.dirty = true;
                        bc.non_guc_dirty = true;
                    }
                    if parses_unnamed {
                        bc.unnamed_destroyed();
                        bc.unnamed_untracked = true;
                    }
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
                        let end = Self::read_complete_simple_response(
                            &mut bc.stream,
                            &mut bc.response_buf,
                            max_b,
                            Some(read_to),
                        )
                        .await?;
                        bc.ran_sharded();
                        // A deferred constraint fails here: nothing is stored.
                        if !resp.had_error && end.had_error {
                            resp = end;
                        }
                    }
                    Ok::<(String, SimpleResponseBuf), ProxyError>((addr, resp))
                }
            })
            .collect();

        let results = match Self::execute_broadcast_ordered(futs).await {
            Ok(results) => results,
            Err(e) => {
                // An answer may still be on its way on any of them.
                for addr in &addrs {
                    conns.remove(addr);
                }
                return Err(e);
            }
        };
        let lead_addr = addrs[0].clone();
        let mut first_ok: Option<(Vec<u8>, bool, u8)> = None;
        let mut first_err: Option<(Vec<u8>, bool, u8)> = None;
        let mut summed_rows = 0u64;
        let mut extra_data_rows: Vec<Vec<u8>> = Vec::new();
        for (pos, (addr, resp)) in results.into_iter().enumerate() {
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
            } else {
                if !is_reference_broadcast {
                    summed_rows =
                        summed_rows.saturating_add(Self::extract_command_complete_rows(&resp.raw));
                    if pos > 0 {
                        for (tag, body) in Self::walk_batch_frames(&resp.raw) {
                            if tag == b'D' {
                                extra_data_rows.push(
                                    Message::new(MessageType::DataRow, BytesMut::from(body))
                                        .encode()
                                        .to_vec(),
                                );
                            }
                        }
                    }
                }
                if first_ok.is_none() {
                    first_ok = Some((resp.raw, has_hdb, client_rfq));
                }
            }
        }
        if in_tx && set_broadcaster_guc && first_err.is_none() {
            let mut g = session.sharded_tx_ref_guc();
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
        if !is_reference_broadcast && addrs.len() > 1 {
            raw_ok = Self::merge_ext_broadcast_ok(&raw_ok, summed_rows, &extra_data_rows, rfq_st);
        } else {
            Self::rewrite_trailing_rfq(&mut raw_ok, rfq_st);
        }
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

    /// The answers (without a ReadyForQuery) to a batch in a failed
    /// transaction that prepares nothing but a transaction's end or a
    /// `ROLLBACK TO`, or only closes: PostgreSQL accepts that too. No shard
    /// saw it, so each closes its own copy of a closed statement before the
    /// name is used again. `None` for any other batch.
    fn prepares_tx_end(
        frames: &[(u8, &[u8])],
        ext: &ExtBatch<'_>,
        registry: &HashMap<String, bytes::Bytes>,
        conns: &mut ConnMap,
    ) -> Option<Vec<u8>> {
        let ends =
            |sql: &str| Self::classify_tx_end(sql).is_some() || Self::rolls_back_to_savepoint(sql);
        let mut unnamed = ext.prior_unnamed.and_then(|(p, _)| Self::parse_msg_sql(p));
        let mut closed: Vec<String> = Vec::new();
        let mut closed_unnamed = false;
        let mut reply = Vec::new();
        for (tag, body) in frames {
            match *tag {
                b'P' => {
                    let (name, sql, _) = parse_pg_parse_payload(body)?;
                    if !ends(sql) {
                        return None;
                    }
                    if name.is_empty() {
                        unnamed = Some(sql);
                    }
                    reply.extend_from_slice(&[b'1', 0, 0, 0, 4]);
                }
                b'D' if body.first() == Some(&b'S') => {
                    let sql = match Self::stmt_kind_name(body) {
                        Some(name) => registry.get(name).and_then(|p| Self::parse_msg_sql(p)),
                        None => unnamed,
                    };
                    if !sql.is_some_and(ends) {
                        return None;
                    }
                    // No parameters and no rows.
                    reply.extend_from_slice(&[b't', 0, 0, 0, 6, 0, 0, b'n', 0, 0, 0, 4]);
                }
                b'C' => {
                    if let Some(name) = Self::stmt_kind_name(body) {
                        closed.push(name.to_string());
                    } else if body.first() == Some(&b'S') {
                        closed_unnamed = true;
                    }
                    reply.extend_from_slice(&[b'3', 0, 0, 0, 4]);
                }
                b'S' | b'H' => {}
                _ => return None,
            }
        }
        Self::note_statement_closes(conns, None, &closed, &[]);
        if closed_unnamed {
            Self::orphan_unnamed(conns, UnnamedStale::STATEMENT);
        }
        Some(reply)
    }

    /// Send the proxy's own answer to an extended batch. `node`: where the
    /// session is after it; `None` when it failed. One that ended in a Flush
    /// is over all the same: no shard holds a part of it.
    async fn answer_batch(
        client: &mut ClientStream,
        session: &ClientSession,
        wire: &[u8],
        wait_ready: bool,
        node: Option<String>,
    ) -> Result<ShardedExtOutcome> {
        client
            .write_all(wire)
            .await
            .map_err(|e| ProxyError::Network(format!("Client write error: {e}")))?;
        if !wait_ready && node.is_some() {
            session.flush_settled.store(true, Ordering::Relaxed);
        }
        Ok(ShardedExtOutcome::Handled((node, wire.len() as u64)))
    }

    /// The extended answer to the batch `frames` whose statement `simple_wire`
    /// answers, with this ReadyForQuery `status`.
    fn build_ext_tx_reply(
        frames: &[(u8, &[u8])],
        simple_wire: &[u8],
        wait_ready: bool,
        status: u8,
    ) -> Vec<u8> {
        let mut out = Vec::with_capacity(64);
        let ended = ShardReply::of(simple_wire);
        if let ShardReply::Refused(error) = &ended {
            out.extend_from_slice(error);
        }
        if let ShardReply::Done(tag) = &ended {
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
            out.extend_from_slice(&Self::create_ready_for_query(status));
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
                        let _ = sharding
                            .map
                            .record_backend_error_for_node(target_addr, &err);
                        let snap = sharding.map.snapshot();
                        let shard_id = snap
                            .addr_to_shard
                            .get(target_addr)
                            .and_then(|&idx| snap.shards.get(idx).map(|s| s.id.clone()));
                        match &err {
                            ShardBackendError::SlotRefused {
                                slot,
                                shard_map_version,
                                reason,
                                detail,
                                ..
                            } => {
                                sharding
                                    .metrics
                                    .hd001_retries_total
                                    .fetch_add(1, Ordering::Relaxed);
                                if let Some(sid) = shard_id.as_deref() {
                                    sharding.observe_hd001_signal(
                                        &state.switchover.gate,
                                        sid,
                                        *slot,
                                        *reason,
                                        *shard_map_version,
                                        parse_hd001_epoch(detail),
                                    );
                                } else if let Some(v) = shard_map_version {
                                    sharding.handover.fence_map_version(*v);
                                }
                                sharding.invalidate_caches();
                            }
                            ShardBackendError::PinMismatch {
                                shard_map_version,
                                authority_epoch,
                                ..
                            } => {
                                sharding
                                    .metrics
                                    .hd002_retries_total
                                    .fetch_add(1, Ordering::Relaxed);
                                if let Some(sid) = shard_id.as_deref() {
                                    sharding.observe_hd002_signal(
                                        sid,
                                        *shard_map_version,
                                        *authority_epoch,
                                    );
                                } else if let Some(v) = shard_map_version {
                                    sharding.handover.fence_map_version(*v);
                                }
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

    /// Follow what a shard that joins the session's transaction later has to
    /// catch up on, from a statement about to run: the `BEGIN` with its modes,
    /// `SET TRANSACTION`, and the savepoint statements. Whether `sql` is one
    /// of the latter, which every shard of the transaction has to run.
    fn note_sharded_tx_statement(session: &ClientSession, sql: &str, in_tx: bool) -> bool {
        let lead = crate::protocol::skip_leading_comments(sql).trim_start();
        let word = |w: &str| crate::protocol::leads_with_keyword(lead.as_bytes(), w);
        let savepoint = Self::is_savepoint_statement(sql);
        let opens = !in_tx && (word("BEGIN") || word("START"));
        let mut begin = session.sharded_tx_begin();
        if !in_tx {
            begin.clear();
        }
        if !(opens || in_tx && (savepoint || word("SET") && lead.len() < 1024))
            || !crate::replay_sql::single_statement(sql)
        {
            return false;
        }
        let transaction_mode = word("SET")
            && lead
                .split_whitespace()
                .nth(1)
                .is_some_and(|w| w.eq_ignore_ascii_case("TRANSACTION"));
        let is_tx_local_guc = word("SET")
            && lead
                .split_whitespace()
                .nth(1)
                .is_some_and(|w| w.eq_ignore_ascii_case("LOCAL"))
            && lead
                .split_whitespace()
                .nth(2)
                .is_some_and(|w| !w.to_ascii_lowercase().starts_with("helios."));
        let failed = session.last_rfq_status.load(Ordering::Relaxed) == b'E';
        if opens {
            *begin = sql.trim().trim_end_matches(';').to_string();
        } else if (savepoint && (!failed || !word("SAVEPOINT") && !word("RELEASE")))
            || ((transaction_mode || is_tx_local_guc) && !failed)
        {
            if begin.is_empty() {
                begin.push_str("BEGIN");
            }
            // Behind a line break: a `--` comment ends there.
            if begin.len() <= MAX_SHARDED_TX_BEGIN {
                begin.push_str("\n;");
                begin.push_str(sql.trim().trim_end_matches(';'));
            }
        }
        in_tx && (savepoint || (is_tx_local_guc && !failed))
    }

    /// A shard of the open transaction whose connection is gone: it has rolled
    /// back there, so nothing but the transaction's end may run any more.
    fn lost_participant(session: &ClientSession, conns: &ConnMap) -> Option<String> {
        let parts = session.sharded_tx_participants();
        let lost = parts.iter().find(|(addr, _)| !conns.contains_key(addr));
        lost.map(|(addr, _)| addr.clone())
    }

    /// The shard that runs what the shard map does not place in the session's
    /// open transaction, its end included: the shard used last, as long as
    /// the transaction is open there. `None` without an open transaction, or
    /// when no shard is known to have it.
    pub(super) fn open_tx_shard(
        session: &ClientSession,
        current_node: Option<&str>,
    ) -> Option<String> {
        if !session.in_transaction.load(Ordering::Relaxed) {
            return None;
        }
        let parts = session.sharded_tx_participants();
        match current_node {
            Some(node) if parts.is_empty() || parts.iter().any(|(addr, _)| addr == node) => {
                Some(node.to_string())
            }
            _ => parts.first().map(|(addr, _)| addr.clone()),
        }
    }

    /// Whether `sql` ends its transaction, alone or among other statements. A
    /// text whose statements cannot be told apart (`E'it\'s'` reads
    /// differently under `standard_conforming_strings = off`) counts when it
    /// has several of them and a word that could be an end.
    fn ends_among_others(sql: &str) -> bool {
        match crate::replay_sql::boundaries(sql) {
            Ok(found) => found.may_commit || found.ends_tx,
            Err(()) => {
                let sql = sql.trim_end_matches(|c: char| c == ';' || c.is_ascii_whitespace());
                sql.contains(';')
                    && ["commit", "end", "rollback", "abort", "prepare"]
                        .iter()
                        .any(|word| Self::contains_word_ci(sql, word))
            }
        }
    }

    /// Whether `plan` runs one statement on more than one shard.
    fn runs_on_several_shards(
        plan: &RoutePlan,
        snap: &crate::sharding::map::ShardMapSnapshot,
    ) -> bool {
        match plan {
            RoutePlan::ScatterRead { shard_indices, .. }
            | RoutePlan::BroadcastWrite { shard_indices, .. }
            | RoutePlan::DdlFanOut { shard_indices, .. } => {
                Self::collect_shard_primary_addrs(snap, shard_indices).len() > 1
            }
            RoutePlan::MultiRowInsertSplit { per_shard_rows, .. } => per_shard_rows.len() > 1,
            RoutePlan::CopySplit { .. } => snap.shards.len() > 1,
            RoutePlan::Passthrough | RoutePlan::Refuse { .. } | RoutePlan::SingleShard { .. } => {
                false
            }
        }
    }

    /// Prove the single target shard across every `Bind`/`Execute` statement in
    /// an Extended-protocol batch, or refuse explicitly so no statement is
    /// silently sent to the wrong shard.
    #[allow(clippy::too_many_arguments)]
    fn prove_extended_batch_plan(
        frames: &[(u8, &[u8])],
        ext: &ExtBatch<'_>,
        registry: &HashMap<String, bytes::Bytes>,
        snap: &crate::sharding::map::ShardMapSnapshot,
        sharding: &ShardRuntime,
        override_val: Option<&str>,
        tenant: Option<&str>,
        in_tx: bool,
        current_node: Option<&str>,
    ) -> BatchProof {
        let held = ext.unnamed.or(ext.reparked).or(ext.prior_unnamed);
        let mut batch_unnamed: Option<(String, Vec<u32>)> = held
            .and_then(|(p, _)| p.get(5..))
            .and_then(parse_pg_parse_payload)
            .map(|(_, sql, oids)| (sql.to_string(), oids));
        let mut batch_named: HashMap<String, (String, Vec<u32>)> = HashMap::new();
        let mut portals: HashMap<String, ()> = HashMap::new();
        let mut bound_execs: Vec<(String, Vec<BindValue>)> = Vec::new();
        let mut unresolved_bind = false;
        let mut unresolved_exec = false;

        for (tag, body) in frames {
            match *tag {
                b'P' => {
                    if let Some((name, sql, oids)) = parse_pg_parse_payload(body) {
                        if name.is_empty() {
                            batch_unnamed = Some((sql.to_string(), oids));
                        } else {
                            batch_named.insert(name.to_string(), (sql.to_string(), oids));
                        }
                    }
                }
                b'B' => {
                    let sname = parse_pg_bind_payload(body, &[]).map(|(_, s, _)| s);
                    let resolved = match sname.as_deref() {
                        Some("") => batch_unnamed.clone(),
                        Some(name) => batch_named.get(name).cloned().or_else(|| {
                            registry
                                .get(name)
                                .and_then(|pb| pb.get(5..))
                                .and_then(parse_pg_parse_payload)
                                .map(|(_, sql, oids)| (sql.to_string(), oids))
                        }),
                        None => None,
                    };
                    let Some((stmt_sql, oids)) = resolved else {
                        unresolved_bind = true;
                        continue;
                    };
                    if let Some((portal, _, vals)) = parse_pg_bind_payload(body, &oids) {
                        portals.insert(portal, ());
                        bound_execs.push((stmt_sql, vals));
                    } else {
                        unresolved_bind = true;
                    }
                }
                b'E' => {
                    let p_end = body.iter().position(|&b| b == 0).unwrap_or(body.len());
                    let portal = std::str::from_utf8(&body[..p_end]).unwrap_or("");
                    if !portals.contains_key(portal) {
                        unresolved_exec = true;
                    }
                }
                b'C' => {
                    if body.first() == Some(&b'P') && body.len() > 1 {
                        let p_end = body[1..]
                            .iter()
                            .position(|&b| b == 0)
                            .unwrap_or(body.len() - 1);
                        if let Ok(name) = std::str::from_utf8(&body[1..1 + p_end]) {
                            portals.remove(name);
                        }
                    } else if body.first() == Some(&b'S') {
                        if let Some(name) = Self::stmt_kind_name(body) {
                            batch_named.remove(name);
                        } else {
                            batch_unnamed = None;
                        }
                    }
                }
                _ => {}
            }
        }

        if bound_execs.len() <= 1 && !unresolved_bind && !unresolved_exec {
            return BatchProof::Single;
        }
        if bound_execs.is_empty() {
            return BatchProof::Single;
        }
        if unresolved_bind || unresolved_exec {
            return BatchProof::Refuse(
                "0A000",
                "batch contains an unbound or unknown statement whose target shard cannot be proved; send a Sync between statements"
                    .to_string(),
            );
        }

        let mut chosen: Option<(usize, String, String, Option<u16>, bool)> = None;
        let mut saw_ref_read = false;
        let mut saw_passthrough_other = false;
        let mut begin_sql: Option<String> = None;

        for (stmt_sql, vals) in &bound_execs {
            let plan = sharding
                .plans
                .plan(stmt_sql, vals, snap, override_val, tenant);
            match plan {
                RoutePlan::SingleShard {
                    shard_idx,
                    shard_id,
                    target_addr,
                    slot,
                    reason,
                    is_write,
                    set_broadcaster_guc,
                    ..
                } => {
                    if set_broadcaster_guc {
                        return BatchProof::Refuse(
                            "0A000",
                            "batch mixes reference broadcast writes with other statements; send a Sync between statements"
                                .to_string(),
                        );
                    }
                    if reason == RouteReason::ReferenceLocalRead && !is_write {
                        saw_ref_read = true;
                        continue;
                    }
                    match &mut chosen {
                        Some((prev_idx, _, _, _, _)) if *prev_idx != shard_idx => {
                            return BatchProof::Refuse(
                                "0A000",
                                "batch statements target multiple shards; execute them separately or send a Sync between statements"
                                    .to_string(),
                            );
                        }
                        Some((_, _, _, _, prev_w)) => *prev_w |= is_write,
                        None => {
                            chosen = Some((shard_idx, shard_id, target_addr, slot, is_write));
                        }
                    }
                }
                RoutePlan::Passthrough => {
                    let lead = crate::protocol::skip_leading_comments(stmt_sql).trim_start();
                    let is_begin = (crate::protocol::leads_with_keyword(lead.as_bytes(), "BEGIN")
                        || crate::protocol::leads_with_keyword(lead.as_bytes(), "START"))
                        && crate::replay_sql::single_statement(stmt_sql);
                    if is_begin && !in_tx {
                        if begin_sql.is_none() {
                            begin_sql = Some(stmt_sql.clone());
                        }
                    } else {
                        saw_passthrough_other = true;
                    }
                }
                RoutePlan::Refuse {
                    sqlstate, message, ..
                } => return BatchProof::Refuse(sqlstate, message),
                _ => {
                    return BatchProof::Refuse(
                        "0A000",
                        "batch contains a statement that cannot be proved to target a single shard; send a Sync between statements"
                            .to_string(),
                    );
                }
            }
        }

        if saw_passthrough_other && (chosen.is_some() || saw_ref_read) {
            return BatchProof::Refuse(
                "0A000",
                "batch mixes sharded and unsharded statements whose target shard cannot be proved; send a Sync between statements"
                    .to_string(),
            );
        }
        if let Some((shard_idx, shard_id, target_addr, slot, is_write)) = chosen {
            if in_tx && begin_sql.is_some() && current_node.is_some_and(|cur| cur != target_addr) {
                return BatchProof::Refuse(
                    "0A000",
                    "batch statements target multiple shards; send a Sync between statements"
                        .to_string(),
                );
            }
            BatchProof::SingleShard {
                shard_idx,
                shard_id,
                target_addr,
                slot,
                is_write,
                begin_sql,
            }
        } else if saw_ref_read {
            BatchProof::Single
        } else {
            BatchProof::Passthrough
        }
    }

    /// The statements that the batch of `ext` binds, with their parameters.
    pub(super) fn bound_statements(
        ext: &ExtBatch<'_>,
        registry: &HashMap<String, bytes::Bytes>,
    ) -> Vec<(String, Vec<BindValue>)> {
        let held = ext.unnamed.or(ext.reparked).or(ext.prior_unnamed);
        let mut unnamed = held.and_then(|(parse, _)| parse.get(5..));
        let mut batch_named: HashMap<&str, &[u8]> = HashMap::new();
        let mut bound = Vec::new();
        for (tag, body) in Self::walk_batch_frames(ext.batch) {
            if tag == b'P' {
                if body.first() == Some(&0) {
                    unnamed = Some(body);
                } else if let Some((name, _, _)) = parse_pg_parse_payload(body) {
                    batch_named.insert(name, body);
                }
            }
            if tag != b'B' {
                continue;
            }
            let parse = match Self::bind_stmt_ref(body) {
                Some(name) => batch_named
                    .get(name)
                    .copied()
                    .or_else(|| registry.get(name).and_then(|parse| parse.get(5..))),
                None => unnamed,
            };
            // The shard itself refuses a statement that nobody prepared.
            let Some((_, sql, oids)) = parse.and_then(parse_pg_parse_payload) else {
                continue;
            };
            let values = parse_pg_bind_payload(body, &oids).map(|(_, _, values)| values);
            bound.push((sql.to_string(), values.unwrap_or_default()));
        }
        bound
    }

    /// End the session when one of `statements` cannot run where a Flush left
    /// the session's cycle open, on `node`: it belongs to another shard, or to
    /// several. The open cycle can neither move there nor be undone without
    /// its Sync, and running the statement on `node` would store or read the
    /// wrong rows. With the session's connections gone, whatever it had not
    /// committed is rolled back.
    pub(super) async fn check_open_cycle(
        client: &mut ClientStream,
        node: &str,
        statements: &[(String, Vec<BindValue>)],
        conns: &mut ConnMap,
        session: &Arc<ClientSession>,
        state: &Arc<ServerState>,
        config: &ProxyConfig,
    ) -> Result<()> {
        // After an error, or in copy-in, the backend runs none of them.
        if statements.is_empty()
            || session.cycle_errored.load(Ordering::Relaxed)
            || session.copy_in_progress.load(Ordering::Relaxed)
            || session.last_rfq_status.load(Ordering::Relaxed) == b'E'
        {
            return Ok(());
        }
        let refusal =
            Self::misplaced_in_open_cycle(node, statements, conns, session, state, config).await;
        let Some(why) = refusal else {
            return Ok(());
        };
        let message = format!(
            "{why}; send a Sync before such a statement (the connection is closed, and what it \
             had not committed is rolled back)"
        );
        client
            .write_all(&Self::create_fatal_response("0A000", &message))
            .await
            .map_err(|e| ProxyError::Network(format!("Client write error: {e}")))?;
        client
            .shutdown()
            .await
            .map_err(|e| ProxyError::Network(format!("Client shutdown error: {e}")))?;
        Err(ProxyError::Protocol(message))
    }

    /// Why one of `statements` cannot run in the open cycle on `node`; `None`
    /// when all of them can. In a transaction it also notes what they do there.
    async fn misplaced_in_open_cycle(
        node: &str,
        statements: &[(String, Vec<BindValue>)],
        conns: &mut ConnMap,
        session: &Arc<ClientSession>,
        state: &Arc<ServerState>,
        config: &ProxyConfig,
    ) -> Option<String> {
        let sharding = state.sharding.as_ref()?;
        let in_tx = session.in_transaction.load(Ordering::Relaxed);
        let several = in_tx && session.sharded_tx_participants().len() > 1;
        let snap = sharding.map.snapshot();
        // A read outside a transaction may have opened the cycle on a replica.
        let primary = snap
            .shards
            .iter()
            .find(|shard| shard.replicas.iter().any(|replica| replica == node))
            .map_or(node, |shard| shard.primary.as_str());
        let tenant = Self::sharded_session_tenant(session).await;
        let shard = session.shard_override.lock().clone();
        for (sql, values) in statements {
            if several && (Self::ends_among_others(sql) || Self::is_savepoint_statement(sql)) {
                return Some(
                    "a transaction on several shards cannot end or set a savepoint in a pipeline \
                     that a Flush left open"
                        .to_string(),
                );
            }
            let plan = sharding
                .plans
                .plan(sql, values, &snap, shard.as_deref(), tenant.as_deref());
            let shard_use = match &plan {
                RoutePlan::Passthrough => ShardUse::Unlisted,
                RoutePlan::Refuse { message, .. } => return Some(message.clone()),
                // Every shard holds a reference table.
                RoutePlan::SingleShard {
                    reason: RouteReason::ReferenceLocalRead,
                    is_write: false,
                    ..
                } => ShardUse::Read,
                plan if !Self::runs_only_on(plan, &snap, primary) => {
                    return Some(
                        "the statement belongs to another shard than the one that runs the \
                         pipeline that a Flush left open"
                            .to_string(),
                    );
                }
                RoutePlan::SingleShard { is_write, .. } => ShardUse::of(*is_write),
                RoutePlan::ScatterRead { .. } => ShardUse::of(writes_in_with(sql)),
                _ => ShardUse::Wrote,
            };
            if in_tx {
                let joined = Self::join_sharded_tx(
                    node,
                    shard_use,
                    Some(node),
                    false,
                    sharding,
                    conns,
                    session,
                    state,
                    config,
                )
                .await;
                if let Err((_, message)) = joined {
                    return Some(message);
                }
            }
        }
        None
    }

    /// Whether all of `plan` runs on the shard with the primary `node`.
    fn runs_only_on(
        plan: &RoutePlan,
        snap: &crate::sharding::map::ShardMapSnapshot,
        node: &str,
    ) -> bool {
        match plan {
            RoutePlan::Passthrough | RoutePlan::Refuse { .. } => true,
            RoutePlan::SingleShard { target_addr, .. } => target_addr == node,
            RoutePlan::ScatterRead { shard_indices, .. }
            | RoutePlan::BroadcastWrite { shard_indices, .. }
            | RoutePlan::DdlFanOut { shard_indices, .. } => {
                Self::collect_shard_primary_addrs(snap, shard_indices)
                    .iter()
                    .all(|addr| *addr == node)
            }
            // On connections of their own.
            RoutePlan::MultiRowInsertSplit { .. } | RoutePlan::CopySplit { .. } => false,
        }
    }

    /// Whether the session's open transaction is on one shard, and still is
    /// once `plan` ran.
    fn stays_on_one_shard(
        plan: &RoutePlan,
        snap: &crate::sharding::map::ShardMapSnapshot,
        session: &ClientSession,
        current_node: Option<&str>,
    ) -> bool {
        let Some(node) = Self::open_tx_shard(session, current_node) else {
            return false;
        };
        session.sharded_tx_participants().len() < 2 && Self::runs_only_on(plan, snap, &node)
    }

    /// Answer a statement of the open transaction that runs on no single
    /// shard: one after an error or after a shard was lost, or a savepoint
    /// statement of a transaction on several shards (`savepoint`). `None`: it
    /// runs as usual. An answer ends with the ReadyForQuery status noted in
    /// the session.
    async fn answer_in_sharded_tx(
        sql: &str,
        savepoint: bool,
        conns: &mut ConnMap,
        session: &Arc<ClientSession>,
        state: &Arc<ServerState>,
    ) -> Option<Vec<u8>> {
        let answer = |frame: Vec<u8>, status: u8, failed: bool| {
            Self::note_ready_for_query(session, status, failed);
            Some([frame, Self::create_ready_for_query(status)].concat())
        };
        if let Some(addr) = Self::lost_participant(session, conns) {
            let message = format!(
                "the connection to shard {addr} was lost during the transaction; \
                 roll it back and try again"
            );
            return answer(Self::create_error_response("40001", &message), b'E', true);
        }
        let status = session.last_rfq_status.load(Ordering::Relaxed);
        if status == b'E' && !Self::rolls_back_to_savepoint(sql) {
            let message = "current transaction is aborted, commands ignored until end of \
                           transaction block";
            return answer(Self::create_error_response("25P02", message), b'E', true);
        }
        let shards: Vec<String> = {
            let parts = session.sharded_tx_participants();
            parts.iter().map(|(addr, _)| addr.clone()).collect()
        };
        if shards.len() < 2 || !savepoint {
            return None;
        }
        let statements = shards.iter().map(|addr| (addr.as_str(), sql.to_string()));
        let mut done = None;
        for (addr, reply) in Self::run_on_shards(statements, conns, state).await {
            let error = match reply {
                ShardReply::Done(tag) => {
                    done = Some(tag);
                    continue;
                }
                ShardReply::Refused(frame) => frame,
                ShardReply::NotOpen => continue,
                ShardReply::Lost(e) => Self::create_error_response(
                    "40001",
                    &format!("the connection to shard {addr} was lost ({e})"),
                ),
            };
            // The shards may differ now: only a rollback ends this.
            return answer(error, b'E', true);
        }
        let tag = done.unwrap_or_else(|| "ROLLBACK".to_string());
        answer(Self::create_command_complete(&tag), b'T', false)
    }

    /// `SAVEPOINT`, `RELEASE` or `ROLLBACK TO`: what every shard of a
    /// transaction has to run.
    fn is_savepoint_statement(sql: &str) -> bool {
        let lead = crate::protocol::skip_leading_comments(sql).trim_start();
        ["SAVEPOINT", "RELEASE"]
            .iter()
            .any(|word| crate::protocol::leads_with_keyword(lead.as_bytes(), word))
            || Self::rolls_back_to_savepoint(sql)
    }

    /// `ROLLBACK [WORK | TRANSACTION] TO [SAVEPOINT] name`.
    fn rolls_back_to_savepoint(sql: &str) -> bool {
        let mut words = crate::protocol::skip_leading_comments(sql).split_whitespace();
        let first = words.next().unwrap_or_default();
        (first.eq_ignore_ascii_case("ROLLBACK") || first.eq_ignore_ascii_case("ABORT"))
            && words.take(2).any(|w| w.eq_ignore_ascii_case("TO"))
    }

    /// Whether `sql` ends its transaction, and with a commit. `None` also for
    /// `AND CHAIN`, which begins the next one at once: on several shards that
    /// is refused like any other statement that contains an end.
    fn classify_tx_end(sql: &str) -> Option<bool> {
        let s = crate::protocol::skip_leading_comments(sql)
            .trim()
            .trim_end_matches(|c: char| c == ';' || c.is_ascii_whitespace());
        let mut words = s.split(|c: char| c.is_ascii_whitespace() || c == ';');
        let is = |word: &str, any: &[&str]| any.iter().any(|w| word.eq_ignore_ascii_case(w));
        let first = words.next()?;
        let commit = is(first, &["COMMIT", "END"]);
        if !commit && !is(first, &["ROLLBACK", "ABORT"]) {
            return None;
        }
        // `COMMIT PREPARED` ends another transaction, `TO` only a savepoint.
        if words.clone().take(2).any(|w| is(w, &["PREPARED", "TO"])) {
            return None;
        }
        let mut previous = "";
        for word in words {
            if is(word, &["CHAIN"]) && !is(previous, &["NO"]) {
                return None;
            }
            previous = word;
        }
        crate::replay_sql::single_statement(sql).then_some(commit)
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

    fn encode_write_outcome(sql: &str, outcome: &ShardWriteOutcome, rfq_status: u8) -> Vec<u8> {
        let tag = Self::infer_write_command_tag_with_fallback(
            sql,
            outcome.total_rows,
            outcome.command_tag.as_deref(),
        );
        let mut out = Vec::with_capacity(tag.len() + 64 + outcome.data_rows.len() * 32);
        if let Some(ref rd) = outcome.row_description {
            out.extend_from_slice(rd);
            for dr in &outcome.data_rows {
                out.extend_from_slice(dr);
            }
        }
        out.extend_from_slice(&Self::encode_tag_and_rfq(&tag, rfq_status));
        out
    }

    fn encode_ext_write_outcome(
        frames: &[(u8, &[u8])],
        sql: &str,
        outcome: &ShardWriteOutcome,
        rfq_status: u8,
    ) -> Vec<u8> {
        let tag = Self::infer_write_command_tag_with_fallback(
            sql,
            outcome.total_rows,
            outcome.command_tag.as_deref(),
        );
        let mut reply = Vec::with_capacity(64 + outcome.data_rows.len() * 32);
        for (tag_byte, _) in frames {
            match *tag_byte {
                b'P' => reply.extend_from_slice(
                    &Message::new(MessageType::ParseComplete, BytesMut::new()).encode(),
                ),
                b'B' => reply.extend_from_slice(
                    &Message::new(MessageType::BindComplete, BytesMut::new()).encode(),
                ),
                b'C' => reply.extend_from_slice(
                    &Message::new(MessageType::CloseComplete, BytesMut::new()).encode(),
                ),
                b'D' => {
                    if let Some(ref rd) = outcome.row_description {
                        reply.extend_from_slice(rd);
                    } else {
                        reply.extend_from_slice(
                            &Message::new(MessageType::NoData, BytesMut::new()).encode(),
                        );
                    }
                }
                b'E' => {
                    for dr in &outcome.data_rows {
                        reply.extend_from_slice(dr);
                    }
                    let mut cc = BytesMut::from(tag.as_bytes());
                    cc.put_u8(0);
                    reply.extend_from_slice(
                        &Message::new(MessageType::CommandComplete, cc).encode(),
                    );
                }
                _ => {}
            }
        }
        reply.extend_from_slice(&Self::create_ready_for_query(rfq_status));
        reply
    }

    fn infer_write_command_tag_with_fallback(
        sql: &str,
        rows: u64,
        first_tag: Option<&str>,
    ) -> String {
        if let Some(tag) = first_tag {
            if let Some(rest) = tag.strip_prefix("INSERT ") {
                if let Some((oid, _)) = rest.split_once(' ') {
                    return format!("INSERT {oid} {rows}");
                }
            }
            if tag.starts_with("UPDATE ") {
                return format!("UPDATE {rows}");
            }
            if tag.starts_with("DELETE ") {
                return format!("DELETE {rows}");
            }
            if tag.starts_with("COPY ") {
                return format!("COPY {rows}");
            }
            return tag.to_string();
        }
        Self::infer_write_command_tag(sql, rows)
    }

    fn merge_ext_broadcast_ok(
        first_ok: &[u8],
        summed_rows: u64,
        extra_data_rows: &[Vec<u8>],
        rfq_st: u8,
    ) -> Vec<u8> {
        let mut out = Vec::with_capacity(first_ok.len() + extra_data_rows.len() * 32 + 16);
        let mut inserted_extra = false;
        let mut pos = 0usize;
        while pos + 5 <= first_ok.len() {
            let tag = first_ok[pos];
            let len = u32::from_be_bytes([
                first_ok[pos + 1],
                first_ok[pos + 2],
                first_ok[pos + 3],
                first_ok[pos + 4],
            ]) as usize;
            let total = len + 1;
            if pos + total > first_ok.len() {
                break;
            }
            let frame = &first_ok[pos..pos + total];
            let body = &first_ok[pos + 5..pos + total];
            match tag {
                b'C' => {
                    if !inserted_extra {
                        for dr in extra_data_rows {
                            out.extend_from_slice(dr);
                        }
                        inserted_extra = true;
                    }
                    let orig = std::str::from_utf8(body)
                        .unwrap_or("")
                        .trim_end_matches('\0');
                    let merged_tag =
                        Self::infer_write_command_tag_with_fallback("", summed_rows, Some(orig));
                    let mut cc = BytesMut::from(merged_tag.as_bytes());
                    cc.put_u8(0);
                    out.extend_from_slice(&Message::new(MessageType::CommandComplete, cc).encode());
                }
                b'Z' => {
                    out.extend_from_slice(&Self::create_ready_for_query(rfq_st));
                }
                _ => out.extend_from_slice(frame),
            }
            pos += total;
        }
        out
    }

    fn encode_param_exec_batch(stmt: &ShardParamStmt) -> Vec<u8> {
        let mut out = Vec::with_capacity(stmt.sql.len() + 64 + stmt.params.len() * 16);
        let mut push = |tag: u8, body: &[u8]| {
            out.push(tag);
            out.extend_from_slice(&((body.len() + 4) as u32).to_be_bytes());
            out.extend_from_slice(body);
        };
        let mut parse_body = Vec::with_capacity(stmt.sql.len() + 4 + stmt.params.len() * 4);
        parse_body.push(0);
        parse_body.extend_from_slice(stmt.sql.as_bytes());
        parse_body.push(0);
        parse_body.extend_from_slice(&(stmt.params.len() as i16).to_be_bytes());
        for (oid, _, _) in &stmt.params {
            parse_body.extend_from_slice(&oid.unwrap_or(0).to_be_bytes());
        }
        push(b'P', &parse_body);
        let mut bind_body = Vec::with_capacity(32 + stmt.params.len() * 12);
        bind_body.push(0);
        bind_body.push(0);
        bind_body.extend_from_slice(&(stmt.params.len() as i16).to_be_bytes());
        for (_, fmt, _) in &stmt.params {
            bind_body.extend_from_slice(&fmt.to_be_bytes());
        }
        bind_body.extend_from_slice(&(stmt.params.len() as i16).to_be_bytes());
        for (_, _, bytes) in &stmt.params {
            match bytes {
                None => bind_body.extend_from_slice(&(-1i32).to_be_bytes()),
                Some(b) => {
                    bind_body.extend_from_slice(&(b.len() as i32).to_be_bytes());
                    bind_body.extend_from_slice(b);
                }
            }
        }
        bind_body.extend_from_slice(&(stmt.result_formats.len() as i16).to_be_bytes());
        for fmt in &stmt.result_formats {
            bind_body.extend_from_slice(&fmt.to_be_bytes());
        }
        push(b'B', &bind_body);
        push(b'D', &[b'P', 0]);
        push(b'E', &[0, 0, 0, 0, 0]);
        push(b'S', &[]);
        out
    }

    fn create_notice_response(sqlstate: &str, message: &str) -> Vec<u8> {
        let mut body = BytesMut::new();
        body.extend_from_slice(b"SNOTICE\0VNOTICE\0C");
        body.extend_from_slice(sqlstate.as_bytes());
        body.put_u8(0);
        body.put_u8(b'M');
        body.extend_from_slice(message.as_bytes());
        body.put_u8(0);
        body.put_u8(0);
        Message::new(MessageType::NoticeResponse, body)
            .encode()
            .to_vec()
    }

    fn is_bare_begin_sql(sql: &str) -> bool {
        let lead = crate::protocol::skip_leading_comments(sql)
            .trim()
            .trim_end_matches(';')
            .trim();
        lead.eq_ignore_ascii_case("BEGIN")
            || lead.eq_ignore_ascii_case("BEGIN TRANSACTION")
            || lead.eq_ignore_ascii_case("BEGIN WORK")
            || lead.eq_ignore_ascii_case("START TRANSACTION")
    }

    /// Handle `BEGIN` + `SET [LOCAL] helios.{shard,tenant}` sent in a single simple or extended
    /// batch (e.g., `pgjdbc` with `autoCommit=false` after `commit()`). Opens `BEGIN` on the
    /// target shard first so `SET LOCAL` applies inside a real transaction block.
    #[allow(clippy::too_many_arguments)]
    async fn exec_begin_and_helios_setting(
        begin_sql: &str,
        set_sql: &str,
        frames: Option<&[(u8, &[u8])]>,
        conns: &mut ConnMap,
        current_node: Option<&str>,
        sharding: &Arc<ShardRuntime>,
        session: &Arc<ClientSession>,
        state: &Arc<ServerState>,
        config: &ProxyConfig,
    ) -> Result<Option<(Option<String>, Vec<u8>)>> {
        let snap = sharding.map.snapshot();
        let shard_setting = parse_set_helios_shard_scoped(set_sql);
        let tenant_setting = if shard_setting.is_none() {
            parse_set_helios_tenant_scoped(set_sql)
        } else {
            None
        };
        if shard_setting.is_none() && tenant_setting.is_none() {
            return Ok(None);
        }
        let is_reset = crate::protocol::skip_leading_comments(set_sql)
            .trim_start()
            .get(..5)
            .is_some_and(|p| p.eq_ignore_ascii_case("RESET"));
        let set_tag = if is_reset { "RESET" } else { "SET" };

        // Validate helios.shard before opening a backend transaction.
        let mut preferred_addr: Option<String> = None;
        if let Some((_, ref res)) = shard_setting {
            match res {
                Ok(Some(val)) if val != "all" => {
                    let Some(&idx) = snap.by_id.get(val) else {
                        let mut wire = Self::create_error_response(
                            "22023",
                            &format!("unknown shard id {val:?} in helios.shard"),
                        );
                        wire.extend_from_slice(&Self::create_ready_for_query(b'I'));
                        return Ok(Some((None, wire)));
                    };
                    preferred_addr = snap.shards.get(idx).map(|s| s.primary.clone());
                }
                Err(msg) => {
                    let mut wire = Self::create_error_response("22023", msg);
                    wire.extend_from_slice(&Self::create_ready_for_query(b'I'));
                    return Ok(Some((None, wire)));
                }
                _ => {}
            }
        }

        let target = preferred_addr
            .or_else(|| current_node.map(str::to_string))
            .or_else(|| {
                let home = snap.home_shard.unwrap_or(0);
                snap.shards.get(home).map(|s| s.primary.clone())
            });
        let Some(target_addr) = target else {
            return Ok(None);
        };
        Self::ensure_conn(conns, &target_addr, session, config, state).await?;
        let replies =
            Self::run_on_shards([(&*target_addr, begin_sql.to_string())], conns, state).await;
        match replies.into_iter().next().map(|(_, r)| r) {
            Some(ShardReply::Done(_)) => {}
            Some(ShardReply::Refused(err_frame)) => {
                let mut wire = err_frame;
                wire.extend_from_slice(&Self::create_ready_for_query(b'I'));
                return Ok(Some((Some(target_addr), wire)));
            }
            Some(ShardReply::Lost(msg)) => {
                conns.remove(&target_addr);
                let mut wire = Self::create_error_response("08006", &msg);
                wire.extend_from_slice(&Self::create_ready_for_query(b'I'));
                return Ok(Some((None, wire)));
            }
            Some(ShardReply::NotOpen) | None => {
                let mut wire =
                    Self::create_error_response("08006", "failed to open transaction on shard");
                wire.extend_from_slice(&Self::create_ready_for_query(b'I'));
                return Ok(Some((None, wire)));
            }
        }

        session.in_transaction.store(true, Ordering::Relaxed);
        Self::note_ready_for_query(session, b'T', false);
        Self::note_sharded_tx_statement(session, begin_sql, false);

        if let Some((is_local, Ok(val_opt))) = shard_setting {
            if is_local {
                let prev = session.shard_override.lock().clone();
                sharding.with_session_extras_mut(session, |extras| {
                    if extras.saved_shard_override.is_none() {
                        extras.saved_shard_override = Some(prev);
                    }
                });
            }
            *session.shard_override.lock() = val_opt;
        } else if let Some((is_local, new_tenant)) = tenant_setting {
            if is_local {
                let prev = session.tenant_override.lock().clone();
                sharding.with_session_extras_mut(session, |extras| {
                    if extras.saved_tenant_override.is_none() {
                        extras.saved_tenant_override = Some(prev);
                    }
                });
            }
            *session.tenant_override.lock() = new_tenant;
        }

        let mut wire = Vec::with_capacity(96);
        if let Some(frames) = frames {
            let mut exec_idx = 0usize;
            for (tag, body) in frames {
                match *tag {
                    b'P' => wire.extend_from_slice(
                        &Message::new(MessageType::ParseComplete, BytesMut::new()).encode(),
                    ),
                    b'B' => wire.extend_from_slice(
                        &Message::new(MessageType::BindComplete, BytesMut::new()).encode(),
                    ),
                    b'C' => wire.extend_from_slice(
                        &Message::new(MessageType::CloseComplete, BytesMut::new()).encode(),
                    ),
                    b'D' => {
                        if body.first() == Some(&b'S') {
                            let mut pd = BytesMut::new();
                            pd.put_u16(0);
                            wire.extend_from_slice(
                                &Message::new(MessageType::ParameterDescription, pd).encode(),
                            );
                        }
                        wire.extend_from_slice(
                            &Message::new(MessageType::NoData, BytesMut::new()).encode(),
                        );
                    }
                    b'E' => {
                        let cmd = if exec_idx == 0 { "BEGIN" } else { set_tag };
                        exec_idx += 1;
                        let mut cc = BytesMut::from(cmd.as_bytes());
                        cc.put_u8(0);
                        wire.extend_from_slice(
                            &Message::new(MessageType::CommandComplete, cc).encode(),
                        );
                    }
                    _ => {}
                }
            }
        } else {
            let mut cc0 = BytesMut::from(&b"BEGIN\0"[..]);
            wire.extend_from_slice(
                &Message::new(MessageType::CommandComplete, cc0.split()).encode(),
            );
            let mut cc1 = BytesMut::from(set_tag.as_bytes());
            cc1.put_u8(0);
            wire.extend_from_slice(&Message::new(MessageType::CommandComplete, cc1).encode());
        }
        wire.extend_from_slice(&Self::create_ready_for_query(b'T'));
        Ok(Some((Some(target_addr), wire)))
    }

    fn restore_local_shard_overrides(
        session: &Arc<ClientSession>,
        sharding: &Arc<ShardRuntime>,
        clear_cursors: bool,
    ) {
        let restored = sharding.with_session_extras(session.id, |e| {
            (
                e.saved_shard_override.is_some(),
                e.saved_tenant_override.is_some(),
                clear_cursors && !e.cursors.is_empty(),
            )
        });
        if matches!(
            restored,
            Some((true, _, _)) | Some((_, true, _)) | Some((_, _, true))
        ) {
            let (s_opt, t_opt) = sharding.with_session_extras_mut(session, |extras| {
                if clear_cursors {
                    extras.cursors.clear();
                }
                (
                    extras.saved_shard_override.take(),
                    extras.saved_tenant_override.take(),
                )
            });
            if let Some(prev) = s_opt {
                *session.shard_override.lock() = prev;
            }
            if let Some(prev) = t_opt {
                *session.tenant_override.lock() = prev;
            }
        }
    }

    fn is_non_tx_ddl_sql(sql: &str) -> bool {
        let lead = crate::protocol::skip_leading_comments(sql).trim_start();
        let mut words = lead.split_whitespace();
        let w1 = words.next().unwrap_or("");
        let w2 = words.next().unwrap_or("");
        let w3 = words.next().unwrap_or("");
        let w4 = words.next().unwrap_or("");
        w1.eq_ignore_ascii_case("VACUUM")
            || w1.eq_ignore_ascii_case("CLUSTER")
            || w1.eq_ignore_ascii_case("REINDEX")
            || w1.eq_ignore_ascii_case("DISCARD")
            || w1.eq_ignore_ascii_case("CHECKPOINT")
            || (w1.eq_ignore_ascii_case("ALTER") && w2.eq_ignore_ascii_case("SYSTEM"))
            || ((w1.eq_ignore_ascii_case("CREATE") || w1.eq_ignore_ascii_case("DROP"))
                && w2.eq_ignore_ascii_case("DATABASE"))
            || (w1.eq_ignore_ascii_case("CREATE")
                && w2.eq_ignore_ascii_case("INDEX")
                && w3.eq_ignore_ascii_case("CONCURRENTLY"))
            || (w1.eq_ignore_ascii_case("CREATE")
                && w2.eq_ignore_ascii_case("UNIQUE")
                && w3.eq_ignore_ascii_case("INDEX")
                && w4.eq_ignore_ascii_case("CONCURRENTLY"))
            || (w1.eq_ignore_ascii_case("DROP")
                && w2.eq_ignore_ascii_case("INDEX")
                && w3.eq_ignore_ascii_case("CONCURRENTLY"))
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

/// The refusal of a transaction's end that one shard would run for all.
const END_AMONG_OTHERS: &str =
    "end a transaction on several shards with a COMMIT or ROLLBACK of its own";

/// The refusal of a statement that runs on several shards, bound without
/// being run in the same request.
const PORTAL_ON_SEVERAL_SHARDS: &str =
    "a statement that runs on several shards must be bound and executed in one request that \
     ends with a Sync";

/// The refusal of a `COPY` whose rows only the simple protocol splits.
const COPY_NEEDS_SIMPLE_QUERY: &str =
    "COPY FROM STDIN into a sharded table needs the simple query protocol";

/// Bytes of `BEGIN`, its modes and savepoint statements kept for a shard that
/// joins the transaction later; with more, none can join.
const MAX_SHARDED_TX_BEGIN: usize = 16 * 1024;

enum BatchProof {
    Single,
    Passthrough,
    Refuse(&'static str, String),
    SingleShard {
        shard_idx: usize,
        shard_id: String,
        target_addr: String,
        slot: Option<u16>,
        is_write: bool,
        begin_sql: Option<String>,
    },
}

struct SlotHoldCtx<'a> {
    may_hold: bool,
    shard_id: &'a str,
    slot: Option<u16>,
    deadline: tokio::time::Instant,
}

struct SingleShardCall<'a> {
    target_addr: &'a str,
    raw_sql: &'a str,
    set_broadcaster_guc: bool,
    in_tx: bool,
    routed_slot: Option<u16>,
    shard_id: &'a str,
    can_retry_non_transient: bool,
    can_retry_transient: bool,
    can_retry_broadcaster: bool,
}

enum SingleShardExec {
    Done {
        bytes_sent: u64,
        had_error: bool,
    },
    RetryWithRedirect {
        explicit_target: Option<String>,
        transient_handover: bool,
        wait_backoff: bool,
    },
    RetryAsBroadcaster,
    Refuse {
        code: &'static str,
        message: String,
    },
}

/// What a session's open transaction has done on one shard.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum ShardUse {
    /// Only read there.
    Read,
    /// Ran statements there that name no table of the shard map. What they do
    /// is not known.
    Unlisted,
    /// Wrote to a sharded or reference table.
    Wrote,
}

impl ShardUse {
    fn of(is_write: bool) -> Self {
        if is_write {
            Self::Wrote
        } else {
            Self::Read
        }
    }
}

/// A shard's answer to one simple statement of the proxy.
enum ShardReply {
    /// Done, with this command tag.
    Done(String),
    /// `COMMIT` with no transaction open: the connection is not the one that
    /// the transaction ran on.
    NotOpen,
    /// Refused, with this `ErrorResponse` frame.
    Refused(Vec<u8>),
    /// No complete answer: whether the statement took effect is not known.
    Lost(String),
}

impl ShardReply {
    fn of(wire: &[u8]) -> Self {
        let frames = ProxyServer::walk_batch_frames(wire);
        if let Some((_, error)) = frames.iter().find(|(tag, _)| *tag == b'E') {
            return Self::Refused(
                Message::new(MessageType::ErrorResponse, BytesMut::from(*error))
                    .encode()
                    .to_vec(),
            );
        }
        match frames.iter().rfind(|(tag, _)| *tag == b'C') {
            Some((_, tag)) => {
                let tag = tag.split(|&b| b == 0).next().unwrap_or_default();
                // PostgreSQL's only sign is a warning, no_active_sql_transaction.
                let not_open = frames.iter().any(|(kind, fields)| {
                    *kind == b'N' && error_sqlstate(fields) == Some(b"25P01".as_slice())
                });
                if not_open && tag == b"COMMIT" {
                    Self::NotOpen
                } else {
                    Self::Done(String::from_utf8_lossy(tag).into_owned())
                }
            }
            None => Self::Lost("the answer has no command tag".to_string()),
        }
    }

    /// What went wrong, if anything.
    fn problem(self) -> Option<String> {
        match self {
            Self::Done(_) | Self::NotOpen => None,
            Self::Refused(error) => Some(ProxyServer::error_response_fields(&error).1),
            Self::Lost(e) => Some(e),
        }
    }

    /// Why the shard has not committed (or prepared) what it was asked to;
    /// `None` when it has.
    fn not_done(self, addr: &str) -> Option<NotCommitted> {
        match self {
            // The answer to COMMIT in a transaction that had an error.
            Self::Done(tag) if tag == "ROLLBACK" => Some(NotCommitted::RolledBack),
            Self::Done(_) => None,
            Self::NotOpen => Some(NotCommitted::lost(addr, "during the transaction")),
            Self::Refused(error) => Some(NotCommitted::Refused(error)),
            Self::Lost(e) => Some(NotCommitted::lost(addr, &e)),
        }
    }
}

/// Why a cross-shard transaction is not committed.
enum NotCommitted {
    /// It ends like any aborted transaction, with the tag `ROLLBACK`.
    RolledBack,
    /// A shard refused, with this `ErrorResponse` frame.
    Refused(Vec<u8>),
    /// SQLSTATE and message of the proxy.
    Failed(&'static str, String),
}

impl NotCommitted {
    fn lost(addr: &str, problem: &str) -> Self {
        Self::Failed(
            "08007",
            format!("the connection to shard {addr} was lost ({problem})"),
        )
    }

    fn no_log(e: &std::io::Error) -> Self {
        Self::Failed(
            "58000",
            format!("the two-phase commit log cannot be written: {e}"),
        )
    }

    /// The same when no shard stores anything: the client may simply run the
    /// transaction again.
    fn nothing_stored(self) -> Self {
        match self {
            Self::Failed("08007", message) => Self::Failed(
                "40001",
                format!("{message}; the transaction is rolled back on every shard"),
            ),
            other => other,
        }
    }

    /// The same for a refused `PREPARE TRANSACTION`, whose usual cause is a
    /// PostgreSQL shard with default settings.
    fn for_prepare(self) -> Self {
        let Self::Refused(error) = &self else {
            return self;
        };
        let (code, message) = ProxyServer::error_response_fields(error);
        match prepare_hint(Some(&code)) {
            "" => self,
            hint => Self::Failed("55000", format!("{message}{hint}")),
        }
    }
}

struct SimpleResponseBuf {
    raw: Vec<u8>,
    had_error: bool,
    yield_for_copy: bool,
    ready_status: u8,
}

struct StreamingScatterArgs<'a, W> {
    client: &'a mut W,
    conns: &'a mut ConnMap,
    current_node: Option<&'a str>,
    shard_indices: &'a [usize],
    scatter_plan: &'a ScatterPlan,
    snap: &'a crate::sharding::map::ShardMapSnapshot,
    in_tx: bool,
    result_formats: &'a [i16],
    emit_row_description: bool,
    ext_frames: &'a [(u8, &'a [u8])],
    parsed_oids: &'a [u32],
    rfq_status: u8,
    sharding: &'a Arc<ShardRuntime>,
    session: &'a Arc<ClientSession>,
    state: &'a Arc<ServerState>,
    config: &'a ProxyConfig,
}

struct StreamingScatterOutcome {
    #[cfg(any(feature = "query-analytics", all(test, feature = "observability")))]
    rows_emitted: u64,
    bytes_written: u64,
    offloaded_count: usize,
    #[cfg(any(feature = "query-analytics", all(test, feature = "observability")))]
    error_sqlstate: Option<String>,
}

enum ScatterLegStream<'a> {
    Wire(PgWireShardStream<'a, crate::backend::Stream>),
    Buffered(VecRowSource),
}

impl ShardRowSource for ScatterLegStream<'_> {
    fn shard_id(&self) -> &str {
        match self {
            Self::Wire(ws) => ws.shard_id(),
            Self::Buffered(vs) => vs.shard_id(),
        }
    }

    fn columns(&self) -> &[crate::backend::ColumnMeta] {
        match self {
            Self::Wire(ws) => ws.columns(),
            Self::Buffered(vs) => vs.columns(),
        }
    }

    async fn next_row(
        &mut self,
    ) -> std::result::Result<Option<Vec<crate::backend::TextValue>>, ShardStreamError> {
        match self {
            Self::Wire(ws) => ws.next_row().await,
            Self::Buffered(vs) => vs.next_row().await,
        }
    }
}

fn compute_scatter_output_columns(
    plan: &ScatterPlan,
    shard_cols: &[crate::backend::ColumnMeta],
) -> Vec<crate::backend::ColumnMeta> {
    let hidden: std::collections::HashSet<usize> = plan.hidden_shard_cols.iter().copied().collect();
    let has_grouping = !plan.aggregates.is_empty() || !plan.group_by_keys.is_empty();
    if !has_grouping {
        return shard_cols
            .iter()
            .enumerate()
            .filter(|(i, _)| !hidden.contains(i))
            .map(|(_, c)| c.clone())
            .collect();
    }
    let mut is_avg_cnt_skip = std::collections::HashSet::new();
    let agg_by_sum_idx: HashMap<usize, &crate::sharding::merge::ProjectedAgg> = plan
        .aggregates
        .iter()
        .map(|a| (a.shard_sum_idx, a))
        .collect();
    for a in &plan.aggregates {
        if let Some(cidx) = a.shard_cnt_idx {
            is_avg_cnt_skip.insert(cidx);
        }
    }
    let mut out = Vec::with_capacity(shard_cols.len());
    for (idx, meta) in shard_cols.iter().enumerate() {
        if is_avg_cnt_skip.contains(&idx) || hidden.contains(&idx) {
            continue;
        }
        if let Some(&agg) = agg_by_sum_idx.get(&idx) {
            let oid = if agg.op == crate::sharding::merge::AggOp::Avg {
                if matches!(meta.type_oid, 700 | 701) {
                    701
                } else {
                    1700
                }
            } else {
                meta.type_oid
            };
            out.push(crate::backend::ColumnMeta {
                name: agg.output_name.clone(),
                type_oid: oid,
            });
        } else {
            out.push(meta.clone());
        }
    }
    out
}

fn build_extended_scatter_envelopes(
    frames: &[(u8, &[u8])],
    parsed_oids: &[u32],
    out_cols: &[crate::backend::ColumnMeta],
    result_formats: &[i16],
) -> (Vec<u8>, Vec<u8>) {
    let mut prefix = Vec::with_capacity(128);
    let mut trailing = Vec::new();
    let mut seen_execute = false;

    for &(tag, body) in frames {
        if tag == b'E' {
            seen_execute = true;
            continue;
        }
        let target = if seen_execute {
            &mut trailing
        } else {
            &mut prefix
        };
        match tag {
            b'P' => target.extend_from_slice(
                &Message::new(MessageType::ParseComplete, BytesMut::new()).encode(),
            ),
            b'B' => target.extend_from_slice(
                &Message::new(MessageType::BindComplete, BytesMut::new()).encode(),
            ),
            b'C' => target.extend_from_slice(
                &Message::new(MessageType::CloseComplete, BytesMut::new()).encode(),
            ),
            b'D' => {
                let kind = body.first().copied().unwrap_or(b'P');
                if kind == b'S' {
                    let mut pd = BytesMut::with_capacity(2 + parsed_oids.len() * 4);
                    pd.put_u16(parsed_oids.len() as u16);
                    for &oid in parsed_oids {
                        pd.put_u32(oid);
                    }
                    target.extend_from_slice(
                        &Message::new(MessageType::ParameterDescription, pd).encode(),
                    );
                }
                target.extend_from_slice(&encode_row_description_frame(out_cols, result_formats));
            }
            _ => {}
        }
    }
    (prefix, trailing)
}

struct CopyDispatchCtx<'a> {
    conns: Option<&'a mut ConnMap>,
    current_node: Option<&'a str>,
    sharding: &'a Arc<ShardRuntime>,
    session: &'a Arc<ClientSession>,
    state: &'a Arc<ServerState>,
    config: &'a ProxyConfig,
}

struct ActiveTxCopyShard {
    sid: String,
    addr: String,
    buf: Vec<u8>,
    row_map: ShardRowMap,
}

struct ActiveAutoCopyShard {
    sid: String,
    cfg: crate::backend::BackendConfig,
    client: crate::backend::BackendClient,
    buf: Vec<u8>,
    row_map: ShardRowMap,
    in_tx: bool,
}

enum ActiveCopyTargets {
    InTx(std::collections::BTreeMap<usize, ActiveTxCopyShard>),
    Autocommit(std::collections::BTreeMap<usize, ActiveAutoCopyShard>),
}

struct ActiveShardedCopy {
    owner: std::sync::Weak<ClientSession>,
    format: CopyFormat,
    copy_stmt: String,
    snap: Arc<crate::sharding::map::ShardMapSnapshot>,
    splitter: StreamingCopySplitter,
    targets: ActiveCopyTargets,
    deferred_error: Option<(String, String)>,
    aborted_shards: bool,
    is_reference: bool,
    ref_guc: bool,
}

fn active_sharded_copies(
) -> &'static dashmap::DashMap<uuid::Uuid, Arc<tokio::sync::Mutex<ActiveShardedCopy>>> {
    static MAP: std::sync::OnceLock<
        dashmap::DashMap<uuid::Uuid, Arc<tokio::sync::Mutex<ActiveShardedCopy>>>,
    > = std::sync::OnceLock::new();
    MAP.get_or_init(dashmap::DashMap::new)
}

fn register_active_sharded_copy(session: &Arc<ClientSession>, active: ActiveShardedCopy) {
    let map = active_sharded_copies();
    map.retain(|_, handle| {
        handle
            .try_lock()
            .map(|guard| guard.owner.upgrade().is_some())
            .unwrap_or(true)
    });
    map.insert(session.id, Arc::new(tokio::sync::Mutex::new(active)));
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{
        KeyFamily, ShardGroupConfig, ShardKeyColumn, ShardedTableConfig, ShardingConfig,
        TableShardClass,
    };

    fn mk_parse(name: &str, sql: &str) -> Vec<u8> {
        let mut body = BytesMut::new();
        body.extend_from_slice(name.as_bytes());
        body.put_u8(0);
        body.extend_from_slice(sql.as_bytes());
        body.put_u8(0);
        body.put_i16(0);
        Message::new(MessageType::Parse, body).encode().to_vec()
    }

    fn mk_bind_text(portal: &str, stmt: &str, vals: &[&str]) -> Vec<u8> {
        let mut body = BytesMut::new();
        body.extend_from_slice(portal.as_bytes());
        body.put_u8(0);
        body.extend_from_slice(stmt.as_bytes());
        body.put_u8(0);
        body.put_i16(0); // text formats
        body.put_i16(vals.len() as i16);
        for v in vals {
            body.put_i32(v.len() as i32);
            body.extend_from_slice(v.as_bytes());
        }
        body.put_i16(0);
        Message::new(MessageType::Bind, body).encode().to_vec()
    }

    fn mk_exec(portal: &str) -> Vec<u8> {
        let mut body = BytesMut::new();
        body.extend_from_slice(portal.as_bytes());
        body.put_u8(0);
        body.put_i32(0);
        Message::new(MessageType::Execute, body).encode().to_vec()
    }

    fn mk_runtime() -> ShardRuntime {
        ShardRuntime::new(ShardingConfig {
            enabled: true,
            shards: vec![
                ShardGroupConfig {
                    id: "s0".into(),
                    primary: "127.0.0.1:5431".into(),
                    slot_ranges: vec![(0, 8191)],
                    ..Default::default()
                },
                ShardGroupConfig {
                    id: "s1".into(),
                    primary: "127.0.0.1:5432".into(),
                    slot_ranges: vec![(8192, 16383)],
                    ..Default::default()
                },
            ],
            tables: vec![ShardedTableConfig {
                name: "items".into(),
                class: TableShardClass::Sharded,
                key_columns: vec![ShardKeyColumn {
                    name: "id".into(),
                    family: KeyFamily::Integer,
                }],
                ..Default::default()
            }],
            ..Default::default()
        })
        .unwrap()
    }

    fn dummy_ext(batch: &bytes::Bytes) -> ExtBatch<'_> {
        ExtBatch {
            batch,
            wait_ready: true,
            route_sql: None,
            unnamed: None,
            reparked: None,
            prior_unnamed: None,
            defines: &[],
            stmt_facts: None,
            unnamed_facts: None,
        }
    }

    #[test]
    fn prove_extended_batch_refuses_cross_shard_and_routes_begin_plus_write() {
        let sharding = mk_runtime();
        let snap = sharding.map.snapshot();
        let registry = HashMap::new();
        let k0 = "42"; // slot 8039 -> s0
        let k1 = "9223372036854775807"; // slot 14168 -> s1

        // Cross-shard pipelined binds must refuse (`0A000`).
        let mut cross = Vec::new();
        cross.extend_from_slice(&mk_parse("s", "INSERT INTO items (id, amt) VALUES ($1, 1)"));
        cross.extend_from_slice(&mk_bind_text("", "s", &[k0]));
        cross.extend_from_slice(&mk_exec(""));
        cross.extend_from_slice(&mk_bind_text("", "s", &[k1]));
        cross.extend_from_slice(&mk_exec(""));
        let cross_bytes = bytes::Bytes::from(cross);
        let frames = ProxyServer::walk_batch_frames(&cross_bytes);
        match ProxyServer::prove_extended_batch_plan(
            &frames,
            &dummy_ext(&cross_bytes),
            &registry,
            &snap,
            &sharding,
            None,
            None,
            false,
            None,
        ) {
            BatchProof::Refuse("0A000", _) => {}
            _ => panic!("expected 0A000 refusal for cross-shard pipelined batch"),
        }

        // Same-shard batch with BEGIN + write proves shard s1 and captures begin_sql.
        let mut begin_write = Vec::new();
        begin_write.extend_from_slice(&mk_parse("", "BEGIN"));
        begin_write.extend_from_slice(&mk_bind_text("", "", &[]));
        begin_write.extend_from_slice(&mk_exec(""));
        begin_write.extend_from_slice(&mk_parse("", "INSERT INTO items (id, amt) VALUES ($1, 1)"));
        begin_write.extend_from_slice(&mk_bind_text("", "", &[k1]));
        begin_write.extend_from_slice(&mk_exec(""));
        let begin_write_bytes = bytes::Bytes::from(begin_write);
        let frames2 = ProxyServer::walk_batch_frames(&begin_write_bytes);
        match ProxyServer::prove_extended_batch_plan(
            &frames2,
            &dummy_ext(&begin_write_bytes),
            &registry,
            &snap,
            &sharding,
            None,
            None,
            false,
            Some("127.0.0.1:5431"),
        ) {
            BatchProof::SingleShard {
                shard_idx,
                target_addr,
                is_write,
                begin_sql,
                ..
            } => {
                assert_eq!(shard_idx, 1);
                assert_eq!(target_addr, "127.0.0.1:5432");
                assert!(is_write);
                assert_eq!(begin_sql.as_deref(), Some("BEGIN"));
            }
            _ => panic!("expected SingleShard(s1) for BEGIN + INSERT k1"),
        }

        // Mixed unknown statement in a multi-statement batch refuses explicitly.
        let mut unknown = Vec::new();
        unknown.extend_from_slice(&mk_bind_text("", "missing", &[k0]));
        unknown.extend_from_slice(&mk_exec(""));
        unknown.extend_from_slice(&mk_parse("", "INSERT INTO items (id, amt) VALUES ($1, 1)"));
        unknown.extend_from_slice(&mk_bind_text("", "", &[k0]));
        unknown.extend_from_slice(&mk_exec(""));
        let unknown_bytes = bytes::Bytes::from(unknown);
        let frames3 = ProxyServer::walk_batch_frames(&unknown_bytes);
        assert!(matches!(
            ProxyServer::prove_extended_batch_plan(
                &frames3,
                &dummy_ext(&unknown_bytes),
                &registry,
                &snap,
                &sharding,
                None,
                None,
                false,
                None,
            ),
            BatchProof::Refuse("0A000", _)
        ));
    }

    async fn spawn_mock_pg_shard(
        fail_copy: bool,
    ) -> (
        String,
        Arc<std::sync::atomic::AtomicUsize>,
        Arc<parking_lot::Mutex<Vec<String>>>,
        tokio::task::JoinHandle<()>,
    ) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let connects = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let log = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let connects_bg = connects.clone();
        let log_bg = log.clone();
        let handle = tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    break;
                };
                connects_bg.fetch_add(1, Ordering::Relaxed);
                let log_conn = log_bg.clone();
                tokio::spawn(async move {
                    // Read startup packet (handle optional SSLRequest).
                    loop {
                        let mut len_buf = [0u8; 4];
                        if sock.read_exact(&mut len_buf).await.is_err() {
                            return;
                        }
                        let len = u32::from_be_bytes(len_buf) as usize;
                        let mut body = vec![0u8; len.saturating_sub(4)];
                        if sock.read_exact(&mut body).await.is_err() {
                            return;
                        }
                        if len == 8 && body == 80877103u32.to_be_bytes() {
                            if sock.write_all(b"N").await.is_err() {
                                return;
                            }
                            continue;
                        }
                        break;
                    }
                    if sock
                        .write_all(b"R\0\0\0\x08\0\0\0\0Z\0\0\0\x05I")
                        .await
                        .is_err()
                    {
                        return;
                    }
                    let mut in_tx = false;
                    let mut in_copy = false;
                    let mut copy_rows = 0usize;
                    loop {
                        let mut hdr = [0u8; 5];
                        if sock.read_exact(&mut hdr).await.is_err() {
                            break;
                        }
                        let mlen = u32::from_be_bytes(hdr[1..5].try_into().unwrap()) as usize;
                        let mut mbuf = vec![0u8; mlen.saturating_sub(4)];
                        if !mbuf.is_empty() && sock.read_exact(&mut mbuf).await.is_err() {
                            break;
                        }
                        match hdr[0] {
                            b'X' => break,
                            b'd' if in_copy => {
                                copy_rows += mbuf.iter().filter(|&&b| b == b'\n').count();
                            }
                            b'c' if in_copy => {
                                in_copy = false;
                                let tag = format!("COPY {copy_rows}\0");
                                copy_rows = 0;
                                let mut frame = Vec::new();
                                frame.push(b'C');
                                frame.extend_from_slice(&((tag.len() + 4) as i32).to_be_bytes());
                                frame.extend_from_slice(tag.as_bytes());
                                frame.extend_from_slice(&[
                                    b'Z',
                                    0,
                                    0,
                                    0,
                                    5,
                                    if in_tx { b'T' } else { b'I' },
                                ]);
                                if sock.write_all(&frame).await.is_err() {
                                    break;
                                }
                            }
                            b'Q' => {
                                let sql = String::from_utf8_lossy(
                                    mbuf.split(|&b| b == 0).next().unwrap_or(&mbuf),
                                )
                                .to_string();
                                log_conn.lock().push(sql.clone());
                                let upper = sql.trim().to_ascii_uppercase();
                                if upper == "BEGIN" {
                                    in_tx = true;
                                    if sock
                                        .write_all(b"C\0\0\0\x0aBEGIN\0Z\0\0\0\x05T")
                                        .await
                                        .is_err()
                                    {
                                        break;
                                    }
                                } else if upper == "ROLLBACK" {
                                    in_tx = false;
                                    if sock
                                        .write_all(b"C\0\0\0\x0dROLLBACK\0Z\0\0\0\x05I")
                                        .await
                                        .is_err()
                                    {
                                        break;
                                    }
                                } else if upper == "COMMIT" {
                                    in_tx = false;
                                    if sock
                                        .write_all(b"C\0\0\0\x0bCOMMIT\0Z\0\0\0\x05I")
                                        .await
                                        .is_err()
                                    {
                                        break;
                                    }
                                } else if upper.starts_with("COPY ") {
                                    if fail_copy {
                                        let err = b"SERROR\0C42501\0Mmock copy denied\0\0";
                                        let mut frame = vec![b'E'];
                                        frame.extend_from_slice(
                                            &((err.len() + 4) as i32).to_be_bytes(),
                                        );
                                        frame.extend_from_slice(err);
                                        frame.extend_from_slice(&[b'Z', 0, 0, 0, 5, b'E']);
                                        if sock.write_all(&frame).await.is_err() {
                                            break;
                                        }
                                    } else {
                                        in_copy = true;
                                        copy_rows = 0;
                                        // CopyInResponse: text format (0), 2 text columns (0, 0).
                                        let copy_in = [b'G', 0, 0, 0, 11, 0, 0, 2, 0, 0, 0, 0];
                                        if sock.write_all(&copy_in).await.is_err() {
                                            break;
                                        }
                                    }
                                } else {
                                    let tag = b"INSERT 0 1\0";
                                    let mut frame = vec![b'C'];
                                    frame
                                        .extend_from_slice(&((tag.len() + 4) as i32).to_be_bytes());
                                    frame.extend_from_slice(tag);
                                    frame.extend_from_slice(&[
                                        b'Z',
                                        0,
                                        0,
                                        0,
                                        5,
                                        if in_tx { b'T' } else { b'I' },
                                    ]);
                                    if sock.write_all(&frame).await.is_err() {
                                        break;
                                    }
                                }
                            }
                            _ => {}
                        }
                    }
                });
            }
        });
        (addr, connects, log, handle)
    }

    fn mk_tx_test_server(addr0: &str, addr1: &str) -> (ProxyConfig, ProxyServer) {
        let mut cfg = ProxyConfig {
            listen_address: "127.0.0.1:0".to_string(),
            sharding: ShardingConfig {
                enabled: true,
                two_phase_commit: true,
                shards: vec![
                    ShardGroupConfig {
                        id: "s0".into(),
                        primary: addr0.to_string(),
                        slot_ranges: vec![(0, 8191)],
                        ..Default::default()
                    },
                    ShardGroupConfig {
                        id: "s1".into(),
                        primary: addr1.to_string(),
                        slot_ranges: vec![(8192, 16383)],
                        ..Default::default()
                    },
                ],
                tables: vec![ShardedTableConfig {
                    name: "items".into(),
                    class: TableShardClass::Sharded,
                    key_columns: vec![ShardKeyColumn {
                        name: "id".into(),
                        family: KeyFamily::Integer,
                    }],
                    ..Default::default()
                }],
                ..Default::default()
            },
            ..Default::default()
        };
        cfg.add_node(addr0, "primary").unwrap();
        cfg.add_node(addr1, "primary").unwrap();
        let server = ProxyServer::new(cfg.clone()).unwrap();
        (cfg, server)
    }

    #[tokio::test]
    async fn sharded_tx_unifies_split_insert_copy_and_rollback_without_extra_connects() {
        let (addr0, c0, log0, h0) = spawn_mock_pg_shard(false).await;
        let (addr1, c1, log1, h1) = spawn_mock_pg_shard(false).await;
        let (cfg, server) = mk_tx_test_server(&addr0, &addr1);
        let state = server.state.clone();
        let sharding = state.sharding.as_ref().unwrap().clone();
        let snap = sharding.map.snapshot();
        let session = ClientSession::new_for_test();
        {
            let mut vars = session.variables.write().await;
            vars.insert("user".into(), "test".into());
            vars.insert("database".into(), "test".into());
        }
        let mut conns = ConnMap::default();
        ProxyServer::ensure_conn(&mut conns, &addr0, &session, &cfg, &state)
            .await
            .unwrap();
        let begun =
            ProxyServer::run_on_shards([(&*addr0, "BEGIN".to_string())], &mut conns, &state).await;
        assert!(begun.into_iter().all(|(_, r)| r.problem().is_none()));
        session.in_transaction.store(true, Ordering::Relaxed);
        ProxyServer::note_ready_for_query(&session, b'T', false);

        let tx = ShardedTx::new(&session);
        let built = vec![
            (
                0usize,
                "INSERT INTO items (id, amt) VALUES (42, 1)".to_string(),
                vec![0usize],
            ),
            (
                1usize,
                "INSERT INTO items (id, amt) VALUES (9223372036854775807, 2)".to_string(),
                vec![1usize],
            ),
        ];
        let ins_rows = tx
            .exec_split_insert_in_tx(
                &built,
                &snap,
                Some(&addr0),
                &sharding,
                &mut conns,
                &state,
                &cfg,
            )
            .await
            .unwrap();
        assert_eq!(ins_rows, 2);

        let mut by_shard = std::collections::BTreeMap::new();
        by_shard.insert(0usize, vec![(1usize, "42\t10".to_string())]);
        by_shard.insert(
            1usize,
            vec![(2usize, "9223372036854775807\t20".to_string())],
        );
        let cols = vec!["id".to_string(), "amt".to_string()];
        let copy_rows = tx
            .exec_copy_split_in_tx(
                "items",
                &cols,
                '\t',
                &by_shard,
                &snap,
                Some(&addr0),
                &sharding,
                &mut conns,
                &state,
                &cfg,
            )
            .await
            .unwrap();
        assert_eq!(copy_rows, 2);
        assert_eq!(session.last_rfq_status.load(Ordering::Relaxed), b'T');

        let participants = tx.participants();
        assert_eq!(
            participants,
            vec![
                (addr0.clone(), ShardUse::Wrote),
                (addr1.clone(), ShardUse::Wrote),
            ]
        );
        assert_eq!(c0.load(Ordering::Relaxed), 1);
        assert_eq!(c1.load(Ordering::Relaxed), 1);
        for log in [&log0, &log1] {
            let sqls = log.lock().clone();
            assert!(!sqls.iter().any(|s| {
                let u = s.to_ascii_uppercase();
                u.contains("COMMIT") || u.contains("PREPARE TRANSACTION")
            }));
        }

        let rb_wire = ProxyServer::finish_multi_shard_tx(
            false,
            &participants,
            &sharding,
            &mut conns,
            &session,
            &state,
            &cfg,
        )
        .await;
        tx.clear();
        assert!(rb_wire.windows(8).any(|w| w == b"ROLLBACK"));
        assert!(tx.participants().is_empty());
        assert_eq!(c0.load(Ordering::Relaxed), 1);
        assert_eq!(c1.load(Ordering::Relaxed), 1);
        assert!(log0.lock().iter().any(|s| s == "ROLLBACK"));
        assert!(log1.lock().iter().any(|s| s == "ROLLBACK"));

        drop(conns);
        h0.abort();
        h1.abort();
    }

    #[tokio::test]
    async fn sharded_tx_copy_error_drains_rfq_and_keeps_connection_synced_for_rollback() {
        let (addr0, c0, log0, h0) = spawn_mock_pg_shard(false).await;
        let (addr1, c1, log1, h1) = spawn_mock_pg_shard(true).await;
        let (cfg, server) = mk_tx_test_server(&addr0, &addr1);
        let state = server.state.clone();
        let sharding = state.sharding.as_ref().unwrap().clone();
        let snap = sharding.map.snapshot();
        let session = ClientSession::new_for_test();
        {
            let mut vars = session.variables.write().await;
            vars.insert("user".into(), "test".into());
            vars.insert("database".into(), "test".into());
        }
        let mut conns = ConnMap::default();
        ProxyServer::ensure_conn(&mut conns, &addr0, &session, &cfg, &state)
            .await
            .unwrap();
        let begun =
            ProxyServer::run_on_shards([(&*addr0, "BEGIN".to_string())], &mut conns, &state).await;
        assert!(begun.into_iter().all(|(_, r)| r.problem().is_none()));
        session.in_transaction.store(true, Ordering::Relaxed);
        ProxyServer::note_ready_for_query(&session, b'T', false);

        let tx = ShardedTx::new(&session);
        let mut by_shard = std::collections::BTreeMap::new();
        by_shard.insert(0usize, vec![(1usize, "42\t10".to_string())]);
        by_shard.insert(
            1usize,
            vec![(2usize, "9223372036854775807\t20".to_string())],
        );
        let cols = vec!["id".to_string(), "amt".to_string()];
        let err = tx
            .exec_copy_split_in_tx(
                "items",
                &cols,
                '\t',
                &by_shard,
                &snap,
                Some(&addr0),
                &sharding,
                &mut conns,
                &state,
                &cfg,
            )
            .await
            .unwrap_err();
        assert!(err.windows(5).any(|w| w == b"42501"));
        assert_eq!(session.last_rfq_status.load(Ordering::Relaxed), b'E');
        assert!(conns.contains_key(&addr0));
        assert!(conns.contains_key(&addr1));

        let participants = tx.participants();
        let rb_wire = ProxyServer::finish_multi_shard_tx(
            false,
            &participants,
            &sharding,
            &mut conns,
            &session,
            &state,
            &cfg,
        )
        .await;
        tx.clear();
        assert!(rb_wire.windows(8).any(|w| w == b"ROLLBACK"));
        assert_eq!(c0.load(Ordering::Relaxed), 1);
        assert_eq!(c1.load(Ordering::Relaxed), 1);
        assert!(log0.lock().iter().any(|s| s == "ROLLBACK"));
        assert!(log1.lock().iter().any(|s| s == "ROLLBACK"));

        drop(conns);
        h0.abort();
        h1.abort();
    }

    #[cfg(feature = "observability")]
    #[tokio::test(flavor = "current_thread")]
    async fn scatter_select_emits_parent_and_two_child_spans() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        async fn spawn_select_mock_shard(
            row_id: &'static str,
        ) -> (String, tokio::task::JoinHandle<()>) {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap().to_string();
            let handle = tokio::spawn(async move {
                while let Ok((mut sock, _)) = listener.accept().await {
                    tokio::spawn(async move {
                        // Startup handshake (with optional SSLRequest).
                        loop {
                            let mut len_buf = [0u8; 4];
                            if sock.read_exact(&mut len_buf).await.is_err() {
                                return;
                            }
                            let len = u32::from_be_bytes(len_buf) as usize;
                            let mut body = vec![0u8; len.saturating_sub(4)];
                            if sock.read_exact(&mut body).await.is_err() {
                                return;
                            }
                            if len == 8 && body == 80877103u32.to_be_bytes() {
                                if sock.write_all(b"N").await.is_err() {
                                    return;
                                }
                                continue;
                            }
                            break;
                        }
                        if sock
                            .write_all(b"R\0\0\0\x08\0\0\0\0Z\0\0\0\x05I")
                            .await
                            .is_err()
                        {
                            return;
                        }
                        loop {
                            let mut hdr = [0u8; 5];
                            if sock.read_exact(&mut hdr).await.is_err() {
                                break;
                            }
                            let mlen = u32::from_be_bytes(hdr[1..5].try_into().unwrap()) as usize;
                            let mut mbuf = vec![0u8; mlen.saturating_sub(4)];
                            if !mbuf.is_empty() && sock.read_exact(&mut mbuf).await.is_err() {
                                break;
                            }
                            if hdr[0] == b'X' {
                                break;
                            }
                            if hdr[0] == b'Q' {
                                let cols = vec![crate::backend::ColumnMeta {
                                    name: "id".to_string(),
                                    type_oid: 23,
                                }];
                                let mut wire = encode_row_description_frame(&cols, &[]);
                                let row = vec![crate::backend::TextValue::Text(row_id.to_string())];
                                crate::sharding::merge::append_data_row_frame(
                                    &cols,
                                    &row,
                                    &[],
                                    &mut wire,
                                )
                                .unwrap();
                                wire.extend_from_slice(
                                    &crate::sharding::merge::encode_command_complete_frame(
                                        "SELECT 1",
                                    ),
                                );
                                wire.extend_from_slice(&[b'Z', 0, 0, 0, 5, b'I']);
                                if sock.write_all(&wire).await.is_err() {
                                    break;
                                }
                            }
                        }
                    });
                }
            });
            (addr, handle)
        }

        let (addr0, h0) = spawn_select_mock_shard("10").await;
        let (addr1, h1) = spawn_select_mock_shard("20").await;
        let (cfg, server) = mk_tx_test_server(&addr0, &addr1);
        let state = server.state.clone();
        let sharding = state.sharding.clone().unwrap();
        let snap = sharding.map.snapshot();
        let session = ClientSession::new_for_test();
        {
            let mut vars = session.variables.write().await;
            vars.insert("user".into(), "test".into());
            vars.insert("database".into(), "test".into());
        }
        let mut conns = ConnMap::default();
        let mut client_wire: Vec<u8> = Vec::new();
        let plan = ScatterPlan::compile("SELECT id FROM orders ORDER BY id");

        let tracing = crate::observability::TestTracing::start(1.0, false);
        let out = ProxyServer::exec_streaming_scatter(StreamingScatterArgs {
            client: &mut client_wire,
            conns: &mut conns,
            current_node: Some(&addr0),
            shard_indices: &[0, 1],
            scatter_plan: &plan,
            snap: &snap,
            in_tx: false,
            result_formats: &[],
            emit_row_description: true,
            ext_frames: &[],
            parsed_oids: &[],
            rfq_status: b'I',
            sharding: &sharding,
            session: &session,
            state: &state,
            config: &cfg,
        })
        .await
        .unwrap();

        assert_eq!(out.rows_emitted, 2);
        assert!(out.error_sqlstate.is_none());

        let spans = tracing.spans();
        assert_eq!(
            spans.len(),
            3,
            "expected 1 parent + 2 child spans: {spans:?}"
        );
        let parents: Vec<_> = spans
            .iter()
            .filter(|s| s.name == "pg.scatter" && s.parent_span_id.is_none())
            .collect();
        let children: Vec<_> = spans
            .iter()
            .filter(|s| s.name == "pg.shard.query")
            .collect();
        assert_eq!(
            parents.len(),
            1,
            "expected 1 parent pg.scatter span: {spans:?}"
        );
        assert_eq!(
            children.len(),
            2,
            "expected 2 child pg.shard.query spans: {spans:?}"
        );
        let parent = parents[0];
        for child in &children {
            assert_eq!(child.trace_id, parent.trace_id);
            assert_eq!(child.parent_span_id, Some(parent.span_id));
        }

        drop(conns);
        h0.abort();
        h1.abort();
    }

    #[tokio::test]
    async fn hold_for_slot_handover_honors_abort_hold_reads_and_hd001_preparing_advance() {
        let (addr0, _c0, _log0, h0) = spawn_mock_pg_shard(false).await;
        let (addr1, _c1, _log1, h1) = spawn_mock_pg_shard(false).await;

        let mut cfg = ProxyConfig {
            listen_address: "127.0.0.1:0".to_string(),
            write_timeout_secs: 2,
            sharding: ShardingConfig {
                enabled: true,
                shards: vec![
                    ShardGroupConfig {
                        id: "s0".into(),
                        primary: addr0.clone(),
                        slot_ranges: vec![(0, 8191)],
                        ..Default::default()
                    },
                    ShardGroupConfig {
                        id: "s1".into(),
                        primary: addr1.clone(),
                        slot_ranges: vec![(8192, 16383)],
                        ..Default::default()
                    },
                ],
                ..Default::default()
            },
            ..Default::default()
        };
        cfg.switchover.max_hold_ms = 40;
        cfg.switchover.release_jitter_ms = 0;
        cfg.switchover.hold_reads = false;
        cfg.add_node(&addr0, "primary").unwrap();
        cfg.add_node(&addr1, "primary").unwrap();

        let server = ProxyServer::new(cfg.clone()).unwrap();
        let state = server.state.clone();
        let sharding = state.sharding.as_ref().unwrap().clone();
        let session = ClientSession::new_for_test();

        // 1. Prepare -> HD001(handover) automatically advances Preparing -> Holding!
        let prep = sharding
            .prepare_handover("s0", Some("s1"), 100, 199, Some("test"))
            .unwrap();
        assert_eq!(prep.phase, crate::sharding::HandoverPhase::Preparing);
        sharding.observe_hd001_signal(
            &state.switchover.gate,
            "s0",
            Some(150),
            Hd001Reason::Handover,
            Some(2),
            Some(1),
        );
        let held = sharding
            .handover
            .active_for_slot(150)
            .expect("slot 150 active");
        assert_eq!(held.phase, crate::sharding::HandoverPhase::Holding);
        assert!(held.generation > prep.generation);

        // 2. Reads (`is_write = false`) pass immediately when hold_reads = false!
        let dl_read = tokio::time::Instant::now() + Duration::from_millis(500);
        let read_held = ProxyServer::hold_for_slot_handover(
            SlotHoldCtx {
                may_hold: state.switchover.hold_reads,
                shard_id: "s0",
                slot: Some(150),
                deadline: dl_read,
            },
            &sharding,
            &session,
            &state,
            &cfg,
        )
        .await
        .unwrap();
        assert!(!read_held);

        // 3. Writes remain held past max_hold_ms (40ms) and release ONLY on explicit Abort!
        let sh_bg = sharding.clone();
        let sess_bg = session.clone();
        let st_bg = state.clone();
        let cfg_bg = cfg.clone();
        let waiter = tokio::spawn(async move {
            let dl = tokio::time::Instant::now() + cfg_bg.write_timeout();
            ProxyServer::hold_for_slot_handover(
                SlotHoldCtx {
                    may_hold: true,
                    shard_id: "s0",
                    slot: Some(150),
                    deadline: dl,
                },
                &sh_bg,
                &sess_bg,
                &st_bg,
                &cfg_bg,
            )
            .await
        });

        // Wait well past max_hold_ms=40ms -> must still be holding!
        tokio::time::sleep(Duration::from_millis(120)).await;
        assert!(
            !waiter.is_finished(),
            "write must remain held after gate timer expires until finalized or aborted"
        );

        let ab = sharding
            .abort_handover(
                &state.switchover.gate,
                100,
                199,
                Some(held.generation),
                Some("rollback"),
            )
            .unwrap();
        assert_eq!(ab.phase, crate::sharding::HandoverPhase::Aborted);
        assert_eq!(waiter.await.unwrap(), Ok(true));
        // Ownership stays on s0 after Abort.
        assert_eq!(sharding.map.snapshot().shard_for_slot(150), Some(0));

        h0.abort();
        h1.abort();
    }
}
