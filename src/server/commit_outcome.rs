//! Opt-in commit-outcome token (`[commit_outcome]`, Row 37).
//!
//! Eliminates ambiguous SQLSTATE `08007` (`transaction_resolution_unknown`) when
//! the backend connection drops between sending a plain `COMMIT` and receiving
//! its acknowledgement inside `tr_mode = "transaction"`.
//!
//! Mechanism:
//! - Before forwarding a plain single-statement `COMMIT` for a write-bearing
//!   explicit transaction, the proxy inserts a fresh 128-bit random token into
//!   `<table> (token TEXT PRIMARY KEY, created_at BIGINT NOT NULL)` inside the
//!   same database transaction on the pinned primary connection.
//! - The token row commits or rolls back atomically with the user's
//!   transaction.
//! - If the backend socket dies while the `COMMIT` is in flight, recovery
//!   probes `SELECT 1 FROM <table> WHERE token = '<hex>'` on the replacement
//!   primary:
//!   - Row present -> the transaction definitely committed; synthesize the
//!     exact PG wire `COMMIT` acknowledgement and `ReadyForQuery('I')`.
//!   - Row absent -> the transaction definitely rolled back; replay the
//!     transaction (if replayable) with a fresh token and `COMMIT`, or return
//!     `40001` with `ReadyForQuery('I')` so the client can safely retry.
//!   - Probe error -> fail closed to standard `08007`.

use super::frames::backend_frame_len;
use super::session::BackendConn;
use super::tr::{InFlight, ReplayFailure, TrRecovery};
use super::{ProxyServer, ServerState};
use crate::config::ProxyConfig;
use crate::protocol::{MessageType, QueryMessage};
use crate::{ProxyError, Result};
use bytes::{Bytes, BytesMut};
use std::collections::HashMap;
use std::num::NonZeroU128;
use std::sync::atomic::Ordering;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use uuid::Uuid;

/// Allocate a non-zero 128-bit random commit-outcome token.
pub(super) fn next_commit_token() -> NonZeroU128 {
    loop {
        if let Some(tok) = NonZeroU128::new(Uuid::new_v4().as_u128()) {
            return tok;
        }
    }
}

/// Format a commit-outcome token as 32 lowercase hex characters.
pub(super) fn format_token_hex(token: NonZeroU128) -> String {
    format!("{:032x}", token.get())
}

/// Current Unix epoch seconds as `i64` (saturating at 0 before 1970).
pub(super) fn unix_now_secs() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

/// True when `table` is a valid unquoted SQL identifier (`name` or
/// `schema.name`, ASCII `[A-Za-z_][A-Za-z0-9_]*`, max 63 bytes per segment).
pub(crate) fn is_valid_table_ident(table: &str) -> bool {
    let mut parts = table.split('.');
    let Some(first) = parts.next() else {
        return false;
    };
    let second = parts.next();
    if parts.next().is_some() {
        return false;
    }
    let valid_part = |s: &str| {
        !s.is_empty()
            && s.len() <= 63
            && s.as_bytes()[0].is_ascii_alphabetic()
            && s.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
            || (!s.is_empty()
                && s.len() <= 63
                && s.as_bytes()[0] == b'_'
                && s.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_'))
    };
    valid_part(first) && second.is_none_or(valid_part)
}

/// Returns `true` iff `sql` is a single plain transaction-ending `COMMIT`/`END`
/// statement with no chaining (`AND CHAIN`), no two-phase (`PREPARED`), and no
/// additional statements in the string.
pub(super) fn is_plain_commit_sql(sql: &str) -> bool {
    let bytes = sql.as_bytes();
    let mut i = 0usize;
    let mut tokens: [&str; 4] = ["", "", "", ""];
    let mut ntok = 0usize;
    let mut saw_semi = false;

    while i < bytes.len() {
        match bytes[i] {
            b if b.is_ascii_whitespace() => i += 1,
            b'-' if i + 1 < bytes.len() && bytes[i + 1] == b'-' => {
                i += 2;
                while i < bytes.len() && bytes[i] != b'\n' {
                    i += 1;
                }
            }
            b'/' if i + 1 < bytes.len() && bytes[i + 1] == b'*' => {
                i += 2;
                let mut depth = 1usize;
                while i + 1 < bytes.len() && depth > 0 {
                    if bytes[i] == b'/' && bytes[i + 1] == b'*' {
                        depth += 1;
                        i += 2;
                    } else if bytes[i] == b'*' && bytes[i + 1] == b'/' {
                        depth -= 1;
                        i += 2;
                    } else {
                        i += 1;
                    }
                }
                if depth > 0 {
                    return false;
                }
            }
            b';' => {
                if saw_semi || ntok == 0 {
                    return false;
                }
                saw_semi = true;
                i += 1;
            }
            b if b.is_ascii_alphabetic() || b == b'_' => {
                if saw_semi || ntok >= 3 {
                    return false;
                }
                let start = i;
                i += 1;
                while i < bytes.len() && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
                    i += 1;
                }
                tokens[ntok] = &sql[start..i];
                ntok += 1;
            }
            _ => return false,
        }
    }

    match ntok {
        1 => tokens[0].eq_ignore_ascii_case("COMMIT") || tokens[0].eq_ignore_ascii_case("END"),
        2 => {
            (tokens[0].eq_ignore_ascii_case("COMMIT") || tokens[0].eq_ignore_ascii_case("END"))
                && (tokens[1].eq_ignore_ascii_case("TRANSACTION")
                    || tokens[1].eq_ignore_ascii_case("WORK"))
        }
        _ => false,
    }
}

/// Extract the NUL-terminated string starting at `payload[0]`.
fn cstr_at(payload: &[u8]) -> Option<(&str, usize)> {
    let nul = payload.iter().position(|&b| b == 0)?;
    let s = std::str::from_utf8(&payload[..nul]).ok()?;
    Some((s, nul + 1))
}

/// Returns `true` iff an extended-protocol batch terminates with `Sync`,
/// contains exactly one `Execute`, has no `Flush` or `COPY` frames, and
/// executes a single plain `COMMIT`/`END` statement.
pub(super) fn is_plain_commit_extended_batch(
    batch: &[u8],
    registry: &HashMap<String, Bytes>,
    prior_unnamed: Option<&(Bytes, Bytes)>,
) -> bool {
    let mut off = 0usize;
    let mut parses: HashMap<&str, &str> = HashMap::new();
    let mut portals: HashMap<&str, Option<&str>> = HashMap::new();
    let mut exec_count = 0usize;
    let mut exec_sql: Option<&str> = None;
    let mut saw_sync = false;

    let prior_unnamed_sql = prior_unnamed.and_then(|(p, _)| ProxyServer::parse_msg_sql(p));

    while off < batch.len() {
        if batch.len() - off < 5 || saw_sync {
            return false;
        }
        let mtype = batch[off];
        let mlen = u32::from_be_bytes([
            batch[off + 1],
            batch[off + 2],
            batch[off + 3],
            batch[off + 4],
        ]) as usize;
        if mlen < 4 || batch.len() - off < 1 + mlen {
            return false;
        }
        let payload = &batch[off + 5..off + 1 + mlen];
        off += 1 + mlen;

        match mtype {
            b'P' => {
                let Some((name, next)) = cstr_at(payload) else {
                    return false;
                };
                let Some((sql, _)) = cstr_at(&payload[next..]) else {
                    return false;
                };
                parses.insert(name, sql);
            }
            b'B' => {
                let Some((portal, n1)) = cstr_at(payload) else {
                    return false;
                };
                let Some((stmt, _)) = cstr_at(&payload[n1..]) else {
                    return false;
                };
                let sql = if let Some(s) = parses.get(stmt) {
                    Some(*s)
                } else if stmt.is_empty() {
                    prior_unnamed_sql
                } else {
                    registry
                        .get(stmt)
                        .and_then(|b| ProxyServer::parse_msg_sql(b))
                };
                portals.insert(portal, sql);
            }
            b'D' | b'C' => {}
            b'E' => {
                let Some((portal, _)) = cstr_at(payload) else {
                    return false;
                };
                exec_count += 1;
                if exec_count > 1 {
                    return false;
                }
                exec_sql = portals.get(portal).copied().flatten();
            }
            b'S' => {
                saw_sync = true;
            }
            _ => return false,
        }
    }

    saw_sync && exec_count == 1 && exec_sql.is_some_and(is_plain_commit_sql)
}

/// Returns `true` if `batch` binds the unnamed statement without parsing it
/// inside the batch itself.
pub(super) fn extended_batch_binds_prior_unnamed(batch: &[u8]) -> bool {
    let mut off = 0usize;
    let mut parsed_unnamed = false;
    while off + 5 <= batch.len() {
        let mtype = batch[off];
        let mlen = u32::from_be_bytes([
            batch[off + 1],
            batch[off + 2],
            batch[off + 3],
            batch[off + 4],
        ]) as usize;
        if mlen < 4 || batch.len() - off < 1 + mlen {
            return false;
        }
        let payload = &batch[off + 5..off + 1 + mlen];
        off += 1 + mlen;
        match mtype {
            b'P' => {
                if let Some((name, _)) = cstr_at(payload) {
                    if name.is_empty() {
                        parsed_unnamed = true;
                    }
                }
            }
            b'B' => {
                if let Some((_, n1)) = cstr_at(payload) {
                    if let Some((stmt, _)) = cstr_at(&payload[n1..]) {
                        if stmt.is_empty() && !parsed_unnamed {
                            return true;
                        }
                    }
                }
            }
            _ => {}
        }
    }
    false
}

/// Synthesize the exact PostgreSQL wire response for a confirmed-committed
/// plain `COMMIT` (`Simple` or `Extended`).
pub(super) fn synthesize_commit_response(inflight: &InFlight<'_>) -> Vec<u8> {
    let mut out = Vec::with_capacity(64);
    match inflight {
        InFlight::Simple(_) => {
            out.extend_from_slice(&ProxyServer::create_command_complete("COMMIT"));
            out.extend_from_slice(&ProxyServer::create_ready_for_query(b'I'));
        }
        InFlight::Extended { ext, .. } => {
            if ext.unnamed.is_some() {
                out.push(b'1');
                out.extend_from_slice(&4u32.to_be_bytes());
            }
            let batch = ext.batch;
            let mut off = 0usize;
            while off + 5 <= batch.len() {
                let mtype = batch[off];
                let mlen = u32::from_be_bytes([
                    batch[off + 1],
                    batch[off + 2],
                    batch[off + 3],
                    batch[off + 4],
                ]) as usize;
                if mlen < 4 || batch.len() - off < 1 + mlen {
                    break;
                }
                let payload = &batch[off + 5..off + 1 + mlen];
                off += 1 + mlen;
                match mtype {
                    b'P' => {
                        out.push(b'1');
                        out.extend_from_slice(&4u32.to_be_bytes());
                    }
                    b'B' => {
                        out.push(b'2');
                        out.extend_from_slice(&4u32.to_be_bytes());
                    }
                    b'D' => {
                        if payload.first() == Some(&b'S') {
                            out.push(b't');
                            out.extend_from_slice(&6u32.to_be_bytes());
                            out.extend_from_slice(&0u16.to_be_bytes());
                        }
                        out.push(b'n');
                        out.extend_from_slice(&4u32.to_be_bytes());
                    }
                    b'E' => {
                        out.extend_from_slice(&ProxyServer::create_command_complete("COMMIT"));
                    }
                    b'C' => {
                        out.push(b'3');
                        out.extend_from_slice(&4u32.to_be_bytes());
                    }
                    b'S' => {
                        out.extend_from_slice(&ProxyServer::create_ready_for_query(b'I'));
                    }
                    _ => {}
                }
            }
        }
    }
    out
}

/// Outcome of stamping a commit-outcome token row before sending `COMMIT`.
pub(super) enum StampOutcome {
    /// Token row inserted inside the active transaction; `COMMIT` has not been sent yet.
    Stamped,
    /// Socket/transport failed before `COMMIT` was sent (`NotDelivered` fault).
    NodeFault(ProxyError),
    /// Backend returned a SQL `ErrorResponse` (transaction is now aborted `'E'`).
    SqlError(String),
}

/// Build the `CREATE TABLE IF NOT EXISTS` DDL for the commit-outcome table.
pub(super) fn create_table_sql(table: &str) -> String {
    format!(
        "CREATE TABLE IF NOT EXISTS {table} (token TEXT PRIMARY KEY, created_at BIGINT NOT NULL)"
    )
}

/// Insert a commit-outcome token row inside the current transaction on `stream`.
pub(super) async fn stamp_commit_outcome<S: AsyncReadExt + AsyncWriteExt + Unpin>(
    stream: &mut S,
    table: &str,
    token: NonZeroU128,
    write_timeout: Duration,
    read_timeout: Duration,
    max_frame_bytes: usize,
) -> StampOutcome {
    let sql = format!(
        "INSERT INTO {table} (token, created_at) VALUES ('{}', {})",
        format_token_hex(token),
        unix_now_secs()
    );
    match ProxyServer::tr_run_discard(
        stream,
        &sql,
        write_timeout,
        read_timeout,
        max_frame_bytes,
        None,
    )
    .await
    {
        Ok(_) => StampOutcome::Stamped,
        Err(e) => {
            if matches!(
                e,
                ProxyError::Classified {
                    class: crate::FailureClass::ReplayStatementRefused,
                    ..
                }
            ) {
                StampOutcome::SqlError(e.to_string())
            } else {
                StampOutcome::NodeFault(e)
            }
        }
    }
}

/// Probe whether `token` committed on the primary connection `stream`.
///
/// Returns:
/// - `Ok(true)` if at least one `DataRow` was returned before `ReadyForQuery`.
/// - `Ok(false)` if no `DataRow` and no `ErrorResponse` arrived before `ReadyForQuery`.
/// - `Err(_)` on any `ErrorResponse`, COPY request, timeout, or socket error.
pub(super) async fn probe_commit_outcome<S: AsyncReadExt + AsyncWriteExt + Unpin>(
    stream: &mut S,
    table: &str,
    token: NonZeroU128,
    write_timeout: Duration,
    read_timeout: Duration,
    max_frame_bytes: usize,
) -> Result<bool> {
    let sql = format!(
        "SELECT 1 FROM {table} WHERE token = '{}'",
        format_token_hex(token)
    );
    let msg = QueryMessage { query: sql }.encode().encode();
    tokio::time::timeout(write_timeout, stream.write_all(&msg))
        .await
        .map_err(|_| ProxyError::timeout_wait("commit-outcome probe write timeout"))?
        .map_err(|e| ProxyError::Network(format!("commit-outcome probe write error: {e}")))?;

    let mut buf = BytesMut::with_capacity(1024);
    let mut found = false;
    let mut had_error = false;
    loop {
        let mut consumed = 0usize;
        let mut ready = false;
        loop {
            let rem = &buf[consumed..];
            let Some(len) = backend_frame_len(rem, max_frame_bytes)? else {
                break;
            };
            if rem.len() < len + 1 {
                break;
            }
            let mtype = rem[0];
            consumed += len + 1;
            match mtype {
                b'D' => found = true,
                b'E' => had_error = true,
                b'G' | b'W' => {
                    return Err(ProxyError::Protocol(
                        "unexpected COPY request during commit-outcome probe".to_string(),
                    ));
                }
                b'Z' => {
                    ready = true;
                    break;
                }
                _ => {}
            }
        }
        let _ = buf.split_to(consumed);
        if ready {
            if had_error {
                return Err(ProxyError::Protocol(
                    "commit-outcome probe returned ErrorResponse".to_string(),
                ));
            }
            return Ok(found);
        }
        buf.reserve(1024);
        let n = tokio::time::timeout(read_timeout, stream.read_buf(&mut buf))
            .await
            .map_err(|_| ProxyError::timeout_wait("commit-outcome probe read timeout"))?
            .map_err(|e| ProxyError::Network(format!("commit-outcome probe read error: {e}")))?;
        if n == 0 {
            return Err(ProxyError::Connection(
                "backend closed during commit-outcome probe".to_string(),
            ));
        }
    }
}

/// Apply a `DELETE FROM <table> WHERE created_at < cutoff` prune pass over a
/// single fresh backend connection.
pub(super) async fn prune_expired_tokens_once(
    state: &ServerState,
    config: &ProxyConfig,
) -> Result<()> {
    let user = config.health.user.as_deref().unwrap_or("").trim();
    if user.is_empty() {
        return Ok(());
    }
    let db = config
        .health
        .database
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("postgres");
    let health = state.health.load();
    let Some(node) = config
        .nodes
        .iter()
        .find(|n| {
            n.enabled
                && n.role == crate::config::NodeRole::Primary
                && health.get(n.address()).is_some_and(|h| h.healthy)
        })
        .map(|n| n.address().to_string())
    else {
        return Ok(());
    };
    let (host, port_str) = node
        .rsplit_once(':')
        .ok_or_else(|| ProxyError::Config(format!("invalid node address '{node}'")))?;
    let port: u16 = port_str
        .parse()
        .map_err(|_| ProxyError::Config(format!("invalid node port in '{node}'")))?;
    let mut bcfg = super::build_replay_backend_template(config);
    bcfg.host = host.trim_matches(['[', ']']).to_string();
    bcfg.port = port;
    bcfg.user = user.to_string();
    bcfg.password = config.health.password.clone();
    bcfg.database = Some(db.to_string());
    bcfg.application_name = Some("heliosdb-proxy-commit-outcome-pruner".to_string());
    let mut bc = crate::backend::BackendClient::connect(&bcfg)
        .await
        .map_err(|e| ProxyError::Connection(format!("commit-outcome prune connect: {e}")))?;
    let cutoff = unix_now_secs().saturating_sub(config.commit_outcome.retention_secs as i64);
    let sql = format!(
        "DELETE FROM {} WHERE created_at < {cutoff}",
        config.commit_outcome.table
    );
    let _ = ProxyServer::tr_run_discard(
        bc.stream_mut(),
        &sql,
        state.limits.backend_write_timeout,
        state.limits.backend_read_timeout,
        state.limits.max_backend_frame_bytes,
        None,
    )
    .await?;
    Ok(())
}

impl ProxyServer {
    /// Ensure the commit-outcome table exists once per `(node, db)` while idle
    /// on a primary connection. SQL errors (e.g. `42501` when a DBA pre-created
    /// the table) mark the key ready so normal traffic is not blocked.
    pub(super) async fn ensure_commit_outcome_table(
        bc: &mut BackendConn,
        state: &ServerState,
        config: &ProxyConfig,
        node: &str,
        db: &str,
    ) -> Result<()> {
        let key = format!("{node}\0{db}");
        if state.commit_outcome_ready.contains(&key) {
            return Ok(());
        }
        let ddl = create_table_sql(&config.commit_outcome.table);
        bc.unnamed_destroyed();
        match Self::tr_run_discard(
            &mut bc.stream,
            &ddl,
            state.limits.backend_write_timeout,
            state.limits.backend_read_timeout,
            state.limits.max_backend_frame_bytes,
            None,
        )
        .await
        {
            Ok(_) => {
                state.commit_outcome_ready.insert(key);
                Ok(())
            }
            Err(ProxyError::Classified {
                class: crate::FailureClass::ReplayStatementRefused,
                message,
            }) => {
                tracing::warn!(
                    target: "helios::tr",
                    node,
                    db,
                    table = %config.commit_outcome.table,
                    error = %message,
                    "commit-outcome auto_create_table returned SQL error; continuing assuming table is pre-created"
                );
                state.commit_outcome_ready.insert(key);
                Ok(())
            }
            Err(e) => Err(e),
        }
    }

    /// Resolve an in-flight plain `COMMIT` fault using the stamped
    /// commit-outcome token.
    #[allow(clippy::too_many_arguments)]
    pub(super) async fn tr_resolve_commit_outcome(
        rec: TrRecovery<'_>,
        fault: super::tr::BackendFault,
        inflight: InFlight<'_>,
        token: NonZeroU128,
        tx_replayable: bool,
        wait_ready: bool,
        deadline: tokio::time::Instant,
        fault_seen: std::time::Instant,
    ) -> Result<Option<(Option<String>, u64)>> {
        let TrRecovery {
            client,
            conns,
            current_node,
            tr,
            registry,
            session,
            state,
            config,
            ..
        } = rec;

        let node =
            match Self::tr_acquire_replacement(conns, tr, session, state, config, deadline, false)
                .await
            {
                Ok(n) => n,
                Err(e) => {
                    state.latency.failover_duration.record(fault_seen.elapsed());
                    return Self::tr_fail_no_replacement(
                        client, &fault, &e, true, wait_ready, session,
                    )
                    .await;
                }
            };
        state
            .latency
            .failover_reconnect
            .record(fault_seen.elapsed());

        let (wt, rt, mf) = (
            state.limits.backend_write_timeout,
            state.limits.backend_read_timeout,
            state.limits.max_backend_frame_bytes,
        );
        let probe = {
            let Some(bc) = conns.get_mut(&node) else {
                state.latency.failover_duration.record(fault_seen.elapsed());
                state
                    .metrics
                    .tr
                    .unknown_outcome_errors
                    .fetch_add(1, Ordering::Relaxed);
                let sent = Self::tr_send_error(
                    client,
                    "08007",
                    "commit-outcome probe unavailable after failover; verify the database outcome before retrying",
                    true,
                    wait_ready,
                )
                .await?;
                Self::tr_enter_aborted(tr, true, session).await;
                *current_node = None;
                return Ok(Some((None, sent)));
            };
            bc.unnamed_destroyed();
            probe_commit_outcome(
                &mut bc.stream,
                &config.commit_outcome.table,
                token,
                wt,
                rt,
                mf,
            )
            .await
        };

        let committed = match probe {
            Ok(v) => v,
            Err(e) => {
                state.latency.failover_duration.record(fault_seen.elapsed());
                tracing::warn!(
                    target: "helios::tr",
                    node = %node,
                    error = %e,
                    "commit-outcome probe failed; failing closed to 08007"
                );
                if !matches!(
                    e,
                    ProxyError::Protocol(_)
                        | ProxyError::Classified {
                            class: crate::FailureClass::ReplayStatementRefused,
                            ..
                        }
                ) {
                    Self::abandon_conn(conns, &node, session, state).await;
                }
                state
                    .metrics
                    .tr
                    .unknown_outcome_errors
                    .fetch_add(1, Ordering::Relaxed);
                let msg = format!(
                    "backend {} failed during COMMIT ({}); commit-outcome probe failed ({}) — verify the database outcome before retrying",
                    fault.node, fault.error, e
                );
                let sent = Self::tr_send_error(client, "08007", &msg, true, wait_ready).await?;
                Self::tr_enter_aborted(tr, true, session).await;
                let cur = conns.contains_key(&node).then(|| node.clone());
                *current_node = cur.clone();
                return Ok(Some((cur, sent)));
            }
        };

        if committed {
            state.latency.failover_duration.record(fault_seen.elapsed());
            state
                .metrics
                .tr
                .commit_outcome_resolved_committed
                .fetch_add(1, Ordering::Relaxed);
            // Transaction committed durably on the old primary: settle session
            // bookkeeping exactly as a normal COMMIT would. Capture pending GUCs
            // first so any SET/RESET committed inside the tx is also applied on
            // the replacement connection (which only restored pre-tx `tr.gucs`).
            let had_pending_gucs = !tr.pending_tx_gucs.is_empty();
            let had_role = tr.gucs.iter().any(|g| Self::tr_is_role_set(g));
            Self::tr_settle_tx(tr, Some(true), session, state);
            if had_pending_gucs {
                let apply_res = if let Some(bc) = conns.get_mut(&node) {
                    bc.unnamed_destroyed();
                    let reset_role = had_role || tr.gucs.iter().any(|g| Self::tr_is_role_set(g));
                    match Self::tr_reset_mirrored(&mut bc.stream, reset_role, wt, rt, mf).await {
                        Ok(()) => {
                            Self::tr_restore_session_state(&mut bc.stream, &tr.gucs, wt, rt, mf)
                                .await
                                .map(|_| ())
                        }
                        Err(e) => Err(e),
                    }
                } else {
                    Err(ProxyError::Connection(
                        "replacement backend unavailable for committed GUC restore".to_string(),
                    ))
                };
                if let Err(e) = apply_res {
                    tracing::warn!(
                        target: "helios::tr",
                        node = %node,
                        error = %e,
                        "failed to apply committed tx GUCs after commit-outcome resolution"
                    );
                    Self::tr_gucs_unknown(tr, session, state);
                } else {
                    #[cfg(feature = "pool-modes")]
                    if let Some(bc) = conns.get_mut(&node) {
                        bc.applied_guc_digest =
                            super::session::SessionGucSnapshot::digest_of(&tr.gucs);
                        bc.applied_guc_role = tr.gucs.iter().any(|g| Self::tr_is_role_set(g));
                    }
                }
            }
            Self::tr_clear_tx(session).await;
            tr.tx_portals.clear();
            tr.tx_aborted = false;
            tr.skip_settings = true;
            for (_, _, p) in &mut tr.temp_tables {
                *p = false;
            }
            for (_, p) in &mut tr.held_cursors {
                *p = false;
            }
            Self::note_ready_for_query(session, b'I', false);
            Self::journal_discard(session, b'I');

            let resp = synthesize_commit_response(&inflight);
            client
                .write_all(&resp)
                .await
                .map_err(|e| ProxyError::client_error(format!("Client write error: {e}")))?;
            let _ = client.flush().await;
            *current_node = Some(node.clone());
            tr.fault_resent = false;
            return Ok(Some((Some(node), resp.len() as u64)));
        }

        // Token absent -> transaction definitely rolled back on the old primary.
        state
            .metrics
            .tr
            .commit_outcome_resolved_aborted
            .fetch_add(1, Ordering::Relaxed);

        let can_replay = tx_replayable && Self::tr_restore_preflight(tr, true).is_ok();
        if !can_replay {
            state.latency.failover_duration.record(fault_seen.elapsed());
            let sent = Self::tr_send_error(
                client,
                "40001",
                "backend failed during COMMIT; commit-outcome token confirmed transaction rolled back (not replayable — safe to retry)",
                false,
                wait_ready,
            )
            .await?;
            Self::tr_settle_tx(tr, Some(false), session, state);
            Self::tr_clear_tx(session).await;
            tr.tx_portals.clear();
            tr.temp_tables.retain(|(_, _, p)| !*p);
            tr.held_cursors.retain(|(_, p)| !*p);
            tr.bound.transaction_lost();
            tr.tx_aborted = false;
            tr.skip_settings = true;
            Self::note_ready_for_query(session, b'I', true);
            Self::journal_discard(session, b'I');
            *current_node = Some(node.clone());
            tr.fault_resent = false;
            return Ok(Some((Some(node), sent)));
        }

        // Replay the confirmed-rolled-back transaction on the replacement primary.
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
                    Self::tr_replay_transaction(conns, &node, &entries, registry, state),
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

        if !matches!(replayed, Err(ReplayFailure::CapTimeout(_)))
            && session.tenant_budget().is_some_and(|b| b.has_query_cap())
            && Self::tr_replay_takes_session_lock(&entries, registry)
        {
            if let Some(bc) = conns.get_mut(&node) {
                bc.session_locks = true;
            }
        }

        if let Err(failure) = replayed {
            state
                .metrics
                .tr
                .replay_failures
                .fetch_add(1, Ordering::Relaxed);
            let detail = match failure {
                ReplayFailure::CapTimeout(t) => t.to_string(),
                ReplayFailure::Statement(d) => {
                    if let Some(bc) = conns.get_mut(&node) {
                        bc.unnamed_destroyed();
                        let _ = Self::tr_run_discard(&mut bc.stream, "ROLLBACK", wt, rt, mf, None)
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
                    format!("replacement backend {node} failed: {e}")
                }
            };
            let msg = format!(
                "backend failed during COMMIT; commit-outcome token confirmed rollback, and replay failed ({detail}) — safe to retry"
            );
            let sent = Self::tr_send_error(client, "40001", &msg, false, wait_ready).await?;
            Self::tr_settle_tx(tr, Some(false), session, state);
            Self::tr_clear_tx(session).await;
            tr.tx_portals.clear();
            tr.temp_tables.retain(|(_, _, p)| !*p);
            tr.held_cursors.retain(|(_, p)| !*p);
            tr.bound.transaction_lost();
            tr.tx_aborted = false;
            tr.skip_settings = true;
            Self::note_ready_for_query(session, b'I', true);
            Self::journal_discard(session, b'I');
            let cur = conns.contains_key(&node).then(|| node.clone());
            *current_node = cur.clone();
            tr.fault_resent = false;
            return Ok(Some((cur, sent)));
        }

        state
            .metrics
            .tr
            .transactions_replayed
            .fetch_add(1, Ordering::Relaxed);
        state
            .metrics
            .tr
            .commit_outcome_replayed
            .fetch_add(1, Ordering::Relaxed);

        // Re-stamp a fresh token on the replacement transaction before re-executing COMMIT.
        let fresh = next_commit_token();
        if let Some(bc) = conns.get_mut(&node) {
            bc.unnamed_destroyed();
            match stamp_commit_outcome(
                &mut bc.stream,
                &config.commit_outcome.table,
                fresh,
                wt,
                rt,
                mf,
            )
            .await
            {
                StampOutcome::Stamped => {
                    state
                        .metrics
                        .tr
                        .commit_outcome_stamped
                        .fetch_add(1, Ordering::Relaxed);
                    tr.inflight_commit_token = Some(fresh);
                }
                StampOutcome::NodeFault(e) => {
                    Self::record_backend_failure_class(
                        state,
                        &node,
                        Self::classify_proxy_error(&e),
                        &e.to_string(),
                    );
                    Self::abandon_conn(conns, &node, session, state).await;
                    let msg = format!(
                        "backend failed during COMMIT; rollback confirmed, replacement failed before re-COMMIT ({e}) — safe to retry"
                    );
                    let sent =
                        Self::tr_send_error(client, "40001", &msg, false, wait_ready).await?;
                    Self::tr_settle_tx(tr, Some(false), session, state);
                    Self::tr_clear_tx(session).await;
                    tr.tx_portals.clear();
                    tr.temp_tables.retain(|(_, _, p)| !*p);
                    tr.held_cursors.retain(|(_, p)| !*p);
                    tr.bound.transaction_lost();
                    tr.tx_aborted = false;
                    tr.skip_settings = true;
                    Self::note_ready_for_query(session, b'I', true);
                    Self::journal_discard(session, b'I');
                    *current_node = None;
                    tr.fault_resent = false;
                    return Ok(Some((None, sent)));
                }
                StampOutcome::SqlError(e) => {
                    tracing::warn!(
                        target: "helios::tr",
                        node = %node,
                        error = %e,
                        "commit-outcome re-stamp returned SQL error after replay"
                    );
                }
            }
        }

        state
            .metrics
            .tr
            .statements_reexecuted
            .fetch_add(1, Ordering::Relaxed);
        *current_node = Some(node.clone());
        session.cycle_completions.store(0, Ordering::Relaxed);
        session.cycle_errored.store(false, Ordering::Relaxed);
        super::tr_policy::Observation::take_early(session);

        let mut second: Option<super::tr::BackendFault> = None;
        let fwd = super::backend_conn::ForwardCtx {
            client,
            conns,
            current_node: Some(node.as_str()),
            reads: &super::backend_conn::ReadRouting::OFF,
            session,
            state,
            config,
            fault: &mut second,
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
                    Self::tr_hold_bytes(session, state, || super::tr::StmtKind::Commit),
                    &super::RouteOverride::None,
                )
                .await
            }
        };
        tr.inflight_commit_token = None;

        match r {
            Ok(v) => {
                tr.fault_resent = v.0.is_some();
                Ok(Some(v))
            }
            Err(e) => {
                let Some(f2) = second else {
                    return Err(e);
                };
                state
                    .metrics
                    .bytes_sent
                    .fetch_add(f2.progress.bytes, Ordering::Relaxed);
                if Self::tr_response_action(
                    super::tr::TrAction::ErrorAndContinue("08006"),
                    f2.progress,
                    false,
                ) == super::tr::TrAction::CloseIncompleteResponse
                {
                    Self::tr_clear_tx(session).await;
                    return Ok(None);
                }
                let code = if f2.phase == super::tr::FaultPhase::OutcomeUnknown {
                    state
                        .metrics
                        .tr
                        .unknown_outcome_errors
                        .fetch_add(1, Ordering::Relaxed);
                    "08007"
                } else {
                    "08006"
                };
                let msg = format!(
                    "backend {} failed during failover re-execution ({}); verify the database outcome before retrying",
                    f2.node, f2.error
                );
                let sent = Self::tr_send_error(client, code, &msg, true, wait_ready).await?;
                Self::tr_enter_aborted(tr, true, session).await;
                *current_node = None;
                Ok(Some((None, sent)))
            }
        }
    }

    /// Spawn the background task that prunes expired commit-outcome rows.
    pub(super) fn spawn_commit_outcome_pruner(&self) -> Option<tokio::task::JoinHandle<()>> {
        let cfg = self.config.commit_outcome.clone();
        if !cfg.enabled || cfg.prune_interval_secs == 0 {
            return None;
        }
        let state = self.state.clone();
        let mut shutdown_rx = self.shutdown_tx.subscribe();
        let every = Duration::from_secs(cfg.prune_interval_secs);
        Some(tokio::spawn(async move {
            let mut interval = tokio::time::interval(every);
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            interval.tick().await;
            loop {
                tokio::select! {
                    _ = interval.tick() => {
                        let live = state.live_config.load_full();
                        if !live.commit_outcome.enabled || live.commit_outcome.prune_interval_secs == 0 {
                            continue;
                        }
                        if let Err(e) = prune_expired_tokens_once(&state, &live).await {
                            tracing::debug!(
                                target: "helios::tr",
                                error = %e,
                                "commit-outcome pruner pass failed"
                            );
                        }
                    }
                    _ = shutdown_rx.recv() => break,
                }
            }
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::BufMut;

    #[test]
    fn validates_table_identifiers_strictly() {
        assert!(is_valid_table_ident("helios_commit_outcomes"));
        assert!(is_valid_table_ident("public.helios_commit_outcomes"));
        assert!(is_valid_table_ident("_priv._tok_1"));
        assert!(!is_valid_table_ident(""));
        assert!(!is_valid_table_ident("1bad"));
        assert!(!is_valid_table_ident("a.b.c"));
        assert!(!is_valid_table_ident("public.t; DROP TABLE x"));
        assert!(!is_valid_table_ident("public.\"t\""));
        assert!(!is_valid_table_ident("a-b"));
        assert!(!is_valid_table_ident(&"a".repeat(64)));
    }

    #[test]
    fn detects_plain_commit_sql_only() {
        assert!(is_plain_commit_sql("COMMIT"));
        assert!(is_plain_commit_sql("  commit ; "));
        assert!(is_plain_commit_sql(
            "/* lead */ COMMIT TRANSACTION -- tail\n;"
        ));
        assert!(is_plain_commit_sql("COMMIT WORK"));
        assert!(is_plain_commit_sql("END"));
        assert!(is_plain_commit_sql("END TRANSACTION;"));
        assert!(is_plain_commit_sql("END WORK"));

        assert!(!is_plain_commit_sql("COMMIT AND CHAIN"));
        assert!(!is_plain_commit_sql("COMMIT AND NO CHAIN"));
        assert!(!is_plain_commit_sql("COMMIT PREPARED 'gid'"));
        assert!(!is_plain_commit_sql("PREPARE TRANSACTION 'gid'"));
        assert!(!is_plain_commit_sql("INSERT INTO t VALUES (1); COMMIT"));
        assert!(!is_plain_commit_sql("COMMIT; SELECT 1"));
        assert!(!is_plain_commit_sql("ROLLBACK"));
        assert!(!is_plain_commit_sql("SELECT 'COMMIT'"));
        assert!(!is_plain_commit_sql(""));
    }

    #[test]
    fn detects_and_synthesizes_extended_commit_batch() {
        let mut batch = BytesMut::new();
        // Parse("", "COMMIT", 0 params)
        let mut p = Vec::new();
        p.push(0);
        p.extend_from_slice(b"COMMIT\0");
        p.extend_from_slice(&0u16.to_be_bytes());
        batch.put_u8(b'P');
        batch.put_u32((4 + p.len()) as u32);
        batch.extend_from_slice(&p);
        // Describe('S', "")
        batch.put_u8(b'D');
        batch.put_u32(6);
        batch.put_u8(b'S');
        batch.put_u8(0);
        // Bind("", "", 0, 0, 0)
        batch.put_u8(b'B');
        batch.put_u32(12);
        batch.extend_from_slice(&[0, 0, 0, 0, 0, 0, 0, 0]);
        // Execute("", 0)
        batch.put_u8(b'E');
        batch.put_u32(9);
        batch.put_u8(0);
        batch.put_u32(0);
        // Sync
        batch.put_u8(b'S');
        batch.put_u32(4);

        let reg = HashMap::new();
        let batch = batch.freeze();
        assert!(is_plain_commit_extended_batch(&batch, &reg, None));
        assert!(!extended_batch_binds_prior_unnamed(&batch));

        let resp = synthesize_commit_response(&InFlight::Extended {
            ext: super::super::tr::ExtBatch {
                batch: &batch,
                route_sql: None,
                wait_ready: true,
                defines: &[],
                unnamed: None,
                reparked: None,
                stmt_facts: None,
                unnamed_facts: None,
                prior_unnamed: None,
            },
            reprepare: &[],
        });
        // Expect: ParseComplete('1'), ParameterDescription('t'), NoData('n'),
        // BindComplete('2'), CommandComplete('C'), ReadyForQuery('Z').
        let mut types = Vec::new();
        let mut off = 0usize;
        while off + 5 <= resp.len() {
            let t = resp[off];
            let l = u32::from_be_bytes([resp[off + 1], resp[off + 2], resp[off + 3], resp[off + 4]])
                as usize;
            types.push(t);
            off += 1 + l;
        }
        assert_eq!(off, resp.len());
        assert_eq!(types, vec![b'1', b't', b'n', b'2', b'C', b'Z']);
    }

    #[tokio::test]
    async fn ten_thousand_cuts_between_commit_and_ack_zero_08007_exact_once() {
        use std::collections::HashSet;
        use std::sync::{Arc, Mutex};
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::{TcpListener, TcpStream};

        #[derive(Clone, Copy)]
        enum Mode {
            AfterCommit,
            BeforeCommit,
        }

        #[derive(Default)]
        struct Store {
            rows: Vec<String>,
            tokens: HashSet<String>,
            next_cut: Option<Mode>,
        }

        fn frame(tag: u8, body: &[u8]) -> Vec<u8> {
            let mut out = Vec::with_capacity(5 + body.len());
            out.push(tag);
            out.extend_from_slice(&((body.len() + 4) as u32).to_be_bytes());
            out.extend_from_slice(body);
            out
        }
        fn cmd(tag: &str) -> Vec<u8> {
            let mut b = tag.as_bytes().to_vec();
            b.push(0);
            frame(b'C', &b)
        }
        fn rfq(s: u8) -> Vec<u8> {
            frame(b'Z', &[s])
        }
        fn q_msg(sql: &str) -> Vec<u8> {
            let mut b = sql.as_bytes().to_vec();
            b.push(0);
            frame(b'Q', &b)
        }
        fn ext_commit_msg() -> Vec<u8> {
            let mut out = Vec::new();
            let mut p = Vec::new();
            p.push(0);
            p.extend_from_slice(b"COMMIT\0");
            p.extend_from_slice(&0u16.to_be_bytes());
            out.extend_from_slice(&frame(b'P', &p));
            out.extend_from_slice(&frame(b'B', &[0, 0, 0, 0, 0, 0, 0, 0]));
            out.extend_from_slice(&frame(b'E', &[0, 0, 0, 0, 0]));
            out.extend_from_slice(&frame(b'S', &[]));
            out
        }
        fn quote_val(sql: &str) -> String {
            let s = sql.find('\'').map(|i| i + 1).unwrap_or(0);
            let r = &sql[s..];
            let e = r.find('\'').unwrap_or(r.len());
            r[..e].to_string()
        }
        fn restore_primary_health(srv: &ProxyServer, addr: &str) {
            let _w = srv.state.health_write.lock();
            let mut next = (*srv.state.health.load_full()).clone();
            if let Some(nh) = next.get_mut(addr) {
                nh.healthy = true;
                nh.failure_count = 0;
            }
            srv.state.health.store(Arc::new(next));
            ProxyServer::publish_routing(&srv.state);
        }

        let store = Arc::new(Mutex::new(Store::default()));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let pg_addr = listener.local_addr().unwrap();
        let (stop_tx, mut stop_rx) = tokio::sync::oneshot::channel::<()>();
        {
            let store = Arc::clone(&store);
            tokio::spawn(async move {
                loop {
                    tokio::select! {
                        _ = &mut stop_rx => break,
                        acc = listener.accept() => {
                            let Ok((mut sock, _)) = acc else { break };
                            let _ = sock.set_nodelay(true);
                            let store = Arc::clone(&store);
                            tokio::spawn(async move {
                                loop {
                                    let mut lb = [0u8; 4];
                                    if sock.read_exact(&mut lb).await.is_err() {
                                        return;
                                    }
                                    let len = u32::from_be_bytes(lb) as usize;
                                    let mut body = vec![0u8; len.saturating_sub(4)];
                                    if sock.read_exact(&mut body).await.is_err() {
                                        return;
                                    }
                                    if len == 8 && body == 80_877_103u32.to_be_bytes() {
                                        let _ = sock.write_all(b"N").await;
                                        continue;
                                    }
                                    break;
                                }
                                let mut hi = frame(b'R', &0u32.to_be_bytes());
                                hi.extend_from_slice(&rfq(b'I'));
                                if sock.write_all(&hi).await.is_err() {
                                    return;
                                }

                                let mut in_tx = false;
                                let mut p_rows: Vec<String> = Vec::new();
                                let mut p_toks: Vec<String> = Vec::new();
                                let mut stmts: HashMap<String, String> = HashMap::new();
                                let mut portals: HashMap<String, String> = HashMap::new();
                                let exec_sql = |sql: &str,
                                                    in_tx: &mut bool,
                                                    p_rows: &mut Vec<String>,
                                                    p_toks: &mut Vec<String>|
                                 -> Option<Vec<u8>> {
                                    let s = sql.trim().trim_end_matches(';').trim();
                                    let u = s.to_ascii_uppercase();
                                    if u.starts_with("CREATE TABLE") {
                                        return Some(cmd("CREATE TABLE"));
                                    }
                                    if u == "BEGIN" {
                                        *in_tx = true;
                                        p_rows.clear();
                                        p_toks.clear();
                                        return Some(cmd("BEGIN"));
                                    }
                                    if u == "COMMIT" {
                                        let cut = {
                                            let mut g = store.lock().unwrap();
                                            let c = g.next_cut.take();
                                            if !matches!(c, Some(Mode::BeforeCommit)) {
                                                for r in p_rows.drain(..) {
                                                    g.rows.push(r);
                                                }
                                                for t in p_toks.drain(..) {
                                                    g.tokens.insert(t);
                                                }
                                            } else {
                                                p_rows.clear();
                                                p_toks.clear();
                                            }
                                            c
                                        };
                                        *in_tx = false;
                                        if cut.is_some() {
                                            return None;
                                        }
                                        return Some(cmd("COMMIT"));
                                    }
                                    if u.contains("HELIOS_COMMIT_OUTCOMES")
                                        && u.starts_with("INSERT ")
                                    {
                                        p_toks.push(quote_val(s));
                                        return Some(cmd("INSERT 0 1"));
                                    }
                                    if u.contains("HELIOS_COMMIT_OUTCOMES")
                                        && u.starts_with("SELECT ")
                                    {
                                        let tok = quote_val(s);
                                        let found = store.lock().unwrap().tokens.contains(&tok);
                                        let mut out = Vec::new();
                                        if found {
                                            let mut td = BytesMut::new();
                                            td.put_u16(1);
                                            td.extend_from_slice(b"?\0");
                                            td.put_u32(0);
                                            td.put_u16(0);
                                            td.put_u32(25);
                                            td.put_i16(-1);
                                            td.put_i32(-1);
                                            td.put_u16(0);
                                            out.extend_from_slice(&frame(b'T', &td));
                                            let mut dr = BytesMut::new();
                                            dr.put_u16(1);
                                            dr.put_i32(1);
                                            dr.put_u8(b'1');
                                            out.extend_from_slice(&frame(b'D', &dr));
                                            out.extend_from_slice(&cmd("SELECT 1"));
                                        } else {
                                            out.extend_from_slice(&cmd("SELECT 0"));
                                        }
                                        return Some(out);
                                    }
                                    if u.starts_with("INSERT INTO ITEMS") {
                                        p_rows.push(quote_val(s));
                                        return Some(cmd("INSERT 0 1"));
                                    }
                                    Some(cmd("SELECT 0"))
                                };
                                let mut hdr = [0u8; 5];
                                while sock.read_exact(&mut hdr).await.is_ok() {
                                    let len =
                                        u32::from_be_bytes([hdr[1], hdr[2], hdr[3], hdr[4]])
                                            as usize;
                                    let mut body = vec![0u8; len.saturating_sub(4)];
                                    if sock.read_exact(&mut body).await.is_err() {
                                        break;
                                    }
                                    match hdr[0] {
                                        b'X' => break,
                                        b'Q' => {
                                            stmts.remove("");
                                            let sql = cstr_at(&body).map(|(s, _)| s).unwrap_or("");
                                            let Some(mut r) =
                                                exec_sql(sql, &mut in_tx, &mut p_rows, &mut p_toks)
                                            else {
                                                break;
                                            };
                                            r.extend_from_slice(&rfq(if in_tx {
                                                b'T'
                                            } else {
                                                b'I'
                                            }));
                                            if sock.write_all(&r).await.is_err() {
                                                break;
                                            }
                                        }
                                        b'P' => {
                                            let Some((n, i)) = cstr_at(&body) else { break };
                                            let Some((s, _)) = cstr_at(&body[i..]) else { break };
                                            stmts.insert(n.to_string(), s.to_string());
                                            if sock.write_all(&frame(b'1', &[])).await.is_err() {
                                                break;
                                            }
                                        }
                                        b'B' => {
                                            let Some((p, i)) = cstr_at(&body) else { break };
                                            let Some((s, _)) = cstr_at(&body[i..]) else { break };
                                            let sql = stmts.get(s).cloned().unwrap_or_default();
                                            portals.insert(p.to_string(), sql);
                                            if sock.write_all(&frame(b'2', &[])).await.is_err() {
                                                break;
                                            }
                                        }
                                        b'E' => {
                                            let Some((p, _)) = cstr_at(&body) else { break };
                                            let sql = portals.get(p).cloned().unwrap_or_default();
                                            let Some(r) =
                                                exec_sql(&sql, &mut in_tx, &mut p_rows, &mut p_toks)
                                            else {
                                                break;
                                            };
                                            if sock.write_all(&r).await.is_err() {
                                                break;
                                            }
                                        }
                                        b'S' if sock
                                            .write_all(&rfq(if in_tx { b'T' } else { b'I' }))
                                            .await
                                            .is_err() =>
                                        {
                                            break;
                                        }
                                        _ => {}
                                    }
                                }
                            });
                        }
                    }
                }
            });
        }

        let admin_port = std::net::TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port();
        let admin_addr = format!("127.0.0.1:{admin_port}");
        let mut cfg = ProxyConfig {
            listen_address: "127.0.0.1:0".to_string(),
            admin_address: admin_addr.clone(),
            admin_allow_insecure: true,
            tr_enabled: true,
            tr_mode: crate::config::TrMode::Transaction,
            write_timeout_secs: 5,
            ..Default::default()
        };
        cfg.runtime.mode = crate::config::RuntimeMode::WorkStealing;
        cfg.commit_outcome.enabled = true;
        cfg.commit_outcome.prune_interval_secs = 0;
        cfg.pool_mode.mode = crate::config::PoolingMode::Session;
        cfg.health.check_interval_secs = 60;
        cfg.circuit_breaker.enabled = false;
        let pg_addr_str = pg_addr.to_string();
        cfg.add_node(&pg_addr_str, "primary").unwrap();
        cfg.validate().unwrap();

        let srv = Arc::new(ProxyServer::new(cfg).unwrap());
        let run = Arc::clone(&srv);
        let task = tokio::spawn(async move { run.run().await });

        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        let listen = loop {
            if let Ok(mut s) = TcpStream::connect(&admin_addr).await {
                let req = format!(
                    "GET /api/runtime HTTP/1.1\r\nHost: {admin_addr}\r\nConnection: close\r\n\r\n"
                );
                let _ = s.write_all(req.as_bytes()).await;
                let mut resp = String::new();
                let _ = s.read_to_string(&mut resp).await;
                if let Some((_, body)) = resp.split_once("\r\n\r\n") {
                    if let Ok(v) = serde_json::from_str::<serde_json::Value>(body) {
                        if let Some(addr) = v["listen_address"].as_str() {
                            if !addr.is_empty() && !addr.ends_with(":0") {
                                break addr.to_string();
                            }
                        }
                    }
                }
            }
            assert!(std::time::Instant::now() < deadline, "proxy start timeout");
            tokio::time::sleep(Duration::from_millis(20)).await;
        };

        let mut sock = TcpStream::connect(&listen).await.unwrap();
        let _ = sock.set_nodelay(true);
        let mut startup = Vec::new();
        startup.extend_from_slice(&196_608u32.to_be_bytes());
        startup.extend_from_slice(b"user\0app\0database\0db\0\0");
        let mut pkt = ((4 + startup.len()) as u32).to_be_bytes().to_vec();
        pkt.extend_from_slice(&startup);
        sock.write_all(&pkt).await.unwrap();
        let mut buf = BytesMut::with_capacity(4096);

        async fn recv_rfq(sock: &mut TcpStream, buf: &mut BytesMut) -> (Option<String>, u8) {
            let mut err_msg = None;
            loop {
                while buf.len() >= 5 {
                    let t = buf[0];
                    let l = u32::from_be_bytes([buf[1], buf[2], buf[3], buf[4]]) as usize;
                    if buf.len() < 1 + l {
                        break;
                    }
                    let f = buf.split_to(1 + l);
                    if t == b'E' {
                        err_msg = Some(String::from_utf8_lossy(&f[5..]).into_owned());
                    }
                    if t == b'Z' {
                        return (err_msg, f[5]);
                    }
                }
                let n = sock.read_buf(buf).await.unwrap();
                assert!(n > 0, "proxy closed client socket");
            }
        }

        let _ = recv_rfq(&mut sock, &mut buf).await;
        let begin_msg = q_msg("BEGIN");
        let commit_simple = q_msg("COMMIT");
        let commit_ext = ext_commit_msg();

        let total = 10_000usize;
        for i in 0..total {
            let mode = if i % 2 == 0 {
                Mode::AfterCommit
            } else {
                Mode::BeforeCommit
            };
            sock.write_all(&begin_msg).await.unwrap();
            let (err, st) = recv_rfq(&mut sock, &mut buf).await;
            assert!(err.is_none() && st == b'T', "BEGIN failed at {i}: {err:?}");

            let ins = q_msg(&format!("INSERT INTO items VALUES ('row_{i}')"));
            sock.write_all(&ins).await.unwrap();
            let (err, st) = recv_rfq(&mut sock, &mut buf).await;
            assert!(err.is_none() && st == b'T', "INSERT failed at {i}: {err:?}");

            store.lock().unwrap().next_cut = Some(mode);
            // Restore primary immediately in background so tr_acquire_replacement succeeds at once.
            let (rest_stop, mut rest_rx) = tokio::sync::oneshot::channel::<()>();
            let srv_h = Arc::clone(&srv);
            let addr_h = pg_addr_str.clone();
            let mut changes = srv_h.state.routing.subscribe();
            let restore_task = tokio::spawn(async move {
                loop {
                    if !srv_h
                        .state
                        .health
                        .load()
                        .get(&addr_h)
                        .is_some_and(|h| h.healthy)
                    {
                        restore_primary_health(&srv_h, &addr_h);
                    }
                    tokio::select! {
                        _ = &mut rest_rx => break,
                        res = changes.changed() => {
                            if res.is_err() {
                                break;
                            }
                        }
                    }
                }
            });

            if (i / 2) % 2 == 0 {
                sock.write_all(&commit_simple).await.unwrap();
            } else {
                sock.write_all(&commit_ext).await.unwrap();
            }
            let (err, st) = recv_rfq(&mut sock, &mut buf).await;
            assert!(
                err.is_none() && st == b'I',
                "COMMIT cut failed at {i} (err={err:?}, st={st})"
            );
            let _ = rest_stop.send(());
            let _ = restore_task.await;
            restore_primary_health(&srv, &pg_addr_str);
        }

        let snap = srv.state.metrics.tr.snapshot();
        assert_eq!(snap.unknown_outcome_errors, 0);
        assert_eq!(snap.commit_outcome_resolved_committed, 5_000);
        assert_eq!(snap.commit_outcome_resolved_aborted, 5_000);
        assert_eq!(snap.commit_outcome_replayed, 5_000);
        let rows = store.lock().unwrap().rows.clone();
        assert_eq!(rows.len(), total, "lost or duplicate commits detected");
        let unique: HashSet<&str> = rows.iter().map(String::as_str).collect();
        assert_eq!(unique.len(), total, "duplicate row IDs detected");

        drop(sock);
        srv.shutdown();
        let _ = tokio::time::timeout(Duration::from_secs(5), task).await;
        let _ = stop_tx.send(());
    }
}
