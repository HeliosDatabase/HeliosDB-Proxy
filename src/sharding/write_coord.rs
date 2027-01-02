//! Multi-shard write coordinator (`PX-W09` `S3` & `S4`):
//!
//! - Multi-row `INSERT` and `COPY ... FROM STDIN` per-shard splitter with row-number error mapping.
//! - Durable `fsync` Two-Phase Commit (`PREPARE TRANSACTION` / `COMMIT PREPARED` / `ROLLBACK PREPARED`)
//!   with CRC32-checked WAL log and startup `recover_in_doubt` against `pg_prepared_xacts`.
//! - Reference-table broadcast (`SET LOCAL hdb.reference_broadcast = on`, `HD003`) & DDL 2PC fan-out.
//! - S4 live range-move follower (`HoldScope::ShardRange` hold gate, map swap, cache invalidation).

use crate::backend::{BackendClient, BackendConfig, BackendResult};
use crate::config::{ShardFunction, ShardKeyColumn};
use crate::protocol::{Message, MessageType};
use crate::switchover_buffer::{HoldReason, HoldScope, ReleaseCause, SwitchoverGate};
use bytes::{BufMut, BytesMut};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs::{File, OpenOptions};
use std::io::{BufReader, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use tokio::io::AsyncWriteExt;

use super::extractor::resolve_shard_for_key;
use super::handover::{
    FinalizeRequest, HandoverError, HandoverManager, HandoverPhase, RangeHandover, SlotRange,
};
use super::hash::{parse_datum_for_family_with_mode, KeyDatum, ShardHashMode};
use super::map::{ShardMap, ShardMapSnapshot};

/// Fault injection step for testing durable 2PC crash recovery (`S3`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum TwoPhaseFaultPoint {
    #[default]
    None,
    /// Fail immediately after preparing shards, BEFORE writing `COMMITTING` to durable WAL.
    CrashAfterPrepareBeforeLog,
    /// Fail immediately after `fsync`ing `COMMITTING` to durable WAL, BEFORE `COMMIT PREPARED`.
    CrashAfterLogBeforeCommit,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TwoPhaseRecordState {
    Preparing,
    Committing,
    Completed,
    RolledBack,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TwoPhaseJournalRecord {
    pub tx_id: String,
    pub state: TwoPhaseRecordState,
    pub participants: Vec<(String, String)>, // (shard_id, gid)
}

#[inline]
fn ieee_crc32(data: &[u8]) -> u32 {
    let mut crc = 0xFFFF_FFFFu32;
    for &b in data {
        crc ^= b as u32;
        for _ in 0..8 {
            let mask = (crc & 1).wrapping_neg();
            crc = (crc >> 1) ^ (0xEDB8_8320 & mask);
        }
    }
    !crc
}

/// Poll a heterogeneous batch of shard futures concurrently on the current task without
/// requiring `'static` lifetimes or external `futures` crate dependencies.
pub(crate) async fn join_all_futures<F, T>(futs: Vec<F>) -> Vec<T>
where
    F: std::future::Future<Output = T>,
{
    if futs.is_empty() {
        return Vec::new();
    }
    let mut pinned: Vec<std::pin::Pin<Box<F>>> = futs.into_iter().map(Box::pin).collect();
    let mut results: Vec<Option<T>> = (0..pinned.len()).map(|_| None).collect();
    std::future::poll_fn(|cx| {
        let mut all_done = true;
        for (i, fut) in pinned.iter_mut().enumerate() {
            if results[i].is_none() {
                match fut.as_mut().poll(cx) {
                    std::task::Poll::Ready(val) => results[i] = Some(val),
                    std::task::Poll::Pending => all_done = false,
                }
            }
        }
        if all_done {
            std::task::Poll::Ready(())
        } else {
            std::task::Poll::Pending
        }
    })
    .await;
    results
        .into_iter()
        .map(|r| r.expect("future completed before poll_fn returned"))
        .collect()
}

/// [`ShardFailure`] for the library functions that name only common SQLSTATEs.
fn with_static_sqlstate((code, message): ShardFailure) -> (Option<&'static str>, String) {
    (map_backend_sqlstate(code.as_deref()), message)
}

fn map_backend_sqlstate(code: Option<&str>) -> Option<&'static str> {
    match code? {
        "HD001" => Some("HD001"),
        "HD002" => Some("HD002"),
        "HD003" => Some("HD003"),
        "23505" => Some("23505"),
        "23503" => Some("23503"),
        "23502" => Some("23502"),
        "23514" => Some("23514"),
        "22P02" => Some("22P02"),
        "42P01" => Some("42P01"),
        "42703" => Some("42703"),
        "42601" => Some("42601"),
        "40001" => Some("40001"),
        "25006" => Some("25006"),
        "55000" => Some("55000"),
        "0A000" => Some("0A000"),
        "08006" => Some("08006"),
        "08007" => Some("08007"),
        "25P02" => Some("25P02"),
        "40P01" => Some("40P01"),
        "42501" => Some("42501"),
        "53100" => Some("53100"),
        "53200" => Some("53200"),
        "55P03" => Some("55P03"),
        "57014" => Some("57014"),
        "58000" => Some("58000"),
        _ => None,
    }
}

/// Why a shard did not do its part: the SQLSTATE for the client, `None` for the
/// proxy's own refusal, and the message.
pub(crate) type ShardFailure = (Option<String>, String);

/// The SQLSTATE a shard answered with, or `unanswered` when no `ErrorResponse`
/// came.
fn answered_or(cli: &BackendClient, unanswered: &str) -> Option<String> {
    Some(cli.last_error_sqlstate().unwrap_or(unanswered).to_string())
}

/// What the client learns when `shard` was asked to store something for good
/// and did not answer.
fn outcome_unknown(shard: &str, problem: impl std::fmt::Display) -> String {
    format!("the outcome on shard {shard} is not known: {problem}")
}

/// Add to `message` which shards have stored their part of a statement that
/// failed on another one.
pub(crate) fn with_stored_parts(message: String, committed: &[String]) -> String {
    if committed.is_empty() {
        return message;
    }
    format!(
        "{message} (without two-phase commit each shard commits by itself: shard {} has stored \
         its part)",
        committed.join(", ")
    )
}

/// Maximum buffered wire bytes per shard when capturing `RETURNING` frames.
const MAX_RETURNING_WIRE_BYTES: usize = 64 * 1024 * 1024;

/// A SQL statement paired with optional raw PG-wire parameters (`(oid, format_code, bytes)`),
/// preserving undeclared binary/text parameter framing losslessly across shards.
#[derive(Debug, Clone)]
pub struct ShardParamStmt {
    pub sql: String,
    pub params: Vec<(Option<u32>, i16, Option<Vec<u8>>)>,
    pub result_formats: Vec<i16>,
}

impl ShardParamStmt {
    pub fn plain(sql: String) -> Self {
        Self {
            sql,
            params: Vec::new(),
            result_formats: Vec::new(),
        }
    }
}

/// Aggregated write outcome across shards, retaining optional `RETURNING` wire frames
/// (only emitted after 2PC commit or barrier completion succeeds).
#[derive(Debug, Default, Clone)]
pub struct ShardWriteOutcome {
    pub total_rows: u64,
    pub command_tag: Option<String>,
    pub row_description: Option<Vec<u8>>,
    pub data_rows: Vec<Vec<u8>>,
}

#[derive(Debug, Default)]
struct ParsedWireWrite {
    rows: u64,
    command_tag: Option<String>,
    row_description: Option<Vec<u8>>,
    data_rows: Vec<Vec<u8>>,
    error: Option<(Option<String>, String)>,
}

/// Parse raw PG wire frames (`T`, `D`, `C`, `E`) returned by simple or extended execution.
fn parse_wire_write_frames(raw: &[u8]) -> ParsedWireWrite {
    let mut out = ParsedWireWrite::default();
    let mut pos = 0usize;
    while pos + 5 <= raw.len() {
        let tag = raw[pos];
        let len =
            u32::from_be_bytes([raw[pos + 1], raw[pos + 2], raw[pos + 3], raw[pos + 4]]) as usize;
        if len < 4 {
            break;
        }
        let total = len + 1;
        if pos + total > raw.len() {
            break;
        }
        let frame = &raw[pos..pos + total];
        let body = &raw[pos + 5..pos + total];
        match tag {
            b'T' => {
                out.row_description = Some(frame.to_vec());
            }
            b'D' => {
                out.data_rows.push(frame.to_vec());
            }
            b'C' => {
                let text = std::str::from_utf8(body)
                    .unwrap_or("")
                    .trim_end_matches('\0')
                    .to_string();
                out.rows = out.rows.saturating_add(parse_affected_rows(&text));
                out.command_tag = Some(text);
            }
            b'E' => {
                let mut code = None;
                let mut msg = None;
                let mut p = 0usize;
                while p < body.len() && body[p] != 0 {
                    let field = body[p];
                    p += 1;
                    let end = body[p..]
                        .iter()
                        .position(|&b| b == 0)
                        .map_or(body.len(), |off| p + off);
                    let val = String::from_utf8_lossy(&body[p..end]).into_owned();
                    match field {
                        b'C' => code = Some(val),
                        b'M' => msg = Some(val),
                        _ => {}
                    }
                    p = (end + 1).min(body.len());
                }
                if out.error.is_none() {
                    out.error = Some((code, msg.unwrap_or_else(|| "shard error".to_string())));
                }
            }
            _ => {}
        }
        pos += total;
    }
    out
}

/// Returns `true` when `stmts` contains a statement PostgreSQL forbids inside a transaction block.
fn is_non_tx_ddl(stmts: &[ShardParamStmt]) -> bool {
    stmts.iter().any(|s| {
        let lead = crate::protocol::skip_leading_comments(&s.sql).trim_start();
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
    })
}

fn push_pg_frame(buf: &mut Vec<u8>, tag: u8, body: &[u8]) {
    buf.push(tag);
    buf.extend_from_slice(&((body.len() + 4) as u32).to_be_bytes());
    buf.extend_from_slice(body);
}

/// Execute a parameterized extended-protocol statement (`Parse` + `Bind` + `Execute` + `Sync`)
/// on `cli`'s backend stream, preserving exact OIDs, format codes, and raw parameter bytes.
async fn execute_param_stmt_wire(
    cli: &mut BackendClient,
    stmt: &ShardParamStmt,
) -> Result<ParsedWireWrite, ShardFailure> {
    use tokio::io::AsyncReadExt as _;
    let mut out = Vec::with_capacity(stmt.sql.len() + 64 + stmt.params.len() * 16);
    // Parse (unnamed statement)
    let mut parse_body = Vec::with_capacity(stmt.sql.len() + 4 + stmt.params.len() * 4);
    parse_body.push(0); // unnamed stmt
    parse_body.extend_from_slice(stmt.sql.as_bytes());
    parse_body.push(0);
    parse_body.extend_from_slice(&(stmt.params.len() as i16).to_be_bytes());
    for (oid, _, _) in &stmt.params {
        parse_body.extend_from_slice(&oid.unwrap_or(0).to_be_bytes());
    }
    push_pg_frame(&mut out, b'P', &parse_body);

    // Bind (unnamed portal -> unnamed statement)
    let mut bind_body = Vec::with_capacity(32 + stmt.params.len() * 12);
    bind_body.push(0); // portal
    bind_body.push(0); // stmt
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
    push_pg_frame(&mut out, b'B', &bind_body);

    // Describe portal so RETURNING emits RowDescription (`T`)
    push_pg_frame(&mut out, b'D', &[b'P', 0]);
    // Execute unlimited rows
    push_pg_frame(&mut out, b'E', &[0, 0, 0, 0, 0]);
    // Sync
    push_pg_frame(&mut out, b'S', &[]);

    let stream = cli.stream_mut();
    stream
        .write_all(&out)
        .await
        .map_err(|e| (None, format!("write failed: {e}")))?;

    let mut raw = Vec::new();
    let mut buf = [0u8; 8192];
    loop {
        let mut hdr = [0u8; 5];
        stream
            .read_exact(&mut hdr)
            .await
            .map_err(|e| (None, format!("read header failed: {e}")))?;
        let tag = hdr[0];
        let len = u32::from_be_bytes([hdr[1], hdr[2], hdr[3], hdr[4]]) as usize;
        if len < 4 {
            return Err((
                Some("08P01".to_string()),
                format!("invalid backend frame length {len}"),
            ));
        }
        let body_len = len - 4;
        if raw.len() + 5 + body_len > MAX_RETURNING_WIRE_BYTES && tag != b'Z' && tag != b'E' {
            let mut left = body_len;
            while left > 0 {
                let take = left.min(buf.len());
                stream
                    .read_exact(&mut buf[..take])
                    .await
                    .map_err(|e| (None, format!("drain failed: {e}")))?;
                left -= take;
            }
            continue;
        }
        let start = raw.len();
        raw.extend_from_slice(&hdr);
        raw.resize(start + 5 + body_len, 0);
        if body_len > 0 {
            stream
                .read_exact(&mut raw[start + 5..])
                .await
                .map_err(|e| (None, format!("read body failed: {e}")))?;
        }
        if tag == b'Z' {
            break;
        }
    }
    Ok(parse_wire_write_frames(&raw))
}

async fn run_shard_param_stmt(
    cli: &mut BackendClient,
    stmt: &ShardParamStmt,
) -> Result<ParsedWireWrite, ShardFailure> {
    if !stmt.params.is_empty() || !stmt.result_formats.is_empty() {
        return execute_param_stmt_wire(cli, stmt).await;
    }
    match cli
        .simple_query_wire(&stmt.sql, MAX_RETURNING_WIRE_BYTES)
        .await
    {
        Ok(Some((raw, _))) => Ok(parse_wire_write_frames(&raw)),
        Ok(None) => Err((
            Some("53200".to_string()),
            "RETURNING response exceeded max_merge_memory_bytes".to_string(),
        )),
        Err(e) => {
            let code = cli.last_error_sqlstate().map(str::to_string);
            Err((code, e.to_string()))
        }
    }
}

/// Renumber `$n` placeholders in a split shard `INSERT` SQL statement to `$1..$k`,
/// collecting only the referenced original bind parameters in order (preserving
/// undeclared OID and binary/text format code).
pub fn renumber_shard_insert_params(
    sql: &str,
    binds: &[super::extractor::BindValue],
    param_oids: &[u32],
) -> ShardParamStmt {
    if binds.is_empty() {
        return ShardParamStmt::plain(sql.to_string());
    }
    let mut out = String::with_capacity(sql.len());
    let mut params: Vec<(Option<u32>, i16, Option<Vec<u8>>)> = Vec::new();
    let mut mapping: HashMap<usize, usize> = HashMap::new();
    let b = sql.as_bytes();
    let mut i = 0usize;
    while i < b.len() {
        if b[i] == b'\'' {
            let start = i;
            i += 1;
            while i < b.len() {
                if b[i] == b'\'' {
                    if b.get(i + 1) == Some(&b'\'') {
                        i += 2;
                        continue;
                    }
                    i += 1;
                    break;
                }
                i += 1;
            }
            out.push_str(&sql[start..i]);
            continue;
        }
        if b[i] == b'"' {
            let start = i;
            i += 1;
            while i < b.len() {
                if b[i] == b'"' {
                    i += 1;
                    break;
                }
                i += 1;
            }
            out.push_str(&sql[start..i]);
            continue;
        }
        if b[i] == b'$' {
            let start = i + 1;
            let mut end = start;
            while end < b.len() && b[end].is_ascii_digit() {
                end += 1;
            }
            if end > start {
                if let Ok(idx1) = sql[start..end].parse::<usize>() {
                    if idx1 >= 1 && idx1 <= binds.len() {
                        let new_idx1 = *mapping.entry(idx1).or_insert_with(|| {
                            let oid = param_oids.get(idx1 - 1).copied().filter(|&o| o != 0);
                            let entry = match &binds[idx1 - 1] {
                                super::extractor::BindValue::Null => (oid, 0i16, None),
                                super::extractor::BindValue::Text(s) => {
                                    (oid, 0i16, Some(s.as_bytes().to_vec()))
                                }
                                super::extractor::BindValue::Binary { oid: b_oid, bytes } => {
                                    ((*b_oid).or(oid), 1i16, Some(bytes.clone()))
                                }
                            };
                            params.push(entry);
                            params.len()
                        });
                        use std::fmt::Write as _;
                        let _ = write!(out, "${new_idx1}");
                        i = end;
                        continue;
                    }
                }
            }
        }
        let ch = sql[i..].chars().next().unwrap_or('\0');
        out.push(ch);
        i += ch.len_utf8();
    }
    ShardParamStmt {
        sql: out,
        params,
        result_formats: Vec::new(),
    }
}

/// Merge a per-shard `ParsedWireWrite` into `acc` (`is_reference` keeps only the first shard).
fn merge_shard_write_outcome(
    acc: &mut ShardWriteOutcome,
    part: ParsedWireWrite,
    shard_pos: usize,
    is_reference: bool,
) {
    if is_reference {
        if shard_pos == 0 {
            acc.total_rows = part.rows;
            acc.command_tag = part.command_tag;
            acc.row_description = part.row_description;
            acc.data_rows = part.data_rows;
        }
    } else {
        acc.total_rows = acc.total_rows.saturating_add(part.rows);
        if acc.row_description.is_none() {
            acc.row_description = part.row_description;
        }
        if acc.command_tag.is_none() {
            acc.command_tag = part.command_tag;
        }
        acc.data_rows.extend(part.data_rows);
    }
}

/// Execute per-shard SQL statements for one non-2PC participant, returning the open
/// client when `hold_open` is true so a multi-shard barrier can `COMMIT` or `ROLLBACK`
/// all participants together after every shard answers.
async fn execute_one_phase_participant(
    coord: &TwoPhaseCoordinator,
    sid: String,
    cfg: BackendConfig,
    stmts: Vec<ShardParamStmt>,
    hold_open: bool,
) -> Result<(ShardWriteOutcome, Option<BackendClient>), ShardFailure> {
    let mut cli = coord.connect(&cfg).await.map_err(|e| {
        (
            Some("08006".to_string()),
            format!("shard {sid} connect error: {e}"),
        )
    })?;
    let use_tx = hold_open || stmts.len() > 1;
    if use_tx {
        if let Err(e) = cli.simple_query("BEGIN").await {
            let code = answered_or(&cli, "08006");
            cli.close().await;
            return Err((code, format!("shard {sid} BEGIN error: {e}")));
        }
    }
    let mut outcome = ShardWriteOutcome::default();
    for stmt in &stmts {
        match run_shard_param_stmt(&mut cli, stmt).await {
            Ok(parsed) => {
                if let Some((code, msg)) = parsed.error {
                    let eff_code =
                        code.or_else(|| Some(if use_tx { "08006" } else { "08007" }.to_string()));
                    if use_tx {
                        let _ = cli.simple_query("ROLLBACK").await;
                    }
                    cli.close().await;
                    return Err((eff_code, msg));
                }
                outcome.total_rows = outcome.total_rows.saturating_add(parsed.rows);
                if parsed.command_tag.is_some() {
                    outcome.command_tag = parsed.command_tag;
                }
                if outcome.row_description.is_none() {
                    outcome.row_description = parsed.row_description;
                }
                outcome.data_rows.extend(parsed.data_rows);
            }
            Err((code, msg)) => {
                let answered = cli.last_error_sqlstate().is_some() || code.is_some();
                let eff_code =
                    code.or_else(|| Some(if use_tx { "08006" } else { "08007" }.to_string()));
                if use_tx {
                    let _ = cli.simple_query("ROLLBACK").await;
                }
                cli.close().await;
                let message = if answered || use_tx {
                    msg
                } else {
                    outcome_unknown(&sid, msg)
                };
                return Err((eff_code, message));
            }
        }
    }
    if hold_open {
        return Ok((outcome, Some(cli)));
    }
    if use_tx {
        if let Err(e) = cli.simple_query("COMMIT").await {
            let answered = cli.last_error_sqlstate().is_some();
            let code = answered_or(&cli, "08007");
            let _ = cli.simple_query("ROLLBACK").await;
            cli.close().await;
            let message = if answered {
                format!("shard {sid} COMMIT error: {e}")
            } else {
                outcome_unknown(&sid, e)
            };
            return Err((code, message));
        }
    }
    cli.close().await;
    Ok((outcome, None))
}

/// A cross-shard transaction without an end record.
struct OpenTransaction {
    record: TwoPhaseJournalRecord,
    /// How to reach each participant again, in the order of
    /// `record.participants`, with the login that prepared it. Empty for a
    /// transaction read from the log of an earlier process.
    logins: Arc<Vec<BackendConfig>>,
    /// A session of this process is committing it right now, so recovery must
    /// leave it alone.
    running: bool,
    /// The part whose `PREPARE TRANSACTION` got no answer, and when. Its shard
    /// may still be working on it and know it only later.
    preparing: Option<(String, std::time::Instant)>,
}

/// How long a part whose `PREPARE TRANSACTION` got no answer is looked for on
/// its shard: it can wait there for a lock.
const LOOK_FOR_UNANSWERED: std::time::Duration = std::time::Duration::from_secs(3600);

/// How a request to end a prepared transaction went.
enum EndedPrepared {
    Now,
    /// The shard knows no prepared transaction of this name (any more).
    Gone,
}

/// Serializes durable appends to `hdb_2pc_coordinator.log` behind an `Arc` so
/// async callers can offload `flock` + `f.sync_all()` onto Tokio's blocking
/// thread pool without stalling sibling sessions pinned to a `thread_per_core`
/// worker thread.
/// Summary of scanning `hdb_2pc_coordinator.log` from start to EOF.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct ReadLogReport {
    /// `true` only when EOF was reached with zero I/O errors, zero damaged
    /// lines, and no torn trailing line lacking `\n`.
    clean_eof: bool,
    damaged_lines: usize,
    torn_tail: bool,
}

fn sync_parent_dir(
    path: &Path,
    #[cfg(test)] fail_dir_sync: &parking_lot::Mutex<bool>,
) -> std::io::Result<()> {
    #[cfg(test)]
    if *fail_dir_sync.lock() {
        return Err(std::io::Error::other(
            "injected parent directory sync failure",
        ));
    }
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    let dir = File::open(parent)?;
    dir.sync_all()
}

fn read_log_from_reader<R: std::io::BufRead>(
    reader: &mut R,
    mut each: impl FnMut(TwoPhaseJournalRecord),
) -> std::io::Result<ReadLogReport> {
    let mut raw_line = Vec::new();
    let mut damaged_lines = 0usize;
    let mut torn_tail = false;
    loop {
        raw_line.clear();
        let n = reader.read_until(b'\n', &mut raw_line)?;
        if n == 0 {
            break;
        }
        if !raw_line.ends_with(b"\n") {
            torn_tail = true;
        }
        // Skip torn lines containing invalid UTF-8 bytes so intact records
        // appended after a crash are still recovered, but record the damage so
        // startup compaction will not silently delete the file.
        let Ok(line) = std::str::from_utf8(&raw_line) else {
            damaged_lines += 1;
            continue;
        };
        let line = line.trim_end_matches(['\n', '\r']);
        if line.is_empty() {
            // Bare newline separator inserted after a torn crash tail.
            continue;
        }
        let Some((hex_crc, json)) = line.split_once('|') else {
            damaged_lines += 1;
            continue;
        };
        let Ok(expected) = u32::from_str_radix(hex_crc, 16) else {
            damaged_lines += 1;
            continue;
        };
        if ieee_crc32(json.as_bytes()) != expected {
            damaged_lines += 1;
            continue;
        }
        match serde_json::from_str::<TwoPhaseJournalRecord>(json) {
            Ok(rec) => each(rec),
            Err(_) => damaged_lines += 1,
        }
    }
    Ok(ReadLogReport {
        clean_eof: damaged_lines == 0 && !torn_tail,
        damaged_lines,
        torn_tail,
    })
}

#[cfg(test)]
struct TestFailingReader {
    inner: File,
    remaining: Option<usize>,
}

#[cfg(test)]
impl std::io::Read for TestFailingReader {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        if let Some(rem) = self.remaining.as_mut() {
            if *rem == 0 {
                return Err(std::io::Error::other("injected journal read error"));
            }
            let cap = buf.len().min(*rem);
            let n = self.inner.read(&mut buf[..cap])?;
            *rem -= n;
            return Ok(n);
        }
        self.inner.read(buf)
    }
}

/// Tunables for [`CoordLogWriter`] group commit, piggybacked end-record flush,
/// and runtime atomic compaction.
#[derive(Debug, Clone, Copy)]
pub(crate) struct CoordLogConfig {
    pub group_commit_enabled: bool,
    pub group_commit_max_batch: usize,
    pub group_commit_delay_us: u64,
    pub group_commit_queue_capacity: usize,
    pub end_record_flush_ms: u64,
    pub journal_compact_threshold_bytes: u64,
}

impl Default for CoordLogConfig {
    fn default() -> Self {
        Self {
            group_commit_enabled: true,
            group_commit_max_batch: 64,
            group_commit_delay_us: 250,
            group_commit_queue_capacity: 1024,
            end_record_flush_ms: 250,
            journal_compact_threshold_bytes: 16 * 1024 * 1024,
        }
    }
}

impl CoordLogConfig {
    pub(crate) fn from_sharding(cfg: &crate::config::ShardingConfig) -> Self {
        Self {
            group_commit_enabled: cfg.group_commit_enabled,
            group_commit_max_batch: cfg.group_commit_max_batch.max(1),
            group_commit_delay_us: cfg.group_commit_delay_us,
            group_commit_queue_capacity: cfg.group_commit_queue_capacity.max(1),
            end_record_flush_ms: cfg.end_record_flush_ms,
            journal_compact_threshold_bytes: cfg.journal_compact_threshold_bytes,
        }
    }
}

enum DurableReply {
    Async(tokio::sync::oneshot::Sender<std::io::Result<()>>),
    Sync(std::sync::mpsc::SyncSender<std::io::Result<()>>),
}

impl DurableReply {
    fn send(self, res: std::io::Result<()>) {
        match self {
            Self::Async(tx) => {
                let _ = tx.send(res);
            }
            Self::Sync(tx) => {
                let _ = tx.send(res);
            }
        }
    }
}

enum JournalCmd {
    SeedAdopted {
        records: Vec<TwoPhaseJournalRecord>,
        reply: std::sync::mpsc::SyncSender<()>,
    },
    Durable {
        rec: TwoPhaseJournalRecord,
        reply: DurableReply,
    },
    EndRecord {
        rec: TwoPhaseJournalRecord,
    },
    Compact {
        reply: tokio::sync::oneshot::Sender<std::io::Result<()>>,
    },
    FlushNow {
        reply: std::sync::mpsc::SyncSender<std::io::Result<()>>,
    },
    Shutdown,
}

fn clone_io_err(e: &std::io::Error) -> std::io::Error {
    std::io::Error::new(e.kind(), e.to_string())
}

fn encode_journal_line(rec: &TwoPhaseJournalRecord, out: &mut String) -> std::io::Result<()> {
    let payload = serde_json::to_string(rec)
        .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;
    let crc = ieee_crc32(payload.as_bytes());
    use std::fmt::Write as _;
    let _ = writeln!(out, "{crc:08x}|{payload}");
    Ok(())
}

struct CoordLogWriter {
    path: PathBuf,
    cfg: CoordLogConfig,
    /// `true` once the log is known to end with a line break: after a crash
    /// its last line may be torn.
    whole_lines: parking_lot::Mutex<bool>,
    /// `true` only once the parent directory entry for the current log file
    /// (after initial creation or compaction rename) has been `fsync`ed.
    dir_synced: parking_lot::Mutex<bool>,
    fsync_count: AtomicU64,
    written_bytes: AtomicU64,
    compaction_count: AtomicU64,
    compaction_in_flight: std::sync::atomic::AtomicBool,
    tx: parking_lot::Mutex<Option<std::sync::mpsc::SyncSender<JournalCmd>>>,
    worker: parking_lot::Mutex<Option<std::thread::JoinHandle<()>>>,
    #[cfg(test)]
    test_delay: parking_lot::Mutex<Option<std::time::Duration>>,
    /// Test-only: inject an `io::Error` after `write_all` (before `sync_all`)
    /// for the next N flushes to model bytes reaching page cache before a
    /// failed `fsync`.
    #[cfg(test)]
    fail_fsync_after_write: parking_lot::Mutex<usize>,
    /// Test-only: inject an `io::Error` during parent directory `sync_all`.
    #[cfg(test)]
    fail_dir_sync: parking_lot::Mutex<bool>,
    /// Test-only: inject a mid-file read error after reading N bytes.
    #[cfg(test)]
    fail_read_after_bytes: parking_lot::Mutex<Option<usize>>,
}

/// Result of failing to durably record a `Committing` decision.
#[derive(Debug)]
pub(crate) enum DecideCommitError {
    /// A follow-up durable `Preparing` record superseded any cached/torn
    /// `Committing` bytes, so rolling back prepared shards is safe.
    Aborted(std::io::Error),
    /// Neither `Committing` nor the fallback `Preparing` record could be
    /// `fsync`ed. The `Committing` bytes may already be in the page cache and
    /// reach disk later, so callers MUST NOT roll back prepared shards; return
    /// SQLSTATE `08007` and leave recovery in charge.
    Uncertain(std::io::Error),
}

impl CoordLogWriter {
    fn spawn(path: PathBuf, cfg: CoordLogConfig) -> std::io::Result<Arc<Self>> {
        let writer = Arc::new(Self {
            path,
            cfg,
            whole_lines: parking_lot::Mutex::new(false),
            dir_synced: parking_lot::Mutex::new(false),
            fsync_count: AtomicU64::new(0),
            written_bytes: AtomicU64::new(0),
            compaction_count: AtomicU64::new(0),
            compaction_in_flight: std::sync::atomic::AtomicBool::new(false),
            tx: parking_lot::Mutex::new(None),
            worker: parking_lot::Mutex::new(None),
            #[cfg(test)]
            test_delay: parking_lot::Mutex::new(None),
            #[cfg(test)]
            fail_fsync_after_write: parking_lot::Mutex::new(0),
            #[cfg(test)]
            fail_dir_sync: parking_lot::Mutex::new(false),
            #[cfg(test)]
            fail_read_after_bytes: parking_lot::Mutex::new(None),
        });
        let (tx, rx) = std::sync::mpsc::sync_channel(cfg.group_commit_queue_capacity.max(1));
        let bg = Arc::clone(&writer);
        let handle = std::thread::Builder::new()
            .name("hdb-2pc-journal".to_string())
            .spawn(move || bg.run_writer_loop(rx))?;
        *writer.tx.lock() = Some(tx);
        *writer.worker.lock() = Some(handle);
        Ok(writer)
    }

    fn batching_active(&self) -> bool {
        self.cfg.group_commit_enabled && self.cfg.group_commit_max_batch > 1
    }

    fn flush_batch(&self, records: &[TwoPhaseJournalRecord]) -> std::io::Result<()> {
        if records.is_empty() {
            return Ok(());
        }
        let mut buf = String::with_capacity(records.len() * 192);
        for rec in records {
            encode_journal_line(rec, &mut buf)?;
        }
        let mut whole_lines = self.whole_lines.lock();
        #[cfg(test)]
        if let Some(d) = *self.test_delay.lock() {
            std::thread::sleep(d);
        }
        let mut f = OpenOptions::new()
            .create(true)
            .read(true)
            .append(true)
            .open(&self.path)?;
        #[cfg(unix)]
        if let Err(e) = rustix::fs::flock(&f, rustix::fs::FlockOperation::LockExclusive) {
            tracing::warn!(
                path = %self.path.display(),
                error = %e,
                "cannot acquire exclusive flock on 2PC coordinator log before append"
            );
        }
        if !std::mem::take(&mut *whole_lines) && !ends_with_line_break(&mut f)? {
            buf.insert(0, '\n');
        }
        f.write_all(buf.as_bytes())?;
        #[cfg(test)]
        {
            let mut n = self.fail_fsync_after_write.lock();
            if *n > 0 {
                *n -= 1;
                return Err(std::io::Error::other("injected fsync failure after write"));
            }
        }
        f.sync_all()?;
        self.fsync_count.fetch_add(1, Ordering::Relaxed);
        self.written_bytes
            .fetch_add(buf.len() as u64, Ordering::Relaxed);
        let mut dir_synced = self.dir_synced.lock();
        if !*dir_synced {
            sync_parent_dir(
                &self.path,
                #[cfg(test)]
                &self.fail_dir_sync,
            )?;
            *dir_synced = true;
        }
        *whole_lines = true;
        Ok(())
    }

    fn compact_with_open(&self, open_records: &[TwoPhaseJournalRecord]) -> std::io::Result<()> {
        let mut buf = String::with_capacity(open_records.len() * 192);
        for rec in open_records {
            encode_journal_line(rec, &mut buf)?;
        }
        let mut whole_lines = self.whole_lines.lock();
        let tmp = self.path.with_extension("log.compact");
        {
            let mut f = OpenOptions::new()
                .create(true)
                .write(true)
                .truncate(true)
                .open(&tmp)?;
            if !buf.is_empty() {
                f.write_all(buf.as_bytes())?;
            }
            f.sync_all()?;
        }
        std::fs::rename(&tmp, &self.path)?;
        let mut dir_synced = self.dir_synced.lock();
        *dir_synced = false;
        sync_parent_dir(
            &self.path,
            #[cfg(test)]
            &self.fail_dir_sync,
        )?;
        *dir_synced = true;
        *whole_lines = true;
        self.written_bytes
            .store(buf.len() as u64, Ordering::Relaxed);
        self.compaction_count.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    fn run_writer_loop(&self, rx: std::sync::mpsc::Receiver<JournalCmd>) {
        let batching = self.batching_active();
        let max_batch = self.cfg.group_commit_max_batch.max(1);
        let delay = std::time::Duration::from_micros(self.cfg.group_commit_delay_us);
        let end_flush_timeout = std::time::Duration::from_millis(self.cfg.end_record_flush_ms);
        let mut pending_ends: Vec<TwoPhaseJournalRecord> = Vec::new();
        let mut end_deadline: Option<std::time::Instant> = None;
        let mut active: BTreeMap<String, TwoPhaseJournalRecord> = BTreeMap::new();
        let mut poisoned = false;

        let apply_flushed = |recs: &[TwoPhaseJournalRecord],
                             res: &std::io::Result<()>,
                             active: &mut BTreeMap<String, TwoPhaseJournalRecord>,
                             poisoned: &mut bool| {
            match res {
                Ok(()) => {
                    for r in recs {
                        match r.state {
                            TwoPhaseRecordState::Preparing | TwoPhaseRecordState::Committing => {
                                active.insert(r.tx_id.clone(), r.clone());
                            }
                            TwoPhaseRecordState::Completed | TwoPhaseRecordState::RolledBack => {
                                active.remove(&r.tx_id);
                            }
                        }
                    }
                }
                Err(_) => {
                    *poisoned = true;
                    for r in recs {
                        if matches!(
                            r.state,
                            TwoPhaseRecordState::Preparing | TwoPhaseRecordState::Committing
                        ) {
                            active.insert(r.tx_id.clone(), r.clone());
                        }
                    }
                }
            }
        };

        let flush_ends = |ends: &mut Vec<TwoPhaseJournalRecord>,
                          deadline: &mut Option<std::time::Instant>,
                          active: &mut BTreeMap<String, TwoPhaseJournalRecord>,
                          poisoned: &mut bool|
         -> std::io::Result<()> {
            *deadline = None;
            if ends.is_empty() {
                return Ok(());
            }
            let batch = std::mem::take(ends);
            let res = self.flush_batch(&batch);
            apply_flushed(&batch, &res, active, poisoned);
            if let Err(ref e) = res {
                tracing::warn!(
                    path = %self.path.display(),
                    count = batch.len(),
                    error = %e,
                    "failed to flush buffered 2PC end records"
                );
            }
            res
        };

        let run_compact = |pending_ends: &mut Vec<TwoPhaseJournalRecord>,
                           end_deadline: &mut Option<std::time::Instant>,
                           active: &mut BTreeMap<String, TwoPhaseJournalRecord>,
                           poisoned: &mut bool|
         -> std::io::Result<()> {
            if *poisoned {
                return Err(std::io::Error::other(
                    "2PC journal writer saw prior I/O error; refusing compaction",
                ));
            }
            let pending_end_ids: HashSet<&str> =
                pending_ends.iter().map(|r| r.tx_id.as_str()).collect();
            let open_records: Vec<TwoPhaseJournalRecord> = active
                .values()
                .filter(|r| !pending_end_ids.contains(r.tx_id.as_str()))
                .cloned()
                .collect();
            let res = self.compact_with_open(&open_records);
            match &res {
                Ok(()) => {
                    for id in pending_end_ids {
                        active.remove(id);
                    }
                    pending_ends.clear();
                    *end_deadline = None;
                }
                Err(_) => {
                    *poisoned = true;
                }
            }
            res
        };

        loop {
            let cmd = if let Some(deadline) = end_deadline {
                let now = std::time::Instant::now();
                if now >= deadline {
                    let _ = flush_ends(
                        &mut pending_ends,
                        &mut end_deadline,
                        &mut active,
                        &mut poisoned,
                    );
                    continue;
                }
                match rx.recv_timeout(deadline - now) {
                    Ok(c) => c,
                    Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {
                        let _ = flush_ends(
                            &mut pending_ends,
                            &mut end_deadline,
                            &mut active,
                            &mut poisoned,
                        );
                        continue;
                    }
                    Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => {
                        let _ = flush_ends(
                            &mut pending_ends,
                            &mut end_deadline,
                            &mut active,
                            &mut poisoned,
                        );
                        break;
                    }
                }
            } else {
                match rx.recv() {
                    Ok(c) => c,
                    Err(_) => {
                        let _ = flush_ends(
                            &mut pending_ends,
                            &mut end_deadline,
                            &mut active,
                            &mut poisoned,
                        );
                        break;
                    }
                }
            };

            match cmd {
                JournalCmd::Shutdown => {
                    let _ = flush_ends(
                        &mut pending_ends,
                        &mut end_deadline,
                        &mut active,
                        &mut poisoned,
                    );
                    break;
                }
                JournalCmd::SeedAdopted { records, reply } => {
                    for rec in records {
                        active.insert(rec.tx_id.clone(), rec);
                    }
                    let _ = reply.send(());
                }
                JournalCmd::FlushNow { reply } => {
                    let res = flush_ends(
                        &mut pending_ends,
                        &mut end_deadline,
                        &mut active,
                        &mut poisoned,
                    );
                    let _ = reply.send(res);
                }
                JournalCmd::EndRecord { rec } => {
                    if !batching || self.cfg.end_record_flush_ms == 0 {
                        let batch = [rec];
                        let res = self.flush_batch(&batch);
                        apply_flushed(&batch, &res, &mut active, &mut poisoned);
                    } else {
                        pending_ends.push(rec);
                        if end_deadline.is_none() {
                            end_deadline = Some(std::time::Instant::now() + end_flush_timeout);
                        }
                        if pending_ends.len() >= max_batch {
                            let _ = flush_ends(
                                &mut pending_ends,
                                &mut end_deadline,
                                &mut active,
                                &mut poisoned,
                            );
                        }
                    }
                }
                JournalCmd::Compact { reply } => {
                    let res = run_compact(
                        &mut pending_ends,
                        &mut end_deadline,
                        &mut active,
                        &mut poisoned,
                    );
                    let _ = reply.send(res);
                }
                JournalCmd::Durable { rec, reply } => {
                    let mut durable_recs = Vec::with_capacity(max_batch.min(16));
                    let mut waiters = Vec::with_capacity(max_batch.min(16));
                    let mut trailing_cmds: Vec<JournalCmd> = Vec::new();
                    durable_recs.push(rec);
                    waiters.push(reply);

                    if batching && durable_recs.len() < max_batch {
                        let deadline = std::time::Instant::now() + delay;
                        while durable_recs.len() < max_batch {
                            match rx.try_recv() {
                                Ok(JournalCmd::Durable { rec, reply }) => {
                                    durable_recs.push(rec);
                                    waiters.push(reply);
                                }
                                Ok(JournalCmd::EndRecord { rec }) => {
                                    pending_ends.push(rec);
                                }
                                Ok(other) => {
                                    trailing_cmds.push(other);
                                    break;
                                }
                                Err(std::sync::mpsc::TryRecvError::Empty) => {
                                    if delay.is_zero() {
                                        break;
                                    }
                                    let now = std::time::Instant::now();
                                    if now >= deadline {
                                        break;
                                    }
                                    match rx.recv_timeout(deadline - now) {
                                        Ok(JournalCmd::Durable { rec, reply }) => {
                                            durable_recs.push(rec);
                                            waiters.push(reply);
                                        }
                                        Ok(JournalCmd::EndRecord { rec }) => {
                                            pending_ends.push(rec);
                                        }
                                        Ok(other) => {
                                            trailing_cmds.push(other);
                                            break;
                                        }
                                        Err(_) => break,
                                    }
                                }
                                Err(std::sync::mpsc::TryRecvError::Disconnected) => break,
                            }
                        }
                    }

                    // Piggyback any pending Completed / RolledBack records into this fsync.
                    let mut all_recs = std::mem::take(&mut pending_ends);
                    end_deadline = None;
                    let ends_len = all_recs.len();
                    all_recs.append(&mut durable_recs);

                    let res = self.flush_batch(&all_recs);
                    apply_flushed(&all_recs, &res, &mut active, &mut poisoned);
                    match &res {
                        Ok(()) => {
                            for w in waiters {
                                w.send(Ok(()));
                            }
                        }
                        Err(e) => {
                            // Propagate failure to every waiter in this batch (Row 9).
                            let _ = ends_len;
                            for w in waiters {
                                w.send(Err(clone_io_err(e)));
                            }
                        }
                    }

                    for extra in trailing_cmds {
                        match extra {
                            JournalCmd::Shutdown => {
                                let _ = flush_ends(
                                    &mut pending_ends,
                                    &mut end_deadline,
                                    &mut active,
                                    &mut poisoned,
                                );
                                return;
                            }
                            JournalCmd::SeedAdopted { records, reply } => {
                                for rec in records {
                                    active.insert(rec.tx_id.clone(), rec);
                                }
                                let _ = reply.send(());
                            }
                            JournalCmd::FlushNow { reply } => {
                                let r = flush_ends(
                                    &mut pending_ends,
                                    &mut end_deadline,
                                    &mut active,
                                    &mut poisoned,
                                );
                                let _ = reply.send(r);
                            }
                            JournalCmd::Compact { reply } => {
                                let r = run_compact(
                                    &mut pending_ends,
                                    &mut end_deadline,
                                    &mut active,
                                    &mut poisoned,
                                );
                                let _ = reply.send(r);
                            }
                            JournalCmd::EndRecord { rec } => pending_ends.push(rec),
                            JournalCmd::Durable { rec, reply } => {
                                let batch = [rec];
                                let r = self.flush_batch(&batch);
                                apply_flushed(&batch, &r, &mut active, &mut poisoned);
                                reply.send(r);
                            }
                        }
                    }
                }
            }
        }
    }

    fn seed_adopted(&self, records: Vec<TwoPhaseJournalRecord>) -> std::io::Result<()> {
        if records.is_empty() {
            return Ok(());
        }
        let tx = self.tx.lock().clone();
        let Some(tx) = tx else {
            return Err(std::io::Error::new(
                std::io::ErrorKind::BrokenPipe,
                "2PC journal writer stopped",
            ));
        };
        let (rtx, rrx) = std::sync::mpsc::sync_channel(1);
        tx.send(JournalCmd::SeedAdopted {
            records,
            reply: rtx,
        })
        .map_err(|_| {
            std::io::Error::new(std::io::ErrorKind::BrokenPipe, "2PC journal writer stopped")
        })?;
        rrx.recv().map_err(|_| {
            std::io::Error::new(
                std::io::ErrorKind::BrokenPipe,
                "2PC journal writer dropped reply",
            )
        })
    }

    fn append_fsync(&self, rec: &TwoPhaseJournalRecord) -> std::io::Result<()> {
        let tx = self.tx.lock().clone();
        let Some(tx) = tx else {
            return Err(std::io::Error::new(
                std::io::ErrorKind::BrokenPipe,
                "2PC journal writer stopped",
            ));
        };
        let (rtx, rrx) = std::sync::mpsc::sync_channel(1);
        tx.try_send(JournalCmd::Durable {
            rec: rec.clone(),
            reply: DurableReply::Sync(rtx),
        })
        .map_err(|e| match e {
            std::sync::mpsc::TrySendError::Full(_) => std::io::Error::new(
                std::io::ErrorKind::WouldBlock,
                "2PC journal group-commit queue full",
            ),
            std::sync::mpsc::TrySendError::Disconnected(_) => {
                std::io::Error::new(std::io::ErrorKind::BrokenPipe, "2PC journal writer stopped")
            }
        })?;
        rrx.recv().map_err(|_| {
            std::io::Error::new(
                std::io::ErrorKind::BrokenPipe,
                "2PC journal writer dropped reply",
            )
        })?
    }

    async fn append_fsync_async(&self, rec: TwoPhaseJournalRecord) -> std::io::Result<()> {
        let tx = self.tx.lock().clone();
        let Some(tx) = tx else {
            return Err(std::io::Error::new(
                std::io::ErrorKind::BrokenPipe,
                "2PC journal writer stopped",
            ));
        };
        let (rtx, rrx) = tokio::sync::oneshot::channel();
        tx.try_send(JournalCmd::Durable {
            rec,
            reply: DurableReply::Async(rtx),
        })
        .map_err(|e| match e {
            std::sync::mpsc::TrySendError::Full(_) => std::io::Error::new(
                std::io::ErrorKind::WouldBlock,
                "2PC journal group-commit queue full",
            ),
            std::sync::mpsc::TrySendError::Disconnected(_) => {
                std::io::Error::new(std::io::ErrorKind::BrokenPipe, "2PC journal writer stopped")
            }
        })?;
        rrx.await.map_err(|_| {
            std::io::Error::new(
                std::io::ErrorKind::BrokenPipe,
                "2PC journal writer dropped reply",
            )
        })?
    }

    fn enqueue_end_record(&self, rec: TwoPhaseJournalRecord) {
        let tx = self.tx.lock().clone();
        if let Some(tx) = tx {
            if let Err(e) = tx.try_send(JournalCmd::EndRecord { rec }) {
                tracing::warn!(
                    path = %self.path.display(),
                    error = %e,
                    "cannot enqueue 2PC end record; recovery will resolve on next restart"
                );
            }
        }
    }

    fn flush_now(&self) -> std::io::Result<()> {
        let tx = self.tx.lock().clone();
        let Some(tx) = tx else {
            return Ok(());
        };
        let (rtx, rrx) = std::sync::mpsc::sync_channel(1);
        tx.send(JournalCmd::FlushNow { reply: rtx }).map_err(|_| {
            std::io::Error::new(std::io::ErrorKind::BrokenPipe, "2PC journal writer stopped")
        })?;
        rrx.recv().map_err(|_| {
            std::io::Error::new(
                std::io::ErrorKind::BrokenPipe,
                "2PC journal writer dropped reply",
            )
        })?
    }

    async fn compact_async(&self) -> std::io::Result<()> {
        let tx = self.tx.lock().clone();
        let Some(tx) = tx else {
            return Ok(());
        };
        let (rtx, rrx) = tokio::sync::oneshot::channel();
        match tx.try_send(JournalCmd::Compact { reply: rtx }) {
            Ok(()) => {}
            Err(std::sync::mpsc::TrySendError::Full(_)) => {
                // Skip without blocking a Tokio worker; the next completion retries.
                return Ok(());
            }
            Err(std::sync::mpsc::TrySendError::Disconnected(_)) => {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::BrokenPipe,
                    "2PC journal writer stopped",
                ));
            }
        }
        rrx.await.map_err(|_| {
            std::io::Error::new(
                std::io::ErrorKind::BrokenPipe,
                "2PC journal writer dropped reply",
            )
        })?
    }

    /// Atomically replace the completed log with an empty file while the
    /// caller holds the exclusive directory owner lock and knows zero
    /// transactions are open and the prior log read cleanly to EOF.
    /// Propagates parent directory `open` / `sync_all` errors so the caller
    /// refuses new cross-shard commits until directory durability succeeds.
    fn compact_empty(&self) -> std::io::Result<()> {
        let meta = match std::fs::metadata(&self.path) {
            Ok(m) => m,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
            Err(e) => return Err(e),
        };
        if meta.len() == 0 {
            *self.whole_lines.lock() = true;
            return Ok(());
        }
        self.compact_with_open(&[])
    }
}

impl Drop for CoordLogWriter {
    fn drop(&mut self) {
        if let Some(tx) = self.tx.lock().take() {
            let _ = tx.send(JournalCmd::Shutdown);
        }
        if let Some(handle) = self.worker.lock().take() {
            let _ = handle.join();
        }
    }
}

/// Append-only CRC32-checksummed, `fsync`-enforced 2PC coordinator log.
pub struct TwoPhaseCoordinator {
    log_path: Option<PathBuf>,
    log_writer: Option<Arc<CoordLogWriter>>,
    tx_seq: AtomicU64,
    /// Transactions without an end: those being committed now, and those that
    /// recovery has to finish.
    open: parking_lot::Mutex<BTreeMap<String, OpenTransaction>>,
    /// The locked lock file of the log directory ([`Self::adopt_log`]).
    log_owner: parking_lot::Mutex<Option<File>>,
    /// Set when reading the journal or syncing its parent directory fails;
    /// `begin_async` refuses all new cross-shard commits while `Some`.
    journal_unhealthy: parking_lot::Mutex<Option<String>>,
    /// Set when `adopt_log` encountered damaged or torn lines so runtime
    /// compaction never discards forensic history.
    had_damaged_lines_on_adopt: std::sync::atomic::AtomicBool,
    /// TLS server names that differ from the host, by `host:port`
    /// (`[[nodes]] tls_sni`).
    tls_names: parking_lot::RwLock<HashMap<String, String>>,
}

impl TwoPhaseCoordinator {
    pub fn new(journal_dir: Option<&Path>) -> std::io::Result<Self> {
        Self::with_config(journal_dir, CoordLogConfig::default())
    }

    pub(crate) fn with_config(
        journal_dir: Option<&Path>,
        cfg: CoordLogConfig,
    ) -> std::io::Result<Self> {
        let log_path = if let Some(dir) = journal_dir {
            std::fs::create_dir_all(dir)?;
            Some(dir.join("hdb_2pc_coordinator.log"))
        } else {
            None
        };
        let log_writer = match log_path.as_ref() {
            Some(p) => Some(CoordLogWriter::spawn(p.clone(), cfg)?),
            None => None,
        };
        Ok(Self {
            log_path,
            log_writer,
            tx_seq: AtomicU64::new(1),
            open: parking_lot::Mutex::new(BTreeMap::new()),
            log_owner: parking_lot::Mutex::new(None),
            journal_unhealthy: parking_lot::Mutex::new(None),
            had_damaged_lines_on_adopt: std::sync::atomic::AtomicBool::new(false),
            tls_names: parking_lot::RwLock::new(HashMap::new()),
        })
    }

    /// Transactions that are neither finished nor being committed: a crash or
    /// a lost shard left them for [`Self::recover_in_doubt`].
    pub fn in_doubt_count(&self) -> u64 {
        self.open.lock().values().filter(|t| !t.running).count() as u64
    }

    /// Whether [`Self::recover_in_doubt`] has anything to do: a transaction in
    /// doubt, or a log that this process has not taken over yet.
    pub(crate) fn recovery_pending(&self) -> bool {
        (self.log_path.is_some() && self.log_owner.lock().is_none()) || self.in_doubt_count() > 0
    }

    /// Set the TLS server names to verify, by `host:port`, where they differ
    /// from the host.
    pub(crate) fn set_tls_names(&self, names: HashMap<String, String>) {
        *self.tls_names.write() = names;
    }

    async fn connect(&self, cfg: &BackendConfig) -> BackendResult<BackendClient> {
        let name = self.tls_names.read().get(&cfg.address()).cloned();
        BackendClient::connect_with_sni(cfg, name.as_deref()).await
    }

    pub fn next_tx_id(&self) -> String {
        let seq = self.tx_seq.fetch_add(1, Ordering::AcqRel);
        let id = uuid::Uuid::new_v4().simple().to_string();
        format!("hdb2pc_{seq}_{}", &id[..12])
    }

    /// Start a cross-shard transaction over `participants` (shard id, and how
    /// to reach it): name each part and log it as `Preparing` on Tokio's
    /// blocking pool so sibling sessions pinned to a `thread_per_core` worker
    /// thread are never stalled during 2PC journal durability flushes. Fails
    /// when the log cannot be written, since recovery would not know the
    /// transaction.
    pub(crate) async fn begin_async(
        &self,
        participants: Vec<(String, BackendConfig)>,
    ) -> std::io::Result<CommittingTransaction<'_>> {
        if let Some(reason) = self.journal_unhealthy.lock().clone() {
            return Err(std::io::Error::other(reason));
        }
        let tx_id = self.next_tx_id();
        let (named, logins): (Vec<_>, Vec<_>) = participants
            .into_iter()
            .enumerate()
            .map(|(i, (shard, login))| ((shard, format!("{tx_id}_{i}")), login))
            .unzip();
        let mut tx = CommittingTransaction {
            coord: self,
            record: TwoPhaseJournalRecord {
                tx_id: tx_id.clone(),
                state: TwoPhaseRecordState::Preparing,
                participants: named,
            },
            logins: Arc::new(logins),
            ended: false,
        };
        self.open.lock().insert(
            tx_id.clone(),
            OpenTransaction {
                record: tx.record.clone(),
                logins: tx.logins.clone(),
                running: true,
                preparing: None,
            },
        );
        if let Err(e) = self.append_fsync_async(tx.record.clone()).await {
            tx.ended = true;
            self.open.lock().remove(&tx_id);
            return Err(e);
        }
        Ok(tx)
    }

    pub fn append_fsync(&self, rec: &TwoPhaseJournalRecord) -> std::io::Result<()> {
        let Some(writer) = &self.log_writer else {
            return Ok(());
        };
        writer.append_fsync(rec)
    }

    /// Flush via the dedicated group-commit journal writer thread so sibling
    /// async workers never stall during 2PC durability flushes.
    pub(crate) async fn append_fsync_async(
        &self,
        rec: TwoPhaseJournalRecord,
    ) -> std::io::Result<()> {
        let Some(writer) = self.log_writer.clone() else {
            return Ok(());
        };
        writer.append_fsync_async(rec).await
    }

    /// Replay the durable coordinator log on startup to compute the latest state per `tx_id`.
    /// Flushes any buffered end records first and acquires the coordinator file lock before reading.
    pub fn load_latest_states(&self) -> std::io::Result<BTreeMap<String, TwoPhaseJournalRecord>> {
        if let Some(writer) = &self.log_writer {
            writer.flush_now()?;
        }
        let mut latest = BTreeMap::new();
        self.read_log(|rec| {
            latest.insert(rec.tx_id.clone(), rec);
        })?;
        Ok(latest)
    }

    /// The transactions of the log that have no end record. Caller must hold
    /// `self.log_owner` (`owns_lock_file = true` when the exclusive owner lock is held).
    fn load_unfinished_locked(
        &self,
        owns_lock_file: bool,
    ) -> std::io::Result<(Vec<TwoPhaseJournalRecord>, ReadLogReport)> {
        let mut open = BTreeMap::new();
        let report = self.read_log_locked(owns_lock_file, |rec| match rec.state {
            TwoPhaseRecordState::Preparing | TwoPhaseRecordState::Committing => {
                open.insert(rec.tx_id.clone(), rec);
            }
            TwoPhaseRecordState::Completed | TwoPhaseRecordState::RolledBack => {
                open.remove(&rec.tx_id);
            }
        })?;
        Ok((open.into_values().collect(), report))
    }

    /// Pass every intact record of the log to `each`, oldest first, acquiring
    /// the coordinator lock file (shared, non-blocking when not already owned)
    /// and the log file's shared `flock` before reading.
    ///
    /// Lock order everywhere is strictly: `log_owner` -> `write_lock` -> log `flock`.
    fn read_log(&self, each: impl FnMut(TwoPhaseJournalRecord)) -> std::io::Result<()> {
        let owner = self.log_owner.lock();
        let _ = self.read_log_locked(owner.is_some(), each)?;
        Ok(())
    }

    fn read_log_locked(
        &self,
        owns_lock_file: bool,
        each: impl FnMut(TwoPhaseJournalRecord),
    ) -> std::io::Result<ReadLogReport> {
        let Some(path) = &self.log_path else {
            return Ok(ReadLogReport {
                clean_eof: true,
                damaged_lines: 0,
                torn_tail: false,
            });
        };
        let _whole_lines = self.log_writer.as_ref().map(|w| w.whole_lines.lock());
        let _owner_shared = if !owns_lock_file {
            let lock_path = path.with_extension("lock");
            match File::open(&lock_path) {
                Ok(lf) => {
                    #[cfg(unix)]
                    match rustix::fs::flock(&lf, rustix::fs::FlockOperation::NonBlockingLockShared)
                    {
                        Ok(()) => {}
                        Err(rustix::io::Errno::WOULDBLOCK) => {
                            return Err(std::io::Error::new(
                                std::io::ErrorKind::WouldBlock,
                                format!(
                                    "another process holds the exclusive lock on {}; refusing unlocked read of 2PC log",
                                    lock_path.display()
                                ),
                            ));
                        }
                        Err(e) => tracing::warn!(
                            path = %lock_path.display(),
                            error = %e,
                            "cannot acquire shared flock on 2PC lock file before read"
                        ),
                    }
                    Some(lf)
                }
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
                Err(e) => return Err(e),
            }
        } else {
            None
        };
        let file = match File::open(path) {
            Ok(file) => file,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                return Ok(ReadLogReport {
                    clean_eof: true,
                    damaged_lines: 0,
                    torn_tail: false,
                });
            }
            Err(e) => return Err(e),
        };
        #[cfg(unix)]
        if let Err(e) = rustix::fs::flock(&file, rustix::fs::FlockOperation::LockShared) {
            tracing::warn!(
                path = %path.display(),
                error = %e,
                "cannot acquire shared flock on 2PC coordinator log before read"
            );
        }
        #[cfg(test)]
        let mut reader = BufReader::new(TestFailingReader {
            inner: file,
            remaining: self
                .log_writer
                .as_ref()
                .and_then(|w| *w.fail_read_after_bytes.lock()),
        });
        #[cfg(not(test))]
        let mut reader = BufReader::new(file);
        read_log_from_reader(&mut reader, each)
    }

    /// Execute per-shard SQL statements under 2PC (`PREPARE TRANSACTION` -> `fsync` log -> `COMMIT PREPARED`),
    /// or parallel transactional 1PC when `participants.len() == 1 || !two_phase`.
    /// Returns affected command rows summed across shards when applicable.
    pub async fn execute_2pc(
        &self,
        participants: Vec<(String, BackendConfig, Vec<String>)>,
        two_phase: bool,
        fault: TwoPhaseFaultPoint,
    ) -> Result<u64, (Option<&'static str>, String)> {
        self.execute_on_shards(participants, two_phase, fault)
            .await
            .map_err(with_static_sqlstate)
    }

    /// [`Self::execute_2pc`] with the SQLSTATE exactly as the shard sent it.
    pub(crate) async fn execute_on_shards(
        &self,
        participants: Vec<(String, BackendConfig, Vec<String>)>,
        two_phase: bool,
        fault: TwoPhaseFaultPoint,
    ) -> Result<u64, ShardFailure> {
        let param_parts = participants
            .into_iter()
            .map(|(sid, cfg, stmts)| {
                (
                    sid,
                    cfg,
                    stmts.into_iter().map(ShardParamStmt::plain).collect(),
                )
            })
            .collect();
        self.execute_on_shards_detailed(param_parts, two_phase, false, fault)
            .await
            .map(|o| o.total_rows)
    }

    /// Execute SQL statements (with optional raw binary/text bind parameters) across shards,
    /// returning aggregated `RETURNING` wire frames and row counts only after commit completes.
    ///
    /// - When `is_reference` is `true`, affected row counts and `RETURNING` rows are taken
    ///   from the first shard only rather than summed/concatenated across replicas.
    /// - When `two_phase` is `false` and multiple shards participate in transactional work,
    ///   all shards execute inside `BEGIN` behind a coordinator barrier: if any shard fails,
    ///   all shards are rolled back instead of leaving partial writes committed.
    pub(crate) async fn execute_on_shards_detailed(
        &self,
        participants: Vec<(String, BackendConfig, Vec<ShardParamStmt>)>,
        two_phase: bool,
        is_reference: bool,
        fault: TwoPhaseFaultPoint,
    ) -> Result<ShardWriteOutcome, ShardFailure> {
        if participants.is_empty() {
            return Ok(ShardWriteOutcome::default());
        }
        // Single-shard or non-2PC path.
        if participants.len() == 1 || !two_phase {
            let use_barrier = participants.len() > 1
                && !participants
                    .iter()
                    .any(|(_, _, stmts)| is_non_tx_ddl(stmts));
            let shards: Vec<String> = participants.iter().map(|(s, _, _)| s.clone()).collect();
            let futs: Vec<_> = participants
                .into_iter()
                .map(|(sid, cfg, stmts)| {
                    execute_one_phase_participant(self, sid, cfg, stmts, use_barrier)
                })
                .collect();
            let mut merged = ShardWriteOutcome::default();
            let mut committed = Vec::new();
            let mut open_clients: Vec<(String, BackendClient)> = Vec::new();
            let mut failed: Option<ShardFailure> = None;
            for (pos, (shard, outcome)) in shards
                .into_iter()
                .zip(join_all_futures(futs).await)
                .enumerate()
            {
                match outcome {
                    Ok((part, maybe_cli)) => {
                        let parsed = ParsedWireWrite {
                            rows: part.total_rows,
                            command_tag: part.command_tag,
                            row_description: part.row_description,
                            data_rows: part.data_rows,
                            error: None,
                        };
                        merge_shard_write_outcome(&mut merged, parsed, pos, is_reference);
                        if let Some(cli) = maybe_cli {
                            open_clients.push((shard, cli));
                        } else {
                            committed.push(shard);
                        }
                    }
                    Err(e) => {
                        let unknown = |f: &ShardFailure| f.0.as_deref() == Some("08007");
                        if failed.as_ref().is_none_or(|f| unknown(&e) && !unknown(f)) {
                            failed = Some(e);
                        }
                    }
                }
            }
            if use_barrier {
                if let Some((code, message)) = failed {
                    let rb_futs: Vec<_> = open_clients
                        .into_iter()
                        .map(|(_, mut cli)| async move {
                            let _ = cli.simple_query("ROLLBACK").await;
                            cli.close().await;
                        })
                        .collect();
                    let _ = join_all_futures(rb_futs).await;
                    return Err((code, message));
                }
                let commit_shards: Vec<String> =
                    open_clients.iter().map(|(s, _)| s.clone()).collect();
                let commit_futs: Vec<_> = open_clients
                    .into_iter()
                    .map(|(sid, mut cli)| async move {
                        let res = cli.simple_query("COMMIT").await;
                        if let Err(e) = res {
                            let answered = cli.last_error_sqlstate().is_some();
                            let code = answered_or(&cli, "08007");
                            let _ = cli.simple_query("ROLLBACK").await;
                            cli.close().await;
                            let msg = if answered {
                                format!("shard {sid} COMMIT error: {e}")
                            } else {
                                outcome_unknown(&sid, e)
                            };
                            Err((code, msg))
                        } else {
                            cli.close().await;
                            Ok(())
                        }
                    })
                    .collect();
                for (sid, res) in commit_shards
                    .into_iter()
                    .zip(join_all_futures(commit_futs).await)
                {
                    match res {
                        Ok(()) => committed.push(sid),
                        Err(e) => {
                            let unknown = |f: &ShardFailure| f.0.as_deref() == Some("08007");
                            if failed.as_ref().is_none_or(|f| unknown(&e) && !unknown(f)) {
                                failed = Some(e);
                            }
                        }
                    }
                }
            }
            return match failed {
                None => Ok(merged),
                Some((code, message)) => Err((code, with_stored_parts(message, &committed))),
            };
        }

        let mut tx = self
            .begin_async(
                participants
                    .iter()
                    .map(|(sid, cfg, _)| (sid.clone(), cfg.clone()))
                    .collect(),
            )
            .await
            .map_err(log_write_error)?;

        let mut merged = ShardWriteOutcome::default();
        let mut prepared_conns: Vec<Option<BackendClient>> = Vec::with_capacity(participants.len());
        for (i, (sid, cfg, stmts)) in participants.iter().enumerate() {
            match self.prepare_detailed(sid, cfg, stmts, tx.gid(i)).await {
                Ok((part, cli)) => {
                    let parsed = ParsedWireWrite {
                        rows: part.total_rows,
                        command_tag: part.command_tag,
                        row_description: part.row_description,
                        data_rows: part.data_rows,
                        error: None,
                    };
                    merge_shard_write_outcome(&mut merged, parsed, i, is_reference);
                    prepared_conns.push(Some(cli));
                }
                Err(e) => return Err(tx.undo_with_conns(i, e, prepared_conns).await),
            }
        }

        if fault == TwoPhaseFaultPoint::CrashAfterPrepareBeforeLog {
            drop(prepared_conns);
            return Err((
                Some("58000".to_string()),
                format!(
                    "injected fault after PREPARE before WAL log ({})",
                    tx.record.tx_id
                ),
            ));
        }

        if let Err(err) = tx.decide_commit_async().await {
            return match err {
                DecideCommitError::Aborted(e) => {
                    let (code, message) = log_write_error(e);
                    let why = NotPrepared::refused(code.as_deref(), message);
                    Err(tx
                        .undo_with_conns(participants.len(), why, prepared_conns)
                        .await)
                }
                DecideCommitError::Uncertain(e) => {
                    drop(prepared_conns);
                    Err((
                        Some("08007".to_string()),
                        format!(
                            "cross-shard transaction {} outcome unknown: failed to persist commit \
                             decision ({e}); prepared transactions remain in doubt for recovery",
                            tx.record.tx_id
                        ),
                    ))
                }
            };
        }

        if fault == TwoPhaseFaultPoint::CrashAfterLogBeforeCommit {
            drop(prepared_conns);
            return Err((
                Some("58000".to_string()),
                format!(
                    "injected fault after COMMITTING fsync before COMMIT PREPARED ({})",
                    tx.record.tx_id
                ),
            ));
        }

        tx.commit_with_conns(participants.len(), prepared_conns)
            .await?;
        Ok(merged)
    }

    /// Run `stmts` on one shard in a transaction and prepare it as `gid`,
    /// capturing optional `RETURNING` wire frames and returning the open authenticated client.
    async fn prepare_detailed(
        &self,
        sid: &str,
        cfg: &BackendConfig,
        stmts: &[ShardParamStmt],
        gid: &str,
    ) -> Result<(ShardWriteOutcome, BackendClient), NotPrepared> {
        let mut cli = self.connect(cfg).await.map_err(|e| {
            NotPrepared::refused(Some("08006"), format!("2PC shard {sid} connect error: {e}"))
        })?;
        // Dropped on an error below, the connection takes its open
        // transaction with it.
        if let Err(e) = cli.simple_query("BEGIN").await {
            return Err(NotPrepared::refused(
                Some("08006"),
                format!("2PC shard {sid} BEGIN failed: {e}"),
            ));
        }
        let mut outcome = ShardWriteOutcome::default();
        for stmt in stmts {
            match run_shard_param_stmt(&mut cli, stmt).await {
                Ok(parsed) => {
                    if let Some((code, msg)) = parsed.error {
                        let _ = cli.simple_query("ROLLBACK").await;
                        cli.close().await;
                        return Err(NotPrepared::refused(
                            code.as_deref().or(Some("08006")),
                            format!("2PC shard {sid} error: {msg}"),
                        ));
                    }
                    outcome.total_rows = outcome.total_rows.saturating_add(parsed.rows);
                    if parsed.command_tag.is_some() {
                        outcome.command_tag = parsed.command_tag;
                    }
                    if outcome.row_description.is_none() {
                        outcome.row_description = parsed.row_description;
                    }
                    outcome.data_rows.extend(parsed.data_rows);
                }
                Err((code, msg)) => {
                    let _ = cli.simple_query("ROLLBACK").await;
                    cli.close().await;
                    return Err(NotPrepared::refused(
                        code.as_deref().or(Some("08006")),
                        format!("2PC shard {sid} error: {msg}"),
                    ));
                }
            }
        }
        match prepare_transaction(&mut cli, sid, gid).await {
            Ok(()) => Ok((outcome, cli)),
            Err(e) => {
                cli.close().await;
                Err(e)
            }
        }
    }

    /// End the prepared transaction `gid` on its shard.
    async fn end_prepared(
        &self,
        sid: &str,
        cfg: &BackendConfig,
        gid: &str,
        commit: bool,
    ) -> Result<EndedPrepared, String> {
        let mut cli = self
            .connect(cfg)
            .await
            .map_err(|e| format!("shard {sid} cannot be reached to finish '{gid}': {e}"))?;
        let ended = end_prepared_on(&mut cli, sid, gid, commit).await;
        cli.close().await;
        ended
    }

    /// Finish the transactions that lost a shard or their session between
    /// `PREPARE TRANSACTION` and the end: `COMMIT PREPARED` where the commit
    /// was decided, else `ROLLBACK PREPARED`. This covers the transactions of
    /// this process and, once the process that wrote the log before is gone,
    /// those its log leaves open; they are looked up in `pg_prepared_xacts`
    /// of `shard_cfgs`.
    ///
    /// Other prepared transactions are left alone, whatever their name: they
    /// belong to another proxy, whose decision is not known here.
    ///
    /// Returns how many prepared transactions were ended, or what is still in
    /// the way; a later call goes on from there.
    pub async fn recover_in_doubt(
        &self,
        shard_cfgs: &[(String, BackendConfig)],
    ) -> Result<usize, String> {
        let mut problems = Vec::new();
        let mut ended = self.finish_own(&mut problems).await;
        if let Err(e) = self.adopt_log() {
            problems.push(e);
        }
        ended += self.finish_from_log(shard_cfgs, &mut problems).await;
        if problems.is_empty() {
            Ok(ended)
        } else {
            Err(problems.join("; "))
        }
    }

    /// Finish what this process left in doubt, with the logins that prepared it.
    async fn finish_own(&self, problems: &mut Vec<String>) -> usize {
        let left: Vec<_> = self
            .open
            .lock()
            .values()
            .filter(|t| !t.running && !t.logins.is_empty())
            .map(|t| (t.record.clone(), t.logins.clone(), t.preparing.clone()))
            .collect();
        let mut ended = 0;
        for (record, logins, preparing) in left {
            let mut open = false;
            let ends = self.end_parts(&record, &logins).await;
            for (end, (sid, gid)) in ends.into_iter().zip(&record.participants) {
                match end {
                    Ok(EndedPrepared::Now) => ended += 1,
                    Ok(EndedPrepared::Gone) if record.state == TwoPhaseRecordState::Committing => {
                        tracing::warn!(
                            shard = %sid,
                            transaction = %gid,
                            "a part that must commit is not prepared any more: an earlier COMMIT \
                             PREPARED ended it unless the shard lost it; check its data"
                        );
                    }
                    Ok(EndedPrepared::Gone) => {
                        match preparing.as_ref().filter(|(known, _)| known == gid) {
                            Some((_, since)) if since.elapsed() < LOOK_FOR_UNANSWERED => {
                                open = true;
                                problems.push(format!(
                                    "shard {sid} did not answer PREPARE TRANSACTION '{gid}' and \
                                     may still prepare it"
                                ));
                            }
                            Some(_) => tracing::warn!(
                                shard = %sid,
                                transaction = %gid,
                                "gave up looking for a part whose PREPARE TRANSACTION got no \
                                 answer; if pg_prepared_xacts lists it later, roll it back there"
                            ),
                            None => {}
                        }
                    }
                    Err(e) => {
                        open = true;
                        problems.push(e);
                    }
                }
            }
            if !open {
                self.record_end_async(record).await;
            }
        }
        ended
    }

    /// End every part of `record`, as decided, on a connection of its own.
    async fn end_parts(
        &self,
        record: &TwoPhaseJournalRecord,
        logins: &[BackendConfig],
    ) -> Vec<Result<EndedPrepared, String>> {
        let commit = record.state == TwoPhaseRecordState::Committing;
        join_all_futures(
            record
                .participants
                .iter()
                .zip(logins)
                .map(|((sid, gid), cfg)| self.end_prepared(sid, cfg, gid, commit))
                .collect(),
        )
        .await
    }

    /// Finish the transactions that the log of an earlier process leaves open.
    async fn finish_from_log(
        &self,
        shard_cfgs: &[(String, BackendConfig)],
        problems: &mut Vec<String>,
    ) -> usize {
        let left: Vec<TwoPhaseJournalRecord> = self
            .open
            .lock()
            .values()
            .filter(|t| !t.running && t.logins.is_empty())
            .map(|t| t.record.clone())
            .collect();
        if left.is_empty() {
            return 0;
        }
        let mut decisions: HashMap<&str, bool> = HashMap::new();
        for record in &left {
            let commit = record.state == TwoPhaseRecordState::Committing;
            for (_, gid) in &record.participants {
                decisions.insert(gid, commit);
            }
        }
        let mut ended = 0;
        let mut settled = std::collections::HashSet::new();
        for (sid, cfg) in shard_cfgs {
            match self.finish_on_shard(sid, cfg, &decisions, &mut ended).await {
                Ok(()) => {
                    settled.insert(sid.as_str());
                }
                Err(e) => problems.push(e),
            }
        }
        for record in &left {
            // Ended only when every shard it touched holds nothing of it.
            match record
                .participants
                .iter()
                .find(|(sid, _)| !settled.contains(sid.as_str()))
            {
                None => self.record_end_async(record.clone()).await,
                Some((sid, gid)) if !shard_cfgs.iter().any(|(s, _)| s == sid) => {
                    problems.push(format!(
                        "transaction '{gid}' of the log is on shard {sid}, which is not \
                         configured any more"
                    ));
                }
                Some(_) => {}
            }
        }
        ended
    }

    /// End every prepared transaction of `decisions` that `sid` lists.
    async fn finish_on_shard(
        &self,
        sid: &str,
        cfg: &BackendConfig,
        decisions: &HashMap<&str, bool>,
        ended: &mut usize,
    ) -> Result<(), String> {
        let mut cli = self
            .connect(cfg)
            .await
            .map_err(|e| format!("shard {sid} cannot be reached for recovery: {e}"))?;
        let listed = cli
            .simple_query("SELECT gid, database FROM pg_prepared_xacts WHERE gid LIKE 'hdb2pc_%'")
            .await;
        let rows = match listed {
            Ok(result) => result.rows,
            Err(e) => {
                cli.close().await;
                return Err(format!(
                    "shard {sid} does not list its prepared transactions: {e}"
                ));
            }
        };
        let text = |cell: Option<&crate::backend::TextValue>| match cell {
            Some(crate::backend::TextValue::Text(text)) => Some(text.clone()),
            _ => None,
        };
        let mut problem = None;
        for row in &rows {
            let Some(gid) = text(row.first()) else {
                continue;
            };
            let Some(&commit) = decisions.get(gid.as_str()) else {
                continue;
            };
            // A prepared transaction can only be ended from its own database.
            let elsewhere = text(row.get(1)).filter(|db| cfg.database.as_ref() != Some(db));
            let end = match elsewhere {
                None => end_prepared_on(&mut cli, sid, &gid, commit).await,
                Some(database) => {
                    let mut cfg = cfg.clone();
                    cfg.database = Some(database);
                    self.end_prepared(sid, &cfg, &gid, commit).await
                }
            };
            match end {
                Ok(EndedPrepared::Now) => *ended += 1,
                Ok(EndedPrepared::Gone) => {}
                Err(e) => problem = problem.or(Some(e)),
            }
        }
        cli.close().await;
        problem.map_or(Ok(()), Err)
    }

    /// Enqueue the end record (`Completed` / `RolledBack`) to piggyback on the
    /// next durable group-commit flush (or `end_record_flush_ms` idle timer),
    /// remove the transaction from `self.open`, and trigger runtime atomic
    /// compaction once `journal_compact_threshold_bytes` is reached.
    async fn record_end_async(&self, mut record: TwoPhaseJournalRecord) {
        record.state = if record.state == TwoPhaseRecordState::Committing {
            TwoPhaseRecordState::Completed
        } else {
            TwoPhaseRecordState::RolledBack
        };
        if let Some(writer) = &self.log_writer {
            writer.enqueue_end_record(record.clone());
        }
        self.open.lock().remove(&record.tx_id);
        self.maybe_compact_runtime().await;
    }

    async fn maybe_compact_runtime(&self) {
        let Some(writer) = self.log_writer.clone() else {
            return;
        };
        let threshold = writer.cfg.journal_compact_threshold_bytes;
        if threshold == 0
            || writer.written_bytes.load(Ordering::Relaxed) < threshold
            || self.had_damaged_lines_on_adopt.load(Ordering::Acquire)
            || self.journal_unhealthy.lock().is_some()
        {
            return;
        }
        if writer
            .compaction_in_flight
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return;
        }
        let res = writer.compact_async().await;
        writer.compaction_in_flight.store(false, Ordering::Release);
        if let Err(e) = res {
            let msg = format!(
                "cannot durably compact {} at runtime ({e}); refusing new cross-shard commits",
                writer.path.display()
            );
            tracing::error!(path = %writer.path.display(), error = %e, "{msg}");
            *self.journal_unhealthy.lock() = Some(msg);
        }
    }

    /// Take over the log directory and read the transactions that its log
    /// leaves open. The directory is locked for as long as this process lives:
    /// while another process holds the lock (the old one of a zero-downtime
    /// handoff), the open transactions are being committed there.
    fn adopt_log(&self) -> Result<(), String> {
        let Some(path) = &self.log_path else {
            return Ok(());
        };
        let mut owner = self.log_owner.lock();
        if owner.is_some() {
            return Ok(());
        }
        let lock_path = path.with_extension("lock");
        let file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&lock_path)
            .map_err(|e| format!("cannot open {}: {e}", lock_path.display()))?;
        let mut lock_acquired = false;
        #[cfg(unix)]
        match rustix::fs::flock(&file, rustix::fs::FlockOperation::NonBlockingLockExclusive) {
            Ok(()) => lock_acquired = true,
            Err(rustix::io::Errno::WOULDBLOCK) => {
                return Err(format!(
                    "another process uses {}; the transactions it left open are finished after it \
                     has ended",
                    path.display()
                ));
            }
            Err(e) => tracing::warn!(
                path = %lock_path.display(),
                error = %e,
                "the two-phase commit log cannot be locked: do not share its directory between processes"
            ),
        }
        let (left, report) = match self.load_unfinished_locked(true) {
            Ok(res) => res,
            Err(e) => {
                let msg = format!(
                    "cannot read {}: {e}; refusing new cross-shard commits and keeping journal intact",
                    path.display()
                );
                tracing::error!(path = %path.display(), error = %e, "{msg}");
                *self.journal_unhealthy.lock() = Some(msg.clone());
                return Err(msg);
            }
        };
        if report.damaged_lines > 0 || report.torn_tail {
            self.had_damaged_lines_on_adopt
                .store(true, Ordering::Release);
            tracing::warn!(
                path = %path.display(),
                damaged_lines = report.damaged_lines,
                torn_tail = report.torn_tail,
                "2PC coordinator log contains damaged or incomplete trailing lines; keeping file intact and skipping startup compaction"
            );
        }
        let mut open = self.open.lock();
        let had_no_open = left.is_empty() && open.is_empty();
        if !left.is_empty() {
            if let Some(writer) = &self.log_writer {
                if let Err(e) = writer.seed_adopted(left.clone()) {
                    let msg = format!(
                        "cannot seed adopted open transactions for {}: {e}",
                        path.display()
                    );
                    tracing::error!(path = %path.display(), error = %e, "{msg}");
                    *self.journal_unhealthy.lock() = Some(msg.clone());
                    return Err(msg);
                }
            }
        }
        for record in left {
            open.entry(record.tx_id.clone()).or_insert(OpenTransaction {
                record,
                logins: Arc::default(),
                running: false,
                preparing: None,
            });
        }
        if lock_acquired && had_no_open && report.clean_eof {
            if let Some(writer) = &self.log_writer {
                if let Err(e) = writer.compact_empty() {
                    let msg = format!(
                        "cannot durably compact {} (directory sync failed: {e}); refusing new cross-shard commits",
                        path.display()
                    );
                    tracing::error!(path = %path.display(), error = %e, "{msg}");
                    *self.journal_unhealthy.lock() = Some(msg.clone());
                    return Err(msg);
                }
            }
        }
        *owner = Some(file);
        Ok(())
    }
}

/// Why a shard's part of a transaction is not prepared.
pub(crate) struct NotPrepared {
    sqlstate: Option<String>,
    message: String,
    /// `PREPARE TRANSACTION` was sent and its answer never came, so the part
    /// may be prepared after all.
    unanswered: bool,
}

impl NotPrepared {
    fn refused(sqlstate: Option<&str>, message: String) -> Self {
        Self {
            sqlstate: sqlstate.map(str::to_string),
            message,
            unanswered: false,
        }
    }
}

/// `PREPARE TRANSACTION` on a connection with an open transaction.
async fn prepare_transaction(
    cli: &mut BackendClient,
    sid: &str,
    gid: &str,
) -> Result<(), NotPrepared> {
    match cli
        .simple_query(&format!("PREPARE TRANSACTION {}", quoted(gid)))
        .await
    {
        // PostgreSQL ends an aborted transaction with this tag and no error.
        Ok(res) if res.command_tag == "ROLLBACK" => Err(NotPrepared::refused(
            Some("25P02"),
            format!("2PC PREPARE on {sid}: the transaction was already aborted there"),
        )),
        Ok(_) => Ok(()),
        Err(e) => {
            let answered = cli.last_error_sqlstate().is_some();
            let sqlstate = answered_or(cli, "40001");
            let hint = prepare_hint(sqlstate.as_deref());
            Err(NotPrepared {
                message: format!("2PC PREPARE failed on {sid}: {e}{hint}"),
                sqlstate,
                unanswered: !answered,
            })
        }
    }
}

/// What to add to a refused `PREPARE TRANSACTION`: 55000 is what PostgreSQL
/// answers with its default settings.
pub(crate) fn prepare_hint(sqlstate: Option<&str>) -> &'static str {
    match sqlstate {
        Some("55000") => {
            " (two-phase commit needs max_prepared_transactions above 0 on every PostgreSQL shard)"
        }
        _ => "",
    }
}

async fn end_prepared_on(
    cli: &mut BackendClient,
    sid: &str,
    gid: &str,
    commit: bool,
) -> Result<EndedPrepared, String> {
    let sql = end_prepared_sql(gid, commit);
    match cli.simple_query(&sql).await {
        Ok(_) => Ok(EndedPrepared::Now),
        // undefined_object: no prepared transaction of this name.
        Err(_) if cli.last_error_sqlstate() == Some("42704") => Ok(EndedPrepared::Gone),
        Err(e) => Err(format!("shard {sid} refused {sql}: {e}")),
    }
}

/// The statement that ends the prepared transaction `gid`.
pub(crate) fn end_prepared_sql(gid: &str, commit: bool) -> String {
    let verb = if commit { "COMMIT" } else { "ROLLBACK" };
    format!("{verb} PREPARED {}", quoted(gid))
}

fn quoted(gid: &str) -> String {
    format!("'{}'", gid.replace('\'', "''"))
}

fn log_write_error(e: std::io::Error) -> ShardFailure {
    (
        Some("58000".to_string()),
        format!("the two-phase commit log cannot be written: {e}"),
    )
}

/// Whether the log ends with a complete line (an empty log does).
fn ends_with_line_break(log: &mut File) -> std::io::Result<bool> {
    if log.seek(SeekFrom::End(0))? == 0 {
        return Ok(true);
    }
    log.seek(SeekFrom::End(-1))?;
    let mut last = [0u8; 1];
    log.read_exact(&mut last)?;
    Ok(last == *b"\n")
}

/// A cross-shard transaction that this process is committing. Recovery leaves
/// it alone while this value exists. Dropped without an end, the transaction
/// is in doubt, and recovery finishes it.
pub(crate) struct CommittingTransaction<'a> {
    coord: &'a TwoPhaseCoordinator,
    record: TwoPhaseJournalRecord,
    /// How to reach each participant on a connection of its own.
    logins: Arc<Vec<BackendConfig>>,
    ended: bool,
}

impl CommittingTransaction<'_> {
    pub(crate) fn tx_id(&self) -> &str {
        &self.record.tx_id
    }

    /// The name of the `i`-th participant's prepared transaction.
    pub(crate) fn gid(&self, i: usize) -> &str {
        &self.record.participants[i].1
    }

    /// Async variant of [`Self::decide_commit`] using `spawn_blocking`.
    ///
    /// If persisting `Committing` fails, attempts to append a durable
    /// `Preparing` record to supersede any bytes that may have reached the page
    /// cache. Only when that fallback succeeds is rolling back safe
    /// ([`DecideCommitError::Aborted`]); otherwise returns
    /// [`DecideCommitError::Uncertain`] and marks `self.ended = true` so `Drop`
    /// keeps `open.running = true` and live recovery never rolls back a
    /// potentially-committed transaction.
    pub(crate) async fn decide_commit_async(&mut self) -> Result<(), DecideCommitError> {
        let mut decided = self.record.clone();
        decided.state = TwoPhaseRecordState::Committing;
        // Record Committing in `self.open` BEFORE enqueuing so concurrent
        // runtime compaction can never overwrite an in-flight Committing entry
        // with a stale Preparing snapshot.
        if let Some(open) = self.coord.open.lock().get_mut(&decided.tx_id) {
            open.record.state = TwoPhaseRecordState::Committing;
        }
        if let Err(e) = self.coord.append_fsync_async(decided.clone()).await {
            if self
                .coord
                .append_fsync_async(self.record.clone())
                .await
                .is_ok()
            {
                if let Some(open) = self.coord.open.lock().get_mut(&decided.tx_id) {
                    open.record.state = TwoPhaseRecordState::Preparing;
                }
                return Err(DecideCommitError::Aborted(e));
            }
            self.ended = true;
            return Err(DecideCommitError::Uncertain(e));
        }
        self.record = decided;
        Ok(())
    }

    /// Every part has ended as decided: the transaction is over (blocking pool).
    pub(crate) async fn end_async(mut self) {
        self.ended = true;
        self.coord.record_end_async(self.record.clone()).await;
    }

    /// End the parts `now` as decided, each on a connection of its own. The
    /// part `later` is left to recovery: its shard may still be preparing it,
    /// and would not find it yet. Every other part has ended already, or was
    /// never prepared. On an error the transaction is in doubt and recovery
    /// goes on with what is left. `asked`: those of `now` whose shard was
    /// asked before and did not answer. Only there may a part that has to
    /// commit be gone already; anywhere else its shard has lost it.
    pub(crate) async fn finish(
        self,
        now: &[usize],
        later: Option<usize>,
        asked: &[usize],
    ) -> Result<(), String> {
        self.finish_with_conns(now, later, asked, Vec::new()).await
    }

    /// Like [`Self::finish`], but reuses already-authenticated prepared
    /// connections when provided, falling back to a fresh connection only if
    /// missing or failed.
    async fn finish_with_conns(
        mut self,
        now: &[usize],
        later: Option<usize>,
        asked: &[usize],
        mut conns: Vec<Option<BackendClient>>,
    ) -> Result<(), String> {
        let commit = self.record.state == TwoPhaseRecordState::Committing;
        let sure: Vec<bool> = now.iter().map(|i| commit && !asked.contains(i)).collect();
        let selected_conns: Vec<Option<BackendClient>> = now
            .iter()
            .map(|&i| conns.get_mut(i).and_then(Option::take))
            .collect();
        drop(conns);
        self.keep(&[now, later.as_slice()].concat());
        if later.is_some() {
            if let Some(open) = self.coord.open.lock().get_mut(&self.record.tx_id) {
                let gid = self.record.participants[now.len()].1.clone();
                open.preparing = Some((gid, std::time::Instant::now()));
            }
        }
        let ends = join_all_futures(
            self.record
                .participants
                .iter()
                .zip(&self.logins[..now.len()])
                .zip(selected_conns)
                .map(|(((sid, gid), cfg), reused)| async move {
                    if let Some(mut cli) = reused {
                        let res = end_prepared_on(&mut cli, sid, gid, commit).await;
                        cli.close().await;
                        if res.is_ok() {
                            return res;
                        }
                    }
                    self.coord.end_prepared(sid, cfg, gid, commit).await
                })
                .collect(),
        )
        .await;
        let mut left = Vec::new();
        let mut problems = Vec::new();
        for (i, end) in ends.into_iter().enumerate() {
            match end {
                Err(e) => {
                    left.push(i);
                    problems.push(e);
                }
                Ok(EndedPrepared::Gone) if sure[i] => {
                    let (sid, gid) = &self.record.participants[i];
                    problems.push(format!(
                        "shard {sid} does not have the prepared transaction '{gid}' any more: \
                         its part is lost"
                    ));
                }
                Ok(_) => {}
            }
        }
        if later.is_some() {
            left.push(now.len());
            problems.push(format!(
                "shard {} did not answer PREPARE TRANSACTION",
                self.record.participants[now.len()].0
            ));
        }
        if left.is_empty() {
            self.end_async().await;
            return match problems.is_empty() {
                true => Ok(()),
                false => Err(problems.join("; ")),
            };
        }
        self.keep(&left);
        Err(problems.join("; "))
    }

    /// Reduce the transaction to the parts that have not ended.
    fn keep(&mut self, parts: &[usize]) {
        if parts.len() == self.logins.len() {
            return;
        }
        self.record.participants = parts
            .iter()
            .map(|&i| self.record.participants[i].clone())
            .collect();
        self.logins = Arc::new(parts.iter().map(|&i| self.logins[i].clone()).collect());
        if let Some(open) = self.coord.open.lock().get_mut(&self.record.tx_id) {
            open.record.participants = self.record.participants.clone();
            open.logins = self.logins.clone();
        }
    }

    /// Roll back after participant `failed` could not be prepared; `failed` is
    /// the number of participants when all were and the decision to commit
    /// could not be logged.
    async fn undo_with_conns(
        self,
        failed: usize,
        why: NotPrepared,
        conns: Vec<Option<BackendClient>>,
    ) -> ShardFailure {
        let prepared: Vec<usize> = (0..failed).collect();
        let unanswered = why.unanswered.then_some(failed);
        if let Err(e) = self
            .finish_with_conns(&prepared, unanswered, &[], conns)
            .await
        {
            tracing::warn!(
                error = %e,
                "a cross-shard transaction is not rolled back on every shard yet; the proxy goes on"
            );
        }
        (why.sqlstate, why.message)
    }

    /// Commit the `parts` prepared parts, the decision being logged.
    async fn commit_with_conns(
        self,
        parts: usize,
        conns: Vec<Option<BackendClient>>,
    ) -> Result<(), ShardFailure> {
        let tx_id = self.record.tx_id.clone();
        let parts: Vec<usize> = (0..parts).collect();
        self.finish_with_conns(&parts, None, &[], conns)
            .await
            .map_err(|e| (Some("08007".to_string()), unconfirmed_commit(&tx_id, &e)))
    }
}

/// What a client learns when the commit was decided but `problem` kept a shard
/// from confirming it.
pub(crate) fn unconfirmed_commit(tx_id: &str, problem: &str) -> String {
    format!(
        "the cross-shard transaction {tx_id} is committed, but not every shard has confirmed it \
         yet ({problem}); the proxy goes on finishing it"
    )
}

impl Drop for CommittingTransaction<'_> {
    fn drop(&mut self) {
        if !self.ended {
            if let Some(open) = self.coord.open.lock().get_mut(&self.record.tx_id) {
                open.running = false;
            }
        }
    }
}

pub fn parse_affected_rows(tag: &str) -> u64 {
    let trimmed = tag.trim().trim_end_matches('\0');
    trimmed
        .rsplit_once(' ')
        .and_then(|(_, n)| n.parse::<u64>().ok())
        .unwrap_or(0)
}

/// Build per-shard SQL `INSERT INTO ... VALUES ...` statements and track client row numbers (`S3`).
pub fn build_per_shard_inserts(
    insert_prefix: &str,
    per_shard_rows: &HashMap<usize, Vec<(usize, String)>>,
) -> Vec<(usize, String, Vec<usize>)> {
    build_per_shard_inserts_with_suffix(insert_prefix, per_shard_rows, "")
}

/// Build per-shard SQL `INSERT INTO ... VALUES ... [ON CONFLICT ...] [RETURNING ...]`
/// statements, preserving trailing clauses cleanly on every shard.
pub fn build_per_shard_inserts_with_suffix(
    insert_prefix: &str,
    per_shard_rows: &HashMap<usize, Vec<(usize, String)>>,
    insert_suffix: &str,
) -> Vec<(usize, String, Vec<usize>)> {
    let mut out = Vec::with_capacity(per_shard_rows.len());
    let suffix_trim = insert_suffix.trim();
    for (&shard_idx, rows) in per_shard_rows {
        let mut tuple_sqls = Vec::with_capacity(rows.len());
        let mut row_nums = Vec::with_capacity(rows.len());
        for (row_num, raw_tup) in rows {
            tuple_sqls.push(raw_tup.as_str());
            row_nums.push(*row_num);
        }
        let sql = if suffix_trim.is_empty() {
            format!("{insert_prefix} {}", tuple_sqls.join(", "))
        } else {
            format!("{insert_prefix} {} {suffix_trim}", tuple_sqls.join(", "))
        };
        out.push((shard_idx, sql, row_nums));
    }
    out.sort_by_key(|(idx, _, _)| *idx);
    out
}

/// Result map `shard_index -> Vec<(client_row_number_1based, raw_line)>` for split `COPY` rows.
pub type ShardCopyRows = BTreeMap<usize, Vec<(usize, String)>>;
/// SQLSTATE code and diagnostic message returned by sharding helpers.
pub type ShardingSqlError = (&'static str, String);

/// Parameters describing how incoming `COPY FROM STDIN` rows map to shards.
pub struct CopySplitTarget<'a> {
    pub delimiter: char,
    pub key_col_indices: &'a [usize],
    pub key_columns: &'a [ShardKeyColumn],
    pub table_name: &'a str,
    pub function: ShardFunction,
    pub snap: &'a ShardMapSnapshot,
    pub session_tenant: Option<&'a str>,
}

/// Parse incoming `COPY ... FROM STDIN` text/CSV rows and route each row to its owning shard (`S3`)
/// using [`ShardHashMode::LegacyV1`] for backward compatibility.
pub fn split_copy_rows_by_shard(
    data: &[u8],
    target: &CopySplitTarget<'_>,
) -> Result<ShardCopyRows, ShardingSqlError> {
    split_copy_rows_by_shard_with_mode(data, target, target.snap.hash_mode)
}

/// Parse incoming `COPY ... FROM STDIN` text/CSV rows under an explicit [`ShardHashMode`].
///
/// Treats `\N` directly as [`KeyDatum::Null`] so literal `"null"` strings stay distinct
/// under [`ShardHashMode::StrictV2`].
pub fn split_copy_rows_by_shard_with_mode(
    data: &[u8],
    target: &CopySplitTarget<'_>,
    hash_mode: ShardHashMode,
) -> Result<ShardCopyRows, ShardingSqlError> {
    let text = std::str::from_utf8(data)
        .map_err(|e| ("22021", format!("COPY payload is not valid UTF-8: {e}")))?;
    let mut by_shard: ShardCopyRows = BTreeMap::new();
    let policy = super::map::TablePlacement {
        name: target.table_name.to_string(),
        class: crate::config::TableShardClass::Sharded,
        key_columns: target.key_columns.to_vec(),
        columns: Vec::new(),
        function: target.function,
        keyless_write: crate::config::KeylessWritePolicy::Refuse,
        colocation_group: None,
        residency_column: None,
    };

    for (line_idx, raw_line) in text.lines().enumerate() {
        if raw_line.is_empty() || raw_line == "\\." {
            continue;
        }
        let fields: Vec<&str> = raw_line.split(target.delimiter).collect();
        let mut datums = Vec::with_capacity(target.key_columns.len());
        let mut raws = Vec::with_capacity(target.key_columns.len());
        for (k_i, kc) in target.key_columns.iter().enumerate() {
            let f_idx = target.key_col_indices.get(k_i).copied().unwrap_or(k_i);
            let field = fields.get(f_idx).copied().ok_or_else(|| {
                (
                    "22P04",
                    format!(
                        "COPY input row {} missing shard key column {:?} (column index {f_idx})",
                        line_idx + 1,
                        kc.name
                    ),
                )
            })?;
            if field == "\\N" {
                datums.push(KeyDatum::Null);
                raws.push(None);
                continue;
            }
            let unescaped = crate::sharding::copy_split::unescape_copy_text_field(field);
            let clean = unescaped.as_str();
            let d = parse_datum_for_family_with_mode(kc.family, clean, hash_mode).map_err(|e| {
                (
                    e.sqlstate(),
                    format!("COPY input row {}: {e}", line_idx + 1),
                )
            })?;
            datums.push(d);
            raws.push(Some(clean.to_string()));
        }

        let (shard_idx, _slot) = resolve_shard_for_key(
            &policy,
            &datums,
            &raws,
            target.table_name,
            target.snap,
            target.session_tenant,
        )
        .map_err(|(c, m)| (c, format!("COPY input row {}: {m}", line_idx + 1)))?;
        by_shard
            .entry(shard_idx)
            .or_default()
            .push((line_idx + 1, raw_line.to_string()));
    }
    Ok(by_shard)
}

/// Stream per-shard `COPY ... FROM STDIN` directly over a freshly dialed `BackendClient` or 2PC.
pub async fn execute_copy_split(
    table: &str,
    columns: &[String],
    delimiter: char,
    by_shard: BTreeMap<usize, Vec<(usize, String)>>,
    shard_cfgs: &HashMap<usize, (String, BackendConfig)>,
    two_phase: bool,
    coord: &TwoPhaseCoordinator,
) -> Result<u64, (Option<&'static str>, String)> {
    copy_to_shards(
        table, columns, delimiter, by_shard, shard_cfgs, two_phase, coord,
    )
    .await
    .map_err(with_static_sqlstate)
}

/// [`execute_copy_split`] with the SQLSTATE exactly as the shard sent it.
pub(crate) async fn copy_to_shards(
    table: &str,
    columns: &[String],
    delimiter: char,
    by_shard: BTreeMap<usize, Vec<(usize, String)>>,
    shard_cfgs: &HashMap<usize, (String, BackendConfig)>,
    two_phase: bool,
    coord: &TwoPhaseCoordinator,
) -> Result<u64, ShardFailure> {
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

    if by_shard.len() <= 1 || !two_phase {
        let mut total = 0u64;
        let mut stored = Vec::new();
        for (shard_idx, rows) in by_shard {
            let (sid, cfg) = shard_cfgs.get(&shard_idx).ok_or_else(|| {
                let message = format!("missing config for shard {shard_idx}");
                (
                    Some("08006".to_string()),
                    with_stored_parts(message, &stored),
                )
            })?;
            let (count, _) = send_single_shard_copy(coord, sid, cfg, &copy_stmt, &rows, None)
                .await
                .map_err(|e| (e.sqlstate, with_stored_parts(e.message, &stored)))?;
            total = total.saturating_add(count);
            stored.push(sid.clone());
        }
        return Ok(total);
    }

    let mut participants = Vec::with_capacity(by_shard.len());
    for shard_idx in by_shard.keys() {
        let (sid, cfg) = shard_cfgs.get(shard_idx).ok_or_else(|| {
            (
                Some("08006".to_string()),
                format!("missing config for shard {shard_idx}"),
            )
        })?;
        participants.push((sid.clone(), cfg.clone()));
    }
    let mut tx = coord
        .begin_async(participants.clone())
        .await
        .map_err(log_write_error)?;
    let mut total = 0u64;
    let mut prepared_conns: Vec<Option<BackendClient>> = Vec::with_capacity(participants.len());
    for (i, ((sid, cfg), rows)) in participants.iter().zip(by_shard.values()).enumerate() {
        match send_single_shard_copy(coord, sid, cfg, &copy_stmt, rows, Some(tx.gid(i))).await {
            Ok((cnt, cli)) => {
                total = total.saturating_add(cnt);
                prepared_conns.push(cli);
            }
            Err(e) => return Err(tx.undo_with_conns(i, e, prepared_conns).await),
        }
    }
    if let Err(err) = tx.decide_commit_async().await {
        return match err {
            DecideCommitError::Aborted(e) => {
                let (code, message) = log_write_error(e);
                let why = NotPrepared::refused(code.as_deref(), message);
                Err(tx
                    .undo_with_conns(participants.len(), why, prepared_conns)
                    .await)
            }
            DecideCommitError::Uncertain(e) => {
                drop(prepared_conns);
                Err((
                    Some("08007".to_string()),
                    format!(
                        "cross-shard transaction {} outcome unknown: failed to persist commit \
                         decision ({e}); prepared transactions remain in doubt for recovery",
                        tx.record.tx_id
                    ),
                ))
            }
        };
    }
    tx.commit_with_conns(participants.len(), prepared_conns)
        .await?;
    Ok(total)
}

async fn send_single_shard_copy(
    coord: &TwoPhaseCoordinator,
    sid: &str,
    cfg: &BackendConfig,
    copy_stmt: &str,
    rows: &[(usize, String)],
    prepare_gid: Option<&str>,
) -> Result<(u64, Option<BackendClient>), NotPrepared> {
    let lost = |e: String| NotPrepared::refused(Some("08006"), format!("COPY shard {sid}: {e}"));
    let mut cli = coord
        .connect(cfg)
        .await
        .map_err(|e| lost(format!("connect: {e}")))?;
    if prepare_gid.is_some() {
        cli.simple_query("BEGIN")
            .await
            .map_err(|e| lost(e.to_string()))?;
    }

    let mut q_body = BytesMut::new();
    q_body.extend_from_slice(copy_stmt.as_bytes());
    q_body.put_u8(0);
    let q_frame = Message::new(MessageType::Query, q_body).encode();
    cli.stream_mut()
        .write_all(&q_frame)
        .await
        .map_err(|e| lost(e.to_string()))?;

    // Wait for CopyInResponse ('G') or ErrorResponse ('E').
    drain_until_copy_in(cli.stream_mut())
        .await
        .map_err(|(code, msg)| {
            let code = code.as_deref().or(Some("08006"));
            NotPrepared::refused(code, format!("COPY shard {sid}: {msg}"))
        })?;

    let mut data_buf = String::new();
    for (_, line) in rows {
        data_buf.push_str(line);
        data_buf.push('\n');
    }
    let cd = Message::new(MessageType::CopyData, BytesMut::from(data_buf.as_bytes())).encode();
    let ce = Message::new(MessageType::CopyDone, BytesMut::new()).encode();
    cli.stream_mut()
        .write_all(&cd)
        .await
        .map_err(|e| lost(e.to_string()))?;
    // Outside a transaction the shard stores the rows once it has the end of
    // the data, whether its answer arrives or not.
    let unanswered = |e: String| match prepare_gid {
        Some(_) => lost(e),
        None => NotPrepared::refused(Some("08007"), format!("COPY: {}", outcome_unknown(sid, e))),
    };
    cli.stream_mut()
        .write_all(&ce)
        .await
        .map_err(|e| unanswered(e.to_string()))?;
    cli.stream_mut()
        .flush()
        .await
        .map_err(|e| unanswered(e.to_string()))?;

    let first_row = rows.first().map(|r| r.0).unwrap_or(1);
    let tag =
        drain_until_rfq_with_where(cli.stream_mut())
            .await
            .map_err(|(code, e, where_field)| match code {
                None => unanswered(e),
                Some(code) => {
                    let mapped = where_field
                        .as_deref()
                        .and_then(crate::sharding::copy_split::extract_copy_error_line)
                        .and_then(|line| {
                            line.checked_sub(1).and_then(|i| rows.get(i).map(|r| r.0))
                        });
                    let loc = match mapped {
                        Some(exact) => format!("at input row {exact}"),
                        None => format!("near input row {first_row}"),
                    };
                    NotPrepared::refused(Some(&code), format!("COPY shard {sid} {loc}: {e}"))
                }
            })?;
    let cnt = parse_affected_rows(&tag);

    if let Some(gid) = prepare_gid {
        if let Err(e) = prepare_transaction(&mut cli, sid, gid).await {
            cli.close().await;
            return Err(e);
        }
        return Ok((cnt, Some(cli)));
    }
    cli.close().await;
    Ok((cnt, None))
}

/// Stream pre-split binary `COPY ... FROM STDIN WITH (FORMAT binary)` payloads
/// directly over freshly dialed `BackendClient` connections (with optional 2PC).
pub async fn execute_binary_copy_split(
    table: &str,
    columns: &[String],
    by_shard: BTreeMap<usize, crate::sharding::copy_split::BinaryShardCopyStream>,
    shard_cfgs: &HashMap<usize, (String, BackendConfig)>,
    two_phase: bool,
    coord: &TwoPhaseCoordinator,
) -> Result<u64, (Option<&'static str>, String)> {
    copy_binary_to_shards(table, columns, by_shard, shard_cfgs, two_phase, coord)
        .await
        .map_err(with_static_sqlstate)
}

pub(crate) async fn copy_binary_to_shards(
    table: &str,
    columns: &[String],
    by_shard: BTreeMap<usize, crate::sharding::copy_split::BinaryShardCopyStream>,
    shard_cfgs: &HashMap<usize, (String, BackendConfig)>,
    two_phase: bool,
    coord: &TwoPhaseCoordinator,
) -> Result<u64, ShardFailure> {
    let copy_stmt = crate::sharding::copy_split::build_shard_copy_sql(
        table,
        columns,
        '\t',
        crate::sharding::copy_split::CopyFormat::Binary,
    );
    if by_shard.len() <= 1 || !two_phase {
        let mut total = 0u64;
        let mut stored = Vec::new();
        for (shard_idx, stream) in by_shard {
            let (sid, cfg) = shard_cfgs.get(&shard_idx).ok_or_else(|| {
                let message = format!("missing config for shard {shard_idx}");
                (
                    Some("08006".to_string()),
                    with_stored_parts(message, &stored),
                )
            })?;
            let (count, _) = send_single_shard_binary_copy(
                coord,
                sid,
                cfg,
                &copy_stmt,
                &stream.payload,
                &stream.row_numbers,
                None,
            )
            .await
            .map_err(|e| (e.sqlstate, with_stored_parts(e.message, &stored)))?;
            total = total.saturating_add(count);
            stored.push(sid.clone());
        }
        return Ok(total);
    }

    let mut participants = Vec::with_capacity(by_shard.len());
    for shard_idx in by_shard.keys() {
        let (sid, cfg) = shard_cfgs.get(shard_idx).ok_or_else(|| {
            (
                Some("08006".to_string()),
                format!("missing config for shard {shard_idx}"),
            )
        })?;
        participants.push((sid.clone(), cfg.clone()));
    }
    let mut tx = coord
        .begin_async(participants.clone())
        .await
        .map_err(log_write_error)?;
    let mut total = 0u64;
    let mut prepared_conns: Vec<Option<BackendClient>> = Vec::with_capacity(participants.len());
    for (i, ((sid, cfg), stream)) in participants.iter().zip(by_shard.values()).enumerate() {
        match send_single_shard_binary_copy(
            coord,
            sid,
            cfg,
            &copy_stmt,
            &stream.payload,
            &stream.row_numbers,
            Some(tx.gid(i)),
        )
        .await
        {
            Ok((cnt, cli)) => {
                total = total.saturating_add(cnt);
                prepared_conns.push(cli);
            }
            Err(e) => return Err(tx.undo_with_conns(i, e, prepared_conns).await),
        }
    }
    if let Err(err) = tx.decide_commit_async().await {
        return match err {
            DecideCommitError::Aborted(e) => {
                let (code, message) = log_write_error(e);
                let why = NotPrepared::refused(code.as_deref(), message);
                Err(tx
                    .undo_with_conns(participants.len(), why, prepared_conns)
                    .await)
            }
            DecideCommitError::Uncertain(e) => {
                drop(prepared_conns);
                Err((
                    Some("08007".to_string()),
                    format!(
                        "cross-shard transaction {} outcome unknown: failed to persist commit \
                         decision ({e}); prepared transactions remain in doubt for recovery",
                        tx.record.tx_id
                    ),
                ))
            }
        };
    }
    tx.commit_with_conns(participants.len(), prepared_conns)
        .await?;
    Ok(total)
}

async fn send_single_shard_binary_copy(
    coord: &TwoPhaseCoordinator,
    sid: &str,
    cfg: &BackendConfig,
    copy_stmt: &str,
    payload: &[u8],
    row_numbers: &[usize],
    prepare_gid: Option<&str>,
) -> Result<(u64, Option<BackendClient>), NotPrepared> {
    let lost = |e: String| NotPrepared::refused(Some("08006"), format!("COPY shard {sid}: {e}"));
    let mut cli = coord
        .connect(cfg)
        .await
        .map_err(|e| lost(format!("connect: {e}")))?;
    if prepare_gid.is_some() {
        cli.simple_query("BEGIN")
            .await
            .map_err(|e| lost(e.to_string()))?;
    }

    let mut q_body = BytesMut::new();
    q_body.extend_from_slice(copy_stmt.as_bytes());
    q_body.put_u8(0);
    let q_frame = Message::new(MessageType::Query, q_body).encode();
    cli.stream_mut()
        .write_all(&q_frame)
        .await
        .map_err(|e| lost(e.to_string()))?;

    drain_until_copy_in(cli.stream_mut())
        .await
        .map_err(|(code, msg)| {
            let code = code.as_deref().or(Some("08006"));
            NotPrepared::refused(code, format!("COPY shard {sid}: {msg}"))
        })?;

    // Stream binary COPY in bounded 64 KiB CopyData chunks.
    for chunk in payload.chunks(crate::sharding::copy_split::COPY_STREAM_FLUSH_BYTES) {
        let cd = Message::new(MessageType::CopyData, BytesMut::from(chunk)).encode();
        cli.stream_mut()
            .write_all(&cd)
            .await
            .map_err(|e| lost(e.to_string()))?;
    }
    let ce = Message::new(MessageType::CopyDone, BytesMut::new()).encode();
    let unanswered = |e: String| match prepare_gid {
        Some(_) => lost(e),
        None => NotPrepared::refused(Some("08007"), format!("COPY: {}", outcome_unknown(sid, e))),
    };
    cli.stream_mut()
        .write_all(&ce)
        .await
        .map_err(|e| unanswered(e.to_string()))?;
    cli.stream_mut()
        .flush()
        .await
        .map_err(|e| unanswered(e.to_string()))?;

    let first_row = row_numbers.first().copied().unwrap_or(1);
    let tag =
        drain_until_rfq_with_where(cli.stream_mut())
            .await
            .map_err(|(code, e, where_field)| match code {
                None => unanswered(e),
                Some(code) => {
                    let mapped = where_field
                        .as_deref()
                        .and_then(crate::sharding::copy_split::extract_copy_error_line)
                        .and_then(|line| {
                            line.checked_sub(1)
                                .and_then(|i| row_numbers.get(i).copied())
                        });
                    let loc = match mapped {
                        Some(exact) => format!("at input row {exact}"),
                        None => format!("near input row {first_row}"),
                    };
                    NotPrepared::refused(Some(&code), format!("COPY shard {sid} {loc}: {e}"))
                }
            })?;
    let cnt = parse_affected_rows(&tag);

    if let Some(gid) = prepare_gid {
        if let Err(e) = prepare_transaction(&mut cli, sid, gid).await {
            cli.close().await;
            return Err(e);
        }
        return Ok((cnt, Some(cli)));
    }
    cli.close().await;
    Ok((cnt, None))
}

/// Dial a shard backend connection for streaming `COPY` honoring coordinator TLS SNI names.
pub(crate) async fn connect_copy_shard(
    coord: &TwoPhaseCoordinator,
    cfg: &BackendConfig,
) -> crate::backend::BackendResult<BackendClient> {
    coord.connect(cfg).await
}

/// Commit a set of already-open streaming `COPY` shard transactions (each inside `BEGIN`
/// with `CopyDone` already acknowledged) atomically via 2PC or sequential 1PC `COMMIT`.
pub(crate) async fn commit_streamed_copy_shards(
    coord: &TwoPhaseCoordinator,
    mut participants: Vec<(String, BackendConfig, BackendClient)>,
    two_phase: bool,
) -> Result<(), ShardFailure> {
    if participants.is_empty() {
        return Ok(());
    }
    if participants.len() == 1 || !two_phase {
        let mut stored = Vec::new();
        for (sid, _, mut cli) in participants {
            let res = cli.simple_query("COMMIT").await;
            let sqlstate = res
                .as_ref()
                .err()
                .and_then(|_| cli.last_error_sqlstate().map(str::to_string));
            cli.close().await;
            if let Err(e) = res {
                let (code, msg) = match sqlstate {
                    Some(c) => (Some(c), format!("COPY shard {sid}: {e}")),
                    None => (
                        Some("08007".to_string()),
                        format!("COPY: {}", outcome_unknown(&sid, e.to_string())),
                    ),
                };
                return Err((code, with_stored_parts(msg, &stored)));
            }
            stored.push(sid);
        }
        return Ok(());
    }

    let meta: Vec<(String, BackendConfig)> = participants
        .iter()
        .map(|(sid, cfg, _)| (sid.clone(), cfg.clone()))
        .collect();
    let mut tx = coord.begin_async(meta).await.map_err(log_write_error)?;
    let mut prepared_conns: Vec<Option<BackendClient>> = Vec::with_capacity(participants.len());
    let total = participants.len();

    for i in 0..total {
        let (sid, _, mut cli) = participants.remove(0);
        match prepare_transaction(&mut cli, &sid, tx.gid(i)).await {
            Ok(()) => prepared_conns.push(Some(cli)),
            Err(e) => {
                cli.close().await;
                for (_, _, mut rest) in participants {
                    let _ = rest.simple_query("ROLLBACK").await;
                    rest.close().await;
                }
                return Err(tx.undo_with_conns(i, e, prepared_conns).await);
            }
        }
    }

    if let Err(err) = tx.decide_commit_async().await {
        return match err {
            DecideCommitError::Aborted(e) => {
                let (code, message) = log_write_error(e);
                let why = NotPrepared::refused(code.as_deref(), message);
                Err(tx.undo_with_conns(total, why, prepared_conns).await)
            }
            DecideCommitError::Uncertain(e) => {
                drop(prepared_conns);
                Err((
                    Some("08007".to_string()),
                    format!(
                        "cross-shard transaction {} outcome unknown: failed to persist commit \
                         decision ({e}); prepared transactions remain in doubt for recovery",
                        tx.record.tx_id
                    ),
                ))
            }
        };
    }
    tx.commit_with_conns(total, prepared_conns).await?;
    Ok(())
}

/// The type and body of the next message from a shard.
async fn read_reply(stream: &mut crate::backend::Stream) -> std::io::Result<(u8, Vec<u8>)> {
    use tokio::io::AsyncReadExt;
    let mut hdr = [0u8; 5];
    stream.read_exact(&mut hdr).await?;
    let len = i32::from_be_bytes([hdr[1], hdr[2], hdr[3], hdr[4]]) as usize;
    let mut body = vec![0u8; len.saturating_sub(4)];
    stream.read_exact(&mut body).await?;
    Ok((hdr[0], body))
}

/// Wait until the shard takes the data. The error carries no SQLSTATE when the
/// connection was lost before the shard answered.
pub(crate) async fn drain_until_copy_in(
    stream: &mut crate::backend::Stream,
) -> Result<(), ShardFailure> {
    loop {
        match read_reply(stream).await {
            Ok((b'G', _)) => return Ok(()),
            Ok((b'E', body)) => return Err(shard_error(&body)),
            Ok((b'Z', _)) => {
                let message = "unexpected ReadyForQuery before CopyInResponse".to_string();
                return Err((Some("08P01".to_string()), message));
            }
            Ok(_) => {}
            Err(e) => return Err((None, e.to_string())),
        }
    }
}

/// Wait for the end of the `COPY` and return its command tag. The error
/// carries no SQLSTATE when the connection was lost before the shard answered.
pub(crate) async fn drain_until_rfq(
    stream: &mut crate::backend::Stream,
) -> Result<String, ShardFailure> {
    drain_until_rfq_with_where(stream)
        .await
        .map_err(|(code, msg, _)| (code, msg))
}

/// Like [`drain_until_rfq`], also returning the PostgreSQL `'W'` (Where/Context)
/// field from `ErrorResponse` so callers can map shard line numbers back to
/// client input row numbers.
pub(crate) async fn drain_until_rfq_with_where(
    stream: &mut crate::backend::Stream,
) -> Result<String, (Option<String>, String, Option<String>)> {
    let mut cmd_tag = String::new();
    let mut refused = None;
    loop {
        match read_reply(stream).await {
            Ok((b'C', body)) => {
                cmd_tag = String::from_utf8_lossy(&body)
                    .trim_end_matches('\0')
                    .to_string()
            }
            Ok((b'E', body)) => refused = Some(shard_error_with_where(&body)),
            Ok((b'Z', _)) => return refused.map_or(Ok(cmd_tag), Err),
            Ok(_) => {}
            // A shard that shuts down sends its error and no more.
            Err(e) => return Err(refused.unwrap_or_else(|| (None, e.to_string(), None))),
        }
    }
}

/// SQLSTATE and message of an `ErrorResponse`; XX000 when it names no code.
fn shard_error(body: &[u8]) -> ShardFailure {
    let (code, msg, _) = shard_error_with_where(body);
    (code, msg)
}

fn shard_error_with_where(body: &[u8]) -> (Option<String>, String, Option<String>) {
    let code = crate::catalog::error_sqlstate(body).unwrap_or(b"XX000");
    let (msg, where_field) = extract_error_msg_and_where(body);
    (
        Some(String::from_utf8_lossy(code).into_owned()),
        msg,
        where_field,
    )
}

fn extract_error_msg_and_where(body: &[u8]) -> (String, Option<String>) {
    let mut msg: Option<String> = None;
    let mut where_field: Option<String> = None;
    let mut pos = 0usize;
    while pos < body.len() && body[pos] != 0 {
        let ftype = body[pos];
        pos += 1;
        let end = body[pos..]
            .iter()
            .position(|&b| b == 0)
            .map(|i| pos + i)
            .unwrap_or(body.len());
        match ftype {
            b'M' => msg = Some(String::from_utf8_lossy(&body[pos..end]).to_string()),
            b'W' => where_field = Some(String::from_utf8_lossy(&body[pos..end]).to_string()),
            _ => {}
        }
        pos = (end + 1).min(body.len());
    }
    (
        msg.unwrap_or_else(|| "backend error".to_string()),
        where_field,
    )
}

/// Parameters for finalizing a range handover (`Cutover -> Finalized`).
#[derive(Debug, Clone, Copy)]
pub struct FinalizeMove<'a> {
    pub to_shard: &'a str,
    pub range: SlotRange,
    pub expected_generation: Option<u64>,
    pub confirmed_map_version: Option<u64>,
    pub confirmed_authority_epoch: Option<u64>,
}

/// S4 Live Range-Move follower: coordinates the durable [`HandoverManager`] state
/// machine, `HoldScope::ShardRange` on [`SwitchoverGate`], and atomic [`ShardMap`]
/// ownership transitions so moving a slot range pauses only writes touching those
/// slots and never falls back to the old owner on gate timer expiry.
pub struct RangeMoveFollower;

impl RangeMoveFollower {
    /// Legacy two-step hold start (prefer [`Self::prepare`] + [`Self::enter_holding`]).
    pub fn begin_handover(
        gate: &SwitchoverGate,
        map: &ShardMap,
        shard_id: &str,
        start_slot: u16,
        end_slot: u16,
    ) -> Option<u64> {
        let snap = map.snapshot();
        let mut handover = snap.handover_ranges.clone();
        handover.push((shard_id.to_string(), start_slot, end_slot));
        map.set_handover_ranges(handover);
        gate.begin_hold_scoped(
            HoldReason::Manual,
            HoldScope::ShardRange {
                shard_id: shard_id.to_string(),
                start_slot,
                end_slot,
            },
        )
    }

    /// Legacy two-step move completion (prefer [`Self::enter_cutover`] + [`Self::finalize`]).
    pub fn complete_move(
        gate: &SwitchoverGate,
        map: &ShardMap,
        from_shard: &str,
        to_shard: &str,
        start_slot: u16,
        end_slot: u16,
        generation: Option<u64>,
    ) -> Result<u64, String> {
        let new_ver = map.move_slot_range(from_shard, to_shard, start_slot, end_slot)?;
        if let Some(gen_id) = generation {
            gate.release_generation(gen_id, ReleaseCause::Cutover);
        } else {
            gate.release_for(ReleaseCause::Cutover);
        }
        Ok(new_ver)
    }

    /// Transition `Idle -> Preparing` for `range` and synchronize `ShardMap::handover_ranges`.
    pub fn prepare(
        handover: &HandoverManager,
        map: &ShardMap,
        from_shard: &str,
        to_shard: Option<&str>,
        range: SlotRange,
        reason: Option<&str>,
    ) -> Result<RangeHandover, HandoverError> {
        let snap = map.snapshot();
        let Some(&from_idx) = snap.by_id.get(from_shard) else {
            return Err(HandoverError::InvalidShard {
                message: format!("unknown source shard {from_shard:?}"),
            });
        };
        if let Some(dest) = to_shard {
            if !snap.by_id.contains_key(dest) {
                return Err(HandoverError::InvalidShard {
                    message: format!("unknown target shard {dest:?}"),
                });
            }
        }
        let from_epoch = snap.shards[from_idx].authority_epoch;
        let rec = handover.prepare(
            range,
            from_shard,
            to_shard,
            snap.version,
            from_epoch,
            reason,
        )?;
        map.set_handover_ranges(handover.active_handover_tuples());
        Ok(rec)
    }

    /// Transition `Preparing -> Holding`, arming the slot-scoped `SwitchoverGate`
    /// once the durable state transition succeeds.
    pub fn enter_holding(
        gate: &SwitchoverGate,
        handover: &HandoverManager,
        map: &ShardMap,
        range: SlotRange,
        expected_generation: Option<u64>,
    ) -> Result<RangeHandover, HandoverError> {
        let rec = handover.enter_holding_with(range, expected_generation, |r| {
            gate.begin_hold_scoped(
                HoldReason::Manual,
                HoldScope::ShardRange {
                    shard_id: r.from_shard.clone(),
                    start_slot: range.start,
                    end_slot: range.end,
                },
            )
        })?;
        map.set_handover_ranges(handover.active_handover_tuples());
        Ok(rec)
    }

    /// Transition `Holding -> Cutover`, pinning the destination shard and current
    /// monotonic map version / authority epoch.
    pub fn enter_cutover(
        handover: &HandoverManager,
        map: &ShardMap,
        to_shard: &str,
        range: SlotRange,
        expected_generation: Option<u64>,
    ) -> Result<RangeHandover, HandoverError> {
        let snap = map.snapshot();
        let Some(&to_idx) = snap.by_id.get(to_shard) else {
            return Err(HandoverError::InvalidShard {
                message: format!("unknown target shard {to_shard:?}"),
            });
        };
        let cur_epoch = handover
            .get(range)
            .and_then(|r| snap.by_id.get(&r.from_shard).copied())
            .map(|from_idx| {
                snap.shards[from_idx]
                    .authority_epoch
                    .max(snap.shards[to_idx].authority_epoch)
            })
            .unwrap_or(snap.shards[to_idx].authority_epoch);
        let rec = handover.enter_cutover(
            range,
            to_shard,
            expected_generation,
            snap.version,
            cur_epoch,
        )?;
        map.set_handover_ranges(handover.active_handover_tuples());
        Ok(rec)
    }

    /// Transition `Cutover -> Finalized`, persisting the confirmed map ownership
    /// atomically before switching `ShardMap`, waking held writers, and releasing
    /// the gate (re-arming it if other ranges remain active).
    pub fn finalize(
        gate: &SwitchoverGate,
        handover: &HandoverManager,
        map: &ShardMap,
        req: FinalizeMove<'_>,
    ) -> Result<RangeHandover, HandoverError> {
        let existing = handover
            .get(req.range)
            .ok_or(HandoverError::IllegalTransition {
                range: req.range,
                from: HandoverPhase::Idle,
                to: HandoverPhase::Finalized,
            })?;
        HandoverManager::validate_transition(req.range, existing.phase, HandoverPhase::Finalized)?;

        let snap = map.snapshot();
        if !snap.by_id.contains_key(req.to_shard) {
            return Err(HandoverError::InvalidShard {
                message: format!("unknown target shard {:?}", req.to_shard),
            });
        }
        let min_map_ver = snap
            .version
            .max(existing.start_map_version.saturating_add(1))
            .max(handover.confirmed_map_version());
        if let Some(v) = req.confirmed_map_version {
            if v < min_map_ver {
                return Err(HandoverError::StaleMapVersion {
                    provided: v,
                    minimum: min_map_ver,
                });
            }
        }
        let target_ver = req
            .confirmed_map_version
            .unwrap_or(min_map_ver.max(snap.version + 1));

        let from_epoch = snap
            .by_id
            .get(&existing.from_shard)
            .map(|&idx| snap.shards[idx].authority_epoch)
            .unwrap_or(0);
        let to_epoch = snap.shards[snap.by_id[req.to_shard]].authority_epoch;
        let cur_max_epoch = from_epoch.max(to_epoch).max(existing.authority_epoch);
        if let Some(ep) = req.confirmed_authority_epoch {
            if ep < cur_max_epoch {
                return Err(HandoverError::StaleAuthorityEpoch {
                    provided: ep,
                    minimum: cur_max_epoch,
                });
            }
        }
        let target_epoch = req
            .confirmed_authority_epoch
            .unwrap_or_else(|| cur_max_epoch.saturating_add(1));

        let planned = map
            .plan_slot_range_move(
                &existing.from_shard,
                req.to_shard,
                req.range.start,
                req.range.end,
                Some(target_ver),
                Some(target_epoch),
            )
            .map_err(|msg| HandoverError::InvalidShard { message: msg })?;

        let remaining_tuples: Vec<(String, u16, u16)> = handover
            .active_ranges()
            .into_iter()
            .filter(|r| r.range != req.range)
            .map(|r| (r.from_shard, r.range.start, r.range.end))
            .collect();

        let rec = handover.finalize_with(
            FinalizeRequest {
                range: req.range,
                to_shard: req.to_shard,
                expected_generation: req.expected_generation,
                confirmed_map_version: planned.next_version,
                confirmed_authority_epoch: planned.next_epoch,
                confirmed_shard_slots: Some(planned.shard_slots.clone()),
                confirmed_shard_epochs: Some(planned.shard_epochs.clone()),
            },
            || {
                map.apply_confirmed_slot_move(&planned, remaining_tuples);
            },
        )?;

        Self::release_or_rearm_gate(gate, handover, rec.gate_generation, ReleaseCause::Cutover);
        Ok(rec)
    }

    /// Transition `Preparing | Holding | Cutover -> Aborted`, preserving the old
    /// shard owner and releasing held writes back to `from_shard`.
    pub fn abort(
        gate: &SwitchoverGate,
        handover: &HandoverManager,
        map: &ShardMap,
        range: SlotRange,
        expected_generation: Option<u64>,
        reason: Option<&str>,
    ) -> Result<RangeHandover, HandoverError> {
        let rec = handover.abort(range, expected_generation, reason)?;
        map.set_handover_ranges(handover.active_handover_tuples());
        Self::release_or_rearm_gate(gate, handover, rec.gate_generation, ReleaseCause::Manual);
        Ok(rec)
    }

    /// Re-arm `SwitchoverGate` for any active `Holding` or `Cutover` ranges (e.g.
    /// after a proxy restart reloads persisted state from disk).
    pub fn rearm_gate(gate: &SwitchoverGate, handover: &HandoverManager) {
        for rec in handover.active_ranges() {
            if matches!(rec.phase, HandoverPhase::Holding | HandoverPhase::Cutover) {
                let gate_gen = gate.begin_hold_scoped(
                    HoldReason::Manual,
                    HoldScope::ShardRange {
                        shard_id: rec.from_shard,
                        start_slot: rec.range.start,
                        end_slot: rec.range.end,
                    },
                );
                if gate_gen.is_some() {
                    handover.set_gate_generation(rec.range, gate_gen);
                }
            }
        }
    }

    fn release_or_rearm_gate(
        gate: &SwitchoverGate,
        handover: &HandoverManager,
        gate_gen: Option<u64>,
        cause: ReleaseCause,
    ) {
        if let Some(g) = gate_gen {
            gate.release_generation(g, cause);
        } else {
            gate.release_for(cause);
        }
        Self::rearm_gate(gate, handover);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn durable_2pc_journal_recovers_committing_vs_preparing() {
        let dir = crate::test_tmp::tempdir();
        let coord = TwoPhaseCoordinator::new(Some(dir.path())).unwrap();

        coord
            .append_fsync(&TwoPhaseJournalRecord {
                tx_id: "hdb2pc_1_a".into(),
                state: TwoPhaseRecordState::Preparing,
                participants: vec![("s0".into(), "hdb2pc_1_a_0".into())],
            })
            .unwrap();
        coord
            .append_fsync(&TwoPhaseJournalRecord {
                tx_id: "hdb2pc_2_b".into(),
                state: TwoPhaseRecordState::Preparing,
                participants: vec![("s0".into(), "hdb2pc_2_b_0".into())],
            })
            .unwrap();
        coord
            .append_fsync(&TwoPhaseJournalRecord {
                tx_id: "hdb2pc_2_b".into(),
                state: TwoPhaseRecordState::Committing,
                participants: vec![("s0".into(), "hdb2pc_2_b_0".into())],
            })
            .unwrap();

        let states = coord.load_latest_states().unwrap();
        assert_eq!(states["hdb2pc_1_a"].state, TwoPhaseRecordState::Preparing);
        assert_eq!(states["hdb2pc_2_b"].state, TwoPhaseRecordState::Committing);
    }

    #[test]
    fn copy_splitter_routes_rows_by_slot_preserving_row_numbers() {
        let cfg = crate::config::ShardingConfig {
            enabled: true,
            shards: vec![
                crate::config::ShardGroupConfig {
                    id: "s0".into(),
                    primary: "127.0.0.1:5431".into(),
                    slot_ranges: vec![(0, 8191)],
                    ..Default::default()
                },
                crate::config::ShardGroupConfig {
                    id: "s1".into(),
                    primary: "127.0.0.1:5432".into(),
                    slot_ranges: vec![(8192, 16383)],
                    ..Default::default()
                },
            ],
            ..Default::default()
        };
        let snap = ShardMapSnapshot::from_config(&cfg);
        let kcols = vec![ShardKeyColumn {
            name: "id".into(),
            family: crate::config::KeyFamily::Integer,
        }];
        // integer 42 -> slot 8039 (s0); bigint max 9223372036854775807 -> slot 14168 (s1)
        let payload = b"42\talpha\n9223372036854775807\tbeta\n\\.\n";
        let split = split_copy_rows_by_shard(
            payload,
            &CopySplitTarget {
                delimiter: '\t',
                key_col_indices: &[0],
                key_columns: &kcols,
                table_name: "orders",
                function: ShardFunction::HdbSlotV1,
                snap: &snap,
                session_tenant: None,
            },
        )
        .unwrap();
        assert_eq!(split[&0], vec![(1, "42\talpha".to_string())]);
        assert_eq!(
            split[&1],
            vec![(2, "9223372036854775807\tbeta".to_string())]
        );
    }

    #[tokio::test]
    async fn execute_2pc_one_phase_wraps_multi_stmt_in_begin_commit_and_runs_in_parallel() {
        use tokio::io::AsyncReadExt;
        use tokio::net::TcpListener;

        async fn spawn_one_phase_mock(
            fail_dml: bool,
        ) -> (
            u16,
            std::sync::Arc<parking_lot::Mutex<Vec<String>>>,
            tokio::task::JoinHandle<()>,
        ) {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let port = listener.local_addr().unwrap().port();
            let log = std::sync::Arc::new(parking_lot::Mutex::new(Vec::new()));
            let log_bg = log.clone();
            let h = tokio::spawn(async move {
                let Ok((mut sock, _)) = listener.accept().await else {
                    return;
                };
                // Read startup packet:
                let mut len_buf = [0u8; 4];
                if sock.read_exact(&mut len_buf).await.is_err() {
                    return;
                }
                let len = i32::from_be_bytes(len_buf) as usize;
                let mut body = vec![0u8; len.saturating_sub(4)];
                if sock.read_exact(&mut body).await.is_err() {
                    return;
                }
                let mut g = Vec::new();
                g.extend_from_slice(b"R\0\0\0\x08\0\0\0\0");
                g.extend_from_slice(b"Z\0\0\0\x05I");
                let _ = sock.write_all(&g).await;

                let mut in_tx = false;
                loop {
                    let mut hdr = [0u8; 5];
                    if sock.read_exact(&mut hdr).await.is_err() {
                        break;
                    }
                    let mlen = i32::from_be_bytes(hdr[1..5].try_into().unwrap()) as usize;
                    let mut mbuf = vec![0u8; mlen.saturating_sub(4)];
                    if !mbuf.is_empty() && sock.read_exact(&mut mbuf).await.is_err() {
                        break;
                    }
                    if hdr[0] == b'X' {
                        break;
                    }
                    if hdr[0] == b'Q' {
                        let sql = String::from_utf8_lossy(
                            mbuf.split(|&b| b == 0).next().unwrap_or(&mbuf),
                        )
                        .to_string();
                        log_bg.lock().push(sql.clone());
                        let upper = sql.trim().to_ascii_uppercase();
                        if upper == "BEGIN" {
                            in_tx = true;
                            let _ = sock.write_all(b"C\0\0\0\x0aBEGIN\0Z\0\0\0\x05T").await;
                        } else if upper == "COMMIT" || upper == "ROLLBACK" {
                            in_tx = false;
                            let tag = if upper == "COMMIT" {
                                &b"C\0\0\0\x0bCOMMIT\0Z\0\0\0\x05I"[..]
                            } else {
                                &b"C\0\0\0\x0dROLLBACK\0Z\0\0\0\x05I"[..]
                            };
                            let _ = sock.write_all(tag).await;
                        } else if upper.starts_with("SET ") {
                            let rfq = if in_tx { b'T' } else { b'I' };
                            let _ = sock
                                .write_all(&[
                                    b'C', 0, 0, 0, 8, b'S', b'E', b'T', 0, b'Z', 0, 0, 0, 5, rfq,
                                ])
                                .await;
                        } else if fail_dml {
                            let mut err = b"SERROR\0CHD003\0Mreference write failed\0\0".to_vec();
                            let l = (err.len() + 4) as i32;
                            let mut f = vec![b'E'];
                            f.extend_from_slice(&l.to_be_bytes());
                            f.append(&mut err);
                            f.extend_from_slice(&[
                                b'Z',
                                0,
                                0,
                                0,
                                5,
                                if in_tx { b'E' } else { b'I' },
                            ]);
                            let _ = sock.write_all(&f).await;
                        } else {
                            let mut cc = b"UPDATE 1\0".to_vec();
                            let l = (cc.len() + 4) as i32;
                            let mut f = vec![b'C'];
                            f.extend_from_slice(&l.to_be_bytes());
                            f.append(&mut cc);
                            f.extend_from_slice(&[
                                b'Z',
                                0,
                                0,
                                0,
                                5,
                                if in_tx { b'T' } else { b'I' },
                            ]);
                            let _ = sock.write_all(&f).await;
                        }
                    }
                }
            });
            (port, log, h)
        }

        let (p0, log0, h0) = spawn_one_phase_mock(false).await;
        let (p1, log1, h1) = spawn_one_phase_mock(false).await;
        let coord = TwoPhaseCoordinator::new(None).unwrap();
        let mk_cfg = |port| BackendConfig {
            host: "127.0.0.1".into(),
            port,
            user: "postgres".into(),
            password: None,
            database: Some("postgres".into()),
            application_name: None,
            tls_mode: crate::backend::TlsMode::Disable,
            connect_timeout: std::time::Duration::from_secs(2),
            query_timeout: std::time::Duration::from_secs(2),
            tls_config: crate::backend::tls::default_client_config(),
        };
        let stmts = vec![
            "SET LOCAL hdb.reference_broadcast = 'on'".to_string(),
            "UPDATE pgbench_tellers SET tbalance = tbalance + 1 WHERE tid = 1".to_string(),
        ];
        let rows = coord
            .execute_2pc(
                vec![
                    ("s0".into(), mk_cfg(p0), stmts.clone()),
                    ("s1".into(), mk_cfg(p1), stmts.clone()),
                ],
                false,
                TwoPhaseFaultPoint::None,
            )
            .await
            .unwrap();
        assert_eq!(rows, 2);
        assert_eq!(*log0.lock(), vec!["BEGIN", &stmts[0], &stmts[1], "COMMIT"]);
        assert_eq!(*log1.lock(), vec!["BEGIN", &stmts[0], &stmts[1], "COMMIT"]);
        h0.abort();
        h1.abort();

        // Error case rolls back BEGIN cleanly and preserves HD003 sqlstate.
        let (p2, log2, h2) = spawn_one_phase_mock(true).await;
        let err = coord
            .execute_2pc(
                vec![("s2".into(), mk_cfg(p2), stmts.clone())],
                false,
                TwoPhaseFaultPoint::None,
            )
            .await
            .unwrap_err();
        assert_eq!(err.0, Some("HD003"));
        assert_eq!(
            *log2.lock(),
            vec!["BEGIN", &stmts[0], &stmts[1], "ROLLBACK"]
        );
        h2.abort();
    }

    #[cfg(unix)]
    #[test]
    fn journal_reader_rejects_when_owner_lock_is_held_exclusively() {
        let dir = crate::test_tmp::tempdir();
        let writer = TwoPhaseCoordinator::new(Some(dir.path())).unwrap();
        let rec = TwoPhaseJournalRecord {
            tx_id: "hdb2pc_1_lock".into(),
            state: TwoPhaseRecordState::Preparing,
            participants: vec![("s0".into(), "hdb2pc_1_lock_0".into())],
        };
        writer.append_fsync(&rec).unwrap();
        writer.adopt_log().unwrap();

        // A separate coordinator must fail closed (`WouldBlock`) while the owner
        // lock is held exclusively by a live process.
        let reader = TwoPhaseCoordinator::new(Some(dir.path())).unwrap();
        let err = reader.load_latest_states().unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::WouldBlock);

        // The owner itself can still read without self-deadlocking.
        let own = writer.load_latest_states().unwrap();
        assert_eq!(own["hdb2pc_1_lock"].state, TwoPhaseRecordState::Preparing);

        // Once the owner drops, the reader acquires the shared lock and succeeds.
        drop(writer);
        let after = reader.load_latest_states().unwrap();
        assert_eq!(after["hdb2pc_1_lock"].state, TwoPhaseRecordState::Preparing);
    }

    #[cfg(unix)]
    #[test]
    fn journal_reader_waits_for_exclusive_log_file_lock() {
        let dir = crate::test_tmp::tempdir();
        let coord = Arc::new(TwoPhaseCoordinator::new(Some(dir.path())).unwrap());
        coord
            .append_fsync(&TwoPhaseJournalRecord {
                tx_id: "hdb2pc_1_wait".into(),
                state: TwoPhaseRecordState::Committing,
                participants: vec![("s0".into(), "hdb2pc_1_wait_0".into())],
            })
            .unwrap();

        let log_path = dir.path().join("hdb_2pc_coordinator.log");
        let lock_fd = OpenOptions::new().read(true).open(&log_path).unwrap();
        rustix::fs::flock(&lock_fd, rustix::fs::FlockOperation::LockExclusive).unwrap();

        let (done_tx, done_rx) = std::sync::mpsc::channel();
        let coord_bg = Arc::clone(&coord);
        let handle = std::thread::spawn(move || {
            let states = coord_bg.load_latest_states().unwrap();
            let _ = done_tx.send(states.len());
        });

        assert!(
            done_rx
                .recv_timeout(std::time::Duration::from_millis(120))
                .is_err(),
            "reader bypassed exclusive flock on coordinator log"
        );
        drop(lock_fd);
        assert_eq!(
            done_rx
                .recv_timeout(std::time::Duration::from_secs(2))
                .unwrap(),
            1
        );
        handle.join().unwrap();
    }

    #[test]
    fn journal_recovers_past_torn_invalid_utf8_record() {
        let dir = crate::test_tmp::tempdir();
        let coord = TwoPhaseCoordinator::new(Some(dir.path())).unwrap();
        coord
            .append_fsync(&TwoPhaseJournalRecord {
                tx_id: "hdb2pc_1_ok".into(),
                state: TwoPhaseRecordState::Preparing,
                participants: vec![("s0".into(), "hdb2pc_1_ok_0".into())],
            })
            .unwrap();
        // Inject raw invalid UTF-8 bytes without a trailing newline to mimic a crash tear.
        let log_path = dir.path().join("hdb_2pc_coordinator.log");
        let mut raw = OpenOptions::new().append(true).open(&log_path).unwrap();
        raw.write_all(b"\xff\xfe|{\"tx_id\":\"torn").unwrap();
        raw.sync_all().unwrap();
        drop(raw);

        // Fresh coordinator sees missing newline and appends cleanly on a new line.
        let restarted = TwoPhaseCoordinator::new(Some(dir.path())).unwrap();
        restarted
            .append_fsync(&TwoPhaseJournalRecord {
                tx_id: "hdb2pc_2_ok".into(),
                state: TwoPhaseRecordState::Committing,
                participants: vec![("s1".into(), "hdb2pc_2_ok_0".into())],
            })
            .unwrap();
        let states = restarted.load_latest_states().unwrap();
        assert_eq!(states.len(), 2);
        assert_eq!(states["hdb2pc_1_ok"].state, TwoPhaseRecordState::Preparing);
        assert_eq!(states["hdb2pc_2_ok"].state, TwoPhaseRecordState::Committing);
    }

    #[tokio::test]
    async fn crash_recovery_replays_committing_rolls_back_preparing_and_reuses_conns() {
        use tokio::io::AsyncReadExt;
        use tokio::net::TcpListener;

        async fn spawn_2pc_mock() -> (
            u16,
            Arc<parking_lot::Mutex<usize>>,
            Arc<parking_lot::Mutex<Vec<String>>>,
            Arc<parking_lot::Mutex<Vec<String>>>,
            tokio::task::JoinHandle<()>,
        ) {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let port = listener.local_addr().unwrap().port();
            let conns = Arc::new(parking_lot::Mutex::new(0usize));
            let log = Arc::new(parking_lot::Mutex::new(Vec::<String>::new()));
            let prepared = Arc::new(parking_lot::Mutex::new(Vec::<String>::new()));
            let (c_bg, l_bg, p_bg) = (conns.clone(), log.clone(), prepared.clone());
            let h = tokio::spawn(async move {
                loop {
                    let Ok((mut sock, _)) = listener.accept().await else {
                        return;
                    };
                    *c_bg.lock() += 1;
                    let (l, p) = (l_bg.clone(), p_bg.clone());
                    tokio::spawn(async move {
                        let mut len_buf = [0u8; 4];
                        if sock.read_exact(&mut len_buf).await.is_err() {
                            return;
                        }
                        let len = i32::from_be_bytes(len_buf) as usize;
                        let mut body = vec![0u8; len.saturating_sub(4)];
                        if sock.read_exact(&mut body).await.is_err() {
                            return;
                        }
                        let _ = sock.write_all(b"R\0\0\0\x08\0\0\0\0Z\0\0\0\x05I").await;
                        loop {
                            let mut hdr = [0u8; 5];
                            if sock.read_exact(&mut hdr).await.is_err() {
                                break;
                            }
                            let mlen = i32::from_be_bytes(hdr[1..5].try_into().unwrap()) as usize;
                            let mut mbuf = vec![0u8; mlen.saturating_sub(4)];
                            if !mbuf.is_empty() && sock.read_exact(&mut mbuf).await.is_err() {
                                break;
                            }
                            if hdr[0] == b'X' {
                                break;
                            }
                            if hdr[0] != b'Q' {
                                continue;
                            }
                            let sql = String::from_utf8_lossy(
                                mbuf.split(|&b| b == 0).next().unwrap_or(&mbuf),
                            )
                            .to_string();
                            l.lock().push(sql.clone());
                            let upper = sql.trim().to_ascii_uppercase();
                            let write_tag = |tag: &str, rfq: u8| {
                                let mut out = Vec::new();
                                let mut c = tag.as_bytes().to_vec();
                                c.push(0);
                                let cl = (c.len() + 4) as i32;
                                out.push(b'C');
                                out.extend_from_slice(&cl.to_be_bytes());
                                out.extend_from_slice(&c);
                                out.extend_from_slice(&[b'Z', 0, 0, 0, 5, rfq]);
                                out
                            };
                            if upper == "BEGIN" {
                                let _ = sock.write_all(&write_tag("BEGIN", b'T')).await;
                            } else if let Some(rest) = upper.strip_prefix("PREPARE TRANSACTION ") {
                                let gid = sql[sql.len() - rest.len()..].trim().trim_matches('\'');
                                p.lock().push(gid.to_string());
                                let _ = sock
                                    .write_all(&write_tag("PREPARE TRANSACTION", b'I'))
                                    .await;
                            } else if let Some(rest) = upper.strip_prefix("COMMIT PREPARED ") {
                                let gid = sql[sql.len() - rest.len()..].trim().trim_matches('\'');
                                p.lock().retain(|g| g != gid);
                                let _ = sock.write_all(&write_tag("COMMIT PREPARED", b'I')).await;
                            } else if let Some(rest) = upper.strip_prefix("ROLLBACK PREPARED ") {
                                let gid = sql[sql.len() - rest.len()..].trim().trim_matches('\'');
                                p.lock().retain(|g| g != gid);
                                let _ = sock.write_all(&write_tag("ROLLBACK PREPARED", b'I')).await;
                            } else if upper.contains("PG_PREPARED_XACTS") {
                                let rows: Vec<String> = p.lock().clone();
                                let mut out = Vec::new();
                                let mut rd = Vec::new();
                                rd.extend_from_slice(&2u16.to_be_bytes());
                                for col in ["gid", "database"] {
                                    rd.extend_from_slice(col.as_bytes());
                                    rd.push(0);
                                    rd.extend_from_slice(&0i32.to_be_bytes());
                                    rd.extend_from_slice(&0i16.to_be_bytes());
                                    rd.extend_from_slice(&25u32.to_be_bytes());
                                    rd.extend_from_slice(&(-1i16).to_be_bytes());
                                    rd.extend_from_slice(&(-1i32).to_be_bytes());
                                    rd.extend_from_slice(&0i16.to_be_bytes());
                                }
                                let rdl = (rd.len() + 4) as i32;
                                out.push(b'T');
                                out.extend_from_slice(&rdl.to_be_bytes());
                                out.extend_from_slice(&rd);
                                for gid in &rows {
                                    let mut dr = Vec::new();
                                    dr.extend_from_slice(&2u16.to_be_bytes());
                                    for val in [gid.as_str(), "postgres"] {
                                        dr.extend_from_slice(&(val.len() as i32).to_be_bytes());
                                        dr.extend_from_slice(val.as_bytes());
                                    }
                                    let drl = (dr.len() + 4) as i32;
                                    out.push(b'D');
                                    out.extend_from_slice(&drl.to_be_bytes());
                                    out.extend_from_slice(&dr);
                                }
                                out.extend_from_slice(&write_tag(
                                    &format!("SELECT {}", rows.len()),
                                    b'I',
                                ));
                                let _ = sock.write_all(&out).await;
                            } else {
                                let _ = sock.write_all(&write_tag("INSERT 0 1", b'T')).await;
                            }
                        }
                    });
                }
            });
            (port, conns, log, prepared, h)
        }

        let mk_cfg = |port| BackendConfig {
            host: "127.0.0.1".into(),
            port,
            user: "postgres".into(),
            password: None,
            database: Some("postgres".into()),
            application_name: None,
            tls_mode: crate::backend::TlsMode::Disable,
            connect_timeout: std::time::Duration::from_secs(2),
            query_timeout: std::time::Duration::from_secs(2),
            tls_config: crate::backend::tls::default_client_config(),
        };

        let (p0, c0, l0, prep0, h0) = spawn_2pc_mock().await;
        let (p1, c1, l1, prep1, h1) = spawn_2pc_mock().await;
        let dir = crate::test_tmp::tempdir();
        let shards = vec![("s0".into(), mk_cfg(p0)), ("s1".into(), mk_cfg(p1))];

        // 1. Normal 2PC commit reuses the prepared connection (1 TCP connect per shard).
        let coord = TwoPhaseCoordinator::new(Some(dir.path())).unwrap();
        let rows = coord
            .execute_on_shards(
                vec![
                    (
                        "s0".into(),
                        mk_cfg(p0),
                        vec!["INSERT INTO t VALUES (1)".into()],
                    ),
                    (
                        "s1".into(),
                        mk_cfg(p1),
                        vec!["INSERT INTO t VALUES (2)".into()],
                    ),
                ],
                true,
                TwoPhaseFaultPoint::None,
            )
            .await
            .unwrap();
        assert_eq!(rows, 2);
        assert_eq!(*c0.lock(), 1, "shard 0 should reuse prepared connection");
        assert_eq!(*c1.lock(), 1, "shard 1 should reuse prepared connection");
        assert!(prep0.lock().is_empty());
        assert!(prep1.lock().is_empty());

        // 2. CrashAfterPrepareBeforeLog -> fresh coordinator rolls back prepared xacts.
        let err = coord
            .execute_on_shards(
                vec![
                    (
                        "s0".into(),
                        mk_cfg(p0),
                        vec!["INSERT INTO t VALUES (3)".into()],
                    ),
                    (
                        "s1".into(),
                        mk_cfg(p1),
                        vec!["INSERT INTO t VALUES (4)".into()],
                    ),
                ],
                true,
                TwoPhaseFaultPoint::CrashAfterPrepareBeforeLog,
            )
            .await
            .unwrap_err();
        assert_eq!(err.0.as_deref(), Some("58000"));
        assert_eq!(prep0.lock().len(), 1);
        assert_eq!(prep1.lock().len(), 1);
        drop(coord);

        let rec1 = TwoPhaseCoordinator::new(Some(dir.path())).unwrap();
        assert_eq!(rec1.recover_in_doubt(&shards).await.unwrap(), 2);
        assert!(prep0.lock().is_empty());
        assert!(prep1.lock().is_empty());
        assert!(l0.lock().iter().any(|s| s.starts_with("ROLLBACK PREPARED")));
        assert!(l1.lock().iter().any(|s| s.starts_with("ROLLBACK PREPARED")));

        // 3. CrashAfterLogBeforeCommit -> fresh coordinator commits prepared xacts.
        let err2 = rec1
            .execute_on_shards(
                vec![
                    (
                        "s0".into(),
                        mk_cfg(p0),
                        vec!["INSERT INTO t VALUES (5)".into()],
                    ),
                    (
                        "s1".into(),
                        mk_cfg(p1),
                        vec!["INSERT INTO t VALUES (6)".into()],
                    ),
                ],
                true,
                TwoPhaseFaultPoint::CrashAfterLogBeforeCommit,
            )
            .await
            .unwrap_err();
        assert_eq!(err2.0.as_deref(), Some("58000"));
        assert_eq!(prep0.lock().len(), 1);
        assert_eq!(prep1.lock().len(), 1);
        drop(rec1);

        let rec2 = TwoPhaseCoordinator::new(Some(dir.path())).unwrap();
        assert_eq!(rec2.recover_in_doubt(&shards).await.unwrap(), 2);
        assert!(prep0.lock().is_empty());
        assert!(prep1.lock().is_empty());
        assert_eq!(rec2.in_doubt_count(), 0);
        // Second recovery pass finds nothing left.
        assert_eq!(rec2.recover_in_doubt(&shards).await.unwrap(), 0);

        h0.abort();
        h1.abort();
    }

    #[tokio::test]
    async fn wave3_param_renumber_suffix_reference_returning_and_1pc_barrier_rollback() {
        use crate::sharding::extractor::BindValue;
        use tokio::io::AsyncReadExt as _;

        let mk_cfg = |port| BackendConfig {
            host: "127.0.0.1".into(),
            port,
            user: "postgres".into(),
            password: None,
            database: Some("postgres".into()),
            application_name: None,
            tls_mode: crate::backend::TlsMode::Disable,
            connect_timeout: std::time::Duration::from_secs(2),
            query_timeout: std::time::Duration::from_secs(2),
            tls_config: crate::backend::tls::default_client_config(),
        };

        // 1. Undeclared binary text parameter preserved losslessly across per-shard renumbering.
        let binds = vec![
            BindValue::Binary {
                oid: None,
                bytes: b"one".to_vec(),
            },
            BindValue::Binary {
                oid: None,
                bytes: b"two".to_vec(),
            },
        ];
        let renumbered = renumber_shard_insert_params(
            "INSERT INTO people (k, note) VALUES ('p1', $2) ON CONFLICT (k) DO NOTHING RETURNING k",
            &binds,
            &[0, 0],
        );
        assert_eq!(
            renumbered.sql,
            "INSERT INTO people (k, note) VALUES ('p1', $1) ON CONFLICT (k) DO NOTHING RETURNING k"
        );
        assert_eq!(renumbered.params, vec![(None, 1, Some(b"two".to_vec()))]);

        // 2. Suffix preservation on multi-row split inserts.
        let mut per_shard = HashMap::new();
        per_shard.insert(0usize, vec![(1, "(1, 10)".to_string())]);
        per_shard.insert(1usize, vec![(2, "(2, 20)".to_string())]);
        let built = build_per_shard_inserts_with_suffix(
            "INSERT INTO items (id, amt) VALUES",
            &per_shard,
            "ON CONFLICT (id) DO NOTHING RETURNING id",
        );
        assert_eq!(
            built[0].1,
            "INSERT INTO items (id, amt) VALUES (1, 10) ON CONFLICT (id) DO NOTHING RETURNING id"
        );
        assert_eq!(
            built[1].1,
            "INSERT INTO items (id, amt) VALUES (2, 20) ON CONFLICT (id) DO NOTHING RETURNING id"
        );

        // 3. Mock shards for `!two_phase` barrier rollback and `is_reference` count/RETURNING.
        async fn spawn_barrier_mock(
            fail_update: bool,
        ) -> (
            u16,
            Arc<parking_lot::Mutex<Vec<String>>>,
            tokio::task::JoinHandle<()>,
        ) {
            let log = Arc::new(parking_lot::Mutex::new(Vec::<String>::new()));
            let log_bg = log.clone();
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let port = listener.local_addr().unwrap().port();
            let h = tokio::spawn(async move {
                loop {
                    let Ok((mut s, _)) = listener.accept().await else {
                        break;
                    };
                    let l = log_bg.clone();
                    tokio::spawn(async move {
                        let mut lb = [0u8; 4];
                        if s.read_exact(&mut lb).await.is_err() {
                            return;
                        }
                        let plen = u32::from_be_bytes(lb) as usize;
                        let mut sb = vec![0u8; plen.saturating_sub(4)];
                        if s.read_exact(&mut sb).await.is_err() {
                            return;
                        }
                        let mut hi = vec![b'R', 0, 0, 0, 8, 0, 0, 0, 0];
                        hi.extend_from_slice(&[b'Z', 0, 0, 0, 5, b'I']);
                        if s.write_all(&hi).await.is_err() {
                            return;
                        }
                        let mut rfq = b'I';
                        loop {
                            let mut tg = [0u8; 1];
                            if s.read_exact(&mut tg).await.is_err() {
                                break;
                            }
                            let mut ml = [0u8; 4];
                            if s.read_exact(&mut ml).await.is_err() {
                                break;
                            }
                            let mlen = u32::from_be_bytes(ml) as usize;
                            let mut mb = vec![0u8; mlen.saturating_sub(4)];
                            if !mb.is_empty() && s.read_exact(&mut mb).await.is_err() {
                                break;
                            }
                            if tg[0] == b'X' {
                                break;
                            }
                            if tg[0] == b'Q' {
                                let sql = std::str::from_utf8(&mb)
                                    .unwrap_or("")
                                    .trim_end_matches('\0');
                                l.lock().push(sql.to_string());
                                let mut out = Vec::new();
                                if sql.eq_ignore_ascii_case("BEGIN") {
                                    rfq = b'T';
                                    push_pg_frame(&mut out, b'C', b"BEGIN\0");
                                } else if sql.eq_ignore_ascii_case("COMMIT") {
                                    rfq = b'I';
                                    push_pg_frame(&mut out, b'C', b"COMMIT\0");
                                } else if sql.eq_ignore_ascii_case("ROLLBACK") {
                                    rfq = b'I';
                                    push_pg_frame(&mut out, b'C', b"ROLLBACK\0");
                                } else if fail_update && sql.starts_with("UPDATE") {
                                    rfq = b'E';
                                    push_pg_frame(
                                        &mut out,
                                        b'E',
                                        b"SERROR\0VERROR\0C22012\0Mdivision by zero\0\0",
                                    );
                                } else if sql.contains("RETURNING") {
                                    let mut rd = Vec::new();
                                    rd.extend_from_slice(&1i16.to_be_bytes());
                                    rd.extend_from_slice(b"id\0");
                                    rd.extend_from_slice(&0i32.to_be_bytes());
                                    rd.extend_from_slice(&0i16.to_be_bytes());
                                    rd.extend_from_slice(&23u32.to_be_bytes());
                                    rd.extend_from_slice(&(-1i16).to_be_bytes());
                                    rd.extend_from_slice(&(-1i32).to_be_bytes());
                                    rd.extend_from_slice(&0i16.to_be_bytes());
                                    push_pg_frame(&mut out, b'T', &rd);
                                    let mut dr = Vec::new();
                                    dr.extend_from_slice(&1i16.to_be_bytes());
                                    dr.extend_from_slice(&1i32.to_be_bytes());
                                    dr.push(b'9');
                                    push_pg_frame(&mut out, b'D', &dr);
                                    push_pg_frame(&mut out, b'C', b"INSERT 0 1\0");
                                } else {
                                    push_pg_frame(&mut out, b'C', b"UPDATE 1\0");
                                }
                                push_pg_frame(&mut out, b'Z', &[rfq]);
                                if s.write_all(&out).await.is_err() {
                                    break;
                                }
                            }
                        }
                    });
                }
            });
            (port, log, h)
        }

        let (p0, l0, h0) = spawn_barrier_mock(false).await;
        let (p1, l1, h1) = spawn_barrier_mock(true).await;
        let coord = TwoPhaseCoordinator::new(None).unwrap();
        let err = coord
            .execute_on_shards_detailed(
                vec![
                    (
                        "s0".into(),
                        mk_cfg(p0),
                        vec![ShardParamStmt::plain(
                            "UPDATE items SET amt = 100 / (amt - 20) WHERE id = 1".into(),
                        )],
                    ),
                    (
                        "s1".into(),
                        mk_cfg(p1),
                        vec![ShardParamStmt::plain(
                            "UPDATE items SET amt = 100 / (amt - 20) WHERE id = 2".into(),
                        )],
                    ),
                ],
                false,
                false,
                TwoPhaseFaultPoint::None,
            )
            .await
            .unwrap_err();
        assert_eq!(err.0.as_deref(), Some("22012"));
        assert!(
            l0.lock().iter().any(|s| s == "ROLLBACK") && !l0.lock().iter().any(|s| s == "COMMIT"),
            "s0 must roll back when s1 fails under 1PC barrier: {:?}",
            *l0.lock()
        );
        assert!(
            !l1.lock().iter().any(|s| s == "COMMIT"),
            "s1 must never commit on failure"
        );

        // Reference write returns single-shard count (1, not 2) and single-shard RETURNING row.
        let (rp0, _, rh0) = spawn_barrier_mock(false).await;
        let (rp1, _, rh1) = spawn_barrier_mock(false).await;
        let ref_out = coord
            .execute_on_shards_detailed(
                vec![
                    (
                        "s0".into(),
                        mk_cfg(rp0),
                        vec![ShardParamStmt::plain(
                            "INSERT INTO kinds (id, label) VALUES (9, 'new') RETURNING id".into(),
                        )],
                    ),
                    (
                        "s1".into(),
                        mk_cfg(rp1),
                        vec![ShardParamStmt::plain(
                            "INSERT INTO kinds (id, label) VALUES (9, 'new') RETURNING id".into(),
                        )],
                    ),
                ],
                false,
                true,
                TwoPhaseFaultPoint::None,
            )
            .await
            .unwrap();
        assert_eq!(ref_out.total_rows, 1);
        assert!(ref_out.row_description.is_some());
        assert_eq!(ref_out.data_rows.len(), 1);

        h0.abort();
        h1.abort();
        rh0.abort();
        rh1.abort();
    }

    #[test]
    fn async_append_fsync_does_not_block_sibling_task_on_single_thread_runtime() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let dir = crate::test_tmp::tempdir();
            let coord = Arc::new(TwoPhaseCoordinator::new(Some(dir.path())).unwrap());
            *coord.log_writer.as_ref().unwrap().test_delay.lock() =
                Some(std::time::Duration::from_millis(120));

            let ticks = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let ticks_bg = Arc::clone(&ticks);
            let done = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let done_bg = Arc::clone(&done);
            let sibling = tokio::spawn(async move {
                while !done_bg.load(Ordering::Acquire) {
                    ticks_bg.fetch_add(1, Ordering::Relaxed);
                    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                }
            });

            let rec = TwoPhaseJournalRecord {
                tx_id: "hdb2pc_nonblock".into(),
                state: TwoPhaseRecordState::Preparing,
                participants: vec![("s0".into(), "gid_0".into())],
            };
            coord.append_fsync_async(rec).await.unwrap();
            done.store(true, Ordering::Release);
            sibling.await.unwrap();

            assert!(
                ticks.load(Ordering::Relaxed) >= 4,
                "sibling task stalled during 2PC append_fsync_async: ticks={}",
                ticks.load(Ordering::Relaxed)
            );
        });
    }

    #[test]
    fn adopt_log_compacts_completed_log_to_zero_bytes() {
        let dir = crate::test_tmp::tempdir();
        let coord = TwoPhaseCoordinator::new(Some(dir.path())).unwrap();
        let log_path = dir.path().join("hdb_2pc_coordinator.log");
        for state in [
            TwoPhaseRecordState::Preparing,
            TwoPhaseRecordState::Committing,
            TwoPhaseRecordState::Completed,
        ] {
            coord
                .append_fsync(&TwoPhaseJournalRecord {
                    tx_id: "hdb2pc_1_done".into(),
                    state,
                    participants: vec![("s0".into(), "hdb2pc_1_done_0".into())],
                })
                .unwrap();
        }
        assert!(std::fs::metadata(&log_path).unwrap().len() > 0);
        drop(coord);

        let reopened = TwoPhaseCoordinator::new(Some(dir.path())).unwrap();
        reopened.adopt_log().unwrap();
        assert_eq!(std::fs::metadata(&log_path).unwrap().len(), 0);
        assert!(reopened.load_latest_states().unwrap().is_empty());

        // Subsequent append after compaction succeeds cleanly.
        reopened
            .append_fsync(&TwoPhaseJournalRecord {
                tx_id: "hdb2pc_2_next".into(),
                state: TwoPhaseRecordState::Preparing,
                participants: vec![("s0".into(), "hdb2pc_2_next_0".into())],
            })
            .unwrap();
        assert!(reopened
            .load_latest_states()
            .unwrap()
            .contains_key("hdb2pc_2_next"));
    }

    #[test]
    fn adopt_log_preserves_log_when_open_tx_present() {
        let dir = crate::test_tmp::tempdir();
        let coord = TwoPhaseCoordinator::new(Some(dir.path())).unwrap();
        let log_path = dir.path().join("hdb_2pc_coordinator.log");
        coord
            .append_fsync(&TwoPhaseJournalRecord {
                tx_id: "hdb2pc_1_open".into(),
                state: TwoPhaseRecordState::Committing,
                participants: vec![("s0".into(), "hdb2pc_1_open_0".into())],
            })
            .unwrap();
        let size_before = std::fs::metadata(&log_path).unwrap().len();
        assert!(size_before > 0);
        drop(coord);

        let reopened = TwoPhaseCoordinator::new(Some(dir.path())).unwrap();
        reopened.adopt_log().unwrap();
        assert_eq!(std::fs::metadata(&log_path).unwrap().len(), size_before);
        assert!(reopened.recovery_pending());
    }

    #[tokio::test]
    async fn begin_async_refuses_when_journal_unwritable() {
        let dir = crate::test_tmp::tempdir();
        let coord = TwoPhaseCoordinator::new(Some(dir.path())).unwrap();
        // Replace the journal file path with a directory so OpenOptions::open fails
        // deterministically even as root or on relaxed filesystems.
        let log_path = dir.path().join("hdb_2pc_coordinator.log");
        std::fs::create_dir(&log_path).unwrap();
        let err = coord
            .begin_async(vec![(
                "s0".into(),
                BackendConfig {
                    host: "127.0.0.1".into(),
                    port: 5432,
                    user: "postgres".into(),
                    password: None,
                    database: Some("postgres".into()),
                    application_name: None,
                    tls_mode: crate::backend::TlsMode::Disable,
                    connect_timeout: std::time::Duration::from_secs(1),
                    query_timeout: std::time::Duration::from_secs(1),
                    tls_config: crate::backend::tls::default_client_config(),
                },
            )])
            .await
            .err()
            .expect("unwritable journal must refuse begin_async before PREPARE");
        assert_eq!(
            err.kind(),
            std::io::ErrorKind::IsADirectory,
            "unexpected error: {err:?}"
        );
        assert!(coord.open.lock().is_empty());
    }

    #[tokio::test]
    async fn decide_commit_async_returns_uncertain_when_fallback_fsync_also_fails() {
        let dir = crate::test_tmp::tempdir();
        let coord = TwoPhaseCoordinator::new(Some(dir.path())).unwrap();
        let cfg = BackendConfig {
            host: "127.0.0.1".into(),
            port: 5432,
            user: "postgres".into(),
            password: None,
            database: Some("postgres".into()),
            application_name: None,
            tls_mode: crate::backend::TlsMode::Disable,
            connect_timeout: std::time::Duration::from_secs(1),
            query_timeout: std::time::Duration::from_secs(1),
            tls_config: crate::backend::tls::default_client_config(),
        };
        let mut tx = coord
            .begin_async(vec![("s0".into(), cfg.clone()), ("s1".into(), cfg)])
            .await
            .unwrap();
        let tx_id = tx.tx_id().to_string();
        // Fail both the Committing fsync AND the fallback Preparing fsync after write_all.
        *coord
            .log_writer
            .as_ref()
            .unwrap()
            .fail_fsync_after_write
            .lock() = 2;
        let err = tx
            .decide_commit_async()
            .await
            .expect_err("double fsync failure must return Uncertain");
        assert!(
            matches!(err, DecideCommitError::Uncertain(_)),
            "expected Uncertain, got {err:?}"
        );
        drop(tx);
        // `open.running` must stay true so live recovery does NOT roll back a
        // transaction whose Committing bytes may already have reached disk.
        let open = coord.open.lock();
        assert!(
            open.get(&tx_id).is_some_and(|t| t.running),
            "open.running must remain true after Uncertain decide_commit_async"
        );
    }

    #[test]
    #[ignore = "timing probe for 2PC journal sizing and startup replay"]
    fn probe_journal_bytes_and_replay_time() {
        use std::io::BufWriter;
        for n in [10_000usize, 100_000, 500_000] {
            let dir = crate::test_tmp::tempdir();
            let log_path = dir.path().join("hdb_2pc_coordinator.log");
            {
                let f = File::create(&log_path).unwrap();
                let mut w = BufWriter::with_capacity(256 * 1024, f);
                for i in 1..=n {
                    let tx_id = format!("hdb2pc_{i}_0123456789ab");
                    let p0 = format!("{tx_id}_0");
                    let p1 = format!("{tx_id}_1");
                    for state in [
                        TwoPhaseRecordState::Preparing,
                        TwoPhaseRecordState::Committing,
                        TwoPhaseRecordState::Completed,
                    ] {
                        let rec = TwoPhaseJournalRecord {
                            tx_id: tx_id.clone(),
                            state,
                            participants: vec![
                                ("s0".into(), p0.clone()),
                                ("s1".into(), p1.clone()),
                            ],
                        };
                        let payload = serde_json::to_string(&rec).unwrap();
                        let crc = ieee_crc32(payload.as_bytes());
                        writeln!(w, "{crc:08x}|{payload}").unwrap();
                    }
                }
                w.flush().unwrap();
                w.get_ref().sync_all().unwrap();
            }
            let bytes = std::fs::metadata(&log_path).unwrap().len();
            let b_per_tx = bytes as f64 / n as f64;
            let gb_day_12 = b_per_tx * 12.0 * 86_400.0 / 1e9;
            let gb_day_380 = b_per_tx * 380.0 * 86_400.0 / 1e9;
            let coord = TwoPhaseCoordinator::new(Some(dir.path())).unwrap();
            let t0 = std::time::Instant::now();
            coord.adopt_log().unwrap();
            let replay_ms = t0.elapsed().as_secs_f64() * 1000.0;
            let after_bytes = std::fs::metadata(&log_path).unwrap().len();
            println!(
                "txns={n} bytes={bytes} ({:.2} MB) bytes_per_tx={b_per_tx:.1} gb_day@12tps={gb_day_12:.2} gb_day@380tps={gb_day_380:.2} adopt_and_compact_ms={replay_ms:.1} bytes_after_compact={after_bytes}",
                bytes as f64 / 1e6
            );
            assert_eq!(after_bytes, 0);
        }
    }

    #[test]
    fn adopt_log_keeps_file_when_middle_line_is_damaged() {
        let dir = crate::test_tmp::tempdir();
        let coord = TwoPhaseCoordinator::new(Some(dir.path())).unwrap();
        let log_path = dir.path().join("hdb_2pc_coordinator.log");
        for state in [
            TwoPhaseRecordState::Preparing,
            TwoPhaseRecordState::Committing,
            TwoPhaseRecordState::Completed,
        ] {
            coord
                .append_fsync(&TwoPhaseJournalRecord {
                    tx_id: "hdb2pc_1_done".into(),
                    state,
                    participants: vec![("s0".into(), "hdb2pc_1_done_0".into())],
                })
                .unwrap();
        }
        // Append a damaged middle line (wrong CRC).
        let mut f = OpenOptions::new().append(true).open(&log_path).unwrap();
        writeln!(f, "deadbeef|{{\"tx_id\":\"corrupt\"}}").unwrap();
        f.sync_all().unwrap();
        drop(f);
        for state in [
            TwoPhaseRecordState::Preparing,
            TwoPhaseRecordState::Committing,
            TwoPhaseRecordState::Completed,
        ] {
            coord
                .append_fsync(&TwoPhaseJournalRecord {
                    tx_id: "hdb2pc_2_done".into(),
                    state,
                    participants: vec![("s0".into(), "hdb2pc_2_done_0".into())],
                })
                .unwrap();
        }
        let size_before = std::fs::metadata(&log_path).unwrap().len();
        drop(coord);

        let reopened = TwoPhaseCoordinator::new(Some(dir.path())).unwrap();
        reopened.adopt_log().unwrap();
        assert_eq!(
            std::fs::metadata(&log_path).unwrap().len(),
            size_before,
            "log with damaged middle line must NOT be compacted"
        );
    }

    #[tokio::test]
    async fn adopt_log_keeps_file_and_refuses_commits_on_read_error() {
        let dir = crate::test_tmp::tempdir();
        let coord = TwoPhaseCoordinator::new(Some(dir.path())).unwrap();
        let log_path = dir.path().join("hdb_2pc_coordinator.log");
        for state in [
            TwoPhaseRecordState::Preparing,
            TwoPhaseRecordState::Committing,
            TwoPhaseRecordState::Completed,
        ] {
            coord
                .append_fsync(&TwoPhaseJournalRecord {
                    tx_id: "hdb2pc_1_done".into(),
                    state,
                    participants: vec![("s0".into(), "hdb2pc_1_done_0".into())],
                })
                .unwrap();
        }
        let size_before = std::fs::metadata(&log_path).unwrap().len();
        drop(coord);

        let reopened = TwoPhaseCoordinator::new(Some(dir.path())).unwrap();
        *reopened
            .log_writer
            .as_ref()
            .unwrap()
            .fail_read_after_bytes
            .lock() = Some(16);
        let err = reopened
            .adopt_log()
            .expect_err("read error must fail adopt_log");
        assert!(
            err.contains("refusing new cross-shard commits"),
            "got: {err}"
        );
        assert_eq!(std::fs::metadata(&log_path).unwrap().len(), size_before);
        let cfg = BackendConfig {
            host: "127.0.0.1".into(),
            port: 5432,
            user: "postgres".into(),
            password: None,
            database: Some("postgres".into()),
            application_name: None,
            tls_mode: crate::backend::TlsMode::Disable,
            connect_timeout: std::time::Duration::from_secs(1),
            query_timeout: std::time::Duration::from_secs(1),
            tls_config: crate::backend::tls::default_client_config(),
        };
        assert!(
            reopened
                .begin_async(vec![("s0".into(), cfg)])
                .await
                .is_err(),
            "begin_async must refuse new commits after journal read error"
        );
    }

    #[tokio::test]
    async fn compact_empty_and_first_create_refuse_commits_on_dir_sync_failure() {
        let cfg = BackendConfig {
            host: "127.0.0.1".into(),
            port: 5432,
            user: "postgres".into(),
            password: None,
            database: Some("postgres".into()),
            application_name: None,
            tls_mode: crate::backend::TlsMode::Disable,
            connect_timeout: std::time::Duration::from_secs(1),
            query_timeout: std::time::Duration::from_secs(1),
            tls_config: crate::backend::tls::default_client_config(),
        };

        // (a) First creation fails when parent directory sync fails.
        let dir_new = crate::test_tmp::tempdir();
        let fresh = TwoPhaseCoordinator::new(Some(dir_new.path())).unwrap();
        *fresh.log_writer.as_ref().unwrap().fail_dir_sync.lock() = true;
        let err = fresh
            .begin_async(vec![("s0".into(), cfg.clone())])
            .await
            .err()
            .expect("first create must fail when parent dir sync fails");
        assert!(err.to_string().contains("directory sync"), "got: {err}");
        assert!(fresh.open.lock().is_empty());

        // (b) Startup compaction fails when parent directory sync fails and refuses new commits.
        let dir_cmp = crate::test_tmp::tempdir();
        let coord = TwoPhaseCoordinator::new(Some(dir_cmp.path())).unwrap();
        for state in [
            TwoPhaseRecordState::Preparing,
            TwoPhaseRecordState::Committing,
            TwoPhaseRecordState::Completed,
        ] {
            coord
                .append_fsync(&TwoPhaseJournalRecord {
                    tx_id: "hdb2pc_1_done".into(),
                    state,
                    participants: vec![("s0".into(), "hdb2pc_1_done_0".into())],
                })
                .unwrap();
        }
        drop(coord);
        let reopened = TwoPhaseCoordinator::new(Some(dir_cmp.path())).unwrap();
        *reopened.log_writer.as_ref().unwrap().fail_dir_sync.lock() = true;
        let err = reopened
            .adopt_log()
            .expect_err("compact_empty must fail on dir sync error");
        assert!(
            err.contains("refusing new cross-shard commits"),
            "got: {err}"
        );
        assert!(
            reopened
                .begin_async(vec![("s0".into(), cfg)])
                .await
                .is_err(),
            "begin_async must refuse new commits after compaction dir sync error"
        );
    }

    #[tokio::test]
    async fn crash_between_rename_and_dir_sync_never_accepts_new_commit() {
        let dir = crate::test_tmp::tempdir();
        let log_path = dir.path().join("hdb_2pc_coordinator.log");
        let coord = TwoPhaseCoordinator::new(Some(dir.path())).unwrap();
        for state in [
            TwoPhaseRecordState::Preparing,
            TwoPhaseRecordState::Committing,
            TwoPhaseRecordState::Completed,
        ] {
            coord
                .append_fsync(&TwoPhaseJournalRecord {
                    tx_id: "hdb2pc_1_done".into(),
                    state,
                    participants: vec![("s0".into(), "hdb2pc_1_done_0".into())],
                })
                .unwrap();
        }
        let pre_rename_snapshot = std::fs::read(&log_path).unwrap();
        drop(coord);

        // Simulate crash immediately after rename, before parent directory fsync completes.
        let reopened = TwoPhaseCoordinator::new(Some(dir.path())).unwrap();
        *reopened.log_writer.as_ref().unwrap().fail_dir_sync.lock() = true;
        assert!(reopened.adopt_log().is_err());
        let cfg = BackendConfig {
            host: "127.0.0.1".into(),
            port: 5432,
            user: "postgres".into(),
            password: None,
            database: Some("postgres".into()),
            application_name: None,
            tls_mode: crate::backend::TlsMode::Disable,
            connect_timeout: std::time::Duration::from_secs(1),
            query_timeout: std::time::Duration::from_secs(1),
            tls_config: crate::backend::tls::default_client_config(),
        };
        assert!(
            reopened
                .begin_async(vec![("s0".into(), cfg)])
                .await
                .is_err(),
            "must never accept new commits between rename and dir sync"
        );
        drop(reopened);

        // Reopening post-rename empty log succeeds cleanly.
        let post_rename = TwoPhaseCoordinator::new(Some(dir.path())).unwrap();
        post_rename.adopt_log().unwrap();
        assert!(!post_rename.recovery_pending());
        drop(post_rename);

        // Reopening pre-rename completed snapshot also recovers cleanly with zero lost records.
        std::fs::write(&log_path, &pre_rename_snapshot).unwrap();
        let pre_rename = TwoPhaseCoordinator::new(Some(dir.path())).unwrap();
        pre_rename.adopt_log().unwrap();
        assert!(!pre_rename.recovery_pending());
        assert_eq!(std::fs::metadata(&log_path).unwrap().len(), 0);
    }

    fn dummy_shard_cfg() -> BackendConfig {
        BackendConfig {
            host: "127.0.0.1".into(),
            port: 5432,
            user: "postgres".into(),
            password: None,
            database: Some("postgres".into()),
            application_name: None,
            tls_mode: crate::backend::TlsMode::Disable,
            connect_timeout: std::time::Duration::from_secs(1),
            query_timeout: std::time::Duration::from_secs(1),
            tls_config: crate::backend::tls::default_client_config(),
        }
    }

    #[tokio::test]
    async fn group_commit_coalesces_concurrent_durable_flushes_and_parity_mode_is_1_to_1() {
        let dir_batch = crate::test_tmp::tempdir();
        let coord = Arc::new(
            TwoPhaseCoordinator::with_config(
                Some(dir_batch.path()),
                CoordLogConfig {
                    group_commit_enabled: true,
                    group_commit_max_batch: 64,
                    group_commit_delay_us: 25_000,
                    group_commit_queue_capacity: 128,
                    end_record_flush_ms: 250,
                    journal_compact_threshold_bytes: 0,
                },
            )
            .unwrap(),
        );
        let barrier = Arc::new(tokio::sync::Barrier::new(16));
        let mut tasks = Vec::new();
        for i in 0..16 {
            let c = Arc::clone(&coord);
            let b = Arc::clone(&barrier);
            tasks.push(tokio::spawn(async move {
                b.wait().await;
                c.append_fsync_async(TwoPhaseJournalRecord {
                    tx_id: format!("gc_tx_{i}"),
                    state: TwoPhaseRecordState::Preparing,
                    participants: vec![("s0".into(), format!("gid_{i}"))],
                })
                .await
                .unwrap();
            }));
        }
        for t in tasks {
            t.await.unwrap();
        }
        let batched_fsyncs = coord
            .log_writer
            .as_ref()
            .unwrap()
            .fsync_count
            .load(Ordering::Relaxed);
        assert!(
            batched_fsyncs < 8,
            "expected group commit to coalesce 16 concurrent durable records into <8 fsyncs, got {batched_fsyncs}"
        );
        assert_eq!(coord.load_latest_states().unwrap().len(), 16);

        // group_commit_max_batch = 1 guarantees strict 1:1 per-record fsync parity.
        let dir_parity = crate::test_tmp::tempdir();
        let parity = TwoPhaseCoordinator::with_config(
            Some(dir_parity.path()),
            CoordLogConfig {
                group_commit_enabled: true,
                group_commit_max_batch: 1,
                group_commit_delay_us: 0,
                group_commit_queue_capacity: 64,
                end_record_flush_ms: 0,
                journal_compact_threshold_bytes: 0,
            },
        )
        .unwrap();
        for i in 0..4 {
            parity
                .append_fsync_async(TwoPhaseJournalRecord {
                    tx_id: format!("p_tx_{i}"),
                    state: TwoPhaseRecordState::Preparing,
                    participants: vec![("s0".into(), format!("pgid_{i}"))],
                })
                .await
                .unwrap();
        }
        assert_eq!(
            parity
                .log_writer
                .as_ref()
                .unwrap()
                .fsync_count
                .load(Ordering::Relaxed),
            4
        );
    }

    #[tokio::test]
    async fn end_records_piggyback_and_flush_on_idle_timer() {
        let dir = crate::test_tmp::tempdir();
        let coord = TwoPhaseCoordinator::with_config(
            Some(dir.path()),
            CoordLogConfig {
                group_commit_enabled: true,
                group_commit_max_batch: 64,
                group_commit_delay_us: 0,
                group_commit_queue_capacity: 64,
                end_record_flush_ms: 60,
                journal_compact_threshold_bytes: 0,
            },
        )
        .unwrap();
        let fsync_before = coord
            .log_writer
            .as_ref()
            .unwrap()
            .fsync_count
            .load(Ordering::Relaxed);
        let mut tx = coord
            .begin_async(vec![("s0".into(), dummy_shard_cfg())])
            .await
            .unwrap();
        let tx_id = tx.tx_id().to_string();
        tx.decide_commit_async().await.unwrap();
        let fsync_after_decide = coord
            .log_writer
            .as_ref()
            .unwrap()
            .fsync_count
            .load(Ordering::Relaxed);
        assert_eq!(fsync_after_decide - fsync_before, 2);

        // Ending should enqueue without immediately triggering a 3rd fsync.
        tx.end_async().await;
        let fsync_immediately_after = coord
            .log_writer
            .as_ref()
            .unwrap()
            .fsync_count
            .load(Ordering::Relaxed);
        assert_eq!(fsync_immediately_after, fsync_after_decide);

        // Next durable write piggybacks the Completed record with only 1 fsync.
        coord
            .append_fsync_async(TwoPhaseJournalRecord {
                tx_id: "piggy_trigger".into(),
                state: TwoPhaseRecordState::Preparing,
                participants: vec![("s0".into(), "piggy_g".into())],
            })
            .await
            .unwrap();
        assert_eq!(
            coord
                .log_writer
                .as_ref()
                .unwrap()
                .fsync_count
                .load(Ordering::Relaxed),
            fsync_after_decide + 1
        );
        // Verify Completed is already durable on disk without calling flush_now.
        let mut seen = BTreeMap::new();
        coord
            .read_log(|r| {
                seen.insert(r.tx_id.clone(), r.state);
            })
            .unwrap();
        assert_eq!(seen.get(&tx_id), Some(&TwoPhaseRecordState::Completed));

        // Idle timer flushes trailing EndRecord automatically within end_record_flush_ms.
        coord
            .record_end_async(TwoPhaseJournalRecord {
                tx_id: "piggy_trigger".into(),
                state: TwoPhaseRecordState::Preparing,
                participants: vec![("s0".into(), "piggy_g".into())],
            })
            .await;
        tokio::time::sleep(std::time::Duration::from_millis(160)).await;
        let mut seen2 = BTreeMap::new();
        coord
            .read_log(|r| {
                seen2.insert(r.tx_id.clone(), r.state);
            })
            .unwrap();
        assert_eq!(
            seen2.get("piggy_trigger"),
            Some(&TwoPhaseRecordState::RolledBack)
        );
    }

    #[tokio::test]
    async fn row9_batch_fsync_failure_returns_uncertain_to_every_committing_waiter() {
        let dir = crate::test_tmp::tempdir();
        let coord = Arc::new(
            TwoPhaseCoordinator::with_config(
                Some(dir.path()),
                CoordLogConfig {
                    group_commit_enabled: true,
                    group_commit_max_batch: 64,
                    group_commit_delay_us: 30_000,
                    group_commit_queue_capacity: 64,
                    end_record_flush_ms: 250,
                    journal_compact_threshold_bytes: 0,
                },
            )
            .unwrap(),
        );
        let mut txs = Vec::new();
        for _ in 0..4 {
            txs.push(
                coord
                    .begin_async(vec![("s0".into(), dummy_shard_cfg())])
                    .await
                    .unwrap(),
            );
        }
        // Fail both the coalesced Committing batch AND any fallback Preparing flushes.
        *coord
            .log_writer
            .as_ref()
            .unwrap()
            .fail_fsync_after_write
            .lock() = 16;
        async fn run_one(
            mut tx: CommittingTransaction<'_>,
            b: &tokio::sync::Barrier,
        ) -> (String, Result<(), DecideCommitError>) {
            let id = tx.tx_id().to_string();
            b.wait().await;
            let res = tx.decide_commit_async().await;
            (id, res)
        }
        let barrier = tokio::sync::Barrier::new(4);
        let mut it = txs.into_iter();
        let (tx0, tx1, tx2, tx3) = (
            it.next().unwrap(),
            it.next().unwrap(),
            it.next().unwrap(),
            it.next().unwrap(),
        );
        let (r0, r1, r2, r3) = tokio::join!(
            run_one(tx0, &barrier),
            run_one(tx1, &barrier),
            run_one(tx2, &barrier),
            run_one(tx3, &barrier),
        );
        let mut ids = Vec::new();
        for (id, res) in [r0, r1, r2, r3] {
            assert!(
                matches!(res, Err(DecideCommitError::Uncertain(_))),
                "every waiter in failed Committing batch must get Uncertain, got {res:?}"
            );
            ids.push(id);
        }
        let open = coord.open.lock();
        for id in ids {
            assert!(
                open.get(&id).is_some_and(|t| t.running && t.record.state == TwoPhaseRecordState::Committing),
                "open transaction {id} must stay running/Committing so recovery never rolls back"
            );
        }
    }

    #[tokio::test]
    async fn runtime_compaction_shrinks_log_preserves_open_tx_and_respects_damage_and_dir_sync() {
        let dir = crate::test_tmp::tempdir();
        let log_path = dir.path().join("hdb_2pc_coordinator.log");
        let coord = TwoPhaseCoordinator::with_config(
            Some(dir.path()),
            CoordLogConfig {
                group_commit_enabled: true,
                group_commit_max_batch: 1,
                group_commit_delay_us: 0,
                group_commit_queue_capacity: 64,
                end_record_flush_ms: 0,
                journal_compact_threshold_bytes: 512,
            },
        )
        .unwrap();
        // Keep one open transaction across compaction.
        let open_tx = coord
            .begin_async(vec![("s0".into(), dummy_shard_cfg())])
            .await
            .unwrap();
        let open_id = open_tx.tx_id().to_string();
        for _ in 0..8 {
            let mut tx = coord
                .begin_async(vec![("s0".into(), dummy_shard_cfg())])
                .await
                .unwrap();
            tx.decide_commit_async().await.unwrap();
            tx.end_async().await;
        }
        assert!(
            coord
                .log_writer
                .as_ref()
                .unwrap()
                .compaction_count
                .load(Ordering::Relaxed)
                >= 1,
            "expected runtime compaction to trigger once threshold exceeded"
        );
        let latest = coord.load_latest_states().unwrap();
        assert_eq!(latest.len(), 1, "only the still-open tx should remain");
        assert!(latest.contains_key(&open_id));
        drop(open_tx);

        // If dir sync fails during compaction, coordinator fails closed.
        *coord.log_writer.as_ref().unwrap().fail_dir_sync.lock() = true;
        coord
            .log_writer
            .as_ref()
            .unwrap()
            .written_bytes
            .store(1024, Ordering::Relaxed);
        coord
            .record_end_async(TwoPhaseJournalRecord {
                tx_id: open_id,
                state: TwoPhaseRecordState::Preparing,
                participants: vec![("s0".into(), "g".into())],
            })
            .await;
        assert!(
            coord
                .begin_async(vec![("s0".into(), dummy_shard_cfg())])
                .await
                .is_err(),
            "failed runtime compaction dir sync must refuse new commits"
        );
        drop(coord);

        // Damaged log on adopt skips runtime compaction forever.
        let dir2 = crate::test_tmp::tempdir();
        let p2 = dir2.path().join("hdb_2pc_coordinator.log");
        std::fs::write(&p2, "00000000|{\"corrupt\":true}\n").unwrap();
        let c2 = TwoPhaseCoordinator::with_config(
            Some(dir2.path()),
            CoordLogConfig {
                group_commit_enabled: true,
                group_commit_max_batch: 1,
                group_commit_delay_us: 0,
                group_commit_queue_capacity: 64,
                end_record_flush_ms: 0,
                journal_compact_threshold_bytes: 64,
            },
        )
        .unwrap();
        assert!(c2.adopt_log().is_ok());
        assert!(c2.had_damaged_lines_on_adopt.load(Ordering::Acquire));
        for _ in 0..4 {
            let mut tx = c2
                .begin_async(vec![("s0".into(), dummy_shard_cfg())])
                .await
                .unwrap();
            tx.decide_commit_async().await.unwrap();
            tx.end_async().await;
        }
        assert_eq!(
            c2.log_writer
                .as_ref()
                .unwrap()
                .compaction_count
                .load(Ordering::Relaxed),
            0,
            "runtime compaction must never overwrite a damaged journal"
        );
        let _ = log_path;
    }

    #[tokio::test]
    async fn torn_trailing_crc_in_group_write_preserves_prior_records_and_queue_full_fails_closed()
    {
        let dir = crate::test_tmp::tempdir();
        let log_path = dir.path().join("hdb_2pc_coordinator.log");
        let coord = TwoPhaseCoordinator::with_config(
            Some(dir.path()),
            CoordLogConfig {
                group_commit_enabled: true,
                group_commit_max_batch: 16,
                group_commit_delay_us: 0,
                group_commit_queue_capacity: 64,
                end_record_flush_ms: 0,
                journal_compact_threshold_bytes: 0,
            },
        )
        .unwrap();
        coord
            .append_fsync_async(TwoPhaseJournalRecord {
                tx_id: "good_tx".into(),
                state: TwoPhaseRecordState::Committing,
                participants: vec![("s0".into(), "g0".into())],
            })
            .await
            .unwrap();
        drop(coord);

        // Append torn mid-JSONL trailing bytes simulating a crash mid-group-write.
        use std::io::Write as _;
        let mut f = OpenOptions::new().append(true).open(&log_path).unwrap();
        f.write_all(b"deadbeef|{\"tx_id\":\"torn").unwrap();
        drop(f);

        let reopened = TwoPhaseCoordinator::new(Some(dir.path())).unwrap();
        reopened.adopt_log().unwrap();
        let latest = reopened.load_latest_states().unwrap();
        assert_eq!(
            latest.get("good_tx").map(|r| r.state),
            Some(TwoPhaseRecordState::Committing)
        );
        assert!(!latest.contains_key("torn"));

        // Disconnected/stopped writer queue fails closed cleanly before PREPARE.
        if let Some(w) = reopened.log_writer.as_ref() {
            w.tx.lock().take();
        }
        assert!(reopened
            .begin_async(vec![("s0".into(), dummy_shard_cfg())])
            .await
            .is_err());
    }

    #[tokio::test]
    async fn runtime_compaction_preserves_concurrent_committing_and_preparing_records() {
        let dir = crate::test_tmp::tempdir();
        let coord = Arc::new(
            TwoPhaseCoordinator::with_config(
                Some(dir.path()),
                CoordLogConfig {
                    group_commit_enabled: true,
                    group_commit_max_batch: 64,
                    group_commit_delay_us: 250,
                    group_commit_queue_capacity: 256,
                    end_record_flush_ms: 0,
                    journal_compact_threshold_bytes: 1,
                },
            )
            .unwrap(),
        );

        let mut expected_committing = Vec::new();
        let mut expected_preparing = Vec::new();
        for _ in 0..8 {
            let mut tx = coord
                .begin_async(vec![("s0".into(), dummy_shard_cfg())])
                .await
                .unwrap();
            expected_committing.push(tx.tx_id().to_string());
            tx.decide_commit_async().await.unwrap();
            std::mem::forget(tx);
        }
        for _ in 0..8 {
            let tx = coord
                .begin_async(vec![("s0".into(), dummy_shard_cfg())])
                .await
                .unwrap();
            expected_preparing.push(tx.tx_id().to_string());
            std::mem::forget(tx);
        }

        // Drive completed txns alongside concurrent compaction triggers (threshold = 1).
        let barrier = tokio::sync::Barrier::new(5);
        let c1 = Arc::clone(&coord);
        let c2 = Arc::clone(&coord);
        let c3 = Arc::clone(&coord);
        let c4 = Arc::clone(&coord);
        let c5 = Arc::clone(&coord);
        async fn churn(c: Arc<TwoPhaseCoordinator>, b: &tokio::sync::Barrier) {
            b.wait().await;
            for _ in 0..6 {
                let mut tx = c
                    .begin_async(vec![("s0".into(), dummy_shard_cfg())])
                    .await
                    .unwrap();
                tx.decide_commit_async().await.unwrap();
                tx.end_async().await;
            }
        }
        async fn compact_loop(c: Arc<TwoPhaseCoordinator>, b: &tokio::sync::Barrier) {
            b.wait().await;
            for _ in 0..12 {
                c.maybe_compact_runtime().await;
                tokio::task::yield_now().await;
            }
        }
        tokio::join!(
            churn(c1, &barrier),
            churn(c2, &barrier),
            churn(c3, &barrier),
            churn(c4, &barrier),
            compact_loop(c5, &barrier),
        );

        assert!(
            coord
                .log_writer
                .as_ref()
                .unwrap()
                .compaction_count
                .load(Ordering::Relaxed)
                >= 1,
            "expected runtime compaction to run concurrently"
        );
        drop(coord);

        let reopened = TwoPhaseCoordinator::new(Some(dir.path())).unwrap();
        let (left, report) = reopened.load_unfinished_locked(true).unwrap();
        assert!(report.clean_eof);
        let by_id: HashMap<String, TwoPhaseRecordState> =
            left.into_iter().map(|r| (r.tx_id, r.state)).collect();
        for id in &expected_committing {
            assert_eq!(
                by_id.get(id).copied(),
                Some(TwoPhaseRecordState::Committing),
                "in-flight Committing tx {id} must survive concurrent compaction"
            );
        }
        for id in &expected_preparing {
            assert_eq!(
                by_id.get(id).copied(),
                Some(TwoPhaseRecordState::Preparing),
                "in-flight Preparing tx {id} must survive concurrent compaction"
            );
        }
    }

    #[tokio::test]
    async fn runtime_compaction_fails_closed_after_writer_io_error() {
        let dir = crate::test_tmp::tempdir();
        let coord = TwoPhaseCoordinator::with_config(
            Some(dir.path()),
            CoordLogConfig {
                group_commit_enabled: true,
                group_commit_max_batch: 1,
                group_commit_delay_us: 0,
                group_commit_queue_capacity: 64,
                end_record_flush_ms: 0,
                journal_compact_threshold_bytes: 1,
            },
        )
        .unwrap();
        let w = coord.log_writer.as_ref().unwrap();
        let mut tx = coord
            .begin_async(vec![("s0".into(), dummy_shard_cfg())])
            .await
            .unwrap();
        tx.decide_commit_async().await.unwrap();
        // Inject an I/O error on the next durable flush (poisons writer).
        *w.fail_fsync_after_write.lock() = 1;
        assert!(coord
            .begin_async(vec![("s0".into(), dummy_shard_cfg())])
            .await
            .is_err());
        let before = w.compaction_count.load(Ordering::Relaxed);
        tx.end_async().await;
        assert_eq!(
            w.compaction_count.load(Ordering::Relaxed),
            before,
            "poisoned writer must refuse compaction"
        );
        assert!(
            coord.journal_unhealthy.lock().is_some(),
            "refused compaction must mark journal unhealthy"
        );
        assert!(coord
            .begin_async(vec![("s0".into(), dummy_shard_cfg())])
            .await
            .is_err());
    }
}
