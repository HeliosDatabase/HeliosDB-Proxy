//! Multi-shard write coordinator (`PX-W09` `S3` & `S4`):
//!
//! - Multi-row `INSERT` and `COPY ... FROM STDIN` per-shard splitter with row-number error mapping.
//! - Durable `fsync` Two-Phase Commit (`PREPARE TRANSACTION` / `COMMIT PREPARED` / `ROLLBACK PREPARED`)
//!   with CRC32-checked WAL log and startup `recover_in_doubt` against `pg_prepared_xacts`.
//! - Reference-table broadcast (`SET LOCAL hdb.reference_broadcast = on`, `HD003`) & DDL 2PC fan-out.
//! - S4 live range-move follower (`HoldScope::ShardRange` hold gate, map swap, cache invalidation).

use crate::backend::{BackendClient, BackendConfig};
use crate::config::{ShardFunction, ShardKeyColumn};
use crate::protocol::{Message, MessageType};
use crate::switchover_buffer::{HoldReason, HoldScope, ReleaseCause, SwitchoverGate};
use bytes::{BufMut, BytesMut};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap};
use std::fs::{File, OpenOptions};
use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use tokio::io::AsyncWriteExt;

use super::extractor::resolve_shard_for_key;
use super::hash::parse_datum_for_family;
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
        _ => None,
    }
}

/// Execute per-shard SQL statements for one non-2PC participant, wrapping multi-statement
/// batches (e.g. `SET LOCAL hdb.reference_broadcast = 'on'` + DML) in `BEGIN ... COMMIT`.
async fn execute_one_phase_participant(
    sid: String,
    cfg: BackendConfig,
    stmts: Vec<String>,
) -> Result<u64, (Option<&'static str>, String)> {
    let mut cli = BackendClient::connect(&cfg)
        .await
        .map_err(|e| (Some("08006"), format!("shard {sid} connect error: {e}")))?;
    let multi = stmts.len() > 1;
    if multi {
        if let Err(e) = cli.simple_query("BEGIN").await {
            let code = map_backend_sqlstate(cli.last_error_sqlstate());
            cli.close().await;
            return Err((
                code.or(Some("08006")),
                format!("shard {sid} BEGIN error: {e}"),
            ));
        }
    }
    let mut rows = 0u64;
    for sql in stmts {
        match cli.simple_query(&sql).await {
            Ok(res) => {
                rows = rows.saturating_add(parse_affected_rows(&res.command_tag));
            }
            Err(e) => {
                let code = map_backend_sqlstate(cli.last_error_sqlstate());
                if multi {
                    let _ = cli.simple_query("ROLLBACK").await;
                }
                cli.close().await;
                return Err((code, e.to_string()));
            }
        }
    }
    if multi {
        if let Err(e) = cli.simple_query("COMMIT").await {
            let code = map_backend_sqlstate(cli.last_error_sqlstate());
            let _ = cli.simple_query("ROLLBACK").await;
            cli.close().await;
            return Err((code, format!("shard {sid} COMMIT error: {e}")));
        }
    }
    cli.close().await;
    Ok(rows)
}

/// Append-only CRC32-checksummed, `fsync`-enforced 2PC coordinator log.
pub struct TwoPhaseCoordinator {
    log_path: Option<PathBuf>,
    write_lock: parking_lot::Mutex<()>,
    in_doubt_count: AtomicU64,
    tx_seq: AtomicU64,
}

impl TwoPhaseCoordinator {
    pub fn new(journal_dir: Option<&Path>) -> std::io::Result<Self> {
        let log_path = if let Some(dir) = journal_dir {
            std::fs::create_dir_all(dir)?;
            Some(dir.join("hdb_2pc_coordinator.log"))
        } else {
            None
        };
        Ok(Self {
            log_path,
            write_lock: parking_lot::Mutex::new(()),
            in_doubt_count: AtomicU64::new(0),
            tx_seq: AtomicU64::new(1),
        })
    }

    pub fn in_doubt_count(&self) -> u64 {
        self.in_doubt_count.load(Ordering::Relaxed)
    }

    pub fn next_tx_id(&self) -> String {
        let seq = self.tx_seq.fetch_add(1, Ordering::AcqRel);
        let id = uuid::Uuid::new_v4().simple().to_string();
        format!("hdb2pc_{seq}_{}", &id[..12])
    }

    pub fn append_fsync(&self, rec: &TwoPhaseJournalRecord) -> std::io::Result<()> {
        let Some(path) = &self.log_path else {
            return Ok(());
        };
        let payload = serde_json::to_string(rec)
            .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;
        let crc = ieee_crc32(payload.as_bytes());
        let line = format!("{crc:08x}|{payload}\n");
        let _g = self.write_lock.lock();
        let mut f = OpenOptions::new().create(true).append(true).open(path)?;
        f.write_all(line.as_bytes())?;
        f.sync_all()
    }

    /// Replay the durable coordinator log on startup to compute the latest state per `tx_id`.
    pub fn load_latest_states(&self) -> std::io::Result<BTreeMap<String, TwoPhaseJournalRecord>> {
        let mut latest = BTreeMap::new();
        let Some(path) = &self.log_path else {
            return Ok(latest);
        };
        let Ok(file) = File::open(path) else {
            return Ok(latest);
        };
        let reader = BufReader::new(file);
        for line in reader.lines() {
            let line = match line {
                Ok(l) => l,
                Err(_) => break, // ignore torn trailing bytes on crash
            };
            let Some((hex_crc, json)) = line.split_once('|') else {
                continue;
            };
            let Ok(expected) = u32::from_str_radix(hex_crc, 16) else {
                continue;
            };
            if ieee_crc32(json.as_bytes()) != expected {
                continue;
            }
            if let Ok(rec) = serde_json::from_str::<TwoPhaseJournalRecord>(json) {
                latest.insert(rec.tx_id.clone(), rec);
            }
        }
        Ok(latest)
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
        if participants.is_empty() {
            return Ok(0);
        }
        // Single-shard or non-2PC fast path: execute all participants concurrently, wrapping
        // multi-statement batches (`SET LOCAL hdb.reference_broadcast = 'on'` + DML) in BEGIN..COMMIT.
        if participants.len() == 1 || !two_phase {
            let futs: Vec<_> = participants
                .into_iter()
                .map(|(sid, cfg, stmts)| execute_one_phase_participant(sid, cfg, stmts))
                .collect();
            let outcomes = join_all_futures(futs).await;
            let mut total_rows = 0u64;
            for outcome in outcomes {
                total_rows = total_rows.saturating_add(outcome?);
            }
            return Ok(total_rows);
        }

        let tx_id = self.next_tx_id();
        let gids: Vec<(String, String)> = participants
            .iter()
            .enumerate()
            .map(|(i, (sid, _, _))| (sid.clone(), format!("{tx_id}_{i}")))
            .collect();

        let _ = self.append_fsync(&TwoPhaseJournalRecord {
            tx_id: tx_id.clone(),
            state: TwoPhaseRecordState::Preparing,
            participants: gids.clone(),
        });

        let mut prepared: Vec<(String, BackendConfig, String)> =
            Vec::with_capacity(participants.len());
        let mut total_rows = 0u64;

        for (i, (sid, cfg, stmts)) in participants.into_iter().enumerate() {
            let gid = gids[i].1.clone();
            let mut cli = match BackendClient::connect(&cfg).await {
                Ok(c) => c,
                Err(e) => {
                    self.rollback_prepared(&prepared).await;
                    let _ = self.append_fsync(&TwoPhaseJournalRecord {
                        tx_id,
                        state: TwoPhaseRecordState::RolledBack,
                        participants: gids,
                    });
                    return Err((Some("08006"), format!("2PC shard {sid} connect error: {e}")));
                }
            };
            if let Err(e) = cli.simple_query("BEGIN").await {
                cli.close().await;
                self.rollback_prepared(&prepared).await;
                return Err((Some("08006"), format!("2PC shard {sid} BEGIN failed: {e}")));
            }
            for sql in stmts {
                match cli.simple_query(&sql).await {
                    Ok(res) => {
                        total_rows =
                            total_rows.saturating_add(parse_affected_rows(&res.command_tag));
                    }
                    Err(e) => {
                        let _ = cli.simple_query("ROLLBACK").await;
                        cli.close().await;
                        self.rollback_prepared(&prepared).await;
                        let _ = self.append_fsync(&TwoPhaseJournalRecord {
                            tx_id,
                            state: TwoPhaseRecordState::RolledBack,
                            participants: gids,
                        });
                        return Err((None, format!("2PC shard {sid} error: {e}")));
                    }
                }
            }
            if let Err(e) = cli
                .simple_query(&format!(
                    "PREPARE TRANSACTION '{}'",
                    gid.replace('\'', "''")
                ))
                .await
            {
                let _ = cli.simple_query("ROLLBACK").await;
                cli.close().await;
                self.rollback_prepared(&prepared).await;
                let _ = self.append_fsync(&TwoPhaseJournalRecord {
                    tx_id,
                    state: TwoPhaseRecordState::RolledBack,
                    participants: gids,
                });
                return Err((Some("40001"), format!("2PC PREPARE failed on {sid}: {e}")));
            }
            cli.close().await;
            prepared.push((sid, cfg, gid));
        }

        if fault == TwoPhaseFaultPoint::CrashAfterPrepareBeforeLog {
            self.in_doubt_count.fetch_add(1, Ordering::Relaxed);
            return Err((
                Some("58000"),
                format!("injected fault after PREPARE before WAL log ({tx_id})"),
            ));
        }

        self.append_fsync(&TwoPhaseJournalRecord {
            tx_id: tx_id.clone(),
            state: TwoPhaseRecordState::Committing,
            participants: gids.clone(),
        })
        .map_err(|e| (Some("58000"), format!("2PC WAL fsync error: {e}")))?;

        if fault == TwoPhaseFaultPoint::CrashAfterLogBeforeCommit {
            self.in_doubt_count.fetch_add(1, Ordering::Relaxed);
            return Err((
                Some("58000"),
                format!("injected fault after COMMITTING fsync before COMMIT PREPARED ({tx_id})"),
            ));
        }

        let commit_futs: Vec<_> = prepared
            .iter()
            .map(|(sid, cfg, gid)| async move {
                let mut cli = BackendClient::connect(cfg)
                    .await
                    .map_err(|e| (Some("08006"), format!("2PC commit connect {sid}: {e}")))?;
                cli.simple_query(&format!("COMMIT PREPARED '{}'", gid.replace('\'', "''")))
                    .await
                    .map_err(|e| {
                        (
                            Some("58000"),
                            format!("2PC COMMIT PREPARED {gid} on {sid}: {e}"),
                        )
                    })?;
                cli.close().await;
                Ok::<(), (Option<&'static str>, String)>(())
            })
            .collect();
        for res in join_all_futures(commit_futs).await {
            res?;
        }

        let _ = self.append_fsync(&TwoPhaseJournalRecord {
            tx_id,
            state: TwoPhaseRecordState::Completed,
            participants: gids,
        });
        Ok(total_rows)
    }

    async fn rollback_prepared(&self, prepared: &[(String, BackendConfig, String)]) {
        let rb_futs: Vec<_> = prepared
            .iter()
            .map(|(_sid, cfg, gid)| async move {
                if let Ok(mut cli) = BackendClient::connect(cfg).await {
                    let _ = cli
                        .simple_query(&format!("ROLLBACK PREPARED '{}'", gid.replace('\'', "''")))
                        .await;
                    cli.close().await;
                }
            })
            .collect();
        let _ = join_all_futures(rb_futs).await;
    }

    /// Reconcile `pg_prepared_xacts` across all shards against the durable coordinator WAL.
    /// Commits transactions logged as `Committing` and rolls back orphaned `Preparing` transactions.
    pub async fn recover_in_doubt(
        &self,
        shard_cfgs: &[(String, BackendConfig)],
    ) -> Result<usize, String> {
        let states = self.load_latest_states().map_err(|e| e.to_string())?;
        let mut commit_gids = std::collections::HashSet::new();
        let mut active_txs = Vec::new();
        for rec in states.values() {
            match rec.state {
                TwoPhaseRecordState::Committing => {
                    for (_, gid) in &rec.participants {
                        commit_gids.insert(gid.clone());
                    }
                    active_txs.push(rec.clone());
                }
                TwoPhaseRecordState::Preparing => {
                    active_txs.push(rec.clone());
                }
                TwoPhaseRecordState::Completed | TwoPhaseRecordState::RolledBack => {}
            }
        }

        let mut recovered = 0usize;
        for (_sid, cfg) in shard_cfgs {
            let mut cli = BackendClient::connect(cfg)
                .await
                .map_err(|e| e.to_string())?;
            let res = cli
                .simple_query("SELECT gid FROM pg_prepared_xacts WHERE gid LIKE 'hdb2pc_%'")
                .await
                .map_err(|e| e.to_string())?;
            for row in res.rows {
                if let Some(crate::backend::TextValue::Text(gid)) = row.first() {
                    let action = if commit_gids.contains(gid) {
                        format!("COMMIT PREPARED '{}'", gid.replace('\'', "''"))
                    } else {
                        format!("ROLLBACK PREPARED '{}'", gid.replace('\'', "''"))
                    };
                    cli.simple_query(&action).await.map_err(|e| e.to_string())?;
                    recovered += 1;
                }
            }
            cli.close().await;
        }

        for rec in active_txs {
            let final_state = if rec.state == TwoPhaseRecordState::Committing {
                TwoPhaseRecordState::Completed
            } else {
                TwoPhaseRecordState::RolledBack
            };
            let _ = self.append_fsync(&TwoPhaseJournalRecord {
                tx_id: rec.tx_id,
                state: final_state,
                participants: rec.participants,
            });
        }
        self.in_doubt_count.store(0, Ordering::Release);
        Ok(recovered)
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
    let mut out = Vec::with_capacity(per_shard_rows.len());
    for (&shard_idx, rows) in per_shard_rows {
        let mut tuple_sqls = Vec::with_capacity(rows.len());
        let mut row_nums = Vec::with_capacity(rows.len());
        for (row_num, raw_tup) in rows {
            tuple_sqls.push(raw_tup.as_str());
            row_nums.push(*row_num);
        }
        let sql = format!("{insert_prefix} {}", tuple_sqls.join(", "));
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

/// Parse incoming `COPY ... FROM STDIN` text/CSV rows and route each row to its owning shard (`S3`).
pub fn split_copy_rows_by_shard(
    data: &[u8],
    target: &CopySplitTarget<'_>,
) -> Result<ShardCopyRows, ShardingSqlError> {
    let text = std::str::from_utf8(data)
        .map_err(|e| ("22021", format!("COPY payload is not valid UTF-8: {e}")))?;
    let mut by_shard: ShardCopyRows = BTreeMap::new();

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
            let clean = if field == "\\N" {
                "NULL"
            } else {
                field.trim_matches('"')
            };
            let d = parse_datum_for_family(kc.family, clean).map_err(|e| {
                (
                    e.sqlstate(),
                    format!("COPY input row {}: {e}", line_idx + 1),
                )
            })?;
            datums.push(d);
            raws.push((clean != "NULL").then(|| clean.to_string()));
        }

        // Reuse the extractor's policy lookup cleanly via a temporary TablePlacement:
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
        for (shard_idx, rows) in by_shard {
            let (sid, cfg) = shard_cfgs.get(&shard_idx).ok_or((
                Some("08006"),
                format!("missing config for shard {shard_idx}"),
            ))?;
            let count = send_single_shard_copy(sid, cfg, &copy_stmt, &rows, None).await?;
            total = total.saturating_add(count);
        }
        return Ok(total);
    }

    let tx_id = coord.next_tx_id();
    let gids: Vec<(String, String)> = by_shard
        .keys()
        .enumerate()
        .map(|(i, &idx)| {
            let sid = shard_cfgs
                .get(&idx)
                .map(|(s, _)| s.clone())
                .unwrap_or_default();
            (sid, format!("{tx_id}_{i}"))
        })
        .collect();
    let mut prepared = Vec::new();
    let mut total = 0u64;

    for (i, (shard_idx, rows)) in by_shard.into_iter().enumerate() {
        let (sid, cfg) = shard_cfgs.get(&shard_idx).ok_or((
            Some("08006"),
            format!("missing config for shard {shard_idx}"),
        ))?;
        let gid = gids[i].1.clone();
        match send_single_shard_copy(sid, cfg, &copy_stmt, &rows, Some(&gid)).await {
            Ok(cnt) => {
                total = total.saturating_add(cnt);
                prepared.push((sid.clone(), cfg.clone(), gid));
            }
            Err(e) => {
                coord.rollback_prepared(&prepared).await;
                return Err(e);
            }
        }
    }

    coord
        .append_fsync(&TwoPhaseJournalRecord {
            tx_id: tx_id.clone(),
            state: TwoPhaseRecordState::Committing,
            participants: gids.clone(),
        })
        .map_err(|e| (Some("58000"), e.to_string()))?;

    for (sid, cfg, gid) in &prepared {
        let mut cli = BackendClient::connect(cfg)
            .await
            .map_err(|e| (Some("08006"), format!("2PC copy commit connect {sid}: {e}")))?;
        cli.simple_query(&format!("COMMIT PREPARED '{}'", gid.replace('\'', "''")))
            .await
            .map_err(|e| (Some("58000"), format!("2PC copy commit {gid}: {e}")))?;
        cli.close().await;
    }

    let _ = coord.append_fsync(&TwoPhaseJournalRecord {
        tx_id,
        state: TwoPhaseRecordState::Completed,
        participants: gids,
    });
    Ok(total)
}

async fn send_single_shard_copy(
    sid: &str,
    cfg: &BackendConfig,
    copy_stmt: &str,
    rows: &[(usize, String)],
    prepare_gid: Option<&str>,
) -> Result<u64, (Option<&'static str>, String)> {
    let mut cli = BackendClient::connect(cfg)
        .await
        .map_err(|e| (Some("08006"), format!("COPY shard {sid} connect: {e}")))?;
    if prepare_gid.is_some() {
        cli.simple_query("BEGIN")
            .await
            .map_err(|e| (Some("08006"), e.to_string()))?;
    }

    let mut q_body = BytesMut::new();
    q_body.extend_from_slice(copy_stmt.as_bytes());
    q_body.put_u8(0);
    let q_frame = Message::new(MessageType::Query, q_body).encode();
    cli.stream_mut()
        .write_all(&q_frame)
        .await
        .map_err(|e| (Some("08006"), e.to_string()))?;

    // Wait for CopyInResponse ('G') or ErrorResponse ('E').
    drain_until_copy_in(cli.stream_mut())
        .await
        .map_err(|msg| (None, format!("COPY shard {sid}: {msg}")))?;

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
        .map_err(|e| (Some("08006"), e.to_string()))?;
    cli.stream_mut()
        .write_all(&ce)
        .await
        .map_err(|e| (Some("08006"), e.to_string()))?;
    cli.stream_mut()
        .flush()
        .await
        .map_err(|e| (Some("08006"), e.to_string()))?;

    let first_row = rows.first().map(|r| r.0).unwrap_or(1);
    let tag = drain_until_rfq(cli.stream_mut()).await.map_err(|e| {
        (
            None,
            format!("COPY shard {sid} near input row {first_row}: {e}"),
        )
    })?;
    let cnt = parse_affected_rows(&tag);

    if let Some(gid) = prepare_gid {
        cli.simple_query(&format!(
            "PREPARE TRANSACTION '{}'",
            gid.replace('\'', "''")
        ))
        .await
        .map_err(|e| (Some("40001"), format!("COPY shard {sid} PREPARE: {e}")))?;
    }
    cli.close().await;
    Ok(cnt)
}

async fn drain_until_copy_in(stream: &mut crate::backend::Stream) -> Result<(), String> {
    use tokio::io::AsyncReadExt;
    loop {
        let mut hdr = [0u8; 5];
        stream
            .read_exact(&mut hdr)
            .await
            .map_err(|e| e.to_string())?;
        let tag = hdr[0];
        let len = i32::from_be_bytes(hdr[1..5].try_into().unwrap()) as usize;
        let mut body = vec![0u8; len.saturating_sub(4)];
        if !body.is_empty() {
            stream
                .read_exact(&mut body)
                .await
                .map_err(|e| e.to_string())?;
        }
        match tag {
            b'G' => return Ok(()),
            b'E' => return Err(extract_error_msg(&body)),
            b'Z' => return Err("unexpected ReadyForQuery before CopyInResponse".into()),
            _ => {}
        }
    }
}

async fn drain_until_rfq(stream: &mut crate::backend::Stream) -> Result<String, String> {
    use tokio::io::AsyncReadExt;
    let mut cmd_tag = String::new();
    let mut err_msg: Option<String> = None;
    loop {
        let mut hdr = [0u8; 5];
        stream
            .read_exact(&mut hdr)
            .await
            .map_err(|e| e.to_string())?;
        let tag = hdr[0];
        let len = i32::from_be_bytes(hdr[1..5].try_into().unwrap()) as usize;
        let mut body = vec![0u8; len.saturating_sub(4)];
        if !body.is_empty() {
            stream
                .read_exact(&mut body)
                .await
                .map_err(|e| e.to_string())?;
        }
        match tag {
            b'C' => {
                cmd_tag = String::from_utf8_lossy(&body)
                    .trim_end_matches('\0')
                    .to_string()
            }
            b'E' => err_msg = Some(extract_error_msg(&body)),
            b'Z' => {
                if let Some(m) = err_msg {
                    return Err(m);
                }
                return Ok(cmd_tag);
            }
            _ => {}
        }
    }
}

fn extract_error_msg(body: &[u8]) -> String {
    let mut pos = 0usize;
    while pos < body.len() && body[pos] != 0 {
        let ftype = body[pos];
        pos += 1;
        let end = body[pos..]
            .iter()
            .position(|&b| b == 0)
            .map(|i| pos + i)
            .unwrap_or(body.len());
        if ftype == b'M' {
            return String::from_utf8_lossy(&body[pos..end]).to_string();
        }
        pos = (end + 1).min(body.len());
    }
    "backend error".to_string()
}

/// S4 Live Range-Move follower: uses `HoldScope::ShardRange` on `SwitchoverGate` so moving a
/// slot range pauses only writes touching those slots while other slots continue unblocked.
pub struct RangeMoveFollower;

impl RangeMoveFollower {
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
        let _ = map.apply_update(Some(snap.version), None, handover, None);
        gate.begin_hold_scoped(
            HoldReason::Manual,
            HoldScope::ShardRange {
                shard_id: shard_id.to_string(),
                start_slot,
                end_slot,
            },
        )
    }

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
}
