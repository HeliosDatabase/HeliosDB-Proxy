//! Integration tests for Track 1 (`PX-W09` Phases `S1`–`S5`: Intelligent Sharding):
//! - `S1`: `hdb_slot_v1` + Extended binary/text `Parse`/`Bind` routing, non-colocated join &
//!   `keyless_write = "refuse"` enforcement, `/*helios:shard=...*/` & `SET helios.shard`,
//!   `EXPLAIN SHARD` & `EXPLAIN (HELIOS)`, `HD001`/`HD002` automatic map update & retry.
//! - `S2`: Parallel scatter-gather merge (`ORDER BY`, `LIMIT+OFFSET`, `DISTINCT`, `GROUP BY`,
//!   `HAVING`, `AVG`->`(SUM,COUNT)`), `53200` memory cap, and `partial_results = "warn"`.
//! - `S3`: Multi-row `INSERT` split, `COPY FROM STDIN` split & malformed row rejection, explicit
//!   multi-shard `BEGIN ... COMMIT` 2PC, `TwoPhaseCoordinator` crash recovery on
//!   `pg_prepared_xacts`, and reference-table broadcast (`SET LOCAL hdb.reference_broadcast`).
//! - `S4`: Slot-scoped `begin_handover` (`HoldScope::ShardRange`) pauses ONLY migrating slots
//!   while disjoint slots complete unblocked; `complete_move` releases onto new owner + flushes caches.
//! - `S5`: `/api/sharding/{status,skew,advisor,what_if}`, `/topology`, `/metrics/prometheus`, and
//!   unchanged `/api/stats` schema compatibility.

use super::common_tmp;
use bytes::{BufMut, BytesMut};
use heliosdb_proxy::backend::{BackendConfig, TlsMode};
use heliosdb_proxy::config::{
    KeyFamily, KeylessWritePolicy, NodeConfig, NodeRole, PartialResultPolicy, ProxyConfig,
    ShardFunction, ShardGroupConfig, ShardKeyColumn, ShardedTableConfig, ShardingConfig,
    TableShardClass,
};
use heliosdb_proxy::server::ProxyServer;
use heliosdb_proxy::sharding::hash::{hdb_slot_v1, KeyDatum};
use heliosdb_proxy::sharding::write_coord::{TwoPhaseCoordinator, TwoPhaseFaultPoint};
use parking_lot::Mutex;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::AbortHandle;

fn free_port() -> u16 {
    super::unique_free_port()
}

fn encode_msg(tag: u8, body: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(5 + body.len());
    out.push(tag);
    out.extend_from_slice(&((body.len() + 4) as i32).to_be_bytes());
    out.extend_from_slice(body);
    out
}

fn encode_param_status(k: &str, v: &str) -> Vec<u8> {
    let mut b = Vec::with_capacity(k.len() + v.len() + 2);
    b.extend_from_slice(k.as_bytes());
    b.push(0);
    b.extend_from_slice(v.as_bytes());
    b.push(0);
    encode_msg(b'S', &b)
}

fn encode_typed_rows(cols: &[(&str, u32)], rows: &[&[&str]], tag: &str) -> Vec<u8> {
    let mut out = Vec::new();
    let mut rd = BytesMut::new();
    rd.put_u16(cols.len() as u16);
    for (name, oid) in cols {
        rd.extend_from_slice(name.as_bytes());
        rd.put_u8(0);
        rd.put_i32(0);
        rd.put_i16(0);
        rd.put_u32(*oid);
        rd.put_i16(-1);
        rd.put_i32(-1);
        rd.put_i16(0);
    }
    out.extend_from_slice(&encode_msg(b'T', &rd));

    for row in rows {
        let mut dr = BytesMut::new();
        dr.put_u16(row.len() as u16);
        for v in *row {
            dr.put_i32(v.len() as i32);
            dr.extend_from_slice(v.as_bytes());
        }
        out.extend_from_slice(&encode_msg(b'D', &dr));
    }

    let mut cc = Vec::with_capacity(tag.len() + 1);
    cc.extend_from_slice(tag.as_bytes());
    cc.push(0);
    out.extend_from_slice(&encode_msg(b'C', &cc));
    out.extend_from_slice(&encode_msg(b'Z', b"I"));
    out
}

fn encode_tag(tag: &str, rfq: u8) -> Vec<u8> {
    let mut out = Vec::new();
    let mut cc = Vec::with_capacity(tag.len() + 1);
    cc.extend_from_slice(tag.as_bytes());
    cc.push(0);
    out.extend_from_slice(&encode_msg(b'C', &cc));
    out.extend_from_slice(&encode_msg(b'Z', &[rfq]));
    out
}

fn encode_pg_error(code: &str, message: &str, detail: Option<&str>, rfq: u8) -> Vec<u8> {
    let mut p = Vec::new();
    for (k, v) in [('S', "ERROR"), ('V', "ERROR"), ('C', code), ('M', message)] {
        p.push(k as u8);
        p.extend_from_slice(v.as_bytes());
        p.push(0);
    }
    if let Some(d) = detail {
        p.push(b'D');
        p.extend_from_slice(d.as_bytes());
        p.push(0);
    }
    p.push(0);
    let mut out = encode_msg(b'E', &p);
    out.extend_from_slice(&encode_msg(b'Z', &[rfq]));
    out
}

async fn read_startup(stream: &mut TcpStream) -> std::io::Result<bool> {
    loop {
        let mut len_buf = [0u8; 4];
        if stream.read_exact(&mut len_buf).await.is_err() {
            return Ok(false);
        }
        let len = i32::from_be_bytes(len_buf) as usize;
        if !(8..=16384).contains(&len) {
            return Ok(false);
        }
        let mut rest = vec![0u8; len - 4];
        stream.read_exact(&mut rest).await?;
        let code = i32::from_be_bytes(rest[0..4].try_into().unwrap());
        if code == 80_877_103 {
            stream.write_all(b"N").await?;
            stream.flush().await?;
            continue;
        }
        return Ok(true);
    }
}

#[derive(Default)]
struct ShardMockState {
    queries: Vec<String>,
    copy_lines: Vec<String>,
    prepared_xids: HashSet<String>,
    committed_xids: Vec<String>,
    rolled_back_xids: Vec<String>,
    hd001_once: Option<(u16, String)>, // (slot, new_shard)
    hd002_once: bool,
    drop_next_query: bool,
    scatter_rows: Vec<(String, String, String, String)>, // (tenant_id, sum_amt, cnt, amt)
    table_schemas: HashMap<String, Vec<(&'static str, u32)>>,
    schema_probes: Vec<String>,
}

struct MockShard {
    addr: SocketAddr,
    state: Arc<Mutex<ShardMockState>>,
    abort: AbortHandle,
    conn_aborts: Arc<Mutex<Vec<AbortHandle>>>,
}

impl Drop for MockShard {
    fn drop(&mut self) {
        self.abort.abort();
        for h in self.conn_aborts.lock().drain(..) {
            h.abort();
        }
    }
}

async fn spawn_mock_shard(
    shard_label: &'static str,
    rows: Vec<(&str, &str, &str, &str)>,
) -> MockShard {
    spawn_mock_shard_with_version(shard_label, "18.4", rows).await
}

async fn spawn_mock_shard_with_version(
    shard_label: &'static str,
    server_version: &'static str,
    rows: Vec<(&str, &str, &str, &str)>,
) -> MockShard {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let st = Arc::new(Mutex::new(ShardMockState {
        scatter_rows: rows
            .into_iter()
            .map(|(t, s, c, a)| (t.to_string(), s.to_string(), c.to_string(), a.to_string()))
            .collect(),
        ..Default::default()
    }));
    let st_bg = st.clone();
    let conn_aborts: Arc<Mutex<Vec<AbortHandle>>> = Arc::new(Mutex::new(Vec::new()));
    let conn_aborts_bg = conn_aborts.clone();

    let handle = tokio::spawn(async move {
        let mut pid = 2000i32;
        loop {
            let Ok((mut sock, _)) = listener.accept().await else {
                break;
            };
            pid += 1;
            let my_pid = pid;
            let st_conn = st_bg.clone();
            let conn_handle = tokio::spawn(async move {
                if !matches!(read_startup(&mut sock).await, Ok(true)) {
                    return;
                }
                let mut g = Vec::new();
                g.extend_from_slice(&encode_msg(b'R', &0i32.to_be_bytes()));
                g.extend_from_slice(&encode_param_status("server_version", server_version));
                g.extend_from_slice(&encode_param_status("server_encoding", "UTF8"));
                g.extend_from_slice(&encode_param_status("client_encoding", "UTF8"));
                g.extend_from_slice(&encode_param_status("DateStyle", "ISO, MDY"));
                g.extend_from_slice(&encode_param_status("row_security", "on"));
                g.extend_from_slice(&encode_param_status("search_path", "public"));
                g.extend_from_slice(&encode_param_status("TimeZone", "UTC"));
                g.extend_from_slice(&encode_param_status("standard_conforming_strings", "on"));
                g.extend_from_slice(&encode_param_status("hdb_shard_id", shard_label));
                let mut bk = [0u8; 8];
                bk[..4].copy_from_slice(&my_pid.to_be_bytes());
                bk[4..].copy_from_slice(&99i32.to_be_bytes());
                g.extend_from_slice(&encode_msg(b'K', &bk));
                g.extend_from_slice(&encode_msg(b'Z', b"I"));
                if sock.write_all(&g).await.is_err() {
                    return;
                }
                let _ = sock.flush().await;

                let mut in_tx = false;
                let mut ref_guc = false;
                let mut copy_active = false;
                let mut prepared_stmts: std::collections::HashMap<String, String> =
                    std::collections::HashMap::new();
                let mut bound_sql = String::new();

                loop {
                    let mut hdr = [0u8; 5];
                    if sock.read_exact(&mut hdr).await.is_err() {
                        break;
                    }
                    let tag = hdr[0];
                    let len = i32::from_be_bytes(hdr[1..5].try_into().unwrap()) as usize;
                    if len < 4 {
                        break;
                    }
                    let mut body = vec![0u8; len - 4];
                    if !body.is_empty() && sock.read_exact(&mut body).await.is_err() {
                        break;
                    }

                    match tag {
                        b'X' => break,
                        b'P' => {
                            if let Some((name, sql, _)) =
                                heliosdb_proxy::sharding::extractor::parse_pg_parse_payload(&body)
                            {
                                prepared_stmts.insert(name.to_string(), sql.to_string());
                                bound_sql = sql.to_string();
                            }
                            let _ = sock.write_all(&encode_msg(b'1', &[])).await;
                        }
                        b'B' => {
                            if let Some((_, stmt_name, _)) =
                                heliosdb_proxy::sharding::extractor::parse_pg_bind_payload(
                                    &body,
                                    &[],
                                )
                            {
                                if let Some(s) = prepared_stmts.get(&stmt_name) {
                                    bound_sql = s.clone();
                                }
                            }
                            let _ = sock.write_all(&encode_msg(b'2', &[])).await;
                        }
                        b'D' => {
                            let kind = body.first().copied().unwrap_or(b'P');
                            if kind == b'S' {
                                let _ =
                                    sock.write_all(&encode_msg(b't', &0u16.to_be_bytes())).await;
                            }
                            let upper = bound_sql.trim().to_ascii_uppercase();
                            if upper.starts_with("SELECT") {
                                let reply = encode_typed_rows(&[("shard", 25)], &[], "SELECT 0");
                                let rd_len = 1
                                    + 4
                                    + i32::from_be_bytes(reply[1..5].try_into().unwrap()) as usize;
                                let _ = sock.write_all(&reply[..rd_len]).await;
                            } else {
                                let _ = sock.write_all(&encode_msg(b'n', &[])).await;
                            }
                        }
                        b'E' => {
                            st_conn.lock().queries.push(bound_sql.clone());
                            let trim = bound_sql
                                .trim()
                                .trim_end_matches(';')
                                .trim()
                                .to_ascii_lowercase();
                            if trim == "begin" {
                                in_tx = true;
                                let mut out = Vec::new();
                                let mut cc = Vec::from(b"BEGIN\0".as_slice());
                                out.extend_from_slice(&encode_msg(b'C', &cc));
                                cc.clear();
                                let _ = sock.write_all(&out).await;
                            } else if trim == "commit" || trim == "end" || trim == "rollback" {
                                in_tx = false;
                                ref_guc = false;
                                let tag = if trim == "rollback" {
                                    b"ROLLBACK\0".as_slice()
                                } else {
                                    b"COMMIT\0".as_slice()
                                };
                                let _ = sock.write_all(&encode_msg(b'C', tag)).await;
                            } else if trim.contains("currencies") && !ref_guc {
                                let mut p = Vec::new();
                                for (k, v) in [
                                    ('S', "ERROR"),
                                    ('V', "ERROR"),
                                    ('C', "HD003"),
                                    ('M', "reference broadcast GUC required"),
                                ] {
                                    p.push(k as u8);
                                    p.extend_from_slice(v.as_bytes());
                                    p.push(0);
                                }
                                p.push(0);
                                let _ = sock.write_all(&encode_msg(b'E', &p)).await;
                            } else if trim.starts_with("update") || trim.starts_with("insert") {
                                let tag = if trim.starts_with("insert") {
                                    b"INSERT 0 1\0".as_slice()
                                } else {
                                    b"UPDATE 1\0".as_slice()
                                };
                                let _ = sock.write_all(&encode_msg(b'C', tag)).await;
                            } else {
                                let mut dr = BytesMut::new();
                                dr.put_u16(1);
                                dr.put_i32(shard_label.len() as i32);
                                dr.extend_from_slice(shard_label.as_bytes());
                                let mut out = encode_msg(b'D', &dr);
                                let mut cc = Vec::from(b"SELECT 1\0".as_slice());
                                out.extend_from_slice(&encode_msg(b'C', &cc));
                                cc.clear();
                                let _ = sock.write_all(&out).await;
                            }
                        }
                        b'C' => {
                            let _ = sock.write_all(&encode_msg(b'3', &[])).await;
                        }
                        b'S' => {
                            let rfq = if in_tx { b'T' } else { b'I' };
                            let _ = sock.write_all(&encode_msg(b'Z', &[rfq])).await;
                        }
                        b'd' if copy_active => {
                            let text = String::from_utf8_lossy(&body).to_string();
                            let mut g = st_conn.lock();
                            for l in text.lines() {
                                if !l.trim().is_empty() {
                                    g.copy_lines.push(l.to_string());
                                }
                            }
                        }
                        b'c' if copy_active => {
                            copy_active = false;
                            let count = st_conn.lock().copy_lines.len();
                            let _ = sock
                                .write_all(&encode_tag(
                                    &format!("COPY {count}"),
                                    if in_tx { b'T' } else { b'I' },
                                ))
                                .await;
                        }
                        b'Q' => {
                            let sql = String::from_utf8_lossy(
                                body.split(|&b| b == 0).next().unwrap_or(&body),
                            )
                            .to_string();
                            let lower = sql.to_ascii_lowercase();
                            let trim = lower.trim();

                            if let Some(tbl) = trim
                                .strip_prefix("select * from ")
                                .and_then(|rest| rest.strip_suffix(" limit 0"))
                            {
                                let key = tbl.trim().trim_matches('"').to_ascii_lowercase();
                                let cols = st_conn.lock().table_schemas.get(&key).cloned();
                                if let Some(cols) = cols {
                                    st_conn.lock().schema_probes.push(sql.clone());
                                    let _ = sock
                                        .write_all(&encode_typed_rows(&cols, &[], "SELECT 0"))
                                        .await;
                                    let _ = sock.flush().await;
                                    continue;
                                }
                            }

                            let is_internal = trim == "select 1"
                                || trim.starts_with("select heliosdb_require_ready()")
                                || trim.starts_with("show ")
                                || trim.starts_with("set local ")
                                || trim.contains("pg_is_in_recovery")
                                || trim.contains("pg_control_checkpoint")
                                || trim.contains("pg_current_wal_lsn")
                                || trim.contains("pg_last_wal_replay_lsn")
                                || trim.contains("pg_last_xact_replay_timestamp");

                            if !is_internal {
                                let drop_it = {
                                    let mut g = st_conn.lock();
                                    let d = g.drop_next_query;
                                    g.drop_next_query = false;
                                    d
                                };
                                if drop_it {
                                    break;
                                }
                            }

                            if trim.contains("pg_is_in_recovery") {
                                let in_rec = if shard_label.ends_with("-ro") {
                                    "t"
                                } else {
                                    "f"
                                };
                                let _ = sock
                                    .write_all(&encode_typed_rows(
                                        &[("pg_is_in_recovery", 16)],
                                        &[&[in_rec]],
                                        "SELECT 1",
                                    ))
                                    .await;
                                continue;
                            }

                            if trim.contains("pg_control_checkpoint") {
                                let _ = sock
                                    .write_all(&encode_typed_rows(
                                        &[("timeline_id", 20)],
                                        &[&["1"]],
                                        "SELECT 1",
                                    ))
                                    .await;
                                continue;
                            }

                            if trim.contains("pg_current_wal_lsn") {
                                let _ = sock
                                    .write_all(&encode_typed_rows(
                                        &[("pg_current_wal_lsn", 25)],
                                        &[&["0/1000000"]],
                                        "SELECT 1",
                                    ))
                                    .await;
                                continue;
                            }

                            if trim.contains("pg_last_wal_replay_lsn") {
                                if trim.contains("replay_timestamp") {
                                    let _ = sock
                                        .write_all(&encode_typed_rows(
                                            &[
                                                ("pg_last_wal_replay_lsn", 25),
                                                ("replay_lag_ms", 20),
                                            ],
                                            &[&["0/1000000", "0"]],
                                            "SELECT 1",
                                        ))
                                        .await;
                                } else {
                                    let _ = sock
                                        .write_all(&encode_typed_rows(
                                            &[("pg_last_wal_replay_lsn", 25)],
                                            &[&["0/1000000"]],
                                            "SELECT 1",
                                        ))
                                        .await;
                                }
                                continue;
                            }

                            if trim.contains("pg_last_xact_replay_timestamp") {
                                let _ = sock
                                    .write_all(&encode_typed_rows(
                                        &[("replay_lag_ms", 20)],
                                        &[&["0"]],
                                        "SELECT 1",
                                    ))
                                    .await;
                                continue;
                            }

                            if trim == "select 1"
                                || trim.starts_with("select heliosdb_require_ready()")
                            {
                                let _ = sock
                                    .write_all(&encode_typed_rows(
                                        &[("?column?", 16)],
                                        &[&["t"]],
                                        "SELECT 1",
                                    ))
                                    .await;
                                continue;
                            }

                            if trim == "begin" {
                                in_tx = true;
                                st_conn.lock().queries.push(sql);
                                let _ = sock.write_all(&encode_tag("BEGIN", b'T')).await;
                                continue;
                            }
                            if trim.starts_with("begin; set local") {
                                in_tx = true;
                                ref_guc = true;
                                st_conn.lock().queries.push(sql);
                                let _ = sock.write_all(&encode_tag("SET", b'T')).await;
                                continue;
                            }
                            if trim == "commit" || trim == "rollback" {
                                in_tx = false;
                                ref_guc = false;
                                st_conn.lock().queries.push(sql.clone());
                                let tag = if trim == "commit" {
                                    "COMMIT"
                                } else {
                                    "ROLLBACK"
                                };
                                let _ = sock.write_all(&encode_tag(tag, b'I')).await;
                                continue;
                            }
                            if trim.starts_with("set local hdb.reference_broadcast") {
                                ref_guc = true;
                                st_conn.lock().queries.push(sql);
                                let _ = sock
                                    .write_all(&encode_tag("SET", if in_tx { b'T' } else { b'I' }))
                                    .await;
                                continue;
                            }
                            if let Some(rest) = trim.strip_prefix("prepare transaction ") {
                                let gid = rest.trim().trim_matches('\'').to_string();
                                in_tx = false;
                                {
                                    let mut g = st_conn.lock();
                                    g.queries.push(sql.clone());
                                    g.prepared_xids.insert(gid);
                                }
                                let _ = sock
                                    .write_all(&encode_tag("PREPARE TRANSACTION", b'I'))
                                    .await;
                                continue;
                            }
                            if let Some(rest) = trim.strip_prefix("commit prepared ") {
                                let gid = rest.trim().trim_matches('\'').to_string();
                                {
                                    let mut g = st_conn.lock();
                                    g.queries.push(sql.clone());
                                    g.prepared_xids.remove(&gid);
                                    g.committed_xids.push(gid);
                                }
                                let _ = sock.write_all(&encode_tag("COMMIT PREPARED", b'I')).await;
                                continue;
                            }
                            if let Some(rest) = trim.strip_prefix("rollback prepared ") {
                                let gid = rest.trim().trim_matches('\'').to_string();
                                {
                                    let mut g = st_conn.lock();
                                    g.queries.push(sql.clone());
                                    g.prepared_xids.remove(&gid);
                                    g.rolled_back_xids.push(gid);
                                }
                                let _ =
                                    sock.write_all(&encode_tag("ROLLBACK PREPARED", b'I')).await;
                                continue;
                            }
                            if trim.contains("from pg_prepared_xacts") {
                                let xids: Vec<String> = {
                                    let g = st_conn.lock();
                                    g.prepared_xids.iter().cloned().collect()
                                };
                                let rows_str: Vec<[&str; 1]> =
                                    xids.iter().map(|s| [s.as_str()]).collect();
                                let refs: Vec<&[&str]> =
                                    rows_str.iter().map(|r| r.as_slice()).collect();
                                let _ = sock
                                    .write_all(&encode_typed_rows(
                                        &[("gid", 25)],
                                        &refs,
                                        &format!("SELECT {}", refs.len()),
                                    ))
                                    .await;
                                continue;
                            }
                            if trim.starts_with("copy ") && trim.contains(" from stdin") {
                                copy_active = true;
                                st_conn.lock().queries.push(sql);
                                // CopyInResponse ('G'): format=0, ncols=2, fmts=[0, 0]
                                let _ = sock
                                    .write_all(&encode_msg(b'G', &[0, 0, 2, 0, 0, 0, 0]))
                                    .await;
                                continue;
                            }

                            // Check simulated HD001 / HD002 once:
                            if !is_internal {
                                let err_opt = {
                                    let mut g = st_conn.lock();
                                    if let Some((slot, new_sh)) = g.hd001_once.take() {
                                        Some((
                                            "HD001",
                                            "slot moved during handover",
                                            format!(
                                                "slot={slot} shard_map_version=9 reason=handover new_shard={new_sh}"
                                            ),
                                        ))
                                    } else if g.hd002_once {
                                        g.hd002_once = false;
                                        Some((
                                            "HD002",
                                            "stale shard epoch pin",
                                            "shard_map_version=10 authority_epoch=5".to_string(),
                                        ))
                                    } else {
                                        None
                                    }
                                };
                                if let Some((code, msg, det)) = err_opt {
                                    let _ = sock
                                        .write_all(&encode_pg_error(
                                            code,
                                            msg,
                                            Some(&det),
                                            if in_tx { b'T' } else { b'I' },
                                        ))
                                        .await;
                                    continue;
                                }
                                st_conn.lock().queries.push(sql.clone());
                            }

                            if trim.starts_with("insert into") {
                                let row_cnt = sql.matches("),").count() + 1;
                                let rfq = if in_tx { b'T' } else { b'I' };
                                let _ = sock
                                    .write_all(&encode_tag(&format!("INSERT 0 {row_cnt}"), rfq))
                                    .await;
                                continue;
                            }

                            // Scatter-gather SELECT shape vs point SELECT:
                            if trim.contains("avg(") || trim.contains("group by") {
                                let rows = st_conn.lock().scatter_rows.clone();
                                if trim.contains("sum(amount)") && trim.contains("count(amount)") {
                                    let mut wire_rows: Vec<Vec<String>> = Vec::new();
                                    let mut by_t: BTreeMap<String, (i64, i64)> = BTreeMap::new();
                                    for (t, _, _, a) in &rows {
                                        let v = a.parse::<i64>().unwrap_or(0);
                                        let entry = by_t.entry(t.clone()).or_insert((0, 0));
                                        entry.0 += v;
                                        entry.1 += 1;
                                    }
                                    for (t, (s, c)) in &by_t {
                                        wire_rows.push(vec![
                                            t.clone(),
                                            c.to_string(),
                                            s.to_string(),
                                            c.to_string(),
                                            s.to_string(),
                                        ]);
                                    }
                                    let ref_rows: Vec<Vec<&str>> = wire_rows
                                        .iter()
                                        .map(|r| r.iter().map(String::as_str).collect())
                                        .collect();
                                    let slice_rows: Vec<&[&str]> =
                                        ref_rows.iter().map(Vec::as_slice).collect();
                                    let _ = sock
                                        .write_all(&encode_typed_rows(
                                            &[
                                                ("tenant_id", 25),
                                                ("count", 20),
                                                ("__helios_avg_sum_2", 1700),
                                                ("__helios_avg_cnt_2", 20),
                                                ("sum", 20),
                                            ],
                                            &slice_rows,
                                            &format!("SELECT {}", slice_rows.len()),
                                        ))
                                        .await;
                                } else {
                                    let mut wire_rows = Vec::new();
                                    for (t, s, c, _) in &rows {
                                        wire_rows.push(vec![t.clone(), s.clone(), c.clone()]);
                                    }
                                    let ref_rows: Vec<Vec<&str>> = wire_rows
                                        .iter()
                                        .map(|r| r.iter().map(String::as_str).collect())
                                        .collect();
                                    let slice_rows: Vec<&[&str]> =
                                        ref_rows.iter().map(Vec::as_slice).collect();
                                    let _ = sock
                                        .write_all(&encode_typed_rows(
                                            &[("tenant_id", 25), ("total", 20), ("cnt", 20)],
                                            &slice_rows,
                                            &format!("SELECT {}", slice_rows.len()),
                                        ))
                                        .await;
                                }
                                continue;
                            }

                            if trim.starts_with("select distinct ") {
                                let rows = st_conn.lock().scatter_rows.clone();
                                let mut vals: Vec<Vec<String>> =
                                    rows.iter().map(|(t, _, _, _)| vec![t.clone()]).collect();
                                vals.dedup();
                                let ref_rows: Vec<Vec<&str>> = vals
                                    .iter()
                                    .map(|r| r.iter().map(String::as_str).collect())
                                    .collect();
                                let slice_rows: Vec<&[&str]> =
                                    ref_rows.iter().map(Vec::as_slice).collect();
                                let _ = sock
                                    .write_all(&encode_typed_rows(
                                        &[("tenant_id", 25)],
                                        &slice_rows,
                                        &format!("SELECT {}", slice_rows.len()),
                                    ))
                                    .await;
                                continue;
                            }

                            let _ = sock
                                .write_all(&encode_typed_rows(
                                    &[("shard", 25)],
                                    &[&[shard_label]],
                                    "SELECT 1",
                                ))
                                .await;
                        }
                        _ => {}
                    }
                    let _ = sock.flush().await;
                }
            });
            conn_aborts_bg.lock().push(conn_handle.abort_handle());
        }
    });

    MockShard {
        addr,
        state: st,
        abort: handle.abort_handle(),
        conn_aborts,
    }
}

async fn connect_pg(port: u16) -> TcpStream {
    let mut s = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
    let mut startup = BytesMut::new();
    startup.put_i32(0);
    startup.put_i32(196_608);
    startup.extend_from_slice(b"user\0postgres\0database\0postgres\0\0");
    let total = startup.len() as i32;
    startup[0..4].copy_from_slice(&total.to_be_bytes());
    s.write_all(&startup).await.unwrap();

    let mut buf = BytesMut::new();
    loop {
        let mut tmp = [0u8; 1024];
        let n = s.read(&mut tmp).await.unwrap();
        assert!(n > 0, "unexpected EOF during startup");
        buf.extend_from_slice(&tmp[..n]);
        if buf
            .windows(6)
            .any(|w| w[0] == b'Z' && w[1..5] == [0, 0, 0, 5])
        {
            break;
        }
    }
    s
}

#[derive(Default)]
struct PgResp {
    rows: Vec<Vec<String>>,
    notices: Vec<String>,
    error_code: Option<String>,
    error_msg: Option<String>,
    tag: Option<String>,
}

async fn read_until_rfq(stream: &mut TcpStream) -> PgResp {
    let mut out = PgResp::default();
    let mut buf = BytesMut::new();
    loop {
        while buf.len() >= 5 {
            let tag = buf[0];
            let len = i32::from_be_bytes([buf[1], buf[2], buf[3], buf[4]]) as usize;
            if buf.len() < 1 + len {
                break;
            }
            let frame = buf.split_to(1 + len);
            let body = &frame[5..];
            match tag {
                b'D' => {
                    let ncols = i16::from_be_bytes([body[0], body[1]]) as usize;
                    let mut p = 2usize;
                    let mut row = Vec::with_capacity(ncols);
                    for _ in 0..ncols {
                        let fl =
                            i32::from_be_bytes([body[p], body[p + 1], body[p + 2], body[p + 3]]);
                        p += 4;
                        if fl < 0 {
                            row.push("NULL".to_string());
                        } else {
                            let u = fl as usize;
                            row.push(String::from_utf8_lossy(&body[p..p + u]).to_string());
                            p += u;
                        }
                    }
                    out.rows.push(row);
                }
                b'C' => {
                    let t = std::str::from_utf8(body)
                        .unwrap_or("")
                        .trim_end_matches('\0');
                    out.tag = Some(t.to_string());
                }
                b'E' => {
                    let mut p = 0usize;
                    while p < body.len() && body[p] != 0 {
                        let k = body[p];
                        p += 1;
                        let end = body[p..].iter().position(|&b| b == 0).unwrap_or(0) + p;
                        let val = String::from_utf8_lossy(&body[p..end]).to_string();
                        p = (end + 1).min(body.len());
                        if k == b'C' {
                            out.error_code = Some(val);
                        } else if k == b'M' {
                            out.error_msg = Some(val);
                        }
                    }
                }
                b'N' => {
                    let mut p = 0usize;
                    while p < body.len() && body[p] != 0 {
                        let k = body[p];
                        p += 1;
                        let end = body[p..].iter().position(|&b| b == 0).unwrap_or(0) + p;
                        let val = String::from_utf8_lossy(&body[p..end]).to_string();
                        p = (end + 1).min(body.len());
                        if k == b'M' {
                            out.notices.push(val);
                        }
                    }
                }
                b'Z' => return out,
                _ => {}
            }
        }
        let mut tmp = [0u8; 4096];
        let n = stream.read(&mut tmp).await.unwrap();
        assert!(n > 0, "EOF before ReadyForQuery");
        buf.extend_from_slice(&tmp[..n]);
    }
}

async fn query_simple(stream: &mut TcpStream, sql: &str) -> PgResp {
    let mut b = Vec::with_capacity(sql.len() + 1);
    b.extend_from_slice(sql.as_bytes());
    b.push(0);
    stream.write_all(&encode_msg(b'Q', &b)).await.unwrap();
    stream.flush().await.unwrap();
    read_until_rfq(stream).await
}

fn find_key_for_shard(want_idx: usize) -> (String, u16) {
    for i in 0..10000 {
        let cand = format!("tenant-{i}");
        let (_h, slot) = hdb_slot_v1(&[KeyDatum::Text {
            value: cand.clone(),
            char_trimmed: false,
        }])
        .unwrap();
        let shard_idx = if slot < 8192 { 0 } else { 1 };
        if shard_idx == want_idx {
            return (cand, slot);
        }
    }
    unreachable!()
}

fn build_sharding_cfg(
    s0_addr: String,
    s1_addr: String,
    proxy_port: u16,
    admin_port: u16,
    journal_dir: &std::path::Path,
    partial_results: PartialResultPolicy,
    max_merge_memory_bytes: usize,
) -> ProxyConfig {
    let mut n0 = NodeConfig::new(
        "127.0.0.1",
        s0_addr.rsplit_once(':').unwrap().1.parse().unwrap(),
    );
    n0.name = Some("s0".into());
    n0.role = NodeRole::Primary;
    n0.enabled = true;
    let mut n1 = NodeConfig::new(
        "127.0.0.1",
        s1_addr.rsplit_once(':').unwrap().1.parse().unwrap(),
    );
    n1.name = Some("s1".into());
    n1.role = NodeRole::Primary;
    n1.enabled = true;
    let mut cfg = ProxyConfig {
        listen_address: format!("127.0.0.1:{proxy_port}"),
        admin_address: format!("127.0.0.1:{admin_port}"),
        admin_allow_insecure: true,
        nodes: vec![n0, n1],
        sharding: ShardingConfig {
            enabled: true,
            default_function: ShardFunction::HdbSlotV1,
            hash_mode: Default::default(),
            keyless_write: KeylessWritePolicy::Refuse,
            two_phase_commit: true,
            two_phase_commit_mode: None,
            two_phase_journal_dir: Some(journal_dir.to_path_buf()),
            max_scatter_wait_ms: 800,
            max_merge_memory_bytes,
            partial_results,
            epoch_pinning: false,
            reference_broadcast_guc: true,
            shards: vec![
                ShardGroupConfig {
                    id: "s0".into(),
                    primary: s0_addr,
                    replicas: Vec::new(),
                    slot_ranges: vec![(0, 8191)],
                    list_values: Vec::new(),
                    range_bounds: None,
                    region: Some("us-east".into()),
                    tenants: Vec::new(),
                    schemas: Vec::new(),
                    authority_epoch: 1,
                },
                ShardGroupConfig {
                    id: "s1".into(),
                    primary: s1_addr,
                    replicas: Vec::new(),
                    slot_ranges: vec![(8192, 16383)],
                    list_values: Vec::new(),
                    range_bounds: None,
                    region: Some("eu-west".into()),
                    tenants: Vec::new(),
                    schemas: Vec::new(),
                    authority_epoch: 1,
                },
            ],
            tables: vec![
                ShardedTableConfig {
                    name: "orders".into(),
                    class: TableShardClass::Sharded,
                    key_columns: vec![ShardKeyColumn {
                        name: "tenant_id".into(),
                        family: heliosdb_proxy::config::KeyFamily::Text,
                    }],
                    columns: Vec::new(),
                    function: Some(ShardFunction::HdbSlotV1),
                    keyless_write: None,
                    colocation_group: Some("orders_g".into()),
                    residency_column: None,
                },
                ShardedTableConfig {
                    name: "users".into(),
                    class: TableShardClass::Sharded,
                    key_columns: vec![ShardKeyColumn {
                        name: "user_id".into(),
                        family: heliosdb_proxy::config::KeyFamily::Integer,
                    }],
                    columns: Vec::new(),
                    function: Some(ShardFunction::HdbSlotV1),
                    keyless_write: None,
                    colocation_group: Some("users_g".into()),
                    residency_column: None,
                },
                ShardedTableConfig {
                    name: "currencies".into(),
                    class: TableShardClass::Reference,
                    key_columns: Vec::new(),
                    columns: Vec::new(),
                    function: None,
                    keyless_write: None,
                    colocation_group: None,
                    residency_column: None,
                },
            ],
            ..Default::default()
        },
        ..Default::default()
    };
    cfg.auth.mode = heliosdb_proxy::config::AuthMode::Passthrough;
    cfg
}

async fn start_sharded_proxy(cfg: ProxyConfig) -> (u16, u16, AbortHandle) {
    let proxy_port: u16 = cfg
        .listen_address
        .rsplit_once(':')
        .unwrap()
        .1
        .parse()
        .unwrap();
    let admin_port: u16 = cfg
        .admin_address
        .rsplit_once(':')
        .unwrap()
        .1
        .parse()
        .unwrap();
    let server = ProxyServer::new(cfg).expect("ProxyServer::new");
    let handle = tokio::spawn(async move {
        let _ = server.run().await;
    });
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(2))
        .build()
        .unwrap();
    let status_url = format!("http://127.0.0.1:{admin_port}/api/sharding/status");
    let mut ready = false;
    for _ in 0..250 {
        let admin_ok =
            matches!(client.get(&status_url).send().await, Ok(r) if r.status().is_success());
        if admin_ok && TcpStream::connect(("127.0.0.1", proxy_port)).await.is_ok() {
            ready = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(
        ready,
        "sharded proxy did not become ready on proxy={proxy_port} admin={admin_port}"
    );
    (proxy_port, admin_port, handle.abort_handle())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sharding_s1_to_s5_full_lifecycle_e2e() {
    let dir = common_tmp::tempdir();
    let s0 = spawn_mock_shard(
        "s0",
        vec![("alpha", "110", "2", "10"), ("alpha", "110", "2", "100")],
    )
    .await;
    let s1 = spawn_mock_shard(
        "s1",
        vec![
            ("alpha", "120", "4", "30"),
            ("alpha", "120", "4", "30"),
            ("alpha", "120", "4", "30"),
            ("alpha", "120", "4", "30"),
            ("beta", "50", "1", "50"),
        ],
    )
    .await;

    let proxy_port = free_port();
    let admin_port = free_port();
    let cfg = build_sharding_cfg(
        s0.addr.to_string(),
        s1.addr.to_string(),
        proxy_port,
        admin_port,
        dir.path(),
        PartialResultPolicy::Warn,
        64 * 1024 * 1024,
    );
    let (_pp, _ap, abort_proxy) = start_sharded_proxy(cfg).await;

    let (key_s0, slot_s0) = find_key_for_shard(0);
    let (key_s1, _slot_s1) = find_key_for_shard(1);
    let mut cli = connect_pg(proxy_port).await;

    // ── S1: Simple SQL point read -> lands ONLY on owning shard ───────────────
    let r0 = query_simple(
        &mut cli,
        &format!("SELECT * FROM orders WHERE tenant_id = '{key_s0}'"),
    )
    .await;
    assert_eq!(r0.rows, vec![vec!["s0".to_string()]]);
    let r1 = query_simple(
        &mut cli,
        &format!("SELECT * FROM orders WHERE tenant_id = '{key_s1}'"),
    )
    .await;
    assert_eq!(r1.rows, vec![vec!["s1".to_string()]]);

    // ── S1: Extended Parse/Bind/Describe/Execute routing ──────────────────────
    let sql = "SELECT * FROM orders WHERE tenant_id = $1";
    let mut parse_b = Vec::new();
    parse_b.push(0); // unnamed stmt
    parse_b.extend_from_slice(sql.as_bytes());
    parse_b.push(0);
    parse_b.extend_from_slice(&0i16.to_be_bytes());
    let mut bind_b = Vec::new();
    bind_b.push(0); // portal
    bind_b.push(0); // stmt
    bind_b.extend_from_slice(&0i16.to_be_bytes()); // text param fmts
    bind_b.extend_from_slice(&1i16.to_be_bytes()); // 1 param
    bind_b.extend_from_slice(&(key_s1.len() as i32).to_be_bytes());
    bind_b.extend_from_slice(key_s1.as_bytes());
    bind_b.extend_from_slice(&0i16.to_be_bytes()); // text result
    let mut exec_b = Vec::new();
    exec_b.push(0);
    exec_b.extend_from_slice(&0i32.to_be_bytes());
    let mut batch = Vec::new();
    batch.extend_from_slice(&encode_msg(b'P', &parse_b));
    batch.extend_from_slice(&encode_msg(b'B', &bind_b));
    batch.extend_from_slice(&encode_msg(b'E', &exec_b));
    batch.extend_from_slice(&encode_msg(b'S', &[]));
    cli.write_all(&batch).await.unwrap();
    let ext_r = read_until_rfq(&mut cli).await;
    assert_eq!(ext_r.rows, vec![vec!["s1".to_string()]]);

    // ── S1: Non-colocated join & keyless write refusals (0A000) ───────────────
    let j_ref = query_simple(
        &mut cli,
        "SELECT * FROM orders o JOIN users u ON o.tenant_id = u.name",
    )
    .await;
    assert_eq!(j_ref.error_code.as_deref(), Some("0A000"));
    let kw_ref = query_simple(&mut cli, "INSERT INTO orders (amount) VALUES (42)").await;
    assert_eq!(kw_ref.error_code.as_deref(), Some("0A000"));

    // ── S1: /*helios:shard=s1*/ & SET helios.shard override + EXPLAIN SHARD ──
    let h_res = query_simple(&mut cli, "/*helios:shard=s1*/ SELECT 42").await;
    assert_eq!(h_res.rows, vec![vec!["s1".to_string()]]);
    let set_r = query_simple(&mut cli, "SET helios.shard = 's1'").await;
    assert_eq!(set_r.tag.as_deref(), Some("SET"));
    let over_r = query_simple(
        &mut cli,
        &format!("SELECT * FROM orders WHERE tenant_id = '{key_s0}'"),
    )
    .await;
    assert_eq!(over_r.rows, vec![vec!["s1".to_string()]]);
    let rst_r = query_simple(&mut cli, "RESET helios.shard").await;
    assert_eq!(rst_r.tag.as_deref(), Some("RESET"));

    let exp_sh = query_simple(
        &mut cli,
        &format!("EXPLAIN SHARD SELECT * FROM orders WHERE tenant_id = '{key_s0}'"),
    )
    .await;
    let joined_exp: String = exp_sh
        .rows
        .iter()
        .map(|r| r[0].clone())
        .collect::<Vec<_>>()
        .join("\n");
    assert!(
        joined_exp.contains("Shard: s0"),
        "expected s0 in EXPLAIN SHARD: {joined_exp}"
    );

    let exp_hel = query_simple(
        &mut cli,
        &format!("EXPLAIN (HELIOS, FORMAT JSON) SELECT * FROM orders WHERE tenant_id = '{key_s0}'"),
    )
    .await;
    assert!(
        exp_hel.rows[0][0].contains("\"sharding\""),
        "missing sharding in EXPLAIN (HELIOS)"
    );

    // ── S1: HD001 redirect + transparent retry onto s1 & HD002 retry ──────────
    s0.state.lock().hd001_once = Some((slot_s0, "s1".to_string()));
    let retry_r = query_simple(
        &mut cli,
        &format!("SELECT * FROM orders WHERE tenant_id = '{key_s0}'"),
    )
    .await;
    assert_eq!(
        retry_r.error_code, None,
        "HD001 should retry seamlessly onto s1"
    );
    assert_eq!(retry_r.rows, vec![vec!["s1".to_string()]]);

    s1.state.lock().hd002_once = true;
    let hd2_r = query_simple(
        &mut cli,
        &format!("SELECT * FROM orders WHERE tenant_id = '{key_s0}'"),
    )
    .await;
    assert_eq!(hd2_r.error_code, None, "HD002 should retry seamlessly");
    assert_eq!(hd2_r.rows, vec![vec!["s1".to_string()]]);

    // ── S2: Scatter-gather AVG(SUM, COUNT) merge + GROUP BY + HAVING + LIMIT ─
    let sg_r = query_simple(
        &mut cli,
        "SELECT tenant_id, COUNT(*), AVG(amount), SUM(amount) FROM orders GROUP BY tenant_id HAVING count(*) >= 2 ORDER BY sum DESC LIMIT 2 OFFSET 0",
    )
    .await;
    assert_eq!(sg_r.rows.len(), 1);
    assert_eq!(sg_r.rows[0][0], "alpha");
    assert_eq!(sg_r.rows[0][1], "6");
    let avg_val: f64 = sg_r.rows[0][2].parse().unwrap();
    assert!(
        (avg_val - (230.0 / 6.0)).abs() < 0.01,
        "expected true weighted AVG 38.333, got {avg_val}"
    );

    // ── S2: Partial results with 'warn' NoticeResponse on shard EOF ──────────
    s0.state.lock().drop_next_query = true;
    let warn_r = query_simple(&mut cli, "SELECT DISTINCT tenant_id FROM orders").await;
    assert_eq!(warn_r.error_code, None);
    assert!(
        !warn_r.notices.is_empty(),
        "expected 01000 partial result NoticeResponse"
    );

    // ── S3: Multi-row INSERT split across shards under 2PC ────────────────────
    // First move slot_s0 back to s0 via /api/sharding/map so key_s0=s0 and key_s1=s1!
    let http = reqwest::Client::new();
    let admin_base = format!("http://127.0.0.1:{admin_port}");
    let mv_resp = http
        .post(format!("{admin_base}/api/sharding/map"))
        .json(&serde_json::json!({
            "action": "complete_move",
            "from_shard": "s1",
            "to_shard": "s0",
            "start_slot": slot_s0,
            "end_slot": slot_s0
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(mv_resp.status(), 200);

    let ins_r = query_simple(
        &mut cli,
        &format!("INSERT INTO orders (tenant_id, id) VALUES ('{key_s0}', 1), ('{key_s1}', 2)"),
    )
    .await;
    assert_eq!(ins_r.tag.as_deref(), Some("INSERT 0 2"));
    assert!(!s0.state.lock().committed_xids.is_empty());
    assert!(!s1.state.lock().committed_xids.is_empty());

    // ── S3: COPY FROM STDIN split across shards ───────────────────────────────
    let mut c_b = Vec::new();
    c_b.extend_from_slice(b"COPY orders (tenant_id, id) FROM STDIN WITH (DELIMITER '|')\0");
    cli.write_all(&encode_msg(b'Q', &c_b)).await.unwrap();
    // Wait for CopyInResponse ('G'):
    let mut hdr = [0u8; 5];
    cli.read_exact(&mut hdr).await.unwrap();
    assert_eq!(hdr[0], b'G');
    let g_len = i32::from_be_bytes([hdr[1], hdr[2], hdr[3], hdr[4]]) as usize;
    let mut g_body = vec![0u8; g_len - 4];
    cli.read_exact(&mut g_body).await.unwrap();
    let cd_payload = format!("{key_s0}|101\n{key_s1}|202\n");
    cli.write_all(&encode_msg(b'd', cd_payload.as_bytes()))
        .await
        .unwrap();
    cli.write_all(&encode_msg(b'c', &[])).await.unwrap();
    cli.flush().await.unwrap();
    let copy_resp = read_until_rfq(&mut cli).await;
    assert_eq!(copy_resp.tag.as_deref(), Some("COPY 2"));
    assert!(s0.state.lock().copy_lines.iter().any(|l| l.contains("101")));
    assert!(s1.state.lock().copy_lines.iter().any(|l| l.contains("202")));

    // ── S3: Reference broadcast write carries SET LOCAL hdb.reference_broadcast
    let ref_r = query_simple(&mut cli, "INSERT INTO currencies (code) VALUES ('EUR')").await;
    assert_eq!(ref_r.tag.as_deref(), Some("INSERT 0 2"));
    assert!(s0
        .state
        .lock()
        .queries
        .iter()
        .any(|q| q.contains("hdb.reference_broadcast")));
    assert!(s1
        .state
        .lock()
        .queries
        .iter()
        .any(|q| q.contains("hdb.reference_broadcast")));

    // ── S3: Explicit BEGIN ... INSERT shard0 ... INSERT shard1 ... COMMIT ─────
    assert_eq!(
        query_simple(&mut cli, "BEGIN").await.tag.as_deref(),
        Some("BEGIN")
    );
    assert_eq!(
        query_simple(
            &mut cli,
            &format!("INSERT INTO orders (tenant_id, id) VALUES ('{key_s0}', 7)")
        )
        .await
        .error_code,
        None
    );
    assert_eq!(
        query_simple(
            &mut cli,
            &format!("INSERT INTO orders (tenant_id, id) VALUES ('{key_s1}', 8)")
        )
        .await
        .error_code,
        None
    );
    let cm = query_simple(&mut cli, "COMMIT").await;
    assert_eq!(cm.tag.as_deref(), Some("COMMIT"));

    // ── S4: begin_handover pauses migrating slot, lets disjoint slot run free ─
    let (disjoint_s0_key, disjoint_slot) = (10..500)
        .filter_map(|i| {
            let k = format!("other-{i}");
            let (_, sl) = hdb_slot_v1(&[KeyDatum::Text {
                value: k.clone(),
                char_trimmed: false,
            }])
            .unwrap();
            (sl < 8192 && sl != slot_s0).then_some((k, sl))
        })
        .next()
        .unwrap();
    let _ = disjoint_slot;

    let bh = http
        .post(format!("{admin_base}/api/sharding/map"))
        .json(&serde_json::json!({
            "action": "begin_handover",
            "shard_id": "s0",
            "start_slot": slot_s0,
            "end_slot": slot_s0
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(bh.status(), 200);

    // Concurrent disjoint write must finish immediately without waiting for handover!
    let mut cli_disjoint = connect_pg(proxy_port).await;
    let fast_r = tokio::time::timeout(
        Duration::from_secs(2),
        query_simple(
            &mut cli_disjoint,
            &format!("INSERT INTO orders (tenant_id, id) VALUES ('{disjoint_s0_key}', 99)"),
        ),
    )
    .await
    .expect("disjoint slot must NOT be blocked by ShardRange handover");
    assert_eq!(fast_r.error_code, None);

    // Migrating slot write holds until complete_move, then lands on s1!
    let mut cli_hold = connect_pg(proxy_port).await;
    let held_done = Arc::new(AtomicBool::new(false));
    let held_done_bg = held_done.clone();
    let hold_sql = format!("INSERT INTO orders (tenant_id, id) VALUES ('{key_s0}', 77)");
    let hold_task = tokio::spawn(async move {
        let r = query_simple(&mut cli_hold, &hold_sql).await;
        held_done_bg.store(true, Ordering::SeqCst);
        r
    });
    tokio::time::sleep(Duration::from_millis(80)).await;
    assert!(
        !held_done.load(Ordering::SeqCst),
        "migrating slot write must pause during handover"
    );

    let cmv = http
        .post(format!("{admin_base}/api/sharding/map"))
        .json(&serde_json::json!({
            "action": "complete_move",
            "from_shard": "s0",
            "to_shard": "s1",
            "start_slot": slot_s0,
            "end_slot": slot_s0
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(cmv.status(), 200);
    let hold_res = hold_task.await.unwrap();
    assert_eq!(
        hold_res.error_code, None,
        "held write must succeed after complete_move"
    );
    assert!(s1.state.lock().queries.iter().any(|q| q.contains("77")));

    // ── S5: Admin status, skew, advisor, what_if, topology, prometheus, stats ─
    let st: serde_json::Value = http
        .get(format!("{admin_base}/api/sharding/status"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(st["enabled"], true);

    let skew: serde_json::Value = http
        .get(format!("{admin_base}/api/sharding/skew"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(skew["total_queries"].as_u64().unwrap() > 0);

    let adv: serde_json::Value = http
        .get(format!("{admin_base}/api/sharding/advisor"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(adv.is_object());

    let wi_resp = http
        .post(format!("{admin_base}/api/sharding/what_if"))
        .json(&serde_json::json!({
            "sharding": {
                "shards": [
                    { "id": "n0", "primary": "127.0.0.1:15432", "slot_ranges": [[0, 16383]] }
                ],
                "tables": [
                    { "name": "orders", "key_columns": [{ "name": "tenant_id", "family": "text" }] }
                ]
            },
            "queries": ["SELECT * FROM orders WHERE tenant_id = 'a'"]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(wi_resp.status(), 200);

    let topo: serde_json::Value = http
        .get(format!("{admin_base}/topology"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(
        topo.get("sharding").is_some(),
        "/topology missing sharding metadata"
    );

    let prom = http
        .get(format!("{admin_base}/metrics/prometheus"))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(prom.contains("helios_shard_map_version"));
    assert!(prom.contains("helios_shard_requests_total"));

    // Verify `/api/stats` has NOT been polluted with top-level extra sharding key:
    let stats: serde_json::Value = http
        .get(format!("{admin_base}/api/stats"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(
        stats.get("sharding").is_none(),
        "/api/stats must remain schema-compliant"
    );

    abort_proxy.abort();
}

#[tokio::test]
async fn sharding_2pc_crash_recovery_reconciles_prepared_xacts() {
    let dir = common_tmp::tempdir();
    let s0 = spawn_mock_shard("s0", vec![]).await;
    let s1 = spawn_mock_shard("s1", vec![]).await;

    let cfgs = vec![
        (
            "s0".to_string(),
            BackendConfig {
                host: "127.0.0.1".into(),
                port: s0.addr.port(),
                user: "postgres".into(),
                password: None,
                database: Some("postgres".into()),
                application_name: None,
                tls_mode: TlsMode::Disable,
                connect_timeout: Duration::from_secs(2),
                query_timeout: Duration::from_secs(2),
                tls_config: heliosdb_proxy::backend::tls::default_client_config(),
            },
        ),
        (
            "s1".to_string(),
            BackendConfig {
                host: "127.0.0.1".into(),
                port: s1.addr.port(),
                user: "postgres".into(),
                password: None,
                database: Some("postgres".into()),
                application_name: None,
                tls_mode: TlsMode::Disable,
                connect_timeout: Duration::from_secs(2),
                query_timeout: Duration::from_secs(2),
                tls_config: heliosdb_proxy::backend::tls::default_client_config(),
            },
        ),
    ];

    let coord = TwoPhaseCoordinator::new(Some(dir.path())).unwrap();

    // Case 1: CrashAfterPrepareBeforeLog -> recover_in_doubt MUST roll back prepared xids.
    let res1 = coord
        .execute_2pc(
            vec![
                (
                    "s0".into(),
                    cfgs[0].1.clone(),
                    vec!["INSERT INTO t VALUES (1)".into()],
                ),
                (
                    "s1".into(),
                    cfgs[1].1.clone(),
                    vec!["INSERT INTO t VALUES (2)".into()],
                ),
            ],
            true,
            TwoPhaseFaultPoint::CrashAfterPrepareBeforeLog,
        )
        .await;
    assert!(res1.is_err());
    assert_eq!(s0.state.lock().prepared_xids.len(), 1);
    assert_eq!(s1.state.lock().prepared_xids.len(), 1);

    let recovered1 = coord.recover_in_doubt(&cfgs).await.unwrap();
    assert_eq!(recovered1, 2);
    assert!(s0.state.lock().prepared_xids.is_empty());
    assert_eq!(s0.state.lock().rolled_back_xids.len(), 1);
    assert_eq!(s1.state.lock().rolled_back_xids.len(), 1);

    // Case 2: CrashAfterLogBeforeCommit -> recover_in_doubt MUST commit prepared xids.
    let res2 = coord
        .execute_2pc(
            vec![
                (
                    "s0".into(),
                    cfgs[0].1.clone(),
                    vec!["INSERT INTO t VALUES (3)".into()],
                ),
                (
                    "s1".into(),
                    cfgs[1].1.clone(),
                    vec!["INSERT INTO t VALUES (4)".into()],
                ),
            ],
            true,
            TwoPhaseFaultPoint::CrashAfterLogBeforeCommit,
        )
        .await;
    assert!(res2.is_err());
    let recovered2 = coord.recover_in_doubt(&cfgs).await.unwrap();
    assert_eq!(recovered2, 2);
    assert!(s0.state.lock().prepared_xids.is_empty());
    assert_eq!(s0.state.lock().committed_xids.len(), 1);
    assert_eq!(s1.state.lock().committed_xids.len(), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sharding_prepared_protocol_nano_auto_1pc_and_replica_read_offload() {
    let dir = common_tmp::tempdir();
    let s0 = spawn_mock_shard_with_version("s0", "16.0 (HeliosDB Nano 5.0.0)", vec![]).await;
    let r0 = spawn_mock_shard_with_version("s0-ro", "16.0 (HeliosDB Nano 5.0.0)", vec![]).await;
    let s1 = spawn_mock_shard_with_version("s1", "16.0 (HeliosDB Nano 5.0.0)", vec![]).await;

    let proxy_port = free_port();
    let admin_port = free_port();
    let mut cfg = build_sharding_cfg(
        s0.addr.to_string(),
        s1.addr.to_string(),
        proxy_port,
        admin_port,
        dir.path(),
        PartialResultPolicy::Fail,
        64 * 1024 * 1024,
    );
    cfg.sharding.shards[0].replicas = vec![r0.addr.to_string()];
    cfg.load_balancer.read_write_split = true;
    cfg.health.check_query = "auto".to_string();
    cfg.health.user = Some("postgres".to_string());
    cfg.health.database = Some("postgres".to_string());
    cfg.pool_mode.mode = heliosdb_proxy::config::PoolingMode::Transaction;
    cfg.pool_mode.max_pool_size = 16;

    let (_pp, _ap, abort_proxy) = start_sharded_proxy(cfg).await;
    let http = reqwest::Client::new();
    let admin_base = format!("http://127.0.0.1:{admin_port}");

    let (key_s0, _) = find_key_for_shard(0);
    let (key_s1, _) = find_key_for_shard(1);
    let mut cli = connect_pg(proxy_port).await;

    // 1. Trigger a simple write so Nano ParameterStatus is observed immediately on s0/s1.
    let init_r = query_simple(&mut cli, "INSERT INTO currencies (code) VALUES ('USD')").await;
    assert_eq!(
        init_r.error_code, None,
        "ref insert err: {:?}",
        init_r.error_msg
    );
    assert!(
        s0.state.lock().prepared_xids.is_empty(),
        "Nano should auto-negotiate 1PC"
    );
    assert!(
        s1.state.lock().prepared_xids.is_empty(),
        "Nano should auto-negotiate 1PC"
    );

    let st: serde_json::Value = http
        .get(format!("{admin_base}/api/sharding/status"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(st["backend_engine"], "heliosdb-nano");
    assert_eq!(st["two_phase_commit_mode"], "auto_1pc_nano");

    // 2. Two-cycle -M prepared simulation (`PQprepare` then `Bind`+`Execute`+`Sync`).
    let send_prepare = |name: &str, sql: &str| {
        let mut parse_b = Vec::new();
        parse_b.extend_from_slice(name.as_bytes());
        parse_b.push(0);
        parse_b.extend_from_slice(sql.as_bytes());
        parse_b.push(0);
        parse_b.extend_from_slice(&0i16.to_be_bytes());
        let mut desc_b = Vec::new();
        desc_b.push(b'S');
        desc_b.extend_from_slice(name.as_bytes());
        desc_b.push(0);
        let mut batch = Vec::new();
        batch.extend_from_slice(&encode_msg(b'P', &parse_b));
        batch.extend_from_slice(&encode_msg(b'D', &desc_b));
        batch.extend_from_slice(&encode_msg(b'S', &[]));
        batch
    };
    let send_exec_prepared = |name: &str, params: &[&str]| {
        let mut bind_b = Vec::new();
        bind_b.push(0); // unnamed portal
        bind_b.extend_from_slice(name.as_bytes());
        bind_b.push(0);
        bind_b.extend_from_slice(&0i16.to_be_bytes()); // text param formats
        bind_b.extend_from_slice(&(params.len() as i16).to_be_bytes());
        for p in params {
            bind_b.extend_from_slice(&(p.len() as i32).to_be_bytes());
            bind_b.extend_from_slice(p.as_bytes());
        }
        bind_b.extend_from_slice(&0i16.to_be_bytes());
        let mut exec_b = Vec::new();
        exec_b.push(0);
        exec_b.extend_from_slice(&0i32.to_be_bytes());
        let mut batch = Vec::new();
        batch.extend_from_slice(&encode_msg(b'B', &bind_b));
        batch.extend_from_slice(&encode_msg(b'E', &exec_b));
        batch.extend_from_slice(&encode_msg(b'S', &[]));
        batch
    };

    for (name, sql) in [
        ("p_beg", "BEGIN"),
        (
            "p_upd_s",
            "UPDATE orders SET total = total + $1 WHERE tenant_id = $2",
        ),
        (
            "p_upd_ref",
            "UPDATE currencies SET rate = rate + $1 WHERE cid = $2",
        ),
        ("p_end", "END"),
    ] {
        let w = send_prepare(name, sql);
        cli.write_all(&w).await.unwrap();
        let r = read_until_rfq(&mut cli).await;
        assert_eq!(
            r.error_code, None,
            "PQprepare {name} failed: {:?}",
            r.error_msg
        );
    }

    // Transaction spanning s1 SingleShard write + BroadcastWrite SHARD REFERENCE + END.
    for (name, params) in [
        ("p_beg", vec![]),
        ("p_upd_s", vec!["-15", key_s1.as_str()]),
        ("p_upd_ref", vec!["15", "3"]),
        ("p_end", vec![]),
    ] {
        let w = send_exec_prepared(name, &params);
        cli.write_all(&w).await.unwrap();
        let r = read_until_rfq(&mut cli).await;
        assert_eq!(
            r.error_code, None,
            "exec prepared {name} failed: {:?}",
            r.error_msg
        );
    }
    assert!(
        s0.state
            .lock()
            .queries
            .iter()
            .any(|q| q.contains("currencies")),
        "s0 missed prepared reference broadcast"
    );
    assert!(
        s1.state
            .lock()
            .queries
            .iter()
            .any(|q| q.contains("currencies")),
        "s1 missed prepared reference broadcast"
    );
    assert!(
        s0.state.lock().committed_xids.is_empty() && s1.state.lock().committed_xids.is_empty(),
        "auto_1pc_nano must not issue PREPARE/COMMIT PREPARED"
    );

    // 3. Per-shard replica read offload + fallback when replica drops.
    r0.state.lock().queries.clear();
    let ro_read = query_simple(
        &mut cli,
        &format!("SELECT * FROM orders WHERE tenant_id = '{key_s0}'"),
    )
    .await;
    assert_eq!(ro_read.rows, vec![vec!["s0-ro".to_string()]]);

    // `/api/stats` syncs from `ServerState::metrics` on a 250ms interval, so poll briefly.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    let stats = loop {
        let stats: serde_json::Value = http
            .get(format!("{admin_base}/api/stats"))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        if stats["traffic"]["reads_offloaded_total"]
            .as_u64()
            .unwrap_or(0)
            >= 1
            || tokio::time::Instant::now() >= deadline
        {
            break stats;
        }
        tokio::time::sleep(Duration::from_millis(30)).await;
    };
    assert!(
        stats["traffic"]["reads_offloaded_total"]
            .as_u64()
            .unwrap_or(0)
            >= 1,
        "expected reads_offloaded_total >= 1: {stats}"
    );
    let st2: serde_json::Value = http
        .get(format!("{admin_base}/api/sharding/status"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(
        st2["replica_reads_total"].as_u64().unwrap_or(0) >= 1,
        "expected replica_reads_total >= 1: {st2}"
    );

    // Replica write must NOT land on replica; write goes to primary s0.
    r0.state.lock().queries.clear();
    let pri_wr = query_simple(
        &mut cli,
        &format!("INSERT INTO orders (tenant_id, id) VALUES ('{key_s0}', 5)"),
    )
    .await;
    assert_eq!(pri_wr.error_code, None);
    assert!(
        r0.state.lock().queries.is_empty(),
        "write leaked to shard replica"
    );

    // Stop replica and verify transparent fallback to s0 primary with zero error.
    drop(r0);
    tokio::time::sleep(Duration::from_millis(50)).await;
    let fb_read = query_simple(
        &mut cli,
        &format!("SELECT * FROM orders WHERE tenant_id = '{key_s0}'"),
    )
    .await;
    assert_eq!(fb_read.error_code, None);
    assert_eq!(fb_read.rows, vec![vec!["s0".to_string()]]);

    abort_proxy.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sharding_e2e_tenant_reads_auto_family_and_columnless_insert() {
    let dir = common_tmp::tempdir();
    let s0 = spawn_mock_shard("s0", vec![]).await;
    let s1 = spawn_mock_shard("s1", vec![]).await;

    s0.state.lock().table_schemas.insert(
        "events_probe".into(),
        vec![("seq_id", 23), ("tenant_key", 25), ("note", 25)],
    );

    let proxy_port = free_port();
    let admin_port = free_port();
    let mut cfg = build_sharding_cfg(
        s0.addr.to_string(),
        s1.addr.to_string(),
        proxy_port,
        admin_port,
        dir.path(),
        PartialResultPolicy::Fail,
        64 * 1024 * 1024,
    );
    // P5 setup: pinned tenant "vip" -> s0; unpinned tenants hash via hdb_slot_v1.
    cfg.sharding.shards[0].tenants = vec!["vip".into()];
    // P4 setup: omitted `family` -> defaults to `KeyFamily::Auto`.
    cfg.sharding.tables = vec![
        ShardedTableConfig {
            name: "text_hashed".into(),
            class: TableShardClass::Sharded,
            key_columns: vec![ShardKeyColumn {
                name: "k".into(),
                family: KeyFamily::Auto,
            }],
            columns: Vec::new(),
            function: Some(ShardFunction::HdbSlotV1),
            keyless_write: None,
            colocation_group: None,
            residency_column: None,
        },
        ShardedTableConfig {
            name: "tenant_items".into(),
            class: TableShardClass::Sharded,
            key_columns: vec![ShardKeyColumn {
                name: "tenant_id".into(),
                family: KeyFamily::Auto,
            }],
            columns: Vec::new(),
            function: Some(ShardFunction::Tenant),
            keyless_write: None,
            colocation_group: None,
            residency_column: None,
        },
        ShardedTableConfig {
            name: "events_probe".into(),
            class: TableShardClass::Sharded,
            key_columns: vec![ShardKeyColumn {
                name: "tenant_key".into(),
                family: KeyFamily::Auto,
            }],
            columns: Vec::new(),
            function: Some(ShardFunction::HdbSlotV1),
            keyless_write: None,
            colocation_group: None,
            residency_column: None,
        },
    ];
    let (_pp, _ap, abort_proxy) = start_sharded_proxy(cfg).await;

    let (key_s0, _) = find_key_for_shard(0);
    let (key_s1, _) = find_key_for_shard(1);
    let id_s0: i64 = (1i64..500)
        .find(|&v| hdb_slot_v1(&[KeyDatum::Int8(v)]).unwrap().1 < 8192)
        .expect("int hashing to s0");

    let mut cli = connect_pg(proxy_port).await;

    // ── P4: Omitted `family` (`KeyFamily::Auto`) routes text keys cleanly ───────
    let r_auto = query_simple(
        &mut cli,
        &format!("SELECT * FROM text_hashed WHERE k = '{key_s1}'"),
    )
    .await;
    assert_eq!(r_auto.error_code, None);
    assert_eq!(r_auto.rows, vec![vec!["s1".to_string()]]);

    // ── P5: SET / SHOW / RESET helios.tenant pins reads & honors scatter ───────
    let r_set_vip = query_simple(&mut cli, "SET helios.tenant = 'vip'").await;
    assert_eq!(r_set_vip.error_code, None);
    let r_show_vip = query_simple(&mut cli, "SHOW helios.tenant").await;
    assert_eq!(r_show_vip.error_code, None);
    assert_eq!(r_show_vip.rows, vec![vec!["vip".to_string()]]);

    s0.state.lock().queries.clear();
    s1.state.lock().queries.clear();
    let r_pin1 = query_simple(&mut cli, "SELECT * FROM tenant_items").await;
    assert_eq!(r_pin1.error_code, None);
    assert_eq!(r_pin1.rows, vec![vec!["s0".to_string()]]);
    let r_pin2 = query_simple(&mut cli, "SELECT * FROM tenant_items WHERE active = true").await;
    assert_eq!(r_pin2.error_code, None);
    assert_eq!(r_pin2.rows, vec![vec!["s0".to_string()]]);
    assert_eq!(s0.state.lock().queries.len(), 2);
    assert!(
        s1.state.lock().queries.is_empty(),
        "pinned tenant read leaked to s1"
    );

    // Unpinned tenant hashes to s1 via hdb_slot_v1 fallback.
    let unpinned_s1 = &key_s1;
    let r_set_hash = query_simple(&mut cli, &format!("SET helios.tenant = '{unpinned_s1}'")).await;
    assert_eq!(r_set_hash.error_code, None);
    let r_show_hash = query_simple(&mut cli, "SHOW helios.tenant").await;
    assert_eq!(r_show_hash.rows, vec![vec![unpinned_s1.clone()]]);

    s0.state.lock().queries.clear();
    s1.state.lock().queries.clear();
    let r_hash_read = query_simple(&mut cli, "SELECT * FROM tenant_items").await;
    assert_eq!(r_hash_read.error_code, None);
    assert_eq!(r_hash_read.rows, vec![vec!["s1".to_string()]]);
    assert!(
        s0.state.lock().queries.is_empty(),
        "unpinned hashed tenant read leaked to s0"
    );
    assert_eq!(s1.state.lock().queries.len(), 1);

    // RESET helios.tenant returns to scatter across both shards.
    let r_reset = query_simple(&mut cli, "RESET helios.tenant").await;
    assert_eq!(r_reset.error_code, None);
    s0.state.lock().queries.clear();
    s1.state.lock().queries.clear();
    let r_scatter = query_simple(&mut cli, "SELECT * FROM tenant_items").await;
    assert_eq!(r_scatter.error_code, None);
    assert_eq!(s0.state.lock().queries.len(), 1);
    assert_eq!(s1.state.lock().queries.len(), 1);
    let _ = key_s0;

    // ── P3: Columnless INSERT triggers one-time LIMIT 0 probe & routes by 2nd column ─
    s0.state.lock().queries.clear();
    s1.state.lock().queries.clear();
    s0.state.lock().schema_probes.clear();

    // col 0 (`id_s0`) hashes to s0, col 1 (`key_s1`) hashes to s1.
    let r_ins1 = query_simple(
        &mut cli,
        &format!("INSERT INTO events_probe VALUES ({id_s0}, '{key_s1}', 'hello')"),
    )
    .await;
    assert_eq!(
        r_ins1.error_code, None,
        "columnless INSERT failed: {:?}",
        r_ins1.error_msg
    );
    assert_eq!(
        s0.state.lock().schema_probes,
        vec![r#"SELECT * FROM "events_probe" LIMIT 0"#.to_string()],
        "expected one-time LIMIT 0 schema probe on s0"
    );
    assert!(
        s0.state.lock().queries.is_empty(),
        "columnless INSERT misrouted to column 0 (s0): {:?}",
        s0.state.lock().queries
    );
    assert_eq!(s1.state.lock().queries.len(), 1);

    // Second columnless INSERT reuses cached columns without re-probing.
    let r_ins2 = query_simple(
        &mut cli,
        &format!("INSERT INTO events_probe VALUES ({id_s0}, '{key_s1}', 'second')"),
    )
    .await;
    assert_eq!(r_ins2.error_code, None);
    assert_eq!(s0.state.lock().schema_probes.len(), 1);
    assert_eq!(s1.state.lock().queries.len(), 2);

    abort_proxy.abort();
}
