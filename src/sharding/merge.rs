//! Bounded-memory streaming scatter-gather merge engine (`PX-W09` `S2`).
//!
//! Executes cross-shard `SELECT` queries concurrently across shards bounded by
//! `max_scatter_wait_ms` and `max_merge_memory_bytes` (`53200` on memory overflow),
//! rewriting `AVG`/`LIMIT+OFFSET`/`COUNT`/`SUM`/`MIN`/`MAX` cleanly and supporting
//! `ORDER BY`, `DISTINCT`, `GROUP BY`, `HAVING`, `STRING_AGG`/`ARRAY_AGG`/`BOOL_*`,
//! and `partial_results = "fail" | "warn"`.

use crate::backend::{BackendClient, BackendConfig, ColumnMeta, QueryResult, TextValue};
use crate::config::PartialResultPolicy;
use crate::protocol::{ErrorResponse, Message, MessageType};
use crate::sql_lex::{Piece, Pieces};
use bytes::{BufMut, BytesMut};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::time::Duration;

/// Sort direction for one `ORDER BY` key.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SortKey {
    /// Resolved 0-based column index (or fallback column name when resolved lazily).
    pub col_name: String,
    pub positional_1based: Option<usize>,
    pub descending: bool,
    pub nulls_first: Option<bool>,
}

/// Supported cross-shard aggregate function merged in-proxy.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AggOp {
    Count,
    Sum,
    Min,
    Max,
    Avg,
    BoolAnd,
    BoolOr,
    StringAgg,
    ArrayAgg,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProjectedAgg {
    pub op: AggOp,
    pub output_name: String,
    /// Indices inside the rewritten shard result (for `Avg`: `(sum_idx, count_idx)`).
    pub shard_sum_idx: usize,
    pub shard_cnt_idx: Option<usize>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HavingCmp {
    Gt,
    Ge,
    Lt,
    Le,
    Eq,
    Ne,
}

#[derive(Debug, Clone, PartialEq)]
pub struct HavingFilter {
    pub col_name: String,
    pub op: HavingCmp,
    pub threshold: f64,
}

/// Parsed scatter-gather rewrite & merge plan.
#[derive(Debug, Clone)]
pub struct ScatterPlan {
    pub original_sql: String,
    pub shard_sql: String,
    pub distinct: bool,
    pub order_by: Vec<SortKey>,
    pub limit: Option<usize>,
    pub offset: usize,
    pub group_by_cols: Vec<String>,
    pub aggregates: Vec<ProjectedAgg>,
    pub having: Option<HavingFilter>,
    pub window_partition_pushed_down: bool,
}

impl ScatterPlan {
    /// Analyze `sql` and rewrite shard SQL (`LIMIT+OFFSET` expansion & `AVG -> SUM, COUNT`).
    pub fn compile(sql: &str) -> Self {
        let trimmed = sql.trim().trim_end_matches(';').trim();
        let words = lex_words(trimmed);

        let distinct = words.len() >= 2
            && words[0].eq_ignore_ascii_case("SELECT")
            && words[1].eq_ignore_ascii_case("DISTINCT");
        let (limit, offset, limit_kw_char_pos) = parse_limit_offset(trimmed, &words);
        let order_by = parse_order_by(&words);
        let group_by_cols = parse_group_by(&words);
        let having = parse_having(&words);
        let window_partition_pushed_down = contains_seq_ci(&words, &["OVER", "("])
            && contains_seq_ci(&words, &["PARTITION", "BY"]);

        // Detect SELECT ... FROM slice to handle AVG(x) -> SUM(x), COUNT(x) rewrite.
        let (rewritten_select, aggregates) = rewrite_select_aggs(trimmed);

        let mut shard_sql = rewritten_select.unwrap_or_else(|| trimmed.to_string());
        if having.is_some() {
            shard_sql = strip_having_clause(&shard_sql);
        }
        if let (Some(lim), true) = (limit, offset > 0) {
            if let Some(pos) = rfind_kw_ci(&shard_sql, "LIMIT") {
                let prefix = shard_sql[..pos].trim_end();
                let expanded = lim.saturating_add(offset);
                shard_sql = format!("{prefix} LIMIT {expanded}");
            }
        }
        let _ = limit_kw_char_pos;

        Self {
            original_sql: sql.to_string(),
            shard_sql,
            distinct,
            order_by,
            limit,
            offset,
            group_by_cols,
            aggregates,
            having,
            window_partition_pushed_down,
        }
    }
}

fn lex_words(sql: &str) -> Vec<String> {
    let mut out = Vec::new();
    for (_, piece) in Pieces::new(sql) {
        match piece {
            Piece::Space(_) | Piece::Comment(_) => {}
            Piece::Text(t) | Piece::Number(t) | Piece::Rest(t) => out.push(t.to_string()),
            Piece::Ident(id) => out.push(id.trim_matches('"').to_string()),
            Piece::Str(s) => out.push(s.to_string()),
            Piece::Dollar(d, _) => out.push(d.to_string()),
        }
    }
    out
}

fn contains_seq_ci(words: &[String], seq: &[&str]) -> bool {
    if seq.is_empty() || words.len() < seq.len() {
        return false;
    }
    words.windows(seq.len()).any(|w| {
        w.iter()
            .zip(seq.iter())
            .all(|(a, b)| a.eq_ignore_ascii_case(b))
    })
}

fn parse_limit_offset(sql: &str, words: &[String]) -> (Option<usize>, usize, Option<usize>) {
    let mut limit = None;
    let mut offset = 0usize;
    let mut limit_byte = None;
    let mut i = 0usize;
    while i < words.len() {
        if words[i].eq_ignore_ascii_case("LIMIT") {
            if let Some(v) = words.get(i + 1).and_then(|s| s.parse::<usize>().ok()) {
                limit = Some(v);
                if limit_byte.is_none() {
                    limit_byte = rfind_kw_ci(sql, "LIMIT");
                }
            }
        } else if words[i].eq_ignore_ascii_case("OFFSET") {
            if let Some(v) = words.get(i + 1).and_then(|s| s.parse::<usize>().ok()) {
                offset = v;
            }
        }
        i += 1;
    }
    (limit, offset, limit_byte)
}

fn rfind_kw_ci(sql: &str, kw: &str) -> Option<usize> {
    let lower = sql.to_ascii_lowercase();
    let needle = kw.to_ascii_lowercase();
    lower.rfind(&needle)
}

fn parse_order_by(words: &[String]) -> Vec<SortKey> {
    let mut keys = Vec::new();
    let Some(pos) = words
        .windows(2)
        .position(|w| w[0].eq_ignore_ascii_case("ORDER") && w[1].eq_ignore_ascii_case("BY"))
    else {
        return keys;
    };
    let mut i = pos + 2;
    while i < words.len() {
        if words[i].eq_ignore_ascii_case("LIMIT")
            || words[i].eq_ignore_ascii_case("OFFSET")
            || words[i].eq_ignore_ascii_case("FOR")
        {
            break;
        }
        if words[i] == "," {
            i += 1;
            continue;
        }
        let col_raw = words[i].clone();
        // Skip alias prefix `t.col` -> `col`.
        let col_name = if words.get(i + 1).is_some_and(|w| w == ".") {
            i += 2;
            words.get(i).cloned().unwrap_or(col_raw)
        } else {
            col_raw
        };
        let positional_1based = col_name.parse::<usize>().ok();
        let mut descending = false;
        let mut nulls_first = None;
        i += 1;
        while i < words.len() {
            if words[i] == ","
                || words[i].eq_ignore_ascii_case("LIMIT")
                || words[i].eq_ignore_ascii_case("OFFSET")
            {
                break;
            }
            if words[i].eq_ignore_ascii_case("DESC") {
                descending = true;
            } else if words[i].eq_ignore_ascii_case("ASC") {
                descending = false;
            } else if words[i].eq_ignore_ascii_case("NULLS") {
                if let Some(next) = words.get(i + 1) {
                    if next.eq_ignore_ascii_case("FIRST") {
                        nulls_first = Some(true);
                        i += 1;
                    } else if next.eq_ignore_ascii_case("LAST") {
                        nulls_first = Some(false);
                        i += 1;
                    }
                }
            }
            i += 1;
        }
        keys.push(SortKey {
            col_name: col_name.to_ascii_lowercase(),
            positional_1based,
            descending,
            nulls_first,
        });
    }
    keys
}

fn parse_group_by(words: &[String]) -> Vec<String> {
    let mut cols = Vec::new();
    let Some(pos) = words
        .windows(2)
        .position(|w| w[0].eq_ignore_ascii_case("GROUP") && w[1].eq_ignore_ascii_case("BY"))
    else {
        return cols;
    };
    let mut i = pos + 2;
    while i < words.len() {
        if words[i].eq_ignore_ascii_case("HAVING")
            || words[i].eq_ignore_ascii_case("ORDER")
            || words[i].eq_ignore_ascii_case("LIMIT")
            || words[i].eq_ignore_ascii_case("OFFSET")
        {
            break;
        }
        if words[i] == "," {
            i += 1;
            continue;
        }
        let col = if words.get(i + 1).is_some_and(|w| w == ".") {
            i += 2;
            words.get(i).cloned().unwrap_or_default()
        } else {
            words[i].clone()
        };
        if !col.is_empty() {
            cols.push(col.to_ascii_lowercase());
        }
        i += 1;
    }
    cols
}

fn parse_having(words: &[String]) -> Option<HavingFilter> {
    let pos = words
        .iter()
        .position(|w| w.eq_ignore_ascii_case("HAVING"))?;
    let tail = &words[pos + 1..];
    // Handle `HAVING count(*) > 5` or `HAVING sum_amt >= 100`
    let mut idx;
    let col_name = if tail.len() >= 4 && tail.get(1).is_some_and(|w| w == "(") {
        let fn_name = tail[0].to_ascii_lowercase();
        let arg = tail[2].to_ascii_lowercase();
        idx = 3;
        while idx < tail.len() && tail[idx] != ")" {
            idx += 1;
        }
        idx += 1;
        if fn_name == "count" && arg == "*" {
            "count".to_string()
        } else {
            fn_name
        }
    } else {
        let first = tail.first()?;
        idx = 1;
        first.to_ascii_lowercase()
    };
    let (op, next_i) = match (
        tail.get(idx).map(String::as_str),
        tail.get(idx + 1).map(String::as_str),
    ) {
        (Some(">"), Some("=")) => (HavingCmp::Ge, idx + 2),
        (Some("<"), Some("=")) => (HavingCmp::Le, idx + 2),
        (Some("<"), Some(">")) | (Some("!"), Some("=")) => (HavingCmp::Ne, idx + 2),
        (Some(">="), _) => (HavingCmp::Ge, idx + 1),
        (Some("<="), _) => (HavingCmp::Le, idx + 1),
        (Some("!="), _) | (Some("<>"), _) => (HavingCmp::Ne, idx + 1),
        (Some(">"), _) => (HavingCmp::Gt, idx + 1),
        (Some("<"), _) => (HavingCmp::Lt, idx + 1),
        (Some("="), _) => (HavingCmp::Eq, idx + 1),
        _ => return None,
    };
    let threshold: f64 = tail.get(next_i)?.parse().ok()?;
    Some(HavingFilter {
        col_name,
        op,
        threshold,
    })
}

fn strip_having_clause(sql: &str) -> String {
    let lower = sql.to_ascii_lowercase();
    let Some(h_pos) = find_top_level_kw_ci(&lower, "having") else {
        return sql.to_string();
    };
    let rest = &lower[h_pos + 6..];
    let end_rel = ["order ", "limit ", "offset ", "for "]
        .iter()
        .filter_map(|kw| find_top_level_kw_ci(rest, kw.trim_end()))
        .min();
    match end_rel {
        Some(rel) => format!(
            "{} {}",
            sql[..h_pos].trim_end(),
            sql[h_pos + 6 + rel..].trim_start()
        ),
        None => sql[..h_pos].trim_end().to_string(),
    }
}

fn find_top_level_kw_ci(lower: &str, kw: &str) -> Option<usize> {
    let bytes = lower.as_bytes();
    let klen = kw.len();
    if bytes.len() < klen {
        return None;
    }
    let mut depth = 0usize;
    let mut in_single = false;
    let mut i = 0usize;
    while i + klen <= bytes.len() {
        let b = bytes[i];
        if in_single {
            if b == b'\'' {
                in_single = false;
            }
            i += 1;
            continue;
        }
        match b {
            b'\'' => in_single = true,
            b'(' => depth += 1,
            b')' => depth = depth.saturating_sub(1),
            _ if depth == 0 && &bytes[i..i + klen] == kw.as_bytes() => {
                let prev_ok =
                    i == 0 || !bytes[i - 1].is_ascii_alphanumeric() && bytes[i - 1] != b'_';
                let next_ok = i + klen == bytes.len()
                    || (!bytes[i + klen].is_ascii_alphanumeric() && bytes[i + klen] != b'_');
                if prev_ok && next_ok {
                    return Some(i);
                }
            }
            _ => {}
        }
        i += 1;
    }
    None
}

fn rewrite_select_aggs(sql: &str) -> (Option<String>, Vec<ProjectedAgg>) {
    let lower = sql.to_ascii_lowercase();
    let Some(sel_pos) = lower.find("select") else {
        return (None, Vec::new());
    };
    let after_sel_start = if lower[sel_pos + 6..].trim_start().starts_with("distinct") {
        lower[sel_pos + 6..].find("distinct").unwrap() + sel_pos + 6 + 8
    } else {
        sel_pos + 6
    };
    let Some(from_rel) = find_top_level_from(&sql[after_sel_start..]) else {
        return (None, Vec::new());
    };
    let select_list = &sql[after_sel_start..after_sel_start + from_rel];
    let items = split_top_level_commas(select_list);
    let mut aggs = Vec::new();
    let mut rewritten_items = Vec::with_capacity(items.len());
    let mut did_rewrite = false;
    let mut shard_col_idx = 0usize;

    for (item_idx, raw_item) in items.iter().enumerate() {
        let trimmed = raw_item.trim();
        let (expr, alias) = split_alias(trimmed);
        let lower_expr = expr.to_ascii_lowercase();
        let detected = detect_agg_op(&lower_expr);
        if let Some((op, inner_arg)) = detected {
            let output_name = alias.unwrap_or_else(|| match op {
                AggOp::Count => "count".to_string(),
                AggOp::Sum => "sum".to_string(),
                AggOp::Min => "min".to_string(),
                AggOp::Max => "max".to_string(),
                AggOp::Avg => "avg".to_string(),
                AggOp::BoolAnd => "bool_and".to_string(),
                AggOp::BoolOr => "bool_or".to_string(),
                AggOp::StringAgg => "string_agg".to_string(),
                AggOp::ArrayAgg => "array_agg".to_string(),
            });
            if op == AggOp::Avg {
                did_rewrite = true;
                let s_alias = format!("__hdb_avg_sum_{item_idx}");
                let c_alias = format!("__hdb_avg_cnt_{item_idx}");
                rewritten_items.push(format!("SUM({inner_arg}) AS {s_alias}"));
                rewritten_items.push(format!("COUNT({inner_arg}) AS {c_alias}"));
                aggs.push(ProjectedAgg {
                    op: AggOp::Avg,
                    output_name,
                    shard_sum_idx: shard_col_idx,
                    shard_cnt_idx: Some(shard_col_idx + 1),
                });
                shard_col_idx += 2;
                continue;
            }
            aggs.push(ProjectedAgg {
                op,
                output_name,
                shard_sum_idx: shard_col_idx,
                shard_cnt_idx: None,
            });
            rewritten_items.push(trimmed.to_string());
            shard_col_idx += 1;
        } else {
            rewritten_items.push(trimmed.to_string());
            shard_col_idx += 1;
        }
    }

    if did_rewrite {
        let mut new_sql = String::with_capacity(sql.len() + 32);
        new_sql.push_str(&sql[..after_sel_start]);
        new_sql.push(' ');
        new_sql.push_str(&rewritten_items.join(", "));
        new_sql.push(' ');
        new_sql.push_str(sql[after_sel_start + from_rel..].trim_start());
        (Some(new_sql), aggs)
    } else {
        (None, aggs)
    }
}

fn find_top_level_from(s: &str) -> Option<usize> {
    let bytes = s.as_bytes();
    let mut depth = 0usize;
    let mut in_single = false;
    let mut i = 0usize;
    while i + 4 <= bytes.len() {
        let b = bytes[i];
        if in_single {
            if b == b'\'' {
                in_single = false;
            }
            i += 1;
            continue;
        }
        match b {
            b'\'' => in_single = true,
            b'(' => depth += 1,
            b')' => depth = depth.saturating_sub(1),
            _ if depth == 0 && bytes[i..i + 4].eq_ignore_ascii_case(b"FROM") => {
                let prev_ok = i == 0 || bytes[i - 1].is_ascii_whitespace();
                let next_ok = i + 4 == bytes.len() || bytes[i + 4].is_ascii_whitespace();
                if prev_ok && next_ok {
                    return Some(i);
                }
            }
            _ => {}
        }
        i += 1;
    }
    None
}

fn split_top_level_commas(s: &str) -> Vec<&str> {
    let mut out = Vec::new();
    let bytes = s.as_bytes();
    let mut depth = 0usize;
    let mut in_single = false;
    let mut start = 0usize;
    for (i, &b) in bytes.iter().enumerate() {
        if in_single {
            if b == b'\'' {
                in_single = false;
            }
            continue;
        }
        match b {
            b'\'' => in_single = true,
            b'(' => depth += 1,
            b')' => depth = depth.saturating_sub(1),
            b',' if depth == 0 => {
                out.push(&s[start..i]);
                start = i + 1;
            }
            _ => {}
        }
    }
    out.push(&s[start..]);
    out
}

fn split_alias(item: &str) -> (&str, Option<String>) {
    let lower = item.to_ascii_lowercase();
    if let Some(pos) = lower.rfind(" as ") {
        let alias = item[pos + 4..]
            .trim()
            .trim_matches('"')
            .to_ascii_lowercase();
        if !alias.is_empty() && !alias.contains('(') {
            return (item[..pos].trim(), Some(alias));
        }
    }
    (item, None)
}

fn detect_agg_op(lower_expr: &str) -> Option<(AggOp, &str)> {
    let open = lower_expr.find('(')?;
    let close = lower_expr.rfind(')')?;
    if close <= open {
        return None;
    }
    let fn_name = lower_expr[..open].trim();
    let inner = lower_expr[open + 1..close].trim();
    let op = match fn_name {
        "count" => AggOp::Count,
        "sum" => AggOp::Sum,
        "min" => AggOp::Min,
        "max" => AggOp::Max,
        "avg" => AggOp::Avg,
        "bool_and" | "every" => AggOp::BoolAnd,
        "bool_or" => AggOp::BoolOr,
        "string_agg" => AggOp::StringAgg,
        "array_agg" => AggOp::ArrayAgg,
        _ => return None,
    };
    Some((op, inner))
}

/// Output of a cross-shard scatter-gather merge.
#[derive(Debug, Clone)]
pub struct MergedQueryResult {
    pub columns: Vec<ColumnMeta>,
    pub rows: Vec<Vec<TextValue>>,
    pub notices: Vec<String>,
}

impl MergedQueryResult {
    /// Encode `RowDescription` ('T') alone (for Extended protocol `Describe`).
    pub fn encode_row_description(&self, result_formats: &[i16]) -> Vec<u8> {
        let ncols = self.columns.len();
        let mut rd = BytesMut::new();
        rd.put_u16(ncols as u16);
        for (idx, col) in self.columns.iter().enumerate() {
            let fmt = result_format(result_formats, idx);
            rd.extend_from_slice(col.name.as_bytes());
            rd.put_u8(0);
            rd.put_i32(0);
            rd.put_i16(0);
            rd.put_u32(col.type_oid);
            rd.put_i16(-1);
            rd.put_i32(-1);
            rd.put_i16(fmt);
        }
        Message::new(MessageType::RowDescription, rd)
            .encode()
            .to_vec()
    }

    /// Encode `NoticeResponse*` + `DataRow*` + `CommandComplete` without `RowDescription` or `ReadyForQuery`.
    /// An `ErrorResponse` instead if a column cannot be given in the format asked for.
    pub fn encode_execute_frames(&self, result_formats: &[i16]) -> Vec<u8> {
        let refused = |message: &str| {
            let fields = [
                ('S', "ERROR"),
                ('V', "ERROR"),
                ('C', "0A000"),
                ('M', message),
            ];
            let fields = fields.map(|(field, value): (char, &str)| (field, value.to_string()));
            let error = ErrorResponse {
                fields: fields.into(),
            };
            error.encode().encode().to_vec()
        };
        self.execute_frames(result_formats)
            .unwrap_or_else(|message| refused(&message))
    }

    /// [`Self::encode_execute_frames`], or why the client cannot have a column
    /// in the format it asked for: the shards answer in text, and not every
    /// type can be converted from that.
    pub(crate) fn execute_frames(&self, result_formats: &[i16]) -> Result<Vec<u8>, String> {
        let mut reply = Vec::with_capacity(256 + self.rows.len() * 64);
        for notice in &self.notices {
            let mut n = BytesMut::new();
            n.put_u8(b'S');
            n.extend_from_slice(b"NOTICE\0");
            n.put_u8(b'C');
            n.extend_from_slice(b"01000\0");
            n.put_u8(b'M');
            n.extend_from_slice(notice.as_bytes());
            n.put_u8(0);
            n.put_u8(0);
            reply.extend_from_slice(&Message::new(MessageType::NoticeResponse, n).encode());
        }
        for row in &self.rows {
            let mut dr = BytesMut::new();
            dr.put_u16(row.len() as u16);
            for (idx, cell) in row.iter().enumerate() {
                match cell {
                    TextValue::Null => dr.put_i32(-1),
                    TextValue::Text(s) if result_format(result_formats, idx) == 1 => {
                        let column = self.columns.get(idx);
                        let (name, oid) =
                            column.map_or(("", 25), |c| (c.name.as_str(), c.type_oid));
                        if !put_binary_cell(oid, s, &mut dr) {
                            return Err(format!(
                                "column \"{name}\" (type {oid}) of a read over several shards \
                                 cannot be returned in binary format: ask for text"
                            ));
                        }
                    }
                    TextValue::Text(s) => {
                        dr.put_i32(s.len() as i32);
                        dr.extend_from_slice(s.as_bytes());
                    }
                }
            }
            reply.extend_from_slice(&Message::new(MessageType::DataRow, dr).encode());
        }
        let mut cc = BytesMut::new();
        cc.extend_from_slice(format!("SELECT {}", self.rows.len()).as_bytes());
        cc.put_u8(0);
        reply.extend_from_slice(&Message::new(MessageType::CommandComplete, cc).encode());
        Ok(reply)
    }

    /// Encode the merged result as a full PG wire response (`NoticeResponse* + RowDescription + DataRow* + CommandComplete + ReadyForQuery`).
    pub fn encode_pg_wire(
        &self,
        result_formats: &[i16],
        include_rfq: bool,
        rfq_status: u8,
    ) -> Vec<u8> {
        let mut reply = self.encode_row_description(result_formats);
        reply.extend_from_slice(&self.encode_execute_frames(result_formats));
        if include_rfq {
            let mut rfq = BytesMut::with_capacity(1);
            rfq.put_u8(rfq_status);
            reply.extend_from_slice(&Message::new(MessageType::ReadyForQuery, rfq).encode());
        }
        reply
    }
}

/// The format asked for column `idx`: text if none is given, and a single one
/// counts for every column.
fn result_format(formats: &[i16], idx: usize) -> i16 {
    match formats {
        [] => 0,
        [all] => *all,
        each => each.get(idx).copied().unwrap_or(0),
    }
}

/// Append `text`, which is how PostgreSQL prints a value of type `oid`, in the
/// binary form of that type. `false`, with nothing appended, if that form is
/// not known here.
fn put_binary_cell(oid: u32, text: &str, out: &mut BytesMut) -> bool {
    fn put(value: Option<impl AsRef<[u8]>>, out: &mut BytesMut) -> bool {
        let Some(value) = value else {
            return false;
        };
        let value = value.as_ref();
        out.put_i32(value.len() as i32);
        out.extend_from_slice(value);
        true
    }
    match oid {
        16 => put(Some([u8::from(matches!(text, "t" | "true" | "1"))]), out),
        17 => put(text.strip_prefix("\\x").and_then(bytes_of_hex), out),
        20 => put(text.parse().ok().map(i64::to_be_bytes), out),
        21 => put(text.parse().ok().map(i16::to_be_bytes), out),
        23 => put(text.parse().ok().map(i32::to_be_bytes), out),
        26 => put(text.parse().ok().map(u32::to_be_bytes), out),
        700 => put(text.parse().ok().map(f32::to_be_bytes), out),
        701 => put(text.parse().ok().map(f64::to_be_bytes), out),
        2950 => put(text.parse().ok().map(uuid::Uuid::into_bytes), out),
        // jsonb: a version number, then the text.
        3802 => put(Some([b"\x01", text.as_bytes()].concat()), out),
        // The binary form of "char", name, text, json, xml, unknown, bpchar,
        // varchar, cstring and void is the text. So is that of an enum, for
        // which a type that is not built in is taken.
        18 | 19 | 25 | 114 | 142 | 705 | 1042 | 1043 | 2275 | 2278 | 16_384.. => {
            put(Some(text), out)
        }
        _ => false,
    }
}

fn bytes_of_hex(hex: &str) -> Option<Vec<u8>> {
    let digits = |pair| std::str::from_utf8(pair).ok();
    hex.as_bytes()
        .chunks(2)
        .map(|pair| u8::from_str_radix(digits(pair)?, 16).ok())
        .collect()
}

fn estimate_result_bytes(res: &QueryResult) -> usize {
    res.columns.iter().map(|c| c.name.len() + 32).sum::<usize>()
        + res
            .rows
            .iter()
            .map(|r| {
                r.iter()
                    .map(|c| match c {
                        TextValue::Null => 8,
                        TextValue::Text(s) => 16 + s.len(),
                    })
                    .sum::<usize>()
            })
            .sum::<usize>()
}

/// Merge shard `QueryResult` batches according to `plan`, enforcing `max_memory_bytes` (`53200`)
/// and `partial_policy`.
pub fn merge_shard_results(
    plan: &ScatterPlan,
    shard_outcomes: Vec<(String, Result<QueryResult, String>)>,
    partial_policy: PartialResultPolicy,
    max_memory_bytes: usize,
) -> Result<MergedQueryResult, (&'static str, String)> {
    let mut ok_results = Vec::with_capacity(shard_outcomes.len());
    let mut failed_shards = Vec::new();
    let mut mem_used = 0usize;

    for (shard_id, outcome) in shard_outcomes {
        match outcome {
            Ok(res) => {
                mem_used = mem_used.saturating_add(estimate_result_bytes(&res));
                if mem_used > max_memory_bytes {
                    return Err((
                        "53200",
                        format!(
                            "scatter-gather merge exceeded max_merge_memory_bytes ({mem_used} > {max_memory_bytes})"
                        ),
                    ));
                }
                ok_results.push(res);
            }
            Err(err) => failed_shards.push((shard_id, err)),
        }
    }

    if !failed_shards.is_empty() && partial_policy == PartialResultPolicy::Fail {
        let details = failed_shards
            .iter()
            .map(|(id, e)| format!("{id}: {e}"))
            .collect::<Vec<_>>()
            .join("; ");
        return Err(("08006", format!("scatter-gather shard failure: {details}")));
    }

    let notices = if failed_shards.is_empty() {
        Vec::new()
    } else {
        let ids: Vec<&str> = failed_shards.iter().map(|(id, _)| id.as_str()).collect();
        vec![format!(
            "partial results returned; missing shards: {}",
            ids.join(", ")
        )]
    };

    let Some(first_meta) = ok_results.first().map(|r| r.columns.clone()) else {
        return Ok(MergedQueryResult {
            columns: Vec::new(),
            rows: Vec::new(),
            notices,
        });
    };

    // Aggregate / GROUP BY merge path when aggregates are projected.
    if !plan.aggregates.is_empty() {
        return merge_aggregates(plan, &first_meta, &ok_results, notices, max_memory_bytes);
    }

    // Streaming merge / concatenated merge + DISTINCT + ORDER BY + OFFSET/LIMIT.
    let mut rows: Vec<Vec<TextValue>> = Vec::new();
    for res in ok_results {
        for r in res.rows {
            rows.push(r);
        }
    }

    if plan.distinct {
        let mut seen: HashSet<Vec<Option<String>>> = HashSet::with_capacity(rows.len());
        rows.retain(|r| {
            let key: Vec<Option<String>> = r
                .iter()
                .map(|c| match c {
                    TextValue::Null => None,
                    TextValue::Text(s) => Some(s.clone()),
                })
                .collect();
            seen.insert(key)
        });
    }

    if !plan.order_by.is_empty() {
        sort_rows(&mut rows, &first_meta, &plan.order_by);
    }

    let final_rows = apply_offset_limit(rows, plan.offset, plan.limit);
    Ok(MergedQueryResult {
        columns: first_meta,
        rows: final_rows,
        notices,
    })
}

fn merge_aggregates(
    plan: &ScatterPlan,
    shard_cols: &[ColumnMeta],
    results: &[QueryResult],
    notices: Vec<String>,
    max_memory_bytes: usize,
) -> Result<MergedQueryResult, (&'static str, String)> {
    // Reconstruct output columns (collapsing `__hdb_avg_sum_i` + `__hdb_avg_cnt_i` into `avg`).
    let mut out_cols = Vec::new();
    let mut is_avg_cnt_skip = HashSet::new();
    let agg_by_sum_idx: HashMap<usize, &ProjectedAgg> = plan
        .aggregates
        .iter()
        .map(|a| (a.shard_sum_idx, a))
        .collect();
    for a in &plan.aggregates {
        if let Some(cidx) = a.shard_cnt_idx {
            is_avg_cnt_skip.insert(cidx);
        }
    }
    let mut col_plan: Vec<(Option<&ProjectedAgg>, usize)> = Vec::new();
    for (idx, meta) in shard_cols.iter().enumerate() {
        if is_avg_cnt_skip.contains(&idx) {
            continue;
        }
        if let Some(agg) = agg_by_sum_idx.get(&idx) {
            let oid = if agg.op == AggOp::Avg {
                1700
            } else {
                meta.type_oid
            };
            out_cols.push(ColumnMeta {
                name: agg.output_name.clone(),
                type_oid: oid,
            });
            col_plan.push((Some(agg), idx));
        } else {
            out_cols.push(meta.clone());
            col_plan.push((None, idx));
        }
    }

    let group_col_indices: Vec<usize> = plan
        .group_by_cols
        .iter()
        .filter_map(|name| {
            shard_cols
                .iter()
                .position(|c| c.name.eq_ignore_ascii_case(name))
        })
        .collect();

    // Accumulator state per output column per group key.
    #[derive(Clone)]
    enum AggAcc {
        Pass(TextValue),
        Count(i64),
        Sum { val: f64, all_int: bool, seen: bool },
        Min(Option<TextValue>, u32),
        Max(Option<TextValue>, u32),
        Avg { sum: f64, count: i64 },
        BoolAnd(Option<bool>),
        BoolOr(Option<bool>),
        StringAgg(Vec<String>),
        ArrayAgg(Vec<String>),
    }

    let mut groups: BTreeMap<Vec<Option<String>>, Vec<AggAcc>> = BTreeMap::new();
    let mut row_mem = 0usize;

    for res in results {
        for row in &res.rows {
            let gkey: Vec<Option<String>> = group_col_indices
                .iter()
                .map(|&idx| match row.get(idx) {
                    Some(TextValue::Text(s)) => Some(s.clone()),
                    _ => None,
                })
                .collect();

            let entry = groups.entry(gkey).or_insert_with(|| {
                row_mem += 64;
                col_plan
                    .iter()
                    .map(|(maybe_agg, shard_idx)| match maybe_agg {
                        None => {
                            AggAcc::Pass(row.get(*shard_idx).cloned().unwrap_or(TextValue::Null))
                        }
                        Some(agg) => match agg.op {
                            AggOp::Count => AggAcc::Count(0),
                            AggOp::Sum => AggAcc::Sum {
                                val: 0.0,
                                all_int: true,
                                seen: false,
                            },
                            AggOp::Min => {
                                let oid =
                                    shard_cols.get(*shard_idx).map(|c| c.type_oid).unwrap_or(25);
                                AggAcc::Min(None, oid)
                            }
                            AggOp::Max => {
                                let oid =
                                    shard_cols.get(*shard_idx).map(|c| c.type_oid).unwrap_or(25);
                                AggAcc::Max(None, oid)
                            }
                            AggOp::Avg => AggAcc::Avg { sum: 0.0, count: 0 },
                            AggOp::BoolAnd => AggAcc::BoolAnd(None),
                            AggOp::BoolOr => AggAcc::BoolOr(None),
                            AggOp::StringAgg => AggAcc::StringAgg(Vec::new()),
                            AggOp::ArrayAgg => AggAcc::ArrayAgg(Vec::new()),
                        },
                    })
                    .collect()
            });

            if row_mem > max_memory_bytes {
                return Err((
                    "53200",
                    "scatter-gather aggregate exceeded memory cap".into(),
                ));
            }

            for (acc_idx, (maybe_agg, shard_idx)) in col_plan.iter().enumerate() {
                let Some(agg) = maybe_agg else {
                    continue;
                };
                let cell = row.get(*shard_idx).unwrap_or(&TextValue::Null);
                match &mut entry[acc_idx] {
                    AggAcc::Pass(_) => {}
                    AggAcc::Count(c) => {
                        if let TextValue::Text(s) = cell {
                            *c += s.parse::<i64>().unwrap_or(0);
                        }
                    }
                    AggAcc::Sum { val, all_int, seen } => {
                        if let TextValue::Text(s) = cell {
                            *seen = true;
                            if s.parse::<i64>().is_err() {
                                *all_int = false;
                            }
                            *val += s.parse::<f64>().unwrap_or(0.0);
                        }
                    }
                    AggAcc::Min(cur, oid) => {
                        if !matches!(cell, TextValue::Null) {
                            match cur {
                                None => *cur = Some(cell.clone()),
                                Some(existing) => {
                                    if cmp_cells(cell, existing, *oid) == std::cmp::Ordering::Less {
                                        *existing = cell.clone();
                                    }
                                }
                            }
                        }
                    }
                    AggAcc::Max(cur, oid) => {
                        if !matches!(cell, TextValue::Null) {
                            match cur {
                                None => *cur = Some(cell.clone()),
                                Some(existing) => {
                                    if cmp_cells(cell, existing, *oid)
                                        == std::cmp::Ordering::Greater
                                    {
                                        *existing = cell.clone();
                                    }
                                }
                            }
                        }
                    }
                    AggAcc::Avg { sum, count } => {
                        if let TextValue::Text(s) = cell {
                            *sum += s.parse::<f64>().unwrap_or(0.0);
                        }
                        if let Some(cnt_idx) = agg.shard_cnt_idx {
                            if let Some(TextValue::Text(cs)) = row.get(cnt_idx) {
                                *count += cs.parse::<i64>().unwrap_or(0);
                            }
                        }
                    }
                    AggAcc::BoolAnd(cur) => {
                        if let TextValue::Text(s) = cell {
                            let b = matches!(s.as_str(), "t" | "true" | "1");
                            *cur = Some(cur.map_or(b, |prev| prev && b));
                        }
                    }
                    AggAcc::BoolOr(cur) => {
                        if let TextValue::Text(s) = cell {
                            let b = matches!(s.as_str(), "t" | "true" | "1");
                            *cur = Some(cur.map_or(b, |prev| prev || b));
                        }
                    }
                    AggAcc::StringAgg(parts) => {
                        if let TextValue::Text(s) = cell {
                            if !s.is_empty() {
                                parts.push(s.clone());
                            }
                        }
                    }
                    AggAcc::ArrayAgg(parts) => {
                        if let TextValue::Text(s) = cell {
                            let inner = s.trim_start_matches('{').trim_end_matches('}');
                            if !inner.is_empty() {
                                parts.push(inner.to_string());
                            }
                        }
                    }
                }
            }
        }
    }

    // Handle empty input without GROUP BY -> PG still returns 1 aggregate row (`count = 0`, `sum = NULL`).
    let mut rows: Vec<Vec<TextValue>> = Vec::with_capacity(groups.len().max(1));
    if groups.is_empty() && plan.group_by_cols.is_empty() {
        let row = col_plan
            .iter()
            .map(|(maybe_agg, _)| match maybe_agg {
                Some(agg) if agg.op == AggOp::Count => TextValue::Text("0".to_string()),
                _ => TextValue::Null,
            })
            .collect();
        rows.push(row);
    } else {
        for (_, accs) in groups {
            let row: Vec<TextValue> = accs
                .into_iter()
                .map(|acc| match acc {
                    AggAcc::Pass(v) => v,
                    AggAcc::Count(c) => TextValue::Text(c.to_string()),
                    AggAcc::Sum { val, all_int, seen } => {
                        if !seen {
                            TextValue::Null
                        } else if all_int && val.fract() == 0.0 {
                            TextValue::Text(format!("{}", val as i64))
                        } else {
                            TextValue::Text(format!("{val}"))
                        }
                    }
                    AggAcc::Min(v, _) | AggAcc::Max(v, _) => v.unwrap_or(TextValue::Null),
                    AggAcc::Avg { sum, count } => {
                        if count <= 0 {
                            TextValue::Null
                        } else {
                            let avg = sum / (count as f64);
                            TextValue::Text(format!("{avg}"))
                        }
                    }
                    AggAcc::BoolAnd(b) | AggAcc::BoolOr(b) => match b {
                        None => TextValue::Null,
                        Some(true) => TextValue::Text("t".into()),
                        Some(false) => TextValue::Text("f".into()),
                    },
                    AggAcc::StringAgg(parts) => {
                        if parts.is_empty() {
                            TextValue::Null
                        } else {
                            TextValue::Text(parts.join(","))
                        }
                    }
                    AggAcc::ArrayAgg(parts) => {
                        if parts.is_empty() {
                            TextValue::Null
                        } else {
                            TextValue::Text(format!("{{{}}}", parts.join(",")))
                        }
                    }
                })
                .collect();
            rows.push(row);
        }
    }

    if let Some(having) = &plan.having {
        if let Some(col_idx) = out_cols
            .iter()
            .position(|c| c.name.eq_ignore_ascii_case(&having.col_name))
        {
            rows.retain(|r| match r.get(col_idx) {
                Some(TextValue::Text(s)) => {
                    if let Ok(v) = s.parse::<f64>() {
                        match having.op {
                            HavingCmp::Gt => v > having.threshold,
                            HavingCmp::Ge => v >= having.threshold,
                            HavingCmp::Lt => v < having.threshold,
                            HavingCmp::Le => v <= having.threshold,
                            HavingCmp::Eq => (v - having.threshold).abs() < 1e-12,
                            HavingCmp::Ne => (v - having.threshold).abs() >= 1e-12,
                        }
                    } else {
                        false
                    }
                }
                _ => false,
            });
        }
    }

    if !plan.order_by.is_empty() {
        sort_rows(&mut rows, &out_cols, &plan.order_by);
    }
    let final_rows = apply_offset_limit(rows, plan.offset, plan.limit);
    Ok(MergedQueryResult {
        columns: out_cols,
        rows: final_rows,
        notices,
    })
}

fn apply_offset_limit(
    rows: Vec<Vec<TextValue>>,
    offset: usize,
    limit: Option<usize>,
) -> Vec<Vec<TextValue>> {
    let iter = rows.into_iter().skip(offset);
    match limit {
        Some(lim) => iter.take(lim).collect(),
        None => iter.collect(),
    }
}

fn sort_rows(rows: &mut [Vec<TextValue>], cols: &[ColumnMeta], keys: &[SortKey]) {
    let resolved: Vec<(usize, u32, bool, bool)> = keys
        .iter()
        .filter_map(|k| {
            let idx = if let Some(pos1) = k.positional_1based {
                pos1.checked_sub(1).filter(|&i| i < cols.len())
            } else {
                cols.iter()
                    .position(|c| c.name.eq_ignore_ascii_case(&k.col_name))
            }?;
            let oid = cols[idx].type_oid;
            // PG default: ASC => NULLS LAST, DESC => NULLS FIRST.
            let nulls_first = k.nulls_first.unwrap_or(k.descending);
            Some((idx, oid, k.descending, nulls_first))
        })
        .collect();
    if resolved.is_empty() {
        return;
    }
    rows.sort_by(|a, b| {
        for &(idx, oid, desc, nulls_first) in &resolved {
            let ca = a.get(idx).unwrap_or(&TextValue::Null);
            let cb = b.get(idx).unwrap_or(&TextValue::Null);
            let ord = match (ca, cb) {
                (TextValue::Null, TextValue::Null) => std::cmp::Ordering::Equal,
                (TextValue::Null, _) => {
                    if nulls_first {
                        std::cmp::Ordering::Less
                    } else {
                        std::cmp::Ordering::Greater
                    }
                }
                (_, TextValue::Null) => {
                    if nulls_first {
                        std::cmp::Ordering::Greater
                    } else {
                        std::cmp::Ordering::Less
                    }
                }
                _ => {
                    let c = cmp_cells(ca, cb, oid);
                    if desc {
                        c.reverse()
                    } else {
                        c
                    }
                }
            };
            if ord != std::cmp::Ordering::Equal {
                return ord;
            }
        }
        std::cmp::Ordering::Equal
    });
}

fn cmp_cells(a: &TextValue, b: &TextValue, oid: u32) -> std::cmp::Ordering {
    let (TextValue::Text(sa), TextValue::Text(sb)) = (a, b) else {
        return std::cmp::Ordering::Equal;
    };
    match oid {
        20 | 21 | 23 | 26 => match (sa.parse::<i128>(), sb.parse::<i128>()) {
            (Ok(ia), Ok(ib)) => ia.cmp(&ib),
            _ => sa.cmp(sb),
        },
        700 | 701 | 1700 => match (sa.parse::<f64>(), sb.parse::<f64>()) {
            (Ok(fa), Ok(fb)) => fa.total_cmp(&fb),
            _ => sa.cmp(sb),
        },
        16 => {
            let ba = matches!(sa.as_str(), "t" | "true" | "1");
            let bb = matches!(sb.as_str(), "t" | "true" | "1");
            ba.cmp(&bb)
        }
        _ => sa.cmp(sb),
    }
}

/// Execute `plan.shard_sql` concurrently across `shard_configs` within `timeout_ms` and merge.
pub async fn execute_scatter_gather(
    plan: &ScatterPlan,
    shard_targets: Vec<(String, BackendConfig)>,
    timeout_ms: u64,
    partial_policy: PartialResultPolicy,
    max_memory_bytes: usize,
) -> Result<MergedQueryResult, (&'static str, String)> {
    let sql = plan.shard_sql.clone();
    let deadline = Duration::from_millis(timeout_ms.max(50));
    let mut join_set = tokio::task::JoinSet::new();

    for (shard_id, mut bcfg) in shard_targets {
        bcfg.query_timeout = deadline;
        bcfg.connect_timeout = deadline;
        let q = sql.clone();
        join_set.spawn(async move {
            let res = tokio::time::timeout(deadline, async {
                let mut cli = BackendClient::connect(&bcfg)
                    .await
                    .map_err(|e| e.to_string())?;
                let bounded = cli
                    .simple_query_bounded(&q, usize::MAX, max_memory_bytes)
                    .await
                    .map_err(|e| e.to_string())?;
                cli.close().await;
                if bounded.truncation.byte_limit_hit {
                    return Err("53200: shard result exceeded max_merge_memory_bytes".to_string());
                }
                Ok::<QueryResult, String>(bounded.result)
            })
            .await;
            let flat = match res {
                Ok(inner) => inner,
                Err(_) => Err(format!("scatter shard timeout after {timeout_ms}ms")),
            };
            (shard_id, flat)
        });
    }

    let mut outcomes = Vec::new();
    while let Some(joined) = join_set.join_next().await {
        if let Ok((id, res)) = joined {
            if let Err(ref msg) = res {
                if msg.starts_with("53200:") {
                    return Err(("53200", msg.clone()));
                }
            }
            outcomes.push((id, res));
        }
    }

    merge_shard_results(plan, outcomes, partial_policy, max_memory_bytes)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn meta(name: &str, oid: u32) -> ColumnMeta {
        ColumnMeta {
            name: name.into(),
            type_oid: oid,
        }
    }

    #[test]
    fn a_multibyte_select_list_is_read_like_an_ascii_one() {
        for (text, twin) in crate::protocol::multibyte_twins("SELECT a, b FROM t WHERE c = 1") {
            assert_eq!(
                find_top_level_from(&text),
                find_top_level_from(&twin),
                "{text}"
            );
        }
        assert_eq!(find_top_level_from("numéro FROM 表"), Some(8));
    }

    /// The shards answer in text: what a client wants in binary is converted,
    /// or the result is refused.
    #[test]
    fn a_binary_column_is_converted_or_refused() {
        let converted: &[(u32, &str, &[u8])] = &[
            (16, "t", &[1]),
            (17, "\\x00ff", &[0, 255]),
            (20, "-2", &(-2i64).to_be_bytes()),
            (21, "7", &7i16.to_be_bytes()),
            (23, "7", &7i32.to_be_bytes()),
            (26, "4000000000", &4_000_000_000u32.to_be_bytes()),
            (700, "1.5", &1.5f32.to_be_bytes()),
            (701, "-Infinity", &f64::NEG_INFINITY.to_be_bytes()),
            (1043, "é", "é".as_bytes()),
            (
                2950,
                "00000000-0000-0000-0000-0000000000ff",
                &255u128.to_be_bytes(),
            ),
            (3802, "{}", b"\x01{}"),
            (16_384, "an enum's label", b"an enum's label"),
        ];
        for (oid, text, binary) in converted {
            let mut cell = BytesMut::new();
            assert!(put_binary_cell(*oid, text, &mut cell), "{oid}");
            assert_eq!(cell[..4], (binary.len() as u32).to_be_bytes(), "{oid}");
            assert_eq!(&cell[4..], *binary, "{oid}");
        }
        // numeric, date, timestamp, int4[], and bytea in its escape format.
        let refused = [
            (1700, "12.5"),
            (1082, "2026-12-24"),
            (1114, "2026-12-24 00:00:00"),
            (1007, "{1}"),
            (17, "a\\000"),
        ];
        for (oid, text) in refused {
            let result = MergedQueryResult {
                columns: vec![meta("a", 23), meta("b", oid)],
                rows: vec![vec![
                    TextValue::Text("1".into()),
                    TextValue::Text(text.into()),
                ]],
                notices: Vec::new(),
            };
            let error = result.execute_frames(&[1, 1]).unwrap_err();
            assert!(error.contains("column \"b\""), "{error}");
            assert_eq!(result.encode_execute_frames(&[1])[0], b'E', "{oid}");
            assert!(result.execute_frames(&[1, 0]).is_ok(), "{oid}");
            assert!(result.execute_frames(&[]).is_ok(), "{oid}");
        }
    }

    #[test]
    fn merge_order_limit_offset_distinct_avg_group_having() {
        // 1. ORDER BY + OFFSET + LIMIT + DISTINCT
        let plan = ScatterPlan::compile(
            "SELECT DISTINCT customer_id, total FROM orders ORDER BY total DESC, customer_id ASC LIMIT 2 OFFSET 1",
        );
        assert!(plan.distinct);
        assert!(plan.shard_sql.contains("LIMIT 3"));
        assert!(!plan.shard_sql.contains("OFFSET 1"));
        let cols = vec![meta("customer_id", 23), meta("total", 23)];
        let s0 = QueryResult {
            columns: cols.clone(),
            rows: vec![
                vec![TextValue::Text("1".into()), TextValue::Text("100".into())],
                vec![TextValue::Text("2".into()), TextValue::Text("50".into())],
            ],
            command_tag: "SELECT 2".into(),
        };
        let s1 = QueryResult {
            columns: cols,
            rows: vec![
                vec![TextValue::Text("1".into()), TextValue::Text("100".into())], // duplicate
                vec![TextValue::Text("3".into()), TextValue::Text("200".into())],
            ],
            command_tag: "SELECT 2".into(),
        };
        let merged = merge_shard_results(
            &plan,
            vec![("s0".into(), Ok(s0)), ("s1".into(), Ok(s1))],
            PartialResultPolicy::Fail,
            1024 * 1024,
        )
        .unwrap();
        // Distinct ordered desc by total: (3,200), (1,100), (2,50) -> offset 1 limit 2 -> (1,100), (2,50)
        assert_eq!(merged.rows.len(), 2);
        assert_eq!(merged.rows[0][0], TextValue::Text("1".into()));
        assert_eq!(merged.rows[1][0], TextValue::Text("2".into()));

        // 2. AVG rewrite + GROUP BY + HAVING
        let avg_plan = ScatterPlan::compile(
            "SELECT region, AVG(amount) AS avg_amt, COUNT(*) AS cnt FROM orders GROUP BY region HAVING cnt > 2",
        );
        assert!(
            avg_plan.shard_sql.contains("__hdb_avg_sum_1"),
            "{}",
            avg_plan.shard_sql
        );
        assert!(
            avg_plan.shard_sql.contains("__hdb_avg_cnt_1"),
            "{}",
            avg_plan.shard_sql
        );
        let acols = vec![
            meta("region", 25),
            meta("__hdb_avg_sum_1", 1700),
            meta("__hdb_avg_cnt_1", 20),
            meta("cnt", 20),
        ];
        let a0 = QueryResult {
            columns: acols.clone(),
            rows: vec![
                vec![
                    TextValue::Text("eu".into()),
                    TextValue::Text("100".into()),
                    TextValue::Text("2".into()),
                    TextValue::Text("2".into()),
                ],
                vec![
                    TextValue::Text("us".into()),
                    TextValue::Text("50".into()),
                    TextValue::Text("1".into()),
                    TextValue::Text("1".into()),
                ],
            ],
            command_tag: "SELECT 2".into(),
        };
        let a1 = QueryResult {
            columns: acols,
            rows: vec![vec![
                TextValue::Text("eu".into()),
                TextValue::Text("200".into()),
                TextValue::Text("2".into()),
                TextValue::Text("2".into()),
            ]],
            command_tag: "SELECT 1".into(),
        };
        let amerged = merge_shard_results(
            &avg_plan,
            vec![("s0".into(), Ok(a0)), ("s1".into(), Ok(a1))],
            PartialResultPolicy::Fail,
            1024 * 1024,
        )
        .unwrap();
        assert_eq!(amerged.rows.len(), 1);
        assert_eq!(amerged.rows[0][0], TextValue::Text("eu".into()));
        assert_eq!(amerged.rows[0][1], TextValue::Text("75".into()));
        assert_eq!(amerged.rows[0][2], TextValue::Text("4".into()));

        // 3. Memory budget overflow -> SQLSTATE 53200
        let err = merge_shard_results(
            &plan,
            vec![(
                "s0".into(),
                Ok(QueryResult {
                    columns: vec![meta("x", 25)],
                    rows: vec![vec![TextValue::Text("abcdef".into())]],
                    command_tag: "SELECT 1".into(),
                }),
            )],
            PartialResultPolicy::Fail,
            10,
        )
        .unwrap_err();
        assert_eq!(err.0, "53200");

        // 4. Partial policy Warn emits NOTICE
        let warn_merged = merge_shard_results(
            &ScatterPlan::compile("SELECT id FROM orders"),
            vec![
                (
                    "s0".into(),
                    Ok(QueryResult {
                        columns: vec![meta("id", 23)],
                        rows: vec![vec![TextValue::Text("1".into())]],
                        command_tag: "SELECT 1".into(),
                    }),
                ),
                ("s1".into(), Err("timeout".into())),
            ],
            PartialResultPolicy::Warn,
            1024 * 1024,
        )
        .unwrap();
        assert_eq!(warn_merged.notices.len(), 1);
        assert!(warn_merged.notices[0].contains("s1"));
    }
}
