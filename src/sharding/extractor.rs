//! SQL and Extended-Protocol (`Parse`/`Bind`) shard key extractor, plan cache,
//! colocation enforcement, keyless-write policy, and `EXPLAIN SHARD` (`PX-W09` `S1`).

#[cfg(test)]
use crate::config::ShardKeyColumn;
use crate::config::{KeyFamily, KeylessWritePolicy, ShardFunction, TableShardClass};
use crate::sql_lex::{Piece, Pieces};
use dashmap::DashMap;
use serde::Serialize;
use std::collections::{BTreeSet, HashMap};

use super::hash::{hdb_slot_v1, parse_datum_for_family, pg_hash_slot, KeyDatum};
use super::map::{extract_schema_name, normalize_ident, ShardMapSnapshot, TablePlacement};

const PLAN_CACHE_CAP: usize = 4096;

/// Machine-readable reason explaining every shard routing decision (`EXPLAIN SHARD` & metrics).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum RouteReason {
    KeyFoundSql,
    KeyFoundBind,
    HintOverride,
    GucOverride,
    ReferenceLocalRead,
    ReferenceBroadcast,
    LocalTable,
    ScatterRead,
    FanOutWrite,
    DdlFanOut,
    CopySplit,
    MultiRowInsertSplit,
    RefusedKeylessWrite,
    RefusedNonColocatedJoin,
    RefusedResidency,
    UnconfiguredPassthrough,
}

impl RouteReason {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::KeyFoundSql => "key_found_sql",
            Self::KeyFoundBind => "key_found_bind",
            Self::HintOverride => "hint_override",
            Self::GucOverride => "guc_override",
            Self::ReferenceLocalRead => "reference_local_read",
            Self::ReferenceBroadcast => "reference_broadcast",
            Self::LocalTable => "local_table",
            Self::ScatterRead => "scatter_read",
            Self::FanOutWrite => "fan_out_write",
            Self::DdlFanOut => "ddl_fan_out",
            Self::CopySplit => "copy_split",
            Self::MultiRowInsertSplit => "multi_row_insert_split",
            Self::RefusedKeylessWrite => "refused_keyless_write",
            Self::RefusedNonColocatedJoin => "refused_non_colocated_join",
            Self::RefusedResidency => "refused_residency",
            Self::UnconfiguredPassthrough => "unconfigured_passthrough",
        }
    }
}

/// High-level SQL verb for routing decisions.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StmtKind {
    Select,
    Insert,
    Update,
    Delete,
    CopyFrom,
    Ddl,
    Control,
}

/// Extracted bound parameter from PostgreSQL `Bind` wire payload.
#[derive(Debug, Clone)]
pub enum BindValue {
    Null,
    Text(String),
    Binary { oid: Option<u32>, bytes: Vec<u8> },
}

impl BindValue {
    pub fn to_datum(&self, family: KeyFamily) -> Result<KeyDatum, String> {
        match self {
            Self::Null => Ok(KeyDatum::Null),
            Self::Text(s) => parse_datum_for_family(family, s).map_err(|e| e.to_string()),
            Self::Binary { oid, bytes } => match family {
                KeyFamily::Auto => match *oid {
                    Some(16) => self.to_datum(KeyFamily::Boolean),
                    Some(20 | 21 | 23) => self.to_datum(KeyFamily::Integer),
                    Some(700 | 701) => self.to_datum(KeyFamily::Float),
                    Some(2950) => self.to_datum(KeyFamily::Uuid),
                    Some(1082) => self.to_datum(KeyFamily::Date),
                    Some(1114 | 1184) => self.to_datum(KeyFamily::Timestamp),
                    Some(1083) => self.to_datum(KeyFamily::Time),
                    Some(17) => self.to_datum(KeyFamily::Bytes),
                    Some(19 | 25 | 1042 | 1043) => self.to_datum(KeyFamily::Text),
                    _ => {
                        if !bytes.contains(&0) {
                            if let Ok(s) = std::str::from_utf8(bytes) {
                                return parse_datum_for_family(KeyFamily::Auto, s)
                                    .map_err(|e| e.to_string());
                            }
                        }
                        if matches!(bytes.len(), 2 | 4 | 8) {
                            self.to_datum(KeyFamily::Integer)
                        } else {
                            Ok(KeyDatum::Bytes(bytes.clone()))
                        }
                    }
                },
                KeyFamily::Boolean => {
                    let b = *bytes.first().ok_or("empty bool binary param")? != 0;
                    Ok(KeyDatum::Bool(b))
                }
                KeyFamily::Integer => match bytes.len() {
                    2 => Ok(KeyDatum::Int2(i16::from_be_bytes(
                        bytes[..2].try_into().unwrap(),
                    ))),
                    4 => Ok(KeyDatum::Int4(i32::from_be_bytes(
                        bytes[..4].try_into().unwrap(),
                    ))),
                    8 => Ok(KeyDatum::Int8(i64::from_be_bytes(
                        bytes[..8].try_into().unwrap(),
                    ))),
                    other => Err(format!("unexpected binary integer width {other}")),
                },
                KeyFamily::Float => match bytes.len() {
                    4 => Ok(KeyDatum::Float8(
                        f32::from_be_bytes(bytes[..4].try_into().unwrap()) as f64,
                    )),
                    8 => Ok(KeyDatum::Float8(f64::from_be_bytes(
                        bytes[..8].try_into().unwrap(),
                    ))),
                    other => Err(format!("unexpected binary float width {other}")),
                },
                KeyFamily::Text => {
                    let s = std::str::from_utf8(bytes).map_err(|e| e.to_string())?;
                    Ok(KeyDatum::Text {
                        value: s.to_string(),
                        char_trimmed: false,
                    })
                }
                KeyFamily::Bytes => Ok(KeyDatum::Bytes(bytes.clone())),
                KeyFamily::Uuid => {
                    if bytes.len() != 16 {
                        return Err(format!("expected 16-byte binary uuid, got {}", bytes.len()));
                    }
                    let mut arr = [0u8; 16];
                    arr.copy_from_slice(bytes);
                    Ok(KeyDatum::Uuid(arr))
                }
                KeyFamily::Date => {
                    if bytes.len() != 4 {
                        return Err(format!("expected 4-byte binary date, got {}", bytes.len()));
                    }
                    // PG binary date is days since 2000-01-01 (proleptic day 730120).
                    let pg_days = i32::from_be_bytes(bytes[..4].try_into().unwrap());
                    Ok(KeyDatum::Date(pg_days + 730_120))
                }
                KeyFamily::Timestamp => {
                    if bytes.len() != 8 {
                        return Err(format!(
                            "expected 8-byte binary timestamp, got {}",
                            bytes.len()
                        ));
                    }
                    // PG binary timestamp is microseconds since 2000-01-01.
                    const UNIX_TO_PG_US: i64 = 946_684_800_000_000;
                    let pg_us = i64::from_be_bytes(bytes[..8].try_into().unwrap());
                    Ok(KeyDatum::TimestampMicros(pg_us + UNIX_TO_PG_US))
                }
                KeyFamily::Time => {
                    if bytes.len() != 8 {
                        return Err(format!("expected 8-byte binary time, got {}", bytes.len()));
                    }
                    let us = i64::from_be_bytes(bytes[..8].try_into().unwrap());
                    Ok(KeyDatum::TimeMicros(us))
                }
                KeyFamily::Numeric => Err("binary numeric parameter requires text framing".into()),
                KeyFamily::Null => Ok(KeyDatum::Null),
            },
        }
    }
}

/// Parse PG `Parse` message body -> `(stmt_name, sql, declared_type_oids)`.
pub fn parse_pg_parse_payload(payload: &[u8]) -> Option<(&str, &str, Vec<u32>)> {
    let n1 = payload.iter().position(|&b| b == 0)?;
    let stmt_name = std::str::from_utf8(&payload[..n1]).ok()?;
    let after_name = &payload[n1 + 1..];
    let n2 = after_name.iter().position(|&b| b == 0)?;
    let sql = std::str::from_utf8(&after_name[..n2]).ok()?;
    let rest = &after_name[n2 + 1..];
    if rest.len() < 2 {
        return Some((stmt_name, sql, Vec::new()));
    }
    let count = i16::from_be_bytes(rest[..2].try_into().ok()?).max(0) as usize;
    let mut oids = Vec::with_capacity(count);
    for idx in 0..count {
        let off = 2 + idx * 4;
        if off + 4 <= rest.len() {
            oids.push(u32::from_be_bytes(rest[off..off + 4].try_into().ok()?));
        }
    }
    Some((stmt_name, sql, oids))
}

/// Parse PG `Bind` message body -> `(portal, stmt_name, params)`.
pub fn parse_pg_bind_payload(
    payload: &[u8],
    param_oids: &[u32],
) -> Option<(String, String, Vec<BindValue>)> {
    let p_end = payload.iter().position(|&b| b == 0)?;
    let portal = std::str::from_utf8(&payload[..p_end]).ok()?.to_string();
    let rest = &payload[p_end + 1..];
    let s_end = rest.iter().position(|&b| b == 0)?;
    let stmt = std::str::from_utf8(&rest[..s_end]).ok()?.to_string();
    let mut cur = &rest[s_end + 1..];
    if cur.len() < 2 {
        return None;
    }
    let fmt_count = i16::from_be_bytes(cur[..2].try_into().ok()?).max(0) as usize;
    cur = &cur[2..];
    if cur.len() < fmt_count * 2 + 2 {
        return None;
    }
    let mut fmts = Vec::with_capacity(fmt_count);
    for _ in 0..fmt_count {
        fmts.push(i16::from_be_bytes(cur[..2].try_into().ok()?));
        cur = &cur[2..];
    }
    let val_count = i16::from_be_bytes(cur[..2].try_into().ok()?).max(0) as usize;
    cur = &cur[2..];
    let mut vals = Vec::with_capacity(val_count);
    for idx in 0..val_count {
        if cur.len() < 4 {
            return None;
        }
        let len = i32::from_be_bytes(cur[..4].try_into().ok()?);
        cur = &cur[4..];
        if len < 0 {
            vals.push(BindValue::Null);
            continue;
        }
        let ulen = len as usize;
        if cur.len() < ulen {
            return None;
        }
        let raw = &cur[..ulen];
        cur = &cur[ulen..];
        let fmt = if fmts.is_empty() {
            0
        } else if fmts.len() == 1 {
            fmts[0]
        } else {
            fmts.get(idx).copied().unwrap_or(0)
        };
        if fmt == 1 {
            vals.push(BindValue::Binary {
                oid: param_oids.get(idx).copied(),
                bytes: raw.to_vec(),
            });
        } else {
            vals.push(BindValue::Text(String::from_utf8_lossy(raw).to_string()));
        }
    }
    Some((portal, stmt, vals))
}

/// Extract trailing result-column format codes (`0` = text, `1` = binary) from PG `Bind` payload.
pub fn parse_pg_bind_result_formats(payload: &[u8]) -> Vec<i16> {
    let Some(p_end) = payload.iter().position(|&b| b == 0) else {
        return Vec::new();
    };
    let rest = &payload[p_end + 1..];
    let Some(s_end) = rest.iter().position(|&b| b == 0) else {
        return Vec::new();
    };
    let mut cur = &rest[s_end + 1..];
    if cur.len() < 2 {
        return Vec::new();
    }
    let fmt_count = i16::from_be_bytes(cur[..2].try_into().unwrap_or([0, 0])).max(0) as usize;
    cur = &cur[2..];
    if cur.len() < fmt_count * 2 + 2 {
        return Vec::new();
    }
    cur = &cur[fmt_count * 2..];
    let val_count = i16::from_be_bytes(cur[..2].try_into().unwrap_or([0, 0])).max(0) as usize;
    cur = &cur[2..];
    for _ in 0..val_count {
        if cur.len() < 4 {
            return Vec::new();
        }
        let len = i32::from_be_bytes(cur[..4].try_into().unwrap_or([u8::MAX; 4]));
        cur = &cur[4..];
        if len >= 0 {
            let ulen = len as usize;
            if cur.len() < ulen {
                return Vec::new();
            }
            cur = &cur[ulen..];
        }
    }
    if cur.len() < 2 {
        return Vec::new();
    }
    let rf_count = i16::from_be_bytes(cur[..2].try_into().unwrap_or([0, 0])).max(0) as usize;
    cur = &cur[2..];
    let mut out = Vec::with_capacity(rf_count);
    for idx in 0..rf_count {
        if let Some(chunk) = cur.get(idx * 2..idx * 2 + 2) {
            out.push(i16::from_be_bytes([chunk[0], chunk[1]]));
        }
    }
    out
}

/// Safely inline `$1..$N` bound parameter literals into SQL outside quoted strings/comments
/// (used for Extended-protocol scatter-gather and fan-out execution).
pub fn substitute_pg_binds(sql: &str, binds: &[BindValue]) -> String {
    substitute_pg_binds_typed(sql, binds, &[])
}

/// Safely inline `$1..$N` bound parameter literals into SQL outside quoted strings/comments,
/// preserving numeric/boolean unquoted literals when parameter OIDs or arithmetic/LIMIT/OFFSET
/// SQL context indicate numeric operands (`P0-2`).
pub fn substitute_pg_binds_typed(sql: &str, binds: &[BindValue], param_oids: &[u32]) -> String {
    if binds.is_empty() {
        return sql.to_string();
    }
    let mut out = String::with_capacity(sql.len() + binds.len() * 8);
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
        if b[i] == b'-' && b.get(i + 1) == Some(&b'-') {
            while i < b.len() && !matches!(b[i], b'\n' | b'\r') {
                let ch = sql[i..].chars().next().unwrap_or('\0');
                out.push(ch);
                i += ch.len_utf8();
            }
            continue;
        }
        if b[i] == b'/' && b.get(i + 1) == Some(&b'*') {
            out.push_str("/*");
            i += 2;
            while i < b.len() {
                if b[i] == b'*' && b.get(i + 1) == Some(&b'/') {
                    out.push_str("*/");
                    i += 2;
                    break;
                }
                let ch = sql[i..].chars().next().unwrap_or('\0');
                out.push(ch);
                i += ch.len_utf8();
            }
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
                        let oid = param_oids.get(idx1 - 1).copied().filter(|&o| o != 0);
                        let numeric_ctx = preceding_numeric_context(&out);
                        out.push_str(&format_bind_literal_typed(
                            &binds[idx1 - 1],
                            oid,
                            numeric_ctx,
                        ));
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
    out
}

fn preceding_numeric_context(prefix: &str) -> bool {
    let trimmed = prefix.trim_end();
    if trimmed.is_empty() {
        return false;
    }
    if trimmed.ends_with("->") || trimmed.ends_with("->>") {
        return false;
    }
    if trimmed.ends_with(['+', '-', '*', '/', '%']) {
        return true;
    }
    let last_word = trimmed
        .rsplit(|c: char| c.is_ascii() && !(c.is_ascii_alphanumeric() || c == '_'))
        .next()
        .unwrap_or(trimmed);
    last_word.eq_ignore_ascii_case("LIMIT") || last_word.eq_ignore_ascii_case("OFFSET")
}

fn is_strict_numeric_literal(s: &str) -> bool {
    let t = s.trim();
    if t.is_empty() {
        return false;
    }
    let mut chars = t.as_bytes();
    if matches!(chars.first(), Some(b'+' | b'-')) {
        chars = &chars[1..];
    }
    if chars.is_empty() {
        return false;
    }
    let mut seen_digit = false;
    let mut seen_dot = false;
    let mut i = 0usize;
    while i < chars.len() {
        match chars[i] {
            b'0'..=b'9' => seen_digit = true,
            b'.' if !seen_dot => seen_dot = true,
            b'e' | b'E' if seen_digit => {
                i += 1;
                if matches!(chars.get(i), Some(b'+' | b'-')) {
                    i += 1;
                }
                return i < chars.len() && chars[i..].iter().all(|c| c.is_ascii_digit());
            }
            _ => return false,
        }
        i += 1;
    }
    seen_digit
}

fn format_bind_literal_typed(val: &BindValue, param_oid: Option<u32>, numeric_ctx: bool) -> String {
    match val {
        BindValue::Null => "NULL".to_string(),
        BindValue::Text(s) => {
            let trimmed = s.trim();
            let oid_numeric = matches!(param_oid, Some(20 | 21 | 23 | 26 | 700 | 701 | 1700));
            if (oid_numeric || (param_oid.is_none() && numeric_ctx))
                && is_strict_numeric_literal(trimmed)
            {
                return trimmed.to_string();
            }
            if param_oid == Some(16) {
                match trimmed.to_ascii_lowercase().as_str() {
                    "t" | "true" | "1" | "yes" | "y" | "on" => return "TRUE".to_string(),
                    "f" | "false" | "0" | "no" | "n" | "off" => return "FALSE".to_string(),
                    _ => {}
                }
            }
            format!("'{}'", s.replace('\'', "''"))
        }
        BindValue::Binary { oid, bytes } => match (*oid).or(param_oid) {
            Some(21) if bytes.len() == 2 => i16::from_be_bytes([bytes[0], bytes[1]]).to_string(),
            Some(23) if bytes.len() == 4 => {
                i32::from_be_bytes(bytes[..4].try_into().unwrap_or([0; 4])).to_string()
            }
            Some(20) if bytes.len() == 8 => {
                i64::from_be_bytes(bytes[..8].try_into().unwrap_or([0; 8])).to_string()
            }
            Some(700) if bytes.len() == 4 => {
                let v = f32::from_be_bytes(bytes[..4].try_into().unwrap_or([0; 4]));
                if v.is_finite() {
                    v.to_string()
                } else {
                    format!("'{v}'")
                }
            }
            Some(701) if bytes.len() == 8 => {
                let v = f64::from_be_bytes(bytes[..8].try_into().unwrap_or([0; 8]));
                if v.is_finite() {
                    v.to_string()
                } else {
                    format!("'{v}'")
                }
            }
            Some(16) if bytes.len() == 1 => {
                if bytes[0] != 0 { "TRUE" } else { "FALSE" }.to_string()
            }
            Some(2950) if bytes.len() == 16 => {
                format!(
                    "'{:02x}{:02x}{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}{:02x}{:02x}{:02x}{:02x}'::uuid",
                    bytes[0], bytes[1], bytes[2], bytes[3],
                    bytes[4], bytes[5], bytes[6], bytes[7],
                    bytes[8], bytes[9], bytes[10], bytes[11],
                    bytes[12], bytes[13], bytes[14], bytes[15]
                )
            }
            _ => {
                let mut hex = String::with_capacity(bytes.len() * 2 + 8);
                hex.push_str("'\\x");
                for byte in bytes {
                    use std::fmt::Write as _;
                    let _ = write!(hex, "{byte:02x}");
                }
                hex.push('\'');
                hex
            }
        },
    }
}

/// Value extracted for one predicate/insert item: either a SQL literal or a `$n` placeholder.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ExtractedExpr {
    Null,
    Literal(String),
    Param(usize), // 1-based `$n`
}

impl ExtractedExpr {
    fn resolve(&self, family: KeyFamily, binds: &[BindValue]) -> Result<KeyDatum, String> {
        match self {
            Self::Null => Ok(KeyDatum::Null),
            Self::Literal(raw) => parse_datum_for_family(family, raw).map_err(|e| e.to_string()),
            Self::Param(idx) => {
                let bv = binds
                    .get(idx.saturating_sub(1))
                    .ok_or_else(|| format!("missing bind parameter ${idx}"))?;
                bv.to_datum(family)
            }
        }
    }

    fn resolve_raw(&self, binds: &[BindValue]) -> Option<String> {
        match self {
            Self::Null => None,
            Self::Literal(raw) => Some(raw.clone()),
            Self::Param(idx) => match binds.get(idx.saturating_sub(1))? {
                BindValue::Null => None,
                BindValue::Text(s) => Some(s.clone()),
                BindValue::Binary { bytes, .. } => {
                    if bytes.len() == 8 {
                        Some(i64::from_be_bytes(bytes[..8].try_into().ok()?).to_string())
                    } else if bytes.len() == 4 {
                        Some(i32::from_be_bytes(bytes[..4].try_into().ok()?).to_string())
                    } else {
                        std::str::from_utf8(bytes).ok().map(str::to_string)
                    }
                }
            },
        }
    }
}

/// Resolved routing action for a SQL / Extended statement.
#[derive(Debug, Clone)]
pub enum RoutePlan {
    /// Target a single shard (`shard_idx`), with optional computed slot and primary/read node address.
    SingleShard {
        shard_idx: usize,
        shard_id: String,
        target_addr: String,
        slot: Option<u16>,
        reason: RouteReason,
        table: Option<String>,
        is_write: bool,
        set_broadcaster_guc: bool,
    },
    /// Scatter-gather `SELECT` across a subset or all shards, merged by `merge.rs`.
    ScatterRead {
        shard_indices: Vec<usize>,
        reason: RouteReason,
        table: Option<String>,
    },
    /// Multi-row `INSERT` whose tuples target multiple distinct shards.
    MultiRowInsertSplit {
        table: String,
        insert_prefix: String,
        per_shard_rows: HashMap<usize, Vec<(usize, String)>>,
        reason: RouteReason,
    },
    /// `COPY table [(cols)] FROM STDIN ...` requiring per-row splitting across shards.
    CopySplit {
        table: String,
        columns: Vec<String>,
        delimiter: char,
        is_csv: bool,
        has_header: bool,
        reason: RouteReason,
    },
    /// Reference-table write or opted-in fan-out write across all shards.
    BroadcastWrite {
        shard_indices: Vec<usize>,
        reason: RouteReason,
        table: Option<String>,
        set_broadcaster_guc: bool,
    },
    /// Schema-level DDL fanned out across all shards (optionally under 2PC).
    DdlFanOut {
        shard_indices: Vec<usize>,
        tables: Vec<String>,
        reason: RouteReason,
    },
    /// Statement refused before touching any backend (`0A000` / `22003` / `22023`).
    Refuse {
        sqlstate: &'static str,
        message: String,
        reason: RouteReason,
    },
    /// No sharding table matched / control query -> standard proxy routing path.
    Passthrough,
}

impl RoutePlan {
    pub fn reason(&self) -> RouteReason {
        match self {
            Self::SingleShard { reason, .. }
            | Self::ScatterRead { reason, .. }
            | Self::MultiRowInsertSplit { reason, .. }
            | Self::CopySplit { reason, .. }
            | Self::BroadcastWrite { reason, .. }
            | Self::DdlFanOut { reason, .. }
            | Self::Refuse { reason, .. } => *reason,
            Self::Passthrough => RouteReason::UnconfiguredPassthrough,
        }
    }
}

#[derive(Debug, Clone)]
enum Tok<'a> {
    Word(&'a str),
    Ident(&'a str),
    Str(&'a str),
    Num(&'a str),
    Sym(&'a str),
}

impl<'a> Tok<'a> {
    fn as_ident(&self) -> Option<String> {
        match self {
            Self::Word(w) => Some(w.to_ascii_lowercase()),
            Self::Ident(i) => Some(i.trim_matches('"').to_ascii_lowercase()),
            _ => None,
        }
    }

    fn is_kw(&self, kw: &str) -> bool {
        matches!(self, Self::Word(w) if w.eq_ignore_ascii_case(kw))
    }

    fn as_expr(&self) -> Option<ExtractedExpr> {
        match self {
            Self::Word(w) if w.eq_ignore_ascii_case("NULL") => Some(ExtractedExpr::Null),
            Self::Word(w) if w.eq_ignore_ascii_case("TRUE") || w.eq_ignore_ascii_case("FALSE") => {
                Some(ExtractedExpr::Literal(w.to_ascii_lowercase()))
            }
            Self::Word(w) => {
                if let Some(rest) = w.strip_prefix('$') {
                    if let Ok(idx) = rest.parse::<usize>() {
                        if idx >= 1 {
                            return Some(ExtractedExpr::Param(idx));
                        }
                    }
                }
                None
            }
            Self::Str(s) => Some(ExtractedExpr::Literal(unquote_sql_str(s))),
            Self::Num(n) => Some(ExtractedExpr::Literal((*n).to_string())),
            _ => None,
        }
    }
}

fn unquote_sql_str(s: &str) -> String {
    if s.len() >= 2 && s.starts_with('\'') && s.ends_with('\'') {
        s[1..s.len() - 1].replace("''", "'")
    } else {
        s.to_string()
    }
}

fn tokenize_sql<'a>(sql: &'a str) -> (Vec<Tok<'a>>, Option<String>) {
    let mut toks = Vec::with_capacity(32);
    let mut shard_hint = None;
    let mut i = 0usize;
    let pieces = Pieces::new(sql);
    for (start, piece) in pieces {
        let len = match piece {
            Piece::Space(t)
            | Piece::Comment(t)
            | Piece::Text(t)
            | Piece::Ident(t)
            | Piece::Str(t)
            | Piece::Dollar(t, _)
            | Piece::Number(t)
            | Piece::Rest(t) => t.len(),
        };
        match piece {
            Piece::Space(_) => {}
            Piece::Comment(c) => {
                if shard_hint.is_none() {
                    if let Some(h) = parse_shard_comment_hint(c) {
                        shard_hint = Some(h);
                    }
                }
            }
            Piece::Text(t) => {
                if (t.starts_with('$') && t[1..].bytes().all(|b| b.is_ascii_digit()) && t.len() > 1)
                    || t.bytes()
                        .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'$')
                {
                    toks.push(Tok::Word(t));
                } else {
                    toks.push(Tok::Sym(t));
                }
            }
            Piece::Ident(id) => toks.push(Tok::Ident(id)),
            Piece::Str(s) => toks.push(Tok::Str(s)),
            Piece::Dollar(d, delim_len) => {
                let inner = if d.len() >= 2 * delim_len {
                    &d[delim_len..d.len() - delim_len]
                } else {
                    d
                };
                toks.push(Tok::Str(inner));
            }
            Piece::Number(n) => {
                // Fold unary minus right before a number literal into `Num` when preceded by `=`, `(`, `,`, `IN`, or `VALUES`.
                let folded_neg = if matches!(toks.last(), Some(Tok::Sym("-")))
                    && !matches!(
                        toks.get(toks.len().saturating_sub(2)),
                        Some(Tok::Word(_) | Tok::Ident(_) | Tok::Num(_) | Tok::Sym(")"))
                    ) {
                    let neg_start = start.saturating_sub(1);
                    if i > 0 && sql.as_bytes().get(neg_start) == Some(&b'-') {
                        toks.pop();
                        Some(&sql[neg_start..start + len])
                    } else {
                        None
                    }
                } else {
                    None
                };
                toks.push(Tok::Num(folded_neg.unwrap_or(n)));
            }
            Piece::Rest(r) => toks.push(Tok::Sym(r)),
        }
        i = start + len;
    }
    let _ = i;
    (toks, shard_hint)
}

/// Whether a comment of `sql` can name a shard for the statement
/// (`/*helios:shard=…*/`).
#[cfg(feature = "routing-hints")]
pub(crate) fn has_shard_hint(sql: &str) -> bool {
    crate::sql_lex::comments(sql, usize::MAX)
        .any(|(_, comment)| parse_shard_comment_hint(comment).is_some())
}

fn parse_shard_comment_hint(comment: &str) -> Option<String> {
    let body = comment.strip_prefix("/*")?.strip_suffix("*/")?.trim();
    let lower = body.to_ascii_lowercase();
    let pos = lower.find("helios:")?;
    let pairs = &body[pos + "helios:".len()..];
    for part in pairs.split([',', ';', ' ', '\t']) {
        let p = part.trim();
        if let Some((k, v)) = p.split_once('=') {
            if k.trim().eq_ignore_ascii_case("shard") && !v.trim().is_empty() {
                return Some(v.trim().to_string());
            }
        }
    }
    None
}

/// Parsed `INSERT` target table, explicit columns, and tuple expressions.
pub type ParsedInsertTuples = (String, Vec<String>, Vec<(String, Vec<ExtractedExpr>)>);

/// Cached structural extraction for repeatable query shapes.
#[derive(Debug, Clone)]
pub struct CachedShape {
    pub kind: StmtKind,
    pub raw_tables: Vec<String>,
    pub schemas: Vec<String>,
    /// For `INSERT`: `(table, column_names, tuples_raw_exprs_and_strings)`.
    pub insert_tuples: Option<ParsedInsertTuples>,
    /// Predicate constraints `col -> list of value exprs` (multiple for `IN (...)`).
    pub eq_predicates: HashMap<String, Vec<ExtractedExpr>>,
    /// `COPY` header info if `CopyFrom`.
    pub copy_info: Option<(String, Vec<String>, char, bool, bool)>,
    pub is_write: bool,
}

/// Whether the statement is a `WITH` query that changes data: `INSERT`,
/// `UPDATE`, `DELETE` or `MERGE` opens one of its parts or follows them. In
/// `FOR UPDATE` and `DO UPDATE` the word stands behind another word. Over
/// several shards such a query runs and is merged like a read, because it
/// returns rows.
pub(crate) fn writes_in_with(sql: &str) -> bool {
    crate::protocol::leads_with_keyword(sql.as_bytes(), "WITH")
        && has_write_in_with(&tokenize_sql(sql).0)
}

fn has_write_in_with(toks: &[Tok<'_>]) -> bool {
    toks.first().is_some_and(|t| t.is_kw("WITH"))
        && toks.windows(2).any(|pair| {
            matches!(pair[0], Tok::Sym("(" | ")"))
                && ["INSERT", "UPDATE", "DELETE", "MERGE"]
                    .iter()
                    .any(|kw| pair[1].is_kw(kw))
        })
}

/// Whether `sql` is one statement of transaction control. It belongs to the
/// session's transaction, wherever that runs, and not to shards that a hint
/// or `helios.shard` names. `COMMIT PREPARED` and `ROLLBACK PREPARED` end the
/// part of another transaction on the shard that holds it.
fn is_tx_control(sql: &str) -> bool {
    let lead = crate::protocol::skip_leading_comments(sql);
    let mut words = lead
        .split(|c: char| c.is_ascii_whitespace() || c == ';')
        .filter(|word| !word.is_empty());
    let first = words.next().unwrap_or_default();
    let second = words.next().unwrap_or_default();
    let is = |word: &str, any: &[&str]| any.iter().any(|w| word.eq_ignore_ascii_case(w));
    let control = is(first, &["BEGIN", "START", "SAVEPOINT", "RELEASE"])
        || (is(first, &["COMMIT", "END", "ROLLBACK", "ABORT"]) && !is(second, &["PREPARED"]))
        || (is(first, &["SET", "PREPARE"]) && is(second, &["TRANSACTION"]));
    control && crate::replay_sql::single_statement(sql)
}

impl CachedShape {
    /// An INSERT with a row of its own data (one without a parameter): its
    /// text hardly ever comes again, and may be as large as a bulk load.
    fn carries_data(&self) -> bool {
        let rows = self.insert_tuples.iter().flat_map(|(_, _, rows)| rows);
        let is_param = |value: &ExtractedExpr| matches!(value, ExtractedExpr::Param(_));
        rows.into_iter()
            .any(|(_, values)| !values.iter().any(is_param))
    }

    fn analyze(sql: &str, toks: &[Tok<'_>]) -> Self {
        let first = toks.first();
        let kind = match first {
            Some(t) if t.is_kw("SELECT") || t.is_kw("WITH") => StmtKind::Select,
            Some(t) if t.is_kw("INSERT") => StmtKind::Insert,
            Some(t) if t.is_kw("UPDATE") => StmtKind::Update,
            Some(t) if t.is_kw("DELETE") => StmtKind::Delete,
            Some(t) if t.is_kw("COPY") => StmtKind::CopyFrom,
            Some(t)
                if t.is_kw("CREATE")
                    || t.is_kw("ALTER")
                    || t.is_kw("DROP")
                    || t.is_kw("TRUNCATE") =>
            {
                StmtKind::Ddl
            }
            _ => StmtKind::Control,
        };
        let is_write = !matches!(kind, StmtKind::Select | StmtKind::Control);

        let mut raw_tables = Vec::new();
        let mut schemas = Vec::new();
        let mut push_table = |idx: usize| -> Option<String> {
            let (raw_t, sch) = read_qualified_table(toks, idx)?;
            if let Some(s) = sch {
                schemas.push(s);
            }
            raw_tables.push(raw_t.clone());
            Some(raw_t)
        };

        let mut insert_tuples = None;
        let mut copy_info = None;

        match kind {
            StmtKind::Insert => {
                // INSERT INTO [schema.]table [(c1, c2, ...)] VALUES (...) [, (...)]
                let into_pos = if toks.get(1).is_some_and(|t| t.is_kw("INTO")) {
                    2
                } else {
                    1
                };
                if let Some(tbl) = push_table(into_pos) {
                    insert_tuples = parse_insert_structure(sql, toks, &tbl, into_pos);
                }
            }
            StmtKind::Update => {
                // UPDATE [ONLY] [schema.]table ...
                let pos = if toks.get(1).is_some_and(|t| t.is_kw("ONLY")) {
                    2
                } else {
                    1
                };
                let _ = push_table(pos);
            }
            StmtKind::Delete => {
                let pos = if toks.get(1).is_some_and(|t| t.is_kw("FROM")) {
                    if toks.get(2).is_some_and(|t| t.is_kw("ONLY")) {
                        3
                    } else {
                        2
                    }
                } else {
                    1
                };
                let _ = push_table(pos);
            }
            StmtKind::CopyFrom => {
                copy_info = parse_copy_header(toks, &mut push_table);
            }
            StmtKind::Select => {
                let mut i = 0usize;
                while i + 1 < toks.len() {
                    if toks[i].is_kw("FROM") || toks[i].is_kw("JOIN") {
                        let _ = push_table(i + 1);
                    }
                    i += 1;
                }
            }
            StmtKind::Ddl => {
                // Best-effort table extraction after TABLE / IF [NOT] EXISTS
                let mut i = 1usize;
                while i + 1 < toks.len() {
                    if toks[i].is_kw("TABLE") {
                        let mut p = i + 1;
                        if toks.get(p).is_some_and(|t| t.is_kw("IF")) {
                            p += 1;
                            if toks.get(p).is_some_and(|t| t.is_kw("NOT")) {
                                p += 1;
                            }
                            if toks.get(p).is_some_and(|t| t.is_kw("EXISTS")) {
                                p += 1;
                            }
                        }
                        let _ = push_table(p);
                        break;
                    }
                    i += 1;
                }
            }
            StmtKind::Control => {}
        }

        let eq_predicates = extract_where_predicates(toks);
        Self {
            kind,
            raw_tables,
            schemas,
            insert_tuples,
            eq_predicates,
            copy_info,
            is_write,
        }
    }
}

fn read_qualified_table(toks: &[Tok<'_>], idx: usize) -> Option<(String, Option<String>)> {
    let first = toks.get(idx)?.as_ident()?;
    if matches!(toks.get(idx + 1), Some(Tok::Sym("."))) {
        if let Some(second) = toks.get(idx + 2).and_then(Tok::as_ident) {
            return Some((format!("{first}.{second}"), Some(first)));
        }
    }
    Some((first, None))
}

fn parse_copy_header<F>(
    toks: &[Tok<'_>],
    mut push_table: F,
) -> Option<(String, Vec<String>, char, bool, bool)>
where
    F: FnMut(usize) -> Option<String>,
{
    let tbl = push_table(1)?;
    let mut pos = 2usize;
    if matches!(toks.get(pos), Some(Tok::Sym("."))) {
        pos += 2;
    }
    let mut cols = Vec::new();
    if matches!(toks.get(pos), Some(Tok::Sym("("))) {
        pos += 1;
        while pos < toks.len() {
            if matches!(toks[pos], Tok::Sym(")")) {
                pos += 1;
                break;
            }
            if let Some(c) = toks[pos].as_ident() {
                cols.push(c);
            }
            pos += 1;
        }
    }
    // Check FROM STDIN
    let mut from_stdin = false;
    let mut is_csv = false;
    let mut delim = '\t';
    let mut header = false;
    let mut j = pos;
    while j < toks.len() {
        if toks[j].is_kw("STDIN") {
            from_stdin = true;
        } else if toks[j].is_kw("CSV") {
            is_csv = true;
            if delim == '\t' {
                delim = ',';
            }
        } else if toks[j].is_kw("HEADER") {
            header = true;
        } else if toks[j].is_kw("DELIMITER") {
            if let Some(Tok::Str(d)) = toks.get(j + 1) {
                if let Some(ch) = unquote_sql_str(d).chars().next() {
                    delim = ch;
                }
            }
        }
        j += 1;
    }
    from_stdin.then_some((tbl, cols, delim, is_csv, header))
}

fn parse_insert_structure(
    sql: &str,
    toks: &[Tok<'_>],
    tbl: &str,
    tbl_start: usize,
) -> Option<ParsedInsertTuples> {
    let mut pos = tbl_start + 1;
    if matches!(toks.get(pos), Some(Tok::Sym("."))) {
        pos += 2;
    }
    let mut columns = Vec::new();
    if matches!(toks.get(pos), Some(Tok::Sym("("))) {
        pos += 1;
        while pos < toks.len() {
            if matches!(toks[pos], Tok::Sym(")")) {
                pos += 1;
                break;
            }
            if let Some(c) = toks[pos].as_ident() {
                columns.push(c);
            }
            pos += 1;
        }
    }
    while pos < toks.len() && !toks[pos].is_kw("VALUES") {
        pos += 1;
    }
    if pos >= toks.len() {
        return None;
    }
    // Extract raw VALUES tuple substrings directly from `sql` for clean lossless per-shard splitting!
    let values_kw_byte = find_keyword_byte_offset(sql, "VALUES")?;
    let after_values = &sql[values_kw_byte + "VALUES".len()..];
    let tuples = split_values_tuples(after_values);
    if tuples.is_empty() {
        return None;
    }
    let mut parsed_tuples = Vec::with_capacity(tuples.len());
    for raw_tuple in tuples {
        let (ttoks, _) = tokenize_sql(&raw_tuple);
        let mut exprs = Vec::new();
        let mut idx = 0usize;
        // Skip outer `(` `)`
        let inner = if matches!(ttoks.first(), Some(Tok::Sym("(")))
            && matches!(ttoks.last(), Some(Tok::Sym(")")))
        {
            &ttoks[1..ttoks.len() - 1]
        } else {
            &ttoks[..]
        };
        let mut expect_val = true;
        let mut depth = 0usize;
        while idx < inner.len() {
            match &inner[idx] {
                Tok::Sym("(") => depth += 1,
                Tok::Sym(")") => depth = depth.saturating_sub(1),
                Tok::Sym(",") if depth == 0 => {
                    if expect_val {
                        exprs.push(ExtractedExpr::Null);
                    }
                    expect_val = true;
                }
                tok if depth == 0 && expect_val => {
                    exprs.push(tok.as_expr().unwrap_or(ExtractedExpr::Null));
                    expect_val = false;
                }
                _ => {}
            }
            idx += 1;
        }
        parsed_tuples.push((raw_tuple, exprs));
    }
    Some((tbl.to_string(), columns, parsed_tuples))
}

fn find_keyword_byte_offset(sql: &str, kw: &str) -> Option<usize> {
    let bytes = sql.as_bytes();
    let klen = kw.len();
    let ident = |b: u8| b.is_ascii_alphanumeric() || b == b'_' || b >= 0x80;
    let mut in_single = false;
    let mut in_double = false;
    let mut i = 0usize;
    while i + klen <= bytes.len() {
        let b = bytes[i];
        if in_single {
            if b == b'\'' {
                if bytes.get(i + 1) == Some(&b'\'') {
                    i += 2;
                    continue;
                }
                in_single = false;
            }
            i += 1;
            continue;
        }
        if in_double {
            if b == b'"' {
                in_double = false;
            }
            i += 1;
            continue;
        }
        if b == b'\'' {
            in_single = true;
            i += 1;
            continue;
        }
        if b == b'"' {
            in_double = true;
            i += 1;
            continue;
        }
        if bytes[i..i + klen].eq_ignore_ascii_case(kw.as_bytes()) {
            let before_ok = i == 0 || !ident(bytes[i - 1]);
            let after_ok = i + klen == bytes.len() || !ident(bytes[i + klen]);
            if before_ok && after_ok {
                return Some(i);
            }
        }
        i += 1;
    }
    None
}

fn split_values_tuples(s: &str) -> Vec<String> {
    let mut out = Vec::new();
    let bytes = s.as_bytes();
    let leads = |at: usize, kw: &str| {
        bytes
            .get(at..at + kw.len())
            .is_some_and(|w| w.eq_ignore_ascii_case(kw.as_bytes()))
    };
    let mut i = 0usize;
    let mut depth = 0usize;
    let mut in_single = false;
    let mut cur_start: Option<usize> = None;

    while i < bytes.len() {
        let b = bytes[i];
        if in_single {
            if b == b'\'' {
                if bytes.get(i + 1) == Some(&b'\'') {
                    i += 2;
                    continue;
                }
                in_single = false;
            }
            i += 1;
            continue;
        }
        if b == b'\'' {
            in_single = true;
            i += 1;
            continue;
        }
        if b == b'(' {
            if depth == 0 {
                cur_start = Some(i);
            }
            depth += 1;
        } else if b == b')' {
            depth = depth.saturating_sub(1);
            if depth == 0 {
                if let Some(st) = cur_start.take() {
                    out.push(s[st..=i].trim().to_string());
                }
            }
        } else if depth == 0 && (b == b';' || leads(i, "RETURNING") || leads(i, "ON")) {
            // Stop at trailing ON CONFLICT / RETURNING / ;
            if !s[i..].starts_with(|c: char| c.is_ascii_whitespace() || c == ',') {
                break;
            }
        }
        i += 1;
    }
    out
}

fn extract_where_predicates(toks: &[Tok<'_>]) -> HashMap<String, Vec<ExtractedExpr>> {
    let mut map: HashMap<String, Vec<ExtractedExpr>> = HashMap::new();
    let Some(where_idx) = toks.iter().position(|t| t.is_kw("WHERE")) else {
        return map;
    };
    let mut i = where_idx + 1;
    while i < toks.len() {
        if toks[i].is_kw("ORDER")
            || toks[i].is_kw("GROUP")
            || toks[i].is_kw("LIMIT")
            || toks[i].is_kw("HAVING")
            || toks[i].is_kw("RETURNING")
        {
            break;
        }
        // Handle optional qualifier `alias.col`
        let (col_name, op_idx) = match (toks.get(i), toks.get(i + 1), toks.get(i + 2)) {
            (Some(t0), Some(Tok::Sym(".")), Some(t2)) => {
                if let Some(c) = t2.as_ident() {
                    let _ = t0;
                    (c, i + 3)
                } else {
                    i += 1;
                    continue;
                }
            }
            (Some(t0), _, _) => {
                if let Some(c) = t0.as_ident() {
                    (c, i + 1)
                } else {
                    i += 1;
                    continue;
                }
            }
            _ => {
                i += 1;
                continue;
            }
        };

        if matches!(toks.get(op_idx), Some(Tok::Sym("="))) {
            if let Some(val) = toks.get(op_idx + 1).and_then(Tok::as_expr) {
                map.entry(col_name).or_default().push(val);
                i = op_idx + 2;
                continue;
            }
        } else if toks.get(op_idx).is_some_and(|t| t.is_kw("IN"))
            && matches!(toks.get(op_idx + 1), Some(Tok::Sym("(")))
        {
            let mut p = op_idx + 2;
            let mut vals = Vec::new();
            while p < toks.len() && !matches!(toks[p], Tok::Sym(")")) {
                if let Some(v) = toks[p].as_expr() {
                    vals.push(v);
                }
                p += 1;
            }
            if !vals.is_empty() {
                map.entry(col_name).or_default().extend(vals);
                i = p + 1;
                continue;
            }
        }
        i += 1;
    }
    map
}

/// Statement plan cache keyed by SQL text shape.
pub struct RoutingPlanCache {
    entries: DashMap<String, CachedShape>,
}

impl Default for RoutingPlanCache {
    fn default() -> Self {
        Self::new()
    }
}

impl RoutingPlanCache {
    pub fn new() -> Self {
        Self {
            entries: DashMap::new(),
        }
    }

    /// Analyze and plan routing for `sql` against `snap`, optional bound params, and optional session hints.
    pub fn plan(
        &self,
        sql: &str,
        binds: &[BindValue],
        snap: &ShardMapSnapshot,
        session_shard_override: Option<&str>,
        session_tenant: Option<&str>,
    ) -> RoutePlan {
        // Handle `EXPLAIN SHARD <inner>` externally before calling plan, or detect here:
        let (toks, hint_override) = tokenize_sql(sql);
        let explicit_override = hint_override
            .as_deref()
            .map(|h| (h, RouteReason::HintOverride))
            .or_else(|| session_shard_override.map(|g| (g, RouteReason::GucOverride)));

        let shape = if let Some(hit) = self.entries.get(sql) {
            hit.clone()
        } else {
            let analyzed = CachedShape::analyze(sql, &toks);
            if !analyzed.carries_data() {
                // Full: what is still in use comes back at once.
                if self.entries.len() >= PLAN_CACHE_CAP {
                    self.entries.clear();
                }
                self.entries.insert(sql.to_string(), analyzed.clone());
            }
            analyzed
        };

        // On one shard, a `WITH` query that writes is a write like any other.
        let writes = shape.is_write || has_write_in_with(&toks);

        if let Some((target, reason)) = explicit_override {
            // One named shard may open the transaction; it is the first one
            // to take part in it.
            let opens_there = !target.eq_ignore_ascii_case("all")
                && ["BEGIN", "START"]
                    .iter()
                    .any(|kw| crate::protocol::leads_with_keyword(sql.as_bytes(), kw));
            if shape.kind == StmtKind::Control && !opens_there && is_tx_control(sql) {
                return RoutePlan::Passthrough;
            }
            return resolve_explicit_override(target, reason, &shape, writes, snap);
        }

        if let Err((t1, t2, msg)) = snap.check_colocated_join(&shape.raw_tables) {
            let _ = (t1, t2);
            return RoutePlan::Refuse {
                sqlstate: "0A000",
                message: msg,
                reason: RouteReason::RefusedNonColocatedJoin,
            };
        }

        let all_shards: Vec<usize> = (0..snap.shards.len()).collect();

        if shape.kind == StmtKind::Ddl {
            if all_shards.is_empty() {
                return RoutePlan::Passthrough;
            }
            return RoutePlan::DdlFanOut {
                shard_indices: all_shards,
                tables: shape.raw_tables.clone(),
                reason: RouteReason::DdlFanOut,
            };
        }

        if let Some((tbl, cols, delim, is_csv, has_header)) = shape.copy_info.clone() {
            if let Some(policy) = snap.table(&tbl) {
                if policy.class == TableShardClass::Sharded {
                    // Never fabricate a column list from `policy.key_columns`: keep `cols`
                    // empty when `COPY tbl FROM STDIN` omitted it so the relay uses known
                    // table column positions and forwards valid `COPY tbl FROM STDIN` syntax.
                    return RoutePlan::CopySplit {
                        table: tbl,
                        columns: cols,
                        delimiter: delim,
                        is_csv,
                        has_header,
                        reason: RouteReason::CopySplit,
                    };
                }
                if policy.class == TableShardClass::Reference {
                    return RoutePlan::BroadcastWrite {
                        shard_indices: all_shards,
                        reason: RouteReason::ReferenceBroadcast,
                        table: Some(tbl),
                        set_broadcaster_guc: true,
                    };
                }
            }
        }

        // Look up primary sharded / reference / local table involved.
        let mut matched_policy: Option<(&str, &TablePlacement)> = None;
        for raw_t in &shape.raw_tables {
            if let Some(p) = snap.table(raw_t) {
                if p.class == TableShardClass::Sharded {
                    matched_policy = Some((raw_t.as_str(), p));
                    break;
                }
                if matched_policy.is_none() {
                    matched_policy = Some((raw_t.as_str(), p));
                }
            }
        }

        let Some((raw_tbl, policy)) = matched_policy else {
            // Check schema-based routing on `schema.table` when default_function is Schema.
            for raw_t in &shape.raw_tables {
                if let Some(schema) = extract_schema_name(raw_t) {
                    if let Some(&idx) = snap.schema_map.get(&schema) {
                        let s = &snap.shards[idx];
                        return RoutePlan::SingleShard {
                            shard_idx: idx,
                            shard_id: s.id.clone(),
                            target_addr: s.primary.clone(),
                            slot: None,
                            reason: RouteReason::KeyFoundSql,
                            table: Some(raw_t.clone()),
                            is_write: writes,
                            set_broadcaster_guc: false,
                        };
                    }
                }
            }
            return RoutePlan::Passthrough;
        };

        match policy.class {
            TableShardClass::Reference => {
                if shape.is_write {
                    return RoutePlan::BroadcastWrite {
                        shard_indices: all_shards,
                        reason: RouteReason::ReferenceBroadcast,
                        table: Some(policy.name.clone()),
                        set_broadcaster_guc: true,
                    };
                }
                let s = &snap.shards[0];
                return RoutePlan::SingleShard {
                    shard_idx: 0,
                    shard_id: s.id.clone(),
                    target_addr: s.primary.clone(),
                    slot: None,
                    reason: RouteReason::ReferenceLocalRead,
                    table: Some(policy.name.clone()),
                    is_write: writes,
                    set_broadcaster_guc: false,
                };
            }
            TableShardClass::Local => {
                let s = &snap.shards[0];
                return RoutePlan::SingleShard {
                    shard_idx: 0,
                    shard_id: s.id.clone(),
                    target_addr: s.primary.clone(),
                    slot: None,
                    reason: RouteReason::LocalTable,
                    table: Some(policy.name.clone()),
                    is_write: writes,
                    set_broadcaster_guc: false,
                };
            }
            TableShardClass::Sharded => {}
        }

        // Check residency constraint if configured on table (`residency_column`).
        let mut required_region: Option<String> = None;
        if let Some(res_col) = &policy.residency_column {
            if let Some(vals) = shape.eq_predicates.get(res_col) {
                if let Some(v) = vals.first().and_then(|e| e.resolve_raw(binds)) {
                    required_region = Some(v.to_ascii_lowercase());
                }
            }
        }

        // Handle INSERT tuple resolution (including multi-row INSERT splitter!).
        if shape.kind == StmtKind::Insert {
            if let Some((_, cols, tuples)) = &shape.insert_tuples {
                if !tuples.is_empty() {
                    let eff_cols: &[String] = if !cols.is_empty() {
                        cols.as_slice()
                    } else {
                        policy.columns.as_slice()
                    };
                    match resolve_insert_key_positions(policy, cols) {
                        InsertKeyPositions::MissingColumnList => {
                            if policy.function == ShardFunction::Tenant && session_tenant.is_some()
                            {
                                if let Ok((shard_idx, slot)) = resolve_shard_for_key(
                                    policy,
                                    &[],
                                    &[None],
                                    raw_tbl,
                                    snap,
                                    session_tenant,
                                ) {
                                    let s = &snap.shards[shard_idx];
                                    return RoutePlan::SingleShard {
                                        shard_idx,
                                        shard_id: s.id.clone(),
                                        target_addr: s.primary.clone(),
                                        slot,
                                        reason: RouteReason::KeyFoundSql,
                                        table: Some(policy.name.clone()),
                                        is_write: true,
                                        set_broadcaster_guc: false,
                                    };
                                }
                            }
                            let keys: Vec<String> =
                                policy.key_columns.iter().map(|c| c.name.clone()).collect();
                            return RoutePlan::Refuse {
                                sqlstate: "0A000",
                                message: format!(
                                    "INSERT without an explicit column list refused on sharded table {:?}: \
                                     specify column names (`INSERT INTO {} (col, ...) VALUES (...)`) or configure \
                                     `columns` on [[sharding.tables]] so shard key {:?} can be resolved",
                                    policy.name, policy.name, keys
                                ),
                                reason: RouteReason::RefusedKeylessWrite,
                            };
                        }
                        InsertKeyPositions::MissingShardKeyInColumnList => {
                            if policy.function == ShardFunction::Tenant && session_tenant.is_some()
                            {
                                if let Ok((shard_idx, slot)) = resolve_shard_for_key(
                                    policy,
                                    &[],
                                    &[None],
                                    raw_tbl,
                                    snap,
                                    session_tenant,
                                ) {
                                    let s = &snap.shards[shard_idx];
                                    return RoutePlan::SingleShard {
                                        shard_idx,
                                        shard_id: s.id.clone(),
                                        target_addr: s.primary.clone(),
                                        slot,
                                        reason: RouteReason::KeyFoundSql,
                                        table: Some(policy.name.clone()),
                                        is_write: true,
                                        set_broadcaster_guc: false,
                                    };
                                }
                            }
                        }
                        InsertKeyPositions::Positions(key_positions) => {
                            let mut per_shard: HashMap<usize, Vec<(usize, String)>> =
                                HashMap::new();
                            let mut first_slot = None;
                            let mut used_bind = false;
                            for (row_idx, (raw_tup, exprs)) in tuples.iter().enumerate() {
                                let mut datums = Vec::with_capacity(key_positions.len());
                                let mut raw_strs = Vec::with_capacity(key_positions.len());
                                for (k_i, pos) in key_positions.iter().enumerate() {
                                    let expr = exprs.get(*pos).unwrap_or(&ExtractedExpr::Null);
                                    if matches!(expr, ExtractedExpr::Param(_)) {
                                        used_bind = true;
                                    }
                                    let fam = policy.key_columns[k_i].family;
                                    match expr.resolve(fam, binds) {
                                        Ok(d) => datums.push(d),
                                        Err(msg) => {
                                            return RoutePlan::Refuse {
                                                sqlstate: "22003",
                                                message: msg,
                                                reason: RouteReason::RefusedKeylessWrite,
                                            };
                                        }
                                    }
                                    raw_strs.push(expr.resolve_raw(binds));
                                }
                                if required_region.is_none() {
                                    if let Some(res_col) = &policy.residency_column {
                                        if let Some(pos) =
                                            eff_cols.iter().position(|c| c == res_col)
                                        {
                                            if let Some(v) =
                                                exprs.get(pos).and_then(|e| e.resolve_raw(binds))
                                            {
                                                required_region = Some(v.to_ascii_lowercase());
                                            }
                                        }
                                    }
                                }
                                let (shard_idx, slot) = match resolve_shard_for_key(
                                    policy,
                                    &datums,
                                    &raw_strs,
                                    raw_tbl,
                                    snap,
                                    session_tenant,
                                ) {
                                    Ok(res) => res,
                                    Err((code, msg)) => {
                                        return RoutePlan::Refuse {
                                            sqlstate: code,
                                            message: msg,
                                            reason: RouteReason::RefusedKeylessWrite,
                                        };
                                    }
                                };
                                if let Err(msg) =
                                    check_residency(shard_idx, required_region.as_deref(), snap)
                                {
                                    return RoutePlan::Refuse {
                                        sqlstate: "0A000",
                                        message: msg,
                                        reason: RouteReason::RefusedResidency,
                                    };
                                }
                                if first_slot.is_none() {
                                    first_slot = slot;
                                }
                                per_shard
                                    .entry(shard_idx)
                                    .or_default()
                                    .push((row_idx + 1, raw_tup.clone()));
                            }
                            if per_shard.len() == 1 {
                                let (&shard_idx, _) = per_shard.iter().next().unwrap();
                                let s = &snap.shards[shard_idx];
                                return RoutePlan::SingleShard {
                                    shard_idx,
                                    shard_id: s.id.clone(),
                                    target_addr: s.primary.clone(),
                                    slot: first_slot,
                                    reason: if used_bind {
                                        RouteReason::KeyFoundBind
                                    } else {
                                        RouteReason::KeyFoundSql
                                    },
                                    table: Some(policy.name.clone()),
                                    is_write: true,
                                    set_broadcaster_guc: false,
                                };
                            }
                            let insert_prefix = extract_insert_prefix(sql)
                                .unwrap_or_else(|| format!("INSERT INTO {}", raw_tbl));
                            return RoutePlan::MultiRowInsertSplit {
                                table: policy.name.clone(),
                                insert_prefix,
                                per_shard_rows: per_shard,
                                reason: RouteReason::MultiRowInsertSplit,
                            };
                        }
                    }
                }
            }
        }

        // Schema or Tenant functions that do not strictly require a WHERE column predicate:
        if policy.function == ShardFunction::Schema {
            if let Some(schema) = shape
                .schemas
                .first()
                .cloned()
                .or_else(|| extract_schema_name(raw_tbl))
            {
                if let Some(&idx) = snap.schema_map.get(&schema) {
                    let s = &snap.shards[idx];
                    return RoutePlan::SingleShard {
                        shard_idx: idx,
                        shard_id: s.id.clone(),
                        target_addr: s.primary.clone(),
                        slot: None,
                        reason: RouteReason::KeyFoundSql,
                        table: Some(policy.name.clone()),
                        is_write: writes,
                        set_broadcaster_guc: false,
                    };
                }
            }
        }

        // Extract key tuples from WHERE predicates (`k = v` or `k IN (...)`).
        match resolve_where_key_targets(
            policy,
            &shape.eq_predicates,
            binds,
            raw_tbl,
            snap,
            session_tenant,
        ) {
            Ok(Some((targets, first_slot, used_bind))) => {
                for &idx in &targets {
                    if let Err(msg) = check_residency(idx, required_region.as_deref(), snap) {
                        return RoutePlan::Refuse {
                            sqlstate: "0A000",
                            message: msg,
                            reason: RouteReason::RefusedResidency,
                        };
                    }
                }
                if targets.len() == 1 {
                    let idx = *targets.iter().next().unwrap();
                    let s = &snap.shards[idx];
                    RoutePlan::SingleShard {
                        shard_idx: idx,
                        shard_id: s.id.clone(),
                        target_addr: s.primary.clone(),
                        slot: first_slot,
                        reason: if used_bind {
                            RouteReason::KeyFoundBind
                        } else {
                            RouteReason::KeyFoundSql
                        },
                        table: Some(policy.name.clone()),
                        is_write: writes,
                        set_broadcaster_guc: false,
                    }
                } else {
                    let indices: Vec<usize> = targets.into_iter().collect();
                    if shape.is_write {
                        RoutePlan::BroadcastWrite {
                            shard_indices: indices,
                            reason: RouteReason::FanOutWrite,
                            table: Some(policy.name.clone()),
                            set_broadcaster_guc: false,
                        }
                    } else {
                        RoutePlan::ScatterRead {
                            shard_indices: indices,
                            reason: RouteReason::ScatterRead,
                            table: Some(policy.name.clone()),
                        }
                    }
                }
            }
            Ok(None) => {
                if shape.is_write {
                    match policy.keyless_write {
                        KeylessWritePolicy::Refuse => {
                            let keys: Vec<String> =
                                policy.key_columns.iter().map(|c| c.name.clone()).collect();
                            RoutePlan::Refuse {
                                sqlstate: "0A000",
                                message: format!(
                                    "keyless write refused on sharded table {:?}: missing shard key {:?}; include the shard key predicate or override with /*helios:shard=all*/",
                                    policy.name, keys
                                ),
                                reason: RouteReason::RefusedKeylessWrite,
                            }
                        }
                        KeylessWritePolicy::FanOut => RoutePlan::BroadcastWrite {
                            shard_indices: all_shards,
                            reason: RouteReason::FanOutWrite,
                            table: Some(policy.name.clone()),
                            set_broadcaster_guc: false,
                        },
                    }
                } else if let Some(reg) = required_region.as_deref() {
                    if let Some(reg_shards) = snap.region_shards.get(reg) {
                        if reg_shards.len() == 1 {
                            let idx = reg_shards[0];
                            let s = &snap.shards[idx];
                            RoutePlan::SingleShard {
                                shard_idx: idx,
                                shard_id: s.id.clone(),
                                target_addr: s.primary.clone(),
                                slot: None,
                                reason: RouteReason::KeyFoundSql,
                                table: Some(policy.name.clone()),
                                is_write: false,
                                set_broadcaster_guc: false,
                            }
                        } else {
                            RoutePlan::ScatterRead {
                                shard_indices: reg_shards.clone(),
                                reason: RouteReason::ScatterRead,
                                table: Some(policy.name.clone()),
                            }
                        }
                    } else {
                        RoutePlan::Refuse {
                            sqlstate: "0A000",
                            message: format!("no shard configured for residency region {reg:?}"),
                            reason: RouteReason::RefusedResidency,
                        }
                    }
                } else {
                    RoutePlan::ScatterRead {
                        shard_indices: all_shards,
                        reason: RouteReason::ScatterRead,
                        table: Some(policy.name.clone()),
                    }
                }
            }
            Err((code, msg)) => RoutePlan::Refuse {
                sqlstate: code,
                message: msg,
                reason: RouteReason::RefusedKeylessWrite,
            },
        }
    }
}

fn check_residency(
    shard_idx: usize,
    required_region: Option<&str>,
    snap: &ShardMapSnapshot,
) -> Result<(), String> {
    let Some(req) = required_region else {
        return Ok(());
    };
    let shard = &snap.shards[shard_idx];
    match shard.region.as_deref() {
        Some(actual) if actual.eq_ignore_ascii_case(req) => Ok(()),
        other => Err(format!(
            "data residency violation: row requires region {req:?}, but target shard {:?} belongs to region {other:?}",
            shard.id
        )),
    }
}

fn resolve_explicit_override(
    target: &str,
    reason: RouteReason,
    shape: &CachedShape,
    writes: bool,
    snap: &ShardMapSnapshot,
) -> RoutePlan {
    if target.eq_ignore_ascii_case("all") {
        let all: Vec<usize> = (0..snap.shards.len()).collect();
        if shape.is_write {
            return RoutePlan::BroadcastWrite {
                shard_indices: all,
                reason,
                table: shape.raw_tables.first().cloned(),
                set_broadcaster_guc: false,
            };
        }
        return RoutePlan::ScatterRead {
            shard_indices: all,
            reason,
            table: shape.raw_tables.first().cloned(),
        };
    }
    let Some(&idx) = snap.by_id.get(target) else {
        return RoutePlan::Refuse {
            sqlstate: "42704",
            message: format!("shard override {target:?} does not exist"),
            reason,
        };
    };
    let s = &snap.shards[idx];
    RoutePlan::SingleShard {
        shard_idx: idx,
        shard_id: s.id.clone(),
        target_addr: s.primary.clone(),
        slot: None,
        reason,
        table: shape.raw_tables.first().cloned(),
        is_write: writes,
        set_broadcaster_guc: false,
    }
}

enum InsertKeyPositions {
    Positions(Vec<usize>),
    MissingColumnList,
    MissingShardKeyInColumnList,
}

fn resolve_insert_key_positions(policy: &TablePlacement, cols: &[String]) -> InsertKeyPositions {
    if policy.key_columns.is_empty() {
        return InsertKeyPositions::Positions(Vec::new());
    }
    let eff_cols: &[String] = if !cols.is_empty() {
        cols
    } else {
        policy.columns.as_slice()
    };
    if eff_cols.is_empty() {
        return InsertKeyPositions::MissingColumnList;
    }
    let mut positions = Vec::with_capacity(policy.key_columns.len());
    for kc in &policy.key_columns {
        let norm_k = normalize_ident(&kc.name);
        if let Some(pos) = eff_cols.iter().position(|c| *c == norm_k) {
            positions.push(pos);
        }
    }
    if positions.len() == policy.key_columns.len() {
        InsertKeyPositions::Positions(positions)
    } else {
        InsertKeyPositions::MissingShardKeyInColumnList
    }
}

fn extract_insert_prefix(sql: &str) -> Option<String> {
    let values_off = find_keyword_byte_offset(sql, "VALUES")?;
    Some(sql[..values_off + "VALUES".len()].trim().to_string())
}

type ResolvedShardTargets =
    Result<Option<(BTreeSet<usize>, Option<u16>, bool)>, (&'static str, String)>;

fn resolve_where_key_targets(
    policy: &TablePlacement,
    preds: &HashMap<String, Vec<ExtractedExpr>>,
    binds: &[BindValue],
    raw_tbl: &str,
    snap: &ShardMapSnapshot,
    session_tenant: Option<&str>,
) -> ResolvedShardTargets {
    if policy.key_columns.len() == 1 {
        let kc = &policy.key_columns[0];
        let norm_col = normalize_ident(&kc.name);
        if let Some(exprs) = preds.get(&norm_col) {
            let mut set = BTreeSet::new();
            let mut first_slot = None;
            let mut used_bind = false;
            for expr in exprs {
                if matches!(expr, ExtractedExpr::Param(_)) {
                    used_bind = true;
                }
                let d = expr.resolve(kc.family, binds).map_err(|m| ("22003", m))?;
                let raw = expr.resolve_raw(binds);
                let (idx, slot) =
                    resolve_shard_for_key(policy, &[d], &[raw], raw_tbl, snap, session_tenant)?;
                if first_slot.is_none() {
                    first_slot = slot;
                }
                set.insert(idx);
            }
            return Ok(Some((set, first_slot, used_bind)));
        }
    } else if policy.key_columns.len() > 1 {
        // Composite key (`k1 = v1 AND k2 = v2`): require all key columns present.
        let mut datums = Vec::with_capacity(policy.key_columns.len());
        let mut raws = Vec::with_capacity(policy.key_columns.len());
        let mut used_bind = false;
        let mut all_present = true;
        for kc in &policy.key_columns {
            let norm_col = normalize_ident(&kc.name);
            let Some(first) = preds.get(&norm_col).and_then(|v| v.first()) else {
                all_present = false;
                break;
            };
            if matches!(first, ExtractedExpr::Param(_)) {
                used_bind = true;
            }
            datums.push(first.resolve(kc.family, binds).map_err(|m| ("22003", m))?);
            raws.push(first.resolve_raw(binds));
        }
        if all_present {
            let (idx, slot) =
                resolve_shard_for_key(policy, &datums, &raws, raw_tbl, snap, session_tenant)?;
            let mut set = BTreeSet::new();
            set.insert(idx);
            return Ok(Some((set, slot, used_bind)));
        }
    }

    // Tenant function pins reads and writes to `session_tenant` (including hash fallback)
    // whenever no explicit shard-key predicate overrides it, even with other WHERE filters.
    if policy.function == ShardFunction::Tenant && session_tenant.is_some() {
        let (idx, slot) =
            resolve_shard_for_key(policy, &[], &[None], raw_tbl, snap, session_tenant)?;
        let mut set = BTreeSet::new();
        set.insert(idx);
        return Ok(Some((set, slot, false)));
    }

    Ok(None)
}

/// Resolve shard index & optional virtual slot `0..16384` for a key vector under `policy`.
pub fn resolve_shard_for_key(
    policy: &TablePlacement,
    datums: &[KeyDatum],
    raws: &[Option<String>],
    raw_tbl: &str,
    snap: &ShardMapSnapshot,
    session_tenant: Option<&str>,
) -> Result<(usize, Option<u16>), (&'static str, String)> {
    match policy.function {
        ShardFunction::HdbSlotV1 => {
            let (_, slot) = hdb_slot_v1(datums).map_err(|e| (e.sqlstate(), e.to_string()))?;
            let idx = snap.shard_for_slot(slot).ok_or_else(|| {
                (
                    "HD001",
                    format!(
                        "slot={slot} shard_map_version={} has no owning shard",
                        snap.version
                    ),
                )
            })?;
            Ok((idx, Some(slot)))
        }
        ShardFunction::PgHash => {
            let slot = pg_hash_slot(datums);
            let idx = snap.shard_for_slot(slot).ok_or_else(|| {
                (
                    "HD001",
                    format!(
                        "slot={slot} shard_map_version={} has no owning shard",
                        snap.version
                    ),
                )
            })?;
            Ok((idx, Some(slot)))
        }
        ShardFunction::List => {
            let key = raws
                .first()
                .and_then(|o| o.as_deref())
                .ok_or(("0A000", "list shard key cannot be NULL".to_string()))?;
            let idx = snap
                .list_map
                .get(&key.trim().to_ascii_lowercase())
                .copied()
                .ok_or_else(|| ("0A000", format!("no list shard maps key {key:?}")))?;
            Ok((idx, None))
        }
        ShardFunction::Range => {
            let key = raws
                .first()
                .and_then(|o| o.as_deref())
                .ok_or(("0A000", "range shard key cannot be NULL".to_string()))?;
            let idx = snap
                .shard_for_range_key(key)
                .ok_or_else(|| ("0A000", format!("no range shard covers key {key:?}")))?;
            Ok((idx, None))
        }
        ShardFunction::Schema => {
            let sch = extract_schema_name(raw_tbl)
                .or_else(|| raws.first().and_then(|o| o.clone()))
                .ok_or((
                    "0A000",
                    format!("missing schema prefix for table {raw_tbl:?}"),
                ))?;
            let idx = snap
                .schema_map
                .get(&sch.to_ascii_lowercase())
                .copied()
                .ok_or_else(|| ("0A000", format!("no shard mapped to schema {sch:?}")))?;
            Ok((idx, None))
        }
        ShardFunction::Tenant => {
            let t = raws
                .first()
                .and_then(|o| o.as_deref())
                .or(session_tenant)
                .ok_or((
                    "0A000",
                    "missing tenant identifier for tenant shard routing".to_string(),
                ))?;
            if let Some(&idx) = snap.tenant_map.get(t) {
                return Ok((idx, None));
            }
            // Fallback: hash tenant id onto slot space when not explicitly pinned.
            let (_, slot) = hdb_slot_v1(&[KeyDatum::Text {
                value: t.to_string(),
                char_trimmed: false,
            }])
            .map_err(|e| (e.sqlstate(), e.to_string()))?;
            let idx = snap.shard_for_slot(slot).ok_or_else(|| {
                (
                    "HD001",
                    format!(
                        "slot={slot} shard_map_version={} has no owning shard",
                        snap.version
                    ),
                )
            })?;
            Ok((idx, Some(slot)))
        }
    }
}

/// Detect `EXPLAIN SHARD <inner>` prefix and return `Some(inner_sql)` when present.
pub fn parse_explain_shard(sql: &str) -> Option<&str> {
    let trimmed = crate::protocol::skip_leading_comments(sql).trim();
    if !crate::protocol::starts_with_ci(trimmed, "EXPLAIN") {
        return None;
    }
    let after_exp = &trimmed[7..];
    if !after_exp.starts_with(|c: char| c.is_ascii_whitespace()) {
        return None;
    }
    let rest = after_exp.trim_start();
    if crate::protocol::starts_with_ci(rest, "SHARD")
        && rest[5..].starts_with(|c: char| c.is_ascii_whitespace())
    {
        return Some(rest[5..].trim());
    }
    None
}

/// Detect `SET [SESSION | LOCAL] <guc> (= | TO) <val>` -> `Some(rhs_unquoted)`.
fn parse_set_guc_value(sql: &str, guc_name: &str) -> Option<String> {
    let trimmed = crate::protocol::skip_leading_comments(sql).trim();
    let stmt = trimmed.trim_end_matches(|c: char| c == ';' || c.is_ascii_whitespace());
    if !crate::protocol::starts_with_ci(stmt, "SET")
        || !stmt[3..].starts_with(|c: char| c.is_ascii_whitespace())
    {
        return None;
    }
    let mut rest = stmt[3..].trim_start();
    for scope in ["SESSION", "LOCAL"] {
        if crate::protocol::starts_with_ci(rest, scope)
            && rest[scope.len()..].starts_with(|c: char| c.is_ascii_whitespace())
        {
            rest = rest[scope.len()..].trim_start();
            break;
        }
    }
    if !crate::protocol::starts_with_ci(rest, guc_name) {
        return None;
    }
    let after = &rest[guc_name.len()..];
    let rhs = if let Some(s) = after.trim_start().strip_prefix('=') {
        Some(s.trim())
    } else if after.starts_with(|c: char| c.is_ascii_whitespace()) {
        let s = after.trim_start();
        if crate::protocol::starts_with_ci(s, "TO")
            && s[2..].starts_with(|c: char| c.is_ascii_whitespace())
        {
            Some(s[2..].trim())
        } else {
            None
        }
    } else {
        None
    }?;
    Some(unquote_sql_str(rhs).trim().to_string())
}

fn is_reset_guc(sql: &str, guc_name: &str) -> bool {
    let trimmed = crate::protocol::skip_leading_comments(sql).trim();
    let stmt = trimmed.trim_end_matches(|c: char| c == ';' || c.is_ascii_whitespace());
    crate::protocol::starts_with_ci(stmt, "RESET")
        && stmt[5..].starts_with(|c: char| c.is_ascii_whitespace())
        && stmt[5..].trim().eq_ignore_ascii_case(guc_name)
}

/// Detect `SET [SESSION | LOCAL] helios.shard (= | TO) <val>` or `RESET helios.shard`.
pub fn parse_set_helios_shard(sql: &str) -> Option<Result<Option<String>, String>> {
    if is_reset_guc(sql, "helios.shard") {
        return Some(Ok(None));
    }
    let val = parse_set_guc_value(sql, "helios.shard")?;
    if val.is_empty() || val.eq_ignore_ascii_case("default") || val.eq_ignore_ascii_case("auto") {
        Some(Ok(None))
    } else {
        Some(Ok(Some(val)))
    }
}

/// Detect `SET [SESSION | LOCAL] helios.tenant (= | TO) <val>` or `RESET helios.tenant`.
pub fn parse_set_helios_tenant(sql: &str) -> Option<Option<String>> {
    if is_reset_guc(sql, "helios.tenant") {
        return Some(None);
    }
    let val = parse_set_guc_value(sql, "helios.tenant")?;
    if val.is_empty() || val.eq_ignore_ascii_case("default") {
        Some(None)
    } else {
        Some(Some(val))
    }
}

/// Detect `SHOW helios.tenant`.
pub fn is_show_helios_tenant(sql: &str) -> bool {
    let trimmed = crate::protocol::skip_leading_comments(sql).trim();
    let stmt = trimmed.trim_end_matches(|c: char| c == ';' || c.is_ascii_whitespace());
    crate::protocol::starts_with_ci(stmt, "SHOW")
        && stmt[4..].starts_with(|c: char| c.is_ascii_whitespace())
        && stmt[4..].trim().eq_ignore_ascii_case("helios.tenant")
}

/// Detect `RESET ALL` or `DISCARD ALL`.
pub fn is_reset_or_discard_all(sql: &str) -> bool {
    let trimmed = crate::protocol::skip_leading_comments(sql).trim();
    let stmt = trimmed.trim_end_matches(|c: char| c == ';' || c.is_ascii_whitespace());
    let (toks, _) = tokenize_sql(stmt);
    toks.len() == 2 && (toks[0].is_kw("RESET") || toks[0].is_kw("DISCARD")) && toks[1].is_kw("ALL")
}

/// Parse `CREATE [TEMP|TEMPORARY|UNLOGGED] TABLE [IF NOT EXISTS] [schema.]tbl (col1 ..., ...)`
/// returning `(raw_table_name, normalized_column_names)`.
pub fn parse_create_table_columns(sql: &str) -> Option<(String, Vec<String>)> {
    let (toks, _) = tokenize_sql(sql);
    if !toks.first().is_some_and(|t| t.is_kw("CREATE")) {
        return None;
    }
    let mut pos = 1usize;
    while let Some(t) = toks.get(pos) {
        if t.is_kw("TEMP") || t.is_kw("TEMPORARY") || t.is_kw("UNLOGGED") {
            pos += 1;
        } else {
            break;
        }
    }
    if !toks.get(pos).is_some_and(|t| t.is_kw("TABLE")) {
        return None;
    }
    pos += 1;
    if toks.get(pos).is_some_and(|t| t.is_kw("IF")) {
        pos += 1;
        if toks.get(pos).is_some_and(|t| t.is_kw("NOT")) {
            pos += 1;
        }
        if toks.get(pos).is_some_and(|t| t.is_kw("EXISTS")) {
            pos += 1;
        }
    }
    let (tbl, _) = read_qualified_table(&toks, pos)?;
    let mut i = if matches!(toks.get(pos + 1), Some(Tok::Sym("."))) {
        pos + 3
    } else {
        pos + 1
    };
    if !matches!(toks.get(i), Some(Tok::Sym("("))) {
        return None;
    }
    i += 1;
    let mut cols = Vec::new();
    let mut depth = 1usize;
    let mut at_item_start = true;
    while i < toks.len() && depth > 0 {
        match &toks[i] {
            Tok::Sym("(") => {
                depth += 1;
                at_item_start = false;
            }
            Tok::Sym(")") => {
                depth = depth.saturating_sub(1);
                at_item_start = false;
                if depth == 0 {
                    break;
                }
            }
            Tok::Sym(",") if depth == 1 => {
                at_item_start = true;
            }
            tok if depth == 1 && at_item_start => {
                at_item_start = false;
                let is_constraint = tok.is_kw("CONSTRAINT")
                    || tok.is_kw("PRIMARY")
                    || tok.is_kw("UNIQUE")
                    || tok.is_kw("FOREIGN")
                    || tok.is_kw("CHECK")
                    || tok.is_kw("EXCLUDE")
                    || tok.is_kw("LIKE")
                    || tok.is_kw("SHARD");
                if !is_constraint {
                    if let Some(col_name) = tok.as_ident() {
                        cols.push(col_name);
                    }
                }
            }
            _ => {
                at_item_start = false;
            }
        }
        i += 1;
    }
    (!cols.is_empty()).then_some((tbl, cols))
}

/// Return `Some(raw_table_name)` when `sql` is `ALTER TABLE` or `DROP TABLE` DDL.
pub fn parse_alter_or_drop_table(sql: &str) -> Option<String> {
    let (toks, _) = tokenize_sql(sql);
    let is_alter_or_drop = toks
        .first()
        .is_some_and(|t| t.is_kw("ALTER") || t.is_kw("DROP"))
        && toks.get(1).is_some_and(|t| t.is_kw("TABLE"));
    if !is_alter_or_drop {
        return None;
    }
    let mut p = 2usize;
    if toks.get(p).is_some_and(|t| t.is_kw("IF")) {
        p += 1;
        if toks.get(p).is_some_and(|t| t.is_kw("EXISTS")) {
            p += 1;
        }
    }
    if toks.get(p).is_some_and(|t| t.is_kw("ONLY")) {
        p += 1;
    }
    let (tbl, _) = read_qualified_table(&toks, p)?;
    Some(tbl)
}

/// Return `Some(raw_table)` when `sql` is a columnless `INSERT` or `COPY` targeting a
/// sharded table whose ordered column list has not yet been learned/configured in `snap`.
pub fn columnless_write_needs_schema(sql: &str, snap: &ShardMapSnapshot) -> Option<String> {
    let (toks, _) = tokenize_sql(sql);
    let first = toks.first()?;
    let (raw_t, has_col_list) = if first.is_kw("INSERT") {
        let into_pos = if toks.get(1).is_some_and(|t| t.is_kw("INTO")) {
            2
        } else {
            1
        };
        let (tbl, _) = read_qualified_table(&toks, into_pos)?;
        let after = if matches!(toks.get(into_pos + 1), Some(Tok::Sym("."))) {
            into_pos + 3
        } else {
            into_pos + 1
        };
        (tbl, matches!(toks.get(after), Some(Tok::Sym("("))))
    } else if first.is_kw("COPY") {
        let (tbl, _) = read_qualified_table(&toks, 1)?;
        let after = if matches!(toks.get(2), Some(Tok::Sym("."))) {
            4
        } else {
            2
        };
        (tbl, matches!(toks.get(after), Some(Tok::Sym("("))))
    } else {
        return None;
    };
    if has_col_list {
        return None;
    }
    let policy = snap.table(&raw_t)?;
    if policy.class == TableShardClass::Sharded
        && !policy.key_columns.is_empty()
        && policy.columns.is_empty()
    {
        Some(raw_t)
    } else {
        None
    }
}

/// Format an `EXPLAIN SHARD` PG-wire Simple-Query response for a [`RoutePlan`].
pub fn format_explain_shard_lines(plan: &RoutePlan, snap: &ShardMapSnapshot) -> Vec<String> {
    let mut lines = Vec::new();
    lines.push(format!(
        "HeliosProxy Shard Plan (map_version={})",
        snap.version
    ));
    lines.push(format!("  Reason: {}", plan.reason().as_str()));
    match plan {
        RoutePlan::SingleShard {
            shard_id,
            target_addr,
            slot,
            table,
            is_write,
            ..
        } => {
            lines.push(format!(
                "  Action: single_shard ({})",
                if *is_write { "write" } else { "read" }
            ));
            lines.push(format!("  Shard: {shard_id} ({target_addr})"));
            if let Some(s) = slot {
                lines.push(format!("  Slot: {s} / 16384"));
            }
            if let Some(t) = table {
                lines.push(format!("  Table: {t}"));
            }
        }
        RoutePlan::ScatterRead {
            shard_indices,
            table,
            ..
        } => {
            let ids: Vec<&str> = shard_indices
                .iter()
                .filter_map(|&i| snap.shards.get(i).map(|s| s.id.as_str()))
                .collect();
            lines.push("  Action: scatter_gather_read".to_string());
            lines.push(format!(
                "  Target Shards ({}): {}",
                ids.len(),
                ids.join(", ")
            ));
            if let Some(t) = table {
                lines.push(format!("  Table: {t}"));
            }
        }
        RoutePlan::MultiRowInsertSplit {
            table,
            per_shard_rows,
            ..
        } => {
            lines.push("  Action: multi_row_insert_split".to_string());
            lines.push(format!("  Table: {table}"));
            for (idx, rows) in per_shard_rows {
                if let Some(s) = snap.shards.get(*idx) {
                    lines.push(format!("  Shard {}: {} rows", s.id, rows.len()));
                }
            }
        }
        RoutePlan::CopySplit { table, .. } => {
            lines.push(format!("  Action: copy_from_split (table={table})"));
        }
        RoutePlan::BroadcastWrite {
            shard_indices,
            table,
            set_broadcaster_guc,
            ..
        } => {
            lines.push(format!(
                "  Action: broadcast_write (shards={}, reference_guc={set_broadcaster_guc})",
                shard_indices.len()
            ));
            if let Some(t) = table {
                lines.push(format!("  Table: {t}"));
            }
        }
        RoutePlan::DdlFanOut {
            shard_indices,
            tables,
            ..
        } => {
            lines.push(format!(
                "  Action: ddl_fanout (shards={}, tables={tables:?})",
                shard_indices.len()
            ));
        }
        RoutePlan::Refuse {
            sqlstate, message, ..
        } => {
            lines.push(format!("  Action: refuse (SQLSTATE {sqlstate})"));
            lines.push(format!("  Detail: {message}"));
        }
        RoutePlan::Passthrough => {
            lines.push("  Action: unsharded_passthrough".to_string());
        }
    }
    lines
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{ShardGroupConfig, ShardedTableConfig, ShardingConfig};

    fn test_snapshot() -> ShardMapSnapshot {
        let mut cfg = ShardingConfig {
            enabled: true,
            ..Default::default()
        };
        cfg.shards = vec![
            ShardGroupConfig {
                id: "shard-0".into(),
                primary: "127.0.0.1:5431".into(),
                slot_ranges: vec![(0, 8191)],
                list_values: vec!["free".into()],
                range_bounds: Some(("A".into(), "M".into())),
                region: Some("us-east".into()),
                tenants: vec!["acme".into()],
                schemas: vec!["tenant_a".into()],
                ..Default::default()
            },
            ShardGroupConfig {
                id: "shard-1".into(),
                primary: "127.0.0.1:5432".into(),
                slot_ranges: vec![(8192, 16383)],
                list_values: vec!["enterprise".into()],
                range_bounds: Some(("M".into(), "Z".into())),
                region: Some("eu-west".into()),
                tenants: vec!["globex".into()],
                schemas: vec!["tenant_b".into()],
                ..Default::default()
            },
        ];
        cfg.tables = vec![
            ShardedTableConfig {
                name: "orders".into(),
                class: TableShardClass::Sharded,
                key_columns: vec![ShardKeyColumn {
                    name: "customer_id".into(),
                    family: KeyFamily::Integer,
                }],
                colocation_group: Some("commerce".into()),
                ..Default::default()
            },
            ShardedTableConfig {
                name: "order_items".into(),
                class: TableShardClass::Sharded,
                key_columns: vec![ShardKeyColumn {
                    name: "customer_id".into(),
                    family: KeyFamily::Integer,
                }],
                colocation_group: Some("commerce".into()),
                ..Default::default()
            },
            ShardedTableConfig {
                name: "users".into(),
                class: TableShardClass::Sharded,
                key_columns: vec![ShardKeyColumn {
                    name: "user_id".into(),
                    family: KeyFamily::Integer,
                }],
                colocation_group: Some("accounts".into()),
                ..Default::default()
            },
            ShardedTableConfig {
                name: "countries".into(),
                class: TableShardClass::Reference,
                ..Default::default()
            },
            ShardedTableConfig {
                name: "plans".into(),
                class: TableShardClass::Sharded,
                key_columns: vec![ShardKeyColumn {
                    name: "tier".into(),
                    family: KeyFamily::Text,
                }],
                function: Some(ShardFunction::List),
                ..Default::default()
            },
            ShardedTableConfig {
                name: "ledger".into(),
                class: TableShardClass::Sharded,
                key_columns: vec![ShardKeyColumn {
                    name: "region_key".into(),
                    family: KeyFamily::Text,
                }],
                function: Some(ShardFunction::Range),
                ..Default::default()
            },
            ShardedTableConfig {
                name: "eu_profiles".into(),
                class: TableShardClass::Sharded,
                key_columns: vec![ShardKeyColumn {
                    name: "id".into(),
                    family: KeyFamily::Integer,
                }],
                residency_column: Some("region".into()),
                ..Default::default()
            },
        ];
        ShardMapSnapshot::from_config(&cfg)
    }

    /// The cache holds statements that come again: no bulk load, and never
    /// more than its limit.
    /// PostgreSQL ends a `--` comment at a carriage return too.
    #[test]
    fn a_value_after_a_comment_ended_by_a_carriage_return_is_set() {
        let binds = [BindValue::Text("a".into())];
        assert_eq!(
            substitute_pg_binds("SELECT 1 -- $1\r, $1", &binds),
            "SELECT 1 -- $1\r, 'a'"
        );
    }

    #[test]
    fn plan_cache_keeps_what_can_come_again() {
        let cache = RoutingPlanCache::new();
        let snap = test_snapshot();
        let plan = |sql: &str| cache.plan(sql, &[], &snap, None, None);
        plan("INSERT INTO orders (customer_id, v) VALUES (1, 'a'), (2, 'b')");
        assert_eq!(cache.entries.len(), 0);
        plan("INSERT INTO orders (customer_id, v) VALUES ($1, 'new'), ($2, 'new')");
        plan("SELECT * FROM orders");
        assert_eq!(cache.entries.len(), 2);
        for id in 0..PLAN_CACHE_CAP {
            plan(&format!("SELECT * FROM orders WHERE customer_id = {id}"));
        }
        assert!(cache.entries.len() <= PLAN_CACHE_CAP);
        plan("SELECT * FROM orders");
        assert!(cache.entries.contains_key("SELECT * FROM orders"));
    }

    #[test]
    fn routes_sql_bind_hints_list_range_reference_and_refuses_keyless_writes() {
        let snap = test_snapshot();
        let cache = RoutingPlanCache::new();

        // integer 42 -> hdb_slot_v1 slot 8039 -> shard-0
        match cache.plan(
            "SELECT * FROM orders WHERE customer_id = 42",
            &[],
            &snap,
            None,
            None,
        ) {
            RoutePlan::SingleShard {
                shard_id,
                slot,
                reason,
                ..
            } => {
                assert_eq!(shard_id, "shard-0");
                assert_eq!(slot, Some(8039));
                assert_eq!(reason, RouteReason::KeyFoundSql);
            }
            other => panic!("unexpected plan: {other:?}"),
        }

        // integer 0 -> slot 4134 (shard-0), integer 4294967297? Find one in shard-1 via Bind binary int8(7) or similar!
        // Integer 2^62? Let's test `bigint max` = 9223372036854775807 -> slot 14168 (shard-1) via binary Bind!
        let bind_max = vec![BindValue::Binary {
            oid: Some(20),
            bytes: i64::MAX.to_be_bytes().to_vec(),
        }];
        match cache.plan(
            "SELECT * FROM orders WHERE customer_id = $1",
            &bind_max,
            &snap,
            None,
            None,
        ) {
            RoutePlan::SingleShard {
                shard_id,
                slot,
                reason,
                ..
            } => {
                assert_eq!(shard_id, "shard-1");
                assert_eq!(slot, Some(14168));
                assert_eq!(reason, RouteReason::KeyFoundBind);
            }
            other => panic!("unexpected bind plan: {other:?}"),
        }

        // Non-colocated join refused cleanly.
        match cache.plan(
            "SELECT * FROM orders o JOIN users u ON o.customer_id = u.user_id WHERE o.customer_id = 42",
            &[],
            &snap,
            None,
            None,
        ) {
            RoutePlan::Refuse { sqlstate, reason, .. } => {
                assert_eq!(sqlstate, "0A000");
                assert_eq!(reason, RouteReason::RefusedNonColocatedJoin);
            }
            other => panic!("expected refusal: {other:?}"),
        }

        // Colocated join allowed!
        match cache.plan(
            "SELECT * FROM orders o JOIN order_items i ON o.customer_id = i.customer_id WHERE o.customer_id = 42",
            &[],
            &snap,
            None,
            None,
        ) {
            RoutePlan::SingleShard { shard_id, .. } => assert_eq!(shard_id, "shard-0"),
            other => panic!("expected colocated single shard: {other:?}"),
        }

        // Keyless UPDATE refused by default, allowed with /*helios:shard=all*/.
        match cache.plan("UPDATE orders SET total = 0", &[], &snap, None, None) {
            RoutePlan::Refuse {
                sqlstate,
                message,
                reason,
            } => {
                assert_eq!(sqlstate, "0A000");
                assert_eq!(reason, RouteReason::RefusedKeylessWrite);
                assert!(message.contains("/*helios:shard=all*/"), "{message}");
            }
            other => panic!("expected keyless write refusal: {other:?}"),
        }
        match cache.plan(
            "/*helios:shard=all*/ UPDATE orders SET total = 0",
            &[],
            &snap,
            None,
            None,
        ) {
            RoutePlan::BroadcastWrite {
                shard_indices,
                reason,
                ..
            } => {
                assert_eq!(shard_indices, vec![0, 1]);
                assert_eq!(reason, RouteReason::HintOverride);
            }
            other => panic!("expected fanout override: {other:?}"),
        }

        // List & Range sharding
        match cache.plan(
            "SELECT * FROM plans WHERE tier = 'enterprise'",
            &[],
            &snap,
            None,
            None,
        ) {
            RoutePlan::SingleShard { shard_id, .. } => assert_eq!(shard_id, "shard-1"),
            other => panic!("expected list shard-1: {other:?}"),
        }
        match cache.plan(
            "SELECT * FROM ledger WHERE region_key = 'Beta'",
            &[],
            &snap,
            None,
            None,
        ) {
            RoutePlan::SingleShard { shard_id, .. } => assert_eq!(shard_id, "shard-0"),
            other => panic!("expected range shard-0: {other:?}"),
        }

        // Reference table: read local, write broadcast with GUC flag.
        match cache.plan("SELECT * FROM countries", &[], &snap, None, None) {
            RoutePlan::SingleShard {
                reason,
                is_write: false,
                ..
            } => {
                assert_eq!(reason, RouteReason::ReferenceLocalRead);
            }
            other => panic!("expected local ref read: {other:?}"),
        }
        match cache.plan(
            "INSERT INTO countries (code) VALUES ('GR')",
            &[],
            &snap,
            None,
            None,
        ) {
            RoutePlan::BroadcastWrite {
                set_broadcaster_guc: true,
                reason,
                ..
            } => {
                assert_eq!(reason, RouteReason::ReferenceBroadcast);
            }
            other => panic!("expected ref broadcast: {other:?}"),
        }

        // Multi-row INSERT split across shards: 42 -> shard-0, i64::MAX -> shard-1
        match cache.plan(
            "INSERT INTO orders (customer_id, amount) VALUES (42, 10), (9223372036854775807, 20)",
            &[],
            &snap,
            None,
            None,
        ) {
            RoutePlan::MultiRowInsertSplit { per_shard_rows, .. } => {
                assert_eq!(per_shard_rows.len(), 2);
                assert_eq!(per_shard_rows[&0][0].0, 1);
                assert_eq!(per_shard_rows[&1][0].0, 2);
            }
            other => panic!("expected multi-row insert split: {other:?}"),
        }
    }

    #[test]
    fn substitute_pg_binds_typed_handles_numeric_oids_and_arithmetic_context() {
        let binds = vec![
            BindValue::Text("-13543".into()),
            BindValue::Text("1077".into()),
        ];
        // With explicit int4 OIDs: both emitted unquoted.
        assert_eq!(
            substitute_pg_binds_typed(
                "UPDATE pgbench_tellers SET tbalance = tbalance + $1 WHERE tid = $2",
                &binds,
                &[23, 23]
            ),
            "UPDATE pgbench_tellers SET tbalance = tbalance + -13543 WHERE tid = 1077"
        );
        // Without explicit OIDs (`oid = 0` from PQprepare): `+ $1` is unquoted numeric,
        // while `WHERE name = $2` keeps `'1077'` quoted for text safety.
        assert_eq!(
            substitute_pg_binds_typed("UPDATE t SET bal = bal + $1 WHERE name = $2", &binds, &[]),
            "UPDATE t SET bal = bal + -13543 WHERE name = '1077'"
        );
    }

    #[test]
    fn multibyte_statements_are_read_like_ascii_ones() {
        let twins = crate::protocol::multibyte_twins;
        for (text, twin) in twins("EXPLAIN SHARD SELECT 1") {
            let inner = |sql: &str| parse_explain_shard(sql).map(str::len);
            assert_eq!(inner(&text), inner(&twin), "{text}");
        }
        for base in [
            "SET helios.tenant TO 'acme'",
            "SET SESSION helios.tenant = 'acme'",
            "SET LOCAL helios.shard = 's1'",
            "RESET helios.shard",
            "SHOW helios.tenant",
        ] {
            let read = |sql: &str| {
                (
                    parse_set_helios_tenant(sql).map(|v| v.map(|v| v.len())),
                    parse_set_helios_shard(sql).map(|r| r.map(|v| v.map(|v| v.len()))),
                    is_show_helios_tenant(sql),
                )
            };
            for (text, twin) in twins(base) {
                assert_eq!(read(&text), read(&twin), "{text}");
            }
        }
        for (text, twin) in twins("INSERT INTO t (a) VALUES (1)") {
            let at = |sql: &str| find_keyword_byte_offset(sql, "VALUES");
            assert_eq!(at(&text), at(&twin), "{text}");
        }
        for base in [" (1), (2) ON CONFLICT DO NOTHING", " (1) RETURNING id"] {
            let tuples = |sql: &str| split_values_tuples(sql).join("|").len();
            for (text, twin) in twins(base) {
                assert_eq!(tuples(&text), tuples(&twin), "{text}");
            }
        }
        for base in ["SELECT a FROM t LIMIT", "SELECT a FROM t WHERE b ="] {
            for (text, twin) in twins(base) {
                assert_eq!(
                    preceding_numeric_context(&text),
                    preceding_numeric_context(&twin),
                    "{text}"
                );
            }
        }
    }

    #[test]
    fn bound_values_leave_the_text_around_them_unchanged() {
        let binds = [BindValue::Text("1".into())];
        assert_eq!(
            substitute_pg_binds(
                "SELECT 'é''é', \"表\" /* 🦀 */ FROM \"é\" WHERE n = 'ß' AND é = $1 -- é",
                &binds
            ),
            "SELECT 'é''é', \"表\" /* 🦀 */ FROM \"é\" WHERE n = 'ß' AND é = '1' -- é"
        );
        let base = "SELECT 'a', \"b\" FROM t WHERE c = $1";
        for (text, twin) in crate::protocol::multibyte_twins(base) {
            assert_eq!(
                substitute_pg_binds(&text, &binds).len(),
                substitute_pg_binds(&twin, &binds).len(),
                "{text}"
            );
        }
    }

    #[test]
    fn columnless_insert_refuses_until_columns_known_and_routes_nonfirst_key() {
        let mut cfg = ShardingConfig {
            enabled: true,
            default_function: ShardFunction::HdbSlotV1,
            keyless_write: KeylessWritePolicy::Refuse,
            shards: vec![
                ShardGroupConfig {
                    id: "shard-0".into(),
                    primary: "127.0.0.1:5431".into(),
                    slot_ranges: vec![(0, 8191)],
                    ..Default::default()
                },
                ShardGroupConfig {
                    id: "shard-1".into(),
                    primary: "127.0.0.1:5432".into(),
                    slot_ranges: vec![(8192, 16383)],
                    ..Default::default()
                },
            ],
            tables: vec![ShardedTableConfig {
                name: "orders".into(),
                class: TableShardClass::Sharded,
                key_columns: vec![ShardKeyColumn {
                    name: "customer_id".into(),
                    family: KeyFamily::Integer,
                }],
                ..Default::default()
            }],
            ..Default::default()
        };
        let map = super::super::map::ShardMap::from_config(&cfg);
        let cache = RoutingPlanCache::new();

        // Pick two integer keys hashing to distinct shards (`42` -> shard-0).
        let k_s0: i64 = 42;
        let (_, s0_slot) = hdb_slot_v1(&[KeyDatum::Int8(k_s0)]).unwrap();
        assert!(s0_slot < 8192);
        let k_s1: i64 = (1i64..200)
            .find(|&v| hdb_slot_v1(&[KeyDatum::Int8(v)]).unwrap().1 >= 8192)
            .expect("integer key for shard-1");

        // 1. Unknown column list -> must fail closed (`0A000`), never route by column 0.
        let snap_unknown = map.snapshot();
        match cache.plan(
            &format!("INSERT INTO orders VALUES ({k_s1}, {k_s0}, 'x')"),
            &[],
            &snap_unknown,
            None,
            None,
        ) {
            RoutePlan::Refuse {
                sqlstate, reason, ..
            } => {
                assert_eq!(sqlstate, "0A000");
                assert_eq!(reason, RouteReason::RefusedKeylessWrite);
            }
            other => panic!("expected fail-closed refusal before schema known: {other:?}"),
        }

        // 2. Capture CREATE TABLE columns cleanly (ignoring PK / SHARD KEY constraints).
        let (tbl, parsed_cols) = parse_create_table_columns(
            "CREATE TABLE IF NOT EXISTS orders (seq_id INT PRIMARY KEY, customer_id BIGINT NOT NULL, note TEXT, SHARD KEY (customer_id))",
        )
        .expect("parse CREATE TABLE columns");
        assert_eq!(tbl, "orders");
        assert_eq!(parsed_cols, vec!["seq_id", "customer_id", "note"]);
        map.set_table_columns(&tbl, parsed_cols);
        let snap_known = map.snapshot();

        // 3. Columnless INSERT routes by 2nd column (`customer_id`), NOT 1st column (`seq_id`).
        let sql_columnless = format!("INSERT INTO orders VALUES ({k_s1}, {k_s0}, 'x')");
        let sql_explicit =
            format!("INSERT INTO orders (seq_id, customer_id, note) VALUES ({k_s1}, {k_s0}, 'x')");
        let explicit_shard = match cache.plan(&sql_explicit, &[], &snap_known, None, None) {
            RoutePlan::SingleShard { shard_id, .. } => shard_id,
            other => panic!("expected explicit SingleShard: {other:?}"),
        };
        assert_eq!(explicit_shard, "shard-0");
        match cache.plan(&sql_columnless, &[], &snap_known, None, None) {
            RoutePlan::SingleShard {
                shard_id,
                slot,
                is_write: true,
                ..
            } => {
                assert_eq!(shard_id, explicit_shard);
                assert_eq!(slot, Some(s0_slot));
            }
            other => panic!("expected SingleShard via 2nd column: {other:?}"),
        }

        // 4. Multi-row columnless INSERT splits across shards using column index 1.
        match cache.plan(
            &format!("INSERT INTO orders VALUES (1, {k_s0}, 'a'), (2, {k_s1}, 'b')"),
            &[],
            &snap_known,
            None,
            None,
        ) {
            RoutePlan::MultiRowInsertSplit { per_shard_rows, .. } => {
                assert_eq!(per_shard_rows.len(), 2);
                assert_eq!(per_shard_rows[&0][0].0, 1);
                assert_eq!(per_shard_rows[&1][0].0, 2);
            }
            other => panic!("expected MultiRowInsertSplit: {other:?}"),
        }

        // 5. Columnless COPY FROM STDIN preserves `columns.is_empty()` for relay lookup.
        cfg.tables[0].columns = Vec::new();
        let snap_copy = ShardMapSnapshot::from_config(&cfg);
        match cache.plan("COPY orders FROM STDIN", &[], &snap_copy, None, None) {
            RoutePlan::CopySplit {
                table,
                columns,
                reason,
                ..
            } => {
                assert_eq!(table, "orders");
                assert!(columns.is_empty(), "expected empty CopySplit columns");
                assert_eq!(reason, RouteReason::CopySplit);
            }
            other => panic!("expected CopySplit: {other:?}"),
        }
    }

    #[test]
    fn auto_key_family_infers_text_and_preserves_int8_slots() {
        // Verify deserializing a table entry with omitted `family` defaults to `KeyFamily::Auto`.
        let parsed: ShardedTableConfig = toml::from_str(
            r#"
name = "items"
key_columns = [{ name = "k" }]
"#,
        )
        .expect("parse ShardedTableConfig without family");
        assert_eq!(parsed.key_columns[0].family, KeyFamily::Auto);

        let cfg = ShardingConfig {
            enabled: true,
            default_function: ShardFunction::HdbSlotV1,
            shards: vec![
                ShardGroupConfig {
                    id: "shard-0".into(),
                    primary: "127.0.0.1:5431".into(),
                    slot_ranges: vec![(0, 8191)],
                    ..Default::default()
                },
                ShardGroupConfig {
                    id: "shard-1".into(),
                    primary: "127.0.0.1:5432".into(),
                    slot_ranges: vec![(8192, 16383)],
                    ..Default::default()
                },
            ],
            tables: vec![
                parsed,
                ShardedTableConfig {
                    name: "items_int".into(),
                    class: TableShardClass::Sharded,
                    key_columns: vec![ShardKeyColumn {
                        name: "k".into(),
                        family: KeyFamily::Integer,
                    }],
                    ..Default::default()
                },
                ShardedTableConfig {
                    name: "items_txt".into(),
                    class: TableShardClass::Sharded,
                    key_columns: vec![ShardKeyColumn {
                        name: "k".into(),
                        family: KeyFamily::Text,
                    }],
                    ..Default::default()
                },
                ShardedTableConfig {
                    name: "tenant_tbl".into(),
                    class: TableShardClass::Sharded,
                    function: Some(ShardFunction::Tenant),
                    key_columns: vec![ShardKeyColumn {
                        name: "t".into(),
                        family: KeyFamily::Auto,
                    }],
                    ..Default::default()
                },
            ],
            ..Default::default()
        };
        let snap = ShardMapSnapshot::from_config(&cfg);
        let cache = RoutingPlanCache::new();

        // 1. Integer literal routes identically to explicit KeyFamily::Integer (`Int8(42)` -> slot 8039).
        let expect_int = cache.plan(
            "SELECT * FROM items_int WHERE k = 42",
            &[],
            &snap,
            None,
            None,
        );
        let got_int_unquoted =
            cache.plan("SELECT * FROM items WHERE k = 42", &[], &snap, None, None);
        let got_int_quoted =
            cache.plan("SELECT * FROM items WHERE k = '42'", &[], &snap, None, None);
        assert_eq!(slot_of(&got_int_unquoted), slot_of(&expect_int));
        assert_eq!(slot_of(&got_int_quoted), slot_of(&expect_int));

        // 2. Non-integer text literal hashes cleanly via Text (whereas Integer rejects `22003`).
        let expect_txt = cache.plan(
            "SELECT * FROM items_txt WHERE k = 'acme-corp'",
            &[],
            &snap,
            None,
            None,
        );
        let got_txt = cache.plan(
            "SELECT * FROM items WHERE k = 'acme-corp'",
            &[],
            &snap,
            None,
            None,
        );
        assert_eq!(slot_of(&got_txt), slot_of(&expect_txt));
        match cache.plan(
            "SELECT * FROM items_int WHERE k = 'acme-corp'",
            &[],
            &snap,
            None,
            None,
        ) {
            RoutePlan::Refuse { sqlstate, .. } => assert_eq!(sqlstate, "22003"),
            other => panic!("expected 22003 for explicit Integer table: {other:?}"),
        }

        // 3. On `Tenant` (and List/Range/Schema), Auto normalizes to Text even for numeric strings.
        let tp = snap.tables.get("tenant_tbl").expect("tenant_tbl placement");
        assert_eq!(tp.key_columns[0].family, KeyFamily::Text);
        let (_, numeric_txt_slot) = hdb_slot_v1(&[KeyDatum::Text {
            value: "12345".into(),
            char_trimmed: false,
        }])
        .unwrap();
        let (_, tenant_slot) = resolve_shard_for_key(
            tp,
            &[parse_datum_for_family(tp.key_columns[0].family, "12345").unwrap()],
            &[Some("12345".into())],
            "tenant_tbl",
            &snap,
            None,
        )
        .unwrap();
        // Tenant fallback hashes as Text -> matches numeric_txt_slot owner.
        assert_eq!(
            snap.shard_for_slot(numeric_txt_slot),
            match cache.plan("SELECT * FROM tenant_tbl", &[], &snap, None, Some("12345"),) {
                RoutePlan::SingleShard { shard_idx, .. } => Some(shard_idx),
                other => panic!("expected SingleShard: {other:?}"),
            }
        );
        let _ = tenant_slot;
    }

    fn slot_of(plan: &RoutePlan) -> Option<u16> {
        match plan {
            RoutePlan::SingleShard { slot, .. } => *slot,
            other => panic!("expected SingleShard, got {other:?}"),
        }
    }

    #[test]
    fn session_tenant_pins_predicate_less_and_filtered_reads() {
        // 1. Helper parsing coverage for SET / SHOW / RESET helios.tenant & DISCARD ALL.
        assert_eq!(
            parse_set_helios_tenant("SET helios.tenant = 'vip'"),
            Some(Some("vip".to_string()))
        );
        assert_eq!(
            parse_set_helios_tenant("SET LOCAL helios.tenant TO 'acme'"),
            Some(Some("acme".to_string()))
        );
        assert_eq!(
            parse_set_helios_tenant("SET helios.tenant = DEFAULT"),
            Some(None)
        );
        assert_eq!(
            parse_set_helios_tenant("SET helios.tenant = ''"),
            Some(None)
        );
        assert_eq!(parse_set_helios_tenant("RESET helios.tenant"), Some(None));
        assert!(is_show_helios_tenant("/*comment*/ SHOW helios.tenant;"));
        assert!(is_reset_or_discard_all("DISCARD ALL;"));
        assert!(is_reset_or_discard_all("RESET ALL"));

        let cfg = ShardingConfig {
            enabled: true,
            shards: vec![
                ShardGroupConfig {
                    id: "s0".into(),
                    primary: "127.0.0.1:5431".into(),
                    slot_ranges: vec![(0, 8191)],
                    tenants: vec!["vip".into()],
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
                name: "tenant_docs".into(),
                class: TableShardClass::Sharded,
                function: Some(ShardFunction::Tenant),
                key_columns: vec![ShardKeyColumn {
                    name: "tenant_id".into(),
                    family: KeyFamily::Auto,
                }],
                ..Default::default()
            }],
            ..Default::default()
        };
        let snap = ShardMapSnapshot::from_config(&cfg);
        let cache = RoutingPlanCache::new();

        // 2. Pinned session tenant routes both predicate-less and non-key filtered SELECT to s0.
        for sql in [
            "SELECT * FROM tenant_docs",
            "SELECT * FROM tenant_docs WHERE status = 'open'",
        ] {
            match cache.plan(sql, &[], &snap, None, Some("vip")) {
                RoutePlan::SingleShard {
                    shard_id,
                    is_write: false,
                    ..
                } => assert_eq!(shard_id, "s0", "sql={sql}"),
                other => panic!("expected pinned SingleShard for {sql}: {other:?}"),
            }
        }

        // 3. Unpinned session tenant uses hdb_slot_v1 hash fallback consistently for reads & writes.
        let hashed_org = (0..1000)
            .map(|i| format!("unpinned-org-{i}"))
            .find(|cand| {
                hdb_slot_v1(&[KeyDatum::Text {
                    value: cand.clone(),
                    char_trimmed: false,
                }])
                .unwrap()
                .1 >= 8192
            })
            .expect("unpinned tenant hashing to s1");
        let expect_from_where = match cache.plan(
            &format!("SELECT * FROM tenant_docs WHERE tenant_id = '{hashed_org}'"),
            &[],
            &snap,
            None,
            None,
        ) {
            RoutePlan::SingleShard { shard_id, .. } => shard_id,
            other => panic!("expected explicit WHERE SingleShard: {other:?}"),
        };
        assert_eq!(expect_from_where, "s1");
        for sql in [
            "SELECT * FROM tenant_docs",
            "SELECT * FROM tenant_docs WHERE status = 'open'",
        ] {
            match cache.plan(sql, &[], &snap, None, Some(&hashed_org)) {
                RoutePlan::SingleShard {
                    shard_id,
                    is_write: false,
                    ..
                } => assert_eq!(shard_id, "s1", "sql={sql}"),
                other => panic!("expected hash-fallback SingleShard for {sql}: {other:?}"),
            }
        }

        // 4. Explicit WHERE tenant_id overrides session tenant.
        match cache.plan(
            "SELECT * FROM tenant_docs WHERE tenant_id = 'vip'",
            &[],
            &snap,
            None,
            Some(&hashed_org),
        ) {
            RoutePlan::SingleShard { shard_id, .. } => assert_eq!(shard_id, "s0"),
            other => panic!("expected WHERE override to s0: {other:?}"),
        }

        // 5. Without session tenant or WHERE predicate, SELECT scatters across all shards.
        match cache.plan("SELECT * FROM tenant_docs", &[], &snap, None, None) {
            RoutePlan::ScatterRead { shard_indices, .. } => {
                assert_eq!(shard_indices, vec![0, 1]);
            }
            other => panic!("expected ScatterRead: {other:?}"),
        }
    }

    /// A `WITH` query that changes data counts as a write on its shard: it
    /// takes part in the two-phase commit and never runs on a replica.
    #[test]
    fn a_with_query_that_writes_is_a_write_on_its_shard() {
        let snap = test_snapshot();
        let cache = RoutingPlanCache::new();
        for (sql, writes) in [
            (
                "WITH d AS (DELETE FROM orders WHERE customer_id = 7 RETURNING total) \
                 SELECT * FROM d",
                true,
            ),
            (
                "with d as (select 1) insert into log select * from orders where customer_id = 7",
                true,
            ),
            (
                "WITH d AS (SELECT * FROM orders WHERE customer_id = 7) SELECT * FROM d",
                false,
            ),
            (
                "WITH d AS (SELECT * FROM orders WHERE customer_id = 7 FOR UPDATE) \
                 SELECT * FROM d",
                false,
            ),
            (
                "WITH d AS (SELECT '(DELETE' AS t FROM orders WHERE customer_id = 7) \
                 SELECT * FROM d",
                false,
            ),
        ] {
            match cache.plan(sql, &[], &snap, None, None) {
                RoutePlan::SingleShard { is_write, .. } => assert_eq!(is_write, writes, "{sql}"),
                other => panic!("expected one shard for {sql}: {other:?}"),
            }
            assert_eq!(writes_in_with(sql), writes, "{sql}");
        }
        // Over several shards its rows are still merged like those of a read.
        let all = "/*helios:shard=all*/ WITH d AS (DELETE FROM orders RETURNING total) \
                   SELECT * FROM d";
        assert!(matches!(
            cache.plan(all, &[], &snap, None, None),
            RoutePlan::ScatterRead { .. }
        ));
        assert!(writes_in_with(all));
        assert!(!writes_in_with("UPDATE orders SET total = 0"));
    }

    /// `helios.shard` does not place transaction control: a `BEGIN` that runs
    /// as a read of every shard would open a transaction the client is not in.
    #[test]
    fn a_shard_override_does_not_place_transaction_control() {
        let snap = test_snapshot();
        let cache = RoutingPlanCache::new();
        let plan = |sql: &str, shard: &str| cache.plan(sql, &[], &snap, Some(shard), None);
        for sql in [
            "BEGIN",
            "start transaction isolation level serializable;",
            "SAVEPOINT a",
            "RELEASE a",
            "ROLLBACK TO a",
            "SET TRANSACTION READ ONLY",
            "COMMIT",
            "END;",
            "ABORT",
        ] {
            assert!(matches!(plan(sql, "all"), RoutePlan::Passthrough), "{sql}");
        }
        assert!(matches!(
            cache.plan("/*helios:shard=all*/ BEGIN", &[], &snap, None, None),
            RoutePlan::Passthrough
        ));
        assert!(matches!(
            plan("SAVEPOINT a", "shard-1"),
            RoutePlan::Passthrough
        ));
        // One named shard opens the transaction, and holds the prepared one.
        for sql in ["BEGIN", "ROLLBACK PREPARED 'gid'"] {
            match plan(sql, "shard-1") {
                RoutePlan::SingleShard { shard_id, .. } => assert_eq!(shard_id, "shard-1"),
                other => panic!("expected shard-1 for {sql}: {other:?}"),
            }
        }
        // Everything else goes where the session says.
        for sql in ["VACUUM", "BEGIN; UPDATE orders SET total = 0; COMMIT"] {
            assert!(
                matches!(plan(sql, "all"), RoutePlan::ScatterRead { .. }),
                "{sql}"
            );
        }
        assert!(matches!(
            plan("UPDATE orders SET total = 0", "all"),
            RoutePlan::BroadcastWrite { .. }
        ));
    }
}
