//! SQL and Extended-Protocol (`Parse`/`Bind`) shard key extractor, plan cache,
//! colocation enforcement, keyless-write policy, and `EXPLAIN SHARD` (`PX-W09` `S1`).

#[cfg(test)]
use crate::config::ShardKeyColumn;
use crate::config::{KeyFamily, KeylessWritePolicy, ShardFunction, TableShardClass};
use crate::sql_lex::{Piece, Pieces};
use dashmap::DashMap;
use serde::Serialize;
use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;

use super::hash::{
    hdb_slot_v1, parse_datum_for_family_with_mode, pg_hash_slot, KeyDatum, ShardHashMode,
};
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
    FixedHomeShard,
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
            Self::FixedHomeShard => "fixed_home_shard",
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
        self.to_datum_with_mode(family, ShardHashMode::default())
    }

    pub fn to_datum_with_mode(
        &self,
        family: KeyFamily,
        mode: ShardHashMode,
    ) -> Result<KeyDatum, String> {
        match self {
            Self::Null => Ok(KeyDatum::Null),
            Self::Text(s) => {
                parse_datum_for_family_with_mode(family, s, mode).map_err(|e| e.to_string())
            }
            Self::Binary { oid, bytes } => match family {
                KeyFamily::Auto => match *oid {
                    Some(16) => self.to_datum_with_mode(KeyFamily::Boolean, mode),
                    Some(20 | 21 | 23) => self.to_datum_with_mode(KeyFamily::Integer, mode),
                    Some(700 | 701) => self.to_datum_with_mode(KeyFamily::Float, mode),
                    Some(2950) => self.to_datum_with_mode(KeyFamily::Uuid, mode),
                    Some(1082) => self.to_datum_with_mode(KeyFamily::Date, mode),
                    Some(1114 | 1184) => self.to_datum_with_mode(KeyFamily::Timestamp, mode),
                    Some(1083) => self.to_datum_with_mode(KeyFamily::Time, mode),
                    Some(17) => self.to_datum_with_mode(KeyFamily::Bytes, mode),
                    Some(19 | 25 | 1042 | 1043) => self.to_datum_with_mode(KeyFamily::Text, mode),
                    _ => {
                        if !bytes.contains(&0) {
                            if let Ok(s) = std::str::from_utf8(bytes) {
                                return parse_datum_for_family_with_mode(KeyFamily::Auto, s, mode)
                                    .map_err(|e| e.to_string());
                            }
                        }
                        if matches!(bytes.len(), 2 | 4 | 8) {
                            self.to_datum_with_mode(KeyFamily::Integer, mode)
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

/// Value extracted for one predicate/insert item: either a SQL literal, a `$n` placeholder,
/// or an expression whose value cannot be proved at routing time.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ExtractedExpr {
    Null,
    Literal(String),
    Param(usize), // 1-based `$n`
    Unprovable,
}

impl ExtractedExpr {
    fn resolve_with_mode(
        &self,
        family: KeyFamily,
        binds: &[BindValue],
        mode: ShardHashMode,
    ) -> Result<KeyDatum, (&'static str, String)> {
        match self {
            Self::Null => Ok(KeyDatum::Null),
            Self::Unprovable => Err((
                "0A000",
                "shard key expression cannot be proved at routing time".to_string(),
            )),
            Self::Literal(raw) => parse_datum_for_family_with_mode(family, raw, mode)
                .map_err(|e| ("22003", e.to_string())),
            Self::Param(idx) => {
                let bv = binds
                    .get(idx.saturating_sub(1))
                    .ok_or_else(|| ("22003", format!("missing bind parameter ${idx}")))?;
                bv.to_datum_with_mode(family, mode)
                    .map_err(|e| ("22003", e))
            }
        }
    }

    fn resolve_raw(&self, binds: &[BindValue]) -> Option<String> {
        match self {
            Self::Null | Self::Unprovable => None,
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
        /// Optional trailing `ON CONFLICT ...` / `RETURNING ...` clause preserved per shard.
        insert_suffix: String,
        per_shard_rows: HashMap<usize, Vec<(usize, String)>>,
        reason: RouteReason,
    },
    /// `COPY table [(cols)] FROM STDIN ...` requiring per-row splitting or reference broadcast.
    CopySplit {
        table: String,
        columns: Vec<String>,
        delimiter: char,
        is_csv: bool,
        has_header: bool,
        is_reference: bool,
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

#[derive(Debug, Clone)]
enum CopyOutTarget {
    Query(String),
    Table(String),
}

/// Cached structural extraction for repeatable query shapes.
#[derive(Debug, Clone)]
pub struct CachedShape {
    pub kind: StmtKind,
    pub raw_tables: Vec<String>,
    pub schemas: Vec<String>,
    /// For `INSERT`: `(table, column_names, tuples_raw_exprs_and_strings)`.
    pub insert_tuples: Option<ParsedInsertTuples>,
    /// Trailing `ON CONFLICT ...` / `RETURNING ...` suffix on `INSERT ... VALUES (...)`.
    insert_suffix: String,
    /// Predicate constraints `col -> list of value exprs` (multiple for `IN (...)`).
    pub eq_predicates: HashMap<String, Vec<ExtractedExpr>>,
    /// `COPY` header info if `CopyFrom`.
    pub copy_info: Option<(String, Vec<String>, char, bool, bool)>,
    /// `COPY (...) TO STDOUT` or `COPY tbl TO STDOUT` target when present.
    copy_out_target: Option<CopyOutTarget>,
    pub is_write: bool,
    /// Cached `has_write_in_with` flag so cache hits skip lexing entirely.
    has_write_in_with: bool,
    /// True when a `WITH` query contains a data-modifying `INSERT` CTE.
    has_insert_in_with: bool,
    /// Maps normalized alias or table name to normalized base table name.
    table_aliases: HashMap<String, String>,
    /// Strict top-level `AND`-conjunct equality/`IN` predicates with optional qualifier.
    qualified_eq_predicates: Vec<(Option<String>, String, Vec<ExtractedExpr>)>,
    /// Columns assigned in an `UPDATE ... SET ...` clause (normalized lowercase).
    updated_columns: Vec<String>,
    /// True when `sql` is a single transaction-control statement.
    is_tx_control_stmt: bool,
    /// True when `sql` invokes a sequence (`nextval`/`currval`/`setval`/`lastval`)
    /// or PostgreSQL advisory-lock function (`pg_advisory_*`/`pg_try_advisory_*`).
    has_home_pinned_fn: bool,
    /// True when a `SELECT` carries a row-locking clause (`FOR UPDATE` / `FOR SHARE`).
    has_row_lock: bool,
    /// Normalized CTE names declared in a leading `WITH [RECURSIVE]` clause.
    cte_names: Vec<String>,
}

fn is_home_pinned_fn_name(name: &str) -> bool {
    matches!(
        name.to_ascii_lowercase().as_str(),
        "nextval" | "currval" | "setval" | "lastval"
    ) || name.to_ascii_lowercase().starts_with("pg_advisory_")
        || name.to_ascii_lowercase().starts_with("pg_try_advisory_")
}

fn has_home_pinned_fn(toks: &[Tok<'_>]) -> bool {
    toks.windows(2).any(|pair| {
        matches!(pair[1], Tok::Sym("("))
            && pair[0]
                .as_ident()
                .is_some_and(|name| is_home_pinned_fn_name(&name))
    })
}

fn has_row_lock(toks: &[Tok<'_>]) -> bool {
    toks.windows(2).any(|pair| {
        pair[0].is_kw("FOR")
            && (pair[1].is_kw("UPDATE")
                || pair[1].is_kw("SHARE")
                || pair[1].is_kw("NO")
                || pair[1].is_kw("KEY"))
    })
}

fn is_system_catalog_table(raw_table: &str) -> bool {
    if let Some(schema) = extract_schema_name(raw_table) {
        if matches!(
            schema.as_str(),
            "pg_catalog" | "information_schema" | "pg_toast"
        ) {
            return true;
        }
    }
    normalize_ident(raw_table).starts_with("pg_")
}

fn extract_cte_names(toks: &[Tok<'_>], head_idx: usize) -> Vec<String> {
    if !toks.get(head_idx).is_some_and(|t| t.is_kw("WITH")) {
        return Vec::new();
    }
    let mut names = Vec::new();
    let mut p = head_idx + 1;
    if toks.get(p).is_some_and(|t| t.is_kw("RECURSIVE")) {
        p += 1;
    }
    while p < toks.len() {
        let Some(name) = toks[p].as_ident() else {
            break;
        };
        names.push(name);
        p += 1;
        // Optional column list `(c1, c2)`
        if matches!(toks.get(p), Some(Tok::Sym("("))) {
            let mut d = 0usize;
            while p < toks.len() {
                match toks[p] {
                    Tok::Sym("(") => d += 1,
                    Tok::Sym(")") => {
                        d = d.saturating_sub(1);
                        if d == 0 {
                            p += 1;
                            break;
                        }
                    }
                    _ => {}
                }
                p += 1;
            }
        }
        if toks.get(p).is_some_and(|t| t.is_kw("AS")) {
            p += 1;
        } else {
            break;
        }
        if toks.get(p).is_some_and(|t| t.is_kw("NOT")) {
            p += 1;
        }
        if toks.get(p).is_some_and(|t| t.is_kw("MATERIALIZED")) {
            p += 1;
        }
        if !matches!(toks.get(p), Some(Tok::Sym("("))) {
            break;
        }
        let mut d = 0usize;
        while p < toks.len() {
            match toks[p] {
                Tok::Sym("(") => d += 1,
                Tok::Sym(")") => {
                    d = d.saturating_sub(1);
                    if d == 0 {
                        p += 1;
                        break;
                    }
                }
                _ => {}
            }
            p += 1;
        }
        if matches!(toks.get(p), Some(Tok::Sym(","))) {
            p += 1;
        } else {
            break;
        }
    }
    names
}

fn inside_keyword_from_expr(toks: &[Tok<'_>], from_idx: usize) -> bool {
    let mut depth = 0usize;
    let mut j = from_idx;
    while j > 0 {
        j -= 1;
        match toks[j] {
            Tok::Sym(")") => depth += 1,
            Tok::Sym("(") => {
                if depth == 0 {
                    return j > 0
                        && toks[j - 1].as_ident().is_some_and(|f| {
                            matches!(f.as_str(), "extract" | "trim" | "substring" | "overlay")
                        });
                }
                depth -= 1;
            }
            _ => {}
        }
    }
    false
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

fn has_insert_in_with(toks: &[Tok<'_>]) -> bool {
    toks.first().is_some_and(|t| t.is_kw("WITH"))
        && toks
            .windows(2)
            .any(|pair| matches!(pair[0], Tok::Sym("(")) && pair[1].is_kw("INSERT"))
}

fn extract_hint_override(sql: &str) -> Option<String> {
    if !sql.contains("/*") {
        return None;
    }
    for (_, comment) in crate::sql_lex::comments(sql, usize::MAX) {
        if let Some(h) = parse_shard_comment_hint(comment) {
            return Some(h);
        }
    }
    None
}

fn parse_pure_expr(toks: &[Tok<'_>]) -> Option<ExtractedExpr> {
    match toks {
        [t] => t.as_expr(),
        [t, Tok::Sym("::"), Tok::Word(ty)] if ty.eq_ignore_ascii_case("uuid") => t.as_expr(),
        [t, Tok::Sym(":"), Tok::Sym(":"), Tok::Word(ty)] if ty.eq_ignore_ascii_case("uuid") => {
            t.as_expr()
        }
        _ => None,
    }
}

fn is_non_alias_keyword(tok: &Tok<'_>) -> bool {
    const NON_ALIAS_KWS: &[&str] = &[
        "ON",
        "WHERE",
        "JOIN",
        "INNER",
        "LEFT",
        "RIGHT",
        "FULL",
        "OUTER",
        "CROSS",
        "NATURAL",
        "GROUP",
        "ORDER",
        "HAVING",
        "LIMIT",
        "OFFSET",
        "FETCH",
        "UNION",
        "INTERSECT",
        "EXCEPT",
        "FOR",
        "WINDOW",
        "SET",
        "USING",
        "RETURNING",
        "VALUES",
        "INTO",
        "FROM",
        "LATERAL",
    ];
    NON_ALIAS_KWS.iter().any(|kw| tok.is_kw(kw))
}

fn read_table_alias(toks: &[Tok<'_>], after_table_idx: usize) -> (Option<String>, usize) {
    if let Some(t) = toks.get(after_table_idx) {
        if t.is_kw("AS") {
            if let Some(alias) = toks.get(after_table_idx + 1).and_then(Tok::as_ident) {
                return (Some(alias), after_table_idx + 2);
            }
            return (None, after_table_idx + 1);
        }
        if !is_non_alias_keyword(t) {
            if let Some(alias) = t.as_ident() {
                return (Some(alias), after_table_idx + 1);
            }
        }
    }
    (None, after_table_idx)
}

fn table_token_end(toks: &[Tok<'_>], start: usize) -> usize {
    if matches!(toks.get(start + 1), Some(Tok::Sym("."))) && toks.get(start + 2).is_some() {
        start + 3
    } else {
        start + 1
    }
}

fn extract_update_set_columns(toks: &[Tok<'_>]) -> Vec<String> {
    let mut cols = Vec::new();
    let Some(set_idx) = toks.iter().position(|t| t.is_kw("SET")) else {
        return cols;
    };
    let mut i = set_idx + 1;
    let mut depth = 0usize;
    let mut expect_col = true;
    let mut in_lhs_tuple = false;
    while i < toks.len() {
        match &toks[i] {
            Tok::Sym("(") => {
                if depth == 0 && expect_col {
                    in_lhs_tuple = true;
                }
                depth += 1;
                expect_col = false;
            }
            Tok::Sym(")") => {
                depth = depth.saturating_sub(1);
                if depth == 0 {
                    in_lhs_tuple = false;
                }
            }
            Tok::Sym(";") if depth == 0 => break,
            t if depth == 0 && (t.is_kw("FROM") || t.is_kw("WHERE") || t.is_kw("RETURNING")) => {
                break;
            }
            Tok::Sym(",") if depth == 0 => {
                expect_col = true;
            }
            t if depth == 1 && in_lhs_tuple => {
                if let Some(col) = t.as_ident() {
                    cols.push(col);
                }
            }
            t if depth == 0 && expect_col => {
                if let Some(col) = t.as_ident() {
                    cols.push(col);
                }
                expect_col = false;
            }
            _ => {}
        }
        i += 1;
    }
    cols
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
        let head_idx = toks
            .iter()
            .position(|t| !matches!(t, Tok::Sym("(")))
            .unwrap_or(0);
        let first = toks.get(head_idx);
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
        let write_in_with = has_write_in_with(toks);
        let insert_in_with = write_in_with && has_insert_in_with(toks);
        let is_tx_control_stmt = kind == StmtKind::Control && is_tx_control(sql);

        let mut raw_tables = Vec::new();
        let mut schemas = Vec::new();
        let mut table_aliases: HashMap<String, String> = HashMap::new();

        fn push_table(
            toks: &[Tok<'_>],
            idx: usize,
            raw_tables: &mut Vec<String>,
            schemas: &mut Vec<String>,
            table_aliases: &mut HashMap<String, String>,
        ) -> Option<String> {
            let (raw_t, sch) = read_qualified_table(toks, idx)?;
            let norm_t = normalize_ident(&raw_t);
            table_aliases.insert(norm_t.clone(), norm_t);
            if let Some(s) = sch {
                schemas.push(s);
            }
            raw_tables.push(raw_t.clone());
            Some(raw_t)
        }
        fn push_table_and_alias(
            toks: &[Tok<'_>],
            idx: usize,
            raw_tables: &mut Vec<String>,
            schemas: &mut Vec<String>,
            table_aliases: &mut HashMap<String, String>,
        ) -> Option<(String, usize)> {
            let raw_t = push_table(toks, idx, raw_tables, schemas, table_aliases)?;
            let end_idx = table_token_end(toks, idx);
            let (alias, next_idx) = read_table_alias(toks, end_idx);
            if let Some(a) = alias {
                table_aliases.insert(a, normalize_ident(&raw_t));
            }
            Some((raw_t, next_idx))
        }
        fn push_comma_tables(
            toks: &[Tok<'_>],
            mut pos: usize,
            raw_tables: &mut Vec<String>,
            schemas: &mut Vec<String>,
            table_aliases: &mut HashMap<String, String>,
        ) {
            while matches!(toks.get(pos), Some(Tok::Sym(","))) {
                let next_tbl = pos + 1;
                if let Some((_, after)) =
                    push_table_and_alias(toks, next_tbl, raw_tables, schemas, table_aliases)
                {
                    pos = after;
                } else {
                    break;
                }
            }
        }

        let mut insert_tuples = None;
        let mut insert_suffix = String::new();
        let mut copy_info = None;
        let mut copy_out_target = None;
        let mut updated_columns = Vec::new();

        match kind {
            StmtKind::Insert => {
                // INSERT INTO [schema.]table [(c1, c2, ...)] VALUES (...) [, (...)]
                let into_pos = if toks.get(head_idx + 1).is_some_and(|t| t.is_kw("INTO")) {
                    head_idx + 2
                } else {
                    head_idx + 1
                };
                if let Some(tbl) = push_table(
                    toks,
                    into_pos,
                    &mut raw_tables,
                    &mut schemas,
                    &mut table_aliases,
                ) {
                    if let Some((parsed, suffix)) =
                        parse_insert_structure_with_suffix(sql, toks, &tbl, into_pos)
                    {
                        insert_tuples = Some(parsed);
                        insert_suffix = suffix;
                    }
                }
            }
            StmtKind::Update => {
                // UPDATE [ONLY] [schema.]table [alias] SET ... [FROM tbl [alias], ...]
                let pos = if toks.get(head_idx + 1).is_some_and(|t| t.is_kw("ONLY")) {
                    head_idx + 2
                } else {
                    head_idx + 1
                };
                let _ = push_table_and_alias(
                    toks,
                    pos,
                    &mut raw_tables,
                    &mut schemas,
                    &mut table_aliases,
                );
                updated_columns = extract_update_set_columns(toks);
                let mut i = pos + 1;
                while i + 1 < toks.len() {
                    if toks[i].is_kw("FROM") || toks[i].is_kw("JOIN") {
                        if let Some((_, after)) = push_table_and_alias(
                            toks,
                            i + 1,
                            &mut raw_tables,
                            &mut schemas,
                            &mut table_aliases,
                        ) {
                            if toks[i].is_kw("FROM") {
                                push_comma_tables(
                                    toks,
                                    after,
                                    &mut raw_tables,
                                    &mut schemas,
                                    &mut table_aliases,
                                );
                            }
                        }
                    }
                    i += 1;
                }
            }
            StmtKind::Delete => {
                let pos = if toks.get(head_idx + 1).is_some_and(|t| t.is_kw("FROM")) {
                    if toks.get(head_idx + 2).is_some_and(|t| t.is_kw("ONLY")) {
                        head_idx + 3
                    } else {
                        head_idx + 2
                    }
                } else {
                    head_idx + 1
                };
                let _ = push_table_and_alias(
                    toks,
                    pos,
                    &mut raw_tables,
                    &mut schemas,
                    &mut table_aliases,
                );
                let mut i = pos + 1;
                while i + 1 < toks.len() {
                    if toks[i].is_kw("USING") || toks[i].is_kw("JOIN") {
                        if let Some((_, after)) = push_table_and_alias(
                            toks,
                            i + 1,
                            &mut raw_tables,
                            &mut schemas,
                            &mut table_aliases,
                        ) {
                            if toks[i].is_kw("USING") {
                                push_comma_tables(
                                    toks,
                                    after,
                                    &mut raw_tables,
                                    &mut schemas,
                                    &mut table_aliases,
                                );
                            }
                        }
                    }
                    i += 1;
                }
            }
            StmtKind::CopyFrom => {
                if let Some(inner_sql) = parse_copy_out_query(sql) {
                    copy_out_target = Some(CopyOutTarget::Query(inner_sql));
                } else if let Some(tbl) = parse_copy_out_table(toks) {
                    copy_out_target = Some(CopyOutTarget::Table(tbl));
                } else {
                    copy_info = parse_copy_header(toks, |idx| {
                        push_table(toks, idx, &mut raw_tables, &mut schemas, &mut table_aliases)
                    });
                }
            }
            StmtKind::Select => {
                let mut i = 0usize;
                while i + 1 < toks.len() {
                    if (toks[i].is_kw("FROM") && !inside_keyword_from_expr(toks, i))
                        || toks[i].is_kw("JOIN")
                    {
                        let tbl_pos = if toks.get(i + 1).is_some_and(|t| t.is_kw("ONLY")) {
                            i + 2
                        } else {
                            i + 1
                        };
                        let is_table_fn = matches!(
                            toks.get(table_token_end(toks, tbl_pos)),
                            Some(Tok::Sym("("))
                        );
                        if !is_table_fn {
                            if let Some((_, after)) = push_table_and_alias(
                                toks,
                                tbl_pos,
                                &mut raw_tables,
                                &mut schemas,
                                &mut table_aliases,
                            ) {
                                if toks[i].is_kw("FROM") {
                                    push_comma_tables(
                                        toks,
                                        after,
                                        &mut raw_tables,
                                        &mut schemas,
                                        &mut table_aliases,
                                    );
                                }
                            }
                        }
                    } else if write_in_with
                        && i > 0
                        && matches!(toks[i - 1], Tok::Sym("("))
                        && toks[i].is_kw("INSERT")
                    {
                        let into_pos = if toks.get(i + 1).is_some_and(|t| t.is_kw("INTO")) {
                            i + 2
                        } else {
                            i + 1
                        };
                        let _ = push_table(
                            toks,
                            into_pos,
                            &mut raw_tables,
                            &mut schemas,
                            &mut table_aliases,
                        );
                    } else if write_in_with
                        && i > 0
                        && matches!(toks[i - 1], Tok::Sym("("))
                        && toks[i].is_kw("UPDATE")
                    {
                        let u_pos = if toks.get(i + 1).is_some_and(|t| t.is_kw("ONLY")) {
                            i + 2
                        } else {
                            i + 1
                        };
                        let _ = push_table_and_alias(
                            toks,
                            u_pos,
                            &mut raw_tables,
                            &mut schemas,
                            &mut table_aliases,
                        );
                    }
                    i += 1;
                }
            }
            StmtKind::Ddl => {
                // Best-effort table extraction after TABLE / IF [NOT] EXISTS
                let mut i = head_idx + 1;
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
                        let _ =
                            push_table(toks, p, &mut raw_tables, &mut schemas, &mut table_aliases);
                        break;
                    }
                    i += 1;
                }
            }
            StmtKind::Control => {}
        }

        let qualified_eq_predicates = if kind == StmtKind::Insert {
            Vec::new()
        } else {
            extract_where_predicates_strict(toks, insert_in_with)
        };
        let mut eq_predicates: HashMap<String, Vec<ExtractedExpr>> = HashMap::new();
        for (_, col, vals) in &qualified_eq_predicates {
            eq_predicates
                .entry(col.clone())
                .or_default()
                .extend(vals.iter().cloned());
        }
        let has_home_pinned_fn = kind != StmtKind::Control && has_home_pinned_fn(toks);
        let has_row_lock = kind == StmtKind::Select && has_row_lock(toks);
        let cte_names = extract_cte_names(toks, head_idx);
        Self {
            kind,
            raw_tables,
            schemas,
            insert_tuples,
            insert_suffix,
            eq_predicates,
            copy_info,
            copy_out_target,
            is_write,
            has_write_in_with: write_in_with,
            has_insert_in_with: insert_in_with,
            table_aliases,
            qualified_eq_predicates,
            updated_columns,
            is_tx_control_stmt,
            has_home_pinned_fn,
            has_row_lock,
            cte_names,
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

fn parse_copy_out_query(sql: &str) -> Option<String> {
    let lead = crate::protocol::skip_leading_comments(sql).trim_start();
    if !crate::protocol::leads_with_keyword(lead.as_bytes(), "COPY") {
        return None;
    }
    let after_copy = lead[4..].trim_start();
    if !after_copy.starts_with('(') {
        return None;
    }
    let bytes = after_copy.as_bytes();
    let mut depth = 0usize;
    let mut in_single = false;
    let mut in_double = false;
    let mut i = 0usize;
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
        if in_double {
            if b == b'"' {
                in_double = false;
            }
            i += 1;
            continue;
        }
        if b == b'\'' {
            in_single = true;
        } else if b == b'"' {
            in_double = true;
        } else if b == b'(' {
            depth += 1;
        } else if b == b')' {
            depth = depth.saturating_sub(1);
            if depth == 0 {
                let inner = after_copy[1..i].trim();
                let tail = after_copy[i + 1..].trim_start();
                if crate::protocol::leads_with_keyword(tail.as_bytes(), "TO") {
                    let after_to = tail[2..].trim_start();
                    if crate::protocol::leads_with_keyword(after_to.as_bytes(), "STDOUT") {
                        return Some(inner.to_string());
                    }
                }
                return None;
            }
        }
        i += 1;
    }
    None
}

fn parse_copy_out_table(toks: &[Tok<'_>]) -> Option<String> {
    let (tbl, _) = read_qualified_table(toks, 1)?;
    let mut pos = table_token_end(toks, 1);
    if matches!(toks.get(pos), Some(Tok::Sym("("))) {
        while pos < toks.len() && !matches!(toks[pos], Tok::Sym(")")) {
            pos += 1;
        }
        if pos < toks.len() {
            pos += 1;
        }
    }
    if toks.get(pos).is_some_and(|t| t.is_kw("TO"))
        && toks.get(pos + 1).is_some_and(|t| t.is_kw("STDOUT"))
    {
        Some(tbl)
    } else {
        None
    }
}

fn parse_insert_structure_with_suffix(
    sql: &str,
    toks: &[Tok<'_>],
    tbl: &str,
    tbl_start: usize,
) -> Option<(ParsedInsertTuples, String)> {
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
    let (tuples, suffix) = split_values_tuples_and_suffix(after_values);
    if tuples.is_empty() {
        return None;
    }
    let mut parsed_tuples = Vec::with_capacity(tuples.len());
    for raw_tuple in tuples {
        let (ttoks, _) = tokenize_sql(&raw_tuple);
        let mut exprs = Vec::new();
        // Skip outer `(` `)`
        let inner = if matches!(ttoks.first(), Some(Tok::Sym("(")))
            && matches!(ttoks.last(), Some(Tok::Sym(")")))
        {
            &ttoks[1..ttoks.len() - 1]
        } else {
            &ttoks[..]
        };
        let mut slot_start = 0usize;
        let mut depth = 0usize;
        for idx in 0..=inner.len() {
            let at_boundary =
                idx == inner.len() || (depth == 0 && matches!(inner[idx], Tok::Sym(",")));
            if at_boundary {
                let slot = &inner[slot_start..idx];
                exprs.push(parse_pure_expr(slot).unwrap_or(ExtractedExpr::Unprovable));
                slot_start = idx + 1;
            } else {
                match &inner[idx] {
                    Tok::Sym("(") => depth += 1,
                    Tok::Sym(")") => depth = depth.saturating_sub(1),
                    _ => {}
                }
            }
        }
        parsed_tuples.push((raw_tuple, exprs));
    }
    Some(((tbl.to_string(), columns, parsed_tuples), suffix))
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

#[cfg(test)]
fn split_values_tuples(s: &str) -> Vec<String> {
    split_values_tuples_and_suffix(s).0
}

fn split_values_tuples_and_suffix(s: &str) -> (Vec<String>, String) {
    let mut out = Vec::new();
    let mut suffix = String::new();
    let bytes = s.as_bytes();
    let ident_b = |b: u8| b.is_ascii_alphanumeric() || b == b'_' || b >= 0x80;
    let leads_kw = |at: usize, kw: &str| {
        bytes
            .get(at..at + kw.len())
            .is_some_and(|w| w.eq_ignore_ascii_case(kw.as_bytes()))
            && (at == 0 || !ident_b(bytes[at - 1]))
            && bytes.get(at + kw.len()).is_none_or(|&next| !ident_b(next))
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
        } else if depth == 0 && (b == b';' || leads_kw(i, "RETURNING") || leads_kw(i, "ON")) {
            if b != b';' {
                suffix = s[i..].trim().trim_end_matches(';').trim().to_string();
            }
            break;
        }
        i += 1;
    }
    (out, suffix)
}

fn is_where_terminator(tok: &Tok<'_>) -> bool {
    matches!(tok, Tok::Sym(";"))
        || tok.is_kw("ORDER")
        || tok.is_kw("GROUP")
        || tok.is_kw("LIMIT")
        || tok.is_kw("OFFSET")
        || tok.is_kw("FETCH")
        || tok.is_kw("HAVING")
        || tok.is_kw("RETURNING")
        || tok.is_kw("UNION")
        || tok.is_kw("INTERSECT")
        || tok.is_kw("EXCEPT")
        || tok.is_kw("FOR")
}

fn find_where_slice<'a>(toks: &'a [Tok<'a>], insert_in_with: bool) -> Option<&'a [Tok<'a>]> {
    let is_with = toks.first().is_some_and(|t| t.is_kw("WITH"));
    let mut depth = 0usize;
    let mut top_where = None;
    let mut cte_where = None;
    let mut cte_where_count = 0usize;
    for (i, tok) in toks.iter().enumerate() {
        match tok {
            Tok::Sym("(") => depth += 1,
            Tok::Sym(")") => depth = depth.saturating_sub(1),
            t if t.is_kw("WHERE") && depth == 0 => {
                top_where = Some((i + 1, 0usize));
                break;
            }
            t if t.is_kw("WHERE") && depth == 1 && is_with && !insert_in_with => {
                cte_where = Some((i + 1, 1usize));
                cte_where_count += 1;
            }
            _ => {}
        }
    }
    let (start, base_depth) =
        top_where.or_else(|| (cte_where_count == 1).then_some(cte_where).flatten())?;
    let mut end = start;
    let mut cur_depth = base_depth;
    while end < toks.len() {
        match &toks[end] {
            Tok::Sym("(") => cur_depth += 1,
            Tok::Sym(")") => {
                if cur_depth == base_depth {
                    break;
                }
                cur_depth = cur_depth.saturating_sub(1);
            }
            t if cur_depth == base_depth && is_where_terminator(t) => break,
            _ => {}
        }
        end += 1;
    }
    Some(&toks[start..end])
}

fn unwrap_outer_parens<'a>(mut slice: &'a [Tok<'a>]) -> &'a [Tok<'a>] {
    while slice.len() >= 2
        && matches!(slice.first(), Some(Tok::Sym("(")))
        && matches!(slice.last(), Some(Tok::Sym(")")))
    {
        let mut depth = 0usize;
        let mut wraps_all = true;
        for (i, tok) in slice.iter().enumerate() {
            match tok {
                Tok::Sym("(") => depth += 1,
                Tok::Sym(")") => {
                    depth = depth.saturating_sub(1);
                    if depth == 0 && i + 1 < slice.len() {
                        wraps_all = false;
                        break;
                    }
                }
                _ => {}
            }
        }
        if wraps_all && depth == 0 {
            slice = &slice[1..slice.len() - 1];
        } else {
            break;
        }
    }
    slice
}

fn has_top_level_or(slice: &[Tok<'_>]) -> bool {
    let mut depth = 0usize;
    for tok in slice {
        match tok {
            Tok::Sym("(") => depth += 1,
            Tok::Sym(")") => depth = depth.saturating_sub(1),
            t if depth == 0 && t.is_kw("OR") => return true,
            _ => {}
        }
    }
    false
}

fn parse_strict_conjunct(
    conjunct: &[Tok<'_>],
) -> Option<(Option<String>, String, Vec<ExtractedExpr>)> {
    let slice = unwrap_outer_parens(conjunct);
    if slice.is_empty() || slice[0].is_kw("NOT") || has_top_level_or(slice) {
        return None;
    }
    let (qual, col, op_idx) = match (slice.first(), slice.get(1), slice.get(2)) {
        (Some(t0), Some(Tok::Sym(".")), Some(t2)) => (t0.as_ident(), t2.as_ident()?, 3),
        (Some(t0), _, _) => (None, t0.as_ident()?, 1),
        _ => return None,
    };
    if matches!(slice.get(op_idx), Some(Tok::Sym("="))) {
        let val = parse_pure_expr(&slice[op_idx + 1..])?;
        return Some((qual, col, vec![val]));
    }
    if slice.get(op_idx).is_some_and(|t| t.is_kw("IN"))
        && matches!(slice.get(op_idx + 1), Some(Tok::Sym("(")))
        && matches!(slice.last(), Some(Tok::Sym(")")))
    {
        let inner = &slice[op_idx + 2..slice.len() - 1];
        if inner.is_empty() {
            return None;
        }
        let mut vals = Vec::new();
        let mut slot_start = 0usize;
        let mut depth = 0usize;
        for idx in 0..=inner.len() {
            let at_boundary =
                idx == inner.len() || (depth == 0 && matches!(inner[idx], Tok::Sym(",")));
            if at_boundary {
                let val = parse_pure_expr(&inner[slot_start..idx])?;
                vals.push(val);
                slot_start = idx + 1;
            } else {
                match &inner[idx] {
                    Tok::Sym("(") => depth += 1,
                    Tok::Sym(")") => depth = depth.saturating_sub(1),
                    _ => {}
                }
            }
        }
        return (!vals.is_empty()).then_some((qual, col, vals));
    }
    None
}

/// Parse only provable top-level `AND`-conjunct equality and `IN (...)` predicates.
/// Negated (`NOT`), disjunctive (`OR`), arithmetic/function expressions, and subqueries
/// are intentionally ignored so the router never silently narrows to the wrong shard.
fn extract_where_predicates_strict(
    toks: &[Tok<'_>],
    insert_in_with: bool,
) -> Vec<(Option<String>, String, Vec<ExtractedExpr>)> {
    let Some(where_slice) = find_where_slice(toks, insert_in_with) else {
        return Vec::new();
    };
    let mut out = Vec::new();
    let mut start = 0usize;
    let mut depth = 0usize;
    for i in 0..=where_slice.len() {
        let at_and = i == where_slice.len() || (depth == 0 && where_slice[i].is_kw("AND"));
        if at_and {
            if let Some(pred) = parse_strict_conjunct(&where_slice[start..i]) {
                out.push(pred);
            }
            start = i + 1;
        } else {
            match &where_slice[i] {
                Tok::Sym("(") => depth += 1,
                Tok::Sym(")") => depth = depth.saturating_sub(1),
                _ => {}
            }
        }
    }
    out
}

fn has_internal_semicolon(sql: &str) -> bool {
    let bytes = sql.as_bytes();
    let Some(first) = bytes.iter().position(|&b| b == b';') else {
        return false;
    };
    bytes[first + 1..].iter().any(|b| !b.is_ascii_whitespace())
}

/// Statement plan cache keyed by SQL text shape.
pub struct RoutingPlanCache {
    entries: DashMap<String, Arc<CachedShape>>,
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
        if has_internal_semicolon(sql) {
            let has_override =
                session_shard_override.is_some() || extract_hint_override(sql).is_some();
            if !has_override {
                match crate::replay_sql::split_statements(sql) {
                    Ok(stmts) if stmts.len() > 1 => {
                        return self.plan_multi_statement(&stmts, snap, session_tenant);
                    }
                    Err(crate::replay_sql::Unsplit::Ambiguous) => {
                        return RoutePlan::Refuse {
                            sqlstate: "0A000",
                            message: "ambiguous multi-statement query refused under sharding; send statements separately"
                                .to_string(),
                            reason: RouteReason::RefusedKeylessWrite,
                        };
                    }
                    Ok(_) | Err(crate::replay_sql::Unsplit::Unlexable) => {}
                }
            }
        }
        self.plan_single(sql, binds, snap, session_shard_override, session_tenant)
    }

    /// Prove that every statement in a multi-statement Simple Query batch targets
    /// the same single shard, or refuse explicitly so no statement is silently misrouted.
    fn plan_multi_statement(
        &self,
        stmts: &[&str],
        snap: &ShardMapSnapshot,
        session_tenant: Option<&str>,
    ) -> RoutePlan {
        struct ChosenShard {
            shard_idx: usize,
            shard_id: String,
            target_addr: String,
            slot: Option<u16>,
            reason: RouteReason,
            table: Option<String>,
        }
        let mut chosen: Option<ChosenShard> = None;
        let mut any_write = false;
        let mut saw_ref_read = false;

        for stmt in stmts {
            let sub_plan = self.plan_single(stmt, &[], snap, None, session_tenant);
            match sub_plan {
                RoutePlan::SingleShard {
                    shard_idx,
                    shard_id,
                    target_addr,
                    slot,
                    reason,
                    table,
                    is_write,
                    set_broadcaster_guc,
                } => {
                    if set_broadcaster_guc {
                        return RoutePlan::Refuse {
                            sqlstate: "0A000",
                            message: "multi-statement query mixing reference broadcast writes cannot be proved to target a single shard; send statements separately"
                                .to_string(),
                            reason: RouteReason::RefusedKeylessWrite,
                        };
                    }
                    if reason == RouteReason::ReferenceLocalRead && !is_write {
                        saw_ref_read = true;
                        continue;
                    }
                    any_write |= is_write;
                    match &chosen {
                        Some(prev) if prev.shard_idx != shard_idx => {
                            return RoutePlan::Refuse {
                                sqlstate: "0A000",
                                message: "multi-statement query targets multiple shards; send statements separately"
                                    .to_string(),
                                reason: RouteReason::RefusedKeylessWrite,
                            };
                        }
                        None => {
                            chosen = Some(ChosenShard {
                                shard_idx,
                                shard_id,
                                target_addr,
                                slot,
                                reason,
                                table,
                            });
                        }
                        Some(_) => {}
                    }
                }
                RoutePlan::Passthrough => {
                    if is_tx_control(stmt) {
                        continue;
                    } else if chosen.is_some() || saw_ref_read {
                        return RoutePlan::Refuse {
                            sqlstate: "0A000",
                            message: "multi-statement query mixes sharded and unsharded statements whose target shard cannot be proved; send statements separately"
                                .to_string(),
                            reason: RouteReason::RefusedKeylessWrite,
                        };
                    } else {
                        // Remember an unsharded data statement was seen before any sharded one.
                        return if stmts.iter().skip(1).any(|later| {
                            !matches!(
                                self.plan_single(later, &[], snap, None, session_tenant),
                                RoutePlan::Passthrough
                            )
                        }) {
                            RoutePlan::Refuse {
                                sqlstate: "0A000",
                                message: "multi-statement query mixes unsharded and sharded statements whose target shard cannot be proved; send statements separately"
                                    .to_string(),
                                reason: RouteReason::RefusedKeylessWrite,
                            }
                        } else {
                            RoutePlan::Passthrough
                        };
                    }
                }
                RoutePlan::Refuse {
                    sqlstate,
                    message,
                    reason,
                } => {
                    return RoutePlan::Refuse {
                        sqlstate,
                        message,
                        reason,
                    };
                }
                _ => {
                    return RoutePlan::Refuse {
                        sqlstate: "0A000",
                        message: "multi-statement query contains a statement that cannot be proved to target a single shard; send statements separately"
                            .to_string(),
                        reason: RouteReason::RefusedKeylessWrite,
                    };
                }
            }
        }

        if let Some(ChosenShard {
            shard_idx,
            shard_id,
            target_addr,
            slot,
            reason,
            table,
        }) = chosen
        {
            RoutePlan::SingleShard {
                shard_idx,
                shard_id,
                target_addr,
                slot,
                reason,
                table,
                is_write: any_write,
                set_broadcaster_guc: false,
            }
        } else if saw_ref_read && !snap.shards.is_empty() {
            let home_idx = snap.home_shard.unwrap_or(0);
            let s = &snap.shards[home_idx];
            RoutePlan::SingleShard {
                shard_idx: home_idx,
                shard_id: s.id.clone(),
                target_addr: s.primary.clone(),
                slot: None,
                reason: RouteReason::ReferenceLocalRead,
                table: None,
                is_write: false,
                set_broadcaster_guc: false,
            }
        } else {
            RoutePlan::Passthrough
        }
    }

    fn plan_single(
        &self,
        sql: &str,
        binds: &[BindValue],
        snap: &ShardMapSnapshot,
        session_shard_override: Option<&str>,
        session_tenant: Option<&str>,
    ) -> RoutePlan {
        // Check `DECLARE <name> ... CURSOR ... FOR <inner_sql>` before tokenization so
        // single-shard cursors route to their owning shard and cross-shard cursors refuse.
        if let Some((_, inner_sql)) = parse_declare_cursor(sql) {
            return match self.plan_single(
                inner_sql,
                binds,
                snap,
                session_shard_override,
                session_tenant,
            ) {
                RoutePlan::SingleShard {
                    shard_idx,
                    shard_id,
                    target_addr,
                    slot,
                    reason,
                    table,
                    is_write,
                    set_broadcaster_guc,
                } => RoutePlan::SingleShard {
                    shard_idx,
                    shard_id,
                    target_addr,
                    slot,
                    reason,
                    table,
                    is_write,
                    set_broadcaster_guc,
                },
                RoutePlan::Passthrough => RoutePlan::Passthrough,
                RoutePlan::Refuse {
                    sqlstate,
                    message,
                    reason,
                } => RoutePlan::Refuse {
                    sqlstate,
                    message,
                    reason,
                },
                _ => RoutePlan::Refuse {
                    sqlstate: "0A000",
                    message: "DECLARE CURSOR spanning multiple shards is not supported".to_string(),
                    reason: RouteReason::RefusedKeylessWrite,
                },
            };
        }

        // Fast path on cache hit: avoid lexing unless a SQL comment hint may exist,
        // and share the analyzed shape via Arc without deep-cloning vectors/maps.
        let (shape, hint_override): (Arc<CachedShape>, Option<String>) =
            if let Some(hit) = self.entries.get(sql) {
                (Arc::clone(hit.value()), extract_hint_override(sql))
            } else {
                let (toks, hint) = tokenize_sql(sql);
                let analyzed = Arc::new(CachedShape::analyze(sql, &toks));
                if !analyzed.carries_data() {
                    // Full: what is still in use comes back at once.
                    if self.entries.len() >= PLAN_CACHE_CAP {
                        self.entries.clear();
                    }
                    self.entries.insert(sql.to_string(), Arc::clone(&analyzed));
                }
                (analyzed, hint)
            };
        let explicit_override = hint_override
            .as_deref()
            .map(|h| (h, RouteReason::HintOverride))
            .or_else(|| session_shard_override.map(|g| (g, RouteReason::GucOverride)));

        // On one shard, a `WITH` query that writes is a write like any other.
        let writes = shape.is_write || shape.has_write_in_with;

        if let Some((target, reason)) = explicit_override {
            // One named shard may open the transaction; it is the first one
            // to take part in it.
            let opens_there = !target.eq_ignore_ascii_case("all")
                && ["BEGIN", "START"]
                    .iter()
                    .any(|kw| crate::protocol::leads_with_keyword(sql.as_bytes(), kw));
            if shape.kind == StmtKind::Control && !opens_there && shape.is_tx_control_stmt {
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

        if shape.kind == StmtKind::Ddl {
            if snap.shards.is_empty() {
                return RoutePlan::Passthrough;
            }
            return RoutePlan::DdlFanOut {
                shard_indices: (0..snap.shards.len()).collect(),
                tables: shape.raw_tables.clone(),
                reason: RouteReason::DdlFanOut,
            };
        }

        if let Some(target) = shape.copy_out_target.clone() {
            match target {
                CopyOutTarget::Query(inner_sql) => {
                    return match self.plan_single(
                        &inner_sql,
                        binds,
                        snap,
                        session_shard_override,
                        session_tenant,
                    ) {
                        RoutePlan::SingleShard {
                            shard_idx,
                            shard_id,
                            target_addr,
                            slot,
                            reason,
                            table,
                            is_write,
                            set_broadcaster_guc,
                        } => RoutePlan::SingleShard {
                            shard_idx,
                            shard_id,
                            target_addr,
                            slot,
                            reason,
                            table,
                            is_write,
                            set_broadcaster_guc,
                        },
                        RoutePlan::Passthrough => RoutePlan::Passthrough,
                        RoutePlan::Refuse {
                            sqlstate,
                            message,
                            reason,
                        } => RoutePlan::Refuse {
                            sqlstate,
                            message,
                            reason,
                        },
                        _ => RoutePlan::Refuse {
                            sqlstate: "0A000",
                            message: "COPY TO STDOUT across multiple shards is not supported"
                                .to_string(),
                            reason: RouteReason::RefusedKeylessWrite,
                        },
                    };
                }
                CopyOutTarget::Table(tbl) => {
                    if let Some(policy) = snap.table(&tbl) {
                        if policy.class == TableShardClass::Sharded && snap.shards.len() > 1 {
                            return RoutePlan::Refuse {
                                sqlstate: "0A000",
                                message: "COPY TO STDOUT across multiple shards is not supported"
                                    .to_string(),
                                reason: RouteReason::RefusedKeylessWrite,
                            };
                        }
                        if let Some(home_idx) = snap.home_shard {
                            let s = &snap.shards[home_idx];
                            return RoutePlan::SingleShard {
                                shard_idx: home_idx,
                                shard_id: s.id.clone(),
                                target_addr: s.primary.clone(),
                                slot: None,
                                reason: RouteReason::ReferenceLocalRead,
                                table: Some(policy.name.clone()),
                                is_write: false,
                                set_broadcaster_guc: false,
                            };
                        }
                    }
                }
            }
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
                        is_reference: false,
                        reason: RouteReason::CopySplit,
                    };
                }
                if policy.class == TableShardClass::Reference {
                    return RoutePlan::CopySplit {
                        table: tbl,
                        columns: cols,
                        delimiter: delim,
                        is_csv,
                        has_header,
                        is_reference: true,
                        reason: RouteReason::ReferenceBroadcast,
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
            // Route unlisted user tables, sequences (`nextval`/`currval`/`setval`/`lastval`),
            // and advisory locks (`pg_advisory_*`/`pg_try_advisory_*`) deterministically to the
            // fixed home shard instead of drifting with the session's last-used shard.
            if let Some(home_idx) = snap.home_shard {
                let first_unlisted_user_table = shape
                    .raw_tables
                    .iter()
                    .find(|raw_t| {
                        let norm = normalize_ident(raw_t);
                        !is_system_catalog_table(raw_t)
                            && !shape.cte_names.iter().any(|c| c == &norm)
                    })
                    .cloned();
                if shape.has_home_pinned_fn {
                    let s = &snap.shards[home_idx];
                    return RoutePlan::SingleShard {
                        shard_idx: home_idx,
                        shard_id: s.id.clone(),
                        target_addr: s.primary.clone(),
                        slot: None,
                        reason: RouteReason::FixedHomeShard,
                        table: first_unlisted_user_table,
                        is_write: true,
                        set_broadcaster_guc: false,
                    };
                }
                if let Some(unlisted_tbl) = first_unlisted_user_table {
                    let s = &snap.shards[home_idx];
                    return RoutePlan::SingleShard {
                        shard_idx: home_idx,
                        shard_id: s.id.clone(),
                        target_addr: s.primary.clone(),
                        slot: None,
                        reason: RouteReason::FixedHomeShard,
                        table: Some(unlisted_tbl),
                        is_write: writes || shape.has_row_lock,
                        set_broadcaster_guc: false,
                    };
                }
            }
            return RoutePlan::Passthrough;
        };

        match policy.class {
            TableShardClass::Reference => {
                if shape.is_write {
                    return RoutePlan::BroadcastWrite {
                        shard_indices: (0..snap.shards.len()).collect(),
                        reason: RouteReason::ReferenceBroadcast,
                        table: Some(policy.name.clone()),
                        set_broadcaster_guc: true,
                    };
                }
                let home_idx = snap.home_shard.unwrap_or(0);
                let s = &snap.shards[home_idx];
                return RoutePlan::SingleShard {
                    shard_idx: home_idx,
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
                let home_idx = snap.home_shard.unwrap_or(0);
                let s = &snap.shards[home_idx];
                return RoutePlan::SingleShard {
                    shard_idx: home_idx,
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

        // Refuse data-modifying `WITH ... (INSERT INTO <sharded> ...)` because scattering
        // it would duplicate inserts across shards and sending it to the current shard
        // would silently misplace rows.
        if shape.has_insert_in_with && snap.shards.len() > 1 {
            return RoutePlan::Refuse {
                sqlstate: "0A000",
                message: format!(
                    "data-modifying WITH containing INSERT into sharded table {:?} refused; run the INSERT separately or override with /*helios:shard=<id>*/",
                    policy.name
                ),
                reason: RouteReason::RefusedKeylessWrite,
            };
        }

        // Refuse UPDATE modifying a shard key column across multiple shards (would strand rows).
        if shape.kind == StmtKind::Update
            && snap.shards.len() > 1
            && !shape.updated_columns.is_empty()
            && policy.key_columns.iter().any(|kc| {
                let nk = normalize_ident(&kc.name);
                shape.updated_columns.iter().any(|u| u == &nk)
            })
        {
            return RoutePlan::Refuse {
                sqlstate: "0A000",
                message: format!(
                    "UPDATE modifying shard key column on sharded table {:?} refused across multiple shards; DELETE and re-INSERT the row instead",
                    policy.name
                ),
                reason: RouteReason::RefusedKeylessWrite,
            };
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
            if !shape.insert_suffix.is_empty()
                && snap.shards.len() > 1
                && on_conflict_updates_shard_key(&shape.insert_suffix, policy)
            {
                return RoutePlan::Refuse {
                    sqlstate: "0A000",
                    message: format!(
                        "UPDATE modifying shard key column on sharded table {:?} refused across multiple shards; DELETE and re-INSERT the row instead",
                        policy.name
                    ),
                    reason: RouteReason::RefusedKeylessWrite,
                };
            }
            let Some((_, cols, tuples)) = shape
                .insert_tuples
                .as_ref()
                .filter(|(_, _, t)| !t.is_empty())
            else {
                if policy.function == ShardFunction::Tenant && session_tenant.is_some() {
                    if let Ok((shard_idx, slot)) =
                        resolve_shard_for_key(policy, &[], &[None], raw_tbl, snap, session_tenant)
                    {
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
                if snap.shards.len() == 1 {
                    let s = &snap.shards[0];
                    return RoutePlan::SingleShard {
                        shard_idx: 0,
                        shard_id: s.id.clone(),
                        target_addr: s.primary.clone(),
                        slot: None,
                        reason: RouteReason::KeyFoundSql,
                        table: Some(policy.name.clone()),
                        is_write: true,
                        set_broadcaster_guc: false,
                    };
                }
                return RoutePlan::Refuse {
                    sqlstate: "0A000",
                    message: format!(
                        "INSERT without provable VALUES tuples refused on sharded table {:?}; use INSERT ... VALUES (...) or override with /*helios:shard=<id>*/",
                        policy.name
                    ),
                    reason: RouteReason::RefusedKeylessWrite,
                };
            };
            {
                {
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
                                    match expr.resolve_with_mode(fam, binds, snap.hash_mode) {
                                        Ok(d) => datums.push(d),
                                        Err((sqlstate, msg)) => {
                                            return RoutePlan::Refuse {
                                                sqlstate,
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
                                insert_suffix: shape.insert_suffix.clone(),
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

        // Extract key tuples from WHERE predicates (`k = v` or `k IN (...)`),
        // accepting only unqualified predicates or qualifiers referencing `policy.name`.
        match resolve_where_key_targets(
            policy,
            &shape.qualified_eq_predicates,
            &shape.table_aliases,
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
                        guard_scatter(
                            sql,
                            snap,
                            Some(policy),
                            indices,
                            RouteReason::ScatterRead,
                            Some(policy.name.clone()),
                        )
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
                            shard_indices: (0..snap.shards.len()).collect(),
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
                            guard_scatter(
                                sql,
                                snap,
                                Some(policy),
                                reg_shards.clone(),
                                RouteReason::ScatterRead,
                                Some(policy.name.clone()),
                            )
                        }
                    } else {
                        RoutePlan::Refuse {
                            sqlstate: "0A000",
                            message: format!("no shard configured for residency region {reg:?}"),
                            reason: RouteReason::RefusedResidency,
                        }
                    }
                } else {
                    guard_scatter(
                        sql,
                        snap,
                        Some(policy),
                        (0..snap.shards.len()).collect(),
                        RouteReason::ScatterRead,
                        Some(policy.name.clone()),
                    )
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

fn guard_scatter(
    sql: &str,
    snap: &ShardMapSnapshot,
    policy: Option<&TablePlacement>,
    shard_indices: Vec<usize>,
    reason: RouteReason,
    table: Option<String>,
) -> RoutePlan {
    if shard_indices.len() > 1 {
        if let Some((sqlstate, message)) =
            super::merge::check_unsupported_scatter_sql(sql, snap, policy)
        {
            return RoutePlan::Refuse {
                sqlstate,
                message,
                reason: RouteReason::RefusedKeylessWrite,
            };
        }
    }
    RoutePlan::ScatterRead {
        shard_indices,
        reason,
        table,
    }
}

fn on_conflict_updates_shard_key(suffix: &str, policy: &TablePlacement) -> bool {
    if policy.key_columns.is_empty() {
        return false;
    }
    let (toks, _) = tokenize_sql(suffix);
    let Some(set_pos) = toks
        .windows(3)
        .position(|w| w[0].is_kw("DO") && w[1].is_kw("UPDATE") && w[2].is_kw("SET"))
    else {
        return false;
    };
    let mut expect_col = true;
    let mut depth = 0usize;
    for tok in &toks[set_pos + 3..] {
        if depth == 0
            && (tok.is_kw("WHERE") || tok.is_kw("RETURNING") || matches!(tok, Tok::Sym(";")))
        {
            break;
        }
        match tok {
            Tok::Sym("(") => depth += 1,
            Tok::Sym(")") => depth = depth.saturating_sub(1),
            Tok::Sym(",") if depth == 0 => expect_col = true,
            t if depth == 0 && expect_col => {
                if let Some(col) = t.as_ident() {
                    let nc = normalize_ident(&col);
                    if policy
                        .key_columns
                        .iter()
                        .any(|kc| normalize_ident(&kc.name) == nc)
                    {
                        return true;
                    }
                }
                expect_col = false;
            }
            _ => {}
        }
    }
    false
}

/// Parse `DECLARE <name> [options] CURSOR [{WITH|WITHOUT} HOLD] FOR <inner_sql>`.
pub fn parse_declare_cursor(sql: &str) -> Option<(String, &str)> {
    let lead = crate::protocol::skip_leading_comments(sql).trim_start();
    if !crate::protocol::leads_with_keyword(lead.as_bytes(), "DECLARE") {
        return None;
    }
    let (toks, _) = tokenize_sql(lead);
    if toks.len() < 5 || !toks[0].is_kw("DECLARE") {
        return None;
    }
    let cursor_name = normalize_ident(&toks[1].as_ident()?);
    let has_cursor = toks[2..].iter().any(|t| t.is_kw("CURSOR"));
    if !has_cursor {
        return None;
    }
    let for_off = find_keyword_byte_offset(lead, "FOR")?;
    let inner = lead[for_off + 3..].trim().trim_end_matches(';').trim();
    if inner.is_empty() {
        return None;
    }
    Some((cursor_name, inner))
}

/// Parse `FETCH ... FROM|IN <name>`, `MOVE ... FROM|IN <name>`, or `CLOSE <name>`.
pub fn parse_cursor_op(sql: &str) -> Option<(&'static str, String)> {
    let lead = crate::protocol::skip_leading_comments(sql).trim_start();
    let (toks, _) = tokenize_sql(lead);
    let first = toks.first()?;
    if first.is_kw("CLOSE") {
        let name_tok = toks.get(1)?;
        if name_tok.is_kw("ALL") {
            return Some(("CLOSE_ALL", String::new()));
        }
        return Some(("CLOSE", normalize_ident(&name_tok.as_ident()?)));
    }
    if first.is_kw("FETCH") || first.is_kw("MOVE") {
        let op = if first.is_kw("FETCH") {
            "FETCH"
        } else {
            "MOVE"
        };
        if let Some(pos) = toks.iter().position(|t| t.is_kw("FROM") || t.is_kw("IN")) {
            let name_tok = toks.get(pos + 1)?;
            return Some((op, normalize_ident(&name_tok.as_ident()?)));
        }
        if toks.len() == 2 {
            return Some((op, normalize_ident(&toks[1].as_ident()?)));
        }
    }
    None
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
    preds: &[(Option<String>, String, Vec<ExtractedExpr>)],
    table_aliases: &HashMap<String, String>,
    binds: &[BindValue],
    raw_tbl: &str,
    snap: &ShardMapSnapshot,
    session_tenant: Option<&str>,
) -> ResolvedShardTargets {
    let matches_policy = |qual: &Option<String>| -> bool {
        let Some(q) = qual.as_deref() else {
            return true;
        };
        if let Some(resolved_tbl) = table_aliases.get(q) {
            return resolved_tbl == &policy.name;
        }
        q == policy.name
    };
    let collect_col = |norm_col: &str| -> Vec<&ExtractedExpr> {
        let mut out = Vec::new();
        for (qual, col, vals) in preds {
            if col == norm_col && matches_policy(qual) {
                out.extend(vals.iter());
            }
        }
        out
    };

    if policy.key_columns.len() == 1 {
        let kc = &policy.key_columns[0];
        let norm_col = normalize_ident(&kc.name);
        let exprs = collect_col(&norm_col);
        if !exprs.is_empty() {
            let mut set = BTreeSet::new();
            let mut first_slot = None;
            let mut used_bind = false;
            for expr in exprs {
                if matches!(expr, ExtractedExpr::Param(_)) {
                    used_bind = true;
                }
                let d = expr.resolve_with_mode(kc.family, binds, snap.hash_mode)?;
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
            let exprs = collect_col(&norm_col);
            let Some(&first) = exprs.first() else {
                all_present = false;
                break;
            };
            if matches!(first, ExtractedExpr::Param(_)) {
                used_bind = true;
            }
            datums.push(first.resolve_with_mode(kc.family, binds, snap.hash_mode)?);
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

/// Detect `SET [SESSION | LOCAL] <guc> (= | TO) <val>` -> `Some((is_local, rhs_unquoted))`.
fn parse_set_guc_value_scoped(sql: &str, guc_name: &str) -> Option<(bool, String)> {
    let trimmed = crate::protocol::skip_leading_comments(sql).trim();
    let stmt = trimmed.trim_end_matches(|c: char| c == ';' || c.is_ascii_whitespace());
    if !crate::protocol::starts_with_ci(stmt, "SET")
        || !stmt[3..].starts_with(|c: char| c.is_ascii_whitespace())
    {
        return None;
    }
    let mut rest = stmt[3..].trim_start();
    let mut is_local = false;
    for scope in ["SESSION", "LOCAL"] {
        if crate::protocol::starts_with_ci(rest, scope)
            && rest[scope.len()..].starts_with(|c: char| c.is_ascii_whitespace())
        {
            is_local = scope == "LOCAL";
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
    Some((is_local, unquote_sql_str(rhs).trim().to_string()))
}

fn is_reset_guc(sql: &str, guc_name: &str) -> bool {
    let trimmed = crate::protocol::skip_leading_comments(sql).trim();
    let stmt = trimmed.trim_end_matches(|c: char| c == ';' || c.is_ascii_whitespace());
    crate::protocol::starts_with_ci(stmt, "RESET")
        && stmt[5..].starts_with(|c: char| c.is_ascii_whitespace())
        && stmt[5..].trim().eq_ignore_ascii_case(guc_name)
}

/// Detect `SET [SESSION | LOCAL] helios.shard (= | TO) <val>` or `RESET helios.shard`,
/// returning `(is_local, parsed_value)`.
pub fn parse_set_helios_shard_scoped(sql: &str) -> Option<(bool, Result<Option<String>, String>)> {
    if is_reset_guc(sql, "helios.shard") {
        return Some((false, Ok(None)));
    }
    let (is_local, val) = parse_set_guc_value_scoped(sql, "helios.shard")?;
    let parsed = if val.is_empty()
        || val.eq_ignore_ascii_case("default")
        || val.eq_ignore_ascii_case("auto")
    {
        Ok(None)
    } else {
        Ok(Some(val))
    };
    Some((is_local, parsed))
}

/// Detect `SET [SESSION | LOCAL] helios.shard (= | TO) <val>` or `RESET helios.shard`.
pub fn parse_set_helios_shard(sql: &str) -> Option<Result<Option<String>, String>> {
    parse_set_helios_shard_scoped(sql).map(|(_, res)| res)
}

/// Detect `SET [SESSION | LOCAL] helios.tenant (= | TO) <val>` or `RESET helios.tenant`,
/// returning `(is_local, parsed_value)`.
pub fn parse_set_helios_tenant_scoped(sql: &str) -> Option<(bool, Option<String>)> {
    if is_reset_guc(sql, "helios.tenant") {
        return Some((false, None));
    }
    let (is_local, val) = parse_set_guc_value_scoped(sql, "helios.tenant")?;
    let parsed = if val.is_empty() || val.eq_ignore_ascii_case("default") {
        None
    } else {
        Some(val)
    };
    Some((is_local, parsed))
}

/// Detect `SET [SESSION | LOCAL] helios.tenant (= | TO) <val>` or `RESET helios.tenant`.
pub fn parse_set_helios_tenant(sql: &str) -> Option<Option<String>> {
    parse_set_helios_tenant_scoped(sql).map(|(_, val)| val)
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
    let lead = crate::protocol::skip_leading_comments(sql).as_bytes();
    if !crate::protocol::leads_with_keyword(lead, "INSERT")
        && !crate::protocol::leads_with_keyword(lead, "COPY")
    {
        return None;
    }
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
            &[
                super::super::hash::parse_datum_for_family(tp.key_columns[0].family, "12345")
                    .unwrap(),
            ],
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

    #[test]
    fn text_key_literal_text_bind_and_binary_oid_must_share_one_slot() {
        let mut cfg = ShardingConfig {
            enabled: true,
            default_function: ShardFunction::HdbSlotV1,
            hash_mode: ShardHashMode::StrictV2,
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
                name: "text_auto".into(),
                class: TableShardClass::Sharded,
                key_columns: vec![ShardKeyColumn {
                    name: "k".into(),
                    family: KeyFamily::Auto,
                }],
                ..Default::default()
            }],
            ..Default::default()
        };
        let map = super::super::map::ShardMap::from_config(&cfg);
        let cache = RoutingPlanCache::new();

        // Confirm the unresolved Auto split-slot bug before resolution:
        let snap_before = map.snapshot();
        let lit_before = cache.plan(
            "SELECT * FROM text_auto WHERE k = '42'",
            &[],
            &snap_before,
            None,
            None,
        );
        let bin25_before = cache.plan(
            "SELECT * FROM text_auto WHERE k = $1",
            &[BindValue::Binary {
                oid: Some(25),
                bytes: b"42".to_vec(),
            }],
            &snap_before,
            None,
            None,
        );
        assert_ne!(
            slot_of(&lit_before),
            slot_of(&bin25_before),
            "unresolved Auto splits literal '42' (Int8) from binary OID 25 (Text)"
        );

        // Once resolved from backend metadata (text_auto.k -> KeyFamily::Text),
        // literal, text bind, binary OID 25, and binary OID 1043 all share one slot.
        let mut resolved = std::collections::HashMap::new();
        resolved.insert(("text_auto".to_string(), "k".to_string()), KeyFamily::Text);
        assert_eq!(map.apply_resolved_key_families(&resolved), 1);

        let snap = map.snapshot();
        let lit = cache.plan(
            "SELECT * FROM text_auto WHERE k = '42'",
            &[],
            &snap,
            None,
            None,
        );
        let text_bind = cache.plan(
            "SELECT * FROM text_auto WHERE k = $1",
            &[BindValue::Text("42".into())],
            &snap,
            None,
            None,
        );
        let bin_oid25 = cache.plan(
            "SELECT * FROM text_auto WHERE k = $1",
            &[BindValue::Binary {
                oid: Some(25),
                bytes: b"42".to_vec(),
            }],
            &snap,
            None,
            None,
        );
        let bin_oid1043 = cache.plan(
            "SELECT * FROM text_auto WHERE k = $1",
            &[BindValue::Binary {
                oid: Some(1043),
                bytes: b"42".to_vec(),
            }],
            &snap,
            None,
            None,
        );
        assert_eq!(slot_of(&lit), slot_of(&text_bind));
        assert_eq!(slot_of(&lit), slot_of(&bin_oid25));
        assert_eq!(slot_of(&lit), slot_of(&bin_oid1043));

        // Verify integer key columns keep their Int8(42) slot when resolved to Integer.
        cfg.tables = vec![ShardedTableConfig {
            name: "int_auto".into(),
            class: TableShardClass::Sharded,
            key_columns: vec![ShardKeyColumn {
                name: "k".into(),
                family: KeyFamily::Auto,
            }],
            ..Default::default()
        }];
        let int_map = super::super::map::ShardMap::from_config(&cfg);
        let mut int_resolved = std::collections::HashMap::new();
        int_resolved.insert(
            ("int_auto".to_string(), "k".to_string()),
            KeyFamily::Integer,
        );
        assert_eq!(int_map.apply_resolved_key_families(&int_resolved), 1);
        let int_snap = int_map.snapshot();
        let int_lit = cache.plan(
            "SELECT * FROM int_auto WHERE k = 42",
            &[],
            &int_snap,
            None,
            None,
        );
        let int_bin = cache.plan(
            "SELECT * FROM int_auto WHERE k = $1",
            &[BindValue::Binary {
                oid: Some(23),
                bytes: 42i32.to_be_bytes().to_vec(),
            }],
            &int_snap,
            None,
            None,
        );
        let (_, expected_int_slot) = hdb_slot_v1(&[KeyDatum::Int8(42)]).unwrap();
        assert_eq!(slot_of(&int_lit), Some(expected_int_slot));
        assert_eq!(slot_of(&int_bin), Some(expected_int_slot));

        // Applying a map update carrying Auto must preserve the resolved family.
        int_map.apply_update(None, None, Vec::new(), Some(cfg.tables.clone()));
        assert_eq!(
            int_map.snapshot().table("int_auto").unwrap().key_columns[0].family,
            KeyFamily::Integer
        );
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

    #[test]
    fn provable_routing_refuses_unprovable_batches_and_expressions() {
        let snap = test_snapshot();
        let cache = RoutingPlanCache::new();
        let k0 = 42i64; // slot 8039 -> shard-0
        let k1 = i64::MAX; // slot 14168 -> shard-1

        // Multi-statement targeting different shards must refuse (never misroute to shard-0).
        match cache.plan(
            &format!("INSERT INTO orders (customer_id, v) VALUES ({k0}, 1); INSERT INTO orders (customer_id, v) VALUES ({k1}, 2)"),
            &[],
            &snap,
            None,
            None,
        ) {
            RoutePlan::Refuse { sqlstate, .. } => assert_eq!(sqlstate, "0A000"),
            other => panic!("expected refusal for cross-shard multi-statement: {other:?}"),
        }

        // Multi-statement mixing BEGIN + single-shard write + COMMIT proves shard-1.
        match cache.plan(
            &format!("BEGIN; INSERT INTO orders (customer_id, v) VALUES ({k1}, 2); COMMIT"),
            &[],
            &snap,
            None,
            None,
        ) {
            RoutePlan::SingleShard {
                shard_id, is_write, ..
            } => {
                assert_eq!(shard_id, "shard-1");
                assert!(is_write);
            }
            other => panic!("expected SingleShard shard-1 for BEGIN; INSERT k1; COMMIT: {other:?}"),
        }

        // Multi-statement mixing unsharded table + sharded table must refuse.
        match cache.plan(
            &format!("INSERT INTO settings (k, v) VALUES ('a', '1'); INSERT INTO orders (customer_id, v) VALUES ({k1}, 2)"),
            &[],
            &snap,
            None,
            None,
        ) {
            RoutePlan::Refuse { sqlstate, .. } => assert_eq!(sqlstate, "0A000"),
            other => panic!("expected refusal for mixed unsharded/sharded batch: {other:?}"),
        }

        // Multi-statement with all statements targeting the exact same shard succeeds.
        match cache.plan(
            &format!("INSERT INTO orders (customer_id, v) VALUES ({k0}, 1); SELECT * FROM orders WHERE customer_id = {k0}"),
            &[],
            &snap,
            None,
            None,
        ) {
            RoutePlan::SingleShard {
                shard_id, is_write, ..
            } => {
                assert_eq!(shard_id, "shard-0");
                assert!(is_write);
            }
            other => panic!("expected SingleShard shard-0: {other:?}"),
        }

        // Ambiguous backslash/semicolon multi-statement refuses explicitly.
        match cache.plan(
            "INSERT INTO orders (customer_id, v) VALUES (42, 'a\\'); COMMIT; --')",
            &[],
            &snap,
            None,
            None,
        ) {
            RoutePlan::Refuse { sqlstate, .. } => assert_eq!(sqlstate, "0A000"),
            other => panic!("expected refusal for ambiguous backslash quote: {other:?}"),
        }

        // OR / NOT / arithmetic predicates never silently narrow to one shard.
        for sql in [
            format!("SELECT * FROM orders WHERE customer_id = {k0} OR v > 0"),
            format!("SELECT * FROM orders WHERE customer_id = {k0} + 1"),
            "(SELECT customer_id FROM orders)".to_string(),
        ] {
            assert!(
                matches!(
                    cache.plan(&sql, &[], &snap, None, None),
                    RoutePlan::ScatterRead { .. }
                ),
                "expected ScatterRead for {sql}"
            );
        }
        // Non-correlated IN-subquery predicates fail closed with 0A000 instead of silently
        // running per shard and dropping cross-shard matches.
        assert!(matches!(
            cache.plan(
                &format!("SELECT * FROM orders WHERE customer_id IN (SELECT customer_id FROM orders WHERE customer_id = {k0})"),
                &[],
                &snap,
                None,
                None,
            ),
            RoutePlan::Refuse {
                sqlstate: "0A000",
                ..
            }
        ));
        assert!(matches!(
            cache.plan(
                &format!("DELETE FROM orders WHERE NOT (customer_id = {k0})"),
                &[],
                &snap,
                None,
                None
            ),
            RoutePlan::Refuse {
                sqlstate: "0A000",
                ..
            }
        ));

        // Qualifier belonging to a different table (`k.customer_id`) does not narrow `orders`.
        assert!(matches!(
            cache.plan(
                &format!("SELECT o.customer_id FROM orders o JOIN countries k ON k.id = o.customer_id WHERE k.customer_id = {k0}"),
                &[],
                &snap,
                None,
                None
            ),
            RoutePlan::ScatterRead { .. }
        ));

        // INSERT key expression and function must refuse (`0A000`), never silently hash NULL or first operand.
        for sql in [
            format!("INSERT INTO orders (customer_id, v) VALUES ({k0} + 1, 1)"),
            format!("INSERT INTO orders (customer_id, v) VALUES (abs({k1}), 1)"),
            "INSERT INTO orders (customer_id, v) VALUES (DEFAULT, 1)".to_string(),
            format!("INSERT INTO orders (customer_id, v) SELECT {k1}, v FROM orders WHERE customer_id = {k0}"),
            format!("WITH n AS (INSERT INTO orders (customer_id, v) VALUES ({k1}, 1) RETURNING customer_id) SELECT customer_id FROM n"),
            format!("UPDATE orders SET customer_id = {k1} WHERE customer_id = {k0}"),
        ] {
            match cache.plan(&sql, &[], &snap, None, None) {
                RoutePlan::Refuse { sqlstate, .. } => assert_eq!(sqlstate, "0A000", "{sql}"),
                other => panic!("expected 0A000 refusal for {sql}, got {other:?}"),
            }
        }

        // Non-key expression in INSERT is allowed when the shard key itself is provable.
        match cache.plan(
            &format!("INSERT INTO orders (customer_id, v) VALUES ({k0}, 1 / 0), ({k1}, abs(-2))"),
            &[],
            &snap,
            None,
            None,
        ) {
            RoutePlan::MultiRowInsertSplit { per_shard_rows, .. } => {
                assert_eq!(per_shard_rows.len(), 2);
            }
            other => panic!("expected MultiRowInsertSplit with non-key exprs: {other:?}"),
        }

        // Comma-join and UPDATE ... FROM enforce colocation check.
        assert!(matches!(
            cache.plan(
                "SELECT * FROM orders o, users u WHERE o.customer_id = u.user_id",
                &[],
                &snap,
                None,
                None
            ),
            RoutePlan::Refuse {
                reason: RouteReason::RefusedNonColocatedJoin,
                ..
            }
        ));
        assert!(matches!(
            cache.plan(
                &format!("UPDATE orders SET v = 1 FROM users WHERE orders.customer_id = {k0}"),
                &[],
                &snap,
                None,
                None
            ),
            RoutePlan::Refuse {
                reason: RouteReason::RefusedNonColocatedJoin,
                ..
            }
        ));
    }

    #[test]
    fn strict_v2_plan_preserves_text_spaces_and_null_literal() {
        let map = super::super::map::ShardMap::from_config(&ShardingConfig {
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
                name: "people".into(),
                class: TableShardClass::Sharded,
                key_columns: vec![ShardKeyColumn {
                    name: "k".into(),
                    family: KeyFamily::Text,
                }],
                ..Default::default()
            }],
            ..Default::default()
        });
        let cache = RoutingPlanCache::new();
        let strict = map.snapshot();
        map.set_hash_mode(ShardHashMode::LegacyV1);
        let legacy = map.snapshot();

        let null_slot = hdb_slot_v1(&[KeyDatum::Null]).unwrap().1;
        let lit_null_slot = hdb_slot_v1(&[KeyDatum::Text {
            value: "null".into(),
            char_trimmed: false,
        }])
        .unwrap()
        .1;
        let spaced_slot = hdb_slot_v1(&[KeyDatum::Text {
            value: " s1".into(),
            char_trimmed: false,
        }])
        .unwrap()
        .1;
        let trimmed_slot = hdb_slot_v1(&[KeyDatum::Text {
            value: "s1".into(),
            char_trimmed: false,
        }])
        .unwrap()
        .1;

        assert_eq!(
            slot_of(&cache.plan(
                "SELECT * FROM people WHERE k = 'null'",
                &[],
                &legacy,
                None,
                None
            )),
            Some(null_slot)
        );
        assert_eq!(
            slot_of(&cache.plan(
                "SELECT * FROM people WHERE k = 'null'",
                &[],
                &strict,
                None,
                None
            )),
            Some(lit_null_slot)
        );
        assert_eq!(
            slot_of(&cache.plan(
                "SELECT * FROM people WHERE k = ' s1'",
                &[],
                &legacy,
                None,
                None
            )),
            Some(trimmed_slot)
        );
        assert_eq!(
            slot_of(&cache.plan(
                "SELECT * FROM people WHERE k = ' s1'",
                &[],
                &strict,
                None,
                None
            )),
            Some(spaced_slot)
        );
        // True SQL NULL keyword still hashes as KeyDatum::Null even under StrictV2.
        assert_eq!(
            slot_of(&cache.plan(
                "INSERT INTO people (k) VALUES (NULL)",
                &[],
                &strict,
                None,
                None
            )),
            Some(null_slot)
        );
        // BindValue::Text("null") stays text under StrictV2.
        assert_eq!(
            slot_of(&cache.plan(
                "SELECT * FROM people WHERE k = $1",
                &[BindValue::Text("null".into())],
                &strict,
                None,
                None
            )),
            Some(lit_null_slot)
        );
        // Binary UUID cast emitted by `substitute_pg_binds_typed` stays provable.
        let uuid_hex = "123e4567-e89b-12d3-a456-426614174000";
        let uuid_map = ShardMapSnapshot::from_config(&ShardingConfig {
            enabled: true,
            shards: vec![ShardGroupConfig {
                id: "s0".into(),
                primary: "127.0.0.1:5431".into(),
                slot_ranges: vec![(0, 16383)],
                ..Default::default()
            }],
            tables: vec![ShardedTableConfig {
                name: "docs".into(),
                class: TableShardClass::Sharded,
                key_columns: vec![ShardKeyColumn {
                    name: "id".into(),
                    family: KeyFamily::Uuid,
                }],
                ..Default::default()
            }],
            ..Default::default()
        });
        assert!(matches!(
            cache.plan(
                &format!("INSERT INTO docs (id) VALUES ('{uuid_hex}'::uuid)"),
                &[],
                &uuid_map,
                None,
                None
            ),
            RoutePlan::SingleShard { .. }
        ));
    }

    #[test]
    fn unlisted_tables_sequences_and_advisory_locks_pin_to_fixed_home_shard() {
        let cfg = ShardingConfig {
            enabled: true,
            shards: vec![
                ShardGroupConfig {
                    id: "s10".into(),
                    primary: "127.0.0.1:5410".into(),
                    slot_ranges: vec![(0, 8191)],
                    ..Default::default()
                },
                ShardGroupConfig {
                    id: "s2".into(),
                    primary: "127.0.0.1:5402".into(),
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
        };
        // Default home shard uses natural lowest ID: `s2` < `s10` (index 1).
        let snap = ShardMapSnapshot::from_config(&cfg);
        assert_eq!(snap.home_shard, Some(1));
        assert_eq!(snap.home().unwrap().id, "s2");

        let cache = RoutingPlanCache::new();
        for (sql, expect_write) in [
            ("SELECT v FROM settings WHERE k = 'x'", false),
            ("SELECT v FROM settings WHERE k = 'x' FOR UPDATE", true),
            ("INSERT INTO settings (k, v) VALUES ('x', '1')", true),
            ("UPDATE settings SET v = '2' WHERE k = 'x'", true),
            ("DELETE FROM settings WHERE k = 'x'", true),
            ("COPY settings FROM STDIN", true),
            (
                "WITH cte AS (SELECT * FROM settings) SELECT * FROM cte",
                false,
            ),
            ("SELECT nextval('ids')", true),
            ("SELECT currval('ids')", true),
            ("SELECT setval('ids', 100)", true),
            ("SELECT lastval()", true),
            ("SELECT pg_catalog.nextval('public.ids')", true),
            ("SELECT pg_try_advisory_xact_lock(7)", true),
            ("SELECT pg_advisory_lock(42, 9)", true),
            ("SELECT pg_advisory_unlock_all()", true),
        ] {
            match cache.plan(sql, &[], &snap, None, None) {
                RoutePlan::SingleShard {
                    shard_idx,
                    shard_id,
                    target_addr,
                    reason,
                    is_write,
                    ..
                } => {
                    assert_eq!(shard_idx, 1, "sql={sql}");
                    assert_eq!(shard_id, "s2", "sql={sql}");
                    assert_eq!(target_addr, "127.0.0.1:5402", "sql={sql}");
                    assert_eq!(reason, RouteReason::FixedHomeShard, "sql={sql}");
                    assert_eq!(is_write, expect_write, "sql={sql}");
                }
                other => panic!("expected FixedHomeShard SingleShard for {sql:?}, got {other:?}"),
            }
        }

        // Control, pure scalar, CTE-only, table-valued function, and system catalog queries stay Passthrough.
        for sql in [
            "BEGIN",
            "COMMIT",
            "SET application_name = 'app'",
            "SHOW search_path",
            "SELECT 1",
            "SELECT current_setting('app.x', true)",
            "SELECT * FROM pg_catalog.pg_tables",
            "SELECT * FROM pg_class",
            "SELECT * FROM information_schema.tables",
            "SELECT * FROM generate_series(1, 5)",
            "WITH c AS (SELECT 1 AS x) SELECT x FROM c",
            "SELECT EXTRACT(EPOCH FROM now())",
        ] {
            assert!(
                matches!(
                    cache.plan(sql, &[], &snap, None, None),
                    RoutePlan::Passthrough
                ),
                "expected Passthrough for {sql:?}"
            );
        }

        // Explicit home shard preference moves all unlisted objects deterministically to `s10`.
        let custom_home = snap.clone().with_home_preference(Some("s10"));
        assert_eq!(custom_home.home_shard, Some(0));
        match cache.plan("SELECT nextval('ids')", &[], &custom_home, None, None) {
            RoutePlan::SingleShard {
                shard_idx,
                shard_id,
                reason,
                ..
            } => {
                assert_eq!(shard_idx, 0);
                assert_eq!(shard_id, "s10");
                assert_eq!(reason, RouteReason::FixedHomeShard);
            }
            other => panic!("expected custom home shard s10, got {other:?}"),
        }

        // Explicit operator hint overrides the fixed home shard when inspecting non-home shards.
        match cache.plan(
            "/*helios:shard=s10*/ SELECT * FROM settings",
            &[],
            &snap,
            None,
            None,
        ) {
            RoutePlan::SingleShard {
                shard_id, reason, ..
            } => {
                assert_eq!(shard_id, "s10");
                assert_eq!(reason, RouteReason::HintOverride);
            }
            other => panic!("expected hint override to s10, got {other:?}"),
        }
    }

    #[test]
    fn wave3_scoped_settings_cursors_copy_out_and_insert_suffix() {
        assert_eq!(
            parse_set_helios_shard_scoped("SET LOCAL helios.shard = 's0'"),
            Some((true, Ok(Some("s0".to_string()))))
        );
        assert_eq!(
            parse_set_helios_shard_scoped("SET SESSION helios.shard = 's0'"),
            Some((false, Ok(Some("s0".to_string()))))
        );
        assert_eq!(
            parse_set_helios_tenant_scoped("SET LOCAL helios.tenant TO 'acme'"),
            Some((true, Some("acme".to_string())))
        );
        assert_eq!(
            parse_declare_cursor("DECLARE c NO SCROLL CURSOR FOR SELECT id FROM items"),
            Some(("c".to_string(), "SELECT id FROM items"))
        );
        assert_eq!(
            parse_cursor_op("FETCH ALL FROM c"),
            Some(("FETCH", "c".to_string()))
        );
        assert_eq!(
            parse_cursor_op("CLOSE ALL"),
            Some(("CLOSE_ALL", String::new()))
        );
        let (tuples, suffix) = split_values_tuples_and_suffix(
            " (1, 2), (3, 4) ON CONFLICT (id) DO NOTHING RETURNING id;",
        );
        assert_eq!(tuples, vec!["(1, 2)", "(3, 4)"]);
        assert_eq!(suffix, "ON CONFLICT (id) DO NOTHING RETURNING id");
    }
}
