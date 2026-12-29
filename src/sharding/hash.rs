//! Shard slot hash functions (`PX-W09` `S0`/`S1`):
//!
//! 1. `hdb_slot_v1`: HeliosDB Nano 5.0's `partition_hash_v1` specification
//!    (`XXH64(seed = 0, canonical_bytes) % 16384`, 11 canonical type tags `00..0a`),
//!    verified against all 44 frozen contract vectors (`P01..P34`, `N01..N10`).
//! 2. `pg_hash`: PostgreSQL 18 `PARTITION BY HASH` compatibility
//!    (`HASH_PARTITION_SEED = 0x7A5B22367996DCFD`, lookup3 `hash_uint32_extended`
//!    / `hash_bytes_extended`, and `hash_combine64`), verified against live PG 18.4.

use crate::config::KeyFamily;
use serde::{Deserialize, Serialize};
use std::fmt;
use thiserror::Error;

/// Number of virtual hash slots in `hdb_slot_v1` (`0..16384`).
pub const HDB_SLOT_COUNT: u64 = 16_384;

/// Bitmask for `mod 16384`.
pub const HDB_SLOT_MASK: u64 = HDB_SLOT_COUNT - 1;

/// PostgreSQL's `HASH_PARTITION_SEED` (`0x7A5B22367996DCFD`).
pub const PG_HASH_PARTITION_SEED: u64 = 0x7A5B_2236_7996_DCFD;

/// Hash canonicalization mode for shard key literals and text parameters.
///
/// `StrictV2` is the default as of `4.0.0`: it preserves leading/trailing
/// whitespace, keeps literal `"null"` strings distinct from SQL `NULL`, and
/// detects canonical hyphenated UUID strings under `family = "auto"` so text
/// and binary UUIDs route to the same shard. `LegacyV1` remains available via
/// `[sharding] hash_mode = "legacy_v1"` for zero-downtime migration.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ShardHashMode {
    LegacyV1,
    #[default]
    StrictV2,
}

impl ShardHashMode {
    /// Wire/config name of this mode (`"legacy_v1"` or `"strict_v2"`).
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::LegacyV1 => "legacy_v1",
            Self::StrictV2 => "strict_v2",
        }
    }
}

/// Errors raised while canonicalizing a shard key value (`22003`, `22023`, `0A000`).
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum HashError {
    #[error("numeric shard key value {0:?} is out of canonical range (22003)")]
    NumericOutOfRange(String),
    #[error("invalid shard key literal {literal:?} for family {family:?}: {reason}")]
    InvalidLiteral {
        family: KeyFamily,
        literal: String,
        reason: &'static str,
    },
    #[error("unsupported shard key type (0A000)")]
    UnsupportedType,
}

impl HashError {
    pub fn sqlstate(&self) -> &'static str {
        match self {
            Self::NumericOutOfRange(_) => "22003",
            Self::InvalidLiteral { .. } => "22023",
            Self::UnsupportedType => "0A000",
        }
    }
}

/// Typed datum ready for canonical `hdb_slot_v1` or `pg_hash` hashing.
#[derive(Debug, Clone, PartialEq)]
pub enum KeyDatum {
    Null,
    Bool(bool),
    Int2(i16),
    Int4(i32),
    Int8(i64),
    Float8(f64),
    /// Normalized or raw decimal string.
    Numeric(String),
    /// Text string; `char_trimmed` is `true` for `CHAR(n)` (strips trailing U+0020).
    Text {
        value: String,
        char_trimmed: bool,
    },
    Bytes(Vec<u8>),
    /// Days since proleptic Gregorian `0001-01-01` (1970-01-01 = `719_163`).
    Date(i32),
    /// Signed microseconds since `1970-01-01 00:00:00 UTC`.
    TimestampMicros(i64),
    /// Signed microseconds since midnight (`00:00:00`).
    TimeMicros(i64),
    Uuid([u8; 16]),
}

impl fmt::Display for KeyDatum {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Null => f.write_str("NULL"),
            Self::Bool(b) => write!(f, "{b}"),
            Self::Int2(v) => write!(f, "{v}"),
            Self::Int4(v) => write!(f, "{v}"),
            Self::Int8(v) => write!(f, "{v}"),
            Self::Float8(v) => write!(f, "{v}"),
            Self::Numeric(s) => f.write_str(s),
            Self::Text { value, .. } => f.write_str(value),
            Self::Bytes(b) => {
                f.write_str("\\x")?;
                for byte in b {
                    write!(f, "{byte:02x}")?;
                }
                Ok(())
            }
            Self::Date(d) => write!(f, "date:{d}"),
            Self::TimestampMicros(u) => write!(f, "ts:{u}"),
            Self::TimeMicros(u) => write!(f, "time:{u}"),
            Self::Uuid(u) => write!(f, "{}", uuid::Uuid::from_bytes(*u)),
        }
    }
}

// =============================================================================
// Pure-Rust XXH64 (seed = 0 reference matches xxHash64 specification)
// =============================================================================

const PRIME64_1: u64 = 0x9E37_79B1_85EB_CA87;
const PRIME64_2: u64 = 0xC2B2_AE3D_27D4_EB4F;
const PRIME64_3: u64 = 0x1656_67B1_9E37_79F9;
const PRIME64_4: u64 = 0x85EB_CA77_C2B2_AE63;
const PRIME64_5: u64 = 0x27D4_EB2F_1656_67C5;

#[inline]
fn xxh64_round(acc: u64, input: u64) -> u64 {
    acc.wrapping_add(input.wrapping_mul(PRIME64_2))
        .rotate_left(31)
        .wrapping_mul(PRIME64_1)
}

#[inline]
fn xxh64_merge_round(acc: u64, val: u64) -> u64 {
    let acc = acc ^ xxh64_round(0, val);
    acc.wrapping_mul(PRIME64_1).wrapping_add(PRIME64_4)
}

#[inline]
fn read_le_u64(b: &[u8]) -> u64 {
    u64::from_le_bytes(b[..8].try_into().expect("8 bytes"))
}

#[inline]
fn read_le_u32(b: &[u8]) -> u64 {
    u32::from_le_bytes(b[..4].try_into().expect("4 bytes")) as u64
}

/// Compute 64-bit xxHash (`XXH64`) with explicit `seed`.
pub fn xxh64(seed: u64, input: &[u8]) -> u64 {
    let len = input.len();
    let mut pos = 0usize;
    let mut h64: u64;

    if len >= 32 {
        let mut v1 = seed.wrapping_add(PRIME64_1).wrapping_add(PRIME64_2);
        let mut v2 = seed.wrapping_add(PRIME64_2);
        let mut v3 = seed;
        let mut v4 = seed.wrapping_sub(PRIME64_1);

        while pos + 32 <= len {
            v1 = xxh64_round(v1, read_le_u64(&input[pos..]));
            v2 = xxh64_round(v2, read_le_u64(&input[pos + 8..]));
            v3 = xxh64_round(v3, read_le_u64(&input[pos + 16..]));
            v4 = xxh64_round(v4, read_le_u64(&input[pos + 24..]));
            pos += 32;
        }

        h64 = v1
            .rotate_left(1)
            .wrapping_add(v2.rotate_left(7))
            .wrapping_add(v3.rotate_left(12))
            .wrapping_add(v4.rotate_left(18));
        h64 = xxh64_merge_round(h64, v1);
        h64 = xxh64_merge_round(h64, v2);
        h64 = xxh64_merge_round(h64, v3);
        h64 = xxh64_merge_round(h64, v4);
    } else {
        h64 = seed.wrapping_add(PRIME64_5);
    }

    h64 = h64.wrapping_add(len as u64);

    while pos + 8 <= len {
        let k1 = xxh64_round(0, read_le_u64(&input[pos..]));
        h64 ^= k1;
        h64 = h64
            .rotate_left(27)
            .wrapping_mul(PRIME64_1)
            .wrapping_add(PRIME64_4);
        pos += 8;
    }

    if pos + 4 <= len {
        h64 ^= read_le_u32(&input[pos..]).wrapping_mul(PRIME64_1);
        h64 = h64
            .rotate_left(23)
            .wrapping_mul(PRIME64_2)
            .wrapping_add(PRIME64_3);
        pos += 4;
    }

    while pos < len {
        h64 ^= (input[pos] as u64).wrapping_mul(PRIME64_5);
        h64 = h64.rotate_left(11).wrapping_mul(PRIME64_1);
        pos += 1;
    }

    h64 ^= h64 >> 33;
    h64 = h64.wrapping_mul(PRIME64_2);
    h64 ^= h64 >> 29;
    h64 = h64.wrapping_mul(PRIME64_3);
    h64 ^= h64 >> 32;
    h64
}

// =============================================================================
// Canonical `partition_hash_v1` (`hdb_slot_v1`) encoder
// =============================================================================

/// Normalize a SQL numeric string into canonical decimal ASCII matching
/// `rust_decimal::normalize().to_string()`, bounded to `rust_decimal`'s domain
/// (96-bit unsigned coefficient and scale `0..=28`).
pub fn normalize_decimal_text(raw: &str) -> Result<String, HashError> {
    let s = raw.trim();
    if s.is_empty()
        || s.eq_ignore_ascii_case("nan")
        || s.eq_ignore_ascii_case("inf")
        || s.eq_ignore_ascii_case("+inf")
        || s.eq_ignore_ascii_case("-inf")
        || s.eq_ignore_ascii_case("infinity")
        || s.eq_ignore_ascii_case("+infinity")
        || s.eq_ignore_ascii_case("-infinity")
    {
        return Err(HashError::NumericOutOfRange(raw.to_string()));
    }

    let (neg, unsigned) = if let Some(rest) = s.strip_prefix('-') {
        (true, rest)
    } else if let Some(rest) = s.strip_prefix('+') {
        (false, rest)
    } else {
        (false, s)
    };

    let (mantissa_part, exp_val): (&str, i32) =
        if let Some((m, e)) = unsigned.split_once(['e', 'E']) {
            let exp: i32 = e
                .parse()
                .map_err(|_| HashError::NumericOutOfRange(raw.to_string()))?;
            (m, exp)
        } else {
            (unsigned, 0)
        };

    let (int_str, frac_str) = match mantissa_part.split_once('.') {
        Some((i, f)) => (i, f),
        None => (mantissa_part, ""),
    };
    if int_str.is_empty() && frac_str.is_empty() {
        return Err(HashError::NumericOutOfRange(raw.to_string()));
    }
    if !int_str.bytes().all(|b| b.is_ascii_digit()) || !frac_str.bytes().all(|b| b.is_ascii_digit())
    {
        return Err(HashError::NumericOutOfRange(raw.to_string()));
    }

    let mut digits = String::with_capacity(int_str.len() + frac_str.len());
    digits.push_str(int_str);
    digits.push_str(frac_str);

    // Strip leading zeros to obtain significant digits.
    let trimmed = digits.trim_start_matches('0');
    if trimmed.is_empty() {
        return Ok("0".to_string());
    }

    // Scale relative to decimal point: value = trimmed * 10^(-scale)
    let raw_scale = (frac_str.len() as i64) - (exp_val as i64);
    let trimmed = trimmed.trim_end_matches('0');
    let trailing_zeros = digits.trim_start_matches('0').len() - trimmed.len();
    let final_scale = raw_scale - (trailing_zeros as i64);

    // Build integer coefficient and validate 96-bit mantissa + scale 0..=28 domain.
    let mut coeff_digits = trimmed.to_string();
    let effective_scale: u32 = if final_scale < 0 {
        let extra = usize::try_from(-final_scale)
            .map_err(|_| HashError::NumericOutOfRange(raw.to_string()))?;
        if coeff_digits.len() + extra > 30 {
            return Err(HashError::NumericOutOfRange(raw.to_string()));
        }
        coeff_digits.extend(std::iter::repeat_n('0', extra));
        0
    } else if final_scale > 28 {
        return Err(HashError::NumericOutOfRange(raw.to_string()));
    } else {
        final_scale as u32
    };

    let coeff: u128 = coeff_digits
        .parse()
        .map_err(|_| HashError::NumericOutOfRange(raw.to_string()))?;
    // `rust_decimal` holds 96-bit mantissas (`<= 2^96 - 1`).
    if coeff > ((1u128 << 96) - 1) {
        return Err(HashError::NumericOutOfRange(raw.to_string()));
    }

    let mut out = String::with_capacity(coeff_digits.len() + 4);
    if neg {
        out.push('-');
    }
    if effective_scale == 0 {
        out.push_str(&coeff_digits);
        return Ok(out);
    }

    let scale_usize = effective_scale as usize;
    if coeff_digits.len() <= scale_usize {
        out.push_str("0.");
        for _ in 0..(scale_usize - coeff_digits.len()) {
            out.push('0');
        }
        out.push_str(&coeff_digits);
    } else {
        let split = coeff_digits.len() - scale_usize;
        out.push_str(&coeff_digits[..split]);
        out.push('.');
        out.push_str(&coeff_digits[split..]);
    }
    Ok(out)
}

/// Civil date (`year, month, day`) -> days since Unix epoch (`1970-01-01 = 0`).
/// Uses Howard Hinnant's proleptic Gregorian algorithm.
fn days_from_civil(year: i64, month: u32, day: u32) -> i64 {
    let y = if month <= 2 { year - 1 } else { year };
    let era = y.div_euclid(400);
    let yoe = y.rem_euclid(400);
    let m = month as i64;
    let doy = (153 * (m + if m > 2 { -3 } else { 9 }) + 2) / 5 + (day as i64) - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

/// Days since proleptic Gregorian `0001-01-01` (`1970-01-01 = 719163`).
pub fn parse_proleptic_date(s: &str) -> Result<i32, HashError> {
    let t = s.trim();
    let parts: Vec<&str> = t.split('-').collect();
    if parts.len() != 3 {
        return Err(HashError::InvalidLiteral {
            family: KeyFamily::Date,
            literal: s.to_string(),
            reason: "expected YYYY-MM-DD",
        });
    }
    let y: i64 = parts[0].parse().map_err(|_| HashError::InvalidLiteral {
        family: KeyFamily::Date,
        literal: s.to_string(),
        reason: "invalid year",
    })?;
    let m: u32 = parts[1].parse().map_err(|_| HashError::InvalidLiteral {
        family: KeyFamily::Date,
        literal: s.to_string(),
        reason: "invalid month",
    })?;
    let d: u32 = parts[2].parse().map_err(|_| HashError::InvalidLiteral {
        family: KeyFamily::Date,
        literal: s.to_string(),
        reason: "invalid day",
    })?;
    if !(1..=12).contains(&m) || !(1..=31).contains(&d) {
        return Err(HashError::InvalidLiteral {
            family: KeyFamily::Date,
            literal: s.to_string(),
            reason: "month/day out of range",
        });
    }
    let unix_days = days_from_civil(y, m, d);
    i32::try_from(unix_days + 719_163).map_err(|_| HashError::InvalidLiteral {
        family: KeyFamily::Date,
        literal: s.to_string(),
        reason: "date overflow",
    })
}

fn parse_hms_micros(s: &str, family: KeyFamily) -> Result<i64, HashError> {
    let t = s.trim();
    let (hms, frac) = match t.split_once('.') {
        Some((h, f)) => (h, Some(f)),
        None => (t, None),
    };
    let parts: Vec<&str> = hms.split(':').collect();
    if parts.len() != 3 {
        return Err(HashError::InvalidLiteral {
            family,
            literal: s.to_string(),
            reason: "expected HH:MM:SS[.ffffff]",
        });
    }
    let hh: i64 = parts[0].parse().map_err(|_| HashError::InvalidLiteral {
        family,
        literal: s.to_string(),
        reason: "invalid hour",
    })?;
    let mm: i64 = parts[1].parse().map_err(|_| HashError::InvalidLiteral {
        family,
        literal: s.to_string(),
        reason: "invalid minute",
    })?;
    let ss: i64 = parts[2].parse().map_err(|_| HashError::InvalidLiteral {
        family,
        literal: s.to_string(),
        reason: "invalid second",
    })?;
    if !(0..=23).contains(&hh) || !(0..=59).contains(&mm) || !(0..=59).contains(&ss) {
        return Err(HashError::InvalidLiteral {
            family,
            literal: s.to_string(),
            reason: "time component out of range",
        });
    }
    let micros = if let Some(f) = frac {
        if !f.bytes().all(|b| b.is_ascii_digit()) || f.is_empty() || f.len() > 6 {
            return Err(HashError::InvalidLiteral {
                family,
                literal: s.to_string(),
                reason: "invalid fractional seconds",
            });
        }
        let mut padded = [b'0'; 6];
        padded[..f.len()].copy_from_slice(f.as_bytes());
        std::str::from_utf8(&padded)
            .ok()
            .and_then(|p| p.parse::<i64>().ok())
            .unwrap_or(0)
    } else {
        0
    };
    Ok((hh * 3600 + mm * 60 + ss) * 1_000_000 + micros)
}

/// Parse `YYYY-MM-DD[ T]HH:MM:SS[.ffffff][UTC|Z|+HH[:MM]|-HH[:MM]]` into UTC microseconds
/// since `1970-01-01 00:00:00 UTC`.
pub fn parse_timestamp_micros(s: &str) -> Result<i64, HashError> {
    let t = s.trim();
    let (date_str, rest) =
        t.split_once([' ', 'T', 't'])
            .ok_or_else(|| HashError::InvalidLiteral {
                family: KeyFamily::Timestamp,
                literal: s.to_string(),
                reason: "expected timestamp date and time",
            })?;
    let proleptic_day = parse_proleptic_date(date_str)?;
    let unix_days = (proleptic_day as i64) - 719_163;

    let rest = rest.trim();
    let (time_part, tz_offset_secs): (&str, i64) = if let Some(stripped) = rest.strip_suffix("UTC")
    {
        (stripped.trim(), 0)
    } else if let Some(stripped) = rest.strip_suffix("utc") {
        (stripped.trim(), 0)
    } else if let Some(stripped) = rest.strip_suffix(['Z', 'z']) {
        (stripped.trim(), 0)
    } else if let Some(idx) = rest.rfind(['+', '-']) {
        let sign = if &rest[idx..idx + 1] == "+" {
            1i64
        } else {
            -1i64
        };
        let tz = &rest[idx + 1..];
        let (th, tm) = match tz.split_once(':') {
            Some((h, m)) => (h, m),
            None if tz.len() == 4 && tz.is_ascii() => (&tz[..2], &tz[2..4]),
            None => (tz, "0"),
        };
        let hh: i64 = th.parse().map_err(|_| HashError::InvalidLiteral {
            family: KeyFamily::Timestamp,
            literal: s.to_string(),
            reason: "invalid timezone hours",
        })?;
        let mm: i64 = tm.parse().map_err(|_| HashError::InvalidLiteral {
            family: KeyFamily::Timestamp,
            literal: s.to_string(),
            reason: "invalid timezone minutes",
        })?;
        (&rest[..idx], sign * (hh * 3600 + mm * 60))
    } else {
        (rest, 0)
    };

    let tod = parse_hms_micros(time_part, KeyFamily::Timestamp)?;
    Ok(unix_days * 86_400_000_000 + tod - tz_offset_secs * 1_000_000)
}

/// Encode a single [`KeyDatum`] using `partition_hash_v1` canonical framing (`00..0a`).
pub fn append_canonical_key_bytes(datum: &KeyDatum, out: &mut Vec<u8>) -> Result<(), HashError> {
    match datum {
        KeyDatum::Null => out.push(0x00),
        KeyDatum::Bool(b) => {
            out.push(0x01);
            out.push(u8::from(*b));
        }
        KeyDatum::Int2(v) => {
            out.push(0x02);
            out.extend_from_slice(&(*v as i64).to_be_bytes());
        }
        KeyDatum::Int4(v) => {
            out.push(0x02);
            out.extend_from_slice(&(*v as i64).to_be_bytes());
        }
        KeyDatum::Int8(v) => {
            out.push(0x02);
            out.extend_from_slice(&v.to_be_bytes());
        }
        KeyDatum::Float8(v) => {
            out.push(0x03);
            let bits = if v.is_nan() {
                0x7ff8_0000_0000_0000u64
            } else if *v == 0.0 {
                0u64
            } else {
                v.to_bits()
            };
            out.extend_from_slice(&bits.to_be_bytes());
        }
        KeyDatum::Numeric(raw) => {
            let norm = normalize_decimal_text(raw)?;
            out.push(0x04);
            out.extend_from_slice(&(norm.len() as u32).to_be_bytes());
            out.extend_from_slice(norm.as_bytes());
        }
        KeyDatum::Text {
            value,
            char_trimmed,
        } => {
            let sliced = if *char_trimmed {
                value.trim_end_matches(' ')
            } else {
                value.as_str()
            };
            out.push(0x05);
            out.extend_from_slice(&(sliced.len() as u32).to_be_bytes());
            out.extend_from_slice(sliced.as_bytes());
        }
        KeyDatum::Bytes(bytes) => {
            out.push(0x06);
            out.extend_from_slice(&(bytes.len() as u32).to_be_bytes());
            out.extend_from_slice(bytes);
        }
        KeyDatum::Date(proleptic_day) => {
            out.push(0x07);
            out.extend_from_slice(&proleptic_day.to_be_bytes());
        }
        KeyDatum::TimestampMicros(micros) => {
            out.push(0x08);
            out.extend_from_slice(&micros.to_be_bytes());
        }
        KeyDatum::TimeMicros(micros) => {
            out.push(0x09);
            out.extend_from_slice(&micros.to_be_bytes());
        }
        KeyDatum::Uuid(bytes) => {
            out.push(0x0a);
            out.extend_from_slice(bytes);
        }
    }
    Ok(())
}

/// Encode a composite key `&[KeyDatum]` into canonical `partition_hash_v1` bytes.
pub fn canonical_key_bytes(keys: &[KeyDatum]) -> Result<Vec<u8>, HashError> {
    let mut out = Vec::with_capacity(keys.len() * 12);
    for k in keys {
        append_canonical_key_bytes(k, &mut out)?;
    }
    Ok(out)
}

/// Compute `partition_hash_v1(keys)` = `(hash_u64, slot_0_to_16383)`.
pub fn hdb_slot_v1(keys: &[KeyDatum]) -> Result<(u64, u16), HashError> {
    let bytes = canonical_key_bytes(keys)?;
    let hash = xxh64(0, &bytes);
    let slot = (hash & HDB_SLOT_MASK) as u16;
    Ok((hash, slot))
}

/// Parse a SQL literal string into a [`KeyDatum`] typed by `family` using
/// [`ShardHashMode::default`] ([`ShardHashMode::StrictV2`] as of `4.0.0`).
pub fn parse_datum_for_family(family: KeyFamily, raw: &str) -> Result<KeyDatum, HashError> {
    parse_datum_for_family_with_mode(family, raw, ShardHashMode::default())
}

/// Parse a SQL literal string into a [`KeyDatum`] typed by `family` under `mode`.
///
/// Under [`ShardHashMode::StrictV2`], text values preserve leading/trailing
/// whitespace and literal `"null"` strings (any ASCII case) are hashed as text
/// rather than collapsed to [`KeyDatum::Null`]. Callers representing true SQL
/// `NULL` (keyword `NULL`, wire length `-1`, or `COPY` `\N`) must construct
/// [`KeyDatum::Null`] directly before invoking this parser.
pub fn parse_datum_for_family_with_mode(
    family: KeyFamily,
    raw: &str,
    mode: ShardHashMode,
) -> Result<KeyDatum, HashError> {
    if mode == ShardHashMode::StrictV2 {
        match family {
            KeyFamily::Null => return Ok(KeyDatum::Null),
            KeyFamily::Text => {
                return Ok(KeyDatum::Text {
                    value: raw.to_string(),
                    char_trimmed: false,
                });
            }
            KeyFamily::Auto => {
                return if let Ok(v) = raw.parse::<i64>() {
                    Ok(KeyDatum::Int8(v))
                } else if let Some(u) = parse_canonical_uuid_str(raw) {
                    Ok(KeyDatum::Uuid(*u.as_bytes()))
                } else {
                    Ok(KeyDatum::Text {
                        value: raw.to_string(),
                        char_trimmed: false,
                    })
                };
            }
            KeyFamily::Bytes => {
                let bytes = if let Some(hex_part) =
                    raw.strip_prefix("\\x").or_else(|| raw.strip_prefix("\\X"))
                {
                    decode_hex_bytes(hex_part).ok_or_else(|| HashError::InvalidLiteral {
                        family,
                        literal: raw.to_string(),
                        reason: "invalid hex bytea",
                    })?
                } else {
                    raw.as_bytes().to_vec()
                };
                return Ok(KeyDatum::Bytes(bytes));
            }
            _ => {}
        }
    }

    let t = raw.trim();
    if mode == ShardHashMode::LegacyV1 && t.eq_ignore_ascii_case("NULL") {
        return Ok(KeyDatum::Null);
    }
    match family {
        KeyFamily::Auto => {
            if let Ok(v) = t.parse::<i64>() {
                Ok(KeyDatum::Int8(v))
            } else {
                Ok(KeyDatum::Text {
                    value: t.to_string(),
                    char_trimmed: false,
                })
            }
        }
        KeyFamily::Null => Ok(KeyDatum::Null),
        KeyFamily::Boolean => {
            let lower = t.to_ascii_lowercase();
            let b = match lower.as_str() {
                "true" | "t" | "1" | "on" | "yes" => true,
                "false" | "f" | "0" | "off" | "no" => false,
                _ => {
                    return Err(HashError::InvalidLiteral {
                        family,
                        literal: raw.to_string(),
                        reason: "expected boolean",
                    })
                }
            };
            Ok(KeyDatum::Bool(b))
        }
        KeyFamily::Integer => {
            let v: i64 = t.parse().map_err(|_| HashError::InvalidLiteral {
                family,
                literal: raw.to_string(),
                reason: "expected signed 64-bit integer",
            })?;
            Ok(KeyDatum::Int8(v))
        }
        KeyFamily::Float => {
            let v: f64 = if t.eq_ignore_ascii_case("nan") {
                f64::NAN
            } else if t.eq_ignore_ascii_case("infinity") || t.eq_ignore_ascii_case("inf") {
                f64::INFINITY
            } else if t.eq_ignore_ascii_case("-infinity") || t.eq_ignore_ascii_case("-inf") {
                f64::NEG_INFINITY
            } else {
                t.parse().map_err(|_| HashError::InvalidLiteral {
                    family,
                    literal: raw.to_string(),
                    reason: "expected float64",
                })?
            };
            Ok(KeyDatum::Float8(v))
        }
        KeyFamily::Numeric => {
            let norm = normalize_decimal_text(t)?;
            Ok(KeyDatum::Numeric(norm))
        }
        KeyFamily::Text => Ok(KeyDatum::Text {
            value: t.to_string(),
            char_trimmed: false,
        }),
        KeyFamily::Bytes => {
            let bytes =
                if let Some(hex_part) = t.strip_prefix("\\x").or_else(|| t.strip_prefix("\\X")) {
                    decode_hex_bytes(hex_part).ok_or_else(|| HashError::InvalidLiteral {
                        family,
                        literal: raw.to_string(),
                        reason: "invalid hex bytea",
                    })?
                } else {
                    t.as_bytes().to_vec()
                };
            Ok(KeyDatum::Bytes(bytes))
        }
        KeyFamily::Date => Ok(KeyDatum::Date(parse_proleptic_date(t)?)),
        KeyFamily::Timestamp => Ok(KeyDatum::TimestampMicros(parse_timestamp_micros(t)?)),
        KeyFamily::Time => Ok(KeyDatum::TimeMicros(parse_hms_micros(t, KeyFamily::Time)?)),
        KeyFamily::Uuid => {
            let u = uuid::Uuid::parse_str(t).map_err(|_| HashError::InvalidLiteral {
                family,
                literal: raw.to_string(),
                reason: "invalid UUID",
            })?;
            Ok(KeyDatum::Uuid(*u.as_bytes()))
        }
    }
}

fn parse_canonical_uuid_str(raw: &str) -> Option<uuid::Uuid> {
    let b = raw.as_bytes();
    if b.len() != 36 || b[8] != b'-' || b[13] != b'-' || b[18] != b'-' || b[23] != b'-' {
        return None;
    }
    uuid::Uuid::parse_str(raw).ok()
}

fn decode_hex_bytes(hex: &str) -> Option<Vec<u8>> {
    if hex.len() % 2 != 0 {
        return None;
    }
    let mut out = Vec::with_capacity(hex.len() / 2);
    for chunk in hex.as_bytes().chunks_exact(2) {
        let hi = hex_nibble(chunk[0])?;
        let lo = hex_nibble(chunk[1])?;
        out.push((hi << 4) | lo);
    }
    Some(out)
}

fn hex_nibble(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

// =============================================================================
// PostgreSQL 18 `pg_hash` compatibility (`src/common/hashfn.c` + `partbounds.c`)
// =============================================================================

#[inline]
fn pg_mix(a: &mut u32, b: &mut u32, c: &mut u32) {
    *a = a.wrapping_sub(*c);
    *a ^= c.rotate_left(4);
    *c = c.wrapping_add(*b);
    *b = b.wrapping_sub(*a);
    *b ^= a.rotate_left(6);
    *a = a.wrapping_add(*c);
    *c = c.wrapping_sub(*b);
    *c ^= b.rotate_left(8);
    *b = b.wrapping_add(*a);
    *a = a.wrapping_sub(*c);
    *a ^= c.rotate_left(16);
    *c = c.wrapping_add(*b);
    *b = b.wrapping_sub(*a);
    *b ^= a.rotate_left(19);
    *a = a.wrapping_add(*c);
    *c = c.wrapping_sub(*b);
    *c ^= b.rotate_left(4);
    *b = b.wrapping_add(*a);
}

#[inline]
fn pg_final(a: &mut u32, b: &mut u32, c: &mut u32) {
    *c ^= *b;
    *c = c.wrapping_sub(b.rotate_left(14));
    *a ^= *c;
    *a = a.wrapping_sub(c.rotate_left(11));
    *b ^= *a;
    *b = b.wrapping_sub(a.rotate_left(25));
    *c ^= *b;
    *c = c.wrapping_sub(b.rotate_left(16));
    *a ^= *c;
    *a = a.wrapping_sub(c.rotate_left(4));
    *b ^= *a;
    *b = b.wrapping_sub(a.rotate_left(14));
    *c ^= *b;
    *c = c.wrapping_sub(b.rotate_left(24));
}

/// PostgreSQL `hash_uint32_extended(k, seed)`.
pub fn pg_hash_uint32_extended(k: u32, seed: u64) -> u64 {
    let mut a = 0x9e37_79b9u32.wrapping_add(4).wrapping_add(3923095);
    let mut b = a;
    let mut c = a;
    if seed != 0 {
        a = a.wrapping_add((seed >> 32) as u32);
        b = b.wrapping_add(seed as u32);
        pg_mix(&mut a, &mut b, &mut c);
    }
    a = a.wrapping_add(k);
    pg_final(&mut a, &mut b, &mut c);
    ((b as u64) << 32) | (c as u64)
}

/// PostgreSQL `hash_bytes_extended(data, seed)` (`src/common/hashfn.c`).
pub fn pg_hash_bytes_extended(data: &[u8], seed: u64) -> u64 {
    let mut a = 0x9e37_79b9u32
        .wrapping_add(data.len() as u32)
        .wrapping_add(3923095);
    let mut b = a;
    let mut c = a;
    if seed != 0 {
        a = a.wrapping_add((seed >> 32) as u32);
        b = b.wrapping_add(seed as u32);
        pg_mix(&mut a, &mut b, &mut c);
    }

    let mut pos = 0usize;
    let len = data.len();
    while len - pos >= 12 {
        a = a.wrapping_add(u32::from_le_bytes(data[pos..pos + 4].try_into().unwrap()));
        b = b.wrapping_add(u32::from_le_bytes(
            data[pos + 4..pos + 8].try_into().unwrap(),
        ));
        c = c.wrapping_add(u32::from_le_bytes(
            data[pos + 8..pos + 12].try_into().unwrap(),
        ));
        pg_mix(&mut a, &mut b, &mut c);
        pos += 12;
    }

    let mut tail = [0u8; 12];
    tail[..len - pos].copy_from_slice(&data[pos..]);
    a = a.wrapping_add(u32::from_le_bytes(tail[0..4].try_into().unwrap()));
    b = b.wrapping_add(u32::from_le_bytes(tail[4..8].try_into().unwrap()));
    // PostgreSQL `hash_bytes_extended` reserves the lowest byte of `c` for length in the tail switch.
    c = c.wrapping_add(u32::from_le_bytes(tail[8..12].try_into().unwrap()) << 8);
    pg_final(&mut a, &mut b, &mut c);
    ((b as u64) << 32) | (c as u64)
}

/// PostgreSQL `hashint8extended(val, seed)`.
pub fn pg_hash_int8_extended(val: i64, seed: u64) -> u64 {
    let mut lohalf = val as u32;
    let hihalf = (val >> 32) as u32;
    lohalf ^= if val >= 0 { hihalf } else { !hihalf };
    pg_hash_uint32_extended(lohalf, seed)
}

/// PostgreSQL `hash_combine64(a, b)` from `src/include/common/hashfn.h`.
#[inline]
pub fn pg_hash_combine64(a: u64, b: u64) -> u64 {
    a ^ b
        .wrapping_add(0x49a0_f4dd_15e5_a8e3)
        .wrapping_add(a << 54)
        .wrapping_add(a >> 7)
}

/// Hash a [`KeyDatum`] using PostgreSQL's partition hash extended function.
pub fn pg_hash_datum(datum: &KeyDatum) -> Option<u64> {
    match datum {
        KeyDatum::Null => None,
        KeyDatum::Bool(b) => Some(pg_hash_uint32_extended(
            u32::from(*b),
            PG_HASH_PARTITION_SEED,
        )),
        KeyDatum::Int2(v) => Some(pg_hash_uint32_extended(*v as u32, PG_HASH_PARTITION_SEED)),
        KeyDatum::Int4(v) => Some(pg_hash_uint32_extended(*v as u32, PG_HASH_PARTITION_SEED)),
        KeyDatum::Int8(v) => Some(pg_hash_int8_extended(*v, PG_HASH_PARTITION_SEED)),
        KeyDatum::Float8(v) => {
            let val = if *v == 0.0 { 0.0f64 } else { *v };
            Some(pg_hash_bytes_extended(
                &val.to_ne_bytes(),
                PG_HASH_PARTITION_SEED,
            ))
        }
        KeyDatum::Text {
            value,
            char_trimmed,
        } => {
            let s = if *char_trimmed {
                value.trim_end_matches(' ')
            } else {
                value.as_str()
            };
            Some(pg_hash_bytes_extended(s.as_bytes(), PG_HASH_PARTITION_SEED))
        }
        KeyDatum::Bytes(b) => Some(pg_hash_bytes_extended(b, PG_HASH_PARTITION_SEED)),
        KeyDatum::Uuid(u) => Some(pg_hash_bytes_extended(u, PG_HASH_PARTITION_SEED)),
        KeyDatum::Date(proleptic_day) => {
            // PG `date` ADT is days since `2000-01-01` (2000-01-01 is UNIX day 10957 -> proleptic day 730120).
            let pg_days = (*proleptic_day - 730_120) as u32;
            Some(pg_hash_uint32_extended(pg_days, PG_HASH_PARTITION_SEED))
        }
        KeyDatum::TimestampMicros(unix_us) => {
            // PG timestamp ADT is microseconds since `2000-01-01 00:00:00 UTC`.
            const UNIX_TO_PG_US: i64 = 946_684_800_000_000;
            Some(pg_hash_int8_extended(
                *unix_us - UNIX_TO_PG_US,
                PG_HASH_PARTITION_SEED,
            ))
        }
        KeyDatum::TimeMicros(us) => Some(pg_hash_int8_extended(*us, PG_HASH_PARTITION_SEED)),
        KeyDatum::Numeric(s) => Some(pg_hash_bytes_extended(s.as_bytes(), PG_HASH_PARTITION_SEED)),
    }
}

/// Compute PostgreSQL `satisfies_hash_partition` remainder (`0..modulus`) for a key list.
pub fn pg_partition_hash_remainder(keys: &[KeyDatum], modulus: u64) -> u64 {
    assert!(modulus > 0, "pg_hash modulus must be > 0");
    let mut row_hash = 0u64;
    for k in keys {
        if let Some(h) = pg_hash_datum(k) {
            row_hash = pg_hash_combine64(row_hash, h);
        }
    }
    row_hash % modulus
}

/// Compute `pg_hash` mapped onto `0..16384` virtual slots.
pub fn pg_hash_slot(keys: &[KeyDatum]) -> u16 {
    pg_partition_hash_remainder(keys, HDB_SLOT_COUNT) as u16
}

#[cfg(test)]
mod tests {
    use super::*;

    fn to_hex(bytes: &[u8]) -> String {
        let mut s = String::with_capacity(bytes.len() * 2);
        for b in bytes {
            use fmt::Write as _;
            let _ = write!(s, "{b:02x}");
        }
        s
    }

    #[test]
    fn a_multibyte_timestamp_literal_is_refused() {
        let base = "2026-01-02 03:04:05+0130";
        assert!(parse_timestamp_micros(base).is_ok());
        // `hhmm` is four bytes; here some of them belong to one character.
        for zone in ["0é1", "01é", "éé", "0表", "表0", "🦀"] {
            let text = format!("2026-01-02 03:04:05+{zone}");
            assert!(parse_timestamp_micros(&text).is_err(), "{text}");
        }
        for (text, _) in crate::protocol::multibyte_twins(base) {
            assert!(parse_timestamp_micros(&text).is_err(), "{text}");
        }
    }

    #[test]
    fn xxh64_reference_vectors() {
        assert_eq!(xxh64(0, b""), 0xef46_db37_51d8_e999);
        assert_eq!(xxh64(0, b"a"), 0xd24e_c4f1_a98c_6e5b);
        assert_eq!(xxh64(0, b"abc"), 0x44bc_2cf5_ad77_0999);
    }

    #[test]
    fn hdb_slot_v1_all_44_frozen_contract_vectors() {
        let u07 = [0x07u8; 16];
        let u123: [u8; 16] = [
            0x12, 0x3e, 0x45, 0x67, 0xe8, 0x9b, 0x12, 0xd3, 0xa4, 0x56, 0x42, 0x66, 0x14, 0x17,
            0x40, 0x00,
        ];
        let v37_hex = format!("0a{}", "07".repeat(16));

        let vectors: Vec<(&str, Vec<KeyDatum>, &str, u64, u16)> = vec![
            // 1..=20
            ("P01 empty", vec![], "", 0xef46db3751d8e999, 10649),
            ("P02 NULL", vec![KeyDatum::Null], "00", 0xe934a84adb052768, 10088),
            ("P03 int 0", vec![KeyDatum::Int4(0)], "020000000000000000", 0xef03f80c2f2a1026, 4134),
            ("P04 int 1", vec![KeyDatum::Int4(1)], "020000000000000001", 0x85189b32d04a4015, 21),
            ("P05 int -1", vec![KeyDatum::Int4(-1)], "02ffffffffffffffff", 0x0c72a2d6abb7c8ff, 2303),
            ("P06 int 42", vec![KeyDatum::Int4(42)], "02000000000000002a", 0xdfa29505dcc19f67, 8039),
            ("P07 bigint max", vec![KeyDatum::Int8(i64::MAX)], "027fffffffffffffff", 0x779d0dfceaa03758, 14168),
            ("N01 bigint min", vec![KeyDatum::Int8(i64::MIN)], "028000000000000000", 0xed5f81fe300261fb, 8699),
            ("N02 smallint min", vec![KeyDatum::Int2(i16::MIN)], "02ffffffffffff8000", 0xc6f658a6799d3b91, 15249),
            ("P08 bool true", vec![KeyDatum::Bool(true)], "0101", 0x52fc4823a13c997a, 6522),
            ("N03 bool false", vec![KeyDatum::Bool(false)], "0100", 0xdd8f621dbf7f57f1, 6129),
            ("P09 double 1.5", vec![KeyDatum::Float8(1.5)], "033ff8000000000000", 0x91eff94b3cdcc65d, 1629),
            ("N04 real 0.1 widened", vec![KeyDatum::Float8(0.1f32 as f64)], "033fb99999a0000000", 0x88b246a2f495af8e, 12174),
            ("N05 double -0.0", vec![KeyDatum::Float8(-0.0)], "030000000000000000", 0x72707b1835bd39c5, 14789),
            ("N06 double NaN", vec![KeyDatum::Float8(f64::NAN)], "037ff8000000000000", 0xacf3f03ca89d1b8a, 7050),
            ("N07 double Inf", vec![KeyDatum::Float8(f64::INFINITY)], "037ff0000000000000", 0xf344573d213ee27d, 8829),
            ("P10 numeric 1.50", vec![KeyDatum::Numeric("1.50".into())], "0400000003312e35", 0x1f87693640d99a81, 6785),
            ("N08 numeric -0.00", vec![KeyDatum::Numeric("-0.00".into())], "040000000130", 0x3c5ba1e5379c66d0, 9936),
            ("N09 numeric -12.340", vec![KeyDatum::Numeric("-12.340".into())], "04000000062d31322e3334", 0xc862607b09a4df16, 7958),
            ("N10 numeric 1e3", vec![KeyDatum::Numeric("1e3".into())], "040000000431303030", 0xbf5ec77a1307ee04, 11780),
            // 21..=44 (plus integer widths & NaN/Inf/numeric overflow checks)
            ("V21 numeric 0.001", vec![KeyDatum::Numeric("0.001".into())], "0400000005302e303031", 0xa1a957cf2a3187b1, 1969),
            ("V22 text empty", vec![KeyDatum::Text { value: "".into(), char_trimmed: false }], "0500000000", 0xad14a64e34a31898, 6296),
            ("V23 text helios", vec![KeyDatum::Text { value: "helios".into(), char_trimmed: false }], "050000000668656c696f73", 0xf73b928f8d5bf83e, 14398),
            ("V24 text Helios", vec![KeyDatum::Text { value: "Helios".into(), char_trimmed: false }], "050000000648656c696f73", 0x4f61ebf7769e867a, 1658),
            ("V25 text héllo", vec![KeyDatum::Text { value: "héllo".into(), char_trimmed: false }], "050000000668c3a96c6c6f", 0xa26a483f018139dd, 14813),
            ("V26 char(5) ab   ", vec![KeyDatum::Text { value: "ab   ".into(), char_trimmed: true }], "05000000026162", 0xdcbddeee9201c75b, 1883),
            ("V27 text fox", vec![KeyDatum::Text { value: "the quick brown fox jumps over the lazy dog".into(), char_trimmed: false }], "050000002b74686520717569636b2062726f776e20666f78206a756d7073206f76657220746865206c617a7920646f67", 0x9733eccfbab2986c, 6252),
            ("V28 bytea deadbeef", vec![KeyDatum::Bytes(vec![0xde, 0xad, 0xbe, 0xef])], "0600000004deadbeef", 0xa5dea36f5fe15e5f, 7775),
            ("V29 bytea empty", vec![KeyDatum::Bytes(vec![])], "0600000000", 0x63bd9dd5a2c36e40, 11840),
            ("V30 date 2023-01-01", vec![KeyDatum::Date(parse_proleptic_date("2023-01-01").unwrap())], "07000b44d9", 0x0c19e5855c6f0ba3, 2979),
            ("V31 date 1970-01-01", vec![KeyDatum::Date(parse_proleptic_date("1970-01-01").unwrap())], "07000af93b", 0xcc871430e72d4329, 809),
            ("V32 ts 2023-11-14", vec![KeyDatum::TimestampMicros(parse_timestamp_micros("2023-11-14 22:13:20 UTC").unwrap())], "0800060a24181e4000", 0xc7927987a5f34add, 2781),
            ("V33 tstz 2024-02-29", vec![KeyDatum::TimestampMicros(parse_timestamp_micros("2024-02-29 12:00:00+02").unwrap())], "08000612825288a800", 0x81686bc0ea07cd18, 3352),
            ("V34 ts 1969-12-31", vec![KeyDatum::TimestampMicros(parse_timestamp_micros("1969-12-31 23:59:59.999999").unwrap())], "08ffffffffffffffff", 0x8e38cedca721f86b, 14443),
            ("V35 time 01:00:00", vec![KeyDatum::TimeMicros(parse_hms_micros("01:00:00", KeyFamily::Time).unwrap())], "0900000000d693a400", 0x4f84f3464da23b67, 15207),
            ("V36 time 23:59:59.999999", vec![KeyDatum::TimeMicros(parse_hms_micros("23:59:59.999999", KeyFamily::Time).unwrap())], "09000000141dd75fff", 0xb864fc0206b5d494, 5268),
            ("V37 uuid 0707", vec![KeyDatum::Uuid(u07)], v37_hex.as_str(), 0xf6984f19f3840b56, 2902),
            ("V38 uuid 123e4567", vec![KeyDatum::Uuid(u123)], "0a123e4567e89b12d3a456426614174000", 0xb90aea71f69a7d19, 15641),
            ("V39 (1, 'a')", vec![KeyDatum::Int4(1), KeyDatum::Text { value: "a".into(), char_trimmed: false }], "020000000000000001050000000161", 0x1ee1f53b80eb8656, 1622),
            ("V40 ('ab', 'c')", vec![KeyDatum::Text { value: "ab".into(), char_trimmed: false }, KeyDatum::Text { value: "c".into(), char_trimmed: false }], "05000000026162050000000163", 0x3591f15ad0afd6bc, 5820),
            ("V41 ('a', 'bc')", vec![KeyDatum::Text { value: "a".into(), char_trimmed: false }, KeyDatum::Text { value: "bc".into(), char_trimmed: false }], "05000000016105000000026263", 0xa1d6c081c332f4ea, 13546),
            ("V42 (7, NULL)", vec![KeyDatum::Int4(7), KeyDatum::Null], "02000000000000000700", 0x697c173fe1b77345, 13125),
            ("V43 ('tenant-42', 1001)", vec![KeyDatum::Text { value: "tenant-42".into(), char_trimmed: false }, KeyDatum::Int8(1001)], "050000000974656e616e742d34320200000000000003e9", 0xfa9ad933da4eedcb, 11723),
            ("V44 (uuid, date, 'x')", vec![KeyDatum::Uuid(u123), KeyDatum::Date(parse_proleptic_date("2023-01-01").unwrap()), KeyDatum::Text { value: "x".into(), char_trimmed: false }], "0a123e4567e89b12d3a45642661417400007000b44d9050000000178", 0xcca0ba5dd82d0017, 23),
        ];

        assert_eq!(vectors.len(), 44);
        for (label, keys, exp_hex, exp_hash, exp_slot) in vectors {
            let bytes = canonical_key_bytes(&keys).expect(label);
            assert_eq!(to_hex(&bytes), exp_hex, "bytes mismatch for {label}");
            let (hash, slot) = hdb_slot_v1(&keys).expect(label);
            assert_eq!(hash, exp_hash, "hash mismatch for {label}");
            assert_eq!(slot, exp_slot, "slot mismatch for {label}");
        }

        // Cross-width integer equality & numeric errors
        assert_eq!(
            hdb_slot_v1(&[KeyDatum::Int2(7)]).unwrap(),
            hdb_slot_v1(&[KeyDatum::Int8(7)]).unwrap()
        );
        assert_eq!(
            normalize_decimal_text("NaN").unwrap_err().sqlstate(),
            "22003"
        );
        assert_eq!(
            normalize_decimal_text("Infinity").unwrap_err().sqlstate(),
            "22003"
        );
        assert_eq!(
            normalize_decimal_text("1e35").unwrap_err().sqlstate(),
            "22003"
        );
    }

    #[test]
    fn pg18_hash_extended_and_satisfies_hash_partition_parity() {
        assert_eq!(
            pg_hash_datum(&KeyDatum::Int2(42)),
            Some(0x6632_18bc_fb84_b17f)
        );
        assert_eq!(
            pg_hash_datum(&KeyDatum::Int2(-32768)),
            Some(0x51ac_94e2_26a0_db9a)
        );
        assert_eq!(
            pg_hash_datum(&KeyDatum::Int4(42)),
            Some(0x6632_18bc_fb84_b17f)
        );
        assert_eq!(
            pg_hash_datum(&KeyDatum::Int4(-1)),
            Some(0xba5f_c748_0956_06c2)
        );
        assert_eq!(
            pg_hash_datum(&KeyDatum::Int8(42)),
            Some(0x6632_18bc_fb84_b17f)
        );
        assert_eq!(
            pg_hash_datum(&KeyDatum::Int8(-42)),
            Some(0x5c6f_545b_0b7c_b85f)
        );
        assert_eq!(
            pg_hash_datum(&KeyDatum::Text {
                value: "helios".into(),
                char_trimmed: false
            }),
            Some(0x4a5a_c4f2_c5c1_3338)
        );
        assert_eq!(
            pg_hash_datum(&KeyDatum::Text {
                value: "the quick brown fox jumps over the lazy dog".into(),
                char_trimmed: false
            }),
            Some(0xf572_687a_c985_5b6b)
        );
        // PG 18.4 boundary regressions for `len % 12` in `{9, 10, 11, 0}`:
        assert_eq!(
            pg_hash_datum(&KeyDatum::Text {
                value: "abcdefghi".into(),
                char_trimmed: false
            }),
            Some(0x92e9_0b93_3de8_cba0)
        );
        assert_eq!(
            pg_hash_datum(&KeyDatum::Text {
                value: "abcdefghij".into(),
                char_trimmed: false
            }),
            Some(0x8cba_2680_7c19_16a1)
        );
        assert_eq!(
            pg_hash_datum(&KeyDatum::Text {
                value: "abcdefghijk".into(),
                char_trimmed: false
            }),
            Some(0xe399_99ed_ea56_2278)
        );
        assert_eq!(
            pg_hash_datum(&KeyDatum::Text {
                value: "tenant_alpha".into(),
                char_trimmed: false
            }),
            Some(0x0951_4ba9_443f_538f)
        );
        assert_eq!(
            pg_hash_datum(&KeyDatum::Text {
                value: "123456789012".into(),
                char_trimmed: false
            }),
            Some(0x6aa6_8632_2c4e_1dda)
        );
        assert_eq!(
            pg_hash_datum(&KeyDatum::Text {
                value: "abcdefghijklmnopqrstuvwx".into(),
                char_trimmed: false
            }),
            Some(0xffd9_10c1_3dca_e36e)
        );
        let u123 = [
            0x12, 0x3e, 0x45, 0x67, 0xe8, 0x9b, 0x12, 0xd3, 0xa4, 0x56, 0x42, 0x66, 0x14, 0x17,
            0x40, 0x00,
        ];
        assert_eq!(
            pg_hash_datum(&KeyDatum::Uuid(u123)),
            Some(0xee9f_87f3_44f2_caa2)
        );

        // Exact PostgreSQL 18.4 `satisfies_hash_partition` remainder assertions:
        assert_eq!(pg_partition_hash_remainder(&[KeyDatum::Int8(42)], 16), 2);
        assert_eq!(pg_partition_hash_remainder(&[KeyDatum::Null], 16), 0);
        assert_eq!(
            pg_partition_hash_remainder(
                &[
                    KeyDatum::Null,
                    KeyDatum::Text {
                        value: "helios".into(),
                        char_trimmed: false
                    }
                ],
                16
            ),
            11
        );
        assert_eq!(
            pg_partition_hash_remainder(
                &[
                    KeyDatum::Int8(42),
                    KeyDatum::Text {
                        value: "helios".into(),
                        char_trimmed: false
                    }
                ],
                16
            ),
            13
        );
    }

    #[test]
    fn shard_hash_mode_legacy_vs_strict_v2() {
        assert_eq!(ShardHashMode::default(), ShardHashMode::StrictV2);
        assert_eq!(ShardHashMode::LegacyV1.as_str(), "legacy_v1");
        assert_eq!(ShardHashMode::StrictV2.as_str(), "strict_v2");

        // LegacyV1 preserves historical trimming and `"null"` -> NULL behavior.
        assert_eq!(
            parse_datum_for_family_with_mode(KeyFamily::Text, "  s1  ", ShardHashMode::LegacyV1)
                .unwrap(),
            KeyDatum::Text {
                value: "s1".into(),
                char_trimmed: false,
            }
        );
        for lit in ["null", "NULL", "Null", " nUlL "] {
            assert_eq!(
                parse_datum_for_family_with_mode(KeyFamily::Text, lit, ShardHashMode::LegacyV1)
                    .unwrap(),
                KeyDatum::Null,
                "legacy text {lit:?}"
            );
            assert_eq!(
                parse_datum_for_family_with_mode(KeyFamily::Auto, lit, ShardHashMode::LegacyV1)
                    .unwrap(),
                KeyDatum::Null,
                "legacy auto {lit:?}"
            );
        }

        // Default (`StrictV2`) preserves whitespace and literal `"null"` spellings as distinct text keys.
        assert_eq!(
            parse_datum_for_family(KeyFamily::Text, " s1 ").unwrap(),
            KeyDatum::Text {
                value: " s1 ".into(),
                char_trimmed: false,
            }
        );
        assert_eq!(
            parse_datum_for_family_with_mode(KeyFamily::Text, " s1 ", ShardHashMode::StrictV2)
                .unwrap(),
            KeyDatum::Text {
                value: " s1 ".into(),
                char_trimmed: false,
            }
        );
        assert_ne!(
            hdb_slot_v1(&[parse_datum_for_family_with_mode(
                KeyFamily::Text,
                " s1",
                ShardHashMode::StrictV2
            )
            .unwrap()])
            .unwrap(),
            hdb_slot_v1(&[parse_datum_for_family_with_mode(
                KeyFamily::Text,
                "s1",
                ShardHashMode::StrictV2
            )
            .unwrap()])
            .unwrap()
        );
        for lit in ["null", "NULL", "Null", " nUlL "] {
            assert_eq!(
                parse_datum_for_family_with_mode(KeyFamily::Text, lit, ShardHashMode::StrictV2)
                    .unwrap(),
                KeyDatum::Text {
                    value: lit.into(),
                    char_trimmed: false,
                },
                "strict text {lit:?}"
            );
            assert_eq!(
                parse_datum_for_family_with_mode(KeyFamily::Auto, lit, ShardHashMode::StrictV2)
                    .unwrap(),
                KeyDatum::Text {
                    value: lit.into(),
                    char_trimmed: false,
                },
                "strict auto {lit:?}"
            );
            assert_eq!(
                parse_datum_for_family_with_mode(KeyFamily::Bytes, lit, ShardHashMode::StrictV2)
                    .unwrap(),
                KeyDatum::Bytes(lit.as_bytes().to_vec()),
                "strict bytes {lit:?}"
            );
        }

        // StrictV2 treats padded digits in Auto as text (not integer) and rejects `"null"` for typed non-text keys.
        assert_eq!(
            parse_datum_for_family_with_mode(KeyFamily::Auto, " 42", ShardHashMode::StrictV2)
                .unwrap(),
            KeyDatum::Text {
                value: " 42".into(),
                char_trimmed: false,
            }
        );
        assert_eq!(
            parse_datum_for_family_with_mode(KeyFamily::Auto, "42", ShardHashMode::StrictV2)
                .unwrap(),
            KeyDatum::Int8(42)
        );
        assert_eq!(
            parse_datum_for_family_with_mode(KeyFamily::Integer, "null", ShardHashMode::StrictV2)
                .unwrap_err()
                .sqlstate(),
            "22023"
        );
        assert_eq!(
            parse_datum_for_family_with_mode(KeyFamily::Boolean, "NULL", ShardHashMode::StrictV2)
                .unwrap_err()
                .sqlstate(),
            "22023"
        );
        assert_eq!(
            parse_datum_for_family_with_mode(KeyFamily::Null, "anything", ShardHashMode::StrictV2)
                .unwrap(),
            KeyDatum::Null
        );

        // Serde round-trip matches snake_case TOML wiring (`hash_mode = "strict_v2"`).
        assert_eq!(
            serde_json::to_string(&ShardHashMode::StrictV2).unwrap(),
            "\"strict_v2\""
        );
        assert_eq!(
            serde_json::from_str::<ShardHashMode>("\"legacy_v1\"").unwrap(),
            ShardHashMode::LegacyV1
        );
    }
}
