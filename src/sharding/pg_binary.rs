//! Exact PostgreSQL typed comparison, arbitrary-precision decimal arithmetic,
//! and binary wire encoding/decoding for cross-shard scatter-gather results
//! and binary `COPY` routing.
//!
//! Supports:
//! - `numeric` (OID 1700) — exact base-10000 representation, comparison,
//!   addition, and PostgreSQL `select_div_scale` division (for exact `SUM`/`AVG`)
//! - `date` (1082), `timestamp` (1114), `timestamptz` (1184), `time` (1083),
//!   `timetz` (1266), `interval` (1186)
//! - Primitive scalars (`bool`, `bytea`, `int2`, `int4`, `int8`, `oid`,
//!   `float4`, `float8`, `uuid`, `jsonb`, text/char/varchar/json/xml/enum)
//! - 1-D and N-D arrays of all supported element types (OIDs `1000`–`3807`)

use bytes::{BufMut, BytesMut};
use std::cmp::Ordering;
use std::fmt;

/// Days from `1970-01-01` to PostgreSQL epoch `2000-01-01`.
pub const PG_EPOCH_UNIX_DAYS: i64 = 10_957;
/// Microseconds from `1970-01-01 00:00:00` to `2000-01-01 00:00:00`.
pub const PG_EPOCH_UNIX_MICROS: i64 = PG_EPOCH_UNIX_DAYS * 86_400 * 1_000_000;
const USECS_PER_SEC: i64 = 1_000_000;
const USECS_PER_DAY: i64 = 86_400 * USECS_PER_SEC;

const NUMERIC_POS: u16 = 0x0000;
const NUMERIC_NEG: u16 = 0x4000;
const NUMERIC_NAN: u16 = 0xC000;
const NUMERIC_PINF: u16 = 0xD000;
const NUMERIC_NINF: u16 = 0xF000;
const NUMERIC_DSCALE_MASK: u16 = 0x3FFF;
const NUMERIC_MIN_SIG_DIGITS: i32 = 16;
const DEC_DIGITS: i32 = 4;

/// Sign/special classification of a PostgreSQL `numeric` value.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NumericSign {
    Pos,
    Neg,
    NaN,
    PosInf,
    NegInf,
}

impl NumericSign {
    fn to_wire(self) -> u16 {
        match self {
            Self::Pos => NUMERIC_POS,
            Self::Neg => NUMERIC_NEG,
            Self::NaN => NUMERIC_NAN,
            Self::PosInf => NUMERIC_PINF,
            Self::NegInf => NUMERIC_NINF,
        }
    }

    fn from_wire(raw: u16) -> Option<Self> {
        match raw {
            NUMERIC_POS => Some(Self::Pos),
            NUMERIC_NEG => Some(Self::Neg),
            NUMERIC_NAN => Some(Self::NaN),
            NUMERIC_PINF => Some(Self::PosInf),
            NUMERIC_NINF => Some(Self::NegInf),
            _ => None,
        }
    }
}

/// Exact PostgreSQL `numeric` (base-10000) representation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PgNumeric {
    pub sign: NumericSign,
    /// Base-10000 weight of `digits[0]` (`digits[0] * 10000^weight`).
    pub weight: i16,
    /// Display scale (number of decimal digits after the decimal point, `0..=0x3FFF`).
    pub dscale: u16,
    /// Base-10000 digits (`0..10_000`), stripped of leading and trailing zeros.
    pub digits: Vec<u16>,
}

impl PgNumeric {
    /// Zero with display scale `0`.
    pub fn zero() -> Self {
        Self {
            sign: NumericSign::Pos,
            weight: 0,
            dscale: 0,
            digits: Vec::new(),
        }
    }

    /// Construct from a signed 128-bit integer with `dscale = 0`.
    pub fn from_i128(v: i128) -> Self {
        if v == 0 {
            return Self::zero();
        }
        let sign = if v < 0 {
            NumericSign::Neg
        } else {
            NumericSign::Pos
        };
        Self::from_u128_with_sign(v.unsigned_abs(), sign)
    }

    /// Construct from an unsigned 64-bit integer with `dscale = 0`.
    pub fn from_u64(v: u64) -> Self {
        if v == 0 {
            return Self::zero();
        }
        Self::from_u128_with_sign(u128::from(v), NumericSign::Pos)
    }

    fn from_u128_with_sign(mut mag: u128, sign: NumericSign) -> Self {
        if mag == 0 {
            return Self::zero();
        }
        let mut rev = Vec::new();
        while mag > 0 {
            rev.push((mag % 10_000) as u16);
            mag /= 10_000;
        }
        rev.reverse();
        let weight = (rev.len() - 1) as i16;
        let mut num = Self {
            sign,
            weight,
            dscale: 0,
            digits: rev,
        };
        num.normalize();
        num
    }

    fn normalize(&mut self) {
        if matches!(
            self.sign,
            NumericSign::NaN | NumericSign::PosInf | NumericSign::NegInf
        ) {
            self.digits.clear();
            self.weight = 0;
            self.dscale = 0;
            return;
        }
        let first_nz = self.digits.iter().position(|&d| d != 0);
        let Some(start) = first_nz else {
            self.digits.clear();
            self.weight = 0;
            self.sign = NumericSign::Pos;
            return;
        };
        if start > 0 {
            self.digits.drain(0..start);
            self.weight = self.weight.saturating_sub(start as i16);
        }
        while self.digits.last() == Some(&0) {
            self.digits.pop();
        }
    }

    /// Parse PostgreSQL text representation of `numeric`.
    pub fn parse(raw: &str) -> Option<Self> {
        let s = raw.trim();
        if s.is_empty() {
            return None;
        }
        if s.eq_ignore_ascii_case("nan") {
            return Some(Self {
                sign: NumericSign::NaN,
                weight: 0,
                dscale: 0,
                digits: Vec::new(),
            });
        }
        if s.eq_ignore_ascii_case("infinity")
            || s.eq_ignore_ascii_case("+infinity")
            || s.eq_ignore_ascii_case("inf")
            || s.eq_ignore_ascii_case("+inf")
        {
            return Some(Self {
                sign: NumericSign::PosInf,
                weight: 0,
                dscale: 0,
                digits: Vec::new(),
            });
        }
        if s.eq_ignore_ascii_case("-infinity") || s.eq_ignore_ascii_case("-inf") {
            return Some(Self {
                sign: NumericSign::NegInf,
                weight: 0,
                dscale: 0,
                digits: Vec::new(),
            });
        }

        let (neg, unsigned) = if let Some(rest) = s.strip_prefix('-') {
            (true, rest)
        } else if let Some(rest) = s.strip_prefix('+') {
            (false, rest)
        } else {
            (false, s)
        };

        let (mantissa, exp): (&str, i64) = if let Some((m, e)) = unsigned.split_once(['e', 'E']) {
            let parsed_exp: i64 = e.parse().ok()?;
            if !(-100_000..=100_000).contains(&parsed_exp) {
                return None;
            }
            (m, parsed_exp)
        } else {
            (unsigned, 0)
        };

        let (int_part, frac_part) = match mantissa.split_once('.') {
            Some((i, f)) => {
                if f.contains('.') {
                    return None;
                }
                (i, f)
            }
            None => (mantissa, ""),
        };

        if int_part.is_empty() && frac_part.is_empty() {
            return None;
        }
        if !int_part.bytes().all(|b| b.is_ascii_digit())
            || !frac_part.bytes().all(|b| b.is_ascii_digit())
        {
            return None;
        }

        let raw_dscale = (frac_part.len() as i64) - exp;
        let dscale_i64 = raw_dscale.max(0);
        if dscale_i64 > i64::from(NUMERIC_DSCALE_MASK) {
            return None;
        }
        let dscale = dscale_i64 as u16;

        // Gather all significant decimal digits (strip leading zeros).
        let total_len = int_part.len() + frac_part.len();
        let mut all = Vec::with_capacity(total_len);
        all.extend(int_part.bytes().map(|b| b - b'0'));
        all.extend(frac_part.bytes().map(|b| b - b'0'));

        let Some(first_nz) = all.iter().position(|&d| d != 0) else {
            return Some(Self {
                sign: NumericSign::Pos,
                weight: 0,
                dscale,
                digits: Vec::new(),
            });
        };
        let last_nz = all.iter().rposition(|&d| d != 0).unwrap_or(first_nz);
        let sig = &all[first_nz..=last_nz];

        // Decimal exponent of `sig[0]` and `sig[last]`:
        // Original position of index `i` in `all` is `(total_len - 1 - i) - frac_part.len() + exp`.
        let msd_pos = (total_len - 1 - first_nz) as i64 - (frac_part.len() as i64) + exp;
        let lsd_pos = (total_len - 1 - last_nz) as i64 - (frac_part.len() as i64) + exp;

        let max_group = msd_pos.div_euclid(4);
        let min_group = lsd_pos.div_euclid(4);
        let weight = i16::try_from(max_group).ok()?;
        let ngroups = usize::try_from(max_group - min_group + 1).ok()?;
        if ngroups > 32_768 {
            return None;
        }

        let mut digits = vec![0u16; ngroups];
        const POW10: [u16; 4] = [1000, 100, 10, 1];
        for (offset, &dec_digit) in sig.iter().enumerate() {
            if dec_digit == 0 {
                continue;
            }
            let pos = msd_pos - (offset as i64);
            let grp = pos.div_euclid(4);
            let slot = (3 - pos.rem_euclid(4)) as usize;
            let idx = (max_group - grp) as usize;
            digits[idx] += u16::from(dec_digit) * POW10[slot];
        }

        let mut num = Self {
            sign: if neg {
                NumericSign::Neg
            } else {
                NumericSign::Pos
            },
            weight,
            dscale,
            digits,
        };
        num.normalize();
        Some(num)
    }

    /// Encode in PostgreSQL's binary `numeric_send` format.
    pub fn encode_binary(&self, out: &mut BytesMut) {
        out.put_u16(self.digits.len() as u16);
        out.put_i16(self.weight);
        out.put_u16(self.sign.to_wire());
        out.put_u16(self.dscale & NUMERIC_DSCALE_MASK);
        for &d in &self.digits {
            out.put_u16(d);
        }
    }

    /// Decode PostgreSQL's binary `numeric_send` payload.
    pub fn decode_binary(bytes: &[u8]) -> Option<Self> {
        if bytes.len() < 8 {
            return None;
        }
        let ndigits = u16::from_be_bytes([bytes[0], bytes[1]]) as usize;
        let weight = i16::from_be_bytes([bytes[2], bytes[3]]);
        let sign_raw = u16::from_be_bytes([bytes[4], bytes[5]]);
        let dscale = u16::from_be_bytes([bytes[6], bytes[7]]);
        if dscale > NUMERIC_DSCALE_MASK || bytes.len() != 8 + ndigits * 2 {
            return None;
        }
        let sign = NumericSign::from_wire(sign_raw)?;
        let mut digits = Vec::with_capacity(ndigits);
        for chunk in bytes[8..].chunks_exact(2) {
            let d = u16::from_be_bytes([chunk[0], chunk[1]]);
            if d >= 10_000 {
                return None;
            }
            digits.push(d);
        }
        let mut num = Self {
            sign,
            weight,
            dscale,
            digits,
        };
        num.normalize();
        Some(num)
    }

    fn cmp_magnitude(&self, other: &Self) -> Ordering {
        match (self.digits.is_empty(), other.digits.is_empty()) {
            (true, true) => return Ordering::Equal,
            (true, false) => return Ordering::Less,
            (false, true) => return Ordering::Greater,
            (false, false) => {}
        }
        match self.weight.cmp(&other.weight) {
            Ordering::Equal => {}
            ord => return ord,
        }
        let max_len = self.digits.len().max(other.digits.len());
        for i in 0..max_len {
            let a = self.digits.get(i).copied().unwrap_or(0);
            let b = other.digits.get(i).copied().unwrap_or(0);
            match a.cmp(&b) {
                Ordering::Equal => {}
                ord => return ord,
            }
        }
        Ordering::Equal
    }

    /// Exact PostgreSQL `numeric` addition (`a + b`), preserving `max(dscale)`.
    pub fn add(&self, other: &Self) -> Self {
        match (self.sign, other.sign) {
            (NumericSign::NaN, _) | (_, NumericSign::NaN) => {
                return Self {
                    sign: NumericSign::NaN,
                    weight: 0,
                    dscale: 0,
                    digits: Vec::new(),
                };
            }
            (NumericSign::PosInf, NumericSign::NegInf)
            | (NumericSign::NegInf, NumericSign::PosInf) => {
                return Self {
                    sign: NumericSign::NaN,
                    weight: 0,
                    dscale: 0,
                    digits: Vec::new(),
                };
            }
            (NumericSign::PosInf, _) | (_, NumericSign::PosInf) => {
                return Self {
                    sign: NumericSign::PosInf,
                    weight: 0,
                    dscale: 0,
                    digits: Vec::new(),
                };
            }
            (NumericSign::NegInf, _) | (_, NumericSign::NegInf) => {
                return Self {
                    sign: NumericSign::NegInf,
                    weight: 0,
                    dscale: 0,
                    digits: Vec::new(),
                };
            }
            _ => {}
        }

        let dscale = self.dscale.max(other.dscale);
        if self.digits.is_empty() {
            let mut out = other.clone();
            out.dscale = dscale;
            return out;
        }
        if other.digits.is_empty() {
            let mut out = self.clone();
            out.dscale = dscale;
            return out;
        }

        if self.sign == other.sign {
            add_magnitudes(self, other, self.sign, dscale)
        } else {
            match self.cmp_magnitude(other) {
                Ordering::Equal => Self {
                    sign: NumericSign::Pos,
                    weight: 0,
                    dscale,
                    digits: Vec::new(),
                },
                Ordering::Greater => sub_magnitudes(self, other, self.sign, dscale),
                Ordering::Less => sub_magnitudes(other, self, other.sign, dscale),
            }
        }
    }

    /// Exact PostgreSQL `numeric` division by a positive integer count (`AVG` finalization),
    /// using PostgreSQL's `select_div_scale` rule and round-half-away-from-zero.
    pub fn div_u64_pg(&self, count: u64) -> Option<Self> {
        if count == 0 {
            return None;
        }
        match self.sign {
            NumericSign::NaN | NumericSign::PosInf | NumericSign::NegInf => {
                return Some(self.clone());
            }
            _ => {}
        }

        let divisor = Self::from_u64(count);
        let rscale = select_div_scale(self, &divisor);

        if self.digits.is_empty() {
            return Some(Self {
                sign: NumericSign::Pos,
                weight: 0,
                dscale: rscale,
                digits: Vec::new(),
            });
        }

        // Perform exact decimal long division from highest decimal digit down to 10^(-rscale).
        let top_p: i32 = if self.weight >= 0 {
            i32::from(self.weight) * 4 + 3
        } else {
            -1
        };
        let bot_p: i32 = -(i32::from(rscale));
        let len = (top_p - bot_p + 1).max(1) as usize;
        let mut q_dec = vec![0u8; len];
        let mut rem: u128 = 0;
        let div128 = u128::from(count);

        for (idx, slot) in q_dec.iter_mut().enumerate() {
            let p = top_p - (idx as i32);
            let d = self.decimal_digit_at(p);
            let cur = rem * 10 + u128::from(d);
            *slot = (cur / div128) as u8;
            rem = cur % div128;
        }

        // Round half away from zero (PostgreSQL `round_var` semantics).
        let mut carry = u8::from(rem * 2 >= div128);
        for d in q_dec.iter_mut().rev() {
            if carry == 0 {
                break;
            }
            let sum = *d + carry;
            if sum >= 10 {
                *d = sum - 10;
                carry = 1;
            } else {
                *d = sum;
                carry = 0;
            }
        }
        let extra_top = carry > 0;
        let actual_top_p = if extra_top { top_p + 1 } else { top_p };

        // Convert rounded decimal digits back into PgNumeric with exact `dscale = rscale`.
        let mut all_dec = Vec::with_capacity(q_dec.len() + usize::from(extra_top));
        if extra_top {
            all_dec.push(1u8);
        }
        all_dec.extend_from_slice(&q_dec);

        let Some(first_nz) = all_dec.iter().position(|&d| d != 0) else {
            return Some(Self {
                sign: NumericSign::Pos,
                weight: 0,
                dscale: rscale,
                digits: Vec::new(),
            });
        };
        let last_nz = all_dec.iter().rposition(|&d| d != 0).unwrap_or(first_nz);
        let msd_pos = i64::from(actual_top_p) - (first_nz as i64);
        let lsd_pos = i64::from(actual_top_p) - (last_nz as i64);
        let max_group = msd_pos.div_euclid(4);
        let min_group = lsd_pos.div_euclid(4);
        let weight = i16::try_from(max_group).ok()?;
        let ngroups = usize::try_from(max_group - min_group + 1).ok()?;
        let mut digits = vec![0u16; ngroups];
        const POW10: [u16; 4] = [1000, 100, 10, 1];
        for (off, &d) in all_dec[first_nz..=last_nz].iter().enumerate() {
            if d == 0 {
                continue;
            }
            let pos = msd_pos - (off as i64);
            let grp = pos.div_euclid(4);
            let slot = (3 - pos.rem_euclid(4)) as usize;
            let g_idx = (max_group - grp) as usize;
            digits[g_idx] += u16::from(d) * POW10[slot];
        }

        let mut num = Self {
            sign: self.sign,
            weight,
            dscale: rscale,
            digits,
        };
        num.normalize();
        Some(num)
    }

    fn decimal_digit_at(&self, pos: i32) -> u8 {
        let grp = pos.div_euclid(4);
        let g_idx = i32::from(self.weight) - grp;
        if g_idx < 0 || (g_idx as usize) >= self.digits.len() {
            return 0;
        }
        let d = self.digits[g_idx as usize];
        match pos.rem_euclid(4) {
            3 => (d / 1000) as u8,
            2 => ((d / 100) % 10) as u8,
            1 => ((d / 10) % 10) as u8,
            _ => (d % 10) as u8,
        }
    }

    fn digit_at_weight(&self, w: i32) -> u16 {
        let idx = i32::from(self.weight) - w;
        if idx < 0 || (idx as usize) >= self.digits.len() {
            0
        } else {
            self.digits[idx as usize]
        }
    }
}

fn select_div_scale(var1: &PgNumeric, var2: &PgNumeric) -> u16 {
    let (weight1, firstdigit1) = if let Some(&d0) = var1.digits.first() {
        (i32::from(var1.weight), d0)
    } else {
        (0, 0)
    };
    let (weight2, firstdigit2) = if let Some(&d0) = var2.digits.first() {
        (i32::from(var2.weight), d0)
    } else {
        (0, 0)
    };

    let mut qweight = weight1 - weight2;
    if firstdigit1 <= firstdigit2 {
        qweight -= 1;
    }

    let rscale = (NUMERIC_MIN_SIG_DIGITS - qweight * DEC_DIGITS)
        .max(i32::from(var1.dscale))
        .max(i32::from(var2.dscale))
        .max(0)
        .min(i32::from(NUMERIC_DSCALE_MASK));
    rscale as u16
}

fn add_magnitudes(a: &PgNumeric, b: &PgNumeric, sign: NumericSign, dscale: u16) -> PgNumeric {
    let max_w = i32::from(a.weight).max(i32::from(b.weight));
    let min_w = (i32::from(a.weight) - (a.digits.len() as i32) + 1)
        .min(i32::from(b.weight) - (b.digits.len() as i32) + 1);
    let len = (max_w - min_w + 1) as usize;
    let mut digits = vec![0u16; len];
    let mut carry: u32 = 0;

    for i in (0..len).rev() {
        let w = max_w - (i as i32);
        let sum = u32::from(a.digit_at_weight(w)) + u32::from(b.digit_at_weight(w)) + carry;
        if sum >= 10_000 {
            digits[i] = (sum - 10_000) as u16;
            carry = 1;
        } else {
            digits[i] = sum as u16;
            carry = 0;
        }
    }

    let mut weight = max_w;
    if carry > 0 {
        digits.insert(0, carry as u16);
        weight += 1;
    }

    let mut out = PgNumeric {
        sign,
        weight: weight.clamp(i32::from(i16::MIN), i32::from(i16::MAX)) as i16,
        dscale,
        digits,
    };
    out.normalize();
    out
}

fn sub_magnitudes(
    larger: &PgNumeric,
    smaller: &PgNumeric,
    sign: NumericSign,
    dscale: u16,
) -> PgNumeric {
    let max_w = i32::from(larger.weight).max(i32::from(smaller.weight));
    let min_w = (i32::from(larger.weight) - (larger.digits.len() as i32) + 1)
        .min(i32::from(smaller.weight) - (smaller.digits.len() as i32) + 1);
    let len = (max_w - min_w + 1) as usize;
    let mut digits = vec![0u16; len];
    let mut borrow: i32 = 0;

    for i in (0..len).rev() {
        let w = max_w - (i as i32);
        let diff =
            i32::from(larger.digit_at_weight(w)) - i32::from(smaller.digit_at_weight(w)) - borrow;
        if diff < 0 {
            digits[i] = (diff + 10_000) as u16;
            borrow = 1;
        } else {
            digits[i] = diff as u16;
            borrow = 0;
        }
    }

    let mut out = PgNumeric {
        sign,
        weight: max_w.clamp(i32::from(i16::MIN), i32::from(i16::MAX)) as i16,
        dscale,
        digits,
    };
    out.normalize();
    out
}

impl Ord for PgNumeric {
    fn cmp(&self, other: &Self) -> Ordering {
        // PG numeric ordering: -Infinity < negative < 0 < positive < +Infinity < NaN.
        let rank = |n: &Self| -> u8 {
            match n.sign {
                NumericSign::NegInf => 0,
                NumericSign::Neg => {
                    if n.digits.is_empty() {
                        2
                    } else {
                        1
                    }
                }
                NumericSign::Pos => {
                    if n.digits.is_empty() {
                        2
                    } else {
                        3
                    }
                }
                NumericSign::PosInf => 4,
                NumericSign::NaN => 5,
            }
        };
        let ra = rank(self);
        let rb = rank(other);
        if ra != rb {
            return ra.cmp(&rb);
        }
        match ra {
            1 => other.cmp_magnitude(self),
            3 => self.cmp_magnitude(other),
            _ => Ordering::Equal,
        }
    }
}

impl PartialOrd for PgNumeric {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl fmt::Display for PgNumeric {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.sign {
            NumericSign::NaN => return f.write_str("NaN"),
            NumericSign::PosInf => return f.write_str("Infinity"),
            NumericSign::NegInf => return f.write_str("-Infinity"),
            _ => {}
        }
        if self.digits.is_empty() {
            f.write_str("0")?;
            if self.dscale > 0 {
                f.write_str(".")?;
                for _ in 0..self.dscale {
                    f.write_str("0")?;
                }
            }
            return Ok(());
        }
        if self.sign == NumericSign::Neg {
            f.write_str("-")?;
        }
        if self.weight < 0 {
            f.write_str("0")?;
        } else {
            for g in 0..=(self.weight as usize) {
                let d = self.digits.get(g).copied().unwrap_or(0);
                if g == 0 {
                    write!(f, "{d}")?;
                } else {
                    write!(f, "{d:04}")?;
                }
            }
        }
        if self.dscale > 0 {
            f.write_str(".")?;
            let mut remaining = self.dscale as usize;
            let mut fg: i32 = 1;
            while remaining > 0 {
                let d = self.digit_at_weight(-fg);
                let chunk = [
                    (b'0' + (d / 1000) as u8) as char,
                    (b'0' + ((d / 100) % 10) as u8) as char,
                    (b'0' + ((d / 10) % 10) as u8) as char,
                    (b'0' + (d % 10) as u8) as char,
                ];
                let take = remaining.min(4);
                for &ch in &chunk[..take] {
                    write!(f, "{ch}")?;
                }
                remaining -= take;
                fg += 1;
            }
        }
        Ok(())
    }
}

// =============================================================================
// Date, Time, Timestamp, Timestamptz, Timetz, Interval
// =============================================================================

/// Days since `1970-01-01` from proleptic Gregorian `(year, month, day)`.
/// Astronomical year: `1 AD = 1`, `1 BC = 0`, `2 BC = -1`.
pub fn days_from_civil(year: i64, month: u32, day: u32) -> Option<i64> {
    if !(1..=12).contains(&month) || !(1..=31).contains(&day) {
        return None;
    }
    let max_d = days_in_month(year, month);
    if day > max_d {
        return None;
    }
    let y = year - i64::from(month <= 2);
    let era = y.div_euclid(400);
    let yoe = y - era * 400; // [0, 399]
    let m = i64::from(month);
    let doy = (153 * (m + if m > 2 { -3 } else { 9 }) + 2) / 5 + i64::from(day) - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    Some(era * 146_097 + doe - 719_468)
}

/// Proleptic Gregorian `(astronomical_year, month, day)` from days since `1970-01-01`.
pub fn civil_from_days(unix_days: i64) -> (i64, u32, u32) {
    let z = unix_days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = mp + if mp < 10 { 3 } else { -9 };
    (y + i64::from(m <= 2), m as u32, d as u32)
}

fn is_leap_year(year: i64) -> bool {
    (year % 4 == 0 && year % 100 != 0) || (year % 400 == 0)
}

fn days_in_month(year: i64, month: u32) -> u32 {
    match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 => {
            if is_leap_year(year) {
                29
            } else {
                28
            }
        }
        _ => 0,
    }
}

/// Parse PostgreSQL `date` text to days since `2000-01-01` (PG binary `date`).
pub fn parse_pg_date_days(raw: &str) -> Option<i32> {
    let s = raw.trim();
    if s.eq_ignore_ascii_case("infinity") {
        return Some(i32::MAX);
    }
    if s.eq_ignore_ascii_case("-infinity") {
        return Some(i32::MIN);
    }
    let (body, is_bc) = strip_bc_suffix(s);
    let (year_raw, rest) = body.split_once('-')?;
    let (month_raw, day_raw) = rest.split_once('-')?;
    let y_num: i64 = year_raw.parse().ok()?;
    let m: u32 = month_raw.parse().ok()?;
    let d: u32 = day_raw.parse().ok()?;
    let astro_year = if is_bc {
        if y_num <= 0 {
            return None;
        }
        1 - y_num
    } else {
        y_num
    };
    let unix_days = days_from_civil(astro_year, m, d)?;
    i32::try_from(unix_days - PG_EPOCH_UNIX_DAYS).ok()
}

/// Format PostgreSQL binary `date` (days since `2000-01-01`) back to canonical text.
pub fn format_pg_date_days(pg_days: i32) -> String {
    if pg_days == i32::MAX {
        return "infinity".to_string();
    }
    if pg_days == i32::MIN {
        return "-infinity".to_string();
    }
    let (astro_y, m, d) = civil_from_days(i64::from(pg_days) + PG_EPOCH_UNIX_DAYS);
    if astro_y <= 0 {
        format!("{:04}-{m:02}-{d:02} BC", 1 - astro_y)
    } else {
        format!("{astro_y:04}-{m:02}-{d:02}")
    }
}

fn strip_bc_suffix(s: &str) -> (&str, bool) {
    let bytes = s.as_bytes();
    if bytes.len() >= 3 && bytes[bytes.len() - 2..].eq_ignore_ascii_case(b"BC") {
        let prefix = s[..s.len() - 2].trim_end();
        if prefix.len() < s.len() - 2 {
            return (prefix, true);
        }
    }
    (s, false)
}

/// Parse `HH:MM:SS[.ffffff]` to microseconds since midnight (`0..=86_400_000_000`).
pub fn parse_pg_time_micros(raw: &str) -> Option<i64> {
    let s = raw.trim();
    let (hms, frac) = match s.split_once('.') {
        Some((h, f)) => (h, Some(f)),
        None => (s, None),
    };
    let mut parts = hms.split(':');
    let h: i64 = parts.next()?.parse().ok()?;
    let m: i64 = parts.next()?.parse().ok()?;
    let sec: i64 = parts.next()?.parse().ok()?;
    if parts.next().is_some() {
        return None;
    }
    if !(0..=24).contains(&h) || !(0..=59).contains(&m) || !(0..=59).contains(&sec) {
        return None;
    }
    let us = parse_frac_micros(frac)?;
    let total = (h * 3600 + m * 60 + sec) * USECS_PER_SEC + us;
    if total > USECS_PER_DAY {
        return None;
    }
    Some(total)
}

fn parse_frac_micros(frac: Option<&str>) -> Option<i64> {
    let Some(f) = frac else {
        return Some(0);
    };
    if f.is_empty() || !f.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let mut us: i64 = 0;
    let mut scale: i64 = 100_000;
    for b in f.bytes().take(6) {
        us += i64::from(b - b'0') * scale;
        scale /= 10;
    }
    Some(us)
}

/// Parse timezone suffix (`Z`, `+HH`, `+HH:MM`, `+HH:MM:SS`, `-HH...`) to seconds EAST of UTC.
fn split_tz_offset_east(s: &str) -> Option<(&str, i32)> {
    if let Some(rest) = s.strip_suffix('Z').or_else(|| s.strip_suffix('z')) {
        return Some((rest, 0));
    }
    // Find last '+' or '-' after any time digits.
    let sign_pos = s.rfind(['+', '-'])?;
    let sign = if s.as_bytes()[sign_pos] == b'-' {
        -1i32
    } else {
        1i32
    };
    let tz = &s[sign_pos + 1..];
    let mut parts = tz.split(':');
    let hh_str = parts.next()?;
    let (h, m, sec): (i32, i32, i32) = match parts.next() {
        Some(mm_str) => {
            let h = hh_str.parse().ok()?;
            let m = mm_str.parse().ok()?;
            let sec = match parts.next() {
                Some(ss_str) => ss_str.parse().ok()?,
                None => 0,
            };
            if parts.next().is_some() {
                return None;
            }
            (h, m, sec)
        }
        None if hh_str.len() == 4 => (hh_str[..2].parse().ok()?, hh_str[2..].parse().ok()?, 0),
        None => (hh_str.parse().ok()?, 0, 0),
    };
    if !(0..=15).contains(&h) || !(0..=59).contains(&m) || !(0..=59).contains(&sec) {
        return None;
    }
    let secs_east = sign * (h * 3600 + m * 60 + sec);
    Some((&s[..sign_pos], secs_east))
}

/// Parse PostgreSQL `timestamp` (1114) or `timestamptz` (1184) text to
/// microseconds since `2000-01-01 00:00:00` (PG binary format).
pub fn parse_pg_timestamp_micros(raw: &str, with_tz: bool) -> Option<i64> {
    let s = raw.trim();
    if s.eq_ignore_ascii_case("infinity") {
        return Some(i64::MAX);
    }
    if s.eq_ignore_ascii_case("-infinity") {
        return Some(i64::MIN);
    }
    let (body, is_bc) = strip_bc_suffix(s);
    let sep = body.find([' ', 'T', 't'])?;
    let date_part = &body[..sep];
    let time_and_tz = body[sep + 1..].trim_start();

    let (time_part, tz_east_secs) = if with_tz {
        if let Some((tp, east)) = split_tz_offset_east(time_and_tz) {
            (tp, east)
        } else {
            (time_and_tz, 0)
        }
    } else {
        (time_and_tz, 0)
    };

    let date_str = if is_bc {
        format!("{date_part} BC")
    } else {
        date_part.to_string()
    };
    let pg_days = i64::from(parse_pg_date_days(&date_str)?);
    let time_us = parse_pg_time_micros(time_part)?;
    let local_us = pg_days.checked_mul(USECS_PER_DAY)?.checked_add(time_us)?;
    local_us.checked_sub(i64::from(tz_east_secs) * USECS_PER_SEC)
}

/// Format PostgreSQL binary `timestamp` (µs since `2000-01-01 00:00:00`) to text.
pub fn format_pg_timestamp_micros(pg_us: i64, with_tz: bool) -> String {
    if pg_us == i64::MAX {
        return "infinity".to_string();
    }
    if pg_us == i64::MIN {
        return "-infinity".to_string();
    }
    let pg_days = pg_us.div_euclid(USECS_PER_DAY);
    let rem_us = pg_us.rem_euclid(USECS_PER_DAY);
    let (astro_y, mo, d) = civil_from_days(pg_days + PG_EPOCH_UNIX_DAYS);
    let total_secs = rem_us / USECS_PER_SEC;
    let frac = rem_us % USECS_PER_SEC;
    let h = total_secs / 3600;
    let m = (total_secs % 3600) / 60;
    let s = total_secs % 60;
    let mut out = if astro_y <= 0 {
        format!("{:04}-{mo:02}-{d:02} {h:02}:{m:02}:{s:02}", 1 - astro_y)
    } else {
        format!("{astro_y:04}-{mo:02}-{d:02} {h:02}:{m:02}:{s:02}")
    };
    if frac > 0 {
        let mut f_str = format!("{frac:06}");
        while f_str.ends_with('0') {
            f_str.pop();
        }
        out.push('.');
        out.push_str(&f_str);
    }
    if with_tz {
        out.push_str("+00");
    }
    if astro_y <= 0 {
        out.push_str(" BC");
    }
    out
}

/// Parsed PostgreSQL `timetz` (OID 1266).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PgTimeTz {
    /// Microseconds since midnight (`0..=86_400_000_000`).
    pub time_us: i64,
    /// Seconds WEST of UTC (PostgreSQL POSIX sign: `+02` -> `-7200`, `-05` -> `+18000`).
    pub zone_west_secs: i32,
}

impl PgTimeTz {
    pub fn parse(raw: &str) -> Option<Self> {
        let s = raw.trim();
        let (time_part, east_secs) = split_tz_offset_east(s)?;
        let time_us = parse_pg_time_micros(time_part)?;
        Some(Self {
            time_us,
            zone_west_secs: -east_secs,
        })
    }

    pub fn encode_binary(&self, out: &mut BytesMut) {
        out.put_i64(self.time_us);
        out.put_i32(self.zone_west_secs);
    }

    pub fn decode_binary(bytes: &[u8]) -> Option<Self> {
        if bytes.len() != 12 {
            return None;
        }
        let time_us = i64::from_be_bytes(bytes[0..8].try_into().ok()?);
        let zone_west_secs = i32::from_be_bytes(bytes[8..12].try_into().ok()?);
        Some(Self {
            time_us,
            zone_west_secs,
        })
    }

    /// Compare per PostgreSQL `timetz_cmp_internal`: UTC time ascending, then west-offset descending.
    pub fn cmp_pg(&self, other: &Self) -> Ordering {
        let gmt_a = i128::from(self.time_us) + i128::from(self.zone_west_secs) * 1_000_000;
        let gmt_b = i128::from(other.time_us) + i128::from(other.zone_west_secs) * 1_000_000;
        match gmt_a.cmp(&gmt_b) {
            Ordering::Equal => other.zone_west_secs.cmp(&self.zone_west_secs),
            ord => ord,
        }
    }
}

/// Parsed PostgreSQL `interval` (OID 1186).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PgInterval {
    pub time_us: i64,
    pub days: i32,
    pub months: i32,
}

impl PgInterval {
    /// Parse PostgreSQL `postgres` interval text (and basic ISO-8601 `P...`).
    pub fn parse(raw: &str) -> Option<Self> {
        let s = raw.trim();
        if s.is_empty() {
            return None;
        }
        if s.starts_with('P') || s.starts_with("-P") {
            return Self::parse_iso8601(s);
        }
        let tokens: Vec<&str> = s.split_whitespace().collect();
        let mut months: i64 = 0;
        let mut days: i64 = 0;
        let mut time_us: i64 = 0;
        let mut i = 0usize;
        while i < tokens.len() {
            let tok = tokens[i];
            if tok.contains(':') {
                time_us = time_us.checked_add(parse_signed_hms_micros(tok)?)?;
                i += 1;
                continue;
            }
            let val: i64 = tok.parse().ok()?;
            let unit = tokens.get(i + 1)?.to_ascii_lowercase();
            match unit.as_str() {
                "year" | "years" | "yr" | "yrs" | "y" => {
                    months = months.checked_add(val.checked_mul(12)?)?;
                }
                "mon" | "mons" | "month" | "months" => {
                    months = months.checked_add(val)?;
                }
                "day" | "days" | "d" => {
                    days = days.checked_add(val)?;
                }
                "hour" | "hours" | "hr" | "hrs" | "h" => {
                    time_us = time_us.checked_add(val.checked_mul(3600 * USECS_PER_SEC)?)?;
                }
                "min" | "mins" | "minute" | "minutes" | "m" => {
                    time_us = time_us.checked_add(val.checked_mul(60 * USECS_PER_SEC)?)?;
                }
                "sec" | "secs" | "second" | "seconds" | "s" => {
                    time_us = time_us.checked_add(val.checked_mul(USECS_PER_SEC)?)?;
                }
                _ => return None,
            }
            i += 2;
        }
        Some(Self {
            time_us,
            days: i32::try_from(days).ok()?,
            months: i32::try_from(months).ok()?,
        })
    }

    fn parse_iso8601(s: &str) -> Option<Self> {
        let (neg, body) = if let Some(rest) = s.strip_prefix("-P") {
            (-1i64, rest)
        } else {
            (1i64, s.strip_prefix('P')?)
        };
        let (date_part, time_part) = match body.split_once('T') {
            Some((d, t)) => (d, Some(t)),
            None => (body, None),
        };
        let mut months = 0i64;
        let mut days = 0i64;
        let mut time_us = 0i64;

        let mut num_start = 0usize;
        for (i, ch) in date_part.char_indices() {
            if ch.is_ascii_alphabetic() {
                let n: i64 = date_part[num_start..i].parse().ok()?;
                match ch {
                    'Y' => months += neg * n * 12,
                    'M' => months += neg * n,
                    'D' => days += neg * n,
                    _ => return None,
                }
                num_start = i + 1;
            }
        }
        if let Some(tp) = time_part {
            let mut t_start = 0usize;
            for (i, ch) in tp.char_indices() {
                if ch.is_ascii_alphabetic() {
                    let piece = &tp[t_start..i];
                    match ch {
                        'H' => time_us += neg * piece.parse::<i64>().ok()? * 3600 * USECS_PER_SEC,
                        'M' => time_us += neg * piece.parse::<i64>().ok()? * 60 * USECS_PER_SEC,
                        'S' => {
                            let (secs_s, frac_s) = match piece.split_once('.') {
                                Some((a, b)) => (a, Some(b)),
                                None => (piece, None),
                            };
                            let secs: i64 = secs_s.parse().ok()?;
                            let frac = parse_frac_micros(frac_s)?;
                            let total = if secs < 0 {
                                secs * USECS_PER_SEC - frac
                            } else {
                                secs * USECS_PER_SEC + frac
                            };
                            time_us += neg * total;
                        }
                        _ => return None,
                    }
                    t_start = i + 1;
                }
            }
        }
        Some(Self {
            time_us,
            days: i32::try_from(days).ok()?,
            months: i32::try_from(months).ok()?,
        })
    }

    pub fn encode_binary(&self, out: &mut BytesMut) {
        out.put_i64(self.time_us);
        out.put_i32(self.days);
        out.put_i32(self.months);
    }

    pub fn decode_binary(bytes: &[u8]) -> Option<Self> {
        if bytes.len() != 16 {
            return None;
        }
        Some(Self {
            time_us: i64::from_be_bytes(bytes[0..8].try_into().ok()?),
            days: i32::from_be_bytes(bytes[8..12].try_into().ok()?),
            months: i32::from_be_bytes(bytes[12..16].try_into().ok()?),
        })
    }

    /// Compare per PostgreSQL `interval_cmp_value`: `months * 30 days + days * 24h + time_us`.
    pub fn cmp_pg(&self, other: &Self) -> Ordering {
        let key = |iv: &Self| -> i128 {
            i128::from(iv.months) * 30 * i128::from(USECS_PER_DAY)
                + i128::from(iv.days) * i128::from(USECS_PER_DAY)
                + i128::from(iv.time_us)
        };
        key(self).cmp(&key(other))
    }
}

fn parse_signed_hms_micros(tok: &str) -> Option<i64> {
    let (sign, unsigned) = if let Some(rest) = tok.strip_prefix('-') {
        (-1i64, rest)
    } else if let Some(rest) = tok.strip_prefix('+') {
        (1i64, rest)
    } else {
        (1i64, tok)
    };
    let (hms, frac) = match unsigned.split_once('.') {
        Some((a, b)) => (a, Some(b)),
        None => (unsigned, None),
    };
    let mut parts = hms.split(':');
    let h: i64 = parts.next()?.parse().ok()?;
    let m: i64 = parts.next()?.parse().ok()?;
    let s: i64 = parts.next()?.parse().ok()?;
    if parts.next().is_some() || !(0..=59).contains(&m) || !(0..=59).contains(&s) {
        return None;
    }
    let frac_us = parse_frac_micros(frac)?;
    let mag = h
        .checked_mul(3600)?
        .checked_add(m * 60)?
        .checked_add(s)?
        .checked_mul(USECS_PER_SEC)?
        .checked_add(frac_us)?;
    Some(sign * mag)
}

// =============================================================================
// PostgreSQL 1-D / N-D Arrays
// =============================================================================

/// Map a standard built-in PostgreSQL array OID to its element type OID.
pub const fn array_elem_oid(array_oid: u32) -> Option<u32> {
    match array_oid {
        143 => Some(142),   // xml[]
        199 => Some(114),   // json[]
        1000 => Some(16),   // bool[]
        1001 => Some(17),   // bytea[]
        1002 => Some(18),   // "char"[]
        1003 => Some(19),   // name[]
        1005 => Some(21),   // int2[]
        1007 => Some(23),   // int4[]
        1009 => Some(25),   // text[]
        1014 => Some(1042), // bpchar[]
        1015 => Some(1043), // varchar[]
        1016 => Some(20),   // int8[]
        1021 => Some(700),  // float4[]
        1022 => Some(701),  // float8[]
        1028 => Some(26),   // oid[]
        1115 => Some(1114), // timestamp[]
        1182 => Some(1082), // date[]
        1183 => Some(1083), // time[]
        1185 => Some(1184), // timestamptz[]
        1187 => Some(1186), // interval[]
        1231 => Some(1700), // numeric[]
        1270 => Some(1266), // timetz[]
        2951 => Some(2950), // uuid[]
        3807 => Some(3802), // jsonb[]
        _ => None,
    }
}

/// Parsed rectangular PostgreSQL array (0-D empty, 1-D, or N-D).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PgArray {
    pub dims: Vec<i32>,
    pub lbounds: Vec<i32>,
    pub elements: Vec<Option<String>>,
}

/// Parse PostgreSQL text array literal (`{}`, `{1,2,NULL}`, `{{1,2},{3,4}}`, `[0:1]={a,b}`).
pub fn parse_pg_array_text(raw: &str) -> Option<PgArray> {
    let s = raw.trim();
    let mut explicit_bounds: Vec<(i32, i32)> = Vec::new();
    let body = if s.starts_with('[') {
        let eq_pos = s.find('=')?;
        let mut prefix = &s[..eq_pos];
        while !prefix.is_empty() {
            let rest = prefix.strip_prefix('[')?;
            let close = rest.find(']')?;
            let (lo_s, hi_s) = rest[..close].split_once(':')?;
            let lo: i32 = lo_s.parse().ok()?;
            let hi: i32 = hi_s.parse().ok()?;
            let len = hi.checked_sub(lo)?.checked_add(1)?;
            if len < 0 {
                return None;
            }
            explicit_bounds.push((len, lo));
            prefix = &rest[close + 1..];
        }
        &s[eq_pos + 1..]
    } else {
        s
    };

    if body == "{}" {
        return Some(PgArray {
            dims: Vec::new(),
            lbounds: Vec::new(),
            elements: Vec::new(),
        });
    }
    if !body.starts_with('{') || !body.ends_with('}') {
        return None;
    }

    enum Node {
        Sub(Vec<Node>),
        Leaf(Option<String>),
    }

    fn parse_group(bytes: &[u8], pos: &mut usize) -> Option<Node> {
        if bytes.get(*pos) != Some(&b'{') {
            return None;
        }
        *pos += 1;
        let mut items = Vec::new();
        while *pos < bytes.len() {
            while *pos < bytes.len() && bytes[*pos].is_ascii_whitespace() {
                *pos += 1;
            }
            if bytes.get(*pos) == Some(&b'}') {
                *pos += 1;
                return Some(Node::Sub(items));
            }
            let item = if bytes.get(*pos) == Some(&b'{') {
                parse_group(bytes, pos)?
            } else if bytes.get(*pos) == Some(&b'"') {
                *pos += 1;
                let mut val = String::new();
                let mut closed = false;
                while *pos < bytes.len() {
                    let b = bytes[*pos];
                    *pos += 1;
                    if b == b'\\' {
                        let next = *bytes.get(*pos)?;
                        *pos += 1;
                        val.push(next as char);
                    } else if b == b'"' {
                        closed = true;
                        break;
                    } else {
                        // Preserve multi-byte UTF-8 sequences cleanly.
                        let start = *pos - 1;
                        let mut end = *pos;
                        while end < bytes.len() && bytes[end] != b'"' && bytes[end] != b'\\' {
                            end += 1;
                        }
                        val.push_str(std::str::from_utf8(&bytes[start..end]).ok()?);
                        *pos = end;
                    }
                }
                if !closed {
                    return None;
                }
                Node::Leaf(Some(val))
            } else {
                let start = *pos;
                let mut raw_val = Vec::new();
                let mut had_escape = false;
                while *pos < bytes.len() && bytes[*pos] != b',' && bytes[*pos] != b'}' {
                    if bytes[*pos] == b'\\' {
                        had_escape = true;
                        *pos += 1;
                        raw_val.push(*bytes.get(*pos)?);
                        *pos += 1;
                    } else {
                        raw_val.push(bytes[*pos]);
                        *pos += 1;
                    }
                }
                if *pos == start {
                    return None;
                }
                let text = std::str::from_utf8(&raw_val).ok()?;
                let trimmed = text.trim();
                if !had_escape && trimmed.eq_ignore_ascii_case("NULL") {
                    Node::Leaf(None)
                } else {
                    Node::Leaf(Some(trimmed.to_string()))
                }
            };
            items.push(item);

            while *pos < bytes.len() && bytes[*pos].is_ascii_whitespace() {
                *pos += 1;
            }
            match bytes.get(*pos) {
                Some(b',') => {
                    *pos += 1;
                }
                Some(b'}') => {
                    *pos += 1;
                    return Some(Node::Sub(items));
                }
                _ => return None,
            }
        }
        None
    }

    fn collect_dims_and_leaves(
        node: &Node,
        depth: usize,
        dims: &mut Vec<i32>,
        leaves: &mut Vec<Option<String>>,
    ) -> Option<()> {
        match node {
            Node::Leaf(v) => {
                if depth != dims.len() {
                    return None;
                }
                leaves.push(v.clone());
                Some(())
            }
            Node::Sub(children) => {
                if children.is_empty() {
                    return None;
                }
                let len = i32::try_from(children.len()).ok()?;
                if depth == dims.len() {
                    dims.push(len);
                } else if dims[depth] != len {
                    return None;
                }
                let first_is_sub = matches!(children[0], Node::Sub(_));
                for child in children {
                    if matches!(child, Node::Sub(_)) != first_is_sub {
                        return None;
                    }
                    collect_dims_and_leaves(child, depth + 1, dims, leaves)?;
                }
                Some(())
            }
        }
    }

    let bytes = body.as_bytes();
    let mut pos = 0usize;
    let root = parse_group(bytes, &mut pos)?;
    if pos != bytes.len() {
        return None;
    }

    let mut dims = Vec::new();
    let mut elements = Vec::new();
    collect_dims_and_leaves(&root, 0, &mut dims, &mut elements)?;

    let lbounds = if !explicit_bounds.is_empty() {
        if explicit_bounds.len() != dims.len() {
            return None;
        }
        for (i, &(exp_len, _)) in explicit_bounds.iter().enumerate() {
            if exp_len != dims[i] {
                return None;
            }
        }
        explicit_bounds.into_iter().map(|(_, lo)| lo).collect()
    } else {
        vec![1i32; dims.len()]
    };

    Some(PgArray {
        dims,
        lbounds,
        elements,
    })
}

/// Encode a PostgreSQL array text literal into PostgreSQL `array_send` binary format.
pub fn encode_binary_array_payload(array_oid: u32, text: &str, out: &mut BytesMut) -> bool {
    let Some(elem_oid) = array_elem_oid(array_oid) else {
        return false;
    };
    if !supports_binary_oid(elem_oid) {
        return false;
    }
    let Some(arr) = parse_pg_array_text(text) else {
        return false;
    };
    let start_len = out.len();
    let ndim = arr.dims.len() as i32;
    let has_null = i32::from(arr.elements.iter().any(Option::is_none));
    out.put_i32(ndim);
    out.put_i32(has_null);
    out.put_u32(elem_oid);
    for (&dim, &lbound) in arr.dims.iter().zip(arr.lbounds.iter()) {
        out.put_i32(dim);
        out.put_i32(lbound);
    }
    for elem in &arr.elements {
        match elem {
            None => out.put_i32(-1),
            Some(val) => {
                if !put_binary_cell(elem_oid, val, out) {
                    out.truncate(start_len);
                    return false;
                }
            }
        }
    }
    true
}

/// Decode a PostgreSQL binary `array_send` payload back to `(elem_oid, PgArray)` for verification.
pub fn decode_binary_array_payload(bytes: &[u8]) -> Option<(u32, PgArray)> {
    if bytes.len() < 12 {
        return None;
    }
    let ndim = i32::from_be_bytes(bytes[0..4].try_into().ok()?);
    let _has_null = i32::from_be_bytes(bytes[4..8].try_into().ok()?);
    let elem_oid = u32::from_be_bytes(bytes[8..12].try_into().ok()?);
    if ndim < 0 {
        return None;
    }
    let ndim_usize = ndim as usize;
    let mut pos = 12usize;
    if bytes.len() < pos + ndim_usize * 8 {
        return None;
    }
    let mut dims = Vec::with_capacity(ndim_usize);
    let mut lbounds = Vec::with_capacity(ndim_usize);
    let mut total: usize = if ndim_usize == 0 { 0 } else { 1 };
    for _ in 0..ndim_usize {
        let dim = i32::from_be_bytes(bytes[pos..pos + 4].try_into().ok()?);
        let lbound = i32::from_be_bytes(bytes[pos + 4..pos + 8].try_into().ok()?);
        if dim < 0 {
            return None;
        }
        total = total.checked_mul(dim as usize)?;
        dims.push(dim);
        lbounds.push(lbound);
        pos += 8;
    }
    let mut elements = Vec::with_capacity(total);
    for _ in 0..total {
        if pos + 4 > bytes.len() {
            return None;
        }
        let len = i32::from_be_bytes(bytes[pos..pos + 4].try_into().ok()?);
        pos += 4;
        if len == -1 {
            elements.push(None);
        } else if len < 0 || pos + (len as usize) > bytes.len() {
            return None;
        } else {
            let raw = &bytes[pos..pos + (len as usize)];
            pos += len as usize;
            elements.push(Some(decode_binary_to_text(elem_oid, raw)?));
        }
    }
    if pos != bytes.len() {
        return None;
    }
    Some((
        elem_oid,
        PgArray {
            dims,
            lbounds,
            elements,
        },
    ))
}

/// Compare two PostgreSQL array text representations per `array_cmp`.
pub fn cmp_pg_arrays(a: &str, b: &str, elem_oid: u32) -> Ordering {
    let (Some(aa), Some(bb)) = (parse_pg_array_text(a), parse_pg_array_text(b)) else {
        return a.cmp(b);
    };
    let min_len = aa.elements.len().min(bb.elements.len());
    for i in 0..min_len {
        let ord = match (&aa.elements[i], &bb.elements[i]) {
            (None, None) => Ordering::Equal,
            // In PostgreSQL `array_cmp`, NULL elements sort AFTER non-NULL elements.
            (None, Some(_)) => Ordering::Greater,
            (Some(_), None) => Ordering::Less,
            (Some(sa), Some(sb)) => cmp_pg_text(sa, sb, elem_oid),
        };
        if ord != Ordering::Equal {
            return ord;
        }
    }
    aa.dims
        .len()
        .cmp(&bb.dims.len())
        .then_with(|| aa.dims.cmp(&bb.dims))
        .then_with(|| aa.lbounds.cmp(&bb.lbounds))
}

// =============================================================================
// Public Binary Encoding / Decoding / Typed Comparison Dispatch
// =============================================================================

/// Whether `oid` can be encoded to PostgreSQL binary format from text.
pub fn supports_binary_oid(oid: u32) -> bool {
    if let Some(elem_oid) = array_elem_oid(oid) {
        return supports_binary_oid(elem_oid);
    }
    matches!(
        oid,
        16 | 17
            | 18
            | 19
            | 20
            | 21
            | 23
            | 25
            | 26
            | 114
            | 142
            | 700
            | 701
            | 705
            | 1042
            | 1043
            | 1082
            | 1083
            | 1114
            | 1184
            | 1186
            | 1266
            | 1700
            | 2275
            | 2278
            | 2950
            | 3802
            | 16_384..
    )
}

/// Human-readable PostgreSQL type name for diagnostic messages.
pub fn pg_type_name(oid: u32) -> &'static str {
    match oid {
        16 => "bool",
        17 => "bytea",
        18 => "char",
        19 => "name",
        20 => "int8",
        21 => "int2",
        23 => "int4",
        25 => "text",
        26 => "oid",
        114 => "json",
        142 => "xml",
        600 => "point",
        601 => "lseg",
        602 => "path",
        603 => "box",
        604 => "polygon",
        650 => "cidr",
        700 => "float4",
        701 => "float8",
        718 => "circle",
        790 => "money",
        829 => "macaddr",
        869 => "inet",
        1042 => "bpchar",
        1043 => "varchar",
        1082 => "date",
        1083 => "time",
        1114 => "timestamp",
        1184 => "timestamptz",
        1186 => "interval",
        1266 => "timetz",
        1560 => "bit",
        1562 => "varbit",
        1700 => "numeric",
        2950 => "uuid",
        3614 => "tsvector",
        3615 => "tsquery",
        3802 => "jsonb",
        3904 => "int4range",
        3906 => "numrange",
        3908 => "tsrange",
        3910 => "tstzrange",
        3912 => "daterange",
        3926 => "int8range",
        _ => "unknown",
    }
}

/// Append a length-prefixed PostgreSQL binary wire cell for `(oid, text)` onto `out`.
/// Returns `false` (leaving `out` unchanged) if the type or value cannot be converted.
pub fn put_binary_cell(oid: u32, text: &str, out: &mut BytesMut) -> bool {
    fn put(value: Option<impl AsRef<[u8]>>, out: &mut BytesMut) -> bool {
        let Some(value) = value else {
            return false;
        };
        let value = value.as_ref();
        out.put_i32(value.len() as i32);
        out.extend_from_slice(value);
        true
    }

    if array_elem_oid(oid).is_some() {
        let mut payload = BytesMut::new();
        if !encode_binary_array_payload(oid, text, &mut payload) {
            return false;
        }
        return put(Some(payload), out);
    }

    match oid {
        16 => put(Some([u8::from(matches!(text, "t" | "true" | "1"))]), out),
        17 => put(text.strip_prefix("\\x").and_then(bytes_of_hex), out),
        20 => put(text.parse().ok().map(i64::to_be_bytes), out),
        21 => put(text.parse().ok().map(i16::to_be_bytes), out),
        23 => put(text.parse().ok().map(i32::to_be_bytes), out),
        26 => put(text.parse().ok().map(u32::to_be_bytes), out),
        700 => put(parse_pg_f32(text).map(f32::to_be_bytes), out),
        701 => put(parse_pg_f64(text).map(f64::to_be_bytes), out),
        1082 => put(parse_pg_date_days(text).map(i32::to_be_bytes), out),
        1083 => put(parse_pg_time_micros(text).map(i64::to_be_bytes), out),
        1114 => put(
            parse_pg_timestamp_micros(text, false).map(i64::to_be_bytes),
            out,
        ),
        1184 => put(
            parse_pg_timestamp_micros(text, true).map(i64::to_be_bytes),
            out,
        ),
        1186 => {
            let Some(iv) = PgInterval::parse(text) else {
                return false;
            };
            let mut buf = BytesMut::with_capacity(16);
            iv.encode_binary(&mut buf);
            put(Some(buf), out)
        }
        1266 => {
            let Some(ttz) = PgTimeTz::parse(text) else {
                return false;
            };
            let mut buf = BytesMut::with_capacity(12);
            ttz.encode_binary(&mut buf);
            put(Some(buf), out)
        }
        1700 => {
            let Some(num) = PgNumeric::parse(text) else {
                return false;
            };
            let mut buf = BytesMut::with_capacity(8 + num.digits.len() * 2);
            num.encode_binary(&mut buf);
            put(Some(buf), out)
        }
        2950 => put(text.parse().ok().map(uuid::Uuid::into_bytes), out),
        // jsonb: version byte 1 followed by UTF-8 JSON text.
        3802 => {
            out.put_i32((1 + text.len()) as i32);
            out.put_u8(1);
            out.extend_from_slice(text.as_bytes());
            true
        }
        // Text-representation binary types and user/extension enum types (>= 16384).
        18 | 19 | 25 | 114 | 142 | 705 | 1042 | 1043 | 2275 | 2278 | 16_384.. => {
            put(Some(text.as_bytes()), out)
        }
        _ => false,
    }
}

/// Decode a PostgreSQL binary value payload back to text (for round-trip tests and binary COPY).
pub fn decode_binary_to_text(oid: u32, bytes: &[u8]) -> Option<String> {
    if array_elem_oid(oid).is_some() {
        let (_, arr) = decode_binary_array_payload(bytes)?;
        return Some(format_pg_array_text(&arr));
    }
    match oid {
        16 => {
            if bytes.len() != 1 {
                return None;
            }
            Some(if bytes[0] != 0 { "t" } else { "f" }.to_string())
        }
        17 => {
            let mut s = String::with_capacity(2 + bytes.len() * 2);
            s.push_str("\\x");
            for &b in bytes {
                use fmt::Write as _;
                let _ = write!(s, "{b:02x}");
            }
            Some(s)
        }
        20 => Some(i64::from_be_bytes(bytes.try_into().ok()?).to_string()),
        21 => Some(i16::from_be_bytes(bytes.try_into().ok()?).to_string()),
        23 => Some(i32::from_be_bytes(bytes.try_into().ok()?).to_string()),
        26 => Some(u32::from_be_bytes(bytes.try_into().ok()?).to_string()),
        700 => Some(format_pg_f64(f64::from(f32::from_be_bytes(
            bytes.try_into().ok()?,
        )))),
        701 => Some(format_pg_f64(f64::from_be_bytes(bytes.try_into().ok()?))),
        1082 => Some(format_pg_date_days(i32::from_be_bytes(
            bytes.try_into().ok()?,
        ))),
        1083 => {
            let us = i64::from_be_bytes(bytes.try_into().ok()?);
            let total_s = us / USECS_PER_SEC;
            let frac = us % USECS_PER_SEC;
            let mut out = format!(
                "{:02}:{:02}:{:02}",
                total_s / 3600,
                (total_s % 3600) / 60,
                total_s % 60
            );
            if frac > 0 {
                let mut f_str = format!("{frac:06}");
                while f_str.ends_with('0') {
                    f_str.pop();
                }
                out.push('.');
                out.push_str(&f_str);
            }
            Some(out)
        }
        1114 => Some(format_pg_timestamp_micros(
            i64::from_be_bytes(bytes.try_into().ok()?),
            false,
        )),
        1184 => Some(format_pg_timestamp_micros(
            i64::from_be_bytes(bytes.try_into().ok()?),
            true,
        )),
        1186 => {
            let iv = PgInterval::decode_binary(bytes)?;
            let mut parts = Vec::new();
            let years = iv.months / 12;
            let mons = iv.months % 12;
            if years != 0 {
                parts.push(format!(
                    "{years} {}",
                    if years.abs() == 1 { "year" } else { "years" }
                ));
            }
            if mons != 0 {
                parts.push(format!(
                    "{mons} {}",
                    if mons.abs() == 1 { "mon" } else { "mons" }
                ));
            }
            if iv.days != 0 {
                parts.push(format!(
                    "{} {}",
                    iv.days,
                    if iv.days.abs() == 1 { "day" } else { "days" }
                ));
            }
            if iv.time_us != 0 || parts.is_empty() {
                let sign = if iv.time_us < 0 { "-" } else { "" };
                let mag = iv.time_us.unsigned_abs();
                let total_s = mag / (USECS_PER_SEC as u64);
                let frac = mag % (USECS_PER_SEC as u64);
                let mut t = format!(
                    "{sign}{:02}:{:02}:{:02}",
                    total_s / 3600,
                    (total_s % 3600) / 60,
                    total_s % 60
                );
                if frac > 0 {
                    let mut f_str = format!("{frac:06}");
                    while f_str.ends_with('0') {
                        f_str.pop();
                    }
                    t.push('.');
                    t.push_str(&f_str);
                }
                parts.push(t);
            }
            Some(parts.join(" "))
        }
        1266 => {
            let ttz = PgTimeTz::decode_binary(bytes)?;
            let total_s = ttz.time_us / USECS_PER_SEC;
            let frac = ttz.time_us % USECS_PER_SEC;
            let mut out = format!(
                "{:02}:{:02}:{:02}",
                total_s / 3600,
                (total_s % 3600) / 60,
                total_s % 60
            );
            if frac > 0 {
                let mut f_str = format!("{frac:06}");
                while f_str.ends_with('0') {
                    f_str.pop();
                }
                out.push('.');
                out.push_str(&f_str);
            }
            let east = -ttz.zone_west_secs;
            let sign = if east >= 0 { '+' } else { '-' };
            let mag = east.unsigned_abs();
            let zh = mag / 3600;
            let zm = (mag % 3600) / 60;
            let zs = mag % 60;
            if zs > 0 {
                out.push_str(&format!("{sign}{zh:02}:{zm:02}:{zs:02}"));
            } else if zm > 0 {
                out.push_str(&format!("{sign}{zh:02}:{zm:02}"));
            } else {
                out.push_str(&format!("{sign}{zh:02}"));
            }
            Some(out)
        }
        1700 => PgNumeric::decode_binary(bytes).map(|n| n.to_string()),
        2950 => {
            let arr: [u8; 16] = bytes.try_into().ok()?;
            Some(uuid::Uuid::from_bytes(arr).to_string())
        }
        3802 => {
            if bytes.first() != Some(&1) {
                return None;
            }
            std::str::from_utf8(&bytes[1..]).ok().map(str::to_string)
        }
        18 | 19 | 25 | 114 | 142 | 705 | 1042 | 1043 | 2275 | 2278 | 16_384.. => {
            std::str::from_utf8(bytes).ok().map(str::to_string)
        }
        _ => None,
    }
}

fn format_pg_array_text(arr: &PgArray) -> String {
    if arr.dims.is_empty() {
        return "{}".to_string();
    }
    let mut out = String::new();
    let custom_bounds = arr.lbounds.iter().any(|&lb| lb != 1);
    if custom_bounds {
        for (&dim, &lb) in arr.dims.iter().zip(arr.lbounds.iter()) {
            use fmt::Write as _;
            let _ = write!(out, "[{lb}:{}]", lb + dim - 1);
        }
        out.push('=');
    }
    fn write_dim(dims: &[i32], elements: &[Option<String>], cursor: &mut usize, out: &mut String) {
        out.push('{');
        let n = dims[0] as usize;
        for i in 0..n {
            if i > 0 {
                out.push(',');
            }
            if dims.len() == 1 {
                match &elements[*cursor] {
                    None => out.push_str("NULL"),
                    Some(s) => {
                        let needs_quote = s.is_empty()
                            || s.eq_ignore_ascii_case("NULL")
                            || s.bytes().any(|b| {
                                matches!(b, b',' | b'{' | b'}' | b'"' | b'\\')
                                    || b.is_ascii_whitespace()
                            });
                        if needs_quote {
                            out.push('"');
                            for ch in s.chars() {
                                if ch == '"' || ch == '\\' {
                                    out.push('\\');
                                }
                                out.push(ch);
                            }
                            out.push('"');
                        } else {
                            out.push_str(s);
                        }
                    }
                }
                *cursor += 1;
            } else {
                write_dim(&dims[1..], elements, cursor, out);
            }
        }
        out.push('}');
    }
    let mut cursor = 0usize;
    write_dim(&arr.dims, &arr.elements, &mut cursor, &mut out);
    out
}

/// Exact PostgreSQL typed comparison between two non-NULL text values of type `oid`.
pub fn cmp_pg_text(sa: &str, sb: &str, oid: u32) -> Ordering {
    if let Some(elem_oid) = array_elem_oid(oid) {
        return cmp_pg_arrays(sa, sb, elem_oid);
    }
    match oid {
        16 => {
            let ba = matches!(sa, "t" | "true" | "1");
            let bb = matches!(sb, "t" | "true" | "1");
            ba.cmp(&bb)
        }
        17 => match (
            sa.strip_prefix("\\x").and_then(bytes_of_hex),
            sb.strip_prefix("\\x").and_then(bytes_of_hex),
        ) {
            (Some(a), Some(b)) => a.cmp(&b),
            _ => sa.cmp(sb),
        },
        20 | 21 | 23 | 26 => match (sa.parse::<i128>(), sb.parse::<i128>()) {
            (Ok(ia), Ok(ib)) => ia.cmp(&ib),
            _ => sa.cmp(sb),
        },
        700 => match (parse_pg_f32(sa), parse_pg_f32(sb)) {
            (Some(fa), Some(fb)) => cmp_pg_f64(f64::from(fa), f64::from(fb)),
            _ => sa.cmp(sb),
        },
        701 => match (parse_pg_f64(sa), parse_pg_f64(sb)) {
            (Some(fa), Some(fb)) => cmp_pg_f64(fa, fb),
            _ => sa.cmp(sb),
        },
        1042 => sa.trim_end_matches(' ').cmp(sb.trim_end_matches(' ')),
        1082 => match (parse_pg_date_days(sa), parse_pg_date_days(sb)) {
            (Some(da), Some(db)) => da.cmp(&db),
            _ => sa.cmp(sb),
        },
        1083 => match (parse_pg_time_micros(sa), parse_pg_time_micros(sb)) {
            (Some(ta), Some(tb)) => ta.cmp(&tb),
            _ => sa.cmp(sb),
        },
        1114 => match (
            parse_pg_timestamp_micros(sa, false),
            parse_pg_timestamp_micros(sb, false),
        ) {
            (Some(ta), Some(tb)) => ta.cmp(&tb),
            _ => sa.cmp(sb),
        },
        1184 => match (
            parse_pg_timestamp_micros(sa, true),
            parse_pg_timestamp_micros(sb, true),
        ) {
            (Some(ta), Some(tb)) => ta.cmp(&tb),
            _ => sa.cmp(sb),
        },
        1186 => match (PgInterval::parse(sa), PgInterval::parse(sb)) {
            (Some(ia), Some(ib)) => ia.cmp_pg(&ib),
            _ => sa.cmp(sb),
        },
        1266 => match (PgTimeTz::parse(sa), PgTimeTz::parse(sb)) {
            (Some(ta), Some(tb)) => ta.cmp_pg(&tb),
            _ => sa.cmp(sb),
        },
        1700 => match (PgNumeric::parse(sa), PgNumeric::parse(sb)) {
            (Some(na), Some(nb)) => na.cmp(&nb),
            _ => sa.cmp(sb),
        },
        2950 => match (sa.parse::<uuid::Uuid>(), sb.parse::<uuid::Uuid>()) {
            (Ok(ua), Ok(ub)) => ua.as_bytes().cmp(ub.as_bytes()),
            _ => sa.cmp(sb),
        },
        _ => sa.cmp(sb),
    }
}

/// PostgreSQL float comparison: `-Inf < finite < +Inf < NaN`, `NaN == NaN`, `-0.0 == +0.0`.
pub fn cmp_pg_f64(a: f64, b: f64) -> Ordering {
    match (a.is_nan(), b.is_nan()) {
        (true, true) => Ordering::Equal,
        (true, false) => Ordering::Greater,
        (false, true) => Ordering::Less,
        (false, false) => {
            if a == b {
                // Treats -0.0 == +0.0 per PostgreSQL float8_cmp_internal.
                Ordering::Equal
            } else if a < b {
                Ordering::Less
            } else {
                Ordering::Greater
            }
        }
    }
}

fn parse_pg_f64(s: &str) -> Option<f64> {
    let t = s.trim();
    if t.eq_ignore_ascii_case("nan") {
        Some(f64::NAN)
    } else if t.eq_ignore_ascii_case("infinity") || t.eq_ignore_ascii_case("+infinity") {
        Some(f64::INFINITY)
    } else if t.eq_ignore_ascii_case("-infinity") {
        Some(f64::NEG_INFINITY)
    } else {
        t.parse::<f64>().ok()
    }
}

fn parse_pg_f32(s: &str) -> Option<f32> {
    let t = s.trim();
    if t.eq_ignore_ascii_case("nan") {
        Some(f32::NAN)
    } else if t.eq_ignore_ascii_case("infinity") || t.eq_ignore_ascii_case("+infinity") {
        Some(f32::INFINITY)
    } else if t.eq_ignore_ascii_case("-infinity") {
        Some(f32::NEG_INFINITY)
    } else {
        t.parse::<f32>().ok()
    }
}

fn format_pg_f64(v: f64) -> String {
    if v.is_nan() {
        "NaN".to_string()
    } else if v.is_infinite() {
        if v.is_sign_negative() {
            "-Infinity".to_string()
        } else {
            "Infinity".to_string()
        }
    } else {
        format!("{v}")
    }
}

fn bytes_of_hex(hex: &str) -> Option<Vec<u8>> {
    if hex.len() % 2 != 0 {
        return None;
    }
    let digits = |pair| std::str::from_utf8(pair).ok();
    hex.as_bytes()
        .chunks_exact(2)
        .map(|pair| u8::from_str_radix(digits(pair)?, 16).ok())
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn numeric_binary_known_pg_vectors_and_roundtrip() {
        let vectors: &[(&str, &[u8])] = &[
            ("0", &[0, 0, 0, 0, 0, 0, 0, 0]),
            ("0.00", &[0, 0, 0, 0, 0, 0, 0, 2]),
            ("12.5", &[0, 2, 0, 0, 0, 0, 0, 1, 0, 12, 0x13, 0x88]),
            (
                "-12345.6789",
                &[0, 3, 0, 1, 0x40, 0, 0, 4, 0, 1, 0x09, 0x29, 0x1a, 0x85],
            ),
            ("0.0001", &[0, 1, 0xff, 0xff, 0, 0, 0, 4, 0, 1]),
            ("0.00001", &[0, 1, 0xff, 0xfe, 0, 0, 0, 5, 0x03, 0xe8]),
            ("10000", &[0, 1, 0, 1, 0, 0, 0, 0, 0, 1]),
            ("NaN", &[0, 0, 0, 0, 0xc0, 0, 0, 0]),
            ("Infinity", &[0, 0, 0, 0, 0xd0, 0, 0, 0]),
            ("-Infinity", &[0, 0, 0, 0, 0xf0, 0, 0, 0]),
        ];
        for &(text, expected) in vectors {
            let n = PgNumeric::parse(text).expect(text);
            let mut buf = BytesMut::new();
            n.encode_binary(&mut buf);
            assert_eq!(&buf[..], expected, "encode mismatch for {text}");
            let dec = PgNumeric::decode_binary(&buf).expect(text);
            assert_eq!(dec.to_string(), text, "roundtrip mismatch for {text}");
        }
    }

    #[test]
    fn numeric_exact_compare_add_and_avg_div() {
        // Values that collide in f64 (2^53 + 1 vs 2^53 + 2).
        let a = PgNumeric::parse("9007199254740993").unwrap();
        let b = PgNumeric::parse("9007199254740994").unwrap();
        assert_eq!(a.cmp(&b), Ordering::Less);
        let two = PgNumeric::parse("2").unwrap();
        assert_eq!(a.add(&two).to_string(), "9007199254740995");

        // Scale preservation: 10.10 + 10.10 + 10.10 = 30.30.
        let p = PgNumeric::parse("10.10").unwrap();
        assert_eq!(p.add(&p).add(&p).to_string(), "30.30");

        // Exact PG AVG scale & rounding.
        let seventy = PgNumeric::parse("70").unwrap();
        assert_eq!(
            seventy.div_u64_pg(3).unwrap().to_string(),
            "23.3333333333333333"
        );
        let two_n = PgNumeric::parse("2").unwrap();
        assert_eq!(
            two_n.div_u64_pg(3).unwrap().to_string(),
            "0.66666666666666666667"
        );
        let three_hundred = PgNumeric::parse("300").unwrap();
        assert_eq!(
            three_hundred.div_u64_pg(4).unwrap().to_string(),
            "75.0000000000000000"
        );

        // PG numeric ordering: -Inf < -1 < 0 == 0.00 < 1.0 == 1.00 < +Inf < NaN.
        let ordered = [
            "-Infinity",
            "-10.5",
            "-0.0001",
            "0",
            "0.0001",
            "1.0",
            "10000",
            "Infinity",
            "NaN",
        ];
        for w in ordered.windows(2) {
            assert_eq!(
                cmp_pg_text(w[0], w[1], 1700),
                Ordering::Less,
                "{} < {}",
                w[0],
                w[1]
            );
        }
        assert_eq!(cmp_pg_text("1.0", "1.000", 1700), Ordering::Equal);
        assert_eq!(cmp_pg_text("NaN", "NaN", 1700), Ordering::Equal);
    }

    #[test]
    fn date_time_timestamp_timetz_interval_binary_vectors() {
        assert_eq!(parse_pg_date_days("2000-01-01"), Some(0));
        assert_eq!(parse_pg_date_days("1999-12-31"), Some(-1));
        assert_eq!(parse_pg_date_days("1970-01-01"), Some(-10_957));
        assert_eq!(parse_pg_date_days("2026-12-24"), Some(9_854));
        assert_eq!(parse_pg_date_days("infinity"), Some(i32::MAX));
        assert_eq!(parse_pg_date_days("-infinity"), Some(i32::MIN));
        assert_eq!(format_pg_date_days(9_854), "2026-12-24");

        // BC date roundtrip.
        let bc = parse_pg_date_days("0044-03-15 BC").unwrap();
        assert_eq!(format_pg_date_days(bc), "0044-03-15 BC");

        // Timestamp & Timestamptz.
        assert_eq!(
            parse_pg_timestamp_micros("2000-01-01 00:00:00", false),
            Some(0)
        );
        assert_eq!(
            parse_pg_timestamp_micros("2000-01-01 00:00:01.000001", false),
            Some(1_000_001)
        );
        assert_eq!(
            parse_pg_timestamp_micros("2026-01-01 02:00:00+02", true),
            parse_pg_timestamp_micros("2026-01-01 00:00:00+00", true)
        );
        assert_eq!(
            cmp_pg_text("2026-01-01 02:00:00+02", "2026-01-01 00:00:00+00", 1184),
            Ordering::Equal
        );

        // TimeTz POSIX west-of-UTC sign check.
        let ttz = PgTimeTz::parse("10:00:00+02").unwrap();
        assert_eq!(ttz.time_us, 10 * 3600 * USECS_PER_SEC);
        assert_eq!(ttz.zone_west_secs, -7200);
        let ttz2 = PgTimeTz::parse("03:00:00-05").unwrap();
        assert_eq!(ttz2.zone_west_secs, 18_000);
        // Same UTC (08:00), tie broken by larger west-of-UTC offset sorting earlier.
        assert_eq!(ttz2.cmp_pg(&ttz), Ordering::Less);

        // Interval.
        let iv = PgInterval::parse("1 year 2 mons 3 days 04:05:06.5").unwrap();
        assert_eq!(iv.months, 14);
        assert_eq!(iv.days, 3);
        assert_eq!(
            iv.time_us,
            (4 * 3600 + 5 * 60 + 6) * USECS_PER_SEC + 500_000
        );
    }

    #[test]
    fn array_1d_and_nd_binary_roundtrip_and_compare() {
        // 1-D int4[] with NULL
        let mut cell = BytesMut::new();
        assert!(put_binary_cell(1007, "{1,NULL,3}", &mut cell));
        let len = i32::from_be_bytes(cell[0..4].try_into().unwrap()) as usize;
        assert_eq!(len, cell.len() - 4);
        let (elem_oid, decoded) = decode_binary_array_payload(&cell[4..]).unwrap();
        assert_eq!(elem_oid, 23);
        assert_eq!(decoded.dims, vec![3]);
        assert_eq!(decoded.lbounds, vec![1]);
        assert_eq!(
            decoded.elements,
            vec![Some("1".into()), None, Some("3".into())]
        );

        // 2-D numeric[][]
        let mut nd = BytesMut::new();
        assert!(put_binary_cell(1231, "{{1.50,2.25},{3.00,4.75}}", &mut nd));
        let (eoid, d2) = decode_binary_array_payload(&nd[4..]).unwrap();
        assert_eq!(eoid, 1700);
        assert_eq!(d2.dims, vec![2, 2]);
        assert_eq!(
            d2.elements,
            vec![
                Some("1.50".into()),
                Some("2.25".into()),
                Some("3.00".into()),
                Some("4.75".into()),
            ]
        );

        // Empty array {}
        let mut empty = BytesMut::new();
        assert!(put_binary_cell(1009, "{}", &mut empty));
        let (_, de) = decode_binary_array_payload(&empty[4..]).unwrap();
        assert!(de.dims.is_empty());
        assert!(de.elements.is_empty());

        // Quoted "NULL" vs SQL NULL in text[]
        let mut ta = BytesMut::new();
        assert!(put_binary_cell(1009, "{\"NULL\",NULL,\"a,b\"}", &mut ta));
        let (_, dt) = decode_binary_array_payload(&ta[4..]).unwrap();
        assert_eq!(
            dt.elements,
            vec![Some("NULL".into()), None, Some("a,b".into())]
        );

        // Typed numeric array comparison: {2} < {10} (unlike lexicographical).
        assert_eq!(cmp_pg_text("{2}", "{10}", 1007), Ordering::Less);
        assert_eq!(cmp_pg_text("{1}", "{NULL}", 1007), Ordering::Less);
    }
}
