//! PostgreSQL / HeliosDB LSN parsing, formatting, and cross-proxy causal tokens (`PX-S02`).
//!
//! Provides a single representation (`u64`) for WAL/commit positions across:
//! - PostgreSQL `pg_lsn` text (`"X/YYYYYYYY"`, `(hi << 32) | lo`)
//! - HeliosDB-Nano decimal commit positions (`"123456789"`)
//! - Cross-proxy / multi-gateway `X-Helios-Min-LSN` & `X-Helios-Commit-LSN`
//!   headers, optionally authenticated with HMAC-SHA256.

use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
use hmac::{Hmac, Mac};
use sha2::Sha256;
use std::fmt;

type HmacSha256 = Hmac<Sha256>;

const CAUSAL_TOKEN_DOMAIN: &[u8] = b"helios-causal-lsn-v1:";

/// Parse a PostgreSQL `pg_lsn` string (`"X/YYYYYYYY"`) into its canonical `u64`
/// encoding `(hi << 32) | lo`.
///
/// Rejects empty parts, parts longer than 8 hex digits, or values exceeding
/// `u32::MAX` in either half.
pub fn parse_pg_lsn(text: &str) -> Option<u64> {
    let trimmed = text.trim();
    let (hi_str, lo_str) = trimmed.split_once('/')?;
    let hi_str = hi_str.trim();
    let lo_str = lo_str.trim();
    if hi_str.is_empty() || lo_str.is_empty() || hi_str.len() > 8 || lo_str.len() > 8 {
        return None;
    }
    let hi = u64::from_str_radix(hi_str, 16).ok()?;
    let lo = u64::from_str_radix(lo_str, 16).ok()?;
    if hi > u64::from(u32::MAX) || lo > u64::from(u32::MAX) {
        return None;
    }
    Some((hi << 32) | lo)
}

/// Parse an LSN or commit watermark in either PostgreSQL `X/YYYYYYYY` hex form
/// or unsigned decimal `u64` form (used by HeliosDB-Nano commit positions and
/// numeric causal watermarks).
pub fn parse_lsn(text: &str) -> Option<u64> {
    let trimmed = text.trim();
    if trimmed.is_empty() {
        return None;
    }
    if trimmed.contains('/') {
        parse_pg_lsn(trimmed)
    } else {
        trimmed.parse::<u64>().ok()
    }
}

/// Format a `u64` LSN in canonical PostgreSQL `X/YYYYYYYY` uppercase hex form.
pub fn format_lsn(lsn: u64) -> String {
    let hi = lsn >> 32;
    let lo = lsn & 0xffff_ffff;
    format!("{hi:X}/{lo:X}")
}

/// Error returned when parsing or verifying an `X-Helios-Min-LSN` header.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CausalTokenError {
    /// Header value was blank.
    Empty,
    /// LSN portion was neither valid `X/Y` hex nor decimal `u64`.
    MalformedLsn,
    /// `causal_token_secret` is configured, so an HMAC signature is required.
    MissingSignature,
    /// HMAC signature was malformed or did not match `causal_token_secret`.
    InvalidSignature,
}

impl fmt::Display for CausalTokenError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Empty => f.write_str("empty X-Helios-Min-LSN header"),
            Self::MalformedLsn => f.write_str("malformed X-Helios-Min-LSN watermark"),
            Self::MissingSignature => {
                f.write_str("missing HMAC signature in X-Helios-Min-LSN header")
            }
            Self::InvalidSignature => {
                f.write_str("invalid HMAC signature in X-Helios-Min-LSN header")
            }
        }
    }
}

impl std::error::Error for CausalTokenError {}

/// Sign `lsn` with `secret`, producing `<X/Y>.<64-char-hex-hmac>`.
pub fn sign_causal_token(lsn: u64, secret: &str) -> String {
    let canonical = format_lsn(lsn);
    let tag = compute_tag(canonical.as_bytes(), secret.as_bytes());
    format!("{canonical}.{}", hex_encode(&tag))
}

/// Format the `X-Helios-Commit-LSN` response header value: signed when a
/// non-empty `secret` is configured, or bare `X/Y` otherwise.
pub fn format_commit_lsn_header(lsn: u64, secret: Option<&str>) -> String {
    match secret.filter(|s| !s.is_empty()) {
        Some(sec) => sign_causal_token(lsn, sec),
        None => format_lsn(lsn),
    }
}

/// Parse and validate an `X-Helios-Min-LSN` request header.
///
/// - When `secret` is `Some(non_empty)`, requires `<lsn>.<hex_hmac>` and
///   verifies the HMAC-SHA256 tag in constant time. Validated tokens are not
///   clamped because a peer proxy attached to the primary may have observed a
///   fresher commit LSN than this proxy's latest health sweep.
/// - When `secret` is `None` (or empty), accepts bare `<lsn>` (or `<lsn>.<hex>`
///   from a signed peer, ignoring the tag) and clamps the parsed LSN to
///   `primary_current_lsn` when `Some(p)` with `p > 0` so an unauthenticated
///   caller cannot force an unattainable LSN watermark.
pub fn parse_and_verify_causal_header(
    raw: &str,
    secret: Option<&str>,
    primary_current_lsn: Option<u64>,
) -> Result<u64, CausalTokenError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(CausalTokenError::Empty);
    }
    if let Some(sec) = secret.filter(|s| !s.is_empty()) {
        let (lsn_part, sig_part) = trimmed
            .split_once('.')
            .ok_or(CausalTokenError::MissingSignature)?;
        let lsn = parse_lsn(lsn_part).ok_or(CausalTokenError::MalformedLsn)?;
        let sig_bytes = hex_decode_32(sig_part.trim()).ok_or(CausalTokenError::InvalidSignature)?;
        let canonical = format_lsn(lsn);
        if verify_tag(canonical.as_bytes(), sec.as_bytes(), &sig_bytes)
            || (lsn_part.trim() != canonical
                && verify_tag(lsn_part.trim().as_bytes(), sec.as_bytes(), &sig_bytes))
        {
            Ok(lsn)
        } else {
            Err(CausalTokenError::InvalidSignature)
        }
    } else {
        let lsn_part = match trimmed.split_once('.') {
            Some((lhs, rhs)) if hex_decode_32(rhs.trim()).is_some() => lhs,
            Some(_) => return Err(CausalTokenError::MalformedLsn),
            None => trimmed,
        };
        let lsn = parse_lsn(lsn_part).ok_or(CausalTokenError::MalformedLsn)?;
        let clamped = match primary_current_lsn {
            Some(p) if p > 0 => lsn.min(p),
            _ => lsn,
        };
        Ok(clamped)
    }
}

fn compute_tag(lsn_bytes: &[u8], secret: &[u8]) -> [u8; 32] {
    let mut mac = HmacSha256::new_from_slice(secret).expect("HMAC accepts keys of any length");
    mac.update(CAUSAL_TOKEN_DOMAIN);
    mac.update(lsn_bytes);
    let out = mac.finalize().into_bytes();
    let mut arr = [0u8; 32];
    arr.copy_from_slice(&out);
    arr
}

fn verify_tag(lsn_bytes: &[u8], secret: &[u8], sig: &[u8; 32]) -> bool {
    let mut mac = HmacSha256::new_from_slice(secret).expect("HMAC accepts keys of any length");
    mac.update(CAUSAL_TOKEN_DOMAIN);
    mac.update(lsn_bytes);
    mac.verify_slice(sig).is_ok()
}

fn hex_encode(bytes: &[u8; 32]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(64);
    for &b in bytes {
        out.push(HEX[(b >> 4) as usize] as char);
        out.push(HEX[(b & 0x0f) as usize] as char);
    }
    out
}

fn hex_decode_32(hex: &str) -> Option<[u8; 32]> {
    if hex.len() != 64 {
        return None;
    }
    let bytes = hex.as_bytes();
    let mut out = [0u8; 32];
    for (i, slot) in out.iter_mut().enumerate() {
        let hi = hex_nibble(bytes[i * 2])?;
        let lo = hex_nibble(bytes[i * 2 + 1])?;
        *slot = (hi << 4) | lo;
    }
    Some(out)
}

/// Signed cross-instance causal resume token (`PX-H01`):
/// `ht1.<base64url(json{v,min_lsn,db,issued_ms[,session_id]})>.<64-char hex HMAC-SHA256>`.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ResumeToken {
    pub min_lsn: u64,
    #[serde(default)]
    pub db: String,
    #[serde(default)]
    pub issued_ms: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_id: Option<uuid::Uuid>,
}

const RESUME_TOKEN_PREFIX: &str = "ht1";

impl ResumeToken {
    /// Construct a `ResumeToken` stamped with the current UNIX millisecond clock.
    pub fn new(min_lsn: u64, db: String) -> Self {
        let issued_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as u64;
        Self {
            min_lsn,
            db,
            issued_ms,
            session_id: None,
        }
    }

    /// Attach a source session ID so a peer proxy can correlate a migrated
    /// session snapshot on post-auth reconnect.
    pub fn with_session_id(mut self, session_id: uuid::Uuid) -> Self {
        self.session_id = Some(session_id);
        self
    }

    /// Encode this token; attaches an HMAC-SHA256 signature when `secret` is non-empty.
    pub fn encode(&self, secret: Option<&str>) -> String {
        let json = serde_json::to_vec(self).unwrap_or_default();
        let payload = URL_SAFE_NO_PAD.encode(json);
        let signing_bytes = format!("{RESUME_TOKEN_PREFIX}.{payload}");
        match secret.filter(|s| !s.is_empty()) {
            Some(sec) => {
                let tag = compute_tag(signing_bytes.as_bytes(), sec.as_bytes());
                format!("{signing_bytes}.{}", hex_encode(&tag))
            }
            None => signing_bytes,
        }
    }

    /// Parse and verify a `ResumeToken`. Fails closed when `secret` is configured.
    pub fn decode_and_verify(raw: &str, secret: Option<&str>) -> Result<Self, CausalTokenError> {
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            return Err(CausalTokenError::Empty);
        }
        let mut parts = trimmed.split('.');
        let prefix = parts.next().ok_or(CausalTokenError::MalformedLsn)?;
        if prefix != RESUME_TOKEN_PREFIX {
            return Err(CausalTokenError::MalformedLsn);
        }
        let payload = parts.next().ok_or(CausalTokenError::MalformedLsn)?;
        let sig_opt = parts.next();
        if parts.next().is_some() {
            return Err(CausalTokenError::MalformedLsn);
        }

        if let Some(sec) = secret.filter(|s| !s.is_empty()) {
            let sig_str = sig_opt.ok_or(CausalTokenError::MissingSignature)?;
            let sig_bytes = hex_decode_32(sig_str).ok_or(CausalTokenError::InvalidSignature)?;
            let signing_bytes = format!("{RESUME_TOKEN_PREFIX}.{payload}");
            if !verify_tag(signing_bytes.as_bytes(), sec.as_bytes(), &sig_bytes) {
                return Err(CausalTokenError::InvalidSignature);
            }
        } else if let Some(sig_str) = sig_opt {
            if hex_decode_32(sig_str).is_none() {
                return Err(CausalTokenError::MalformedLsn);
            }
        }

        let json_bytes = URL_SAFE_NO_PAD
            .decode(payload.as_bytes())
            .map_err(|_| CausalTokenError::MalformedLsn)?;
        serde_json::from_slice::<Self>(&json_bytes).map_err(|_| CausalTokenError::MalformedLsn)
    }
}

fn hex_nibble(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_and_format_pg_and_decimal_lsns() {
        assert_eq!(parse_pg_lsn("0/16B3748"), Some(0x016B_3748));
        assert_eq!(
            parse_pg_lsn(" 16/B3780A90 "),
            Some((0x16 << 32) | 0xB378_0A90)
        );
        assert_eq!(parse_pg_lsn("1/100000000"), None);
        assert_eq!(parse_pg_lsn("/1234"), None);
        assert_eq!(parse_pg_lsn("0/"), None);
        assert_eq!(parse_lsn("0/16B3748"), Some(0x016B_3748));
        assert_eq!(parse_lsn("23803720"), Some(23_803_720));
        assert_eq!(parse_lsn("not-an-lsn"), None);
        assert_eq!(format_lsn((0x16 << 32) | 0xB378_0A90), "16/B3780A90");
        assert_eq!(parse_pg_lsn(&format_lsn(0x016B_3748)), Some(0x016B_3748));
    }

    #[test]
    fn causal_token_hmac_and_unverified_clamping() {
        let lsn = parse_pg_lsn("2/4000").unwrap();
        let signed = sign_causal_token(lsn, "s3cr3t");
        assert_eq!(
            parse_and_verify_causal_header(&signed, Some("s3cr3t"), Some(1)),
            Ok(lsn)
        );
        assert_eq!(
            parse_and_verify_causal_header(&signed, Some("wrong"), None),
            Err(CausalTokenError::InvalidSignature)
        );
        assert_eq!(
            parse_and_verify_causal_header("2/4000", Some("s3cr3t"), None),
            Err(CausalTokenError::MissingSignature)
        );
        // Unverified mode clamps to known primary_current_lsn and rejects garbage.
        assert_eq!(
            parse_and_verify_causal_header("2/4000", None, Some(parse_pg_lsn("1/9000").unwrap())),
            Ok(parse_pg_lsn("1/9000").unwrap())
        );
        assert_eq!(
            parse_and_verify_causal_header("2/4000", None, None),
            Ok(lsn)
        );
        assert_eq!(
            parse_and_verify_causal_header("garbage", None, Some(100)),
            Err(CausalTokenError::MalformedLsn)
        );
    }

    #[test]
    fn resume_token_roundtrip_and_tamper_rejection() {
        let tok = ResumeToken::new(0x16B_3748, "appdb".into());
        let signed = tok.encode(Some("fleet-secret"));
        assert!(signed.starts_with("ht1."));
        let decoded = ResumeToken::decode_and_verify(&signed, Some("fleet-secret")).unwrap();
        assert_eq!(decoded.min_lsn, 0x16B_3748);
        assert_eq!(decoded.db, "appdb");

        // Wrong secret or tampered character must fail closed.
        assert_eq!(
            ResumeToken::decode_and_verify(&signed, Some("wrong-secret")),
            Err(CausalTokenError::InvalidSignature)
        );
        let mut tampered = signed.into_bytes();
        let last = tampered.len() - 1;
        tampered[last] = if tampered[last] == b'a' { b'b' } else { b'a' };
        let tampered = String::from_utf8(tampered).unwrap();
        assert_eq!(
            ResumeToken::decode_and_verify(&tampered, Some("fleet-secret")),
            Err(CausalTokenError::InvalidSignature)
        );
    }
}
