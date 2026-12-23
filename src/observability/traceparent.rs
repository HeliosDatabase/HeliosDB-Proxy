//! W3C Trace Context Level 1 (`traceparent`) parsing, validation, and propagation.
//!
//! Handles HTTP `traceparent` headers as well as SQL comment forms:
//! - `/*helios:traceparent=00-<trace_id>-<parent_id>-<flags>*/`
//! - `/*traceparent=00-<trace_id>-<parent_id>-<flags>*/` (and SQLCommenter single-quoted form)
//!
//! Comment extraction reuses [`crate::sql_lex`] so `traceparent` tokens inside
//! string literals, dollar-quoted blocks, or quoted identifiers are ignored.

use once_cell::sync::Lazy;
use rand::RngCore;

/// Byte marker scanned before invoking the SQL lexer.
const TRACEPARENT_MARKER: &[u8] = b"traceparent";

static TRACEPARENT_FINDER: Lazy<memchr::memmem::Finder<'static>> =
    Lazy::new(|| memchr::memmem::Finder::new(TRACEPARENT_MARKER));

/// Parsed W3C `traceparent` header value (version `00`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TraceContext {
    /// W3C trace-context version byte (currently `0x00`).
    pub version: u8,
    /// 16-byte globally unique trace identifier (guaranteed non-zero).
    pub trace_id: [u8; 16],
    /// 8-byte parent/current span identifier (guaranteed non-zero).
    pub parent_id: [u8; 8],
    /// W3C trace flags (`0x01` = sampled).
    pub trace_flags: u8,
}

impl TraceContext {
    /// Parse and validate a W3C `traceparent` value.
    ///
    /// Version `00` requires exactly `00-<32 lowercase hex>-<16 lowercase hex>-<2 lowercase hex>`.
    /// Future versions (`01`..`fe`) allow trailing `-...` segments per the W3C spec.
    /// Version `ff`, all-zero `trace_id`, and all-zero `parent_id` are rejected.
    pub fn parse(raw: &str) -> Option<Self> {
        let s = raw.trim();
        let bytes = s.as_bytes();
        if bytes.len() < 55 {
            return None;
        }
        if bytes[2] != b'-' || bytes[35] != b'-' || bytes[52] != b'-' {
            return None;
        }
        let version = decode_hex_u8(bytes[0], bytes[1])?;
        if version == 0xff {
            return None;
        }
        if version == 0x00 && bytes.len() != 55 {
            return None;
        }
        if version != 0x00 && bytes.len() > 55 && bytes[55] != b'-' {
            return None;
        }

        let mut trace_id = [0u8; 16];
        decode_hex_slice(&bytes[3..35], &mut trace_id)?;
        if trace_id.iter().all(|&b| b == 0) {
            return None;
        }

        let mut parent_id = [0u8; 8];
        decode_hex_slice(&bytes[36..52], &mut parent_id)?;
        if parent_id.iter().all(|&b| b == 0) {
            return None;
        }

        let trace_flags = decode_hex_u8(bytes[53], bytes[54])?;

        Some(Self {
            version,
            trace_id,
            parent_id,
            trace_flags,
        })
    }

    /// Generate a fresh root trace context with non-zero random IDs.
    pub fn new_root(sampled: bool) -> Self {
        let mut trace_id = [0u8; 16];
        let mut parent_id = [0u8; 8];
        let mut rng = rand::thread_rng();
        fill_non_zero(&mut rng, &mut trace_id);
        fill_non_zero(&mut rng, &mut parent_id);
        Self {
            version: 0x00,
            trace_id,
            parent_id,
            trace_flags: u8::from(sampled),
        }
    }

    /// Derive a child context preserving `trace_id` with a fresh non-zero `parent_id`.
    pub fn child(&self, sampled_override: Option<bool>) -> Self {
        let mut parent_id = [0u8; 8];
        let mut rng = rand::thread_rng();
        fill_non_zero(&mut rng, &mut parent_id);
        let trace_flags = match sampled_override {
            Some(true) => self.trace_flags | 0x01,
            Some(false) => self.trace_flags & !0x01,
            None => self.trace_flags,
        };
        Self {
            version: 0x00,
            trace_id: self.trace_id,
            parent_id,
            trace_flags,
        }
    }

    /// Whether the W3C `sampled` bit (`0x01`) is set.
    #[inline]
    pub fn is_sampled(&self) -> bool {
        (self.trace_flags & 0x01) != 0
    }

    /// Format as a canonical lowercase W3C `traceparent` header value.
    pub fn to_header_value(&self) -> String {
        format!(
            "00-{}-{}-{:02x}",
            encode_hex(&self.trace_id),
            encode_hex(&self.parent_id),
            self.trace_flags
        )
    }

    /// Extract the first valid `traceparent` value from raw HTTP header lines.
    pub fn extract_from_http_headers(headers: &[String]) -> Option<Self> {
        for line in headers {
            if let Some((name, value)) = line.split_once(':') {
                if name.trim().eq_ignore_ascii_case("traceparent") {
                    if let Some(ctx) = Self::parse(value) {
                        return Some(ctx);
                    }
                }
            }
        }
        None
    }

    /// Extract the last valid `traceparent` value from SQL comments outside
    /// string literals, dollar-quoted strings, and quoted identifiers.
    ///
    /// Supports both `/*helios:traceparent=...*/` and `/*traceparent=...*/`
    /// (with optional single quotes around the value).
    pub fn extract_from_sql(sql: &str) -> Option<Self> {
        let raw = extract_raw_from_sql(sql)?;
        Self::parse(raw)
    }
}

/// Extract the raw value of the last valid `traceparent` token inside SQL
/// comments outside literals and quoted identifiers, borrowing from `sql`.
pub fn extract_raw_from_sql(sql: &str) -> Option<&str> {
    let last = TRACEPARENT_FINDER.find_iter(sql.as_bytes()).last()?;
    if crate::sql_lex::quote_free(sql) {
        find_in_comments(crate::sql_lex::quote_free_comments(sql, last))
    } else {
        find_in_comments(crate::sql_lex::comments(sql, last))
    }
}

fn find_in_comments<'a>(comments: impl Iterator<Item = (usize, &'a str)>) -> Option<&'a str> {
    let mut found = None;
    for (_, comment) in comments {
        if let Some(val) = extract_from_comment(comment) {
            if TraceContext::parse(val).is_some() {
                found = Some(val);
            }
        }
    }
    found
}

/// Parse a `traceparent=<value>` entry from a single SQL comment string.
fn extract_from_comment(comment: &str) -> Option<&str> {
    let inner = comment
        .strip_prefix("/*")
        .and_then(|c| c.strip_suffix("*/"))
        .or_else(|| comment.strip_prefix("--"))?
        .trim();
    let body = inner.strip_prefix("helios:").unwrap_or(inner);
    let mut found = None;
    for part in body.split(',') {
        let part = part.trim();
        let Some((key, val)) = part.split_once('=') else {
            continue;
        };
        if !key.trim().eq_ignore_ascii_case("traceparent") {
            continue;
        }
        let cleaned = strip_matching_quotes(val.trim());
        if !cleaned.is_empty() {
            found = Some(cleaned);
        }
    }
    found
}

fn strip_matching_quotes(s: &str) -> &str {
    if s.len() >= 2 && s.starts_with('\'') && s.ends_with('\'') {
        &s[1..s.len() - 1]
    } else {
        s
    }
}

fn fill_non_zero(rng: &mut impl RngCore, buf: &mut [u8]) {
    loop {
        rng.fill_bytes(buf);
        if buf.iter().any(|&b| b != 0) {
            return;
        }
    }
}

/// Encode bytes as lowercase hexadecimal.
pub fn encode_hex(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        out.push(HEX[(b >> 4) as usize] as char);
        out.push(HEX[(b & 0x0f) as usize] as char);
    }
    out
}

fn decode_hex_nibble(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        _ => None,
    }
}

fn decode_hex_u8(hi: u8, lo: u8) -> Option<u8> {
    Some((decode_hex_nibble(hi)? << 4) | decode_hex_nibble(lo)?)
}

fn decode_hex_slice(src: &[u8], dst: &mut [u8]) -> Option<()> {
    if src.len() != dst.len() * 2 {
        return None;
    }
    for (i, slot) in dst.iter_mut().enumerate() {
        *slot = decode_hex_u8(src[i * 2], src[i * 2 + 1])?;
    }
    Some(())
}

#[cfg(test)]
mod tests {
    use super::*;

    const SAMPLE: &str = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";

    #[test]
    fn parses_valid_and_rejects_invalid_traceparents() {
        let ctx = TraceContext::parse(SAMPLE).expect("valid W3C traceparent");
        assert_eq!(ctx.version, 0);
        assert!(ctx.is_sampled());
        assert_eq!(ctx.to_header_value(), SAMPLE);

        // Unsampled flag.
        let unsampled =
            TraceContext::parse("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-00").unwrap();
        assert!(!unsampled.is_sampled());

        // Reject invalid versions, zero IDs, uppercase hex, bad length.
        for bad in [
            "",
            "ff-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
            "00-00000000000000000000000000000000-00f067aa0ba902b7-01",
            "00-4bf92f3577b34da6a3ce929d0e0e4736-0000000000000000-01",
            "00-4BF92F3577B34DA6A3CE929D0E0E4736-00f067aa0ba902b7-01",
            "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01-extra",
            "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7",
        ] {
            assert!(TraceContext::parse(bad).is_none(), "expected reject: {bad}");
        }

        // Future version with trailing segment is accepted per W3C spec.
        assert!(TraceContext::parse(
            "01-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01-vendor"
        )
        .is_some());
    }

    #[test]
    fn child_preserves_trace_id_and_rotates_parent_id() {
        let parent = TraceContext::parse(SAMPLE).unwrap();
        let child = parent.child(None);
        assert_eq!(child.trace_id, parent.trace_id);
        assert_ne!(child.parent_id, parent.parent_id);
        assert!(child.is_sampled());
    }

    #[test]
    fn extracts_from_http_headers_case_insensitively() {
        let headers = vec![
            "Host: 127.0.0.1".to_string(),
            format!("TraceParent:  {SAMPLE}  "),
        ];
        assert_eq!(
            TraceContext::extract_from_http_headers(&headers).map(|c| c.to_header_value()),
            Some(SAMPLE.to_string())
        );
    }

    #[test]
    fn extracts_from_sql_comments_and_ignores_literals() {
        assert_eq!(
            TraceContext::extract_from_sql(&format!("/*helios:traceparent={SAMPLE}*/ SELECT 1"))
                .map(|c| c.to_header_value()),
            Some(SAMPLE.to_string())
        );
        assert_eq!(
            TraceContext::extract_from_sql(&format!(
                "/*helios:route=standby,traceparent={SAMPLE}*/ SELECT 1"
            ))
            .map(|c| c.to_header_value()),
            Some(SAMPLE.to_string())
        );
        assert_eq!(
            TraceContext::extract_from_sql(&format!("/*traceparent='{SAMPLE}'*/ SELECT 1"))
                .map(|c| c.to_header_value()),
            Some(SAMPLE.to_string())
        );
        assert_eq!(
            TraceContext::extract_from_sql(&format!("SELECT '/*traceparent={SAMPLE}*/'")),
            None
        );
        assert_eq!(
            TraceContext::extract_from_sql(&format!("SELECT '/*helios:traceparent={SAMPLE}*/'")),
            None
        );
    }
}
