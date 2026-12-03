//! Identity and L1/L2/edge key derivation for extended-protocol read batches
//! (`PX-P06`, `[cache] extended_protocol`).
//!
//! Recognises the two cacheable extended-protocol batch shapes ended by `Sync`
//! outside an explicit transaction:
//! 1. Held unnamed `Parse` + `Bind` (unnamed portal) + optional `Describe('P', "")`
//!    + `Execute("", 0)` + `Sync`.
//! 2. `Bind` of a previously registered named statement (unnamed portal) +
//!    optional `Describe('P', "")` + `Execute("", 0)` + `Sync`.
//!
//! Hashing is deferred until [`ExtendedRead::namespace`] is called so batches
//! rejected by cheap statement/hint gates pay zero SHA-256 work.

use sha2::{Digest, Sha256};
use std::collections::HashMap;

#[cfg(feature = "query-cache")]
const HEX_LUT: &[u8; 16] = b"0123456789abcdef";

fn frame<'a>(rest: &mut &'a [u8]) -> Option<(u8, &'a [u8])> {
    let (head, tail) = rest.split_first_chunk::<5>()?;
    let len = u32::from_be_bytes([head[1], head[2], head[3], head[4]]) as usize;
    let payload = tail.get(..len.checked_sub(4)?)?;
    *rest = &tail[payload.len()..];
    Some((head[0], payload))
}

fn cstring(payload: &[u8]) -> Option<(&[u8], &[u8])> {
    let end = payload.iter().position(|b| *b == 0)?;
    Some((&payload[..end], &payload[end + 1..]))
}

/// Parsed cacheable extended-protocol read batch.
pub struct ExtendedRead<'a> {
    /// Statement SQL text from the `Parse` frame.
    pub sql: &'a str,
    /// Signature of the unnamed `Parse` held ahead of the batch, or `None`
    /// when binding a named statement.
    pub unnamed_sig: Option<&'a bytes::Bytes>,
    described: bool,
    types: &'a [u8],
    bind_tail: &'a [u8],
}

impl<'a> ExtendedRead<'a> {
    /// Inspect `batch` (frames through `Sync`), `unnamed` (`(parse_msg, sig)`),
    /// and the session's named-statement `registry`, returning `Some` iff the
    /// batch has one of the two cacheable read shapes.
    pub fn of(
        batch: &'a [u8],
        unnamed: Option<&'a (bytes::Bytes, bytes::Bytes)>,
        registry: &'a HashMap<String, bytes::Bytes>,
    ) -> Option<Self> {
        let mut rest = batch;
        let (b'B', bind) = frame(&mut rest)? else {
            return None;
        };
        let (portal, bind) = cstring(bind)?;
        let (statement, bind_tail) = cstring(bind)?;
        if !portal.is_empty() {
            return None;
        }
        let parse: &[u8] = match unnamed {
            Some((parse, _)) if statement.is_empty() => &parse[..],
            None if !statement.is_empty() => {
                &registry.get(std::str::from_utf8(statement).ok()?)?[..]
            }
            _ => return None,
        };
        let mut next = frame(&mut rest)?;
        let described = next == (b'D', &b"P\0"[..]);
        if described {
            next = frame(&mut rest)?;
        }
        if next != (b'E', &[0, 0, 0, 0, 0][..]) {
            return None;
        }
        if frame(&mut rest)? != (b'S', &[][..]) || !rest.is_empty() {
            return None;
        }
        let (_, parse_body) = cstring(parse.get(5..)?)?;
        let (sql, types) = cstring(parse_body)?;
        let sql = std::str::from_utf8(sql).ok()?;
        Some(Self {
            sql,
            unnamed_sig: unnamed.map(|(_, sig)| sig),
            described,
            types,
            bind_tail,
        })
    }

    /// Whether the SQL template repeats across executions (a named prepared
    /// statement, or an unnamed statement with >= 1 bound parameter), making
    /// thread-local statement/normalization memos worthwhile.
    #[cfg(any(feature = "query-cache", test))]
    pub fn repeats(&self) -> bool {
        let parameters = || {
            let formats = usize::from(u16::from_be_bytes(
                self.bind_tail.get(..2)?.try_into().ok()?,
            ));
            let count = self.bind_tail.get(2 + 2 * formats..4 + 2 * formats)?;
            Some(u16::from_be_bytes(count.try_into().ok()?))
        };
        self.unnamed_sig.is_none() || parameters().is_some_and(|n| n > 0)
    }

    /// Derive the 32-byte cache namespace binding batch shape, parameter OIDs,
    /// parameter formats & values, result format codes, and backend `scope`.
    pub fn namespace(&self, scope: &[u8; 32]) -> [u8; 32] {
        let mut hash = Sha256::new();
        hash.update(b"helios-extended-read-v1");
        hash.update([
            u8::from(self.unnamed_sig.is_some()),
            u8::from(self.described),
        ]);
        hash.update((self.types.len() as u64).to_be_bytes());
        hash.update(self.types);
        hash.update((self.bind_tail.len() as u64).to_be_bytes());
        hash.update(self.bind_tail);
        hash.update(scope);
        hash.finalize().into()
    }

    /// Stack-allocated 65-byte L1 key (`b'\0'` + 64 lowercase hex digits of
    /// `SHA256("helios-extended-l1-v1" || namespace || sql)`), formatted via a
    /// direct hex LUT with zero heap allocations.
    #[cfg(feature = "query-cache")]
    pub fn l1_key_bytes(&self, namespace: &[u8; 32]) -> [u8; 65] {
        let mut hash = Sha256::new();
        hash.update(b"helios-extended-l1-v1");
        hash.update(namespace);
        hash.update(self.sql.as_bytes());
        let digest: [u8; 32] = hash.finalize().into();
        let mut out = [0u8; 65];
        out[0] = 0;
        for (i, &byte) in digest.iter().enumerate() {
            out[1 + i * 2] = HEX_LUT[(byte >> 4) as usize];
            out[1 + i * 2 + 1] = HEX_LUT[(byte & 0x0f) as usize];
        }
        out
    }

    /// Owned `String` form of [`Self::l1_key_bytes`].
    #[cfg(feature = "query-cache")]
    pub fn l1_key(&self, namespace: &[u8; 32]) -> String {
        let buf = self.l1_key_bytes(namespace);
        std::str::from_utf8(&buf)
            .expect("NUL plus ASCII hex digits is valid UTF-8")
            .to_owned()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn wire(tag: u8, payload: &[u8]) -> Vec<u8> {
        let mut frame = vec![tag];
        frame.extend_from_slice(&((payload.len() + 4) as u32).to_be_bytes());
        frame.extend_from_slice(payload);
        frame
    }

    fn parse(name: &str, sql: &str, types: &[u32]) -> bytes::Bytes {
        let mut p = name.as_bytes().to_vec();
        p.push(0);
        p.extend_from_slice(sql.as_bytes());
        p.push(0);
        p.extend_from_slice(&(types.len() as u16).to_be_bytes());
        for oid in types {
            p.extend_from_slice(&oid.to_be_bytes());
        }
        bytes::Bytes::from(wire(b'P', &p))
    }

    fn bind(portal: &str, statement: &str, format: u16, value: &[u8], result: u16) -> Vec<u8> {
        let mut p = portal.as_bytes().to_vec();
        p.push(0);
        p.extend_from_slice(statement.as_bytes());
        p.push(0);
        p.extend_from_slice(&1u16.to_be_bytes());
        p.extend_from_slice(&format.to_be_bytes());
        p.extend_from_slice(&1u16.to_be_bytes());
        p.extend_from_slice(&(value.len() as u32).to_be_bytes());
        p.extend_from_slice(value);
        p.extend_from_slice(&1u16.to_be_bytes());
        p.extend_from_slice(&result.to_be_bytes());
        wire(b'B', &p)
    }

    fn execute(portal: &str, max_rows: u32) -> Vec<u8> {
        let mut p = portal.as_bytes().to_vec();
        p.push(0);
        p.extend_from_slice(&max_rows.to_be_bytes());
        wire(b'E', &p)
    }

    fn describe(kind: u8, name: &str) -> Vec<u8> {
        let mut p = vec![kind];
        p.extend_from_slice(name.as_bytes());
        p.push(0);
        wire(b'D', &p)
    }

    fn sync() -> Vec<u8> {
        wire(b'S', &[])
    }

    const SQL: &str = "SELECT v FROM kv WHERE id = $1";

    fn held(sql: &str, types: &[u32]) -> (bytes::Bytes, bytes::Bytes) {
        let msg = parse("", sql, types);
        let sig = msg.slice(6..);
        (msg, sig)
    }

    fn registry() -> HashMap<String, bytes::Bytes> {
        HashMap::from([("s1".to_string(), parse("s1", SQL, &[23]))])
    }

    #[test]
    fn the_two_shapes_are_cacheable() {
        let unnamed = held(SQL, &[23]);
        let registry = registry();
        for described in [false, true] {
            let mut tail = Vec::new();
            if described {
                tail.extend(describe(b'P', ""));
            }
            tail.extend(execute("", 0));
            tail.extend(sync());
            let batch = [bind("", "", 0, b"7", 0), tail.clone()].concat();
            let plan = ExtendedRead::of(&batch, Some(&unnamed), &registry).expect("unnamed");
            assert_eq!(plan.sql, SQL);
            assert!(plan.repeats());
            assert_eq!(plan.unnamed_sig, Some(&unnamed.1));
            let batch = [bind("", "s1", 0, b"7", 0), tail].concat();
            let plan = ExtendedRead::of(&batch, None, &registry).expect("named");
            assert_eq!(plan.sql, SQL);
            assert!(plan.repeats());
            assert_eq!(plan.unnamed_sig, None);
        }
    }

    #[cfg(feature = "query-cache")]
    #[test]
    fn l1_key_hex_lut_matches_expected_sha256_format() {
        let registry = registry();
        let batch = [bind("", "s1", 0, b"7", 0), execute("", 0), sync()].concat();
        let read = ExtendedRead::of(&batch, None, &registry).unwrap();
        let (a, b) = (read.namespace(&[1; 32]), read.namespace(&[2; 32]));
        let key = read.l1_key(&a);
        assert_eq!(key.len(), 65);
        assert!(key.starts_with('\0'));
        assert!(key[1..]
            .bytes()
            .all(|c| c.is_ascii_digit() || (b'a'..=b'f').contains(&c)));
        assert_eq!(key.as_bytes(), &read.l1_key_bytes(&a));
        assert_ne!(key, read.l1_key(&b));
    }
}
