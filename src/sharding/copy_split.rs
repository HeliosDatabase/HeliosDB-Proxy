//! Streaming text, CSV, and binary `COPY ... FROM STDIN` splitter for sharded tables.
//!
//! Parses incoming `CopyData` chunks incrementally with bounded buffering:
//! - Text format: unescapes PostgreSQL `COPY` backslash escapes (`\t`, `\n`,
//!   `\r`, `\\`, octal, hex) for shard-key hashing while forwarding raw lines
//!   intact; treats `\N` directly as `KeyDatum::Null`.
//! - Binary format: parses the PostgreSQL binary `COPY` header
//!   (`PGCOPY\n\xff\r\n\0` + flags + extension), streams tuples
//!   (`int16 nfields` + `int32 len/-1` fields) routing each tuple by its binary
//!   shard key, and emits a valid binary `COPY` stream (header + tuples + `-1`
//!   trailer) per participating shard.
//! - Tracks per-shard row-number mappings with bounded memory so shard `COPY`
//!   errors report exact client input row numbers.

use crate::config::{KeyFamily, KeylessWritePolicy, ShardKeyColumn, TableShardClass};
use crate::sharding::extractor::{resolve_shard_for_key, BindValue};
use crate::sharding::hash::{
    normalize_decimal_text, parse_datum_for_family_with_mode, KeyDatum, ShardHashMode,
};
use crate::sharding::map::{ShardMapSnapshot, TablePlacement};
use crate::sharding::pg_binary::PgNumeric;
use crate::sharding::write_coord::{CopySplitTarget, ShardingSqlError};
use crate::sql_lex::{Piece, Pieces};
use std::collections::BTreeMap;

/// 11-byte PostgreSQL binary `COPY` file signature (`PGCOPY\n\xff\r\n\0`).
pub const PG_BINARY_COPY_SIGNATURE: &[u8; 11] = b"PGCOPY\n\xff\r\n\0";

/// 2-byte PostgreSQL binary `COPY` file trailer (`-1i16` big-endian).
pub const PG_BINARY_COPY_TRAILER: [u8; 2] = (-1i16).to_be_bytes();

/// Default per-shard write flush threshold (64 KiB) for streaming `COPY`.
pub const COPY_STREAM_FLUSH_BYTES: usize = 64 * 1024;

/// Maximum exact row-number entries retained per shard before switching to
/// `(first_row, last_row)` summary so multi-million-row streams stay bounded.
const MAX_EXACT_ROW_MAP_ENTRIES: usize = 262_144;

/// Wire format of a `COPY ... FROM STDIN` statement.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CopyFormat {
    Text,
    Binary,
    Csv,
}

/// Detect the `COPY` format (`Text`, `Binary`, or `Csv`) from a SQL statement.
pub fn parse_copy_format(sql: &str) -> CopyFormat {
    let mut words = Vec::new();
    for (_, piece) in Pieces::new(sql) {
        match piece {
            Piece::Space(_) | Piece::Comment(_) => {}
            Piece::Text(t) | Piece::Number(t) | Piece::Rest(t) => words.push(t),
            Piece::Ident(id) => words.push(id.trim_matches('"')),
            Piece::Str(_) | Piece::Dollar(_, _) => {}
        }
    }
    let mut i = 0usize;
    while i < words.len() {
        if words[i].eq_ignore_ascii_case("FORMAT") {
            if let Some(next) = words.get(i + 1) {
                if next.eq_ignore_ascii_case("BINARY") {
                    return CopyFormat::Binary;
                }
                if next.eq_ignore_ascii_case("CSV") {
                    return CopyFormat::Csv;
                }
                if next.eq_ignore_ascii_case("TEXT") {
                    return CopyFormat::Text;
                }
            }
        } else if words[i].eq_ignore_ascii_case("BINARY") {
            return CopyFormat::Binary;
        } else if words[i].eq_ignore_ascii_case("CSV") {
            return CopyFormat::Csv;
        }
        i += 1;
    }
    CopyFormat::Text
}

/// Construct the per-shard `COPY ... FROM STDIN` SQL statement for `format`.
pub fn build_shard_copy_sql(
    table: &str,
    columns: &[String],
    delimiter: char,
    format: CopyFormat,
) -> String {
    let col_list = if columns.is_empty() {
        String::new()
    } else {
        format!(" ({})", columns.join(", "))
    };
    match format {
        CopyFormat::Binary => format!("COPY {table}{col_list} FROM STDIN WITH (FORMAT binary)"),
        CopyFormat::Csv => {
            if delimiter == ',' {
                format!("COPY {table}{col_list} FROM STDIN WITH (FORMAT csv)")
            } else {
                format!(
                    "COPY {table}{col_list} FROM STDIN WITH (FORMAT csv, DELIMITER '{}')",
                    delimiter.to_string().replace('\'', "''")
                )
            }
        }
        CopyFormat::Text => {
            if delimiter == '\t' {
                format!("COPY {table}{col_list} FROM STDIN")
            } else {
                format!(
                    "COPY {table}{col_list} FROM STDIN WITH (DELIMITER '{}')",
                    delimiter.to_string().replace('\'', "''")
                )
            }
        }
    }
}

/// Build a canonical 19-byte PostgreSQL binary `COPY` header (flags = 0, ext = 0).
pub fn make_binary_copy_header() -> Vec<u8> {
    let mut hdr = Vec::with_capacity(19);
    hdr.extend_from_slice(PG_BINARY_COPY_SIGNATURE);
    hdr.extend_from_slice(&0u32.to_be_bytes());
    hdr.extend_from_slice(&0u32.to_be_bytes());
    hdr
}

/// Append one PostgreSQL binary `COPY` tuple (`int16 nfields` + fields) to `out`.
pub fn encode_binary_copy_tuple(fields: &[Option<&[u8]>], out: &mut Vec<u8>) {
    out.extend_from_slice(&(fields.len() as i16).to_be_bytes());
    for field in fields {
        match field {
            None => out.extend_from_slice(&(-1i32).to_be_bytes()),
            Some(bytes) => {
                out.extend_from_slice(&(bytes.len() as i32).to_be_bytes());
                out.extend_from_slice(bytes);
            }
        }
    }
}

/// Unescape PostgreSQL `COPY` text format backslash escapes for key hashing.
///
/// Callers must check for the `\N` NULL marker before calling this function.
pub fn unescape_copy_text_field(field: &str) -> String {
    if !field.as_bytes().contains(&b'\\') {
        return field.to_string();
    }
    let bytes = field.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0usize;
    while i < bytes.len() {
        if bytes[i] != b'\\' || i + 1 >= bytes.len() {
            out.push(bytes[i]);
            i += 1;
            continue;
        }
        i += 1;
        match bytes[i] {
            b'b' => {
                out.push(0x08);
                i += 1;
            }
            b'f' => {
                out.push(0x0C);
                i += 1;
            }
            b'n' => {
                out.push(b'\n');
                i += 1;
            }
            b'r' => {
                out.push(b'\r');
                i += 1;
            }
            b't' => {
                out.push(b'\t');
                i += 1;
            }
            b'v' => {
                out.push(0x0B);
                i += 1;
            }
            b'0'..=b'7' => {
                let mut val = 0u32;
                let mut count = 0;
                while i < bytes.len() && count < 3 && (b'0'..=b'7').contains(&bytes[i]) {
                    val = (val << 3) | u32::from(bytes[i] - b'0');
                    i += 1;
                    count += 1;
                }
                out.push((val & 0xFF) as u8);
            }
            b'x' => {
                i += 1;
                let mut val = 0u32;
                let mut count = 0;
                while i < bytes.len() && count < 2 {
                    let nib = match bytes[i] {
                        b'0'..=b'9' => Some(u32::from(bytes[i] - b'0')),
                        b'a'..=b'f' => Some(u32::from(bytes[i] - b'a' + 10)),
                        b'A'..=b'F' => Some(u32::from(bytes[i] - b'A' + 10)),
                        _ => None,
                    };
                    let Some(n) = nib else { break };
                    val = (val << 4) | n;
                    i += 1;
                    count += 1;
                }
                if count > 0 {
                    out.push((val & 0xFF) as u8);
                } else {
                    out.push(b'x');
                }
            }
            other => {
                out.push(other);
                i += 1;
            }
        }
    }
    String::from_utf8(out).unwrap_or_else(|e| String::from_utf8_lossy(e.as_bytes()).into_owned())
}

/// Split one CSV row into `(unquoted_value, was_quoted)` fields respecting `"` quotes and `""` escapes.
pub fn split_csv_fields(line: &str, delimiter: char) -> Vec<(String, bool)> {
    let mut fields = Vec::new();
    let mut chars = line.chars().peekable();
    loop {
        if chars.peek() == Some(&'"') {
            chars.next();
            let mut val = String::new();
            while let Some(ch) = chars.next() {
                if ch == '"' {
                    if chars.peek() == Some(&'"') {
                        chars.next();
                        val.push('"');
                    } else {
                        break;
                    }
                } else {
                    val.push(ch);
                }
            }
            fields.push((val, true));
            match chars.next() {
                Some(c) if c == delimiter => continue,
                _ => break,
            }
        } else {
            let mut val = String::new();
            let mut more = false;
            for ch in chars.by_ref() {
                if ch == delimiter {
                    more = true;
                    break;
                }
                val.push(ch);
            }
            fields.push((val, false));
            if !more {
                break;
            }
        }
    }
    fields
}

/// Decode one binary `COPY` shard-key column value into a [`KeyDatum`] and optional text raw.
pub fn decode_binary_key_datum(
    family: KeyFamily,
    raw: &[u8],
    hash_mode: ShardHashMode,
    row_num: usize,
) -> Result<(KeyDatum, Option<String>), ShardingSqlError> {
    if family == KeyFamily::Numeric {
        let num = PgNumeric::decode_binary(raw).ok_or_else(|| {
            (
                "22P04",
                format!("COPY input row {row_num}: invalid binary numeric key"),
            )
        })?;
        let text = num.to_string();
        let norm = normalize_decimal_text(&text)
            .map_err(|e| (e.sqlstate(), format!("COPY input row {row_num}: {e}")))?;
        return Ok((KeyDatum::Numeric(norm.clone()), Some(norm)));
    }

    let bv = BindValue::Binary {
        oid: None,
        bytes: raw.to_vec(),
    };
    let datum = bv
        .to_datum_with_mode(family, hash_mode)
        .map_err(|e| ("22P04", format!("COPY input row {row_num}: {e}")))?;
    let raw_str = match &datum {
        KeyDatum::Null => None,
        KeyDatum::Text { value, .. } => Some(value.clone()),
        other => Some(other.to_string()),
    };
    Ok((datum, raw_str))
}

/// Bounded row-number table for one shard leg of a streaming `COPY`.
#[derive(Debug, Clone, Default)]
pub struct ShardRowMap {
    first_row: Option<usize>,
    last_row: usize,
    total_rows: usize,
    exact: Vec<u32>,
    capped: bool,
}

impl ShardRowMap {
    pub fn record(&mut self, client_row_1based: usize) {
        if self.first_row.is_none() {
            self.first_row = Some(client_row_1based);
        }
        self.last_row = client_row_1based;
        self.total_rows += 1;
        if !self.capped {
            if self.exact.len() < MAX_EXACT_ROW_MAP_ENTRIES {
                if let Ok(r32) = u32::try_from(client_row_1based) {
                    self.exact.push(r32);
                } else {
                    self.capped = true;
                    self.exact.clear();
                }
            } else {
                self.capped = true;
                self.exact.clear();
            }
        }
    }

    /// Map a 1-based line/row number reported by a shard back to the client's
    /// 1-based input row number, falling back to `first_row` if unavailable.
    pub fn resolve_client_row(&self, shard_line_1based: Option<usize>) -> (usize, bool) {
        if let Some(line) = shard_line_1based {
            if !self.capped {
                if let Some(&client_row) = line.checked_sub(1).and_then(|idx| self.exact.get(idx)) {
                    return (client_row as usize, true);
                }
            }
        }
        (self.first_row.unwrap_or(1), false)
    }

    pub fn count(&self) -> usize {
        self.total_rows
    }
}

/// Extract a 1-based COPY line number from PostgreSQL's `ErrorResponse` `'W'` (Where) field
/// (e.g. `"COPY items, line 42, column amt: ..."` -> `Some(42)`).
pub fn extract_copy_error_line(where_field: &str) -> Option<usize> {
    let lower = where_field.to_ascii_lowercase();
    let idx = lower.find("line ")?;
    let rest = &where_field[idx + 5..];
    let digits: String = rest.chars().take_while(|c| c.is_ascii_digit()).collect();
    if digits.is_empty() {
        None
    } else {
        digits.parse().ok()
    }
}

/// One routed row emitted by [`StreamingCopySplitter`].
#[derive(Debug)]
pub struct RoutedCopyRow<'a> {
    pub shard_idx: usize,
    pub client_row_num: usize,
    /// Raw wire bytes to forward to `shard_idx`:
    /// - For text/CSV: raw line ending in `\n`.
    /// - For binary: raw tuple bytes (`int16 nfields` + fields).
    pub raw_bytes: &'a [u8],
}

/// Incremental bounded-memory splitter for text, CSV, and binary `COPY ... FROM STDIN`.
#[derive(Debug)]
pub struct StreamingCopySplitter {
    format: CopyFormat,
    delimiter: char,
    has_header: bool,
    header_skipped: bool,
    binary_header: Option<Vec<u8>>,
    binary_trailer_seen: bool,
    pending: Vec<u8>,
    row_num: usize,
    policy: TablePlacement,
    key_col_indices: Vec<usize>,
    session_tenant: Option<String>,
    hash_mode: ShardHashMode,
    max_pending_bytes: usize,
}

/// Configuration parameters for [`StreamingCopySplitter::new`].
#[derive(Debug, Clone)]
pub struct StreamingCopyConfig {
    pub format: CopyFormat,
    pub delimiter: char,
    pub has_header: bool,
    pub table_name: String,
    pub key_columns: Vec<ShardKeyColumn>,
    pub key_col_indices: Vec<usize>,
    pub function: crate::config::ShardFunction,
    pub session_tenant: Option<String>,
    pub hash_mode: ShardHashMode,
    pub max_pending_bytes: usize,
}

impl StreamingCopySplitter {
    pub fn new(cfg: StreamingCopyConfig) -> Self {
        let policy = TablePlacement {
            name: cfg.table_name,
            class: TableShardClass::Sharded,
            key_columns: cfg.key_columns,
            columns: Vec::new(),
            function: cfg.function,
            keyless_write: KeylessWritePolicy::Refuse,
            colocation_group: None,
            residency_column: None,
        };
        Self {
            format: cfg.format,
            delimiter: cfg.delimiter,
            has_header: cfg.has_header,
            header_skipped: false,
            binary_header: None,
            binary_trailer_seen: false,
            pending: Vec::new(),
            row_num: 0,
            policy,
            key_col_indices: cfg.key_col_indices,
            session_tenant: cfg.session_tenant,
            hash_mode: cfg.hash_mode,
            max_pending_bytes: cfg.max_pending_bytes.max(1024 * 1024),
        }
    }

    pub fn format(&self) -> CopyFormat {
        self.format
    }

    /// The exact binary `COPY` header parsed from the client stream (available once
    /// the first tuple is emitted for [`CopyFormat::Binary`]).
    pub fn binary_header(&self) -> Option<&[u8]> {
        self.binary_header.as_deref()
    }

    /// Number of complete rows routed so far.
    pub fn rows_routed(&self) -> usize {
        self.row_num
    }

    /// Feed a `CopyData` payload chunk and invoke `on_row` for every complete row decoded.
    pub fn feed_chunk<F>(
        &mut self,
        chunk: &[u8],
        snap: &ShardMapSnapshot,
        mut on_row: F,
    ) -> Result<(), ShardingSqlError>
    where
        F: FnMut(RoutedCopyRow<'_>) -> Result<(), ShardingSqlError>,
    {
        if chunk.is_empty() {
            return Ok(());
        }
        if self.pending.len().saturating_add(chunk.len()) > self.max_pending_bytes {
            return Err((
                "53200",
                format!(
                    "COPY streaming buffer exceeded max_merge_memory_bytes ({} bytes)",
                    self.max_pending_bytes
                ),
            ));
        }
        self.pending.extend_from_slice(chunk);
        match self.format {
            CopyFormat::Binary => self.drain_binary(snap, &mut on_row),
            CopyFormat::Text | CopyFormat::Csv => self.drain_text_lines(snap, false, &mut on_row),
        }
    }

    /// Finalize the stream on `CopyDone`, validating no truncated row/tuple remains.
    pub fn finish<F>(
        &mut self,
        snap: &ShardMapSnapshot,
        mut on_row: F,
    ) -> Result<(), ShardingSqlError>
    where
        F: FnMut(RoutedCopyRow<'_>) -> Result<(), ShardingSqlError>,
    {
        match self.format {
            CopyFormat::Binary => {
                self.drain_binary(snap, &mut on_row)?;
                if self.binary_header.is_none() && self.pending.is_empty() {
                    return Ok(());
                }
                // PostgreSQL accepts binary COPY EOF on CopyDone either after the
                // `-1` trailer or cleanly at a complete tuple boundary (e.g. pgx/v5).
                // Partial tuples/headers or trailing bytes after the trailer still fail.
                if !self.pending.is_empty() {
                    return Err((
                        "22P04",
                        format!(
                            "truncated binary COPY stream after input row {}",
                            self.row_num
                        ),
                    ));
                }
                Ok(())
            }
            CopyFormat::Text | CopyFormat::Csv => self.drain_text_lines(snap, true, &mut on_row),
        }
    }

    fn drain_text_lines<F>(
        &mut self,
        snap: &ShardMapSnapshot,
        eof: bool,
        on_row: &mut F,
    ) -> Result<(), ShardingSqlError>
    where
        F: FnMut(RoutedCopyRow<'_>) -> Result<(), ShardingSqlError>,
    {
        let mut consumed = 0usize;
        while consumed < self.pending.len() {
            let rem = &self.pending[consumed..];
            let nl_pos = rem.iter().position(|&b| b == b'\n');
            let (line_bytes, next_consumed, has_nl) = match nl_pos {
                Some(pos) => (&rem[..pos], consumed + pos + 1, true),
                None if eof => (rem, self.pending.len(), false),
                None => break,
            };
            consumed = next_consumed;

            let line_no_cr = line_bytes.strip_suffix(b"\r").unwrap_or(line_bytes);
            if self.has_header && !self.header_skipped {
                self.header_skipped = true;
                continue;
            }
            if line_no_cr.is_empty() || (self.format == CopyFormat::Text && line_no_cr == b"\\.") {
                continue;
            }
            let raw_line = std::str::from_utf8(line_no_cr)
                .map_err(|e| ("22021", format!("COPY payload is not valid UTF-8: {e}")))?;

            self.row_num += 1;
            let row_num = self.row_num;
            let shard_idx = self.route_text_row(raw_line, row_num, snap)?;

            if has_nl {
                let raw_with_nl = &self.pending[consumed - line_bytes.len() - 1..consumed];
                on_row(RoutedCopyRow {
                    shard_idx,
                    client_row_num: row_num,
                    raw_bytes: raw_with_nl,
                })?;
            } else {
                let mut owned = Vec::with_capacity(line_bytes.len() + 1);
                owned.extend_from_slice(line_bytes);
                owned.push(b'\n');
                on_row(RoutedCopyRow {
                    shard_idx,
                    client_row_num: row_num,
                    raw_bytes: &owned,
                })?;
            }
        }
        if consumed > 0 {
            self.pending.drain(0..consumed);
        }
        Ok(())
    }

    fn route_text_row(
        &self,
        raw_line: &str,
        row_num: usize,
        snap: &ShardMapSnapshot,
    ) -> Result<usize, ShardingSqlError> {
        let mut datums = Vec::with_capacity(self.policy.key_columns.len());
        let mut raws = Vec::with_capacity(self.policy.key_columns.len());

        if self.format == CopyFormat::Csv {
            let fields = split_csv_fields(raw_line, self.delimiter);
            for (k_i, kc) in self.policy.key_columns.iter().enumerate() {
                let f_idx = self.key_col_indices.get(k_i).copied().unwrap_or(k_i);
                let (val, quoted) = fields.get(f_idx).ok_or_else(|| {
                    (
                        "22P04",
                        format!(
                            "COPY input row {row_num} missing shard key column {:?} (column index {f_idx})",
                            kc.name
                        ),
                    )
                })?;
                if !*quoted && val.is_empty() {
                    datums.push(KeyDatum::Null);
                    raws.push(None);
                    continue;
                }
                let d = parse_datum_for_family_with_mode(kc.family, val, self.hash_mode)
                    .map_err(|e| (e.sqlstate(), format!("COPY input row {row_num}: {e}")))?;
                datums.push(d);
                raws.push(Some(val.clone()));
            }
        } else {
            let fields: Vec<&str> = raw_line.split(self.delimiter).collect();
            for (k_i, kc) in self.policy.key_columns.iter().enumerate() {
                let f_idx = self.key_col_indices.get(k_i).copied().unwrap_or(k_i);
                let field = fields.get(f_idx).copied().ok_or_else(|| {
                    (
                        "22P04",
                        format!(
                            "COPY input row {row_num} missing shard key column {:?} (column index {f_idx})",
                            kc.name
                        ),
                    )
                })?;
                if field == "\\N" {
                    datums.push(KeyDatum::Null);
                    raws.push(None);
                    continue;
                }
                let unescaped = unescape_copy_text_field(field);
                let clean = unescaped.as_str();
                let d = parse_datum_for_family_with_mode(kc.family, clean, self.hash_mode)
                    .map_err(|e| (e.sqlstate(), format!("COPY input row {row_num}: {e}")))?;
                datums.push(d);
                raws.push(Some(clean.to_string()));
            }
        }

        let (shard_idx, _slot) = resolve_shard_for_key(
            &self.policy,
            &datums,
            &raws,
            &self.policy.name,
            snap,
            self.session_tenant.as_deref(),
        )
        .map_err(|(c, m)| (c, format!("COPY input row {row_num}: {m}")))?;
        Ok(shard_idx)
    }

    fn drain_binary<F>(
        &mut self,
        snap: &ShardMapSnapshot,
        on_row: &mut F,
    ) -> Result<(), ShardingSqlError>
    where
        F: FnMut(RoutedCopyRow<'_>) -> Result<(), ShardingSqlError>,
    {
        // Step 1: Parse 19-byte + ext_len PostgreSQL binary COPY header.
        if self.binary_header.is_none() {
            if self.pending.len() < 19 {
                return Ok(());
            }
            if &self.pending[..11] != PG_BINARY_COPY_SIGNATURE {
                return Err((
                    "22P04",
                    "COPY binary header signature mismatch (expected PGCOPY\\n\\xff\\r\\n\\0)"
                        .to_string(),
                ));
            }
            let flags = u32::from_be_bytes(self.pending[11..15].try_into().unwrap());
            // Critical flags occupy bits 16..=31; PostgreSQL requires rejecting unknown critical flags.
            if (flags & 0xFFFF_0000) != 0 {
                return Err((
                    "0A000",
                    format!("COPY binary critical flags 0x{flags:08x} are not supported"),
                ));
            }
            let ext_len = u32::from_be_bytes(self.pending[15..19].try_into().unwrap()) as usize;
            let header_len = 19usize.checked_add(ext_len).ok_or_else(|| {
                (
                    "22P04",
                    "COPY binary header extension length overflow".to_string(),
                )
            })?;
            if header_len > self.max_pending_bytes {
                return Err((
                    "53200",
                    format!(
                        "COPY binary header ({header_len} bytes) exceeded max_merge_memory_bytes"
                    ),
                ));
            }
            if self.pending.len() < header_len {
                return Ok(());
            }
            self.binary_header = Some(self.pending[..header_len].to_vec());
            self.pending.drain(0..header_len);
        }

        // Step 2: Drain all complete tuples.
        let mut consumed = 0usize;
        while !self.binary_trailer_seen && consumed + 2 <= self.pending.len() {
            let rem = &self.pending[consumed..];
            let nfields = i16::from_be_bytes([rem[0], rem[1]]);
            if nfields == -1 {
                self.binary_trailer_seen = true;
                consumed += 2;
                break;
            }
            if nfields < -1 {
                return Err((
                    "22P04",
                    format!(
                        "COPY binary input row {}: invalid field count {nfields}",
                        self.row_num + 1
                    ),
                ));
            }
            let nf = nfields as usize;
            let mut pos = 2usize;
            let mut field_spans: Vec<Option<(usize, usize)>> = Vec::with_capacity(nf);
            let mut complete = true;
            for _ in 0..nf {
                if pos + 4 > rem.len() {
                    complete = false;
                    break;
                }
                let flen = i32::from_be_bytes([rem[pos], rem[pos + 1], rem[pos + 2], rem[pos + 3]]);
                pos += 4;
                if flen == -1 {
                    field_spans.push(None);
                } else if flen < -1 {
                    return Err((
                        "22P04",
                        format!(
                            "COPY binary input row {}: invalid field length {flen}",
                            self.row_num + 1
                        ),
                    ));
                } else {
                    let fl = flen as usize;
                    let end = pos.checked_add(fl).ok_or_else(|| {
                        (
                            "22P04",
                            format!(
                                "COPY binary input row {}: field length overflow",
                                self.row_num + 1
                            ),
                        )
                    })?;
                    if end > rem.len() {
                        complete = false;
                        break;
                    }
                    field_spans.push(Some((pos, end)));
                    pos = end;
                }
            }
            if !complete {
                break;
            }

            let tuple_slice = &rem[..pos];
            self.row_num += 1;
            let row_num = self.row_num;

            let mut datums = Vec::with_capacity(self.policy.key_columns.len());
            let mut raws = Vec::with_capacity(self.policy.key_columns.len());
            for (k_i, kc) in self.policy.key_columns.iter().enumerate() {
                let f_idx = self.key_col_indices.get(k_i).copied().unwrap_or(k_i);
                let span = field_spans.get(f_idx).ok_or_else(|| {
                    (
                        "22P04",
                        format!(
                            "COPY binary input row {row_num} missing shard key column {:?} (column index {f_idx})",
                            kc.name
                        ),
                    )
                })?;
                match span {
                    None => {
                        datums.push(KeyDatum::Null);
                        raws.push(None);
                    }
                    Some((s, e)) => {
                        let (datum, raw_str) = decode_binary_key_datum(
                            kc.family,
                            &tuple_slice[*s..*e],
                            self.hash_mode,
                            row_num,
                        )?;
                        datums.push(datum);
                        raws.push(raw_str);
                    }
                }
            }

            let (shard_idx, _slot) = resolve_shard_for_key(
                &self.policy,
                &datums,
                &raws,
                &self.policy.name,
                snap,
                self.session_tenant.as_deref(),
            )
            .map_err(|(c, m)| (c, format!("COPY input row {row_num}: {m}")))?;

            on_row(RoutedCopyRow {
                shard_idx,
                client_row_num: row_num,
                raw_bytes: tuple_slice,
            })?;
            consumed += pos;
        }

        if consumed > 0 {
            self.pending.drain(0..consumed);
        }
        Ok(())
    }
}

/// Complete valid PostgreSQL binary `COPY` stream for one shard (header + tuples + trailer).
#[derive(Debug, Clone)]
pub struct BinaryShardCopyStream {
    pub payload: Vec<u8>,
    pub row_numbers: Vec<usize>,
}

/// Parse a complete binary `COPY ... FROM STDIN` stream into valid per-shard
/// binary `COPY` payloads (each with header + routed tuples + `-1` trailer).
pub fn split_binary_copy_by_shard(
    data: &[u8],
    target: &CopySplitTarget<'_>,
    hash_mode: ShardHashMode,
) -> Result<BTreeMap<usize, BinaryShardCopyStream>, ShardingSqlError> {
    let mut splitter = StreamingCopySplitter::new(StreamingCopyConfig {
        format: CopyFormat::Binary,
        delimiter: target.delimiter,
        has_header: false,
        table_name: target.table_name.to_string(),
        key_columns: target.key_columns.to_vec(),
        key_col_indices: target.key_col_indices.to_vec(),
        function: target.function,
        session_tenant: target.session_tenant.map(str::to_string),
        hash_mode,
        max_pending_bytes: usize::MAX / 2,
    });
    let mut by_shard: BTreeMap<usize, BinaryShardCopyStream> = BTreeMap::new();
    let mut header_bytes: Option<Vec<u8>> = None;

    splitter.feed_chunk(data, target.snap, |row| {
        let entry = by_shard
            .entry(row.shard_idx)
            .or_insert_with(|| BinaryShardCopyStream {
                payload: Vec::new(),
                row_numbers: Vec::new(),
            });
        entry.payload.extend_from_slice(row.raw_bytes);
        entry.row_numbers.push(row.client_row_num);
        Ok(())
    })?;
    if let Some(h) = splitter.binary_header() {
        header_bytes = Some(h.to_vec());
    }
    splitter.finish(target.snap, |row| {
        let entry = by_shard
            .entry(row.shard_idx)
            .or_insert_with(|| BinaryShardCopyStream {
                payload: Vec::new(),
                row_numbers: Vec::new(),
            });
        entry.payload.extend_from_slice(row.raw_bytes);
        entry.row_numbers.push(row.client_row_num);
        Ok(())
    })?;

    let hdr = header_bytes.unwrap_or_else(make_binary_copy_header);
    for stream in by_shard.values_mut() {
        let mut full = Vec::with_capacity(hdr.len() + stream.payload.len() + 2);
        full.extend_from_slice(&hdr);
        full.extend_from_slice(&stream.payload);
        full.extend_from_slice(&PG_BINARY_COPY_TRAILER);
        stream.payload = full;
    }
    Ok(by_shard)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{
        KeyFamily, ShardFunction, ShardGroupConfig, ShardKeyColumn, ShardedTableConfig,
        ShardingConfig,
    };
    use crate::sharding::map::ShardMapSnapshot;

    fn test_snap(family: KeyFamily) -> ShardMapSnapshot {
        ShardMapSnapshot::from_config(&ShardingConfig {
            enabled: true,
            default_function: ShardFunction::HdbSlotV1,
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
                name: "items".into(),
                class: TableShardClass::Sharded,
                key_columns: vec![ShardKeyColumn {
                    name: "k".into(),
                    family,
                }],
                ..Default::default()
            }],
            ..Default::default()
        })
    }

    #[test]
    fn copy_format_and_unescape_and_csv() {
        assert_eq!(
            parse_copy_format("COPY items (id, note) FROM STDIN WITH (FORMAT binary)"),
            CopyFormat::Binary
        );
        assert_eq!(
            parse_copy_format("COPY items FROM STDIN BINARY"),
            CopyFormat::Binary
        );
        assert_eq!(
            parse_copy_format("COPY items (id, note) FROM STDIN WITH (FORMAT csv)"),
            CopyFormat::Csv
        );
        assert_eq!(
            parse_copy_format("COPY items (id, note) FROM STDIN"),
            CopyFormat::Text
        );
        assert_eq!(unescape_copy_text_field(r"k1\tz"), "k1\tz");
        assert_eq!(unescape_copy_text_field(r"a\\b\n\x41\102"), "a\\b\nAB");
        assert_eq!(
            split_csv_fields("10,\"hello, \"\"world\"\"\",", ','),
            vec![
                ("10".to_string(), false),
                ("hello, \"world\"".to_string(), true),
                (String::new(), false)
            ]
        );
        assert_eq!(
            extract_copy_error_line("COPY items, line 17, column amt: \"bad\""),
            Some(17)
        );
    }

    #[test]
    fn binary_copy_chunked_streaming_splits_int_and_numeric_keys() {
        let snap = test_snap(KeyFamily::Integer);
        let mut payload = make_binary_copy_header();
        for id in 1i32..=20 {
            let id_bytes = id.to_be_bytes();
            let note = format!("row-{id}");
            encode_binary_copy_tuple(&[Some(&id_bytes), Some(note.as_bytes())], &mut payload);
        }
        payload.extend_from_slice(&PG_BINARY_COPY_TRAILER);

        // Stream 7 bytes at a time across header/tuple/trailer boundaries.
        let mut splitter = StreamingCopySplitter::new(StreamingCopyConfig {
            format: CopyFormat::Binary,
            delimiter: '\t',
            has_header: false,
            table_name: "items".into(),
            key_columns: vec![ShardKeyColumn {
                name: "k".into(),
                family: KeyFamily::Integer,
            }],
            key_col_indices: vec![0],
            function: ShardFunction::HdbSlotV1,
            session_tenant: None,
            hash_mode: ShardHashMode::LegacyV1,
            max_pending_bytes: 1024 * 1024,
        });
        let mut shard_counts: BTreeMap<usize, usize> = BTreeMap::new();
        for chunk in payload.chunks(7) {
            splitter
                .feed_chunk(chunk, &snap, |row| {
                    *shard_counts.entry(row.shard_idx).or_insert(0) += 1;
                    Ok(())
                })
                .unwrap();
        }
        splitter.finish(&snap, |_| Ok(())).unwrap();
        assert_eq!(splitter.rows_routed(), 20);
        assert_eq!(shard_counts.values().sum::<usize>(), 20);
        assert!(
            shard_counts.len() == 2,
            "expected both shards: {shard_counts:?}"
        );

        // Verify full per-shard binary streams have valid header + tuples + trailer.
        let split = split_binary_copy_by_shard(
            &payload,
            &CopySplitTarget {
                delimiter: '\t',
                key_col_indices: &[0],
                key_columns: &[ShardKeyColumn {
                    name: "k".into(),
                    family: KeyFamily::Integer,
                }],
                table_name: "items",
                function: ShardFunction::HdbSlotV1,
                snap: &snap,
                session_tenant: None,
            },
            ShardHashMode::LegacyV1,
        )
        .unwrap();
        for stream in split.values() {
            assert!(stream.payload.starts_with(PG_BINARY_COPY_SIGNATURE));
            assert!(stream.payload.ends_with(&PG_BINARY_COPY_TRAILER));
        }

        // Numeric binary COPY key decoding.
        let num_snap = test_snap(KeyFamily::Numeric);
        let mut npayload = make_binary_copy_header();
        for s in ["10.50", "25000.0001", "-42.75"] {
            let n = PgNumeric::parse(s).unwrap();
            let mut nb = bytes::BytesMut::new();
            n.encode_binary(&mut nb);
            encode_binary_copy_tuple(&[Some(&nb)], &mut npayload);
        }
        npayload.extend_from_slice(&PG_BINARY_COPY_TRAILER);
        let nsplit = split_binary_copy_by_shard(
            &npayload,
            &CopySplitTarget {
                delimiter: '\t',
                key_col_indices: &[0],
                key_columns: &[ShardKeyColumn {
                    name: "k".into(),
                    family: KeyFamily::Numeric,
                }],
                table_name: "items",
                function: ShardFunction::HdbSlotV1,
                snap: &num_snap,
                session_tenant: None,
            },
            ShardHashMode::LegacyV1,
        )
        .unwrap();
        let total: usize = nsplit.values().map(|s| s.row_numbers.len()).sum();
        assert_eq!(total, 3);

        // pgx/v5-style binary COPY ending cleanly at a tuple boundary without `-1` trailer.
        let mut no_trailer = make_binary_copy_header();
        encode_binary_copy_tuple(&[Some(&42i32.to_be_bytes())], &mut no_trailer);
        encode_binary_copy_tuple(&[Some(&43i32.to_be_bytes())], &mut no_trailer);
        let mut nt_splitter = StreamingCopySplitter::new(StreamingCopyConfig {
            format: CopyFormat::Binary,
            delimiter: '\t',
            has_header: false,
            table_name: "items".into(),
            key_columns: vec![ShardKeyColumn {
                name: "id".into(),
                family: KeyFamily::Integer,
            }],
            key_col_indices: vec![0],
            function: ShardFunction::HdbSlotV1,
            session_tenant: None,
            hash_mode: ShardHashMode::LegacyV1,
            max_pending_bytes: 1024 * 1024,
        });
        let mut seen_nt = 0usize;
        nt_splitter
            .feed_chunk(&no_trailer, &snap, |_| {
                seen_nt += 1;
                Ok(())
            })
            .unwrap();
        nt_splitter
            .finish(&snap, |_| {
                seen_nt += 1;
                Ok(())
            })
            .unwrap();
        assert_eq!(seen_nt, 2);

        // Truncated trailing byte must still fail closed with 22P04.
        let mut trunc = no_trailer.clone();
        trunc.push(0xff);
        let mut tr_splitter = StreamingCopySplitter::new(StreamingCopyConfig {
            format: CopyFormat::Binary,
            delimiter: '\t',
            has_header: false,
            table_name: "items".into(),
            key_columns: vec![ShardKeyColumn {
                name: "id".into(),
                family: KeyFamily::Integer,
            }],
            key_col_indices: vec![0],
            function: ShardFunction::HdbSlotV1,
            session_tenant: None,
            hash_mode: ShardHashMode::LegacyV1,
            max_pending_bytes: 1024 * 1024,
        });
        tr_splitter.feed_chunk(&trunc, &snap, |_| Ok(())).unwrap();
        assert_eq!(
            tr_splitter.finish(&snap, |_| Ok(())).unwrap_err().0,
            "22P04"
        );

        // Bytes arriving after the `-1` EOF trailer must still fail closed with 22P04.
        let mut after_eof = no_trailer;
        after_eof.extend_from_slice(&PG_BINARY_COPY_TRAILER);
        after_eof.extend_from_slice(&[0, 0]);
        let mut ae_splitter = StreamingCopySplitter::new(StreamingCopyConfig {
            format: CopyFormat::Binary,
            delimiter: '\t',
            has_header: false,
            table_name: "items".into(),
            key_columns: vec![ShardKeyColumn {
                name: "id".into(),
                family: KeyFamily::Integer,
            }],
            key_col_indices: vec![0],
            function: ShardFunction::HdbSlotV1,
            session_tenant: None,
            hash_mode: ShardHashMode::LegacyV1,
            max_pending_bytes: 1024 * 1024,
        });
        ae_splitter
            .feed_chunk(&after_eof, &snap, |_| Ok(()))
            .unwrap();
        assert_eq!(
            ae_splitter.finish(&snap, |_| Ok(())).unwrap_err().0,
            "22P04"
        );
    }
}
