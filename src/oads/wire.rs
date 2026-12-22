//! PostgreSQL wire-frame helpers and synthetic response types for OADS hooks.

use bytes::{BufMut, BytesMut};
use serde_json::{json, Value};

use crate::protocol::{Message, MessageType};

/// Column descriptor for a synthetic result set returned by an OADS hook.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OadsColumnDef {
    pub name: String,
    pub type_oid: u32,
}

impl OadsColumnDef {
    /// Text column (`TEXTOID = 25`).
    pub fn text(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            type_oid: 25,
        }
    }

    /// 64-bit integer column (`INT8OID = 20`).
    pub fn int8(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            type_oid: 20,
        }
    }

    /// Boolean column (`BOOLOID = 16`).
    pub fn bool(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            type_oid: 16,
        }
    }

    /// JSON column (`JSONOID = 114`).
    pub fn json(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            type_oid: 114,
        }
    }
}

/// Column metadata parsed from a backend `RowDescription` (`'T'`) frame.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OadsColumnMeta {
    pub name: String,
    pub table_oid: i32,
    pub column_attr: i16,
    pub type_oid: u32,
    pub format_code: i16,
}

/// Synthetic result set returned directly by an OADS hook without contacting a backend.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OadsSyntheticResult {
    pub columns: Vec<OadsColumnDef>,
    pub rows: Vec<Vec<Option<String>>>,
    pub command_tag: String,
    pub extra_headers: Vec<(String, String)>,
}

impl OadsSyntheticResult {
    /// Build a single-column text synthetic response (for `SHOW`, notices, or JSON payloads).
    pub fn single_text(
        col_name: impl Into<String>,
        value: impl Into<String>,
        command_tag: impl Into<String>,
    ) -> Self {
        Self {
            columns: vec![OadsColumnDef::text(col_name)],
            rows: vec![vec![Some(value.into())]],
            command_tag: command_tag.into(),
            extra_headers: Vec::new(),
        }
    }

    /// Build a command-only synthetic response with no rows (`CommandComplete` + `ReadyForQuery`).
    pub fn command(command_tag: impl Into<String>) -> Self {
        Self {
            columns: Vec::new(),
            rows: Vec::new(),
            command_tag: command_tag.into(),
            extra_headers: Vec::new(),
        }
    }

    /// Attach an HTTP/MCP response header to this synthetic result.
    pub fn with_header(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.extra_headers.push((key.into(), value.into()));
        self
    }

    /// Encode this result as PostgreSQL simple-query wire frames ending in `ReadyForQuery`.
    pub fn encode_pg_wire(&self, rfq_status: u8) -> Vec<u8> {
        let mut out = Vec::with_capacity(128);
        self.push_body_frames(&mut out, !self.columns.is_empty());
        out.extend_from_slice(&[b'Z', 0, 0, 0, 5, rfq_status]);
        out
    }

    /// Encode this result as an extended-protocol cycle reply ending in `ReadyForQuery`.
    pub fn encode_pg_extended_reply(
        &self,
        include_parse_complete: bool,
        include_describe_stmt: bool,
        include_bind_complete: bool,
        include_describe_portal: bool,
        include_execute: bool,
        rfq_status: u8,
    ) -> Vec<u8> {
        let mut out = Vec::with_capacity(160);
        if include_parse_complete {
            out.extend_from_slice(&[b'1', 0, 0, 0, 4]);
        }
        if include_describe_stmt {
            // ParameterDescription with 0 parameters.
            out.extend_from_slice(&[b't', 0, 0, 0, 6, 0, 0]);
            self.push_describe_frame(&mut out);
        }
        if include_bind_complete {
            out.extend_from_slice(&[b'2', 0, 0, 0, 4]);
        }
        if include_describe_portal {
            self.push_describe_frame(&mut out);
        }
        if include_execute {
            self.push_body_frames(&mut out, false);
        }
        out.extend_from_slice(&[b'Z', 0, 0, 0, 5, rfq_status]);
        out
    }

    fn push_describe_frame(&self, out: &mut Vec<u8>) {
        if self.columns.is_empty() {
            // NoData ('n').
            out.extend_from_slice(&[b'n', 0, 0, 0, 4]);
        } else {
            self.push_row_description(out);
        }
    }

    fn push_row_description(&self, out: &mut Vec<u8>) {
        let mut rd = BytesMut::new();
        rd.put_u16(self.columns.len() as u16);
        for col in &self.columns {
            rd.extend_from_slice(col.name.as_bytes());
            rd.put_u8(0);
            rd.put_i32(0); // table OID
            rd.put_i16(0); // column attr
            rd.put_u32(col.type_oid);
            rd.put_i16(match col.type_oid {
                16 => 1,
                20 => 8,
                _ => -1,
            });
            rd.put_i32(-1); // type modifier
            rd.put_i16(0); // text format
        }
        out.extend_from_slice(&Message::new(MessageType::RowDescription, rd).encode());
    }

    fn push_body_frames(&self, out: &mut Vec<u8>, include_row_desc: bool) {
        if include_row_desc {
            self.push_row_description(out);
        }
        for row in &self.rows {
            let mut dr = BytesMut::new();
            dr.put_u16(row.len() as u16);
            for cell in row {
                match cell {
                    None => dr.put_i32(-1),
                    Some(v) => {
                        dr.put_i32(v.len() as i32);
                        dr.extend_from_slice(v.as_bytes());
                    }
                }
            }
            out.extend_from_slice(&Message::new(MessageType::DataRow, dr).encode());
        }
        let mut cc = BytesMut::with_capacity(self.command_tag.len() + 1);
        cc.extend_from_slice(self.command_tag.as_bytes());
        cc.put_u8(0);
        out.extend_from_slice(&Message::new(MessageType::CommandComplete, cc).encode());
    }

    /// Encode as a Neon-serverless-compatible JSON payload for `POST /sql`.
    pub fn to_http_json(&self, array_mode: bool) -> Value {
        let fields: Vec<Value> = self
            .columns
            .iter()
            .map(|c| {
                json!({
                    "name": c.name,
                    "dataTypeID": c.type_oid,
                })
            })
            .collect();
        let rows: Vec<Value> = self
            .rows
            .iter()
            .map(|row| {
                if array_mode {
                    Value::Array(
                        row.iter()
                            .map(|cell| match cell {
                                Some(v) => Value::String(v.clone()),
                                None => Value::Null,
                            })
                            .collect(),
                    )
                } else {
                    let mut map = serde_json::Map::with_capacity(self.columns.len());
                    for (idx, cell) in row.iter().enumerate() {
                        let key = self
                            .columns
                            .get(idx)
                            .map(|c| c.name.clone())
                            .unwrap_or_else(|| format!("col_{idx}"));
                        let val = match cell {
                            Some(v) => Value::String(v.clone()),
                            None => Value::Null,
                        };
                        map.insert(key, val);
                    }
                    Value::Object(map)
                }
            })
            .collect();
        json!({
            "command": self.command_tag,
            "rowCount": self.rows.len(),
            "rows": rows,
            "fields": fields,
        })
    }

    /// Render this result as readable JSON text for MCP tool responses.
    pub fn to_mcp_text(&self) -> String {
        if self.columns.is_empty() && self.rows.is_empty() {
            return self.command_tag.clone();
        }
        serde_json::to_string(&self.to_http_json(false))
            .unwrap_or_else(|_| self.command_tag.clone())
    }
}

/// Structured refusal returned by any OADS hook across PG wire, HTTP `/sql`, and MCP.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OadsRefusal {
    pub sqlstate: String,
    pub message: String,
    pub detail: Option<String>,
    pub hint: Option<String>,
    pub http_status: u16,
    pub extra_headers: Vec<(String, String)>,
}

impl OadsRefusal {
    /// Construct a new refusal with explicit SQLSTATE, human message, and HTTP status.
    pub fn new(sqlstate: impl Into<String>, message: impl Into<String>, http_status: u16) -> Self {
        Self {
            sqlstate: sqlstate.into(),
            message: message.into(),
            detail: None,
            hint: None,
            http_status,
            extra_headers: Vec::new(),
        }
    }

    /// Attach PostgreSQL `DETAIL` text.
    pub fn with_detail(mut self, detail: impl Into<String>) -> Self {
        self.detail = Some(detail.into());
        self
    }

    /// Attach PostgreSQL `HINT` text.
    pub fn with_hint(mut self, hint: impl Into<String>) -> Self {
        self.hint = Some(hint.into());
        self
    }

    /// Attach an HTTP/MCP response header to this refusal.
    pub fn with_header(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.extra_headers.push((key.into(), value.into()));
        self
    }

    /// Encode this refusal as a PostgreSQL `ErrorResponse` (`'E'`) frame, optionally followed
    /// by a `ReadyForQuery` (`'Z'`) frame.
    pub fn encode_pg_error(&self, severity: &str, rfq_status: Option<u8>) -> Vec<u8> {
        let mut payload = BytesMut::with_capacity(96 + self.message.len());
        let push_field = |buf: &mut BytesMut, tag: u8, val: &str| {
            buf.put_u8(tag);
            buf.extend_from_slice(val.as_bytes());
            buf.put_u8(0);
        };
        push_field(&mut payload, b'S', severity);
        push_field(&mut payload, b'V', severity);
        push_field(&mut payload, b'C', &self.sqlstate);
        push_field(&mut payload, b'M', &self.message);
        if let Some(detail) = self.detail.as_deref() {
            push_field(&mut payload, b'D', detail);
        }
        if let Some(hint) = self.hint.as_deref() {
            push_field(&mut payload, b'H', hint);
        }
        payload.put_u8(0);
        let mut out = Message::new(MessageType::ErrorResponse, payload)
            .encode()
            .to_vec();
        if let Some(status) = rfq_status {
            out.extend_from_slice(&[b'Z', 0, 0, 0, 5, status]);
        }
        out
    }

    /// Render a structured JSON error body for HTTP `/sql`.
    pub fn to_http_json(&self) -> Value {
        json!({
            "error": self.message,
            "sqlstate": self.sqlstate,
            "detail": self.detail,
            "hint": self.hint,
        })
    }
}

/// Parse a complete backend PostgreSQL `RowDescription` (`'T'`) frame.
pub fn parse_row_description(frame: &[u8]) -> Option<Vec<OadsColumnMeta>> {
    if frame.first() != Some(&b'T') || frame.len() < 7 {
        return None;
    }
    let count = u16::from_be_bytes([frame[5], frame[6]]) as usize;
    let mut pos = 7usize;
    let mut cols = Vec::with_capacity(count);
    for _ in 0..count {
        let nul = frame.get(pos..)?.iter().position(|&b| b == 0)?;
        let name = std::str::from_utf8(&frame[pos..pos + nul])
            .ok()?
            .to_string();
        pos += nul + 1;
        if pos + 18 > frame.len() {
            return None;
        }
        let table_oid =
            i32::from_be_bytes([frame[pos], frame[pos + 1], frame[pos + 2], frame[pos + 3]]);
        let column_attr = i16::from_be_bytes([frame[pos + 4], frame[pos + 5]]);
        let type_oid = u32::from_be_bytes([
            frame[pos + 6],
            frame[pos + 7],
            frame[pos + 8],
            frame[pos + 9],
        ]);
        let format_code = i16::from_be_bytes([frame[pos + 16], frame[pos + 17]]);
        pos += 18;
        cols.push(OadsColumnMeta {
            name,
            table_oid,
            column_attr,
            type_oid,
            format_code,
        });
    }
    Some(cols)
}

/// Parse a complete backend PostgreSQL `DataRow` (`'D'`) frame into owned field bytes.
pub fn parse_data_row(frame: &[u8]) -> Option<Vec<Option<Vec<u8>>>> {
    if frame.first() != Some(&b'D') || frame.len() < 7 {
        return None;
    }
    let count = u16::from_be_bytes([frame[5], frame[6]]) as usize;
    let mut pos = 7usize;
    let mut fields = Vec::with_capacity(count);
    for _ in 0..count {
        if pos + 4 > frame.len() {
            return None;
        }
        let len = i32::from_be_bytes([frame[pos], frame[pos + 1], frame[pos + 2], frame[pos + 3]]);
        pos += 4;
        if len < 0 {
            fields.push(None);
        } else {
            let ulen = len as usize;
            let slice = frame.get(pos..pos.checked_add(ulen)?)?;
            fields.push(Some(slice.to_vec()));
            pos += ulen;
        }
    }
    Some(fields)
}

/// Encode row field bytes back into a PostgreSQL `DataRow` (`'D'`) wire frame.
pub fn encode_data_row(fields: &[Option<Vec<u8>>]) -> Vec<u8> {
    let payload_len = 2 + fields
        .iter()
        .map(|f| 4 + f.as_ref().map_or(0, Vec::len))
        .sum::<usize>();
    let mut out = Vec::with_capacity(5 + payload_len);
    out.push(b'D');
    out.extend_from_slice(&((payload_len + 4) as u32).to_be_bytes());
    out.extend_from_slice(&(fields.len() as u16).to_be_bytes());
    for field in fields {
        match field {
            None => out.extend_from_slice(&(-1i32).to_be_bytes()),
            Some(bytes) => {
                out.extend_from_slice(&(bytes.len() as i32).to_be_bytes());
                out.extend_from_slice(bytes);
            }
        }
    }
    out
}

/// Parse a complete PostgreSQL `CommandComplete` (`'C'`) frame into `(tag, row_count)`.
pub fn parse_command_complete_tag(frame: &[u8]) -> Option<(String, u64)> {
    if frame.first() != Some(&b'C') || frame.len() < 6 {
        return None;
    }
    let body = frame.get(5..)?;
    let end = body.iter().position(|&b| b == 0).unwrap_or(body.len());
    let tag = std::str::from_utf8(&body[..end]).ok()?.to_string();
    let count = tag
        .rsplit(' ')
        .next()
        .and_then(|s| s.parse::<u64>().ok())
        .unwrap_or(0);
    Some((tag, count))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn roundtrip_data_row_and_row_description() {
        let synth = OadsSyntheticResult {
            columns: vec![OadsColumnDef::text("id"), OadsColumnDef::text("email")],
            rows: vec![vec![Some("1".into()), None]],
            command_tag: "SELECT 1".into(),
            extra_headers: Vec::new(),
        };
        let wire = synth.encode_pg_wire(b'I');
        let rd_len = u32::from_be_bytes([wire[1], wire[2], wire[3], wire[4]]) as usize;
        let cols = parse_row_description(&wire[..1 + rd_len]).expect("row desc");
        assert_eq!(cols.len(), 2);
        assert_eq!(cols[0].name, "id");
        assert_eq!(cols[1].name, "email");

        let dr_start = 1 + rd_len;
        let dr_len = u32::from_be_bytes([
            wire[dr_start + 1],
            wire[dr_start + 2],
            wire[dr_start + 3],
            wire[dr_start + 4],
        ]) as usize;
        let dr_frame = &wire[dr_start..dr_start + 1 + dr_len];
        let parsed = parse_data_row(dr_frame).expect("data row");
        assert_eq!(parsed, vec![Some(b"1".to_vec()), None]);
        assert_eq!(encode_data_row(&parsed), dr_frame);

        let cc_start = dr_start + 1 + dr_len;
        let cc_len = u32::from_be_bytes([
            wire[cc_start + 1],
            wire[cc_start + 2],
            wire[cc_start + 3],
            wire[cc_start + 4],
        ]) as usize;
        assert_eq!(
            parse_command_complete_tag(&wire[cc_start..cc_start + 1 + cc_len]),
            Some(("SELECT 1".to_string(), 1))
        );
    }
}
