//! PostgreSQL protocol 3.0 frames, as many of them as the scripts need, for
//! both sides of the proxy.

use std::io;

use tokio::io::{AsyncRead, AsyncReadExt};

/// Longest frame accepted. The scripts stay far below it, so a larger length
/// means that the stream lost its framing.
const MAX_FRAME_BYTES: usize = 1 << 20;

/// Startup code of a CancelRequest.
pub const CANCEL_REQUEST: u32 = 80_877_102;
/// Startup code of protocol 3.0.
const PROTOCOL_3_0: u32 = 196_608;
/// Type of the only column, `int4`.
const INT4_OID: u32 = 23;

/// Where a session stands between two requests.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Block {
    /// Outside a transaction block.
    #[default]
    Idle,
    /// Inside one.
    Open,
    /// Inside one that failed: only its end is accepted.
    Failed,
}

impl Block {
    /// The status byte of ReadyForQuery.
    pub fn status(self) -> u8 {
        match self {
            Block::Idle => b'I',
            Block::Open => b'T',
            Block::Failed => b'E',
        }
    }
}

// ---- reading ---------------------------------------------------------------

/// The next frame (tag and body), or `None` when the peer closed between two
/// frames. A close inside a frame is `UnexpectedEof`.
pub async fn read_frame<R: AsyncRead + Unpin>(from: &mut R) -> io::Result<Option<(u8, Vec<u8>)>> {
    let mut tag = [0u8; 1];
    if from.read(&mut tag).await? == 0 {
        return Ok(None);
    }
    let body = read_body(from).await?;
    Ok(Some((tag[0], body)))
}

/// The next untagged message of a login: its code and the rest of its body.
/// `None` when the peer closed.
pub async fn read_startup<R: AsyncRead + Unpin>(
    from: &mut R,
) -> io::Result<Option<(u32, Vec<u8>)>> {
    let body = match read_body(from).await {
        Ok(body) => body,
        Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => return Ok(None),
        Err(e) => return Err(e),
    };
    let Some(code) = body.first_chunk::<4>() else {
        return Err(bad_length());
    };
    let code = u32::from_be_bytes(*code);
    Ok(Some((code, body[4..].to_vec())))
}

async fn read_body<R: AsyncRead + Unpin>(from: &mut R) -> io::Result<Vec<u8>> {
    let mut len = [0u8; 4];
    from.read_exact(&mut len).await?;
    let len = u32::from_be_bytes(len) as usize;
    if !(4..=MAX_FRAME_BYTES).contains(&len) {
        return Err(bad_length());
    }
    let mut body = vec![0u8; len - 4];
    from.read_exact(&mut body).await?;
    Ok(body)
}

fn bad_length() -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, "impossible frame length")
}

/// Reads the fields of a frame body in order.
pub struct Fields<'a>(pub &'a [u8]);

impl<'a> Fields<'a> {
    /// A zero-terminated string.
    pub fn text(&mut self) -> Option<&'a str> {
        let end = self.0.iter().position(|&b| b == 0)?;
        let text = std::str::from_utf8(&self.0[..end]).ok()?;
        self.0 = &self.0[end + 1..];
        Some(text)
    }

    pub fn byte(&mut self) -> Option<u8> {
        let (&first, rest) = self.0.split_first()?;
        self.0 = rest;
        Some(first)
    }

    pub fn int2(&mut self) -> Option<u16> {
        let value = *self.0.first_chunk::<2>()?;
        self.0 = &self.0[2..];
        Some(u16::from_be_bytes(value))
    }

    pub fn int4(&mut self) -> Option<u32> {
        let value = *self.0.first_chunk::<4>()?;
        self.0 = &self.0[4..];
        Some(u32::from_be_bytes(value))
    }

    /// An id in text format behind its length, as in DataRow and Bind.
    pub fn id(&mut self) -> Option<u32> {
        let len = self.int4()? as usize;
        let text = self.0.get(..len)?;
        self.0 = &self.0[len..];
        std::str::from_utf8(text).ok()?.parse().ok()
    }
}

/// The id a DataRow carries in its only column.
pub fn row_id(body: &[u8]) -> Option<u32> {
    let mut fields = Fields(body);
    (fields.int2()? == 1).then_some(())?;
    fields.id()
}

/// The ids of a CopyData body: one per line, whole lines only.
pub fn copied_ids(body: &[u8]) -> Option<Vec<u32>> {
    let text = std::str::from_utf8(body).ok()?;
    text.lines().map(|line| line.parse().ok()).collect()
}

/// One field of an ErrorResponse, by its letter.
pub fn error_field(body: &[u8], letter: u8) -> Option<&str> {
    let mut fields = Fields(body);
    loop {
        let found = fields.byte().filter(|&b| b != 0)?;
        let value = fields.text()?;
        if found == letter {
            return Some(value);
        }
    }
}

/// The first word of a statement or of a completion tag.
pub fn first_word(text: &str) -> &str {
    text.split_whitespace().next().unwrap_or("")
}

// ---- writing ---------------------------------------------------------------

pub fn frame(tag: u8, body: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(body.len() + 5);
    out.push(tag);
    out.extend_from_slice(&(body.len() as u32 + 4).to_be_bytes());
    out.extend_from_slice(body);
    out
}

fn put_text(out: &mut Vec<u8>, text: &str) {
    out.extend_from_slice(text.as_bytes());
    out.push(0);
}

fn put_id(out: &mut Vec<u8>, id: u32) {
    let text = id.to_string();
    out.extend_from_slice(&(text.len() as u32).to_be_bytes());
    out.extend_from_slice(text.as_bytes());
}

/// A frame whose body is zero-terminated strings.
fn texts(tag: u8, values: &[&str]) -> Vec<u8> {
    let mut body = Vec::new();
    for value in values {
        put_text(&mut body, value);
    }
    frame(tag, &body)
}

// Frontend messages.

pub fn startup() -> Vec<u8> {
    let mut body = PROTOCOL_3_0.to_be_bytes().to_vec();
    for text in ["user", "matrix", "database", "matrix", ""] {
        put_text(&mut body, text);
    }
    let mut out = (body.len() as u32 + 4).to_be_bytes().to_vec();
    out.extend_from_slice(&body);
    out
}

pub fn query(sql: &str) -> Vec<u8> {
    texts(b'Q', &[sql])
}

pub fn parse(name: &str, sql: &str) -> Vec<u8> {
    let mut body = Vec::new();
    put_text(&mut body, name);
    put_text(&mut body, sql);
    // No parameter types given.
    body.extend_from_slice(&0u16.to_be_bytes());
    frame(b'P', &body)
}

pub fn bind(portal: &str, statement: &str, params: &[u32]) -> Vec<u8> {
    let mut body = Vec::new();
    put_text(&mut body, portal);
    put_text(&mut body, statement);
    // All parameters in text format.
    body.extend_from_slice(&0u16.to_be_bytes());
    body.extend_from_slice(&(params.len() as u16).to_be_bytes());
    for &id in params {
        put_id(&mut body, id);
    }
    // All results in text format.
    body.extend_from_slice(&0u16.to_be_bytes());
    frame(b'B', &body)
}

pub fn describe_portal(portal: &str) -> Vec<u8> {
    let mut body = vec![b'P'];
    put_text(&mut body, portal);
    frame(b'D', &body)
}

pub fn execute(portal: &str, max_rows: u32) -> Vec<u8> {
    let mut body = Vec::new();
    put_text(&mut body, portal);
    body.extend_from_slice(&max_rows.to_be_bytes());
    frame(b'E', &body)
}

pub fn close_statement(name: &str) -> Vec<u8> {
    let mut body = vec![b'S'];
    put_text(&mut body, name);
    frame(b'C', &body)
}

pub fn sync() -> Vec<u8> {
    frame(b'S', &[])
}

pub fn flush() -> Vec<u8> {
    frame(b'H', &[])
}

pub fn copy_fail(reason: &str) -> Vec<u8> {
    texts(b'f', &[reason])
}

pub fn terminate() -> Vec<u8> {
    frame(b'X', &[])
}

// Messages of both sides.

pub fn copy_data(ids: &[u32]) -> Vec<u8> {
    let lines: String = ids.iter().map(|id| format!("{id}\n")).collect();
    frame(b'd', lines.as_bytes())
}

pub fn copy_done() -> Vec<u8> {
    frame(b'c', &[])
}

// Backend messages.

pub fn auth_ok() -> Vec<u8> {
    frame(b'R', &0u32.to_be_bytes())
}

pub fn parameter_status(name: &str, value: &str) -> Vec<u8> {
    texts(b'S', &[name, value])
}

pub fn key_data(pid: u32, secret: u32) -> Vec<u8> {
    let mut body = pid.to_be_bytes().to_vec();
    body.extend_from_slice(&secret.to_be_bytes());
    frame(b'K', &body)
}

pub fn ready(status: u8) -> Vec<u8> {
    frame(b'Z', &[status])
}

pub fn complete(tag: &str) -> Vec<u8> {
    texts(b'C', &[tag])
}

pub fn error(severity: &str, code: &str, message: &str) -> Vec<u8> {
    let mut body = Vec::new();
    for (letter, value) in [
        (b'S', severity),
        (b'V', severity),
        (b'C', code),
        (b'M', message),
    ] {
        body.push(letter);
        put_text(&mut body, value);
    }
    body.push(0);
    frame(b'E', &body)
}

/// RowDescription of the only column, `id int4`, in text format.
pub fn row_description() -> Vec<u8> {
    let mut body = 1u16.to_be_bytes().to_vec();
    put_text(&mut body, "id");
    body.extend_from_slice(&0u32.to_be_bytes()); // table
    body.extend_from_slice(&0u16.to_be_bytes()); // column
    body.extend_from_slice(&INT4_OID.to_be_bytes());
    body.extend_from_slice(&4u16.to_be_bytes()); // size
    body.extend_from_slice(&u32::MAX.to_be_bytes()); // no type modifier
    body.extend_from_slice(&0u16.to_be_bytes()); // text format
    frame(b'T', &body)
}

pub fn data_row(id: u32) -> Vec<u8> {
    let mut body = 1u16.to_be_bytes().to_vec();
    put_id(&mut body, id);
    frame(b'D', &body)
}

/// CopyInResponse (`G`) or CopyOutResponse (`H`) for one text column.
pub fn copy_response(tag: u8) -> Vec<u8> {
    let mut body = vec![0u8]; // text
    body.extend_from_slice(&1u16.to_be_bytes());
    body.extend_from_slice(&0u16.to_be_bytes());
    frame(tag, &body)
}

/// A message without a body: `1`, `2`, `3`, `n` or `s`.
pub fn mark(tag: u8) -> Vec<u8> {
    frame(tag, &[])
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn frames_survive_a_round_trip() {
        assert_eq!(row_id(&data_row(1001)[5..]), Some(1001));
        assert_eq!(copied_ids(&copy_data(&[7, 8])[5..]), Some(vec![7, 8]));
        assert_eq!(copied_ids(b"x\n"), None);
        let refusal = error("FATAL", "57P01", "gone");
        assert_eq!(error_field(&refusal[5..], b'C'), Some("57P01"));
        assert_eq!(error_field(&refusal[5..], b'V'), Some("FATAL"));
        assert_eq!(error_field(&refusal[5..], b'D'), None);

        let bound = bind("p", "s1", &[42]);
        let mut fields = Fields(&bound[5..]);
        assert_eq!(fields.text(), Some("p"));
        assert_eq!(fields.text(), Some("s1"));
        assert_eq!(fields.int2(), Some(0));
        assert_eq!(fields.int2(), Some(1));
        assert_eq!(fields.id(), Some(42));
    }

    #[tokio::test]
    async fn a_close_inside_a_frame_is_told_from_one_between_frames() {
        let whole = ready(b'I');
        let mut from = &whole[..];
        let first = read_frame(&mut from).await.expect("whole frame");
        assert_eq!(first, Some((b'Z', vec![b'I'])));
        assert_eq!(read_frame(&mut from).await.expect("end"), None);

        let mut torn = &whole[..4];
        let error = read_frame(&mut torn).await.expect_err("torn frame");
        assert_eq!(error.kind(), io::ErrorKind::UnexpectedEof);
    }
}
