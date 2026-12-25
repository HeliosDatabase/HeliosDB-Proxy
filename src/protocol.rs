//! Protocol Handling
//!
//! Wire protocol parsing and serialization for HeliosDB proxy.

use crate::{ProxyError, Result};
use bytes::{Buf, BufMut, Bytes, BytesMut};
use std::collections::HashMap;

/// Protocol message types
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MessageType {
    /// Startup message from client
    Startup,
    /// SSL request
    SSLRequest,
    /// Authentication request
    AuthRequest,
    /// Password message
    Password,
    /// Query message
    Query,
    /// Parse message (prepared statement)
    Parse,
    /// Bind message
    Bind,
    /// Describe message
    Describe,
    /// Execute message
    Execute,
    /// Sync message
    Sync,
    /// Flush message
    Flush,
    /// Close message
    Close,
    /// Terminate message
    Terminate,
    /// Copy data
    CopyData,
    /// Copy done
    CopyDone,
    /// Copy fail
    CopyFail,
    /// Function call (deprecated)
    FunctionCall,
    /// Backend key data
    BackendKeyData,
    /// Parameter status
    ParameterStatus,
    /// Ready for query
    ReadyForQuery,
    /// Row description
    RowDescription,
    /// Data row
    DataRow,
    /// Command complete
    CommandComplete,
    /// Empty query response
    EmptyQueryResponse,
    /// Error response
    ErrorResponse,
    /// Notice response
    NoticeResponse,
    /// Notification response
    NotificationResponse,
    /// Parse complete
    ParseComplete,
    /// Bind complete
    BindComplete,
    /// Close complete
    CloseComplete,
    /// Portal suspended
    PortalSuspended,
    /// No data
    NoData,
    /// Parameter description
    ParameterDescription,
    /// Unknown message
    Unknown(u8),
}

impl MessageType {
    /// Get message type from tag byte
    pub fn from_tag(tag: u8) -> Self {
        match tag {
            b'Q' => MessageType::Query,
            b'P' => MessageType::Parse,
            b'B' => MessageType::Bind,
            b'D' => MessageType::Describe,
            b'E' => MessageType::Execute,
            b'S' => MessageType::Sync,
            b'H' => MessageType::Flush,
            b'C' => MessageType::Close,
            b'X' => MessageType::Terminate,
            b'd' => MessageType::CopyData,
            b'c' => MessageType::CopyDone,
            b'f' => MessageType::CopyFail,
            b'F' => MessageType::FunctionCall,
            b'p' => MessageType::Password,
            b'R' => MessageType::AuthRequest,
            b'K' => MessageType::BackendKeyData,
            // Note: server-side D/E/C/S tags (DataRow, ErrorResponse,
            // CommandComplete, ParameterStatus) collide with client-side
            // Describe/Execute/Close/Sync above; from_tag() is direction-
            // agnostic and resolves them to the client-side variants.
            // Disambiguation, when needed, lives at the call site.
            b'Z' => MessageType::ReadyForQuery,
            b'T' => MessageType::RowDescription,
            b'I' => MessageType::EmptyQueryResponse,
            b'N' => MessageType::NoticeResponse,
            b'A' => MessageType::NotificationResponse,
            b'1' => MessageType::ParseComplete,
            b'2' => MessageType::BindComplete,
            b'3' => MessageType::CloseComplete,
            b's' => MessageType::PortalSuspended,
            b'n' => MessageType::NoData,
            b't' => MessageType::ParameterDescription,
            _ => MessageType::Unknown(tag),
        }
    }

    /// Get tag byte for message type
    pub fn to_tag(&self) -> Option<u8> {
        match self {
            MessageType::Query => Some(b'Q'),
            MessageType::Parse => Some(b'P'),
            MessageType::Bind => Some(b'B'),
            MessageType::Describe => Some(b'D'),
            MessageType::Execute => Some(b'E'),
            MessageType::Sync => Some(b'S'),
            MessageType::Flush => Some(b'H'),
            MessageType::Close => Some(b'C'),
            MessageType::Terminate => Some(b'X'),
            MessageType::CopyData => Some(b'd'),
            MessageType::CopyDone => Some(b'c'),
            MessageType::CopyFail => Some(b'f'),
            MessageType::FunctionCall => Some(b'F'),
            MessageType::Password => Some(b'p'),
            MessageType::AuthRequest => Some(b'R'),
            MessageType::BackendKeyData => Some(b'K'),
            MessageType::ParameterStatus => Some(b'S'),
            MessageType::ReadyForQuery => Some(b'Z'),
            MessageType::RowDescription => Some(b'T'),
            MessageType::DataRow => Some(b'D'),
            MessageType::CommandComplete => Some(b'C'),
            MessageType::EmptyQueryResponse => Some(b'I'),
            MessageType::ErrorResponse => Some(b'E'),
            MessageType::NoticeResponse => Some(b'N'),
            MessageType::NotificationResponse => Some(b'A'),
            MessageType::ParseComplete => Some(b'1'),
            MessageType::BindComplete => Some(b'2'),
            MessageType::CloseComplete => Some(b'3'),
            MessageType::PortalSuspended => Some(b's'),
            MessageType::NoData => Some(b'n'),
            MessageType::ParameterDescription => Some(b't'),
            _ => None,
        }
    }
}

/// A protocol message
#[derive(Debug, Clone)]
pub struct Message {
    /// Message type
    pub msg_type: MessageType,
    /// Message payload
    pub payload: BytesMut,
}

impl Message {
    /// Create a new message
    pub fn new(msg_type: MessageType, payload: BytesMut) -> Self {
        Self { msg_type, payload }
    }

    /// Create an empty message
    pub fn empty(msg_type: MessageType) -> Self {
        Self {
            msg_type,
            payload: BytesMut::new(),
        }
    }

    /// Encode message to bytes.
    ///
    /// Pre-sizes the buffer to the exact final length (1 tag + 4 length +
    /// payload) so a forwarded message never pays reallocation growth on the
    /// hot path — `BytesMut::new()` starts at capacity 0 and would realloc as
    /// the tag/length/payload are appended.
    pub fn encode(&self) -> BytesMut {
        let has_tag = self.msg_type.to_tag().is_some();
        let mut buf = BytesMut::with_capacity(self.payload.len() + if has_tag { 5 } else { 4 });

        if let Some(tag) = self.msg_type.to_tag() {
            buf.put_u8(tag);
        }

        // Length includes itself (4 bytes)
        let len = self.payload.len() as u32 + 4;
        buf.put_u32(len);
        buf.extend_from_slice(&self.payload);

        buf
    }

    /// Encode the message directly into `dst`, byte-identical to
    /// `encode()` but without allocating (and then copying from) an
    /// intermediate `BytesMut`.
    ///
    /// Used on hot paths — e.g. building up a batched extended-protocol
    /// `pending` buffer — where `encode()` followed by
    /// `dst.extend_from_slice(&msg.encode())` would allocate a fresh buffer
    /// per message just to memcpy it into `dst` and drop it.
    pub fn encode_into(&self, dst: &mut BytesMut) {
        dst.reserve(
            self.payload.len()
                + if self.msg_type.to_tag().is_some() {
                    5
                } else {
                    4
                },
        );

        if let Some(tag) = self.msg_type.to_tag() {
            dst.put_u8(tag);
        }

        // Length includes itself (4 bytes)
        let len = self.payload.len() as u32 + 4;
        dst.put_u32(len);
        dst.extend_from_slice(&self.payload);
    }
}

/// Protocol codec for framing messages
pub struct ProtocolCodec {
    /// Maximum message size
    max_message_size: usize,
}

impl Default for ProtocolCodec {
    fn default() -> Self {
        Self::new()
    }
}

/// Maximum variable-length cancel secret accepted per PostgreSQL v3.2.
pub const MAX_CANCEL_SECRET_LEN: usize = 256;
/// Minimum cancel secret length (legacy 32-bit key in protocol v3.0).
pub const MIN_CANCEL_SECRET_LEN: usize = 4;
/// PostgreSQL protocol v3.0 version number (`3 << 16 | 0`).
pub const PG_PROTOCOL_V3_0: u32 = 196_608;
/// PostgreSQL protocol v3.2 version number (`3 << 16 | 2`, PG 18+).
pub const PG_PROTOCOL_V3_2: u32 = 196_610;
/// SSL encryption request code (`80877103`).
pub const PG_SSL_REQUEST_CODE: u32 = 80877103;
/// Query cancel request code (`80877102`).
pub const PG_CANCEL_REQUEST_CODE: u32 = 80877102;
/// GSSAPI encryption request code (`80877104`).
pub const PG_GSSENC_REQUEST_CODE: u32 = 80877104;

impl ProtocolCodec {
    /// Create a new codec
    pub fn new() -> Self {
        Self {
            max_message_size: 100 * 1024 * 1024, // 100MB max
        }
    }

    /// Create codec with custom max message size
    pub fn with_max_size(max_message_size: usize) -> Self {
        Self { max_message_size }
    }

    /// Decode a wire startup packet (`Startup`, `SSLRequest`, `GSSENCRequest`,
    /// or fixed/variable-length `CancelRequest` including PG 18 v3.2 keys).
    #[inline]
    pub fn decode_startup_packet(&self, src: &mut BytesMut) -> Result<Option<StartupPacket>> {
        if src.len() < 4 {
            return Ok(None);
        }

        let len = u32::from_be_bytes([src[0], src[1], src[2], src[3]]) as usize;

        if len > self.max_message_size {
            return Err(ProxyError::Protocol(format!(
                "Message too large: {} bytes",
                len
            )));
        }

        // A startup frame is at minimum length(4) + version(4) = 8 bytes.
        // Anything shorter is malformed: reject it instead of underflowing
        // `len - 8` (below) or panicking in `get_u32`. This is the very first
        // bytes of an *unauthenticated* connection, so a 4-byte `00 00 00 04`
        // must not be able to crash the pre-auth handler task.
        if len < 8 {
            return Err(ProxyError::Protocol(format!(
                "startup message length {} below minimum of 8",
                len
            )));
        }

        if src.len() < len {
            return Ok(None);
        }

        src.advance(4);
        let protocol_version = src.get_u32();
        let remaining = len - 8;

        // Check for SSL request
        if protocol_version == PG_SSL_REQUEST_CODE {
            if remaining > 0 {
                src.advance(remaining);
            }
            return Ok(Some(StartupPacket::SSLRequest));
        }

        // Check for GSSAPI encryption request (80877104)
        if protocol_version == PG_GSSENC_REQUEST_CODE {
            if remaining > 0 {
                src.advance(remaining);
            }
            return Ok(Some(StartupPacket::GSSENCRequest));
        }

        // Check for cancel request. A well-formed CancelRequest carries 4-byte pid
        // plus 4..=256-byte secret (32 bytes in PG 18 v3.2) after length+version,
        // i.e. `len >= 16` (equivalently `remaining >= 8`). Reject truncated
        // pre-auth packets without panicking and consume the whole frame cleanly.
        if protocol_version == PG_CANCEL_REQUEST_CODE {
            if remaining < 4 + MIN_CANCEL_SECRET_LEN {
                src.advance(remaining);
                return Err(ProxyError::Protocol(format!(
                    "CancelRequest length {} too short for pid+key (need at least 16)",
                    len
                )));
            }
            if remaining > 4 + MAX_CANCEL_SECRET_LEN {
                src.advance(remaining);
                return Err(ProxyError::Protocol(format!(
                    "CancelRequest length {} exceeds maximum of {}",
                    len,
                    8 + 4 + MAX_CANCEL_SECRET_LEN
                )));
            }
            let pid = u32::from_be_bytes([src[0], src[1], src[2], src[3]]);
            let secret = CancelSecret::from_bytes(&src[4..remaining]);
            src.advance(remaining);
            let secret = secret.ok_or_else(|| {
                ProxyError::Protocol("invalid CancelRequest secret length".to_string())
            })?;
            return Ok(Some(StartupPacket::CancelRequest(CancelKeyData {
                pid,
                secret,
            })));
        }

        let params_res = parse_startup_params_slice(&src[..remaining]);
        src.advance(remaining);
        let params = params_res?;

        Ok(Some(StartupPacket::Startup {
            protocol_version,
            params,
        }))
    }

    /// Decode a legacy startup message (no tag byte).
    ///
    /// Preserved for existing API callers; variable-length v3.2 cancel secrets
    /// and `GSSENCRequest` should use [`Self::decode_startup_packet`].
    #[inline]
    pub fn decode_startup(&self, src: &mut BytesMut) -> Result<Option<StartupMessage>> {
        if src.len() < 4 {
            return Ok(None);
        }

        let len = u32::from_be_bytes([src[0], src[1], src[2], src[3]]) as usize;

        if len > self.max_message_size {
            return Err(ProxyError::Protocol(format!(
                "Message too large: {} bytes",
                len
            )));
        }

        if len < 8 {
            return Err(ProxyError::Protocol(format!(
                "startup message length {} below minimum of 8",
                len
            )));
        }

        if src.len() < len {
            return Ok(None);
        }

        src.advance(4);
        let protocol_version = src.get_u32();
        let remaining = len - 8;

        if protocol_version == PG_SSL_REQUEST_CODE {
            if remaining > 0 {
                src.advance(remaining);
            }
            return Ok(Some(StartupMessage::SSLRequest));
        }

        if protocol_version == PG_CANCEL_REQUEST_CODE {
            if remaining == 8 {
                let pid = src.get_u32();
                let key = src.get_u32();
                return Ok(Some(StartupMessage::CancelRequest { pid, key }));
            }
            src.advance(remaining);
            return Err(ProxyError::Protocol(if remaining < 8 {
                format!(
                    "CancelRequest length {} too short for pid+key (need at least 16)",
                    len
                )
            } else {
                "extended CancelRequest secret requires decode_startup_packet".to_string()
            }));
        }

        if protocol_version == PG_GSSENC_REQUEST_CODE {
            if remaining > 0 {
                src.advance(remaining);
            }
            return Err(ProxyError::Protocol(
                "GSSENCRequest requires decode_startup_packet".to_string(),
            ));
        }

        let params_res = parse_startup_params_slice(&src[..remaining]);
        src.advance(remaining);
        let params = params_res?;

        Ok(Some(StartupMessage::Startup {
            protocol_version,
            params,
        }))
    }

    /// Decode a regular message (with tag byte)
    pub fn decode_message(&self, src: &mut BytesMut) -> Result<Option<Message>> {
        if src.len() < 5 {
            return Ok(None);
        }

        let tag = src[0];
        let len = u32::from_be_bytes([src[1], src[2], src[3], src[4]]) as usize;

        if len > self.max_message_size {
            return Err(ProxyError::Protocol(format!(
                "Message too large: {} bytes",
                len
            )));
        }

        // The length field counts itself (4 bytes), so a well-formed message
        // has `len >= 4`. A declared `len < 4` (e.g. the 5 bytes
        // `Q 00 00 00 00`) would underflow `len - 4` to a huge usize and panic
        // in `split_to`. Reject it as a protocol error — this decoder runs on
        // every client frame and every backend response.
        if len < 4 {
            return Err(ProxyError::Protocol(format!(
                "message length {} below minimum of 4",
                len
            )));
        }

        // Length includes itself, so total message is 1 (tag) + len
        let total_len = 1 + len;
        if src.len() < total_len {
            return Ok(None);
        }

        src.advance(5); // Skip tag and length
        let payload = src.split_to(len - 4); // Length includes the 4-byte length field

        let msg_type = MessageType::from_tag(tag);
        Ok(Some(Message::new(msg_type, payload)))
    }

    /// Encode a message
    pub fn encode_message(&self, msg: &Message) -> BytesMut {
        msg.encode()
    }
}

/// Backend cancellation secret key (4 bytes in PG v3.0, 4..=256 bytes in PG v3.2).
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum CancelSecret {
    /// Legacy 32-bit secret key (protocol v3.0).
    Legacy(u32),
    /// Variable-length secret key (protocol v3.2, e.g. 32 bytes in PG 18).
    Extended(Vec<u8>),
}

impl CancelSecret {
    /// Construct from raw wire bytes (`4..=256` bytes), normalizing 4-byte secrets
    /// to [`CancelSecret::Legacy`].
    pub fn from_bytes(bytes: &[u8]) -> Option<Self> {
        if !(MIN_CANCEL_SECRET_LEN..=MAX_CANCEL_SECRET_LEN).contains(&bytes.len()) {
            return None;
        }
        if bytes.len() == 4 {
            Some(Self::Legacy(u32::from_be_bytes([
                bytes[0], bytes[1], bytes[2], bytes[3],
            ])))
        } else {
            Some(Self::Extended(bytes.to_vec()))
        }
    }

    /// Construct from a legacy 32-bit key.
    pub fn from_legacy(key: u32) -> Self {
        Self::Legacy(key)
    }

    /// Return the 4-byte legacy key when the secret fits in 4 bytes.
    pub fn legacy_key(&self) -> Option<u32> {
        match self {
            Self::Legacy(k) => Some(*k),
            Self::Extended(b) if b.len() == 4 => Some(u32::from_be_bytes([b[0], b[1], b[2], b[3]])),
            Self::Extended(_) => None,
        }
    }

    /// Secret byte length on the wire.
    pub fn wire_len(&self) -> usize {
        match self {
            Self::Legacy(_) => 4,
            Self::Extended(b) => b.len(),
        }
    }

    /// Write raw secret bytes to `dst`.
    pub fn write_to(&self, dst: &mut BytesMut) {
        match self {
            Self::Legacy(k) => dst.put_u32(*k),
            Self::Extended(b) => dst.extend_from_slice(b),
        }
    }

    /// Return raw secret bytes as a `Vec<u8>`.
    pub fn to_vec(&self) -> Vec<u8> {
        match self {
            Self::Legacy(k) => k.to_be_bytes().to_vec(),
            Self::Extended(b) => b.clone(),
        }
    }
}

/// Full PostgreSQL `BackendKeyData` / `CancelRequest` key (`pid` + variable secret).
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct CancelKeyData {
    /// Backend process / session ID.
    pub pid: u32,
    /// Cancel secret key.
    pub secret: CancelSecret,
}

impl CancelKeyData {
    /// Construct from a legacy 32-bit `(pid, key)` pair.
    pub fn from_legacy(pid: u32, key: u32) -> Self {
        Self {
            pid,
            secret: CancelSecret::Legacy(key),
        }
    }

    /// Return `(pid, key)` when the secret is 4 bytes.
    pub fn as_legacy(&self) -> Option<(u32, u32)> {
        self.secret.legacy_key().map(|k| (self.pid, k))
    }

    /// Parse the body of a `BackendKeyData` (`'K'`) frame (excluding tag and length).
    pub fn parse_backend_key_data(body: &[u8]) -> Option<Self> {
        if body.len() < 4 + MIN_CANCEL_SECRET_LEN || body.len() > 4 + MAX_CANCEL_SECRET_LEN {
            return None;
        }
        let pid = u32::from_be_bytes([body[0], body[1], body[2], body[3]]);
        let secret = CancelSecret::from_bytes(&body[4..])?;
        Some(Self { pid, secret })
    }

    /// Encode a complete `CancelRequest` wire packet (`len + 80877102 + pid + secret`).
    pub fn encode_cancel_frame(&self) -> Vec<u8> {
        let frame_len = 12usize.saturating_add(self.secret.wire_len());
        let mut msg = BytesMut::with_capacity(frame_len);
        msg.put_u32(frame_len as u32);
        msg.put_u32(PG_CANCEL_REQUEST_CODE);
        msg.put_u32(self.pid);
        self.secret.write_to(&mut msg);
        msg.to_vec()
    }
}

/// Startup packet variants supporting PostgreSQL v3.0 and v3.2 wire extensions.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StartupPacket {
    /// Regular startup message (`StartupMessage`).
    Startup {
        protocol_version: u32,
        params: HashMap<String, String>,
    },
    /// SSL encryption negotiation request (`80877103`).
    SSLRequest,
    /// GSSAPI encryption negotiation request (`80877104`).
    GSSENCRequest,
    /// Cancel request with fixed or variable-length secret key (`80877102`).
    CancelRequest(CancelKeyData),
}

/// Parse a `NegotiateProtocolVersion` (`'v'`) frame body (excluding tag and 4-byte length).
///
/// Returns `(newest_minor_version, unrecognized_options)`.
pub fn parse_negotiate_protocol_version(body: &[u8]) -> Option<(u32, Vec<String>)> {
    if body.len() < 8 {
        return None;
    }
    let newest_minor = u32::from_be_bytes([body[0], body[1], body[2], body[3]]);
    let count = u32::from_be_bytes([body[4], body[5], body[6], body[7]]) as usize;
    let mut rest = &body[8..];
    let mut options = Vec::with_capacity(count.min(64));
    for _ in 0..count {
        let nul = memchr::memchr(0, rest)?;
        let opt = std::str::from_utf8(&rest[..nul]).ok()?.to_string();
        options.push(opt);
        rest = &rest[nul + 1..];
    }
    Some((newest_minor, options))
}

/// Build a `NegotiateProtocolVersion` (`'v'`) wire frame.
pub fn build_negotiate_protocol_version_frame(
    newest_minor: u32,
    unsupported_options: &[&str],
) -> Vec<u8> {
    let mut payload = BytesMut::with_capacity(16);
    payload.put_u32(newest_minor);
    payload.put_u32(unsupported_options.len() as u32);
    for opt in unsupported_options {
        write_cstring(&mut payload, opt);
    }
    let mut frame = Vec::with_capacity(5 + payload.len());
    frame.push(b'v');
    frame.extend_from_slice(&((payload.len() + 4) as u32).to_be_bytes());
    frame.extend_from_slice(&payload);
    frame
}

/// Kind of shard-routing error reported via distributed shard SQLSTATEs (`HD001`–`HD003`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ShardErrorKind {
    /// `HD001`: key/partition moved or not owned by this shard node.
    ShardMoved,
    /// `HD002`: shard split or relocation in progress (transient / retryable).
    ShardRelocating,
    /// `HD003`: distributed epoch/routing fence mismatch.
    ShardFenced,
}

/// Parsed distributed shard-routing error details from an `ErrorResponse` (`HD001`–`HD003`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ShardErrorInfo {
    /// 5-byte SQLSTATE (`b"HD001"`, `b"HD002"`, or `b"HD003"`).
    pub sqlstate: [u8; 5],
    /// Semantic shard error classification.
    pub kind: ShardErrorKind,
    /// Whether the failure is a transient / retryable shard-routing condition.
    pub retryable: bool,
    /// PG error message (`'M'`), if present.
    pub message: Option<String>,
    /// PG error detail (`'D'`), if present.
    pub detail: Option<String>,
    /// PG error hint (`'H'`), if present.
    pub hint: Option<String>,
}

/// Return `true` when `code` is a distributed shard-routing SQLSTATE (`HD001`–`HD003`).
pub fn is_shard_sqlstate(code: [u8; 5]) -> bool {
    matches!(&code, b"HD001" | b"HD002" | b"HD003")
}

/// Parse a shard-routing `ErrorResponse` field payload (excluding tag and 4-byte length).
///
/// Returns `Some(ShardErrorInfo)` only for shard SQLSTATEs `HD001`, `HD002`, and `HD003`,
/// avoiding allocations on ordinary PostgreSQL errors.
pub fn parse_shard_error(fields: &[u8]) -> Option<ShardErrorInfo> {
    let mut sqlstate: Option<[u8; 5]> = None;
    let mut message: Option<&str> = None;
    let mut detail: Option<&str> = None;
    let mut hint: Option<&str> = None;

    let mut cur = fields;
    while let Some((&kind, rest)) = cur.split_first() {
        if kind == 0 {
            break;
        }
        let end = memchr::memchr(0, rest).unwrap_or(rest.len());
        let val = &rest[..end];
        match kind {
            b'C' if val.len() == 5 => {
                let code: [u8; 5] = val.try_into().ok()?;
                if !is_shard_sqlstate(code) {
                    return None;
                }
                sqlstate = Some(code);
            }
            b'C' => return None,
            b'M' => message = std::str::from_utf8(val).ok(),
            b'D' => detail = std::str::from_utf8(val).ok(),
            b'H' => hint = std::str::from_utf8(val).ok(),
            _ => {}
        }
        cur = rest.get(end + 1..).unwrap_or(&[]);
    }

    let sqlstate = sqlstate?;
    let (kind, retryable) = match &sqlstate {
        b"HD001" => (ShardErrorKind::ShardMoved, true),
        b"HD002" => (ShardErrorKind::ShardRelocating, true),
        b"HD003" => (ShardErrorKind::ShardFenced, false),
        _ => return None,
    };
    Some(ShardErrorInfo {
        sqlstate,
        kind,
        retryable,
        message: message.map(str::to_string),
        detail: detail.map(str::to_string),
        hint: hint.map(str::to_string),
    })
}

/// Convenience wrapper for [`parse_shard_error`] given a complete `'E'` frame (with 5-byte header).
pub fn parse_shard_error_frame(frame: &[u8]) -> Option<ShardErrorInfo> {
    if frame.first() != Some(&b'E') {
        return None;
    }
    frame.get(5..).and_then(parse_shard_error)
}

/// Startup message variants
#[derive(Debug, Clone)]
pub enum StartupMessage {
    /// Regular startup
    Startup {
        protocol_version: u32,
        params: HashMap<String, String>,
    },
    /// SSL request
    SSLRequest,
    /// Cancel request
    CancelRequest { pid: u32, key: u32 },
}

#[inline]
fn read_cstring_slice<'a>(cursor: &mut &'a [u8]) -> Result<&'a str> {
    let end = memchr::memchr(0, cursor).ok_or_else(|| {
        ProxyError::Protocol("unterminated cstring in protocol buffer".to_string())
    })?;
    let s = std::str::from_utf8(&cursor[..end])
        .map_err(|e| ProxyError::Protocol(format!("Invalid UTF-8 in cstring: {e}")))?;
    *cursor = &cursor[end + 1..];
    Ok(s)
}

fn parse_startup_params_slice(mut raw: &[u8]) -> Result<HashMap<String, String>> {
    let mut params = HashMap::new();
    while !raw.is_empty() {
        let key = read_cstring_slice(&mut raw)?;
        if key.is_empty() {
            break;
        }
        let value = read_cstring_slice(&mut raw)?;
        params.insert(key.to_owned(), value.to_owned());
    }
    Ok(params)
}

/// Read a null-terminated string from the buffer.
///
/// Scans for the null terminator in a single pass (no per-byte `get_u8`
/// loop, no Vec growth), then hands the exact-size byte slice to `String`.
/// On `BytesMut`, `split_to` is O(1), and `BytesMut -> Vec<u8>` is
/// zero-copy when (as here) the split-off buffer has a single owner.
fn read_cstring(buf: &mut BytesMut) -> Result<String> {
    let end = buf.iter().position(|&b| b == 0).ok_or_else(|| {
        ProxyError::Protocol("unterminated cstring in protocol buffer".to_string())
    })?;

    let bytes = buf.split_to(end);
    buf.advance(1); // consume the null terminator

    String::from_utf8(bytes.into())
        .map_err(|e| ProxyError::Protocol(format!("Invalid UTF-8 in cstring: {}", e)))
}

/// Write a null-terminated string to buffer
fn write_cstring(buf: &mut BytesMut, s: &str) {
    buf.extend_from_slice(s.as_bytes());
    buf.put_u8(0);
}

/// Borrow the SQL text out of a Query/Parse-style payload without
/// copying. Mirrors `read_cstring` semantics (bytes up to the first
/// NUL, strict UTF-8) but never allocates — for hot-path inspection
/// where the message itself is forwarded verbatim.
pub fn query_text(payload: &[u8]) -> Option<&str> {
    let end = payload.iter().position(|&b| b == 0)?;
    std::str::from_utf8(&payload[..end]).ok()
}

/// A simple Query contains exactly one NUL-terminated byte string. This
/// structural check deliberately does not impose UTF-8 on client encodings.
/// Parse payloads have a different layout and must not use this check.
pub(crate) fn valid_simple_query_payload(payload: &[u8]) -> bool {
    simple_query_payload_end(payload).is_some()
}

/// Return the byte offset of a simple Query's sole terminator.
///
/// Keeping the offset lets the relay validate framing and then borrow the SQL
/// text without searching the payload for the same terminator a second time.
pub(crate) fn simple_query_payload_end(payload: &[u8]) -> Option<usize> {
    if payload.last() != Some(&0) {
        return None;
    }
    let end = payload.len() - 1;
    (!payload[..end].contains(&0)).then_some(end)
}

/// Skip leading whitespace and SQL comments (`-- …` and `/* … */`, which
/// nest in PostgreSQL). Whitespace and line ends are PostgreSQL's: ASCII
/// space, tab, `\n`, `\r`, form feed and vertical tab; a `--` comment ends
/// at `\n` or `\r`. An unterminated comment leaves nothing.
pub fn skip_leading_comments(s: &str) -> &str {
    let rest = skip_leading_comments_bytes(s.as_bytes());
    // `rest` starts at the beginning, after ASCII whitespace or after an
    // ASCII comment delimiter: always a char boundary.
    &s[s.len() - rest.len()..]
}

/// [`skip_leading_comments`] over raw bytes (no UTF-8 validation needed:
/// every delimiter is ASCII).
pub fn skip_leading_comments_bytes(mut b: &[u8]) -> &[u8] {
    loop {
        while let Some((c, rest)) = b.split_first() {
            if matches!(c, b' ' | b'\t' | b'\n' | b'\r' | 0x0c | 0x0b) {
                b = rest;
            } else {
                break;
            }
        }
        if let Some(rest) = b.strip_prefix(b"--") {
            b = rest
                .iter()
                .position(|&c| c == b'\n' || c == b'\r')
                .map_or(&[][..], |i| &rest[i + 1..]);
        } else if b.starts_with(b"/*") {
            let (mut depth, mut i) = (0usize, 0usize);
            while depth > 0 || i == 0 {
                match b.get(i..i + 2) {
                    Some(b"/*") => {
                        depth += 1;
                        i += 2;
                    }
                    Some(b"*/") => {
                        depth -= 1;
                        i += 2;
                    }
                    Some(_) => i += 1,
                    None => return &[],
                }
            }
            b = &b[i..];
        } else {
            return b;
        }
    }
}

/// Whether `b`, after leading comments, starts with the keyword `word`
/// (ASCII case-insensitive, followed by a non-identifier byte or the end).
pub fn leads_with_keyword(b: &[u8], word: &str) -> bool {
    let b = skip_leading_comments_bytes(b);
    b.len() >= word.len()
        && b[..word.len()].eq_ignore_ascii_case(word.as_bytes())
        && b.get(word.len())
            .is_none_or(|&c| !(c.is_ascii_alphanumeric() || c == b'_' || c == b'$' || c >= 0x80))
}

/// Case-insensitive ASCII prefix test without allocating an
/// uppercased copy of the haystack.
pub fn starts_with_ci(s: &str, prefix: &str) -> bool {
    s.len() >= prefix.len() && s.as_bytes()[..prefix.len()].eq_ignore_ascii_case(prefix.as_bytes())
}

/// Case-insensitive ASCII substring test without allocating.
///
/// Instead of a brute-force `windows(needle.len())` scan (checking
/// `eq_ignore_ascii_case` at every byte offset), this uses `memchr2` to
/// jump straight to offsets where the needle's first byte matches
/// case-insensitively (SIMD-accelerated), then verifies the full window
/// only at those candidates. Same semantics as the naive scan — including
/// on empty needles, needles longer than the haystack, and non-ASCII bytes
/// (compared byte-for-byte, never case-folded) — just fewer full-window
/// comparisons on the common case of a rare first byte.
pub fn contains_ci(haystack: &str, needle: &str) -> bool {
    contains_ci_in(haystack.as_bytes(), needle)
}

/// [`contains_ci`] over raw bytes (no UTF-8 validation needed).
pub fn contains_ci_bytes(hb: &[u8], needle: &str) -> bool {
    contains_ci_in(hb, needle)
}

/// The search behind [`contains_ci`] and [`contains_ci_bytes`]. Always inlined:
/// `contains_ci` then compiles to its own body and stays small enough to be
/// inlined into the statement classifiers. One shared out-of-line body was not
/// inlined there, and those paths ran 30-45 % slower in Criterion.
#[inline(always)]
fn contains_ci_in(hb: &[u8], needle: &str) -> bool {
    if needle.is_empty() {
        return true;
    }
    let nb = needle.as_bytes();
    if hb.len() < nb.len() {
        return false;
    }
    let first_lo = nb[0].to_ascii_lowercase();
    let first_up = nb[0].to_ascii_uppercase();
    let last_start = hb.len() - nb.len();
    let mut pos = 0usize;
    while pos <= last_start {
        match memchr::memchr2(first_lo, first_up, &hb[pos..=last_start]) {
            Some(off) => {
                let i = pos + off;
                if hb[i..i + nb.len()].eq_ignore_ascii_case(nb) {
                    return true;
                }
                pos = i + 1;
            }
            None => return false,
        }
    }
    false
}

/// Query message payload
#[derive(Debug, Clone)]
pub struct QueryMessage {
    pub query: String,
}

impl QueryMessage {
    /// Parse from message payload
    pub fn parse(mut payload: BytesMut) -> Result<Self> {
        let end = simple_query_payload_end(&payload)
            .ok_or_else(|| ProxyError::Protocol("invalid simple Query payload".into()))?;
        let bytes = payload.split_to(end);
        payload.advance(1);
        debug_assert!(payload.is_empty());
        let query = String::from_utf8(bytes.into())
            .map_err(|e| ProxyError::Protocol(format!("Invalid UTF-8 in cstring: {e}")))?;
        Ok(Self { query })
    }

    /// Encode to message
    pub fn encode(&self) -> Message {
        let mut payload = BytesMut::new();
        write_cstring(&mut payload, &self.query);
        Message::new(MessageType::Query, payload)
    }
}

/// Parse message payload (prepared statement)
#[derive(Debug, Clone)]
pub struct ParseMessage {
    pub name: String,
    pub query: String,
    pub param_types: Vec<u32>,
}

impl ParseMessage {
    /// Parse from message payload
    pub fn parse(mut payload: BytesMut) -> Result<Self> {
        let name = read_cstring(&mut payload)?;
        let query = read_cstring(&mut payload)?;

        let num_params = payload.get_u16() as usize;
        let mut param_types = Vec::with_capacity(num_params);

        for _ in 0..num_params {
            param_types.push(payload.get_u32());
        }

        Ok(Self {
            name,
            query,
            param_types,
        })
    }

    /// Encode to message
    pub fn encode(&self) -> Message {
        let mut payload = BytesMut::new();
        write_cstring(&mut payload, &self.name);
        write_cstring(&mut payload, &self.query);
        payload.put_u16(self.param_types.len() as u16);
        for &t in &self.param_types {
            payload.put_u32(t);
        }
        Message::new(MessageType::Parse, payload)
    }
}

/// Bind message payload
///
/// `param_values` uses [`bytes::Bytes`] so parameter values are held by
/// reference into the original protocol buffer — no per-parameter `Vec`
/// allocation during parse.
#[derive(Debug, Clone)]
pub struct BindMessage {
    pub portal: String,
    pub statement: String,
    pub param_formats: Vec<i16>,
    pub param_values: Vec<Option<Bytes>>,
    pub result_formats: Vec<i16>,
}

impl BindMessage {
    /// Parse from message payload
    pub fn parse(mut payload: BytesMut) -> Result<Self> {
        let portal = read_cstring(&mut payload)?;
        let statement = read_cstring(&mut payload)?;

        // Parameter formats
        let num_formats = payload.get_u16() as usize;
        let mut param_formats = Vec::with_capacity(num_formats);
        for _ in 0..num_formats {
            param_formats.push(payload.get_i16());
        }

        // Parameter values — zero-copy: `split_to` slices the Arc'd buffer
        // and `freeze()` turns the split-off `BytesMut` into a shared
        // `Bytes` without allocating.
        let num_values = payload.get_u16() as usize;
        let mut param_values = Vec::with_capacity(num_values);
        for _ in 0..num_values {
            let len = payload.get_i32();
            if len == -1 {
                param_values.push(None);
            } else {
                let value = payload.split_to(len as usize).freeze();
                param_values.push(Some(value));
            }
        }

        // Result formats
        let num_result_formats = payload.get_u16() as usize;
        let mut result_formats = Vec::with_capacity(num_result_formats);
        for _ in 0..num_result_formats {
            result_formats.push(payload.get_i16());
        }

        Ok(Self {
            portal,
            statement,
            param_formats,
            param_values,
            result_formats,
        })
    }
}

/// Execute message payload
#[derive(Debug, Clone)]
pub struct ExecuteMessage {
    pub portal: String,
    pub max_rows: i32,
}

impl ExecuteMessage {
    /// Parse from message payload
    pub fn parse(mut payload: BytesMut) -> Result<Self> {
        let portal = read_cstring(&mut payload)?;
        let max_rows = payload.get_i32();
        Ok(Self { portal, max_rows })
    }

    /// Encode to message
    pub fn encode(&self) -> Message {
        let mut payload = BytesMut::new();
        write_cstring(&mut payload, &self.portal);
        payload.put_i32(self.max_rows);
        Message::new(MessageType::Execute, payload)
    }
}

/// Error response message
#[derive(Debug, Clone)]
pub struct ErrorResponse {
    pub fields: HashMap<char, String>,
}

impl ErrorResponse {
    /// Parse from message payload
    pub fn parse(mut payload: BytesMut) -> Result<Self> {
        let mut fields = HashMap::new();

        while payload.has_remaining() {
            let code = payload.get_u8();
            if code == 0 {
                break;
            }
            let value = read_cstring(&mut payload)?;
            fields.insert(code as char, value);
        }

        Ok(Self { fields })
    }

    /// Get severity
    pub fn severity(&self) -> Option<&str> {
        self.fields.get(&'S').map(|s| s.as_str())
    }

    /// Get error code
    pub fn code(&self) -> Option<&str> {
        self.fields.get(&'C').map(|s| s.as_str())
    }

    /// Get message
    pub fn message(&self) -> Option<&str> {
        self.fields.get(&'M').map(|s| s.as_str())
    }

    /// Encode to message
    pub fn encode(&self) -> Message {
        let mut payload = BytesMut::new();
        for (&code, value) in &self.fields {
            payload.put_u8(code as u8);
            write_cstring(&mut payload, value);
        }
        payload.put_u8(0);
        Message::new(MessageType::ErrorResponse, payload)
    }
}

/// Ready for query message
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TransactionStatus {
    /// Idle (not in transaction)
    Idle,
    /// In transaction block
    InTransaction,
    /// In failed transaction block
    Failed,
}

impl TransactionStatus {
    /// Parse from byte
    pub fn from_byte(b: u8) -> Self {
        match b {
            b'I' => TransactionStatus::Idle,
            b'T' => TransactionStatus::InTransaction,
            b'E' => TransactionStatus::Failed,
            _ => TransactionStatus::Idle,
        }
    }

    /// Convert to byte
    pub fn to_byte(&self) -> u8 {
        match self {
            TransactionStatus::Idle => b'I',
            TransactionStatus::InTransaction => b'T',
            TransactionStatus::Failed => b'E',
        }
    }
}

/// Command complete message
#[derive(Debug, Clone)]
pub struct CommandComplete {
    pub tag: String,
}

impl CommandComplete {
    /// Parse from message payload
    pub fn parse(mut payload: BytesMut) -> Result<Self> {
        let tag = read_cstring(&mut payload)?;
        Ok(Self { tag })
    }

    /// Encode to message
    pub fn encode(&self) -> Message {
        let mut payload = BytesMut::new();
        write_cstring(&mut payload, &self.tag);
        Message::new(MessageType::CommandComplete, payload)
    }

    /// Get rows affected for INSERT/UPDATE/DELETE
    #[inline]
    pub fn rows_affected(&self) -> Option<u64> {
        let mut parts = self.tag.split_whitespace();
        let _first = parts.next()?;
        parts.next_back()?.parse().ok()
    }
}

/// Authentication request types
#[derive(Debug, Clone)]
pub enum AuthRequest {
    /// Authentication OK
    Ok,
    /// Cleartext password
    CleartextPassword,
    /// MD5 password
    Md5Password { salt: [u8; 4] },
    /// SASL
    SASL { mechanisms: Vec<String> },
    /// SASL continue
    SASLContinue { data: Vec<u8> },
    /// SASL final
    SASLFinal { data: Vec<u8> },
    /// Unknown
    Unknown(i32),
}

impl AuthRequest {
    /// Parse from message payload
    pub fn parse(mut payload: BytesMut) -> Result<Self> {
        let auth_type = payload.get_i32();

        Ok(match auth_type {
            0 => AuthRequest::Ok,
            3 => AuthRequest::CleartextPassword,
            5 => {
                let mut salt = [0u8; 4];
                payload.copy_to_slice(&mut salt);
                AuthRequest::Md5Password { salt }
            }
            10 => {
                let mut mechanisms = Vec::new();
                loop {
                    let mech = read_cstring(&mut payload)?;
                    if mech.is_empty() {
                        break;
                    }
                    mechanisms.push(mech);
                }
                AuthRequest::SASL { mechanisms }
            }
            11 => {
                let data = payload.to_vec();
                AuthRequest::SASLContinue { data }
            }
            12 => {
                let data = payload.to_vec();
                AuthRequest::SASLFinal { data }
            }
            _ => AuthRequest::Unknown(auth_type),
        })
    }

    /// Encode to message
    pub fn encode(&self) -> Message {
        let mut payload = BytesMut::new();

        match self {
            AuthRequest::Ok => {
                payload.put_i32(0);
            }
            AuthRequest::CleartextPassword => {
                payload.put_i32(3);
            }
            AuthRequest::Md5Password { salt } => {
                payload.put_i32(5);
                payload.extend_from_slice(salt);
            }
            AuthRequest::SASL { mechanisms } => {
                payload.put_i32(10);
                for mech in mechanisms {
                    write_cstring(&mut payload, mech);
                }
                payload.put_u8(0);
            }
            AuthRequest::SASLContinue { data } => {
                payload.put_i32(11);
                payload.extend_from_slice(data);
            }
            AuthRequest::SASLFinal { data } => {
                payload.put_i32(12);
                payload.extend_from_slice(data);
            }
            AuthRequest::Unknown(t) => {
                payload.put_i32(*t);
            }
        }

        Message::new(MessageType::AuthRequest, payload)
    }
}

/// Pairs of texts for the tests of code that reads SQL at byte offsets:
/// `base` (ASCII) with a character of 2, 3 or 4 bytes at every byte offset
/// from 1 to 32, and the same text with that many ASCII letters in its place,
/// which such code has to read the same way.
#[cfg(test)]
pub(crate) fn multibyte_twins(base: &str) -> Vec<(String, String)> {
    let base = format!("{base:<32}");
    let mut pairs = Vec::new();
    for (wide, letters) in [("é", "xx"), ("表", "xxx"), ("🦀", "xxxx")] {
        for at in 1..=32 {
            let (head, tail) = base.split_at(at);
            pairs.push((
                format!("{head}{wide}{tail}"),
                format!("{head}{letters}{tail}"),
            ));
        }
    }
    pairs
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_message_type_round_trip() {
        let types = vec![
            MessageType::Query,
            MessageType::Parse,
            MessageType::Bind,
            MessageType::Execute,
            MessageType::Sync,
        ];

        for msg_type in types {
            if let Some(tag) = msg_type.to_tag() {
                let decoded = MessageType::from_tag(tag);
                assert_eq!(decoded, msg_type);
            }
        }
    }

    #[test]
    fn test_encode_into_matches_encode() {
        // encode_into must produce byte-identical output to encode(), for
        // both tagged and untagged message types, and for empty payloads.
        let cases = vec![
            Message::new(MessageType::Parse, BytesMut::from(&b"stmt\0SELECT 1\0"[..])),
            Message::new(MessageType::Bind, BytesMut::from(&b"portal\0stmt\0"[..])),
            Message::new(MessageType::Describe, BytesMut::from(&b"S\0stmt"[..])),
            Message::new(
                MessageType::Execute,
                BytesMut::from(&b"portal\0\0\0\0\0"[..]),
            ),
            Message::new(MessageType::Close, BytesMut::from(&b"S\0stmt"[..])),
            Message::empty(MessageType::Sync),
            Message::empty(MessageType::Flush),
            // Untagged message type: to_tag() returns None, so encode()
            // omits the 1-byte tag entirely — encode_into must match.
            Message::empty(MessageType::Unknown(0)),
        ];

        for msg in cases {
            let expected = msg.encode();

            let mut dst = BytesMut::new();
            msg.encode_into(&mut dst);
            assert_eq!(
                dst.to_vec(),
                expected.to_vec(),
                "encode_into mismatch for {:?}",
                msg.msg_type
            );

            // encode_into must append, not overwrite, existing contents of dst.
            let mut prefixed = BytesMut::from(&b"PREFIX"[..]);
            msg.encode_into(&mut prefixed);
            let mut want = BytesMut::from(&b"PREFIX"[..]);
            want.extend_from_slice(&expected);
            assert_eq!(prefixed.to_vec(), want.to_vec());
        }
    }

    #[test]
    fn test_auth_request_tag_mapping() {
        // Regression: 'R' (AuthenticationRequest) must decode to AuthRequest,
        // not Unknown(82) — the backend client matches on this to authenticate.
        assert_eq!(MessageType::from_tag(b'R'), MessageType::AuthRequest);
        assert_eq!(MessageType::AuthRequest.to_tag(), Some(b'R'));
    }

    #[test]
    fn test_query_message() {
        let query = QueryMessage {
            query: "SELECT 1".to_string(),
        };
        let msg = query.encode();
        assert_eq!(msg.msg_type, MessageType::Query);

        let decoded = QueryMessage::parse(msg.payload).unwrap();
        assert_eq!(decoded.query, "SELECT 1");
    }

    #[test]
    fn test_error_response() {
        let mut fields = HashMap::new();
        fields.insert('S', "ERROR".to_string());
        fields.insert('C', "42P01".to_string());
        fields.insert('M', "relation does not exist".to_string());

        let err = ErrorResponse { fields };
        assert_eq!(err.severity(), Some("ERROR"));
        assert_eq!(err.code(), Some("42P01"));
        assert_eq!(err.message(), Some("relation does not exist"));
    }

    #[test]
    fn test_command_complete() {
        let cmd = CommandComplete {
            tag: "INSERT 0 5".to_string(),
        };
        assert_eq!(cmd.rows_affected(), Some(5));

        let cmd2 = CommandComplete {
            tag: "SELECT 100".to_string(),
        };
        assert_eq!(cmd2.rows_affected(), Some(100));
    }

    #[test]
    fn test_transaction_status() {
        assert_eq!(TransactionStatus::from_byte(b'I'), TransactionStatus::Idle);
        assert_eq!(
            TransactionStatus::from_byte(b'T'),
            TransactionStatus::InTransaction
        );
        assert_eq!(
            TransactionStatus::from_byte(b'E'),
            TransactionStatus::Failed
        );

        assert_eq!(TransactionStatus::Idle.to_byte(), b'I');
        assert_eq!(TransactionStatus::InTransaction.to_byte(), b'T');
        assert_eq!(TransactionStatus::Failed.to_byte(), b'E');
    }

    #[test]
    fn test_protocol_codec() {
        let codec = ProtocolCodec::new();
        let query = QueryMessage {
            query: "SELECT 1".to_string(),
        };
        let msg = query.encode();
        let encoded = codec.encode_message(&msg);

        assert!(encoded.len() > 5);
        assert_eq!(encoded[0], b'Q');
    }

    /// An unterminated cstring must surface a protocol error, not be
    /// silently treated as the full remaining buffer (as the old
    /// incremental-push loop did).
    #[test]
    fn test_read_cstring_unterminated() {
        let mut buf = BytesMut::from("not-null-terminated");
        let err = read_cstring(&mut buf).expect_err("should reject unterminated cstring");
        assert!(
            matches!(err, ProxyError::Protocol(_)),
            "expected Protocol error, got {err:?}"
        );
    }

    /// Multiple cstrings back-to-back in the same buffer must parse
    /// independently and leave the tail intact for subsequent fields.
    #[test]
    fn test_read_cstring_sequence() {
        let mut buf = BytesMut::new();
        buf.put_slice(b"first\0second\0tail");
        let a = read_cstring(&mut buf).unwrap();
        let b = read_cstring(&mut buf).unwrap();
        assert_eq!(a, "first");
        assert_eq!(b, "second");
        assert_eq!(&buf[..], b"tail");
    }

    /// A regular frame whose declared length is below the 4-byte minimum must
    /// surface a protocol error, not underflow `len - 4` and panic in
    /// `split_to`. Guards the unauthenticated hot path.
    #[test]
    fn test_decode_message_rejects_short_length() {
        let codec = ProtocolCodec::new();
        // 'Q' + length field 0 — a legal 5-byte frame with an illegal length.
        let mut buf = BytesMut::from(&b"Q\x00\x00\x00\x00"[..]);
        let err = codec
            .decode_message(&mut buf)
            .expect_err("len < 4 must be rejected");
        assert!(matches!(err, ProxyError::Protocol(_)), "got {err:?}");
        // Length 3 (still < 4) with a byte of body present.
        let mut buf = BytesMut::from(&b"Q\x00\x00\x00\x03x"[..]);
        assert!(codec.decode_message(&mut buf).is_err());
    }

    /// A startup frame shorter than the 8-byte minimum (length+version) must be
    /// rejected rather than panicking in `get_u32` / underflowing `len - 8`.
    /// This is the first packet of every connection, pre-auth.
    #[test]
    fn test_decode_startup_rejects_short_length() {
        let codec = ProtocolCodec::new();
        // Declared length 4, no version — the classic 4-byte crash probe.
        let mut buf = BytesMut::from(&b"\x00\x00\x00\x04"[..]);
        let err = codec
            .decode_startup(&mut buf)
            .expect_err("len < 8 must be rejected");
        assert!(matches!(err, ProxyError::Protocol(_)), "got {err:?}");
        // Declared length 7 (still < 8) with the bytes present.
        let mut buf = BytesMut::from(&b"\x00\x00\x00\x07\x00\x03\x00"[..]);
        assert!(codec.decode_startup(&mut buf).is_err());
    }

    /// A minimal 8-byte CancelRequest (length + protocol version only, no
    /// pid/key) must be rejected with a protocol error rather than panicking
    /// in `get_u32` ("advance out of bounds") inside the unauthenticated
    /// pre-auth handler task. Reproduces the exact wire bytes of the crash
    /// probe: length `00 00 00 08`, cancel-request magic `04 D2 16 2E`
    /// (80877102), and nothing else.
    #[test]
    fn test_decode_startup_rejects_short_cancel_request() {
        let codec = ProtocolCodec::new();
        let mut buf = BytesMut::from(&b"\x00\x00\x00\x08\x04\xD2\x16\x2E"[..]);
        let err = codec
            .decode_startup(&mut buf)
            .expect_err("truncated CancelRequest must be rejected, not panic");
        assert!(matches!(err, ProxyError::Protocol(_)), "got {err:?}");
    }

    /// A full, well-formed 16-byte CancelRequest (length + version + pid +
    /// key) must still decode successfully with the correct pid/key values.
    #[test]
    fn test_decode_startup_accepts_full_cancel_request() {
        let codec = ProtocolCodec::new();
        let mut buf = BytesMut::new();
        buf.put_u32(16); // length
        buf.put_u32(80877102); // cancel request magic
        buf.put_u32(1234); // pid
        buf.put_u32(5678); // key
        let msg = codec
            .decode_startup(&mut buf)
            .expect("well-formed CancelRequest must decode")
            .expect("must produce a message");
        match msg {
            StartupMessage::CancelRequest { pid, key } => {
                assert_eq!(pid, 1234);
                assert_eq!(key, 5678);
            }
            other => panic!("expected CancelRequest, got {other:?}"),
        }
    }

    /// BindMessage parameter values are now `Bytes` (zero-copy), not
    /// `Vec<u8>`. Round-trip a synthetic payload and confirm the
    /// parsed values match.
    #[test]
    fn test_bind_message_param_values_are_bytes() {
        let mut payload = BytesMut::new();
        // portal, statement (both empty)
        payload.put_u8(0);
        payload.put_u8(0);
        // one param format: 0 (text)
        payload.put_u16(1);
        payload.put_i16(0);
        // two params: "hi" (2 bytes) and NULL (-1)
        payload.put_u16(2);
        payload.put_i32(2);
        payload.put_slice(b"hi");
        payload.put_i32(-1);
        // zero result formats
        payload.put_u16(0);

        let bind = BindMessage::parse(payload).expect("parse failed");
        assert_eq!(bind.param_values.len(), 2);
        match &bind.param_values[0] {
            Some(b) => assert_eq!(b.as_ref(), b"hi"),
            None => panic!("first param must be Some"),
        }
        assert!(bind.param_values[1].is_none());
    }

    /// Reference implementation: the original naive `windows().any()` scan
    /// `contains_ci` used before the memchr2-accelerated rewrite. Kept only
    /// in tests so the fast path can be checked against it byte-for-byte.
    fn contains_ci_naive(haystack: &str, needle: &str) -> bool {
        if needle.is_empty() {
            return true;
        }
        if haystack.len() < needle.len() {
            return false;
        }
        haystack
            .as_bytes()
            .windows(needle.len())
            .any(|w| w.eq_ignore_ascii_case(needle.as_bytes()))
    }

    /// `contains_ci` must agree with the naive reference implementation on
    /// every input, including the tricky cases: mixed case, needle at the
    /// very end, needle longer than the haystack, an empty needle, and
    /// non-ASCII bytes (which must compare literally, never case-folded).
    #[test]
    fn test_contains_ci_matches_naive_reference() {
        let long_x = "x".repeat(64);
        let cases: &[(&str, &str)] = &[
            ("", ""),
            ("", "x"),
            ("x", ""),
            ("hello world", "WORLD"),
            ("hello world", "World"),
            ("hello world", "hello"),
            ("hello world", "d"), // needle at the very end
            ("hello world", "h"), // needle at the very start
            ("hi", "hello"),      // needle longer than haystack
            ("select * from t", "SELECT"),
            ("select * from t", "FROM"),
            ("select * from t", "where"), // absent
            ("SeLeCt Now() FROM t", "now("),
            ("aaaaaaaaaaaaaaaaab", "aab"), // many false-start first-byte matches
            ("AAAA", "aaaa"),
            ("café latte", "LATTE"), // non-ASCII haystack, ASCII needle
            ("café LATTE", "café"),  // non-ASCII needle: literal, not folded
            ("CAFÉ latte", "café"),  // non-ASCII bytes never case-fold
            ("for update", "FOR UPDATE"),
            ("... FOR SHARE", "for share"),
            (long_x.as_str(), "XX"),
            ("mixed CaSe NeEdLe here", "needle"),
        ];
        for &(haystack, needle) in cases {
            assert_eq!(
                contains_ci(haystack, needle),
                contains_ci_naive(haystack, needle),
                "mismatch for haystack={haystack:?} needle={needle:?}"
            );
        }
    }

    /// Exhaustive small-alphabet fuzz: every haystack/needle pair built from a
    /// tiny mixed-case alphabet is checked against the naive reference, to
    /// catch off-by-one errors in the memchr2 skip-scan around window
    /// boundaries that a hand-picked table might miss.
    #[test]
    fn test_contains_ci_exhaustive_small_alphabet() {
        // All strings over `alphabet` up to `max_len`, INCLUDING every
        // shorter prefix length (not just the longest) — so both "needle
        // longer than remaining haystack" and "needle at every offset"
        // shapes are exercised.
        fn all_strings(alphabet: &[char], max_len: usize) -> Vec<String> {
            let mut all = vec![String::new()];
            let mut current = vec![String::new()];
            for _ in 0..max_len {
                let mut next = Vec::new();
                for s in &current {
                    for &c in alphabet {
                        let mut t = s.clone();
                        t.push(c);
                        next.push(t);
                    }
                }
                all.extend(next.iter().cloned());
                current = next;
            }
            all
        }
        // 'é' is a deliberate non-ASCII (2-byte UTF-8) member: it must never
        // case-fold against 'E'/'e', and it exercises memchr2's first-byte
        // candidate selection on a non-ASCII lead byte.
        let alphabet = ['a', 'A', 'b', 'z', 'é'];
        let haystacks = all_strings(&alphabet, 5);
        let needles = all_strings(&alphabet, 3);
        for h in &haystacks {
            for n in &needles {
                assert_eq!(
                    contains_ci(h, n),
                    contains_ci_naive(h, n),
                    "mismatch for haystack={h:?} needle={n:?}"
                );
            }
        }
    }

    #[test]
    fn skip_leading_comments_skips_line_block_and_nested_comments() {
        for (sql, rest) in [
            ("SET a = 1", "SET a = 1"),
            ("  \n\tSET a = 1", "SET a = 1"),
            ("/* app=x */ SET a = 1", "SET a = 1"),
            ("-- note\nSET a = 1", "SET a = 1"),
            ("/* a */ -- b\n /* c */SET a = 1", "SET a = 1"),
            (
                "/* outer /* inner */ still a comment */ SET a = 1",
                "SET a = 1",
            ),
            ("/**/SELECT 1", "SELECT 1"),
            ("/*/ */SELECT 1", "SELECT 1"),
            ("SELECT 1 /* trailing */", "SELECT 1 /* trailing */"),
            ("/* unterminated SET a = 1", ""),
            ("/* outer /* inner */ SET a = 1", ""),
            ("-- no newline", ""),
            ("/*", ""),
            ("/* é */ SET a = 1", "SET a = 1"),
            ("-- note\rSET a = 1", "SET a = 1"),
            ("-- note\r\nSET a = 1", "SET a = 1"),
            ("\x0b\x0cSET a = 1", "SET a = 1"),
            ("\u{a0}SET a = 1", "\u{a0}SET a = 1"),
        ] {
            assert_eq!(skip_leading_comments(sql), rest, "{sql:?}");
            assert_eq!(skip_leading_comments_bytes(sql.as_bytes()), rest.as_bytes());
        }
    }

    #[test]
    fn leads_with_keyword_needs_a_word_boundary() {
        assert!(leads_with_keyword(b"/* app */ set a = 1", "SET"));
        assert!(leads_with_keyword(b"RESET ALL", "RESET"));
        assert!(leads_with_keyword(b"DISCARD", "DISCARD"));
        assert!(!leads_with_keyword(b"SETTINGS", "SET"));
        assert!(!leads_with_keyword(b"SET_x", "SET"));
        assert!(!leads_with_keyword("SET\u{e9}".as_bytes(), "SET"));
        assert!(!leads_with_keyword(b"SELECT 'SET'", "SET"));
        assert!(!leads_with_keyword(b"-- SET\rSELECT 1", "SET"));
    }
}

#[cfg(test)]
mod simple_query_payload_regressions {
    use super::*;

    #[test]
    fn simple_query_payload_parser_rejects_trailing_bytes() {
        for body in [b"SELECT 42\0junk".as_slice(), b"SELECT 42\0\0"] {
            assert!(
                QueryMessage::parse(BytesMut::from(body)).is_err(),
                "simple Query payload must contain exactly one CString: {body:?}"
            );
            assert_eq!(simple_query_payload_end(body), None);
        }
    }

    #[test]
    fn simple_query_payload_valid_empty_and_generic_parse_tail_remain_supported() {
        for (body, sql) in [(b"\0".as_slice(), ""), (b"SELECT 42\0", "SELECT 42")] {
            assert_eq!(
                QueryMessage::parse(BytesMut::from(body)).unwrap().query,
                sql
            );
            assert_eq!(simple_query_payload_end(body), Some(body.len() - 1));
        }
        assert_eq!(simple_query_payload_end(b"\xff\0"), Some(1));
        // query_text also inspects Parse SQL followed by type metadata.
        assert_eq!(
            query_text(b"SELECT $1\0\0\x01\0\0\0\x17"),
            Some("SELECT $1")
        );
    }
}

#[cfg(test)]
mod pg_v32_and_shard_error_tests {
    use super::*;

    #[test]
    fn cancel_key_data_handles_v30_and_v32_secrets() {
        let v30 = CancelKeyData::from_legacy(42, 0xdead_beef);
        assert_eq!(v30.as_legacy(), Some((42, 0xdead_beef)));
        let frame30 = v30.encode_cancel_frame();
        assert_eq!(frame30.len(), 16);
        assert_eq!(u32::from_be_bytes(frame30[0..4].try_into().unwrap()), 16);
        assert_eq!(
            u32::from_be_bytes(frame30[4..8].try_into().unwrap()),
            PG_CANCEL_REQUEST_CODE
        );

        let mut body32 = vec![0, 0, 1, 0]; // pid = 256
        body32.extend_from_slice(&[0xAB; 32]);
        let parsed = CancelKeyData::parse_backend_key_data(&body32).expect("32-byte key parses");
        assert_eq!(parsed.pid, 256);
        assert_eq!(parsed.as_legacy(), None);
        assert_eq!(parsed.secret.wire_len(), 32);

        let frame32 = parsed.encode_cancel_frame();
        assert_eq!(frame32.len(), 44);
        assert_eq!(u32::from_be_bytes(frame32[0..4].try_into().unwrap()), 44);
        assert_eq!(&frame32[12..44], &[0xAB; 32]);

        // Decode back via decode_startup_packet
        let mut buf = BytesMut::from(frame32.as_slice());
        let decoded = ProtocolCodec::new()
            .decode_startup_packet(&mut buf)
            .expect("decodes v3.2 cancel request")
            .expect("complete packet");
        assert_eq!(decoded, StartupPacket::CancelRequest(parsed));
        assert!(buf.is_empty());
    }

    #[test]
    fn decode_startup_packet_handles_gssenc_and_v32_params_and_legacy_rejection() {
        let codec = ProtocolCodec::new();

        // GSSENCRequest followed immediately by StartupMessage must leave Startup intact.
        let mut buf = BytesMut::new();
        buf.put_u32(8);
        buf.put_u32(PG_GSSENC_REQUEST_CODE);

        // Append PG 3.2 startup carrying a _pq_.test_opt parameter.
        let mut startup_body = BytesMut::new();
        startup_body.put_u32(PG_PROTOCOL_V3_2);
        write_cstring(&mut startup_body, "user");
        write_cstring(&mut startup_body, "alice");
        write_cstring(&mut startup_body, "_pq_.test_opt");
        write_cstring(&mut startup_body, "1");
        startup_body.put_u8(0);
        buf.put_u32((startup_body.len() + 4) as u32);
        buf.extend_from_slice(&startup_body);

        let first = codec.decode_startup_packet(&mut buf).unwrap().unwrap();
        assert_eq!(first, StartupPacket::GSSENCRequest);
        let second = codec.decode_startup_packet(&mut buf).unwrap().unwrap();
        match second {
            StartupPacket::Startup {
                protocol_version,
                params,
            } => {
                assert_eq!(protocol_version, PG_PROTOCOL_V3_2);
                assert_eq!(params.get("user").map(String::as_str), Some("alice"));
                assert_eq!(params.get("_pq_.test_opt").map(String::as_str), Some("1"));
            }
            other => panic!("expected Startup, got {other:?}"),
        }
        assert!(buf.is_empty());

        // decode_startup rejects GSSENCRequest and 32-byte cancel without desyncing buffer.
        let mut mixed = BytesMut::new();
        mixed.put_u32(8);
        mixed.put_u32(PG_GSSENC_REQUEST_CODE);
        mixed.extend_from_slice(&CancelKeyData::from_legacy(9, 10).encode_cancel_frame());
        assert!(codec.decode_startup(&mut mixed).is_err());
        let ok = codec.decode_startup(&mut mixed).unwrap().unwrap();
        assert!(matches!(
            ok,
            StartupMessage::CancelRequest { pid: 9, key: 10 }
        ));
    }

    #[test]
    fn negotiate_protocol_version_and_shard_errors_parse() {
        let mut body = BytesMut::new();
        body.put_u32(0x0003_0002);
        body.put_u32(1);
        write_cstring(&mut body, "_pq_.test_opt");
        let (ver, opts) = parse_negotiate_protocol_version(&body).expect("parses v");
        assert_eq!(ver, 0x0003_0002);
        assert_eq!(opts, vec!["_pq_.test_opt".to_string()]);

        let mut err = BytesMut::new();
        err.extend_from_slice(b"SERROR\0");
        err.extend_from_slice(b"CHD001\0");
        err.extend_from_slice(b"Mshard moved\0");
        err.extend_from_slice(b"Dshard_id=4\0");
        err.extend_from_slice(b"Hretry via router\0");
        err.put_u8(0);
        let parsed = parse_shard_error(&err).expect("HD001 parsed");
        assert_eq!(parsed.kind, ShardErrorKind::ShardMoved);
        assert!(parsed.retryable);
        assert_eq!(parsed.message.as_deref(), Some("shard moved"));
        assert_eq!(parsed.detail.as_deref(), Some("shard_id=4"));
        assert_eq!(parsed.hint.as_deref(), Some("retry via router"));

        let pg_err = b"SERROR\0C42P01\0Mmissing table\0\0";
        assert_eq!(parse_shard_error(pg_err), None);
    }
}
