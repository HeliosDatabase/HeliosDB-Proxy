//! Proof of the effective backend settings used by a result-cache lookup.
//!
//! Startup parameters alone omit role/database defaults. The actual target
//! socket must answer this bounded exchange before a cached result can be used.
//!
//! The proof (`SHOW ALL`) is taken on the connection that would run the read
//! and kept there ([`CacheScopeMemo`]) for `[cache] proof_ttl_ms`: later reads
//! reuse it while nothing but proven cacheable reads reached the connection
//! (any other statement, a `FunctionCall` or a relayed `ParameterStatus`
//! retires it). Replies to internal simple queries (`SHOW ALL` and the catalog
//! dependency resolver in `cache_deps`) are read through [`InternalReply`] into
//! one reusable buffer and streamed in place with zero per-row heap allocation.
use super::session::CacheScopeMemo;
use super::*;
use crate::catalog::{error_sqlstate, ResolverQuery, ResolverReply};
use sha2::{Digest, Sha256};
use std::cmp::Ordering as CmpOrdering;
use std::ops::Range;
use std::sync::atomic::AtomicUsize;

/// An internal probe error is not permission to execute the business query.
pub(super) enum BackendCacheScope {
    Verified([u8; 32]),
    Unsupported,
    Rejected(Vec<u8>),
    RejectedLost(Vec<u8>),
}

/// Extract the 5-byte SQLSTATE (`'C'` field) from an `ErrorResponse` body.
pub(super) fn scope_error_code(fields: &[u8]) -> Option<&[u8]> {
    error_sqlstate(fields)
}

/// Size of the last complete settings-proof reply read in this process: the
/// next probe reads into one allocation of about that size instead of growing
/// its buffer from scratch. A hint only; a reply of any size within the budget
/// is read.
static PROOF_REPLY_BYTES: AtomicUsize = AtomicUsize::new(0);

/// [`PROOF_REPLY_BYTES`] for the catalog dependency resolver's replies.
static RESOLVER_REPLY_BYTES: AtomicUsize = AtomicUsize::new(0);

/// Smallest buffer an internal exchange reads into.
const MIN_PROOF_BUFFER: usize = 8 * 1024;

/// One frame of an [`InternalReply`]: its tag and where the whole frame (tag,
/// length and body) lies in the reader's buffer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct InternalFrame {
    pub(super) tag: u8,
    pub(super) range: Range<usize>,
}

impl InternalFrame {
    /// Where the frame's body lies in the reader's buffer.
    pub(super) fn body(&self) -> Range<usize> {
        self.range.start + 5..self.range.end
    }
}

/// Multi-reply buffered frame reader for internal simple queries sent on a
/// backend connection (`SHOW ALL` and `cache_deps::ResolverQuery`).
///
/// Bytes from the backend are read into one `BytesMut` and frames are parsed in
/// place without copying. Frames of the current reply remain accessible via
/// [`Self::reply`]; [`Self::next_reply`] advances to the next pipelined reply,
/// and [`Self::rest`] returns any trailing bytes (e.g. async notifications)
/// belonging to the client relay.
pub(super) struct InternalReply {
    buf: BytesMut,
    /// Where the next frame starts.
    pos: usize,
    /// Where the current reply's first frame starts.
    start: usize,
}

impl InternalReply {
    /// Create a reader whose buffer starts with room for `capacity` bytes.
    pub(super) fn with_capacity(capacity: usize) -> Self {
        Self {
            buf: BytesMut::with_capacity(capacity),
            pos: 0,
            start: 0,
        }
    }

    /// Read the next whole frame of the current reply from `stream`.
    /// `max_frame` bounds one frame; `max_bytes` bounds the current reply's
    /// total bytes (checked from the header before awaiting the body).
    pub(super) async fn next_frame<S: AsyncRead + Unpin>(
        &mut self,
        stream: &mut S,
        max_frame: usize,
        max_bytes: usize,
        what: &str,
    ) -> Result<InternalFrame> {
        loop {
            let available = self.buf.len() - self.pos;
            let wanted = match backend_frame_len(&self.buf[self.pos..], max_frame)? {
                Some(len) => {
                    let end = (self.pos - self.start)
                        .checked_add(len + 1)
                        .ok_or_else(|| {
                            ProxyError::Protocol(format!("{what} response size overflow"))
                        })?;
                    if end > max_bytes {
                        return Err(ProxyError::Protocol(format!(
                            "{what} response exceeds byte limit"
                        )));
                    }
                    if available > len {
                        let frame = InternalFrame {
                            tag: self.buf[self.pos],
                            range: self.pos..self.pos + len + 1,
                        };
                        self.pos += len + 1;
                        return Ok(frame);
                    }
                    len + 1 - available
                }
                None => 5 - available,
            };
            let spare = self.buf.capacity() - self.buf.len();
            if spare < wanted {
                self.buf.reserve(wanted.max(self.buf.len()));
            }
            let n = stream
                .read_buf(&mut self.buf)
                .await
                .map_err(|e| ProxyError::Network(format!("{what} read error: {e}")))?;
            if n == 0 {
                return Err(ProxyError::Network(format!(
                    "{what} read error: the backend closed the connection"
                )));
            }
        }
    }

    /// Borrow the bytes of `range` in the buffer.
    pub(super) fn bytes(&self, range: Range<usize>) -> &[u8] {
        &self.buf[range]
    }

    /// Borrow the current reply's frames read so far, from its first frame.
    pub(super) fn reply(&self) -> &[u8] {
        &self.buf[self.start..self.pos]
    }

    /// Offset where the current reply starts in the buffer.
    pub(super) fn reply_start(&self) -> usize {
        self.start
    }

    /// Mark the end of the current reply so the next frame starts the next reply.
    pub(super) fn next_reply(&mut self) {
        self.start = self.pos;
    }

    /// Trailing bytes read past the last consumed internal reply.
    pub(super) fn rest(&self) -> &[u8] {
        &self.buf[self.pos..]
    }
}

/// Settings required for a valid proof: standard PostgreSQL settings a partial
/// `SHOW ALL` implementation lacks. Matched ASCII-case-insensitively so both
/// PostgreSQL (`DateStyle`, `TimeZone`) and HeliosDB-Nano (`datestyle`,
/// `timezone`) succeed.
const REQUIRED_SETTINGS: [&str; 7] = [
    "search_path",
    "row_security",
    "DateStyle",
    "TimeZone",
    "client_encoding",
    "standard_conforming_strings",
    "server_version",
];

/// Bitmask covering every entry in [`REQUIRED_SETTINGS`].
const ALL_REQUIRED: u8 = (1 << REQUIRED_SETTINGS.len()) - 1;
const ROW_SECURITY_BIT: u8 = 1 << 1;
const SERVER_VERSION_BIT: u8 = 1 << 6;
const MIN_SETTINGS_COLS: usize = 2;
const MAX_SETTINGS_COLS: usize = 8;

/// Domain tag for the streaming normalized-lowercase settings digest.
const SETTINGS_DOMAIN: &[u8] = b"helios-query-cache-effective-settings-v2";

/// Compare two ASCII setting names ignoring ASCII case.
///
/// Using strict `CmpOrdering::Less` between consecutive names both matches
/// PostgreSQL's `guc_name_compare` ordering (`SHOW ALL`) and automatically
/// rejects case-variant duplicates such as `"DateStyle"` + `"datestyle"`.
fn cmp_setting_name(a: &[u8], b: &[u8]) -> CmpOrdering {
    a.iter()
        .map(u8::to_ascii_lowercase)
        .cmp(b.iter().map(u8::to_ascii_lowercase))
}

/// Whether a `RowDescription` body matches `SHOW ALL`: between 2 and 8 text
/// columns, starting with `name`/`variable` and `setting`/`value`.
fn settings_columns(body: &[u8]) -> Option<usize> {
    let cols_bytes: [u8; 2] = body.get(..2)?.try_into().ok()?;
    let col_count = u16::from_be_bytes(cols_bytes) as usize;
    if !(MIN_SETTINGS_COLS..=MAX_SETTINGS_COLS).contains(&col_count) {
        return None;
    }
    let mut rest = &body[2..];
    for idx in 0..col_count {
        let end = rest.iter().position(|&b| b == 0)?;
        let col_name = &rest[..end];
        let valid_name = match idx {
            0 => {
                col_name.eq_ignore_ascii_case(b"name") || col_name.eq_ignore_ascii_case(b"variable")
            }
            1 => {
                col_name.eq_ignore_ascii_case(b"setting") || col_name.eq_ignore_ascii_case(b"value")
            }
            _ => !col_name.is_empty(),
        };
        if !valid_name {
            return None;
        }
        rest = &rest[end + 1..];
        let meta = rest.get(..18)?;
        if idx < 2 {
            let type_oid = u32::from_be_bytes(meta[6..10].try_into().ok()?);
            if !matches!(type_oid, 0 | 19 | 25 | 1043 | 1042) || meta[16..18] != [0, 0] {
                return None;
            }
        }
        rest = &rest[18..];
    }
    rest.is_empty().then_some(col_count)
}

/// Parse a `SHOW ALL` `DataRow` body's `(name, setting)` slices in place:
/// `arity` fields where the first two are non-NULL UTF-8 without NUL bytes,
/// trailing fields may be NULL or text, nothing trailing, and the setting name
/// contains only ASCII `[A-Za-z0-9_.-]`.
fn setting_row(body: &[u8], arity: usize) -> Option<(&str, &str)> {
    let cols_bytes: [u8; 2] = body.get(..2)?.try_into().ok()?;
    if u16::from_be_bytes(cols_bytes) as usize != arity {
        return None;
    }
    let mut rest = &body[2..];
    let mut name = "";
    let mut setting = "";
    for idx in 0..arity {
        let len = i32::from_be_bytes(rest.get(..4)?.try_into().ok()?);
        rest = &rest[4..];
        if idx < 2 {
            let len = usize::try_from(len).ok()?;
            let value = std::str::from_utf8(rest.get(..len)?).ok()?;
            if value.as_bytes().contains(&0) {
                return None;
            }
            if idx == 0 {
                name = value;
            } else {
                setting = value;
            }
            rest = &rest[len..];
        } else if len >= 0 {
            let len = len as usize;
            let _ = rest.get(..len)?;
            rest = &rest[len..];
        }
    }
    if !rest.is_empty()
        || name.is_empty()
        || !name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'.' | b'-'))
    {
        return None;
    }
    Some((name, setting))
}

fn is_show_all_complete(body: &[u8]) -> bool {
    body == b"SHOW\0"
        || body == b"SHOW ALL\0"
        || body
            .strip_prefix(b"SELECT ")
            .and_then(|s| s.strip_suffix(b"\0"))
            .is_some_and(|digits| !digits.is_empty() && digits.iter().all(u8::is_ascii_digit))
}

/// Feed normalized ASCII-lowercase `name` and exact `value` into `hash` with
/// zero heap allocations.
fn hash_setting_normalized(hash: &mut Sha256, name: &str, value: &str) {
    hash.update((name.len() as u64).to_be_bytes());
    let mut lower = [0u8; 64];
    for chunk in name.as_bytes().chunks(lower.len()) {
        for (dst, &src) in lower[..chunk.len()].iter_mut().zip(chunk.iter()) {
            *dst = src.to_ascii_lowercase();
        }
        hash.update(&lower[..chunk.len()]);
    }
    hash.update((value.len() as u64).to_be_bytes());
    hash.update(value.as_bytes());
}

fn seeded_hash(startup: &[u8; 32], node: &str) -> Sha256 {
    let mut hash = Sha256::new();
    hash.update(SETTINGS_DOMAIN);
    hash.update(startup);
    hash.update((node.len() as u64).to_be_bytes());
    hash.update(node.as_bytes());
    hash
}

/// Zero-allocation streaming `SHOW ALL` reply verifier and SHA-256 hasher.
///
/// While incoming rows arrive in strict ASCII-case-insensitive order
/// (`cmp_setting_name(prev, cur) == Ordering::Less`, as PostgreSQL's `SHOW ALL`
/// emits them), normalized lowercase setting names and values are hashed
/// directly into `Sha256` with zero `Vec` allocations. If a backend emits rows
/// out of order, [`Self::namespace`] falls back to sorting borrowed slices from
/// the reply buffer and rejecting case-insensitive duplicates, producing the
/// identical digest.
struct ScopeReply {
    hash: Sha256,
    /// Byte range of the previous row's setting name within `reply`.
    previous: Option<Range<usize>>,
    /// True while every row seen so far arrived in strict case-insensitive `<` order.
    in_order: bool,
    /// Bitmask of [`REQUIRED_SETTINGS`] seen so far.
    required: u8,
    columns: Option<usize>,
    saw_crdb_version: bool,
    complete: bool,
    refused: bool,
}

impl ScopeReply {
    fn new(startup: &[u8; 32], node: &str) -> Self {
        Self {
            hash: seeded_hash(startup, node),
            previous: None,
            in_order: true,
            required: 0,
            columns: None,
            saw_crdb_version: false,
            complete: false,
            refused: false,
        }
    }

    fn frame(&mut self, reply: &[u8], tag: u8, body: Range<usize>) {
        match tag {
            b'T' if self.columns.is_none() && !self.complete => {
                self.columns = settings_columns(&reply[body]);
                self.refused |= self.columns.is_none();
            }
            b'D' if self.columns.is_some() && !self.complete => {
                let arity = self.columns.expect("checked is_some");
                let Some((name, value)) = setting_row(&reply[body], arity) else {
                    self.refused = true;
                    return;
                };
                if name.eq_ignore_ascii_case("crdb_version") {
                    self.saw_crdb_version = true;
                }
                if let Some(bit) = REQUIRED_SETTINGS
                    .iter()
                    .position(|req| req.eq_ignore_ascii_case(name))
                {
                    self.required |= 1 << bit;
                }
                if !self.in_order {
                    return;
                }
                let at = name.as_ptr() as usize - reply.as_ptr() as usize;
                let ordered = self.previous.as_ref().is_none_or(|prev| {
                    cmp_setting_name(&reply[prev.clone()], name.as_bytes()) == CmpOrdering::Less
                });
                if ordered {
                    hash_setting_normalized(&mut self.hash, name, value);
                    self.previous = Some(at..at + name.len());
                } else {
                    self.in_order = false;
                }
            }
            b'C' if self.columns.is_some()
                && !self.complete
                && is_show_all_complete(&reply[body]) =>
            {
                self.complete = true;
            }
            _ => self.refused = true,
        }
    }

    fn namespace(self, reply: &[u8], startup: &[u8; 32], node: &str) -> Option<[u8; 32]> {
        let arity = self.columns?;
        let effective_required = if arity == 3 && !self.saw_crdb_version {
            self.required
        } else if self.saw_crdb_version {
            self.required | ROW_SECURITY_BIT | SERVER_VERSION_BIT
        } else {
            self.required | ROW_SECURITY_BIT
        };
        if self.refused || !self.complete || effective_required != ALL_REQUIRED {
            return None;
        }
        if self.in_order {
            return Some(self.hash.finalize().into());
        }
        let mut rows = Vec::new();
        let mut rest = reply;
        while rest.len() >= 5 {
            let len = u32::from_be_bytes([rest[1], rest[2], rest[3], rest[4]]) as usize;
            let frame = rest.get(..len.checked_add(1)?)?;
            if frame[0] == b'D' {
                rows.push(setting_row(frame.get(5..)?, arity)?);
            }
            rest = &rest[frame.len()..];
        }
        rows.sort_unstable_by(|a, b| cmp_setting_name(a.0.as_bytes(), b.0.as_bytes()));
        if rows
            .windows(2)
            .any(|pair| pair[0].0.eq_ignore_ascii_case(pair[1].0))
        {
            return None;
        }
        let mut hash = seeded_hash(startup, node);
        for (name, value) in rows {
            hash_setting_normalized(&mut hash, name, value);
        }
        Some(hash.finalize().into())
    }
}

/// `SHOW ALL` SQLSTATEs indicating only that the backend does not support `SHOW ALL`
/// (native execution remains safe). Non-PG engines (e.g. QuestDB) may emit `00000`
/// or `XX000` on `ErrorResponse`; PostgreSQL never sends `00000` inside `ErrorResponse`.
const UNSUPPORTED_SHOW_ALL: [&[u8]; 7] = [
    b"00000", b"0A000", b"42601", b"42704", b"42883", b"42P01", b"XX000",
];

struct ProofTarget<'a> {
    startup: &'a [u8; 32],
    node: &'a str,
    max_frame: usize,
    max_bytes: usize,
}

impl ProxyServer {
    /// Prove (or reuse within `[cache] proof_ttl_ms` / `backend_context_immutable`)
    /// the effective-settings namespace of the backend connection a cached read
    /// would execute on.
    pub(super) async fn cache_backend_namespace(
        client: &mut ClientStream,
        backend: &mut BackendConn,
        session: &ClientSession,
        state: &ServerState,
        node: &str,
    ) -> Result<BackendCacheScope> {
        Self::cache_backend_exchange(client, backend, session, state, node, None)
            .await
            .map(|(scope, _)| scope)
    }

    /// Prove or reuse the connection's settings scope, and optionally run
    /// `resolve` (`ResolverQuery`) in the **same `write_all`** alongside
    /// `SHOW ALL` when a proof is due, or as a single-query exchange when
    /// [`CacheScopeMemo`] / `backend_context_immutable` already holds a fresh proof.
    pub(super) async fn cache_backend_exchange(
        client: &mut ClientStream,
        backend: &mut BackendConn,
        session: &ClientSession,
        state: &ServerState,
        node: &str,
        resolve: Option<&ResolverQuery>,
    ) -> Result<(BackendCacheScope, Option<ResolverReply>)> {
        #[cfg(test)]
        if let Some(namespace) = backend.cache_scope_test_override {
            let resolved = match resolve {
                Some(query) => {
                    Self::internal_exchange(client, backend, session, state, None, Some(query))
                        .await?
                        .1
                }
                None => None,
            };
            #[cfg(feature = "query-cache")]
            {
                let (immutable, ttl) = {
                    let live = state.live_config.load();
                    (
                        live.cache.backend_context_immutable,
                        Duration::from_millis(live.cache.proof_ttl_ms),
                    )
                };
                if immutable || !ttl.is_zero() {
                    let role = session.role_scope().await;
                    session.record_lease_verified_scope(
                        namespace,
                        node,
                        &role,
                        immutable,
                        std::time::Instant::now(),
                    );
                }
            }
            return Ok((BackendCacheScope::Verified(namespace), resolved));
        }
        if backend.cache_scope_unsupported {
            return Ok((BackendCacheScope::Unsupported, None));
        }
        let (immutable, ttl) = {
            let live = state.live_config.load();
            (
                live.cache.backend_context_immutable,
                Duration::from_millis(live.cache.proof_ttl_ms),
            )
        };
        let reused_scope = if immutable {
            backend.cache_scope_verified.map(|proof| proof.namespace)
        } else if let Some(memo) = backend.cache_scope_memo {
            if backend.response_buf.is_empty()
                && memo.at.elapsed() < ttl
                && memo.parameter_changes == session.parameter_changes.load(Ordering::Relaxed)
            {
                state
                    .metrics
                    .cache_scope_proofs_reused
                    .fetch_add(1, Ordering::Relaxed);
                Some(memo.namespace)
            } else {
                backend.cache_scope_memo = None;
                None
            }
        } else {
            None
        };
        if let Some(namespace) = reused_scope {
            let resolved = match resolve {
                Some(query) => {
                    Self::internal_exchange(client, backend, session, state, None, Some(query))
                        .await?
                        .1
                }
                None => None,
            };
            #[cfg(feature = "query-cache")]
            if immutable || !ttl.is_zero() {
                let role = session.role_scope().await;
                session.record_lease_verified_scope(
                    namespace,
                    node,
                    &role,
                    immutable,
                    std::time::Instant::now(),
                );
            }
            return Ok((BackendCacheScope::Verified(namespace), resolved));
        }

        state
            .metrics
            .cache_scope_proofs
            .fetch_add(1, Ordering::Relaxed);
        let parameter_changes = session.parameter_changes.load(Ordering::Relaxed);
        let startup = *Self::cache_startup_namespace(session).await;
        let (scope, resolved) =
            Self::internal_exchange(client, backend, session, state, Some(node), resolve).await?;
        if let Some(BackendCacheScope::Verified(namespace)) = &scope {
            let now = std::time::Instant::now();
            if !immutable
                && !ttl.is_zero()
                && session.parameter_changes.load(Ordering::Relaxed) == parameter_changes
            {
                backend.cache_scope_memo = Some(CacheScopeMemo {
                    namespace: *namespace,
                    startup,
                    at: now,
                    parameter_changes,
                });
            }
            #[cfg(feature = "query-cache")]
            if (immutable || !ttl.is_zero())
                && session.parameter_changes.load(Ordering::Relaxed) == parameter_changes
            {
                let role = session.role_scope().await;
                session.record_lease_verified_scope(*namespace, node, &role, immutable, now);
            }
        }
        Ok((scope.unwrap_or(BackendCacheScope::Unsupported), resolved))
    }

    async fn internal_exchange(
        client: &mut ClientStream,
        backend: &mut BackendConn,
        session: &ClientSession,
        state: &ServerState,
        prove: Option<&str>,
        resolve: Option<&ResolverQuery>,
    ) -> Result<(Option<BackendCacheScope>, Option<ResolverReply>)> {
        Self::finish_pending_backend_frames(client, backend, session, state).await?;
        let startup = *Self::cache_startup_namespace(session).await;
        let max_bytes = state
            .limits
            .max_pending_bytes
            .min(state.live_config.load().cache.max_backend_context_bytes);
        let max_frame = state.limits.max_backend_frame_bytes.min(max_bytes);
        let mut rejected: Option<Vec<u8>> = None;
        let exchange = async {
            let mut wire = Vec::new();
            if prove.is_some() {
                wire.extend_from_slice(
                    &crate::protocol::QueryMessage {
                        query: "SHOW ALL".to_string(),
                    }
                    .encode()
                    .encode(),
                );
            }
            if let Some(query) = resolve {
                wire.extend_from_slice(&query.wire());
            }
            backend
                .stream
                .write_all(&wire)
                .await
                .map_err(|e| ProxyError::Network(format!("cache scope write error: {e}")))?;
            // Neither SHOW ALL nor the read-only catalog resolver alters session
            // settings: preserve settings_baseline and any active CacheScopeMemo.
            backend.unnamed_destroyed_keeping_settings();
            let hint = prove.map_or(0, |_| PROOF_REPLY_BYTES.load(Ordering::Relaxed))
                + resolve.map_or(0, |_| RESOLVER_REPLY_BYTES.load(Ordering::Relaxed));
            let mut reader =
                InternalReply::with_capacity(hint.max(MIN_PROOF_BUFFER).min(max_bytes.max(5)));
            let scope = match prove {
                Some(node) => Some(
                    Self::read_settings_proof(
                        (client, backend, session, state),
                        &mut reader,
                        ProofTarget {
                            startup: &startup,
                            node,
                            max_frame,
                            max_bytes,
                        },
                        &mut rejected,
                    )
                    .await?,
                ),
                None => None,
            };
            let resolved = match resolve {
                Some(query) => {
                    reader.next_reply();
                    let mut parser = query.parser();
                    loop {
                        let frame = reader
                            .next_frame(
                                &mut backend.stream,
                                max_frame,
                                max_bytes,
                                "cache dependency resolver",
                            )
                            .await?;
                        match frame.tag {
                            b'Z' => {
                                if reader.bytes(frame.body()) != b"I" {
                                    return Err(ProxyError::Protocol(
                                        "cache dependency resolver did not end idle".to_string(),
                                    ));
                                }
                                RESOLVER_REPLY_BYTES.store(reader.reply().len(), Ordering::Relaxed);
                                break Some(parser.finish());
                            }
                            b'A' | b'N' | b'S' => {
                                Self::relay_internal_async(
                                    client,
                                    session,
                                    state,
                                    reader.bytes(frame.range.clone()),
                                )
                                .await?
                            }
                            tag => parser.frame(tag, reader.bytes(frame.body())),
                        }
                    }
                }
                None => None,
            };
            backend.response_buf.extend_from_slice(reader.rest());
            Ok((scope, resolved))
        };
        let result = tokio::time::timeout(state.limits.reprepare_timeout, exchange)
            .await
            .map_err(|_| ProxyError::Network("Backend read timeout: cache scope probe".to_string()))
            .and_then(std::convert::identity);
        match (result, rejected) {
            (Err(_), Some(error)) => Ok((Some(BackendCacheScope::RejectedLost(error)), None)),
            (result, _) => result,
        }
    }

    async fn read_settings_proof(
        (client, backend, session, state): (
            &mut ClientStream,
            &mut BackendConn,
            &ClientSession,
            &ServerState,
        ),
        reader: &mut InternalReply,
        target: ProofTarget<'_>,
        rejected: &mut Option<Vec<u8>>,
    ) -> Result<BackendCacheScope> {
        let ProofTarget {
            startup,
            node,
            max_frame,
            max_bytes,
        } = target;
        let mut proof = ScopeReply::new(startup, node);
        loop {
            let frame = reader
                .next_frame(&mut backend.stream, max_frame, max_bytes, "cache scope")
                .await?;
            let body = frame.body();
            match frame.tag {
                b'Z' => {
                    if reader.bytes(body.clone()) != b"I" {
                        return Err(ProxyError::Protocol(
                            "cache scope probe did not end idle".to_string(),
                        ));
                    }
                    if let Some(mut error) = rejected.take() {
                        backend.cache_scope_verified = None;
                        error.extend_from_slice(reader.bytes(frame.range));
                        return Ok(BackendCacheScope::Rejected(error));
                    }
                    PROOF_REPLY_BYTES.store(reader.reply().len(), Ordering::Relaxed);
                    let namespace = proof.namespace(reader.reply(), startup, node);
                    backend.cache_scope_unsupported = namespace.is_none();
                    backend.cache_scope_verified =
                        namespace.map(|namespace| crate::pool::SettingsProof {
                            namespace,
                            startup: *startup,
                            proven_at: std::time::Instant::now(),
                        });
                    return Ok(match namespace {
                        Some(scope) => BackendCacheScope::Verified(scope),
                        None => BackendCacheScope::Unsupported,
                    });
                }
                b'E' => {
                    let code = scope_error_code(reader.bytes(body.clone())).ok_or_else(|| {
                        ProxyError::Protocol("malformed cache scope ErrorResponse".to_string())
                    })?;
                    if !UNSUPPORTED_SHOW_ALL.contains(&code) && rejected.is_none() {
                        *rejected = Some(reader.bytes(frame.range.clone()).to_vec());
                    }
                    proof.refused = true;
                }
                b'A' | b'N' | b'S' => {
                    Self::relay_internal_async(client, session, state, reader.bytes(frame.range))
                        .await?
                }
                tag => {
                    let at = reader.reply_start();
                    proof.frame(reader.reply(), tag, body.start - at..body.end - at);
                }
            }
        }
    }

    async fn relay_internal_async(
        client: &mut ClientStream,
        session: &ClientSession,
        state: &ServerState,
        frame: &[u8],
    ) -> Result<()> {
        if frame.first() == Some(&b'S') {
            session.parameter_changes.fetch_add(1, Ordering::Relaxed);
            #[cfg(feature = "query-cache")]
            session.clear_lease_verified_scope();
        }
        client
            .write_all(frame)
            .await
            .map_err(|e| ProxyError::Network(format!("cache scope client write error: {e}")))?;
        state
            .metrics
            .bytes_sent
            .fetch_add(frame.len() as u64, Ordering::Relaxed);
        Ok(())
    }
}

pub(crate) fn prove_show_all_namespace(
    reply: &[u8],
    startup: &[u8; 32],
    node: &str,
) -> Option<[u8; 32]> {
    let mut proof = ScopeReply::new(startup, node);
    let mut pos = 0usize;
    while let Some(head) = reply.get(pos..pos + 5) {
        let len = u32::from_be_bytes([head[1], head[2], head[3], head[4]]) as usize;
        let end = pos.checked_add(1)?.checked_add(len)?;
        if end > reply.len() {
            return None;
        }
        proof.frame(reply, head[0], pos + 5..end);
        pos = end;
    }
    if pos != reply.len() {
        return None;
    }
    proof.namespace(reply, startup, node)
}

#[cfg(test)]
pub(in crate::server) fn prove_show_all_for_test(
    reply: &[u8],
    startup: &[u8; 32],
    node: &str,
) -> Option<[u8; 32]> {
    prove_show_all_namespace(reply, startup, node)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn wire(tag: u8, body: &[u8]) -> Vec<u8> {
        let mut out = vec![tag];
        out.extend_from_slice(&((body.len() + 4) as u32).to_be_bytes());
        out.extend_from_slice(body);
        out
    }

    fn columns() -> Vec<u8> {
        let mut out = 3u16.to_be_bytes().to_vec();
        for name in ["name", "setting", "description"] {
            out.extend_from_slice(name.as_bytes());
            out.push(0);
            out.extend_from_slice(&0u32.to_be_bytes());
            out.extend_from_slice(&0u16.to_be_bytes());
            out.extend_from_slice(&25u32.to_be_bytes());
            out.extend_from_slice(&(-1i16).to_be_bytes());
            out.extend_from_slice(&(-1i32).to_be_bytes());
            out.extend_from_slice(&0u16.to_be_bytes());
        }
        out
    }

    fn row(name: &str, setting: &str, description: &str) -> Vec<u8> {
        let mut out = 3u16.to_be_bytes().to_vec();
        for part in [name, setting, description] {
            out.extend_from_slice(&(part.len() as i32).to_be_bytes());
            out.extend_from_slice(part.as_bytes());
        }
        out
    }

    fn entries(path: &str) -> Vec<(&str, &str)> {
        vec![
            ("search_path", path),
            ("row_security", "on"),
            ("DateStyle", "ISO, MDY"),
            ("TimeZone", "UTC"),
            ("client_encoding", "UTF8"),
            ("standard_conforming_strings", "on"),
            ("server_version", "18.4"),
        ]
    }

    fn frames(rows: &[(&str, &str)], description: &str) -> Vec<u8> {
        let mut out = wire(b'T', &columns());
        for (name, setting) in rows {
            out.extend(wire(b'D', &row(name, setting, description)));
        }
        out.extend(wire(b'C', b"SHOW\0"));
        out
    }

    fn prove(reply: &[u8], startup: &[u8; 32], node: &str) -> (Option<[u8; 32]>, bool) {
        let mut proof = ScopeReply::new(startup, node);
        let mut at = 0;
        while at < reply.len() {
            let len =
                u32::from_be_bytes([reply[at + 1], reply[at + 2], reply[at + 3], reply[at + 4]])
                    as usize;
            if reply[at] == b'E' {
                proof.refused = true;
            } else {
                proof.frame(&reply[..at + len + 1], reply[at], at + 5..at + len + 1);
            }
            at += len + 1;
        }
        let streamed = proof.in_order;
        (proof.namespace(reply, startup, node), streamed)
    }

    fn reply(path: &str, reverse: bool) -> Vec<u8> {
        let mut rows = entries(path);
        if reverse {
            rows.reverse();
        }
        frames(&rows, if reverse { "changed" } else { "" })
    }

    #[test]
    fn effective_scope_canonicalizes_settings_but_partitions_actual_context() {
        let a = prove(&reply("first", false), &[1; 32], "node-a").0;
        assert!(a.is_some());
        assert_eq!(a, prove(&reply("first", true), &[1; 32], "node-a").0);
        assert_ne!(a, prove(&reply("second", false), &[1; 32], "node-a").0);
        assert_ne!(a, prove(&reply("first", false), &[2; 32], "node-a").0);
        assert_ne!(a, prove(&reply("first", false), &[1; 32], "node-b").0);
    }

    #[test]
    fn postgresql_ordered_rows_stream_without_allocating_and_match_fallback_sort() {
        let mut ordered = entries("first");
        ordered.push(("datestyle_shadow", "x"));
        ordered.push(("Zeta", "1"));
        ordered.push(("alpha", "2"));
        ordered.sort_by(|a, b| cmp_setting_name(a.0.as_bytes(), b.0.as_bytes()));
        let names: Vec<&str> = ordered.iter().map(|(name, _)| *name).collect();
        assert_eq!(names[..3], ["alpha", "client_encoding", "DateStyle"]);

        let (fast, streamed) = prove(&frames(&ordered, "d"), &[3; 32], "n");
        assert!(
            streamed,
            "PostgreSQL's order must stream directly into SHA-256"
        );
        assert!(fast.is_some());

        let mut shuffled = ordered.clone();
        shuffled.rotate_left(4);
        shuffled.swap(0, 5);
        let (slow, streamed) = prove(&frames(&shuffled, "other"), &[3; 32], "n");
        assert!(!streamed, "out-of-order reply uses fallback sort");
        assert_eq!(fast, slow);
    }

    #[test]
    fn required_settings_are_matched_case_insensitively_and_case_duplicates_rejected() {
        // HeliosDB-Nano 4.42 emits lowercase `datestyle` and `timezone`.
        let lower_owned: Vec<(String, &str)> = entries("first")
            .into_iter()
            .map(|(name, val)| (name.to_ascii_lowercase(), val))
            .collect();
        let mut lower: Vec<(&str, &str)> = lower_owned
            .iter()
            .map(|(name, val)| (name.as_str(), *val))
            .collect();
        lower.sort_by(|a, b| cmp_setting_name(a.0.as_bytes(), b.0.as_bytes()));
        let (nano_ns, streamed) = prove(&frames(&lower, ""), &[0; 32], "n");
        assert!(streamed);
        assert!(nano_ns.is_some());

        // Adjacent case-variant duplicate (`DateStyle` followed by `datestyle`)
        // fails strict `Ordering::Less` and is rejected by the fallback check.
        let mut dup_adj = entries("first");
        dup_adj.sort_by(|a, b| cmp_setting_name(a.0.as_bytes(), b.0.as_bytes()));
        let idx = dup_adj.iter().position(|(n, _)| *n == "DateStyle").unwrap();
        dup_adj.insert(idx + 1, ("datestyle", "ISO, DMY"));
        assert!(prove(&frames(&dup_adj, ""), &[0; 32], "n").0.is_none());

        // Non-adjacent case-variant duplicate is also rejected.
        let mut dup_far = entries("first");
        dup_far.push(("datestyle", "ISO, DMY"));
        assert!(prove(&frames(&dup_far, ""), &[0; 32], "n").0.is_none());
    }

    #[test]
    fn effective_scope_refuses_duplicate_malformed_and_partial_replies() {
        let mut rows = entries("first");
        rows.push(("search_path", "second"));
        assert!(prove(&frames(&rows, ""), &[0; 32], "n").0.is_none());
        let complete = reply("first", false);
        for extra in [
            wire(b'T', &columns()),
            wire(b'C', b"SHOW\0"),
            wire(b'E', b"error"),
            wire(b'D', &row("x", "v", "")),
        ] {
            let bad = [complete.clone(), extra].concat();
            assert!(prove(&bad, &[0; 32], "n").0.is_none());
        }
        let partial: Vec<_> = entries("first")
            .into_iter()
            .filter(|(name, _)| *name != "row_security")
            .collect();
        assert!(prove(&frames(&partial, ""), &[0; 32], "n").0.is_none());
        let null = [
            wire(b'T', &columns()),
            wire(b'D', b"\0\x03\xff\xff\xff\xff"),
            wire(b'C', b"SHOW\0"),
        ]
        .concat();
        assert!(prove(&null, &[0; 32], "n").0.is_none());
        let early = [wire(b'D', &row("x", "v", "")), complete].concat();
        assert!(prove(&early, &[0; 32], "n").0.is_none());
    }

    #[tokio::test]
    async fn drip_fed_frames_read_whole_and_the_rest_is_kept() {
        let segment = [
            reply("first", false),
            wire(b'Z', b"I"),
            wire(b'A', b"\0\0\0\x07chan\0hi\0"),
        ]
        .concat();
        let (expected, _) = prove(&reply("first", false), &[1; 32], "n");
        for chunk in [1usize, 3, 7, 64] {
            let (mut tx, mut rx) = tokio::io::duplex(4096);
            let bytes = segment.clone();
            let writer = tokio::spawn(async move {
                for piece in bytes.chunks(chunk) {
                    tx.write_all(piece).await.unwrap();
                    tx.flush().await.unwrap();
                    tokio::task::yield_now().await;
                }
                tx
            });
            let mut reader = InternalReply::with_capacity(0);
            let mut proof = ScopeReply::new(&[1; 32], "n");
            loop {
                let frame = reader
                    .next_frame(&mut rx, 1 << 20, 1 << 20, "test")
                    .await
                    .unwrap();
                if frame.tag == b'Z' {
                    break;
                }
                let at = reader.reply_start();
                let body = frame.body();
                proof.frame(reader.reply(), frame.tag, body.start - at..body.end - at);
            }
            let reply_frames = &reader.reply()[..reader.reply().len() - 6];
            assert_eq!(
                proof.namespace(reply_frames, &[1; 32], "n"),
                expected,
                "chunk {chunk}"
            );
            let _tx = writer.await.unwrap();
            let rest = reader.rest().to_vec();
            assert!(
                wire(b'A', b"\0\0\0\x07chan\0hi\0").starts_with(&rest),
                "chunk {chunk}"
            );
        }
    }

    #[tokio::test]
    async fn a_notice_right_after_ready_is_left_to_the_relay() {
        let notice = wire(b'N', b"SNOTICE\0Mafter\0\0");
        let segment = [reply("first", false), wire(b'Z', b"I"), notice.clone()].concat();
        let (mut tx, mut rx) = tokio::io::duplex(1 << 16);
        tx.write_all(&segment).await.unwrap();
        let mut reader = InternalReply::with_capacity(segment.len());
        loop {
            if reader
                .next_frame(&mut rx, 1 << 20, 1 << 20, "test")
                .await
                .unwrap()
                .tag
                == b'Z'
            {
                break;
            }
        }
        assert_eq!(reader.rest(), notice);
    }

    #[tokio::test]
    async fn the_budget_and_the_end_of_the_stream_are_errors() {
        let whole = [reply("first", false), wire(b'Z', b"I")].concat();
        let (mut tx, mut rx) = tokio::io::duplex(1 << 16);
        tx.write_all(&whole).await.unwrap();
        let mut reader = InternalReply::with_capacity(0);
        let error = loop {
            match reader
                .next_frame(&mut rx, 1 << 20, 128, "cache scope")
                .await
            {
                Ok(_) => continue,
                Err(e) => break e,
            }
        };
        assert!(
            matches!(&error, ProxyError::Protocol(m) if m.contains("exceeds byte limit")),
            "{error}"
        );
        let (tx, mut rx) = tokio::io::duplex(64);
        drop(tx);
        let mut reader = InternalReply::with_capacity(0);
        let error = reader
            .next_frame(&mut rx, 1 << 20, 1 << 20, "cache scope")
            .await
            .unwrap_err();
        assert!(matches!(error, ProxyError::Network(_)), "{error}");
    }

    #[test]
    fn non_text_trailing_columns_and_00000_show_all_error_are_tolerated() {
        let mut cols = 4u16.to_be_bytes().to_vec();
        for (name, oid) in [
            ("variable", 1042u32),
            ("value", 1043u32),
            ("flags", 1009u32),
            ("builtin", 16u32),
        ] {
            cols.extend_from_slice(name.as_bytes());
            cols.push(0);
            cols.extend_from_slice(&0u32.to_be_bytes());
            cols.extend_from_slice(&0u16.to_be_bytes());
            cols.extend_from_slice(&oid.to_be_bytes());
            cols.extend_from_slice(&(-1i16).to_be_bytes());
            cols.extend_from_slice(&(-1i32).to_be_bytes());
            cols.extend_from_slice(&0u16.to_be_bytes());
        }
        assert_eq!(settings_columns(&cols), Some(4));
        assert!(UNSUPPORTED_SHOW_ALL.contains(&&b"00000"[..]));
        assert!(UNSUPPORTED_SHOW_ALL.contains(&&b"XX000"[..]));
    }
}
