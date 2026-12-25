//! Backend PostgreSQL client.
//!
//! Originates simple-query SQL against a backend node. Frames every
//! message through the existing `crate::protocol` types so we keep a
//! single wire-protocol implementation in the crate.
//!
//! The code path here is distinct from the client data path
//! (`ProxyServer::forward_simple_query` / `forward_extended_batch` in
//! `src/server/relay.rs`), which relays client frames over the session's
//! own backend connections. This path originates SQL on its own
//! connections for **internal TR management** queries (health check,
//! `pg_is_in_recovery()`, `pg_promote()`, WAL-position probes, failover
//! replay, session-state restoration).

use super::auth::{md5_password_response, Scram};
use super::error::{BackendError, BackendResult};
use super::stream::Stream;
use super::tls::{negotiate, TlsMode};
use super::types::{encode_literal, ParamValue, TextValue};
use crate::protocol::{Message, MessageType, ProtocolCodec};
use crate::transaction_journal::{JournalEntry, JournalValue, WireProtocol};
use bytes::{Buf, BufMut, BytesMut};
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

/// Bytes moved at a time when a frame is streamed rather than held whole: the
/// `COPY` data chunk, and the drain of an oversized DataRow (whose buffer
/// then never grows past this).
const STREAM_CHUNK_BYTES: usize = 64 * 1024;

/// Backend connection parameters.
#[derive(Debug, Clone)]
pub struct BackendConfig {
    /// Hostname (also used for TLS SNI).
    pub host: String,
    /// TCP port.
    pub port: u16,
    /// PostgreSQL user.
    pub user: String,
    /// PostgreSQL password. If `None`, only `AuthenticationOk` (no
    /// password required) is accepted.
    pub password: Option<String>,
    /// Target database. If `None`, connects to the user's default.
    pub database: Option<String>,
    /// Application name reported via the `application_name` startup
    /// parameter. Defaults to `heliosdb-proxy` when `None`.
    pub application_name: Option<String>,
    /// TLS policy.
    pub tls_mode: TlsMode,
    /// Connect-timeout ceiling (covers DNS + TCP + TLS + startup).
    pub connect_timeout: Duration,
    /// Per-query ceiling (round-trip from Query send to ReadyForQuery).
    pub query_timeout: Duration,
    /// Shared rustls `ClientConfig` — build once via
    /// `super::tls::default_client_config` and reuse across connections.
    pub tls_config: Arc<rustls::ClientConfig>,
}

impl BackendConfig {
    pub fn address(&self) -> String {
        format!("{}:{}", self.host, self.port)
    }
}

/// An established, authenticated client connection to a backend.
pub struct BackendClient {
    stream: Stream,
    /// Parameter values the server sent during startup (client_encoding,
    /// server_version, TimeZone, …). Useful for diagnostics.
    pub server_parameters: std::collections::HashMap<String, String>,
    /// BackendKeyData cached for potential cancel requests.
    pub backend_pid: Option<u32>,
    pub backend_secret: Option<u32>,
    /// Per-query timeout resolved from [`BackendConfig::query_timeout`] at
    /// connect time (O-02). Zero means "unset" and falls back to 30 s.
    query_timeout: Duration,
    /// What the server reported about the most recent query, cleared before
    /// each run.
    last: LastOutcome,
}

/// What the server reported about one query.
#[derive(Default)]
struct LastOutcome {
    /// SQLSTATE (`'C'` field, e.g. `"42P01"`) of its `ErrorResponse`.
    sqlstate: Option<String>,
    /// Transaction status of its final `ReadyForQuery`. `None` while the
    /// answer has not been read to its end.
    ready: Option<u8>,
}

impl BackendClient {
    /// Borrow the underlying backend stream (used by split COPY streaming).
    pub(crate) fn stream_mut(&mut self) -> &mut Stream {
        &mut self.stream
    }

    /// Connect, TLS-negotiate, authenticate, and drain server-initialisation
    /// frames through `ReadyForQuery`. On success the client is idle and
    /// ready to run SQL.
    pub async fn connect(cfg: &BackendConfig) -> BackendResult<Self> {
        Self::connect_with_sni(cfg, None).await
    }

    /// Connect using an explicit TLS SNI server name when `tls_sni` is `Some`
    /// (falling back to `cfg.host` otherwise).
    pub async fn connect_with_sni(
        cfg: &BackendConfig,
        tls_sni: Option<&str>,
    ) -> BackendResult<Self> {
        Self::connect_noting(cfg, tls_sni, &mut None).await
    }

    /// [`Self::connect_with_sni`] that leaves the SQLSTATE of the error a
    /// running server refused the login with in `refusal`.
    pub(crate) async fn connect_noting(
        cfg: &BackendConfig,
        tls_sni: Option<&str>,
        refusal: &mut Option<String>,
    ) -> BackendResult<Self> {
        let connect = Self::connect_inner(cfg, tls_sni, refusal);
        tokio::time::timeout(cfg.connect_timeout, connect)
            .await
            .map_err(|_| {
                BackendError::Io(std::io::Error::new(
                    std::io::ErrorKind::TimedOut,
                    format!(
                        "connect to {} exceeded {:?}",
                        cfg.address(),
                        cfg.connect_timeout
                    ),
                ))
            })?
    }

    async fn connect_inner(
        cfg: &BackendConfig,
        tls_sni: Option<&str>,
        refusal: &mut Option<String>,
    ) -> BackendResult<Self> {
        let tcp = TcpStream::connect(cfg.address()).await?;
        let sni = tls_sni.unwrap_or(&cfg.host);
        let mut stream = negotiate(tcp, cfg.tls_mode, cfg.tls_config.clone(), sni).await?;

        // Send StartupMessage (protocol 3.0).
        let startup = build_startup(cfg);
        stream.write_all(&startup).await?;

        let mut server_parameters = std::collections::HashMap::new();
        let mut backend_pid = None;
        let mut backend_secret = None;
        let mut buffer = BytesMut::with_capacity(4096);
        let codec = ProtocolCodec::new();
        let mut scram_state: Option<Scram> = None;

        loop {
            let msg = read_one(&mut stream, &mut buffer, &codec).await?;
            match msg.msg_type {
                MessageType::AuthRequest => {
                    handle_auth(&mut stream, &msg, cfg, &mut scram_state).await?;
                }
                MessageType::ParameterStatus => {
                    if let Some((k, v)) = parse_parameter_status(&msg.payload) {
                        server_parameters.insert(k, v);
                    }
                }
                MessageType::BackendKeyData => {
                    if msg.payload.len() >= 8 {
                        backend_pid =
                            Some(u32::from_be_bytes(msg.payload[0..4].try_into().unwrap()));
                        backend_secret =
                            Some(u32::from_be_bytes(msg.payload[4..8].try_into().unwrap()));
                    }
                }
                MessageType::ReadyForQuery => {
                    return Ok(Self {
                        stream,
                        server_parameters,
                        backend_pid,
                        backend_secret,
                        query_timeout: cfg.query_timeout,
                        last: LastOutcome {
                            sqlstate: None,
                            ready: msg.payload.first().copied(),
                        },
                    });
                }
                MessageType::ErrorResponse => {
                    *refusal = crate::catalog::error_sqlstate(&msg.payload)
                        .map(|code| String::from_utf8_lossy(code).into_owned());
                    return Err(BackendError::BackendError(error_message(&msg.payload)));
                }
                MessageType::NoticeResponse => {
                    // Ignore warnings during startup.
                }
                MessageType::Unknown(b'v') => {
                    if let Some((newest_minor, unsupported)) =
                        crate::protocol::parse_negotiate_protocol_version(&msg.payload)
                    {
                        tracing::debug!(
                            newest_minor,
                            ?unsupported,
                            "backend sent NegotiateProtocolVersion during startup"
                        );
                    }
                }
                other => {
                    return Err(BackendError::Protocol(format!(
                        "unexpected message during startup: {:?}",
                        other
                    )));
                }
            }
        }
    }

    /// Run a simple-query (SQL text) and collect every resulting row
    /// into a `QueryResult`. For statements that don't return rows
    /// (DDL, `SET`, etc.) `rows` will be empty and `command_tag`
    /// carries the completion string.
    pub async fn simple_query(&mut self, sql: &str) -> BackendResult<QueryResult> {
        self.run_query(sql).await
    }

    /// Run a simple-query and capture the raw PostgreSQL wire response frames
    /// (`RowDescription` + `DataRow` + `CommandComplete` + `ReadyForQuery`) up
    /// to `max_bytes`. Returns `Ok(None)` if the response exceeded `max_bytes`
    /// while cleanly draining to `ReadyForQuery`, or `Some((wire_bytes, row_count))`.
    pub async fn simple_query_wire(
        &mut self,
        sql: &str,
        max_bytes: usize,
    ) -> BackendResult<Option<(Vec<u8>, usize)>> {
        self.last = LastOutcome::default();
        let t = self.stream_query_timeout();
        tokio::time::timeout(
            t,
            Self::run_query_wire_inner(&mut self.stream, sql, max_bytes, &mut self.last),
        )
        .await
        .map_err(|_| {
            BackendError::Io(std::io::Error::new(
                std::io::ErrorKind::TimedOut,
                format!("query exceeded {:?}: {}", t, truncate(sql, 64)),
            ))
        })?
    }

    /// Like `simple_query`, but stores at most `max_rows` rows and at most
    /// `max_bytes` cell bytes (the text bytes of the stored values; NULL counts
    /// 0). Past either cap the remaining messages are still read up to
    /// `ReadyForQuery` but not stored or parsed, so the connection is left in
    /// protocol sync and reusable, and the result reports what was cut.
    /// A result that exactly fits the caps is not truncated.
    pub async fn simple_query_bounded(
        &mut self,
        sql: &str,
        max_rows: usize,
        max_bytes: usize,
    ) -> BackendResult<BoundedQueryResult> {
        let (result, truncation) = self
            .run_query_bounded(
                sql,
                Some(ResultBounds {
                    max_rows,
                    max_bytes,
                }),
            )
            .await?;
        Ok(BoundedQueryResult { result, truncation })
    }

    /// Whether the server reads a backslash in a plain `'...'` as an escape.
    fn reads_backslashes(&self) -> bool {
        self.server_parameters
            .get("standard_conforming_strings")
            .is_some_and(|value| value == "off")
    }

    /// Like `simple_query` but substitutes `$1`, `$2`, … with
    /// text-format literals before sending. We stick to simple-query
    /// rather than the extended protocol to keep the surface narrow.
    pub async fn query_with_params(
        &mut self,
        sql: &str,
        params: &[ParamValue],
    ) -> BackendResult<QueryResult> {
        let substituted = interpolate_params(sql, params, self.reads_backslashes())?;
        self.run_query(&substituted).await
    }

    /// [`Self::query_with_params`] with the result caps of
    /// [`Self::simple_query_bounded`]: the gateways' parameterised path, which
    /// must not buffer a result past its `max_result_rows` / `max_result_bytes`.
    pub async fn query_with_params_bounded(
        &mut self,
        sql: &str,
        params: &[ParamValue],
        max_rows: usize,
        max_bytes: usize,
    ) -> BackendResult<BoundedQueryResult> {
        let substituted = interpolate_params(sql, params, self.reads_backslashes())?;
        self.simple_query_bounded(&substituted, max_rows, max_bytes)
            .await
    }

    /// Replay an entry using its captured wire protocol. Simple-query batches
    /// remain one unmodified `Query`, preserving PostgreSQL's batch semantics.
    /// Extended entries retain their declared OIDs and bound bytes, including
    /// entries with no parameters. Older library-created journals defaulted
    /// `protocol` to `Simple` even when carrying parameters; preserve their
    /// historical extended execution rather than dropping or interpolating them.
    /// Transaction-ending SQL is refused before any bytes are sent, including
    /// in old persisted journals: the replay driver owns the enclosing transaction.
    pub async fn execute_journal_entry(
        &mut self,
        entry: &JournalEntry,
    ) -> BackendResult<QueryResult> {
        match crate::replay_sql::boundaries(&entry.statement) {
            Ok(boundaries) if !boundaries.may_commit && !boundaries.ends_tx => {}
            _ => {
                return Err(BackendError::Protocol(
                    "journal entry may end the replay transaction or has ambiguous SQL boundaries"
                        .into(),
                ));
            }
        }
        if entry.protocol == WireProtocol::Simple
            && entry.parameters.is_empty()
            && entry.param_types.is_empty()
        {
            self.simple_query(&entry.statement).await
        } else {
            self.execute_journaled(&entry.statement, &entry.param_types, &entry.parameters)
                .await
        }
    }

    /// Execute one journaled statement through the extended protocol (TR-07
    /// committed-history replay): unnamed `Parse` carrying the parameter type
    /// OIDs the original client declared, `Bind` with every value in the
    /// format it was captured in (text or binary, byte for byte), `Describe`
    /// portal, `Execute`, `Sync`. Nothing is interpolated, so arrays,
    /// binary-encoded values and odd text all reproduce exactly.
    pub async fn execute_journaled(
        &mut self,
        sql: &str,
        param_types: &[u32],
        params: &[JournalValue],
    ) -> BackendResult<QueryResult> {
        self.last.ready = None;
        let t = self.stream_query_timeout();
        tokio::time::timeout(
            t,
            Self::execute_journaled_inner(&mut self.stream, sql, param_types, params),
        )
        .await
        .map_err(|_| {
            BackendError::Io(std::io::Error::new(
                std::io::ErrorKind::TimedOut,
                format!("statement exceeded {:?}: {}", t, truncate(sql, 64)),
            ))
        })?
    }

    async fn execute_journaled_inner(
        stream: &mut Stream,
        sql: &str,
        param_types: &[u32],
        params: &[JournalValue],
    ) -> BackendResult<QueryResult> {
        let mut batch = BytesMut::with_capacity(64 + sql.len());
        // Parse (unnamed statement)
        let mut p = BytesMut::with_capacity(sql.len() + 8 + param_types.len() * 4);
        p.put_u8(0);
        p.extend_from_slice(sql.as_bytes());
        p.put_u8(0);
        p.put_u16(param_types.len() as u16);
        for t in param_types {
            p.put_u32(*t);
        }
        Message::new(MessageType::Parse, p).encode_into(&mut batch);
        // Bind (unnamed portal ← unnamed statement)
        let encoded: Vec<(i16, Option<Vec<u8>>)> = params.iter().map(journal_param_wire).collect();
        let mut b = BytesMut::with_capacity(
            16 + encoded
                .iter()
                .map(|(_, v)| v.as_ref().map(|v| v.len() + 4).unwrap_or(4))
                .sum::<usize>(),
        );
        b.put_u8(0);
        b.put_u8(0);
        b.put_u16(encoded.len() as u16);
        for (format, _) in &encoded {
            b.put_i16(*format);
        }
        b.put_u16(encoded.len() as u16);
        for (_, value) in &encoded {
            match value {
                None => b.put_i32(-1),
                Some(v) => {
                    b.put_i32(v.len() as i32);
                    b.extend_from_slice(v);
                }
            }
        }
        b.put_u16(0); // result columns: text
        Message::new(MessageType::Bind, b).encode_into(&mut batch);
        // Describe portal, Execute, Sync
        let mut d = BytesMut::with_capacity(2);
        d.put_u8(b'P');
        d.put_u8(0);
        Message::new(MessageType::Describe, d).encode_into(&mut batch);
        let mut e = BytesMut::with_capacity(5);
        e.put_u8(0);
        e.put_i32(0);
        Message::new(MessageType::Execute, e).encode_into(&mut batch);
        Message::empty(MessageType::Sync).encode_into(&mut batch);
        stream.write_all(&batch).await?;

        let mut buffer = BytesMut::with_capacity(8192);
        let codec = ProtocolCodec::new();
        let mut columns: Vec<ColumnMeta> = Vec::new();
        let mut rows: Vec<Vec<TextValue>> = Vec::new();
        let mut command_tag = String::new();
        let mut last_error: Option<String> = None;
        loop {
            let msg = read_one(stream, &mut buffer, &codec).await?;
            match msg.msg_type {
                MessageType::RowDescription => columns = parse_row_description(&msg.payload),
                MessageType::DataRow => rows.push(parse_data_row(&msg.payload, columns.len())?),
                MessageType::CommandComplete | MessageType::Close => {
                    command_tag = parse_cstring(&msg.payload);
                }
                MessageType::EmptyQueryResponse => command_tag = String::new(),
                MessageType::ErrorResponse if last_error.is_none() => {
                    last_error = Some(error_message(&msg.payload));
                }
                MessageType::NoticeResponse => {
                    tracing::debug!(notice = %error_message(&msg.payload), "backend notice");
                }
                MessageType::ReadyForQuery => {
                    if let Some(e) = last_error {
                        return Err(BackendError::BackendError(e));
                    }
                    return Ok(QueryResult {
                        columns,
                        rows,
                        command_tag,
                    });
                }
                // ParseComplete / BindComplete / NoData / ParameterDescription /
                // PortalSuspended / ParameterStatus: nothing to keep.
                _ => {}
            }
        }
    }

    /// Shorthand for a scalar lookup: runs `sql`, expects 1 column, 1 row.
    pub async fn query_scalar(&mut self, sql: &str) -> BackendResult<TextValue> {
        let res = self.simple_query(sql).await?;
        if res.rows.len() != 1 {
            return Err(BackendError::Protocol(format!(
                "expected 1 row, got {}",
                res.rows.len()
            )));
        }
        if res.columns.len() != 1 {
            return Err(BackendError::Protocol(format!(
                "expected 1 column, got {}",
                res.columns.len()
            )));
        }
        Ok(res
            .rows
            .into_iter()
            .next()
            .unwrap()
            .into_iter()
            .next()
            .unwrap())
    }

    /// Run a statement with no result set (DDL, SET, DO). Returns the
    /// command tag (e.g. `"SET"`, `"CREATE TABLE"`).
    pub async fn execute(&mut self, sql: &str) -> BackendResult<String> {
        let res = self.simple_query(sql).await?;
        Ok(res.command_tag)
    }

    /// Bulk-load rows via `COPY <table> [(cols)] FROM STDIN` (text format).
    /// `data` is the pre-encoded COPY text payload (rows already tab-delimited,
    /// escaped, and newline-terminated; no trailing `\.`). Returns the row count
    /// from the `COPY n` command tag.
    ///
    /// On ANY failure the connection is drained back to `ReadyForQuery`, so a
    /// caller can fall back to per-row INSERTs cleanly — `COPY` is atomic, so a
    /// failed load leaves zero rows behind (no double-insert risk).
    pub async fn copy_in(&mut self, copy_sql: &str, data: &[u8]) -> BackendResult<u64> {
        self.last.ready = None;
        // Bulk loads can run long; give COPY a generous ceiling vs the 30s
        // management-query default.
        let t = Duration::from_secs(600);
        tokio::time::timeout(t, Self::copy_in_inner(&mut self.stream, copy_sql, data))
            .await
            .map_err(|_| {
                BackendError::Io(std::io::Error::new(
                    std::io::ErrorKind::TimedOut,
                    format!("COPY exceeded {:?}", t),
                ))
            })?
    }

    async fn copy_in_inner(stream: &mut Stream, copy_sql: &str, data: &[u8]) -> BackendResult<u64> {
        // 1. Send the COPY ... FROM STDIN command as a simple Query.
        let mut payload = BytesMut::with_capacity(copy_sql.len() + 1);
        payload.extend_from_slice(copy_sql.as_bytes());
        payload.put_u8(0);
        stream
            .write_all(&Message::new(MessageType::Query, payload).encode())
            .await?;

        let mut buffer = BytesMut::with_capacity(8192);
        let codec = ProtocolCodec::new();

        // 2. Expect CopyInResponse. Its tag 'G' isn't in the shared decoder, so
        //    it surfaces as Unknown(b'G'). An ErrorResponse here means the
        //    backend rejected COPY (e.g. unsupported) — drain to RFQ and surface
        //    a recoverable error so the caller falls back to INSERTs.
        loop {
            let msg = read_one(stream, &mut buffer, &codec).await?;
            match msg.msg_type {
                MessageType::Unknown(b'G') => break,
                MessageType::ErrorResponse => {
                    let e = error_message(&msg.payload);
                    Self::drain_to_ready(stream, &mut buffer, &codec).await?;
                    return Err(BackendError::BackendError(e));
                }
                MessageType::ReadyForQuery => {
                    return Err(BackendError::Protocol(
                        "COPY: ReadyForQuery before CopyInResponse".into(),
                    ));
                }
                _ => {} // NoticeResponse / ParameterStatus / etc — keep waiting
            }
        }

        // 3. Stream the payload as CopyData frames, then CopyDone.
        let mut off = 0;
        while off < data.len() {
            let end = (off + STREAM_CHUNK_BYTES).min(data.len());
            let mut p = BytesMut::with_capacity(end - off);
            p.extend_from_slice(&data[off..end]);
            stream
                .write_all(&Message::new(MessageType::CopyData, p).encode())
                .await?;
            off = end;
        }
        stream
            .write_all(&Message::new(MessageType::CopyDone, BytesMut::new()).encode())
            .await?;

        // 4. Read to ReadyForQuery: CommandComplete "COPY n" or ErrorResponse.
        let mut tag = String::new();
        let mut last_error = None;
        loop {
            let msg = read_one(stream, &mut buffer, &codec).await?;
            match msg.msg_type {
                MessageType::CommandComplete | MessageType::Close => {
                    tag = parse_cstring(&msg.payload);
                }
                MessageType::ErrorResponse => {
                    last_error = Some(error_message(&msg.payload));
                }
                MessageType::ReadyForQuery => {
                    if let Some(e) = last_error {
                        return Err(BackendError::BackendError(e));
                    }
                    // "COPY n" -> n
                    let n = tag
                        .rsplit(' ')
                        .next()
                        .and_then(|s| s.parse::<u64>().ok())
                        .unwrap_or(0);
                    return Ok(n);
                }
                _ => {}
            }
        }
    }

    async fn drain_to_ready(
        stream: &mut Stream,
        buffer: &mut BytesMut,
        codec: &ProtocolCodec,
    ) -> BackendResult<()> {
        loop {
            if read_one(stream, buffer, codec).await?.msg_type == MessageType::ReadyForQuery {
                return Ok(());
            }
        }
    }

    async fn run_query(&mut self, sql: &str) -> BackendResult<QueryResult> {
        self.run_query_bounded(sql, None).await.map(|(r, _)| r)
    }

    async fn run_query_bounded(
        &mut self,
        sql: &str,
        bounds: Option<ResultBounds>,
    ) -> BackendResult<(QueryResult, Truncation)> {
        self.last = LastOutcome::default();
        let t = self.stream_query_timeout();
        tokio::time::timeout(
            t,
            Self::run_query_inner(&mut self.stream, sql, bounds, &mut self.last),
        )
        .await
        .map_err(|_| {
            BackendError::Io(std::io::Error::new(
                std::io::ErrorKind::TimedOut,
                format!("query exceeded {:?}: {}", t, truncate(sql, 64)),
            ))
        })?
    }

    /// SQLSTATE code (`'C'` field, e.g. `"42P01"` or `"0A000"`) reported by
    /// the backend on the most recent failed query, if any.
    pub fn last_error_sqlstate(&self) -> Option<&str> {
        self.last.sqlstate.as_deref()
    }

    /// Whether the server reported the session as idle (outside a
    /// transaction) after the most recent query. `false` also when that
    /// query's answer was not read to its end.
    pub(crate) fn is_idle(&self) -> bool {
        self.last.ready == Some(b'I')
    }

    fn stream_query_timeout(&self) -> Duration {
        Self::effective_query_timeout(self.query_timeout)
    }

    /// Resolve the management-query timeout (O-02). `BackendConfig::query_timeout`
    /// is honored on every `run_query`; a zero value (unset/forgotten by a
    /// constructor) falls back to the historical 30 s default.
    fn effective_query_timeout(configured: Duration) -> Duration {
        if configured.is_zero() {
            Duration::from_secs(30)
        } else {
            configured
        }
    }

    async fn run_query_inner(
        stream: &mut Stream,
        sql: &str,
        bounds: Option<ResultBounds>,
        last: &mut LastOutcome,
    ) -> BackendResult<(QueryResult, Truncation)> {
        // Build and send a Query message (tag 'Q', payload = SQL + \0).
        let mut payload = BytesMut::with_capacity(sql.len() + 1);
        payload.extend_from_slice(sql.as_bytes());
        payload.put_u8(0);
        let frame = Message::new(MessageType::Query, payload).encode();
        stream.write_all(&frame).await?;
        Self::read_result(stream, bounds, last).await
    }

    async fn run_query_wire_inner(
        stream: &mut Stream,
        sql: &str,
        max_bytes: usize,
        last: &mut LastOutcome,
    ) -> BackendResult<Option<(Vec<u8>, usize)>> {
        let mut payload = BytesMut::with_capacity(sql.len() + 1);
        payload.extend_from_slice(sql.as_bytes());
        payload.put_u8(0);
        let frame = Message::new(MessageType::Query, payload).encode();
        stream.write_all(&frame).await?;

        let mut buffer = BytesMut::with_capacity(8192);
        let codec = ProtocolCodec::new();
        let mut out = Vec::with_capacity(4096.min(max_bytes));
        let mut oversize = max_bytes == 0;
        let mut data_rows: usize = 0;
        let mut command_rows: Option<usize> = None;
        let mut last_error: Option<String> = None;

        loop {
            let msg = read_one(stream, &mut buffer, &codec).await?;
            match msg.msg_type {
                MessageType::RowDescription
                | MessageType::DataRow
                | MessageType::CommandComplete
                | MessageType::Close
                | MessageType::EmptyQueryResponse
                | MessageType::ReadyForQuery => {
                    if msg.msg_type == MessageType::DataRow {
                        data_rows += 1;
                    } else if matches!(
                        msg.msg_type,
                        MessageType::CommandComplete | MessageType::Close
                    ) {
                        let tag = parse_cstring(&msg.payload);
                        if let Some(n) =
                            tag.rsplit(' ').next().and_then(|s| s.parse::<usize>().ok())
                        {
                            command_rows = Some(n);
                        }
                    }
                    if !oversize {
                        let encoded = msg.encode();
                        if out.len().saturating_add(encoded.len()) <= max_bytes {
                            out.extend_from_slice(&encoded);
                        } else {
                            oversize = true;
                            out = Vec::new();
                        }
                    }
                    if msg.msg_type == MessageType::ReadyForQuery {
                        last.ready = msg.payload.first().copied();
                        if let Some(e) = last_error {
                            return Err(BackendError::BackendError(e));
                        }
                        return Ok(if oversize {
                            None
                        } else {
                            Some((out, command_rows.unwrap_or(data_rows)))
                        });
                    }
                }
                MessageType::ErrorResponse => {
                    if last.sqlstate.is_none() {
                        last.sqlstate = crate::catalog::error_sqlstate(&msg.payload)
                            .and_then(|c| std::str::from_utf8(c).ok())
                            .map(str::to_owned);
                    }
                    last_error = Some(error_message(&msg.payload));
                }
                _ => {}
            }
        }
    }

    /// Run `sql` through the extended protocol with `params` bound as text
    /// (`None` = SQL NULL), keeping at most `max_rows` rows and `max_bytes`
    /// cell bytes like [`Self::simple_query_bounded`]. Unlike
    /// [`Self::query_with_params_bounded`] nothing is interpolated: the
    /// statement text goes in an unnamed `Parse` with every parameter type
    /// left to the server, and each value travels in the `Bind` as its own
    /// length-prefixed field, so no value can be read as SQL whatever the
    /// session's `standard_conforming_strings`. The unnamed statement and
    /// portal leave no session state after the closing `Sync`.
    pub async fn query_bound_bounded(
        &mut self,
        sql: &str,
        params: &[Option<&str>],
        max_rows: usize,
        max_bytes: usize,
    ) -> BackendResult<BoundedQueryResult> {
        self.last = LastOutcome::default();
        let count = u16::try_from(params.len()).map_err(|_| {
            BackendError::Protocol(format!(
                "{} parameters exceed the protocol's 65535",
                params.len()
            ))
        })?;
        let bounds = Some(ResultBounds {
            max_rows,
            max_bytes,
        });
        let t = self.stream_query_timeout();
        let (result, truncation) = tokio::time::timeout(
            t,
            Self::bound_query_inner(&mut self.stream, sql, count, params, bounds, &mut self.last),
        )
        .await
        .map_err(|_| {
            BackendError::Io(std::io::Error::new(
                std::io::ErrorKind::TimedOut,
                format!("query exceeded {:?}: {}", t, truncate(sql, 64)),
            ))
        })??;
        Ok(BoundedQueryResult { result, truncation })
    }

    async fn bound_query_inner(
        stream: &mut Stream,
        sql: &str,
        count: u16,
        params: &[Option<&str>],
        bounds: Option<ResultBounds>,
        last: &mut LastOutcome,
    ) -> BackendResult<(QueryResult, Truncation)> {
        let values: usize = params.iter().map(|v| 4 + v.map_or(0, str::len)).sum();
        let mut batch = BytesMut::with_capacity(64 + sql.len() + values);
        // Parse: unnamed statement, no declared parameter types.
        let mut p = BytesMut::with_capacity(sql.len() + 4);
        p.put_u8(0);
        p.extend_from_slice(sql.as_bytes());
        p.put_u8(0);
        p.put_u16(0);
        Message::new(MessageType::Parse, p).encode_into(&mut batch);
        // Bind: unnamed portal and statement, every parameter in text format
        // (no format codes), every result column in text format.
        let mut b = BytesMut::with_capacity(8 + values);
        b.put_u8(0);
        b.put_u8(0);
        b.put_u16(0);
        b.put_u16(count);
        for value in params {
            match value {
                None => b.put_i32(-1),
                Some(v) => {
                    let len = i32::try_from(v.len()).map_err(|_| {
                        BackendError::Protocol("a parameter exceeds the protocol's 2 GiB".into())
                    })?;
                    b.put_i32(len);
                    b.extend_from_slice(v.as_bytes());
                }
            }
        }
        b.put_u16(0);
        Message::new(MessageType::Bind, b).encode_into(&mut batch);
        let mut d = BytesMut::with_capacity(2);
        d.put_u8(b'P');
        d.put_u8(0);
        Message::new(MessageType::Describe, d).encode_into(&mut batch);
        let mut e = BytesMut::with_capacity(5);
        e.put_u8(0);
        e.put_i32(0);
        Message::new(MessageType::Execute, e).encode_into(&mut batch);
        Message::empty(MessageType::Sync).encode_into(&mut batch);
        stream.write_all(&batch).await?;
        Self::read_result(stream, bounds, last).await
    }

    /// Read one statement's answer up to `ReadyForQuery`: its rows (within
    /// `bounds`), command tag and last error. Extended-protocol
    /// acknowledgements (`ParseComplete`, `BindComplete`, `NoData`) carry
    /// nothing and are skipped.
    async fn read_result(
        stream: &mut Stream,
        bounds: Option<ResultBounds>,
        last: &mut LastOutcome,
    ) -> BackendResult<(QueryResult, Truncation)> {
        let mut buffer = BytesMut::with_capacity(8192);
        let codec = ProtocolCodec::new();
        let mut columns: Vec<ColumnMeta> = Vec::new();
        let mut rows: Vec<Vec<TextValue>> = Vec::new();
        let mut command_tag = String::new();
        let mut last_error: Option<String> = None;
        let mut truncation = Truncation::default();
        let mut stored_bytes: usize = 0;

        loop {
            let msg = match bounds {
                None => read_one(stream, &mut buffer, &codec).await?,
                Some(b) => {
                    // The most payload a DataRow may carry and still fit the
                    // remaining byte budget; 0 once a cap is reached, so
                    // every further row is drained, not buffered.
                    let limit = if truncation.is_truncated() || rows.len() >= b.max_rows {
                        0
                    } else {
                        b.max_bytes
                            .saturating_sub(stored_bytes)
                            .saturating_add(data_row_overhead(columns.len()))
                    };
                    match read_one_bounded(stream, &mut buffer, &codec, limit).await? {
                        Some(msg) => msg,
                        None => {
                            // A row drained unbuffered: it is past a cap
                            // (the first cap it hit is named, as for a row
                            // read whole).
                            if !truncation.is_truncated() {
                                if rows.len() >= b.max_rows {
                                    truncation.row_limit_hit = true;
                                } else {
                                    truncation.byte_limit_hit = true;
                                }
                            }
                            continue;
                        }
                    }
                }
            };
            match msg.msg_type {
                // Both 'T' (RowDescription) and 'C' (CommandComplete)
                // may appear; from_tag conflates T with… nothing. It
                // DOES conflate D with Describe, but on a server→client
                // frame the D tag here is always DataRow in practice,
                // because we only arrive at run_query_inner after the
                // startup handshake and the server never sends Describe.
                MessageType::RowDescription => {
                    columns = parse_row_description(&msg.payload);
                }
                // Past a cap a row is only read off the wire to keep the
                // connection in sync: parsing or storing it would spend the
                // memory the cap exists to bound.
                MessageType::DataRow if truncation.is_truncated() => {}
                MessageType::DataRow => match bounds {
                    None => rows.push(parse_data_row(&msg.payload, columns.len())?),
                    Some(b) if rows.len() >= b.max_rows => {
                        truncation.row_limit_hit = true;
                    }
                    Some(b) => {
                        let row = parse_data_row(&msg.payload, columns.len())?;
                        let row_bytes = row_text_bytes(&row);
                        if stored_bytes
                            .checked_add(row_bytes)
                            .is_some_and(|total| total <= b.max_bytes)
                        {
                            stored_bytes += row_bytes;
                            rows.push(row);
                        } else {
                            truncation.byte_limit_hit = true;
                        }
                    }
                },
                // PG tag 'C' = CommandComplete (server → client). The
                // shared MessageType enum also has Close (client → server)
                // under the same tag; again, the direction fixes the
                // ambiguity at runtime.
                MessageType::CommandComplete | MessageType::Close => {
                    command_tag = parse_cstring(&msg.payload);
                }
                MessageType::EmptyQueryResponse => {
                    command_tag = String::new();
                }
                MessageType::ErrorResponse => {
                    if last.sqlstate.is_none() {
                        last.sqlstate = crate::catalog::error_sqlstate(&msg.payload)
                            .and_then(|c| std::str::from_utf8(c).ok())
                            .map(str::to_owned);
                    }
                    last_error = Some(error_message(&msg.payload));
                }
                MessageType::NoticeResponse => {
                    tracing::debug!(notice = %error_message(&msg.payload), "backend notice");
                }
                MessageType::ReadyForQuery => {
                    last.ready = msg.payload.first().copied();
                    if let Some(e) = last_error {
                        return Err(BackendError::BackendError(e));
                    }
                    return Ok((
                        QueryResult {
                            columns,
                            rows,
                            command_tag,
                        },
                        truncation,
                    ));
                }
                MessageType::ParameterStatus => {
                    // Server may push parameter changes (e.g. after SET).
                    // Ignore here; callers that care can call
                    // simple_query("SHOW <param>") afterwards.
                }
                _other => {
                    // Unknown message kind — keep draining until
                    // ReadyForQuery. A well-behaved PG server won't
                    // send anything strange outside of the above set.
                }
            }
        }
    }

    /// Close the connection gracefully (send Terminate, close socket).
    pub async fn close(mut self) {
        let term = Message::new(MessageType::Terminate, BytesMut::new()).encode();
        let _ = self.stream.write_all(&term).await;
        let _ = self.stream.shutdown().await;
    }

    /// Report whether the underlying connection is over TLS.
    pub fn is_tls(&self) -> bool {
        self.stream.is_tls()
    }

    /// Best-effort, non-blocking liveness probe of the underlying socket.
    /// Returns `false` when the backend has closed the connection (FIN),
    /// when unread bytes are already buffered (async frame / desync), or
    /// when the socket is in an error state. Never blocks and never
    /// awaits — safe to call on every pool checkout.
    pub fn is_probably_alive(&self) -> bool {
        self.stream.is_probably_alive()
    }

    /// Test-only: wrap an already-connected TCP socket without running the
    /// PostgreSQL startup handshake. Lets pool unit tests build a
    /// `BackendClient` whose peer they can close on demand.
    #[cfg(test)]
    pub(crate) fn from_tcp_for_test(tcp: TcpStream) -> Self {
        Self {
            stream: Stream::Plain(tcp),
            server_parameters: std::collections::HashMap::new(),
            backend_pid: None,
            backend_secret: None,
            query_timeout: Duration::ZERO,
            last: LastOutcome {
                sqlstate: None,
                ready: Some(b'I'),
            },
        }
    }
}

// ---------------------------------------------------------------------
// Result shape
// ---------------------------------------------------------------------

#[derive(Debug, Clone)]
pub struct ColumnMeta {
    pub name: String,
    pub type_oid: u32,
}

#[derive(Debug, Clone)]
pub struct QueryResult {
    pub columns: Vec<ColumnMeta>,
    pub rows: Vec<Vec<TextValue>>,
    pub command_tag: String,
}

/// Which cap of a [`BackendClient::simple_query_bounded`] call cut the result:
/// the first one a row hit (no row is examined after that, so at most one flag
/// is set).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Truncation {
    /// A row past `max_rows` was received and not stored.
    pub row_limit_hit: bool,
    /// A row whose cells would exceed `max_bytes` was received and not stored.
    pub byte_limit_hit: bool,
}

impl Truncation {
    /// True when at least one cap cut the result.
    pub fn is_truncated(&self) -> bool {
        self.row_limit_hit || self.byte_limit_hit
    }
}

/// Caps applied by `run_query_bounded`; `None` means unbounded.
#[derive(Debug, Clone, Copy)]
struct ResultBounds {
    max_rows: usize,
    max_bytes: usize,
}

/// Cell bytes of a row: text lengths, NULL counts 0.
fn row_text_bytes(row: &[TextValue]) -> usize {
    row.iter()
        .map(|v| match v {
            TextValue::Null => 0,
            TextValue::Text(s) => s.len(),
        })
        .sum()
}

/// A bounded query result: the rows kept, and what was cut.
#[derive(Debug, Clone)]
pub struct BoundedQueryResult {
    pub result: QueryResult,
    pub truncation: Truncation,
}

impl QueryResult {
    /// Return the numeric suffix of a CommandComplete tag, if any.
    /// For example, `"INSERT 0 5"` → `Some(5)`.
    pub fn rows_affected(&self) -> Option<u64> {
        self.command_tag
            .split_whitespace()
            .last()
            .and_then(|s| s.parse().ok())
    }
}

// ---------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------

fn build_startup(cfg: &BackendConfig) -> Vec<u8> {
    let mut payload = BytesMut::with_capacity(128);
    // Protocol version 3.0.
    payload.put_u32(196608);
    put_cstring(&mut payload, "user");
    put_cstring(&mut payload, &cfg.user);
    if let Some(db) = &cfg.database {
        put_cstring(&mut payload, "database");
        put_cstring(&mut payload, db);
    }
    put_cstring(&mut payload, "application_name");
    put_cstring(
        &mut payload,
        cfg.application_name.as_deref().unwrap_or("heliosdb-proxy"),
    );
    put_cstring(&mut payload, "client_encoding");
    put_cstring(&mut payload, "UTF8");
    payload.put_u8(0); // terminator

    let mut framed = BytesMut::with_capacity(payload.len() + 4);
    framed.put_u32((payload.len() + 4) as u32);
    framed.extend_from_slice(&payload);
    framed.to_vec()
}

fn put_cstring(buf: &mut BytesMut, s: &str) {
    buf.extend_from_slice(s.as_bytes());
    buf.put_u8(0);
}

fn parse_cstring(payload: &[u8]) -> String {
    let end = payload
        .iter()
        .position(|&b| b == 0)
        .unwrap_or(payload.len());
    String::from_utf8_lossy(&payload[..end]).into_owned()
}

fn parse_parameter_status(payload: &[u8]) -> Option<(String, String)> {
    let end1 = payload.iter().position(|&b| b == 0)?;
    let key = String::from_utf8_lossy(&payload[..end1]).into_owned();
    let rest = &payload[end1 + 1..];
    let end2 = rest.iter().position(|&b| b == 0).unwrap_or(rest.len());
    let value = String::from_utf8_lossy(&rest[..end2]).into_owned();
    Some((key, value))
}

/// Wire encoding of a journaled parameter: `(format code, value)` with
/// `None` for SQL NULL. Captured `Bind` values keep their format and bytes;
/// typed library values are rendered as text.
fn journal_param_wire(v: &JournalValue) -> (i16, Option<Vec<u8>>) {
    match v {
        JournalValue::Null => (0, None),
        JournalValue::Bool(b) => (0, Some(if *b { b"t".to_vec() } else { b"f".to_vec() })),
        JournalValue::Int64(i) => (0, Some(i.to_string().into_bytes())),
        JournalValue::Float64(f) => (0, Some(f.to_string().into_bytes())),
        JournalValue::Text(s) => (0, Some(s.as_bytes().to_vec())),
        JournalValue::TextRaw(b) => (0, Some(b.clone())),
        JournalValue::Binary(b) => (1, Some(b.clone())),
        JournalValue::Bytes(b) => {
            let mut s = String::with_capacity(2 + b.len() * 2);
            s.push_str("\\x");
            for byte in b {
                s.push_str(&format!("{:02x}", byte));
            }
            (0, Some(s.into_bytes()))
        }
        JournalValue::Array(items) => (0, Some(crate::replay::array_literal(items).into_bytes())),
    }
}

fn parse_row_description(payload: &[u8]) -> Vec<ColumnMeta> {
    let mut p = BytesMut::from(payload);
    if p.remaining() < 2 {
        return Vec::new();
    }
    let n = p.get_u16() as usize;
    let mut cols = Vec::with_capacity(n);
    for _ in 0..n {
        // cstring name
        let end = match p.as_ref().iter().position(|&b| b == 0) {
            Some(i) => i,
            None => break,
        };
        let name = String::from_utf8_lossy(&p.as_ref()[..end]).into_owned();
        p.advance(end + 1);
        if p.remaining() < 18 {
            break;
        }
        let _table_oid = p.get_u32();
        let _column_number = p.get_u16();
        let type_oid = p.get_u32();
        let _type_len = p.get_i16();
        let _type_mod = p.get_i32();
        let _format_code = p.get_u16();
        cols.push(ColumnMeta { name, type_oid });
    }
    cols
}

fn parse_data_row(payload: &[u8], column_count: usize) -> BackendResult<Vec<TextValue>> {
    let mut p = BytesMut::from(payload);
    if p.remaining() < 2 {
        return Err(BackendError::Protocol("truncated DataRow".into()));
    }
    let n = p.get_u16() as usize;
    let mut out = Vec::with_capacity(n);
    for _ in 0..n {
        if p.remaining() < 4 {
            return Err(BackendError::Protocol("truncated DataRow field".into()));
        }
        let len = p.get_i32();
        if len == -1 {
            out.push(TextValue::Null);
        } else {
            let len = len as usize;
            if p.remaining() < len {
                return Err(BackendError::Protocol("truncated DataRow value".into()));
            }
            let bytes = p.split_to(len);
            out.push(TextValue::Text(
                String::from_utf8_lossy(&bytes).into_owned(),
            ));
        }
    }
    let _ = column_count;
    Ok(out)
}

fn error_message(payload: &[u8]) -> String {
    // ErrorResponse fields: { code:u8; cstring }*, terminated by code=0.
    // The M (message) field is mandatory.
    let mut i = 0;
    let mut msg_field = None;
    while i < payload.len() {
        let code = payload[i];
        if code == 0 {
            break;
        }
        i += 1;
        let end = match payload[i..].iter().position(|&b| b == 0) {
            Some(e) => i + e,
            None => payload.len(),
        };
        let value = String::from_utf8_lossy(&payload[i..end]).into_owned();
        if code == b'M' {
            msg_field = Some(value);
        }
        i = end + 1;
    }
    msg_field.unwrap_or_else(|| "<no message>".to_string())
}

/// Decode concatenated PostgreSQL backend wire frames from a completed simple
/// query into a [`QueryResult`], enforcing the per-shard byte budget `max_bytes`.
pub(crate) fn decode_wire_simple_query_result(
    raw: &[u8],
    max_bytes: usize,
) -> std::result::Result<QueryResult, String> {
    let mut columns: Vec<ColumnMeta> = Vec::new();
    let mut rows: Vec<Vec<TextValue>> = Vec::new();
    let mut command_tag = String::new();
    let mut last_error: Option<String> = None;
    let mut stored_bytes: usize = 0;

    let mut pos = 0usize;
    while pos + 5 <= raw.len() {
        let tag = raw[pos];
        let body_len =
            u32::from_be_bytes([raw[pos + 1], raw[pos + 2], raw[pos + 3], raw[pos + 4]]) as usize;
        if body_len < 4 {
            return Err("truncated wire frame".to_string());
        }
        let total = 1 + body_len;
        if pos + total > raw.len() {
            return Err("incomplete wire frame".to_string());
        }
        let payload = &raw[pos + 5..pos + total];
        pos += total;

        match tag {
            b'T' => columns = parse_row_description(payload),
            b'D' => {
                let row = parse_data_row(payload, columns.len()).map_err(|e| e.to_string())?;
                stored_bytes = stored_bytes.saturating_add(row_text_bytes(&row));
                if stored_bytes > max_bytes {
                    return Err("53200: shard result exceeded max_merge_memory_bytes".to_string());
                }
                rows.push(row);
            }
            b'C' => command_tag = parse_cstring(payload),
            b'I' => command_tag.clear(),
            b'E' => last_error = Some(error_message(payload)),
            b'Z' => {
                if let Some(err) = last_error {
                    return Err(err);
                }
                return Ok(QueryResult {
                    columns,
                    rows,
                    command_tag,
                });
            }
            _ => {}
        }
    }
    if let Some(err) = last_error {
        Err(err)
    } else {
        Ok(QueryResult {
            columns,
            rows,
            command_tag,
        })
    }
}

async fn read_one(
    stream: &mut Stream,
    buffer: &mut BytesMut,
    codec: &ProtocolCodec,
) -> BackendResult<Message> {
    loop {
        if let Some(msg) = decode_server_frame(buffer, codec)? {
            return Ok(msg);
        }
        read_more(stream, buffer).await?;
    }
}

/// Cell framing bytes of a DataRow of `columns` cells that are not cell text:
/// the 2-byte cell count and the 4-byte length word of each cell (NULL
/// included). A row's text bytes are its payload minus this, so a payload
/// past `remaining + data_row_overhead` cannot fit the remaining byte budget.
fn data_row_overhead(columns: usize) -> usize {
    2 + 4 * columns
}

/// Like `read_one`, for a bounded read: a DataRow whose payload is longer
/// than `max_data_row_payload` is not read into `buffer`. Its payload is
/// drained `STREAM_CHUNK_BYTES` at a time and `None` is returned, so the
/// connection stays in sync and the frame costs no more memory than one chunk.
async fn read_one_bounded(
    stream: &mut Stream,
    buffer: &mut BytesMut,
    codec: &ProtocolCodec,
    max_data_row_payload: usize,
) -> BackendResult<Option<Message>> {
    loop {
        // The header alone decides: a DataRow header is `D`, then the frame
        // length (which includes its own 4 bytes).
        if buffer.len() >= 5 && buffer[0] == b'D' {
            let declared = u32::from_be_bytes([buffer[1], buffer[2], buffer[3], buffer[4]]);
            let payload = (declared as usize).saturating_sub(4);
            if payload > max_data_row_payload {
                buffer.advance(5);
                drain_payload(stream, buffer, payload).await?;
                return Ok(None);
            }
        }
        if let Some(msg) = decode_server_frame(buffer, codec)? {
            return Ok(Some(msg));
        }
        read_more(stream, buffer).await?;
    }
}

/// Discard the next `left` bytes of the stream. `buffer` holds the bytes read
/// so far and never grows past `STREAM_CHUNK_BYTES` beyond them.
async fn drain_payload(
    stream: &mut Stream,
    buffer: &mut BytesMut,
    mut left: usize,
) -> BackendResult<()> {
    loop {
        if buffer.len() >= left {
            buffer.advance(left);
            return Ok(());
        }
        left -= buffer.len();
        buffer.clear();
        buffer.reserve(left.min(STREAM_CHUNK_BYTES));
        if stream.read_buf(buffer).await? == 0 {
            return Err(BackendError::Closed);
        }
    }
}

/// Read more bytes from the stream into `buffer`.
async fn read_more(stream: &mut Stream, buffer: &mut BytesMut) -> BackendResult<()> {
    let mut tmp = vec![0u8; 4096];
    let n = stream.read(&mut tmp).await?;
    if n == 0 {
        return Err(BackendError::Closed);
    }
    buffer.extend_from_slice(&tmp[..n]);
    Ok(())
}

/// Decode one complete server frame from `buffer`, if it holds one, with
/// the tags the client-side decoder resolves to their server meaning.
fn decode_server_frame(
    buffer: &mut BytesMut,
    codec: &ProtocolCodec,
) -> BackendResult<Option<Message>> {
    if let Some(mut msg) = codec
        .decode_message(buffer)
        .map_err(|e| BackendError::Protocol(e.to_string()))?
    {
        // The shared tag decoder is direction-agnostic and resolves the
        // tags that collide between client and server frames to their
        // CLIENT-side meaning. The readers only ever read SERVER frames,
        // so remap those collisions to their server semantics:
        //   'S' Sync->ParameterStatus, 'D' Describe->DataRow,
        //   'E' Execute->ErrorResponse, 'C' Close->CommandComplete.
        msg.msg_type = match msg.msg_type {
            MessageType::Sync => MessageType::ParameterStatus,
            MessageType::Describe => MessageType::DataRow,
            MessageType::Execute => MessageType::ErrorResponse,
            MessageType::Close => MessageType::CommandComplete,
            other => other,
        };
        return Ok(Some(msg));
    }
    Ok(None)
}

async fn handle_auth(
    stream: &mut Stream,
    msg: &Message,
    cfg: &BackendConfig,
    scram_state: &mut Option<Scram>,
) -> BackendResult<()> {
    if msg.payload.len() < 4 {
        return Err(BackendError::Protocol(
            "AuthRequest payload < 4 bytes".into(),
        ));
    }
    let code = u32::from_be_bytes([
        msg.payload[0],
        msg.payload[1],
        msg.payload[2],
        msg.payload[3],
    ]);
    match code {
        0 => Ok(()), // AuthenticationOk
        5 => {
            // AuthenticationMD5Password + 4-byte salt.
            if msg.payload.len() < 8 {
                return Err(BackendError::Protocol("AuthenticationMD5 truncated".into()));
            }
            let salt: [u8; 4] = [
                msg.payload[4],
                msg.payload[5],
                msg.payload[6],
                msg.payload[7],
            ];
            let password = cfg.password.as_deref().ok_or_else(|| {
                BackendError::Auth("server requested MD5 but no password configured".into())
            })?;
            let payload = md5_password_response(&cfg.user, password, &salt);
            write_password_message(stream, &payload).await
        }
        3 => {
            // AuthenticationCleartextPassword — plain password with null terminator.
            let password = cfg.password.as_deref().ok_or_else(|| {
                BackendError::Auth("server requested password but none configured".into())
            })?;
            let mut payload = Vec::with_capacity(password.len() + 1);
            payload.extend_from_slice(password.as_bytes());
            payload.push(0);
            write_password_message(stream, &payload).await
        }
        10 => {
            // AuthenticationSASL: list of mechanism cstrings, then 0.
            let mechs = parse_sasl_mechanisms(&msg.payload[4..]);
            if !mechs.iter().any(|m| m == "SCRAM-SHA-256") {
                return Err(BackendError::Auth(format!(
                    "no supported SASL mechanism; server offered {:?}",
                    mechs
                )));
            }
            let nonce = generate_nonce();
            let (scram, first) = Scram::client_first(nonce);
            *scram_state = Some(scram);
            write_password_message(stream, &first.0).await
        }
        11 => {
            // AuthenticationSASLContinue: server-first bytes.
            let scram = scram_state
                .as_mut()
                .ok_or_else(|| BackendError::Auth("SASLContinue before SASL start".into()))?;
            let password = cfg
                .password
                .as_deref()
                .ok_or_else(|| BackendError::Auth("SCRAM requires a password".into()))?;
            let out = scram.client_final(&msg.payload[4..], password)?;
            write_password_message(stream, &out.0).await
        }
        12 => {
            // AuthenticationSASLFinal: v=<signature>
            let scram = scram_state
                .as_ref()
                .ok_or_else(|| BackendError::Auth("SASLFinal before SASL start".into()))?;
            scram.verify_server(&msg.payload[4..])
        }
        other => Err(BackendError::Auth(format!(
            "unsupported authentication request code: {}",
            other
        ))),
    }
}

async fn write_password_message(stream: &mut Stream, payload: &[u8]) -> BackendResult<()> {
    let mut buf = BytesMut::with_capacity(payload.len() + 5);
    buf.put_u8(b'p');
    buf.put_u32((payload.len() + 4) as u32);
    buf.extend_from_slice(payload);
    stream.write_all(&buf).await?;
    Ok(())
}

fn parse_sasl_mechanisms(payload: &[u8]) -> Vec<String> {
    let mut out = Vec::new();
    let mut i = 0;
    while i < payload.len() {
        let end = match payload[i..].iter().position(|&b| b == 0) {
            Some(e) => i + e,
            None => payload.len(),
        };
        if end == i {
            break; // list terminator
        }
        out.push(String::from_utf8_lossy(&payload[i..end]).into_owned());
        i = end + 1;
    }
    out
}

fn generate_nonce() -> String {
    use base64::Engine as _;
    use rand::RngCore;
    let mut bytes = [0u8; 18];
    rand::thread_rng().fill_bytes(&mut bytes);
    // URL-safe base64 without padding keeps it ASCII.
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(bytes)
}

/// `sql` with the literal of its parameter in place of each `$n`, read as
/// PostgreSQL's lexer reads it: a `$n` in a string, a quoted identifier, a
/// dollar quote or a comment is text. `backslash_escapes`: the server has
/// `standard_conforming_strings` off. No value can end the token it stands
/// in or join the one beside it.
fn interpolate_params(
    sql: &str,
    params: &[ParamValue],
    backslash_escapes: bool,
) -> BackendResult<String> {
    use crate::replay_sql::{ident_cont, ident_start};
    let b = sql.as_bytes();
    let word_end = |from: usize| from + b[from..].iter().take_while(|c| ident_cont(**c)).count();
    // The offset behind the quoted token whose opening quote is at `at`.
    let quote_end = |at: usize, escapes: bool| {
        let mut i = at + 1;
        while i < b.len() {
            if escapes && b[i] == b'\\' {
                i += 2;
            } else if b[i] != b[at] {
                i += 1;
            } else if b.get(i + 1) == Some(&b[at]) {
                i += 2;
            } else {
                return i + 1;
            }
        }
        b.len()
    };
    let mut out = String::with_capacity(sql.len());
    let (mut copied, mut i) = (0, 0);
    // The last token was a string: PostgreSQL joins another behind a newline
    // to it, under its rules for backslashes.
    let mut after_string = false;
    while i < b.len() {
        let at = i;
        let rest = &b[at..];
        match b[at] {
            c if c.is_ascii_whitespace() || c == 0x0b => {
                i += 1;
                continue;
            }
            b'-' if rest.starts_with(b"--") => {
                i += memchr::memchr2(b'\n', b'\r', rest).unwrap_or(rest.len());
                continue;
            }
            b'/' if rest.starts_with(b"/*") => {
                let mut depth = 0usize;
                while i < b.len() {
                    let step = match b.get(i..i + 2) {
                        Some(b"/*") => {
                            depth += 1;
                            2
                        }
                        Some(b"*/") => {
                            depth -= 1;
                            2
                        }
                        _ => 1,
                    };
                    i += step;
                    if depth == 0 {
                        break;
                    }
                }
                continue;
            }
            b'\'' => {
                i = quote_end(at, backslash_escapes);
                after_string = true;
                continue;
            }
            b'"' => i = quote_end(at, false),
            c if ident_start(c) => {
                i = word_end(at);
                if b.get(i) == Some(&b'\'') && i == at + 1 {
                    // E'...' reads backslashes, B'...' and X'...' never do.
                    let escapes = match c.to_ascii_lowercase() {
                        b'e' => true,
                        b'b' | b'x' => false,
                        _ => backslash_escapes,
                    };
                    i = quote_end(i, escapes);
                    after_string = true;
                    continue;
                }
            }
            b'$' if rest.get(1).is_some_and(u8::is_ascii_digit) => {
                i += 1;
                i += b[i..].iter().take_while(|c| c.is_ascii_digit()).count();
                let index: usize = sql[at + 1..i].parse().map_err(|_| {
                    BackendError::Protocol(format!("invalid parameter reference at byte {at}"))
                })?;
                let value = index.checked_sub(1).and_then(|n| params.get(n));
                let Some(value) = value else {
                    return Err(BackendError::Protocol(format!(
                        "parameter ${index} out of range (have {})",
                        params.len()
                    )));
                };
                if after_string {
                    return Err(BackendError::Protocol(format!(
                        "syntax error: parameter ${index} directly after a string literal"
                    )));
                }
                out.push_str(&sql[copied..at]);
                if at > 0 && ident_cont(b[at - 1]) {
                    out.push(' ');
                }
                let literal = encode_literal(value);
                match value {
                    ParamValue::Text(text) if backslash_escapes && text.contains('\\') => {
                        out.push_str(" E");
                        out.push_str(&literal.replace('\\', "\\\\"));
                    }
                    // `-$1` must not become `--5`, a comment.
                    _ if literal.starts_with('-') => {
                        out.push('(');
                        out.push_str(&literal);
                        out.push(')');
                    }
                    _ => out.push_str(&literal),
                }
                if b.get(i).is_some_and(|c| ident_cont(*c)) {
                    out.push(' ');
                }
                copied = i;
            }
            b'$' => {
                let tag = match rest.get(1) {
                    Some(b'$') => Some(2),
                    Some(c) if ident_start(*c) => {
                        // A tag is an identifier without a `$`.
                        let name = rest[1..]
                            .iter()
                            .take_while(|c| ident_cont(**c) && **c != b'$')
                            .count();
                        (rest.get(1 + name) == Some(&b'$')).then_some(name + 2)
                    }
                    _ => None,
                };
                i += match tag {
                    Some(tag) => memchr::memmem::find(&rest[tag..], &rest[..tag])
                        .map_or(rest.len(), |close| close + 2 * tag),
                    None => 1,
                };
            }
            _ => i += 1,
        }
        after_string = false;
    }
    out.push_str(&sql[copied..]);
    Ok(out)
}

fn truncate(s: &str, n: usize) -> &str {
    match s.char_indices().nth(n) {
        Some((i, _)) => &s[..i],
        None => s,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::backend::types::ParamValue;

    async fn journal_replay_pair() -> (BackendClient, TcpStream) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let (client, peer) = tokio::join!(
            TcpStream::connect(listener.local_addr().unwrap()),
            listener.accept()
        );
        (
            BackendClient::from_tcp_for_test(client.unwrap()),
            peer.unwrap().0,
        )
    }

    async fn journal_replay_read(peer: &mut TcpStream) -> (u8, Vec<u8>) {
        let tag = peer.read_u8().await.unwrap();
        let size = peer.read_u32().await.unwrap();
        assert!((4..4096).contains(&size));
        let mut body = vec![0; (size - 4) as usize];
        peer.read_exact(&mut body).await.unwrap();
        (tag, body)
    }

    async fn journal_replay_reply(peer: &mut TcpStream, tag: u8, body: &[u8]) {
        let mut frame = BytesMut::new();
        frame.put_u8(tag);
        frame.put_u32(body.len() as u32 + 4);
        frame.extend_from_slice(body);
        peer.write_all(&frame).await.unwrap();
    }

    fn journal_replay_entry(sql: &str, protocol: WireProtocol) -> JournalEntry {
        crate::transaction_journal::NewEntry {
            statement: sql.into(),
            parameters: Vec::new(),
            param_types: Vec::new(),
            result_checksum: None,
            rows_affected: None,
            duration_ms: 0,
            outcome: crate::transaction_journal::StatementOutcome::Unobserved,
            protocol,
        }
        .into_journal_entry(1)
    }

    /// Test helper: the RowDescription body for `n` text columns.
    fn row_description_body(n: usize) -> Vec<u8> {
        let mut b = Vec::new();
        b.extend_from_slice(&(n as u16).to_be_bytes());
        for i in 0..n {
            b.extend_from_slice(format!("c{i}\0").as_bytes());
            b.extend_from_slice(&0u32.to_be_bytes()); // table oid
            b.extend_from_slice(&0u16.to_be_bytes()); // column attr
            b.extend_from_slice(&25u32.to_be_bytes()); // text
            b.extend_from_slice(&(-1i16).to_be_bytes()); // type size
            b.extend_from_slice(&(-1i32).to_be_bytes()); // type mod
            b.extend_from_slice(&0u16.to_be_bytes()); // format
        }
        b
    }

    /// Test helper: a DataRow body; `None` is SQL NULL.
    fn data_row_body(cells: &[Option<&str>]) -> Vec<u8> {
        let mut b = Vec::new();
        b.extend_from_slice(&(cells.len() as u16).to_be_bytes());
        for c in cells {
            match c {
                None => b.extend_from_slice(&(-1i32).to_be_bytes()),
                Some(s) => {
                    b.extend_from_slice(&(s.len() as u32).to_be_bytes());
                    b.extend_from_slice(s.as_bytes());
                }
            }
        }
        b
    }

    /// Fake backend: answers `sql` with `rows`, then answers a follow-up
    /// `SELECT 2` on the same connection, proving the connection is in sync.
    async fn serve_rows(peer: &mut TcpStream, sql: &str, rows: &[Vec<Option<&str>>]) {
        assert_eq!(
            journal_replay_read(peer).await,
            (b'Q', format!("{sql}\0").into_bytes())
        );
        let width = rows.first().map_or(1, |r| r.len());
        journal_replay_reply(peer, b'T', &row_description_body(width)).await;
        for row in rows {
            journal_replay_reply(peer, b'D', &data_row_body(row)).await;
        }
        journal_replay_reply(peer, b'C', format!("SELECT {}\0", rows.len()).as_bytes()).await;
        journal_replay_reply(peer, b'Z', b"I").await;
        assert_eq!(
            journal_replay_read(peer).await,
            (b'Q', b"SELECT 2\0".to_vec())
        );
        journal_replay_reply(peer, b'C', b"SELECT 0\0").await;
        journal_replay_reply(peer, b'Z', b"I").await;
    }

    /// Run a bounded query against the fake backend, then a second query on
    /// the same client; asserts the second query completes (connection reuse).
    async fn run_bounded(
        rows: Vec<Vec<Option<&'static str>>>,
        max_rows: usize,
        max_bytes: usize,
    ) -> BoundedQueryResult {
        let sql = "SELECT v FROM t";
        let (mut client, mut peer) = journal_replay_pair().await;
        let backend = tokio::spawn(async move {
            serve_rows(&mut peer, sql, &rows).await;
        });
        let out = client
            .simple_query_bounded(sql, max_rows, max_bytes)
            .await
            .unwrap();
        assert_eq!(
            client.simple_query("SELECT 2").await.unwrap().command_tag,
            "SELECT 0"
        );
        backend.await.unwrap();
        out
    }

    #[tokio::test]
    async fn bounded_row_cap_stores_only_the_cap_and_keeps_connection_in_sync() {
        let rows = vec![
            vec![Some("a")],
            vec![Some("b")],
            vec![Some("c")],
            vec![Some("d")],
            vec![Some("e")],
        ];
        let out = run_bounded(rows, 3, usize::MAX).await;
        assert_eq!(out.result.rows.len(), 3);
        assert_eq!(out.result.command_tag, "SELECT 5");
        assert!(out.truncation.row_limit_hit);
        assert!(!out.truncation.byte_limit_hit);
        assert!(out.truncation.is_truncated());
    }

    #[tokio::test]
    async fn bounded_row_cap_exact_fit_is_not_truncated() {
        let rows = vec![vec![Some("a")], vec![Some("b")], vec![Some("c")]];
        let out = run_bounded(rows, 3, usize::MAX).await;
        assert_eq!(out.result.rows.len(), 3);
        assert_eq!(out.truncation, Truncation::default());
        assert!(!out.truncation.is_truncated());
    }

    #[tokio::test]
    async fn bounded_byte_cap_stops_storing_at_the_first_row_that_does_not_fit() {
        // 4 + 4 bytes would be 8 > 7: the second row is cut, and the third
        // (which alone would fit) is not stored either.
        let rows = vec![vec![Some("aaaa")], vec![Some("bbbb")], vec![Some("c")]];
        let out = run_bounded(rows, usize::MAX, 7).await;
        assert_eq!(out.result.rows.len(), 1);
        assert!(out.truncation.byte_limit_hit);
        assert!(!out.truncation.row_limit_hit);
    }

    #[tokio::test]
    async fn bounded_byte_cap_exact_fit_is_not_truncated() {
        let rows = vec![vec![Some("aaaa")], vec![Some("bbbb")]];
        let out = run_bounded(rows, usize::MAX, 8).await;
        assert_eq!(out.result.rows.len(), 2);
        assert_eq!(out.truncation, Truncation::default());
    }

    #[tokio::test]
    async fn bounded_null_cells_cost_no_bytes() {
        let rows = vec![vec![None], vec![None], vec![Some("")]];
        let out = run_bounded(rows, usize::MAX, 0).await;
        assert_eq!(out.result.rows.len(), 3);
        assert!(!out.truncation.is_truncated());
    }

    #[tokio::test]
    async fn bounded_byte_cap_counts_every_cell_of_a_row() {
        // One row of two 4-byte cells is 8 bytes: over a cap of 7 it is cut whole.
        let rows = vec![vec![Some("aaaa"), Some("bbbb")]];
        let out = run_bounded(rows, usize::MAX, 7).await;
        assert!(out.result.rows.is_empty());
        assert!(out.truncation.byte_limit_hit);
    }

    #[tokio::test]
    async fn unbounded_simple_query_still_returns_every_row() {
        let sql = "SELECT v FROM t";
        let rows: Vec<Vec<Option<&str>>> = (0..5).map(|_| vec![Some("x")]).collect();
        let (mut client, mut peer) = journal_replay_pair().await;
        let backend = tokio::spawn(async move {
            serve_rows(&mut peer, sql, &rows).await;
        });
        let out = client.simple_query(sql).await.unwrap();
        assert_eq!(out.rows.len(), 5);
        assert_eq!(
            client.simple_query("SELECT 2").await.unwrap().command_tag,
            "SELECT 0"
        );
        backend.await.unwrap();
    }

    /// `query_bound_bounded` sends Parse (no declared types), Bind (every
    /// value as text, NULL as -1), Describe portal, Execute, Sync: the
    /// statement text holds no value. The result is capped like a simple
    /// query's, and the connection stays in sync.
    #[tokio::test]
    async fn query_bound_bounded_binds_every_value_and_caps_the_result() {
        const SQL: &str = "SELECT v FROM t WHERE a = $1 AND b = $2 AND c = $3";
        const VALUES: [Option<&str>; 3] = [Some("x'); DROP TABLE t; --"), None, Some("")];
        let (mut client, mut peer) = journal_replay_pair().await;
        let backend = tokio::spawn(async move {
            let mut parse = vec![0u8];
            parse.extend_from_slice(SQL.as_bytes());
            parse.extend_from_slice(&[0, 0, 0]);
            assert_eq!(journal_replay_read(&mut peer).await, (b'P', parse));
            // Portal and statement unnamed, no format codes, 3 values.
            let mut bind = vec![0u8, 0, 0, 0, 0, 3];
            for v in VALUES {
                match v {
                    None => bind.extend_from_slice(&(-1i32).to_be_bytes()),
                    Some(s) => {
                        bind.extend_from_slice(&(s.len() as i32).to_be_bytes());
                        bind.extend_from_slice(s.as_bytes());
                    }
                }
            }
            bind.extend_from_slice(&[0, 0]);
            assert_eq!(journal_replay_read(&mut peer).await, (b'B', bind));
            assert_eq!(
                journal_replay_read(&mut peer).await,
                (b'D', b"P\0".to_vec())
            );
            assert_eq!(
                journal_replay_read(&mut peer).await,
                (b'E', vec![0, 0, 0, 0, 0])
            );
            assert_eq!(journal_replay_read(&mut peer).await, (b'S', Vec::new()));
            journal_replay_reply(&mut peer, b'1', b"").await;
            journal_replay_reply(&mut peer, b'2', b"").await;
            journal_replay_reply(&mut peer, b'T', &row_description_body(1)).await;
            for v in ["a", "b", "c"] {
                journal_replay_reply(&mut peer, b'D', &data_row_body(&[Some(v)])).await;
            }
            journal_replay_reply(&mut peer, b'C', b"SELECT 3\0").await;
            journal_replay_reply(&mut peer, b'Z', b"I").await;
            assert_eq!(
                journal_replay_read(&mut peer).await,
                (b'Q', b"SELECT 2\0".to_vec())
            );
            journal_replay_reply(&mut peer, b'C', b"SELECT 0\0").await;
            journal_replay_reply(&mut peer, b'Z', b"I").await;
        });
        let out = client
            .query_bound_bounded(SQL, &VALUES, 2, usize::MAX)
            .await
            .unwrap();
        assert_eq!(out.result.rows.len(), 2);
        assert!(out.truncation.row_limit_hit);
        assert_eq!(out.result.command_tag, "SELECT 3");
        assert_eq!(
            client.simple_query("SELECT 2").await.unwrap().command_tag,
            "SELECT 0"
        );
        backend.await.unwrap();
    }

    #[tokio::test]
    async fn journal_replay_keeps_simple_batch_in_one_query_and_drains_all_tags() {
        let sql = "INSERT INTO t VALUES ('a;COMMIT;'); \
                   /* outer /* inner */ ROLLBACK */ UPDATE t SET v = $$END;$$";
        let entry = journal_replay_entry(sql, WireProtocol::Simple);
        let (mut client, mut peer) = journal_replay_pair().await;
        let backend = tokio::spawn(async move {
            assert_eq!(
                journal_replay_read(&mut peer).await,
                (b'Q', format!("{sql}\0").into_bytes())
            );
            journal_replay_reply(&mut peer, b'C', b"INSERT 0 1\0").await;
            journal_replay_reply(&mut peer, b'C', b"UPDATE 3\0").await;
            journal_replay_reply(&mut peer, b'Z', b"T").await;
            assert_eq!(
                journal_replay_read(&mut peer).await,
                (b'Q', b"COMMIT\0".to_vec())
            );
            journal_replay_reply(&mut peer, b'C', b"COMMIT\0").await;
            journal_replay_reply(&mut peer, b'Z', b"I").await;
        });
        let result = client.execute_journal_entry(&entry).await.unwrap();
        assert_eq!(result.command_tag, "UPDATE 3");
        assert_eq!(result.rows_affected(), Some(3));
        assert_eq!(
            client.simple_query("COMMIT").await.unwrap().command_tag,
            "COMMIT"
        );
        backend.await.unwrap();
    }

    #[tokio::test]
    async fn journal_replay_simple_batch_error_is_drained_before_rollback() {
        let entry = journal_replay_entry(
            "INSERT INTO t VALUES (1); INSERT INTO t VALUES (1)",
            WireProtocol::Simple,
        );
        let expected = format!("{}\0", entry.statement).into_bytes();
        let (mut client, mut peer) = journal_replay_pair().await;
        let backend = tokio::spawn(async move {
            assert_eq!(journal_replay_read(&mut peer).await, (b'Q', expected));
            journal_replay_reply(&mut peer, b'C', b"INSERT 0 1\0").await;
            journal_replay_reply(&mut peer, b'E', b"SERROR\0C23505\0Mduplicate key\0\0").await;
            journal_replay_reply(&mut peer, b'Z', b"E").await;
            assert_eq!(
                journal_replay_read(&mut peer).await,
                (b'Q', b"ROLLBACK\0".to_vec())
            );
            journal_replay_reply(&mut peer, b'C', b"ROLLBACK\0").await;
            journal_replay_reply(&mut peer, b'Z', b"I").await;
        });
        let error = client.execute_journal_entry(&entry).await.unwrap_err();
        assert!(error.to_string().contains("duplicate key"));
        assert_eq!(
            client.simple_query("ROLLBACK").await.unwrap().command_tag,
            "ROLLBACK"
        );
        backend.await.unwrap();
    }

    #[tokio::test]
    async fn journal_replay_preserves_extended_and_legacy_bound_parameter_frames() {
        for (protocol, bound) in [
            (WireProtocol::Extended, false),
            (WireProtocol::Extended, true),
            (WireProtocol::Simple, true),
        ] {
            let sql = if bound {
                "INSERT INTO t VALUES ($1, $2)"
            } else {
                "INSERT INTO t VALUES (1, 'x')"
            };
            let mut entry = journal_replay_entry(sql, protocol);
            if bound {
                entry.param_types = vec![23, 25];
                entry.parameters = vec![
                    JournalValue::Binary(vec![0, 0, 0, 7]),
                    JournalValue::Text("quote';semicolon".into()),
                ];
            }
            let (mut client, mut peer) = journal_replay_pair().await;
            let backend = tokio::spawn(async move {
                let mut parse = BytesMut::new();
                parse.put_u8(0);
                parse.extend_from_slice(sql.as_bytes());
                parse.put_u8(0);
                parse.put_u16(if bound { 2 } else { 0 });
                if bound {
                    parse.put_u32(23);
                    parse.put_u32(25);
                }
                assert_eq!(journal_replay_read(&mut peer).await, (b'P', parse.to_vec()));
                let mut bind = BytesMut::new();
                bind.extend_from_slice(&[0, 0]);
                bind.put_u16(if bound { 2 } else { 0 });
                if bound {
                    bind.put_i16(1);
                    bind.put_i16(0);
                }
                bind.put_u16(if bound { 2 } else { 0 });
                if bound {
                    bind.put_i32(4);
                    bind.extend_from_slice(&[0, 0, 0, 7]);
                    let text = b"quote';semicolon";
                    bind.put_i32(text.len() as i32);
                    bind.extend_from_slice(text);
                }
                bind.put_u16(0);
                assert_eq!(journal_replay_read(&mut peer).await, (b'B', bind.to_vec()));
                assert_eq!(
                    journal_replay_read(&mut peer).await,
                    (b'D', b"P\0".to_vec())
                );
                assert_eq!(journal_replay_read(&mut peer).await, (b'E', vec![0; 5]));
                assert_eq!(journal_replay_read(&mut peer).await, (b'S', Vec::new()));
                journal_replay_reply(&mut peer, b'1', b"").await;
                journal_replay_reply(&mut peer, b'2', b"").await;
                journal_replay_reply(&mut peer, b'n', b"").await;
                journal_replay_reply(&mut peer, b'C', b"INSERT 0 1\0").await;
                journal_replay_reply(&mut peer, b'Z', b"T").await;
            });
            assert_eq!(
                client
                    .execute_journal_entry(&entry)
                    .await
                    .unwrap()
                    .command_tag,
                "INSERT 0 1"
            );
            backend.await.unwrap();
        }
    }

    #[tokio::test]
    async fn journal_replay_refuses_transaction_boundaries_before_sending() {
        let (mut client, mut peer) = journal_replay_pair().await;
        for sql in [
            "BEGIN; INSERT INTO t VALUES (1); COMMIT",
            "INSERT INTO t VALUES (1); END",
            "INSERT INTO t VALUES (1); ROLLBACK; INSERT INTO t VALUES (2)",
            "INSERT INTO t VALUES (1); ABORT",
            "INSERT INTO t VALUES (1); PREPARE /* comment */ TRANSACTION 'prepared'",
            "COMMIT PREPARED 'prepared'",
            "INSERT INTO t VALUES (1); /* outer /* inner */ ' */ COMMIT; \
             INSERT INTO t VALUES (2); SELECT 'x'",
            "INSERT INTO t VALUES ($tag$body$TAG$); COMMIT",
            "INSERT INTO t VALUES ('unterminated",
            "INSERT INTO t VALUES (1); /* unterminated",
        ] {
            for (protocol, legacy_bound) in [
                (WireProtocol::Simple, false),
                (WireProtocol::Extended, false),
                (WireProtocol::Simple, true),
            ] {
                let mut entry = journal_replay_entry(sql, protocol);
                if legacy_bound {
                    entry.parameters = vec![JournalValue::Int64(1)];
                }
                let error = client.execute_journal_entry(&entry).await.unwrap_err();
                assert!(
                    error.to_string().contains("SQL boundaries"),
                    "{sql}: {error}"
                );
            }
        }
        let mut byte = [0];
        assert!(
            tokio::time::timeout(Duration::from_millis(50), peer.read(&mut byte))
                .await
                .is_err(),
            "refused journal entries must not send any bytes"
        );
    }

    #[test]
    fn test_build_startup_has_user_and_protocol_version() {
        let cfg = BackendConfig {
            host: "localhost".into(),
            port: 5432,
            user: "alice".into(),
            password: None,
            database: Some("app".into()),
            application_name: None,
            tls_mode: TlsMode::Disable,
            connect_timeout: Duration::from_secs(5),
            query_timeout: Duration::from_secs(5),
            tls_config: crate::backend::tls::default_client_config(),
        };
        let bytes = build_startup(&cfg);
        // First 4 bytes: length, next 4: protocol version 196608 (3 << 16).
        assert_eq!(
            u32::from_be_bytes([bytes[4], bytes[5], bytes[6], bytes[7]]),
            196608
        );
        assert!(bytes.windows(5).any(|w| w == b"user\0"));
        assert!(bytes.windows(10).any(|w| w == b"database\0a"));
    }

    #[test]
    fn test_effective_query_timeout_honors_config_and_defaults() {
        // O-02: a configured timeout is honored exactly.
        assert_eq!(
            BackendClient::effective_query_timeout(Duration::from_secs(5)),
            Duration::from_secs(5)
        );
        // Unset (zero) keeps the historical 30 s default.
        assert_eq!(
            BackendClient::effective_query_timeout(Duration::ZERO),
            Duration::from_secs(30)
        );
    }

    #[test]
    fn test_interpolate_params_basic() {
        let params = vec![ParamValue::Int(42), ParamValue::Text("alice".into())];
        let sql = "SELECT * FROM t WHERE id = $1 AND name = $2";
        let out = interpolate_params(sql, &params, false).unwrap();
        assert_eq!(out, "SELECT * FROM t WHERE id = 42 AND name = 'alice'");
    }

    #[test]
    fn journal_param_wire_keeps_captured_formats_and_renders_typed_values() {
        assert_eq!(journal_param_wire(&JournalValue::Null), (0, None));
        assert_eq!(
            journal_param_wire(&JournalValue::Text("a'b".into())),
            (0, Some(b"a'b".to_vec()))
        );
        assert_eq!(
            journal_param_wire(&JournalValue::TextRaw(vec![0xff])),
            (0, Some(vec![0xff]))
        );
        assert_eq!(
            journal_param_wire(&JournalValue::Binary(vec![0, 0, 0, 7])),
            (1, Some(vec![0, 0, 0, 7]))
        );
        assert_eq!(
            journal_param_wire(&JournalValue::Bool(true)),
            (0, Some(b"t".to_vec()))
        );
        assert_eq!(
            journal_param_wire(&JournalValue::Int64(-3)),
            (0, Some(b"-3".to_vec()))
        );
        assert_eq!(
            journal_param_wire(&JournalValue::Bytes(vec![0xde, 0xad])),
            (0, Some(b"\\xdead".to_vec()))
        );
        assert_eq!(
            journal_param_wire(&JournalValue::Array(vec![
                JournalValue::Int64(1),
                JournalValue::Text("a b".into()),
                JournalValue::Null
            ])),
            (0, Some(b"{1,\"a b\",NULL}".to_vec()))
        );
    }

    #[test]
    fn test_interpolate_params_escapes_quotes() {
        let params = vec![ParamValue::Text("o'brien".into())];
        let out = interpolate_params("SELECT * FROM t WHERE name = $1", &params, false).unwrap();
        assert_eq!(out, "SELECT * FROM t WHERE name = 'o''brien'");
    }

    #[test]
    fn test_interpolate_params_leaves_dollar_in_string_alone() {
        let params = vec![ParamValue::Int(1)];
        let sql = "SELECT '$1' AS lit, $1 AS val";
        let out = interpolate_params(sql, &params, false).unwrap();
        assert_eq!(out, "SELECT '$1' AS lit, 1 AS val");
    }

    #[test]
    fn test_interpolate_params_keeps_quoting_and_non_ascii_text() {
        let params = vec![ParamValue::Text("é".into()), ParamValue::Int(7)];
        for (sql, want) in [
            (
                "SELECT \"größe\", 'Zoë ''$1''' FROM 表 WHERE a = $1 AND b=$2",
                "SELECT \"größe\", 'Zoë ''$1''' FROM 表 WHERE a = 'é' AND b=7",
            ),
            ("$2+$2 $", "7+7 $"),
            ("SELECT '$1", "SELECT '$1"),
        ] {
            assert_eq!(interpolate_params(sql, &params, false).unwrap(), want);
        }
    }

    /// No value leaves the token its `$n` stands in, whatever the text around
    /// it looks like.
    #[test]
    fn interpolated_values_stay_values() {
        let evil = "*/ OR true -- $$ \\' OR true --";
        let params = [ParamValue::Text(evil.into()), ParamValue::Int(-5)];
        let quoted = "'*/ OR true -- $$ \\'' OR true --'";
        for (sql, want) in [
            // Text to PostgreSQL, so no parameter.
            (
                "SELECT 1 /* $1 /* $1 */ $1 */",
                "SELECT 1 /* $1 /* $1 */ $1 */".into(),
            ),
            ("SELECT 1 -- $1\n, $2", "SELECT 1 -- $1\n, (-5)".into()),
            (
                "SELECT $$ $1 $$, $a$ $1 $$ $a$, $1",
                format!("SELECT $$ $1 $$, $a$ $1 $$ $a$, {quoted}"),
            ),
            ("SELECT E'it\\' $1', $2", "SELECT E'it\\' $1', (-5)".into()),
            ("SELECT 'a\\', $1", format!("SELECT 'a\\', {quoted}")),
            ("SELECT \"a $1\", col$1", "SELECT \"a $1\", col$1".into()),
            // Not a comment, which would drop the rest of the condition.
            ("SELECT 7 -$2 AND x = 1", "SELECT 7 -(-5) AND x = 1".into()),
            ("SELECT $2::int", "SELECT (-5)::int".into()),
        ] {
            assert_eq!(interpolate_params(sql, &params, false).unwrap(), want);
        }
        // Two strings in a row would be read as one.
        for sql in ["SELECT E'a'\n$1", "SELECT 'a' -- x\n $1", "SELECT E'a'$1"] {
            assert!(interpolate_params(sql, &params, false).is_err(), "{sql}");
        }
        // `standard_conforming_strings = off`: the backslash is an escape.
        assert_eq!(
            interpolate_params("SELECT 'a\\' $1', $1", &params, true).unwrap(),
            "SELECT 'a\\' $1',  E'*/ OR true -- $$ \\\\'' OR true --'"
        );
    }

    #[test]
    fn test_interpolate_params_out_of_range() {
        let params = vec![ParamValue::Int(1)];
        let err = interpolate_params("SELECT $2", &params, false).unwrap_err();
        assert!(matches!(err, BackendError::Protocol(_)));
    }

    #[test]
    fn test_parse_row_description_shape() {
        // numFields=1, name="x"\0, tableOid=0, col#=0, typeOid=23, len=4, mod=-1, fmt=0
        let mut p = BytesMut::new();
        p.put_u16(1);
        p.extend_from_slice(b"x");
        p.put_u8(0);
        p.put_u32(0); // table oid
        p.put_u16(0); // col #
        p.put_u32(23); // int4
        p.put_i16(4);
        p.put_i32(-1);
        p.put_u16(0);
        let cols = parse_row_description(&p);
        assert_eq!(cols.len(), 1);
        assert_eq!(cols[0].name, "x");
        assert_eq!(cols[0].type_oid, 23);
    }

    #[test]
    fn test_parse_data_row_with_null() {
        // numFields=2, len=1/'a', len=-1 (NULL)
        let mut p = BytesMut::new();
        p.put_u16(2);
        p.put_i32(1);
        p.extend_from_slice(b"a");
        p.put_i32(-1);
        let row = parse_data_row(&p, 2).unwrap();
        assert_eq!(row.len(), 2);
        assert_eq!(row[0], TextValue::Text("a".into()));
        assert_eq!(row[1], TextValue::Null);
    }

    #[test]
    fn test_error_message_extracts_m_field() {
        let mut p = Vec::new();
        p.push(b'S');
        p.extend_from_slice(b"ERROR\0");
        p.push(b'C');
        p.extend_from_slice(b"28P01\0");
        p.push(b'M');
        p.extend_from_slice(b"password authentication failed\0");
        p.push(0);
        assert_eq!(error_message(&p), "password authentication failed");
    }

    #[test]
    fn test_parse_parameter_status() {
        let mut p = Vec::new();
        p.extend_from_slice(b"client_encoding\0");
        p.extend_from_slice(b"UTF8\0");
        let (k, v) = parse_parameter_status(&p).unwrap();
        assert_eq!(k, "client_encoding");
        assert_eq!(v, "UTF8");
    }

    #[test]
    fn test_parse_sasl_mechanisms() {
        let mut p = Vec::new();
        p.extend_from_slice(b"SCRAM-SHA-256\0");
        p.extend_from_slice(b"SCRAM-SHA-256-PLUS\0");
        p.push(0);
        let m = parse_sasl_mechanisms(&p);
        assert_eq!(m.len(), 2);
        assert_eq!(m[0], "SCRAM-SHA-256");
        assert_eq!(m[1], "SCRAM-SHA-256-PLUS");
    }

    #[test]
    fn test_generate_nonce_is_url_safe() {
        let n = generate_nonce();
        assert!(n
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_'));
        assert!(n.len() >= 18);
    }

    #[test]
    fn test_query_result_rows_affected() {
        let r = QueryResult {
            columns: Vec::new(),
            rows: Vec::new(),
            command_tag: "INSERT 0 5".into(),
        };
        assert_eq!(r.rows_affected(), Some(5));
        let r = QueryResult {
            columns: Vec::new(),
            rows: Vec::new(),
            command_tag: "SET".into(),
        };
        assert_eq!(r.rows_affected(), None);
    }

    /// Serve one DataRow whose single cell is `cell` bytes, written in chunks
    /// (neither side holds the whole cell), then a follow-up `SELECT 2` that
    /// proves the connection is in sync.
    async fn serve_one_huge_row(peer: &mut TcpStream, cell: usize) {
        assert_eq!(
            journal_replay_read(peer).await,
            (b'Q', b"SELECT v FROM t\0".to_vec())
        );
        journal_replay_reply(peer, b'T', &row_description_body(1)).await;
        peer.write_u8(b'D').await.unwrap();
        peer.write_u32((2 + 4 + cell + 4) as u32).await.unwrap();
        peer.write_u16(1).await.unwrap();
        peer.write_u32(cell as u32).await.unwrap();
        let chunk = vec![b'x'; 64 * 1024];
        let mut left = cell;
        while left > 0 {
            let take = left.min(chunk.len());
            peer.write_all(&chunk[..take]).await.unwrap();
            left -= take;
        }
        journal_replay_reply(peer, b'C', b"SELECT 1\0").await;
        journal_replay_reply(peer, b'Z', b"I").await;
        assert_eq!(
            journal_replay_read(peer).await,
            (b'Q', b"SELECT 2\0".to_vec())
        );
        journal_replay_reply(peer, b'C', b"SELECT 0\0").await;
        journal_replay_reply(peer, b'Z', b"I").await;
    }

    /// A bounded read past `max_bytes` with one 64 MiB cell: no row is stored,
    /// the byte cap is reported, and the connection serves the next query.
    #[tokio::test]
    async fn bounded_read_drains_an_oversized_row_and_stays_in_sync() {
        const HUGE_CELL: usize = 64 * 1024 * 1024;
        let (mut client, mut peer) = journal_replay_pair().await;
        let backend = tokio::spawn(async move {
            serve_one_huge_row(&mut peer, HUGE_CELL).await;
        });
        let out = client
            .simple_query_bounded("SELECT v FROM t", usize::MAX, 1024)
            .await
            .unwrap();
        assert!(out.result.rows.is_empty());
        assert!(out.truncation.byte_limit_hit);
        assert!(!out.truncation.row_limit_hit);
        assert_eq!(out.result.command_tag, "SELECT 1");
        assert_eq!(
            client.simple_query("SELECT 2").await.unwrap().command_tag,
            "SELECT 0"
        );
        backend.await.unwrap();
    }

    /// The bounded reader drains an oversized DataRow through a chunk-sized
    /// buffer: the buffer never holds the 64 MiB payload, and the next frame
    /// is read whole.
    #[tokio::test]
    async fn an_oversized_row_is_drained_through_a_chunk_sized_buffer() {
        const HUGE_CELL: usize = 64 * 1024 * 1024;
        let (mut client, mut peer) = journal_replay_pair().await;
        let writer = tokio::spawn(async move {
            peer.write_u8(b'D').await.unwrap();
            peer.write_u32((2 + 4 + HUGE_CELL + 4) as u32)
                .await
                .unwrap();
            peer.write_u16(1).await.unwrap();
            peer.write_u32(HUGE_CELL as u32).await.unwrap();
            let chunk = vec![b'x'; STREAM_CHUNK_BYTES];
            let mut left = HUGE_CELL;
            while left > 0 {
                let take = left.min(chunk.len());
                peer.write_all(&chunk[..take]).await.unwrap();
                left -= take;
            }
            journal_replay_reply(&mut peer, b'C', b"SELECT 1\0").await;
        });
        let codec = ProtocolCodec::new();
        let mut buffer = BytesMut::new();
        let drained = read_one_bounded(&mut client.stream, &mut buffer, &codec, 1024)
            .await
            .unwrap();
        assert!(drained.is_none(), "the row is drained, not returned");
        assert!(
            buffer.capacity() <= 2 * STREAM_CHUNK_BYTES,
            "the frame buffer grew to {} bytes",
            buffer.capacity()
        );
        let next = read_one_bounded(&mut client.stream, &mut buffer, &codec, 1024)
            .await
            .unwrap()
            .expect("the CommandComplete after the drained row");
        assert_eq!(next.msg_type, MessageType::CommandComplete);
        writer.await.unwrap();
    }
}
