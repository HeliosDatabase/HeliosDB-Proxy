//! Bounded-memory streaming k-way merge engine for cross-shard `SELECT` queries.
//!
//! Replaces buffer-all-rows scatter-gather with incremental pull-based merging:
//! - K-way min-heap (`BinaryHeap`) over per-shard row streams for `ORDER BY`
//! - Early stop as soon as `OFFSET + LIMIT` output rows are produced
//! - Streaming `DISTINCT` (`O(1)` memory on sorted streams; bounded hash fallback)
//! - Streaming `GROUP BY` / aggregates / `HAVING` over group-sorted shard streams
//!   (`O(K)` memory, plus bounded top-N heap for post-aggregate `ORDER BY ... LIMIT N`,
//!   and bounded hash aggregation failing closed with `53200` at `max_merge_memory_bytes`)
//! - Exact decimal `SUM` / `AVG` via [`PgNumeric`] and exact typed comparisons
//!   across `numeric`, dates, timestamps, times, intervals, and arrays
//! - Incremental wire frame reader (`PgWireShardStream`) and chunk-flushing
//!   client writer (`PgWireRowSink`) so peak proxy memory stays independent of
//!   result size even for multi-gigabyte sorted scatter reads.

use crate::backend::{ColumnMeta, TextValue};
use crate::config::PartialResultPolicy;
use crate::protocol::{ErrorResponse, Message, MessageType};
use crate::sharding::merge::{
    append_data_row_frame, cmp_cells, cmp_rows_by_resolved, encode_command_complete_frame,
    encode_notice_frame, encode_row_description_frame, estimate_row_bytes, eval_having_expr,
    resolve_sort_keys, validate_result_formats, AggOp, GroupByKey, ProjectedAgg, ScatterPlan,
};
use crate::sharding::pg_binary::{self, NumericSign, PgInterval, PgNumeric, PgTimeTz};
use bytes::{BufMut, BytesMut};
use std::cmp::Ordering;
use std::collections::{BinaryHeap, HashMap, HashSet};
use std::future::Future;
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

/// Chunk threshold before flushing buffered `DataRow` frames to the client socket.
pub const STREAM_CLIENT_FLUSH_BYTES: usize = 64 * 1024;

/// Error surfaced by a single shard stream (preserving exact PostgreSQL SQLSTATE).
#[derive(Debug, Clone)]
pub struct ShardStreamError {
    pub shard_id: String,
    pub sqlstate: String,
    pub message: String,
}

/// Terminal error returned by [`stream_merge_shards`].
#[derive(Debug, Clone)]
pub struct StreamMergeError {
    pub sqlstate: String,
    pub message: String,
    /// True if `RowDescription` or one or more `DataRow` frames were already handed to the sink.
    pub rows_already_sent: bool,
}

/// Execution telemetry from one streaming scatter-gather merge.
#[derive(Debug, Clone, Default)]
pub struct StreamMergeStats {
    pub rows_emitted: u64,
    pub bytes_streamed: u64,
    pub peak_memory_bytes: usize,
    pub rows_pulled: u64,
    pub stopped_early: bool,
}

/// Exact tracked memory ledger that fails closed with `53200` at `max_bytes`.
#[derive(Debug, Clone)]
pub struct MergeMemoryTracker {
    current: usize,
    peak: usize,
    max: usize,
}

impl MergeMemoryTracker {
    pub fn new(max_bytes: usize) -> Self {
        Self {
            current: 0,
            peak: 0,
            max: max_bytes,
        }
    }

    pub fn alloc(&mut self, bytes: usize) -> Result<(), StreamMergeError> {
        let next = self.current.saturating_add(bytes);
        if next > self.max {
            return Err(StreamMergeError {
                sqlstate: "53200".to_string(),
                message: format!(
                    "scatter-gather merge exceeded max_merge_memory_bytes ({next} > {})",
                    self.max
                ),
                rows_already_sent: false,
            });
        }
        self.current = next;
        if self.current > self.peak {
            self.peak = self.current;
        }
        Ok(())
    }

    pub fn free(&mut self, bytes: usize) {
        self.current = self.current.saturating_sub(bytes);
    }

    pub fn peak_bytes(&self) -> usize {
        self.peak
    }
}

/// Pull-based async row stream from one shard.
pub trait ShardRowSource {
    fn shard_id(&self) -> &str;
    fn columns(&self) -> &[ColumnMeta];
    fn next_row(
        &mut self,
    ) -> impl Future<Output = Result<Option<Vec<TextValue>>, ShardStreamError>> + Send;
}

/// Incremental row receiver for merged scatter-gather output.
pub trait MergeRowSink {
    fn on_columns(
        &mut self,
        columns: &[ColumnMeta],
    ) -> impl Future<Output = Result<(), (&'static str, String)>> + Send;

    fn on_notice(
        &mut self,
        message: &str,
    ) -> impl Future<Output = Result<(), (&'static str, String)>> + Send;

    fn on_row(
        &mut self,
        row: &[TextValue],
    ) -> impl Future<Output = Result<(), (&'static str, String)>> + Send;
}

// =============================================================================
// In-Memory Adapters (`VecRowSource` & `VecRowSink`)
// =============================================================================

/// In-memory [`ShardRowSource`] backed by a pre-populated `Vec` of rows.
#[derive(Debug)]
pub struct VecRowSource {
    shard_id: String,
    columns: Vec<ColumnMeta>,
    rows: std::vec::IntoIter<Vec<TextValue>>,
    error_after: Option<ShardStreamError>,
}

impl VecRowSource {
    pub fn new(shard_id: String, columns: Vec<ColumnMeta>, rows: Vec<Vec<TextValue>>) -> Self {
        Self {
            shard_id,
            columns,
            rows: rows.into_iter(),
            error_after: None,
        }
    }

    /// Inject a mid-stream error after all rows in `rows` have been yielded.
    pub fn with_trailing_error(mut self, err: ShardStreamError) -> Self {
        self.error_after = Some(err);
        self
    }
}

impl ShardRowSource for VecRowSource {
    fn shard_id(&self) -> &str {
        &self.shard_id
    }

    fn columns(&self) -> &[ColumnMeta] {
        &self.columns
    }

    async fn next_row(&mut self) -> Result<Option<Vec<TextValue>>, ShardStreamError> {
        if let Some(row) = self.rows.next() {
            Ok(Some(row))
        } else if let Some(err) = self.error_after.take() {
            Err(err)
        } else {
            Ok(None)
        }
    }
}

/// In-memory [`MergeRowSink`] collecting merged output for batch/test callers.
#[derive(Debug, Default)]
pub struct VecRowSink {
    pub columns: Vec<ColumnMeta>,
    pub rows: Vec<Vec<TextValue>>,
    pub notices: Vec<String>,
}

impl MergeRowSink for VecRowSink {
    async fn on_columns(&mut self, columns: &[ColumnMeta]) -> Result<(), (&'static str, String)> {
        self.columns = columns.to_vec();
        Ok(())
    }

    async fn on_notice(&mut self, message: &str) -> Result<(), (&'static str, String)> {
        self.notices.push(message.to_string());
        Ok(())
    }

    async fn on_row(&mut self, row: &[TextValue]) -> Result<(), (&'static str, String)> {
        self.rows.push(row.to_vec());
        Ok(())
    }
}

// =============================================================================
// Incremental PostgreSQL Wire Stream Reader & Client Sink
// =============================================================================

/// Owned state of a [`PgWireShardStream`] after Phase 1 header + first-row priming,
/// allowing callers to release and re-acquire `&mut ConnMap` borrows (e.g. for replica
/// primary fallback) without buffering the rest of the shard response.
#[derive(Debug)]
pub struct PrimedWireState {
    pub shard_id: String,
    pub columns: Vec<ColumnMeta>,
    pub prefetched_row: Option<Vec<TextValue>>,
    pub eof: bool,
    pub reached_rfq: bool,
    pub rfq_status: u8,
    pub observed_control_frames: Vec<u8>,
}

/// Incremental single-frame PostgreSQL wire reader over a shard connection.
///
/// Decodes one `DataRow` at a time from `buf` without buffering the whole result,
/// preserving exact backend SQLSTATEs and collecting small `ParameterStatus` /
/// `ErrorResponse` control frames for shard-map gossip observation.
pub struct PgWireShardStream<'a, R: AsyncRead + Unpin + Send> {
    shard_id: String,
    stream: &'a mut R,
    buf: &'a mut BytesMut,
    max_frame_bytes: usize,
    read_timeout: Duration,
    columns: Vec<ColumnMeta>,
    prefetched_row: Option<Vec<TextValue>>,
    eof: bool,
    reached_rfq: bool,
    rfq_status: u8,
    pending_error: Option<ShardStreamError>,
    observed_control_frames: Vec<u8>,
}

impl<'a, R: AsyncRead + Unpin + Send> PgWireShardStream<'a, R> {
    pub fn new(
        shard_id: String,
        stream: &'a mut R,
        buf: &'a mut BytesMut,
        max_frame_bytes: usize,
        read_timeout: Duration,
    ) -> Self {
        Self {
            shard_id,
            stream,
            buf,
            max_frame_bytes,
            read_timeout,
            columns: Vec::new(),
            prefetched_row: None,
            eof: false,
            reached_rfq: false,
            rfq_status: b'I',
            pending_error: None,
            observed_control_frames: Vec::new(),
        }
    }

    /// Detach the owned primed state so the underlying stream borrow can be released.
    pub fn into_primed(self) -> PrimedWireState {
        PrimedWireState {
            shard_id: self.shard_id,
            columns: self.columns,
            prefetched_row: self.prefetched_row,
            eof: self.eof,
            reached_rfq: self.reached_rfq,
            rfq_status: self.rfq_status,
            observed_control_frames: self.observed_control_frames,
        }
    }

    /// Re-attach a primed stream to its underlying socket and receive buffer.
    pub fn from_primed(
        primed: PrimedWireState,
        stream: &'a mut R,
        buf: &'a mut BytesMut,
        max_frame_bytes: usize,
        read_timeout: Duration,
    ) -> Self {
        Self {
            shard_id: primed.shard_id,
            stream,
            buf,
            max_frame_bytes,
            read_timeout,
            columns: primed.columns,
            prefetched_row: primed.prefetched_row,
            eof: primed.eof,
            reached_rfq: primed.reached_rfq,
            rfq_status: primed.rfq_status,
            pending_error: None,
            observed_control_frames: primed.observed_control_frames,
        }
    }

    /// Read frames until `RowDescription` + the first `DataRow` (or end/error) arrives.
    pub async fn read_header_and_first_row(&mut self) -> Result<(), ShardStreamError> {
        loop {
            let (tag, payload) = self.read_next_frame().await?;
            match tag {
                b'T' => {
                    self.columns = parse_row_description(&payload);
                }
                b'D' => {
                    let row = parse_data_row(&payload, self.columns.len()).map_err(|msg| {
                        ShardStreamError {
                            shard_id: self.shard_id.clone(),
                            sqlstate: "08P01".to_string(),
                            message: msg,
                        }
                    })?;
                    self.prefetched_row = Some(row);
                    return Ok(());
                }
                b'C' | b'I' | b'n' => {}
                b'S' => {
                    append_raw_frame(&mut self.observed_control_frames, tag, &payload);
                }
                b'E' => {
                    append_raw_frame(&mut self.observed_control_frames, tag, &payload);
                    let (code, msg) = parse_error_code_and_message(&payload);
                    self.pending_error = Some(ShardStreamError {
                        shard_id: self.shard_id.clone(),
                        sqlstate: code,
                        message: msg,
                    });
                }
                b'Z' => {
                    self.reached_rfq = true;
                    self.eof = true;
                    self.rfq_status = payload.first().copied().unwrap_or(b'I');
                    if let Some(err) = self.pending_error.take() {
                        return Err(err);
                    }
                    return Ok(());
                }
                _ => {}
            }
        }
    }

    /// True if this shard stream reached `ReadyForQuery` cleanly so the connection stays usable.
    pub fn reached_rfq(&self) -> bool {
        self.reached_rfq
    }

    pub fn rfq_status(&self) -> u8 {
        self.rfq_status
    }

    /// Raw `ParameterStatus` ('S') and `ErrorResponse` ('E') frames observed on this stream.
    pub fn observed_control_frames(&self) -> &[u8] {
        &self.observed_control_frames
    }

    /// Discard remaining unread frames in `O(1)` memory until `ReadyForQuery` (used on
    /// early stop inside an explicit transaction to keep the shard socket synchronized).
    pub async fn drain_to_rfq(&mut self) -> Result<(), ShardStreamError> {
        if self.reached_rfq {
            return Ok(());
        }
        loop {
            let (tag, payload) = self.read_next_frame().await?;
            match tag {
                b'S' | b'E' => {
                    append_raw_frame(&mut self.observed_control_frames, tag, &payload);
                }
                b'Z' => {
                    self.reached_rfq = true;
                    self.eof = true;
                    self.rfq_status = payload.first().copied().unwrap_or(b'I');
                    return Ok(());
                }
                _ => {}
            }
        }
    }

    async fn read_next_frame(&mut self) -> Result<(u8, Vec<u8>), ShardStreamError> {
        loop {
            if self.buf.len() >= 5 {
                let len = u32::from_be_bytes([self.buf[1], self.buf[2], self.buf[3], self.buf[4]])
                    as usize;
                if len < 4 || len > self.max_frame_bytes {
                    return Err(ShardStreamError {
                        shard_id: self.shard_id.clone(),
                        sqlstate: "08P01".to_string(),
                        message: format!("invalid backend frame length {len}"),
                    });
                }
                let total = len + 1;
                if self.buf.len() >= total {
                    let frame = self.buf.split_to(total);
                    let tag = frame[0];
                    let payload = frame[5..].to_vec();
                    return Ok((tag, payload));
                }
            }
            let n = tokio::time::timeout(self.read_timeout, self.stream.read_buf(self.buf))
                .await
                .map_err(|_| ShardStreamError {
                    shard_id: self.shard_id.clone(),
                    sqlstate: "57014".to_string(),
                    message: format!(
                        "scatter shard {} read timeout after {}ms",
                        self.shard_id,
                        self.read_timeout.as_millis()
                    ),
                })?
                .map_err(|e| ShardStreamError {
                    shard_id: self.shard_id.clone(),
                    sqlstate: "08006".to_string(),
                    message: format!("backend shard read error: {e}"),
                })?;
            if n == 0 {
                return Err(ShardStreamError {
                    shard_id: self.shard_id.clone(),
                    sqlstate: "08006".to_string(),
                    message: "backend shard closed connection mid-response".to_string(),
                });
            }
        }
    }
}

impl<R: AsyncRead + Unpin + Send> ShardRowSource for PgWireShardStream<'_, R> {
    fn shard_id(&self) -> &str {
        &self.shard_id
    }

    fn columns(&self) -> &[ColumnMeta] {
        &self.columns
    }

    async fn next_row(&mut self) -> Result<Option<Vec<TextValue>>, ShardStreamError> {
        if let Some(row) = self.prefetched_row.take() {
            return Ok(Some(row));
        }
        if self.eof {
            return Ok(None);
        }
        loop {
            let (tag, payload) = self.read_next_frame().await?;
            match tag {
                b'T' => {
                    self.columns = parse_row_description(&payload);
                }
                b'D' => {
                    let row = parse_data_row(&payload, self.columns.len()).map_err(|msg| {
                        ShardStreamError {
                            shard_id: self.shard_id.clone(),
                            sqlstate: "08P01".to_string(),
                            message: msg,
                        }
                    })?;
                    return Ok(Some(row));
                }
                b'S' => {
                    append_raw_frame(&mut self.observed_control_frames, tag, &payload);
                }
                b'E' => {
                    append_raw_frame(&mut self.observed_control_frames, tag, &payload);
                    let (code, msg) = parse_error_code_and_message(&payload);
                    self.pending_error = Some(ShardStreamError {
                        shard_id: self.shard_id.clone(),
                        sqlstate: code,
                        message: msg,
                    });
                }
                b'Z' => {
                    self.reached_rfq = true;
                    self.eof = true;
                    self.rfq_status = payload.first().copied().unwrap_or(b'I');
                    if let Some(err) = self.pending_error.take() {
                        return Err(err);
                    }
                    return Ok(None);
                }
                _ => {}
            }
        }
    }
}

/// Chunk-flushing PostgreSQL wire sink that streams merged `DataRow` frames
/// directly to a client socket with bounded memory (`<= 64 KiB` write buffer).
pub struct PgWireRowSink<'a, W: AsyncWrite + Unpin + Send> {
    writer: &'a mut W,
    result_formats: &'a [i16],
    emit_row_description: bool,
    columns: Vec<ColumnMeta>,
    buf: Vec<u8>,
    bytes_written: u64,
    rows_written: u64,
    flushed_any_wire: bool,
}

impl<'a, W: AsyncWrite + Unpin + Send> PgWireRowSink<'a, W> {
    pub fn new(writer: &'a mut W, result_formats: &'a [i16], emit_row_description: bool) -> Self {
        Self {
            writer,
            result_formats,
            emit_row_description,
            columns: Vec::new(),
            buf: Vec::with_capacity(STREAM_CLIENT_FLUSH_BYTES.min(8192)),
            bytes_written: 0,
            rows_written: 0,
            flushed_any_wire: false,
        }
    }

    /// Prepend Extended-protocol response prefix frames (e.g. `ParseComplete`,
    /// `BindComplete`, `ParameterDescription`, `RowDescription`) before rows stream.
    pub fn push_raw_prefix(&mut self, prefix: &[u8]) {
        self.buf.extend_from_slice(prefix);
    }

    pub fn columns(&self) -> &[ColumnMeta] {
        &self.columns
    }

    pub fn rows_written(&self) -> u64 {
        self.rows_written
    }

    pub fn bytes_written(&self) -> u64 {
        self.bytes_written
    }

    /// True if bytes have already been flushed to the underlying client writer.
    pub fn flushed_any_wire(&self) -> bool {
        self.flushed_any_wire
    }

    async fn flush_buf(&mut self) -> Result<(), (&'static str, String)> {
        if self.buf.is_empty() {
            return Ok(());
        }
        self.writer
            .write_all(&self.buf)
            .await
            .map_err(|e| ("08006", format!("Client write error: {e}")))?;
        self.bytes_written = self.bytes_written.saturating_add(self.buf.len() as u64);
        self.buf.clear();
        self.flushed_any_wire = true;
        Ok(())
    }

    /// Finalize a successful response with `CommandComplete`, optional trailing frames,
    /// and optional `ReadyForQuery`, flushing everything to the client.
    pub async fn finish_ok(
        &mut self,
        trailing_frames: &[u8],
        include_rfq: bool,
        rfq_status: u8,
    ) -> std::io::Result<u64> {
        self.buf
            .extend_from_slice(&encode_command_complete_frame(&format!(
                "SELECT {}",
                self.rows_written
            )));
        self.buf.extend_from_slice(trailing_frames);
        if include_rfq {
            let mut rfq = BytesMut::with_capacity(1);
            rfq.put_u8(rfq_status);
            self.buf
                .extend_from_slice(&Message::new(MessageType::ReadyForQuery, rfq).encode());
        }
        if !self.buf.is_empty() {
            self.writer.write_all(&self.buf).await?;
            self.bytes_written = self.bytes_written.saturating_add(self.buf.len() as u64);
            self.buf.clear();
            self.flushed_any_wire = true;
        }
        Ok(self.bytes_written)
    }

    /// Emit a clean `ErrorResponse` + `ReadyForQuery` (preserving any already-flushed
    /// complete `DataRow` frames if an error arrived mid-stream, or discarding buffered
    /// rows when nothing has hit the wire yet).
    pub async fn finish_error(
        &mut self,
        sqlstate: &str,
        message: &str,
        include_rfq: bool,
        rfq_status: u8,
    ) -> std::io::Result<u64> {
        if !self.flushed_any_wire {
            self.buf.clear();
        }
        let err_frame = ErrorResponse {
            fields: [
                ('S', "ERROR".to_string()),
                ('V', "ERROR".to_string()),
                ('C', sqlstate.to_string()),
                ('M', message.to_string()),
            ]
            .into(),
        }
        .encode()
        .encode();
        self.buf.extend_from_slice(&err_frame);
        if include_rfq {
            let mut rfq = BytesMut::with_capacity(1);
            rfq.put_u8(rfq_status);
            self.buf
                .extend_from_slice(&Message::new(MessageType::ReadyForQuery, rfq).encode());
        }
        self.writer.write_all(&self.buf).await?;
        self.bytes_written = self.bytes_written.saturating_add(self.buf.len() as u64);
        self.buf.clear();
        self.flushed_any_wire = true;
        Ok(self.bytes_written)
    }
}

impl<W: AsyncWrite + Unpin + Send> MergeRowSink for PgWireRowSink<'_, W> {
    async fn on_columns(&mut self, columns: &[ColumnMeta]) -> Result<(), (&'static str, String)> {
        validate_result_formats(columns, self.result_formats).map_err(|msg| ("0A000", msg))?;
        self.columns = columns.to_vec();
        if self.emit_row_description {
            self.buf
                .extend_from_slice(&encode_row_description_frame(columns, self.result_formats));
        }
        Ok(())
    }

    async fn on_notice(&mut self, message: &str) -> Result<(), (&'static str, String)> {
        self.buf.extend_from_slice(&encode_notice_frame(message));
        if self.buf.len() >= STREAM_CLIENT_FLUSH_BYTES {
            self.flush_buf().await?;
        }
        Ok(())
    }

    async fn on_row(&mut self, row: &[TextValue]) -> Result<(), (&'static str, String)> {
        append_data_row_frame(&self.columns, row, self.result_formats, &mut self.buf)
            .map_err(|msg| ("0A000", msg))?;
        self.rows_written = self.rows_written.saturating_add(1);
        if self.buf.len() >= STREAM_CLIENT_FLUSH_BYTES {
            self.flush_buf().await?;
        }
        Ok(())
    }
}

// =============================================================================
// Streaming K-Way Merge Engine
// =============================================================================

/// Stream-merge rows from `streams` according to `plan`, forwarding merged rows
/// incrementally to `sink` while strictly enforcing `max_memory_bytes` (`53200`)
/// and `partial_policy`.
pub async fn stream_merge_shards<S, W>(
    plan: &ScatterPlan,
    streams: &mut [S],
    startup_failures: Vec<ShardStreamError>,
    partial_policy: PartialResultPolicy,
    max_memory_bytes: usize,
    sink: &mut W,
) -> Result<StreamMergeStats, StreamMergeError>
where
    S: ShardRowSource,
    W: MergeRowSink,
{
    if !startup_failures.is_empty() && partial_policy == PartialResultPolicy::Fail {
        return Err(combine_failures(&startup_failures, false));
    }

    let mut tracker = MergeMemoryTracker::new(max_memory_bytes);
    let mut stats = StreamMergeStats::default();

    let Some(first_cols) = streams.first().map(|s| s.columns().to_vec()) else {
        sink.on_columns(&[])
            .await
            .map_err(|(c, m)| StreamMergeError {
                sqlstate: c.to_string(),
                message: m,
                rows_already_sent: false,
            })?;
        if !startup_failures.is_empty() {
            let ids: Vec<&str> = startup_failures
                .iter()
                .map(|e| e.shard_id.as_str())
                .collect();
            let notice = format!(
                "partial results returned; missing shards: {}",
                ids.join(", ")
            );
            sink.on_notice(&notice)
                .await
                .map_err(|(c, m)| StreamMergeError {
                    sqlstate: c.to_string(),
                    message: m,
                    rows_already_sent: true,
                })?;
        }
        return Ok(stats);
    };

    let has_grouping = !plan.aggregates.is_empty() || !plan.group_by_keys.is_empty();
    let hidden_set: HashSet<usize> = plan.hidden_shard_cols.iter().copied().collect();

    if has_grouping {
        let layout = build_agg_layout(plan, &first_cols, &hidden_set);
        sink.on_columns(&layout.out_cols)
            .await
            .map_err(|(c, m)| StreamMergeError {
                sqlstate: c.to_string(),
                message: m,
                rows_already_sent: false,
            })?;
        emit_startup_notice(&startup_failures, sink).await?;

        if plan.group_by_keys.is_empty() {
            merge_global_aggregates(
                plan,
                &layout,
                streams,
                partial_policy,
                &mut tracker,
                &mut stats,
                sink,
            )
            .await?;
        } else {
            let ctx = GroupStreamCtx {
                plan,
                shard_cols: &first_cols,
                layout: &layout,
                partial_policy,
            };
            merge_grouped_streams(&ctx, streams, &mut tracker, &mut stats, sink).await?;
        }
        stats.peak_memory_bytes = tracker.peak_bytes();
        return Ok(stats);
    }

    // Non-grouped SELECT path: strip hidden trailing ORDER BY columns from RowDescription.
    let visible_indices: Vec<usize> = (0..first_cols.len())
        .filter(|i| !hidden_set.contains(i))
        .collect();
    let out_cols: Vec<ColumnMeta> = visible_indices
        .iter()
        .map(|&i| first_cols[i].clone())
        .collect();
    sink.on_columns(&out_cols)
        .await
        .map_err(|(c, m)| StreamMergeError {
            sqlstate: c.to_string(),
            message: m,
            rows_already_sent: false,
        })?;
    emit_startup_notice(&startup_failures, sink).await?;

    let resolved_sort = resolve_sort_keys(&first_cols, &plan.merge_sort_keys, plan, true);
    if !resolved_sort.is_empty() {
        let ctx = KWayMergeCtx {
            plan,
            out_cols: &out_cols,
            visible_indices: &visible_indices,
            resolved_sort: &resolved_sort,
            partial_policy,
        };
        run_kway_sorted_stream(&ctx, streams, &mut tracker, &mut stats, sink).await?;
    } else if plan.distinct {
        let ctx = DistinctHashCtx {
            plan,
            out_cols: &out_cols,
            visible_indices: &visible_indices,
            partial_policy,
        };
        merge_distinct_hash_stream(&ctx, streams, &mut tracker, &mut stats, sink).await?;
    } else {
        merge_unordered_stream(
            plan,
            &visible_indices,
            streams,
            partial_policy,
            &mut tracker,
            &mut stats,
            sink,
        )
        .await?;
    }

    stats.peak_memory_bytes = tracker.peak_bytes();
    Ok(stats)
}

async fn emit_startup_notice<W: MergeRowSink>(
    startup_failures: &[ShardStreamError],
    sink: &mut W,
) -> Result<(), StreamMergeError> {
    if !startup_failures.is_empty() {
        let ids: Vec<&str> = startup_failures
            .iter()
            .map(|e| e.shard_id.as_str())
            .collect();
        let notice = format!(
            "partial results returned; missing shards: {}",
            ids.join(", ")
        );
        sink.on_notice(&notice)
            .await
            .map_err(|(c, m)| StreamMergeError {
                sqlstate: c.to_string(),
                message: m,
                rows_already_sent: true,
            })?;
    }
    Ok(())
}

fn combine_failures(failures: &[ShardStreamError], rows_already_sent: bool) -> StreamMergeError {
    if failures.len() == 1 {
        let f = &failures[0];
        return StreamMergeError {
            sqlstate: f.sqlstate.clone(),
            message: format!(
                "scatter-gather shard failure ({}): {}",
                f.shard_id, f.message
            ),
            rows_already_sent,
        };
    }
    let first_code = failures
        .iter()
        .find(|f| f.sqlstate != "08006")
        .or_else(|| failures.first())
        .map(|f| f.sqlstate.clone())
        .unwrap_or_else(|| "08006".to_string());
    let details = failures
        .iter()
        .map(|f| format!("{}: {}", f.shard_id, f.message))
        .collect::<Vec<_>>()
        .join("; ");
    StreamMergeError {
        sqlstate: first_code,
        message: format!("scatter-gather shard failure: {details}"),
        rows_already_sent,
    }
}

fn project_visible(row: &[TextValue], visible_indices: &[usize]) -> Vec<TextValue> {
    visible_indices
        .iter()
        .map(|&i| row.get(i).cloned().unwrap_or(TextValue::Null))
        .collect()
}

fn row_wire_approx_bytes(row: &[TextValue]) -> u64 {
    row.iter()
        .map(|c| match c {
            TextValue::Null => 4u64,
            TextValue::Text(s) => 4 + s.len() as u64,
        })
        .sum::<u64>()
        + 7
}

// -----------------------------------------------------------------------------
// Strategy 1: Plain Unordered Streaming Pass-Through (+ OFFSET / LIMIT)
// -----------------------------------------------------------------------------

async fn merge_unordered_stream<S, W>(
    plan: &ScatterPlan,
    visible_indices: &[usize],
    streams: &mut [S],
    partial_policy: PartialResultPolicy,
    tracker: &mut MergeMemoryTracker,
    stats: &mut StreamMergeStats,
    sink: &mut W,
) -> Result<(), StreamMergeError>
where
    S: ShardRowSource,
    W: MergeRowSink,
{
    let mut skipped = 0usize;
    let mut emitted = 0usize;
    let strip_hidden = visible_indices.len() != streams.first().map_or(0, |s| s.columns().len());

    if plan.limit == Some(0) {
        stats.stopped_early = true;
        return Ok(());
    }

    for stream in streams.iter_mut() {
        loop {
            match stream.next_row().await {
                Ok(Some(row)) => {
                    stats.rows_pulled += 1;
                    let row_mem = estimate_row_bytes(&row);
                    tracker.alloc(row_mem)?;
                    if skipped < plan.offset {
                        skipped += 1;
                        tracker.free(row_mem);
                        continue;
                    }
                    let out_slice;
                    let slice_ref: &[TextValue] = if strip_hidden {
                        out_slice = project_visible(&row, visible_indices);
                        &out_slice
                    } else {
                        &row
                    };
                    stats.bytes_streamed = stats
                        .bytes_streamed
                        .saturating_add(row_wire_approx_bytes(slice_ref));
                    sink.on_row(slice_ref)
                        .await
                        .map_err(|(c, m)| StreamMergeError {
                            sqlstate: c.to_string(),
                            message: m,
                            rows_already_sent: true,
                        })?;
                    tracker.free(row_mem);
                    emitted += 1;
                    stats.rows_emitted += 1;
                    if plan.limit == Some(emitted) {
                        stats.stopped_early = true;
                        return Ok(());
                    }
                }
                Ok(None) => break,
                Err(err) => {
                    if partial_policy == PartialResultPolicy::Warn {
                        let msg =
                            format!("partial results returned; missing shards: {}", err.shard_id);
                        sink.on_notice(&msg)
                            .await
                            .map_err(|(c, m)| StreamMergeError {
                                sqlstate: c.to_string(),
                                message: m,
                                rows_already_sent: true,
                            })?;
                        break;
                    }
                    return Err(StreamMergeError {
                        sqlstate: err.sqlstate,
                        message: format!(
                            "scatter-gather shard failure ({}): {}",
                            err.shard_id, err.message
                        ),
                        rows_already_sent: true,
                    });
                }
            }
        }
    }
    Ok(())
}

// -----------------------------------------------------------------------------
// Strategy 2: Bounded Hash DISTINCT (when `ORDER BY` could not be pushed)
// -----------------------------------------------------------------------------

struct DistinctHashCtx<'a> {
    plan: &'a ScatterPlan,
    out_cols: &'a [ColumnMeta],
    visible_indices: &'a [usize],
    partial_policy: PartialResultPolicy,
}

async fn merge_distinct_hash_stream<S, W>(
    ctx: &DistinctHashCtx<'_>,
    streams: &mut [S],
    tracker: &mut MergeMemoryTracker,
    stats: &mut StreamMergeStats,
    sink: &mut W,
) -> Result<(), StreamMergeError>
where
    S: ShardRowSource,
    W: MergeRowSink,
{
    let plan = ctx.plan;
    let out_cols = ctx.out_cols;
    let visible_indices = ctx.visible_indices;
    let partial_policy = ctx.partial_policy;
    if plan.limit == Some(0) {
        stats.stopped_early = true;
        return Ok(());
    }
    let mut seen: HashSet<Vec<CanonicalKeyCell>> = HashSet::new();
    let mut skipped = 0usize;
    let mut emitted = 0usize;
    let strip_hidden = visible_indices.len() != streams.first().map_or(0, |s| s.columns().len());

    for stream in streams.iter_mut() {
        loop {
            match stream.next_row().await {
                Ok(Some(row)) => {
                    stats.rows_pulled += 1;
                    let visible;
                    let vis_ref: &[TextValue] = if strip_hidden {
                        visible = project_visible(&row, visible_indices);
                        &visible
                    } else {
                        &row
                    };
                    let key = build_canonical_row_key(vis_ref, out_cols);
                    let key_bytes = estimate_canonical_key_bytes(&key);
                    if seen.contains(&key) {
                        continue;
                    }
                    tracker.alloc(key_bytes).map_err(|mut e| {
                        e.rows_already_sent = true;
                        e
                    })?;
                    seen.insert(key);
                    if skipped < plan.offset {
                        skipped += 1;
                        continue;
                    }
                    stats.bytes_streamed = stats
                        .bytes_streamed
                        .saturating_add(row_wire_approx_bytes(vis_ref));
                    sink.on_row(vis_ref)
                        .await
                        .map_err(|(c, m)| StreamMergeError {
                            sqlstate: c.to_string(),
                            message: m,
                            rows_already_sent: true,
                        })?;
                    emitted += 1;
                    stats.rows_emitted += 1;
                    if plan.limit == Some(emitted) {
                        stats.stopped_early = true;
                        return Ok(());
                    }
                }
                Ok(None) => break,
                Err(err) => {
                    if partial_policy == PartialResultPolicy::Warn {
                        let msg =
                            format!("partial results returned; missing shards: {}", err.shard_id);
                        sink.on_notice(&msg)
                            .await
                            .map_err(|(c, m)| StreamMergeError {
                                sqlstate: c.to_string(),
                                message: m,
                                rows_already_sent: true,
                            })?;
                        break;
                    }
                    return Err(StreamMergeError {
                        sqlstate: err.sqlstate,
                        message: format!(
                            "scatter-gather shard failure ({}): {}",
                            err.shard_id, err.message
                        ),
                        rows_already_sent: true,
                    });
                }
            }
        }
    }
    Ok(())
}

// -----------------------------------------------------------------------------
// Strategy 3: True K-Way Min-Heap Sorted Streaming Merge (+ DISTINCT + LIMIT/OFFSET)
// -----------------------------------------------------------------------------

/// Min-heap item carrying a pre-extracted sort order comparison reference.
struct MergeHeapItem {
    shard_idx: usize,
    row: Vec<TextValue>,
    mem_bytes: usize,
    /// Shared sort spec `(col_idx, oid, descending, nulls_first)`.
    spec: std::sync::Arc<Vec<(usize, u32, bool, bool)>>,
}

impl PartialEq for MergeHeapItem {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}
impl Eq for MergeHeapItem {}
impl PartialOrd for MergeHeapItem {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for MergeHeapItem {
    fn cmp(&self, other: &Self) -> Ordering {
        // Reverse ordering so Rust's max-BinaryHeap acts as a min-heap; break ties by shard_idx.
        cmp_rows_by_resolved(&other.row, &self.row, &self.spec)
            .then_with(|| other.shard_idx.cmp(&self.shard_idx))
    }
}

struct KWayMergeCtx<'a> {
    plan: &'a ScatterPlan,
    out_cols: &'a [ColumnMeta],
    visible_indices: &'a [usize],
    resolved_sort: &'a [(usize, u32, bool, bool)],
    partial_policy: PartialResultPolicy,
}

async fn run_kway_sorted_stream<S, W>(
    ctx: &KWayMergeCtx<'_>,
    streams: &mut [S],
    tracker: &mut MergeMemoryTracker,
    stats: &mut StreamMergeStats,
    sink: &mut W,
) -> Result<(), StreamMergeError>
where
    S: ShardRowSource,
    W: MergeRowSink,
{
    if ctx.plan.limit == Some(0) {
        stats.stopped_early = true;
        return Ok(());
    }
    let spec = std::sync::Arc::new(ctx.resolved_sort.to_vec());
    let mut heap: BinaryHeap<MergeHeapItem> = BinaryHeap::with_capacity(streams.len());
    let strip_hidden =
        ctx.visible_indices.len() != streams.first().map_or(0, |s| s.columns().len());

    // Prime heap with 1 initial row from each shard.
    for (s_idx, stream) in streams.iter_mut().enumerate() {
        match stream.next_row().await {
            Ok(Some(row)) => {
                stats.rows_pulled += 1;
                let mem_bytes = estimate_row_bytes(&row);
                tracker.alloc(mem_bytes).map_err(|mut e| {
                    e.rows_already_sent = true;
                    e
                })?;
                heap.push(MergeHeapItem {
                    shard_idx: s_idx,
                    row,
                    mem_bytes,
                    spec: std::sync::Arc::clone(&spec),
                });
            }
            Ok(None) => {}
            Err(err) => {
                handle_stream_error(err, ctx.partial_policy, sink).await?;
            }
        }
    }

    let mut prev_visible: Option<(Vec<TextValue>, usize)> = None;
    let mut tie_sort_anchor: Option<(Vec<TextValue>, usize)> = None;
    let mut tie_seen: HashSet<Vec<CanonicalKeyCell>> = HashSet::new();
    let mut tie_seen_bytes: usize = 0;

    let mut skipped = 0usize;
    let mut emitted = 0usize;

    while let Some(item) = heap.pop() {
        let shard_idx = item.shard_idx;
        let row = item.row;
        let mem_bytes = item.mem_bytes;

        let visible_owned;
        let vis_ref: &[TextValue] = if strip_hidden {
            visible_owned = project_visible(&row, ctx.visible_indices);
            &visible_owned
        } else {
            &row
        };

        let mut is_dup = false;
        if ctx.plan.distinct {
            if ctx.plan.distinct_sorted_all {
                if let Some((ref prev, _)) = prev_visible {
                    if rows_equal_typed(prev, vis_ref, ctx.out_cols) {
                        is_dup = true;
                    }
                }
                if !is_dup {
                    if let Some((_, prev_b)) = prev_visible.take() {
                        tracker.free(prev_b);
                    }
                    let copy = vis_ref.to_vec();
                    let copy_b = estimate_row_bytes(&copy);
                    tracker.alloc(copy_b).map_err(|mut e| {
                        e.rows_already_sent = true;
                        e
                    })?;
                    prev_visible = Some((copy, copy_b));
                }
            } else {
                // `SELECT DISTINCT * ORDER BY k`: clear dedup set whenever sort key changes.
                let same_run = tie_sort_anchor
                    .as_ref()
                    .is_some_and(|(a, _)| cmp_rows_by_resolved(a, &row, &spec) == Ordering::Equal);
                if !same_run {
                    if let Some((_, b)) = tie_sort_anchor.take() {
                        tracker.free(b);
                    }
                    tracker.free(tie_seen_bytes);
                    tie_seen.clear();
                    tie_seen_bytes = 0;
                    let anchor_b = estimate_row_bytes(&row);
                    tracker.alloc(anchor_b).map_err(|mut e| {
                        e.rows_already_sent = true;
                        e
                    })?;
                    tie_sort_anchor = Some((row.clone(), anchor_b));
                }
                let key = build_canonical_row_key(vis_ref, ctx.out_cols);
                if tie_seen.contains(&key) {
                    is_dup = true;
                } else {
                    let kb = estimate_canonical_key_bytes(&key);
                    tracker.alloc(kb).map_err(|mut e| {
                        e.rows_already_sent = true;
                        e
                    })?;
                    tie_seen_bytes += kb;
                    tie_seen.insert(key);
                }
            }
        }

        if !is_dup {
            if skipped < ctx.plan.offset {
                skipped += 1;
            } else {
                stats.bytes_streamed = stats
                    .bytes_streamed
                    .saturating_add(row_wire_approx_bytes(vis_ref));
                sink.on_row(vis_ref)
                    .await
                    .map_err(|(c, m)| StreamMergeError {
                        sqlstate: c.to_string(),
                        message: m,
                        rows_already_sent: true,
                    })?;
                emitted += 1;
                stats.rows_emitted += 1;
                if ctx.plan.limit == Some(emitted) {
                    tracker.free(mem_bytes);
                    stats.stopped_early = true;
                    break;
                }
            }
        }
        tracker.free(mem_bytes);

        // Pull next row from the shard that just produced the minimum row.
        match streams[shard_idx].next_row().await {
            Ok(Some(next_row)) => {
                stats.rows_pulled += 1;
                let next_mem = estimate_row_bytes(&next_row);
                tracker.alloc(next_mem).map_err(|mut e| {
                    e.rows_already_sent = true;
                    e
                })?;
                heap.push(MergeHeapItem {
                    shard_idx,
                    row: next_row,
                    mem_bytes: next_mem,
                    spec: std::sync::Arc::clone(&spec),
                });
            }
            Ok(None) => {}
            Err(err) => {
                handle_stream_error(err, ctx.partial_policy, sink).await?;
            }
        }
    }

    // Release remaining heap memory accounting cleanly.
    while let Some(item) = heap.pop() {
        tracker.free(item.mem_bytes);
    }
    if let Some((_, b)) = prev_visible.take() {
        tracker.free(b);
    }
    if let Some((_, b)) = tie_sort_anchor.take() {
        tracker.free(b);
    }
    tracker.free(tie_seen_bytes);
    Ok(())
}

async fn handle_stream_error<W: MergeRowSink>(
    err: ShardStreamError,
    partial_policy: PartialResultPolicy,
    sink: &mut W,
) -> Result<(), StreamMergeError> {
    if partial_policy == PartialResultPolicy::Warn {
        let msg = format!("partial results returned; missing shards: {}", err.shard_id);
        sink.on_notice(&msg)
            .await
            .map_err(|(c, m)| StreamMergeError {
                sqlstate: c.to_string(),
                message: m,
                rows_already_sent: true,
            })?;
        Ok(())
    } else {
        Err(StreamMergeError {
            sqlstate: err.sqlstate,
            message: format!(
                "scatter-gather shard failure ({}): {}",
                err.shard_id, err.message
            ),
            rows_already_sent: true,
        })
    }
}

// -----------------------------------------------------------------------------
// Strategy 4 & 5: Streaming GROUP BY / Aggregates / HAVING + Bounded Hash Fallback
// -----------------------------------------------------------------------------

struct AggLayout<'a> {
    out_cols: Vec<ColumnMeta>,
    col_plan: Vec<(Option<&'a ProjectedAgg>, usize, u32)>,
}

fn build_agg_layout<'a>(
    plan: &'a ScatterPlan,
    shard_cols: &[ColumnMeta],
    hidden_set: &HashSet<usize>,
) -> AggLayout<'a> {
    let mut out_cols = Vec::new();
    let mut is_avg_cnt_skip = HashSet::new();
    let agg_by_sum_idx: HashMap<usize, &'a ProjectedAgg> = plan
        .aggregates
        .iter()
        .map(|a| (a.shard_sum_idx, a))
        .collect();
    for a in &plan.aggregates {
        if let Some(cidx) = a.shard_cnt_idx {
            is_avg_cnt_skip.insert(cidx);
        }
    }
    let mut col_plan = Vec::new();
    for (idx, meta) in shard_cols.iter().enumerate() {
        if is_avg_cnt_skip.contains(&idx) || hidden_set.contains(&idx) {
            continue;
        }
        if let Some(&agg) = agg_by_sum_idx.get(&idx) {
            let oid = if agg.op == AggOp::Avg {
                if matches!(meta.type_oid, 700 | 701) {
                    701
                } else {
                    1700
                }
            } else {
                meta.type_oid
            };
            out_cols.push(ColumnMeta {
                name: agg.output_name.clone(),
                type_oid: oid,
            });
            col_plan.push((Some(agg), idx, meta.type_oid));
        } else {
            out_cols.push(meta.clone());
            col_plan.push((None, idx, meta.type_oid));
        }
    }
    AggLayout { out_cols, col_plan }
}

#[derive(Clone)]
enum AggAcc {
    Pass(TextValue),
    Count(i128),
    SumInt { val: i128, seen: bool },
    SumNumeric { val: PgNumeric, seen: bool },
    SumFloat { val: f64, seen: bool },
    Min { val: Option<TextValue>, oid: u32 },
    Max { val: Option<TextValue>, oid: u32 },
    AvgNumeric { sum: PgNumeric, count: i64 },
    AvgFloat { sum: f64, count: i64 },
    BoolAnd(Option<bool>),
    BoolOr(Option<bool>),
    StringAgg { parts: Vec<String>, sep: String },
    ArrayAgg(Vec<String>),
}

impl AggAcc {
    fn init_for(
        maybe_agg: Option<&ProjectedAgg>,
        shard_idx: usize,
        shard_oid: u32,
        first_row: &[TextValue],
    ) -> Self {
        let Some(agg) = maybe_agg else {
            return Self::Pass(first_row.get(shard_idx).cloned().unwrap_or(TextValue::Null));
        };
        match agg.op {
            AggOp::Count => Self::Count(0),
            AggOp::Sum => match shard_oid {
                700 | 701 => Self::SumFloat {
                    val: 0.0,
                    seen: false,
                },
                21 | 23 => Self::SumInt {
                    val: 0,
                    seen: false,
                },
                _ => Self::SumNumeric {
                    val: PgNumeric::zero(),
                    seen: false,
                },
            },
            AggOp::Min => Self::Min {
                val: None,
                oid: shard_oid,
            },
            AggOp::Max => Self::Max {
                val: None,
                oid: shard_oid,
            },
            AggOp::Avg => {
                if matches!(shard_oid, 700 | 701) {
                    Self::AvgFloat { sum: 0.0, count: 0 }
                } else {
                    Self::AvgNumeric {
                        sum: PgNumeric::zero(),
                        count: 0,
                    }
                }
            }
            AggOp::BoolAnd => Self::BoolAnd(None),
            AggOp::BoolOr => Self::BoolOr(None),
            AggOp::StringAgg => Self::StringAgg {
                parts: Vec::new(),
                sep: agg
                    .string_agg_sep
                    .clone()
                    .unwrap_or_else(|| ",".to_string()),
            },
            AggOp::ArrayAgg => Self::ArrayAgg(Vec::new()),
        }
    }

    fn fold(&mut self, agg: &ProjectedAgg, shard_idx: usize, row: &[TextValue]) -> usize {
        let cell = row.get(shard_idx).unwrap_or(&TextValue::Null);
        let mut added_mem = 0usize;
        match self {
            Self::Pass(_) => {}
            Self::Count(c) => {
                if let TextValue::Text(s) = cell {
                    *c += s.parse::<i128>().unwrap_or(0);
                }
            }
            Self::SumInt { val, seen } => {
                if let TextValue::Text(s) = cell {
                    *seen = true;
                    *val += s.parse::<i128>().unwrap_or(0);
                }
            }
            Self::SumNumeric { val, seen } => {
                if let TextValue::Text(s) = cell {
                    if let Some(num) = PgNumeric::parse(s) {
                        if !*seen {
                            *val = num;
                            *seen = true;
                        } else {
                            *val = val.add(&num);
                        }
                    }
                }
            }
            Self::SumFloat { val, seen } => {
                if let TextValue::Text(s) = cell {
                    if let Ok(f) = s.parse::<f64>() {
                        *seen = true;
                        *val += f;
                    }
                }
            }
            Self::Min { val, oid } => {
                if !matches!(cell, TextValue::Null) {
                    match val {
                        None => {
                            if let TextValue::Text(s) = cell {
                                added_mem += s.len();
                            }
                            *val = Some(cell.clone());
                        }
                        Some(existing) => {
                            if cmp_cells(cell, existing, *oid) == Ordering::Less {
                                *existing = cell.clone();
                            }
                        }
                    }
                }
            }
            Self::Max { val, oid } => {
                if !matches!(cell, TextValue::Null) {
                    match val {
                        None => {
                            if let TextValue::Text(s) = cell {
                                added_mem += s.len();
                            }
                            *val = Some(cell.clone());
                        }
                        Some(existing) => {
                            if cmp_cells(cell, existing, *oid) == Ordering::Greater {
                                *existing = cell.clone();
                            }
                        }
                    }
                }
            }
            Self::AvgNumeric { sum, count } => {
                if let TextValue::Text(s) = cell {
                    if let Some(num) = PgNumeric::parse(s) {
                        if *count == 0 && sum.digits.is_empty() && sum.dscale == 0 {
                            *sum = num;
                        } else {
                            *sum = sum.add(&num);
                        }
                    }
                }
                if let Some(cnt_idx) = agg.shard_cnt_idx {
                    if let Some(TextValue::Text(cs)) = row.get(cnt_idx) {
                        *count += cs.parse::<i64>().unwrap_or(0);
                    }
                }
            }
            Self::AvgFloat { sum, count } => {
                if let TextValue::Text(s) = cell {
                    if let Ok(f) = s.parse::<f64>() {
                        *sum += f;
                    }
                }
                if let Some(cnt_idx) = agg.shard_cnt_idx {
                    if let Some(TextValue::Text(cs)) = row.get(cnt_idx) {
                        *count += cs.parse::<i64>().unwrap_or(0);
                    }
                }
            }
            Self::BoolAnd(cur) => {
                if let TextValue::Text(s) = cell {
                    let b = matches!(s.as_str(), "t" | "true" | "1");
                    *cur = Some(cur.map_or(b, |prev| prev && b));
                }
            }
            Self::BoolOr(cur) => {
                if let TextValue::Text(s) = cell {
                    let b = matches!(s.as_str(), "t" | "true" | "1");
                    *cur = Some(cur.map_or(b, |prev| prev || b));
                }
            }
            Self::StringAgg { parts, .. } => {
                if let TextValue::Text(s) = cell {
                    added_mem += 24 + s.len();
                    parts.push(s.clone());
                }
            }
            Self::ArrayAgg(parts) => {
                if let TextValue::Text(s) = cell {
                    let inner = s
                        .strip_prefix('{')
                        .and_then(|r| r.strip_suffix('}'))
                        .unwrap_or(s);
                    if !inner.is_empty() {
                        added_mem += 24 + inner.len();
                        parts.push(inner.to_string());
                    }
                }
            }
        }
        added_mem
    }

    fn finalize(self) -> TextValue {
        match self {
            Self::Pass(v) => v,
            Self::Count(c) => TextValue::Text(c.to_string()),
            Self::SumInt { val, seen } => {
                if !seen {
                    TextValue::Null
                } else {
                    TextValue::Text(val.to_string())
                }
            }
            Self::SumNumeric { val, seen } => {
                if !seen {
                    TextValue::Null
                } else {
                    TextValue::Text(val.to_string())
                }
            }
            Self::SumFloat { val, seen } => {
                if !seen {
                    TextValue::Null
                } else {
                    TextValue::Text(format!("{val}"))
                }
            }
            Self::Min { val, .. } | Self::Max { val, .. } => val.unwrap_or(TextValue::Null),
            Self::AvgNumeric { sum, count } => {
                if count <= 0 {
                    TextValue::Null
                } else {
                    match sum.div_u64_pg(count as u64) {
                        Some(avg) => TextValue::Text(avg.to_string()),
                        None => TextValue::Null,
                    }
                }
            }
            Self::AvgFloat { sum, count } => {
                if count <= 0 {
                    TextValue::Null
                } else {
                    TextValue::Text(format!("{}", sum / (count as f64)))
                }
            }
            Self::BoolAnd(b) | Self::BoolOr(b) => match b {
                None => TextValue::Null,
                Some(true) => TextValue::Text("t".into()),
                Some(false) => TextValue::Text("f".into()),
            },
            Self::StringAgg { parts, sep } => {
                if parts.is_empty() {
                    TextValue::Null
                } else {
                    TextValue::Text(parts.join(&sep))
                }
            }
            Self::ArrayAgg(parts) => {
                if parts.is_empty() {
                    TextValue::Null
                } else {
                    TextValue::Text(format!("{{{}}}", parts.join(",")))
                }
            }
        }
    }
}

fn init_group_accs(layout: &AggLayout<'_>, first_row: &[TextValue]) -> Vec<AggAcc> {
    layout
        .col_plan
        .iter()
        .map(|&(maybe_agg, shard_idx, shard_oid)| {
            AggAcc::init_for(maybe_agg, shard_idx, shard_oid, first_row)
        })
        .collect()
}

fn fold_group_accs(layout: &AggLayout<'_>, accs: &mut [AggAcc], row: &[TextValue]) -> usize {
    let mut mem = 0usize;
    for (idx, &(maybe_agg, shard_idx, _)) in layout.col_plan.iter().enumerate() {
        if let Some(agg) = maybe_agg {
            mem += accs[idx].fold(agg, shard_idx, row);
        }
    }
    mem
}

fn finalize_group_accs(accs: Vec<AggAcc>) -> Vec<TextValue> {
    accs.into_iter().map(AggAcc::finalize).collect()
}

async fn merge_global_aggregates<S, W>(
    plan: &ScatterPlan,
    layout: &AggLayout<'_>,
    streams: &mut [S],
    partial_policy: PartialResultPolicy,
    tracker: &mut MergeMemoryTracker,
    stats: &mut StreamMergeStats,
    sink: &mut W,
) -> Result<(), StreamMergeError>
where
    S: ShardRowSource,
    W: MergeRowSink,
{
    let mut accs: Option<Vec<AggAcc>> = None;
    for stream in streams.iter_mut() {
        loop {
            match stream.next_row().await {
                Ok(Some(row)) => {
                    stats.rows_pulled += 1;
                    let entry = accs.get_or_insert_with(|| init_group_accs(layout, &row));
                    let added = fold_group_accs(layout, entry, &row);
                    if added > 0 {
                        tracker.alloc(added).map_err(|mut e| {
                            e.rows_already_sent = true;
                            e
                        })?;
                    }
                }
                Ok(None) => break,
                Err(err) => {
                    handle_stream_error(err, partial_policy, sink).await?;
                    break;
                }
            }
        }
    }

    let final_row: Vec<TextValue> = match accs {
        Some(a) => finalize_group_accs(a),
        None => layout
            .col_plan
            .iter()
            .map(|&(maybe_agg, _, _)| match maybe_agg {
                Some(agg) if agg.op == AggOp::Count => TextValue::Text("0".to_string()),
                _ => TextValue::Null,
            })
            .collect(),
    };

    if let Some(ref having) = plan.having_expr {
        if !eval_having_expr(having, &layout.out_cols, plan, &final_row) {
            return Ok(());
        }
    }
    if plan.offset == 0 && plan.limit != Some(0) {
        stats.bytes_streamed = stats
            .bytes_streamed
            .saturating_add(row_wire_approx_bytes(&final_row));
        sink.on_row(&final_row)
            .await
            .map_err(|(c, m)| StreamMergeError {
                sqlstate: c.to_string(),
                message: m,
                rows_already_sent: true,
            })?;
        stats.rows_emitted += 1;
    }
    Ok(())
}

/// Top-N max-heap entry for post-aggregate `ORDER BY ... LIMIT N` (keeps worst item at top).
struct TopNEntry {
    row: Vec<TextValue>,
    mem_bytes: usize,
    spec: std::sync::Arc<Vec<(usize, u32, bool, bool)>>,
}

impl PartialEq for TopNEntry {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}
impl Eq for TopNEntry {}
impl PartialOrd for TopNEntry {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for TopNEntry {
    fn cmp(&self, other: &Self) -> Ordering {
        // Max-heap on output order so `pop()` evicts the WORST row (largest under desired order).
        cmp_rows_by_resolved(&self.row, &other.row, &self.spec)
    }
}

struct GroupStreamCtx<'a> {
    plan: &'a ScatterPlan,
    shard_cols: &'a [ColumnMeta],
    layout: &'a AggLayout<'a>,
    partial_policy: PartialResultPolicy,
}

async fn merge_grouped_streams<S, W>(
    ctx: &GroupStreamCtx<'_>,
    streams: &mut [S],
    tracker: &mut MergeMemoryTracker,
    stats: &mut StreamMergeStats,
    sink: &mut W,
) -> Result<(), StreamMergeError>
where
    S: ShardRowSource,
    W: MergeRowSink,
{
    let resolved_group_sort =
        resolve_sort_keys(ctx.shard_cols, &ctx.plan.group_sort_keys, ctx.plan, true);

    if ctx.plan.group_order_pushed && !resolved_group_sort.is_empty() {
        merge_sorted_group_streams(ctx, &resolved_group_sort, streams, tracker, stats, sink).await
    } else {
        let group_col_indices = resolve_group_col_indices(ctx.plan, ctx.shard_cols);
        merge_hash_group_streams(ctx, &group_col_indices, streams, tracker, stats, sink).await
    }
}

fn resolve_group_col_indices(plan: &ScatterPlan, shard_cols: &[ColumnMeta]) -> Vec<(usize, u32)> {
    plan.group_by_keys
        .iter()
        .filter_map(|k| {
            let idx = match k {
                GroupByKey::Positional(pos1) => {
                    let raw = pos1.checked_sub(1)?;
                    let mapped = plan.orig_to_shard_pos.get(raw).copied().unwrap_or(raw);
                    (mapped < shard_cols.len()).then_some(mapped)
                }
                GroupByKey::Name { col, .. } => shard_cols
                    .iter()
                    .position(|c| c.name.eq_ignore_ascii_case(col)),
            }?;
            Some((idx, shard_cols[idx].type_oid))
        })
        .collect()
}

/// True `O(K)` streaming k-way group merge over group-key-sorted shard streams.
async fn merge_sorted_group_streams<S, W>(
    ctx: &GroupStreamCtx<'_>,
    resolved_group_sort: &[(usize, u32, bool, bool)],
    streams: &mut [S],
    tracker: &mut MergeMemoryTracker,
    stats: &mut StreamMergeStats,
    sink: &mut W,
) -> Result<(), StreamMergeError>
where
    S: ShardRowSource,
    W: MergeRowSink,
{
    if ctx.plan.limit == Some(0) {
        stats.stopped_early = true;
        return Ok(());
    }

    let g_spec = std::sync::Arc::new(resolved_group_sort.to_vec());
    let mut heap: BinaryHeap<MergeHeapItem> = BinaryHeap::with_capacity(streams.len());

    // Prime heap with 1 initial row per shard.
    for (s_idx, stream) in streams.iter_mut().enumerate() {
        match stream.next_row().await {
            Ok(Some(row)) => {
                stats.rows_pulled += 1;
                let mem_bytes = estimate_row_bytes(&row);
                tracker.alloc(mem_bytes).map_err(|mut e| {
                    e.rows_already_sent = true;
                    e
                })?;
                heap.push(MergeHeapItem {
                    shard_idx: s_idx,
                    row,
                    mem_bytes,
                    spec: std::sync::Arc::clone(&g_spec),
                });
            }
            Ok(None) => {}
            Err(err) => {
                handle_stream_error(err, ctx.partial_policy, sink).await?;
            }
        }
    }

    let post_spec = if ctx.plan.needs_post_group_sort {
        Some(std::sync::Arc::new(resolve_sort_keys(
            &ctx.layout.out_cols,
            &ctx.plan.order_by,
            ctx.plan,
            false,
        )))
    } else {
        None
    };
    let top_n_cap = ctx.plan.limit.map(|l| l.saturating_add(ctx.plan.offset));
    let mut post_top_n: BinaryHeap<TopNEntry> = BinaryHeap::new();
    let mut post_all: Vec<(Vec<TextValue>, usize)> = Vec::new();

    let mut cur_group_anchor: Option<(Vec<TextValue>, usize)> = None;
    let mut cur_accs: Option<Vec<AggAcc>> = None;
    let mut cur_acc_mem: usize = 0;

    let mut skipped = 0usize;
    let mut emitted = 0usize;

    // Track last key seen per shard to detect unsorted shard streams and fail-safe to hash agg
    // if no output rows have been flushed yet.
    let mut last_per_shard: Vec<Option<Vec<TextValue>>> = vec![None; streams.len()];
    let mut switched_to_hash = false;
    let mut spill_rows: Vec<Vec<TextValue>> = Vec::new();

    while let Some(item) = heap.pop() {
        let shard_idx = item.shard_idx;
        let row = item.row;
        let mem_bytes = item.mem_bytes;

        let same_group = cur_group_anchor
            .as_ref()
            .is_some_and(|(a, _)| cmp_rows_by_resolved(a, &row, &g_spec) == Ordering::Equal);

        if !same_group {
            // Emit previous completed group.
            if let Some(accs) = cur_accs.take() {
                if let Some((_, ab)) = cur_group_anchor.take() {
                    tracker.free(ab);
                }
                tracker.free(cur_acc_mem);
                cur_acc_mem = 0;

                let final_row = finalize_group_accs(accs);
                let passes_having = ctx.plan.having_expr.as_ref().is_none_or(|h| {
                    eval_having_expr(h, &ctx.layout.out_cols, ctx.plan, &final_row)
                });
                if passes_having {
                    if let Some(ref pspec) = post_spec {
                        let rb = estimate_row_bytes(&final_row);
                        if let Some(cap) = top_n_cap {
                            if cap > 0 {
                                if post_top_n.len() < cap {
                                    tracker.alloc(rb).map_err(|mut e| {
                                        e.rows_already_sent = true;
                                        e
                                    })?;
                                    post_top_n.push(TopNEntry {
                                        row: final_row,
                                        mem_bytes: rb,
                                        spec: std::sync::Arc::clone(pspec),
                                    });
                                } else if let Some(worst) = post_top_n.peek() {
                                    if cmp_rows_by_resolved(&final_row, &worst.row, pspec)
                                        == Ordering::Less
                                    {
                                        if let Some(evicted) = post_top_n.pop() {
                                            tracker.free(evicted.mem_bytes);
                                        }
                                        tracker.alloc(rb).map_err(|mut e| {
                                            e.rows_already_sent = true;
                                            e
                                        })?;
                                        post_top_n.push(TopNEntry {
                                            row: final_row,
                                            mem_bytes: rb,
                                            spec: std::sync::Arc::clone(pspec),
                                        });
                                    }
                                }
                            }
                        } else {
                            tracker.alloc(rb).map_err(|mut e| {
                                e.rows_already_sent = true;
                                e
                            })?;
                            post_all.push((final_row, rb));
                        }
                    } else if skipped < ctx.plan.offset {
                        skipped += 1;
                    } else {
                        stats.bytes_streamed = stats
                            .bytes_streamed
                            .saturating_add(row_wire_approx_bytes(&final_row));
                        sink.on_row(&final_row)
                            .await
                            .map_err(|(c, m)| StreamMergeError {
                                sqlstate: c.to_string(),
                                message: m,
                                rows_already_sent: true,
                            })?;
                        emitted += 1;
                        stats.rows_emitted += 1;
                        if ctx.plan.limit == Some(emitted) {
                            tracker.free(mem_bytes);
                            stats.stopped_early = true;
                            break;
                        }
                    }
                }
            }

            // Start new active group.
            let ab = estimate_row_bytes(&row);
            tracker.alloc(ab).map_err(|mut e| {
                e.rows_already_sent = true;
                e
            })?;
            cur_group_anchor = Some((row.clone(), ab));
            cur_accs = Some(init_group_accs(ctx.layout, &row));
        }

        if let Some(ref mut accs) = cur_accs {
            let added = fold_group_accs(ctx.layout, accs, &row);
            if added > 0 {
                tracker.alloc(added).map_err(|mut e| {
                    e.rows_already_sent = true;
                    e
                })?;
                cur_acc_mem += added;
            }
        }
        last_per_shard[shard_idx] = Some(row);
        tracker.free(mem_bytes);

        // Pull next row from `shard_idx`.
        match streams[shard_idx].next_row().await {
            Ok(Some(next_row)) => {
                stats.rows_pulled += 1;
                if let Some(ref prev_on_shard) = last_per_shard[shard_idx] {
                    if cmp_rows_by_resolved(&next_row, prev_on_shard, &g_spec) == Ordering::Less {
                        // Shard violated ORDER BY: only possible on unsorted mock streams.
                        if emitted == 0
                            && skipped == 0
                            && post_top_n.is_empty()
                            && post_all.is_empty()
                        {
                            switched_to_hash = true;
                            spill_rows.push(next_row);
                            break;
                        }
                        return Err(StreamMergeError {
                            sqlstate: "XX000".to_string(),
                            message: format!(
                                "shard {} returned unsorted rows during streaming GROUP BY merge",
                                streams[shard_idx].shard_id()
                            ),
                            rows_already_sent: true,
                        });
                    }
                }
                let next_mem = estimate_row_bytes(&next_row);
                tracker.alloc(next_mem).map_err(|mut e| {
                    e.rows_already_sent = true;
                    e
                })?;
                heap.push(MergeHeapItem {
                    shard_idx,
                    row: next_row,
                    mem_bytes: next_mem,
                    spec: std::sync::Arc::clone(&g_spec),
                });
            }
            Ok(None) => {}
            Err(err) => {
                handle_stream_error(err, ctx.partial_policy, sink).await?;
            }
        }
    }

    if switched_to_hash {
        // Re-collect current group + remaining heap items + remaining streams into bounded hash aggregation.
        let mut init_groups: HashMap<Vec<CanonicalKeyCell>, (Vec<AggAcc>, usize)> = HashMap::new();
        let group_col_indices = resolve_group_col_indices(ctx.plan, ctx.shard_cols);
        if let (Some((anchor, ab)), Some(accs)) = (cur_group_anchor.take(), cur_accs.take()) {
            let gkey = build_canonical_group_key(&anchor, &group_col_indices);
            let kb = estimate_canonical_key_bytes(&gkey);
            tracker.free(ab);
            tracker.alloc(kb).map_err(|mut e| {
                e.rows_already_sent = true;
                e
            })?;
            init_groups.insert(gkey, (accs, kb + cur_acc_mem));
        }
        while let Some(item) = heap.pop() {
            tracker.free(item.mem_bytes);
            spill_rows.push(item.row);
        }
        for row in spill_rows {
            insert_hash_group_row(
                ctx.layout,
                &group_col_indices,
                &mut init_groups,
                &row,
                tracker,
            )?;
        }
        return finish_hash_group_streams(
            ctx,
            &group_col_indices,
            init_groups,
            streams,
            tracker,
            stats,
            sink,
        )
        .await;
    }

    // Flush final active group.
    if let Some(accs) = cur_accs.take() {
        if let Some((_, ab)) = cur_group_anchor.take() {
            tracker.free(ab);
        }
        tracker.free(cur_acc_mem);
        if !stats.stopped_early {
            let final_row = finalize_group_accs(accs);
            let passes_having =
                ctx.plan.having_expr.as_ref().is_none_or(|h| {
                    eval_having_expr(h, &ctx.layout.out_cols, ctx.plan, &final_row)
                });
            if passes_having {
                if let Some(ref pspec) = post_spec {
                    let rb = estimate_row_bytes(&final_row);
                    if let Some(cap) = top_n_cap {
                        if cap > 0 {
                            if post_top_n.len() < cap {
                                tracker.alloc(rb).map_err(|mut e| {
                                    e.rows_already_sent = true;
                                    e
                                })?;
                                post_top_n.push(TopNEntry {
                                    row: final_row,
                                    mem_bytes: rb,
                                    spec: std::sync::Arc::clone(pspec),
                                });
                            } else if let Some(worst) = post_top_n.peek() {
                                if cmp_rows_by_resolved(&final_row, &worst.row, pspec)
                                    == Ordering::Less
                                {
                                    if let Some(evicted) = post_top_n.pop() {
                                        tracker.free(evicted.mem_bytes);
                                    }
                                    tracker.alloc(rb).map_err(|mut e| {
                                        e.rows_already_sent = true;
                                        e
                                    })?;
                                    post_top_n.push(TopNEntry {
                                        row: final_row,
                                        mem_bytes: rb,
                                        spec: std::sync::Arc::clone(pspec),
                                    });
                                }
                            }
                        }
                    } else {
                        tracker.alloc(rb).map_err(|mut e| {
                            e.rows_already_sent = true;
                            e
                        })?;
                        post_all.push((final_row, rb));
                    }
                } else if skipped >= ctx.plan.offset && ctx.plan.limit != Some(emitted) {
                    stats.bytes_streamed = stats
                        .bytes_streamed
                        .saturating_add(row_wire_approx_bytes(&final_row));
                    sink.on_row(&final_row)
                        .await
                        .map_err(|(c, m)| StreamMergeError {
                            sqlstate: c.to_string(),
                            message: m,
                            rows_already_sent: true,
                        })?;
                    stats.rows_emitted += 1;
                }
            }
        }
    }

    while let Some(item) = heap.pop() {
        tracker.free(item.mem_bytes);
    }

    // Emit post-aggregate sorted rows (either bounded Top-N heap or memory-capped Vec).
    if let Some(ref pspec) = post_spec {
        let mut final_rows: Vec<Vec<TextValue>> = if top_n_cap.is_some() {
            let mut v = Vec::with_capacity(post_top_n.len());
            while let Some(e) = post_top_n.pop() {
                tracker.free(e.mem_bytes);
                v.push(e.row);
            }
            v.sort_by(|a, b| cmp_rows_by_resolved(a, b, pspec));
            v
        } else {
            let mut v = Vec::with_capacity(post_all.len());
            for (r, b) in post_all {
                tracker.free(b);
                v.push(r);
            }
            v.sort_by(|a, b| cmp_rows_by_resolved(a, b, pspec));
            v
        };

        for row in final_rows
            .drain(..)
            .skip(ctx.plan.offset)
            .take(ctx.plan.limit.unwrap_or(usize::MAX))
        {
            stats.bytes_streamed = stats
                .bytes_streamed
                .saturating_add(row_wire_approx_bytes(&row));
            sink.on_row(&row).await.map_err(|(c, m)| StreamMergeError {
                sqlstate: c.to_string(),
                message: m,
                rows_already_sent: true,
            })?;
            stats.rows_emitted += 1;
        }
    }

    Ok(())
}

fn insert_hash_group_row(
    layout: &AggLayout<'_>,
    group_col_indices: &[(usize, u32)],
    groups: &mut HashMap<Vec<CanonicalKeyCell>, (Vec<AggAcc>, usize)>,
    row: &[TextValue],
    tracker: &mut MergeMemoryTracker,
) -> Result<(), StreamMergeError> {
    let gkey = build_canonical_group_key(row, group_col_indices);
    if let Some((accs, entry_mem)) = groups.get_mut(&gkey) {
        let added = fold_group_accs(layout, accs, row);
        if added > 0 {
            tracker.alloc(added).map_err(|mut e| {
                e.rows_already_sent = true;
                e
            })?;
            *entry_mem += added;
        }
    } else {
        let mut accs = init_group_accs(layout, row);
        let base_mem =
            64 + estimate_canonical_key_bytes(&gkey) + fold_group_accs(layout, &mut accs, row);
        tracker.alloc(base_mem).map_err(|mut e| {
            e.rows_already_sent = true;
            e
        })?;
        groups.insert(gkey, (accs, base_mem));
    }
    Ok(())
}

/// Bounded hash aggregation fallback when shard streams are not sorted by group key.
/// Fails closed with SQLSTATE `53200` as soon as `max_merge_memory_bytes` is exceeded.
async fn merge_hash_group_streams<S, W>(
    ctx: &GroupStreamCtx<'_>,
    group_col_indices: &[(usize, u32)],
    streams: &mut [S],
    tracker: &mut MergeMemoryTracker,
    stats: &mut StreamMergeStats,
    sink: &mut W,
) -> Result<(), StreamMergeError>
where
    S: ShardRowSource,
    W: MergeRowSink,
{
    let groups: HashMap<Vec<CanonicalKeyCell>, (Vec<AggAcc>, usize)> = HashMap::new();
    finish_hash_group_streams(
        ctx,
        group_col_indices,
        groups,
        streams,
        tracker,
        stats,
        sink,
    )
    .await
}

async fn finish_hash_group_streams<S, W>(
    ctx: &GroupStreamCtx<'_>,
    group_col_indices: &[(usize, u32)],
    mut groups: HashMap<Vec<CanonicalKeyCell>, (Vec<AggAcc>, usize)>,
    streams: &mut [S],
    tracker: &mut MergeMemoryTracker,
    stats: &mut StreamMergeStats,
    sink: &mut W,
) -> Result<(), StreamMergeError>
where
    S: ShardRowSource,
    W: MergeRowSink,
{
    for stream in streams.iter_mut() {
        loop {
            match stream.next_row().await {
                Ok(Some(row)) => {
                    stats.rows_pulled += 1;
                    insert_hash_group_row(
                        ctx.layout,
                        group_col_indices,
                        &mut groups,
                        &row,
                        tracker,
                    )?;
                }
                Ok(None) => break,
                Err(err) => {
                    handle_stream_error(err, ctx.partial_policy, sink).await?;
                    break;
                }
            }
        }
    }

    let mut rows: Vec<Vec<TextValue>> = Vec::with_capacity(groups.len());
    for (_, (accs, mem)) in groups {
        tracker.free(mem);
        let row = finalize_group_accs(accs);
        let passes = ctx
            .plan
            .having_expr
            .as_ref()
            .is_none_or(|h| eval_having_expr(h, &ctx.layout.out_cols, ctx.plan, &row));
        if passes {
            rows.push(row);
        }
    }

    if !ctx.plan.order_by.is_empty() {
        let resolved = resolve_sort_keys(&ctx.layout.out_cols, &ctx.plan.order_by, ctx.plan, false);
        if !resolved.is_empty() {
            rows.sort_by(|a, b| cmp_rows_by_resolved(a, b, &resolved));
        }
    }

    for row in rows
        .into_iter()
        .skip(ctx.plan.offset)
        .take(ctx.plan.limit.unwrap_or(usize::MAX))
    {
        stats.bytes_streamed = stats
            .bytes_streamed
            .saturating_add(row_wire_approx_bytes(&row));
        sink.on_row(&row).await.map_err(|(c, m)| StreamMergeError {
            sqlstate: c.to_string(),
            message: m,
            rows_already_sent: true,
        })?;
        stats.rows_emitted += 1;
    }
    Ok(())
}

// =============================================================================
// Typed Canonical Key Equality (for Hash DISTINCT / Hash GROUP BY)
// =============================================================================

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
enum CanonicalKeyCell {
    Null,
    Bool(bool),
    Int(i128),
    FloatBits(u64),
    Numeric {
        sign_tag: u8,
        weight: i16,
        digits: Vec<u16>,
    },
    Date(i32),
    Timestamp(i64),
    Time(i64),
    TimeTz(i64, i32),
    Interval(i64, i32, i32),
    Text(String),
}

fn canonicalize_cell(cell: &TextValue, oid: u32) -> CanonicalKeyCell {
    let TextValue::Text(s) = cell else {
        return CanonicalKeyCell::Null;
    };
    match oid {
        16 => CanonicalKeyCell::Bool(matches!(s.as_str(), "t" | "true" | "1")),
        20 | 21 | 23 | 26 => s
            .parse::<i128>()
            .map(CanonicalKeyCell::Int)
            .unwrap_or_else(|_| CanonicalKeyCell::Text(s.clone())),
        700 | 701 => {
            let t = s.trim();
            let v = if t.eq_ignore_ascii_case("nan") {
                f64::NAN
            } else if t.eq_ignore_ascii_case("infinity") || t.eq_ignore_ascii_case("+infinity") {
                f64::INFINITY
            } else if t.eq_ignore_ascii_case("-infinity") {
                f64::NEG_INFINITY
            } else if let Ok(f) = t.parse::<f64>() {
                f
            } else {
                return CanonicalKeyCell::Text(s.clone());
            };
            let norm = if v.is_nan() {
                f64::NAN.to_bits()
            } else if v == 0.0 {
                0.0f64.to_bits()
            } else {
                v.to_bits()
            };
            CanonicalKeyCell::FloatBits(norm)
        }
        1042 => CanonicalKeyCell::Text(s.trim_end_matches(' ').to_string()),
        1082 => pg_binary::parse_pg_date_days(s)
            .map(CanonicalKeyCell::Date)
            .unwrap_or_else(|| CanonicalKeyCell::Text(s.clone())),
        1083 => pg_binary::parse_pg_time_micros(s)
            .map(CanonicalKeyCell::Time)
            .unwrap_or_else(|| CanonicalKeyCell::Text(s.clone())),
        1114 => pg_binary::parse_pg_timestamp_micros(s, false)
            .map(CanonicalKeyCell::Timestamp)
            .unwrap_or_else(|| CanonicalKeyCell::Text(s.clone())),
        1184 => pg_binary::parse_pg_timestamp_micros(s, true)
            .map(CanonicalKeyCell::Timestamp)
            .unwrap_or_else(|| CanonicalKeyCell::Text(s.clone())),
        1186 => PgInterval::parse(s)
            .map(|iv| CanonicalKeyCell::Interval(iv.time_us, iv.days, iv.months))
            .unwrap_or_else(|| CanonicalKeyCell::Text(s.clone())),
        1266 => PgTimeTz::parse(s)
            .map(|t| CanonicalKeyCell::TimeTz(t.time_us, t.zone_west_secs))
            .unwrap_or_else(|| CanonicalKeyCell::Text(s.clone())),
        1700 => PgNumeric::parse(s)
            .map(|n| {
                let sign_tag = match n.sign {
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
                };
                CanonicalKeyCell::Numeric {
                    sign_tag,
                    weight: if n.digits.is_empty() { 0 } else { n.weight },
                    digits: n.digits,
                }
            })
            .unwrap_or_else(|| CanonicalKeyCell::Text(s.clone())),
        _ => CanonicalKeyCell::Text(s.clone()),
    }
}

fn build_canonical_row_key(row: &[TextValue], cols: &[ColumnMeta]) -> Vec<CanonicalKeyCell> {
    row.iter()
        .enumerate()
        .map(|(i, cell)| {
            let oid = cols.get(i).map(|c| c.type_oid).unwrap_or(25);
            canonicalize_cell(cell, oid)
        })
        .collect()
}

fn build_canonical_group_key(
    row: &[TextValue],
    group_col_indices: &[(usize, u32)],
) -> Vec<CanonicalKeyCell> {
    group_col_indices
        .iter()
        .map(|&(idx, oid)| {
            let cell = row.get(idx).unwrap_or(&TextValue::Null);
            canonicalize_cell(cell, oid)
        })
        .collect()
}

fn estimate_canonical_key_bytes(key: &[CanonicalKeyCell]) -> usize {
    32 + key
        .iter()
        .map(|c| match c {
            CanonicalKeyCell::Text(s) => 24 + s.len(),
            CanonicalKeyCell::Numeric { digits, .. } => 24 + digits.len() * 2,
            _ => 24,
        })
        .sum::<usize>()
}

fn rows_equal_typed(a: &[TextValue], b: &[TextValue], cols: &[ColumnMeta]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    for (idx, (ca, cb)) in a.iter().zip(b.iter()).enumerate() {
        match (ca, cb) {
            (TextValue::Null, TextValue::Null) => {}
            (TextValue::Null, _) | (_, TextValue::Null) => return false,
            _ => {
                let oid = cols.get(idx).map(|c| c.type_oid).unwrap_or(25);
                if cmp_cells(ca, cb, oid) != Ordering::Equal {
                    return false;
                }
            }
        }
    }
    true
}

// =============================================================================
// Minimal PG Backend Frame Decoders
// =============================================================================

fn append_raw_frame(dst: &mut Vec<u8>, tag: u8, payload: &[u8]) {
    dst.push(tag);
    dst.extend_from_slice(&((payload.len() + 4) as u32).to_be_bytes());
    dst.extend_from_slice(payload);
}

fn parse_row_description(payload: &[u8]) -> Vec<ColumnMeta> {
    if payload.len() < 2 {
        return Vec::new();
    }
    let ncols = u16::from_be_bytes([payload[0], payload[1]]) as usize;
    let mut cols = Vec::with_capacity(ncols);
    let mut pos = 2usize;
    for _ in 0..ncols {
        let Some(nul) = payload[pos..].iter().position(|&b| b == 0) else {
            break;
        };
        let name = String::from_utf8_lossy(&payload[pos..pos + nul]).into_owned();
        pos += nul + 1;
        if pos + 18 > payload.len() {
            break;
        }
        // table_oid (4) + attr_num (2) + type_oid (4) + type_size (2) + type_mod (4) + fmt (2)
        let type_oid = u32::from_be_bytes([
            payload[pos + 6],
            payload[pos + 7],
            payload[pos + 8],
            payload[pos + 9],
        ]);
        pos += 18;
        cols.push(ColumnMeta { name, type_oid });
    }
    cols
}

fn parse_data_row(payload: &[u8], expected_cols: usize) -> Result<Vec<TextValue>, String> {
    if payload.len() < 2 {
        return Err("truncated DataRow".to_string());
    }
    let ncols = u16::from_be_bytes([payload[0], payload[1]]) as usize;
    let mut row = Vec::with_capacity(ncols.max(expected_cols));
    let mut pos = 2usize;
    for _ in 0..ncols {
        if pos + 4 > payload.len() {
            return Err("truncated DataRow cell length".to_string());
        }
        let len = i32::from_be_bytes([
            payload[pos],
            payload[pos + 1],
            payload[pos + 2],
            payload[pos + 3],
        ]);
        pos += 4;
        if len < 0 {
            row.push(TextValue::Null);
        } else {
            let ul = len as usize;
            if pos + ul > payload.len() {
                return Err("truncated DataRow cell payload".to_string());
            }
            let s = String::from_utf8_lossy(&payload[pos..pos + ul]).into_owned();
            pos += ul;
            row.push(TextValue::Text(s));
        }
    }
    Ok(row)
}

fn parse_error_code_and_message(payload: &[u8]) -> (String, String) {
    let mut code: Option<String> = None;
    let mut msg: Option<String> = None;
    let mut pos = 0usize;
    while pos < payload.len() && payload[pos] != 0 {
        let ftype = payload[pos];
        pos += 1;
        let end = payload[pos..]
            .iter()
            .position(|&b| b == 0)
            .map(|i| pos + i)
            .unwrap_or(payload.len());
        let val = String::from_utf8_lossy(&payload[pos..end]).into_owned();
        match ftype {
            b'C' => code = Some(val),
            b'M' => msg = Some(val),
            _ => {}
        }
        pos = (end + 1).min(payload.len());
    }
    (
        code.unwrap_or_else(|| "XX000".to_string()),
        msg.unwrap_or_else(|| "backend error".to_string()),
    )
}
