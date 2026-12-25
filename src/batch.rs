//! INSERT Batching and Tenant-Safe Autocommit Coalescing (`[batch]`)
//!
//! Preserves the standalone [`InsertBatcher`] library API while providing the
//! wire-level autocommit `INSERT` [`Coalescer`] (`PX-W05` Part B) used by
//! `server::batch_insert`:
//! - [`parse_insert`] accepts `INSERT INTO schema.table (cols) VALUES (row), ...`
//!   whose values are literals or casts, parsed via the quote-aware lexer
//!   (`sql_lex`).
//! - [`BatchKey`] isolates coalesced batches by `(node, tenant, user, database,
//!   settings_sha256, table, columns)` so distinct tenants (`PX-W07`) or
//!   distinct `ROLE`/`TimeZone`/`search_path` settings never share a batch.
//! - [`Coalescer`] coordinates leader/member batching on the leader's own
//!   authenticated connection without ever inventing outcomes.

use dashmap::mapref::entry::Entry;
use dashmap::DashMap;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant as StdInstant};
use tokio::sync::{oneshot, Notify};
use tokio::time::Instant;

use crate::metrics_hist::{HistogramSnapshot, LatencyHistogram};
use crate::sql_lex::{Piece, Pieces};

// ═══════════════════════════════════════════════════════════════════════
// Preserved standalone library batcher API (3.x SemVer)
// ═══════════════════════════════════════════════════════════════════════

/// Table identifier
pub type TableId = String;

/// Batch ticket ID
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct BatchTicketId(u64);

/// Batch configuration (standalone [`InsertBatcher`])
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BatchConfig {
    /// Enable INSERT batching
    pub enabled: bool,
    /// Maximum batch size (number of rows)
    pub max_batch_size: usize,
    /// Maximum batch wait time (ms) before flushing
    pub max_wait_ms: u64,
    /// Maximum memory per batch (bytes)
    pub max_batch_bytes: usize,
    /// Enable automatic flushing
    pub auto_flush: bool,
    /// Tables to batch (empty = all tables)
    pub batch_tables: Vec<String>,
}

impl Default for BatchConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            max_batch_size: 1000,
            max_wait_ms: 10,
            max_batch_bytes: 16 * 1024 * 1024, // 16MB
            auto_flush: true,
            batch_tables: Vec::new(),
        }
    }
}

/// An individual INSERT request
#[derive(Debug)]
pub struct InsertRequest {
    /// Table name
    pub table: String,
    /// Column names
    pub columns: Vec<String>,
    /// Row values (each inner vec is a row)
    pub values: Vec<Vec<String>>,
    /// Original SQL (for fallback)
    pub original_sql: String,
    /// Request timestamp
    pub submitted_at: StdInstant,
    /// Response channel
    response_tx: Option<oneshot::Sender<BatchResult>>,
}

/// Result of a batch operation
#[derive(Debug, Clone)]
pub struct BatchResult {
    /// Ticket ID
    pub ticket_id: BatchTicketId,
    /// Number of rows inserted
    pub rows_inserted: u64,
    /// Whether the batch succeeded
    pub success: bool,
    /// Error message if failed
    pub error: Option<String>,
    /// Time spent waiting in batch
    pub wait_time: Duration,
    /// Execution time
    pub execution_time: Duration,
}

/// Ticket for awaiting batch completion
pub struct BatchTicket {
    id: BatchTicketId,
    rx: oneshot::Receiver<BatchResult>,
}

impl BatchTicket {
    /// Wait for the batch to complete
    pub async fn wait(self) -> Result<BatchResult, BatchError> {
        self.rx.await.map_err(|_| BatchError::ChannelClosed)
    }

    /// Wait with timeout
    pub async fn wait_timeout(self, timeout: Duration) -> Result<BatchResult, BatchError> {
        tokio::time::timeout(timeout, self.rx)
            .await
            .map_err(|_| BatchError::Timeout)?
            .map_err(|_| BatchError::ChannelClosed)
    }

    /// Get the ticket ID
    pub fn id(&self) -> BatchTicketId {
        self.id
    }
}

/// Batch error types
#[derive(Debug, Clone)]
pub enum BatchError {
    /// Batching is disabled
    Disabled,
    /// Batch is full
    BatchFull,
    /// Timeout waiting for batch
    Timeout,
    /// Channel closed
    ChannelClosed,
    /// Execution failed
    ExecutionFailed(String),
}

impl std::fmt::Display for BatchError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Disabled => write!(f, "Batching is disabled"),
            Self::BatchFull => write!(f, "Batch is full"),
            Self::Timeout => write!(f, "Batch timeout"),
            Self::ChannelClosed => write!(f, "Channel closed"),
            Self::ExecutionFailed(e) => write!(f, "Execution failed: {}", e),
        }
    }
}

impl std::error::Error for BatchError {}

/// Statistics for standalone [`InsertBatcher`] operations
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct BatchStats {
    /// Total inserts received
    pub inserts_received: u64,
    /// Total rows received
    pub rows_received: u64,
    /// Total batches flushed
    pub batches_flushed: u64,
    /// Total rows inserted
    pub rows_inserted: u64,
    /// Average batch size
    pub avg_batch_size: f64,
    /// Average wait time (ms)
    pub avg_wait_time_ms: f64,
    /// Average execution time (ms)
    pub avg_execution_time_ms: f64,
    /// Batches flushed due to size limit
    pub size_triggered_flushes: u64,
    /// Batches flushed due to time limit
    pub time_triggered_flushes: u64,
    /// Batches whose combined INSERT failed to execute
    pub flush_failures: u64,
}

struct PendingBatch {
    requests: Vec<InsertRequest>,
    row_count: usize,
    byte_count: usize,
    first_submitted: StdInstant,
}

impl PendingBatch {
    fn new() -> Self {
        Self {
            requests: Vec::with_capacity(100),
            row_count: 0,
            byte_count: 0,
            first_submitted: StdInstant::now(),
        }
    }

    fn add(&mut self, request: InsertRequest) {
        let row_count = request.values.len();
        let byte_estimate = request.original_sql.len();

        if self.requests.is_empty() {
            self.first_submitted = request.submitted_at;
        }

        self.row_count += row_count;
        self.byte_count += byte_estimate;
        self.requests.push(request);
    }

    fn is_empty(&self) -> bool {
        self.requests.is_empty()
    }

    fn should_flush(&self, config: &BatchConfig) -> bool {
        self.row_count >= config.max_batch_size
            || self.byte_count >= config.max_batch_bytes
            || self.first_submitted.elapsed().as_millis() as u64 >= config.max_wait_ms
    }

    fn drain(&mut self) -> (Vec<InsertRequest>, usize) {
        let row_count = self.row_count;
        self.row_count = 0;
        self.byte_count = 0;
        (std::mem::take(&mut self.requests), row_count)
    }
}

/// INSERT Batcher (standalone library helper)
pub struct InsertBatcher {
    config: BatchConfig,
    pending: DashMap<TableId, PendingBatch>,
    next_ticket_id: AtomicU64,
    stats: Arc<parking_lot::RwLock<BatchStats>>,
    shutdown: AtomicBool,
    backend: Option<crate::backend::BackendConfig>,
}

struct BatcherSealed {
    requests: Vec<InsertRequest>,
    row_count: usize,
    sql: String,
}

impl InsertBatcher {
    /// Create a new INSERT batcher
    pub fn new(config: BatchConfig) -> Self {
        Self {
            config,
            pending: DashMap::new(),
            next_ticket_id: AtomicU64::new(1),
            stats: Arc::new(parking_lot::RwLock::new(BatchStats::default())),
            shutdown: AtomicBool::new(false),
            backend: None,
        }
    }

    /// Attach the backend the combined INSERTs execute against.
    pub fn with_backend(mut self, backend: crate::backend::BackendConfig) -> Self {
        self.backend = Some(backend);
        self
    }

    /// Add an INSERT to the batch.
    pub fn add(
        self: &Arc<Self>,
        table: String,
        columns: Vec<String>,
        values: Vec<Vec<String>>,
        original_sql: String,
    ) -> Result<BatchTicket, BatchError> {
        if !self.config.enabled {
            return Err(BatchError::Disabled);
        }

        if self.shutdown.load(Ordering::Relaxed) {
            return Err(BatchError::ExecutionFailed("Batcher shutdown".to_string()));
        }

        if !self.config.batch_tables.is_empty() && !self.config.batch_tables.contains(&table) {
            return Err(BatchError::Disabled);
        }

        let ticket_id = BatchTicketId(self.next_ticket_id.fetch_add(1, Ordering::Relaxed));
        let (tx, rx) = oneshot::channel();
        let row_count = values.len();

        let request = InsertRequest {
            table: table.clone(),
            columns,
            values,
            original_sql,
            submitted_at: StdInstant::now(),
            response_tx: Some(tx),
        };

        {
            let mut stats = self.stats.write();
            stats.inserts_received += 1;
            stats.rows_received += row_count as u64;
        }

        let should_flush = {
            let mut batch = self
                .pending
                .entry(table.clone())
                .or_insert_with(PendingBatch::new);
            batch.add(request);
            batch.should_flush(&self.config)
        };

        if should_flush {
            if let Some(sealed) = self.seal(&table) {
                let me = Arc::clone(self);
                tokio::spawn(async move {
                    me.execute_sealed(sealed).await;
                });
            }
        }

        Ok(BatchTicket { id: ticket_id, rx })
    }

    fn seal(&self, table: &str) -> Option<BatcherSealed> {
        let (_, mut batch) = self.pending.remove(table)?;
        if batch.is_empty() {
            return None;
        }
        let (requests, row_count) = batch.drain();
        let sql = self.combine_inserts(&requests);
        Some(BatcherSealed {
            requests,
            row_count,
            sql,
        })
    }

    async fn execute_sealed(&self, sealed: BatcherSealed) {
        let BatcherSealed {
            requests,
            row_count,
            sql,
        } = sealed;
        let execution_start = StdInstant::now();

        let (success, error) = match &self.backend {
            Some(cfg) => match crate::backend::BackendClient::connect(cfg).await {
                Ok(mut client) => {
                    let outcome = client.execute(&sql).await;
                    client.close().await;
                    match outcome {
                        Ok(_tag) => (true, None),
                        Err(e) => (false, Some(format!("execute: {}", e))),
                    }
                }
                Err(e) => (false, Some(format!("connect: {}", e))),
            },
            None => (false, Some("no backend configured".to_string())),
        };

        let execution_time = execution_start.elapsed();

        {
            let mut stats = self.stats.write();
            stats.batches_flushed += 1;
            if success {
                stats.rows_inserted += row_count as u64;
            } else {
                stats.flush_failures += 1;
            }

            if stats.batches_flushed == 1 {
                stats.avg_batch_size = row_count as f64;
            } else {
                stats.avg_batch_size = stats.avg_batch_size * 0.9 + row_count as f64 * 0.1;
            }

            let exec_ms = execution_time.as_millis() as f64;
            if stats.batches_flushed == 1 {
                stats.avg_execution_time_ms = exec_ms;
            } else {
                stats.avg_execution_time_ms = stats.avg_execution_time_ms * 0.9 + exec_ms * 0.1;
            }
        }

        for mut req in requests {
            let wait_time = req
                .submitted_at
                .elapsed()
                .checked_sub(execution_time)
                .unwrap_or_default();

            if let Some(tx) = req.response_tx.take() {
                let _ = tx.send(BatchResult {
                    ticket_id: BatchTicketId(0),
                    rows_inserted: if success { req.values.len() as u64 } else { 0 },
                    success,
                    error: error.clone(),
                    wait_time,
                    execution_time,
                });
            }
        }
    }

    /// Flush a single table's batch.
    pub async fn flush_batch(&self, table: &str) {
        if let Some(sealed) = self.seal(table) {
            self.execute_sealed(sealed).await;
        }
    }

    fn combine_inserts(&self, requests: &[InsertRequest]) -> String {
        if requests.is_empty() {
            return String::new();
        }

        let first = &requests[0];
        let table = &first.table;
        let columns = &first.columns;

        let mut sql = format!("INSERT INTO {} ({}) VALUES ", table, columns.join(", "));
        let mut value_parts: Vec<String> = Vec::new();

        for req in requests {
            for row in &req.values {
                value_parts.push(format!("({})", row.join(", ")));
            }
        }

        sql.push_str(&value_parts.join(", "));
        sql
    }

    /// Flush all pending batches.
    pub async fn flush_all(&self) {
        let tables: Vec<TableId> = self.pending.iter().map(|r| r.key().clone()).collect();
        for table in tables {
            self.flush_batch(&table).await;
        }
    }

    /// Get the current batch size for a table
    pub fn batch_size(&self, table: &str) -> usize {
        self.pending.get(table).map(|b| b.row_count).unwrap_or(0)
    }

    /// Get statistics snapshot
    pub fn stats(&self) -> BatchStats {
        self.stats.read().clone()
    }

    /// Shutdown the batcher.
    pub async fn shutdown(&self) {
        self.shutdown.store(true, Ordering::Release);
        self.flush_all().await;
    }

    /// Start auto-flush background task
    pub fn start_auto_flush(self: Arc<Self>) -> tokio::task::JoinHandle<()> {
        let interval = Duration::from_millis(self.config.max_wait_ms);

        tokio::spawn(async move {
            let mut interval_timer = tokio::time::interval(interval);

            loop {
                interval_timer.tick().await;

                if self.shutdown.load(Ordering::Relaxed) {
                    break;
                }

                let tables: Vec<TableId> = self
                    .pending
                    .iter()
                    .filter(|r| {
                        r.first_submitted.elapsed().as_millis() as u64 >= self.config.max_wait_ms
                    })
                    .map(|r| r.key().clone())
                    .collect();

                for table in tables {
                    self.flush_batch(&table).await;
                    self.stats.write().time_triggered_flushes += 1;
                }
            }
        })
    }
}

// ═══════════════════════════════════════════════════════════════════════
// PX-W05 Part B: Tenant-Safe Autocommit INSERT Coalescing
// ═══════════════════════════════════════════════════════════════════════

/// PostgreSQL keeps at most this many bytes of an identifier (`NAMEDATALEN - 1`).
const MAX_IDENTIFIER_BYTES: usize = 63;

/// Domain-separated prefix for the 256-bit cryptographic session-settings digest.
const SETTINGS_HASH_DOMAIN: &[u8] = b"helios-batch-insert-settings-v1\0";

/// Compute a collision-resistant 256-bit SHA-256 digest over a session's
/// tracked `SET` statements (`gucs`, in replay order) and startup parameters
/// (`variables`, sorted by key).
pub fn compute_settings_digest(gucs: &[String], variables: &HashMap<String, String>) -> [u8; 32] {
    let mut hasher = Sha256::new();
    hasher.update(SETTINGS_HASH_DOMAIN);
    hasher.update((gucs.len() as u64).to_le_bytes());
    for guc in gucs {
        hasher.update((guc.len() as u64).to_le_bytes());
        hasher.update(guc.as_bytes());
    }
    let mut vars: Vec<(&str, &str)> = variables
        .iter()
        .map(|(k, v)| (k.as_str(), v.as_str()))
        .collect();
    vars.sort_unstable_by_key(|&(k, _)| k);
    hasher.update((vars.len() as u64).to_le_bytes());
    for (k, v) in vars {
        hasher.update((k.len() as u64).to_le_bytes());
        hasher.update(k.as_bytes());
        hasher.update((v.len() as u64).to_le_bytes());
        hasher.update(v.as_bytes());
    }
    let digest = hasher.finalize();
    let mut out = [0u8; 32];
    out.copy_from_slice(&digest);
    out
}

/// The resolved `[batch]` section for [`Coalescer`].
#[derive(Debug, Clone)]
pub struct CoalesceConfig {
    /// Coalesce at all. Off by default.
    pub enabled: bool,
    /// The tables whose INSERTs may be coalesced: schema-qualified permanent
    /// tables the operator vouches for (no statement-level triggers, no rules).
    pub tables: Vec<TableName>,
    /// Most rows one combined INSERT carries.
    pub max_rows: usize,
    /// Longest a batch waits for more members after its first statement.
    pub max_wait: Duration,
    /// Most bytes of `VALUES` text one combined INSERT carries.
    pub max_bytes: usize,
}

impl Default for CoalesceConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            tables: Vec::new(),
            max_rows: 1000,
            max_wait: Duration::from_millis(2),
            max_bytes: 1024 * 1024,
        }
    }
}

/// A schema-qualified table name as PostgreSQL resolves it: an unquoted part
/// folded to lower case, a quoted one as written, each cut to 63 bytes.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct TableName {
    pub schema: String,
    pub name: String,
}

impl TableName {
    /// Parse `schema.table` (either part may be a quoted identifier).
    pub fn parse(text: &str) -> Result<Self, String> {
        let table = Self::read(&mut Lexed::new(text)).ok_or_else(|| {
            format!(
                "{text:?} is not a schema-qualified table name (schema.table; quote a part \
                 that is not a plain lower-case identifier)"
            )
        })?;
        if table.schema.starts_with("pg_temp")
            || table.schema == "pg_catalog"
            || table.schema == "information_schema"
        {
            return Err(format!(
                "{text:?}: only permanent tables in user schemas can be batched"
            ));
        }
        Ok(table)
    }

    fn read(t: &mut Lexed<'_>) -> Option<Self> {
        let schema = t.name()?;
        t.punct(".")?;
        let name = t.name()?;
        t.end()?;
        Some(TableName { schema, name })
    }

    /// The name as SQL text, both parts quoted.
    pub fn to_sql(&self) -> String {
        format!("{}.{}", quote_ident(&self.schema), quote_ident(&self.name))
    }
}

impl std::fmt::Display for TableName {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.to_sql())
    }
}

fn quote_ident(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

/// A coalescable INSERT, borrowed from its statement text.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InsertShape<'a> {
    pub table: TableName,
    /// The column list, each name resolved as PostgreSQL resolves it.
    pub columns: Vec<String>,
    /// The rows: from the first row's `(` to the last row's `)`.
    pub values: &'a str,
    /// How many rows `values` holds.
    pub rows: usize,
}

/// Read `sql` as `INSERT INTO schema.table (col, ...) VALUES (v, ...), ...`
/// with an optional final `;` and nothing else: no `RETURNING`, no `ON
/// CONFLICT`, no `DEFAULT VALUES`, `SELECT` or `WITH`. Every value is a
/// literal (optionally cast). Comments inside the `VALUES` rows are rejected.
pub fn parse_insert(sql: &str) -> Option<InsertShape<'_>> {
    let mut t = Lexed::new(sql);
    t.keyword("INSERT")?;
    t.keyword("INTO")?;
    let schema = t.name()?;
    t.punct(".")?;
    let name = t.name()?;
    t.punct("(")?;
    let mut columns = vec![t.name()?];
    loop {
        match t.next_text()? {
            "," => columns.push(t.name()?),
            ")" => break,
            _ => return None,
        }
    }
    t.keyword("VALUES")?;
    let mut rows = 0usize;
    let mut first = None;
    let end = loop {
        let open = t.punct("(")?;
        if first.is_none() {
            first = Some(open);
            t.comment_seen = false;
        }
        for i in 0..columns.len() {
            if i > 0 {
                t.punct(",")?;
            }
            t.value()?;
        }
        let close = t.punct(")")?;
        rows += 1;
        if t.comment_seen {
            return None;
        }
        match t.next_piece() {
            None => break close + 1,
            Some((_, Piece::Text(","))) => {}
            Some((_, Piece::Text(";"))) => {
                t.end()?;
                break close + 1;
            }
            Some(_) => return None,
        }
    };
    Some(InsertShape {
        table: TableName { schema, name },
        columns,
        values: &sql[first?..end],
        rows,
    })
}

const MULTI_WORD_TYPES: &[&[&str]] = &[
    &["double", "precision"],
    &["character", "varying"],
    &["char", "varying"],
    &["bit", "varying"],
    &["national", "character"],
    &["national", "char"],
    &["national", "character", "varying"],
    &["national", "char", "varying"],
    &["nchar", "varying"],
    &["timestamp", "with", "time", "zone"],
    &["timestamp", "without", "time", "zone"],
    &["time", "with", "time", "zone"],
    &["time", "without", "time", "zone"],
];

struct Lexed<'a> {
    pieces: std::iter::Peekable<Pieces<'a>>,
    comment_seen: bool,
}

impl<'a> Lexed<'a> {
    fn new(sql: &'a str) -> Self {
        Self {
            pieces: Pieces::new(sql).peekable(),
            comment_seen: false,
        }
    }

    fn skip_blanks(&mut self) {
        while let Some((_, piece)) = self.pieces.peek() {
            match piece {
                Piece::Space(_) => {}
                Piece::Comment(_) => self.comment_seen = true,
                _ => break,
            }
            self.pieces.next();
        }
    }

    fn next_piece(&mut self) -> Option<(usize, Piece<'a>)> {
        self.skip_blanks();
        self.pieces.next()
    }

    fn peek(&mut self) -> Option<Piece<'a>> {
        self.skip_blanks();
        self.pieces.peek().map(|(_, p)| *p)
    }

    fn next_text(&mut self) -> Option<&'a str> {
        match self.next_piece()? {
            (_, Piece::Text(t)) => Some(t),
            _ => None,
        }
    }

    fn punct(&mut self, p: &str) -> Option<usize> {
        match self.next_piece()? {
            (at, Piece::Text(t)) if t == p => Some(at),
            _ => None,
        }
    }

    fn keyword(&mut self, word: &str) -> Option<()> {
        match self.next_piece()? {
            (_, Piece::Text(t)) if t.eq_ignore_ascii_case(word) => Some(()),
            _ => None,
        }
    }

    fn end(&mut self) -> Option<()> {
        self.next_piece().is_none().then_some(())
    }

    fn name(&mut self) -> Option<String> {
        match self.next_piece()? {
            (_, Piece::Text(t)) if is_word(t) => Some(truncate(t.to_ascii_lowercase())),
            (_, Piece::Ident(t)) => {
                let inner = &t[1..t.len() - 1];
                (!inner.is_empty()).then(|| truncate(inner.replace("\"\"", "\"")))
            }
            _ => None,
        }
    }

    fn value(&mut self) -> Option<()> {
        self.literal()?;
        while self.peek() == Some(Piece::Text(":")) {
            self.cast()?;
        }
        Some(())
    }

    fn cast(&mut self) -> Option<()> {
        self.punct(":")?;
        match self.pieces.next()? {
            (_, Piece::Text(":")) => self.type_name(),
            _ => None,
        }
    }

    fn literal(&mut self) -> Option<()> {
        match self.next_piece()? {
            (_, Piece::Number(_) | Piece::Str(_) | Piece::Dollar(..)) => Some(()),
            (_, Piece::Text("-" | "+")) => match self.next_piece()? {
                (_, Piece::Number(_)) => Some(()),
                _ => None,
            },
            (_, Piece::Text(w)) if is_word(w) => {
                if ["NULL", "TRUE", "FALSE"]
                    .iter()
                    .any(|k| w.eq_ignore_ascii_case(k))
                {
                    return Some(());
                }
                if w.eq_ignore_ascii_case("CAST") {
                    self.punct("(")?;
                    self.value()?;
                    self.keyword("AS")?;
                    self.type_name()?;
                    self.punct(")")?;
                    return Some(());
                }
                match self.next_piece()? {
                    (_, Piece::Str(_)) => Some(()),
                    _ => None,
                }
            }
            _ => None,
        }
    }

    fn type_name(&mut self) -> Option<()> {
        let mut words: Vec<String> = Vec::new();
        let mut qualified = false;
        loop {
            match self.peek() {
                Some(Piece::Text(w)) if is_word(w) && !words.is_empty() && !qualified => {
                    self.next_piece();
                    words.push(w.to_ascii_lowercase());
                }
                Some(Piece::Text(w)) if is_word(w) && words.is_empty() => {
                    self.next_piece();
                    words.push(w.to_ascii_lowercase());
                }
                Some(Piece::Ident(_)) if words.is_empty() => {
                    self.name()?;
                    words.push(String::new());
                }
                Some(Piece::Text(".")) if words.len() == 1 && !qualified => {
                    self.next_piece();
                    self.name()?;
                    qualified = true;
                }
                Some(Piece::Text("(")) if !words.is_empty() => {
                    self.next_piece();
                    self.type_modifier()?;
                }
                _ => break,
            }
        }
        let known = words.len() == 1
            || (!qualified
                && MULTI_WORD_TYPES
                    .iter()
                    .any(|t| t.iter().copied().eq(words.iter().map(String::as_str))));
        if !known {
            return None;
        }
        while self.peek() == Some(Piece::Text("[")) {
            self.next_piece();
            if matches!(self.peek(), Some(Piece::Number(_))) {
                self.next_piece();
            }
            self.punct("]")?;
        }
        Some(())
    }

    fn type_modifier(&mut self) -> Option<()> {
        loop {
            match self.next_piece()? {
                (_, Piece::Number(_)) => {}
                _ => return None,
            }
            match self.next_text()? {
                "," => {}
                ")" => return Some(()),
                _ => return None,
            }
        }
    }
}

fn is_word(text: &str) -> bool {
    text.is_ascii()
        && text
            .as_bytes()
            .first()
            .is_some_and(|&c| c.is_ascii_alphabetic() || c == b'_')
}

fn truncate(mut name: String) -> String {
    if name.len() > MAX_IDENTIFIER_BYTES {
        let mut end = MAX_IDENTIFIER_BYTES;
        while !name.is_char_boundary(end) {
            end -= 1;
        }
        name.truncate(end);
    }
    name
}

/// What statements must share to run as one INSERT (`PX-W05` + `PX-W07`).
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct BatchKey {
    /// The backend node the statements were routed to.
    pub node: String,
    /// Resolved tenant ID (`PX-W07`), ensuring tenants with `SetOnAcquire`
    /// schema isolation or per-tenant pools never mix rows or bypass caps.
    pub tenant: Option<String>,
    /// The login the sessions use.
    pub user: String,
    pub database: String,
    /// 256-bit SHA-256 digest of the session's startup parameters and tracked
    /// `SET`s ([`compute_settings_digest`]).
    pub settings: [u8; 32],
    pub table: TableName,
    pub columns: Vec<String>,
}

/// What sealed a batch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FlushTrigger {
    /// `max_wait` passed.
    Timer,
    /// `max_rows` reached.
    Rows,
    /// `max_bytes` reached.
    Bytes,
    /// A shutdown drain.
    Drain,
}

impl FlushTrigger {
    pub const ALL: [FlushTrigger; 4] = [
        FlushTrigger::Timer,
        FlushTrigger::Rows,
        FlushTrigger::Bytes,
        FlushTrigger::Drain,
    ];

    /// The metric label.
    pub fn label(self) -> &'static str {
        match self {
            FlushTrigger::Timer => "timer",
            FlushTrigger::Rows => "rows",
            FlushTrigger::Bytes => "bytes",
            FlushTrigger::Drain => "drain",
        }
    }
}

/// Why a member ran its own statement instead of sharing a combined INSERT.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FallbackReason {
    /// Its batch had no other member.
    Single,
    /// The combined INSERT (or its COMMIT) failed and was rolled back.
    Error,
    /// The combined INSERT reported another row count than its members hold;
    /// it was rolled back.
    RowCount,
    /// A session setting changed while the batch ran (`ParameterStatus`); it
    /// was rolled back.
    Settings,
    /// The leader's connection failed before the COMMIT was sent: nothing
    /// committed.
    Connection,
}

impl FallbackReason {
    pub const ALL: [FallbackReason; 5] = [
        FallbackReason::Single,
        FallbackReason::Error,
        FallbackReason::RowCount,
        FallbackReason::Settings,
        FallbackReason::Connection,
    ];

    /// The metric label.
    pub fn label(self) -> &'static str {
        match self {
            FallbackReason::Single => "single",
            FallbackReason::Error => "error",
            FallbackReason::RowCount => "row_count",
            FallbackReason::Settings => "settings",
            FallbackReason::Connection => "connection",
        }
    }
}

/// What became of a member's statement.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MemberOutcome {
    /// Its rows committed as part of the combined INSERT.
    Committed { rows: u64 },
    /// The batch definitely did not commit: run the statement alone.
    Fallback(FallbackReason),
    /// The connection was lost after the COMMIT was sent: it may or may not
    /// have committed (SQLSTATE 08007), and is not run again.
    Unknown,
}

struct Member {
    values: String,
    rows: usize,
    joined: Instant,
    tx: oneshot::Sender<MemberOutcome>,
}

struct OpenBatch {
    key: BatchKey,
    inner: parking_lot::Mutex<BatchInner>,
    flush: Notify,
    opened: Instant,
}

struct BatchInner {
    sealed: Option<FlushTrigger>,
    rows: usize,
    bytes: usize,
    members: Vec<Member>,
}

/// How a statement takes part in coalescing ([`Coalescer::join`]).
pub enum Joined {
    /// It opened the batch: wait for the flush, then run it.
    Leader(LeaderTicket),
    /// It joined a batch another statement leads: wait for the outcome.
    Member(MemberTicket),
    /// Not coalesced (the coalescer is closed, or the statement alone
    /// exceeds a cap): run it alone.
    Bypass,
}

/// The leader's hold on the batch it opened.
pub struct LeaderTicket {
    coalescer: Arc<Coalescer>,
    batch: Arc<OpenBatch>,
    rows: usize,
    values: String,
    sealed: bool,
}

impl LeaderTicket {
    /// Wait until the batch is due: its wait time passes, a member fills it,
    /// or the coalescer drains. Then seal it (no member joins any more).
    pub async fn flush(mut self) -> SealedBatch {
        let deadline = self.batch.opened + self.coalescer.config.max_wait;
        let timed_out = tokio::select! {
            _ = tokio::time::sleep_until(deadline) => true,
            _ = self.batch.flush.notified() => false,
        };
        let (trigger, members) = self.seal(if timed_out {
            FlushTrigger::Timer
        } else {
            FlushTrigger::Drain
        });
        let now = Instant::now();
        self.coalescer
            .wait_seconds
            .record(now.saturating_duration_since(self.batch.opened));
        for m in &members {
            self.coalescer
                .wait_seconds
                .record(now.saturating_duration_since(m.joined));
        }
        SealedBatch {
            coalescer: Arc::clone(&self.coalescer),
            trigger,
            leader_rows: self.rows,
            leader_values: std::mem::take(&mut self.values),
            members,
            commit_sent: false,
            finished: false,
        }
    }

    fn seal(&mut self, trigger: FlushTrigger) -> (FlushTrigger, Vec<Member>) {
        self.sealed = true;
        self.coalescer
            .batches
            .remove_if(&self.batch.key, |_, b| Arc::ptr_eq(b, &self.batch));
        let (trigger, members) = {
            let mut inner = self.batch.inner.lock();
            let trigger = *inner.sealed.get_or_insert(trigger);
            (trigger, std::mem::take(&mut inner.members))
        };
        let stats = &self.coalescer.stats;
        stats.flushes[trigger as usize].fetch_add(1, Ordering::Relaxed);
        stats
            .members
            .fetch_add(members.len() as u64 + 1, Ordering::Relaxed);
        (trigger, members)
    }
}

impl Drop for LeaderTicket {
    fn drop(&mut self) {
        if self.sealed {
            return;
        }
        let (_, members) = self.seal(FlushTrigger::Drain);
        self.coalescer.note(
            BatchOutcome::Fallback(FallbackReason::Connection),
            members.len() + 1,
        );
        for m in members {
            let _ =
                m.tx.send(MemberOutcome::Fallback(FallbackReason::Connection));
        }
    }
}

/// A member's wait for its batch's outcome.
pub struct MemberTicket {
    rx: oneshot::Receiver<MemberOutcome>,
}

impl MemberTicket {
    /// The outcome the leader reports.
    pub async fn outcome(self) -> MemberOutcome {
        self.rx
            .await
            .unwrap_or(MemberOutcome::Fallback(FallbackReason::Connection))
    }
}

/// A flushed batch, in the leader's hands.
pub struct SealedBatch {
    coalescer: Arc<Coalescer>,
    trigger: FlushTrigger,
    leader_rows: usize,
    leader_values: String,
    members: Vec<Member>,
    commit_sent: bool,
    finished: bool,
}

impl SealedBatch {
    /// What sealed it.
    pub fn trigger(&self) -> FlushTrigger {
        self.trigger
    }

    /// Statements in it, the leader's included.
    pub fn len(&self) -> usize {
        self.members.len() + 1
    }

    /// Only the leader's statement: nothing to coalesce.
    pub fn is_single(&self) -> bool {
        self.members.is_empty()
    }

    /// Never empty (the leader's statement is always in it).
    pub fn is_empty(&self) -> bool {
        false
    }

    /// Rows the combined INSERT must report.
    pub fn expected_rows(&self) -> u64 {
        (self.leader_rows + self.members.iter().map(|m| m.rows).sum::<usize>()) as u64
    }

    /// Rows of the leader's own statement.
    pub fn leader_rows(&self) -> u64 {
        self.leader_rows as u64
    }

    /// The combined statement: the leader's rows first, then each member's
    /// in the order they joined.
    pub fn combined_sql(&self, table: &TableName, columns: &[String]) -> String {
        let cols: Vec<String> = columns.iter().map(|c| quote_ident(c)).collect();
        let values_len = self.leader_values.len()
            + self
                .members
                .iter()
                .map(|m| m.values.len() + 2)
                .sum::<usize>();
        let mut sql = String::with_capacity(64 + values_len);
        sql.push_str("INSERT INTO ");
        sql.push_str(&table.to_sql());
        sql.push_str(" (");
        sql.push_str(&cols.join(", "));
        sql.push_str(") VALUES ");
        sql.push_str(&self.leader_values);
        for m in &self.members {
            sql.push_str(", ");
            sql.push_str(&m.values);
        }
        sql
    }

    /// The COMMIT is about to be sent: from here on a lost connection leaves
    /// the outcome unknown.
    pub fn commit_sent(&mut self) {
        self.commit_sent = true;
    }

    /// Tell every member what became of the batch and count it.
    pub fn finish(mut self, outcome: BatchOutcome) {
        self.finished = true;
        self.coalescer.note(outcome, self.len());
        for m in std::mem::take(&mut self.members) {
            let _ = m.tx.send(match outcome {
                BatchOutcome::Committed => MemberOutcome::Committed {
                    rows: m.rows as u64,
                },
                BatchOutcome::Fallback(reason) => MemberOutcome::Fallback(reason),
                BatchOutcome::Unknown => MemberOutcome::Unknown,
            });
        }
    }
}

impl Drop for SealedBatch {
    fn drop(&mut self) {
        if self.finished {
            return;
        }
        let outcome = if self.commit_sent {
            BatchOutcome::Unknown
        } else {
            BatchOutcome::Fallback(FallbackReason::Connection)
        };
        self.coalescer.note(outcome, self.len());
        for m in std::mem::take(&mut self.members) {
            let _ = m.tx.send(match outcome {
                BatchOutcome::Unknown => MemberOutcome::Unknown,
                _ => MemberOutcome::Fallback(FallbackReason::Connection),
            });
        }
    }
}

/// What became of a whole batch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BatchOutcome {
    /// It committed.
    Committed,
    /// It definitely did not commit.
    Fallback(FallbackReason),
    /// The COMMIT's outcome is unknown.
    Unknown,
}

#[derive(Default)]
struct Counters {
    flushes: [AtomicU64; 4],
    members: AtomicU64,
    committed: AtomicU64,
    coalesced: AtomicU64,
    fallbacks: [AtomicU64; 5],
    unknown: AtomicU64,
}

/// A point-in-time copy of the coalescer's counters.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CoalescerStats {
    /// Batches sealed, by what sealed them ([`FlushTrigger::ALL`] order).
    pub flushes: [u64; 4],
    /// Statements that joined a batch (leaders included).
    pub members: u64,
    /// Combined INSERTs that committed.
    pub committed: u64,
    /// Statements whose rows committed as part of a combined INSERT.
    pub coalesced: u64,
    /// Statements run alone after joining, by reason
    /// ([`FallbackReason::ALL`] order).
    pub fallbacks: [u64; 5],
    /// Statements answered 08007 (the COMMIT's outcome was unknown).
    pub unknown_outcome: u64,
}

/// Coordinates the open batches (`[batch]`).
pub struct Coalescer {
    config: CoalesceConfig,
    batches: DashMap<BatchKey, Arc<OpenBatch>>,
    closed: AtomicBool,
    stats: Counters,
    wait_seconds: LatencyHistogram,
}

impl Coalescer {
    pub fn new(config: CoalesceConfig) -> Self {
        Self {
            config,
            batches: DashMap::new(),
            closed: AtomicBool::new(false),
            stats: Counters::default(),
            wait_seconds: LatencyHistogram::new(&crate::metrics_hist::default_latency_buckets_ms()),
        }
    }

    /// Use these bucket bounds (milliseconds) for the wait histogram.
    pub fn with_latency_buckets(mut self, bounds_ms: &[f64]) -> Self {
        self.wait_seconds = LatencyHistogram::new(bounds_ms);
        self
    }

    pub fn config(&self) -> &CoalesceConfig {
        &self.config
    }

    /// Whether `table` is one of the configured tables.
    pub fn covers(&self, table: &TableName) -> bool {
        self.config.tables.iter().any(|t| t == table)
    }

    /// Take part in coalescing with a statement of `rows` rows whose `VALUES`
    /// text is `values`.
    pub fn join(self: &Arc<Self>, key: BatchKey, rows: usize, values: &str) -> Joined {
        let max_rows = self.config.max_rows;
        let max_bytes = self.config.max_bytes;
        if self.closed.load(Ordering::Acquire) || rows > max_rows || values.len() > max_bytes {
            return Joined::Bypass;
        }
        let mut key = key;
        loop {
            match self.batches.entry(key) {
                Entry::Occupied(entry) => {
                    let batch = Arc::clone(entry.get());
                    let mut inner = batch.inner.lock();
                    if inner.sealed.is_some() {
                        drop(inner);
                        key = entry.key().clone();
                        entry.remove();
                        continue;
                    }
                    let bytes = inner.bytes + 2 + values.len();
                    if inner.rows + rows > max_rows || bytes > max_bytes {
                        inner.sealed = Some(if inner.rows + rows > max_rows {
                            FlushTrigger::Rows
                        } else {
                            FlushTrigger::Bytes
                        });
                        drop(inner);
                        key = entry.key().clone();
                        entry.remove();
                        batch.flush.notify_one();
                        continue;
                    }
                    let (tx, rx) = oneshot::channel();
                    inner.rows += rows;
                    inner.bytes = bytes;
                    inner.members.push(Member {
                        values: values.to_string(),
                        rows,
                        joined: Instant::now(),
                        tx,
                    });
                    let full = if inner.rows >= max_rows {
                        Some(FlushTrigger::Rows)
                    } else if inner.bytes >= max_bytes {
                        Some(FlushTrigger::Bytes)
                    } else {
                        None
                    };
                    if let Some(trigger) = full {
                        inner.sealed = Some(trigger);
                        drop(inner);
                        entry.remove();
                        batch.flush.notify_one();
                    }
                    return Joined::Member(MemberTicket { rx });
                }
                Entry::Vacant(entry) => {
                    let batch = Arc::new(OpenBatch {
                        key: entry.key().clone(),
                        inner: parking_lot::Mutex::new(BatchInner {
                            sealed: None,
                            rows,
                            bytes: values.len(),
                            members: Vec::new(),
                        }),
                        flush: Notify::new(),
                        opened: Instant::now(),
                    });
                    entry.insert(Arc::clone(&batch));
                    return Joined::Leader(LeaderTicket {
                        coalescer: Arc::clone(self),
                        batch,
                        rows,
                        values: values.to_string(),
                        sealed: false,
                    });
                }
            }
        }
    }

    /// Stop opening batches and flush every open one now (the shutdown drain).
    pub fn close(&self) {
        self.closed.store(true, Ordering::Release);
        self.batches.retain(|_, batch| {
            let mut inner = batch.inner.lock();
            if inner.sealed.is_none() {
                inner.sealed = Some(FlushTrigger::Drain);
            }
            drop(inner);
            batch.flush.notify_one();
            false
        });
    }

    /// Batches open now.
    pub fn open_batches(&self) -> usize {
        self.batches.len()
    }

    fn note(&self, outcome: BatchOutcome, members: usize) {
        let n = members as u64;
        match outcome {
            BatchOutcome::Committed => {
                self.stats.committed.fetch_add(1, Ordering::Relaxed);
                self.stats.coalesced.fetch_add(n, Ordering::Relaxed);
            }
            BatchOutcome::Fallback(reason) => {
                self.stats.fallbacks[reason as usize].fetch_add(n, Ordering::Relaxed);
            }
            BatchOutcome::Unknown => {
                self.stats.unknown.fetch_add(n, Ordering::Relaxed);
            }
        }
    }

    pub fn stats(&self) -> CoalescerStats {
        let load = |a: &AtomicU64| a.load(Ordering::Relaxed);
        CoalescerStats {
            flushes: std::array::from_fn(|i| load(&self.stats.flushes[i])),
            members: load(&self.stats.members),
            committed: load(&self.stats.committed),
            coalesced: load(&self.stats.coalesced),
            fallbacks: std::array::from_fn(|i| load(&self.stats.fallbacks[i])),
            unknown_outcome: load(&self.stats.unknown),
        }
    }

    /// How long statements waited for their batch.
    pub fn wait_histogram(&self) -> HistogramSnapshot {
        self.wait_seconds.snapshot()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A batch that only its size seals: with the default of 10 ms, a pause of
    /// the host between two calls would seal it.
    fn sealed_by_size(max_batch_size: usize) -> Arc<InsertBatcher> {
        Arc::new(InsertBatcher::new(BatchConfig {
            max_batch_size,
            max_wait_ms: 3_600_000,
            ..Default::default()
        }))
    }

    #[tokio::test]
    async fn test_batch_add() {
        let batcher = sealed_by_size(100);

        let _ticket = batcher
            .add(
                "users".to_string(),
                vec!["id".to_string(), "name".to_string()],
                vec![vec!["1".to_string(), "'Alice'".to_string()]],
                "INSERT INTO users (id, name) VALUES (1, 'Alice')".to_string(),
            )
            .unwrap();

        assert_eq!(batcher.batch_size("users"), 1);
    }

    #[tokio::test]
    async fn test_batch_flush_on_size() {
        let batcher = sealed_by_size(2);

        batcher
            .add(
                "users".to_string(),
                vec!["id".to_string()],
                vec![vec!["1".to_string()]],
                "INSERT INTO users VALUES (1)".to_string(),
            )
            .unwrap();

        assert_eq!(batcher.batch_size("users"), 1);

        batcher
            .add(
                "users".to_string(),
                vec!["id".to_string()],
                vec![vec!["2".to_string()]],
                "INSERT INTO users VALUES (2)".to_string(),
            )
            .unwrap();

        assert_eq!(batcher.batch_size("users"), 0);
    }

    #[test]
    fn test_combine_inserts() {
        let batcher = InsertBatcher::new(BatchConfig::default());

        let requests = vec![
            InsertRequest {
                table: "users".to_string(),
                columns: vec!["id".to_string(), "name".to_string()],
                values: vec![vec!["1".to_string(), "'Alice'".to_string()]],
                original_sql: String::new(),
                submitted_at: StdInstant::now(),
                response_tx: None,
            },
            InsertRequest {
                table: "users".to_string(),
                columns: vec!["id".to_string(), "name".to_string()],
                values: vec![vec!["2".to_string(), "'Bob'".to_string()]],
                original_sql: String::new(),
                submitted_at: StdInstant::now(),
                response_tx: None,
            },
        ];

        let combined = batcher.combine_inserts(&requests);
        assert!(combined.contains("INSERT INTO users"));
        assert!(combined.contains("(1, 'Alice')"));
        assert!(combined.contains("(2, 'Bob')"));
    }

    #[test]
    fn test_batch_stats() {
        let batcher = Arc::new(InsertBatcher::new(BatchConfig::default()));

        batcher
            .add(
                "users".to_string(),
                vec!["id".to_string()],
                vec![vec!["1".to_string()], vec!["2".to_string()]],
                "INSERT INTO users VALUES (1), (2)".to_string(),
            )
            .unwrap();

        let stats = batcher.stats();
        assert_eq!(stats.inserts_received, 1);
        assert_eq!(stats.rows_received, 2);
    }

    #[test]
    fn settings_digest_is_domain_separated_and_order_sensitive() {
        let empty = HashMap::new();
        let d1 = compute_settings_digest(&["SET ROLE app".into()], &empty);
        let d2 = compute_settings_digest(&["SET ROLE admin".into()], &empty);
        assert_ne!(d1, d2);

        let mut vars_a = HashMap::new();
        vars_a.insert("ab".into(), "c".into());
        let mut vars_b = HashMap::new();
        vars_b.insert("a".into(), "bc".into());
        assert_ne!(
            compute_settings_digest(&[], &vars_a),
            compute_settings_digest(&[], &vars_b),
            "length-prefixed framing prevents key/value boundary collisions"
        );
    }

    fn shape(sql: &str) -> InsertShape<'_> {
        parse_insert(sql).unwrap_or_else(|| panic!("should parse: {sql}"))
    }

    #[test]
    fn parses_the_plain_shape() {
        let s = shape("INSERT INTO public.orders (id, total) VALUES (1, 9.5)");
        assert_eq!(s.table, TableName::parse("public.orders").unwrap());
        assert_eq!(s.columns, ["id", "total"]);
        assert_eq!(s.values, "(1, 9.5)");
        assert_eq!(s.rows, 1);
        let s = shape(
            "/* app */ insert into Sales.\"Line Items\" (\"Qty\", note) values (1, 'a'), \
             (-2, NULL) -- tail\n;",
        );
        assert_eq!(
            s.table,
            TableName {
                schema: "sales".into(),
                name: "Line Items".into()
            }
        );
        assert_eq!(s.columns, ["Qty", "note"]);
        assert_eq!(s.values, "(1, 'a'), (-2, NULL)");
        assert_eq!(s.rows, 2);
        let s = shape("INSERT INTO s.t (a) VALUES /* it's */ (1) /* trace='x' */");
        assert_eq!(s.values, "(1)");
    }

    #[test]
    fn a_literal_holding_a_row_separator_is_one_value() {
        let s = shape("INSERT INTO s.t (a, b) VALUES ('x), (y', 1), ($$), ($$, 2)");
        assert_eq!(s.rows, 2);
        assert_eq!(s.values, "('x), (y', 1), ($$), ($$, 2)");
        let s = shape("INSERT INTO s.t (a) VALUES ('it''s), (no')");
        assert_eq!(s.rows, 1);
    }

    #[test]
    fn accepts_literals_and_casts() {
        for v in [
            "1",
            "-1.5e3",
            "+.5",
            "'x'",
            "E'a\\nb'",
            "B'0101'",
            "X'1F'",
            "N'n'",
            "$q$body$q$",
            "NULL",
            "true",
            "FALSE",
            "'2026-01-01'::date",
            "'1'::int4::text",
            "'1.5'::numeric(10,2)",
            "'{1,2}'::int[]",
            "'{1,2}'::int[][2]",
            "'now'::timestamp with time zone",
            "'x'::character varying(10)",
            "'1'::double precision",
            "'1'::pg_catalog.int4",
            "'1'::\"MyType\"",
            "date '2026-01-01'",
            "CAST('1' AS int)",
            "CAST(CAST('1' AS text) AS varchar(3))",
        ] {
            let sql = format!("INSERT INTO s.t (a) VALUES ({v})");
            assert!(parse_insert(&sql).is_some(), "should accept {v}");
        }
    }

    #[test]
    fn rejects_every_other_shape() {
        for sql in [
            "INSERT INTO t (a) VALUES (1)",
            "INSERT INTO c.s.t (a) VALUES (1)",
            "INSERT INTO s.t VALUES (1)",
            "INSERT INTO s.t (a) VALUES (1) RETURNING a",
            "INSERT INTO s.t (a) VALUES (1) ON CONFLICT DO NOTHING",
            "INSERT INTO s.t (a) DEFAULT VALUES",
            "INSERT INTO s.t (a) SELECT 1",
            "WITH x AS (SELECT 1) INSERT INTO s.t (a) VALUES (1)",
            "INSERT INTO s.t (a) VALUES (DEFAULT)",
            "INSERT INTO s.t (a) VALUES (now())",
            "INSERT INTO s.t (a) VALUES (nextval('s'))",
            "INSERT INTO s.t (a) VALUES ((SELECT 1))",
            "INSERT INTO s.t (a) VALUES (1 + 1)",
            "INSERT INTO s.t (a) VALUES ($1)",
            "INSERT INTO s.t (a) VALUES (ARRAY[1])",
            "INSERT INTO s.t (a) VALUES ('1'::int AND true)",
            "INSERT INTO s.t (a) VALUES ('1'::int(x))",
            "INSERT INTO s.t (a, b) VALUES (1)",
            "INSERT INTO s.t (a) VALUES (1, 2)",
            "INSERT INTO s.t (a.b) VALUES (1)",
            "INSERT INTO s.t (a[1]) VALUES (1)",
            "INSERT INTO s.t (a) VALUES (1); DELETE FROM s.t",
            "INSERT INTO s.t (a) VALUES ('\\'')",
            "INSERT INTO s.t (a) VALUES (U&'x')",
            "INSERT INTO s.t (a) VALUES (interval '1' day)",
            "INSERT INTO s.t AS x (a) VALUES (1)",
            "INSERT INTO s.é (a) VALUES (1)",
            "INSERT INTO s.t (a) VALUES (1 /* it's */)",
            "INSERT INTO s.t (a) VALUES (1) /* ' */, (2)",
            "INSERT INTO s.t (a) VALUES (1), -- c\n(2)",
            "UPDATE s.t SET a = 1",
            "",
        ] {
            assert_eq!(parse_insert(sql), None, "should reject {sql:?}");
        }
    }

    #[test]
    fn table_names_resolve_like_postgres() {
        assert_eq!(
            TableName::parse("Public.Orders").unwrap(),
            TableName {
                schema: "public".into(),
                name: "orders".into()
            }
        );
        assert_eq!(
            TableName::parse("app.\"Odd\"\"Name\"").unwrap().name,
            "Odd\"Name"
        );
        let long = "a".repeat(80);
        assert_eq!(
            TableName::parse(&format!("s.{long}")).unwrap().name.len(),
            MAX_IDENTIFIER_BYTES
        );
        for bad in [
            "orders",
            "a.b.c",
            "s.t;",
            "pg_temp.t",
            "pg_temp_3.t",
            "pg_catalog.pg_class",
            "s.\"\"",
        ] {
            assert!(TableName::parse(bad).is_err(), "{bad}");
        }
        assert_eq!(
            TableName::parse("app.\"Odd\"\"Name\"").unwrap().to_sql(),
            "\"app\".\"Odd\"\"Name\""
        );
    }

    fn key(table: &str, columns: &[&str]) -> BatchKey {
        BatchKey {
            node: "n:5432".into(),
            tenant: None,
            user: "u".into(),
            database: "d".into(),
            settings: [7u8; 32],
            table: TableName::parse(table).unwrap(),
            columns: columns.iter().map(|c| c.to_string()).collect(),
        }
    }

    fn coalescer(max_rows: usize, max_bytes: usize, max_wait: Duration) -> Arc<Coalescer> {
        Arc::new(Coalescer::new(CoalesceConfig {
            enabled: true,
            tables: vec![TableName::parse("s.t").unwrap()],
            max_rows,
            max_wait,
            max_bytes,
        }))
    }

    fn leader(j: Joined) -> LeaderTicket {
        match j {
            Joined::Leader(l) => l,
            _ => panic!("expected to lead"),
        }
    }

    fn member(j: Joined) -> MemberTicket {
        match j {
            Joined::Member(m) => m,
            _ => panic!("expected to join"),
        }
    }

    #[tokio::test(start_paused = true)]
    async fn different_tenants_and_column_lists_are_never_merged() {
        let c = coalescer(100, 1 << 20, Duration::from_millis(5));
        let a = leader(c.join(key("s.t", &["a", "b"]), 1, "(1, 2)"));
        let b = leader(c.join(key("s.t", &["b", "a"]), 1, "(1, 2)"));
        let a2 = member(c.join(key("s.t", &["a", "b"]), 1, "(3, 4)"));
        let mut other = key("s.t", &["a", "b"]);
        other.settings = [8u8; 32];
        let c2 = leader(c.join(other, 1, "(5, 6)"));
        let mut tenant_b = key("s.t", &["a", "b"]);
        tenant_b.tenant = Some("globex".into());
        let t2 = leader(c.join(tenant_b, 1, "(7, 8)"));
        assert_eq!(c.open_batches(), 4);
        let sealed = a.flush().await;
        assert_eq!(sealed.len(), 2);
        assert_eq!(
            sealed.combined_sql(
                &TableName::parse("s.t").unwrap(),
                &["a".to_string(), "b".to_string()]
            ),
            "INSERT INTO \"s\".\"t\" (\"a\", \"b\") VALUES (1, 2), (3, 4)"
        );
        sealed.finish(BatchOutcome::Committed);
        assert_eq!(a2.outcome().await, MemberOutcome::Committed { rows: 1 });
        assert!(b.flush().await.is_single());
        assert!(c2.flush().await.is_single());
        assert!(t2.flush().await.is_single());
        let stats = c.stats();
        assert_eq!(stats.committed, 1);
        assert_eq!(stats.coalesced, 2);
        assert_eq!(stats.members, 5);
        assert_eq!(stats.flushes[FlushTrigger::Timer as usize], 4);
    }

    #[tokio::test(start_paused = true)]
    async fn the_timer_flushes_a_lone_leader() {
        let c = coalescer(100, 1 << 20, Duration::from_millis(20));
        let started = Instant::now();
        let sealed = leader(c.join(key("s.t", &["a"]), 1, "(1)")).flush().await;
        assert!(started.elapsed() >= Duration::from_millis(20));
        assert!(sealed.is_single());
        assert_eq!(sealed.trigger(), FlushTrigger::Timer);
        assert_eq!(c.open_batches(), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn caps_seal_the_batch() {
        let c = coalescer(3, 1 << 20, Duration::from_secs(60));
        let started = Instant::now();
        let l = leader(c.join(key("s.t", &["a"]), 1, "(1)"));
        let m1 = member(c.join(key("s.t", &["a"]), 1, "(2)"));
        let m2 = member(c.join(key("s.t", &["a"]), 1, "(3)"));
        let sealed = l.flush().await;
        assert_eq!(started.elapsed(), Duration::ZERO);
        assert_eq!(sealed.trigger(), FlushTrigger::Rows);
        assert_eq!(sealed.expected_rows(), 3);
        sealed.finish(BatchOutcome::Fallback(FallbackReason::Error));
        assert_eq!(
            m1.outcome().await,
            MemberOutcome::Fallback(FallbackReason::Error)
        );
        assert_eq!(
            m2.outcome().await,
            MemberOutcome::Fallback(FallbackReason::Error)
        );

        let l = leader(c.join(key("s.t", &["a"]), 2, "(1), (2)"));
        let next = leader(c.join(key("s.t", &["a"]), 2, "(3), (4)"));
        let sealed = l.flush().await;
        assert_eq!(sealed.trigger(), FlushTrigger::Rows);
        assert!(sealed.is_single());
        drop(sealed);
        drop(next);
        assert!(matches!(
            c.join(key("s.t", &["a"]), 4, "(1), (2), (3), (4)"),
            Joined::Bypass
        ));

        let c = coalescer(100, 11, Duration::from_secs(60));
        let l = leader(c.join(key("s.t", &["a"]), 1, "(11)"));
        let m = member(c.join(key("s.t", &["a"]), 1, "(222)"));
        let sealed = l.flush().await;
        assert_eq!(sealed.trigger(), FlushTrigger::Bytes);
        drop(sealed);
        assert_eq!(
            m.outcome().await,
            MemberOutcome::Fallback(FallbackReason::Connection)
        );
    }

    #[tokio::test(start_paused = true)]
    async fn close_flushes_open_batches() {
        let c = coalescer(100, 1 << 20, Duration::from_secs(60));
        let l = leader(c.join(key("s.t", &["a"]), 1, "(1)"));
        let _m = member(c.join(key("s.t", &["a"]), 1, "(2)"));
        c.close();
        let sealed = l.flush().await;
        assert_eq!(sealed.trigger(), FlushTrigger::Drain);
        assert_eq!(sealed.len(), 2);
        assert!(matches!(
            c.join(key("s.t", &["a"]), 1, "(3)"),
            Joined::Bypass
        ));
        assert_eq!(c.stats().flushes[FlushTrigger::Drain as usize], 1);
    }

    #[tokio::test(start_paused = true)]
    async fn a_lost_commit_is_an_unknown_outcome() {
        let c = coalescer(100, 1 << 20, Duration::from_millis(1));
        let l = leader(c.join(key("s.t", &["a"]), 1, "(1)"));
        let m = member(c.join(key("s.t", &["a"]), 1, "(2)"));
        let mut sealed = l.flush().await;
        sealed.commit_sent();
        drop(sealed);
        assert_eq!(m.outcome().await, MemberOutcome::Unknown);
        assert_eq!(c.stats().unknown_outcome, 2);
    }

    #[tokio::test(start_paused = true)]
    async fn a_cancelled_leader_sends_its_members_to_run_alone() {
        let c = coalescer(100, 1 << 20, Duration::from_secs(60));
        let l = leader(c.join(key("s.t", &["a"]), 1, "(1)"));
        let m = member(c.join(key("s.t", &["a"]), 1, "(2)"));
        let flushing = tokio::spawn(l.flush());
        tokio::task::yield_now().await;
        flushing.abort();
        assert!(flushing.await.is_err_and(|e| e.is_cancelled()));
        assert_eq!(
            m.outcome().await,
            MemberOutcome::Fallback(FallbackReason::Connection)
        );
        assert_eq!(c.open_batches(), 0);
        let stats = c.stats();
        assert_eq!(stats.members, 2);
        assert_eq!(stats.fallbacks[FallbackReason::Connection as usize], 2);
        assert!(matches!(
            c.join(key("s.t", &["a"]), 1, "(3)"),
            Joined::Leader(_)
        ));
    }
}
