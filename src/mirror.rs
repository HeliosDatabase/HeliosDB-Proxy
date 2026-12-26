//! Continuous traffic mirroring.
//!
//! Replays a sampled share of live (simple-query) write statements to a
//! secondary backend, **asynchronously and off the client hot path**: the
//! data path does a non-blocking `try_send` into a bounded queue and moves
//! on; a background worker drains the queue and applies each statement to the
//! mirror backend. When the queue is full, statements are dropped (and
//! counted) rather than slowing the client — mirroring is best-effort.
//!
//! This is the on-ramp to the PG->Nano migration mirror (Batch G2): point the
//! mirror at a HeliosDB-Nano instance and its write set tracks the primary.
//! (Result diffing for blue/green validation already lives in
//! `shadow_execute`; this module is the continuous write tail.)

use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use tokio::sync::mpsc;

use crate::backend::types::TextValue;
use crate::backend::{
    tls::default_client_config, BackendClient, BackendConfig, ParamValue, TlsMode,
};
use crate::config::MirrorConfig;

/// Default post-flip retention window for committed-transaction audit/rollback.
pub const DEFAULT_RETENTION_WINDOW: Duration = Duration::from_secs(60);
/// Default maximum number of committed transactions kept in post-flip retention.
pub const DEFAULT_RETENTION_MAX_ENTRIES: usize = 1024;

/// Which client protocol/path originated a mirrored write or transaction.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MirrorOrigin {
    Simple,
    Extended,
    Gateway,
    Raw,
}

/// One write statement inside a mirrored committed transaction.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MirrorStatement {
    pub sql: String,
    #[serde(default)]
    pub params: Vec<Option<String>>,
}

impl MirrorStatement {
    pub fn simple(sql: impl Into<String>) -> Self {
        Self {
            sql: sql.into(),
            params: Vec::new(),
        }
    }

    pub fn with_params(sql: impl Into<String>, params: Vec<Option<String>>) -> Self {
        Self {
            sql: sql.into(),
            params,
        }
    }
}

/// A committed transaction handed to the mirror (or retained post-flip).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CommittedTx {
    pub tx_seq: u64,
    pub flip_epoch: u64,
    pub origin: MirrorOrigin,
    pub statements: Vec<MirrorStatement>,
    pub pre_flip: bool,
    pub committed_at_ms: u64,
}

/// One committed transaction retained across a migration cutover flip.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RetainedTx {
    pub tx: CommittedTx,
    pub applied_to_mirror: bool,
}

/// Retention bounds for pre- and post-flip committed transactions.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RetentionConfig {
    pub window: Duration,
    pub max_entries: usize,
}

impl Default for RetentionConfig {
    fn default() -> Self {
        Self {
            window: DEFAULT_RETENTION_WINDOW,
            max_entries: DEFAULT_RETENTION_MAX_ENTRIES,
        }
    }
}

/// Per-session or per-request staging buffer ensuring only **committed**
/// transactions (simple, extended, or gateway) are sent to the mirror.
#[derive(Debug, Default)]
pub struct TxMirrorBuffer {
    origin: Option<MirrorOrigin>,
    flip_epoch: u64,
    statements: Vec<MirrorStatement>,
}

impl TxMirrorBuffer {
    /// Start staging writes for a transaction begun at `flip_epoch`.
    pub fn begin(&mut self, origin: MirrorOrigin, flip_epoch: u64) {
        self.origin = Some(origin);
        self.flip_epoch = flip_epoch;
        self.statements.clear();
    }

    /// Append a simple (parameterless) write statement.
    pub fn push_simple(&mut self, sql: impl Into<String>) {
        self.statements.push(MirrorStatement::simple(sql));
    }

    /// Append a parameterized write statement (extended protocol or gateway).
    pub fn push(&mut self, sql: impl Into<String>, params: Vec<Option<String>>) {
        self.statements
            .push(MirrorStatement::with_params(sql, params));
    }

    /// Discard all staged writes (e.g. on `ROLLBACK` or statement error).
    pub fn rollback(&mut self) {
        self.origin = None;
        self.statements.clear();
    }

    /// Number of staged write statements.
    pub fn len(&self) -> usize {
        self.statements.len()
    }

    /// Whether no writes are currently staged.
    pub fn is_empty(&self) -> bool {
        self.statements.is_empty()
    }

    /// Take the staged writes as a [`CommittedTx`] ready for
    /// [`MirrorHandle::offer_committed_tx`]. Returns `None` if empty.
    pub fn take_committed(&mut self) -> Option<CommittedTx> {
        let origin = self.origin.take().unwrap_or(MirrorOrigin::Raw);
        if self.statements.is_empty() {
            return None;
        }
        let statements = std::mem::take(&mut self.statements);
        Some(CommittedTx {
            tx_seq: 0,
            flip_epoch: self.flip_epoch,
            origin,
            statements,
            pre_flip: true,
            committed_at_ms: now_epoch_ms(),
        })
    }
}

fn now_epoch_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

struct RetentionEntry {
    recorded_at: Instant,
    entry: RetainedTx,
}

#[derive(Default)]
struct RetentionState {
    config: RetentionConfig,
    entries: VecDeque<RetentionEntry>,
}

impl RetentionState {
    fn prune(&mut self, now: Instant) {
        while let Some(front) = self.entries.front() {
            let expired = now.saturating_duration_since(front.recorded_at) > self.config.window;
            let over_cap = self.entries.len() > self.config.max_entries;
            if expired || over_cap {
                self.entries.pop_front();
            } else {
                break;
            }
        }
    }

    fn record(&mut self, tx: CommittedTx, applied_to_mirror: bool) {
        let now = Instant::now();
        self.prune(now);
        if self.config.max_entries == 0 {
            return;
        }
        self.entries.push_back(RetentionEntry {
            recorded_at: now,
            entry: RetainedTx {
                tx,
                applied_to_mirror,
            },
        });
        self.prune(now);
    }

    fn mark_applied(&mut self, tx_seq: u64) {
        if let Some(item) = self
            .entries
            .iter_mut()
            .rev()
            .find(|e| e.entry.tx.tx_seq == tx_seq)
        {
            item.entry.applied_to_mirror = true;
        }
    }

    fn snapshot(&mut self) -> Vec<RetainedTx> {
        self.prune(Instant::now());
        self.entries.iter().map(|e| e.entry.clone()).collect()
    }
}

enum MirrorItem {
    Simple(String),
    Tx(CommittedTx),
}

/// Counters surfaced for observability.
#[derive(Default)]
pub struct MirrorMetrics {
    /// Statements accepted into the queue.
    pub enqueued: AtomicU64,
    /// Statements successfully applied to the mirror backend.
    pub mirrored: AtomicU64,
    /// Statements dropped because the queue was full.
    pub dropped: AtomicU64,
    /// Apply/connect failures.
    pub errors: AtomicU64,
    /// Writes that ran but were never offered to the mirror: those of the
    /// extended protocol, those `sample_rate` left out, and simple ones that
    /// their first word does not show as writes.
    pub unmirrored: AtomicU64,
    /// Post-flip committed writes recorded in the retention ring without being
    /// re-executed on the promoted target.
    pub post_flip_retained: AtomicU64,
    /// Woken after each statement the worker applies or fails, so a cutover
    /// that holds writes waits for the backlog to drain without polling.
    pub progress: tokio::sync::Notify,
}

/// Operator-facing migration status (served at `/api/migration/status`).
#[derive(Debug, Clone, Serialize)]
pub struct MigrationStatus {
    pub enabled: bool,
    pub target: String,
    pub writes_only: bool,
    pub enqueued: u64,
    pub mirrored: u64,
    pub dropped: u64,
    pub errors: u64,
    /// Writes that ran on the primary and that the mirror did not take.
    pub unmirrored: u64,
    /// Statements accepted but not yet successfully applied: queue backlog
    /// plus statements whose apply failed (see `errors`). A failed apply must
    /// not cancel itself out of this number.
    pub lag: u64,
    /// True when the mirror is enabled, the backlog is drained, and nothing
    /// has been dropped, failed or gone past it — i.e. the secondary is caught up and a
    /// cutover is safe with respect to the mirrored write set.
    pub migration_ready: bool,
}

/// Compute a migration status snapshot from the live counters.
pub fn status(target: &str, writes_only: bool, m: &MirrorMetrics) -> MigrationStatus {
    let enqueued = m.enqueued.load(Ordering::Relaxed);
    let mirrored = m.mirrored.load(Ordering::Relaxed);
    let dropped = m.dropped.load(Ordering::Relaxed);
    let errors = m.errors.load(Ordering::Relaxed);
    let unmirrored = m.unmirrored.load(Ordering::Relaxed);
    let lag = enqueued.saturating_sub(mirrored);
    MigrationStatus {
        enabled: true,
        target: target.to_string(),
        writes_only,
        enqueued,
        mirrored,
        dropped,
        errors,
        unmirrored,
        lag,
        migration_ready: lag == 0 && dropped == 0 && errors == 0 && unmirrored == 0,
    }
}

/// Handle held by the server: a bounded sender plus the sampling policy.
pub struct MirrorHandle {
    tx: mpsc::Sender<MirrorItem>,
    sample_rate: f64,
    writes_only: bool,
    target: String,
    pub metrics: Arc<MirrorMetrics>,
    flipped: Arc<AtomicBool>,
    flip_epoch: Arc<AtomicU64>,
    next_tx_seq: Arc<AtomicU64>,
    retention: Arc<Mutex<RetentionState>>,
    #[cfg(feature = "oads")]
    oads: Arc<arc_swap::ArcSwapOption<crate::oads::OadsRegistry>>,
}

impl MirrorHandle {
    /// Attach or clear the OADS registry notified on mirrored write apply/error.
    #[cfg(feature = "oads")]
    pub fn set_oads_registry(&self, registry: Option<Arc<crate::oads::OadsRegistry>>) {
        self.oads.store(registry);
    }

    /// A snapshot of migration status for the admin API.
    pub fn status(&self) -> MigrationStatus {
        status(&self.target, self.writes_only, &self.metrics)
    }
    pub fn target(&self) -> &str {
        &self.target
    }
    pub fn writes_only(&self) -> bool {
        self.writes_only
    }

    /// Current cutover flip epoch (captured when a transaction begins).
    pub fn flip_epoch(&self) -> u64 {
        self.flip_epoch.load(Ordering::Acquire)
    }

    /// Whether cutover has flipped client traffic onto the target.
    pub fn is_flipped(&self) -> bool {
        self.flipped.load(Ordering::Acquire)
    }

    /// Mark cutover flipped onto the promoted target, advancing `flip_epoch`.
    /// Pre-flip transactions (`tx.flip_epoch < returned_epoch`) still drain to
    /// the mirror; post-flip transactions are retained without re-executing.
    pub fn mark_flipped(&self) -> u64 {
        let next = self.flip_epoch.fetch_add(1, Ordering::AcqRel) + 1;
        self.flipped.store(true, Ordering::Release);
        next
    }

    /// Roll back a flip: clears `flipped` (re-enabling live mirroring) while
    /// keeping the retention ring intact, and returns all retained post-flip
    /// committed transactions for reconciliation back to the original primary.
    pub fn rollback_flip(&self) -> Vec<RetainedTx> {
        let post_flip = self.retained_post_flip();
        self.flipped.store(false, Ordering::Release);
        post_flip
    }

    /// Configure the post-flip retention window and entry cap.
    pub fn set_retention(&self, config: RetentionConfig) {
        let mut r = self.retention.lock();
        r.config = config;
        r.prune(Instant::now());
    }

    /// Snapshot all non-expired retained committed transactions.
    pub fn retained(&self) -> Vec<RetainedTx> {
        self.retention.lock().snapshot()
    }

    /// Snapshot only post-flip retained transactions (writes executed directly
    /// on the promoted target after the flip).
    pub fn retained_post_flip(&self) -> Vec<RetainedTx> {
        self.retention
            .lock()
            .snapshot()
            .into_iter()
            .filter(|r| !r.tx.pre_flip)
            .collect()
    }
}

impl MirrorHandle {
    /// Count `n` writes that ran and that this mirror does not take.
    pub(crate) fn note_unmirrored(&self, n: usize) {
        self.metrics
            .unmirrored
            .fetch_add(n as u64, Ordering::Relaxed);
    }

    fn sampled_in(&self) -> bool {
        if self.sample_rate >= 1.0 {
            return true;
        }
        use rand::Rng;
        rand::thread_rng().gen::<f64>() < self.sample_rate
    }

    /// Offer one statement to the mirror. `is_write` is the data path's
    /// already-computed verb classification (avoids re-parsing). Non-blocking:
    /// drops (and counts) when the queue is full. Returns immediately.
    pub fn offer(&self, sql: &str, is_write: bool) {
        if self.writes_only && !is_write {
            return;
        }
        if self.is_flipped() {
            if is_write {
                let tx = CommittedTx {
                    tx_seq: self.next_tx_seq.fetch_add(1, Ordering::Relaxed) + 1,
                    flip_epoch: self.flip_epoch(),
                    origin: MirrorOrigin::Simple,
                    statements: vec![MirrorStatement::simple(sql)],
                    pre_flip: false,
                    committed_at_ms: now_epoch_ms(),
                };
                self.retention.lock().record(tx, false);
                self.metrics
                    .post_flip_retained
                    .fetch_add(1, Ordering::Relaxed);
            }
            return;
        }
        if !self.sampled_in() {
            self.note_unmirrored(usize::from(is_write));
            return;
        }
        match self.tx.try_send(MirrorItem::Simple(sql.to_string())) {
            Ok(()) => {
                self.metrics.enqueued.fetch_add(1, Ordering::Relaxed);
            }
            Err(mpsc::error::TrySendError::Full(_)) => {
                self.metrics.dropped.fetch_add(1, Ordering::Relaxed);
            }
            Err(mpsc::error::TrySendError::Closed(_)) => {}
        }
    }

    /// Mirror a committed transaction (simple, extended, or gateway).
    ///
    /// - Before flip (or when `tx.flip_epoch < current_flip_epoch`, i.e. a
    ///   pre-flip in-flight transaction finishing after the flip): enqueues to
    ///   the mirror worker and records in retention with `pre_flip = true`.
    /// - After flip with `tx.flip_epoch >= current_flip_epoch`: does NOT
    ///   enqueue (prevents double-execution on the promoted target), and keeps
    ///   the transaction in the retention ring with `pre_flip = false`.
    ///
    /// Returns `true` if the transaction was enqueued to the mirror worker.
    pub fn offer_committed_tx(&self, mut tx: CommittedTx) -> bool {
        if tx.statements.is_empty() {
            return false;
        }
        tx.tx_seq = self.next_tx_seq.fetch_add(1, Ordering::Relaxed) + 1;
        if tx.committed_at_ms == 0 {
            tx.committed_at_ms = now_epoch_ms();
        }
        let current_epoch = self.flip_epoch();
        let is_post_flip = self.is_flipped() && tx.flip_epoch >= current_epoch;
        tx.pre_flip = !is_post_flip;

        if is_post_flip {
            self.retention.lock().record(tx, false);
            self.metrics
                .post_flip_retained
                .fetch_add(1, Ordering::Relaxed);
            return false;
        }
        if !self.sampled_in() {
            self.note_unmirrored(tx.statements.len());
            return false;
        }
        self.retention.lock().record(tx.clone(), false);
        match self.tx.try_send(MirrorItem::Tx(tx)) {
            Ok(()) => {
                self.metrics.enqueued.fetch_add(1, Ordering::Relaxed);
                true
            }
            Err(mpsc::error::TrySendError::Full(_)) => {
                self.metrics.dropped.fetch_add(1, Ordering::Relaxed);
                false
            }
            Err(mpsc::error::TrySendError::Closed(_)) => false,
        }
    }

    /// Mirror one committed extended-protocol write (parameterized SQL).
    pub fn offer_extended_write(
        &self,
        sql: &str,
        params: Vec<Option<String>>,
        tx_flip_epoch: Option<u64>,
    ) -> bool {
        self.offer_committed_tx(CommittedTx {
            tx_seq: 0,
            flip_epoch: tx_flip_epoch.unwrap_or_else(|| self.flip_epoch()),
            origin: MirrorOrigin::Extended,
            statements: vec![MirrorStatement::with_params(sql, params)],
            pre_flip: true,
            committed_at_ms: now_epoch_ms(),
        })
    }

    /// Mirror one committed gateway write (HTTP, GraphQL, MCP).
    pub fn offer_gateway_write(
        &self,
        sql: &str,
        params: Vec<Option<String>>,
        tx_flip_epoch: Option<u64>,
    ) -> bool {
        self.offer_committed_tx(CommittedTx {
            tx_seq: 0,
            flip_epoch: tx_flip_epoch.unwrap_or_else(|| self.flip_epoch()),
            origin: MirrorOrigin::Gateway,
            statements: vec![MirrorStatement::with_params(sql, params)],
            pre_flip: true,
            committed_at_ms: now_epoch_ms(),
        })
    }
}

/// Spawn the mirror worker. Returns a handle for the data path to feed.
pub fn spawn(config: MirrorConfig) -> MirrorHandle {
    let (tx, rx) = mpsc::channel::<MirrorItem>(config.queue_size.max(1));
    let metrics = Arc::new(MirrorMetrics::default());
    let retention = Arc::new(Mutex::new(RetentionState::default()));
    #[cfg(feature = "oads")]
    let oads = Arc::new(arc_swap::ArcSwapOption::empty());
    let handle = MirrorHandle {
        tx,
        sample_rate: config.sample_rate.clamp(0.0, 1.0),
        writes_only: config.writes_only,
        target: format!("{}:{}", config.backend_host, config.backend_port),
        metrics: metrics.clone(),
        flipped: Arc::new(AtomicBool::new(false)),
        flip_epoch: Arc::new(AtomicU64::new(0)),
        next_tx_seq: Arc::new(AtomicU64::new(0)),
        retention: retention.clone(),
        #[cfg(feature = "oads")]
        oads: oads.clone(),
    };
    #[cfg(feature = "oads")]
    tokio::spawn(worker(config, rx, metrics, retention, oads));
    #[cfg(not(feature = "oads"))]
    tokio::spawn(worker(config, rx, metrics, retention));
    handle
}

/// Target the proxy redirects client traffic to after a migration cutover.
/// New connections route here (with these credentials/database substituted
/// for the client's), making the cutover transparent to the application.
#[derive(Debug, Clone)]
pub struct CutoverTarget {
    pub addr: String,
    pub user: String,
    pub password: Option<String>,
    pub database: Option<String>,
}

/// Per-table snapshot result.
#[derive(Debug, Clone, Serialize)]
pub struct TableSnapshot {
    pub table: String,
    pub source_rows: u64,
    pub copied: u64,
}

fn backend_cfg(
    host: &str,
    port: u16,
    user: &str,
    pass: Option<&str>,
    db: Option<&str>,
    app: &str,
) -> BackendConfig {
    BackendConfig {
        host: host.to_string(),
        port,
        user: user.to_string(),
        password: pass.map(|s| s.to_string()),
        database: db.map(|s| s.to_string()),
        application_name: Some(app.to_string()),
        tls_mode: TlsMode::Disable,
        connect_timeout: Duration::from_secs(5),
        query_timeout: Duration::from_secs(60),
        tls_config: default_client_config(),
    }
}

fn quote_ident(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

/// Encode one value into a buffer in PostgreSQL `COPY ... FROM STDIN` text
/// format: `NULL` is `\N`; backslash/tab/newline/carriage-return are escaped.
/// Source values arrive as their text representation already, so this is just
/// the COPY-level escaping.
fn encode_copy_field(out: &mut Vec<u8>, v: &TextValue) {
    match v {
        TextValue::Null => out.extend_from_slice(b"\\N"),
        TextValue::Text(s) => {
            for &b in s.as_bytes() {
                match b {
                    b'\\' => out.extend_from_slice(b"\\\\"),
                    b'\t' => out.extend_from_slice(b"\\t"),
                    b'\n' => out.extend_from_slice(b"\\n"),
                    b'\r' => out.extend_from_slice(b"\\r"),
                    _ => out.push(b),
                }
            }
        }
    }
}

/// Map a PostgreSQL type OID to a portable column type for the snapshot's
/// `CREATE TABLE` on the secondary. Unknown OIDs fall back to `text`.
fn oid_type(oid: u32) -> &'static str {
    match oid {
        16 => "boolean",
        20 => "bigint",
        21 | 23 => "integer",
        700 => "real",
        701 => "double precision",
        1700 => "numeric",
        1082 => "date",
        1114 | 1184 => "timestamp",
        2950 => "uuid",
        114 | 3802 => "jsonb",
        _ => "text",
    }
}

/// Snapshot-bootstrap the secondary: for each table, read all existing rows
/// from the source (primary) and copy them into the mirror target, creating
/// the table there if needed. Returns a per-table report. Used by
/// `POST /api/migration/snapshot` to seed a migration with existing data
/// before/alongside the continuous write tail.
pub async fn snapshot_tables(
    cfg: &MirrorConfig,
    tables: &[String],
) -> Result<Vec<TableSnapshot>, String> {
    let src_cfg = backend_cfg(
        &cfg.source_host,
        cfg.source_port,
        &cfg.source_user,
        cfg.source_password.as_deref(),
        cfg.source_database.as_deref(),
        "heliosproxy-snapshot-src",
    );
    let tgt_cfg = backend_cfg(
        &cfg.backend_host,
        cfg.backend_port,
        &cfg.backend_user,
        cfg.backend_password.as_deref(),
        cfg.backend_database.as_deref(),
        "heliosproxy-snapshot-tgt",
    );
    let mut src = BackendClient::connect(&src_cfg)
        .await
        .map_err(|e| format!("source connect: {}", e))?;
    let mut tgt = BackendClient::connect(&tgt_cfg)
        .await
        .map_err(|e| format!("target connect: {}", e))?;

    // Idempotency fence (default, non-destructive): refuse the whole snapshot if
    // ANY target table already has rows — silently appending would duplicate.
    // Pre-flight all targets first so we never leave a partial load. A probe
    // error (table absent, etc.) means "not populated" → eligible to load. We do
    // NOT truncate; the operator points at an empty target or clears it first.
    let mut blocked: Vec<String> = Vec::new();
    for table in tables {
        let qt = quote_ident(table);
        if let Ok(res) = tgt
            .simple_query(&format!("SELECT 1 FROM {} LIMIT 1", qt))
            .await
        {
            if !res.rows.is_empty() {
                blocked.push(table.clone());
            }
        }
    }
    if !blocked.is_empty() {
        src.close().await;
        tgt.close().await;
        return Err(format!(
            "refusing snapshot: target table(s) already contain rows (snapshot would \
             duplicate): {}. Snapshot into an empty target, or remove the rows first.",
            blocked.join(", ")
        ));
    }

    let mut report = Vec::new();
    for table in tables {
        let qt = quote_ident(table);
        let res = src
            .simple_query(&format!("SELECT * FROM {}", qt))
            .await
            .map_err(|e| format!("read {}: {}", table, e))?;

        // CREATE TABLE IF NOT EXISTS on the target from the source columns.
        let cols_ddl: Vec<String> = res
            .columns
            .iter()
            .map(|c| format!("{} {}", quote_ident(&c.name), oid_type(c.type_oid)))
            .collect();
        let create = format!(
            "CREATE TABLE IF NOT EXISTS {} ({})",
            qt,
            cols_ddl.join(", ")
        );
        tgt.execute(&create)
            .await
            .map_err(|e| format!("create {} on target: {}", table, e))?;

        let col_list = res
            .columns
            .iter()
            .map(|c| quote_ident(&c.name))
            .collect::<Vec<_>>()
            .join(", ");

        // Primary path: a single COPY ... FROM STDIN bulk-load. `HELIOS_SNAPSHOT_USE_COPY=0`
        // forces the INSERT path (ops kill-switch / fallback test).
        let use_copy = std::env::var("HELIOS_SNAPSHOT_USE_COPY")
            .map(|v| v != "0")
            .unwrap_or(true);

        let mut copied: Option<u64> = None;
        if use_copy {
            let mut copy_buf: Vec<u8> = Vec::new();
            for row in &res.rows {
                for (i, v) in row.iter().enumerate() {
                    if i > 0 {
                        copy_buf.push(b'\t');
                    }
                    encode_copy_field(&mut copy_buf, v);
                }
                copy_buf.push(b'\n');
            }
            let copy_sql = format!("COPY {} ({}) FROM STDIN", qt, col_list);
            match tgt.copy_in(&copy_sql, &copy_buf).await {
                Ok(n) => copied = Some(n),
                Err(e) => {
                    // COPY rejected/unsupported leaves the connection clean and
                    // zero rows loaded (COPY is atomic) — fall through to INSERT.
                    tracing::warn!(
                        table = %table,
                        error = %e,
                        "COPY snapshot failed; falling back to per-row INSERT"
                    );
                }
            }
        }

        // Fallback path (preserved): per-row parameterised INSERTs.
        let copied = match copied {
            Some(n) => n,
            None => {
                let placeholders = (1..=res.columns.len())
                    .map(|i| format!("${}", i))
                    .collect::<Vec<_>>()
                    .join(", ");
                let insert = format!(
                    "INSERT INTO {} ({}) VALUES ({})",
                    qt, col_list, placeholders
                );
                let mut copied = 0u64;
                for row in &res.rows {
                    let params: Vec<ParamValue> = row
                        .iter()
                        .map(|v| match v {
                            TextValue::Null => ParamValue::Null,
                            TextValue::Text(s) => ParamValue::Text(s.clone()),
                        })
                        .collect();
                    tgt.query_with_params(&insert, &params)
                        .await
                        .map_err(|e| format!("insert into {}: {}", table, e))?;
                    copied += 1;
                }
                copied
            }
        };
        report.push(TableSnapshot {
            table: table.clone(),
            source_rows: res.rows.len() as u64,
            copied,
        });
    }
    src.close().await;
    tgt.close().await;
    Ok(report)
}

async fn apply_tx(
    client: &mut BackendClient,
    tx: &CommittedTx,
) -> crate::backend::BackendResult<()> {
    let multi = tx.statements.len() > 1;
    if multi {
        client.simple_query("BEGIN").await?;
    }
    let result = async {
        for stmt in &tx.statements {
            if stmt.params.is_empty() {
                client.simple_query(&stmt.sql).await?;
            } else {
                let params: Vec<ParamValue> = stmt
                    .params
                    .iter()
                    .map(|p| match p {
                        Some(s) => ParamValue::Text(s.clone()),
                        None => ParamValue::Null,
                    })
                    .collect();
                client.query_with_params(&stmt.sql, &params).await?;
            }
        }
        if multi {
            client.simple_query("COMMIT").await?;
        }
        Ok(())
    }
    .await;
    if result.is_err() && multi {
        let _ = client.simple_query("ROLLBACK").await;
    }
    result
}

async fn worker(
    config: MirrorConfig,
    mut rx: mpsc::Receiver<MirrorItem>,
    metrics: Arc<MirrorMetrics>,
    retention: Arc<Mutex<RetentionState>>,
    #[cfg(feature = "oads")] oads: Arc<arc_swap::ArcSwapOption<crate::oads::OadsRegistry>>,
) {
    let bcfg = BackendConfig {
        host: config.backend_host.clone(),
        port: config.backend_port,
        user: config.backend_user.clone(),
        password: config.backend_password.clone(),
        database: config.backend_database.clone(),
        application_name: Some("heliosproxy-mirror".to_string()),
        tls_mode: TlsMode::Disable,
        connect_timeout: Duration::from_secs(5),
        query_timeout: Duration::from_secs(30),
        tls_config: default_client_config(),
    };
    tracing::info!(target = %bcfg.address(), "traffic mirror worker started");

    let mut client: Option<BackendClient> = None;
    while let Some(item) = rx.recv().await {
        // (Re)connect lazily so a temporarily-down mirror doesn't crash-loop.
        if client.is_none() {
            match BackendClient::connect(&bcfg).await {
                Ok(c) => client = Some(c),
                Err(e) => {
                    metrics.errors.fetch_add(1, Ordering::Relaxed);
                    tracing::debug!(error = %e, "mirror connect failed; dropping statement");
                    metrics.progress.notify_waiters();
                    continue;
                }
            }
        }
        let c = client.as_mut().unwrap();
        let (tx_seq, res) = match &item {
            MirrorItem::Simple(sql) => (None, c.simple_query(sql).await.map(|_| ())),
            MirrorItem::Tx(tx) => (Some(tx.tx_seq), apply_tx(c, tx).await),
        };
        #[cfg(feature = "oads")]
        let event_sql = match &item {
            MirrorItem::Simple(sql) => sql.clone(),
            MirrorItem::Tx(tx) => tx
                .statements
                .first()
                .map(|s| s.sql.clone())
                .unwrap_or_default(),
        };
        if let Err(e) = res {
            metrics.errors.fetch_add(1, Ordering::Relaxed);
            #[cfg(feature = "oads")]
            if let Some(reg) = oads.load_full() {
                reg.notify_mesh_event(&crate::oads::OadsMeshEvent {
                    target: bcfg.address(),
                    sql: event_sql,
                    applied: false,
                    error: Some(e.to_string()),
                });
            }
            tracing::debug!(error = %e, "mirror apply failed; will reconnect");
            // Drop the connection so the next statement reconnects.
            if let Some(c) = client.take() {
                c.close().await;
            }
        } else {
            metrics.mirrored.fetch_add(1, Ordering::Relaxed);
            if let Some(seq) = tx_seq {
                retention.lock().mark_applied(seq);
            }
            #[cfg(feature = "oads")]
            if let Some(reg) = oads.load_full() {
                reg.notify_mesh_event(&crate::oads::OadsMeshEvent {
                    target: bcfg.address(),
                    sql: event_sql,
                    applied: true,
                    error: None,
                });
            }
        }
        metrics.progress.notify_waiters();
    }
    tracing::info!("traffic mirror worker stopped");
}

#[cfg(test)]
mod tests {
    use super::*;

    fn enc(v: &TextValue) -> String {
        let mut out = Vec::new();
        encode_copy_field(&mut out, v);
        String::from_utf8(out).unwrap()
    }

    #[test]
    fn copy_field_encoding() {
        // NULL -> \N (distinct from an empty string).
        assert_eq!(enc(&TextValue::Null), "\\N");
        assert_eq!(enc(&TextValue::Text(String::new())), "");
        // Plain text passes through.
        assert_eq!(enc(&TextValue::Text("alice".into())), "alice");
        // Tab / newline / CR / backslash are escaped so they can't break the
        // tab-delimited, newline-terminated COPY framing.
        assert_eq!(enc(&TextValue::Text("a\tb".into())), "a\\tb");
        assert_eq!(enc(&TextValue::Text("a\nb".into())), "a\\nb");
        assert_eq!(enc(&TextValue::Text("a\rb".into())), "a\\rb");
        assert_eq!(enc(&TextValue::Text("a\\b".into())), "a\\\\b");
        // A literal backslash-N in data must not be confused with NULL.
        assert_eq!(enc(&TextValue::Text("\\N".into())), "\\\\N");
    }

    #[test]
    fn migration_status_clean_is_ready() {
        let m = MirrorMetrics::default();
        m.enqueued.store(2, Ordering::Relaxed);
        m.mirrored.store(2, Ordering::Relaxed);
        let st = status("mirror:5432", true, &m);
        assert_eq!(st.lag, 0);
        assert!(st.migration_ready, "a drained mirror is ready");
    }

    #[test]
    fn migration_status_apply_errors_block_readiness() {
        let m = MirrorMetrics::default();
        m.enqueued.store(3, Ordering::Relaxed);
        m.mirrored.store(2, Ordering::Relaxed);
        m.errors.store(1, Ordering::Relaxed);
        let st = status("mirror:5432", true, &m);
        assert_eq!(st.errors, 1, "apply errors stay visible in the payload");
        assert_eq!(
            st.lag, 1,
            "a failed apply must not cancel itself out of the lag"
        );
        assert!(
            !st.migration_ready,
            "apply errors must block migration_ready"
        );
    }

    #[test]
    fn migration_status_drops_block_readiness() {
        let m = MirrorMetrics::default();
        m.enqueued.store(2, Ordering::Relaxed);
        m.mirrored.store(2, Ordering::Relaxed);
        m.dropped.store(1, Ordering::Relaxed);
        let st = status("mirror:5432", true, &m);
        assert!(
            !st.migration_ready,
            "dropped writes must block migration_ready"
        );
    }

    #[test]
    fn writes_the_mirror_never_saw_block_readiness() {
        let m = MirrorMetrics::default();
        m.unmirrored.store(1, Ordering::Relaxed);
        let st = status("mirror:5432", true, &m);
        assert_eq!((st.unmirrored, st.lag), (1, 0));
        assert!(!st.migration_ready);
    }

    async fn spawn_recording_pg() -> (u16, Arc<Mutex<Vec<String>>>, tokio::task::JoinHandle<()>) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        fn frame(tag: u8, body: &[u8]) -> Vec<u8> {
            let mut out = vec![tag];
            out.extend_from_slice(&((body.len() + 4) as u32).to_be_bytes());
            out.extend_from_slice(body);
            out
        }

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let seen = Arc::new(Mutex::new(Vec::new()));
        let recorded = seen.clone();
        let handle = tokio::spawn(async move {
            while let Ok((mut stream, _)) = listener.accept().await {
                let recorded = recorded.clone();
                tokio::spawn(async move {
                    let len = stream.read_u32().await.ok()? as usize;
                    let mut startup = vec![0u8; len.saturating_sub(4)];
                    stream.read_exact(&mut startup).await.ok()?;
                    stream
                        .write_all(&frame(b'R', &0u32.to_be_bytes()))
                        .await
                        .ok()?;
                    stream.write_all(&frame(b'Z', b"I")).await.ok()?;
                    while let Ok(tag) = stream.read_u8().await {
                        let len = stream.read_u32().await.ok()? as usize;
                        let mut body = vec![0u8; len.saturating_sub(4)];
                        stream.read_exact(&mut body).await.ok()?;
                        match tag {
                            b'X' => return Some(()),
                            b'Q' => {
                                let sql = String::from_utf8_lossy(
                                    body.strip_suffix(b"\0").unwrap_or(&body),
                                )
                                .into_owned();
                                recorded.lock().push(format!("Q:{sql}"));
                                let mut out = frame(b'C', b"OK\0");
                                out.extend(frame(b'Z', b"I"));
                                stream.write_all(&out).await.ok()?;
                            }
                            _ => {}
                        }
                    }
                    Some(())
                });
            }
        });
        (port, seen, handle)
    }

    #[tokio::test]
    async fn committed_tx_extended_and_gateway_writes_mirror_while_rollbacks_are_dropped() {
        let (port, seen, task) = spawn_recording_pg().await;
        let cfg = MirrorConfig {
            enabled: true,
            backend_host: "127.0.0.1".into(),
            backend_port: port,
            backend_user: "postgres".into(),
            sample_rate: 1.0,
            writes_only: true,
            queue_size: 16,
            ..MirrorConfig::default()
        };
        let handle = spawn(cfg);

        // Rolled-back staged transaction must never hit the mirror.
        let mut buf = TxMirrorBuffer::default();
        buf.begin(MirrorOrigin::Simple, handle.flip_epoch());
        buf.push_simple("INSERT INTO rolled_back VALUES (1)");
        buf.rollback();
        assert!(buf.take_committed().is_none());

        // Multi-statement committed transaction (mixed simple + extended param).
        buf.begin(MirrorOrigin::Extended, handle.flip_epoch());
        buf.push_simple("INSERT INTO orders (id) VALUES (1)");
        buf.push(
            "INSERT INTO order_items (order_id, sku) VALUES ($1, $2)",
            vec![Some("1".into()), Some("book".into())],
        );
        let tx = buf.take_committed().unwrap();
        assert!(handle.offer_committed_tx(tx));

        // Direct extended and gateway convenience hooks.
        assert!(handle.offer_extended_write(
            "UPDATE accounts SET balance = $1 WHERE id = $2",
            vec![Some("99".into()), Some("7".into())],
            None,
        ));
        assert!(handle.offer_gateway_write(
            "INSERT INTO api_events (name) VALUES ($1)",
            vec![Some("signup".into())],
            None,
        ));

        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while handle.metrics.mirrored.load(Ordering::Relaxed) < 3 {
            assert!(
                tokio::time::Instant::now() < deadline,
                "mirror worker timed out"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(handle.status().migration_ready);

        let recorded = seen.lock().clone();
        assert!(
            !recorded.iter().any(|s| s.contains("rolled_back")),
            "rolled-back writes must never reach mirror: {recorded:?}"
        );
        assert_eq!(
            recorded,
            vec![
                "Q:BEGIN",
                "Q:INSERT INTO orders (id) VALUES (1)",
                "Q:INSERT INTO order_items (order_id, sku) VALUES ('1', 'book')",
                "Q:COMMIT",
                "Q:UPDATE accounts SET balance = '99' WHERE id = '7'",
                "Q:INSERT INTO api_events (name) VALUES ('signup')",
            ]
        );
        assert_eq!(handle.retained().len(), 3);
        assert!(handle
            .retained()
            .iter()
            .all(|r| r.applied_to_mirror && r.tx.pre_flip));
        task.abort();
    }

    #[tokio::test]
    async fn post_flip_retention_drains_preflip_without_reapplying_postflip_and_supports_rollback()
    {
        let (port, seen, task) = spawn_recording_pg().await;
        let cfg = MirrorConfig {
            enabled: true,
            backend_host: "127.0.0.1".into(),
            backend_port: port,
            backend_user: "postgres".into(),
            sample_rate: 1.0,
            writes_only: true,
            queue_size: 16,
            ..MirrorConfig::default()
        };
        let handle = spawn(cfg);
        handle.set_retention(RetentionConfig {
            window: Duration::from_secs(30),
            max_entries: 4,
        });

        let pre_epoch = handle.flip_epoch();
        assert!(!handle.is_flipped());
        let flip_epoch = handle.mark_flipped();
        assert!(handle.is_flipped());
        assert_eq!(flip_epoch, pre_epoch + 1);

        // Pre-flip in-flight transaction finishing AFTER the flip still drains.
        let mut inflight = TxMirrorBuffer::default();
        inflight.begin(MirrorOrigin::Simple, pre_epoch);
        inflight.push_simple("INSERT INTO t VALUES ('pre_flip_inflight')");
        assert!(handle.offer_committed_tx(inflight.take_committed().unwrap()));

        // Post-flip writes executed on promoted target are retained ONLY, never
        // re-applied to the mirror worker (zero duplicate execution).
        assert!(!handle.offer_gateway_write(
            "INSERT INTO t VALUES ($1)",
            vec![Some("post_flip_gw".into())],
            Some(flip_epoch),
        ));
        handle.offer("INSERT INTO t VALUES ('post_flip_simple')", true);
        assert_eq!(handle.metrics.enqueued.load(Ordering::Relaxed), 1);
        assert_eq!(handle.metrics.post_flip_retained.load(Ordering::Relaxed), 2);

        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while handle.metrics.mirrored.load(Ordering::Relaxed) < 1 {
            assert!(
                tokio::time::Instant::now() < deadline,
                "pre-flip drain timed out"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(
            seen.lock().clone(),
            vec!["Q:INSERT INTO t VALUES ('pre_flip_inflight')"]
        );

        // Rollback clears `flipped` and returns the post-flip delta intact.
        let delta = handle.rollback_flip();
        assert!(!handle.is_flipped());
        assert_eq!(delta.len(), 2);
        assert!(delta.iter().all(|r| !r.tx.pre_flip && !r.applied_to_mirror));

        // Retention cap evicts oldest entries cleanly.
        for i in 0..5 {
            handle.mark_flipped();
            let ep = handle.flip_epoch();
            let _ = handle.offer_gateway_write(
                "INSERT INTO t VALUES ($1)",
                vec![Some(format!("x{i}"))],
                Some(ep),
            );
        }
        assert_eq!(handle.retained().len(), 4);
        task.abort();
    }
}
