//! Transaction Journal - TR (Transaction Replay)
//!
//! Logs all statements within a transaction for replay after failover.
//! Enables Oracle-grade TAF+TAC merged functionality.

use super::{NodeId, ProxyError, Result};
use crate::protocol::starts_with_ci;
use crate::tenant_slots::TenantJournalBudget;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use tokio::sync::RwLock;
use uuid::Uuid;

/// Journal entry for a single statement
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JournalEntry {
    /// Entry sequence number
    pub sequence: u64,
    /// SQL statement text
    pub statement: String,
    /// Bound parameters
    pub parameters: Vec<JournalValue>,
    /// Parameter type OIDs the client declared in its `Parse` (`0` = let the
    /// backend infer). Empty for the simple protocol or an undeclared `Parse`.
    #[serde(default)]
    pub param_types: Vec<u32>,
    /// Result checksum (for verification after replay)
    pub result_checksum: Option<u64>,
    /// Number of rows affected
    pub rows_affected: Option<u64>,
    /// Timestamp
    pub timestamp: chrono::DateTime<chrono::Utc>,
    /// Statement type
    pub statement_type: StatementType,
    /// Execution duration (ms)
    pub duration_ms: u64,
    /// The backend's own verdict on this statement as the proxy relayed it
    /// (TR-07). Library callers that log without observing a response leave
    /// it `Unobserved`.
    #[serde(default)]
    pub outcome: StatementOutcome,
    /// Which wire protocol carried the statement.
    #[serde(default)]
    pub protocol: WireProtocol,
}

/// Serializable parameter value.
///
/// The capture path (TR-07) records extended-protocol `Bind` values
/// byte-for-byte: `Text` for a text-format value that is valid UTF-8,
/// `TextRaw` for a text-format value that is not, `Binary` for a
/// binary-format value. Replay sends each back in the same format, so arrays,
/// binary-encoded types and anything else the client bound reproduce exactly.
/// The typed variants (`Bool`/`Int64`/`Float64`/`Bytes`/`Array`) remain for
/// library callers that journal already-decoded values.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum JournalValue {
    Null,
    Bool(bool),
    Int64(i64),
    Float64(f64),
    Text(String),
    Bytes(Vec<u8>),
    Array(Vec<JournalValue>),
    /// Text-format (`0`) parameter bytes that were not valid UTF-8.
    TextRaw(Vec<u8>),
    /// Binary-format (`1`) parameter bytes, verbatim.
    Binary(Vec<u8>),
}

/// Backend outcome of one journaled statement, as observed by the proxy.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum StatementOutcome {
    /// No response was observed (library-recorded entry).
    #[default]
    Unobserved,
    /// The backend answered `CommandComplete` with this tag.
    Succeeded { tag: String },
    /// The backend answered `ErrorResponse`. Boxed so the enum (and every
    /// `JournalEntry`) stays small on the paths that move and drop entries.
    Failed(Box<StatementFailure>),
}

/// The `ErrorResponse` behind `StatementOutcome::Failed`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct StatementFailure {
    pub sqlstate: String,
    pub message: String,
}

impl StatementOutcome {
    /// Rows affected as parsed from the command tag (`INSERT 0 5` → 5,
    /// `UPDATE 3` → 3); `None` when unobserved, failed or tag-less.
    pub fn rows_affected(&self) -> Option<u64> {
        match self {
            StatementOutcome::Succeeded { tag } => {
                tag.rsplit(' ').next().and_then(|n| n.parse::<u64>().ok())
            }
            _ => None,
        }
    }
}

/// Which PostgreSQL wire protocol carried a statement.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum WireProtocol {
    /// `Query` message (simple protocol); the text may hold several statements.
    #[default]
    Simple,
    /// `Parse`/`Bind`/`Execute` (extended protocol); one statement per entry.
    Extended,
}

/// Empty map backing default / empty [`SessionSettings`] without allocating.
static EMPTY_SESSION_SETTINGS: BTreeMap<String, String> = BTreeMap::new();

/// Shared session-settings map attached to [`SourceIdentity`].
///
/// Backed by `Option<Arc<BTreeMap<String, String>>>` so cloning a session's
/// source identity on every `BEGIN` or auto-commit transaction increments a
/// reference count instead of deep-cloning the map and strings into every
/// retained commit record. Serializes identically to `BTreeMap<String, String>`.
#[derive(Clone, Default)]
pub struct SessionSettings(Option<Arc<BTreeMap<String, String>>>);

impl SessionSettings {
    /// Create an empty session-settings map without allocating.
    pub fn new() -> Self {
        Self(None)
    }

    /// Borrow the underlying map.
    #[inline]
    pub fn as_map(&self) -> &BTreeMap<String, String> {
        self.0.as_deref().unwrap_or(&EMPTY_SESSION_SETTINGS)
    }
}

impl std::fmt::Debug for SessionSettings {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Debug::fmt(self.as_map(), f)
    }
}

impl std::ops::Deref for SessionSettings {
    type Target = BTreeMap<String, String>;

    #[inline]
    fn deref(&self) -> &Self::Target {
        self.as_map()
    }
}

impl PartialEq for SessionSettings {
    fn eq(&self, other: &Self) -> bool {
        self.as_map() == other.as_map()
    }
}

impl Eq for SessionSettings {}

impl PartialEq<BTreeMap<String, String>> for SessionSettings {
    fn eq(&self, other: &BTreeMap<String, String>) -> bool {
        self.as_map() == other
    }
}

impl PartialEq<SessionSettings> for BTreeMap<String, String> {
    fn eq(&self, other: &SessionSettings) -> bool {
        self == other.as_map()
    }
}

impl From<BTreeMap<String, String>> for SessionSettings {
    fn from(map: BTreeMap<String, String>) -> Self {
        if map.is_empty() {
            Self(None)
        } else {
            Self(Some(Arc::new(map)))
        }
    }
}

impl<'a> IntoIterator for &'a SessionSettings {
    type Item = (&'a String, &'a String);
    type IntoIter = std::collections::btree_map::Iter<'a, String, String>;

    fn into_iter(self) -> Self::IntoIter {
        self.as_map().iter()
    }
}

impl Serialize for SessionSettings {
    fn serialize<S: serde::Serializer>(
        &self,
        serializer: S,
    ) -> std::result::Result<S::Ok, S::Error> {
        self.as_map().serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for SessionSettings {
    fn deserialize<D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> std::result::Result<Self, D::Error> {
        BTreeMap::<String, String>::deserialize(deserializer).map(Self::from)
    }
}

/// Where a journaled transaction came from (TR-07 source identity).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SourceIdentity {
    /// Client socket address as accepted by the proxy.
    pub client_addr: String,
    /// Startup-packet user.
    pub user: String,
    /// Startup-packet database.
    pub database: String,
    /// Backend node (`host:port`) that executed the transaction.
    pub backend: String,
    /// Tenant id when multi-tenancy assigned one to the session.
    pub tenant: Option<String>,
    /// Session settings (GUCs such as `search_path`, `TimeZone`,
    /// `standard_conforming_strings`) active when the transaction ran.
    /// Persisted in `HJ03` segment records (`HJ02` decodes with an empty map).
    #[serde(default)]
    pub session_settings: SessionSettings,
}

impl SourceIdentity {
    /// Attach session settings metadata to this source identity.
    pub fn with_session_settings(mut self, settings: impl Into<SessionSettings>) -> Self {
        self.session_settings = settings.into();
        self
    }
}

/// Kind of visible gap in durable or in-memory journal history.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum GapKind {
    /// Newest segment ended in a torn/truncated record.
    TornTail,
    /// Segment contained a corrupt record (bad magic, length, CRC, or decode error).
    CorruptRecord,
    /// One or more committed records were dropped because the writer queue was full.
    QueueDropped,
    /// A committed record could not be written to disk after leaving the queue.
    WriteLost,
    /// A journaled write's backend outcome could not be observed.
    UnknownOutcome,
}

/// Explicit visible record representing lost, torn, or unknown journal history.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct JournalGap {
    pub kind: GapKind,
    pub recorded_at: DateTime<Utc>,
    /// Highest known commit sequence immediately before this gap (`0` if unknown/earliest).
    pub after_commit_seq: u64,
    /// Segment filename where the tear/corruption occurred, when applicable.
    pub segment: Option<String>,
    /// Byte offset where the segment tear/corruption began.
    pub offset: Option<u64>,
    /// Bytes truncated or ignored after `offset`.
    pub lost_bytes: Option<u64>,
    /// Number of affected transactions/records (best known lower bound, >= 1).
    pub count: u64,
    /// Human-readable cause for operators and replay refusals.
    pub detail: String,
}

/// Statement type classification
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum StatementType {
    /// SELECT query
    Select,
    /// INSERT statement
    Insert,
    /// UPDATE statement
    Update,
    /// DELETE statement
    Delete,
    /// DDL (CREATE, ALTER, DROP)
    Ddl,
    /// Transaction control (BEGIN, COMMIT, ROLLBACK)
    Transaction,
    /// SET statement
    Set,
    /// Other/unknown
    Other,
}

impl StatementType {
    /// Determine statement type from SQL.
    ///
    /// Runs on every journaled statement, so it must not allocate: the
    /// prefix tests are ASCII case-insensitive comparisons on the trimmed
    /// input instead of an uppercased copy. Keyword semantics are unchanged
    /// (bare prefix match, no word boundary), matching the original
    /// `to_uppercase().starts_with(..)` classification.
    pub fn from_sql(sql: &str) -> Self {
        let s = sql.trim_start();
        let Some(&first) = s.as_bytes().first() else {
            return StatementType::Other;
        };
        match first & !0x20 {
            b'S' if starts_with_ci(s, "SELECT") => StatementType::Select,
            b'S' if starts_with_ci(s, "SAVEPOINT") => StatementType::Transaction,
            b'S' if starts_with_ci(s, "SET") => StatementType::Set,
            b'I' if starts_with_ci(s, "INSERT") => StatementType::Insert,
            b'U' if starts_with_ci(s, "UPDATE") => StatementType::Update,
            b'D' if starts_with_ci(s, "DELETE") => StatementType::Delete,
            b'D' if starts_with_ci(s, "DROP") => StatementType::Ddl,
            b'C' if starts_with_ci(s, "CREATE") => StatementType::Ddl,
            b'C' if starts_with_ci(s, "COMMIT") => StatementType::Transaction,
            b'A' if starts_with_ci(s, "ALTER") => StatementType::Ddl,
            b'B' if starts_with_ci(s, "BEGIN") => StatementType::Transaction,
            b'R' if starts_with_ci(s, "ROLLBACK") => StatementType::Transaction,
            _ => StatementType::Other,
        }
    }

    /// Is this a read-only statement?
    pub fn is_read_only(&self) -> bool {
        matches!(self, StatementType::Select)
    }

    /// Is this a mutating statement?
    pub fn is_mutation(&self) -> bool {
        matches!(
            self,
            StatementType::Insert
                | StatementType::Update
                | StatementType::Delete
                | StatementType::Ddl
        )
    }
}

/// Transaction journal for a single transaction
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TransactionJournalEntry {
    /// Transaction ID
    pub tx_id: Uuid,
    /// Session ID
    pub session_id: Uuid,
    /// Node where transaction started
    pub node_id: NodeId,
    /// Transaction start time
    pub started_at: chrono::DateTime<chrono::Utc>,
    /// Start LSN (for WAL synchronization)
    pub start_lsn: u64,
    /// Journal entries
    pub entries: Vec<JournalEntry>,
    /// Current sequence
    pub current_sequence: u64,
    /// Is transaction active
    pub active: bool,
    /// Has mutations
    pub has_mutations: bool,
    /// Savepoints
    pub savepoints: Vec<Savepoint>,
    /// Source identity (client, user, database, backend, tenant).
    #[serde(default)]
    pub source: SourceIdentity,
    /// Global commit order assigned by the journal when the backend reported
    /// the commit (TR-07). `None` while the transaction is active. The order is
    /// the order in which this proxy observed the commit responses — a total
    /// order over everything that went through this proxy, not the backend's
    /// WAL order for commits that raced on different sessions.
    #[serde(default)]
    pub commit_seq: Option<u64>,
    /// When the commit was observed.
    #[serde(default)]
    pub committed_at: Option<chrono::DateTime<chrono::Utc>>,
    /// The backend's command tag that closed the transaction (`COMMIT`, or
    /// the tag of the last statement of an implicit/auto-commit transaction).
    /// `Cow` so the common `COMMIT` costs no allocation per commit.
    #[serde(default)]
    pub commit_tag: Option<std::borrow::Cow<'static, str>>,
    /// Set when some effect of this transaction could not be captured (a
    /// `COPY ... FROM STDIN`, a statement over `journal.max_statement_bytes`,
    /// a per-journal cap). Committed-history replay refuses such a
    /// transaction instead of applying it partially.
    #[serde(default)]
    pub incomplete_reason: Option<String>,
    /// Runtime-only tenant charge follows the transaction from active capture
    /// into committed retention and is released by rollback, eviction, or
    /// the last read handle. It is deliberately absent from durable encoding.
    #[serde(skip)]
    pub(crate) tenant_journal_charge: Option<Arc<crate::tenant_slots::TenantJournalCharge>>,
    /// [`Self::total_size`] of the first `sized_entries` entries, so the
    /// size cap checked before every appended statement measures only what
    /// was appended since the last check instead of walking the whole
    /// journal again (a long transaction was quadratic). See
    /// [`Self::tracked_size`]. Not encoded: a decoded journal starts at zero
    /// and is measured on its first append.
    #[serde(skip)]
    sized_entries: usize,
    #[serde(skip)]
    sized_bytes: usize,
}

/// Savepoint information
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Savepoint {
    /// Savepoint name
    pub name: String,
    /// Sequence at savepoint
    pub sequence: u64,
    /// Created timestamp
    pub created_at: chrono::DateTime<chrono::Utc>,
}

impl TransactionJournalEntry {
    /// Conservative, deterministic estimate of memory retained by this
    /// recovery record. Payload bytes are exact; metadata uses fixed overheads
    /// so the result is stable across allocator implementations. This is a
    /// budget accounting measure, not an RSS estimate.
    pub fn retained_size_bytes(&self) -> usize {
        const TX_OVERHEAD: usize = 512;
        const SAVEPOINT_OVERHEAD: usize = 64;

        let mut total = TX_OVERHEAD;
        total = total.saturating_add(self.source.client_addr.len());
        total = total.saturating_add(self.source.user.len());
        total = total.saturating_add(self.source.database.len());
        total = total.saturating_add(self.source.backend.len());
        if let Some(tenant) = &self.source.tenant {
            total = total.saturating_add(tenant.len());
        }
        for (k, v) in &self.source.session_settings {
            total = total.saturating_add(k.len()).saturating_add(v.len());
        }
        total = total.saturating_add(self.commit_tag.as_ref().map_or(0, |tag| tag.len()));
        total = total.saturating_add(
            self.incomplete_reason
                .as_ref()
                .map_or(0, |reason| reason.len()),
        );
        total = total.saturating_add(self.entries.iter().fold(0usize, |sum, entry| {
            sum.saturating_add(entry.retained_size_bytes())
        }));
        total.saturating_add(
            self.savepoints
                .len()
                .saturating_mul(SAVEPOINT_OVERHEAD)
                .saturating_add(
                    self.savepoints
                        .iter()
                        .fold(0usize, |sum, sp| sum.saturating_add(sp.name.len())),
                ),
        )
    }

    /// Create a new transaction journal entry
    pub fn new(tx_id: Uuid, session_id: Uuid, node_id: NodeId, start_lsn: u64) -> Self {
        Self {
            tx_id,
            session_id,
            node_id,
            started_at: chrono::Utc::now(),
            start_lsn,
            entries: Vec::new(),
            current_sequence: 0,
            active: true,
            has_mutations: false,
            savepoints: Vec::new(),
            source: SourceIdentity::default(),
            commit_seq: None,
            committed_at: None,
            commit_tag: None,
            incomplete_reason: None,
            tenant_journal_charge: None,
            sized_entries: 0,
            sized_bytes: 0,
        }
    }

    /// Resize the transaction's shared tenant reservation to `retained`
    /// bytes. A failed growth leaves the prior charge intact.
    fn settle_tenant_journal_size(
        &mut self,
        retained: usize,
        budget: &Arc<TenantJournalBudget>,
    ) -> bool {
        if let Some(charge) = &self.tenant_journal_charge {
            charge.settle(retained)
        } else if let Some(charge) = budget.try_reserve(retained) {
            self.tenant_journal_charge = Some(Arc::new(charge));
            true
        } else {
            false
        }
    }

    /// Attach the source identity.
    pub fn with_source(mut self, source: SourceIdentity) -> Self {
        self.source = source;
        self
    }

    /// Mark the transaction as not fully captured (first reason wins).
    pub fn mark_incomplete(&mut self, reason: impl Into<String>) {
        if self.incomplete_reason.is_none() {
            self.incomplete_reason = Some(reason.into());
        }
    }

    /// Add an entry to the journal
    pub fn add_entry(&mut self, entry: JournalEntry) {
        if entry.statement_type.is_mutation() {
            self.has_mutations = true;
        }
        self.current_sequence = entry.sequence;
        if self.sized_entries > self.entries.len() {
            // Entries the running size counted were removed from the public
            // `entries` directly: this append must not stand in for them.
            self.forget_size();
        }
        self.entries.push(entry);
    }

    /// Drop every captured entry (the journal keeps its identity).
    pub(crate) fn clear_entries(&mut self) {
        self.entries.clear();
        self.forget_size();
    }

    fn forget_size(&mut self) {
        self.sized_entries = 0;
        self.sized_bytes = 0;
    }

    /// [`Self::total_size`] for the append path, which checks the size cap
    /// before every statement: the running size plus the entries appended
    /// since it was taken, so a transaction of `n` statements measures each
    /// entry once instead of `n` times. Whatever removes entries
    /// ([`Self::rollback_to_savepoint`], [`Self::clear_entries`], a shorter
    /// `entries`) starts the count over. Code that rewrites counted entries
    /// in place through the public `entries` is not seen; `total_size` always
    /// walks and stays exact.
    pub(crate) fn tracked_size(&mut self) -> usize {
        if self.sized_entries > self.entries.len() {
            self.forget_size();
        }
        for entry in &self.entries[self.sized_entries..] {
            self.sized_bytes += entry.payload_size();
        }
        self.sized_entries = self.entries.len();
        self.sized_bytes
    }

    /// Create a savepoint
    pub fn create_savepoint(&mut self, name: String) {
        self.savepoints.push(Savepoint {
            name,
            sequence: self.current_sequence,
            created_at: chrono::Utc::now(),
        });
    }

    /// Rollback to savepoint: the newest one of that name, as in PostgreSQL.
    pub fn rollback_to_savepoint(&mut self, name: &str) -> Option<u64> {
        if let Some(idx) = self.savepoints.iter().rposition(|s| s.name == name) {
            let savepoint = &self.savepoints[idx];
            let sequence = savepoint.sequence;

            // Truncate entries after savepoint
            self.entries.retain(|e| e.sequence <= sequence);
            self.forget_size();

            // Remove later savepoints
            self.savepoints.truncate(idx + 1);

            Some(sequence)
        } else {
            None
        }
    }

    /// Get entries for replay
    pub fn entries_for_replay(&self) -> Vec<&JournalEntry> {
        self.entries.iter().collect()
    }

    /// Get only mutation entries
    pub fn mutation_entries(&self) -> Vec<&JournalEntry> {
        self.entries
            .iter()
            .filter(|e| e.statement_type.is_mutation())
            .collect()
    }

    /// Calculate total size of journal
    ///
    /// One flat walk on the path the capture produces (no array parameter):
    /// nothing in it calls out, so it keeps its sum in registers wherever it
    /// is inlined. An array parameter restarts the sum out of line in
    /// [`Self::total_size_nested`].
    #[inline]
    pub fn total_size(&self) -> usize {
        let mut total = 0usize;
        let mut nested = false;
        for entry in &self.entries {
            total += entry.statement.len();
            for parameter in &entry.parameters {
                total += match parameter {
                    JournalValue::Null | JournalValue::Bool(_) => 1,
                    JournalValue::Int64(_) | JournalValue::Float64(_) => 8,
                    JournalValue::Text(text) => text.len(),
                    JournalValue::Bytes(bytes)
                    | JournalValue::TextRaw(bytes)
                    | JournalValue::Binary(bytes) => bytes.len(),
                    JournalValue::Array(_) => {
                        nested = true;
                        0
                    }
                };
            }
        }
        if nested {
            return self.total_size_nested();
        }
        total
    }

    /// [`Self::total_size`] of a journal holding array parameters.
    #[cold]
    #[inline(never)]
    fn total_size_nested(&self) -> usize {
        self.entries.iter().map(JournalEntry::payload_size).sum()
    }
}

impl JournalEntry {
    /// What this entry adds to [`TransactionJournalEntry::total_size`].
    #[inline]
    fn payload_size(&self) -> usize {
        self.statement.len() + estimate_params_size(&self.parameters)
    }

    /// Deterministic retained-size estimate for one journal entry.
    pub(crate) fn retained_size_bytes(&self) -> usize {
        const ENTRY_OVERHEAD: usize = 256;
        let mut total = ENTRY_OVERHEAD.saturating_add(self.statement.len());
        total = total.saturating_add(self.param_types.len().saturating_mul(4));
        for parameter in &self.parameters {
            total = total.saturating_add(parameter.retained_size_bytes());
        }
        total.saturating_add(match &self.outcome {
            StatementOutcome::Unobserved => 0,
            StatementOutcome::Succeeded { tag } => tag.len(),
            StatementOutcome::Failed(failure) => {
                failure.sqlstate.len().saturating_add(failure.message.len())
            }
        })
    }
}

impl JournalValue {
    /// Conservative deterministic size used by tenant recovery-journal
    /// accounting. Every recursively retained value includes fixed metadata.
    fn retained_size_bytes(&self) -> usize {
        const VALUE_OVERHEAD: usize = 32;
        VALUE_OVERHEAD.saturating_add(match self {
            JournalValue::Null => 0,
            JournalValue::Bool(_) => 1,
            JournalValue::Int64(_) | JournalValue::Float64(_) => 8,
            JournalValue::Text(text) => text.len(),
            JournalValue::Bytes(bytes)
            | JournalValue::TextRaw(bytes)
            | JournalValue::Binary(bytes) => bytes.len(),
            JournalValue::Array(values) => values.iter().fold(0usize, |sum, value| {
                sum.saturating_add(value.retained_size_bytes())
            }),
        })
    }
}

/// The size walk of [`TransactionJournalEntry::total_size`], run for every
/// journaled statement. Scalar and byte parameters are sized in the caller's
/// loop; only an array, which the capture path never produces, leaves it.
/// Sharing one recursive body for both made the common walk depend on how
/// that body happened to be inlined.
#[inline]
fn estimate_params_size(params: &[JournalValue]) -> usize {
    params.iter().map(param_size).sum()
}

#[inline(always)]
fn param_size(param: &JournalValue) -> usize {
    match param {
        JournalValue::Null | JournalValue::Bool(_) => 1,
        JournalValue::Int64(_) | JournalValue::Float64(_) => 8,
        JournalValue::Text(s) => s.len(),
        JournalValue::Bytes(b) | JournalValue::TextRaw(b) | JournalValue::Binary(b) => b.len(),
        JournalValue::Array(values) => array_size(values),
    }
}

#[inline(never)]
fn array_size(values: &[JournalValue]) -> usize {
    values.iter().map(param_size).sum()
}

/// Everything `TransactionJournal::log_entry` needs to append one statement.
#[derive(Debug, Clone, PartialEq)]
pub struct NewEntry {
    pub statement: String,
    pub parameters: Vec<JournalValue>,
    pub param_types: Vec<u32>,
    pub result_checksum: Option<u64>,
    pub rows_affected: Option<u64>,
    pub duration_ms: u64,
    pub outcome: StatementOutcome,
    pub protocol: WireProtocol,
}

impl NewEntry {
    /// Deterministic size of the journal entry this value will materialize.
    pub(crate) fn retained_size_bytes(&self) -> usize {
        const ENTRY_OVERHEAD: usize = 256;
        let mut total = ENTRY_OVERHEAD.saturating_add(self.statement.len());
        total = total.saturating_add(self.param_types.len().saturating_mul(4));
        for parameter in &self.parameters {
            total = total.saturating_add(parameter.retained_size_bytes());
        }
        total.saturating_add(match &self.outcome {
            StatementOutcome::Unobserved => 0,
            StatementOutcome::Succeeded { tag } => tag.len(),
            StatementOutcome::Failed(failure) => {
                failure.sqlstate.len().saturating_add(failure.message.len())
            }
        })
    }

    /// Materialize the entry with its sequence number and a timestamp of now.
    pub fn into_journal_entry(self, sequence: u64) -> JournalEntry {
        JournalEntry {
            sequence,
            statement_type: StatementType::from_sql(&self.statement),
            statement: self.statement,
            parameters: self.parameters,
            param_types: self.param_types,
            result_checksum: self.result_checksum,
            rows_affected: self.rows_affected,
            timestamp: chrono::Utc::now(),
            duration_ms: self.duration_ms,
            outcome: self.outcome,
            protocol: self.protocol,
        }
    }
}

/// Where committed transactions go once the journal has ordered them (TR-07).
///
/// The in-memory committed store is always kept; a sink additionally receives
/// every committed transaction, e.g. the segmented on-disk journal. `append`
/// must not block the caller: it returns `false` when it could not accept the
/// record (queue full, writer gone), and the journal counts that as a dropped
/// record so `coverage` can report the gap honestly.
pub trait JournalSink: Send + Sync {
    /// Hand one committed transaction to the sink.
    fn append(&self, tx: &Arc<TransactionJournalEntry>) -> bool;
    /// Whether records this sink accepted survive a process restart.
    fn durable(&self) -> bool;
    /// Block until every record accepted so far is written out under the
    /// sink's sync policy. Called once at shutdown; a sink that keeps no
    /// buffered state has nothing to do.
    fn flush(&self) {}
    /// Flush all accepted records and release any exclusive directory owner
    /// lock so a successor process (for example during a `SIGUSR2` binary
    /// handoff) can take over the directory cleanly. Further appends after
    /// `release` are rejected by locking sinks.
    fn release(&self) {
        self.flush();
    }
    /// Records accepted by `append` that could not be written afterwards.
    fn lost(&self) -> u64 {
        0
    }
}

/// Committed transactions that are not in memory: the range of their commit
/// sequences and of their commit times. One range stands for all of them, so
/// it may also span transactions that are still there.
#[derive(Debug, Clone)]
struct Missing {
    first_seq: u64,
    last_seq: u64,
    from: DateTime<Utc>,
    to: DateTime<Utc>,
}

impl Missing {
    /// Add `other` to the range in `slot`.
    fn widen(slot: &mut Option<Self>, other: Self) {
        match slot {
            Some(range) => {
                range.first_seq = range.first_seq.min(other.first_seq);
                range.last_seq = range.last_seq.max(other.last_seq);
                range.from = range.from.min(other.from);
                range.to = range.to.max(other.to);
            }
            None => *slot = Some(other),
        }
    }

    /// Add one committed transaction to the range in `slot`.
    fn add(slot: &mut Option<Self>, tx: &TransactionJournalEntry) {
        if let (Some(seq), Some(at)) = (tx.commit_seq, tx.committed_at) {
            Self::widen(
                slot,
                Missing {
                    first_seq: seq,
                    last_seq: seq,
                    from: at,
                    to: at,
                },
            );
        }
    }

    /// Whether a replay of `from..=to` past `after` may need one of them.
    fn concerns(&self, from: DateTime<Utc>, to: DateTime<Utc>, after: u64) -> bool {
        self.last_seq > after && self.from <= to && self.to >= from
    }
}

impl std::fmt::Display for Missing {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "commit sequences {} to {}, committed ",
            self.first_seq, self.last_seq
        )?;
        if self.from > DateTime::<Utc>::MIN_UTC {
            write!(f, "from {} ", self.from.to_rfc3339())?;
        }
        write!(f, "up to {}", self.to.to_rfc3339())
    }
}

/// Committed transactions in commit order, bounded by count and bytes.
///
/// Kept behind its own short `parking_lot::Mutex` on `TransactionJournal`,
/// separate from the async lock over the *active* journals: an auto-commit
/// write (the data path's common case) then never touches the async lock at
/// all, and an explicit commit holds it only for the `take`. The critical
/// section here is a `VecDeque` push plus bounded eviction (no allocation,
/// no I/O), so contention never parks a task — which is what made the async
/// lock a convoy under concurrent writers (P-01, 2026-09-21).
#[derive(Debug, Default)]
struct CommittedStore {
    /// `(transaction, its byte size)` — the size is computed once at push so
    /// eviction never re-walks entries.
    txs: VecDeque<(Arc<TransactionJournalEntry>, usize)>,
    bytes: usize,
    entries: usize,
    /// Commit sequences of the retained transactions that are charged to a
    /// tenant's journal budget, oldest first, per tenant. Only configured
    /// tenants have a budget, so the map stays small.
    charged: HashMap<String, VecDeque<u64>>,
    /// The start of the history: evicted past the caps, or already gone when
    /// the journal was recovered.
    evicted: Option<Missing>,
    /// History missing elsewhere: evicted for its tenant's budget, too large
    /// for it, or lost on its way to disk.
    gap: Option<Missing>,
    /// Explicit visible gap records retained for diagnostics (bounded ring).
    gaps: VecDeque<JournalGap>,
    /// Total gap records observed (including any rotated out of `gaps`).
    gaps_total: u64,
}

/// Whether `budget` has room for `bytes` more.
fn has_room(budget: &TenantJournalBudget, bytes: usize) -> bool {
    let limit = budget.limit();
    limit == 0 || budget.used().saturating_add(bytes) <= limit
}

/// The tenant and commit sequence of a transaction charged to a tenant.
fn charged_to(tx: &TransactionJournalEntry) -> Option<(&str, u64)> {
    tx.tenant_journal_charge.as_ref()?;
    Some((tx.source.tenant.as_deref()?, tx.commit_seq?))
}

impl CommittedStore {
    /// Push one committed transaction and evict the oldest past the caps.
    /// The evicted transactions are returned (no allocation for the usual
    /// single eviction) so the caller drops them after releasing the lock.
    fn push(
        &mut self,
        tx: Arc<TransactionJournalEntry>,
        size: usize,
        max_count: usize,
        max_bytes: usize,
    ) -> Evicted {
        self.bytes += size;
        self.entries += tx.entries.len();
        if let Some((tenant, seq)) = charged_to(&tx) {
            match self.charged.get_mut(tenant) {
                Some(seqs) => seqs.push_back(seq),
                None => {
                    self.charged
                        .insert(tenant.to_string(), VecDeque::from([seq]));
                }
            }
        }
        self.txs.push_back((tx, size));
        let mut evicted = Evicted::default();
        while self.txs.len() > max_count.max(1) || (self.bytes > max_bytes && self.txs.len() > 1) {
            match self.txs.pop_front() {
                Some((old, size)) => {
                    self.bytes = self.bytes.saturating_sub(size);
                    self.entries = self.entries.saturating_sub(old.entries.len());
                    if let Some((tenant, seq)) = charged_to(&old) {
                        if let Some(seqs) = self.charged.get_mut(tenant) {
                            // The oldest of all is its tenant's oldest.
                            if seqs.front() == Some(&seq) {
                                seqs.pop_front();
                            }
                        }
                    }
                    Missing::add(&mut self.evicted, &old);
                    evicted.push(old);
                }
                None => break,
            }
        }
        evicted
    }

    /// Take the oldest transaction charged to `tenant` out of memory and give
    /// its bytes back to the budget at once, as the caps above do: a writer
    /// queue or a running replay may hold the record a little longer.
    fn evict_oldest_of(&mut self, tenant: &str) -> Option<Arc<TransactionJournalEntry>> {
        let seq = self.charged.get_mut(tenant)?.pop_front()?;
        let first = self
            .txs
            .partition_point(|(tx, _)| tx.commit_seq < Some(seq));
        // Processes that shared a journal directory may have used one number
        // for two transactions.
        let at = (first..self.txs.len())
            .take_while(|&i| self.txs[i].0.commit_seq == Some(seq))
            .find(|&i| charged_to(&self.txs[i].0) == Some((tenant, seq)))?;
        let (tx, size) = self.txs.remove(at)?;
        self.bytes = self.bytes.saturating_sub(size);
        self.entries = self.entries.saturating_sub(tx.entries.len());
        if let Some(charge) = &tx.tenant_journal_charge {
            charge.settle(0);
        }
        Missing::add(&mut self.gap, &tx);
        Some(tx)
    }

    /// Note, and report, what recovered history (sorted by `commit_seq`)
    /// lacks: its start, and every number that is absent or was used twice.
    fn note_missing(&mut self, txs: &[TransactionJournalEntry]) {
        let (mut absent, mut used_again) = (0u64, 0u64);
        let mut numbered = txs
            .iter()
            .filter_map(|tx| Some((tx.commit_seq?, tx.committed_at?)));
        let Some((mut last, mut last_at)) = numbered.next() else {
            return;
        };
        if last > 1 {
            Missing::widen(
                &mut self.evicted,
                Missing {
                    first_seq: 1,
                    last_seq: last - 1,
                    from: DateTime::<Utc>::MIN_UTC,
                    to: last_at,
                },
            );
        }
        for (seq, at) in numbered {
            if seq != last + 1 {
                if seq == last {
                    used_again += 1;
                } else {
                    absent += seq - last - 1;
                }
                // The neighbours' times bound the time of what is absent.
                Missing::widen(
                    &mut self.gap,
                    Missing {
                        first_seq: seq.min(last + 1),
                        last_seq: last.max(seq.saturating_sub(1)),
                        from: last_at.min(at),
                        to: last_at.max(at),
                    },
                );
            }
            (last, last_at) = (seq, at);
        }
        if let Some(gap) = &self.gap {
            tracing::warn!(
                absent,
                used_again,
                %gap,
                "recovered journal history has absent or reused commit numbers; \
                 committed-history replay refuses windows that contain them"
            );
        }
    }

    fn iter(&self) -> impl Iterator<Item = &Arc<TransactionJournalEntry>> {
        self.txs.iter().map(|(t, _)| t)
    }
}

/// Fast unique transaction id for the auto-commit data path.
///
/// The data path journals every write as its own single-statement
/// transaction, so `Uuid::new_v4()` used to draw from the OS RNG once per
/// write. The id is never persisted, serialized, or put on the wire: it is
/// only a `HashMap` key plus a value formatted into log lines and replay
/// error strings (`failover_replay.rs`, `replay/mod.rs`, admin
/// `/api/replay`). The *type* and the rendered format therefore stay a
/// v4-shaped `Uuid`, but the entropy source does not need to be the OS RNG
/// on every call: we draw one random v4 UUID per process and stamp a
/// monotonic counter into its low 64 bits, restoring the RFC 4122 variant
/// bits (the version nibble lives in the high half and is preserved). A
/// collision needs either 2^62 ids inside one process or a repeat of the
/// per-process 60-bit random base.
pub fn next_auto_commit_tx_id() -> Uuid {
    static BASE: OnceLock<u128> = OnceLock::new();
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let base = *BASE.get_or_init(|| Uuid::new_v4().as_u128());
    let n = COUNTER.fetch_add(1, Ordering::Relaxed);
    // RFC 4122 variant is the top two bits of the low half.
    let low = (n & 0x3fff_ffff_ffff_ffff) | 0x8000_0000_0000_0000;
    Uuid::from_u128((base & (u128::MAX << 64)) | low as u128)
}

/// Insertion-ordered store of transaction journals.
///
/// The auto-commit data path hits the global `max_journals` cap constantly,
/// so eviction runs on the write hot path. A bare `HashMap` forced an
/// O(n log n) sort of every retained journal to find the oldest ones; the
/// `order` index makes eviction O(k log n) in the number actually removed.
/// Insertion order is the eviction order, which matches `started_at` order
/// (the journal is built immediately before the lock is taken).
#[derive(Debug, Default)]
struct JournalStore {
    /// tx_id -> (insertion sequence, journal)
    entries: HashMap<Uuid, (u64, TransactionJournalEntry)>,
    /// insertion sequence -> tx_id, iterated oldest-first for eviction
    order: BTreeMap<u64, Uuid>,
    /// Next insertion sequence to hand out.
    next_seq: u64,
}

impl JournalStore {
    /// Insert (or replace) a journal, returning a mutable handle to it.
    fn insert(
        &mut self,
        tx_id: Uuid,
        journal: TransactionJournalEntry,
    ) -> &mut TransactionJournalEntry {
        use std::collections::hash_map::Entry;
        let seq = self.next_seq;
        self.next_seq = self.next_seq.wrapping_add(1);
        self.order.insert(seq, tx_id);
        // One hash of the key: the slot found for the insert is the handle.
        match self.entries.entry(tx_id) {
            Entry::Occupied(slot) => {
                let slot = slot.into_mut();
                self.order.remove(&slot.0);
                *slot = (seq, journal);
                &mut slot.1
            }
            Entry::Vacant(slot) => &mut slot.insert((seq, journal)).1,
        }
    }

    fn take(&mut self, tx_id: &Uuid) -> Option<TransactionJournalEntry> {
        let (seq, journal) = self.entries.remove(tx_id)?;
        self.order.remove(&seq);
        Some(journal)
    }

    fn get(&self, tx_id: &Uuid) -> Option<&TransactionJournalEntry> {
        self.entries.get(tx_id).map(|(_, j)| j)
    }

    fn get_mut(&mut self, tx_id: &Uuid) -> Option<&mut TransactionJournalEntry> {
        self.entries.get_mut(tx_id).map(|(_, j)| j)
    }

    fn len(&self) -> usize {
        self.entries.len()
    }

    fn values(&self) -> impl Iterator<Item = &TransactionJournalEntry> {
        self.entries.values().map(|(_, j)| j)
    }

    /// Evict the oldest journals (insertion order) until at most
    /// `target_len` remain.
    fn evict_oldest(&mut self, target_len: usize) {
        while self.entries.len() > target_len {
            let Some((_, tx_id)) = self.order.pop_first() else {
                break;
            };
            self.entries.remove(&tx_id);
        }
    }
}

/// Commit metadata computed before the journal lock is taken.
struct CommitStamp {
    at: chrono::DateTime<chrono::Utc>,
    tag: std::borrow::Cow<'static, str>,
}

impl CommitStamp {
    fn now(tag: &str) -> Self {
        let tag = if tag == "COMMIT" {
            std::borrow::Cow::Borrowed("COMMIT")
        } else {
            std::borrow::Cow::Owned(tag.to_string())
        };
        Self {
            at: chrono::Utc::now(),
            tag,
        }
    }
}

/// Transactions evicted by one push: the first without allocating (the
/// usual case is exactly one), any further ones in a `Vec`.
#[derive(Default)]
struct Evicted {
    first: Option<Arc<TransactionJournalEntry>>,
    rest: Vec<Arc<TransactionJournalEntry>>,
}

impl Evicted {
    fn push(&mut self, tx: Arc<TransactionJournalEntry>) {
        if self.first.is_none() {
            self.first = Some(tx);
        } else {
            self.rest.push(tx);
        }
    }
}

/// What a commit produced under the lock; finished outside it.
struct Committed {
    seq: u64,
    tx: Option<Arc<TransactionJournalEntry>>,
    evicted: Evicted,
}

/// Transaction Journal Manager
pub struct TransactionJournal {
    /// Active transaction journals, insertion-ordered for O(k) eviction
    journals: Arc<RwLock<JournalStore>>,
    /// Committed transactions in commit order (TR-07); see `CommittedStore`.
    committed: parking_lot::Mutex<CommittedStore>,
    /// Explicit transactions currently journaled session-locally (see
    /// `journal_capture::apply_ops`): they never enter `journals`, so this
    /// counter keeps `active_count` and the stats honest.
    local_active: AtomicU64,
    /// Maximum entries per journal
    max_entries: usize,
    /// Maximum journal size (bytes)
    max_size: usize,
    /// Global cap on the number of retained *active* transaction journals.
    /// Since TR-07 the data path journals real transactions and commits or
    /// rolls them back, so this cap only bites when many sessions hold long
    /// open transactions (or a library caller never commits). When it is
    /// reached the oldest journals (by insertion) are evicted.
    max_journals: usize,
    /// Whether journaling is enabled
    enabled: bool,
    /// Cap on retained committed transactions (count).
    max_committed: usize,
    /// Cap on retained committed bytes (statement text + parameters).
    max_committed_bytes: usize,
    /// Next commit sequence to assign (monotonic, starts at 1; a durable sink
    /// restores it across restarts via `set_next_commit_seq`).
    next_commit_seq: AtomicU64,
    /// Optional sink (durable journal) fed on every commit.
    sink: Option<Arc<dyn JournalSink>>,
    /// Committed transactions observed since process start.
    committed_total: AtomicU64,
    /// Rolled-back transactions observed since process start.
    rolled_back_total: AtomicU64,
    /// Committed transactions the sink could not accept.
    dropped_total: AtomicU64,
    /// Set by [`Self::mark_capture_gap`]: committed-history replay fails
    /// closed for every window until the process ends.
    capture_gap: AtomicBool,
    /// The first commit that did not fit its tenant's budget was reported.
    unretained_warned: AtomicBool,
}

impl TransactionJournal {
    /// Create a new transaction journal manager
    pub fn new() -> Self {
        Self {
            journals: Arc::new(RwLock::new(JournalStore::default())),
            committed: parking_lot::Mutex::new(CommittedStore::default()),
            local_active: AtomicU64::new(0),
            max_entries: 10000,
            max_size: 64 * 1024 * 1024, // 64MB
            max_journals: 50_000,
            enabled: true,
            max_committed: 50_000,
            max_committed_bytes: 256 * 1024 * 1024,
            next_commit_seq: AtomicU64::new(1),
            sink: None,
            committed_total: AtomicU64::new(0),
            rolled_back_total: AtomicU64::new(0),
            dropped_total: AtomicU64::new(0),
            capture_gap: AtomicBool::new(false),
            unretained_warned: AtomicBool::new(false),
        }
    }

    /// Configure the cap on retained committed transactions.
    pub fn with_max_committed(mut self, max: usize) -> Self {
        self.max_committed = max.max(1);
        self
    }

    /// Configure the cap on retained committed bytes.
    pub fn with_max_committed_bytes(mut self, max: usize) -> Self {
        self.max_committed_bytes = max.max(1);
        self
    }

    /// Attach a sink that receives every committed transaction.
    pub fn with_sink(mut self, sink: Arc<dyn JournalSink>) -> Self {
        self.sink = Some(sink);
        self
    }

    /// Write out what the sink holds (the shutdown path). Blocks: call it
    /// from a blocking context.
    pub fn flush_sink(&self) {
        if let Some(sink) = &self.sink {
            sink.flush();
        }
    }

    /// Flush all accepted records and release any exclusive sink lock so a
    /// successor process (such as a `SIGUSR2` binary handoff) can take over.
    pub fn release_sink(&self) {
        if let Some(sink) = &self.sink {
            sink.release();
        }
    }

    /// Record an explicit visible gap in journal history so lost, torn, or
    /// unknown-outcome records are never silently hidden.
    pub fn record_gap(&self, gap: JournalGap) {
        const MAX_RETAINED_GAPS: usize = 4096;
        let mut store = self.committed.lock();
        store.gaps_total = store.gaps_total.saturating_add(1);
        if gap.after_commit_seq == 0 {
            self.capture_gap.store(true, Ordering::Release);
        } else {
            let count = gap.count.max(1);
            let first_seq = gap.after_commit_seq.saturating_add(1);
            let last_seq = gap.after_commit_seq.saturating_add(count);
            Missing::widen(
                &mut store.gap,
                Missing {
                    first_seq,
                    last_seq,
                    from: DateTime::<Utc>::MIN_UTC,
                    to: gap.recorded_at,
                },
            );
        }
        store.gaps.push_back(gap);
        while store.gaps.len() > MAX_RETAINED_GAPS {
            store.gaps.pop_front();
        }
    }

    /// Record multiple persisted gap records (for example recovered from disk).
    pub fn record_gaps(&self, gaps: impl IntoIterator<Item = JournalGap>) {
        for gap in gaps {
            self.record_gap(gap);
        }
    }

    /// Snapshot explicit visible gap records recorded for this journal.
    pub fn gaps(&self) -> Vec<JournalGap> {
        self.committed.lock().gaps.iter().cloned().collect()
    }

    /// Whether a sink is attached (a `[journal] dir` is configured).
    pub fn has_sink(&self) -> bool {
        self.sink.is_some()
    }

    /// Whether committed transactions are handed to a durable sink.
    pub fn is_durable(&self) -> bool {
        self.sink.as_ref().map(|s| s.durable()).unwrap_or(false)
    }

    /// Continue commit numbering after `seq` (restart recovery).
    pub fn set_next_commit_seq(&self, next: u64) {
        self.next_commit_seq.store(next.max(1), Ordering::SeqCst);
    }

    /// Highest commit sequence assigned so far (`0` = none).
    pub fn commit_seq_high(&self) -> u64 {
        self.next_commit_seq
            .load(Ordering::SeqCst)
            .saturating_sub(1)
    }

    /// Mark that a committed transaction could not be represented in retained
    /// history, even as an incomplete marker, by a caller that cannot tell
    /// which one it was.
    pub fn mark_capture_gap(&self) {
        self.capture_gap.store(true, Ordering::Release);
    }

    /// Whether committed-history replay must fail closed due to an unrecorded
    /// capture gap.
    pub fn has_capture_gap(&self) -> bool {
        self.capture_gap.load(Ordering::Acquire)
    }

    /// Reload committed transactions recovered from a durable sink. Their
    /// `commit_seq` values are kept and order them, and numbering continues
    /// after the highest one. Does not feed the sink.
    pub async fn load_committed(&self, txs: Vec<TransactionJournalEntry>) {
        self.restore_committed(txs, |_| None);
    }

    /// [`Self::load_committed`] with the tenants' journal budgets: recovered
    /// history is charged like history recorded live, and the newest that
    /// fits stays in memory. What is missing from it is noted, so that a
    /// replay that needs it is refused. Returns how many transactions the
    /// journal holds now.
    pub(crate) fn restore_committed<'b>(
        &self,
        mut txs: Vec<TransactionJournalEntry>,
        budget_of: impl Fn(&str) -> Option<&'b Arc<TenantJournalBudget>>,
    ) -> usize {
        txs.sort_by_key(|tx| tx.commit_seq);
        let high = txs.last().and_then(|tx| tx.commit_seq).unwrap_or(0);
        let mut store = self.committed.lock();
        store.note_missing(&txs);
        let mut full: HashSet<&'b str> = HashSet::new();
        let mut kept = Vec::with_capacity(txs.len());
        for mut tx in txs.into_iter().rev() {
            if let Some(budget) = tx.source.tenant.as_deref().and_then(&budget_of) {
                let size = tx.retained_size_bytes();
                if full.contains(budget.tenant())
                    || !has_room(budget, size)
                    || !tx.settle_tenant_journal_size(size, budget)
                {
                    full.insert(budget.tenant());
                    Missing::add(&mut store.gap, &tx);
                    continue;
                }
            }
            kept.push(tx);
        }
        for tx in kept.into_iter().rev() {
            let size = tx.total_size();
            store.push(
                Arc::new(tx),
                size,
                self.max_committed,
                self.max_committed_bytes,
            );
        }
        let retained = store.txs.len();
        drop(store);
        self.set_next_commit_seq(self.commit_seq_high().max(high) + 1);
        retained
    }

    /// Configure maximum entries
    pub fn with_max_entries(mut self, max: usize) -> Self {
        self.max_entries = max;
        self
    }

    /// Configure the global cap on retained journals.
    pub fn with_max_journals(mut self, max: usize) -> Self {
        self.max_journals = max.max(1);
        self
    }

    /// Enforce the global cap under the write lock: when it is reached, evict
    /// the oldest journals down to 90% of the cap in one pass. Eviction walks
    /// the insertion-order index, so it costs O(k log n) in the number removed
    /// rather than an O(n log n) sort of every retained journal.
    fn enforce_cap_locked(&self, journals: &mut JournalStore) {
        if journals.len() >= self.max_journals {
            let target = (self.max_journals * 9 / 10).max(1);
            journals.evict_oldest(target);
        }
    }

    /// Configure maximum size
    pub fn with_max_size(mut self, max: usize) -> Self {
        self.max_size = max;
        self
    }

    /// Enable or disable journaling
    pub fn set_enabled(&mut self, enabled: bool) {
        self.enabled = enabled;
    }

    /// Collect every statement of every **committed** transaction whose
    /// `timestamp` falls within the inclusive window `[from, to]`, sorted in
    /// timestamp order regardless of which transaction they came from.
    ///
    /// Used by the best-effort time-window replay (`src/replay/`). Since
    /// TR-07 the source is the committed store: statements of transactions
    /// that are still open, were rolled back or failed are not included.
    pub async fn entries_in_window(
        &self,
        from: chrono::DateTime<chrono::Utc>,
        to: chrono::DateTime<chrono::Utc>,
    ) -> Vec<(Uuid, JournalEntry)> {
        if from > to {
            return Vec::new();
        }
        // Snapshot only Arc handles and contiguous matching index runs under the
        // lock so a wide window performs zero JournalEntry deep-clones and zero
        // Vec reallocations while holding `committed`.
        let (matched_txs, runs, total) = {
            let store = self.committed.lock();
            let mut matched_txs: Vec<Arc<TransactionJournalEntry>> = Vec::new();
            let mut runs: Vec<(usize, usize, usize)> = Vec::new();
            let mut total = 0usize;
            for j in store.iter() {
                let mut tx_slot: Option<usize> = None;
                let mut run_start: Option<usize> = None;
                for (idx, entry) in j.entries.iter().enumerate() {
                    if entry.timestamp >= from && entry.timestamp <= to {
                        if run_start.is_none() {
                            run_start = Some(idx);
                        }
                    } else if let Some(start) = run_start.take() {
                        let slot = *tx_slot.get_or_insert_with(|| {
                            let s = matched_txs.len();
                            matched_txs.push(Arc::clone(j));
                            s
                        });
                        runs.push((slot, start, idx));
                        total += idx - start;
                    }
                }
                if let Some(start) = run_start {
                    let end = j.entries.len();
                    let slot = *tx_slot.get_or_insert_with(|| {
                        let s = matched_txs.len();
                        matched_txs.push(Arc::clone(j));
                        s
                    });
                    runs.push((slot, start, end));
                    total += end - start;
                }
            }
            (matched_txs, runs, total)
        };
        if total == 0 {
            return Vec::new();
        }
        let mut out = Vec::with_capacity(total);
        let mut sorted = true;
        let mut prev_ts: Option<chrono::DateTime<chrono::Utc>> = None;
        for (slot, start, end) in runs {
            let tx = &matched_txs[slot];
            for entry in &tx.entries[start..end] {
                if let Some(prev) = prev_ts {
                    if entry.timestamp < prev {
                        sorted = false;
                    }
                }
                prev_ts = Some(entry.timestamp);
                out.push((tx.tx_id, entry.clone()));
            }
        }
        if !sorted {
            out.sort_by_key(|(_, e)| e.timestamp);
        }
        out
    }

    /// Committed transactions whose commit was observed inside the inclusive
    /// window `[from, to]`, in commit order (TR-07 committed history).
    pub async fn committed_in_window(
        &self,
        from: chrono::DateTime<chrono::Utc>,
        to: chrono::DateTime<chrono::Utc>,
    ) -> Vec<Arc<TransactionJournalEntry>> {
        let store = self.committed.lock();
        store
            .iter()
            .filter(|t| {
                t.committed_at
                    .map(|c| c >= from && c <= to)
                    .unwrap_or(false)
            })
            .cloned()
            .collect()
    }

    /// What a committed-history replay applies: the transactions committed in
    /// `[from, to]` with `commit_seq > after`, in commit order. An error when
    /// some of that history is not in memory.
    pub(crate) fn committed_for_replay(
        &self,
        from: DateTime<Utc>,
        to: DateTime<Utc>,
        after: u64,
    ) -> Result<Vec<Arc<TransactionJournalEntry>>> {
        let store = self.committed.lock();
        let missing = [&store.evicted, &store.gap]
            .into_iter()
            .flatten()
            .find(|missing| missing.concerns(from, to, after));
        if let Some(missing) = missing {
            return Err(ProxyError::ReplayFailed(format!(
                "committed history is incomplete: some of {missing}, are not in memory; \
                 choose a window outside that time or set after_commit_seq to {} or higher",
                missing.last_seq
            )));
        }
        Ok(store
            .iter()
            .filter(|tx| {
                tx.committed_at.is_some_and(|at| at >= from && at <= to)
                    && tx.commit_seq.is_some_and(|seq| seq > after)
            })
            .cloned()
            .collect())
    }

    /// Committed transactions with `commit_seq > after`, in commit order.
    pub async fn committed_after(&self, after: u64) -> Vec<Arc<TransactionJournalEntry>> {
        let store = self.committed.lock();
        store
            .iter()
            .filter(|t| t.commit_seq.map(|s| s > after).unwrap_or(false))
            .cloned()
            .collect()
    }

    /// Order one committed transaction and, with `retain`, keep it in memory
    /// (one lock acquisition per commit). Returns the sequence, the shared
    /// record for the sink and what left memory.
    fn push_committed(
        &self,
        mut tx: TransactionJournalEntry,
        stamp: CommitStamp,
        retain: bool,
    ) -> Committed {
        // Everything that allocates or walks the entries happens before the
        // lock; under it: sequence assignment (so commit order == store
        // order), one push and the bounded eviction.
        tx.committed_at = Some(stamp.at);
        tx.commit_tag = Some(stamp.tag);
        tx.active = false;
        let size = tx.tracked_size();
        let mut tx = Arc::new(tx);
        let mut store = self.committed.lock();
        let seq = self.next_commit_seq.fetch_add(1, Ordering::SeqCst);
        // The Arc is still unique here: nothing has seen it before the push.
        if let Some(t) = Arc::get_mut(&mut tx) {
            t.commit_seq = Some(seq);
        }
        let sink_tx = self.sink.is_some().then(|| Arc::clone(&tx));
        let evicted = if retain {
            store.push(tx, size, self.max_committed, self.max_committed_bytes)
        } else {
            Missing::add(&mut store.gap, &tx);
            Evicted {
                first: Some(tx),
                rest: Vec::new(),
            }
        };
        drop(store);
        Committed {
            seq,
            tx: sink_tx,
            evicted,
        }
    }

    /// Count the commit, hand the record to the durable sink and drop what the
    /// caps evicted — all outside the lock (the sink never blocks).
    fn after_commit(&self, c: Committed) -> u64 {
        self.committed_total.fetch_add(1, Ordering::Relaxed);
        if let (Some(sink), Some(tx)) = (self.sink.as_ref(), c.tx.as_ref()) {
            if !sink.append(tx) {
                self.dropped_total.fetch_add(1, Ordering::Relaxed);
            }
        }
        drop(c.evicted);
        c.seq
    }

    /// Record a transaction that committed without an active phase (an
    /// auto-commit statement or an implicit multi-statement transaction),
    /// already populated with its entries. Empty transactions are dropped:
    /// there is nothing to replay. Returns the commit sequence.
    pub async fn record_committed(
        &self,
        tx: TransactionJournalEntry,
        commit_tag: &str,
    ) -> Option<u64> {
        self.record_committed_sync(tx, commit_tag)
    }

    /// `record_committed` without an executor: nothing in the commit path
    /// awaits (the committed store is a short sync mutex), so the data path
    /// calls this under the session's capture lock.
    pub fn record_committed_sync(
        &self,
        tx: TransactionJournalEntry,
        commit_tag: &str,
    ) -> Option<u64> {
        if !self.enabled || (tx.entries.is_empty() && tx.incomplete_reason.is_none()) {
            return None;
        }
        let stamp = CommitStamp::now(commit_tag);
        let committed = self.push_committed(tx, stamp, true);
        Some(self.after_commit(committed))
    }

    /// Resize the reservation of `tx` in its tenant's budget to `retained`
    /// bytes. The budget is a ring: when it is full, the tenant's own oldest
    /// committed transactions make room. `false` when that is not enough; the
    /// reservation then stays as it was.
    pub(crate) fn settle_tenant_charge(
        &self,
        tx: &mut TransactionJournalEntry,
        retained: usize,
        budget: &Arc<TenantJournalBudget>,
    ) -> bool {
        let held = tx.tenant_journal_charge.as_ref().map_or(0, |c| c.bytes());
        let growth = retained.saturating_sub(held);
        // A record larger than the whole budget must not empty the ring.
        while growth > 0 && retained <= budget.limit() {
            if has_room(budget, growth) && tx.settle_tenant_journal_size(retained, budget) {
                return true;
            }
            // Bound first, so that the record is freed after the lock.
            let evicted = self.committed.lock().evict_oldest_of(budget.tenant());
            if evicted.is_none() {
                break;
            }
        }
        tx.settle_tenant_journal_size(retained, budget)
    }

    /// Record a commit that its tenant's budget has no room for, not even as
    /// an incomplete marker: the sink gets the marker, and committed-history
    /// replay refuses the windows that contain the commit.
    pub(crate) fn record_unretained_commit(
        &self,
        tx: TransactionJournalEntry,
        commit_tag: &str,
        budget: &TenantJournalBudget,
    ) {
        if !self.enabled {
            return;
        }
        let committed = self.push_committed(tx, CommitStamp::now(commit_tag), false);
        let commit_seq = self.after_commit(committed);
        if self.unretained_warned.swap(true, Ordering::Relaxed) {
            tracing::debug!(
                tenant = budget.tenant(),
                commit_seq,
                "commit does not fit its tenant's recovery-journal budget"
            );
        } else {
            tracing::warn!(
                tenant = budget.tenant(),
                limit = budget.limit(),
                commit_seq,
                "commit does not fit its tenant's recovery-journal budget; committed-history \
                 replay refuses windows that contain it. Raise max_journal_bytes_per_tenant, or \
                 tenant_max_journal_bytes for this tenant (later ones are logged at debug level)"
            );
        }
    }

    /// Start journaling a transaction
    pub async fn begin_transaction(
        &self,
        tx_id: Uuid,
        session_id: Uuid,
        node_id: NodeId,
        start_lsn: u64,
    ) -> Result<()> {
        if !self.enabled {
            return Ok(());
        }

        let journal = TransactionJournalEntry::new(tx_id, session_id, node_id, start_lsn);
        let mut journals = self.journals.write().await;
        // Bound total retained journals: the data path never commits (each write
        // is its own tx_id), so without this the map grows forever. Evict down
        // to 90% of the cap in one pass to amortize the walk.
        self.enforce_cap_locked(&mut journals);
        journals.insert(tx_id, journal);
        drop(journals);

        tracing::debug!("Started journaling transaction {:?}", tx_id);
        Ok(())
    }

    /// `begin_transaction` with the TR-07 source identity attached.
    pub async fn begin_transaction_with_source(
        &self,
        tx_id: Uuid,
        session_id: Uuid,
        node_id: NodeId,
        start_lsn: u64,
        source: SourceIdentity,
    ) -> Result<()> {
        if !self.enabled {
            return Ok(());
        }
        let journal =
            TransactionJournalEntry::new(tx_id, session_id, node_id, start_lsn).with_source(source);
        let mut journals = self.journals.write().await;
        self.enforce_cap_locked(&mut journals);
        journals.insert(tx_id, journal);
        Ok(())
    }

    /// Begin a transaction and log its first statement under a **single**
    /// write-lock acquisition.
    ///
    /// Behaviourally identical to `begin_transaction` followed by
    /// `log_statement` (same eviction, same limit checks with the same error
    /// text, same sequence numbering), but takes the global journal lock once
    /// instead of twice. Used by the auto-commit data path in `server/journal_hooks.rs`,
    /// which records every write as its own single-statement transaction;
    /// explicit multi-statement transactions keep using `begin_transaction` +
    /// `log_statement`.
    #[allow(clippy::too_many_arguments)]
    pub async fn begin_and_log(
        &self,
        tx_id: Uuid,
        session_id: Uuid,
        node_id: NodeId,
        start_lsn: u64,
        statement: String,
        parameters: Vec<JournalValue>,
        result_checksum: Option<u64>,
        rows_affected: Option<u64>,
        duration_ms: u64,
    ) -> Result<()> {
        if !self.enabled {
            return Ok(());
        }

        // Everything that does not need the lock is done outside it.
        let statement_type = StatementType::from_sql(&statement);
        let new_journal = TransactionJournalEntry::new(tx_id, session_id, node_id, start_lsn);

        let mut journals = self.journals.write().await;
        self.enforce_cap_locked(&mut journals);
        let journal = journals.insert(tx_id, new_journal);

        // Same limit checks `log_statement` applies (a fresh journal is empty,
        // so these only fire for degenerate max_entries / max_size settings).
        if journal.entries.len() >= self.max_entries {
            return Err(ProxyError::Internal(
                "Transaction journal entries limit exceeded".to_string(),
            ));
        }
        if journal.tracked_size() >= self.max_size {
            return Err(ProxyError::Internal(
                "Transaction journal size limit exceeded".to_string(),
            ));
        }

        let sequence = journal.current_sequence + 1;
        journal.add_entry(JournalEntry {
            sequence,
            statement,
            parameters,
            param_types: Vec::new(),
            result_checksum,
            rows_affected,
            timestamp: chrono::Utc::now(),
            statement_type,
            duration_ms,
            outcome: StatementOutcome::Unobserved,
            protocol: WireProtocol::Simple,
        });
        drop(journals);

        tracing::debug!("Started journaling transaction {:?}", tx_id);
        Ok(())
    }

    /// Log a statement
    pub async fn log_statement(
        &self,
        tx_id: Uuid,
        statement: String,
        parameters: Vec<JournalValue>,
        result_checksum: Option<u64>,
        rows_affected: Option<u64>,
        duration_ms: u64,
    ) -> Result<()> {
        self.log_entry(
            tx_id,
            NewEntry {
                statement,
                parameters,
                param_types: Vec::new(),
                result_checksum,
                rows_affected,
                duration_ms,
                outcome: StatementOutcome::Unobserved,
                protocol: WireProtocol::Simple,
            },
        )
        .await
    }

    /// Log a statement with its full TR-07 capture (parameter types, observed
    /// outcome, wire protocol).
    pub async fn log_entry(&self, tx_id: Uuid, new: NewEntry) -> Result<()> {
        if !self.enabled {
            return Ok(());
        }
        let mut journals = self.journals.write().await;
        let journal = journals.get_mut(&tx_id).ok_or_else(|| {
            ProxyError::Internal(format!("No journal for transaction {:?}", tx_id))
        })?;
        Self::push_entry(journal, new, self.max_entries, self.max_size)
    }

    /// Append a completed statement to a transaction journal the caller
    /// holds (a session-local explicit transaction, see
    /// `journal_capture::apply_ops`), applying the same per-transaction caps
    /// and errors as `log_entry`. No shared state is touched.
    pub fn append_entry(&self, tx: &mut TransactionJournalEntry, new: NewEntry) -> Result<()> {
        Self::push_entry(tx, new, self.max_entries, self.max_size)
    }

    fn push_entry(
        journal: &mut TransactionJournalEntry,
        new: NewEntry,
        max_entries: usize,
        max_size: usize,
    ) -> Result<()> {
        let NewEntry {
            statement,
            parameters,
            param_types,
            result_checksum,
            rows_affected,
            duration_ms,
            outcome,
            protocol,
        } = new;

        // Check limits
        if journal.entries.len() >= max_entries {
            return Err(ProxyError::Internal(
                "Transaction journal entries limit exceeded".to_string(),
            ));
        }

        if journal.tracked_size() >= max_size {
            return Err(ProxyError::Internal(
                "Transaction journal size limit exceeded".to_string(),
            ));
        }

        let sequence = journal.current_sequence + 1;
        let statement_type = StatementType::from_sql(&statement);

        let entry = JournalEntry {
            sequence,
            statement,
            parameters,
            param_types,
            result_checksum,
            rows_affected,
            timestamp: chrono::Utc::now(),
            statement_type,
            duration_ms,
            outcome,
            protocol,
        };

        journal.add_entry(entry);

        Ok(())
    }

    /// A session opened an explicit transaction that it journals locally.
    pub fn local_begin(&self) {
        self.local_active.fetch_add(1, Ordering::Relaxed);
    }

    /// The session-local transaction ended (committed, rolled back or the
    /// session closed).
    pub fn local_end(&self) {
        // Saturating decrement. This is the loop `fetch_update` runs, written
        // out because that method is deprecated from Rust 1.99 and its
        // replacement (`try_update`) does not exist on the 1.86 MSRV.
        let mut current = self.local_active.load(Ordering::Relaxed);
        while let Err(actual) = self.local_active.compare_exchange_weak(
            current,
            current.saturating_sub(1),
            Ordering::Relaxed,
            Ordering::Relaxed,
        ) {
            current = actual;
        }
    }

    /// Count a rolled-back transaction whose journal never entered the
    /// shared map.
    pub fn note_rollback(&self) {
        self.rolled_back_total.fetch_add(1, Ordering::Relaxed);
    }

    /// Create a savepoint
    pub async fn create_savepoint(&self, tx_id: Uuid, name: String) -> Result<()> {
        if !self.enabled {
            return Ok(());
        }

        let mut journals = self.journals.write().await;
        let journal = journals.get_mut(&tx_id).ok_or_else(|| {
            ProxyError::Internal(format!("No journal for transaction {:?}", tx_id))
        })?;

        journal.create_savepoint(name);
        Ok(())
    }

    /// Rollback to savepoint
    pub async fn rollback_to_savepoint(&self, tx_id: Uuid, name: &str) -> Result<()> {
        if !self.enabled {
            return Ok(());
        }

        let mut journals = self.journals.write().await;
        let journal = journals.get_mut(&tx_id).ok_or_else(|| {
            ProxyError::Internal(format!("No journal for transaction {:?}", tx_id))
        })?;

        journal
            .rollback_to_savepoint(name)
            .ok_or_else(|| ProxyError::Internal(format!("Savepoint '{}' not found", name)))?;

        Ok(())
    }

    /// Commit transaction: move its journal from the active set into the
    /// committed store (commit order assigned here) and hand it to the sink.
    /// A transaction with no entries is simply dropped.
    pub async fn commit_transaction(&self, tx_id: Uuid) -> Result<()> {
        self.commit_transaction_with_tag(tx_id, "COMMIT").await?;
        Ok(())
    }

    /// `commit_transaction` with the backend's closing command tag. Returns the
    /// commit sequence, or `None` when nothing was retained (unknown tx or
    /// no entries).
    pub async fn commit_transaction_with_tag(
        &self,
        tx_id: Uuid,
        commit_tag: &str,
    ) -> Result<Option<u64>> {
        // Everything that can be prepared before the lock is prepared before it.
        let stamp = CommitStamp::now(commit_tag);
        let tx = match self.journals.write().await.take(&tx_id) {
            None => return Ok(None),
            Some(tx) if tx.entries.is_empty() => return Ok(None),
            Some(tx) => tx,
        };
        let committed = self.push_committed(tx, stamp, true);
        tracing::debug!("Committed journal for transaction {:?}", tx_id);
        Ok(Some(self.after_commit(committed)))
    }

    /// Rollback transaction (clear journal)
    pub async fn rollback_transaction(&self, tx_id: Uuid) -> Result<()> {
        let removed = self.journals.write().await.take(&tx_id).is_some();
        if removed {
            self.rolled_back_total.fetch_add(1, Ordering::Relaxed);
        }
        tracing::debug!(
            "Rolled back and cleared journal for transaction {:?}",
            tx_id
        );
        Ok(())
    }

    /// Mark an active transaction as not fully captured (see
    /// `TransactionJournalEntry::incomplete_reason`).
    pub async fn mark_incomplete(&self, tx_id: Uuid, reason: &str) {
        if let Some(j) = self.journals.write().await.get_mut(&tx_id) {
            j.mark_incomplete(reason);
        }
    }

    /// Get journal for a transaction (for replay)
    pub async fn get_journal(&self, tx_id: &Uuid) -> Option<TransactionJournalEntry> {
        self.journals.read().await.get(tx_id).cloned()
    }

    /// Get active transaction count
    pub async fn active_count(&self) -> usize {
        self.journals.read().await.len() + self.local_active.load(Ordering::Relaxed) as usize
    }

    /// Get statistics
    pub async fn stats(&self) -> JournalStats {
        let journals = self.journals.read().await;
        let active_transactions =
            journals.len() + self.local_active.load(Ordering::Relaxed) as usize;
        let total_entries: usize = journals.values().map(|j| j.entries.len()).sum();
        let total_size: usize = journals.values().map(|j| j.total_size()).sum();
        drop(journals);
        let committed = self.committed.lock();

        JournalStats {
            active_transactions,
            total_entries,
            total_size_bytes: total_size,
            max_journals: self.max_journals,
            enabled: self.enabled,
            committed_transactions: committed.txs.len(),
            committed_entries: committed.entries,
            committed_bytes: committed.bytes,
            max_committed: self.max_committed,
            max_committed_bytes: self.max_committed_bytes,
            commit_seq_high: self.commit_seq_high(),
            committed_total: self.committed_total.load(Ordering::Relaxed),
            rolled_back_total: self.rolled_back_total.load(Ordering::Relaxed),
            dropped_total: self.dropped_total.load(Ordering::Relaxed)
                + self.sink.as_ref().map_or(0, |sink| sink.lost()),
            gaps_total: committed.gaps_total,
            durable: self.is_durable(),
        }
    }

    /// Get all active transaction journals (for failover replay)
    pub async fn get_all_active(&self) -> Vec<TransactionJournalEntry> {
        self.journals.read().await.values().cloned().collect()
    }

    /// Get the maximum start LSN across all active transactions
    /// Used to determine how far the standby needs to catch up
    pub async fn get_max_start_lsn(&self) -> Option<u64> {
        let journals = self.journals.read().await;
        journals.values().map(|j| j.start_lsn).max()
    }

    /// Test-only: number of entries in the insertion-order index. Used to
    /// prove the index does not leak slots for committed transactions.
    #[cfg(test)]
    async fn order_index_len(&self) -> usize {
        self.journals.read().await.order.len()
    }

    /// Get transactions that started on a specific node
    /// Useful for replaying only transactions affected by a node failure
    pub async fn get_transactions_for_node(&self, node_id: NodeId) -> Vec<TransactionJournalEntry> {
        self.journals
            .read()
            .await
            .values()
            .filter(|j| j.node_id == node_id)
            .cloned()
            .collect()
    }
}

impl Default for TransactionJournal {
    fn default() -> Self {
        Self::new()
    }
}

/// Journal statistics
#[derive(Debug, Clone)]
pub struct JournalStats {
    /// Number of active transactions being journaled
    pub active_transactions: usize,
    /// Total journal entries across all transactions
    pub total_entries: usize,
    /// Total size of journals in bytes
    pub total_size_bytes: usize,
    /// Global cap on retained active journals; at the cap the oldest are
    /// evicted first (`[journal] max_active_transactions`).
    pub max_journals: usize,
    /// Whether journaling is enabled
    pub enabled: bool,
    /// Committed transactions currently retained (TR-07).
    pub committed_transactions: usize,
    /// Statements across the retained committed transactions.
    pub committed_entries: usize,
    /// Bytes across the retained committed transactions.
    pub committed_bytes: usize,
    /// `[journal] max_committed_transactions`.
    pub max_committed: usize,
    /// `[journal] max_committed_bytes`.
    pub max_committed_bytes: usize,
    /// Highest commit sequence assigned (`0` = none yet).
    pub commit_seq_high: u64,
    /// Commits observed since process start.
    pub committed_total: u64,
    /// Rollbacks observed since process start.
    pub rolled_back_total: u64,
    /// Committed transactions the durable sink could not accept or write.
    pub dropped_total: u64,
    /// Explicit visible gap records observed (torn tail, drops, lost writes, unknown outcomes).
    pub gaps_total: u64,
    /// Committed transactions are handed to a durable sink.
    pub durable: bool,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn retained_size_accounts_for_payload_and_metadata_deterministically() {
        let mut tx = TransactionJournalEntry::new(Uuid::nil(), Uuid::nil(), NodeId::new(), 0);
        assert_eq!(tx.retained_size_bytes(), 512);
        tx.source = SourceIdentity {
            client_addr: "client".into(),
            user: "user".into(),
            database: "db".into(),
            backend: "node".into(),
            tenant: Some("tenant".into()),
            session_settings: BTreeMap::from([("search_path".into(), "public".into())]).into(),
        };
        tx.add_entry(JournalEntry {
            sequence: 1,
            statement: "INSERT".into(),
            parameters: vec![
                JournalValue::Text("abc".into()),
                JournalValue::Array(vec![JournalValue::Binary(vec![1, 2])]),
            ],
            param_types: vec![23, 25],
            result_checksum: None,
            rows_affected: None,
            timestamp: chrono::Utc::now(),
            statement_type: StatementType::Insert,
            duration_ms: 1,
            outcome: StatementOutcome::Succeeded {
                tag: "INSERT 0 1".into(),
            },
            protocol: WireProtocol::Extended,
        });
        tx.create_savepoint("s1".into());
        let size = tx.retained_size_bytes();
        assert!(size > 512 + "clientuserdbnodetenantsearch_pathpublic".len());
        assert_eq!(size, tx.retained_size_bytes());

        let before = size;
        tx.mark_incomplete("reason");
        assert_eq!(tx.retained_size_bytes(), before + "reason".len());
    }

    /// The running size the append path trusts equals the full walk after
    /// every way a journal changes: appends, a savepoint rollback, clearing,
    /// a serde round trip (the running size is not encoded) and entries
    /// removed from `entries` directly, including when a later append
    /// restores the counted length.
    #[test]
    fn tracked_size_follows_every_journal_mutation() {
        fn entry(sequence: u64, sql: &str) -> JournalEntry {
            NewEntry {
                statement: sql.to_string(),
                parameters: vec![
                    JournalValue::Text("abc".into()),
                    JournalValue::Array(vec![JournalValue::Int64(7), JournalValue::Null]),
                ],
                param_types: Vec::new(),
                result_checksum: None,
                rows_affected: Some(1),
                duration_ms: 0,
                outcome: StatementOutcome::Unobserved,
                protocol: WireProtocol::Simple,
            }
            .into_journal_entry(sequence)
        }
        fn check(tx: &mut TransactionJournalEntry) {
            assert_eq!(tx.tracked_size(), tx.total_size());
        }
        let mut tx = TransactionJournalEntry::new(Uuid::nil(), Uuid::nil(), NodeId::new(), 0);
        check(&mut tx);
        for seq in 1..=4 {
            tx.add_entry(entry(seq, "insert into t values ($1, $2)"));
            check(&mut tx);
        }
        assert!(tx.total_size() > 0);
        tx.create_savepoint("s".into());
        tx.add_entry(entry(5, "update t set v = v + 1"));
        tx.add_entry(entry(6, "delete from t"));
        check(&mut tx);
        assert_eq!(tx.rollback_to_savepoint("s"), Some(4));
        assert_eq!(tx.entries.len(), 4);
        check(&mut tx);

        // Edited behind the running size, then brought back to the counted
        // length by an append: the stale count must not be reused.
        tx.entries.pop();
        tx.add_entry(entry(7, "a much longer statement than the one it replaces"));
        assert_eq!(tx.entries.len(), 4);
        check(&mut tx);
        tx.entries.push(entry(8, "pushed directly"));
        check(&mut tx);

        let mut decoded: TransactionJournalEntry =
            serde_json::from_str(&serde_json::to_string(&tx).unwrap()).unwrap();
        assert_eq!(decoded.entries.len(), tx.entries.len());
        check(&mut decoded);
        decoded.add_entry(entry(9, "after decoding"));
        check(&mut decoded);

        tx.clear_entries();
        assert_eq!(tx.tracked_size(), 0);
        tx.add_entry(entry(1, "select 1"));
        check(&mut tx);
    }

    /// The per-statement size cap is enforced from the running size exactly
    /// where the full walk enforced it.
    #[test]
    fn append_entry_enforces_the_size_cap_from_the_running_size() {
        let journal = TransactionJournal::new().with_max_size(64);
        let mut tx = TransactionJournalEntry::new(Uuid::new_v4(), Uuid::new_v4(), NodeId::new(), 0);
        let new = |sql: &str| NewEntry {
            statement: sql.to_string(),
            parameters: Vec::new(),
            param_types: Vec::new(),
            result_checksum: None,
            rows_affected: None,
            duration_ms: 0,
            outcome: StatementOutcome::Unobserved,
            protocol: WireProtocol::Simple,
        };
        let sql = "x".repeat(40);
        journal.append_entry(&mut tx, new(&sql)).unwrap();
        // 40 < 64: the cap is checked before the append, as before.
        journal.append_entry(&mut tx, new(&sql)).unwrap();
        assert_eq!(tx.total_size(), 80);
        assert!(journal.append_entry(&mut tx, new(&sql)).is_err());
        assert_eq!(tx.entries.len(), 2);
    }

    #[test]
    fn test_statement_type_detection() {
        assert_eq!(
            StatementType::from_sql("SELECT * FROM users"),
            StatementType::Select
        );
        assert_eq!(
            StatementType::from_sql("INSERT INTO users VALUES (1)"),
            StatementType::Insert
        );
        assert_eq!(
            StatementType::from_sql("UPDATE users SET name = 'x'"),
            StatementType::Update
        );
        assert_eq!(
            StatementType::from_sql("DELETE FROM users"),
            StatementType::Delete
        );
        assert_eq!(
            StatementType::from_sql("CREATE TABLE foo (id INT)"),
            StatementType::Ddl
        );
        assert_eq!(StatementType::from_sql("BEGIN"), StatementType::Transaction);
        assert_eq!(
            StatementType::from_sql("SET search_path = public"),
            StatementType::Set
        );
    }

    #[test]
    fn test_statement_type_detection_case_and_whitespace() {
        // Mixed case and surrounding whitespace classify exactly as the
        // uppercased-copy implementation did.
        assert_eq!(
            StatementType::from_sql("  select 1  "),
            StatementType::Select
        );
        assert_eq!(
            StatementType::from_sql("\n\tInSeRt into t values (1)"),
            StatementType::Insert
        );
        assert_eq!(
            StatementType::from_sql("alter table t add c int"),
            StatementType::Ddl
        );
        assert_eq!(StatementType::from_sql("drop table t"), StatementType::Ddl);
        assert_eq!(
            StatementType::from_sql("commit"),
            StatementType::Transaction
        );
        assert_eq!(
            StatementType::from_sql("Rollback"),
            StatementType::Transaction
        );
        assert_eq!(
            StatementType::from_sql("savepoint sp1"),
            StatementType::Transaction
        );
        assert_eq!(
            StatementType::from_sql("set local x = 1"),
            StatementType::Set
        );
        assert_eq!(
            StatementType::from_sql("EXPLAIN ANALYZE SELECT 1"),
            StatementType::Other
        );
        assert_eq!(StatementType::from_sql(""), StatementType::Other);
        assert_eq!(StatementType::from_sql("   "), StatementType::Other);
        // Prefix shorter than the keyword must not panic or match.
        assert_eq!(StatementType::from_sql("SEL"), StatementType::Other);
        // Non-ASCII bytes are compared verbatim, never case-folded.
        assert_eq!(StatementType::from_sql("ßELECT 1"), StatementType::Other);
        assert_eq!(
            StatementType::from_sql("select 'ünïcode'"),
            StatementType::Select
        );
    }

    #[test]
    fn test_statement_type_properties() {
        assert!(StatementType::Select.is_read_only());
        assert!(!StatementType::Insert.is_read_only());

        assert!(StatementType::Insert.is_mutation());
        assert!(StatementType::Update.is_mutation());
        assert!(!StatementType::Select.is_mutation());
    }

    /// Beginning a transaction id that is still active replaces its journal
    /// and its place in the eviction order: one journal remains, the handle
    /// `insert` returns is the new one, and the stale order slot is gone (an
    /// eviction pass removes exactly the journals it counts).
    #[test]
    fn journal_store_insert_replaces_the_journal_and_its_eviction_slot() {
        let journal =
            |lsn| TransactionJournalEntry::new(Uuid::nil(), Uuid::nil(), NodeId::new(), lsn);
        let mut store = JournalStore::default();
        let first = Uuid::new_v4();
        let second = Uuid::new_v4();
        assert_eq!(store.insert(first, journal(1)).start_lsn, 1);
        assert_eq!(store.insert(second, journal(2)).start_lsn, 2);
        let replaced = store.insert(first, journal(3));
        assert_eq!(replaced.start_lsn, 3);
        replaced.active = false;
        assert_eq!(store.len(), 2);
        assert_eq!(store.order.len(), 2);
        assert_eq!(
            store.get(&first).map(|j| (j.start_lsn, j.active)),
            Some((3, false))
        );

        // `first` was re-inserted after `second`, so `second` is now oldest.
        store.evict_oldest(1);
        assert!(store.get(&second).is_none());
        assert_eq!(store.take(&first).map(|j| j.start_lsn), Some(3));
        assert_eq!(store.len(), 0);
        assert!(store.order.is_empty());
    }

    #[tokio::test]
    async fn test_journal_lifecycle() {
        let journal = TransactionJournal::new();
        let tx_id = Uuid::new_v4();
        let session_id = Uuid::new_v4();
        let node_id = NodeId::new();

        // Begin transaction
        journal
            .begin_transaction(tx_id, session_id, node_id, 0)
            .await
            .unwrap();

        // Log statements
        journal
            .log_statement(
                tx_id,
                "SELECT * FROM users".to_string(),
                vec![],
                Some(12345),
                None,
                10,
            )
            .await
            .unwrap();

        journal
            .log_statement(
                tx_id,
                "INSERT INTO users (name) VALUES ($1)".to_string(),
                vec![JournalValue::Text("test".to_string())],
                None,
                Some(1),
                5,
            )
            .await
            .unwrap();

        // Check journal
        let j = journal.get_journal(&tx_id).await.unwrap();
        assert_eq!(j.entries.len(), 2);
        assert!(j.has_mutations);

        // Commit
        journal.commit_transaction(tx_id).await.unwrap();
        assert!(journal.get_journal(&tx_id).await.is_none());
    }

    #[tokio::test]
    async fn tenant_charge_follows_committed_retention_and_last_read_handle() {
        let budget = crate::tenant_slots::TenantJournalBudget::new("acme", 0);
        let journal = TransactionJournal::new().with_max_committed(1);
        let mut first =
            TransactionJournalEntry::new(Uuid::new_v4(), Uuid::new_v4(), NodeId::new(), 0);
        first.source.tenant = Some("acme".into());
        first.add_entry(
            NewEntry {
                statement: "insert into t values (1)".into(),
                parameters: Vec::new(),
                param_types: Vec::new(),
                result_checksum: None,
                rows_affected: Some(1),
                duration_ms: 1,
                outcome: StatementOutcome::Unobserved,
                protocol: WireProtocol::Simple,
            }
            .into_journal_entry(1),
        );
        let reserved = first.retained_size_bytes();
        assert!(journal.settle_tenant_charge(&mut first, reserved, &budget));
        assert_eq!(budget.used(), reserved);
        journal.record_committed_sync(first, "COMMIT");

        let held = journal.committed_after(0).await;
        let mut second =
            TransactionJournalEntry::new(Uuid::new_v4(), Uuid::new_v4(), NodeId::new(), 0);
        second.add_entry(
            NewEntry {
                statement: "insert into t values (2)".into(),
                parameters: Vec::new(),
                param_types: Vec::new(),
                result_checksum: None,
                rows_affected: Some(1),
                duration_ms: 1,
                outcome: StatementOutcome::Unobserved,
                protocol: WireProtocol::Simple,
            }
            .into_journal_entry(1),
        );
        journal.record_committed_sync(second, "COMMIT");
        assert_eq!(
            budget.used(),
            reserved,
            "read handle owns the evicted record"
        );
        drop(held);
        assert_eq!(budget.used(), 0, "last record handle releases the charge");
    }

    /// The committed write `seq` of `tenant`, `seq` seconds after `start`, as
    /// a durable sink hands it back.
    fn recovered(seq: u64, tenant: &str, start: DateTime<Utc>) -> TransactionJournalEntry {
        let mut tx = TransactionJournalEntry::new(Uuid::new_v4(), Uuid::new_v4(), NodeId::new(), 0);
        tx.source.tenant = Some(tenant.into());
        tx.commit_seq = Some(seq);
        tx.committed_at = Some(start + chrono::Duration::seconds(seq as i64));
        tx.add_entry(
            NewEntry {
                statement: format!("insert into t values ({seq})"),
                parameters: Vec::new(),
                param_types: Vec::new(),
                result_checksum: None,
                rows_affected: Some(1),
                duration_ms: 1,
                outcome: StatementOutcome::Unobserved,
                protocol: WireProtocol::Simple,
            }
            .into_journal_entry(1),
        );
        tx
    }

    fn sequences(txs: &[Arc<TransactionJournalEntry>]) -> Vec<u64> {
        txs.iter().filter_map(|tx| tx.commit_seq).collect()
    }

    #[test]
    fn recovered_history_is_put_in_commit_order_and_charged_to_its_tenant() {
        let start = Utc::now();
        let end = start + chrono::Duration::seconds(60);
        let size = recovered(1, "acme", start).retained_size_bytes();
        let budget = TenantJournalBudget::new("acme", 2 * size);
        let journal = TransactionJournal::new();
        let txs = [
            (2, "globex"),
            (1, "acme"),
            (4, "acme"),
            (3, "acme"),
            (5, "globex"),
        ]
        .map(|(seq, tenant)| recovered(seq, tenant, start));
        let kept =
            journal.restore_committed(txs.into(), |tenant| (tenant == "acme").then_some(&budget));
        assert_eq!(kept, 4, "the newest of the tenant that fit");
        assert_eq!((budget.used(), budget.refusals()), (2 * size, 0));
        assert_eq!(journal.commit_seq_high(), 5);

        let error = journal.committed_for_replay(start, end, 0).unwrap_err();
        let error = error.to_string();
        assert!(error.contains("committed history is incomplete"), "{error}");
        assert!(
            error.contains("set after_commit_seq to 1 or higher"),
            "{error}"
        );
        let rest = journal.committed_for_replay(start, end, 1).unwrap();
        assert_eq!(sequences(&rest), [2, 3, 4, 5]);
    }

    #[test]
    fn replay_refuses_windows_that_need_a_hole_in_recovered_history() {
        let start = Utc::now();
        let at = |seq: i64| start + chrono::Duration::seconds(seq);
        let journal = TransactionJournal::new();
        // The start is gone, 6 was lost and 8 was used twice.
        let txs = [3, 4, 5, 7, 8, 8, 9].map(|seq| recovered(seq, "acme", start));
        assert_eq!(journal.restore_committed(txs.into(), |_| None), 7);

        let refusal = |after| {
            let refused = journal.committed_for_replay(start, at(60), after);
            refused.unwrap_err().to_string()
        };
        assert!(refusal(0).contains("set after_commit_seq to 2 or higher"));
        assert!(refusal(2).contains("set after_commit_seq to 8 or higher"));
        for (from, to, after, expected) in [
            (at(4), at(4), 0, 4),
            (at(9), at(60), 0, 9),
            (start, at(60), 8, 9),
        ] {
            let found = journal.committed_for_replay(from, to, after).unwrap();
            assert_eq!(sequences(&found), [expected]);
        }
    }

    /// A savepoint name may be used again; the newest one is meant.
    #[test]
    fn rollback_to_savepoint_uses_the_newest_of_a_reused_name() {
        let entry = recovered(1, "acme", Utc::now()).entries.remove(0);
        let mut tx = TransactionJournalEntry::new(Uuid::nil(), Uuid::nil(), NodeId::new(), 0);
        for sequence in 1..=3 {
            tx.create_savepoint("s".into());
            tx.add_entry(JournalEntry {
                sequence,
                ..entry.clone()
            });
        }
        assert_eq!(tx.rollback_to_savepoint("s"), Some(2));
        assert_eq!(tx.entries.len(), 2, "only the third write is undone");
        assert_eq!(tx.savepoints.len(), 3, "the savepoint itself stays");
    }

    #[tokio::test]
    async fn test_savepoints() {
        let journal = TransactionJournal::new();
        let tx_id = Uuid::new_v4();
        let session_id = Uuid::new_v4();
        let node_id = NodeId::new();

        journal
            .begin_transaction(tx_id, session_id, node_id, 0)
            .await
            .unwrap();

        // Log some statements
        for i in 0..3 {
            journal
                .log_statement(
                    tx_id,
                    format!("INSERT INTO t VALUES ({})", i),
                    vec![],
                    None,
                    Some(1),
                    1,
                )
                .await
                .unwrap();
        }

        // Create savepoint
        journal
            .create_savepoint(tx_id, "sp1".to_string())
            .await
            .unwrap();

        // Log more
        for i in 3..5 {
            journal
                .log_statement(
                    tx_id,
                    format!("INSERT INTO t VALUES ({})", i),
                    vec![],
                    None,
                    Some(1),
                    1,
                )
                .await
                .unwrap();
        }

        let j = journal.get_journal(&tx_id).await.unwrap();
        assert_eq!(j.entries.len(), 5);

        // Rollback to savepoint
        journal.rollback_to_savepoint(tx_id, "sp1").await.unwrap();

        let j = journal.get_journal(&tx_id).await.unwrap();
        assert_eq!(j.entries.len(), 3);
    }

    #[tokio::test]
    async fn test_stats() {
        let journal = TransactionJournal::new();
        let tx_id = Uuid::new_v4();
        let session_id = Uuid::new_v4();
        let node_id = NodeId::new();

        journal
            .begin_transaction(tx_id, session_id, node_id, 0)
            .await
            .unwrap();
        journal
            .log_statement(tx_id, "SELECT 1".to_string(), vec![], None, None, 1)
            .await
            .unwrap();

        let stats = journal.stats().await;
        assert_eq!(stats.active_transactions, 1);
        assert_eq!(stats.total_entries, 1);
        assert!(stats.enabled);
    }

    /// The global journal cap must bound the map even when transactions are
    /// never committed (the data-path auto-commit journaling pattern), evicting
    /// the oldest journals rather than growing without limit.
    #[tokio::test]
    async fn global_cap_evicts_oldest_journals() {
        let journal = TransactionJournal::new().with_max_journals(10);
        let node_id = NodeId::new();
        // Begin far more single-statement transactions than the cap, never
        // committing any — mirrors journal_write on the query path.
        for _ in 0..100 {
            let tx = Uuid::new_v4();
            journal
                .begin_transaction(tx, Uuid::new_v4(), node_id, 0)
                .await
                .unwrap();
            journal
                .log_statement(
                    tx,
                    "INSERT INTO t VALUES (1)".to_string(),
                    vec![],
                    None,
                    None,
                    1,
                )
                .await
                .unwrap();
        }
        // Bounded at the cap (not 100).
        let stats = journal.stats().await;
        assert!(
            stats.active_transactions <= 10,
            "journal map must stay within the cap, got {}",
            stats.active_transactions
        );
    }

    /// `begin_and_log` must produce exactly the journal that
    /// `begin_transaction` + `log_statement` produce (one lock acquisition
    /// instead of two is the only difference).
    #[tokio::test]
    async fn begin_and_log_matches_begin_then_log() {
        let node_id = NodeId::new();
        let session_id = Uuid::new_v4();
        let sql = "INSERT INTO t (a) VALUES ($1)".to_string();

        let two_step = TransactionJournal::new();
        let tx_two = Uuid::new_v4();
        two_step
            .begin_transaction(tx_two, session_id, node_id, 7)
            .await
            .unwrap();
        two_step
            .log_statement(
                tx_two,
                sql.clone(),
                vec![JournalValue::Int64(1)],
                Some(42),
                Some(1),
                3,
            )
            .await
            .unwrap();

        let fused = TransactionJournal::new();
        let tx_one = Uuid::new_v4();
        fused
            .begin_and_log(
                tx_one,
                session_id,
                node_id,
                7,
                sql.clone(),
                vec![JournalValue::Int64(1)],
                Some(42),
                Some(1),
                3,
            )
            .await
            .unwrap();

        let a = two_step.get_journal(&tx_two).await.unwrap();
        let b = fused.get_journal(&tx_one).await.unwrap();

        assert_eq!(a.session_id, b.session_id);
        assert_eq!(a.node_id, b.node_id);
        assert_eq!(a.start_lsn, b.start_lsn);
        assert_eq!(a.active, b.active);
        assert_eq!(a.has_mutations, b.has_mutations);
        assert!(b.has_mutations, "INSERT must mark the journal as mutating");
        assert_eq!(a.current_sequence, b.current_sequence);
        assert_eq!(a.entries.len(), b.entries.len());
        assert_eq!(a.entries[0].sequence, b.entries[0].sequence);
        assert_eq!(a.entries[0].statement, b.entries[0].statement);
        assert_eq!(a.entries[0].statement_type, b.entries[0].statement_type);
        assert_eq!(a.entries[0].result_checksum, b.entries[0].result_checksum);
        assert_eq!(a.entries[0].rows_affected, b.entries[0].rows_affected);
        assert_eq!(a.entries[0].duration_ms, b.entries[0].duration_ms);
        assert_eq!(a.entries[0].parameters.len(), b.entries[0].parameters.len());
    }

    /// `begin_and_log` is a no-op (Ok) when journaling is disabled, exactly
    /// like the two-step path.
    #[tokio::test]
    async fn begin_and_log_respects_disabled_journal() {
        let mut journal = TransactionJournal::new();
        journal.set_enabled(false);
        let tx = Uuid::new_v4();
        journal
            .begin_and_log(
                tx,
                Uuid::new_v4(),
                NodeId::new(),
                0,
                "INSERT INTO t VALUES (1)".to_string(),
                vec![],
                None,
                None,
                0,
            )
            .await
            .unwrap();
        assert!(journal.get_journal(&tx).await.is_none());
        assert_eq!(journal.active_count().await, 0);
    }

    /// `begin_and_log` must honour the global cap the same way the two-step
    /// path does (the auto-commit data path never commits).
    #[tokio::test]
    async fn begin_and_log_enforces_global_cap() {
        let journal = TransactionJournal::new().with_max_journals(10);
        let node_id = NodeId::new();
        for _ in 0..100 {
            journal
                .begin_and_log(
                    next_auto_commit_tx_id(),
                    Uuid::new_v4(),
                    node_id,
                    0,
                    "INSERT INTO t VALUES (1)".to_string(),
                    vec![],
                    None,
                    None,
                    0,
                )
                .await
                .unwrap();
        }
        assert!(
            journal.active_count().await <= 10,
            "journal map must stay within the cap"
        );
    }

    /// Eviction must drop the *oldest* journals first, deterministically —
    /// including when many journals are created inside the same clock tick
    /// (the auto-commit write path). The previous `started_at` sort broke
    /// timestamp ties in random `HashMap` iteration order and could evict the
    /// newest journals; the insertion-order index cannot.
    #[tokio::test]
    async fn eviction_drops_oldest_first_even_on_timestamp_ties() {
        let journal = TransactionJournal::new().with_max_journals(10);
        let node_id = NodeId::new();
        let mut ids = Vec::new();
        for _ in 0..12 {
            let tx = next_auto_commit_tx_id();
            ids.push(tx);
            journal
                .begin_and_log(
                    tx,
                    Uuid::new_v4(),
                    node_id,
                    0,
                    "INSERT INTO t VALUES (1)".to_string(),
                    vec![],
                    None,
                    None,
                    0,
                )
                .await
                .unwrap();
        }
        // Cap 10, evicting to 9 on each overflow: the two oldest are gone and
        // every later journal survives.
        for (i, tx) in ids.iter().enumerate().take(2) {
            assert!(
                journal.get_journal(tx).await.is_none(),
                "journal {} is among the oldest and must have been evicted",
                i
            );
        }
        for (i, tx) in ids.iter().enumerate().skip(2) {
            assert!(
                journal.get_journal(tx).await.is_some(),
                "journal {} is recent and must have been retained",
                i
            );
        }
    }

    /// Committing (or rolling back) must release the insertion-order slot too,
    /// otherwise the order index would leak one entry per transaction.
    #[tokio::test]
    async fn commit_and_rollback_release_order_index_slots() {
        let journal = TransactionJournal::new();
        let node_id = NodeId::new();
        for i in 0..200 {
            let tx = Uuid::new_v4();
            journal
                .begin_transaction(tx, Uuid::new_v4(), node_id, 0)
                .await
                .unwrap();
            journal
                .log_statement(tx, "SELECT 1".to_string(), vec![], None, None, 0)
                .await
                .unwrap();
            if i % 2 == 0 {
                journal.commit_transaction(tx).await.unwrap();
            } else {
                journal.rollback_transaction(tx).await.unwrap();
            }
        }
        assert_eq!(journal.active_count().await, 0);
        assert_eq!(
            journal.order_index_len().await,
            0,
            "order index must not retain slots for finished transactions"
        );
    }

    /// The auto-commit id source must stay unique and keep the v4 UUID shape
    /// (the id is rendered into replay logs and error strings).
    #[test]
    fn auto_commit_tx_ids_are_unique_and_v4_shaped() {
        let mut seen = std::collections::HashSet::new();
        for _ in 0..10_000 {
            let id = next_auto_commit_tx_id();
            assert_eq!(id.get_version_num(), 4, "must render as a v4 UUID");
            assert_eq!(
                id.as_bytes()[8] & 0xc0,
                0x80,
                "must carry the RFC 4122 variant bits"
            );
            assert!(seen.insert(id), "auto-commit tx ids must be unique");
        }
    }

    #[test]
    fn statement_type_from_sql_matches_all_keywords() {
        for (sql, expected) in [
            ("select * from t", StatementType::Select),
            ("  SELECT 1", StatementType::Select),
            ("insert into t values (1)", StatementType::Insert),
            ("UPDATE t SET x = 1", StatementType::Update),
            ("delete from t", StatementType::Delete),
            ("CREATE TABLE t(id int)", StatementType::Ddl),
            ("alter table t add x int", StatementType::Ddl),
            ("DROP TABLE t", StatementType::Ddl),
            ("begin", StatementType::Transaction),
            ("COMMIT", StatementType::Transaction),
            ("rollback", StatementType::Transaction),
            ("savepoint sp", StatementType::Transaction),
            ("set work_mem = '4MB'", StatementType::Set),
            ("EXPLAIN SELECT 1", StatementType::Other),
            ("   ", StatementType::Other),
        ] {
            assert_eq!(StatementType::from_sql(sql), expected, "{sql:?}");
        }
    }

    #[tokio::test]
    async fn entries_in_window_handles_reversed_and_partial_runs() {
        let j = TransactionJournal::new();
        let now = chrono::Utc::now();
        let t0 = now - chrono::Duration::seconds(30);
        let t1 = now - chrono::Duration::seconds(20);
        let t2 = now - chrono::Duration::seconds(10);
        let t3 = now;

        // Reversed window short-circuits cleanly.
        assert!(j.entries_in_window(t3, t0).await.is_empty());

        let tx_id = Uuid::new_v4();
        let mut tx = TransactionJournalEntry::new(tx_id, Uuid::new_v4(), NodeId::new(), 0);
        for (seq, ts) in [(1, t0), (2, t2), (3, t1), (4, t3)] {
            tx.add_entry(JournalEntry {
                sequence: seq,
                statement: format!("INSERT INTO t VALUES ({seq})"),
                parameters: Vec::new(),
                param_types: Vec::new(),
                result_checksum: None,
                rows_affected: Some(1),
                timestamp: ts,
                statement_type: StatementType::Insert,
                duration_ms: 1,
                outcome: StatementOutcome::Unobserved,
                protocol: WireProtocol::Simple,
            });
        }
        j.record_committed(tx, "COMMIT").await;

        let mid = j.entries_in_window(t1, t2).await;
        assert_eq!(mid.len(), 2);
        assert_eq!(mid[0].1.sequence, 3);
        assert_eq!(mid[1].1.sequence, 2);

        let all = j.entries_in_window(t0, t3).await;
        let seqs: Vec<u64> = all.into_iter().map(|(_, e)| e.sequence).collect();
        assert_eq!(seqs, vec![1, 3, 2, 4]);
    }

    #[test]
    fn session_settings_shares_arc_and_matches_btree_json() {
        let empty = SessionSettings::new();
        let from_empty = SessionSettings::from(BTreeMap::new());
        assert_eq!(empty, from_empty);
        assert!(empty.0.is_none());
        assert!(from_empty.0.is_none());
        assert_eq!(empty, BTreeMap::new());

        let map = BTreeMap::from([
            ("application_name".to_string(), "pgbench".to_string()),
            ("search_path".to_string(), "public".to_string()),
        ]);
        let s1 = SessionSettings::from(map.clone());
        let s2 = s1.clone();
        assert!(std::ptr::eq(
            Arc::as_ptr(s1.0.as_ref().unwrap()),
            Arc::as_ptr(s2.0.as_ref().unwrap()),
        ));
        assert_eq!(s1, map);
        assert_eq!(map, s1);

        let json_settings = serde_json::to_string(&s1).unwrap();
        let json_map = serde_json::to_string(&map).unwrap();
        assert_eq!(json_settings, json_map);
        let decoded: SessionSettings = serde_json::from_str(&json_settings).unwrap();
        assert_eq!(decoded, s1);
    }
}
