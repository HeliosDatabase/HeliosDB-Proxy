//! TR-07 capture: turn what a session sends and what the backend answers into
//! real transactions for the recovery journal.
//!
//! The data path used to journal every write as its own never-committed,
//! text-only, synthetic auto-commit transaction, after the response had been
//! relayed and without looking at it. This module replaces that with a small
//! per-session state machine:
//!
//! * the forward path **registers** what it is about to send (a simple-query
//!   string, or the `Parse`/`Bind`/`Execute` messages of an extended batch —
//!   including the bound parameter values, byte for byte);
//! * the relay **observes** the backend's response (each `CommandComplete`
//!   tag, any `ErrorResponse`, and the `ReadyForQuery` status byte);
//! * [`SessionCapture::observe`] reconciles the two into journal operations:
//!   open a transaction on `BEGIN`, log each statement the backend actually
//!   completed with its outcome, apply `SAVEPOINT` / `ROLLBACK TO`, commit or
//!   roll back on the backend's own closing tag, and record an auto-commit
//!   statement (or an implicit multi-statement transaction) as one committed
//!   transaction.
//!
//! Only the backend's verdict decides what is committed: a statement is
//! journaled when its `CommandComplete` was seen, a transaction is committed
//! when the tag that closed it was `COMMIT`. A `COMMIT` issued in an aborted
//! transaction returns `ROLLBACK` and is treated as one.
//!
//! What is captured is the set of statements that changed data: DML, DDL and
//! the control statements needed to reproduce savepoint structure. Reads are
//! not journaled (a read with side effects — `nextval`, `set_config`, a
//! volatile function — is therefore not reproduced; see the docs). A
//! `COPY ... FROM STDIN` and an `EXECUTE` of a session-scoped prepared
//! statement cannot be reproduced from the journal; the transaction is kept
//! but marked incomplete so committed-history replay refuses it rather than
//! apply it partially.
//!
//! The state machine is pure (no I/O, no async) so every transition is unit
//! tested; [`apply_ops`] applies the resulting operations to the journal.

use crate::protocol::contains_ci;
use crate::transaction_journal::{
    next_auto_commit_tx_id, JournalValue, NewEntry, SourceIdentity, StatementOutcome,
    TransactionJournal, TransactionJournalEntry, WireProtocol,
};
use crate::NodeId;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Instant;
use uuid::Uuid;

/// Transaction-control statement, as far as the journal cares.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Control {
    /// `BEGIN` / `START TRANSACTION`.
    Begin,
    /// `COMMIT` / `END`.
    Commit,
    /// `ROLLBACK` / `ABORT` (whole transaction).
    Rollback,
    /// `SAVEPOINT name`.
    Savepoint(String),
    /// `RELEASE [SAVEPOINT] name`.
    Release(String),
    /// `ROLLBACK [WORK|TRANSACTION] TO [SAVEPOINT] name`.
    RollbackTo(String),
    /// `PREPARE TRANSACTION 'gid'` — ends the local transaction without
    /// committing it; its later `COMMIT PREPARED` can come from any session,
    /// so two-phase transactions are not tracked as committed history.
    PrepareTransaction,
    /// `COMMIT PREPARED` / `ROLLBACK PREPARED`: no effect on this session's
    /// transaction state.
    Passive,
}

/// What a statement means to the journal.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StmtKind {
    /// Not journaled.
    Read,
    /// Data or schema change: journaled with its outcome.
    Write,
    /// Transaction control: drives the state machine.
    Control(Control),
    /// `COPY ... FROM`: executed, but its data never passes through the
    /// journal. Journaled and marks the transaction incomplete.
    Copy,
    /// `EXECUTE name`: a session-scoped prepared statement the journal
    /// cannot reproduce on another connection. Journaled and marks the
    /// transaction incomplete. So is a statement whose first word holds a
    /// non-ASCII character other than a space ([`first_word_not_ascii`]:
    /// HeliosDB-Lite reads `ınsert` as `INSERT`) and (in builds with a result
    /// cache) one whose first word lies behind text PostgreSQL and
    /// HeliosDB-Nano/Lite read differently (`sql_text::leading_rest`): what
    /// it does depends on the backend.
    Opaque,
}

impl StmtKind {
    fn is_journaled(&self) -> bool {
        matches!(self, StmtKind::Write | StmtKind::Copy | StmtKind::Opaque)
    }
    fn incomplete_reason(&self) -> Option<&'static str> {
        match self {
            StmtKind::Copy => Some("COPY ... FROM data is not captured by the journal"),
            StmtKind::Opaque => Some(
                "EXECUTE of a session-scoped prepared statement, or a statement the backends \
                 read differently, cannot be reproduced",
            ),
            _ => None,
        }
    }
}

/// The first SQL word (ASCII letters/digits/underscore) and the remainder.
fn first_word(s: &str) -> (&str, &str) {
    let end = s
        .bytes()
        .position(|b| !(b.is_ascii_alphanumeric() || b == b'_'))
        .unwrap_or(s.len());
    (&s[..end], &s[end..])
}

fn word_eq(word: &str, kw: &str) -> bool {
    word.len() == kw.len() && word.eq_ignore_ascii_case(kw)
}

/// Whether the first word of `s` (a statement from its first word) holds a
/// character that is neither ASCII nor a (Unicode) space. HeliosDB-Lite
/// (sqlparser) matches a keyword upper-cased the Unicode way, so
/// `ınsert ınto kv …` (a dotless `ı`, as a Turkish-locale `toLowerCase()`
/// writes it) is an INSERT there, while the proxy reads keywords as ASCII:
/// what such a statement is, is unknown.
pub(crate) fn first_word_not_ascii(s: &str) -> bool {
    let (_, rest) = first_word(s);
    rest.chars()
        .next()
        .is_some_and(|c| !c.is_ascii() && !c.is_whitespace())
}

/// Savepoint name: the next identifier, optionally quoted, after `rest`.
fn savepoint_name(rest: &str) -> String {
    let rest = rest.trim_start();
    if let Some(q) = rest.strip_prefix('"') {
        let end = q.find('"').unwrap_or(q.len());
        return q[..end].to_string();
    }
    let (w, _) = first_word(rest);
    w.to_string()
}

/// `sql` past its leading whitespace and comments, a Unicode space (U+00A0,
/// U+3000, …) included: HeliosDB-Nano and HeliosDB-Lite read one as
/// whitespace and run the statement after it (`\u{a0}UPDATE kv …` writes
/// `kv` there), while PostgreSQL fails such a statement.
fn statement_body(sql: &str) -> &str {
    let mut s = crate::protocol::skip_leading_comments(sql);
    loop {
        let rest = s.trim_start_matches(char::is_whitespace);
        if rest.len() == s.len() {
            return s;
        }
        s = crate::protocol::skip_leading_comments(rest);
    }
}

/// Classify one statement (no interior `;`).
fn classify_single(sql: &str) -> StmtKind {
    // The result caches' lexer reads the leading comments first (R6-3): when
    // the backends may end one in different places, the first word below is
    // PostgreSQL's reading only (`/* purge /tmp/* entries */ DELETE FROM s`
    // is an unterminated comment there and a DELETE on HeliosDB-Nano), so
    // the statement is one the journal cannot reproduce, and its C-02 scope
    // is unknown (everything is invalidated).
    #[cfg(any(feature = "query-cache", feature = "edge-proxy"))]
    if crate::sql_text::leading_rest(sql) {
        return StmtKind::Opaque;
    }
    let s = statement_body(sql);
    // EXPLAIN ANALYZE runs the statement it explains: that statement decides
    // (an unreadable one is opaque, fail closed). Only an EXPLAIN is peeled.
    #[cfg(any(feature = "query-cache", feature = "edge-proxy"))]
    let s = if word_eq(first_word(s).0, "EXPLAIN") {
        match crate::sql_lex::explain_innermost(s) {
            Some(inner) => inner,
            None => return StmtKind::Opaque,
        }
    } else {
        s
    };
    // A first word the proxy cannot read as HeliosDB-Lite does: a statement
    // the journal cannot reproduce, of unknown scope.
    if first_word_not_ascii(s) {
        return StmtKind::Opaque;
    }
    // This comment edge case was already classified as a replayable read by
    // the journal's backend boundary reconciliation. Keep that behavior:
    // the unknown-function guard below only addresses executable calls.
    // Only a text whose last byte past ASCII whitespace is `/` (or is not
    // ASCII, where the Unicode trim decides) can end that way: every other
    // statement skips the trim.
    if s.bytes()
        .rev()
        .find(|b| !b.is_ascii_whitespace())
        .is_some_and(|b| b == b'/' || !b.is_ascii())
        && s.trim_end().ends_with("/* /* */")
    {
        return StmtKind::Read;
    }
    let (w, rest) = first_word(s);
    let (w2, rest2) = first_word(rest.trim_start());
    let first_upper = w.as_bytes().first().map(|b| b & !0x20).unwrap_or(0);
    match first_upper {
        b'B' if word_eq(w, "BEGIN") => return StmtKind::Control(Control::Begin),
        b'S' if word_eq(w, "START") => return StmtKind::Control(Control::Begin),
        b'C' if word_eq(w, "COMMIT") => {
            return if word_eq(w2, "PREPARED") {
                StmtKind::Control(Control::Passive)
            } else {
                StmtKind::Control(Control::Commit)
            };
        }
        b'E' if word_eq(w, "END") => {
            return if word_eq(w2, "PREPARED") {
                StmtKind::Control(Control::Passive)
            } else {
                StmtKind::Control(Control::Commit)
            };
        }
        b'R' if word_eq(w, "ROLLBACK") => {
            if word_eq(w2, "PREPARED") {
                return StmtKind::Control(Control::Passive);
            }
            // ROLLBACK [WORK|TRANSACTION] TO [SAVEPOINT] name
            let mut w2 = w2;
            let mut rest2 = rest2;
            if word_eq(w2, "WORK") || word_eq(w2, "TRANSACTION") {
                let (a, b) = first_word(rest2.trim_start());
                w2 = a;
                rest2 = b;
            }
            if word_eq(w2, "TO") {
                let after = rest2.trim_start();
                let (w3, rest3) = first_word(after);
                let name = if word_eq(w3, "SAVEPOINT") {
                    savepoint_name(rest3)
                } else {
                    savepoint_name(after)
                };
                return StmtKind::Control(Control::RollbackTo(name));
            }
            return StmtKind::Control(Control::Rollback);
        }
        b'A' if word_eq(w, "ABORT") => {
            if word_eq(w2, "PREPARED") {
                return StmtKind::Control(Control::Passive);
            }
            let mut w2 = w2;
            let mut rest2 = rest2;
            if word_eq(w2, "WORK") || word_eq(w2, "TRANSACTION") {
                let (a, b) = first_word(rest2.trim_start());
                w2 = a;
                rest2 = b;
            }
            if word_eq(w2, "TO") {
                let after = rest2.trim_start();
                let (w3, rest3) = first_word(after);
                let name = if word_eq(w3, "SAVEPOINT") {
                    savepoint_name(rest3)
                } else {
                    savepoint_name(after)
                };
                return StmtKind::Control(Control::RollbackTo(name));
            }
            return StmtKind::Control(Control::Rollback);
        }
        b'S' if word_eq(w, "SAVEPOINT") => {
            return StmtKind::Control(Control::Savepoint(savepoint_name(rest)));
        }
        b'R' if word_eq(w, "RELEASE") => {
            let name = if word_eq(w2, "SAVEPOINT") {
                savepoint_name(rest2)
            } else {
                savepoint_name(rest)
            };
            return StmtKind::Control(Control::Release(name));
        }
        b'P' if word_eq(w, "PREPARE") => {
            return if word_eq(w2, "TRANSACTION") {
                StmtKind::Control(Control::PrepareTransaction)
            } else {
                // PREPARE name AS ... defines a session-scoped statement; the
                // definition itself changes no data.
                StmtKind::Read
            };
        }
        b'E' if word_eq(w, "EXECUTE") => return StmtKind::Opaque,
        b'C' if word_eq(w, "COPY") => {
            // COPY ... FROM loads rows; COPY ... TO only reads.
            return if contains_ci(s, " FROM ")
                || contains_ci(s, " FROM\n")
                || contains_ci(s, " FROM\t")
            {
                StmtKind::Copy
            } else {
                StmtKind::Read
            };
        }
        b'W' if word_eq(w, "WITH") => {
            // Upper-cased the Unicode way when it is not ASCII, as HeliosDB-Lite
            // matches keywords: `ınsert` (a dotless `ı`) holds `INSERT` then.
            let upper_text;
            let text = if s.is_ascii() {
                s
            } else {
                upper_text = s.to_uppercase();
                upper_text.as_str()
            };
            return if ["INSERT", "UPDATE", "DELETE", "MERGE"]
                .iter()
                .any(|kw| contains_ci(text, kw))
            {
                StmtKind::Write
            } else {
                StmtKind::Read
            };
        }
        b'I' if word_eq(w, "INSERT") || word_eq(w, "IMPORT") => return StmtKind::Write,
        b'U' if word_eq(w, "UPDATE") => return StmtKind::Write,
        b'D' if word_eq(w, "DELETE") || word_eq(w, "DROP") || word_eq(w, "DO") => {
            return StmtKind::Write;
        }
        b'M' if word_eq(w, "MERGE") => return StmtKind::Write,
        b'C' if word_eq(w, "CREATE") || word_eq(w, "COMMENT") || word_eq(w, "CALL") => {
            return StmtKind::Write;
        }
        b'A' if word_eq(w, "ALTER") => return StmtKind::Write,
        b'T' if word_eq(w, "TRUNCATE") => return StmtKind::Write,
        b'G' if word_eq(w, "GRANT") => return StmtKind::Write,
        b'R' if word_eq(w, "REVOKE") || word_eq(w, "REFRESH") || word_eq(w, "REASSIGN") => {
            return StmtKind::Write;
        }
        b'S' if word_eq(w, "SECURITY") => return StmtKind::Write,
        _ => {}
    }
    // A SQL function call must contain an opening parenthesis. If none is
    // present, no function can be exposed by either PostgreSQL string reading,
    // so avoid walking both readings for the common call-free statement.
    // Keep the full fail-closed scanner whenever one is present.
    if memchr::memchr(b'(', sql.as_bytes()).is_none() {
        return StmtKind::Read;
    }
    read_unless_it_calls(sql)
}

/// A statement no keyword above made a write: a read, unless it calls
/// something other than SQL syntax that takes parentheses (a function may
/// write). Kept out of line so that `classify_single` does not carry the
/// lexer's frame for the statements a keyword decides. The Criterion gate
/// of 2026-11-17 measured no gain from it (`cache/classify/begin`).
#[inline(never)]
fn read_unless_it_calls(sql: &str) -> StmtKind {
    if crate::replay_sql::all_calls_satisfy(sql, |word| {
        [
            "AS", "EXPLAIN", "IN", "EXISTS", "OVER", "FILTER", "CAST", "ROW",
        ]
        .iter()
        .any(|keyword| word.text.eq_ignore_ascii_case(keyword))
    })
    .unwrap_or(false)
    {
        StmtKind::Read
    } else {
        StmtKind::Opaque
    }
}

/// Split a simple-query string into statements on `;` outside quotes,
/// dollar-quoted strings and comments (a `--` comment ends at `\n` or `\r`,
/// as PostgreSQL ends it; HeliosDB-Nano runs on to `\n`, so this splits at
/// least where either does). Returns the string itself when it holds a
/// single statement.
fn for_each_statement<'a>(sql: &'a str, mut on_part: impl FnMut(&'a str)) {
    let b = sql.as_bytes();
    let mut emitted = false;
    let mut start = 0usize;
    let mut i = 0usize;
    while i < b.len() {
        match b[i] {
            b'\'' | b'"' => {
                let q = b[i];
                i += 1;
                while i < b.len() {
                    if b[i] == q {
                        if i + 1 < b.len() && b[i + 1] == q {
                            i += 2;
                            continue;
                        }
                        break;
                    }
                    i += 1;
                }
            }
            // PostgreSQL ends a `--` comment at `\n` or `\r`: in
            // `SELECT 1 -- x\r; DELETE FROM b` it runs the DELETE.
            b'-' if i + 1 < b.len() && b[i + 1] == b'-' => {
                while i < b.len() && b[i] != b'\n' && b[i] != b'\r' {
                    i += 1;
                }
            }
            b'/' if i + 1 < b.len() && b[i + 1] == b'*' => {
                i += 2;
                while i + 1 < b.len() && !(b[i] == b'*' && b[i + 1] == b'/') {
                    i += 1;
                }
                i += 1;
            }
            // `$tag$ … $tag$`, with PostgreSQL's tag rule: empty, or a letter,
            // `_` or a non-ASCII byte, then those or digits (`$é$` is a tag,
            // `$1$` is not). A `$` that continues an identifier (`a$b$`,
            // `a$$`) opens nothing: PostgreSQL's lexer reads it as part of the
            // name, and `SELECT 1 AS a$$ ; UPDATE b …` runs the UPDATE. Where
            // HeliosDB-Nano or HeliosDB-Lite open one otherwise, the result
            // caches' lexer reads backend-ambiguous text instead.
            b'$' if i == 0 || !crate::replay_sql::ident_cont(b[i - 1]) => {
                let tag_end = b[i + 1..]
                    .iter()
                    .position(|&c| c == b'$')
                    .map(|p| i + 1 + p);
                if let Some(te) = tag_end {
                    let tag = &b[i..=te];
                    let inner = &tag[1..tag.len() - 1];
                    if inner
                        .first()
                        .is_none_or(|&c| crate::replay_sql::ident_start(c))
                        && inner
                            .iter()
                            .all(|&c| crate::replay_sql::ident_start(c) || c.is_ascii_digit())
                    {
                        let mut j = te + 1;
                        let mut closed = false;
                        while j + tag.len() <= b.len() {
                            if &b[j..j + tag.len()] == tag {
                                i = j + tag.len() - 1;
                                closed = true;
                                break;
                            }
                            j += 1;
                        }
                        if !closed {
                            i = b.len();
                        }
                    }
                }
            }
            b';' => {
                let piece = sql[start..i].trim();
                if !piece.is_empty() {
                    emitted = true;
                    on_part(piece);
                }
                start = i + 1;
            }
            _ => {}
        }
        i += 1;
    }
    let tail = sql[start.min(sql.len())..].trim();
    if !tail.is_empty() {
        emitted = true;
        on_part(tail);
    }
    if !emitted {
        on_part(sql.trim());
    }
}

pub fn split_statements(sql: &str) -> Vec<&str> {
    let mut out = Vec::new();
    for_each_statement(sql, |piece| out.push(piece));
    out
}

/// Classify a statement string. A multi-statement string classifies as the
/// strongest of its parts (`Copy` > `Opaque` > `Write` > `Read`); control
/// statements inside a multi-statement string are not modelled individually —
/// the backend's `ReadyForQuery` status and closing tag decide the
/// transaction transition instead, and the string is journaled whole.
pub fn classify(sql: &str) -> (StmtKind, bool) {
    // Fast path: when there is no `;` byte, there is guaranteed to be a single
    // statement, so avoid walking the statement splitter entirely.
    if memchr::memchr(b';', sql.as_bytes()).is_none() {
        return (classify_single(sql.trim()), false);
    }
    let mut count = 0usize;
    let mut kind = StmtKind::Read;
    for_each_statement(sql, |p| {
        count += 1;
        let k = classify_single(p);
        if count == 1 {
            kind = k;
        } else {
            kind = match (std::mem::replace(&mut kind, StmtKind::Read), k) {
                (StmtKind::Copy, _) | (_, StmtKind::Copy) => StmtKind::Copy,
                (StmtKind::Opaque, _) | (_, StmtKind::Opaque) => StmtKind::Opaque,
                (StmtKind::Write, _) | (_, StmtKind::Write) => StmtKind::Write,
                (StmtKind::Control(c), _) | (_, StmtKind::Control(c)) => StmtKind::Control(c),
                (StmtKind::Read, StmtKind::Read) => StmtKind::Read,
            };
        }
    });
    if count <= 1 {
        return (kind, false);
    }
    // A multi-statement string that is only control (e.g. "BEGIN; COMMIT")
    // is handled by the status reconciliation, not per control.
    let kind = match kind {
        StmtKind::Control(_) => StmtKind::Read,
        k => k,
    };
    (kind, true)
}

/// One `CommandComplete`-class completion the backend produced.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Completion {
    /// `CommandComplete` with this tag.
    Tag(String),
    /// `PortalSuspended` (an `Execute` with a row limit did not finish).
    Suspended,
    /// `EmptyQueryResponse`.
    Empty,
}

/// What the relay observed for one request/response cycle.
#[derive(Debug, Clone, Default)]
pub struct ResponseOutcome {
    /// `ReadyForQuery` status byte (`I` / `T` / `E`).
    pub status: u8,
    /// Completions in the order the backend sent them.
    pub completions: Vec<Completion>,
    /// `(sqlstate, message)` of the first `ErrorResponse`, if any.
    pub error: Option<(String, String)>,
}

impl ResponseOutcome {
    /// A status-only observation (nothing was registered for this cycle).
    pub fn status_only(status: u8) -> Self {
        Self {
            status,
            completions: Vec::new(),
            error: None,
        }
    }

    fn last_tag(&self) -> Option<&str> {
        self.completions.iter().rev().find_map(|c| match c {
            Completion::Tag(t) => Some(t.as_str()),
            _ => None,
        })
    }
}

/// A prepared statement the session parsed (extended protocol).
#[derive(Debug)]
struct Prepared {
    /// Statement text; `None` for a read (never journaled, so never copied).
    sql: Option<Arc<str>>,
    kind: StmtKind,
    multi: bool,
    param_types: Vec<u32>,
}

/// A bound portal awaiting `Execute`.
#[derive(Debug)]
struct Portal {
    prepared: Arc<Prepared>,
    params: Vec<JournalValue>,
    /// An `Execute` has already been issued on this portal in this
    /// transaction: a further `Execute` continues the same statement
    /// (after `PortalSuspended`) and must not be journaled twice.
    executed: bool,
}

/// A statement sent to the backend, awaiting its outcome.
#[derive(Debug)]
struct Pending {
    sql: Arc<str>,
    kind: StmtKind,
    multi: bool,
    params: Vec<JournalValue>,
    param_types: Vec<u32>,
    protocol: WireProtocol,
    /// Index among the `Execute`s of the batch (simple protocol: 0).
    exec_index: usize,
    started: Instant,
    /// The statement exceeded `max_statement_bytes`; its text was not kept.
    oversize: bool,
}

#[derive(Debug)]
struct OpenTx {
    tx_id: Uuid,
    aborted: bool,
}

/// Journal operation produced by [`SessionCapture::observe`].
#[derive(Debug, Clone, PartialEq)]
pub enum JournalOp {
    /// Open an active journal for an explicit transaction.
    Begin { tx_id: Uuid },
    /// Append a completed statement to an active journal.
    Log { tx_id: Uuid, entry: NewEntry },
    /// Record a savepoint.
    Savepoint { tx_id: Uuid, name: String },
    /// Roll the journal back to a savepoint (truncates later entries).
    RollbackTo { tx_id: Uuid, name: String },
    /// Mark the active journal incomplete.
    Incomplete { tx_id: Uuid, reason: String },
    /// The backend committed the transaction with this tag.
    Commit { tx_id: Uuid, tag: String },
    /// The backend rolled the transaction back (or it was lost).
    Rollback { tx_id: Uuid },
    /// A two-phase transaction committed, possibly from another session.
    /// Its writes are not replayable journal history, but caches must expire.
    PreparedCommitted,
    /// An auto-commit statement or an implicit multi-statement transaction
    /// committed: record it as one committed transaction.
    AutoCommit {
        entries: Vec<NewEntry>,
        tag: String,
        incomplete: Option<String>,
    },
}

/// Per-session capture state.
#[derive(Debug)]
pub struct SessionCapture {
    prev_status: u8,
    open: Option<OpenTx>,
    prepared: HashMap<String, Arc<Prepared>>,
    unnamed: Option<Arc<Prepared>>,
    portals: HashMap<String, Portal>,
    pending: Vec<Pending>,
    execs: usize,
    max_statement_bytes: usize,
    /// Operations produced by a synchronous `discard` (a synthesized
    /// `ReadyForQuery`), emitted ahead of the next `observe`.
    deferred: Vec<JournalOp>,
    /// The explicit transaction being journaled for this session, built
    /// here and handed to the shared journal only when it commits (see
    /// [`apply_ops`]).
    active: Option<TransactionJournalEntry>,
    raw_prepared_published: usize,
}

impl Default for SessionCapture {
    fn default() -> Self {
        Self::new(1024 * 1024)
    }
}

impl NewEntry {
    fn from_pending(p: &Pending, outcome: StatementOutcome) -> Self {
        NewEntry {
            statement: if p.oversize {
                String::new()
            } else {
                p.sql.to_string()
            },
            parameters: p.params.clone(),
            param_types: p.param_types.clone(),
            result_checksum: None,
            rows_affected: outcome.rows_affected(),
            duration_ms: p.started.elapsed().as_millis() as u64,
            outcome,
            protocol: p.protocol,
        }
    }
}

enum Resolved {
    Ok(String),
    Failed(String, String),
    Unresolved,
}

impl SessionCapture {
    /// `max_statement_bytes`: a statement text longer than this is journaled
    /// as an empty statement and marks its transaction incomplete.
    pub fn new(max_statement_bytes: usize) -> Self {
        Self {
            prev_status: b'I',
            open: None,
            prepared: HashMap::new(),
            unnamed: None,
            portals: HashMap::new(),
            pending: Vec::new(),
            execs: 0,
            max_statement_bytes: max_statement_bytes.max(1),
            deferred: Vec::new(),
            active: None,
            raw_prepared_published: 0,
        }
    }

    /// Whether an explicit transaction is being captured.
    pub fn in_transaction(&self) -> bool {
        self.open.is_some()
    }

    /// Whether anything registered in this cycle needs its outcome.
    pub fn armed(&self) -> bool {
        !self.pending.is_empty()
    }

    /// Start a request/response cycle (a simple query, or an extended batch
    /// up to its `Sync`). Any stale registration is dropped: the client loop
    /// is strictly request → response per session, so a leftover means the
    /// previous cycle's response was synthesized without observing it.
    pub fn begin_cycle(&mut self) {
        self.raw_prepared_published = 0;
        self.pending.clear();
        self.execs = 0;
    }

    /// Register a simple-query string. Returns `true` when its outcome must
    /// be observed (it is a write, a COPY, an EXECUTE or transaction control).
    pub fn register_simple(&mut self, sql: &str) -> bool {
        let (kind, multi) = classify(sql);
        if kind == StmtKind::Read {
            return false;
        }
        let oversize = sql.len() > self.max_statement_bytes;
        self.pending.push(Pending {
            sql: if oversize {
                Arc::from("")
            } else {
                Arc::from(sql)
            },
            kind,
            multi,
            params: Vec::new(),
            param_types: Vec::new(),
            protocol: WireProtocol::Simple,
            exec_index: 0,
            started: Instant::now(),
            oversize,
        });
        true
    }

    /// Register a `Parse` (`name`, statement text, declared parameter OIDs).
    pub fn note_parse(&mut self, name: &str, sql: &str, param_types: Vec<u32>) {
        let (kind, multi) = classify(sql);
        let prepared = Arc::new(Prepared {
            sql: if kind == StmtKind::Read {
                None
            } else if sql.len() > self.max_statement_bytes {
                Some(Arc::from(""))
            } else {
                Some(Arc::from(sql))
            },
            kind,
            multi,
            param_types,
        });
        if name.is_empty() {
            self.unnamed = Some(prepared);
        } else {
            self.prepared.insert(name.to_string(), prepared);
        }
    }

    /// Register a `Bind` from its raw payload. Parameter values of a
    /// journaled statement are copied byte for byte with their format.
    pub fn note_bind(&mut self, payload: &[u8]) {
        let Some((portal, stmt, rest)) = bind_head(payload) else {
            return;
        };
        let prepared = if stmt.is_empty() {
            self.unnamed.clone()
        } else {
            self.prepared.get(stmt).cloned()
        };
        let Some(prepared) = prepared else {
            self.portals.remove(portal);
            return;
        };
        if !prepared.kind.is_journaled() && !matches!(prepared.kind, StmtKind::Control(_)) {
            self.portals.remove(portal);
            return;
        }
        let params = bind_params(rest).unwrap_or_default();
        self.portals.insert(
            portal.to_string(),
            Portal {
                prepared,
                params,
                executed: false,
            },
        );
    }

    /// Register an `Execute` of `portal`. Returns `true` when its outcome
    /// must be observed.
    pub fn note_execute(&mut self, portal: &str) -> bool {
        let exec_index = self.execs;
        self.execs += 1;
        let Some(p) = self.portals.get_mut(portal) else {
            return false;
        };
        if p.executed {
            // Continuation of a suspended portal: same statement, not a new one.
            return false;
        }
        p.executed = true;
        let prepared = p.prepared.clone();
        let sql = prepared.sql.clone().unwrap_or_else(|| Arc::from(""));
        let oversize = prepared.sql.as_deref() == Some("") && prepared.kind.is_journaled();
        self.pending.push(Pending {
            sql,
            kind: prepared.kind.clone(),
            multi: prepared.multi,
            params: std::mem::take(&mut p.params),
            param_types: prepared.param_types.clone(),
            protocol: WireProtocol::Extended,
            exec_index,
            started: Instant::now(),
            oversize,
        });
        true
    }

    /// Register a `Close` (`'S'` statement / `'P'` portal).
    pub fn note_close(&mut self, payload: &[u8]) {
        let Some(&kind) = payload.first() else {
            return;
        };
        let rest = &payload[1..];
        let end = rest.iter().position(|&b| b == 0).unwrap_or(rest.len());
        let name = std::str::from_utf8(&rest[..end]).unwrap_or("");
        match kind {
            b'S' => {
                if name.is_empty() {
                    self.unnamed = None;
                } else {
                    self.prepared.remove(name);
                }
            }
            b'P' => {
                self.portals.remove(name);
            }
            _ => {}
        }
    }

    fn resolve(p: &Pending, outcome: &ResponseOutcome) -> Resolved {
        match p.protocol {
            WireProtocol::Simple => match &outcome.error {
                Some((code, msg)) => Resolved::Failed(code.clone(), msg.clone()),
                None => Resolved::Ok(outcome.last_tag().unwrap_or("").to_string()),
            },
            WireProtocol::Extended => match outcome.completions.get(p.exec_index) {
                Some(Completion::Tag(t)) => Resolved::Ok(t.clone()),
                Some(Completion::Suspended) => Resolved::Ok("SUSPENDED".to_string()),
                Some(Completion::Empty) => Resolved::Unresolved,
                None => match &outcome.error {
                    Some((code, msg)) if p.exec_index == outcome.completions.len() => {
                        Resolved::Failed(code.clone(), msg.clone())
                    }
                    _ => Resolved::Unresolved,
                },
            },
        }
    }

    /// Mark only newly raw-applied tags that still exist in bounded held
    /// metadata. Actual cycle/discard/close boundaries reset this ownership.
    pub(crate) fn note_raw_prepared_published(&mut self, applied: usize, retained: usize) {
        self.raw_prepared_published = self
            .raw_prepared_published
            .saturating_add(applied)
            .min(retained);
    }

    /// Reconcile the registered statements with the backend's response and
    /// return the journal operations to apply. Also clears the cycle.
    pub fn observe(&mut self, outcome: &ResponseOutcome) -> Vec<JournalOp> {
        self.observe_inner(outcome, false)
    }

    /// Apply only proven completed extended transaction boundaries. A plain
    /// DML completion does not end the implicit transaction before Sync.
    /// Keep later Execute positions, portals and errors for the real RFQ.
    pub(crate) fn observe_committed_prefix(
        &mut self,
        outcome: &mut ResponseOutcome,
        mut proven: usize,
    ) -> Vec<JournalOp> {
        if self
            .pending
            .iter()
            .any(|p| p.protocol == WireProtocol::Simple)
        {
            // A sole ordinary simple COMMIT is provable without inventing an
            // RFQ. A multi-string/mixed registration cannot be partitioned.
            let sole_commit = self.pending.len() == 1
                && self.execs == 0
                && !self.pending[0].multi
                && matches!(self.pending[0].kind, StmtKind::Control(Control::Commit))
                && outcome.completions.len() == 1
                && proven >= 1
                && matches!(&outcome.completions[0], Completion::Tag(tag) if tag.eq_ignore_ascii_case("COMMIT"));
            if !sole_commit || self.raw_prepared_published > 0 {
                return Vec::new();
            }
            let portals = std::mem::take(&mut self.portals);
            let prefix = ResponseOutcome {
                status: b'I',
                completions: std::mem::take(&mut outcome.completions),
                error: None,
            };
            let ops = self.observe_inner(&prefix, true);
            self.portals = portals;
            return ops;
        }
        // A raw fallback's metadata may not map to Execute ordinals. Preserve
        // that unpartitionable tail until actual RFQ, including fresh suffixes.
        if self.raw_prepared_published > 0 {
            return Vec::new();
        }
        let mut ops = Vec::new();
        while let Some(at) = outcome.completions[..proven.min(outcome.completions.len())]
            .iter()
            .position(|completion| {
                matches!(completion, Completion::Tag(tag)
                    if tag.eq_ignore_ascii_case("COMMIT")
                        || tag.eq_ignore_ascii_case("COMMIT PREPARED"))
            })
        {
            let completed = at + 1;
            if completed > self.execs {
                // No registered extended execution proves this mapping.
                break;
            }
            let pending_at = self.pending.partition_point(|p| p.exec_index < completed);
            let mut future = self.pending.split_off(pending_at);
            let future_execs = self.execs - completed;
            let portals = std::mem::take(&mut self.portals);
            let suffix = outcome.completions.split_off(completed);
            let prefix = ResponseOutcome {
                status: b'I',
                completions: std::mem::replace(&mut outcome.completions, suffix),
                // An error following this successful explicit commit belongs
                // to the suffix and cannot undo the durable prefix.
                error: None,
            };
            ops.extend(self.observe_inner(&prefix, true));
            for p in &mut future {
                p.exec_index -= completed;
            }
            self.pending = future;
            self.execs = future_execs;
            proven -= completed;
            // Metadata may already contain a Bind sent after this commit,
            // before its first Execute. Only actual RFQ clears the cycle's
            // portals; invalid pre-commit portals are rejected by the backend.
            self.portals = portals;
        }
        ops
    }

    fn observe_inner(&mut self, outcome: &ResponseOutcome, prefix: bool) -> Vec<JournalOp> {
        let mut ops = std::mem::take(&mut self.deferred);
        // CommandComplete is authoritative: the preparing session and its
        // write set may be unknown here. Inspect every completion, including
        // one followed by a later error in an extended-protocol cycle. That
        // error cannot undo a prepared transaction already committed. Using
        // the backend tag also covers comments and batches without parsing a
        // global transaction identifier or changing journal replay semantics.
        let prepared = outcome.completions.iter().filter(
            |completion| matches!(completion, Completion::Tag(tag) if tag.eq_ignore_ascii_case("COMMIT PREPARED")),
        ).count();
        let already = prepared.min(self.raw_prepared_published);
        self.raw_prepared_published -= already;
        if prepared > already {
            ops.push(JournalOp::PreparedCommitted);
        }
        let pending = std::mem::take(&mut self.pending);
        self.execs = 0;
        let mut implicit: Vec<NewEntry> = Vec::new();
        let mut implicit_incomplete: Option<String> = None;

        for p in &pending {
            match Self::resolve(p, outcome) {
                Resolved::Unresolved => {}
                Resolved::Failed(code, msg) => {
                    if let Some(o) = self.open.as_mut() {
                        o.aborted = true;
                        // A failed multi-statement string may have executed
                        // earlier sub-statements that stay in effect after a
                        // later ROLLBACK TO SAVEPOINT; they were not journaled.
                        if p.multi && !outcome.completions.is_empty() {
                            ops.push(JournalOp::Incomplete {
                                tx_id: o.tx_id,
                                reason: format!(
                                    "multi-statement string failed after {} sub-statement(s) \
                                     ({}: {})",
                                    outcome.completions.len(),
                                    code,
                                    msg
                                ),
                            });
                        }
                    }
                }
                Resolved::Ok(tag) => match &p.kind {
                    StmtKind::Read => {}
                    StmtKind::Control(c) => {
                        if prefix
                            && (tag.eq_ignore_ascii_case("ROLLBACK")
                                || matches!(c, Control::PrepareTransaction))
                        {
                            // A preceding implicit transaction was rolled
                            // back or prepared, not committed by this boundary.
                            implicit.clear();
                            implicit_incomplete = None;
                        }
                        let opening = matches!(c, Control::Begin) && self.open.is_none();
                        self.apply_control(c, &tag, &mut ops, &mut implicit);
                        if opening {
                            // BEGIN moves prior implicit entries into the
                            // new journal. Their existing incomplete reason
                            // belongs to that journal as well (also at RFQ).
                            if let Some(reason) = implicit_incomplete.take() {
                                if let Some(open) = self.open.as_ref() {
                                    ops.push(JournalOp::Incomplete {
                                        tx_id: open.tx_id,
                                        reason,
                                    });
                                }
                            }
                        }
                    }
                    StmtKind::Write | StmtKind::Copy | StmtKind::Opaque => {
                        let suspended = matches!(
                            outcome.completions.get(p.exec_index),
                            Some(Completion::Suspended)
                        );
                        let entry = NewEntry::from_pending(p, StatementOutcome::Succeeded { tag });
                        let reason = if prefix && suspended {
                            Some("mutation portal suspended before explicit commit; full statement effects unproven".to_string())
                        } else if p.oversize {
                            Some("statement text exceeds journal.max_statement_bytes".to_string())
                        } else {
                            p.kind.incomplete_reason().map(str::to_string)
                        };
                        if let Some(o) = self.open.as_ref() {
                            ops.push(JournalOp::Log {
                                tx_id: o.tx_id,
                                entry,
                            });
                            if let Some(r) = reason {
                                ops.push(JournalOp::Incomplete {
                                    tx_id: o.tx_id,
                                    reason: r,
                                });
                            }
                        } else {
                            implicit.push(entry);
                            if implicit_incomplete.is_none() {
                                implicit_incomplete = reason;
                            }
                        }
                    }
                },
            }
        }

        // Reconcile with what the backend says the session state is.
        match outcome.status {
            b'I' => {
                if let Some(o) = self.open.take() {
                    let committed = outcome.error.is_none()
                        && outcome
                            .last_tag()
                            .map(|t| t.eq_ignore_ascii_case("COMMIT"))
                            .unwrap_or(false);
                    if committed {
                        ops.push(JournalOp::Commit {
                            tx_id: o.tx_id,
                            tag: "COMMIT".to_string(),
                        });
                    } else {
                        ops.push(JournalOp::Rollback { tx_id: o.tx_id });
                    }
                }
                if !implicit.is_empty() && outcome.error.is_none() {
                    let tag = outcome.last_tag().unwrap_or("").to_string();
                    ops.push(JournalOp::AutoCommit {
                        entries: implicit,
                        tag,
                        incomplete: implicit_incomplete,
                    });
                }
                self.portals.clear();
            }
            b'T' => {
                if self.open.is_none() {
                    let tx_id = next_auto_commit_tx_id();
                    self.open = Some(OpenTx {
                        tx_id,
                        aborted: false,
                    });
                    ops.push(JournalOp::Begin { tx_id });
                    for entry in implicit.drain(..) {
                        ops.push(JournalOp::Log { tx_id, entry });
                    }
                    if let Some(r) = implicit_incomplete.take() {
                        ops.push(JournalOp::Incomplete { tx_id, reason: r });
                    }
                } else if !implicit.is_empty() {
                    // Cannot happen (writes go to the open tx), kept for safety.
                    let tx_id = self.open.as_ref().map(|o| o.tx_id).unwrap_or_default();
                    for entry in implicit.drain(..) {
                        ops.push(JournalOp::Log { tx_id, entry });
                    }
                }
            }
            b'E' => {
                match self.open.as_mut() {
                    Some(o) => o.aborted = true,
                    None => {
                        // The backend is in a failed transaction we never saw
                        // open: track it so its eventual end is observed.
                        let tx_id = next_auto_commit_tx_id();
                        self.open = Some(OpenTx {
                            tx_id,
                            aborted: true,
                        });
                        ops.push(JournalOp::Begin { tx_id });
                    }
                }
            }
            _ => {}
        }
        self.prev_status = outcome.status;
        ops
    }

    fn apply_control(
        &mut self,
        c: &Control,
        tag: &str,
        ops: &mut Vec<JournalOp>,
        implicit: &mut Vec<NewEntry>,
    ) {
        match c {
            Control::Begin => {
                if self.open.is_none() {
                    let tx_id = next_auto_commit_tx_id();
                    self.open = Some(OpenTx {
                        tx_id,
                        aborted: false,
                    });
                    ops.push(JournalOp::Begin { tx_id });
                    // Statements that preceded BEGIN in the same implicit
                    // transaction block become part of the explicit one.
                    for entry in implicit.drain(..) {
                        ops.push(JournalOp::Log { tx_id, entry });
                    }
                }
            }
            Control::Commit => {
                if let Some(o) = self.open.take() {
                    if tag.eq_ignore_ascii_case("COMMIT") && !o.aborted {
                        ops.push(JournalOp::Commit {
                            tx_id: o.tx_id,
                            tag: tag.to_string(),
                        });
                    } else {
                        ops.push(JournalOp::Rollback { tx_id: o.tx_id });
                    }
                }
            }
            Control::Rollback | Control::PrepareTransaction => {
                if let Some(o) = self.open.take() {
                    ops.push(JournalOp::Rollback { tx_id: o.tx_id });
                }
            }
            Control::Savepoint(name) => {
                if let Some(o) = self.open.as_ref() {
                    ops.push(JournalOp::Savepoint {
                        tx_id: o.tx_id,
                        name: name.clone(),
                    });
                }
            }
            Control::RollbackTo(name) => {
                if let Some(o) = self.open.as_mut() {
                    o.aborted = false;
                    ops.push(JournalOp::RollbackTo {
                        tx_id: o.tx_id,
                        name: name.clone(),
                    });
                }
            }
            Control::Release(_) | Control::Passive => {}
        }
    }

    /// The proxy synthesized a `ReadyForQuery` (aborted-transaction
    /// emulation, failover error path): nothing registered in this cycle
    /// ran. Synchronous; a resulting rollback is deferred to the next
    /// `observe`/`close` (it only removes an active journal, so delaying it
    /// is harmless).
    pub fn discard(&mut self, status: u8) {
        self.raw_prepared_published = 0;
        self.pending.clear();
        self.execs = 0;
        self.prev_status = status;
        if status == b'I' {
            self.portals.clear();
            if let Some(o) = self.open.take() {
                self.deferred.push(JournalOp::Rollback { tx_id: o.tx_id });
            }
        }
    }

    /// Something the capture has no statement for ran in the session (a
    /// legacy `FunctionCall`): an explicit transaction being captured is
    /// marked incomplete with `reason` at the next `observe`. Outside one
    /// there is no journal to mark.
    pub fn mark_open_incomplete(&mut self, reason: &str) {
        if let Some(open) = self.open.as_ref() {
            self.deferred.push(JournalOp::Incomplete {
                tx_id: open.tx_id,
                reason: reason.to_string(),
            });
        }
    }

    /// Whether `discard` left operations waiting for the next `observe`.
    pub fn has_deferred(&self) -> bool {
        !self.deferred.is_empty()
    }

    /// Operations deferred by `discard`, for a caller that wants to apply
    /// them without waiting for the next response.
    pub fn take_deferred(&mut self) -> Vec<JournalOp> {
        std::mem::take(&mut self.deferred)
    }

    /// The session ended: an open transaction is rolled back by the backend.
    /// The session-local transaction journal, for [`apply_ops`].
    pub fn active_mut(&mut self) -> &mut Option<TransactionJournalEntry> {
        &mut self.active
    }

    pub fn close(&mut self) -> Vec<JournalOp> {
        self.raw_prepared_published = 0;
        self.pending.clear();
        self.portals.clear();
        let mut ops = std::mem::take(&mut self.deferred);
        if let Some(o) = self.open.take() {
            ops.push(JournalOp::Rollback { tx_id: o.tx_id });
        }
        ops
    }
}

/// `(portal, statement, rest)` of a `Bind` payload.
fn bind_head(payload: &[u8]) -> Option<(&str, &str, &[u8])> {
    let p_end = payload.iter().position(|&b| b == 0)?;
    let portal = std::str::from_utf8(&payload[..p_end]).ok()?;
    let rest = &payload[p_end + 1..];
    let s_end = rest.iter().position(|&b| b == 0)?;
    let stmt = std::str::from_utf8(&rest[..s_end]).ok()?;
    Some((portal, stmt, &rest[s_end + 1..]))
}

/// Parameter values of a `Bind` payload after the two names, as
/// `JournalValue`s carrying their wire format.
fn bind_params(mut b: &[u8]) -> Option<Vec<JournalValue>> {
    fn u16_at(b: &mut &[u8]) -> Option<u16> {
        if b.len() < 2 {
            return None;
        }
        let v = u16::from_be_bytes([b[0], b[1]]);
        *b = &b[2..];
        Some(v)
    }
    fn i32_at(b: &mut &[u8]) -> Option<i32> {
        if b.len() < 4 {
            return None;
        }
        let v = i32::from_be_bytes([b[0], b[1], b[2], b[3]]);
        *b = &b[4..];
        Some(v)
    }
    let nf = u16_at(&mut b)? as usize;
    let mut formats = Vec::with_capacity(nf);
    for _ in 0..nf {
        formats.push(u16_at(&mut b)? as i16);
    }
    let nv = u16_at(&mut b)? as usize;
    let mut out = Vec::with_capacity(nv);
    for i in 0..nv {
        let len = i32_at(&mut b)?;
        let format = match formats.len() {
            0 => 0,
            1 => formats[0],
            _ => *formats.get(i)?,
        };
        if len < 0 {
            out.push(JournalValue::Null);
            continue;
        }
        let len = len as usize;
        if b.len() < len {
            return None;
        }
        let bytes = &b[..len];
        b = &b[len..];
        out.push(if format == 1 {
            JournalValue::Binary(bytes.to_vec())
        } else {
            match std::str::from_utf8(bytes) {
                Ok(s) => JournalValue::Text(s.to_string()),
                Err(_) => JournalValue::TextRaw(bytes.to_vec()),
            }
        });
    }
    Some(out)
}

/// A stable `NodeId` for a backend address, so journals of one backend share
/// an id across sessions (the failover controller selects journals by node).
pub fn node_id_for_backend(addr: &str) -> NodeId {
    use std::hash::{Hash, Hasher};
    let mut h1 = std::collections::hash_map::DefaultHasher::new();
    addr.hash(&mut h1);
    let mut h2 = std::collections::hash_map::DefaultHasher::new();
    (addr, 0x9e37_79b9u32).hash(&mut h2);
    let raw = ((h1.finish() as u128) << 64) | h2.finish() as u128;
    // Stamp RFC 4122 version 4 / variant bits so it renders like every other id.
    let v = (raw & !(0xf000u128 << 64) & !(0xc000_0000_0000_0000u128))
        | (0x4000u128 << 64)
        | 0x8000_0000_0000_0000u128;
    NodeId(Uuid::from_u128(v))
}

/// Counters returned by [`apply_ops`].
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct Applied {
    pub committed: u64,
    pub rolled_back: u64,
    pub statements: u64,
}

/// Apply capture operations for one session.
///
/// An explicit transaction is built in the session's own `local` slot
/// (`SessionCapture::active_mut`) — begin, every logged statement, savepoints
/// and incomplete marks touch nothing shared — and reaches the journal's
/// committed store exactly once, when the backend reports the commit.
/// Auto-commit statements go straight to the committed store. Nothing here
/// awaits: the journal's commit path is a short sync mutex, so the caller
/// runs this under the session's capture lock. (Taking the shared async
/// journal lock per statement parked every writer behind the scheduler's
/// wake-up latency under concurrency: −40 % committed TPS at 16 clients in
/// the P-01 harness, 2026-09-21.)
pub fn apply_ops(
    journal: &TransactionJournal,
    ops: Vec<JournalOp>,
    session_id: Uuid,
    node_id: NodeId,
    source: &SourceIdentity,
    local: &mut Option<TransactionJournalEntry>,
) -> Applied {
    apply_ops_with_tenant_budget(journal, ops, session_id, node_id, source, local, None)
}

const TENANT_JOURNAL_BUDGET_REASON: &str = "tenant recovery-journal byte budget exceeded";

/// Drop captured payloads after a tenant reservation failure and keep a
/// charged incomplete marker if the configured budget can hold it.
fn retain_incomplete_marker(
    tx: &mut TransactionJournalEntry,
    budget: Option<&std::sync::Arc<crate::tenant_slots::TenantJournalBudget>>,
) -> bool {
    tx.clear_entries();
    tx.savepoints.clear();
    tx.current_sequence = 0;
    tx.has_mutations = false;
    tx.incomplete_reason = Some(TENANT_JOURNAL_BUDGET_REASON.to_string());
    budget.is_none_or(|budget| tx.settle_tenant_journal_budget(budget))
}

/// Include the backend's commit tag in the tenant charge. If a complete
/// record no longer fits, retain only a charged incomplete marker; if that
/// marker plus its commit metadata also cannot fit, fail closed with a sticky
/// capture gap.
fn settle_commit_tag(
    tx: &mut TransactionJournalEntry,
    budget: &std::sync::Arc<crate::tenant_slots::TenantJournalBudget>,
    tag: &str,
) -> bool {
    let projected = tx.retained_size_bytes().saturating_add(tag.len());
    if tx.settle_tenant_journal_size(projected, budget) {
        return true;
    }
    if !retain_incomplete_marker(tx, Some(budget)) {
        return false;
    }
    let marker_with_tag = tx.retained_size_bytes().saturating_add(tag.len());
    tx.settle_tenant_journal_size(marker_with_tag, budget)
}

/// Apply capture operations while reserving recovery-journal bytes against
/// the tenant's shared budget. Compatible with durable `[journal] dir` sinks
/// (`PX-S04`): compact incomplete markers are written as segment records, and
/// unrepresented capture gaps persist a `capture.gap` sentinel file so replay
/// continues to fail closed across restarts.
pub fn apply_ops_with_tenant_budget(
    journal: &TransactionJournal,
    ops: Vec<JournalOp>,
    session_id: Uuid,
    node_id: NodeId,
    source: &SourceIdentity,
    local: &mut Option<TransactionJournalEntry>,
    budget: Option<&std::sync::Arc<crate::tenant_slots::TenantJournalBudget>>,
) -> Applied {
    let mut applied = Applied::default();
    for op in ops {
        match op {
            JournalOp::Begin { tx_id } => {
                if local.take().is_some() {
                    // Cannot happen (the capture closes one transaction before
                    // opening the next); treat a leftover as rolled back.
                    journal.local_end();
                    journal.note_rollback();
                }
                let mut tx = TransactionJournalEntry::new(tx_id, session_id, node_id, 0)
                    .with_source(source.clone());
                if budget.is_some_and(|budget| !tx.settle_tenant_journal_budget(budget)) {
                    // The backend transaction proceeds, but no uncharged
                    // recovery record is retained. Remember the loss of
                    // capture so committed-history replay cannot skip it.
                    journal.mark_capture_gap();
                    *local = None;
                } else {
                    *local = Some(tx);
                    journal.local_begin();
                }
            }
            JournalOp::Log { tx_id, entry } => {
                applied.statements += 1;
                let mut remove_local = false;
                if let Some(tx) = local.as_mut().filter(|t| {
                    t.tx_id == tx_id
                        && t.incomplete_reason.as_deref() != Some(TENANT_JOURNAL_BUDGET_REASON)
                }) {
                    // With no tenant journal budget this path must remain
                    // independent of retained-history accounting. Rewalking
                    // every prior entry for each statement makes a long
                    // transaction quadratic. A charged transaction already
                    // owns its exact reservation, so grow it by this entry's
                    // deterministic size instead of rescanning its history.
                    let previous_size = tx
                        .tenant_journal_charge
                        .as_ref()
                        .map(|charge| charge.bytes());
                    let reserved = match (budget, tx.tenant_journal_charge.as_ref()) {
                        (_, Some(charge)) => charge
                            .settle(charge.bytes().saturating_add(entry.retained_size_bytes())),
                        (None, None) => true,
                        (Some(budget), None) => tx.settle_tenant_journal_size(
                            tx.retained_size_bytes()
                                .saturating_add(entry.retained_size_bytes()),
                            budget,
                        ),
                    };
                    if !reserved {
                        remove_local = !retain_incomplete_marker(tx, budget);
                    } else if let Err(e) = journal.append_entry(tx, entry) {
                        if let (Some(charge), Some(previous_size)) =
                            (&tx.tenant_journal_charge, previous_size)
                        {
                            let _ = charge.settle(previous_size);
                        }
                        tx.mark_incomplete(format!("journal cap: {}", e));
                        if let Some(budget) = budget {
                            if !tx.settle_tenant_journal_budget(budget) {
                                remove_local = !retain_incomplete_marker(tx, Some(budget));
                            }
                        }
                    }
                }
                if remove_local {
                    journal.mark_capture_gap();
                    local.take();
                    journal.local_end();
                }
            }
            JournalOp::Savepoint { tx_id, name } => {
                let mut remove_local = false;
                if let Some(tx) = local.as_mut().filter(|t| {
                    t.tx_id == tx_id
                        && t.incomplete_reason.as_deref() != Some(TENANT_JOURNAL_BUDGET_REASON)
                }) {
                    // Only a budgeted transaction needs its prior size: without
                    // a tenant budget a SAVEPOINT must not walk every entry.
                    let previous_size = budget.map_or(0, |_| tx.retained_size_bytes());
                    tx.create_savepoint(name);
                    if let Some(budget) = budget {
                        if !tx.settle_tenant_journal_budget(budget) {
                            tx.savepoints.pop();
                            let _ = tx.settle_tenant_journal_size(previous_size, budget);
                            remove_local = !retain_incomplete_marker(tx, Some(budget));
                        }
                    }
                }
                if remove_local {
                    journal.mark_capture_gap();
                    local.take();
                    journal.local_end();
                }
            }
            JournalOp::RollbackTo { tx_id, name } => {
                let mut remove_local = false;
                if let Some(tx) = local.as_mut().filter(|t| {
                    t.tx_id == tx_id
                        && t.incomplete_reason.as_deref() != Some(TENANT_JOURNAL_BUDGET_REASON)
                }) {
                    if tx.rollback_to_savepoint(&name).is_none() {
                        tx.mark_incomplete(format!(
                            "ROLLBACK TO unknown journal savepoint {:?}",
                            name
                        ));
                    }
                    if let Some(budget) = budget {
                        if !tx.settle_tenant_journal_budget(budget) {
                            remove_local = !retain_incomplete_marker(tx, Some(budget));
                        }
                    }
                }
                if remove_local {
                    journal.mark_capture_gap();
                    local.take();
                    journal.local_end();
                }
            }
            JournalOp::Incomplete { tx_id, reason } => {
                let mut remove_local = false;
                if let Some(tx) = local.as_mut().filter(|t| t.tx_id == tx_id) {
                    tx.mark_incomplete(reason);
                    if let Some(budget) = budget {
                        if !tx.settle_tenant_journal_budget(budget) {
                            remove_local = !retain_incomplete_marker(tx, Some(budget));
                        }
                    }
                }
                if remove_local {
                    journal.mark_capture_gap();
                    local.take();
                    journal.local_end();
                }
            }
            JournalOp::Commit { tx_id, tag } => {
                let mut tx = local.take_if(|t| t.tx_id == tx_id);
                let had_active = tx.is_some();
                if let Some(entry) = tx.as_mut() {
                    if let Some(budget) = budget {
                        if !settle_commit_tag(entry, budget, &tag) {
                            tx = None;
                            journal.mark_capture_gap();
                        }
                    }
                }
                // Pair local_end with Begin even if the record cannot fit.
                if had_active {
                    journal.local_end();
                }
                if let Some(tx) = tx {
                    if journal.record_committed_sync(tx, &tag).is_some() {
                        applied.committed += 1;
                    }
                }
            }
            JournalOp::Rollback { tx_id } => {
                if local.take_if(|t| t.tx_id == tx_id).is_some() {
                    journal.local_end();
                    journal.note_rollback();
                }
                applied.rolled_back += 1;
            }
            // The preparing session's history is deliberately not retained
            // at PREPARE TRANSACTION. Only cache observers consume this op.
            JournalOp::PreparedCommitted => {}
            JournalOp::AutoCommit {
                entries,
                tag,
                incomplete,
            } => {
                let mut tx =
                    TransactionJournalEntry::new(next_auto_commit_tx_id(), session_id, node_id, 0)
                        .with_source(source.clone());
                let mut seq = 0u64;
                for e in entries {
                    seq += 1;
                    applied.statements += 1;
                    tx.add_entry(e.into_journal_entry(seq));
                }
                if let Some(r) = incomplete {
                    tx.mark_incomplete(r);
                }
                if let Some(budget) = budget {
                    if !tx.settle_tenant_journal_budget(budget)
                        && !retain_incomplete_marker(&mut tx, Some(budget))
                    {
                        journal.mark_capture_gap();
                        continue;
                    }
                    if !settle_commit_tag(&mut tx, budget, &tag) {
                        journal.mark_capture_gap();
                        continue;
                    }
                }
                if journal.record_committed_sync(tx, &tag).is_some() {
                    applied.committed += 1;
                }
            }
        }
    }
    applied
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::transaction_journal::StatementType;

    fn ok(status: u8, tags: &[&str]) -> ResponseOutcome {
        ResponseOutcome {
            status,
            completions: tags
                .iter()
                .map(|t| Completion::Tag(t.to_string()))
                .collect(),
            error: None,
        }
    }
    fn failed(status: u8, done: &[&str]) -> ResponseOutcome {
        ResponseOutcome {
            status,
            completions: done
                .iter()
                .map(|t| Completion::Tag(t.to_string()))
                .collect(),
            error: Some(("23505".into(), "duplicate key".into())),
        }
    }
    fn simple(c: &mut SessionCapture, sql: &str, o: ResponseOutcome) -> Vec<JournalOp> {
        c.begin_cycle();
        c.register_simple(sql);
        c.observe(&o)
    }

    #[test]
    fn classify_covers_control_and_writes() {
        use Control::*;
        assert_eq!(classify("BEGIN").0, StmtKind::Control(Begin));
        assert_eq!(classify("start transaction").0, StmtKind::Control(Begin));
        assert_eq!(classify("COMMIT").0, StmtKind::Control(Commit));
        assert_eq!(classify("end;").0, StmtKind::Control(Commit));
        assert_eq!(
            classify("COMMIT PREPARED 'x'").0,
            StmtKind::Control(Passive)
        );
        assert_eq!(classify("ROLLBACK").0, StmtKind::Control(Rollback));
        assert_eq!(classify("abort").0, StmtKind::Control(Rollback));
        assert_eq!(
            classify("ROLLBACK TO SAVEPOINT s1").0,
            StmtKind::Control(RollbackTo("s1".into()))
        );
        assert_eq!(
            classify("rollback work to \"S 2\"").0,
            StmtKind::Control(RollbackTo("S 2".into()))
        );
        assert_eq!(
            classify("ROLLBACK TO s3").0,
            StmtKind::Control(RollbackTo("s3".into()))
        );
        assert_eq!(
            classify("SAVEPOINT sp").0,
            StmtKind::Control(Savepoint("sp".into()))
        );
        assert_eq!(
            classify("RELEASE SAVEPOINT sp").0,
            StmtKind::Control(Release("sp".into()))
        );
        assert_eq!(
            classify("PREPARE TRANSACTION 'g'").0,
            StmtKind::Control(PrepareTransaction)
        );
        assert_eq!(
            classify("PREPARE p AS INSERT INTO t VALUES ($1)").0,
            StmtKind::Read
        );
        assert_eq!(classify("EXECUTE p(1)").0, StmtKind::Opaque);
        assert_eq!(classify("COPY t FROM STDIN").0, StmtKind::Copy);
        assert_eq!(classify("COPY t TO STDOUT").0, StmtKind::Read);
        assert_eq!(
            classify("/* c */ -- x\n insert into t values (1)").0,
            StmtKind::Write
        );
        assert_eq!(
            classify("WITH x AS (SELECT 1) INSERT INTO t SELECT * FROM x").0,
            StmtKind::Write
        );
        assert_eq!(
            classify("WITH x AS (SELECT 1) SELECT * FROM x").0,
            StmtKind::Read
        );
        assert_eq!(classify("SELECT nextval('s')").0, StmtKind::Opaque);
        assert_eq!(classify("SET search_path = a").0, StmtKind::Read);
        assert_eq!(classify("VACUUM t").0, StmtKind::Read);
        assert_eq!(classify("CALL p()").0, StmtKind::Write);
        assert_eq!(classify("").0, StmtKind::Read);
        // HeliosDB-Nano and HeliosDB-Lite read a Unicode space as
        // whitespace: the write after one is a write there.
        assert_eq!(classify("\u{a0}UPDATE kv SET v = 2").0, StmtKind::Write);
        assert_eq!(
            classify("\u{3000}/* c */\u{a0}INSERT INTO kv VALUES (1)").0,
            StmtKind::Write
        );
        assert_eq!(
            classify("\u{a0}COMMIT"),
            (StmtKind::Control(Control::Commit), false)
        );
        // A first word holding another non-ASCII character is unknown
        // (every backend rejects this one).
        assert_eq!(classify("\u{e9}UPDATE kv SET v = 2").0, StmtKind::Opaque);
    }

    /// HeliosDB-Lite (sqlparser) matches a keyword upper-cased the Unicode
    /// way: `ınsert ınto kv …` (a dotless `ı`, which a Turkish-locale
    /// `toLowerCase()` writes) inserts there, and `ſ` (long s) is `S`. The
    /// capture read the first word as ASCII letters (none) and classified the
    /// write a read: nothing was journaled and no cache was invalidated. Such
    /// a first word is a statement of unknown scope now, and a
    /// data-modifying CTE verb is found upper-cased.
    #[test]
    fn a_keyword_lite_upper_cases_is_not_read_as_ascii() {
        for sql in [
            "\u{131}nsert \u{131}nto kv values (5)",
            "in\u{17f}ert into kv values (5)",
            "  /* c */ DELETE FROM kv; \u{131}nsert \u{131}nto kv values (5)",
            "\u{17f}elect 1; DELETE FROM kv",
        ] {
            assert_eq!(classify(sql).0, StmtKind::Opaque, "{sql:?}");
        }
        assert_eq!(
            classify("WITH c AS (SELECT 1) \u{131}nsert \u{131}nto kv SELECT * FROM c").0,
            StmtKind::Write
        );
        // Non-ASCII text elsewhere, and a Unicode space, change nothing.
        assert_eq!(
            classify("WITH c AS (SELECT 'caf\u{e9}') SELECT * FROM c").0,
            StmtKind::Read
        );
        assert_eq!(classify("SELECT '\u{131}nsert' FROM t").0, StmtKind::Read);
        assert_eq!(
            classify("UPDATE\u{a0}kv SET v = 'caf\u{e9}'").0,
            StmtKind::Write
        );
    }

    #[test]
    fn split_statements_respects_quotes_and_dollar_strings() {
        assert_eq!(split_statements("select 1"), vec!["select 1"]);
        assert_eq!(
            split_statements("begin; insert into t values ('a;b'); commit;"),
            vec!["begin", "insert into t values ('a;b')", "commit"]
        );
        assert_eq!(
            split_statements("do $$ begin perform 1; end $$; select 2"),
            vec!["do $$ begin perform 1; end $$", "select 2"]
        );
        assert_eq!(
            split_statements("select 1 -- ; not\n; select 2 /* ; */"),
            vec!["select 1 -- ; not", "select 2 /* ; */"]
        );
        // PostgreSQL ends a `--` comment at a lone `\r` and runs the rest.
        assert_eq!(
            split_statements("SELECT 1 -- note\r; DELETE FROM b"),
            vec!["SELECT 1 -- note", "DELETE FROM b"]
        );
        assert_eq!(
            classify("SELECT 1 -- note\r; DELETE FROM b"),
            (StmtKind::Write, true)
        );
        // A `$` that continues an identifier opens no dollar quote: the
        // UPDATE after `a$b$` / `a$$` runs there.
        assert_eq!(
            split_statements("SELECT 1 AS a$b$ ; UPDATE b SET v = 2"),
            vec!["SELECT 1 AS a$b$", "UPDATE b SET v = 2"]
        );
        assert_eq!(
            classify("SELECT 1 AS a$$ ; UPDATE b SET v = 2; SELECT 1 AS c$$"),
            (StmtKind::Write, true)
        );
        assert_eq!(
            split_statements("SELECT $$a;b$$, $q$c;d$q$; SELECT 2"),
            vec!["SELECT $$a;b$$, $q$c;d$q$", "SELECT 2"]
        );
        assert_eq!(
            classify("begin; insert into t values (1); commit"),
            (StmtKind::Write, true)
        );
        assert_eq!(classify("begin; commit"), (StmtKind::Read, true));
        assert_eq!(classify("select 1; select 2"), (StmtKind::Read, true));
        // PostgreSQL's dollar tags: empty, or a letter, `_` or a non-ASCII
        // byte, then those or digits. A `$$` inside a `$\u{e9}$` literal used
        // to open a quote of its own that swallowed the `;`, and a `$1$` one
        // that swallowed everything after it.
        assert_eq!(
            split_statements("SELECT $\u{e9}$ $$ $\u{e9}$; DELETE FROM b"),
            vec!["SELECT $\u{e9}$ $$ $\u{e9}$", "DELETE FROM b"]
        );
        assert_eq!(
            classify("SELECT $\u{e9}$ $$ $\u{e9}$; DELETE FROM b"),
            (StmtKind::Write, true)
        );
        assert_eq!(
            split_statements("SELECT $\u{e9}$;$\u{e9}$; UPDATE b SET v = 2"),
            vec!["SELECT $\u{e9}$;$\u{e9}$", "UPDATE b SET v = 2"]
        );
        assert_eq!(
            split_statements("SELECT $1$ ; DELETE FROM b"),
            vec!["SELECT $1$", "DELETE FROM b"]
        );
        assert_eq!(
            split_statements("SELECT $_1$;$_1$; SELECT 2"),
            vec!["SELECT $_1$;$_1$", "SELECT 2"]
        );
    }

    /// R6-3 in the capture: a statement whose first word lies behind a
    /// leading comment PostgreSQL and HeliosDB-Nano end in different places
    /// is one the journal cannot reproduce, whatever PostgreSQL's reading of
    /// it (a read, or nothing at all: an unterminated nested comment). It was
    /// classified by that reading, so a write HeliosDB-Nano ran was never
    /// registered and no cache was invalidated.
    #[cfg(any(feature = "query-cache", feature = "edge-proxy"))]
    #[test]
    fn a_leading_comment_the_backends_end_apart_is_opaque() {
        for sql in [
            "/* a /* b */ UPDATE kv SET v = 2 WHERE id = 1",
            "-- c\rSELECT 1\nUPDATE kv SET v = 2 WHERE id = 1",
            "/* /* */ UPDATE b SET val = 'new' WHERE id = 1 -- */ SELECT 1",
            "/* purge /tmp/* entries */ DELETE FROM sessions WHERE expired",
            "-- x\rSELECT ' -- \nDELETE FROM kv -- '",
        ] {
            assert_eq!(classify(sql), (StmtKind::Opaque, false), "{sql:?}");
        }
        for sql in [
            "SELECT 1; /* a /* b */ DELETE FROM kv",
            "SELECT 1; /* x /* y */ DELETE FROM kv -- */ SELECT 2",
        ] {
            assert_eq!(classify(sql), (StmtKind::Opaque, true), "{sql:?}");
        }
        // Comments every backend ends alike leave the first word known.
        assert_eq!(classify("/* a */ UPDATE kv SET v = 2").0, StmtKind::Write);
        assert_eq!(classify("-- c\r\nSELECT 1").0, StmtKind::Read);
        assert_eq!(classify("SELECT 1 /* /* */").0, StmtKind::Read);
        // The same ending behind whitespace, ASCII or not, is still found.
        assert_eq!(classify("SELECT 1 /* /* */ \t\n").0, StmtKind::Read);
        assert_eq!(classify("SELECT 1 /* /* */\u{a0}").0, StmtKind::Read);
        // HeliosDB-Lite's splitter, which knows no comments, also leaves a
        // comment whose quotes all close where PostgreSQL does (sqlcommenter
        // tags): a `;` in a later literal ends nothing. Such a read used to
        // be journaled as a statement the journal cannot reproduce (its
        // transaction refused by committed-history replay).
        let tag = "/*controller='posts',action='index'*/";
        assert_eq!(
            classify(&format!(
                "{tag} SELECT * FROM posts WHERE body = 'Tom &amp; Jerry'"
            )),
            (StmtKind::Read, false)
        );
        assert_eq!(
            classify(&format!(
                "{tag} INSERT INTO posts (body) VALUES ('Tom &amp; Jerry')"
            )),
            (StmtKind::Write, false)
        );
        // A quote it leaves open moves its boundaries: `DELETE FROM b` is a
        // statement of its own there.
        assert_eq!(
            classify("/* it's */ UPDATE t SET v = 'a; DELETE FROM b; --'"),
            (StmtKind::Opaque, false)
        );
    }

    #[test]
    fn auto_commit_write_is_one_committed_transaction() {
        let mut c = SessionCapture::default();
        let ops = simple(
            &mut c,
            "insert into t values (1)",
            ok(b'I', &["INSERT 0 1"]),
        );
        match &ops[..] {
            [JournalOp::AutoCommit {
                entries,
                tag,
                incomplete,
            }] => {
                assert_eq!(entries.len(), 1);
                assert_eq!(tag, "INSERT 0 1");
                assert!(incomplete.is_none());
                assert_eq!(entries[0].rows_affected, Some(1));
                assert_eq!(
                    entries[0].outcome,
                    StatementOutcome::Succeeded {
                        tag: "INSERT 0 1".into()
                    }
                );
            }
            other => panic!("unexpected ops {:?}", other),
        }
        assert!(!c.in_transaction());
    }

    #[test]
    fn reads_are_not_registered_and_failed_auto_commit_is_dropped() {
        let mut c = SessionCapture::default();
        c.begin_cycle();
        assert!(!c.register_simple("select * from t"));
        assert!(c.observe(&ok(b'I', &["SELECT 3"])).is_empty());
        assert!(simple(&mut c, "insert into t values (1)", failed(b'I', &[])).is_empty());
    }

    #[test]
    fn explicit_transaction_commit_and_rollback() {
        let mut c = SessionCapture::default();
        let b = simple(&mut c, "BEGIN", ok(b'T', &["BEGIN"]));
        let tx = match &b[..] {
            [JournalOp::Begin { tx_id }] => *tx_id,
            o => panic!("{:?}", o),
        };
        assert!(c.in_transaction());
        let l = simple(&mut c, "update t set a = 1", ok(b'T', &["UPDATE 2"]));
        assert!(matches!(&l[..], [JournalOp::Log { tx_id, .. }] if *tx_id == tx));
        // Reads inside the transaction produce nothing.
        c.begin_cycle();
        assert!(!c.register_simple("select 1"));
        assert!(c.observe(&ok(b'T', &["SELECT 1"])).is_empty());
        let cm = simple(&mut c, "COMMIT", ok(b'I', &["COMMIT"]));
        assert_eq!(
            cm,
            vec![JournalOp::Commit {
                tx_id: tx,
                tag: "COMMIT".into()
            }]
        );
        assert!(!c.in_transaction());

        let b = simple(&mut c, "begin", ok(b'T', &["BEGIN"]));
        let tx = match &b[..] {
            [JournalOp::Begin { tx_id }] => *tx_id,
            o => panic!("{:?}", o),
        };
        simple(&mut c, "delete from t", ok(b'T', &["DELETE 1"]));
        let rb = simple(&mut c, "rollback", ok(b'I', &["ROLLBACK"]));
        assert_eq!(rb, vec![JournalOp::Rollback { tx_id: tx }]);
    }

    #[test]
    fn failed_statement_aborts_and_commit_becomes_rollback() {
        let mut c = SessionCapture::default();
        let tx = match &simple(&mut c, "BEGIN", ok(b'T', &["BEGIN"]))[..] {
            [JournalOp::Begin { tx_id }] => *tx_id,
            o => panic!("{:?}", o),
        };
        simple(
            &mut c,
            "insert into t values (1)",
            ok(b'T', &["INSERT 0 1"]),
        );
        let f = simple(&mut c, "insert into t values (1)", failed(b'E', &[]));
        assert!(f.is_empty(), "a failed statement is not journaled: {:?}", f);
        // PostgreSQL answers ROLLBACK to a COMMIT in an aborted transaction.
        let cm = simple(&mut c, "COMMIT", ok(b'I', &["ROLLBACK"]));
        assert_eq!(cm, vec![JournalOp::Rollback { tx_id: tx }]);
    }

    #[test]
    fn savepoint_rollback_truncates_and_transaction_still_commits() {
        let mut c = SessionCapture::default();
        let tx = match &simple(&mut c, "BEGIN", ok(b'T', &["BEGIN"]))[..] {
            [JournalOp::Begin { tx_id }] => *tx_id,
            o => panic!("{:?}", o),
        };
        simple(
            &mut c,
            "insert into t values ('a')",
            ok(b'T', &["INSERT 0 1"]),
        );
        let sp = simple(&mut c, "SAVEPOINT s", ok(b'T', &["SAVEPOINT"]));
        assert_eq!(
            sp,
            vec![JournalOp::Savepoint {
                tx_id: tx,
                name: "s".into()
            }]
        );
        assert!(simple(&mut c, "insert into t values ('b')", failed(b'E', &[])).is_empty());
        let rt = simple(&mut c, "ROLLBACK TO SAVEPOINT s", ok(b'T', &["ROLLBACK"]));
        assert_eq!(
            rt,
            vec![JournalOp::RollbackTo {
                tx_id: tx,
                name: "s".into()
            }]
        );
        simple(
            &mut c,
            "insert into t values ('c')",
            ok(b'T', &["INSERT 0 1"]),
        );
        let cm = simple(&mut c, "COMMIT", ok(b'I', &["COMMIT"]));
        assert!(matches!(&cm[..], [JournalOp::Commit { tx_id, .. }] if *tx_id == tx));
    }

    #[test]
    fn multi_statement_strings_use_status_and_closing_tag() {
        let mut c = SessionCapture::default();
        // BEGIN; INSERT; COMMIT in one string from idle → one committed tx.
        let ops = simple(
            &mut c,
            "begin; insert into t values (1); commit",
            ok(b'I', &["BEGIN", "INSERT 0 1", "COMMIT"]),
        );
        assert!(
            matches!(&ops[..], [JournalOp::AutoCommit { entries, tag, .. }] if entries.len() == 1 && tag == "COMMIT")
        );
        // BEGIN; INSERT (left open) → Begin + Log via status reconciliation.
        let ops = simple(
            &mut c,
            "begin; insert into t values (2)",
            ok(b'T', &["BEGIN", "INSERT 0 1"]),
        );
        let tx = match &ops[..] {
            [JournalOp::Begin { tx_id }, JournalOp::Log { tx_id: t2, .. }] if tx_id == t2 => *tx_id,
            o => panic!("{:?}", o),
        };
        // INSERT; COMMIT closes it: status I + last tag COMMIT.
        let ops = simple(
            &mut c,
            "insert into t values (3); commit",
            ok(b'I', &["INSERT 0 1", "COMMIT"]),
        );
        assert!(
            matches!(&ops[..], [JournalOp::Log { .. }, JournalOp::Commit { tx_id, .. }] if *tx_id == tx)
        );
        // A failing string from idle commits nothing.
        assert!(simple(
            &mut c,
            "insert into t values (4); insert into t values (4)",
            failed(b'I', &["INSERT 0 1"])
        )
        .is_empty());
    }

    #[test]
    fn prepared_commit_extended_completion_survives_later_error() {
        let mut c = SessionCapture::default();
        c.begin_cycle();
        c.note_parse("commit", "COMMIT PREPARED 'remote'", vec![]);
        c.note_bind(&bind_payload("commit_portal", "commit", &[], &[]));
        assert!(c.note_execute("commit_portal"));
        c.note_parse("later", "SELECT 1 / 0", vec![]);
        c.note_bind(&bind_payload("later_portal", "later", &[], &[]));
        assert!(!c.note_execute("later_portal"));
        assert_eq!(
            c.observe(&failed(b'I', &["COMMIT PREPARED"])),
            vec![JournalOp::PreparedCommitted]
        );
        assert!(!c.in_transaction());
        assert!(c.close().is_empty());
    }

    #[test]
    fn prepared_commit_does_not_create_replay_history() {
        let journal = TransactionJournal::new();
        let mut local = None;
        let applied = apply_ops(
            &journal,
            vec![JournalOp::PreparedCommitted],
            Uuid::new_v4(),
            node_id_for_backend("127.0.0.1:5432"),
            &SourceIdentity::default(),
            &mut local,
        );
        assert_eq!(applied.committed, 0);
        assert_eq!(applied.statements, 0);
        assert_eq!(applied.rolled_back, 0);
        assert!(local.is_none());
    }

    #[test]
    fn extended_batch_maps_completions_to_executes() {
        let mut c = SessionCapture::default();
        c.begin_cycle();
        c.note_parse("", "select $1::int", vec![23]);
        c.note_bind(&bind_payload("", "", &[0], &[Some(b"1")]));
        assert!(!c.note_execute(""), "read execute is not armed");
        c.note_parse("w", "insert into t values ($1, $2)", vec![23, 0]);
        c.note_bind(&bind_payload(
            "p1",
            "w",
            &[0, 1],
            &[Some(b"7"), Some(b"\x00\x00\x00\x01")],
        ));
        assert!(c.note_execute("p1"));
        let ops = c.observe(&ok(b'I', &["SELECT 1", "INSERT 0 1"]));
        match &ops[..] {
            [JournalOp::AutoCommit { entries, .. }] => {
                let e = &entries[0];
                assert_eq!(e.statement, "insert into t values ($1, $2)");
                assert_eq!(e.param_types, vec![23, 0]);
                assert_eq!(
                    e.parameters,
                    vec![
                        JournalValue::Text("7".into()),
                        JournalValue::Binary(vec![0, 0, 0, 1])
                    ]
                );
                assert_eq!(e.protocol, WireProtocol::Extended);
                assert_eq!(
                    e.outcome,
                    StatementOutcome::Succeeded {
                        tag: "INSERT 0 1".into()
                    }
                );
            }
            o => panic!("{:?}", o),
        }
    }

    #[test]
    fn extended_error_mid_batch_journals_nothing_after_it() {
        // Idle: the implicit transaction is rolled back entirely.
        let mut c = SessionCapture::default();
        c.begin_cycle();
        c.note_parse("", "insert into t values ($1)", vec![]);
        c.note_bind(&bind_payload("", "", &[], &[Some(b"1")]));
        c.note_execute("");
        c.note_bind(&bind_payload("", "", &[], &[Some(b"1")]));
        c.note_execute("");
        let ops = c.observe(&failed(b'I', &["INSERT 0 1"]));
        assert!(ops.is_empty(), "{:?}", ops);

        // Inside an explicit transaction: the first is logged, the second
        // failed, the third never ran.
        let tx = match &simple(&mut c, "BEGIN", ok(b'T', &["BEGIN"]))[..] {
            [JournalOp::Begin { tx_id }] => *tx_id,
            o => panic!("{:?}", o),
        };
        c.begin_cycle();
        c.note_parse("", "insert into t values ($1)", vec![]);
        for v in [b"1", b"2", b"3"] {
            c.note_bind(&bind_payload("", "", &[], &[Some(v)]));
            c.note_execute("");
        }
        let ops = c.observe(&failed(b'E', &["INSERT 0 1"]));
        assert_eq!(ops.len(), 1);
        assert!(
            matches!(&ops[0], JournalOp::Log { tx_id: t, entry } if *t == tx && entry.parameters == vec![JournalValue::Text("1".into())])
        );
        let cm = simple(&mut c, "COMMIT", ok(b'I', &["ROLLBACK"]));
        assert_eq!(cm, vec![JournalOp::Rollback { tx_id: tx }]);
    }

    #[test]
    fn suspended_portal_continuation_is_not_journaled_twice() {
        let mut c = SessionCapture::default();
        let tx = match &simple(&mut c, "BEGIN", ok(b'T', &["BEGIN"]))[..] {
            [JournalOp::Begin { tx_id }] => *tx_id,
            o => panic!("{:?}", o),
        };
        c.begin_cycle();
        c.note_parse(
            "",
            "insert into t select generate_series(1,10) returning *",
            vec![],
        );
        c.note_bind(&bind_payload("cur", "", &[], &[]));
        assert!(c.note_execute("cur"));
        let ops = c.observe(&ResponseOutcome {
            status: b'T',
            completions: vec![Completion::Suspended],
            error: None,
        });
        assert!(matches!(&ops[..], [JournalOp::Log { tx_id: t, .. }] if *t == tx));
        c.begin_cycle();
        assert!(!c.note_execute("cur"), "continuation must not re-journal");
        assert!(c.observe(&ok(b'T', &["INSERT 0 10"])).is_empty());
    }

    #[test]
    fn copy_and_execute_mark_incomplete() {
        let mut c = SessionCapture::default();
        let ops = simple(&mut c, "COPY t FROM STDIN", ok(b'I', &["COPY 5"]));
        assert!(matches!(
            &ops[..],
            [JournalOp::AutoCommit {
                incomplete: Some(_),
                ..
            }]
        ));
        let tx = match &simple(&mut c, "BEGIN", ok(b'T', &["BEGIN"]))[..] {
            [JournalOp::Begin { tx_id }] => *tx_id,
            o => panic!("{:?}", o),
        };
        let ops = simple(&mut c, "EXECUTE p(1)", ok(b'T', &["INSERT 0 1"]));
        assert!(
            matches!(&ops[..], [JournalOp::Log { .. }, JournalOp::Incomplete { tx_id: t, .. }] if *t == tx)
        );
    }

    #[test]
    fn oversize_statement_marks_incomplete() {
        let mut c = SessionCapture::new(16);
        let ops = simple(
            &mut c,
            "insert into t values ('0123456789abcdef')",
            ok(b'I', &["INSERT 0 1"]),
        );
        match &ops[..] {
            [JournalOp::AutoCommit {
                entries,
                incomplete,
                ..
            }] => {
                assert_eq!(entries[0].statement, "");
                assert!(incomplete
                    .as_deref()
                    .unwrap_or("")
                    .contains("max_statement_bytes"));
            }
            o => panic!("{:?}", o),
        }
    }

    #[test]
    fn synthetic_ready_and_close_roll_back_open_transactions() {
        let mut c = SessionCapture::default();
        let tx = match &simple(&mut c, "BEGIN", ok(b'T', &["BEGIN"]))[..] {
            [JournalOp::Begin { tx_id }] => *tx_id,
            o => panic!("{:?}", o),
        };
        c.begin_cycle();
        c.register_simple("insert into t values (1)");
        c.discard(b'T');
        assert!(c.take_deferred().is_empty(), "still in the transaction");
        assert!(c.in_transaction());
        c.discard(b'I');
        assert!(!c.in_transaction());
        // The deferred rollback rides along with the next observation.
        let ops = c.observe(&ResponseOutcome::status_only(b'I'));
        assert_eq!(ops, vec![JournalOp::Rollback { tx_id: tx }]);
        let tx = match &simple(&mut c, "BEGIN", ok(b'T', &["BEGIN"]))[..] {
            [JournalOp::Begin { tx_id }] => *tx_id,
            o => panic!("{:?}", o),
        };
        assert_eq!(c.close(), vec![JournalOp::Rollback { tx_id: tx }]);
    }

    #[test]
    fn an_uncaptured_effect_marks_only_an_open_transaction_incomplete() {
        let mut c = SessionCapture::default();
        // Outside a transaction there is no journal to mark.
        c.mark_open_incomplete("not captured");
        assert!(!c.has_deferred());
        let tx = match &simple(&mut c, "BEGIN", ok(b'T', &["BEGIN"]))[..] {
            [JournalOp::Begin { tx_id }] => *tx_id,
            o => panic!("{:?}", o),
        };
        c.mark_open_incomplete("not captured");
        // The mark rides along with the next observation, the request's own.
        let ops = c.observe(&ResponseOutcome::status_only(b'T'));
        assert_eq!(
            ops,
            vec![JournalOp::Incomplete {
                tx_id: tx,
                reason: "not captured".to_string(),
            }]
        );
        assert!(c.in_transaction());
    }

    #[test]
    fn unseen_transaction_state_is_reconciled_from_status() {
        // A failed transaction the capture never saw open (e.g. opened by a
        // path that did not register) is tracked so its end is observed.
        let mut c = SessionCapture::default();
        c.begin_cycle();
        let ops = c.observe(&ResponseOutcome::status_only(b'E'));
        assert!(matches!(&ops[..], [JournalOp::Begin { .. }]));
        assert!(c.in_transaction());
        let ops = simple(&mut c, "ROLLBACK", ok(b'I', &["ROLLBACK"]));
        assert!(matches!(&ops[..], [JournalOp::Rollback { .. }]));
        assert!(!c.in_transaction());
        // Two-phase: PREPARE TRANSACTION ends tracking without a commit.
        let tx = match &simple(&mut c, "BEGIN", ok(b'T', &["BEGIN"]))[..] {
            [JournalOp::Begin { tx_id }] => *tx_id,
            o => panic!("{:?}", o),
        };
        simple(
            &mut c,
            "insert into t values (1)",
            ok(b'T', &["INSERT 0 1"]),
        );
        let ops = simple(
            &mut c,
            "PREPARE TRANSACTION 'g'",
            ok(b'I', &["PREPARE TRANSACTION"]),
        );
        assert_eq!(ops, vec![JournalOp::Rollback { tx_id: tx }]);
    }

    #[tokio::test]
    async fn apply_ops_produces_committed_history_with_savepoint_truncation() {
        let journal = TransactionJournal::new();
        let mut c = SessionCapture::default();
        let sid = Uuid::new_v4();
        let node = NodeId::new();
        let src = SourceIdentity {
            client_addr: "127.0.0.1:5".into(),
            user: "app".into(),
            database: "db".into(),
            backend: "pg:5432".into(),
            tenant: None,
        };
        let mut all = Vec::new();
        all.extend(simple(&mut c, "BEGIN", ok(b'T', &["BEGIN"])));
        all.extend(simple(
            &mut c,
            "insert into t values ('a')",
            ok(b'T', &["INSERT 0 1"]),
        ));
        all.extend(simple(&mut c, "SAVEPOINT s", ok(b'T', &["SAVEPOINT"])));
        all.extend(simple(
            &mut c,
            "insert into t values ('b')",
            ok(b'T', &["INSERT 0 1"]),
        ));
        all.extend(simple(&mut c, "ROLLBACK TO s", ok(b'T', &["ROLLBACK"])));
        all.extend(simple(
            &mut c,
            "insert into t values ('c')",
            ok(b'T', &["INSERT 0 1"]),
        ));
        all.extend(simple(&mut c, "COMMIT", ok(b'I', &["COMMIT"])));
        let mut local = None;
        let applied = apply_ops(&journal, all, sid, node, &src, &mut local);
        assert_eq!(applied.committed, 1);
        assert_eq!(journal.active_count().await, 0);
        let committed = journal.committed_after(0).await;
        assert_eq!(committed.len(), 1);
        let tx = &committed[0];
        assert_eq!(tx.commit_seq, Some(1));
        assert_eq!(tx.commit_tag.as_deref(), Some("COMMIT"));
        assert_eq!(tx.source, src);
        assert!(tx.incomplete_reason.is_none());
        let stmts: Vec<&str> = tx.entries.iter().map(|e| e.statement.as_str()).collect();
        assert_eq!(
            stmts,
            vec!["insert into t values ('a')", "insert into t values ('c')"]
        );
        assert!(tx
            .entries
            .iter()
            .all(|e| e.statement_type == StatementType::Insert));
        assert!(tx
            .entries
            .iter()
            .all(|e| matches!(e.outcome, StatementOutcome::Succeeded { .. })));

        // An auto-commit write follows in commit order.
        let ops = simple(&mut c, "delete from t", ok(b'I', &["DELETE 2"]));
        let applied = apply_ops(&journal, ops, sid, node, &src, &mut local);
        assert_eq!(applied.committed, 1);
        let committed = journal.committed_after(1).await;
        assert_eq!(committed.len(), 1);
        assert_eq!(committed[0].commit_seq, Some(2));
        assert_eq!(committed[0].entries[0].rows_affected, Some(2));
        let stats = journal.stats().await;
        assert_eq!(stats.committed_transactions, 2);
        assert_eq!(stats.commit_seq_high, 2);
        assert_eq!(stats.committed_total, 2);
    }

    #[tokio::test]
    async fn tenant_budget_refusal_retains_only_an_incomplete_charged_record() {
        let journal = TransactionJournal::new();
        let mut capture = SessionCapture::default();
        let source = SourceIdentity {
            client_addr: "c".into(),
            user: "u".into(),
            database: "d".into(),
            backend: "b".into(),
            tenant: Some("t".into()),
        };
        let mut ops = simple(&mut capture, "BEGIN", ok(b'T', &["BEGIN"]));
        ops.extend(simple(
            &mut capture,
            "INSERT INTO t VALUES ('a long payload that must exceed the tenant cap')",
            ok(b'T', &["INSERT 0 1"]),
        ));
        ops.extend(simple(
            &mut capture,
            "INSERT INTO t VALUES ('another statement after capture was disabled')",
            ok(b'T', &["INSERT 0 1"]),
        ));
        ops.extend(simple(&mut capture, "COMMIT", ok(b'I', &["COMMIT"])));

        // The initial transaction record fits, and the deliberately compact
        // incomplete marker plus commit tag fits; the captured statement does
        // not. This proves the refusal path keeps no partial replay payload.
        let marker_size =
            512 + 1 + 1 + 1 + 1 + 1 + TENANT_JOURNAL_BUDGET_REASON.len() + "COMMIT".len();
        let budget = crate::tenant_slots::TenantJournalBudget::new("t", marker_size);
        let mut local = None;
        let applied = apply_ops_with_tenant_budget(
            &journal,
            ops,
            Uuid::new_v4(),
            NodeId::new(),
            &source,
            &mut local,
            Some(&budget),
        );

        assert_eq!(applied.committed, 1);
        assert!(local.is_none());
        let committed = journal.committed_after(0).await;
        assert_eq!(committed.len(), 1);
        assert!(committed[0].entries.is_empty());
        assert_eq!(
            committed[0].incomplete_reason.as_deref(),
            Some(TENANT_JOURNAL_BUDGET_REASON)
        );
        assert!(committed[0].tenant_journal_charge.is_some());
        assert_eq!(budget.used(), committed[0].retained_size_bytes());
    }

    #[tokio::test]
    async fn tenant_budget_that_cannot_hold_marker_sets_sticky_capture_gap() {
        let journal = TransactionJournal::new();
        let mut capture = SessionCapture::default();
        let source = SourceIdentity {
            tenant: Some("t".into()),
            ..SourceIdentity::default()
        };
        let ops = simple(
            &mut capture,
            "BEGIN; INSERT INTO t VALUES (1); COMMIT",
            ok(b'I', &["BEGIN", "INSERT 0 1", "COMMIT"]),
        );
        let budget = crate::tenant_slots::TenantJournalBudget::new("t", 1);
        let mut local = None;
        apply_ops_with_tenant_budget(
            &journal,
            ops,
            Uuid::new_v4(),
            NodeId::new(),
            &source,
            &mut local,
            Some(&budget),
        );
        assert!(journal.has_capture_gap());
        assert!(local.is_none());
        assert!(journal.committed_after(0).await.is_empty());
    }

    #[tokio::test]
    async fn tenant_budget_shrinks_on_rollback_to_and_releases_on_rollback() {
        let journal = TransactionJournal::new();
        let mut capture = SessionCapture::default();
        let source = SourceIdentity {
            tenant: Some("t".into()),
            ..SourceIdentity::default()
        };
        let budget = crate::tenant_slots::TenantJournalBudget::new("t", 16 * 1024);
        let mut local = None;
        let apply = |ops, local: &mut Option<TransactionJournalEntry>| {
            apply_ops_with_tenant_budget(
                &journal,
                ops,
                Uuid::nil(),
                NodeId::new(),
                &source,
                local,
                Some(&budget),
            )
        };

        apply(
            simple(&mut capture, "BEGIN", ok(b'T', &["BEGIN"])),
            &mut local,
        );
        apply(
            simple(
                &mut capture,
                "INSERT INTO t VALUES (1)",
                ok(b'T', &["INSERT 0 1"]),
            ),
            &mut local,
        );
        apply(
            simple(&mut capture, "SAVEPOINT s", ok(b'T', &["SAVEPOINT"])),
            &mut local,
        );
        let at_savepoint = budget.used();
        apply(
            simple(
                &mut capture,
                "INSERT INTO t VALUES (2)",
                ok(b'T', &["INSERT 0 1"]),
            ),
            &mut local,
        );
        let after_second_entry = budget.used();
        assert!(after_second_entry > at_savepoint);
        apply(
            simple(&mut capture, "ROLLBACK TO s", ok(b'T', &["ROLLBACK"])),
            &mut local,
        );
        let after_rollback_to = budget.used();
        assert!(after_rollback_to < after_second_entry);
        assert!(after_rollback_to >= at_savepoint);
        apply(
            simple(&mut capture, "ROLLBACK", ok(b'I', &["ROLLBACK"])),
            &mut local,
        );
        assert!(local.is_none());
        assert_eq!(budget.used(), 0);
        assert_eq!(journal.active_count().await, 0);
    }

    #[tokio::test]
    async fn tenant_budget_is_shared_by_active_sessions() {
        let journal = TransactionJournal::new();
        let source = SourceIdentity {
            client_addr: "c".into(),
            user: "u".into(),
            database: "d".into(),
            backend: "b".into(),
            tenant: Some("t".into()),
        };
        let cap = TransactionJournalEntry::new(Uuid::nil(), Uuid::nil(), NodeId::new(), 0)
            .with_source(source.clone())
            .retained_size_bytes();
        let budget = crate::tenant_slots::TenantJournalBudget::new("t", cap);
        let mut first = None;
        let mut second = None;
        let first_id = Uuid::new_v4();
        let second_id = Uuid::new_v4();
        apply_ops_with_tenant_budget(
            &journal,
            vec![JournalOp::Begin { tx_id: first_id }],
            Uuid::new_v4(),
            NodeId::new(),
            &source,
            &mut first,
            Some(&budget),
        );
        apply_ops_with_tenant_budget(
            &journal,
            vec![JournalOp::Begin { tx_id: second_id }],
            Uuid::new_v4(),
            NodeId::new(),
            &source,
            &mut second,
            Some(&budget),
        );
        assert!(first.is_some());
        assert!(second.is_none());
        assert_eq!(budget.used(), cap);
        assert_eq!(journal.active_count().await, 1);
        assert!(journal.has_capture_gap());
    }

    #[tokio::test]
    async fn auto_commit_budget_refusal_keeps_only_incomplete_marker() {
        let journal = TransactionJournal::new();
        let mut capture = SessionCapture::default();
        let source = SourceIdentity {
            client_addr: "c".into(),
            user: "u".into(),
            database: "d".into(),
            backend: "b".into(),
            tenant: Some("t".into()),
        };
        let ops = simple(
            &mut capture,
            "INSERT INTO t VALUES ('a payload too large for this cap')",
            ok(b'I', &["INSERT 0 1"]),
        );
        let marker_size =
            512 + 1 + 1 + 1 + 1 + 1 + TENANT_JOURNAL_BUDGET_REASON.len() + "INSERT 0 1".len();
        let budget = crate::tenant_slots::TenantJournalBudget::new("t", marker_size);
        let mut local = None;
        let applied = apply_ops_with_tenant_budget(
            &journal,
            ops,
            Uuid::new_v4(),
            NodeId::new(),
            &source,
            &mut local,
            Some(&budget),
        );
        assert_eq!(applied.committed, 1);
        let committed = journal.committed_after(0).await;
        assert_eq!(committed.len(), 1);
        assert!(committed[0].entries.is_empty());
        assert_eq!(
            committed[0].incomplete_reason.as_deref(),
            Some(TENANT_JOURNAL_BUDGET_REASON)
        );
        assert_eq!(budget.used(), committed[0].retained_size_bytes());
    }

    #[tokio::test]
    async fn explicit_and_auto_commit_tags_are_included_in_tenant_budget() {
        let source = SourceIdentity {
            client_addr: "c".into(),
            user: "u".into(),
            database: "d".into(),
            backend: "b".into(),
            tenant: Some("t".into()),
        };
        let mut explicit_capture = SessionCapture::default();
        let mut explicit_ops = simple(&mut explicit_capture, "BEGIN", ok(b'T', &["BEGIN"]));
        explicit_ops.extend(simple(
            &mut explicit_capture,
            "INSERT INTO t VALUES ('payload')",
            ok(b'T', &["INSERT 0 1"]),
        ));
        explicit_ops.extend(simple(
            &mut explicit_capture,
            "COMMIT",
            ok(b'I', &["COMMIT"]),
        ));

        let mut auto_capture = SessionCapture::default();
        let auto_ops = simple(
            &mut auto_capture,
            "INSERT INTO t VALUES ('payload')",
            ok(b'I', &["INSERT 0 1"]),
        );

        for (name, ops, tag) in [
            ("explicit commit", explicit_ops, "COMMIT"),
            ("auto-commit", auto_ops, "INSERT 0 1"),
        ] {
            let node = NodeId::new();
            let session_id = Uuid::new_v4();
            let baseline = TransactionJournal::new();
            let mut baseline_local = None;
            apply_ops_with_tenant_budget(
                &baseline,
                ops.clone(),
                session_id,
                node,
                &source,
                &mut baseline_local,
                None,
            );
            let full_record_size = baseline.committed_after(0).await[0].retained_size_bytes();
            let cap_without_commit_tag = full_record_size - tag.len();

            let journal = TransactionJournal::new();
            let budget = crate::tenant_slots::TenantJournalBudget::new("t", cap_without_commit_tag);
            let mut local = None;
            let applied = apply_ops_with_tenant_budget(
                &journal,
                ops,
                session_id,
                node,
                &source,
                &mut local,
                Some(&budget),
            );
            let committed = journal.committed_after(0).await;

            assert_eq!(applied.committed, 1, "{name}");
            assert_eq!(committed.len(), 1, "{name}");
            assert!(committed[0].entries.is_empty(), "{name}");
            assert_eq!(
                committed[0].incomplete_reason.as_deref(),
                Some(TENANT_JOURNAL_BUDGET_REASON),
                "{name}"
            );
            assert_eq!(committed[0].commit_tag.as_deref(), Some(tag), "{name}");
            assert_eq!(budget.used(), committed[0].retained_size_bytes(), "{name}");
            assert!(budget.used() <= cap_without_commit_tag, "{name}");
            assert!(!journal.has_capture_gap(), "{name}");
            assert_eq!(budget.refusals(), 1, "{name}");
        }
    }

    /// Build a `Bind` payload: portal, statement, param formats, values.
    fn bind_payload(
        portal: &str,
        stmt: &str,
        formats: &[i16],
        values: &[Option<&[u8]>],
    ) -> Vec<u8> {
        let mut b = Vec::new();
        b.extend_from_slice(portal.as_bytes());
        b.push(0);
        b.extend_from_slice(stmt.as_bytes());
        b.push(0);
        b.extend_from_slice(&(formats.len() as u16).to_be_bytes());
        for f in formats {
            b.extend_from_slice(&f.to_be_bytes());
        }
        b.extend_from_slice(&(values.len() as u16).to_be_bytes());
        for v in values {
            match v {
                None => b.extend_from_slice(&(-1i32).to_be_bytes()),
                Some(x) => {
                    b.extend_from_slice(&(x.len() as i32).to_be_bytes());
                    b.extend_from_slice(x);
                }
            }
        }
        b.extend_from_slice(&0u16.to_be_bytes());
        b
    }

    #[test]
    fn node_id_for_backend_is_stable_and_distinct() {
        assert_eq!(node_id_for_backend("a:1"), node_id_for_backend("a:1"));
        assert_ne!(node_id_for_backend("a:1"), node_id_for_backend("a:2"));
        assert_eq!(node_id_for_backend("a:1").0.get_version_num(), 4);
    }

    #[test]
    fn bind_params_decode_formats_and_nulls() {
        let p = bind_payload("", "", &[1], &[Some(b"\x01"), None]);
        let (_, _, rest) = bind_head(&p).unwrap();
        assert_eq!(
            bind_params(rest).unwrap(),
            vec![JournalValue::Binary(vec![1]), JournalValue::Null]
        );
        let p = bind_payload("", "", &[], &[Some(&[0xff, 0xfe])]);
        let (_, _, rest) = bind_head(&p).unwrap();
        assert_eq!(
            bind_params(rest).unwrap(),
            vec![JournalValue::TextRaw(vec![0xff, 0xfe])]
        );
        assert!(bind_params(&[0, 0, 0]).is_none());
    }
}

#[cfg(all(test, any(feature = "query-cache", feature = "edge-proxy")))]
mod classify_fast_path_tests {
    use super::classify;

    /// The plain-ASCII fast path answers the journal's `classify` as the
    /// lexer does, on generated plain and non-plain statements.
    #[test]
    fn classify_fast_path_matches_the_lexer() {
        for sql in crate::sql_text::generated_statements(0x5EED_CAFE_F00D_1234, 20_000) {
            let fast = classify(&sql);
            let slow = crate::sql_text::with_lexer_only(|| classify(&sql));
            assert_eq!(fast, slow, "{sql:?}");
        }
    }
}

#[cfg(all(test, any(feature = "query-cache", feature = "edge-proxy")))]
mod explain_analyze_tests {
    use super::{classify, StmtKind};

    /// `EXPLAIN ANALYZE` executes the statement it explains: the journal and
    /// the C-02 generations see the write it makes, in every spelling.
    #[test]
    fn explain_analyze_of_a_write_is_a_write() {
        for sql in [
            "EXPLAIN ANALYZE UPDATE t SET v = 1 WHERE id = 1",
            "explain analyse update t set v = 1",
            "EXPLAIN (ANALYZE) DELETE FROM t",
            "EXPLAIN (ANALYZE true, COSTS OFF) INSERT INTO t VALUES (1)",
            "EXPLAIN (COSTS OFF, ANALYZE on) UPDATE t SET v = 1",
            "EXPLAIN (ANALYZE 1) UPDATE t SET v = 1",
            "EXPLAIN ANALYZE VERBOSE UPDATE t SET v = 1",
            "EXPLAIN /* plan */ ANALYZE -- why\n UPDATE t SET v = 1",
            "EXPLAIN ANALYZE WITH x AS (SELECT 1) DELETE FROM t",
            "EXPLAIN ANALYZE CREATE TABLE t2 (a int)",
            "EXPLAIN ANALYZE UPDATE t SET v = 1; SELECT 1",
        ] {
            assert_eq!(classify(sql).0, StmtKind::Write, "{sql:?}");
        }
    }

    /// `EXPLAIN` without ANALYZE executes nothing, and an explained read is
    /// a read.
    #[test]
    fn explain_without_analyze_and_explained_reads_are_reads() {
        for sql in [
            "EXPLAIN UPDATE t SET v = 1",
            "EXPLAIN (VERBOSE, COSTS OFF) UPDATE t SET v = 1",
            "EXPLAIN (ANALYZE false) UPDATE t SET v = 1",
            "EXPLAIN (ANALYZE off, BUFFERS) DELETE FROM t",
            "EXPLAIN ANALYZE SELECT * FROM t",
            "EXPLAIN ANALYZE SELECT v FROM t WHERE id = 1",
        ] {
            assert_eq!(classify(sql).0, StmtKind::Read, "{sql:?}");
        }
    }

    /// An EXPLAIN ANALYZE whose statement the lexer cannot read is of
    /// unknown effect: opaque, so the transaction is marked incomplete.
    #[test]
    fn explain_analyze_without_a_readable_statement_fails_closed() {
        for sql in [
            "EXPLAIN ANALYZE",
            "EXPLAIN (ANALYZE",
            "EXPLAIN (ANALYZE) ",
            "EXPLAIN ANALYZE /* open",
        ] {
            assert_eq!(classify(sql).0, StmtKind::Opaque, "{sql:?}");
        }
    }

    #[test]
    fn classify_trailing_semicolon_and_multi_statement_match() {
        use super::Control;
        assert_eq!(classify("SELECT 1"), (StmtKind::Read, false));
        assert_eq!(classify("SELECT 1;"), (StmtKind::Read, false));
        assert_eq!(
            classify("INSERT INTO t VALUES (1);"),
            (StmtKind::Write, false)
        );
        assert_eq!(
            classify("BEGIN; INSERT INTO t VALUES (1); COMMIT;"),
            (StmtKind::Write, true)
        );
        assert_eq!(
            classify("ABORT WORK TO SAVEPOINT s1"),
            (StmtKind::Control(Control::RollbackTo("s1".into())), false)
        );
        assert_eq!(
            classify("ROLLBACK TO sp2"),
            (StmtKind::Control(Control::RollbackTo("sp2".into())), false)
        );
        assert_eq!(
            classify("COMMIT PREPARED 'g1'"),
            (StmtKind::Control(Control::Passive), false)
        );
        assert_eq!(classify("COPY t FROM STDIN"), (StmtKind::Copy, false));
        assert_eq!(classify("BEGIN; COMMIT"), (StmtKind::Read, true));
    }
}
