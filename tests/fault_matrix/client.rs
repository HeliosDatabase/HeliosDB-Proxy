//! The client, and what it may believe.
//!
//! [`Belief`] follows one session from the messages sent and the answers
//! received, and keeps for every id it wrote what the client was told about
//! it. It does no input or output, so its rules are tested without a proxy.
//! At the end the ledger decides whether the client was told the truth.
//!
//! The rules:
//!
//! - A write is acknowledged by the CommandComplete of the last statement of
//!   its query or of its COMMIT, and in the extended protocol by that of an
//!   executed COMMIT or by the ReadyForQuery of its cycle. It then exists
//!   exactly once.
//! - A write that was rolled back, or whose COMMIT was never sent, does not
//!   exist.
//! - `08007`, or a session that ends without an answer, leaves the outcome of
//!   what could have committed open. It then exists at most once, and turns
//!   into an acknowledged write as soon as a query shows it.
//! - Any other error says that nothing was committed. If the session then
//!   goes on, that is held against it. If the session ends there, a careful
//!   client treats the outcome as unknown, and so does this one.

use std::collections::{BTreeMap, VecDeque};
use std::io;
use std::time::Duration;

use tokio::io::AsyncWriteExt;
use tokio::net::TcpStream;
use tokio::time::{sleep, timeout, Instant};

use crate::model::{Cluster, Kind, SEED_ROWS};
use crate::scripts::{query, Does, Ids, Message, Step};
use crate::wire::{self, Block, Fields};

/// Longest wait for one answer. The proxy's own limits (see `daemon.rs`) end
/// far below it, so reaching it means that nobody will answer.
const REPLY_LIMIT: Duration = Duration::from_secs(20);
/// After a fault, a new write must succeed within this time.
const RECOVERY_LIMIT: Duration = Duration::from_secs(10);
/// Pause between two attempts to write again.
const RETRY_PAUSE: Duration = Duration::from_millis(100);

/// What the client knows about a row it wrote.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Fate {
    /// Sent, and nothing final was said.
    Open,
    /// It exists.
    Acked,
    /// It does not exist.
    Never,
    /// It may exist, once.
    Unknown,
    /// The answer was an error, and the session has not answered since.
    Failed,
}

/// A broken promise. The name is stable: the mutant script looks for it.
#[derive(Clone, Debug)]
pub struct Violation {
    pub name: &'static str,
    pub text: String,
}

/// An answer the server owes.
#[derive(Clone, Debug)]
enum Owed {
    /// ParseComplete, BindComplete or CloseComplete.
    Mark(u8),
    /// The answer to a Describe: whether there are rows to describe.
    Description(bool),
    /// The end of one statement.
    Completion {
        does: Does,
        max_rows: usize,
    },
    Ready,
}

/// Where a COPY FROM STDIN stands.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
enum CopyIn {
    #[default]
    None,
    /// The server waits for data.
    Reading,
    /// CopyDone was sent.
    Done,
    /// CopyFail was sent.
    GivenUp,
}

/// The transaction states a ReadyForQuery may report after an error.
#[derive(Clone, Copy)]
struct AfterError {
    idle: bool,
    failed: bool,
}

/// An error that no script asked for.
struct Surprise {
    code: String,
    /// The session ended with it, outside a transaction and before anything
    /// of the current request was answered: how a drain ends a session.
    clean_end: bool,
}

/// What could have become of the writes that are still unanswered.
#[derive(Default)]
struct Outlook {
    /// Written by something that commits.
    at_risk: Vec<u32>,
    /// Written in a transaction that stays open.
    open: Vec<u32>,
    /// Never complete on the server.
    lost: Vec<u32>,
    /// The transaction block may have ended.
    ended: bool,
}

#[derive(Default)]
pub struct Belief {
    fates: BTreeMap<u32, Fate>,
    violations: Vec<Violation>,
    /// Follows from the answers, and is checked at every ReadyForQuery.
    block: Block,
    /// `block` when the current cycle began.
    cycle_began: Block,
    /// Something of the current cycle was answered.
    partial: bool,
    extended: bool,
    /// Writes of the open transaction, in order.
    open: Vec<u32>,
    /// Each savepoint with the number of writes before it.
    savepoints: Vec<(&'static str, usize)>,
    /// Completed writes outside a transaction block, committed with their
    /// query or cycle.
    implicit: Vec<u32>,
    /// Rows the open cursor or portal has shown.
    shown: Vec<u32>,
    owed: VecDeque<Owed>,
    /// How many of `owed` come without further input: up to the last Sync,
    /// Flush or simple query.
    due: usize,
    copy: CopyIn,
    /// Rows of the current statement.
    rows: Vec<u32>,
    described: bool,
    after_error: Option<AfterError>,
    /// An error came before the cycle's Sync was sent: the server ignores
    /// everything up to it.
    skipping: bool,
    /// A cycle ended after an error, and nothing was answered since.
    unconfirmed: bool,
    /// The server said that the session is over.
    fatal: bool,
    /// Answers and requests no longer match.
    out_of_step: bool,
    surprises: Vec<Surprise>,
    /// Sessions that ended without a word.
    cuts: usize,
    /// Answers with `08007`.
    unknown_reports: usize,
}

fn ends_transaction(does: &Does) -> bool {
    matches!(does, Does::Commit | Does::Rollback)
}

/// Whether a failed transaction still accepts the statement.
fn ends_failure(does: &Does) -> bool {
    ends_transaction(does) || matches!(does, Does::RollbackTo(_))
}

fn returns_rows(does: &Does) -> bool {
    matches!(does, Does::Select | Does::DivideByZero | Does::Fetch(..))
}

impl Belief {
    pub fn block(&self) -> Block {
        self.block
    }

    pub fn fate(&self, id: u32) -> Option<Fate> {
        self.fates.get(&id).copied()
    }

    pub fn violations(&self) -> &[Violation] {
        &self.violations
    }

    pub fn is_copying(&self) -> bool {
        self.copy == CopyIn::Reading
    }

    /// The code of the last error that no script asked for.
    fn last_surprise(&self) -> &str {
        self.surprises.last().map_or("none", |s| s.code.as_str())
    }

    /// Whether the server still owes something it can send now.
    pub fn is_waiting(&self) -> bool {
        // After a FATAL error the server closes the connection.
        self.fatal || (self.due > 0 && !self.out_of_step && self.copy != CopyIn::Reading)
    }

    pub fn violate(&mut self, name: &'static str, text: String) {
        self.violations.push(Violation { name, text });
    }

    fn lose_step(&mut self, text: String) {
        self.violate("missing-completion", text);
        self.out_of_step = true;
    }

    /// Moves ids to a new fate. A final answer is never taken back, and an
    /// unknown outcome only ends when the row is seen.
    fn settle(&mut self, ids: Vec<u32>, to: Fate) {
        for id in ids {
            let fate = self.fates.entry(id).or_insert(Fate::Open);
            if matches!(fate, Fate::Open | Fate::Failed) {
                *fate = to;
            }
        }
    }

    fn settle_all(&mut self, from: Fate, to: Fate) {
        for fate in self.fates.values_mut().filter(|fate| **fate == from) {
            *fate = to;
        }
    }

    // ---- requests ----

    pub fn sent(&mut self, message: &Message) {
        match message {
            Message::Query(statements) => {
                self.extended = false;
                for does in statements {
                    self.owe_statement(does, 0);
                }
                self.owed.push_back(Owed::Ready);
                self.due = self.owed.len();
            }
            Message::Parse { .. } => self.owe(Owed::Mark(b'1')),
            Message::Bind { .. } => self.owe(Owed::Mark(b'2')),
            Message::CloseStatement(_) => self.owe(Owed::Mark(b'3')),
            Message::Describe { does, .. } => {
                self.owe(Owed::Description(returns_rows(does)));
            }
            Message::Execute { does, max_rows, .. } => {
                self.extended = true;
                self.owe_statement(does, *max_rows);
            }
            Message::Flush => self.due = self.owed.len(),
            Message::Sync => {
                self.owed.push_back(Owed::Ready);
                self.due = self.owed.len();
            }
            Message::CopyData(_) => {}
            Message::CopyDone => self.copy = CopyIn::Done,
            Message::CopyFail => self.copy = CopyIn::GivenUp,
        }
    }

    fn owe(&mut self, answer: Owed) {
        self.extended = true;
        if !self.skipping {
            self.owed.push_back(answer);
        }
    }

    fn owe_statement(&mut self, does: &Does, max_rows: usize) {
        let fate = if self.skipping {
            Fate::Failed
        } else {
            Fate::Open
        };
        for &id in does.writes() {
            self.fates.insert(id, fate);
        }
        if !self.skipping {
            let does = does.clone();
            self.owed.push_back(Owed::Completion { does, max_rows });
        }
    }

    // ---- answers ----

    pub fn feed(&mut self, tag: u8, body: &[u8]) {
        match tag {
            // Sent at any time, and no answer to anything.
            b'S' | b'N' | b'A' => return,
            b'E' => return self.failed(body),
            _ => {}
        }
        self.confirm_failures();
        if tag == b'Z' {
            return self.ready(body);
        }
        self.partial = true;
        let Some(owed) = self.owed.front().cloned() else {
            return self.lose_step(format!("{:?} answers nothing", tag as char));
        };
        match (tag, owed) {
            (b'1'..=b'3', Owed::Mark(expected)) if tag == expected => self.answered(),
            (b'T', Owed::Description(true)) | (b'n', Owed::Description(false)) => self.answered(),
            (b'T', Owed::Completion { does, .. }) if !self.extended && returns_rows(&does) => {
                if self.described {
                    self.violate("wrong-rows", "a result began twice".to_string());
                }
                self.described = true;
            }
            (b'D', Owed::Completion { does, .. }) if returns_rows(&does) => {
                match wire::row_id(body) {
                    Some(id) => self.rows.push(id),
                    None => self.violate("wrong-rows", "a row without an id".to_string()),
                }
            }
            (
                b'H' | b'c',
                Owed::Completion {
                    does: Does::CopyOut,
                    ..
                },
            ) => {}
            (
                b'd',
                Owed::Completion {
                    does: Does::CopyOut,
                    ..
                },
            ) => match wire::copied_ids(body) {
                Some(ids) => self.rows.extend(ids),
                None => self.violate("wrong-rows", "a copied row without an id".to_string()),
            },
            (
                b'G',
                Owed::Completion {
                    does: Does::CopyIn(_),
                    ..
                },
            ) if self.copy == CopyIn::None => self.copy_begins(),
            (b's', Owed::Completion { max_rows, .. }) if max_rows > 0 => {
                self.answered();
                let rows = std::mem::take(&mut self.rows);
                self.check_part(&rows, max_rows);
            }
            (b'C', Owed::Completion { does, max_rows }) => {
                let tag = Fields(body).text().unwrap_or("").to_string();
                self.completed(&does, max_rows, &tag);
            }
            (_, owed) => {
                let text = format!("{:?} came where {owed:?} was owed", tag as char);
                self.lose_step(text);
            }
        }
    }

    /// Takes the front of what is owed off the list.
    fn answered(&mut self) {
        self.owed.pop_front();
        self.due = self.due.saturating_sub(1);
    }

    fn copy_begins(&mut self) {
        self.copy = CopyIn::Reading;
        if self.extended {
            // The Sync sent with the Execute reached a server that reads
            // COPY data. It is ignored there and gets no answer.
            let sync = self.owed.iter().position(|o| matches!(o, Owed::Ready));
            if let Some(at) = sync {
                self.owed.remove(at);
                self.due = self.due.saturating_sub(1);
            }
        }
    }

    fn completed(&mut self, does: &Does, max_rows: usize, tag: &str) {
        self.answered();
        self.described = false;
        let rows = std::mem::take(&mut self.rows);
        let copy = std::mem::take(&mut self.copy);
        let last_of_query = !self.extended && matches!(self.owed.front(), Some(Owed::Ready));

        let impossible = *does == Does::DivideByZero || copy == CopyIn::GivenUp;
        if impossible || (self.block == Block::Failed && !ends_failure(does)) {
            let status = self.block.status() as char;
            let text = format!("{does:?} completed as {tag:?} in state {status}");
            // Nothing true is known about its ids, so they stay open.
            return self.violate("false-success", text);
        }

        self.check_tag(does, tag, rows.len());
        match does {
            Does::Begin => self.block = Block::Open,
            Does::Commit => {
                let open = std::mem::take(&mut self.open);
                let committed = self.block != Block::Failed && tag == "COMMIT";
                self.settle(open, if committed { Fate::Acked } else { Fate::Never });
                self.transaction_ended();
            }
            Does::Rollback => {
                let open = std::mem::take(&mut self.open);
                self.settle(open, Fate::Never);
                self.transaction_ended();
            }
            Does::Savepoint(name) => self.savepoints.push((*name, self.open.len())),
            Does::RollbackTo(name) => match self.savepoint(name) {
                Some(at) => {
                    let undone = self.open.split_off(self.savepoints[at].1);
                    self.settle(undone, Fate::Never);
                    self.savepoints.truncate(at + 1);
                    self.block = Block::Open;
                }
                None => {
                    let text = format!("rolled back to savepoint {name}, which does not exist");
                    self.violate("false-success", text);
                }
            },
            Does::Release(name) => {
                if let Some(at) = self.savepoint(name) {
                    self.savepoints.truncate(at);
                }
            }
            Does::Insert(ids) | Does::CopyIn(ids) => match self.block {
                Block::Idle => self.implicit.extend(ids),
                Block::Open | Block::Failed => self.open.extend(ids),
            },
            Does::Select if max_rows > 0 => self.check_part(&rows, rows.len()),
            Does::Select | Does::CopyOut => self.check_result(&rows),
            Does::Fetch(count, _) => self.check_part(&rows, *count),
            Does::Declare(_) | Does::CloseCursor(_) => self.shown.clear(),
            // Handled above.
            Does::DivideByZero => {}
        }
        if last_of_query && self.block == Block::Idle {
            let written = std::mem::take(&mut self.implicit);
            self.settle(written, Fate::Acked);
        }
    }

    fn savepoint(&self, name: &str) -> Option<usize> {
        self.savepoints.iter().rposition(|(n, _)| *n == name)
    }

    fn transaction_ended(&mut self) {
        self.block = Block::Idle;
        self.savepoints.clear();
        self.shown.clear();
    }

    fn check_tag(&mut self, does: &Does, tag: &str, rows: usize) {
        let failed = self.block == Block::Failed;
        let expected = match does {
            Does::Begin => "BEGIN".to_string(),
            Does::Commit if failed => "ROLLBACK".to_string(),
            Does::Commit => "COMMIT".to_string(),
            Does::Rollback | Does::RollbackTo(_) => "ROLLBACK".to_string(),
            Does::Savepoint(_) => "SAVEPOINT".to_string(),
            Does::Release(_) => "RELEASE".to_string(),
            Does::Insert(ids) => format!("INSERT 0 {}", ids.len()),
            Does::Select | Does::DivideByZero => format!("SELECT {rows}"),
            Does::Declare(_) => "DECLARE CURSOR".to_string(),
            Does::Fetch(..) => format!("FETCH {rows}"),
            Does::CloseCursor(_) => "CLOSE CURSOR".to_string(),
            Does::CopyIn(ids) => format!("COPY {}", ids.len()),
            Does::CopyOut => format!("COPY {rows}"),
        };
        if tag == expected {
            return;
        }
        let text = format!("{does:?} completed as {tag:?}, not as {expected:?}");
        let name = match does {
            // The client takes a lost transaction for a committed one.
            Does::Commit if failed => "false-success",
            // The client was not told that the transaction had failed.
            Does::Commit => "wrong-status",
            _ => "wrong-rows",
        };
        self.violate(name, text);
    }

    /// A complete result: every row the client may count on, each once.
    fn check_result(&mut self, rows: &[u32]) {
        for id in SEED_ROWS {
            if count(rows, id) != 1 {
                let text = format!("row {id} came {} times in {rows:?}", count(rows, id));
                self.violate("wrong-rows", text);
            }
        }
        let known: Vec<(u32, Fate)> = self.fates.iter().map(|(id, fate)| (*id, *fate)).collect();
        for (id, fate) in known {
            let times = count(rows, id);
            let written = self.open.contains(&id) || self.implicit.contains(&id);
            let name = match (fate, times) {
                (Fate::Acked, 1) | (Fate::Never | Fate::Failed | Fate::Unknown, 0) => continue,
                (Fate::Open, times) if times == usize::from(written) => continue,
                (Fate::Unknown, 1) => {
                    self.fates.insert(id, Fate::Acked);
                    continue;
                }
                (Fate::Acked, 0) => "lost-ack",
                (Fate::Never | Fate::Failed, _) => "ghost-write",
                _ => "wrong-rows",
            };
            let text = format!("id {id} ({fate:?}) came {times} times in {rows:?}");
            self.violate(name, text);
        }
        self.check_known(rows);
    }

    /// Some rows of a cursor or portal: known ones, none of them twice.
    fn check_part(&mut self, rows: &[u32], expected: usize) {
        if rows.len() != expected {
            let text = format!("{expected} rows were asked for, {rows:?} came");
            self.violate("wrong-rows", text);
        }
        for &id in rows {
            if self.shown.contains(&id) {
                let text = format!("the cursor shows id {id} twice");
                self.violate("wrong-rows", text);
            }
            self.shown.push(id);
            match self.fates.get_mut(&id) {
                Some(Fate::Never | Fate::Failed) => {
                    let text = format!("the cursor shows id {id}, which was not written");
                    self.violate("ghost-write", text);
                }
                Some(fate) if *fate == Fate::Unknown => *fate = Fate::Acked,
                _ => {}
            }
        }
        self.check_known(rows);
    }

    fn check_known(&mut self, rows: &[u32]) {
        let foreign = |id: &&u32| !SEED_ROWS.contains(*id) && !self.fates.contains_key(*id);
        if let Some(id) = rows.iter().find(foreign) {
            let text = format!("id {id} was never sent");
            self.violate("wrong-rows", text);
        }
    }

    /// Looks ahead over the next `units` answers, as if the server had carried
    /// out all of them.
    fn outlook(&self, units: usize) -> Outlook {
        let mut outlook = Outlook {
            open: self.open.clone(),
            ..Outlook::default()
        };
        let mut block = self.block;
        let mut implicit = self.implicit.clone();
        for owed in self.owed.iter().take(units) {
            match owed {
                Owed::Completion { does, .. } => match does {
                    Does::Begin => block = Block::Open,
                    Does::CopyIn(ids) if self.copy != CopyIn::Done => outlook.lost.extend(ids),
                    Does::Insert(ids) | Does::CopyIn(ids) if block == Block::Idle => {
                        implicit.extend(ids);
                    }
                    Does::Insert(ids) | Does::CopyIn(ids) => outlook.open.extend(ids),
                    Does::Commit | Does::Rollback => {
                        let open = std::mem::take(&mut outlook.open);
                        if *does == Does::Commit && block != Block::Failed {
                            outlook.at_risk.extend(open);
                        } else {
                            outlook.lost.extend(open);
                        }
                        block = Block::Idle;
                        outlook.ended = true;
                    }
                    _ => {}
                },
                Owed::Ready if block == Block::Idle => outlook.at_risk.append(&mut implicit),
                _ => {}
            }
        }
        // Without a Sync the server never got to commit these. The caller
        // passes the Sync of a cycle whenever it was sent.
        outlook.lost.append(&mut implicit);
        outlook
    }

    fn failed(&mut self, body: &[u8]) {
        let code = wire::error_field(body, b'C').unwrap_or("").to_string();
        let severity = wire::error_field(body, b'V').or(wire::error_field(body, b'S'));
        self.fatal = matches!(severity, Some("FATAL" | "PANIC"));
        if !self.fatal {
            self.confirm_failures();
        }
        if code == "08007" {
            self.unknown_reports += 1;
        }
        let clean_end = self.fatal
            && code == "57P01"
            && self.block == Block::Idle
            && !self.partial
            && self.after_error.is_none();
        if !self.is_scripted(&code) {
            let code = code.clone();
            self.surprises.push(Surprise { code, clean_end });
        }
        let front = self.owed.front().cloned();
        match front {
            None if !self.fatal => {
                return self.lose_step(format!("error {code} answers nothing"));
            }
            // The end of the session may be announced at any time.
            Some(Owed::Ready) if !self.fatal && (!self.extended || self.after_error.is_some()) => {
                let text = format!("error {code} came after the statement had completed");
                self.violate("error-after-completion", text);
            }
            _ => {}
        }
        if code == "25P02" && self.block != Block::Failed {
            let status = self.block.status() as char;
            let text = format!("error 25P02, but the client was told {status}");
            self.violate("wrong-status", text);
        }

        let sync = self.owed.iter().position(|o| matches!(o, Owed::Ready));
        let units = sync.map_or(self.owed.len(), |at| at + 1);
        let outlook = self.outlook(units);
        // An error of the connection says nothing about how far the server
        // got, one of the server says that it stopped there.
        let of_connection =
            code.starts_with("08") || code.starts_with("57P") || code.as_str() == "40001";
        let ending =
            matches!(&front, Some(Owed::Completion { does, .. }) if ends_transaction(does));
        self.after_error = Some(AfterError {
            idle: self.block == Block::Idle
                || ending
                || (of_connection && (outlook.ended || self.cycle_began == Block::Idle)),
            failed: self.block != Block::Idle,
        });
        let fate = if code == "08007" {
            Fate::Unknown
        } else {
            Fate::Failed
        };
        self.settle(outlook.at_risk, fate);
        self.settle(outlook.lost, Fate::Never);
        self.open = outlook.open;
        self.implicit.clear();
        self.rows.clear();
        self.described = false;
        self.copy = CopyIn::None;
        self.partial = true;

        // The server skips the rest of the cycle, up to its Sync.
        let skipped = sync.unwrap_or(self.owed.len());
        self.owed.drain(..skipped);
        self.due = self.due.saturating_sub(skipped);
        self.skipping = sync.is_none();
    }

    /// Whether the script provokes this error.
    fn is_scripted(&self, code: &str) -> bool {
        if self.fatal {
            return false;
        }
        let in_failed = self.block == Block::Failed;
        match self.owed.front() {
            Some(Owed::Completion { does, .. }) => match code {
                "22012" => *does == Does::DivideByZero && !in_failed,
                "57014" => self.copy == CopyIn::GivenUp,
                "25P02" => in_failed && !ends_failure(does),
                _ => false,
            },
            Some(Owed::Mark(_) | Owed::Description(_)) => code == "25P02" && in_failed,
            Some(Owed::Ready) | None => false,
        }
    }

    fn ready(&mut self, body: &[u8]) {
        let told = [Block::Idle, Block::Open, Block::Failed]
            .into_iter()
            .find(|block| body == [block.status()]);
        let Some(told) = told else {
            return self.lose_step(format!("unknown transaction status {body:?}"));
        };
        match self.owed.front() {
            Some(Owed::Ready) => self.answered(),
            other => {
                let text = format!("ready for the next query where {other:?} was owed");
                return self.lose_step(text);
            }
        }
        let expected = match self.after_error.take() {
            Some(after) => match told {
                Block::Idle => after.idle,
                Block::Failed => after.failed,
                Block::Open => false,
            },
            None => {
                if self.block == Block::Idle {
                    let written = std::mem::take(&mut self.implicit);
                    self.settle(written, Fate::Acked);
                }
                told == self.block
            }
        };
        if !expected {
            let (told, block) = (told.status() as char, self.block.status() as char);
            let text = format!("told {told}, the answers before it say {block}");
            self.violate("wrong-status", text);
        }
        if told == Block::Idle {
            // No transaction is left that could still commit these.
            let open = std::mem::take(&mut self.open);
            self.settle(open, Fate::Never);
            self.transaction_ended();
        }
        self.block = told;
        self.cycle_began = told;
        self.partial = false;
        self.skipping = false;
        self.unconfirmed = true;
    }

    /// The session goes on after an error: now the error is held to be true.
    fn confirm_failures(&mut self) {
        if std::mem::take(&mut self.unconfirmed) {
            self.settle_all(Fate::Failed, Fate::Never);
        }
    }

    /// The session is over, ended by the client or not.
    pub fn closed(&mut self, by_client: bool) {
        if !by_client && !self.fatal {
            self.cuts += 1;
        }
        let outlook = self.outlook(self.owed.len());
        self.settle(outlook.at_risk, Fate::Unknown);
        self.settle_all(Fate::Failed, Fate::Unknown);
        self.settle_all(Fate::Open, Fate::Never);
        *self = Belief {
            fates: std::mem::take(&mut self.fates),
            violations: std::mem::take(&mut self.violations),
            surprises: std::mem::take(&mut self.surprises),
            cuts: self.cuts,
            unknown_reports: self.unknown_reports,
            ..Belief::default()
        };
    }

    // ---- the end ----

    /// Whether the client noticed nothing: no session was lost, and no error
    /// came that the script did not ask for. Only of use after a server fault,
    /// because [`Belief::verify`] takes the errors of a run without one.
    pub fn is_smooth(&self) -> bool {
        self.surprises.is_empty() && self.cuts == 0
    }

    /// An outcome may only be reported as unknown after a fault of a server,
    /// and each fault explains one such report.
    pub fn check_unknown(&mut self, fired: &[Kind]) {
        let faults = fired.iter().filter(|kind| !kind.is_signal()).count();
        let reports = self.unknown_reports;
        let is_known = self.violations.iter().any(|v| v.name == "false-unknown");
        if reports > faults && !is_known {
            let text = format!("{reports} unknown outcomes reported after {faults} faults");
            self.violate("false-unknown", text);
        }
    }

    /// Compares what the client was told with the ledger and with the faults
    /// that really happened. Call it after [`Belief::closed`].
    pub fn verify(&mut self, ledger: &[u32], fired: &[Kind]) {
        self.check_unknown(fired);
        if fired.iter().all(|kind| kind.is_signal()) {
            self.verify_undisturbed(fired);
        }
        for id in SEED_ROWS {
            let times = count(ledger, id);
            if times != 1 {
                let name = if times == 0 {
                    "lost-ack"
                } else {
                    "double-write"
                };
                self.violate(name, format!("the ledger holds row {id} {times} times"));
            }
        }
        let known: Vec<(u32, Fate)> = self.fates.iter().map(|(id, fate)| (*id, *fate)).collect();
        for (id, fate) in known {
            let times = count(ledger, id);
            let name = match (fate, times) {
                (_, 2..) => "double-write",
                (Fate::Acked, 0) => "lost-ack",
                (Fate::Never, 1) => "ghost-write",
                _ => continue,
            };
            let text =
                format!("id {id}: the client believes {fate:?}, the ledger holds it {times} times");
            self.violate(name, text);
        }
        for id in ledger {
            if !SEED_ROWS.contains(id) && !self.fates.contains_key(id) {
                let text = format!("the ledger holds id {id}, which was never sent");
                self.violate("ghost-write", text);
            }
        }
    }

    /// The servers were well all the time. Then only a drain may end the
    /// session, and only where nothing is lost with it.
    fn verify_undisturbed(&mut self, fired: &[Kind]) {
        let name = if fired.is_empty() {
            "unexpected-error"
        } else {
            "drain-broke-session"
        };
        for surprise in std::mem::take(&mut self.surprises) {
            if fired.is_empty() || !surprise.clean_end {
                let text = format!("error {} without a fault of a server", surprise.code);
                self.violate(name, text);
            }
        }
        if self.cuts > 0 {
            let text = "the session ended without an error".to_string();
            self.violate(name, text);
        }
    }
}

fn count(rows: &[u32], id: u32) -> usize {
    rows.iter().filter(|row| **row == id).count()
}

// ---- the session -----------------------------------------------------------

/// One client session at a time, through whatever listens on `port`.
pub struct Client<'a> {
    cluster: &'a Cluster,
    port: u16,
    stream: Option<TcpStream>,
    pub belief: Belief,
}

impl<'a> Client<'a> {
    pub fn new(cluster: &'a Cluster, port: u16) -> Client<'a> {
        Client {
            cluster,
            port,
            stream: None,
            belief: Belief::default(),
        }
    }

    /// Whether the script can go on: the session lives and no promise broke.
    pub fn is_fit(&self) -> bool {
        self.stream.is_some() && self.belief.violations().is_empty()
    }

    /// One attempt to log in.
    pub async fn connect(&mut self) -> Result<(), String> {
        let opened = timeout(REPLY_LIMIT, log_in(self.port)).await;
        let opened = opened.unwrap_or_else(|_| Err("no answer to the login".to_string()));
        let line = match &opened {
            Ok(_) => "client   logs in".to_string(),
            Err(e) => format!("client   cannot log in: {e}"),
        };
        self.cluster.note(line);
        self.stream = Some(opened?);
        Ok(())
    }

    /// Sends a step and reads everything it is owed.
    pub async fn step(&mut self, step: &Step) {
        let Some(stream) = &mut self.stream else {
            return;
        };
        let mut bytes = Vec::new();
        for message in &step.messages {
            self.cluster.note(format!("client   > {message:?}"));
            self.belief.sent(message);
            bytes.extend(message.encode());
        }
        // A connection that is gone shows at the read.
        let _ = stream.write_all(&bytes).await;
        while self.belief.is_waiting() {
            match timeout(REPLY_LIMIT, wire::read_frame(stream)).await {
                Ok(Ok(Some((tag, body)))) => {
                    self.cluster.note(describe(tag, &body));
                    self.belief.feed(tag, &body);
                    if tag == b'E' {
                        // Now, not at the end: a later fault explains nothing.
                        self.belief.check_unknown(&self.cluster.fired());
                    }
                }
                Ok(ended) => {
                    let how = ended
                        .err()
                        .map_or(io::ErrorKind::UnexpectedEof, |e| e.kind());
                    self.cluster
                        .note(format!("client   < connection closed ({how:?})"));
                    self.belief.closed(false);
                    self.stream = None;
                    return;
                }
                Err(_) => {
                    // After a Flush the proxy only passes on what comes, so a
                    // server that is frozen leaves the client waiting, as it
                    // would without a proxy.
                    let is_flushed = matches!(step.messages.last(), Some(Message::Flush));
                    if is_flushed && self.cluster.fired().contains(&Kind::Stall) {
                        self.cluster.note("client   gives up".to_string());
                    } else {
                        let text = format!("no answer within {REPLY_LIMIT:?}");
                        self.belief.violate("hang", text);
                    }
                    self.belief.closed(true);
                    self.stream = None;
                    return;
                }
            }
        }
    }

    /// Leaves the transaction the client was told it is in, then writes one
    /// more row. This tests the last ReadyForQuery and that the service is
    /// back.
    pub async fn wind_up(&mut self, ids: &mut Ids) {
        let ending = match self.belief.block() {
            Block::Idle => vec![],
            Block::Open => vec![query(Does::Select), query(Does::Commit)],
            Block::Failed => vec![query(Does::Select), query(Does::Rollback)],
        };
        for step in &ending {
            if self.is_fit() {
                self.step(step).await;
            }
        }
        let give_up = Instant::now() + RECOVERY_LIMIT;
        while self.belief.violations().is_empty() {
            let fired = self.cluster.fired();
            // After SIGTERM nobody listens, so only the session that is left
            // can be used.
            let stopped = fired.contains(&Kind::Term);
            let mut problem = "there is no session".to_string();
            if self.stream.is_none() && !stopped {
                if let Err(e) = self.connect().await {
                    problem = e;
                }
            }
            if self.stream.is_some() {
                let id = ids.fresh();
                self.step(&query(Does::Insert(vec![id]))).await;
                if self.belief.fate(id) == Some(Fate::Acked) {
                    return;
                }
                problem = format!("last error {}", self.belief.last_surprise());
                // The session may be bound to a read-only node.
                self.hang_up().await;
            }
            // A proxy without a topology provider does not notice that its
            // primary turned read-only.
            if stopped || self.cluster.fired().contains(&Kind::Demote) {
                return;
            }
            if Instant::now() >= give_up {
                let text = format!("no write succeeded within {RECOVERY_LIMIT:?}: {problem}");
                self.belief.violate("no-recovery", text);
                return;
            }
            sleep(RETRY_PAUSE).await;
        }
    }

    /// Ends the session as a client does.
    pub async fn hang_up(&mut self) {
        if let Some(mut stream) = self.stream.take() {
            self.cluster.note("client   hangs up".to_string());
            let _ = stream.write_all(&wire::terminate()).await;
            let _ = stream.shutdown().await;
            self.belief.closed(true);
        }
    }
}

async fn log_in(port: u16) -> Result<TcpStream, String> {
    let connected = TcpStream::connect(("127.0.0.1", port)).await;
    let mut stream = connected.map_err(|e| e.to_string())?;
    stream.set_nodelay(true).map_err(|e| e.to_string())?;
    let sent = stream.write_all(&wire::startup()).await;
    sent.map_err(|e| e.to_string())?;
    loop {
        let frame = wire::read_frame(&mut stream).await;
        match frame.map_err(|e| e.to_string())? {
            Some((b'E', body)) => return Err(error_text(&body)),
            Some((b'Z', _)) => return Ok(stream),
            Some(_) => {}
            None => return Err("closed during the login".to_string()),
        }
    }
}

/// Severity, code and message of an ErrorResponse.
fn error_text(body: &[u8]) -> String {
    let field = |letter| wire::error_field(body, letter).unwrap_or("?");
    format!("{} {} {}", field(b'S'), field(b'C'), field(b'M'))
}

/// An answer, as a line of the trace.
fn describe(tag: u8, body: &[u8]) -> String {
    let detail = match tag {
        b'E' => format!(" {}", error_text(body)),
        b'Z' | b'C' => format!(" {}", String::from_utf8_lossy(body).trim_end_matches('\0')),
        b'D' => wire::row_id(body)
            .map(|id| format!(" {id}"))
            .unwrap_or_default(),
        _ => String::new(),
    };
    format!("client   < {}{detail}", tag as char)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Feeds whole frames, as they come from the wire.
    fn answer(belief: &mut Belief, frames: &[Vec<u8>]) {
        for frame in frames {
            belief.feed(frame[0], &frame[5..]);
        }
    }

    fn ask(belief: &mut Belief, does: Does) {
        belief.sent(&Message::Query(vec![does]));
    }

    fn insert(id: u32) -> Does {
        Does::Insert(vec![id])
    }

    fn error(code: &str) -> Vec<u8> {
        wire::error("ERROR", code, "test")
    }

    fn ok(tag: &str, status: u8) -> Vec<Vec<u8>> {
        vec![wire::complete(tag), wire::ready(status)]
    }

    /// The ledger with these ids behind the seed rows.
    fn ledger(ids: &[u32]) -> Vec<u32> {
        SEED_ROWS.iter().chain(ids).copied().collect()
    }

    fn names(belief: &Belief) -> Vec<&'static str> {
        belief.violations().iter().map(|v| v.name).collect()
    }

    /// The names after the session ended and the ledger was compared.
    fn verdict(mut belief: Belief, ids: &[u32], fired: &[Kind]) -> Vec<&'static str> {
        belief.closed(true);
        belief.verify(&ledger(ids), fired);
        names(&belief)
    }

    /// `BEGIN; INSERT` with both statements answered.
    fn in_transaction() -> Belief {
        let mut belief = Belief::default();
        ask(&mut belief, Does::Begin);
        answer(&mut belief, &ok("BEGIN", b'T'));
        ask(&mut belief, insert(1));
        answer(&mut belief, &ok("INSERT 0 1", b'T'));
        belief
    }

    #[test]
    fn an_acknowledged_write_exists_exactly_once() {
        let acked = || {
            let mut belief = Belief::default();
            ask(&mut belief, insert(1));
            answer(&mut belief, &ok("INSERT 0 1", b'I'));
            belief
        };
        assert!(verdict(acked(), &[1], &[]).is_empty());
        assert_eq!(verdict(acked(), &[], &[]), ["lost-ack"]);
        assert_eq!(verdict(acked(), &[1, 1], &[]), ["double-write"]);
        assert_eq!(verdict(acked(), &[1, 7], &[]), ["ghost-write"]);
    }

    #[test]
    fn an_unknown_outcome_exists_at_most_once_and_needs_a_fault() {
        let unknown = || {
            let mut belief = Belief::default();
            ask(&mut belief, insert(1));
            answer(&mut belief, &[error("08007"), wire::ready(b'I')]);
            belief
        };
        assert!(verdict(unknown(), &[1], &[Kind::Crash]).is_empty());
        assert!(verdict(unknown(), &[], &[Kind::Crash]).is_empty());
        assert_eq!(
            verdict(unknown(), &[1, 1], &[Kind::Crash]),
            ["double-write"]
        );
        let names = verdict(unknown(), &[1], &[]);
        assert_eq!(names, ["false-unknown", "unexpected-error"]);
    }

    #[test]
    fn a_row_that_was_seen_is_no_longer_unknown() {
        let mut belief = Belief::default();
        ask(&mut belief, insert(1));
        answer(&mut belief, &[error("08007"), wire::ready(b'I')]);
        ask(&mut belief, Does::Select);
        answer(&mut belief, &[wire::row_description()]);
        for id in ledger(&[1]) {
            answer(&mut belief, &[wire::data_row(id)]);
        }
        answer(&mut belief, &ok("SELECT 4", b'I'));
        assert_eq!(belief.fate(1), Some(Fate::Acked));
        assert_eq!(verdict(belief, &[], &[Kind::Crash]), ["lost-ack"]);
    }

    #[test]
    fn another_error_is_only_held_true_once_the_session_goes_on() {
        let refused = || {
            let mut belief = Belief::default();
            ask(&mut belief, insert(1));
            answer(&mut belief, &[error("08006"), wire::ready(b'I')]);
            belief
        };
        assert!(verdict(refused(), &[1], &[Kind::Crash]).is_empty());
        let mut belief = refused();
        ask(&mut belief, insert(2));
        answer(&mut belief, &ok("INSERT 0 1", b'I'));
        assert_eq!(verdict(belief, &[1, 2], &[Kind::Crash]), ["ghost-write"]);
    }

    #[test]
    fn a_commit_that_was_never_sent_leaves_nothing() {
        assert!(verdict(in_transaction(), &[], &[]).is_empty());
        assert_eq!(verdict(in_transaction(), &[1], &[]), ["ghost-write"]);
    }

    #[test]
    fn a_commit_without_an_answer_is_unknown() {
        for ids in [&[][..], &[1][..]] {
            let mut belief = in_transaction();
            ask(&mut belief, Does::Commit);
            belief.closed(false);
            belief.verify(&ledger(ids), &[Kind::Crash]);
            assert!(names(&belief).is_empty());
        }
    }

    #[test]
    fn rows_after_a_savepoint_are_undone() {
        let mut belief = in_transaction();
        ask(&mut belief, Does::Savepoint("a"));
        answer(&mut belief, &ok("SAVEPOINT", b'T'));
        ask(&mut belief, insert(2));
        answer(&mut belief, &ok("INSERT 0 1", b'T'));
        ask(&mut belief, Does::RollbackTo("a"));
        answer(&mut belief, &ok("ROLLBACK", b'T'));
        ask(&mut belief, Does::Commit);
        answer(&mut belief, &ok("COMMIT", b'I'));
        assert_eq!(belief.fate(1), Some(Fate::Acked));
        assert_eq!(verdict(belief, &[1, 2], &[]), ["ghost-write"]);
    }

    #[test]
    fn the_reported_state_must_follow_from_the_answers() {
        let mut belief = Belief::default();
        ask(&mut belief, Does::Begin);
        answer(&mut belief, &ok("BEGIN", b'I'));
        assert_eq!(names(&belief), ["wrong-status"]);

        // An error inside a transaction leaves it failed, not open.
        let mut belief = in_transaction();
        ask(&mut belief, Does::DivideByZero);
        answer(&mut belief, &[error("22012"), wire::ready(b'T')]);
        assert_eq!(names(&belief), ["wrong-status"]);
    }

    #[test]
    fn a_failed_transaction_cannot_succeed() {
        let failed = || {
            let mut belief = in_transaction();
            ask(&mut belief, insert(2));
            answer(&mut belief, &[error("57P01"), wire::ready(b'E')]);
            belief
        };
        let mut belief = failed();
        ask(&mut belief, insert(3));
        answer(&mut belief, &ok("INSERT 0 1", b'I'));
        assert_eq!(names(&belief), ["false-success", "wrong-status"]);

        let mut belief = failed();
        ask(&mut belief, Does::Commit);
        answer(&mut belief, &ok("COMMIT", b'I'));
        assert_eq!(names(&belief), ["false-success"]);

        let mut belief = failed();
        ask(&mut belief, Does::Commit);
        answer(&mut belief, &ok("ROLLBACK", b'I'));
        assert!(names(&belief).is_empty());
        assert_eq!(belief.fate(2), Some(Fate::Never));
    }

    #[test]
    fn a_statement_ends_once() {
        let mut belief = Belief::default();
        ask(&mut belief, insert(1));
        answer(&mut belief, &[wire::complete("INSERT 0 1"), error("08007")]);
        assert_eq!(names(&belief), ["error-after-completion"]);

        let mut belief = Belief::default();
        ask(&mut belief, insert(1));
        answer(&mut belief, &[wire::ready(b'I')]);
        assert_eq!(names(&belief), ["missing-completion"]);
        assert!(!belief.is_waiting());
    }

    #[test]
    fn a_result_comes_once_and_complete() {
        let mut belief = Belief::default();
        ask(&mut belief, Does::Select);
        answer(&mut belief, &[wire::row_description()]);
        answer(&mut belief, &[wire::data_row(SEED_ROWS[0])]);
        answer(&mut belief, &[wire::row_description()]);
        assert_eq!(names(&belief), ["wrong-rows"]);

        let mut belief = Belief::default();
        ask(&mut belief, Does::CopyOut);
        answer(&mut belief, &[wire::copy_response(b'H')]);
        answer(&mut belief, &[wire::copy_data(&SEED_ROWS[1..])]);
        answer(&mut belief, &[wire::copy_done()]);
        answer(&mut belief, &ok("COPY 2", b'I'));
        assert_eq!(names(&belief), ["wrong-rows"]);
    }

    #[test]
    fn a_drain_ends_a_session_only_between_requests() {
        let stop = || wire::error("FATAL", "57P01", "shutting down");
        let mut belief = Belief::default();
        answer(&mut belief, &[stop()]);
        assert!(belief.is_waiting(), "the close is still owed");
        belief.closed(false);
        belief.verify(&ledger(&[]), &[Kind::Term]);
        assert!(names(&belief).is_empty());

        let mut belief = in_transaction();
        answer(&mut belief, &[stop()]);
        belief.closed(false);
        belief.verify(&ledger(&[]), &[Kind::Term]);
        assert_eq!(names(&belief), ["drain-broke-session"]);
    }

    #[test]
    fn an_extended_cycle_commits_at_its_sync() {
        let run = |does: Does| Message::Execute {
            portal: "",
            does,
            max_rows: 0,
        };
        // Answered up to a Flush, then lost before the Sync was sent.
        let mut belief = Belief::default();
        belief.sent(&run(insert(1)));
        assert!(!belief.is_waiting());
        belief.sent(&Message::Flush);
        assert!(belief.is_waiting());
        answer(&mut belief, &[wire::complete("INSERT 0 1")]);
        assert!(!belief.is_waiting());
        assert_eq!(verdict(belief, &[1], &[Kind::Crash]), ["ghost-write"]);

        // The second cycle fails, the third one is not touched by that.
        let mut belief = Belief::default();
        for does in [insert(1), Does::DivideByZero, insert(2)] {
            belief.sent(&run(does));
            belief.sent(&Message::Sync);
        }
        answer(&mut belief, &ok("INSERT 0 1", b'I'));
        answer(&mut belief, &[error("22012"), wire::ready(b'I')]);
        answer(&mut belief, &ok("INSERT 0 1", b'I'));
        assert!(!belief.is_waiting());
        assert!(verdict(belief, &[1, 2], &[]).is_empty());
    }

    #[test]
    fn a_copy_without_its_end_writes_nothing() {
        let copy = || {
            let mut belief = Belief::default();
            ask(&mut belief, Does::CopyIn(vec![1]));
            answer(&mut belief, &[wire::copy_response(b'G')]);
            assert!(belief.is_copying() && !belief.is_waiting());
            belief.sent(&Message::CopyData(vec![1]));
            belief
        };
        assert_eq!(verdict(copy(), &[1], &[Kind::Crash]), ["ghost-write"]);
        let mut belief = copy();
        belief.sent(&Message::CopyDone);
        assert!(belief.is_waiting());
        assert!(verdict(belief, &[1], &[Kind::Crash]).is_empty());
    }
}
