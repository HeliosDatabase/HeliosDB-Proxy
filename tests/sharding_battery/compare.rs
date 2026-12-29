//! The same statement through the proxy and directly on one PostgreSQL
//! server: what has to agree, which refusals are documented, and how a
//! failing script is made short.

use std::collections::btree_map::{BTreeMap, Entry};
use std::collections::BTreeSet;
use std::fmt::Write as _;
use std::time::{Duration, Instant};

use crate::generate::{self, Step};
use crate::servers::{name_of, Daemon, Servers};
use crate::wire::{show_row, Cell, Reply, ResultSet, Session, Stmt, INT4, INT8};
use crate::{Env, Offline, Outcome};

/// How often a failing script is run again to find the statements it needs.
const MAX_RERUNS: usize = 200;
/// How long that may take: a rerun that loses its connection can wait 15 s.
const MAX_RERUN_TIME: Duration = Duration::from_secs(60);
/// From this many comparisons on, a shape that is meant to work has to have
/// worked once. Fewer can all lie behind an error in their transactions.
const ENOUGH_COMPARED: u64 = 10;
/// Rows on one side only that a failure names.
const SHOWN_ROWS: usize = 5;
/// The proxy's description of what it refuses.
const DOCUMENT: &str = "docs/sharding.md";

/// How the proxy and the reference differ. If they differ in several ways,
/// the first of this list counts.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    /// Another number of results, or `COPY` data asked for on one side.
    Flow,
    /// An error on one side only, or of another SQLSTATE class.
    Error,
    /// Names or types of the columns, or types of the parameters.
    Columns,
    Rows,
    /// The same rows in an order that `ORDER BY` does not allow.
    Order,
    Tag,
    /// The transaction status.
    Status,
    /// After the script: a row is missing, is there twice or is on a shard
    /// that its key does not belong to.
    Placement,
    /// The connection broke or gave no answer in time.
    Connection,
}

#[derive(Debug)]
pub struct Difference {
    pub kind: Kind,
    pub text: String,
}

fn differ<T>(kind: Kind, text: impl Into<String>) -> Result<T, Difference> {
    Err(Difference {
        kind,
        text: text.into(),
    })
}

/// Compare two answers. `order`: the columns whose order `ORDER BY` fixes.
pub fn compare(proxy: &Reply, reference: &Reply, order: &[usize]) -> Result<(), Difference> {
    if proxy.asked_copy != reference.asked_copy {
        return differ(Kind::Flow, "only one side wants or sends COPY data");
    }
    let class = |reply: &Reply| {
        let code = reply.error.as_ref().map(|(code, _)| code.as_str());
        code.map(|code| code.get(..2).unwrap_or(code).to_string())
    };
    if class(proxy) != class(reference) {
        return differ(
            Kind::Error,
            "an error on one side only, or of another class",
        );
    }
    if proxy.results.len() != reference.results.len() {
        return differ(Kind::Flow, "another number of results");
    }
    let results = || proxy.results.iter().zip(&reference.results);
    if results().any(|(p, r)| p.columns != r.columns) {
        return differ(Kind::Columns, "other columns");
    }
    if proxy.param_oids != reference.param_oids {
        return differ(
            Kind::Columns,
            format!(
                "parameter types {:?} instead of {:?}",
                proxy.param_oids, reference.param_oids
            ),
        );
    }
    for (p, r) in results() {
        compare_rows(p, r)?;
    }
    for (p, r) in results() {
        let at = p.rows.iter().zip(&r.rows).position(|(p, r)| {
            let cell = |row: &[Cell], column: usize| row.get(column).cloned();
            order.iter().any(|&c| cell(p, c) != cell(r, c))
        });
        if let Some(at) = at {
            return differ(
                Kind::Order,
                format!("the order differs from row {} on", at + 1),
            );
        }
    }
    if let Some((p, r)) = results().find(|(p, r)| p.tag != r.tag) {
        return differ(Kind::Tag, format!("{:?} instead of {:?}", p.tag, r.tag));
    }
    if proxy.status != reference.status {
        return differ(Kind::Status, "another transaction status");
    }
    Ok(())
}

fn compare_rows(proxy: &ResultSet, reference: &ResultSet) -> Result<(), Difference> {
    let sorted = |result: &ResultSet| {
        let mut rows = result.rows.clone();
        rows.sort();
        rows
    };
    let (got, expected) = (sorted(proxy), sorted(reference));
    if got == expected {
        return Ok(());
    }
    let shown = |rows: Vec<Vec<Cell>>| {
        let shown: Vec<String> = rows.iter().take(SHOWN_ROWS).map(|r| show_row(r)).collect();
        shown.join(" ")
    };
    let text = format!(
        "{} rows instead of {}; missing: {}; too many: {}",
        got.len(),
        expected.len(),
        shown(without(&expected, &got)),
        shown(without(&got, &expected)),
    );
    differ(Kind::Rows, text)
}

/// The elements of `all` that `others` does not have, counting repeats. Both
/// are sorted.
fn without<T: Ord + Clone>(all: &[T], others: &[T]) -> Vec<T> {
    let mut others = others.iter().peekable();
    let mut left = Vec::new();
    for one in all {
        while others.next_if(|other| *other < one).is_some() {}
        if others.next_if(|other| *other == one).is_none() {
            left.push(one.clone());
        }
    }
    left
}

/// An answer the documentation announces: the proxy says that it cannot run
/// the statement. Any other error the reference does not give is a failure.
#[derive(Debug, PartialEq)]
pub struct Refusal {
    pub kind: &'static str,
    code: &'static str,
    /// One of these is in the message.
    texts: &'static [&'static str],
    /// The announcement, word for word.
    announced: &'static str,
}

static REFUSALS: &[Refusal] = &[
    Refusal {
        kind: "keyless-write",
        code: "0A000",
        texts: &["keyless write refused on sharded table"],
        announced: "# refuse (0A000) | fan_out",
    },
    Refusal {
        kind: "foreign-join",
        code: "0A000",
        texts: &[
            "has no colocation_group while",
            "non-colocated join between",
            "cross-shard join between",
        ],
        announced: "rejects non-colocated cross-table joins with SQLSTATE `0A000`",
    },
    Refusal {
        kind: "unknown-columns",
        code: "0A000",
        texts: &["without an explicit column list refused"],
        announced: "fail closed with SQLSTATE `0A000`",
    },
    Refusal {
        kind: "binary-result",
        code: "0A000",
        texts: &["cannot be returned in binary format"],
        announced: "it gets `0A000`: ask for text format",
    },
    Refusal {
        kind: "end-with-others",
        code: "0A000",
        texts: &["with a COMMIT or ROLLBACK of its own"],
        announced: "the proxy refuses it with `0A000`",
    },
    Refusal {
        kind: "merge-memory",
        code: "53200",
        texts: &["exceeded max_merge_memory_bytes"],
        announced: "fails closed with `53200`",
    },
    Refusal {
        kind: "key-expression",
        code: "0A000",
        texts: &["shard key expression cannot be proved at routing time"],
        announced: "shard key expression cannot be proved at routing time",
    },
    Refusal {
        kind: "multi-statement",
        code: "0A000",
        texts: &[
            "multi-statement query targets multiple shards",
            "batch statements target multiple shards",
        ],
        announced: "multi-statement query targets multiple shards",
    },
    Refusal {
        kind: "key-update",
        code: "0A000",
        texts: &["UPDATE modifying shard key column on sharded table"],
        announced:
            "`UPDATE` changing the shard key column across shards are also refused with `0A000`",
    },
    Refusal {
        kind: "unprovable-insert",
        code: "0A000",
        texts: &[
            "INSERT without provable VALUES tuples refused",
            "data-modifying WITH containing INSERT into sharded table",
        ],
        announced: "data-modifying WITH containing INSERT into sharded table",
    },
    Refusal {
        kind: "cross-shard-cursor",
        code: "0A000",
        texts: &["DECLARE CURSOR spanning multiple shards is not supported"],
        announced: "DECLARE CURSOR spanning multiple shards is not supported",
    },
    Refusal {
        kind: "copy-out-multi-shard",
        code: "0A000",
        texts: &["COPY TO STDOUT across multiple shards is not supported"],
        announced: "COPY TO STDOUT across multiple shards is not supported",
    },
    Refusal {
        kind: "fetch-unsupported",
        code: "0A000",
        texts: &["FETCH WITH TIES, PERCENT, or non-integer row count is not supported across shards"],
        announced: "FETCH WITH TIES, PERCENT, or non-integer row count is not supported across shards",
    },
    Refusal {
        kind: "distinct-on",
        code: "0A000",
        texts: &["SELECT DISTINCT ON is not supported across shards"],
        announced: "SELECT DISTINCT ON is not supported across shards",
    },
    Refusal {
        kind: "set-operation",
        code: "0A000",
        texts: &["set operations (UNION/INTERSECT/EXCEPT) are not supported across shards"],
        announced: "set operations (UNION/INTERSECT/EXCEPT) are not supported across shards",
    },
    Refusal {
        kind: "cte-non-distributable",
        code: "0A000",
        texts: &["CTE with aggregates, grouping, DISTINCT, limits, windows, or set operations is not supported across shards"],
        announced: "CTE with aggregates, grouping, DISTINCT, limits, windows, or set operations is not supported across shards",
    },
    Refusal {
        kind: "derived-non-distributable",
        code: "0A000",
        texts: &["derived table subquery with aggregates, grouping, DISTINCT, limits, windows, or set operations is not supported across shards"],
        announced: "derived table subquery with aggregates, grouping, DISTINCT, limits, windows, or set operations is not supported across shards",
    },
    Refusal {
        kind: "agg-distinct",
        code: "0A000",
        texts: &["aggregates with DISTINCT are not supported across shards"],
        announced: "aggregates with DISTINCT are not supported across shards",
    },
    Refusal {
        kind: "ordered-agg",
        code: "0A000",
        texts: &["ordered STRING_AGG or ARRAY_AGG is not supported across shards"],
        announced: "ordered STRING_AGG or ARRAY_AGG is not supported across shards",
    },
    Refusal {
        kind: "compound-agg-expr",
        code: "0A000",
        texts: &["compound expressions over aggregates are not supported across shards"],
        announced: "compound expressions over aggregates are not supported across shards",
    },
    Refusal {
        kind: "collate-order",
        code: "0A000",
        texts: &["COLLATE in ORDER BY or GROUP BY is not supported across shards"],
        announced: "COLLATE in ORDER BY or GROUP BY is not supported across shards",
    },
    Refusal {
        kind: "window-unpartitioned",
        code: "0A000",
        texts: &["window function without shard-key PARTITION BY is not supported across shards"],
        announced: "window function without shard-key PARTITION BY is not supported across shards",
    },
    Refusal {
        kind: "scalar-subquery",
        code: "0A000",
        texts: &["scalar subquery is not supported across shards"],
        announced: "scalar subquery is not supported across shards",
    },
    Refusal {
        kind: "subquery-predicate",
        code: "0A000",
        texts: &["subquery predicate across shards is not supported"],
        announced: "subquery predicate across shards is not supported",
    },
    Refusal {
        kind: "reference-outer-join",
        code: "0A000",
        texts: &["outer join preserving a reference table or FULL OUTER JOIN across shards is not supported"],
        announced: "outer join preserving a reference table or FULL OUTER JOIN across shards is not supported",
    },
];

/// The documented refusal that `reply` is, if it is one.
pub fn refusal(reply: &Reply) -> Option<&'static Refusal> {
    let (code, message) = reply.error.as_ref()?;
    REFUSALS
        .iter()
        .find(|r| r.code == code && r.texts.iter().any(|text| message.contains(text)))
}

/// The outcome of one request on both sides.
pub enum Verdict {
    Agree {
        /// Both sides gave an error of the same class.
        failed: bool,
    },
    /// The reference has not run it.
    Refused(&'static Refusal),
    Differ(Difference),
}

/// A client of the proxy and the same client of the reference.
struct Client {
    proxy: Session,
    reference: Session,
    in_transaction: bool,
}

/// The proxy with its shards and the reference, side by side.
pub struct Pair<'a> {
    pub servers: &'a mut Servers,
    daemon: &'a mut Daemon,
    clients: BTreeMap<u8, Client>,
}

impl<'a> Pair<'a> {
    pub fn new(servers: &'a mut Servers, daemon: &'a mut Daemon) -> Self {
        Self {
            servers,
            daemon,
            clients: BTreeMap::new(),
        }
    }

    /// Empty tables and new sessions.
    pub fn reset(&mut self) -> Result<(), String> {
        self.clients.clear();
        self.daemon.keep_running()?;
        self.servers.empty()
    }

    fn client(&mut self, number: u8) -> Result<&mut Client, String> {
        match self.clients.entry(number) {
            Entry::Occupied(known) => Ok(known.into_mut()),
            Entry::Vacant(free) => Ok(free.insert(Client {
                proxy: self.daemon.session()?,
                reference: self.servers.reference_session()?,
                in_transaction: false,
            })),
        }
    }

    /// Send `stmt` to the proxy and, unless it is refused, to the reference.
    pub fn ask(&mut self, client: u8, stmt: &Stmt, order: &[usize]) -> Verdict {
        match self.ask_both(client, stmt, order) {
            Ok(verdict) => verdict,
            Err(e) => {
                self.daemon.report_loss();
                Verdict::Differ(Difference {
                    kind: Kind::Connection,
                    text: format!("{e}\n    the proxy's output:\n{}", self.daemon.log_tail()),
                })
            }
        }
    }

    fn ask_both(&mut self, client: u8, stmt: &Stmt, order: &[usize]) -> Result<Verdict, String> {
        let client = self.client(client)?;
        let proxy = client.proxy.run(stmt)?;
        if let Some(refusal) = refusal(&proxy) {
            return Ok(Verdict::Refused(refusal));
        }
        let reference = client
            .reference
            .run(stmt)
            .map_err(|e| format!("the reference: {e}"))?;
        client.in_transaction = reference.status != b'I';
        Ok(match compare(&proxy, &reference, order) {
            Ok(()) => Verdict::Agree {
                failed: reference.error.is_some(),
            },
            Err(mut difference) => {
                let _ = write!(
                    difference.text,
                    "\n    the proxy:\n{}\n    the reference:\n{}",
                    proxy.show(),
                    reference.show()
                );
                Verdict::Differ(difference)
            }
        })
    }

    /// Send `stmt`, which has to fail on both sides; the codes may differ.
    pub fn both_fail(&mut self, client: u8, stmt: &Stmt) -> Result<(), String> {
        let client = self.client(client)?;
        let proxy = client.proxy.run(stmt)?;
        let reference = client.reference.run(stmt)?;
        client.in_transaction = reference.status != b'I';
        if proxy.error.is_some() && reference.error.is_some() {
            return Ok(());
        }
        Err(format!(
            "not an error on both sides\n    the proxy:\n{}\n    the reference:\n{}",
            proxy.show(),
            reference.show()
        ))
    }

    fn in_transaction(&self, client: u8) -> bool {
        self.clients
            .get(&client)
            .is_some_and(|client| client.in_transaction)
    }
}

/// What happened to the statements of one shape.
#[derive(Default)]
struct Count {
    compared: u64,
    /// Compared, and an error on both sides.
    failed: u64,
    refused: BTreeMap<&'static str, u64>,
}

/// What happened to all statements.
#[derive(Default)]
struct Counts {
    scripts: u64,
    /// Not run, because an earlier statement of the transaction was refused.
    skipped: u64,
    /// Compared, and the sides do not agree.
    differing: u64,
    shapes: BTreeMap<&'static str, Count>,
}

impl Counts {
    fn compared(&self) -> u64 {
        self.shapes.values().map(|count| count.compared).sum()
    }

    fn refused(&self) -> u64 {
        let all = self.shapes.values().flat_map(|c| c.refused.values());
        all.sum()
    }

    fn run(&self) -> u64 {
        self.compared() + self.refused() + self.differing
    }

    /// Percent of the statements that were refused.
    fn refused_percent(&self) -> f64 {
        100.0 * self.refused() as f64 / self.run().max(1) as f64
    }
}

/// A script that does not agree.
struct Failure {
    /// The number of the statement; the length of the script for
    /// [`Kind::Placement`].
    at: usize,
    difference: Difference,
}

/// Run `steps` on empty tables.
fn run(pair: &mut Pair<'_>, steps: &[Step], counts: &mut Counts) -> Result<(), Failure> {
    let fail = |at: usize, kind: Kind, text: String| Failure {
        at,
        difference: Difference { kind, text },
    };
    pair.reset()
        .and_then(|()| pair.servers.everywhere(generate::KINDS))
        .map_err(|e| fail(0, Kind::Connection, e))?;
    // Clients whose transaction was ended after a refusal.
    let mut skipping = BTreeSet::new();
    for (at, step) in steps.iter().enumerate() {
        let ends = step.stmt.ends_transaction();
        if skipping.contains(&step.client) {
            counts.skipped += 1;
            if ends {
                skipping.remove(&step.client);
            }
            continue;
        }
        match pair.ask(step.client, &step.stmt, &step.order) {
            Verdict::Agree { failed } => {
                let count = counts.shapes.entry(step.shape).or_default();
                count.compared += 1;
                count.failed += u64::from(failed);
            }
            Verdict::Differ(difference) => {
                counts.differing += 1;
                return Err(Failure { at, difference });
            }
            Verdict::Refused(refusal) => {
                let count = counts.shapes.entry(step.shape).or_default();
                *count.refused.entry(refusal.kind).or_default() += 1;
                if !pair.in_transaction(step.client) {
                    continue;
                }
                let rollback = pair.ask(step.client, &Stmt::simple("ROLLBACK"), &[]);
                if let Verdict::Differ(mut difference) = rollback {
                    difference.text = format!("ROLLBACK after a refusal: {}", difference.text);
                    return Err(Failure { at, difference });
                }
                if !ends {
                    skipping.insert(step.client);
                }
            }
        }
    }
    // Ends open transactions, which the direct sessions cannot see into.
    pair.clients.clear();
    match misplaced(pair.servers) {
        Ok(None) => Ok(()),
        Ok(Some(text)) => Err(fail(steps.len(), Kind::Placement, text)),
        Err(e) => Err(fail(steps.len(), Kind::Connection, e)),
    }
}

/// Table, shard key and whole row of everything a script writes.
const STORED: &str = "\
SELECT 'items', id::text, items::text FROM items UNION ALL \
SELECT 'item_tags', item_id::text, item_tags::text FROM item_tags UNION ALL \
SELECT 'people', k, people::text FROM people UNION ALL \
SELECT 'kinds', id::text, kinds::text FROM kinds";

/// Table, shard key and text of one stored row.
type Row = (String, Option<String>, String);

/// Compare the rows of all shards with those of the reference, and each row
/// with the shard it is on.
fn misplaced(servers: &mut Servers) -> Result<Option<String>, String> {
    let mut all = Vec::with_capacity(servers.count());
    for number in 0..servers.count() {
        let mut rows: Vec<Row> = Vec::new();
        for row in servers.on(number, STORED)?.texts() {
            match <[Option<String>; 3]>::try_from(row) {
                Ok([Some(table), key, Some(whole)]) => rows.push((table, key, whole)),
                other => return Err(format!("{}: cannot read {other:?}", name_of(number))),
            }
        }
        rows.sort();
        all.push(rows);
    }
    let everywhere = |row: &&Row| row.0 == "kinds";
    let mut together = Vec::new();
    for (number, rows) in all.iter().enumerate().skip(1) {
        let shard = number - 1;
        for row in rows.iter().filter(|row| !everywhere(row)) {
            let (table, key, whole) = row;
            let belongs = if table == "people" {
                servers.keys.shard_of_text(key.as_deref())
            } else {
                let key = key.as_deref().and_then(|key| key.parse().ok());
                key.map_or(shard, |key| servers.keys.shard_of_int(key))
            };
            if belongs != shard {
                return Ok(Some(format!(
                    "{table} {whole} is on {}, its key belongs to {}",
                    name_of(number),
                    name_of(belongs + 1)
                )));
            }
            together.push(row.clone());
        }
        if !rows
            .iter()
            .filter(everywhere)
            .eq(all[0].iter().filter(everywhere))
        {
            return Ok(Some(format!(
                "the reference table kinds differs on {}",
                name_of(number)
            )));
        }
    }
    together.sort();
    let expected: Vec<Row> = all[0]
        .iter()
        .filter(|row| !everywhere(row))
        .cloned()
        .collect();
    if together == expected {
        return Ok(None);
    }
    let shown = |rows: Vec<Row>| {
        let shown: Vec<String> = rows
            .iter()
            .take(SHOWN_ROWS)
            .map(|(table, _, whole)| format!("{table} {whole}"))
            .collect();
        shown.join(" ")
    };
    Ok(Some(format!(
        "the shards hold {} rows together instead of {}; missing: {}; too many: {}",
        together.len(),
        expected.len(),
        shown(without(&expected, &together)),
        shown(without(&together, &expected)),
    )))
}

/// Take out one element at a time, from the end, as long as `fails` still
/// says that the rest fails.
fn shrink<T: Clone>(mut all: Vec<T>, mut fails: impl FnMut(&[T]) -> bool) -> Vec<T> {
    let mut reruns = 0;
    loop {
        let before = all.len();
        for at in (0..before).rev() {
            if reruns == MAX_RERUNS {
                return all;
            }
            reruns += 1;
            let mut fewer = all.clone();
            fewer.remove(at);
            if fails(&fewer) {
                all = fewer;
            }
        }
        if all.len() == before {
            return all;
        }
    }
}

/// Make a failing script short and describe it.
fn explain(pair: &mut Pair<'_>, mut steps: Vec<Step>, mut failure: Failure) -> String {
    let kind = failure.difference.kind;
    let length = steps.len();
    steps.truncate(failure.at + 1);
    let shape = steps.get(failure.at).map_or("the end", |step| step.shape);
    let mut text = format!("shape {shape}, {kind:?}");
    let start = Instant::now();
    let needed = shrink(steps, |fewer| {
        if start.elapsed() > MAX_RERUN_TIME {
            return false;
        }
        match run(pair, fewer, &mut Counts::default()) {
            Err(again) if again.difference.kind == kind => {
                failure = again;
                true
            }
            _ => false,
        }
    });
    let _ = write!(
        text,
        ": {}\n    needed are {} of {length} statements:",
        failure.difference.text,
        needed.len()
    );
    for (i, step) in needed.iter().enumerate() {
        let _ = write!(text, "\n      {:>2}. {}", i + 1, step.stmt.show());
    }
    text
}

/// The case `differential`.
pub fn differential(env: &mut Env) -> Result<Outcome, String> {
    let settings = env.settings.clone();
    let gate = generate::Gate {
        open_shapes: settings.open_shapes,
    };
    let mut counts = Counts::default();
    let mut failures = Vec::new();
    let mut pair = env.pair(true, settings.pool_mode)?;
    while counts.run() + counts.skipped < settings.statements
        && failures.len() < settings.max_failures
    {
        let seed = settings.seed.wrapping_add(counts.scripts);
        counts.scripts += 1;
        let steps = generate::script(seed, &gate);
        if let Err(failure) = run(&mut pair, &steps, &mut counts) {
            let text = explain(&mut pair, steps, failure);
            let again = settings.again(seed, "HELIOS_SHARD_STATEMENTS=1", "differential");
            failures.push(format!("seed {seed}, {text}\n    again: {again}"));
        }
    }
    drop(pair);
    report(&counts, &gate, &mut env.report);
    if counts.refused_percent() > settings.max_refused_percent as f64 {
        failures.push(format!(
            "{:.1} % of the statements were refused, and HELIOS_SHARD_MAX_REFUSED_PERCENT is {}",
            counts.refused_percent(),
            settings.max_refused_percent
        ));
    }
    failures.extend(unproven(&counts));
    if failures.is_empty() {
        Ok(Outcome::Passed)
    } else {
        Err(failures.join("\n\n"))
    }
}

/// Shapes whose agreement says nothing: the cap on refusals does not see one
/// shape that is always refused, and a statement that is wrong in itself fails
/// on both sides alike.
fn unproven(counts: &Counts) -> Vec<String> {
    let mut found = Vec::new();
    for (shape, count) in &counts.shapes {
        if count.compared == 0 && !count.refused.is_empty() && !generate::may_be_refused(shape) {
            let kinds: Vec<&str> = count.refused.keys().copied().collect();
            found.push(format!(
                "every statement of the shape {shape} was refused, as {}",
                kinds.join(", ")
            ));
        }
        if count.compared >= ENOUGH_COMPARED
            && count.failed == count.compared
            && !generate::has_to_fail(shape)
        {
            found.push(format!(
                "every statement of the shape {shape} failed on both sides"
            ));
        }
    }
    found
}

fn report(counts: &Counts, gate: &generate::Gate, report: &mut Vec<String>) {
    report.push(format!(
        "differential: {} statements in {} scripts: {} agree, {} differ, {} were refused \
         ({:.1} %), {} were not run after a refusal",
        counts.run() + counts.skipped,
        counts.scripts,
        counts.compared(),
        counts.differing,
        counts.refused(),
        counts.refused_percent(),
        counts.skipped,
    ));
    for (shape, count) in &counts.shapes {
        for (kind, refused) in &count.refused {
            let all = count.compared + count.refused.values().sum::<u64>();
            report.push(format!("  refused as {kind}: {refused} of {all} {shape}"));
        }
    }
    let never: Vec<&str> = generate::shapes(gate)
        .filter(|name| counts.shapes.get(name).is_none_or(|c| c.compared == 0))
        .collect();
    if !never.is_empty() {
        report.push(format!("  never compared: {}", never.join(", ")));
    }
}

pub static OFFLINE: &[Offline] = &[
    ("compare-finds-each-kind", check_compare),
    ("shrink-keeps-what-is-needed", check_shrink),
    ("refusals-are-documented", check_refusals),
    ("unproven-shapes-are-found", check_unproven),
];

/// One constructed example of every difference between two answers, and equal
/// answers, which have none.
fn check_compare() -> Result<Outcome, String> {
    let cell = |text: &str| Some(text.as_bytes().to_vec());
    let reference = Reply {
        results: vec![ResultSet {
            columns: vec![("id".to_string(), INT4)],
            rows: vec![vec![cell("1")], vec![cell("2")], vec![None]],
            tag: "SELECT 3".to_string(),
        }],
        status: b'I',
        ..Reply::default()
    };
    let changed = |change: &dyn Fn(&mut Reply)| {
        let mut reply = reference.clone();
        change(&mut reply);
        reply
    };
    let error = |code: &str| Some((code.to_string(), "text".to_string()));
    let examples = [
        (Kind::Flow, changed(&|r| r.asked_copy = true)),
        (
            Kind::Flow,
            changed(&|r| r.results.push(ResultSet::default())),
        ),
        (Kind::Error, changed(&|r| r.error = error("22012"))),
        (
            Kind::Columns,
            changed(&|r| r.results[0].columns[0].1 = INT8),
        ),
        (Kind::Columns, changed(&|r| r.param_oids.push(INT4))),
        (Kind::Rows, changed(&|r| drop(r.results[0].rows.remove(0)))),
        (Kind::Rows, changed(&|r| r.results[0].rows[2][0] = cell(""))),
        (Kind::Order, changed(&|r| r.results[0].rows.swap(0, 1))),
        (
            Kind::Tag,
            changed(&|r| r.results[0].tag = "SELECT 2".into()),
        ),
        (Kind::Status, changed(&|r| r.status = b'T')),
    ];
    for (expected, reply) in &examples {
        match compare(reply, &reference, &[0]) {
            Err(difference) if difference.kind == *expected => {}
            other => return Err(format!("{expected:?} expected, found {other:?}")),
        }
    }
    // Another code of the same class, and an order that nothing fixes.
    let (fixed, free): (&[usize], &[usize]) = (&[0], &[]);
    let same = [
        (reference.clone(), reference.clone(), fixed),
        (
            changed(&|r| r.error = error("23505")),
            changed(&|r| r.error = error("23503")),
            fixed,
        ),
        (
            changed(&|r| r.results[0].rows.swap(0, 1)),
            reference.clone(),
            free,
        ),
    ];
    for (proxy, reference, order) in &same {
        if let Err(difference) = compare(proxy, reference, order) {
            return Err(format!("{difference:?} between answers that agree"));
        }
    }
    Ok(Outcome::Passed)
}

fn check_shrink() -> Result<Outcome, String> {
    let needed = shrink((0..30).collect(), |some: &[i32]| {
        some.contains(&4) && some.contains(&17)
    });
    if needed == [4, 17] {
        Ok(Outcome::Passed)
    } else {
        Err(format!("{needed:?} instead of the two needed elements"))
    }
}

/// Only the shapes that are meant to work are found, and only once nothing of
/// them has worked.
fn check_unproven() -> Result<Outcome, String> {
    let count = |compared: u64, failed: u64, refused: u64| Count {
        compared,
        failed,
        refused: (refused > 0)
            .then_some(("example", refused))
            .into_iter()
            .collect(),
    };
    let all = ENOUGH_COMPARED;
    let examples = [
        ("point-read", count(0, 0, 1), true),
        ("point-read", count(1, 0, 1), false),
        ("foreign-join", count(0, 0, 1), false),
        ("point-read", count(all, all, 0), true),
        ("point-read", count(all, 1, 0), false),
        ("error-column", count(all, all, 0), false),
    ];
    for (i, (shape, count, expected)) in examples.into_iter().enumerate() {
        let counts = Counts {
            shapes: BTreeMap::from([(shape, count)]),
            ..Counts::default()
        };
        if unproven(&counts).is_empty() == expected {
            return Err(format!("example {}, {shape}, is judged wrong", i + 1));
        }
    }
    Ok(Outcome::Passed)
}

/// A refusal counts as one only as long as the documentation announces it.
fn check_refusals() -> Result<Outcome, String> {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join(DOCUMENT);
    let Ok(document) = std::fs::read_to_string(path) else {
        return Ok(Outcome::Ignored(format!(
            "{DOCUMENT} is not in this package"
        )));
    };
    for refusal in REFUSALS {
        if !document.contains(refusal.announced) {
            return Err(format!(
                "{DOCUMENT} no longer announces the refusal {}: {:?}",
                refusal.kind, refusal.announced
            ));
        }
        let reply = Reply {
            error: Some((refusal.code.to_string(), refusal.texts[0].to_string())),
            ..Reply::default()
        };
        if self::refusal(&reply) != Some(refusal) {
            return Err(format!("{} is not recognised", refusal.kind));
        }
    }
    let other = Reply {
        error: Some(("0A000".to_string(), "something else".to_string())),
        ..Reply::default()
    };
    match refusal(&other) {
        None => Ok(Outcome::Passed),
        Some(found) => Err(format!("any 0A000 counts as {}", found.kind)),
    }
}
