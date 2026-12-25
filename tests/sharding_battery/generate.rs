//! Random scripts. A seed always gives the same script.
//!
//! A script starts on empty tables, except for `kinds`, and remembers which
//! keys it has written, so that most statements find rows. Each statement has
//! a shape. The shapes without a gate are those the proxy is expected to get
//! right, or to refuse as documented. A gated shape is one that a defect in
//! `known.rs` gets wrong: it is generated once the defect is repaired, or
//! with `HELIOS_SHARD_OPEN_SHAPES=1`.
//!
//! What the shapes avoid, because a known case covers it: `sum` of anything
//! but `int`, `avg`, text keys with outer blanks or the word `null`, `COPY`
//! and an `INSERT` for several shards inside a transaction, and values in
//! binary format without a declared type.

use std::collections::BTreeSet;

use rand::rngs::StdRng;
use rand::seq::SliceRandom;
use rand::{Rng, SeedableRng};

use crate::known;
use crate::wire::{Form, Param, Stmt, INT4, INT8, TEXT};
use crate::{Offline, Outcome};

/// The rows of the reference table, the same for every script.
pub const KINDS: &str = "INSERT INTO kinds (id, label) VALUES \
                         (1, 'one'), (2, 'two'), (3, 'three'), (4, NULL)";
/// Groups of `items`: some have a row in `kinds`, some not.
const GROUPS: i32 = 6;
/// Added to the last key for one that is not there: far above what a script
/// can reach.
const NO_ITEM: i32 = 1_000_000;
/// Statements of one script. A transaction at its end is finished.
const SCRIPT_LENGTH: std::ops::Range<usize> = 20..40;
/// Statements of one transaction without its control statements.
const TRANSACTION_LENGTH: std::ops::Range<usize> = 2..7;

/// Which gated shapes are generated.
pub struct Gate {
    pub open_shapes: bool,
}

impl Gate {
    fn lets_through(&self, shape: &Shape) -> bool {
        shape
            .gate
            .is_none_or(|defect| self.open_shapes || known::is_fixed(defect))
    }
}

/// One statement of a script.
#[derive(Clone, Debug, PartialEq)]
pub struct Step {
    pub shape: &'static str,
    /// The client that sends it.
    pub client: u8,
    pub stmt: Stmt,
    /// The columns of the result whose order `ORDER BY` fixes.
    pub order: Vec<usize>,
}

/// Where a shape can be used.
#[derive(Clone, Copy, PartialEq)]
enum Place {
    Anywhere,
    /// Outside a transaction.
    Alone,
    /// Inside a transaction.
    Inside,
}

/// What the statements of a shape are for.
#[derive(Clone, Copy, PartialEq)]
enum Outlook {
    Works,
    /// The reference gives an error.
    Fails,
    /// The proxy may refuse all of them.
    Refused,
}

struct Shape {
    name: &'static str,
    weight: u32,
    place: Place,
    /// The known defect that gets it wrong.
    gate: Option<&'static str>,
    outlook: Outlook,
    make: fn(&mut Gen) -> Draft,
}

const fn shape(name: &'static str, weight: u32, make: fn(&mut Gen) -> Draft) -> Shape {
    Shape {
        name,
        weight,
        place: Place::Anywhere,
        gate: None,
        outlook: Outlook::Works,
        make,
    }
}

impl Shape {
    const fn at(mut self, place: Place) -> Self {
        self.place = place;
        self
    }

    const fn gated(mut self, defect: &'static str) -> Self {
        self.gate = Some(defect);
        self
    }

    const fn expects(mut self, outlook: Outlook) -> Self {
        self.outlook = outlook;
        self
    }
}

/// The refused shapes at the end make up about one statement in 25.
static SHAPES: &[Shape] = &[
    shape("point-read", 10, point_read),
    shape("key-in-read", 7, key_in_read),
    shape("ordered-scan", 8, ordered_scan),
    shape("distinct", 3, distinct),
    shape("aggregate", 6, aggregate),
    shape("group", 6, group),
    shape("join-tags", 5, join_tags),
    shape("join-kinds", 4, join_kinds),
    shape("exists", 3, exists),
    shape("cte-scan", 3, cte_scan),
    shape("cte-one-key", 3, cte_one_key),
    shape("people-by-key", 5, people_by_key),
    shape("people-null-key", 2, people_null_key),
    shape("people-scan", 3, people_scan),
    shape("insert", 9, insert),
    shape("insert-conflict", 4, insert_conflict),
    shape("insert-no-columns", 2, insert_no_columns),
    shape("insert-tag", 6, insert_tag),
    shape("insert-person", 5, insert_person),
    shape("insert-rows", 6, insert_rows).at(Place::Alone),
    shape("insert-people", 4, insert_people).at(Place::Alone),
    shape("copy-items", 3, copy_items).at(Place::Alone),
    shape("copy-people", 3, copy_people).at(Place::Alone),
    shape("update", 7, update),
    shape("update-in", 4, update_in).at(Place::Alone),
    shape("update-in-transaction", 4, update_in_simple).at(Place::Inside),
    shape("delete", 3, delete),
    shape("delete-in", 2, delete_in).at(Place::Alone),
    shape("delete-in-transaction", 2, delete_in_simple).at(Place::Inside),
    shape("several-in-one-string", 4, several_in_one_string),
    shape("error-duplicate-key", 2, error_duplicate_key).expects(Outlook::Fails),
    shape("error-division", 2, error_division).expects(Outlook::Fails),
    shape("error-column", 1, error_column).expects(Outlook::Fails),
    shape("error-deferred-unique", 3, error_deferred_unique).expects(Outlook::Fails),
    // Generated once the defect is repaired.
    shape("update-in-extended", 4, update_in)
        .at(Place::Inside)
        .gated("update-in-extended"),
    shape("or-condition", 2, or_condition).gated("or-condition"),
    shape("group-by-position", 2, group_by_position).gated("group-by-position"),
    shape("group-only", 2, group_only).gated("group-by-without-aggregate"),
    shape("having-alias", 2, having_alias).gated("having-alias"),
    shape("offset-only", 2, offset_only).gated("offset-without-limit"),
    shape("top-groups", 2, top_groups).gated("top-groups"),
    shape("count-distinct", 2, count_distinct).gated("count-distinct"),
    shape("sum-numeric", 2, sum_numeric).gated("numeric-sum"),
    shape("average", 2, average).gated("average"),
    shape("sum-bigint", 2, sum_bigint).gated("bigint-sum"),
    shape("hidden-order", 2, hidden_order).gated("order-by-hidden-column"),
    shape("cte-aggregate", 2, cte_aggregate).gated("cte-aggregate"),
    shape("fetch-first", 2, fetch_first).gated("fetch-first"),
    shape("window", 2, window).gated("window"),
    shape("union", 2, union).gated("union"),
    shape("insert-rows-returning", 2, insert_rows_returning)
        .at(Place::Alone)
        .gated("split-insert-returning"),
    // Refused, as documented.
    shape("write-without-key", 2, write_without_key).expects(Outlook::Refused),
    shape("foreign-join", 2, foreign_join).expects(Outlook::Refused),
    shape("binary-numeric", 2, binary_numeric).expects(Outlook::Refused),
    shape("end-with-others", 1, end_with_others)
        .at(Place::Inside)
        .expects(Outlook::Refused),
];

/// The names of all shapes that are generated.
pub fn shapes(gate: &Gate) -> impl Iterator<Item = &'static str> + '_ {
    let some = SHAPES.iter().filter(move |shape| gate.lets_through(shape));
    some.map(|shape| shape.name)
}

fn outlook(name: &str) -> Option<Outlook> {
    let shape = SHAPES.iter().find(|shape| shape.name == name);
    shape.map(|shape| shape.outlook)
}

/// Whether it is no surprise that the proxy refuses every statement of a
/// shape.
pub fn may_be_refused(name: &str) -> bool {
    outlook(name) == Some(Outlook::Refused)
}

/// Whether the statements of a shape are errors on purpose.
pub fn has_to_fail(name: &str) -> bool {
    outlook(name) == Some(Outlook::Fails)
}

/// A value in a statement: written into the text or bound.
#[derive(Clone)]
enum Value {
    Int(i32),
    Big(i64),
    Text(String),
    /// A value of another type, as PostgreSQL reads it from text.
    Other(String),
    Null,
}

enum Part {
    Sql(String),
    Value(Value),
}

/// A statement before it is decided how it is sent.
struct Draft {
    parts: Vec<Part>,
    order: Vec<usize>,
    results: Results,
    copy: Option<String>,
}

/// Formats and protocols a statement can use.
#[derive(Clone, Copy, PartialEq)]
enum Results {
    /// Every column has a binary format the proxy knows.
    AnyFormat,
    /// Results as text only.
    Text,
    /// The simple protocol only.
    SimpleProtocol,
    /// The extended protocol and binary results.
    Binary,
}

impl Draft {
    fn new(sql: impl Into<String>) -> Self {
        Self {
            parts: vec![Part::Sql(sql.into())],
            order: Vec::new(),
            results: Results::AnyFormat,
            copy: None,
        }
    }

    fn sql(mut self, sql: impl Into<String>) -> Self {
        self.parts.push(Part::Sql(sql.into()));
        self
    }

    fn value(mut self, value: Value) -> Self {
        self.parts.push(Part::Value(value));
        self
    }

    fn int(self, value: i32) -> Self {
        self.value(Value::Int(value))
    }

    /// `(value, value, ...)`
    fn list(mut self, values: Vec<Value>) -> Self {
        for (i, value) in values.into_iter().enumerate() {
            self = self.sql(if i == 0 { "(" } else { ", " }).value(value);
        }
        self.sql(")")
    }

    /// `(...), (...), ...`
    fn rows(mut self, rows: Vec<Vec<Value>>) -> Self {
        for (i, row) in rows.into_iter().enumerate() {
            self = self.sql(if i == 0 { "" } else { ", " }).list(row);
        }
        self
    }

    fn ordered(mut self, columns: &[usize]) -> Self {
        self.order = columns.to_vec();
        self
    }

    fn results(mut self, results: Results) -> Self {
        self.results = results;
        self
    }
}

/// The keys a script has written.
#[derive(Clone, Default)]
struct Model {
    items: BTreeSet<i32>,
    tags: Vec<(i32, String)>,
    people: Vec<Option<String>>,
}

struct Gen {
    rng: StdRng,
    live: Model,
    /// The last new key of `items`; never used twice, not even after a
    /// rollback.
    last_item: i32,
    /// Counts new tags and people.
    last_name: u32,
    /// Keys of the open transaction, for a statement that ends it.
    touched: Vec<i32>,
    steps: Vec<Step>,
}

/// The script of `seed`.
pub fn script(seed: u64, gate: &Gate) -> Vec<Step> {
    let mut gen = Gen {
        rng: StdRng::seed_from_u64(seed),
        live: Model::default(),
        last_item: 0,
        last_name: 0,
        touched: Vec::new(),
        steps: Vec::new(),
    };
    let choice = |place: Place| -> Vec<&'static Shape> {
        SHAPES
            .iter()
            .filter(|shape| shape.place == Place::Anywhere || shape.place == place)
            .filter(|shape| gate.lets_through(shape))
            .collect()
    };
    let (alone, inside) = (choice(Place::Alone), choice(Place::Inside));
    let length = gen.rng.gen_range(SCRIPT_LENGTH);
    // Something to work with.
    for shape in ["insert-rows", "insert-tag", "insert-people"] {
        gen.add_named(&alone, shape);
    }
    while gen.steps.len() < length {
        if gen.rng.gen_bool(0.15) {
            gen.transaction(&inside);
        } else {
            gen.add_any(&alone);
        }
    }
    gen.steps
}

impl Gen {
    fn add_any(&mut self, choice: &[&'static Shape]) {
        if let Ok(&shape) = choice.choose_weighted(&mut self.rng, |shape| shape.weight) {
            self.add(shape);
        }
    }

    fn add_named(&mut self, choice: &[&'static Shape], name: &str) {
        if let Some(&shape) = choice.iter().find(|shape| shape.name == name) {
            self.add(shape);
        }
    }

    fn add(&mut self, shape: &'static Shape) {
        let draft = (shape.make)(self);
        self.push(shape.name, draft);
    }

    fn push(&mut self, shape: &'static str, draft: Draft) {
        let order = draft.order.clone();
        let stmt = self.finish(draft);
        self.steps.push(Step {
            shape,
            client: 0,
            stmt,
            order,
        });
    }

    /// `BEGIN`, some statements, perhaps a savepoint, and the end. Statements
    /// after an error are part of it: they have to fail on both sides.
    fn transaction(&mut self, choice: &[&'static Shape]) {
        let before = self.live.clone();
        self.touched.clear();
        let begin = self.pick(&[
            "BEGIN",
            "BEGIN",
            "START TRANSACTION",
            "BEGIN ISOLATION LEVEL REPEATABLE READ",
            "BEGIN ISOLATION LEVEL SERIALIZABLE",
        ]);
        self.push("begin", Draft::new(begin));
        let length = self.rng.gen_range(TRANSACTION_LENGTH);
        let savepoint_at = self
            .rng
            .gen_bool(0.4)
            .then(|| self.rng.gen_range(0..length));
        for i in 0..length {
            if Some(i) == savepoint_at {
                self.savepoint(choice);
            }
            self.add_any(choice);
            if self.steps.last().is_some_and(|s| s.stmt.ends_transaction()) {
                // It has ended, unless an error before has kept that
                // statement from running.
                self.push("rollback", Draft::new("ROLLBACK"));
                return;
            }
        }
        if self.rng.gen_bool(0.75) {
            self.push("commit", Draft::new("COMMIT"));
        } else {
            self.push("rollback", Draft::new("ROLLBACK"));
            self.live = before;
        }
    }

    fn savepoint(&mut self, choice: &[&'static Shape]) {
        let before = self.live.clone();
        self.push("savepoint", Draft::new("SAVEPOINT s1"));
        for _ in 0..self.rng.gen_range(1..3) {
            // The one shape that ends a transaction cannot be used here.
            let some: Vec<_> = choice
                .iter()
                .copied()
                .filter(|shape| shape.name != "end-with-others")
                .collect();
            self.add_any(&some);
        }
        if self.rng.gen_bool(0.7) {
            self.push("rollback-to", Draft::new("ROLLBACK TO SAVEPOINT s1"));
            self.live = before;
        } else {
            self.push("release", Draft::new("RELEASE SAVEPOINT s1"));
        }
    }

    /// Decide on the protocol, and write the values into the text or bind
    /// them.
    fn finish(&mut self, draft: Draft) -> Stmt {
        let simple = match draft.results {
            Results::SimpleProtocol => true,
            Results::Binary => false,
            _ => draft.copy.is_some() || self.rng.gen_bool(0.5),
        };
        let binary_ints = self.rng.gen_bool(0.5);
        let declared = self.rng.gen_bool(0.5);
        let mut sql = String::new();
        let mut params = Vec::new();
        for part in draft.parts {
            match part {
                Part::Sql(text) => sql += &text,
                Part::Value(value) if simple => sql += &literal(&value),
                Part::Value(value) => {
                    params.push(bound(&value, binary_ints, declared));
                    sql += &format!("${}", params.len());
                }
            }
        }
        let form = if simple {
            Form::Simple
        } else {
            Form::Extended {
                params,
                binary_results: match draft.results {
                    Results::AnyFormat => self.rng.gen_bool(0.5),
                    results => results == Results::Binary,
                },
                prepared: self.rng.gen_bool(0.4),
            }
        };
        Stmt {
            sql,
            form,
            copy: draft.copy,
        }
    }

    fn pick<T: Clone>(&mut self, from: &[T]) -> T {
        from[self.rng.gen_range(0..from.len())].clone()
    }

    /// A key of `items`: mostly one that is there.
    fn item(&mut self) -> i32 {
        let key = if self.live.items.is_empty() || self.rng.gen_bool(0.1) {
            self.last_item + NO_ITEM
        } else {
            let at = self.rng.gen_range(0..self.live.items.len());
            self.live.items.iter().nth(at).copied().unwrap_or(0)
        };
        self.touched.push(key);
        key
    }

    /// One to four different keys of `items`.
    fn some_items(&mut self) -> Vec<Value> {
        let count = self.rng.gen_range(1..5);
        let keys: BTreeSet<i32> = (0..count).map(|_| self.item()).collect();
        let mut keys: Vec<i32> = keys.into_iter().collect();
        keys.shuffle(&mut self.rng);
        keys.into_iter().map(Value::Int).collect()
    }

    fn new_item(&mut self) -> i32 {
        self.last_item += self.rng.gen_range(1..8);
        self.live.items.insert(self.last_item);
        self.touched.push(self.last_item);
        self.last_item
    }

    /// A small number, for conditions and values of `amt`, `n` and `qty`.
    fn small(&mut self) -> i32 {
        self.rng.gen_range(-5..50)
    }

    fn or_null(&mut self, value: Value) -> Value {
        if self.rng.gen_bool(0.15) {
            Value::Null
        } else {
            value
        }
    }

    /// Text with what a parser can stumble over.
    fn note(&mut self) -> Value {
        let note = self.pick(&[
            "plain", "", "it's", "'quoted'", "Zoë", "日本", "a;b", "x -- y", "/* z */", "$1",
            "(1, 2)", "100%",
        ]);
        self.or_null(Value::Text(note.to_string()))
    }

    /// A new key of `people`.
    fn new_person(&mut self) -> Option<String> {
        self.last_name += 1;
        let n = self.last_name;
        let key = match self.rng.gen_range(0..10) {
            0 => None,
            1 => Some(format!("O'Neil {n}")),
            2 => Some(format!("Zoë {n}")),
            3 => Some(format!("日本 {n}")),
            4 => Some(n.to_string()),
            _ => Some(format!("person {n}")),
        };
        self.live.people.push(key.clone());
        key
    }

    /// Values for all columns of `items`, in their order.
    fn item_row(&mut self) -> Vec<Value> {
        let id = self.new_item();
        let group = self.rng.gen_range(0..GROUPS);
        let amount = self.small();
        let big = self.rng.gen_range(-(1i64 << 40)..1i64 << 40);
        let cents = self.rng.gen_range(-9_999..10_000i32);
        let ratio = f64::from(self.rng.gen_range(-800..800i32)) / 16.0;
        let name = format!("name {}", self.rng.gen_range(0..20));
        let note = self.note();
        let flag = self.rng.gen_bool(0.5).to_string();
        let day = format!(
            "20{:02}-{:02}-{:02}",
            self.rng.gen_range(0..40),
            self.rng.gen_range(1..13),
            self.rng.gen_range(1..29)
        );
        let price = f64::from(cents) / 100.0;
        vec![
            Value::Int(id),
            self.or_null(Value::Int(group)),
            self.or_null(Value::Int(amount)),
            self.or_null(Value::Big(big)),
            self.or_null(Value::Other(format!("{price:.2}"))),
            self.or_null(Value::Other(ratio.to_string())),
            self.or_null(Value::Text(name)),
            note,
            self.or_null(Value::Other(flag)),
            self.or_null(Value::Other(day)),
        ]
    }

    /// Some columns of `items`, and whether all of them have a binary format
    /// the proxy can produce.
    fn columns(&mut self) -> (String, bool) {
        let count = self.rng.gen_range(1..5);
        let mut columns: Vec<&str> = COLUMNS.to_vec();
        columns.shuffle(&mut self.rng);
        columns.truncate(count);
        let any_format = !columns.iter().any(|column| TEXT_ONLY.contains(column));
        (columns.join(", "), any_format)
    }

    /// `WHERE amt > n`, or nothing.
    fn some_condition(&mut self, draft: Draft) -> Draft {
        match self.rng.gen_range(0..4) {
            0 => {
                let than = self.small();
                draft.sql(" WHERE amt > ").int(than)
            }
            1 => {
                let than = self.small();
                draft.sql(" WHERE amt <= ").int(than).sql(" AND flag")
            }
            _ => draft,
        }
    }
}

/// The columns of `items` without the key.
const COLUMNS: &[&str] = &[
    "grp", "amt", "big", "price", "ratio", "name", "note", "flag", "day",
];
/// Columns whose types the proxy returns as text only when it merges.
const TEXT_ONLY: &[&str] = &["price", "day"];
const ALL_COLUMNS: &str = "(id, grp, amt, big, price, ratio, name, note, flag, day)";

fn formats(any: bool) -> Results {
    if any {
        Results::AnyFormat
    } else {
        Results::Text
    }
}

fn literal(value: &Value) -> String {
    let quoted = |text: &str| format!("'{}'", text.replace('\'', "''"));
    match value {
        Value::Int(n) => n.to_string(),
        Value::Big(n) => n.to_string(),
        Value::Text(text) | Value::Other(text) => quoted(text),
        Value::Null => "NULL".to_string(),
    }
}

/// A bound value. Without a declared type the proxy cannot read a value in
/// binary format, so those always have one.
fn bound(value: &Value, binary_ints: bool, declared: bool) -> Param {
    let oid = |oid: u32| if declared { oid } else { 0 };
    match value {
        Value::Int(n) if binary_ints => Param::binary(INT4, &n.to_be_bytes()),
        Value::Big(n) if binary_ints => Param::binary(INT8, &n.to_be_bytes()),
        Value::Int(n) => Param::text(oid(INT4), &n.to_string()),
        Value::Big(n) => Param::text(oid(INT8), &n.to_string()),
        Value::Text(text) => Param::text(oid(TEXT), text),
        Value::Other(text) => Param::text(0, text),
        Value::Null => Param::null(),
    }
}

/// Goes to one shard, which answers in every format itself.
fn point_read(gen: &mut Gen) -> Draft {
    let (columns, _) = gen.columns();
    let key = gen.item();
    let draft = Draft::new(format!("SELECT {columns} FROM items WHERE id = ")).int(key);
    if gen.rng.gen_bool(0.3) {
        let than = gen.small();
        draft.sql(" AND amt > ").int(than)
    } else {
        draft
    }
}

fn key_in_read(gen: &mut Gen) -> Draft {
    let (columns, any) = gen.columns();
    let keys = gen.some_items();
    Draft::new(format!("SELECT id, {columns} FROM items WHERE id IN "))
        .list(keys)
        .sql(" ORDER BY id")
        .ordered(&[0])
        .results(formats(any))
}

/// Ordered by a column and the key, so that the order is total.
fn ordered_scan(gen: &mut Gen) -> Draft {
    let column = gen.pick(COLUMNS);
    let direction = gen.pick(&["", " DESC", " NULLS FIRST", " DESC NULLS LAST"]);
    let draft = gen.some_condition(Draft::new(format!("SELECT id, {column} FROM items")));
    let mut draft = draft.sql(format!(" ORDER BY {column}{direction}, id"));
    if gen.rng.gen_bool(0.5) {
        draft = draft.sql(format!(" LIMIT {}", gen.rng.gen_range(1..8)));
        if gen.rng.gen_bool(0.5) {
            draft = draft.sql(format!(" OFFSET {}", gen.rng.gen_range(0..5)));
        }
    }
    draft
        .ordered(&[1, 0])
        .results(formats(!TEXT_ONLY.contains(&column)))
}

fn distinct(gen: &mut Gen) -> Draft {
    let draft = gen.some_condition(Draft::new("SELECT DISTINCT grp, flag FROM items"));
    draft.sql(" ORDER BY grp, flag").ordered(&[0, 1])
}

fn aggregate(gen: &mut Gen) -> Draft {
    let mut some = vec![
        ("count(*)", true),
        ("count(note)", true),
        ("sum(amt)", true),
        ("min(big)", true),
        ("max(ratio)", true),
        ("min(name)", true),
        ("max(price)", false),
        ("min(day)", false),
        ("bool_and(flag)", true),
        ("bool_or(flag)", true),
    ];
    some.shuffle(&mut gen.rng);
    some.truncate(gen.rng.gen_range(1..5));
    let any = some.iter().all(|&(_, any)| any);
    let list: Vec<String> = some
        .iter()
        .enumerate()
        .map(|(i, (what, _))| {
            if gen.rng.gen_bool(0.3) {
                format!("{what} AS a{i}")
            } else {
                (*what).to_string()
            }
        })
        .collect();
    let draft = Draft::new(format!("SELECT {} FROM items", list.join(", ")));
    gen.some_condition(draft).results(formats(any))
}

fn group(gen: &mut Gen) -> Draft {
    let by = gen.pick(&["grp", "flag", "name"]);
    let what = gen.pick(&["count(*)", "count(*), sum(amt)", "count(*), max(big)"]);
    let draft = Draft::new(format!("SELECT {by}, {what} FROM items"));
    let mut draft = gen.some_condition(draft).sql(format!(" GROUP BY {by}"));
    if gen.rng.gen_bool(0.4) {
        draft = draft.sql(format!(" HAVING count(*) > {}", gen.rng.gen_range(0..3)));
    }
    if gen.rng.gen_bool(0.6) {
        draft = draft.sql(format!(" ORDER BY {by}")).ordered(&[0]);
    }
    draft
}

fn join_tags(gen: &mut Gen) -> Draft {
    let join = gen.pick(&["JOIN", "LEFT JOIN"]);
    let draft = Draft::new(format!(
        "SELECT i.id, i.amt, t.tag, t.qty FROM items i {join} item_tags t ON t.item_id = i.id"
    ));
    let draft = match gen.rng.gen_range(0..3) {
        0 => {
            let key = gen.item();
            draft.sql(" WHERE i.id = ").int(key)
        }
        1 => {
            let than = gen.small();
            draft.sql(" WHERE t.qty > ").int(than)
        }
        _ => draft,
    };
    draft.sql(" ORDER BY i.id, t.tag").ordered(&[0, 2])
}

fn join_kinds(gen: &mut Gen) -> Draft {
    let than = gen.small();
    Draft::new("SELECT i.id, k.label FROM items i JOIN kinds k ON k.id = i.grp WHERE i.amt > ")
        .int(than)
        .sql(" ORDER BY i.id")
        .ordered(&[0])
}

fn exists(gen: &mut Gen) -> Draft {
    let than = gen.small();
    Draft::new(
        "SELECT id, name FROM items i WHERE EXISTS \
         (SELECT 1 FROM item_tags t WHERE t.item_id = i.id AND t.qty > ",
    )
    .int(than)
    .sql(") ORDER BY id")
    .ordered(&[0])
}

fn cte_scan(gen: &mut Gen) -> Draft {
    let than = gen.small();
    Draft::new("WITH picked AS (SELECT id, amt FROM items WHERE amt > ")
        .int(than)
        .sql(") SELECT id, amt FROM picked ORDER BY id")
        .ordered(&[0])
}

fn cte_one_key(gen: &mut Gen) -> Draft {
    let key = gen.item();
    Draft::new("WITH one AS (SELECT amt, note FROM items WHERE id = ")
        .int(key)
        .sql(") SELECT count(*), max(amt), min(note) FROM one")
}

fn people_by_key(gen: &mut Gen) -> Draft {
    let known: Vec<String> = gen.live.people.iter().flatten().cloned().collect();
    let key = if known.is_empty() {
        "nobody".to_string()
    } else {
        gen.pick(&known)
    };
    Draft::new("SELECT k, n, note FROM people WHERE k = ")
        .value(Value::Text(key))
        .sql(" ORDER BY n, note")
        .ordered(&[1, 2])
}

fn people_null_key(_: &mut Gen) -> Draft {
    Draft::new("SELECT n, note FROM people WHERE k IS NULL ORDER BY n, note").ordered(&[0, 1])
}

fn people_scan(gen: &mut Gen) -> Draft {
    let than = gen.small();
    Draft::new("SELECT k, n FROM people WHERE n > ")
        .int(than)
        .sql(" ORDER BY k, n")
        .ordered(&[0, 1])
}

fn insert(gen: &mut Gen) -> Draft {
    let row = gen.item_row();
    let draft = Draft::new(format!("INSERT INTO items {ALL_COLUMNS} VALUES ")).list(row);
    if gen.rng.gen_bool(0.3) {
        draft.sql(" RETURNING id, amt, price")
    } else {
        draft
    }
}

fn insert_conflict(gen: &mut Gen) -> Draft {
    let key = gen.item();
    let amount = gen.small();
    let then = gen.pick(&["NOTHING", "UPDATE SET amt = EXCLUDED.amt"]);
    let returning = gen.pick(&["", " RETURNING id, amt"]);
    gen.live.items.insert(key);
    Draft::new("INSERT INTO items (id, amt) VALUES ")
        .list(vec![Value::Int(key), Value::Int(amount)])
        .sql(format!(" ON CONFLICT (id) DO {then}{returning}"))
}

fn insert_no_columns(gen: &mut Gen) -> Draft {
    let row = gen.item_row();
    Draft::new("INSERT INTO items VALUES ").list(row)
}

fn tag_row(gen: &mut Gen) -> Vec<Value> {
    let item = gen.item();
    gen.last_name += 1;
    let tag = format!("t{}", gen.last_name);
    let quantity = gen.small();
    gen.live.tags.push((item, tag.clone()));
    vec![Value::Int(item), Value::Text(tag), Value::Int(quantity)]
}

fn insert_tag(gen: &mut Gen) -> Draft {
    let row = tag_row(gen);
    Draft::new("INSERT INTO item_tags (item_id, tag, qty) VALUES ").list(row)
}

fn person_row(gen: &mut Gen) -> Vec<Value> {
    let key = gen.new_person().map_or(Value::Null, Value::Text);
    let n = gen.small();
    vec![key, Value::Int(n), gen.note()]
}

fn insert_person(gen: &mut Gen) -> Draft {
    let row = person_row(gen);
    Draft::new("INSERT INTO people (k, n, note) VALUES ").list(row)
}

fn insert_rows(gen: &mut Gen) -> Draft {
    let rows = (0..gen.rng.gen_range(2..7))
        .map(|_| gen.item_row())
        .collect();
    Draft::new(format!("INSERT INTO items {ALL_COLUMNS} VALUES ")).rows(rows)
}

fn insert_rows_returning(gen: &mut Gen) -> Draft {
    insert_rows(gen).sql(" RETURNING id, amt")
}

fn insert_people(gen: &mut Gen) -> Draft {
    let rows = (0..gen.rng.gen_range(2..7))
        .map(|_| person_row(gen))
        .collect();
    Draft::new("INSERT INTO people (k, n, note) VALUES ").rows(rows)
}

/// Lines of `COPY` in text format. No value of the battery has a character
/// that this format escapes.
fn copy_lines(rows: &[Vec<Value>]) -> String {
    let field = |value: &Value| match value {
        Value::Int(n) => n.to_string(),
        Value::Big(n) => n.to_string(),
        Value::Text(text) | Value::Other(text) => text.clone(),
        Value::Null => "\\N".to_string(),
    };
    rows.iter()
        .map(|row| row.iter().map(field).collect::<Vec<_>>().join("\t") + "\n")
        .collect()
}

fn copy_items(gen: &mut Gen) -> Draft {
    let rows: Vec<_> = (0..gen.rng.gen_range(1..6))
        .map(|_| gen.item_row())
        .collect();
    let mut draft = Draft::new(format!("COPY items {ALL_COLUMNS} FROM STDIN"));
    draft.copy = Some(copy_lines(&rows));
    draft
}

fn copy_people(gen: &mut Gen) -> Draft {
    let rows: Vec<_> = (0..gen.rng.gen_range(1..6))
        .map(|_| person_row(gen))
        .collect();
    let mut draft = Draft::new("COPY people (k, n, note) FROM STDIN");
    draft.copy = Some(copy_lines(&rows));
    draft
}

fn update(gen: &mut Gen) -> Draft {
    let (by, key) = (gen.small(), gen.item());
    let note = gen.note();
    let returning = gen.pick(&["", " RETURNING id, amt, note"]);
    Draft::new("UPDATE items SET amt = amt + ")
        .int(by)
        .sql(", note = ")
        .value(note)
        .sql(" WHERE id = ")
        .int(key)
        .sql(returning)
}

fn update_in(gen: &mut Gen) -> Draft {
    let amount = gen.small();
    let keys = gen.some_items();
    Draft::new("UPDATE items SET amt = ")
        .int(amount)
        .sql(" WHERE id IN ")
        .list(keys)
}

/// Inside a transaction the tag of the extended protocol is wrong, see
/// `known::update-in-extended`.
fn update_in_simple(gen: &mut Gen) -> Draft {
    update_in(gen).results(Results::SimpleProtocol)
}

fn delete(gen: &mut Gen) -> Draft {
    let key = gen.item();
    gen.live.items.remove(&key);
    let returning = gen.pick(&["", " RETURNING name"]);
    Draft::new("DELETE FROM items WHERE id = ")
        .int(key)
        .sql(returning)
}

fn delete_in(gen: &mut Gen) -> Draft {
    let keys = gen.some_items();
    for key in &keys {
        if let Value::Int(key) = key {
            gen.live.items.remove(key);
        }
    }
    Draft::new("DELETE FROM items WHERE id IN ").list(keys)
}

fn delete_in_simple(gen: &mut Gen) -> Draft {
    delete_in(gen).results(Results::SimpleProtocol)
}

fn several_in_one_string(gen: &mut Gen) -> Draft {
    let (key, amount) = (gen.item(), gen.small());
    let second = gen.pick(&[
        "SELECT id, amt FROM items WHERE id = ",
        "UPDATE items SET grp = 1 WHERE id = ",
    ]);
    Draft::new("UPDATE items SET amt = ")
        .int(amount)
        .sql(" WHERE id = ")
        .int(key)
        .sql(format!("; {second}"))
        .int(key)
        .results(Results::SimpleProtocol)
}

fn error_duplicate_key(gen: &mut Gen) -> Draft {
    let key = gen.item();
    // A key that was not there is there now.
    gen.live.items.insert(key);
    Draft::new("INSERT INTO items (id, amt) VALUES ").list(vec![Value::Int(key), Value::Int(1)])
}

fn error_division(gen: &mut Gen) -> Draft {
    let key = gen.item();
    Draft::new("SELECT 1 / 0 FROM items WHERE id = ").int(key)
}

fn error_column(gen: &mut Gen) -> Draft {
    let key = gen.item();
    Draft::new("SELECT no_such_column FROM items WHERE id = ").int(key)
}

/// Fails at once outside a transaction and at `COMMIT` inside one.
fn error_deferred_unique(gen: &mut Gen) -> Draft {
    let row = if gen.live.tags.is_empty() {
        tag_row(gen)
    } else {
        let tags = gen.live.tags.clone();
        let (item, tag) = gen.pick(&tags);
        gen.touched.push(item);
        vec![Value::Int(item), Value::Text(tag), Value::Int(1)]
    };
    Draft::new("INSERT INTO item_tags (item_id, tag, qty) VALUES ").list(row)
}

fn or_condition(gen: &mut Gen) -> Draft {
    let (key, than) = (gen.item(), gen.small());
    Draft::new("SELECT id, amt FROM items WHERE id = ")
        .int(key)
        .sql(" OR amt > ")
        .int(than)
        .sql(" ORDER BY id")
        .ordered(&[0])
}

fn group_by_position(_: &mut Gen) -> Draft {
    Draft::new("SELECT grp, count(*) FROM items GROUP BY 1 ORDER BY 1").ordered(&[0])
}

fn group_only(_: &mut Gen) -> Draft {
    Draft::new("SELECT grp FROM items GROUP BY grp ORDER BY grp").ordered(&[0])
}

fn having_alias(gen: &mut Gen) -> Draft {
    let more = gen.rng.gen_range(0..3);
    Draft::new(format!(
        "SELECT grp, count(*) AS n FROM items GROUP BY grp HAVING count(*) > {more} ORDER BY grp"
    ))
    .ordered(&[0])
}

fn offset_only(gen: &mut Gen) -> Draft {
    let skipped = gen.rng.gen_range(1..5);
    Draft::new(format!("SELECT id FROM items ORDER BY id OFFSET {skipped}")).ordered(&[0])
}

fn top_groups(gen: &mut Gen) -> Draft {
    let count = gen.rng.gen_range(1..4);
    Draft::new(format!(
        "SELECT grp, sum(amt) FROM items GROUP BY grp ORDER BY sum DESC NULLS LAST, grp \
         LIMIT {count}"
    ))
    .ordered(&[1, 0])
}

fn count_distinct(_: &mut Gen) -> Draft {
    Draft::new("SELECT count(DISTINCT grp) FROM items")
}

fn sum_numeric(_: &mut Gen) -> Draft {
    Draft::new("SELECT sum(price) FROM items").results(Results::Text)
}

fn average(_: &mut Gen) -> Draft {
    Draft::new("SELECT avg(amt) FROM items").results(Results::Text)
}

fn sum_bigint(_: &mut Gen) -> Draft {
    Draft::new("SELECT sum(big * 1000) FROM items").results(Results::Text)
}

fn hidden_order(_: &mut Gen) -> Draft {
    Draft::new("SELECT name, id FROM items ORDER BY id + 0").ordered(&[1])
}

fn cte_aggregate(_: &mut Gen) -> Draft {
    Draft::new("WITH g AS (SELECT grp, count(*) AS n FROM items GROUP BY grp) SELECT max(n) FROM g")
}

fn fetch_first(gen: &mut Gen) -> Draft {
    let count = gen.rng.gen_range(1..5);
    Draft::new(format!(
        "SELECT id FROM items ORDER BY id FETCH FIRST {count} ROWS ONLY"
    ))
    .ordered(&[0])
}

fn window(_: &mut Gen) -> Draft {
    Draft::new("SELECT id, row_number() OVER (ORDER BY id) FROM items")
}

fn union(_: &mut Gen) -> Draft {
    Draft::new("SELECT grp FROM items UNION SELECT grp FROM items")
}

fn write_without_key(gen: &mut Gen) -> Draft {
    let than = gen.small();
    let write = gen.pick(&[
        "UPDATE items SET note = NULL WHERE amt > ",
        "DELETE FROM people WHERE n > ",
    ]);
    Draft::new(write).int(than)
}

fn foreign_join(_: &mut Gen) -> Draft {
    Draft::new("SELECT i.id, p.k FROM items i JOIN people p ON p.n = i.grp ORDER BY i.id")
}

/// Refused if a shard returns a row with a value in one of these columns.
fn binary_numeric(_: &mut Gen) -> Draft {
    Draft::new("SELECT id, price, day FROM items ORDER BY id")
        .ordered(&[0])
        .results(Results::Binary)
}

/// Uses a key of the transaction: on one shard it works, on several the proxy
/// refuses it. A shard that is new to the transaction is
/// `known::end-in-string-new-shard`, so without such a key this is only an
/// update.
fn end_with_others(gen: &mut Gen) -> Draft {
    let Some(&key) = gen.touched.last() else {
        return update(gen);
    };
    let amount = gen.small();
    Draft::new("UPDATE items SET amt = ")
        .int(amount)
        .sql(" WHERE id = ")
        .int(key)
        .sql("; COMMIT")
        .results(Results::SimpleProtocol)
}

pub static OFFLINE: &[Offline] = &[
    ("same-seed-same-script", check_same_seed),
    ("shapes-are-generated", check_shapes),
];

fn check_same_seed() -> Result<Outcome, String> {
    let gate = Gate { open_shapes: true };
    for seed in 0..50 {
        let steps = script(seed, &gate);
        if steps != script(seed, &gate) {
            return Err(format!("seed {seed} gives two scripts"));
        }
        if steps.len() < SCRIPT_LENGTH.start {
            return Err(format!("seed {seed}: only {} statements", steps.len()));
        }
    }
    if script(1, &gate) == script(2, &gate) {
        return Err("two seeds give the same script".to_string());
    }
    Ok(Outcome::Passed)
}

/// Every shape turns up, a gated one only when it may, and names a known
/// case.
fn check_shapes() -> Result<Outcome, String> {
    for open_shapes in [false, true] {
        let gate = Gate { open_shapes };
        let mut missing: BTreeSet<&str> = shapes(&gate).collect();
        let allowed = missing.clone();
        for seed in 0..500 {
            for step in script(seed, &gate) {
                missing.remove(step.shape);
                let shape = SHAPES.iter().find(|shape| shape.name == step.shape);
                if shape.is_some() && !allowed.contains(step.shape) {
                    return Err(format!("{} is generated behind its gate", step.shape));
                }
            }
        }
        if !missing.is_empty() {
            return Err(format!("never generated: {missing:?}"));
        }
    }
    let unknown = SHAPES
        .iter()
        .filter_map(|shape| shape.gate)
        .find(|gate| !known::KNOWN.iter().any(|known| known.name == *gate));
    match unknown {
        None => Ok(Outcome::Passed),
        Some(gate) => Err(format!("no known case has the name {gate}")),
    }
}
