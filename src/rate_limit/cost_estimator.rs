//! Query Cost Estimator
//!
//! Estimates the cost (the tokens a request is charged) of SQL text for rate
//! limiting: different statements consume different amounts of resources.
//!
//! One pass of the quote-aware lexer ([`crate::sql_lex`]) reads the text: a
//! keyword inside a string literal, a quoted identifier, a dollar quote or a
//! comment never counts, and nothing is allocated or case-folded (keywords
//! are compared ASCII-case-insensitively in place). A simple-query string of
//! several statements costs the sum of its statements.
//!
//! A statement's cost is the weight of its kind (`select`, `insert`, ...),
//! plus clause weights for joins (`join`), nested subqueries (`subquery`),
//! aggregations (`aggregation`), CTEs (`cte`), and expensive clauses
//! (`expensive_clause`: `ORDER BY`, `DISTINCT`, `UNION`), multiplied by
//! `full_scan_multiplier` when it reads or changes a whole table (a `SELECT
//! ... FROM` without `WHERE`, an `UPDATE` or `DELETE` without `WHERE`), and
//! at least 1. The weights are [`CostWeights`] (`[rate_limit.costs]` in
//! `proxy.toml`).
//!
//! A client can name a cost in a comment, `/*cost=N*/` or `/*helios:cost=N*/`
//! (also among other `helios:` hints: `/*helios:route=primary,cost=N*/`).
//! What it does is [`CostHints`]: ignored (the default), or allowed only to
//! RAISE the estimate, so a hint can never make a statement cheaper than it is.

use std::collections::HashMap;

use crate::sql_lex::{Piece, Pieces};

/// Type of database operation
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub enum OperationType {
    /// SELECT query
    Select,
    /// INSERT query
    Insert,
    /// UPDATE query
    Update,
    /// DELETE query
    Delete,
    /// DDL operations (CREATE, ALTER, DROP)
    Ddl,
    /// Full table scan detected
    FullTableScan,
    /// Vector/embedding search
    VectorSearch,
    /// Transaction control (BEGIN, COMMIT, ROLLBACK)
    TransactionControl,
    /// Administrative queries (ANALYZE, VACUUM, etc.)
    Administrative,
    /// Unknown/other
    #[default]
    Unknown,
}

impl std::fmt::Display for OperationType {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            OperationType::Select => write!(f, "SELECT"),
            OperationType::Insert => write!(f, "INSERT"),
            OperationType::Update => write!(f, "UPDATE"),
            OperationType::Delete => write!(f, "DELETE"),
            OperationType::Ddl => write!(f, "DDL"),
            OperationType::FullTableScan => write!(f, "FULL_SCAN"),
            OperationType::VectorSearch => write!(f, "VECTOR"),
            OperationType::TransactionControl => write!(f, "TXN_CTRL"),
            OperationType::Administrative => write!(f, "ADMIN"),
            OperationType::Unknown => write!(f, "UNKNOWN"),
        }
    }
}

/// What a `/*cost=N*/` or `/*helios:cost=N*/` comment does (`[rate_limit] cost_hints`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum CostHints {
    /// Hints are not read: the estimate stands.
    #[default]
    Ignore,
    /// A hint above the estimate raises it; one below is ignored.
    RaiseOnly,
}

/// The weights of the estimate (`[rate_limit.costs]`). Every weight is in
/// tokens.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CostWeights {
    /// A `SELECT` (or `WITH`, `VALUES`, `TABLE`, `SHOW`).
    pub select: u32,
    /// An `INSERT` or `COPY`.
    pub insert: u32,
    /// An `UPDATE`.
    pub update: u32,
    /// A `DELETE`.
    pub delete: u32,
    /// `CREATE`, `ALTER`, `DROP`, `TRUNCATE`, `COMMENT`, `GRANT`, `REVOKE`.
    pub ddl: u32,
    /// `ANALYZE`, `VACUUM`, `REINDEX`, `CLUSTER`, `REFRESH`.
    pub admin: u32,
    /// Transaction control: `BEGIN`, `START`, `COMMIT`, `END`, `ROLLBACK`,
    /// `ABORT`, `SAVEPOINT`, `RELEASE`.
    pub transaction: u32,
    /// A read using a pgvector distance operator (`<->`, `<#>`, `<=>`,
    /// `<+>`, `<~>`, `<%>`) or `l2_distance`, `cosine_distance`,
    /// `inner_product`, `vector_search`.
    pub vector_search: u32,
    /// Any other statement (`SET`, `EXPLAIN`, `CALL`, `DO`, a function
    /// call, ...).
    pub other: u32,
    /// Factor for a statement that reads or changes a whole table.
    pub full_scan_multiplier: u32,
    /// Added for each `ORDER BY`, `DISTINCT`, `UNION`.
    pub expensive_clause: u32,
    /// Added for each `JOIN` (`INNER`, `LEFT`, `RIGHT`, `FULL`, `CROSS`, ...).
    pub join: u32,
    /// Added for each nested `(SELECT ...)` subquery.
    pub subquery: u32,
    /// Added for `GROUP BY` / `HAVING` / aggregate calls (`COUNT`, `SUM`, ...).
    pub aggregation: u32,
    /// Added for each CTE (`WITH name AS (...)`).
    pub cte: u32,
    /// Optional ceiling on estimated cost (`0` = uncapped).
    pub max_cost: u32,
}

impl Default for CostWeights {
    fn default() -> Self {
        Self {
            select: 1,
            insert: 2,
            update: 3,
            delete: 3,
            ddl: 10,
            admin: 5,
            transaction: 1,
            vector_search: 3,
            other: 1,
            full_scan_multiplier: 5,
            expensive_clause: 1,
            join: 1,
            subquery: 2,
            aggregation: 1,
            cte: 1,
            max_cost: 0,
        }
    }
}

impl CostWeights {
    /// The weight of a statement of kind `op`.
    pub fn weight(&self, op: OperationType) -> u32 {
        match op {
            OperationType::Select => self.select,
            OperationType::Insert => self.insert,
            OperationType::Update => self.update,
            OperationType::Delete => self.delete,
            OperationType::Ddl => self.ddl,
            OperationType::Administrative => self.admin,
            OperationType::TransactionControl => self.transaction,
            OperationType::VectorSearch => self.vector_search,
            OperationType::FullTableScan | OperationType::Unknown => self.other,
        }
    }
}

/// Query cost estimator
///
/// Estimates the resource cost of SQL text from its statements' kinds and
/// clauses (see the module documentation).
#[derive(Debug, Clone)]
pub struct QueryCostEstimator {
    weights: CostWeights,
    base_cost: u32,
    detect_full_scans: bool,
    legacy_op_multipliers: Option<HashMap<OperationType, f32>>,
    legacy_patterns: Vec<(String, u32)>,
}

impl Default for QueryCostEstimator {
    fn default() -> Self {
        Self::new()
    }
}

impl QueryCostEstimator {
    /// Create a new cost estimator with the default weights
    pub fn new() -> Self {
        Self {
            weights: CostWeights::default(),
            base_cost: 1,
            detect_full_scans: true,
            legacy_op_multipliers: None,
            legacy_patterns: Vec::new(),
        }
    }

    /// Create an estimator with `weights`.
    pub fn with_weights(weights: CostWeights) -> Self {
        Self {
            weights,
            base_cost: 1,
            detect_full_scans: true,
            legacy_op_multipliers: None,
            legacy_patterns: Vec::new(),
        }
    }

    /// The estimator's weights.
    pub fn weights(&self) -> &CostWeights {
        &self.weights
    }

    /// Set the integer token weight of statements of kind `op`.
    pub fn with_operation_cost_u32(mut self, op: OperationType, cost: u32) -> Self {
        match op {
            OperationType::Select => self.weights.select = cost,
            OperationType::Insert => self.weights.insert = cost,
            OperationType::Update => self.weights.update = cost,
            OperationType::Delete => self.weights.delete = cost,
            OperationType::Ddl => self.weights.ddl = cost,
            OperationType::Administrative => self.weights.admin = cost,
            OperationType::TransactionControl => self.weights.transaction = cost,
            OperationType::VectorSearch => self.weights.vector_search = cost,
            OperationType::FullTableScan => self.weights.full_scan_multiplier = cost,
            OperationType::Unknown => self.weights.other = cost,
        }
        self
    }

    /// Get the integer token weight of an operation kind.
    pub fn operation_cost_u32(&self, op: OperationType) -> u32 {
        match op {
            OperationType::FullTableScan => self.weights.full_scan_multiplier,
            other => self.weights.weight(other),
        }
    }

    /// Create an estimator with custom base cost.
    #[deprecated(
        since = "3.2.0",
        note = "Configure per-operation integer weights via CostWeights and with_weights instead"
    )]
    pub fn with_base_cost(mut self, cost: u32) -> Self {
        self.base_cost = cost;
        self
    }

    /// Set cost multiplier for an operation type.
    #[deprecated(
        since = "3.2.0",
        note = "Use with_operation_cost_u32 or QueryCostEstimator::with_weights instead"
    )]
    pub fn with_operation_cost(mut self, op: OperationType, cost: f32) -> Self {
        let rounded = if cost.is_finite() && cost > 0.0 {
            cost.round() as u32
        } else {
            0
        };
        self = self.with_operation_cost_u32(op, rounded);
        self.legacy_op_multipliers
            .get_or_insert_with(HashMap::new)
            .insert(op, cost);
        self
    }

    /// Add a pattern-based cost.
    #[deprecated(
        since = "3.2.0",
        note = "Substring pattern costs are superseded by quote-aware CostWeights clause weights"
    )]
    pub fn with_pattern_cost(mut self, pattern: impl Into<String>, cost: u32) -> Self {
        self.legacy_patterns
            .push((pattern.into().to_ascii_uppercase(), cost));
        self
    }

    /// Enable/disable full scan detection.
    #[deprecated(
        since = "3.2.0",
        note = "Set CostWeights::full_scan_multiplier = 1 via with_weights to disable full-scan scaling"
    )]
    pub fn with_full_scan_detection(mut self, enabled: bool) -> Self {
        self.detect_full_scans = enabled;
        self
    }

    /// Estimate write cost based on sync mode.
    #[cfg(feature = "lag-routing")]
    #[deprecated(
        since = "3.2.0",
        note = "Configure write weights via CostWeights (insert/update/delete) instead"
    )]
    pub fn estimate_write_cost_sync_mode(&self, sync_mode: crate::lag::SyncMode) -> u32 {
        use crate::lag::SyncMode;
        match sync_mode {
            SyncMode::Sync => 5,
            SyncMode::SemiSync => 3,
            SyncMode::Async => 1,
            SyncMode::Unknown => 2,
        }
    }

    /// Get the operation cost multiplier.
    #[deprecated(
        since = "3.2.0",
        note = "Use operation_cost_u32 or weights().weight(op) instead"
    )]
    pub fn get_operation_multiplier(&self, op: OperationType) -> f32 {
        if let Some(m) = self
            .legacy_op_multipliers
            .as_ref()
            .and_then(|map| map.get(&op).copied())
        {
            return m;
        }
        self.operation_cost_u32(op) as f32
    }

    /// Set base cost.
    #[deprecated(
        since = "3.2.0",
        note = "Configure per-operation integer weights via CostWeights and with_weights instead"
    )]
    pub fn set_base_cost(&mut self, cost: u32) {
        self.base_cost = cost;
    }

    /// Get base cost.
    #[deprecated(
        since = "3.2.0",
        note = "Configure per-operation integer weights via CostWeights and with_weights instead"
    )]
    pub fn base_cost(&self) -> u32 {
        self.base_cost
    }

    /// Estimate the cost of `query` (every statement in it, hints ignored).
    pub fn estimate_cost(&self, query: &str) -> u32 {
        self.cost(query, CostHints::Ignore)
    }

    /// The cost of `query` under `hints`: the estimate, raised to a
    /// `/*cost=N*/` or `/*helios:cost=N*/` hint above it when `hints` is
    /// [`CostHints::RaiseOnly`]. At least 1.
    pub fn cost(&self, query: &str, hints: CostHints) -> u32 {
        let scan = Scan::run(
            query,
            &self.weights,
            self.detect_full_scans,
            self.base_cost,
            hints != CostHints::Ignore,
        );
        let mut estimate = scan.cost();
        if !self.legacy_patterns.is_empty() {
            let upper = query.to_ascii_uppercase();
            for (pattern, pattern_cost) in &self.legacy_patterns {
                if upper.contains(pattern.as_str()) {
                    estimate = estimate.saturating_add(*pattern_cost);
                }
            }
        }
        let result = match scan.hint {
            Some(hint) if hints == CostHints::RaiseOnly => estimate.max(hint),
            _ => estimate,
        };
        if self.weights.max_cost > 0 {
            result.min(self.weights.max_cost).max(1)
        } else {
            result.max(1)
        }
    }

    /// Estimate with a client hint allowed to raise the estimate (never to
    /// lower it): [`CostHints::RaiseOnly`].
    pub fn estimate_cost_with_hint(&self, query: &str) -> u32 {
        self.cost(query, CostHints::RaiseOnly)
    }

    /// Detect the kind of the first statement of `query`.
    pub fn detect_operation(&self, query: &str) -> OperationType {
        let mut stmt = Statement::default();
        for (_, piece) in Pieces::new(query) {
            match piece {
                Piece::Text(";") => break,
                Piece::Text(t) | Piece::Rest(t) => {
                    stmt.punct(t);
                    for word in words(t) {
                        stmt.word(word);
                    }
                }
                Piece::Ident(_) => stmt.prev = Prev::Other,
                _ => {}
            }
        }
        stmt.kind()
    }

    /// The largest `/*cost=N*/` or `/*helios:cost=N*/` hint in a comment of
    /// `query` (never one inside a string literal or a quoted identifier).
    pub fn extract_cost_hint(&self, query: &str) -> Option<u32> {
        Scan::run(
            query,
            &self.weights,
            self.detect_full_scans,
            self.base_cost,
            true,
        )
        .hint
    }
}

/// The words of a text piece (runs of ASCII letters, digits, `_`, `$` and
/// non-ASCII bytes).
fn words(text: &str) -> impl Iterator<Item = &str> {
    text.split(|c: char| !(c.is_alphanumeric() || c == '_' || c == '$'))
        .filter(|w| !w.is_empty())
}

/// The facts of one statement, gathered word by word in a single pass.
#[derive(Default)]
struct Statement {
    /// Kind of the statement, from its primary keyword.
    op: Option<OperationType>,
    /// Inside `WITH ...` before the main statement keyword at depth 0.
    in_with_header: bool,
    /// Current parenthesis nesting depth.
    paren_depth: u32,
    /// When inside a CTE body `AS (...)`, the depth at which that `(` opened,
    /// and whether that CTE's top-level `SELECT` has been seen.
    cte_body_depth: Option<u32>,
    cte_body_saw_select: bool,
    has_from: bool,
    has_where: bool,
    vector: bool,
    expensive: u32,
    joins: u32,
    subqueries: u32,
    group_or_having: u32,
    has_agg_fn: bool,
    ctes: u32,
    /// The previous word, for two-word clauses and `AS (`.
    prev: Prev,
    /// The last punctuation bytes, for vector operators (`<->`, ...).
    punct: [u8; 2],
}

#[derive(Default, Clone, Copy, PartialEq, Eq)]
enum Prev {
    #[default]
    Other,
    Order,
    Group,
    As,
    AggFn,
}

impl Statement {
    fn word(&mut self, w: &str) {
        let is = |k: &str| w.eq_ignore_ascii_case(k);
        if self.op.is_none() {
            let kw = first_keyword(w);
            self.op = Some(kw);
            if is("with") {
                self.in_with_header = true;
            }
        } else if self.paren_depth == 0 && self.in_with_header && self.prev != Prev::As {
            let kw = first_keyword(w);
            if matches!(
                kw,
                OperationType::Select
                    | OperationType::Insert
                    | OperationType::Update
                    | OperationType::Delete
            ) {
                self.in_with_header = false;
                self.op = Some(kw);
            }
        } else if self.paren_depth > 0 && is("select") {
            if self.cte_body_depth == Some(self.paren_depth) && !self.cte_body_saw_select {
                self.cte_body_saw_select = true;
            } else {
                self.subqueries += 1;
            }
        }

        if self.paren_depth == 0 && is("from") {
            self.has_from = true;
        } else if self.paren_depth == 0 && is("where") {
            self.has_where = true;
        } else if is("join") {
            self.joins += 1;
        } else if is("distinct") || is("union") || (is("by") && self.prev == Prev::Order) {
            self.expensive += 1;
        } else if is("having") || (is("by") && self.prev == Prev::Group) {
            self.group_or_having += 1;
        } else if is("l2_distance")
            || is("cosine_distance")
            || is("inner_product")
            || is("vector_search")
        {
            self.vector = true;
        }

        self.prev = if is("order") {
            Prev::Order
        } else if is("group") {
            Prev::Group
        } else if is("as") {
            Prev::As
        } else if is("count")
            || is("sum")
            || is("avg")
            || is("min")
            || is("max")
            || is("array_agg")
            || is("json_agg")
            || is("jsonb_agg")
            || is("string_agg")
        {
            Prev::AggFn
        } else {
            Prev::Other
        };
        self.punct = [0; 2];
    }

    /// Track punctuation bytes for parentheses and pgvector distance operators,
    /// which the lexer yields one byte at a time.
    fn punct(&mut self, t: &str) {
        let b = t.as_bytes();
        if b.len() != 1 || b[0].is_ascii_alphanumeric() {
            return;
        }
        let c = b[0];
        if c == b'(' {
            if self.paren_depth == 0 && self.in_with_header && self.prev == Prev::As {
                self.ctes += 1;
                self.cte_body_depth = Some(1);
                self.cte_body_saw_select = false;
            } else if self.prev == Prev::AggFn {
                self.has_agg_fn = true;
            }
            self.paren_depth = self.paren_depth.saturating_add(1);
            self.prev = Prev::Other;
            self.punct = [0; 2];
            return;
        }
        if c == b')' {
            if self.cte_body_depth == Some(self.paren_depth) {
                self.cte_body_depth = None;
                self.cte_body_saw_select = false;
            }
            self.paren_depth = self.paren_depth.saturating_sub(1);
            self.prev = Prev::Other;
            self.punct = [0; 2];
            return;
        }
        if c == b'>'
            && self.punct[0] == b'<'
            && matches!(self.punct[1], b'-' | b'#' | b'=' | b'+' | b'~' | b'%')
        {
            self.vector = true;
        }
        self.prev = Prev::Other;
        self.punct = [self.punct[1], c];
    }

    fn kind(&self) -> OperationType {
        match self.op {
            Some(OperationType::Select) if self.vector => OperationType::VectorSearch,
            Some(op) => op,
            None => OperationType::Unknown,
        }
    }

    /// The statement's cost, 0 when it holds no keyword (an empty statement).
    fn cost(&self, weights: &CostWeights, detect_full_scans: bool, base_cost: u32) -> u64 {
        let Some(op) = self.op else {
            return 0;
        };
        let aggregations = self.group_or_having.max(u32::from(self.has_agg_fn));
        let mut cost = u64::from(weights.weight(self.kind())) * u64::from(base_cost)
            + u64::from(self.expensive) * u64::from(weights.expensive_clause)
            + u64::from(self.joins) * u64::from(weights.join)
            + u64::from(self.subqueries) * u64::from(weights.subquery)
            + u64::from(aggregations) * u64::from(weights.aggregation)
            + u64::from(self.ctes) * u64::from(weights.cte);
        let full_scan = detect_full_scans
            && match op {
                OperationType::Select => self.has_from && !self.has_where,
                OperationType::Update | OperationType::Delete => !self.has_where,
                _ => false,
            };
        if full_scan {
            cost *= u64::from(weights.full_scan_multiplier);
        }
        cost.max(1)
    }
}

/// The kind a statement's first keyword names.
fn first_keyword(w: &str) -> OperationType {
    let any = |ks: &[&str]| ks.iter().any(|k| w.eq_ignore_ascii_case(k));
    if any(&["select", "with", "values", "table", "show"]) {
        OperationType::Select
    } else if any(&["insert", "copy"]) {
        OperationType::Insert
    } else if any(&["update"]) {
        OperationType::Update
    } else if any(&["delete"]) {
        OperationType::Delete
    } else if any(&[
        "create", "alter", "drop", "truncate", "comment", "grant", "revoke",
    ]) {
        OperationType::Ddl
    } else if any(&[
        "analyze", "analyse", "vacuum", "reindex", "cluster", "refresh",
    ]) {
        OperationType::Administrative
    } else if any(&[
        "begin",
        "start",
        "commit",
        "end",
        "rollback",
        "abort",
        "savepoint",
        "release",
    ]) {
        OperationType::TransactionControl
    } else {
        OperationType::Unknown
    }
}

/// One pass over a text: the summed cost of its statements and its largest
/// cost hint.
struct Scan {
    total: u64,
    current: Statement,
    hint: Option<u32>,
}

impl Scan {
    fn run(
        sql: &str,
        weights: &CostWeights,
        detect_full_scans: bool,
        base_cost: u32,
        read_hints: bool,
    ) -> Self {
        let mut scan = Scan {
            total: 0,
            current: Statement::default(),
            hint: None,
        };
        for (_, piece) in Pieces::new(sql) {
            match piece {
                Piece::Text(";") => scan.end_statement(weights, detect_full_scans, base_cost),
                // A backend-ambiguous rest is read as code (fail-closed: a
                // statement there still costs what its words say).
                Piece::Text(t) | Piece::Rest(t) => {
                    scan.current.punct(t);
                    for word in words(t) {
                        scan.current.word(word);
                    }
                }
                Piece::Comment(c) if read_hints => {
                    if let Some(n) = comment_cost_hint(c) {
                        scan.hint = Some(scan.hint.map_or(n, |h| h.max(n)));
                    }
                }
                Piece::Ident(_) => scan.current.prev = Prev::Other,
                _ => {}
            }
        }
        scan.end_statement(weights, detect_full_scans, base_cost);
        scan
    }

    fn end_statement(&mut self, weights: &CostWeights, detect_full_scans: bool, base_cost: u32) {
        let done = std::mem::take(&mut self.current);
        self.total = self
            .total
            .saturating_add(done.cost(weights, detect_full_scans, base_cost));
    }

    /// The text's cost, at least 1.
    fn cost(&self) -> u32 {
        u32::try_from(self.total.max(1)).unwrap_or(u32::MAX)
    }
}

/// Extract a cost hint from a comment: `/*helios:k=v,cost=N*/`, `/*cost=N*/`,
/// `/*cost:N*/`, or `--helios:cost=N` / `--cost=N`.
fn comment_cost_hint(comment: &str) -> Option<u32> {
    let body = comment
        .strip_prefix("/*")
        .map(|b| b.strip_suffix("*/").unwrap_or(b))
        .or_else(|| comment.strip_prefix("--"))?
        .trim();
    if crate::protocol::starts_with_ci(body, "helios:") {
        let hints = &body[7..];
        return hints.split(',').find_map(|kv| {
            let (k, v) = kv.split_once('=').or_else(|| kv.split_once(':'))?;
            k.trim()
                .eq_ignore_ascii_case("cost")
                .then(|| v.trim().parse::<u32>().ok())
                .flatten()
        });
    }
    if crate::protocol::starts_with_ci(body, "cost") {
        let rest = body[4..].trim_start();
        let val = rest
            .strip_prefix('=')
            .or_else(|| rest.strip_prefix(':'))?
            .trim();
        return val.parse::<u32>().ok();
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_detect_select() {
        let estimator = QueryCostEstimator::new();

        assert_eq!(
            estimator.detect_operation("SELECT * FROM users"),
            OperationType::Select
        );
        assert_eq!(
            estimator.detect_operation("select id from users where id = 1"),
            OperationType::Select
        );
    }

    #[test]
    fn test_detect_writes_ddl_admin_and_transactions() {
        let estimator = QueryCostEstimator::new();
        for (sql, op) in [
            (
                "INSERT INTO users (name) VALUES ('test')",
                OperationType::Insert,
            ),
            (
                "UPDATE users SET name = 'test' WHERE id = 1",
                OperationType::Update,
            ),
            ("DELETE FROM users WHERE id = 1", OperationType::Delete),
            ("CREATE TABLE test (id INT)", OperationType::Ddl),
            ("ALTER TABLE users ADD COLUMN age INT", OperationType::Ddl),
            ("DROP TABLE test", OperationType::Ddl),
            ("BEGIN", OperationType::TransactionControl),
            ("COMMIT", OperationType::TransactionControl),
            ("START TRANSACTION", OperationType::TransactionControl),
            ("ANALYZE users", OperationType::Administrative),
            ("VACUUM FULL users", OperationType::Administrative),
            ("SET work_mem = '64MB'", OperationType::Unknown),
            (
                "WITH cte AS (SELECT * FROM users) SELECT * FROM cte WHERE id = 1",
                OperationType::Select,
            ),
        ] {
            assert_eq!(estimator.detect_operation(sql), op, "{sql}");
        }
    }

    #[test]
    fn test_detect_vector_search() {
        let estimator = QueryCostEstimator::new();

        assert_eq!(
            estimator.detect_operation("SELECT * FROM docs ORDER BY embedding <-> '[1,2,3]'"),
            OperationType::VectorSearch
        );
        assert_eq!(
            estimator.detect_operation("SELECT vector_search(embedding, query)"),
            OperationType::VectorSearch
        );
        assert_eq!(
            estimator.detect_operation("SELECT * FROM docs ORDER BY v <=> $1 LIMIT 5"),
            OperationType::VectorSearch
        );
        assert_eq!(
            estimator.detect_operation("SELECT 1 WHERE a < -1 AND b > 2"),
            OperationType::Select
        );
    }

    #[test]
    fn test_estimate_cost_by_type() {
        let estimator = QueryCostEstimator::new();

        let select_cost = estimator.estimate_cost("SELECT id FROM users WHERE id = 1");
        let insert_cost = estimator.estimate_cost("INSERT INTO users (name) VALUES ('test')");
        let update_cost = estimator.estimate_cost("UPDATE users SET name = 'test' WHERE id = 1");

        assert_eq!(select_cost, 1);
        assert_eq!(insert_cost, 2);
        assert_eq!(update_cost, 3);
    }

    #[test]
    fn test_full_scan_detection() {
        let estimator = QueryCostEstimator::new();
        assert_eq!(estimator.estimate_cost("SELECT * FROM users"), 5);
        assert_eq!(
            estimator.estimate_cost("SELECT * FROM users WHERE id = 1"),
            1
        );
        assert_eq!(estimator.estimate_cost("DELETE FROM temp_table"), 15);
        assert_eq!(
            estimator.estimate_cost("DELETE FROM temp_table WHERE id = 1"),
            3
        );
        assert_eq!(estimator.estimate_cost("SELECT 1"), 1);
    }

    #[test]
    fn test_expensive_clauses_joins_subqueries_agg_cte() {
        let estimator = QueryCostEstimator::new();
        assert_eq!(
            estimator.estimate_cost(
                "SELECT status, count(*) FROM users WHERE a > 1 GROUP BY status ORDER BY status"
            ),
            3
        );
        assert_eq!(
            estimator.estimate_cost(
                "SELECT DISTINCT a FROM t WHERE x = 1 UNION SELECT a FROM u CROSS JOIN v FULL OUTER JOIN w ON true WHERE y = 2"
            ),
            5
        );
        // JOIN + subquery + CTE weights
        let weights = CostWeights {
            join: 4,
            subquery: 5,
            aggregation: 3,
            cte: 6,
            max_cost: 20,
            ..CostWeights::default()
        };
        let custom = QueryCostEstimator::with_weights(weights);
        assert_eq!(
            custom.estimate_cost("SELECT a.id FROM a JOIN b ON a.id = b.id WHERE a.id = 1"),
            1 + 4
        );
        assert_eq!(
            custom.estimate_cost("SELECT (SELECT 1) FROM a WHERE a.id = 1"),
            1 + 5
        );
        assert_eq!(
            custom.estimate_cost(
                "WITH c AS (SELECT id FROM a WHERE id = 1) SELECT id FROM c WHERE id = 1"
            ),
            1 + 6
        );
        assert_eq!(
            custom.estimate_cost("SELECT count(*) FROM a WHERE id = 1"),
            1 + 3
        );
        assert_eq!(
            custom.estimate_cost("DELETE FROM a"),
            15 // 3 * 5 <= max_cost 20
        );
        assert_eq!(
            custom.estimate_cost("DELETE FROM a; DELETE FROM b"),
            20 // 30 capped at max_cost = 20
        );
    }

    /// Keywords inside literals, quoted identifiers, dollar quotes and
    /// comments do not count.
    #[test]
    fn keywords_inside_quotes_and_comments_do_not_count() {
        let estimator = QueryCostEstimator::new();
        assert_eq!(
            estimator.estimate_cost(
                "SELECT 'ORDER BY x', \"group by\", $$ UNION $$ FROM t WHERE id = 1 -- DISTINCT"
            ),
            1
        );
        assert_eq!(estimator.estimate_cost("SELECT 'where' FROM t"), 5);
        assert_eq!(
            estimator.detect_operation("/* DELETE */ SELECT 1"),
            OperationType::Select
        );
    }

    /// Each statement of a simple-query string is charged.
    #[test]
    fn statements_are_summed() {
        let estimator = QueryCostEstimator::new();
        assert_eq!(
            estimator.estimate_cost("SELECT 1; UPDATE t SET a = 1 WHERE id = 2; ;"),
            4
        );
        assert_eq!(estimator.estimate_cost("SELECT ';' FROM t WHERE id = 1"), 1);
    }

    #[test]
    fn test_extract_cost_hint() {
        let estimator = QueryCostEstimator::new();

        assert_eq!(
            estimator.extract_cost_hint("/*helios:cost=10*/ SELECT * FROM users"),
            Some(10)
        );
        assert_eq!(
            estimator.extract_cost_hint("/*helios:route=primary, cost=7*/ SELECT 1"),
            Some(7)
        );
        assert_eq!(
            estimator.extract_cost_hint("/*cost=12*/ SELECT * FROM users"),
            Some(12)
        );
        assert_eq!(
            estimator.extract_cost_hint("/*cost:5*/ SELECT * FROM users"),
            Some(5)
        );
        assert_eq!(estimator.extract_cost_hint("SELECT * FROM users"), None);
        assert_eq!(
            estimator.extract_cost_hint("SELECT '/*helios:cost=10*/'"),
            None
        );
    }

    #[test]
    fn a_multibyte_comment_is_read_like_an_ascii_one() {
        for base in [
            "/*helios:route=primary,cost=50*/",
            "/*cost=50*/",
            "--cost=50",
        ] {
            assert_eq!(comment_cost_hint(base), Some(50), "{base}");
            for (text, twin) in crate::protocol::multibyte_twins(base) {
                assert_eq!(comment_cost_hint(&text), comment_cost_hint(&twin), "{text}");
            }
        }
        assert_eq!(
            QueryCostEstimator::new().cost("/* Привет, мир */ SELECT 1", CostHints::RaiseOnly),
            1
        );
    }

    /// A `cost=0` hint can never make a statement cheaper: ignored by
    /// default, and under `raise_only` only a hint above the estimate
    /// counts.
    #[test]
    fn a_cost_zero_hint_is_ignored() {
        let estimator = QueryCostEstimator::new();
        for sql in [
            "/*helios:cost=0*/ DELETE FROM t",
            "/*cost=0*/ DELETE FROM t",
        ] {
            assert_eq!(estimator.cost(sql, CostHints::Ignore), 15);
            assert_eq!(estimator.cost(sql, CostHints::RaiseOnly), 15);
            assert_eq!(estimator.estimate_cost_with_hint(sql), 15);
        }
        for raise in ["/*helios:cost=100*/ SELECT 1", "/*cost=100*/ SELECT 1"] {
            assert_eq!(estimator.cost(raise, CostHints::Ignore), 1);
            assert_eq!(estimator.cost(raise, CostHints::RaiseOnly), 100);
        }
    }

    #[test]
    fn test_custom_weights() {
        let estimator = QueryCostEstimator::new().with_operation_cost_u32(OperationType::Select, 5);
        assert_eq!(estimator.operation_cost_u32(OperationType::Select), 5);
        assert_eq!(
            estimator.estimate_cost("SELECT id FROM users WHERE id = 1"),
            5
        );
        let weights = CostWeights {
            full_scan_multiplier: 2,
            expensive_clause: 10,
            ..CostWeights::default()
        };
        let estimator = QueryCostEstimator::with_weights(weights.clone());
        assert_eq!(estimator.weights(), &weights);
        assert_eq!(estimator.estimate_cost("SELECT * FROM t ORDER BY a"), 22);
    }

    #[test]
    fn test_minimum_cost() {
        let estimator =
            QueryCostEstimator::new().with_operation_cost_u32(OperationType::TransactionControl, 0);
        assert_eq!(estimator.estimate_cost("BEGIN"), 1);
        assert_eq!(estimator.estimate_cost(""), 1);
    }

    #[test]
    #[allow(deprecated)]
    fn legacy_deprecated_methods_remain_compatible() {
        let mut estimator = QueryCostEstimator::new()
            .with_base_cost(2)
            .with_operation_cost(OperationType::Select, 3.0)
            .with_pattern_cost("EXPENSIVE_TABLE", 20)
            .with_full_scan_detection(false);
        assert_eq!(estimator.base_cost(), 2);
        assert!(
            (estimator.get_operation_multiplier(OperationType::Select) - 3.0).abs() < f32::EPSILON
        );
        assert_eq!(estimator.estimate_cost("SELECT * FROM users"), 6);
        assert_eq!(
            estimator.estimate_cost("SELECT * FROM EXPENSIVE_TABLE WHERE id = 1"),
            26
        );
        estimator.set_base_cost(1);
        assert_eq!(estimator.base_cost(), 1);
    }
}
