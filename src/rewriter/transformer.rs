//! Transformation Engine
//!
//! Applies transformations to SQL queries.

use super::contains_ascii_ci;
use super::rules::Transformation;
use crate::sql_lex::{Piece, Pieces};
use once_cell::sync::Lazy;
use regex::Regex;

static SELECT_STAR_RE: Lazy<Regex> = Lazy::new(|| {
    Regex::new(r"(?i)SELECT\s+(\*|DISTINCT\s+\*|ALL\s+\*)").expect("valid SELECT * regex")
});

fn is_word_char(c: char) -> bool {
    c.is_alphanumeric() || c == '_'
}

/// Transformation engine
pub struct TransformationEngine {
    /// Custom transformation functions
    custom_functions: std::collections::HashMap<String, Box<dyn CustomTransform>>,
}

impl TransformationEngine {
    /// Create a new transformation engine
    pub fn new() -> Self {
        Self {
            custom_functions: std::collections::HashMap::new(),
        }
    }

    /// Register a custom transformation function
    pub fn register_custom(&mut self, name: String, transform: Box<dyn CustomTransform>) {
        self.custom_functions.insert(name, transform);
    }

    /// Apply a transformation to a query
    pub fn apply(
        &self,
        query: &str,
        transformation: &Transformation,
    ) -> Result<String, TransformError> {
        match transformation {
            Transformation::NoOp => Ok(query.to_string()),

            Transformation::Replace(replacement) => Ok(replacement.clone()),

            Transformation::AddIndexHint { table, index } => {
                self.add_index_hint(query, table, index)
            }

            Transformation::ExpandSelectStar { columns } => self.expand_select_star(query, columns),

            Transformation::AddLimit(limit) => self.add_limit(query, *limit),

            Transformation::AddWhereClause(condition)
            | Transformation::AppendWhereAnd(condition) => self.add_condition(query, condition),

            Transformation::ReplaceTable { from, to } => self.replace_table(query, from, to),

            Transformation::AddOrderBy { column, descending } => {
                self.add_order_by(query, column, *descending)
            }

            Transformation::AddHint(hint) => Ok(format!("/*{}*/ {}", hint, query)),

            Transformation::AddBranchHint(branch) => {
                Ok(format!("/*helios:branch={}*/ {}", branch, query))
            }

            Transformation::AddTimeout(duration) => {
                let ms = duration.as_millis();
                Ok(format!("/*helios:timeout={}ms*/ {}", ms, query))
            }

            Transformation::Custom(name) => {
                if let Some(transform) = self.custom_functions.get(name) {
                    transform.transform(query)
                } else {
                    Err(TransformError::UnknownCustomFunction(name.clone()))
                }
            }

            Transformation::Chain(transformations) => {
                let mut result = query.to_string();
                for t in transformations {
                    result = self.apply(&result, t)?;
                }
                Ok(result)
            }
        }
    }

    /// The text a clause is added to (`query` without final semicolons and the
    /// space around it), and that text in ASCII upper case: every byte offset
    /// found in one is valid in the other, whatever characters it holds.
    fn trimmed_and_upper(query: &str) -> (&str, String) {
        let trimmed = query.trim_end_matches(';').trim();
        (trimmed, trimmed.to_ascii_uppercase())
    }

    /// Add index hint to query
    fn add_index_hint(
        &self,
        query: &str,
        table: &str,
        index: &str,
    ) -> Result<String, TransformError> {
        // PostgreSQL style: /*+ IndexScan(table index) */
        // Insert after SELECT keyword
        let upper = query.to_ascii_uppercase();

        if let Some(pos) = upper.find("SELECT") {
            let insert_pos = pos + 6;
            let hint = format!(" /*+ IndexScan({} {}) */", table, index);

            let mut result = query.to_string();
            result.insert_str(insert_pos, &hint);
            Ok(result)
        } else {
            // For non-SELECT queries, prepend the hint
            Ok(format!("/*+ IndexScan({} {}) */ {}", table, index, query))
        }
    }

    /// Expand SELECT * to column list
    fn expand_select_star(
        &self,
        query: &str,
        columns: &[String],
    ) -> Result<String, TransformError> {
        if let Some(caps) = SELECT_STAR_RE.find(query) {
            let matched = caps.as_str();
            let is_distinct = contains_ascii_ci(matched, b"DISTINCT");
            let is_all = contains_ascii_ci(matched, b"ALL");

            let column_list = columns.join(", ");
            let replacement = if is_distinct {
                format!("SELECT DISTINCT {}", column_list)
            } else if is_all {
                format!("SELECT ALL {}", column_list)
            } else {
                format!("SELECT {}", column_list)
            };

            Ok(SELECT_STAR_RE
                .replace(query, replacement.as_str())
                .to_string())
        } else {
            // No SELECT * found, return unchanged
            Ok(query.to_string())
        }
    }

    /// Add LIMIT clause
    fn add_limit(&self, query: &str, limit: u32) -> Result<String, TransformError> {
        let (trimmed, upper) = Self::trimmed_and_upper(query);

        // Don't add if LIMIT already exists
        if upper.contains(" LIMIT ") {
            return Ok(query.to_string());
        }

        // Add LIMIT before potential FOR UPDATE/SHARE clause
        if upper.contains(" FOR ") {
            let for_pos = upper.rfind(" FOR ").unwrap();
            let (before_for, after_for) = trimmed.split_at(for_pos);
            Ok(format!("{} LIMIT {}{};", before_for, limit, after_for))
        } else {
            Ok(format!("{} LIMIT {};", trimmed, limit))
        }
    }

    /// Restrict the rows a statement reads or changes by `condition`, besides
    /// what it asks for itself.
    fn add_condition(&self, query: &str, condition: &str) -> Result<String, TransformError> {
        let sql = query.trim_end_matches(';').trim();
        let places = Place::all(sql);
        if places.is_empty() {
            return Ok(query.to_string());
        }
        let (mut out, mut from) = (String::with_capacity(sql.len() + condition.len()), 0);
        for place in places {
            let (at, added) = match place {
                // `a OR b` binds weaker than the AND: without its parentheses
                // only the last alternative would be restricted.
                Place::Condition(start, end) => {
                    out.push_str(&sql[from..start]);
                    from = end;
                    let own = sql[start..end].trim_start();
                    (end, format!(" ({own}) AND ({condition})"))
                }
                Place::Missing(at) => (at, format!(" WHERE {condition}")),
            };
            out.push_str(&sql[from..at]);
            out.push_str(&added);
            from = at;
        }
        out.push_str(&sql[from..]);
        out.push(';');
        Ok(out)
    }

    /// Replace table name using word-boundary matching without compiling a regex per call.
    fn replace_table(&self, query: &str, from: &str, to: &str) -> Result<String, TransformError> {
        if !from.is_empty()
            && from.chars().next().is_some_and(is_word_char)
            && from.chars().next_back().is_some_and(is_word_char)
        {
            let mut out: Option<String> = None;
            let mut cursor = 0;
            let mut search = 0;
            while let Some(rel) = query[search..].find(from) {
                let start = search + rel;
                let end = start + from.len();
                let left_ok = !query[..start].chars().next_back().is_some_and(is_word_char);
                let right_ok = !query[end..].chars().next().is_some_and(is_word_char);
                if left_ok && right_ok {
                    let buf = out.get_or_insert_with(|| String::with_capacity(query.len()));
                    buf.push_str(&query[cursor..start]);
                    buf.push_str(to);
                    cursor = end;
                    search = end;
                } else {
                    search = start + from.chars().next().map_or(1, char::len_utf8);
                }
            }
            return match out {
                Some(mut buf) => {
                    buf.push_str(&query[cursor..]);
                    Ok(buf)
                }
                None => Ok(query.to_string()),
            };
        }
        // Fallback for non-word-bounded patterns.
        let pattern = format!(r"\b{}\b", regex::escape(from));
        let re = Regex::new(&pattern).map_err(|e| TransformError::RegexError(e.to_string()))?;
        Ok(re.replace_all(query, to).to_string())
    }

    /// Add ORDER BY clause
    fn add_order_by(
        &self,
        query: &str,
        column: &str,
        descending: bool,
    ) -> Result<String, TransformError> {
        let (trimmed, upper) = Self::trimmed_and_upper(query);

        // Don't add if ORDER BY already exists
        if upper.contains(" ORDER BY ") {
            return Ok(query.to_string());
        }

        let direction = if descending { "DESC" } else { "ASC" };

        // Find position to insert (before LIMIT, OFFSET, FOR)
        let insert_keywords = [" LIMIT ", " OFFSET ", " FOR "];
        let mut insert_pos = trimmed.len();

        for keyword in &insert_keywords {
            if let Some(pos) = upper.find(keyword) {
                if pos < insert_pos {
                    insert_pos = pos;
                }
            }
        }

        let (before, after) = trimmed.split_at(insert_pos);
        Ok(format!(
            "{} ORDER BY {} {}{};",
            before, column, direction, after
        ))
    }
}

impl Default for TransformationEngine {
    fn default() -> Self {
        Self::new()
    }
}

/// Custom transformation trait
pub trait CustomTransform: Send + Sync {
    /// Transform the query
    fn transform(&self, query: &str) -> Result<String, TransformError>;
}

/// Where a condition belongs in a statement.
enum Place {
    /// Around the condition that stands in this byte range.
    Condition(usize, usize),
    /// No WHERE stands there: the offset where one goes.
    Missing(usize),
}

impl Place {
    /// The places of `sql`, by its own clauses: not those of a sub-select, nor
    /// words in a literal or a comment. Of a set operation the last SELECT
    /// counts. An upsert has one for the rows it changes, besides that of its
    /// SELECT; an INSERT that reads and changes no rows has none.
    fn all(sql: &str) -> Vec<Self> {
        let mut places = Vec::new();
        // Behind WHERE; behind what it holds; behind the last token.
        let (mut start, mut stop, mut end) = (None, None, 0);
        // The word before, and the end of what stands before that.
        let mut last = ("", 0);
        let (mut inserts, mut values, mut selects) = (false, false, false);
        let (mut reads, mut updates, mut depth) = (false, false, 0usize);
        let place = |start: Option<usize>, stop: Option<usize>, end| match start {
            Some(start) => Self::Condition(start, stop.unwrap_or(end)),
            None => Self::Missing(stop.unwrap_or(end)),
        };
        for (at, piece) in Pieces::new(sql) {
            let (text, word) = match piece {
                Piece::Space(_) | Piece::Comment(_) => continue,
                Piece::Text(text) => (text, text),
                Piece::Ident(text)
                | Piece::Str(text)
                | Piece::Number(text)
                | Piece::Dollar(text, _) => (text, ""),
                // Backends may read the rest differently: its clauses are
                // looked for as plain text.
                Piece::Rest(rest) => {
                    let upper = rest.to_ascii_uppercase();
                    let upserts = upper.contains(" DO UPDATE ");
                    reads |= upserts || upper.contains(" FROM ");
                    values &= !upserts;
                    let mut from = 0;
                    if let (None, None, Some(found)) = (start, stop, upper.find(" WHERE ")) {
                        from = found + " WHERE ".len();
                        start = Some(at + from);
                    }
                    let clauses = [
                        " GROUP BY",
                        " ORDER BY",
                        " LIMIT ",
                        " OFFSET ",
                        " FOR ",
                        " RETURNING ",
                    ];
                    let next = clauses.iter().filter_map(|c| upper[from..].find(c)).min();
                    stop = stop.or(next.map(|found| at + from + found));
                    end = sql.len();
                    break;
                }
            };
            let after = |first: &str| last.0.eq_ignore_ascii_case(first);
            // `t.limit` and `AS limit` name a column.
            let named = last.0 == "." || (after("AS") && !word.eq_ignore_ascii_case("SELECT"));
            let is = |other: &str| !named && word.eq_ignore_ascii_case(other);
            reads |= is("FROM");
            match text {
                "(" => depth += 1,
                ")" => depth = depth.saturating_sub(1),
                _ if depth > 0 => {}
                _ if is("INSERT") => inserts = true,
                _ if is("VALUES") => values |= inserts && !selects,
                _ if is("SELECT") => {
                    selects = true;
                    (start, stop) = (None, None);
                }
                _ if inserts && is("UPDATE") && after("DO") => {
                    if reads && !values {
                        places.push(place(start, stop, end));
                    }
                    updates = true;
                    (start, stop) = (None, None);
                }
                _ if stop.is_some() => {}
                _ if is("WHERE") => start = Some(at + text.len()),
                _ => {
                    if (is("BY") && (after("GROUP") || after("ORDER")))
                        || (is("CONFLICT") && after("ON"))
                    {
                        stop = Some(last.1);
                    } else if NEXT_CLAUSE.iter().any(|clause| is(clause)) {
                        stop = Some(end);
                    }
                }
            }
            last = (word, end);
            end = at + text.len();
        }
        if updates || !inserts || (reads && !values) {
            places.push(place(start, stop, end));
        }
        places
    }
}

/// What can follow a statement's WHERE, besides GROUP BY, ORDER BY and ON
/// CONFLICT.
const NEXT_CLAUSE: [&str; 10] = [
    "HAVING",
    "WINDOW",
    "UNION",
    "INTERSECT",
    "EXCEPT",
    "LIMIT",
    "OFFSET",
    "FETCH",
    "FOR",
    "RETURNING",
];

/// Transform error
#[derive(Debug, Clone)]
pub enum TransformError {
    /// Regex error
    RegexError(String),

    /// Parse error
    ParseError(String),

    /// Unknown custom function
    UnknownCustomFunction(String),

    /// Transformation not applicable
    NotApplicable(String),
}

impl std::fmt::Display for TransformError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::RegexError(msg) => write!(f, "Regex error: {}", msg),
            Self::ParseError(msg) => write!(f, "Parse error: {}", msg),
            Self::UnknownCustomFunction(name) => write!(f, "Unknown custom function: {}", name),
            Self::NotApplicable(msg) => write!(f, "Not applicable: {}", msg),
        }
    }
}

impl std::error::Error for TransformError {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_add_limit() {
        let engine = TransformationEngine::new();

        let result = engine.add_limit("SELECT * FROM users", 100).unwrap();
        assert!(result.contains("LIMIT 100"));

        // Should not add duplicate LIMIT
        let result2 = engine
            .add_limit("SELECT * FROM users LIMIT 50", 100)
            .unwrap();
        assert!(result2.contains("LIMIT 50"));
        assert!(!result2.contains("LIMIT 100"));
    }

    /// A condition is added to the statement's own WHERE, where one stands or
    /// belongs, and restricts every alternative the statement has.
    #[test]
    fn a_condition_restricts_the_whole_statement() {
        let engine = TransformationEngine::new();
        for (sql, expected) in [
            ("SELECT * FROM t", "SELECT * FROM t WHERE <c>;"),
            (
                "SELECT * FROM t WHERE id = 1;",
                "SELECT * FROM t WHERE (id = 1) AND (<c>);",
            ),
            (
                "SELECT * FROM t WHERE a = 1 OR b = 2 ORDER BY a",
                "SELECT * FROM t WHERE (a = 1 OR b = 2) AND (<c>) ORDER BY a;",
            ),
            (
                "select *\nfrom t\nwhere a = 1\norder by a",
                "select *\nfrom t\nwhere (a = 1) AND (<c>)\norder by a;",
            ),
            (
                "SELECT a, count(*) FROM t\nGROUP BY a HAVING count(*) > 1",
                "SELECT a, count(*) FROM t WHERE <c>\nGROUP BY a HAVING count(*) > 1;",
            ),
            // Not the WHERE of a sub-select, a literal or a comment.
            (
                "SELECT * FROM (SELECT * FROM t WHERE a = 1) s WHERE b = 2 LIMIT 3",
                "SELECT * FROM (SELECT * FROM t WHERE a = 1) s WHERE (b = 2) AND (<c>) LIMIT 3;",
            ),
            (
                "SELECT * FROM t JOIN (SELECT 1 WHERE true) s ON true",
                "SELECT * FROM t JOIN (SELECT 1 WHERE true) s ON true WHERE <c>;",
            ),
            (
                "SELECT ' WHERE ' FROM t /* WHERE */ WHERE a = ' ORDER BY ' -- all",
                "SELECT ' WHERE ' FROM t /* WHERE */ WHERE (a = ' ORDER BY ') AND (<c>) -- all;",
            ),
            (
                "SELECT 1 FROM a WHERE x = 1 UNION SELECT 1 FROM t WHERE y = 2 OR z = 3",
                "SELECT 1 FROM a WHERE x = 1 UNION SELECT 1 FROM t WHERE (y = 2 OR z = 3) AND (<c>);",
            ),
            (
                "DECLARE c CURSOR FOR SELECT * FROM t WHERE a = 1 FOR UPDATE",
                "DECLARE c CURSOR FOR SELECT * FROM t WHERE (a = 1) AND (<c>) FOR UPDATE;",
            ),
            (
                "UPDATE t SET a = 1 RETURNING a",
                "UPDATE t SET a = 1 WHERE <c> RETURNING a;",
            ),
            // A column of a clause's name.
            (
                "SELECT p.limit, a AS limit FROM p WHERE p.offset > 5 AND b = 1",
                "SELECT p.limit, a AS limit FROM p WHERE (p.offset > 5 AND b = 1) AND (<c>);",
            ),
            // The rows an upsert changes.
            (
                "INSERT INTO t VALUES (1) ON CONFLICT (id) DO UPDATE SET a = 1 RETURNING a",
                "INSERT INTO t VALUES (1) ON CONFLICT (id) DO UPDATE SET a = 1 WHERE <c> RETURNING a;",
            ),
            (
                "INSERT INTO t VALUES (1) ON CONFLICT (id) DO UPDATE SET a = 1 WHERE t.b OR t.c",
                "INSERT INTO t VALUES (1) ON CONFLICT (id) DO UPDATE SET a = 1 WHERE (t.b OR t.c) AND (<c>);",
            ),
            (
                "INSERT INTO t SELECT * FROM b WHERE x ON CONFLICT (id) DO UPDATE SET a = 1",
                "INSERT INTO t SELECT * FROM b WHERE (x) AND (<c>) ON CONFLICT (id) DO UPDATE SET a = 1 WHERE <c>;",
            ),
            (
                "INSERT INTO t VALUES (extract(year FROM now())) ON CONFLICT DO NOTHING",
                "INSERT INTO t VALUES (extract(year FROM now())) ON CONFLICT DO NOTHING",
            ),
            // The backend refuses it rather than read every row.
            (
                "INSERT INTO a (SELECT * FROM b)",
                "INSERT INTO a (SELECT * FROM b) WHERE <c>;",
            ),
            (
                "DELETE FROM t WHERE a = 1 RETURNING a",
                "DELETE FROM t WHERE (a = 1) AND (<c>) RETURNING a;",
            ),
            (
                "INSERT INTO t SELECT * FROM u ON CONFLICT (a) DO UPDATE SET b = 1 WHERE t.b = 2",
                "INSERT INTO t SELECT * FROM u WHERE <c> ON CONFLICT (a) DO UPDATE SET b = 1 WHERE (t.b = 2) AND (<c>);",
            ),
            // No row is read.
            (
                "INSERT INTO t VALUES (1) RETURNING a",
                "INSERT INTO t VALUES (1) RETURNING a",
            ),
            // Text backends read differently.
            (
                "SELECT * FROM t WHERE a = E'\\'' OR b = 2 ORDER BY a",
                "SELECT * FROM t WHERE (a = E'\\'' OR b = 2) AND (<c>) ORDER BY a;",
            ),
        ] {
            for rule in [
                Transformation::AddWhereClause("<c>".into()),
                Transformation::AppendWhereAnd("<c>".into()),
            ] {
                assert_eq!(engine.apply(sql, &rule).unwrap(), expected);
            }
        }
    }

    /// A clause goes where it belongs whatever stands before it: characters
    /// whose upper case has another length, or space around the statement.
    #[test]
    fn clauses_are_placed_by_the_offsets_of_the_statement() {
        let engine = TransformationEngine::new();
        let steps = [
            Transformation::AddLimit(5),
            Transformation::AddWhereClause("a = 1".to_string()),
            Transformation::AppendWhereAnd("a = 1".to_string()),
            Transformation::AddOrderBy {
                column: "a".to_string(),
                descending: false,
            },
            Transformation::AddIndexHint {
                table: "t".to_string(),
                index: "i".to_string(),
            },
        ];
        for sql in [
            "/* # */ SELECT '#' FROM t FOR UPDATE",
            "SELECT # FROM t WHERE # = 2 FOR UPDATE;",
        ] {
            for step in &steps {
                let plain = engine.apply(sql, step).unwrap();
                for wide in ["é", "ŉ", "ﬁ", "ı", "表", "🦀"] {
                    let got = engine.apply(&sql.replace('#', wide), step).unwrap();
                    assert_eq!(got, plain.replace('#', wide), "{step:?}");
                }
            }
        }
        assert_eq!(
            engine.add_limit("   SELECT 1 FOR UPDATE", 5).unwrap(),
            "SELECT 1 LIMIT 5 FOR UPDATE;"
        );
    }

    #[test]
    fn test_replace_table() {
        let engine = TransformationEngine::new();

        let result = engine
            .replace_table("SELECT * FROM old_users", "old_users", "users_v2")
            .unwrap();
        assert!(result.contains("users_v2"));
        assert!(!result.contains("old_users"));

        // Must respect word boundaries (must not rewrite prefix/suffix substrings).
        let boundary = engine
            .replace_table(
                "SELECT * FROM old_users_bak JOIN old_users ON old_users.id = old_users_bak.id",
                "old_users",
                "users_v2",
            )
            .unwrap();
        assert_eq!(
            boundary,
            "SELECT * FROM old_users_bak JOIN users_v2 ON users_v2.id = old_users_bak.id"
        );
    }

    #[test]
    fn test_expand_select_star() {
        let engine = TransformationEngine::new();

        let result = engine
            .expand_select_star(
                "SELECT * FROM users",
                &["id".to_string(), "name".to_string(), "email".to_string()],
            )
            .unwrap();

        assert!(result.contains("id, name, email"));
        assert!(!result.contains("*"));
    }

    #[test]
    fn test_expand_select_distinct_star() {
        let engine = TransformationEngine::new();

        let result = engine
            .expand_select_star(
                "SELECT DISTINCT * FROM users",
                &["id".to_string(), "name".to_string()],
            )
            .unwrap();

        assert!(result.contains("SELECT DISTINCT id, name"));
    }

    #[test]
    fn test_add_index_hint() {
        let engine = TransformationEngine::new();

        let result = engine
            .add_index_hint("SELECT * FROM users WHERE id = 1", "users", "idx_users_id")
            .unwrap();
        assert!(result.contains("IndexScan(users idx_users_id)"));
    }

    #[test]
    fn test_add_order_by() {
        let engine = TransformationEngine::new();

        let result = engine
            .add_order_by("SELECT * FROM users", "created_at", true)
            .unwrap();
        assert!(result.contains("ORDER BY created_at DESC"));
    }

    #[test]
    fn test_add_hint() {
        let engine = TransformationEngine::new();

        let result = engine
            .apply(
                "SELECT * FROM users",
                &Transformation::AddHint("parallel=4".to_string()),
            )
            .unwrap();
        assert!(result.contains("/*parallel=4*/"));
    }

    #[test]
    fn test_add_branch_hint() {
        let engine = TransformationEngine::new();

        let result = engine
            .apply(
                "SELECT * FROM analytics",
                &Transformation::AddBranchHint("analytics".to_string()),
            )
            .unwrap();
        assert!(result.contains("/*helios:branch=analytics*/"));
    }

    #[test]
    fn test_chain_transformations() {
        let engine = TransformationEngine::new();

        let result = engine
            .apply(
                "SELECT * FROM users",
                &Transformation::Chain(vec![
                    Transformation::AddLimit(100),
                    Transformation::AddOrderBy {
                        column: "id".to_string(),
                        descending: false,
                    },
                ]),
            )
            .unwrap();

        assert!(result.contains("LIMIT 100"));
        assert!(result.contains("ORDER BY id ASC"));
    }
}
