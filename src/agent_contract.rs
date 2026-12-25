//! Per-agent SQL contracts + a contract validator with machine-readable
//! repair hints.
//!
//! An agent contract is a scoped grant: which SQL verbs and tables an agent
//! may touch, which predicates a query must carry (e.g. a tenant filter), and
//! whether reads must be bounded by a LIMIT. Queries are validated against
//! the contract BEFORE execution; a violation is returned as a structured
//! [`Violation`] — a violation class, the offending fragment, and a suggested
//! rewrite — so an LLM agent can read it and self-correct in one round trip
//! instead of flailing against an opaque error.
//!
//! Validation is intentionally a lightweight static inspection (verb +
//! table + predicate + LIMIT detection), the same altitude as a pg_hba /
//! pgcat-style guard; it is a policy gate, not a full SQL parser. It reads the
//! statement with the shared lexer, so comments, quoted names and literals are
//! what they are for the server. A statement whose tables it cannot tell is
//! refused when the contract names tables. Tables that a view or a function
//! reads are not visible in the text: grant the backend role accordingly.

use serde::{Deserialize, Serialize};

use crate::protocol::{contains_ci, skip_leading_comments, starts_with_ci};
use crate::sql_lex::{Piece, Pieces};

/// A predicate an agent's queries must carry when they touch `table`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PredicateRule {
    pub table: String,
    /// Column that must appear in the query's WHERE clause.
    pub column: String,
}

/// A scoped grant for one agent identity.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AgentContract {
    /// Identifier matched against the connecting agent.
    pub id: String,
    /// Reject write/DDL statements.
    #[serde(default = "default_true")]
    pub read_only: bool,
    /// If set, only these SQL verbs are allowed (upper-case, e.g. "SELECT").
    #[serde(default)]
    pub allowed_verbs: Option<Vec<String>>,
    /// If set, only these tables may be referenced. An entry is a table name,
    /// which stands for that table in every schema, or `schema.table`, which
    /// only a reference with that schema matches.
    #[serde(default)]
    pub allowed_tables: Option<Vec<String>>,
    /// Tables that may never be referenced (takes precedence over allow). An
    /// entry is a table name (in every schema) or `schema.table`, which also
    /// refuses a reference without a schema.
    #[serde(default)]
    pub denied_tables: Vec<String>,
    /// Predicates that must be present when the named table is touched.
    #[serde(default)]
    pub require_predicate_on: Vec<PredicateRule>,
    /// Require a LIMIT on SELECTs.
    #[serde(default)]
    pub require_limit: bool,
    /// Suggested/enforced row cap (used in repair hints and to back
    /// `require_limit`).
    #[serde(default)]
    pub max_rows: Option<u64>,
    /// Permit `[mcp]` branch sandbox tools (`branch_create`, `branch_list`,
    /// `branch_switch`, `branch_drop`) when `[mcp] branch_tools_enabled = true`.
    /// Default `false`.
    #[serde(default)]
    pub allow_branch_tools: bool,
}

impl Default for AgentContract {
    fn default() -> Self {
        Self {
            id: String::new(),
            read_only: true,
            allowed_verbs: None,
            allowed_tables: None,
            denied_tables: Vec::new(),
            require_predicate_on: Vec::new(),
            require_limit: false,
            max_rows: None,
            allow_branch_tools: false,
        }
    }
}

fn default_true() -> bool {
    true
}

/// A contract violation, serialized to the agent as a machine-readable hint.
#[derive(Debug, Clone, Serialize)]
pub struct Violation {
    /// Stable class, e.g. "write_forbidden", "table_forbidden",
    /// "table_unresolved", "missing_predicate", "missing_limit",
    /// "verb_forbidden".
    pub violation: String,
    /// Human/agent-readable explanation.
    pub detail: String,
    /// The offending input (the SQL).
    pub offending: String,
    /// A concrete corrected statement the agent can retry, when one can be
    /// synthesised.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub suggested_rewrite: Option<String>,
}

impl Violation {
    pub fn to_json(&self) -> String {
        serde_json::to_string(self).unwrap_or_else(|_| self.detail.clone())
    }
}

/// One token of a statement, comments and whitespace left out.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Token<'a> {
    /// An unquoted word.
    Word(&'a str),
    /// A quoted name, without its quotes.
    Quoted(&'a str),
    /// The text of a string literal, quotes included.
    Literal(&'a str),
    /// Punctuation, an operator character, a number or a parameter.
    Other(&'a str),
}

impl<'a> Token<'a> {
    fn is(&self, word: &str) -> bool {
        match self {
            Token::Word(text) | Token::Other(text) => text.eq_ignore_ascii_case(word),
            _ => false,
        }
    }

    fn is_any(&self, words: &[&str]) -> bool {
        words.iter().any(|word| self.is(word))
    }

    /// The name as the server stores it.
    fn name(&self) -> Option<String> {
        match self {
            Token::Word(text) => Some(text.to_ascii_lowercase()),
            Token::Quoted(text) => Some(text.replace("\"\"", "\"")),
            _ => None,
        }
    }
}

/// The tokens of `sql`, and whether they are all of it: `false` when the text
/// goes on in a way the backends may read differently, or is not closed.
fn tokens_of(sql: &str) -> (Vec<Token<'_>>, bool) {
    let mut tokens = Vec::new();
    for (_, piece) in Pieces::new(sql) {
        tokens.push(match piece {
            Piece::Space(_) | Piece::Comment(_) => continue,
            Piece::Rest(_) => return (tokens, false),
            Piece::Ident(text) => Token::Quoted(&text[1..text.len() - 1]),
            Piece::Str(text) | Piece::Dollar(text, _) => Token::Literal(text),
            Piece::Number(text) => Token::Other(text),
            // `1FROM t` is two words for PostgreSQL before 15 and an error
            // after.
            Piece::Text(text) if number_runs_into_word(text) => return (tokens, false),
            Piece::Text(text) => match text.bytes().next() {
                Some(c) if crate::replay_sql::ident_start(c) => Token::Word(text),
                _ => Token::Other(text),
            },
        });
    }
    (tokens, true)
}

/// Whether `text` is a number with a word right behind it. `0x1F`, `0o17` and
/// `0b1` are numbers.
fn number_runs_into_word(text: &str) -> bool {
    let bytes = text.as_bytes();
    let digit = |at: usize| bytes.get(at).is_some_and(u8::is_ascii_digit);
    let radix = digit(0)
        && matches!(bytes.get(1), Some(b'x' | b'X' | b'o' | b'O' | b'b' | b'B'))
        && bytes[2..]
            .iter()
            .all(|c| c.is_ascii_hexdigit() || *c == b'_');
    (digit(0) || bytes.first() == Some(&b'.') && digit(1)) && !radix
}

/// Extract the leading SQL verb (upper-case), e.g. "SELECT", past comments
/// and opening parentheses.
fn verb_of(sql: &str) -> String {
    let mut rest = skip_leading_comments(sql);
    while let Some(inner) = rest.strip_prefix('(') {
        rest = skip_leading_comments(inner);
    }
    rest.split(|c: char| !(c.is_alphanumeric() || c == '_' || c == '$'))
        .next()
        .unwrap_or("")
        .to_ascii_uppercase()
}

/// The statement that the text after an `EXPLAIN` explains, and whether its
/// options ask to run it: `ANALYZE` is named among them. An option list that
/// cannot be read to its end counts as such, with an empty statement.
pub(crate) fn explained_statement(sql: &str) -> (&str, bool) {
    /// What a query in parentheses starts with. Any other word there is an
    /// option: servers and their extensions add new ones.
    const QUERIES: [&str; 4] = ["SELECT", "WITH", "VALUES", "TABLE"];
    let word_end = |s: &str| {
        s.find(|c: char| !(c.is_alphanumeric() || c == '_'))
            .unwrap_or(s.len())
    };
    let runs =
        |word: &str| word.eq_ignore_ascii_case("ANALYZE") || word.eq_ignore_ascii_case("ANALYSE");
    let mut rest = skip_leading_comments(sql);
    if let Some(list) = rest.strip_prefix('(') {
        let list = skip_leading_comments(list);
        let first = &list[..word_end(list)];
        if list.starts_with('(') || QUERIES.iter().any(|q| q.eq_ignore_ascii_case(first)) {
            return (rest, false); // `EXPLAIN (SELECT …)`
        }
        let mut analyzed = false;
        for (at, piece) in Pieces::new(list) {
            match piece {
                Piece::Text(")") => return (skip_leading_comments(&list[at + 1..]), analyzed),
                Piece::Text(word) => analyzed |= runs(word),
                // `"analyze"` is the option too, and can be spelt with escapes.
                Piece::Ident(_) => analyzed = true,
                _ => {}
            }
        }
        return ("", true);
    }
    let mut analyzed = false;
    loop {
        let word = &rest[..word_end(rest)];
        if runs(word) {
            analyzed = true;
        } else if !word.eq_ignore_ascii_case("VERBOSE") {
            return (rest, analyzed);
        }
        rest = skip_leading_comments(&rest[word.len()..]);
    }
}

/// The statement `sql` runs besides itself: what an `EXPLAIN ANALYZE` runs.
pub(crate) fn analyzed_statement(sql: &str) -> Option<&str> {
    let sql = skip_leading_comments(sql);
    if verb_of(sql) != "EXPLAIN" || sql.starts_with('(') {
        return None;
    }
    let (inner, analyzed) = explained_statement(&sql["EXPLAIN".len()..]);
    analyzed.then_some(inner)
}

/// Whether `sql` ends, opens or leaves a transaction, which a read-only
/// statement has no use for. A plain `PREPARE name AS …` does not.
pub(crate) fn controls_transaction(sql: &str) -> bool {
    match verb_of(sql).as_str() {
        "BEGIN" | "START" | "COMMIT" | "END" | "ROLLBACK" | "ABORT" | "SAVEPOINT" | "RELEASE" => {
            true
        }
        "PREPARE" => tokens_of(sql).0.get(1).is_some_and(|t| t.is("TRANSACTION")),
        _ => false,
    }
}

/// A table that a statement names.
#[derive(Debug, Clone, PartialEq, Eq)]
struct TableRef {
    schema: Option<String>,
    name: String,
}

impl TableRef {
    /// Whether the entry `listed` of a deny list or of a predicate rule means
    /// this table. In doubt it does: without regard to case, and a reference
    /// without a schema may be the table of any schema.
    fn may_be(&self, listed: &str) -> bool {
        match listed.rsplit_once('.') {
            None => listed.eq_ignore_ascii_case(&self.name),
            Some((schema, name)) => {
                name.eq_ignore_ascii_case(&self.name)
                    && self
                        .schema
                        .as_ref()
                        .is_none_or(|s| s.eq_ignore_ascii_case(schema))
            }
        }
    }

    /// Whether the entry `listed` of an allow list means this table. In doubt
    /// it does not: `"Users"` is another table than `users`.
    fn is_allowed_by(&self, listed: &str) -> bool {
        let same = |listed: &str, name: &str| {
            listed == name
                || (listed.eq_ignore_ascii_case(name)
                    && !name.bytes().any(|c| c.is_ascii_uppercase()))
        };
        match listed.rsplit_once('.') {
            None => same(listed, &self.name),
            Some((schema, name)) => {
                same(name, &self.name) && self.schema.as_ref().is_some_and(|s| same(schema, s))
            }
        }
    }
}

impl std::fmt::Display for TableRef {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        if let Some(schema) = &self.schema {
            write!(f, "{schema}.")?;
        }
        f.write_str(&self.name)
    }
}

/// What a parenthesis level of a statement says about the names in it.
#[derive(Default, Clone, Copy)]
struct Level {
    /// The next name is a table.
    expect: bool,
    /// A comma here starts the next table of a list.
    list: bool,
    /// A `JOIN` came after the last `FROM`, `INTO` or list `USING`.
    joined: bool,
    /// The arguments of `extract`, `substring`, `trim` or `overlay`, whose
    /// `FROM` names no table.
    arguments: bool,
}

/// The tables `tokens` names, in order, or why they cannot be told. A name
/// defined by a `WITH` counts as a table, and so does a function in `FROM`.
///
/// Every place of a query, a DML statement, `TABLE`, `TRUNCATE`, `LOCK`,
/// `CREATE TABLE`, `ALTER TABLE` and `DROP TABLE` that takes a table is known
/// here; other statements that can name one are refused.
fn tables_in(tokens: &[Token<'_>]) -> Result<Vec<TableRef>, &'static str> {
    const ELSEWHERE: &str = "a table name was expected at one place and something else found";
    /// Words that are no table name without quotes: where one follows, the
    /// word before it was a column or a label (`SELECT 1 AS into FROM t`).
    const RESERVED: [&str; 43] = [
        "ALL",
        "AND",
        "AS",
        "ASC",
        "CASE",
        "COLLATE",
        "CROSS",
        "DESC",
        "ELSE",
        "END",
        "EXCEPT",
        "FETCH",
        "FOR",
        "FROM",
        "FULL",
        "GROUP",
        "HAVING",
        "ILIKE",
        "IN",
        "INNER",
        "INTERSECT",
        "INTO",
        "IS",
        "ISNULL",
        "JOIN",
        "LEFT",
        "LIKE",
        "LIMIT",
        "NATURAL",
        "NOT",
        "NOTNULL",
        "OFFSET",
        "ON",
        "OR",
        "ORDER",
        "RETURNING",
        "RIGHT",
        "THEN",
        "UNION",
        "USING",
        "WHEN",
        "WHERE",
        "WINDOW",
    ];
    const NO_TABLES: [&str; 13] = [
        "SHOW",
        "SET",
        "RESET",
        "BEGIN",
        "START",
        "COMMIT",
        "END",
        "ROLLBACK",
        "ABORT",
        "SAVEPOINT",
        "RELEASE",
        "DISCARD",
        "USE",
    ];
    const QUERIES: [&str; 10] = [
        "SELECT", "INSERT", "UPDATE", "DELETE", "MERGE", "WITH", "VALUES", "TABLE", "TRUNCATE",
        "LOCK",
    ];
    /// Words that end a list of tables.
    const ENDS: [&str; 14] = [
        "SELECT",
        "WHERE",
        "GROUP",
        "HAVING",
        "ORDER",
        "LIMIT",
        "OFFSET",
        "FETCH",
        "FOR",
        "WINDOW",
        "UNION",
        "INTERSECT",
        "EXCEPT",
        "RETURNING",
    ];
    /// Functions that run a query or read a table named by their arguments.
    const READ_BY_NAME: [&str; 11] = [
        "query_to_xml",
        "table_to_xml",
        "schema_to_xml",
        "database_to_xml",
        "cursor_to_xml",
        "ts_stat",
        "ts_rewrite",
        "dblink",
        "crosstab",
        "connectby",
        "xpath_table",
    ];

    // The verb that counts, past `EXPLAIN` and its options.
    let mut verb_at = tokens
        .iter()
        .position(|t| !t.is("("))
        .ok_or("the statement is empty")?;
    if tokens[verb_at].is("EXPLAIN") {
        verb_at = (verb_at + 1..tokens.len())
            .find(|&i| tokens[i].is_any(&QUERIES) || tokens[i].is_any(&["CREATE", "EXECUTE"]))
            .ok_or("the explained statement is not known")?;
    }
    let verb = tokens[verb_at];
    if verb.is_any(&NO_TABLES) {
        return Ok(Vec::new());
    }
    let defines = verb.is_any(&["CREATE", "ALTER"]);
    if defines || verb.is("DROP") {
        let kind = tokens[verb_at + 1..]
            .iter()
            .find(|t| !t.is_any(&["TEMP", "TEMPORARY", "UNLOGGED", "LOCAL", "GLOBAL"]));
        if !kind.is_some_and(|t| t.is("TABLE")) {
            return Err("this kind of statement is not checked for tables");
        }
    } else if !verb.is_any(&QUERIES) {
        return Err("this kind of statement is not checked for tables");
    }
    let names_list = verb.is_any(&["DROP", "TRUNCATE", "LOCK"]);

    let mut tables = Vec::new();
    let mut stack: Vec<Level> = Vec::new();
    let mut level = Level::default();
    let mut i = 0;
    while i < tokens.len() {
        let token = tokens[i];
        let before = |n: usize| i.checked_sub(n).map(|at| tokens[at]);
        let after = |n: usize| tokens.get(i + n);
        // After a dot every word is a name.
        let dotted = before(1).is_some_and(|t| t.is("."));

        if token.is("(") {
            // `INSERT INTO trim (SELECT … FROM t)` is no call of `trim`.
            let query = after(1).is_some_and(|t| t.is_any(&["SELECT", "WITH", "TABLE", "VALUES"]));
            let arguments = !level.expect
                && !query
                && !before(2).is_some_and(|t| t.is("."))
                && before(1)
                    .is_some_and(|t| t.is_any(&["EXTRACT", "SUBSTRING", "TRIM", "OVERLAY"]));
            if let Some(Token::Word(name) | Token::Quoted(name)) = before(1) {
                if READ_BY_NAME.iter().any(|f| starts_with_ci(name, f)) {
                    return Err("a function reads tables that its arguments name");
                }
            }
            let inner = Level {
                expect: std::mem::take(&mut level.expect),
                arguments,
                ..Level::default()
            };
            stack.push(std::mem::replace(&mut level, inner));
            i += 1;
            continue;
        }
        if token.is(")") {
            if level.expect {
                return Err(ELSEWHERE);
            }
            level = stack.pop().ok_or("a parenthesis is not opened")?;
            i += 1;
            continue;
        }
        if level.expect {
            let values = token.is("VALUES") && after(1).is_some_and(|t| t.is("("));
            if token.is_any(&["SELECT", "WITH"]) || values {
                level.expect = false;
                continue; // a query in parentheses, read below
            }
            let guard = token.is("IF") && after(1).is_some_and(|t| t.is_any(&["NOT", "EXISTS"]))
                || token.is("NOT") && after(1).is_some_and(|t| t.is("EXISTS"))
                || token.is("EXISTS") && before(1).is_some_and(|t| t.is_any(&["IF", "NOT"]));
            if guard || token.is_any(&["ONLY", "LATERAL", "TABLE"]) {
                i += 1;
                continue;
            }
            if token.is_any(&RESERVED) {
                return Err(ELSEWHERE);
            }
            let mut parts = vec![token.name().ok_or(ELSEWHERE)?];
            i += 1;
            while tokens.get(i).is_some_and(|t| t.is(".")) {
                let part = tokens.get(i + 1).and_then(Token::name);
                parts.push(part.ok_or(ELSEWHERE)?);
                i += 2;
            }
            // `U&"…"` is a name written with escapes.
            if tokens.get(i).is_some_and(|t| t.is("&")) {
                return Err("a table name is written with escapes");
            }
            let name = parts.pop().unwrap_or_default();
            tables.push(TableRef {
                schema: parts.pop(),
                name,
            });
            level.expect = false;
            continue;
        }
        if dotted {
            i += 1;
            continue;
        }
        if token.is(",") {
            level.expect = level.list;
        } else if token.is("FROM") {
            let compares = before(1).is_some_and(|t| t.is("DISTINCT"))
                && before(2).is_some_and(|t| t.is_any(&["IS", "NOT"]))
                && !before(3).is_some_and(|t| t.is("."));
            if !(compares || level.arguments) {
                (level.expect, level.list, level.joined) = (true, true, false);
            }
        } else if token.is("JOIN") {
            (level.expect, level.joined) = (true, true);
        } else if token.is("INTO") {
            (level.expect, level.list, level.joined) = (true, false, false);
        } else if token.is("USING") {
            // `DELETE … USING a, b` and `MERGE … USING a`, not the columns of
            // `JOIN … USING (a, b)`.
            if !level.joined {
                let merges = !level.list;
                (level.expect, level.list) = (true, !merges);
            }
        } else if token.is("UPDATE") {
            // The statement, not `FOR UPDATE`, `DO UPDATE` or `THEN UPDATE`.
            let locks_or_acts =
                before(1).is_some_and(|t| t.is_any(&["FOR", "KEY", "DO", "THEN", "ON", "AS"]));
            // A column `update` has no table name behind it.
            let named = after(1)
                .is_some_and(|t| t.is("ONLY") || (t.name().is_some() && !t.is_any(&RESERVED)));
            let begins = i == verb_at || before(1).is_none_or(|t| t.is_any(&["(", ")"]));
            if named && !locks_or_acts {
                if !begins {
                    return Err(ELSEWHERE);
                }
                (level.expect, level.list) = (true, false);
            }
        } else if token.is("SET") && before(1).is_some_and(|t| t.is("UPDATE")) {
            level.list = false;
        } else if token.is("TABLE") || (i == verb_at && token.is_any(&["TRUNCATE", "LOCK"])) {
            (level.expect, level.list) = (true, names_list);
        } else if defines && token.is("REFERENCES") {
            level.expect = true;
        } else if defines
            && token.is_any(&["OF", "LIKE", "INHERITS", "INHERIT", "ATTACH", "DETACH"])
        {
            return Err("the definition takes over another table");
        } else if token.is_any(&ENDS)
            // `COLLATION FOR (x)`, `WITHIN GROUP (ORDER BY x)`: an expression.
            && !before(1).is_some_and(|t| t.is_any(&["COLLATION", "WITHIN"]))
        {
            level.list = false;
        }
        i += 1;
    }
    if level.expect || !stack.is_empty() {
        return Err(ELSEWHERE);
    }
    Ok(tables)
}

/// Whether a statement whose tables cannot be told may name a table of
/// `denied`: a name or a literal in it holds the name, or it runs a text.
fn may_name_denied(tokens: &[Token<'_>], denied: &[String]) -> bool {
    let runs_text = |t: &Token<'_>| t.is_any(&["DO", "EXECUTE", "CALL", "PREPARE"]);
    tokens.iter().find(|t| !t.is("(")).is_none_or(runs_text)
        || tokens.iter().any(|token| match token {
            Token::Word(text) | Token::Quoted(text) | Token::Literal(text) => {
                denied.iter().any(|d| {
                    let name = d.rsplit_once('.').map_or(d.as_str(), |(_, name)| name);
                    contains_ci(text, name)
                })
            }
            // An escape in `U&"…"` can spell any name.
            Token::Other(text) => *text == "&",
        })
}

fn is_write_verb(verb: &str) -> bool {
    matches!(
        verb,
        "INSERT"
            | "UPDATE"
            | "DELETE"
            | "CREATE"
            | "DROP"
            | "ALTER"
            | "TRUNCATE"
            | "GRANT"
            | "REVOKE"
            | "MERGE"
            | "CALL"
            | "DO"
            | "COPY"
            | "VACUUM"
            | "REINDEX"
            | "CLUSTER"
            | "LOCK"
            | "COMMENT"
            | "REFRESH"
            | "IMPORT"
            | "REASSIGN"
            | "SECURITY"
    )
}

/// Validate `sql` against `contract`. `Ok(())` admits the query; `Err`
/// carries a structured repair hint.
pub fn validate(sql: &str, contract: &AgentContract) -> Result<(), Violation> {
    let trimmed = skip_leading_comments(sql).trim();
    let verb = verb_of(trimmed);
    // An `EXPLAIN ANALYZE` also does what the explained statement does; an
    // empty verb is one that cannot be read.
    let explained = analyzed_statement(trimmed).map(verb_of);
    let has_with = verb == "WITH" || explained.as_deref() == Some("WITH");
    let analyzed = explained.filter(|inner| inner.is_empty() || is_write_verb(inner));
    let refuse = |violation: &str, detail: String| Violation {
        violation: violation.into(),
        detail,
        offending: sql.to_string(),
        suggested_rewrite: None,
    };

    // 1. read-only
    let write = std::iter::once(&verb)
        .chain(&analyzed)
        .find(|verb| is_write_verb(verb));
    if let Some(verb) = write.filter(|_| contract.read_only) {
        return Err(refuse(
            "write_forbidden",
            format!(
                "agent '{}' is read-only; '{}' statements are not permitted",
                contract.id, verb
            ),
        ));
    }

    let (tokens, complete) = tokens_of(trimmed);

    // 2. allowed verbs, those a statement with a `WITH` runs in its parts or
    // at its end included
    if let Some(ref verbs) = contract.allowed_verbs {
        let allowed = |verb: &str| verbs.iter().any(|v| v.eq_ignore_ascii_case(verb));
        // `FOR UPDATE`, `DO UPDATE`, `THEN DELETE`, `t.update`: no statement.
        const NO_STATEMENT_AFTER: [&str; 7] = [".", "FOR", "KEY", "DO", "THEN", "ON", "AS"];
        let runs = |word: &str| {
            tokens.iter().enumerate().any(|(i, token)| {
                token.is(word) && !(i > 0 && tokens[i - 1].is_any(&NO_STATEMENT_AFTER))
            }) || (!complete && contains_ci(trimmed, word))
        };
        let parts = ["INSERT", "UPDATE", "DELETE", "MERGE"]
            .into_iter()
            .filter(|word| has_with && runs(word))
            .map(str::to_string);
        let refused = std::iter::once(verb.clone())
            .chain(analyzed.clone())
            .chain(parts)
            .find(|verb| !allowed(verb));
        if let Some(verb) = refused {
            return Err(refuse(
                "verb_forbidden",
                format!(
                    "verb '{}' not in this agent's allowed set {:?}",
                    verb, verbs
                ),
            ));
        }
    }

    // The tables, when a rule of the contract is about tables.
    let mut tables = Vec::new();
    if contract.allowed_tables.is_some()
        || !contract.denied_tables.is_empty()
        || !contract.require_predicate_on.is_empty()
    {
        let found = if complete {
            tables_in(&tokens)
        } else {
            Err("the text can be read in more than one way")
        };
        match found {
            Ok(found) => tables = found,
            // Not one of the queries this contract's predicates are for, and
            // no denied table in sight.
            Err(_)
                if complete
                    && contract.allowed_tables.is_none()
                    && !is_query_verb(&verb)
                    && !may_name_denied(&tokens, &contract.denied_tables)
                    && !contract.require_predicate_on.iter().any(|rule| {
                        may_name_denied(&tokens, std::slice::from_ref(&rule.table))
                    }) => {}
            Err(reason) => {
                return Err(refuse(
                    "table_unresolved",
                    format!(
                        "the tables of this statement cannot be checked against the contract of \
                         agent '{}': {}; use one plain statement that names its tables",
                        contract.id, reason
                    ),
                ));
            }
        }
    }

    // 3. denied tables (highest precedence)
    for t in &tables {
        if contract.denied_tables.iter().any(|d| t.may_be(d)) {
            return Err(refuse(
                "table_forbidden",
                format!("table '{}' is denied to agent '{}'", t, contract.id),
            ));
        }
    }

    // 4. allowed-tables allowlist
    if let Some(ref allowed) = contract.allowed_tables {
        for t in &tables {
            if !allowed.iter().any(|a| t.is_allowed_by(a)) {
                return Err(refuse(
                    "table_not_allowed",
                    format!(
                        "table '{}' not in this agent's allowed set {:?}",
                        t, allowed
                    ),
                ));
            }
        }
    }

    // 5. required predicates per touched table
    for rule in &contract.require_predicate_on {
        if tables.iter().any(|t| t.may_be(&rule.table))
            && !mentions_predicate(&tokens, &rule.column)
        {
            let rewrite = inject_predicate(trimmed, &rule.column);
            return Err(Violation {
                violation: "missing_predicate".into(),
                detail: format!(
                    "queries on '{}' must filter by '{}'",
                    rule.table, rule.column
                ),
                offending: sql.to_string(),
                suggested_rewrite: Some(rewrite),
            });
        }
    }

    // 6. require LIMIT on SELECT
    if contract.require_limit && verb == "SELECT" && !tokens.iter().any(|t| t.is("LIMIT")) {
        let cap = contract.max_rows.unwrap_or(1000);
        return Err(Violation {
            violation: "missing_limit".into(),
            detail: format!("SELECTs must be bounded; add LIMIT {} or fewer", cap),
            offending: sql.to_string(),
            suggested_rewrite: Some(format!(
                "{} LIMIT {}",
                trimmed.trim_end_matches(';').trim_end(),
                cap
            )),
        });
    }

    Ok(())
}

/// The verbs of the statements that read or change rows.
fn is_query_verb(verb: &str) -> bool {
    matches!(
        verb,
        "SELECT"
            | "INSERT"
            | "UPDATE"
            | "DELETE"
            | "MERGE"
            | "WITH"
            | "VALUES"
            | "TABLE"
            | "EXPLAIN"
    )
}

/// Does the statement reference `column` in a WHERE-ish position? Heuristic:
/// there is a WHERE clause and the column is named after it, outside comments
/// and literals.
fn mentions_predicate(tokens: &[Token<'_>], column: &str) -> bool {
    tokens.iter().skip_while(|t| !t.is("WHERE")).any(|t| {
        t.name()
            .is_some_and(|name| name.eq_ignore_ascii_case(column))
    })
}

/// Best-effort: add `WHERE <col> = $1` (or ` AND <col> = $1` when a WHERE
/// already exists) so the agent has a concrete statement to retry.
fn inject_predicate(sql: &str, column: &str) -> String {
    let trimmed = sql.trim().trim_end_matches(';').trim_end();
    if starts_with_ci(trimmed, "SELECT")
        || starts_with_ci(trimmed, "UPDATE")
        || starts_with_ci(trimmed, "DELETE")
    {
        if contains_ci(trimmed, " WHERE ") {
            format!("{} AND {} = $1", trimmed, column)
        } else {
            // Insert before ORDER BY / GROUP BY / LIMIT if present, else append.
            let up = trimmed.to_ascii_uppercase();
            let cut = ["ORDER BY", "GROUP BY", "LIMIT", "HAVING"]
                .iter()
                .filter_map(|kw| up.find(kw))
                .min();
            match cut {
                Some(pos) => format!(
                    "{} WHERE {} = $1 {}",
                    trimmed[..pos].trim_end(),
                    column,
                    &trimmed[pos..]
                ),
                None => format!("{} WHERE {} = $1", trimmed, column),
            }
        }
    } else {
        format!("{} /* add filter: {} = $1 */", trimmed, column)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn contract() -> AgentContract {
        AgentContract {
            id: "analyst".into(),
            read_only: true,
            allowed_verbs: None,
            allowed_tables: Some(vec!["users".into(), "orders".into()]),
            denied_tables: vec!["secrets".into()],
            require_predicate_on: vec![PredicateRule {
                table: "orders".into(),
                column: "tenant_id".into(),
            }],
            require_limit: true,
            max_rows: Some(1000),
            allow_branch_tools: false,
        }
    }

    #[test]
    fn allows_compliant_query() {
        let c = contract();
        assert!(validate("SELECT id FROM users WHERE id = 1 LIMIT 10", &c).is_ok());
    }

    #[test]
    fn blocks_write_when_read_only() {
        let v = validate("DELETE FROM users", &contract()).unwrap_err();
        assert_eq!(v.violation, "write_forbidden");
    }

    #[test]
    fn blocks_denied_table() {
        let v = validate("SELECT * FROM secrets LIMIT 1", &contract()).unwrap_err();
        assert_eq!(v.violation, "table_forbidden");
    }

    #[test]
    fn blocks_table_not_in_allowlist() {
        let v = validate("SELECT * FROM invoices LIMIT 1", &contract()).unwrap_err();
        assert_eq!(v.violation, "table_not_allowed");
    }

    #[test]
    fn requires_predicate_with_rewrite() {
        let v = validate("SELECT * FROM orders LIMIT 5", &contract()).unwrap_err();
        assert_eq!(v.violation, "missing_predicate");
        let rw = v.suggested_rewrite.unwrap();
        assert!(rw.to_lowercase().contains("tenant_id"));
    }

    #[test]
    fn requires_limit_with_rewrite() {
        let v = validate("SELECT id FROM users WHERE id = 1", &contract()).unwrap_err();
        assert_eq!(v.violation, "missing_limit");
        assert!(v
            .suggested_rewrite
            .unwrap()
            .to_uppercase()
            .contains("LIMIT 1000"));
    }

    /// The tables of `sql` as text, or `None` when they cannot be told.
    fn tables(sql: &str) -> Option<Vec<String>> {
        let (tokens, complete) = tokens_of(sql);
        let found = tables_in(&tokens).ok().filter(|_| complete)?;
        Some(found.iter().map(TableRef::to_string).collect())
    }

    #[test]
    fn every_table_of_a_statement_is_found() {
        for (sql, expected) in [
            (
                "SELECT * FROM public.users u JOIN orders o ON o.uid = u.id",
                "public.users orders",
            ),
            ("SELECT * FROM users, secrets", "users secrets"),
            ("SELECT * FROM users u, ONLY secrets AS s", "users secrets"),
            (
                "SELECT * FROM a JOIN b ON CASE WHEN a.x THEN b.y END, c WHERE d IN (1, 2)",
                "a b c",
            ),
            ("SELECT * FROM a JOIN b USING (id, x), c", "a b c"),
            ("SELECT * FROM (a CROSS JOIN b), c", "a b c"),
            ("SELECT * FROM a set, c", "a c"),
            (r#"SELECT * FROM "secrets""#, "secrets"),
            (r#"SELECT * FROM app."se""crets""#, "app.se\"crets"),
            ("SELECT * FROM/**/secrets", "secrets"),
            ("SELECT * FROM -- users\n secrets", "secrets"),
            (
                "SELECT (SELECT max(id) FROM secrets), 1 FROM users",
                "secrets users",
            ),
            ("SELECT 1 WHERE EXISTS (TABLE secrets)", "secrets"),
            ("TABLE secrets", "secrets"),
            ("SELECT 1 UNION TABLE secrets", "secrets"),
            (
                "SELECT * FROM LATERAL (SELECT 1 FROM secrets) x, users",
                "secrets users",
            ),
            (
                "WITH x AS (SELECT * FROM secrets) SELECT * FROM x",
                "secrets x",
            ),
            ("EXPLAIN (ANALYZE, FORMAT JSON) SELECT * FROM a, b", "a b"),
            ("SELECT 1 INTO kept FROM secrets", "kept secrets"),
            ("INSERT INTO a (x, y) SELECT x, y FROM b", "a b"),
            (
                "INSERT INTO a SELECT * FROM b ON CONFLICT (x) DO UPDATE SET x = 1, y = 2",
                "a b",
            ),
            (
                "UPDATE ONLY a SET x = 1, y = 2 FROM b, c WHERE a.i = b.i",
                "a b c",
            ),
            ("DELETE FROM a USING b, c WHERE a.i = b.i", "a b c"),
            ("DELETE FROM a USING (b JOIN c USING (i))", "a b c"),
            (
                "MERGE INTO a USING b ON a.i = b.i WHEN MATCHED THEN UPDATE SET x = 1, y = 2",
                "a b",
            ),
            ("TRUNCATE a, b", "a b"),
            ("DROP TABLE IF EXISTS a, b", "a b"),
            ("CREATE TABLE a (id int, b_id int REFERENCES b (id))", "a b"),
            // A `FROM` that names no table.
            (
                "SELECT extract(year FROM made), trim(both FROM x) FROM a",
                "a",
            ),
            ("SELECT x IS DISTINCT FROM y, z FROM a", "a"),
            // Words of a table list that do not end it.
            (
                "SELECT * FROM a JOIN b ON true AND update IS TRUE, secrets",
                "a b secrets",
            ),
            (
                "SELECT * FROM a JOIN b ON COLLATION FOR (a.x) = 'C', secrets",
                "a b secrets",
            ),
            (
                "SELECT t.is distinct FROM (SELECT 1 AS is) t, secrets",
                "secrets",
            ),
            ("INSERT INTO trim (SELECT * FROM secrets)", "trim secrets"),
            ("SELECT update FROM secrets", "secrets"),
            ("SELECT id update FROM secrets WHERE id = 0x1F", "secrets"),
            (
                "SELECT 'x FROM secrets', \"from secrets\" FROM a FOR UPDATE",
                "a",
            ),
            ("SELECT 1", ""),
            ("SHOW server_version", ""),
        ] {
            let expected: Vec<String> = expected.split_whitespace().map(str::to_string).collect();
            assert_eq!(tables(sql), Some(expected), "{sql}");
        }
        for sql in [
            r#"SELECT * FROM U&"secr\0065ts""#,
            "SELECT * FROM users -- x\r, secrets",
            "SELECT * FROM users /* a /* b */ , secrets */",
            "SELECT query_to_xml('SELECT * FROM secrets', true, true, '')",
            "SELECT * FROM $1",
            "SELECT 1 AS into FROM secrets",
            "SELECT 1 using FROM secrets",
            "SELECT 1FROM secrets",
            "SELECT 1.FROM secrets",
            "WITH RECURSIVE x AS (SELECT 1 a) SEARCH DEPTH FIRST BY a SET c UPDATE secrets SET a = 1",
            "COPY secrets TO STDOUT",
            "CREATE TABLE a (LIKE secrets)",
            "CREATE VIEW v AS SELECT * FROM secrets",
            "DO $$ BEGIN PERFORM 1; END $$",
        ] {
            assert_eq!(tables(sql), None, "{sql}");
        }
    }

    fn violation(sql: &str, contract: &AgentContract) -> Option<String> {
        validate(sql, contract).err().map(|v| v.violation)
    }

    /// However a denied table is written, a contract refuses it.
    #[test]
    fn a_denied_table_cannot_be_hidden() {
        let denies = AgentContract {
            id: "a".into(),
            read_only: false,
            denied_tables: vec!["secrets".into(), "hr.pay".into()],
            ..AgentContract::default()
        };
        for sql in [
            r#"SELECT * FROM "secrets""#,
            r#"SELECT * FROM "public"."secrets""#,
            "SELECT * FROM users, secrets",
            "SELECT * FROM/**/secrets",
            "SELECT * FROM users u, public . secrets s",
            "/* x */ TABLE secrets",
            "DELETE FROM users USING secrets",
            "TRUNCATE users, secrets",
            "SELECT * FROM hr.pay",
            "SELECT * FROM pay",
        ] {
            assert_eq!(
                violation(sql, &denies).as_deref(),
                Some("table_forbidden"),
                "{sql}"
            );
        }
        for sql in [
            r#"SELECT * FROM U&"secr\0065ts""#,
            "SELECT * FROM users -- x\r, secrets",
            "SELECT query_to_xml('SELECT * FROM secrets', true, true, '')",
            "COPY secrets TO STDOUT",
            "DO $$ BEGIN EXECUTE 'x'; END $$",
        ] {
            assert_eq!(
                violation(sql, &denies).as_deref(),
                Some("table_unresolved"),
                "{sql}"
            );
        }
        for sql in [
            "SELECT secrets FROM users",
            "SELECT * FROM other.pay",
            "SELECT 'secrets'",
            "CREATE INDEX i ON users (id)",
            "SET search_path = app",
        ] {
            assert_eq!(violation(sql, &denies), None, "{sql}");
        }
    }

    #[test]
    fn an_allow_list_admits_only_what_it_names() {
        let allows = AgentContract {
            id: "a".into(),
            read_only: false,
            allowed_tables: Some(vec!["users".into(), "app.orders".into()]),
            ..AgentContract::default()
        };
        for sql in [
            "SELECT * FROM users",
            r#"SELECT * FROM public."users" u, App.Orders"#,
            "SELECT extract(year FROM made) FROM users",
            "INSERT INTO users (id) VALUES (1)",
            "SHOW server_version",
        ] {
            assert_eq!(violation(sql, &allows), None, "{sql}");
        }
        for (sql, class) in [
            ("SELECT * FROM users, invoices", "table_not_allowed"),
            (r#"SELECT * FROM "Users""#, "table_not_allowed"),
            ("SELECT * FROM orders", "table_not_allowed"),
            ("SELECT * FROM other.orders", "table_not_allowed"),
            ("TABLE invoices", "table_not_allowed"),
            ("COPY invoices TO STDOUT", "table_unresolved"),
            ("CREATE INDEX i ON invoices (id)", "table_unresolved"),
        ] {
            assert_eq!(violation(sql, &allows).as_deref(), Some(class), "{sql}");
        }
    }

    /// A comment hides neither the verb nor satisfies a rule, and what an
    /// `EXPLAIN ANALYZE` runs counts.
    #[test]
    fn verbs_and_rules_are_read_past_comments() {
        let c = contract();
        for sql in [
            "/* x */ DELETE FROM users",
            "-- x\nDELETE FROM users",
            "-- x\rDELETE FROM users",
            "EXPLAIN ANALYZE DELETE FROM users",
            "explain (verbose, analyze) /* x */ delete from users",
        ] {
            assert_eq!(
                violation(sql, &c).as_deref(),
                Some("write_forbidden"),
                "{sql}"
            );
        }
        assert_eq!(violation("EXPLAIN DELETE FROM users", &c), None);
        for (sql, class) in [
            ("SELECT * FROM users -- LIMIT 1", "missing_limit"),
            (
                "SELECT * FROM orders /* WHERE tenant_id = 1 */ LIMIT 1",
                "missing_predicate",
            ),
            (
                "SELECT * FROM orders WHERE 'tenant_id' <> '' LIMIT 1",
                "missing_predicate",
            ),
        ] {
            assert_eq!(violation(sql, &c).as_deref(), Some(class), "{sql}");
        }
        assert_eq!(
            violation("SELECT * FROM orders\nWHERE tenant_id = 1\nLIMIT 1", &c),
            None
        );

        let verbs = AgentContract {
            id: "a".into(),
            read_only: false,
            allowed_verbs: Some(vec!["SELECT".into(), "WITH".into(), "EXPLAIN".into()]),
            ..AgentContract::default()
        };
        for sql in [
            "/* SELECT */ DELETE FROM users",
            "EXPLAIN ANALYZE DELETE FROM users",
            "WITH x AS (DELETE FROM users RETURNING *) SELECT * FROM x",
            "WITH x AS (SELECT 1) DELETE FROM users",
            "WITH x AS (SELECT 1 -- y\r), z AS (DELETE FROM users RETURNING *) SELECT 1",
            "WITH RECURSIVE x AS (SELECT 1 a) SEARCH DEPTH FIRST BY a SET c DELETE FROM users",
            "EXPLAIN ANALYZE WITH x AS (DELETE FROM users RETURNING *) SELECT * FROM x",
            r#"EXPLAIN ("analyze") DELETE FROM users"#,
            "EXPLAIN (LATER_OPTION, ANALYZE) DELETE FROM users",
            "EXPLAIN (ANALYZE -- x\r) DELETE FROM users",
        ] {
            assert_eq!(
                violation(sql, &verbs).as_deref(),
                Some("verb_forbidden"),
                "{sql}"
            );
        }
        for sql in [
            "/* x */ SELECT 1",
            "EXPLAIN ANALYZE SELECT 1",
            "EXPLAIN (LATER_OPTION, ANALYZE) SELECT 1",
            "EXPLAIN (SELECT 1)",
            "WITH x AS (SELECT 1) SELECT * FROM x FOR UPDATE",
        ] {
            assert_eq!(violation(sql, &verbs), None, "{sql}");
        }
    }

    #[test]
    fn transaction_control_is_seen_past_comments() {
        for sql in [
            "COMMIT",
            "/* x */ rollback",
            "-- x\rEND",
            "PREPARE /* x */ TRANSACTION 'x'",
            "SAVEPOINT s",
        ] {
            assert!(controls_transaction(sql), "{sql}");
        }
        for sql in [
            "PREPARE p AS SELECT 1",
            "SELECT 1",
            "SHOW transaction_read_only",
        ] {
            assert!(!controls_transaction(sql), "{sql}");
        }
    }
}
