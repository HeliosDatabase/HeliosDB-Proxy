//! SQL Parser
//!
//! SQL parsing utilities for query rewriting.

use super::contains_ascii_ci;
use std::collections::hash_map::DefaultHasher;
use std::hash::Hasher;

fn eq_ascii_upper_word(word: &str, upper: &str) -> bool {
    word.eq_ignore_ascii_case(upper)
}

fn find_ascii_ci(haystack: &str, needle_upper: &[u8]) -> Option<usize> {
    if needle_upper.is_empty() {
        return Some(0);
    }
    haystack
        .as_bytes()
        .windows(needle_upper.len())
        .position(|w| {
            w.iter()
                .zip(needle_upper)
                .all(|(a, b)| a.to_ascii_uppercase() == *b)
        })
}

/// SQL parser
pub struct SqlParser {
    /// Dialect-specific settings
    dialect: SqlDialect,
}

/// SQL dialect
#[derive(Debug, Clone, Copy, Default)]
pub enum SqlDialect {
    #[default]
    PostgreSQL,
    MySQL,
    SQLite,
}

impl SqlParser {
    /// Create a new parser
    pub fn new() -> Self {
        Self {
            dialect: SqlDialect::PostgreSQL,
        }
    }

    /// Create a parser with specific dialect
    pub fn with_dialect(dialect: SqlDialect) -> Self {
        Self { dialect }
    }

    /// Dialect this parser was created for
    pub fn dialect(&self) -> SqlDialect {
        self.dialect
    }

    /// Strip leading SQL comments (`/* ... */` and `-- ...`) and whitespace
    /// so statements carrying routing hints are classified by their SQL verb.
    fn strip_leading_comments(mut sql: &str) -> &str {
        loop {
            sql = sql.trim_start();
            if let Some(rest) = sql.strip_prefix("/*") {
                if let Some(end) = rest.find("*/") {
                    sql = &rest[end + 2..];
                    continue;
                }
            } else if let Some(rest) = sql.strip_prefix("--") {
                if let Some(nl) = rest.find('\n') {
                    sql = &rest[nl + 1..];
                    continue;
                }
                return "";
            }
            return sql;
        }
    }

    /// Parse a SQL query
    pub fn parse(&self, sql: &str) -> Result<ParsedQuery, ParseError> {
        let trimmed = sql.trim();

        if trimmed.is_empty() {
            return Err(ParseError::EmptyQuery);
        }

        let first_word = Self::strip_leading_comments(trimmed)
            .split_whitespace()
            .next()
            .unwrap_or("");

        let is_select = eq_ascii_upper_word(first_word, "SELECT");
        let is_insert = eq_ascii_upper_word(first_word, "INSERT");
        let is_update = eq_ascii_upper_word(first_word, "UPDATE");
        let is_delete = eq_ascii_upper_word(first_word, "DELETE");
        let is_ddl = eq_ascii_upper_word(first_word, "CREATE")
            || eq_ascii_upper_word(first_word, "ALTER")
            || eq_ascii_upper_word(first_word, "DROP")
            || eq_ascii_upper_word(first_word, "TRUNCATE");

        let tables = self.extract_tables(trimmed);
        let has_select_star = is_select && self.has_select_star(trimmed);
        let has_limit = contains_ascii_ci(trimmed, b" LIMIT ");
        let has_where = contains_ascii_ci(trimmed, b" WHERE ");

        let normalized = self.normalize(trimmed);

        Ok(ParsedQuery {
            original: trimmed.to_string(),
            normalized,
            tables,
            has_select_star,
            has_limit,
            has_where,
            is_select,
            is_insert,
            is_update,
            is_delete,
            is_ddl,
        })
    }

    /// Normalize a query (replace literals with placeholders)
    pub fn normalize(&self, sql: &str) -> String {
        let mut result = String::with_capacity(sql.len());
        let mut chars = sql.chars().peekable();

        while let Some(c) = chars.next() {
            match c {
                // String literals
                '\'' => {
                    result.push('?');
                    let mut escaped = false;
                    for inner in chars.by_ref() {
                        if inner == '\'' && !escaped {
                            break;
                        }
                        escaped = inner == '\\' && !escaped;
                    }
                }
                // Double-quoted identifiers (keep them)
                '"' => {
                    result.push(c);
                    for inner in chars.by_ref() {
                        result.push(inner);
                        if inner == '"' {
                            break;
                        }
                    }
                }
                // Numbers
                '0'..='9' => {
                    result.push('?');
                    while chars
                        .peek()
                        .map(|c| c.is_ascii_digit() || *c == '.')
                        .unwrap_or(false)
                    {
                        chars.next();
                    }
                }
                // Parameter placeholders
                '$' => {
                    result.push('?');
                    while chars.peek().map(|c| c.is_ascii_digit()).unwrap_or(false) {
                        chars.next();
                    }
                }
                // Everything else
                _ => result.push(c),
            }
        }

        // Collapse whitespace
        let mut prev_space = false;
        result
            .chars()
            .filter(|&c| {
                if c.is_whitespace() {
                    if prev_space {
                        return false;
                    }
                    prev_space = true;
                } else {
                    prev_space = false;
                }
                true
            })
            .collect::<String>()
            .trim()
            .to_string()
    }

    /// Extract table names from query in a single allocation-free scan.
    fn extract_tables(&self, sql: &str) -> Vec<String> {
        let mut tables = Vec::new();
        let mut prev_is_table_kw = false;

        for word in sql.split_whitespace() {
            if prev_is_table_kw {
                let table = word.trim_matches(|c| c == ',' || c == '(' || c == ')' || c == ';');
                if !table.is_empty() && !is_keyword(table) {
                    // Handle schema.table format
                    let table_name = table.split('.').next_back().unwrap_or(table);
                    tables.push(table_name.to_string());
                }
            }
            let kw = word.trim_end_matches(',');
            prev_is_table_kw = kw.eq_ignore_ascii_case("FROM")
                || kw.eq_ignore_ascii_case("JOIN")
                || kw.eq_ignore_ascii_case("INTO")
                || kw.eq_ignore_ascii_case("UPDATE");
        }

        // Deduplicate
        tables.sort();
        tables.dedup();
        tables
    }

    /// Check if query has SELECT * without allocating an uppercased copy.
    fn has_select_star(&self, sql: &str) -> bool {
        if let Some(select_pos) = find_ascii_ci(sql, b"SELECT") {
            let trimmed = sql[select_pos + 6..].trim_start();

            if trimmed.starts_with('*') {
                return true;
            }
            if trimmed.len() >= 8
                && trimmed[..8].eq_ignore_ascii_case("DISTINCT")
                && trimmed[8..].trim_start().starts_with('*')
            {
                return true;
            }
            if trimmed.len() >= 3
                && trimmed[..3].eq_ignore_ascii_case("ALL")
                && trimmed[3..].trim_start().starts_with('*')
            {
                return true;
            }
        }

        false
    }
}

impl Default for SqlParser {
    fn default() -> Self {
        Self::new()
    }
}

/// Parsed query representation
#[derive(Debug, Clone)]
pub struct ParsedQuery {
    /// Original query
    pub original: String,

    /// Normalized query (literals replaced)
    pub normalized: String,

    /// Tables referenced
    pub tables: Vec<String>,

    /// Has SELECT *
    pub has_select_star: bool,

    /// Has LIMIT clause
    pub has_limit: bool,

    /// Has WHERE clause
    pub has_where: bool,

    /// Is SELECT statement
    pub is_select: bool,

    /// Is INSERT statement
    pub is_insert: bool,

    /// Is UPDATE statement
    pub is_update: bool,

    /// Is DELETE statement
    pub is_delete: bool,

    /// Is DDL statement
    pub is_ddl: bool,
}

impl ParsedQuery {
    /// Calculate query fingerprint matching `self.normalized.to_uppercase().hash(...)`
    /// without allocating a heap `String`.
    pub fn fingerprint(&self) -> u64 {
        let mut hasher = DefaultHasher::new();
        let mut buf = [0u8; 256];
        let mut filled = 0usize;
        for ch in self.normalized.chars() {
            for up in ch.to_uppercase() {
                let mut enc = [0u8; 4];
                let bytes = up.encode_utf8(&mut enc).as_bytes();
                if filled + bytes.len() > buf.len() {
                    hasher.write(&buf[..filled]);
                    filled = 0;
                }
                buf[filled..filled + bytes.len()].copy_from_slice(bytes);
                filled += bytes.len();
            }
        }
        if filled > 0 {
            hasher.write(&buf[..filled]);
        }
        // Matches `str::hash` trailing terminator byte.
        hasher.write_u8(0xff);
        hasher.finish()
    }

    /// Check if query modifies data
    pub fn is_write(&self) -> bool {
        self.is_insert || self.is_update || self.is_delete || self.is_ddl
    }

    /// Check if query is read-only
    pub fn is_read(&self) -> bool {
        self.is_select && !self.is_ddl
    }
}

/// SQL statement type
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SqlStatement {
    Select,
    Insert,
    Update,
    Delete,
    Create,
    Alter,
    Drop,
    Truncate,
    Other,
}

impl SqlStatement {
    /// Parse from SQL string without allocating.
    pub fn from_sql(sql: &str) -> Self {
        let first_word = sql.split_whitespace().next().unwrap_or("");
        if first_word.eq_ignore_ascii_case("SELECT") {
            Self::Select
        } else if first_word.eq_ignore_ascii_case("INSERT") {
            Self::Insert
        } else if first_word.eq_ignore_ascii_case("UPDATE") {
            Self::Update
        } else if first_word.eq_ignore_ascii_case("DELETE") {
            Self::Delete
        } else if first_word.eq_ignore_ascii_case("CREATE") {
            Self::Create
        } else if first_word.eq_ignore_ascii_case("ALTER") {
            Self::Alter
        } else if first_word.eq_ignore_ascii_case("DROP") {
            Self::Drop
        } else if first_word.eq_ignore_ascii_case("TRUNCATE") {
            Self::Truncate
        } else {
            Self::Other
        }
    }

    /// Check if statement modifies data
    pub fn is_write(&self) -> bool {
        matches!(
            self,
            Self::Insert
                | Self::Update
                | Self::Delete
                | Self::Create
                | Self::Alter
                | Self::Drop
                | Self::Truncate
        )
    }
}

/// Parse error
#[derive(Debug, Clone)]
pub enum ParseError {
    /// Empty query
    EmptyQuery,

    /// Invalid syntax
    InvalidSyntax(String),

    /// Unsupported statement
    UnsupportedStatement(String),
}

impl std::fmt::Display for ParseError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::EmptyQuery => write!(f, "Empty query"),
            Self::InvalidSyntax(msg) => write!(f, "Invalid syntax: {}", msg),
            Self::UnsupportedStatement(stmt) => write!(f, "Unsupported statement: {}", stmt),
        }
    }
}

impl std::error::Error for ParseError {}

impl From<ParseError> for super::RewriteError {
    fn from(e: ParseError) -> Self {
        super::RewriteError::ParseError(e.to_string())
    }
}

/// Check if a word is a SQL keyword without allocating.
fn is_keyword(word: &str) -> bool {
    if word.len() > 9 || !word.is_ascii() {
        return false;
    }
    let mut upper_buf = [0u8; 9];
    for (dst, src) in upper_buf.iter_mut().zip(word.bytes()) {
        *dst = src.to_ascii_uppercase();
    }
    let upper = &upper_buf[..word.len()];
    matches!(
        upper,
        b"SELECT"
            | b"FROM"
            | b"WHERE"
            | b"AND"
            | b"OR"
            | b"NOT"
            | b"INSERT"
            | b"INTO"
            | b"VALUES"
            | b"UPDATE"
            | b"SET"
            | b"DELETE"
            | b"CREATE"
            | b"ALTER"
            | b"DROP"
            | b"TABLE"
            | b"INDEX"
            | b"VIEW"
            | b"JOIN"
            | b"LEFT"
            | b"RIGHT"
            | b"INNER"
            | b"OUTER"
            | b"CROSS"
            | b"ON"
            | b"GROUP"
            | b"BY"
            | b"ORDER"
            | b"HAVING"
            | b"LIMIT"
            | b"OFFSET"
            | b"UNION"
            | b"INTERSECT"
            | b"EXCEPT"
            | b"AS"
            | b"DISTINCT"
            | b"ALL"
            | b"NULL"
            | b"TRUE"
            | b"FALSE"
            | b"CASE"
            | b"WHEN"
            | b"THEN"
            | b"ELSE"
            | b"END"
            | b"EXISTS"
            | b"IN"
            | b"BETWEEN"
            | b"LIKE"
            | b"IS"
            | b"ASC"
            | b"DESC"
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parse_select() {
        let parser = SqlParser::new();
        let parsed = parser.parse("SELECT * FROM users WHERE id = 1").unwrap();

        assert!(parsed.is_select);
        assert!(parsed.has_select_star);
        assert!(parsed.has_where);
        assert!(!parsed.has_limit);
        assert!(parsed.tables.contains(&"users".to_string()));
    }

    #[test]
    fn test_parse_insert() {
        let parser = SqlParser::new();
        let parsed = parser
            .parse("INSERT INTO users (name) VALUES ('test')")
            .unwrap();

        assert!(parsed.is_insert);
        assert!(parsed.tables.contains(&"users".to_string()));
    }

    #[test]
    fn test_normalize() {
        let parser = SqlParser::new();

        let normalized = parser.normalize("SELECT * FROM users WHERE id = 123 AND name = 'test'");
        assert!(normalized.contains("id = ?"));
        assert!(normalized.contains("name = ?"));
    }

    #[test]
    fn test_fingerprint() {
        let parser = SqlParser::new();

        let q1 = parser.parse("SELECT * FROM users WHERE id = 1").unwrap();
        let q2 = parser.parse("SELECT * FROM users WHERE id = 2").unwrap();
        let q3 = parser.parse("SELECT * FROM orders WHERE id = 1").unwrap();

        // Same query structure should have same fingerprint
        assert_eq!(q1.fingerprint(), q2.fingerprint());
        // Different query structure should have different fingerprint
        assert_ne!(q1.fingerprint(), q3.fingerprint());
    }

    #[test]
    fn test_extract_tables() {
        let parser = SqlParser::new();

        let parsed = parser
            .parse("SELECT u.*, o.total FROM users u JOIN orders o ON u.id = o.user_id")
            .unwrap();

        assert!(
            parsed.tables.contains(&"u".to_string())
                || parsed.tables.contains(&"users".to_string())
        );
    }

    #[test]
    fn test_has_select_star() {
        let parser = SqlParser::new();

        assert!(parser.has_select_star("SELECT * FROM users"));
        assert!(parser.has_select_star("SELECT DISTINCT * FROM users"));
        assert!(!parser.has_select_star("SELECT id, name FROM users"));
    }

    #[test]
    fn test_empty_query() {
        let parser = SqlParser::new();
        assert!(matches!(parser.parse(""), Err(ParseError::EmptyQuery)));
        assert!(matches!(parser.parse("   "), Err(ParseError::EmptyQuery)));
    }

    #[test]
    fn test_sql_statement_type() {
        assert_eq!(
            SqlStatement::from_sql("SELECT * FROM users"),
            SqlStatement::Select
        );
        assert_eq!(
            SqlStatement::from_sql("INSERT INTO users"),
            SqlStatement::Insert
        );
        assert_eq!(
            SqlStatement::from_sql("UPDATE users SET"),
            SqlStatement::Update
        );
        assert_eq!(
            SqlStatement::from_sql("DELETE FROM users"),
            SqlStatement::Delete
        );
        assert_eq!(
            SqlStatement::from_sql("CREATE TABLE users"),
            SqlStatement::Create
        );
    }

    #[test]
    fn test_fingerprint_matches_to_uppercase_hash_including_unicode() {
        use std::hash::Hash;
        let parser = SqlParser::new();
        for sql in [
            "select * from users where id = 1",
            "SELECT * FROM Orders WHERE name = 'café'",
            "select \u{00df}, \u{0131} from t where x = 42",
        ] {
            let parsed = parser.parse(sql).unwrap();
            let mut hasher = DefaultHasher::new();
            parsed.normalized.to_uppercase().hash(&mut hasher);
            assert_eq!(parsed.fingerprint(), hasher.finish(), "{sql:?}");
        }
        // Long string crossing the 256-byte stack buffer boundary.
        let long_sql = format!("select {} from users", "col_name, ".repeat(40));
        let parsed = parser.parse(&long_sql).unwrap();
        let mut hasher = DefaultHasher::new();
        parsed.normalized.to_uppercase().hash(&mut hasher);
        assert_eq!(parsed.fingerprint(), hasher.finish());
    }
}
