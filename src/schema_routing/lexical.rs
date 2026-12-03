//! Request-path lexical scan of a statement for schema & vector routing: one
//! allocation-free pass over its bytes.
//!
//! Detects:
//! - Analytical constructs: aggregates (`count`, `sum`, `avg`, `min`, `max`, …),
//!   window functions (`row_number`, `rank`, `lag`, … or `OVER (`), and `GROUP BY`.
//! - `ORDER BY`.
//! - All 6 pgvector distance operators (`<->`, `<#>`, `<=>`, `<+>`, `<~>`, `<%>`).
//!
//! Line comments (`--`), nested PostgreSQL block comments (`/* /* … */ */`),
//! single-quoted and `E'…'` literals, dollar-quoted strings, and double-quoted
//! identifiers (`"foo""bar"`) are skipped cleanly. Unterminated literals or
//! comments return [`Lexical::default()`].

/// Result of [`scan`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Lexical {
    /// Aggregate, window function, `OVER (`, or `GROUP BY`.
    pub analytical: bool,
    /// Any pgvector distance operator (`<->`, `<#>`, `<=>`, `<+>`, `<~>`, `<%>`).
    pub vector_operator: bool,
    /// `ORDER BY` clause outside literals and comments.
    pub order_by: bool,
}

impl Lexical {
    /// Whether the statement looks like a top-K vector search (`vector_operator && order_by`).
    pub fn vector_search(&self) -> bool {
        self.vector_operator && self.order_by
    }
}

const ANALYTICAL_FUNCTIONS: &[&str] = &[
    "count",
    "sum",
    "avg",
    "min",
    "max",
    "stddev",
    "stddev_pop",
    "stddev_samp",
    "variance",
    "var_pop",
    "var_samp",
    "array_agg",
    "string_agg",
    "json_agg",
    "jsonb_agg",
    "json_object_agg",
    "jsonb_object_agg",
    "percentile_cont",
    "percentile_disc",
    "mode",
    "corr",
    "covar_pop",
    "covar_samp",
    "regr_slope",
    "bool_and",
    "bool_or",
    "every",
    "row_number",
    "rank",
    "dense_rank",
    "percent_rank",
    "cume_dist",
    "ntile",
    "lag",
    "lead",
    "first_value",
    "last_value",
    "nth_value",
];

const VECTOR_OPERATORS: &[[u8; 2]] = &[*b"->", *b"#>", *b"=>", *b"+>", *b"~>", *b"%>"];

fn ident_start(b: u8) -> bool {
    b.is_ascii_alphabetic() || b == b'_' || b >= 0x80
}

fn ident_cont(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'_' || b == b'$' || b >= 0x80
}

/// Skip a PostgreSQL block comment starting at `i` (`b[i..i+2] == b"/*"`),
/// handling arbitrary nesting (`/* /* ... */ */`). Returns the index past the
/// matching closing `*/`, or `None` if unterminated.
fn skip_block_comment(b: &[u8], mut i: usize) -> Option<usize> {
    debug_assert_eq!(b.get(i..i + 2), Some(b"/*".as_slice()));
    let mut depth: usize = 1;
    i += 2;
    while depth > 0 {
        let cur = *b.get(i)?;
        if cur == b'/' && b.get(i + 1) == Some(&b'*') {
            depth += 1;
            i += 2;
        } else if cur == b'*' && b.get(i + 1) == Some(&b'/') {
            depth -= 1;
            i += 2;
        } else {
            i += 1;
        }
    }
    Some(i)
}

/// Skip ASCII whitespace, `--` line comments, and nested `/* ... */` block
/// comments starting at `i`.
fn skip_space(b: &[u8], mut i: usize) -> Option<usize> {
    loop {
        match b.get(i) {
            Some(c) if c.is_ascii_whitespace() => i += 1,
            Some(b'-') if b.get(i + 1) == Some(&b'-') => {
                while i < b.len() && b[i] != b'\n' {
                    i += 1;
                }
            }
            Some(b'/') if b.get(i + 1) == Some(&b'*') => {
                i = skip_block_comment(b, i)?;
            }
            _ => return Some(i),
        }
    }
}

/// Scan `sql` in one allocation-free pass.
pub fn scan(sql: &str) -> Lexical {
    scan_bytes(sql.as_bytes()).unwrap_or_default()
}

fn scan_bytes(b: &[u8]) -> Option<Lexical> {
    let mut out = Lexical::default();
    let mut i = 0;
    while i < b.len() {
        let c = b[i];
        match c {
            b'\'' => {
                let escapes = i > 0
                    && b[i - 1].eq_ignore_ascii_case(&b'e')
                    && (i < 2 || !ident_cont(b[i - 2]));
                i += 1;
                loop {
                    match b.get(i)? {
                        b'\\' if escapes => {
                            b.get(i + 1)?;
                            i += 2;
                        }
                        b'\'' if b.get(i + 1) == Some(&b'\'') => i += 2,
                        b'\'' => break,
                        _ => i += 1,
                    }
                }
                i += 1;
            }
            b'"' => {
                i += 1;
                loop {
                    match b.get(i)? {
                        b'"' if b.get(i + 1) == Some(&b'"') => i += 2,
                        b'"' => break,
                        _ => i += 1,
                    }
                }
                i += 1;
            }
            b'$' if i == 0 || !ident_cont(b[i - 1]) => {
                let tag_end = b[i + 1..]
                    .iter()
                    .position(|&t| !(t.is_ascii_alphanumeric() || t == b'_'))
                    .map(|p| i + 1 + p);
                match tag_end {
                    Some(end)
                        if b[end] == b'$'
                            && !b[i + 1..end].first().is_some_and(u8::is_ascii_digit) =>
                    {
                        let tag = &b[i..=end];
                        let close = memchr::memmem::find(&b[end + 1..], tag)?;
                        i = end + 1 + close + tag.len();
                    }
                    _ => i += 1,
                }
            }
            b'-' if b.get(i + 1) == Some(&b'-') => {
                while i < b.len() && b[i] != b'\n' {
                    i += 1;
                }
            }
            b'/' if b.get(i + 1) == Some(&b'*') => {
                i = skip_block_comment(b, i)?;
            }
            b'<' => {
                if b.get(i + 1..i + 3)
                    .is_some_and(|op| VECTOR_OPERATORS.iter().any(|v| v == op))
                {
                    out.vector_operator = true;
                    i += 3;
                } else {
                    i += 1;
                }
            }
            c if ident_start(c) => {
                let start = i;
                while i < b.len() && ident_cont(b[i]) {
                    i += 1;
                }
                let word = &b[start..i];
                let next = skip_space(b, i)?;
                let followed_by = |w: &[u8]| {
                    b.get(next..next + w.len())
                        .is_some_and(|s| s.eq_ignore_ascii_case(w))
                        && b.get(next + w.len()).is_none_or(|&c| !ident_cont(c))
                };
                if word.eq_ignore_ascii_case(b"group") && followed_by(b"by") {
                    out.analytical = true;
                } else if word.eq_ignore_ascii_case(b"order") && followed_by(b"by") {
                    out.order_by = true;
                } else if b.get(next) == Some(&b'(')
                    && (word.eq_ignore_ascii_case(b"over")
                        || ANALYTICAL_FUNCTIONS
                            .iter()
                            .any(|f| word.eq_ignore_ascii_case(f.as_bytes())))
                {
                    out.analytical = true;
                }
            }
            _ => i += 1,
        }
    }
    Some(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn aggregates_windows_and_grouping_are_analytical() {
        for sql in [
            "select count(*) from orders",
            "SELECT region, SUM (total) FROM orders GROUP BY region",
            "select x from t group\n  by x",
            "select row_number() over (partition by a) from t",
            "select avg(x) from t",
            "select id, rank() OVER(order by x) from t",
            "select percentile_cont(0.5) within group (order by x) from t",
            "select /* outer /* inner */ still comment */ count(*) from t",
            "select sum/* /* nested */ */(x) from t",
        ] {
            assert!(scan(sql).analytical, "{sql}");
        }
        for sql in [
            "select * from orders where id = 1",
            "select flag(x), counter from t",
            "select max_id, count_total from t",
            "select 'count(*)' from t",
            "select \"sum(\" from t",
            "select \"a\"\"count(*)b\" from t",
            "select 1 -- count(*)\n",
            "select /* group by x */ 1",
            "select /* outer /* inner */ count(*) */ 1",
            "select $$avg(x)$$",
            "select $tag$ group by $tag$",
        ] {
            assert!(!scan(sql).analytical, "{sql}");
        }
    }

    #[test]
    fn distance_operators_and_order_by_make_a_vector_search() {
        let top_k = scan("SELECT id FROM docs ORDER BY embedding <=> $1 LIMIT 5");
        assert!(top_k.vector_operator && top_k.order_by && top_k.vector_search());
        for op in ["<->", "<#>", "<=>", "<+>", "<~>", "<%>"] {
            let sql = format!("select id from t order by v {op} '[1,2]' limit 3");
            assert!(scan(&sql).vector_search(), "{sql}");
        }
        let filter = scan("SELECT id FROM docs WHERE embedding <=> $1 < 0.5");
        assert!(filter.vector_operator && !filter.vector_search());
        assert!(!scan("select a <= b, c < d from t order by x").vector_operator);
        assert!(!scan("select '<->' from t order by x").vector_operator);
        assert!(!scan("select /* /* <-> */ <=> */ 1 from t order by x").vector_operator);
    }

    #[test]
    fn unterminated_literals_and_nested_comments_fail_closed() {
        assert_eq!(
            scan("select count(*) from t where a = 'x"),
            Lexical::default()
        );
        assert_eq!(scan("select count(*) /* open"), Lexical::default());
        assert_eq!(
            scan("select count(*) /* outer /* inner */"),
            Lexical::default()
        );
        assert!(!scan("select E'it\\'s count(*)' from t").analytical);
    }
}
