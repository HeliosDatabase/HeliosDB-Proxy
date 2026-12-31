//! Allocation-free SQL boundary inspection for live replay. This is a lexical
//! guard, not a SQL validator or a side-effect/volatility classifier.
//!
//! Like the MCP splitter, it recognizes PostgreSQL nested comments and quoted
//! tokens. A backslash inside a single-quoted literal is session-dependent: it
//! escapes the next byte only when `standard_conforming_strings` is off (or the
//! literal carries an `E` prefix), and the proxy does not track that GUC. Rather
//! than refuse every such literal — which would strip replay eligibility from
//! ordinary regexes, Windows paths and JSON escapes — the scan runs under BOTH
//! interpretations and keeps a statement only when they AGREE that no commit
//! boundary exists. The two readings diverge exactly when a backslash precedes a
//! quote, which is the semicolon-hiding trick this guard exists to catch.

pub(crate) struct Boundaries<'a> {
    pub head: &'a str,
    pub may_commit: bool,
    /// A ROLLBACK or ABORT begins one of the statements. `may_commit` is a
    /// deliberately wide net (a ROLLBACK followed by DML commits that DML in
    /// autocommit), so callers that need "did this durably commit the
    /// transaction's own work" must exclude this case.
    pub ends_tx: bool,
}

/// A byte that can start an unquoted identifier or keyword: an ASCII letter,
/// `_`, or any byte of a multi-byte UTF-8 character.
pub(crate) fn ident_start(b: u8) -> bool {
    b.is_ascii_alphabetic() || b == b'_' || b >= 0x80
}

/// A byte that can continue an unquoted identifier: [`ident_start`], an ASCII
/// digit, or `$`.
pub(crate) fn ident_cont(b: u8) -> bool {
    ident_start(b) || b.is_ascii_digit() || b == b'$'
}

/// Inspect the SQL under both backslash interpretations and combine them
/// conservatively: any reading that finds a commit boundary wins, and a reading
/// that cannot lex the input at all refuses. The second pass runs only when the
/// first met a backslash inside a single-quoted literal, so the common case
/// stays a single scan.
pub(crate) fn boundaries(sql: &str) -> Result<Boundaries<'_>, ()> {
    let plain = scan(sql, false)?;
    if !plain.saw_quoted_backslash {
        return Ok(Boundaries {
            head: plain.head,
            may_commit: plain.may_commit,
            ends_tx: plain.ends_tx,
        });
    }
    // Ambiguous: the same bytes are also a valid escaped-literal program.
    let escaped = scan(sql, true)?;
    Ok(Boundaries {
        head: plain.head,
        may_commit: plain.may_commit || escaped.may_commit,
        ends_tx: plain.ends_tx || escaped.ends_tx,
    })
}

struct Scan<'a> {
    head: &'a str,
    may_commit: bool,
    ends_tx: bool,
    saw_quoted_backslash: bool,
    statements: usize,
    /// (`ATOMIC` scans) a function body was still open at the end.
    unclosed_body: bool,
}

/// Whether `sql` is at most one statement (a trailing `;` aside) under both
/// backslash readings; `false` when it does not lex. Semicolons inside
/// literals, quoted identifiers, dollar quotes and comments do not count.
pub(crate) fn single_statement(sql: &str) -> bool {
    let Ok(plain) = scan(sql, false) else {
        return false;
    };
    plain.statements <= 1
        && (!plain.saw_quoted_backslash || scan(sql, true).is_ok_and(|e| e.statements <= 1))
}

/// Why [`split_statements`] could not split a query.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Unsplit {
    /// It lexes under neither backslash reading: PostgreSQL rejects it.
    Unlexable,
    /// The two readings disagree on where its statements are: which ran
    /// depends on the session's `standard_conforming_strings`.
    Ambiguous,
}

/// The statements of a multi-statement query, in order, without their `;`
/// and surrounding whitespace (empty statements are dropped). Semicolons
/// inside literals, quoted identifiers, dollar quotes and comments do not
/// split; both backslash readings must agree.
pub(crate) fn split_statements(sql: &str) -> Result<Vec<&str>, Unsplit> {
    let mut cuts = Vec::new();
    let plain = scan_with::<true>(sql, false, &mut |i| cuts.push(i));
    if plain.as_ref().is_ok_and(|p| p.unclosed_body) {
        // A body this rule never saw end: its `;`s may be statement ends.
        return Err(Unsplit::Ambiguous);
    }
    let needs_escaped = match &plain {
        Ok(p) => p.saw_quoted_backslash,
        Err(()) => true,
    };
    if needs_escaped {
        let mut other = Vec::new();
        let escaped = scan_with::<true>(sql, true, &mut |i| other.push(i));
        match (&plain, escaped) {
            (Err(()), Err(())) => return Err(Unsplit::Unlexable),
            (Ok(_), Ok(_)) if other == cuts => {}
            _ => return Err(Unsplit::Ambiguous),
        }
    }
    let mut out = Vec::new();
    let mut start = 0;
    for end in cuts.into_iter().chain(std::iter::once(sql.len())) {
        let stmt = sql[start..end].trim();
        if !crate::protocol::skip_leading_comments(stmt).is_empty() {
            out.push(stmt);
        }
        start = end + 1;
    }
    Ok(out)
}

/// One lexical pass. `backslash_escapes` selects the session reading: when true
/// a backslash consumes the next byte inside a single-quoted literal.
fn scan(sql: &str, backslash_escapes: bool) -> Result<Scan<'_>, ()> {
    scan_with::<false>(sql, backslash_escapes, &mut |_| {})
}

/// [`scan`], reporting the byte offset of every statement-separating `;`.
/// With `ATOMIC`, a `;` inside a SQL-standard function body does not
/// separate statements: inside `CREATE [OR REPLACE] FUNCTION|PROCEDURE`,
/// `BEGIN ATOMIC` (the server's only body form) opens a level, a `CASE`
/// inside a body opens one more, and `END` closes one; words inside
/// parentheses (parameters, `RETURNS TABLE` columns, expressions) do not
/// count, as in psql.
fn scan_with<'a, const ATOMIC: bool>(
    sql: &'a str,
    backslash_escapes: bool,
    on_semicolon: &mut impl FnMut(usize),
) -> Result<Scan<'a>, ()> {
    let b = sql.as_bytes();
    let mut lead: [&str; 4] = [""; 4];
    let mut idents = 0usize;
    let mut begin_depth = 0usize;
    let mut paren_depth = 0usize;
    let mut after_begin = false;
    let mut saw_quoted_backslash = false;
    let mut i = 0;
    let mut head = None;
    let mut statements = 0usize;
    let mut at_start = true;
    let mut may_commit = false;
    let mut ends_tx = false;
    let mut first = "";
    let mut second = false;
    while i < b.len() {
        let start = i;
        match b[i] {
            b if b.is_ascii_whitespace() => {
                i += 1;
                continue;
            }
            b'-' if b.get(i + 1) == Some(&b'-') => {
                i += 2;
                while i < b.len() && !matches!(b[i], b'\n' | b'\r') {
                    i += 1;
                }
                continue;
            }
            b'/' if b.get(i + 1) == Some(&b'*') => {
                i += 2;
                let mut depth = 1usize;
                while depth != 0 {
                    match b.get(i..i.saturating_add(2)) {
                        Some(b"/*") => {
                            depth += 1;
                            i += 2;
                        }
                        Some(b"*/") => {
                            depth -= 1;
                            i += 2;
                        }
                        Some(_) => i += 1,
                        None => return Err(()),
                    }
                }
                continue;
            }
            b';' => {
                if ATOMIC && begin_depth > 0 {
                    i += 1;
                    continue;
                }
                on_semicolon(i);
                at_start = true;
                idents = 0;
                paren_depth = 0;
                after_begin = false;
                i += 1;
                continue;
            }
            0 => return Err(()),
            _ => {}
        }
        if at_start {
            head.get_or_insert(start);
            statements += 1;
            first = "";
            second = false;
        }
        let mut word = "";
        if ident_start(b[i]) {
            i += 1;
            while i < b.len() && ident_cont(b[i]) {
                i += 1;
            }
            word = &sql[start..i];
            if ATOMIC && paren_depth == 0 {
                if let Some(slot) = lead.get_mut(idents) {
                    *slot = word;
                }
                idents += 1;
                let is = |w: &str, k: &str| w.eq_ignore_ascii_case(k);
                let routine = |w: &str| is(w, "FUNCTION") || is(w, "PROCEDURE");
                let in_routine = idents > 2
                    && is(lead[0], "CREATE")
                    && (routine(lead[1])
                        || (is(lead[1], "OR") && is(lead[2], "REPLACE") && routine(lead[3])));
                let opens = (in_routine && after_begin && is(word, "ATOMIC"))
                    || (begin_depth > 0 && is(word, "CASE"));
                if opens {
                    begin_depth += 1;
                } else if begin_depth > 0 && is(word, "END") {
                    begin_depth -= 1;
                }
                after_begin = in_routine && is(word, "BEGIN");
            }
        } else if matches!(b[i], b'\'' | b'"') {
            let quote = b[i];
            i += 1;
            loop {
                match b.get(i) {
                    None | Some(0) => return Err(()),
                    // Session-dependent: consume the escaped byte under the
                    // escaping reading, treat it as ordinary otherwise. Either
                    // way the caller re-scans and takes the union.
                    Some(b'\\') if quote == b'\'' => {
                        saw_quoted_backslash = true;
                        i += if backslash_escapes { 2 } else { 1 };
                    }
                    Some(c) if *c == quote => {
                        i += 1;
                        if b.get(i) == Some(&quote) {
                            i += 1;
                        } else {
                            break;
                        }
                    }
                    Some(_) => i += 1,
                }
            }
        } else if b[i] == b'$' {
            let mut end = i + 1;
            if b.get(end).is_some_and(|c| ident_start(*c)) {
                end += 1;
                while b
                    .get(end)
                    .is_some_and(|c| ident_start(*c) || c.is_ascii_digit())
                {
                    end += 1;
                }
            }
            if b.get(end) == Some(&b'$') {
                let tag = &b[i..=end];
                let tail = &b[end + 1..];
                let close = memchr::memmem::find(tail, tag).ok_or(())?;
                i = end + 1 + close + tag.len();
            } else {
                i += 1;
            }
        } else {
            if ATOMIC {
                match b[i] {
                    b'(' => paren_depth += 1,
                    b')' => paren_depth = paren_depth.saturating_sub(1),
                    _ => {}
                }
                after_begin = false;
            }
            i += 1;
        }
        if at_start {
            first = word;
            if word.eq_ignore_ascii_case("COMMIT") || word.eq_ignore_ascii_case("END") {
                may_commit = true;
            }
            if word.eq_ignore_ascii_case("ROLLBACK") || word.eq_ignore_ascii_case("ABORT") {
                ends_tx = true;
            }
        } else if !second {
            if first.eq_ignore_ascii_case("PREPARE") && word.eq_ignore_ascii_case("TRANSACTION") {
                may_commit = true;
            }
            second = true;
        }
        at_start = false;
    }
    Ok(Scan {
        head: &sql[head.unwrap_or(sql.len())..],
        // ROLLBACK followed by DML can commit that DML in autocommit. It is
        // insufficient to classify the whole string as an uncommitted write.
        may_commit: may_commit || (ends_tx && statements > 1),
        ends_tx,
        saw_quoted_backslash,
        statements,
        unclosed_body: begin_depth > 0,
    })
}

/// A word token outside quotes and comments, with whether the next
/// non-trivia byte is `(` — i.e. whether it syntactically looks like a
/// function call. Quoted identifiers are reported with `quoted = true` so a
/// policy can refuse them rather than guess at case folding.
pub(crate) struct Word<'a> {
    pub text: &'a str,
    pub call: bool,
    pub quoted: bool,
    #[cfg(feature = "pool-modes")]
    pub qualified: bool,
    pub paren_depth: usize,
}

/// Walk every word of `sql` outside string literals, quoted identifiers,
/// dollar quotes and comments, in order, under the non-escaping reading.
/// Stops early when `f` returns `false`. Allocation-free; unterminated tokens
/// refuse. Policy callers must use [`all_calls_satisfy`]: agreement on statement
/// boundaries does not imply that both string readings expose the same calls.
pub(crate) fn words(sql: &str, f: impl FnMut(Word<'_>) -> bool) -> Result<(), ()> {
    words_reading(sql, false, f).map(|_| ())
}

/// Require every syntactic call exposed by either backslash reading to satisfy
/// `allowed`. The predicate may see the same call twice; ordered-token callers
/// retain [`words`]. A quoted backslash can hide a call in one reading even when
/// [`boundaries`] agrees on statement structure, so neither reading can vouch
/// for call eligibility alone. SQL without backslashes needs only one pass.
pub(crate) fn all_calls_satisfy(
    sql: &str,
    mut allowed: impl FnMut(Word<'_>) -> bool,
) -> Result<bool, ()> {
    for escapes in [false, true] {
        let mut ok = true;
        let quoted_backslash = words_reading(sql, escapes, |word| {
            if word.call && !allowed(word) {
                ok = false;
            }
            ok
        })?;
        if !ok {
            return Ok(false);
        }
        if !quoted_backslash {
            break;
        }
    }
    Ok(true)
}

pub(crate) fn words_reading(
    sql: &str,
    backslash_escapes: bool,
    mut f: impl FnMut(Word<'_>) -> bool,
) -> Result<bool, ()> {
    let b = sql.as_bytes();
    let mut i = 0;
    let mut paren_depth = 0usize;
    let mut prev_dot = false;
    let mut saw_quoted_backslash = false;
    while i < b.len() {
        let start = i;
        match b[i] {
            c if c.is_ascii_whitespace() => {
                i += 1;
                continue;
            }
            b'-' if b.get(i + 1) == Some(&b'-') => {
                while i < b.len() && !matches!(b[i], b'\n' | b'\r') {
                    i += 1;
                }
                continue;
            }
            b'/' if b.get(i + 1) == Some(&b'*') => {
                i += 2;
                let mut depth = 1usize;
                while depth != 0 {
                    match b.get(i..i.saturating_add(2)) {
                        Some(b"/*") => {
                            depth += 1;
                            i += 2;
                        }
                        Some(b"*/") => {
                            depth -= 1;
                            i += 2;
                        }
                        Some(_) => i += 1,
                        None => return Err(()),
                    }
                }
                continue;
            }
            0 => return Err(()),
            _ => {}
        }
        if ident_start(b[i]) {
            i += 1;
            while i < b.len() && ident_cont(b[i]) {
                i += 1;
            }
            let text = &sql[start..i];
            let call = crate::protocol::skip_leading_comments(&sql[i..]).starts_with('(');
            let _qualified = prev_dot;
            prev_dot = false;
            if !f(Word {
                text,
                call,
                quoted: false,
                #[cfg(feature = "pool-modes")]
                qualified: _qualified,
                paren_depth,
            }) {
                return Ok(saw_quoted_backslash);
            }
        } else if b[i] == b'"' {
            // Quoted identifier: report it (opaque to case folding), skip it.
            i += 1;
            loop {
                match b.get(i) {
                    None | Some(0) => return Err(()),
                    Some(b'"') => {
                        i += 1;
                        if b.get(i) == Some(&b'"') {
                            i += 1;
                        } else {
                            break;
                        }
                    }
                    Some(_) => i += 1,
                }
            }
            let call = crate::protocol::skip_leading_comments(&sql[i..]).starts_with('(');
            let _qualified = prev_dot;
            prev_dot = false;
            if !f(Word {
                text: &sql[start..i],
                call,
                quoted: true,
                #[cfg(feature = "pool-modes")]
                qualified: _qualified,
                paren_depth,
            }) {
                return Ok(saw_quoted_backslash);
            }
        } else if b[i] == b'\'' {
            prev_dot = false;
            i += 1;
            loop {
                match b.get(i) {
                    None | Some(0) => return Err(()),
                    Some(b'\'') => {
                        i += 1;
                        if b.get(i) == Some(&b'\'') {
                            i += 1;
                        } else {
                            break;
                        }
                    }
                    Some(b'\\') => {
                        saw_quoted_backslash = true;
                        i += if backslash_escapes { 2 } else { 1 };
                    }
                    Some(_) => i += 1,
                }
            }
        } else if b[i] == b'$' {
            prev_dot = false;
            let mut end = i + 1;
            if b.get(end).is_some_and(|c| ident_start(*c)) {
                end += 1;
                while b
                    .get(end)
                    .is_some_and(|c| ident_start(*c) || c.is_ascii_digit())
                {
                    end += 1;
                }
            }
            if b.get(end) == Some(&b'$') {
                let tag = &b[i..=end];
                let tail = &b[end + 1..];
                let close = memchr::memmem::find(tail, tag).ok_or(())?;
                i = end + 1 + close + tag.len();
            } else {
                i += 1;
            }
        } else {
            match b[i] {
                b'.' => prev_dot = true,
                b'(' => {
                    prev_dot = false;
                    paren_depth += 1;
                }
                b')' => {
                    prev_dot = false;
                    paren_depth = paren_depth.saturating_sub(1);
                }
                _ => prev_dot = false,
            }
            i += 1;
        }
    }
    Ok(saw_quoted_backslash)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn split_statements_follows_the_lexer() {
        assert_eq!(
            split_statements("SET SESSION AUTHORIZATION DEFAULT;RESET ALL;CLOSE ALL;UNLISTEN *;"),
            Ok(vec![
                "SET SESSION AUTHORIZATION DEFAULT",
                "RESET ALL",
                "CLOSE ALL",
                "UNLISTEN *"
            ])
        );
        assert_eq!(
            split_statements("SET a = 'x;y' ; /* ; */ SELECT $$;$$ ;;  -- tail ;"),
            Ok(vec!["SET a = 'x;y'", "/* ; */ SELECT $$;$$"])
        );
        assert_eq!(split_statements("SELECT 1"), Ok(vec!["SELECT 1"]));
        assert_eq!(split_statements(" ; "), Ok(vec![]));
        assert_eq!(
            split_statements("SET a = 'open; SELECT 1"),
            Err(Unsplit::Unlexable)
        );
        assert_eq!(
            split_statements("SET a = 'x\\'; SET b = 2; --'"),
            Err(Unsplit::Ambiguous)
        );
        // A backslash both readings agree on.
        assert_eq!(
            split_statements("SET a = 'C:\\dir'; SET b = 2"),
            Ok(vec!["SET a = 'C:\\dir'", "SET b = 2"])
        );
        // A SQL-standard function body's own `;`s (psql's rule, CASE nested).
        assert_eq!(
            split_statements(
                "SET a = 1; CREATE FUNCTION f() RETURNS int BEGIN ATOMIC SELECT 1; END; BEGIN"
            ),
            Ok(vec![
                "SET a = 1",
                "CREATE FUNCTION f() RETURNS int BEGIN ATOMIC SELECT 1; END",
                "BEGIN"
            ])
        );
        assert_eq!(
            split_statements(
                "create or replace procedure p() begin atomic select case when true then 1 end; \
                 select 2; end; COMMIT"
            ),
            Ok(vec![
                "create or replace procedure p() begin atomic select case when true then 1 end; \
                 select 2; end",
                "COMMIT"
            ])
        );
        // Outside a routine definition BEGIN and END are transaction control.
        assert_eq!(
            split_statements("BEGIN; SELECT 1; END; SET a = 1"),
            Ok(vec!["BEGIN", "SELECT 1", "END", "SET a = 1"])
        );
        // `begin` as a parameter, column or plain word is no body.
        assert_eq!(
            split_statements(
                "CREATE FUNCTION f(begin date, stop date) RETURNS int LANGUAGE sql \
                 AS $$SELECT 1$$; SET search_path = app"
            ),
            Ok(vec![
                "CREATE FUNCTION f(begin date, stop date) RETURNS int LANGUAGE sql \
                 AS $$SELECT 1$$",
                "SET search_path = app"
            ])
        );
        assert_eq!(
            split_statements(
                "CREATE FUNCTION g() RETURNS TABLE(begin timestamptz, \"end\" int) \
                 LANGUAGE sql AS 'SELECT now(), 1'; SET a = 1"
            )
            .map(|v| v.len()),
            Ok(2)
        );
        // A body that never ends: its `;`s cannot be told apart.
        assert_eq!(
            split_statements("CREATE FUNCTION h() RETURNS int BEGIN ATOMIC SELECT 1; SET a = 1"),
            Err(Unsplit::Ambiguous)
        );
    }

    #[test]
    fn single_statement_ignores_quoted_semicolons() {
        for (sql, single) in [
            ("SET search_path TO 'a;b'", true),
            ("SET application_name = $$x;y$$", true),
            ("SET a = 1 /* ; */", true),
            ("SET a = 1;", true),
            ("SET a = 1; ", true),
            ("SET a = 1; SELECT 1", false),
            ("RESET ALL;CLOSE ALL", false),
            ("SET \"x;y\".z = 1", true),
            // Ambiguous backslash: one reading sees a second statement.
            ("SET a = 'x\\'; SET b = 2; --'", false),
            // Does not lex.
            ("SET a = 'open", false),
        ] {
            assert_eq!(single_statement(sql), single, "{sql}");
        }
    }

    #[test]
    fn recognizes_transaction_boundaries_outside_quotes() {
        for sql in [
            "/* outer /* nested */ end */ COMMIT",
            "-- comment\rEND WORK",
            "PREPARE/* comment */\nTRANSACTION 'x'",
            "SELECT 1; -- x\nCOMMIT PREPARED 'x'",
            "SELECT ';commit'; END",
            "SELECT $$;END$$; COMMIT",
            "SELECT $é$;END$é$; COMMIT",
            "SELECT 1 AS é$$; COMMIT",
            "ROLLBACK; INSERT INTO t VALUES (1)",
            "COMMIT AND CHAIN",
            "COMMIT; BEGIN",
            // Ambiguous backslash: the non-escaping reading exposes a COMMIT
            // that the escaping reading hides inside the literal. The union
            // must refuse, whichever reading the session actually uses.
            "SELECT 'a\\'; COMMIT; --'",
            "SELECT 'a\\'; END; --'",
        ] {
            assert!(boundaries(sql).unwrap().may_commit, "{sql}");
        }
        for sql in [
            "SELECT ';commit'",
            "SELECT $$;END$$",
            "SELECT $tag$;COMMIT$tag$",
            "SELECT 'it''s;COMMIT'",
            "SELECT \"a\"\";COMMIT\"",
            "SELECT CASE WHEN true THEN 1 END",
            "SELECT 1 /* COMMIT */",
            "PREPARE p AS SELECT 1",
            "BEGIN; INSERT INTO t VALUES (1)",
            // Ordinary backslashes: both readings agree there is no commit
            // boundary, so these keep their replay eligibility. Refusing them
            // outright stripped `select`/`transaction` mode from regexes,
            // Windows paths and JSON escapes.
            "SELECT id FROM t WHERE name ~ '^\\d+$'",
            "INSERT INTO t VALUES ('C:\\tmp\\x')",
            "UPDATE t SET j = '{\"a\": \"b\\nc\"}' WHERE id = 1",
            "SELECT 'back\\\\slash'",
        ] {
            let info = boundaries(sql).unwrap();
            assert!(!info.may_commit, "{sql}");
        }
        // `may_commit` is wide enough to cover autocommit exposure, but a
        // rolled-back transaction must be distinguishable: its session state
        // was discarded even though trailing DML committed.
        for sql in ["ROLLBACK", "ROLLBACK; INSERT INTO t VALUES (1)", "ABORT"] {
            assert!(boundaries(sql).unwrap().ends_tx, "{sql}");
        }
        for sql in [
            "COMMIT",
            "COMMIT; BEGIN",
            "END WORK",
            "INSERT INTO t VALUES (1)",
        ] {
            assert!(!boundaries(sql).unwrap().ends_tx, "{sql}");
        }
        assert_eq!(boundaries("; /* empty */ ;").unwrap().head, "");
        assert!(!boundaries("SELECT ';'; -- done").unwrap().may_commit);
    }

    #[test]
    fn refuses_unterminated_or_session_dependent_quoting() {
        for sql in [
            "SELECT '",
            "SELECT \"",
            "SELECT $$",
            "/*",
            "SELECT E'a\\'b'",
            "SELECT '\0'",
        ] {
            assert!(boundaries(sql).is_err(), "{sql:?}");
        }
        let nested = format!("{}{} COMMIT", "/*".repeat(4096), "*/".repeat(4096));
        assert!(boundaries(&nested).unwrap().may_commit);
    }

    #[test]
    fn words_reports_calls_outside_quotes_and_comments() {
        let mut seen = Vec::new();
        words(
            "SELECT count(*), lower (name), 'f(x)' /* g( */ -- h(\n, \"Quoted\"(1), t.col FROM t",
            |w| {
                seen.push((w.text.to_string(), w.call, w.quoted));
                true
            },
        )
        .unwrap();
        assert_eq!(
            seen,
            vec![
                ("SELECT".to_string(), false, false),
                ("count".to_string(), true, false),
                ("lower".to_string(), true, false),
                ("name".to_string(), false, false),
                ("\"Quoted\"".to_string(), true, true),
                ("t".to_string(), false, false),
                ("col".to_string(), false, false),
                ("FROM".to_string(), false, false),
                ("t".to_string(), false, false),
            ]
        );
        // Dollar-quoted bodies and escaped quotes hide nothing that looks
        // like a call.
        let mut calls = Vec::new();
        words("SELECT $$nextval('s')$$, 'it''s(', $q$ f( $q$", |w| {
            if w.call {
                calls.push(w.text.to_string());
            }
            true
        })
        .unwrap();
        assert!(calls.is_empty(), "{calls:?}");
        // Early stop.
        let mut n = 0;
        words("a b c d", |_| {
            n += 1;
            n < 2
        })
        .unwrap();
        assert_eq!(n, 2);
        assert!(words("SELECT 'unterminated", |_| true).is_err());
    }
}

#[cfg(test)]
mod call_trivia_regressions {
    #[test]
    fn replay_function_identity_finds_calls_after_comments() {
        for sql in [
            "SELECT mutator/*gap*/()",
            "SELECT mutator -- gap\n()",
            "SELECT \"Mutator\" /* outer /* inner */ end */ ()",
        ] {
            let mut count = 0;
            super::words(sql, |word| {
                count += usize::from(word.call);
                true
            })
            .unwrap();
            assert_eq!(count, 1, "{sql}");
        }
    }
}

#[cfg(test)]
mod call_identity_tests {
    #[test]
    fn word_call_identity_sees_comment_trivia() {
        for sql in [
            "SELECT mutator/* gap */(1)",
            "SELECT mutator -- gap\n(1)",
            "SELECT mutator /* outer /* inner */ done */ (1)",
            "SELECT \"Mutator\" /* gap */ (1)",
        ] {
            let mut calls = Vec::new();
            super::words(sql, |word| {
                if word.call {
                    calls.push(word.text.to_owned());
                }
                true
            })
            .unwrap();
            assert_eq!(calls.len(), 1, "function call was hidden by trivia: {sql}");
        }
    }
}

/// Recognize the deliberately tiny scalar-literal admission grammar.
///
/// This pure predicate reads no configuration: TR, cache, edge and MCP trust
/// contracts stay independent. It accepts ASCII whitespace, SELECT, required
/// whitespace, 1..=10 decimal digits in int32 range, and an optional final
/// semicolon. Unsupported syntax declines admission without blocking native SQL.
/// Pass the actual SQL unchanged; this is not backend/catalog purity verification.
#[cfg(feature = "query-cache")]
pub(crate) fn literal_scalar_select(sql: &str) -> bool {
    let t = sql.trim_ascii();
    let core = t.strip_suffix(';').unwrap_or(t).trim_ascii_end();
    let Some(rest) = core.get(6..) else {
        return false;
    };
    if !core[..6].eq_ignore_ascii_case("SELECT")
        || !rest.as_bytes().first().is_some_and(u8::is_ascii_whitespace)
    {
        return false;
    }
    let literal = rest.trim_ascii();
    !literal.is_empty()
        && literal.len() <= 10
        && literal.bytes().all(|b| b.is_ascii_digit())
        && literal.parse::<u32>().is_ok_and(|n| n <= i32::MAX as u32)
}

#[cfg(test)]
#[cfg(all(test, feature = "query-cache"))]
mod literal_scalar_select_tests {
    #[test]
    fn literal_scalar_select_grammar_is_independent_and_bounded() {
        for sql in [
            "SELECT 42",
            "\tselect\n00042; \r\n",
            "SELECT 0",
            "SELECT 2147483647",
        ] {
            assert!(super::literal_scalar_select(sql), "{sql}");
        }
        for sql in [
            "SELECT 2147483648",
            "SELECT 00000000000",
            "SELECT -42",
            "SELECT +42",
            "SELECT 1 + 1",
            "SELECT 42::int",
            "SELECT 42 AS val",
            "SELECT $1",
            "SELECT '42'",
            "SELECT 42, 43",
            "SELECT 42 FROM t",
            "SELECT f()",
            "SELECT 42; SELECT 43",
            "SELECT 42 -- trailing",
            "/* hint */ SELECT 42",
            "SELECT/**/42",
            "SELECT42",
            "SELECT \u{0664}\u{0662}",
            "SELECT \u{2003}42",
            "",
        ] {
            assert!(!super::literal_scalar_select(sql), "{sql}");
        }
    }
}
