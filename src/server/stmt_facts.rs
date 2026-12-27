use super::*;

// Test-only tally of classifier evaluations performed on the CURRENT thread.
// `libtest` runs each test on its own thread, so the count is per-test and
// race-free; `StmtFacts` bumps it every time it actually walks the SQL, which
// is what lets the laziness contract be asserted rather than assumed.
#[cfg(test)]
thread_local! {
    static STMT_FACT_CLASSIFICATIONS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// Classifier evaluations performed on this thread so far (test-only).
#[cfg(test)]
pub(super) fn stmt_fact_classifications() -> usize {
    STMT_FACT_CLASSIFICATIONS.with(std::cell::Cell::get)
}

/// Tables the current explicit transaction wrote, staged for a commit-time
/// cache invalidation (C-02).
#[cfg(feature = "query-cache")]
#[derive(Debug, Default)]
pub(crate) struct TxCacheStage {
    pub(super) tables: Vec<String>,
    /// A statement whose tables could not be determined (DDL, `EXECUTE`,
    /// `COPY`, ...): the commit invalidates everything.
    pub(super) unknown: bool,
}

/// Cache invalidation owed by one observed request/response cycle (C-02).
#[cfg(feature = "query-cache")]
#[derive(Debug, Default, PartialEq, Eq)]
pub(super) struct CacheWork {
    /// Tables to invalidate: written now, or staged by a transaction that
    /// just committed.
    pub(super) tables: Vec<String>,
    /// Invalidate everything (a write with an unknown table set).
    pub(super) all: bool,
}

/// Journal-capture ops of one completed cycle, observed before its
/// `ReadyForQuery` reached the client (the cache generations already moved);
/// the journal is applied after the client write.
pub(super) struct ObservedCycle {
    pub(super) ops: Vec<crate::journal_capture::JournalOp>,
    /// Tables whose L2 entries to purge once the client has its answer.
    #[cfg(feature = "query-cache")]
    pub(super) purge: Vec<String>,
}

/// The cheap lexical facts about ONE simple-query statement, memoized so each
/// fact is derived AT MOST ONCE per message — and ONLY if a gate that is
/// actually enabled asks for it.
///
/// Every getter delegates to the classifier that already owned that decision
/// (`is_write_query`, `stmt_leaves_session_state`, `is_cacheable_read_sql`,
/// …), so the semantics are byte-identical. What changes is the number of
/// passes over the SQL: `forward_simple_query` used to re-derive several of
/// these two or three times for the same string (once per *call site*); it now
/// derives each at most once (once per *fact*).
///
/// The memo is deliberately LAZY. Each of these classifiers sat behind a
/// runtime gate that is OFF in the stock configuration —
/// `[pool_mode] skip_clean_reset = false`, `[cache] enabled = false`,
/// `[edge] enabled = false` — so a default proxy classified the leading
/// keyword once and nothing else. Computing the whole set up front would make
/// that default hot path do strictly MORE work than before, worst of all for
/// the big statements (bulk INSERT, large SELECT text) these classifiers scan
/// end to end. Every getter is therefore called from inside the very gate that
/// used to guard the classification, and short-circuits with it.
///
/// Facts describe the text they were computed from: `sql` is borrowed from the
/// message payload. When a routing-hint strip, a rewrite rule, or a tenant
/// transform replaces the SQL, the caller rebuilds the whole value on the final
/// text — which resets every memo cell — before any gate consults it.
///
/// Cells are `cfg`-gated to the features that consume them so the struct
/// carries no dead state in a minimal build.
#[derive(Debug)]
pub(super) struct StmtFacts<'a> {
    /// The statement text every cell is derived from. `""` when the payload
    /// is not UTF-8: the cells are then filled by [`Self::unreadable`].
    pub(super) sql: &'a str,
    /// `is_write_query`: routing-relevant write / transaction-control / SET.
    pub(super) is_write: Option<bool>,
    /// A `;` before the (optional) trailing one — i.e. the simple-query string
    /// carries more than one statement, so no leading-keyword classification
    /// can vouch for what follows.
    #[cfg(any(feature = "query-cache", feature = "edge-proxy"))]
    pub(super) has_interior_semicolon: Option<bool>,
    /// `stmt_leaves_session_state`: not provably session-neutral.
    #[cfg(any(feature = "pool-modes", feature = "edge-proxy"))]
    pub(super) leaves_session_state: Option<bool>,
    /// `is_cacheable_read_sql`: plain, deterministic, single-statement SELECT.
    #[cfg(any(feature = "query-cache", feature = "edge-proxy"))]
    pub(super) is_cacheable_read: Option<bool>,
    /// `standby_safe_read`: a read a standby may serve (only asked while
    /// reads are offloaded).
    pub(super) standby_read: Option<bool>,
}

impl<'a> StmtFacts<'a> {
    /// Facts for `sql`. Nothing is classified here — every cell is empty
    /// until a getter asks for it.
    pub(super) fn new(sql: &'a str) -> Self {
        Self {
            sql,
            is_write: None,
            #[cfg(any(feature = "query-cache", feature = "edge-proxy"))]
            has_interior_semicolon: None,
            #[cfg(any(feature = "pool-modes", feature = "edge-proxy"))]
            leaves_session_state: None,
            #[cfg(any(feature = "query-cache", feature = "edge-proxy"))]
            is_cacheable_read: None,
            standby_read: None,
        }
    }

    /// Facts for a simple `Query` message, borrowing the SQL straight out of
    /// the payload (the message is forwarded verbatim, so no copy is needed).
    pub(super) fn of_query(msg: &'a Message) -> Self {
        match crate::protocol::query_text(&msg.payload) {
            Some(sql) => Self::new(sql),
            None => Self::unreadable(&msg.payload),
        }
    }

    /// Facts for a simple `Query` message whose UTF-8 SQL slice was already
    /// validated by the caller (avoids repeating the NUL scan + UTF-8 check).
    pub(super) fn of_validated_query(msg: &'a Message, sql: Option<&'a str>) -> Self {
        match sql {
            Some(s) => Self::new(s),
            None => Self::unreadable(&msg.payload),
        }
    }

    /// Facts for text that is not UTF-8 (a `client_encoding` such as LATIN1).
    /// Its first word still tells a write. The facts that take the whole text
    /// get the answer that is safe for any statement: parked as clean, the
    /// connection would hand a `SET` with an accented value to the next client.
    fn unreadable(payload: &[u8]) -> Self {
        let text = String::from_utf8_lossy(payload);
        let core = crate::protocol::skip_leading_comments(&text);
        Self {
            is_write: Some(ProxyServer::is_write_query(core)),
            #[cfg(any(feature = "query-cache", feature = "edge-proxy"))]
            has_interior_semicolon: Some(true),
            #[cfg(any(feature = "pool-modes", feature = "edge-proxy"))]
            leaves_session_state: Some(true),
            #[cfg(any(feature = "query-cache", feature = "edge-proxy"))]
            is_cacheable_read: Some(false),
            standby_read: Some(false),
            ..Self::new("")
        }
    }

    /// The statement text the facts describe — so a gate that also needs the
    /// SQL itself does not re-walk the payload for its own copy.
    #[cfg(any(
        feature = "pool-modes",
        feature = "query-cache",
        feature = "edge-proxy",
        feature = "query-analytics",
        feature = "rate-limiting"
    ))]
    pub(super) fn sql(&self) -> &'a str {
        self.sql
    }

    /// Compute-on-first-use: run `classify` over the statement the first time
    /// a cell is read, remember the answer, never run it again.
    pub(super) fn memo<F: FnOnce(&str) -> bool>(
        cell: &mut Option<bool>,
        sql: &'a str,
        classify: F,
    ) -> bool {
        match *cell {
            Some(v) => v,
            None => {
                Self::note_classification();
                let v = classify(sql);
                *cell = Some(v);
                v
            }
        }
    }

    #[cfg(test)]
    pub(super) fn note_classification() {
        STMT_FACT_CLASSIFICATIONS.with(|c| c.set(c.get() + 1));
    }

    #[cfg(not(test))]
    #[inline(always)]
    pub(super) fn note_classification() {}

    /// See [`ProxyServer::is_write_query`].
    pub(super) fn is_write(&mut self) -> bool {
        Self::memo(&mut self.is_write, self.sql, ProxyServer::is_write_query)
    }

    /// See [`ProxyServer::stmt_has_interior_semicolon`].
    #[cfg(any(feature = "query-cache", feature = "edge-proxy"))]
    pub(super) fn has_interior_semicolon(&mut self) -> bool {
        Self::memo(
            &mut self.has_interior_semicolon,
            self.sql,
            ProxyServer::stmt_has_interior_semicolon,
        )
    }

    /// See [`ProxyServer::stmt_leaves_session_state`].
    #[cfg(any(feature = "pool-modes", feature = "edge-proxy"))]
    pub(super) fn leaves_session_state(&mut self) -> bool {
        Self::memo(
            &mut self.leaves_session_state,
            self.sql,
            ProxyServer::stmt_leaves_session_state,
        )
    }

    /// See [`ProxyServer::is_cacheable_read_sql_with`]: `volatile` is the
    /// result cache's scan (built-in list plus `extra_volatile_functions`).
    #[cfg(any(feature = "query-cache", feature = "edge-proxy"))]
    pub(super) fn is_cacheable_read(&mut self, volatile: &crate::sql_text::VolatileScan) -> bool {
        Self::memo(&mut self.is_cacheable_read, self.sql, |sql| {
            ProxyServer::is_cacheable_read_sql_with(sql, volatile)
        })
    }

    /// See [`ProxyServer::standby_safe_read`].
    pub(super) fn is_standby_read(&mut self, policy: &TrReadPolicy) -> bool {
        Self::memo(&mut self.standby_read, self.sql, |sql| {
            ProxyServer::standby_safe_read(sql, policy)
        })
    }
}

/// Memoized lexical facts for an extended-protocol prepared statement
/// (named in `stmt_registry`, or the session's current unnamed statement).
///
/// Built once per `Parse` definition and shared behind an `Arc`, so repeated
/// `Bind`s never re-parse `Parse` wire frames or re-scan stored SQL text for
/// `tr_bound`, `session_bound`, advisory-lock tracking, write routing, or
/// standby-read eligibility. Each `OnceLock` cell is populated lazily on first
/// ask so unused features/gates still pay zero work.
#[derive(Debug)]
pub(super) struct PreparedStmtFacts {
    /// Raw SQL bytes from the `Parse` payload when not valid UTF-8 (e.g. LATIN1),
    /// retained so byte-level classifiers (`tr_bound`, `takes_session_lock`) still
    /// classify accurately.
    raw_non_utf8: Option<Box<[u8]>>,
    /// Valid UTF-8 SQL text (`""` when `!is_utf8`).
    sql: Box<str>,
    is_utf8: bool,
    is_set_like: std::sync::OnceLock<bool>,
    is_write: std::sync::OnceLock<bool>,
    tr_bound: std::sync::OnceLock<super::ext_set::Bound>,
    session_bound_effect: std::sync::OnceLock<super::session_bound::Effect>,
    takes_advisory_lock: std::sync::OnceLock<bool>,
    releases_session_locks: std::sync::OnceLock<bool>,
    prepares: std::sync::OnceLock<bool>,
    standby_read: std::sync::OnceLock<bool>,
    plain_untracked_read: std::sync::OnceLock<bool>,
}

impl PreparedStmtFacts {
    /// Build a memoized facts handle from a `Parse` message payload
    /// (`stmt_name\0 query\0 param_count ...`).
    pub(super) fn from_parse_payload(payload: &[u8]) -> Arc<Self> {
        match ProxyServer::parse_payload_sql_bytes(payload) {
            Some(bytes) => match std::str::from_utf8(bytes) {
                Ok(text) => Self::from_sql(text),
                Err(_) => Arc::new(Self {
                    raw_non_utf8: Some(bytes.into()),
                    sql: "".into(),
                    is_utf8: false,
                    is_set_like: std::sync::OnceLock::new(),
                    is_write: std::sync::OnceLock::new(),
                    tr_bound: std::sync::OnceLock::new(),
                    session_bound_effect: std::sync::OnceLock::new(),
                    takes_advisory_lock: std::sync::OnceLock::new(),
                    releases_session_locks: std::sync::OnceLock::new(),
                    prepares: std::sync::OnceLock::new(),
                    standby_read: std::sync::OnceLock::new(),
                    plain_untracked_read: std::sync::OnceLock::new(),
                }),
            },
            None => Arc::new(Self {
                raw_non_utf8: None,
                sql: "".into(),
                is_utf8: false,
                is_set_like: std::sync::OnceLock::new(),
                is_write: std::sync::OnceLock::new(),
                tr_bound: std::sync::OnceLock::new(),
                session_bound_effect: std::sync::OnceLock::new(),
                takes_advisory_lock: std::sync::OnceLock::new(),
                releases_session_locks: std::sync::OnceLock::new(),
                prepares: std::sync::OnceLock::new(),
                standby_read: std::sync::OnceLock::new(),
                plain_untracked_read: std::sync::OnceLock::new(),
            }),
        }
    }

    /// Build a memoized facts handle from valid UTF-8 SQL text.
    pub(super) fn from_sql(sql: &str) -> Arc<Self> {
        Arc::new(Self {
            raw_non_utf8: None,
            sql: sql.into(),
            is_utf8: true,
            is_set_like: std::sync::OnceLock::new(),
            is_write: std::sync::OnceLock::new(),
            tr_bound: std::sync::OnceLock::new(),
            session_bound_effect: std::sync::OnceLock::new(),
            takes_advisory_lock: std::sync::OnceLock::new(),
            releases_session_locks: std::sync::OnceLock::new(),
            prepares: std::sync::OnceLock::new(),
            standby_read: std::sync::OnceLock::new(),
            plain_untracked_read: std::sync::OnceLock::new(),
        })
    }

    /// Whether the statement is a plain single read-only `SELECT` that the
    /// recovery journal never tracks.
    #[inline]
    pub(super) fn is_plain_untracked_read(&self) -> bool {
        *self.plain_untracked_read.get_or_init(|| {
            self.is_utf8 && crate::journal_capture::is_plain_untracked_simple_read(&self.sql)
        })
    }

    /// Valid UTF-8 SQL text, or `None` when the `Parse` payload was non-UTF-8
    /// or structurally truncated.
    #[inline]
    pub(super) fn sql(&self) -> Option<&str> {
        self.is_utf8.then_some(&self.sql)
    }

    fn raw_bytes(&self) -> Option<&[u8]> {
        if self.is_utf8 {
            Some(self.sql.as_bytes())
        } else {
            self.raw_non_utf8.as_deref()
        }
    }

    /// Whether the statement leads with `SET`, `RESET` or `DISCARD` (comments aside).
    pub(super) fn is_set_like(&self) -> bool {
        *self.is_set_like.get_or_init(|| {
            self.raw_bytes()
                .is_some_and(ProxyServer::tr_is_set_like_bytes)
        })
    }

    /// Routing-level write / transaction-control / `SET` classification,
    /// looking past leading SQL comments so comment tags never mask a write verb.
    pub(super) fn is_write(&self) -> bool {
        *self.is_write.get_or_init(|| {
            if self.is_utf8 {
                let core = crate::protocol::skip_leading_comments(&self.sql);
                ProxyServer::is_write_query(core)
                    || crate::protocol::leads_with_keyword(core.as_bytes(), "MERGE")
                    || crate::protocol::leads_with_keyword(core.as_bytes(), "CALL")
                    || crate::protocol::leads_with_keyword(core.as_bytes(), "DO")
            } else if let Some(raw) = self.raw_non_utf8.as_deref() {
                let lossy = String::from_utf8_lossy(raw);
                let core = crate::protocol::skip_leading_comments(&lossy);
                ProxyServer::is_write_query(core)
                    || crate::protocol::leads_with_keyword(core.as_bytes(), "MERGE")
                    || crate::protocol::leads_with_keyword(core.as_bytes(), "CALL")
                    || crate::protocol::leads_with_keyword(core.as_bytes(), "DO")
            } else {
                false
            }
        })
    }

    /// Extended-protocol `ext_set::Bound` classification, computed at most once
    /// per prepared statement instead of re-scanning wire bytes on every `Bind`.
    pub(super) fn tr_bound(&self) -> &super::ext_set::Bound {
        self.tr_bound.get_or_init(|| match self.raw_bytes() {
            Some(bytes) => ProxyServer::tr_bound(bytes),
            None => super::ext_set::Bound::Unknown,
        })
    }

    /// Effect on session-bound state (`TEMP_OBJECTS`, `HELD_CURSOR`, etc.).
    pub(super) fn session_bound_effect(&self) -> super::session_bound::Effect {
        *self.session_bound_effect.get_or_init(|| {
            if self.is_utf8 {
                super::session_bound::text_effect(&self.sql)
            } else {
                super::session_bound::Effect::default()
            }
        })
    }

    /// Whether executing this statement may acquire a session-level advisory lock.
    pub(super) fn takes_advisory_lock(&self) -> bool {
        *self.takes_advisory_lock.get_or_init(|| {
            self.raw_bytes()
                .is_some_and(ProxyServer::takes_session_lock)
        })
    }

    /// Whether a successful execution of this statement releases all
    /// session-level advisory locks (`pg_advisory_unlock_all()`, `DISCARD ALL`).
    pub(super) fn releases_session_locks(&self) -> bool {
        *self
            .releases_session_locks
            .get_or_init(|| self.is_utf8 && ProxyServer::releases_session_locks(&self.sql))
    }

    /// Whether executing this statement may modify SQL `PREPARE` state.
    pub(super) fn prepares(&self) -> bool {
        *self
            .prepares
            .get_or_init(|| self.is_utf8 && super::sql_prepared::may_change(&self.sql))
    }

    /// Whether executing this statement is a standby-safe read under `policy`.
    pub(super) fn standby_read(&self, policy: &TrReadPolicy) -> bool {
        *self
            .standby_read
            .get_or_init(|| self.is_utf8 && ProxyServer::standby_safe_read(&self.sql, policy))
    }
}

#[cfg(test)]
mod prepared_facts_tests {
    use super::*;

    fn parse_payload(name: &str, sql: &str) -> Vec<u8> {
        let mut out = Vec::new();
        out.extend_from_slice(name.as_bytes());
        out.push(0);
        out.extend_from_slice(sql.as_bytes());
        out.push(0);
        out.extend_from_slice(&[0, 0]);
        out
    }

    #[test]
    fn prepared_stmt_facts_memoizes_write_lock_unlock_and_tr_bound() {
        let unlock = PreparedStmtFacts::from_parse_payload(&parse_payload(
            "",
            "SELECT pg_advisory_unlock_all()",
        ));
        assert_eq!(unlock.sql(), Some("SELECT pg_advisory_unlock_all()"));
        assert!(!unlock.is_write());
        assert!(!unlock.takes_advisory_lock());
        assert!(unlock.releases_session_locks());
        assert_eq!(unlock.tr_bound(), &super::super::ext_set::Bound::Other);

        let lock = PreparedStmtFacts::from_parse_payload(&parse_payload(
            "l1",
            "SELECT pg_advisory_lock(7)",
        ));
        assert!(lock.takes_advisory_lock());
        assert!(!lock.releases_session_locks());

        let commented_write = PreparedStmtFacts::from_parse_payload(&parse_payload(
            "w1",
            "/* app=shop */ INSERT INTO items VALUES ($1)",
        ));
        assert!(commented_write.is_write());
        assert!(!commented_write.standby_read(&TrReadPolicy::default()));

        let set_stmt =
            PreparedStmtFacts::from_parse_payload(&parse_payload("s1", "SET work_mem = '16MB'"));
        assert!(set_stmt.is_set_like());
        assert!(set_stmt.is_write());
        assert_eq!(
            set_stmt.tr_bound(),
            &super::super::ext_set::Bound::Set("SET work_mem = '16MB'".to_string())
        );
    }
}
