//! Shared pooled backend connections for the non-PG-wire gateways (H-06).
//!
//! The HTTP SQL, MCP and GraphQL gateways used to dial and authenticate a fresh
//! `BackendClient` for every request (`BackendClient::connect`), paying TCP +
//! TLS + auth per call and creating a reconnect burst exactly when a backend is
//! already stressed. This pool keeps a small number of authenticated idle
//! clients per backend identity (host/port/user/db) and hands them back out,
//! validating liveness on checkout and dropping dead ones.
//!
//! Contract (see `docs/internal/H-06-interface-contract.md`):
//! - A checked-out client is owned by exactly one request for its duration.
//! - `release` returns it to the idle set after a successful, session-neutral
//!   statement ([`statement_is_session_neutral`]).
//! - `discard` drops a client whose request failed, whose SQL opened an
//!   explicit transaction, or that changed session state — a gateway request
//!   must never inherit another request's session.
//! - The pool is intentionally dumb: no eviction task. Bounded by
//!   `[limits] gateway_pool_max_idle` per identity; extras are dropped. Its
//!   reuse/discard/miss counters and idle gauge are exported per gateway on
//!   `/metrics` and `/metrics/prometheus` through [`GatewayPools`].

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use parking_lot::Mutex;

use crate::backend::{BackendClient, BackendConfig, BackendResult};

/// A tiny identity-keyed pool of authenticated backend clients.
///
/// Carries its own reuse/discard/miss counters (H-06 slice 1) so each
/// gateway's pool — the HTTP SQL, MCP and GraphQL gateways each own a
/// separate `BackendClientPool` instance — can report how effectively it is
/// avoiding a fresh dial per request. `idle_count` (below) doubles as the
/// idle gauge.
#[derive(Default)]
pub struct BackendClientPool {
    idle: Mutex<HashMap<String, Vec<BackendClient>>>,
    max_idle_per_key: usize,
    /// Checkouts that reused a pooled, live idle client.
    reuse_count: AtomicU64,
    /// Clients dropped rather than returned to (or taken from) the idle set:
    /// an explicit `discard()`, a dead idle candidate found during
    /// `acquire`, a `release()` above the per-identity idle ceiling, or a
    /// `release()` while pooling is disabled (`max_idle_per_key == 0`).
    discard_count: AtomicU64,
    /// Checkouts that found no reusable idle client and dialed a fresh one
    /// (including every checkout while pooling is disabled).
    miss_count: AtomicU64,
}

impl BackendClientPool {
    /// `max_idle_per_key` caps how many idle clients are retained per backend
    /// identity (0 disables pooling: every acquire dials).
    pub fn new(max_idle_per_key: usize) -> Self {
        Self {
            idle: Mutex::new(HashMap::new()),
            max_idle_per_key,
            reuse_count: AtomicU64::new(0),
            discard_count: AtomicU64::new(0),
            miss_count: AtomicU64::new(0),
        }
    }

    fn key(cfg: &BackendConfig) -> String {
        let tls_tag = match cfg.tls_mode {
            crate::backend::TlsMode::Disable => 0u8,
            crate::backend::TlsMode::Prefer => 1u8,
            crate::backend::TlsMode::Require => 2u8,
        };
        format!(
            "{}:{}:{}:{}:{}:{}",
            cfg.host,
            cfg.port,
            cfg.user,
            cfg.database.as_deref().unwrap_or(""),
            cfg.application_name.as_deref().unwrap_or(""),
            tls_tag,
        )
    }

    /// Check out a live client for `cfg`, reusing an idle one when possible.
    /// Dead idle clients are dropped and the next candidate (or a fresh dial)
    /// is tried.
    pub async fn acquire(&self, cfg: &BackendConfig) -> BackendResult<BackendClient> {
        if self.max_idle_per_key == 0 {
            self.miss_count.fetch_add(1, Ordering::Relaxed);
            return BackendClient::connect(cfg).await;
        }
        let key = Self::key(cfg);
        loop {
            let candidate = {
                let mut idle = self.idle.lock();
                idle.get_mut(&key).and_then(|v| v.pop())
            };
            match candidate {
                Some(client) if client.is_probably_alive() => {
                    self.reuse_count.fetch_add(1, Ordering::Relaxed);
                    return Ok(client);
                }
                Some(_dead) => {
                    self.discard_count.fetch_add(1, Ordering::Relaxed);
                    continue;
                }
                None => {
                    self.miss_count.fetch_add(1, Ordering::Relaxed);
                    return BackendClient::connect(cfg).await;
                }
            }
        }
    }

    /// Return a session-neutral, healthy client to the idle set (or drop it if
    /// the per-identity ceiling is reached, or pooling is disabled). A client
    /// whose server did not report an idle session after its last query is
    /// dropped: nobody else may inherit an open transaction.
    pub fn release(&self, cfg: &BackendConfig, client: BackendClient) {
        if self.max_idle_per_key == 0 || !client.is_idle() {
            self.discard_count.fetch_add(1, Ordering::Relaxed);
            return;
        }
        let key = Self::key(cfg);
        let mut idle = self.idle.lock();
        let list = idle.entry(key).or_default();
        if list.len() < self.max_idle_per_key {
            list.push(client);
        } else {
            self.discard_count.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// Drop a client that must not be reused (failed request, explicit
    /// transaction, or session-state change).
    pub fn discard(&self, client: BackendClient) {
        self.discard_count.fetch_add(1, Ordering::Relaxed);
        drop(client);
    }

    /// Number of idle clients retained (all identities) — the idle gauge.
    pub fn idle_count(&self) -> usize {
        self.idle.lock().values().map(Vec::len).sum()
    }

    /// Checkouts that reused a pooled, live idle client.
    pub fn reuse_count(&self) -> u64 {
        self.reuse_count.load(Ordering::Relaxed)
    }

    /// Clients dropped rather than returned to (or taken from) the idle set.
    /// See the field doc comment on `BackendClientPool::discard_count` for
    /// exactly which paths increment this.
    pub fn discard_count(&self) -> u64 {
        self.discard_count.load(Ordering::Relaxed)
    }

    /// Checkouts that found no reusable idle client and dialed a fresh one.
    pub fn miss_count(&self) -> u64 {
        self.miss_count.load(Ordering::Relaxed)
    }
}

/// Convenience alias used by the gateway constructors.
pub type SharedBackendPool = Arc<BackendClientPool>;

/// The daemon's three gateway pools, one per gateway so a pool's session
/// policy never leaks into another gateway.
/// Shared with the admin API for the pool metrics.
pub struct GatewayPools {
    pub mcp: SharedBackendPool,
    pub http: SharedBackendPool,
    pub graphql: SharedBackendPool,
}

impl GatewayPools {
    /// Each pool keeps at most `max_idle` idle clients per backend identity.
    pub fn new(max_idle: usize) -> Self {
        Self {
            mcp: Arc::new(BackendClientPool::new(max_idle)),
            http: Arc::new(BackendClientPool::new(max_idle)),
            graphql: Arc::new(BackendClientPool::new(max_idle)),
        }
    }

    /// `(gateway label, pool)` pairs, the label set being fixed.
    pub fn labelled(&self) -> [(&'static str, &BackendClientPool); 3] {
        [
            ("mcp", &self.mcp),
            ("http", &self.http),
            ("graphql", &self.graphql),
        ]
    }
}

impl std::fmt::Debug for BackendClientPool {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BackendClientPool")
            .field("max_idle_per_key", &self.max_idle_per_key)
            .field("idle_count", &self.idle_count())
            .field("reuse_count", &self.reuse_count())
            .field("discard_count", &self.discard_count())
            .field("miss_count", &self.miss_count())
            .finish()
    }
}

/// Built-in functions whose effect ends with the statement that calls them,
/// lower-case and sorted. A function that is not listed (`set_config`, the
/// advisory locks, `nextval`, `dblink_connect`, every user-defined one) may
/// leave something behind in the session.
const STATEMENT_FUNCTIONS: &[&str] = &[
    "abs",
    "acos",
    "acosh",
    "age",
    "any_value",
    "array_agg",
    "array_append",
    "array_cat",
    "array_dims",
    "array_fill",
    "array_length",
    "array_lower",
    "array_ndims",
    "array_position",
    "array_positions",
    "array_prepend",
    "array_remove",
    "array_replace",
    "array_to_json",
    "array_to_string",
    "array_upper",
    "ascii",
    "asin",
    "asinh",
    "atan",
    "atan2",
    "atanh",
    "avg",
    "bit_and",
    "bit_count",
    "bit_length",
    "bit_or",
    "bit_xor",
    "bool_and",
    "bool_or",
    "btrim",
    "cardinality",
    "cbrt",
    "ceil",
    "ceiling",
    "char_length",
    "character_length",
    "chr",
    "clock_timestamp",
    "coalesce",
    "col_description",
    "concat",
    "concat_ws",
    "convert",
    "convert_from",
    "convert_to",
    "corr",
    "cos",
    "cosh",
    "cosine_distance",
    "cot",
    "count",
    "covar_pop",
    "covar_samp",
    "cume_dist",
    "current_database",
    "current_schema",
    "current_schemas",
    "current_setting",
    "date",
    "date_bin",
    "date_part",
    "date_trunc",
    "decode",
    "degrees",
    "dense_rank",
    "div",
    "encode",
    "every",
    "exp",
    "extract",
    "factorial",
    "first_value",
    "floor",
    "format",
    "format_type",
    "gcd",
    "gen_random_uuid",
    "generate_series",
    "generate_subscripts",
    "get_bit",
    "get_byte",
    "greatest",
    "grouping",
    "has_column_privilege",
    "has_database_privilege",
    "has_schema_privilege",
    "has_table_privilege",
    "initcap",
    "inner_product",
    "isfinite",
    "json_agg",
    "json_array_elements",
    "json_array_elements_text",
    "json_array_length",
    "json_build_array",
    "json_build_object",
    "json_each",
    "json_each_text",
    "json_extract_path",
    "json_extract_path_text",
    "json_object",
    "json_object_agg",
    "json_object_keys",
    "json_populate_record",
    "json_populate_recordset",
    "json_strip_nulls",
    "json_to_record",
    "json_to_recordset",
    "json_typeof",
    "jsonb_agg",
    "jsonb_array_elements",
    "jsonb_array_elements_text",
    "jsonb_array_length",
    "jsonb_build_array",
    "jsonb_build_object",
    "jsonb_each",
    "jsonb_each_text",
    "jsonb_extract_path",
    "jsonb_extract_path_text",
    "jsonb_insert",
    "jsonb_object",
    "jsonb_object_agg",
    "jsonb_object_keys",
    "jsonb_path_exists",
    "jsonb_path_match",
    "jsonb_path_query",
    "jsonb_path_query_array",
    "jsonb_path_query_first",
    "jsonb_populate_record",
    "jsonb_populate_recordset",
    "jsonb_pretty",
    "jsonb_set",
    "jsonb_set_lax",
    "jsonb_strip_nulls",
    "jsonb_to_record",
    "jsonb_to_recordset",
    "jsonb_typeof",
    "justify_days",
    "justify_hours",
    "justify_interval",
    "l2_distance",
    "lag",
    "last_value",
    "lcm",
    "lead",
    "least",
    "left",
    "length",
    "ln",
    "log",
    "log10",
    "lower",
    "lpad",
    "ltrim",
    "make_date",
    "make_interval",
    "make_time",
    "make_timestamp",
    "make_timestamptz",
    "max",
    "md5",
    "min",
    "mod",
    "mode",
    "now",
    "nth_value",
    "ntile",
    "nullif",
    "num_nonnulls",
    "num_nulls",
    "numrange",
    "obj_description",
    "octet_length",
    "overlay",
    "percent_rank",
    "percentile_cont",
    "percentile_disc",
    "pg_backend_pid",
    "pg_column_size",
    "pg_database_size",
    "pg_get_constraintdef",
    "pg_get_expr",
    "pg_get_indexdef",
    "pg_get_userbyid",
    "pg_get_viewdef",
    "pg_indexes_size",
    "pg_is_in_recovery",
    "pg_relation_size",
    "pg_size_pretty",
    "pg_table_is_visible",
    "pg_table_size",
    "pg_total_relation_size",
    "pg_typeof",
    "phraseto_tsquery",
    "pi",
    "plainto_tsquery",
    "position",
    "pow",
    "power",
    "quote_ident",
    "quote_literal",
    "quote_nullable",
    "radians",
    "random",
    "rank",
    "regexp_count",
    "regexp_instr",
    "regexp_like",
    "regexp_match",
    "regexp_matches",
    "regexp_replace",
    "regexp_split_to_array",
    "regexp_split_to_table",
    "regexp_substr",
    "repeat",
    "replace",
    "reverse",
    "right",
    "round",
    "row_number",
    "row_to_json",
    "rpad",
    "rtrim",
    "scale",
    "sha224",
    "sha256",
    "sha384",
    "sha512",
    "shobj_description",
    "sign",
    "sin",
    "sinh",
    "split_part",
    "sqrt",
    "starts_with",
    "statement_timestamp",
    "stddev",
    "stddev_pop",
    "stddev_samp",
    "string_agg",
    "string_to_array",
    "string_to_table",
    "strpos",
    "substr",
    "substring",
    "sum",
    "tan",
    "tanh",
    "timezone",
    "to_char",
    "to_date",
    "to_hex",
    "to_json",
    "to_jsonb",
    "to_number",
    "to_regclass",
    "to_timestamp",
    "to_tsquery",
    "to_tsvector",
    "transaction_timestamp",
    "translate",
    "trim",
    "trim_array",
    "trim_scale",
    "trunc",
    "ts_headline",
    "ts_rank",
    "ts_rank_cd",
    "tsrange",
    "tstzrange",
    "unnest",
    "upper",
    "uuidv4",
    "uuidv7",
    "var_pop",
    "var_samp",
    "variance",
    "vector_dims",
    "vector_norm",
    "version",
    "websearch_to_tsquery",
    "width_bucket",
];

/// Reserved words of the SQL grammar that may stand before a `(`, lower-case
/// and sorted: no function can be called by one without quotes.
const WORDS_BEFORE_PAREN: &[&str] = &[
    "all",
    "and",
    "any",
    "array",
    "as",
    "between",
    "case",
    "cast",
    "check",
    "distinct",
    "else",
    "end",
    "except",
    "exists",
    "from",
    "group",
    "having",
    "in",
    "intersect",
    "into",
    "is",
    "join",
    "lateral",
    "like",
    "limit",
    "not",
    "offset",
    "on",
    "only",
    "or",
    "returning",
    "row",
    "select",
    "some",
    "symmetric",
    "then",
    "to",
    "union",
    "using",
    "values",
    "when",
    "where",
    "with",
];

/// Words that may stand before a `(` without being a function name only after
/// one of the pieces named here: elsewhere a function can have that name.
const CLAUSES_BEFORE_PAREN: &[(&str, &[&str])] = &[
    ("BY", &["GROUP", "ORDER", "PARTITION"]),
    ("CONFLICT", &["ON"]),
    ("EXPLAIN", &[""]),
    ("FILTER", &[")"]),
    ("MATERIALIZED", &["AS", "NOT"]),
    ("OVER", &[")"]),
    ("SETS", &["GROUPING"]),
];

fn listed(list: &[&str], word: &str) -> bool {
    let mut buf = [0u8; 32];
    let Some(lower) = buf.get_mut(..word.len()) else {
        return false;
    };
    lower.copy_from_slice(word.as_bytes());
    lower.make_ascii_lowercase();
    let lower: &[u8] = lower;
    list.binary_search_by(|entry| entry.as_bytes().cmp(lower))
        .is_ok()
}

/// May a gateway connection be returned to the pool after executing `sql`?
///
/// Only when the text shows that nothing of the statement outlives it: one
/// statement that reads or changes rows, explains or shows, and that calls
/// only the built-in functions of [`STATEMENT_FUNCTIONS`]. Everything else
/// runs on a connection that is then closed: transaction control, `SET`,
/// `PREPARE`, `LISTEN`, DDL, `CREATE TEMP TABLE` and `SELECT … INTO TEMP`,
/// several statements in one string, a call of a function of unknown effect,
/// and a text the backends may read differently. A comment hides none of it.
/// Such a statement therefore costs the next request a new connection, never
/// a session that another request has changed.
///
/// What the text does not show, such as a trigger or a view whose function
/// changes the session, is not seen.
pub fn statement_is_session_neutral(sql: &str) -> bool {
    use crate::protocol::starts_with_ci;
    use crate::sql_lex::{Piece, Pieces};
    const VERBS: [&str; 10] = [
        "SELECT", "INSERT", "UPDATE", "DELETE", "MERGE", "VALUES", "WITH", "TABLE", "EXPLAIN",
        "SHOW",
    ];
    let is = |word: &str, other: &str| word.eq_ignore_ascii_case(other);

    let mut verb = false;
    let mut ended = false;
    // The last word or quoted name (without its quotes), the name it is
    // qualified with, the piece before the whole name, and the last piece.
    let (mut name, mut schema, mut lead, mut before) = ("", "", "", "");
    // Whether the last piece is that name, and whether it was quoted.
    let (mut named, mut quoted) = (false, false);
    for (_, piece) in Pieces::new(sql) {
        let text = match piece {
            Piece::Space(_) | Piece::Comment(_) => continue,
            Piece::Rest(_) => return false,
            _ if ended => return false,
            Piece::Text(text) | Piece::Ident(text) => text,
            Piece::Str(_) | Piece::Dollar(..) | Piece::Number(_) => "'",
        };
        let is_quoted = matches!(piece, Piece::Ident(_));
        let is_word = is_quoted
            || text
                .bytes()
                .next()
                .is_some_and(crate::replay_sql::ident_start);
        // Texts whose words are not what they look like: a name with escapes
        // (`U&"…"`), and a number that runs into a word (`1INTO`).
        if (is_quoted && before == "&") || (!is_word && text.len() > 1 && !text.starts_with('$')) {
            return false;
        }
        if !verb {
            if text == "(" {
                continue;
            }
            if is_quoted || !VERBS.iter().any(|v| is(text, v)) {
                return false;
            }
            verb = true;
        }
        if is_word {
            let word = if is_quoted {
                &text[1..text.len() - 1]
            } else {
                text
            };
            // `CREATE` is reserved: `EXPLAIN ANALYZE CREATE TABLE … AS` runs it.
            if !is_quoted && before != "." && is(word, "CREATE") {
                return false;
            }
            // A temporary table, by its keywords or its schema.
            let temporary = !is_quoted
                && is(before, "INTO")
                && ["TEMP", "TEMPORARY", "LOCAL", "GLOBAL"]
                    .iter()
                    .any(|t| is(word, t));
            if temporary || starts_with_ci(word, "pg_temp") {
                return false;
            }
            if before == "." {
                schema = name;
            } else {
                (schema, lead) = ("", before);
            }
            (name, named, quoted, before) = (word, true, is_quoted, text);
            continue;
        }
        if text == ";" {
            ended = true;
        } else if text == "(" && named {
            // Not a call: `INTO t (a)`, `AS x (a)`, `WITH x (a)`, `::numeric (9)`.
            let declares = ["INTO", "AS", "WITH", "RECURSIVE", "::"]
                .iter()
                .any(|w| is(lead, w));
            let grammar = !quoted
                && schema.is_empty()
                && (listed(WORDS_BEFORE_PAREN, name)
                    || CLAUSES_BEFORE_PAREN
                        .iter()
                        .any(|(word, after)| is(name, word) && after.iter().any(|w| is(lead, w))));
            let known = (schema.is_empty() || is(schema, "pg_catalog"))
                && !(quoted && name.bytes().any(|c| c.is_ascii_uppercase()))
                && listed(STATEMENT_FUNCTIONS, name);
            if !(declares || grammar || known) {
                return false;
            }
        }
        named = false;
        // A cast, unlike the `:` of an array slice.
        before = if text == ":" && before == ":" {
            "::"
        } else {
            text
        };
    }
    verb
}

/// A test backend that answers every statement through a closure and keeps
/// what it was asked, over the simple and the extended protocol.
#[cfg(test)]
pub(crate) mod test_pg {
    use parking_lot::Mutex;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};

    /// The one cell of the answer, no row, or the message of an error.
    pub(crate) type Answer = Result<Option<&'static str>, &'static str>;

    pub(crate) struct TestPg {
        pub(crate) port: u16,
        pub(crate) connections: Arc<AtomicUsize>,
        /// Every statement, with `extended: ` before one sent as a `Parse`.
        log: Arc<Mutex<Vec<String>>>,
        task: tokio::task::JoinHandle<()>,
    }

    impl TestPg {
        pub(crate) fn log(&self) -> Vec<String> {
            self.log.lock().clone()
        }
    }

    impl Drop for TestPg {
        fn drop(&mut self) {
            self.task.abort();
        }
    }

    pub(crate) async fn spawn(answer: impl Fn(&str) -> Answer + Send + Sync + 'static) -> TestPg {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let log = Arc::new(Mutex::new(Vec::new()));
        let connections = Arc::new(AtomicUsize::new(0));
        let (seen, count) = (log.clone(), connections.clone());
        let answer = Arc::new(answer);
        let task = tokio::spawn(async move {
            while let Ok((sock, _)) = listener.accept().await {
                count.fetch_add(1, Ordering::SeqCst);
                let (seen, answer) = (seen.clone(), answer.clone());
                tokio::spawn(async move {
                    let _ = serve(sock, &seen, &*answer).await;
                });
            }
        });
        TestPg {
            port,
            connections,
            log,
            task,
        }
    }

    fn frame(tag: u8, body: &[u8]) -> Vec<u8> {
        let mut out = vec![tag];
        out.extend_from_slice(&(body.len() as u32 + 4).to_be_bytes());
        out.extend_from_slice(body);
        out
    }

    fn reply(answer: &Answer) -> Vec<u8> {
        match answer {
            Err(message) => {
                let body = format!("SERROR\0VERROR\0C42501\0M{message}\0\0");
                frame(b'E', body.as_bytes())
            }
            Ok(None) => frame(b'C', b"OK\0"),
            Ok(Some(cell)) => {
                let mut column = vec![0, 1, b'v', 0, 0, 0, 0, 0, 0, 0];
                column.extend_from_slice(&25u32.to_be_bytes());
                column.extend_from_slice(&[0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0, 0]);
                let mut row = vec![0, 1];
                row.extend_from_slice(&(cell.len() as u32).to_be_bytes());
                row.extend_from_slice(cell.as_bytes());
                let mut out = frame(b'T', &column);
                out.extend(frame(b'D', &row));
                out.extend(frame(b'C', b"SELECT 1\0"));
                out
            }
        }
    }

    async fn serve(
        mut sock: TcpStream,
        log: &Mutex<Vec<String>>,
        answer: &(impl Fn(&str) -> Answer + Send + Sync),
    ) -> std::io::Result<()> {
        loop {
            let len = sock.read_u32().await? as usize;
            let mut body = vec![0; len - 4];
            sock.read_exact(&mut body).await?;
            if body[..4] != 80_877_103u32.to_be_bytes() {
                break;
            }
            sock.write_all(b"N").await?;
        }
        let mut out = frame(b'R', &[0, 0, 0, 0]);
        out.extend(frame(b'Z', b"I"));
        sock.write_all(&out).await?;
        out.clear();
        let mut status = b'I';
        let mut parsed = String::new();
        loop {
            let tag = sock.read_u8().await?;
            let len = sock.read_u32().await? as usize;
            let mut body = vec![0; len - 4];
            sock.read_exact(&mut body).await?;
            match tag {
                b'X' => return Ok(()),
                b'Q' => {
                    let sql = String::from_utf8_lossy(&body[..body.len() - 1]).into_owned();
                    log.lock().push(sql.clone());
                    let answered = answer(&sql);
                    out.extend(reply(&answered));
                    status = match (&answered, status) {
                        (Ok(_), _) if sql.starts_with("BEGIN") => b'T',
                        (Ok(_), _) if sql.starts_with("ROLLBACK") => b'I',
                        (Err(_), b'T') => b'E',
                        _ => status,
                    };
                    out.extend(frame(b'Z', &[status]));
                }
                b'P' => {
                    let text = body.split(|&b| b == 0).nth(1).unwrap_or_default();
                    parsed = String::from_utf8_lossy(text).into_owned();
                    log.lock().push(format!("extended: {parsed}"));
                    out.extend(frame(b'1', &[]));
                }
                b'B' => out.extend(frame(b'2', &[])),
                b'E' => {
                    let answered = answer(&parsed);
                    if answered.is_err() && status == b'T' {
                        status = b'E';
                    }
                    if answered == Ok(None) {
                        out.extend(frame(b'n', &[]));
                    }
                    out.extend(reply(&answered));
                }
                b'S' => out.extend(frame(b'Z', &[status])),
                _ => {}
            }
            if matches!(tag, b'Q' | b'S') {
                sock.write_all(&out).await?;
                out.clear();
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::backend::TlsMode;
    use std::time::Duration;
    use tokio::net::{TcpListener, TcpStream};

    fn test_cfg() -> BackendConfig {
        BackendConfig {
            host: "127.0.0.1".into(),
            port: 1,
            user: "test".into(),
            password: None,
            database: Some("d".into()),
            application_name: Some("gateway-pool-test".into()),
            tls_mode: TlsMode::Disable,
            connect_timeout: Duration::from_millis(50),
            query_timeout: Duration::from_millis(50),
            tls_config: crate::backend::tls::default_client_config(),
        }
    }

    /// Only the server's word that the session is idle lets a client back in.
    #[tokio::test]
    async fn a_client_with_an_open_transaction_is_not_kept() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        for (status, kept) in [(b'I', 1), (b'T', 0), (b'E', 0)] {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let tcp = TcpStream::connect(listener.local_addr().unwrap())
                .await
                .unwrap();
            let (mut server, _) = listener.accept().await.unwrap();
            let mut client = BackendClient::from_tcp_for_test(tcp);
            let answer = async {
                let mut query = [0u8; 64];
                assert!(server.read(&mut query).await.unwrap() > 0);
                let mut reply = b"C\0\0\0\rSELECT 0\0Z\0\0\0\x05".to_vec();
                reply.push(status);
                server.write_all(&reply).await.unwrap();
            };
            let (result, ()) = tokio::join!(client.simple_query("SELECT 1"), answer);
            result.unwrap();
            let pool = BackendClientPool::new(4);
            pool.release(&test_cfg(), client);
            assert_eq!(pool.idle_count(), kept, "{}", status as char);
        }
        // An answer that never came says nothing about the session.
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let tcp = TcpStream::connect(listener.local_addr().unwrap())
            .await
            .unwrap();
        let (server, _) = listener.accept().await.unwrap();
        let mut client = BackendClient::from_tcp_for_test(tcp);
        drop(server);
        assert!(client.simple_query("SELECT 1").await.is_err());
        let pool = BackendClientPool::new(4);
        pool.release(&test_cfg(), client);
        assert_eq!(pool.idle_count(), 0);
    }

    async fn live_client() -> BackendClient {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let client_side = TcpStream::connect(addr).await.unwrap();
        let (server_side, _) = listener.accept().await.unwrap();
        // Keep the peer socket open for the lifetime of the test process so the
        // pooled client stays "probably alive".
        std::mem::forget(server_side);
        BackendClient::from_tcp_for_test(client_side)
    }

    #[tokio::test]
    async fn released_client_is_reused() {
        let pool = BackendClientPool::new(4);
        let cfg = test_cfg();

        pool.release(&cfg, live_client().await);
        assert_eq!(pool.idle_count(), 1);
        assert_eq!(pool.reuse_count(), 0);

        let first = pool.acquire(&cfg).await.unwrap();
        assert_eq!(pool.idle_count(), 0, "reuse must consume the idle entry");
        assert_eq!(
            pool.reuse_count(),
            1,
            "the acquire above must count as a reuse"
        );
        assert_eq!(pool.miss_count(), 0);
        assert_eq!(pool.discard_count(), 0);
        drop(first);
    }

    #[tokio::test]
    async fn pool_capacity_bounds_retention() {
        let pool = BackendClientPool::new(1);
        let cfg = test_cfg();
        pool.release(&cfg, live_client().await);
        pool.release(&cfg, live_client().await);
        assert_eq!(pool.idle_count(), 1, "second idle client must be dropped");
        assert_eq!(
            pool.discard_count(),
            1,
            "the release above the ceiling must count as a discard"
        );
    }

    #[tokio::test]
    async fn zero_capacity_disables_pooling() {
        let pool = BackendClientPool::new(0);
        let cfg = test_cfg();
        pool.release(&cfg, live_client().await);
        assert_eq!(pool.idle_count(), 0);
        assert_eq!(
            pool.discard_count(),
            1,
            "release with pooling disabled must count as a discard"
        );

        // acquire() on a disabled pool always dials fresh — a miss — whether
        // or not the dial itself succeeds.
        assert!(pool.acquire(&cfg).await.is_err());
        assert_eq!(pool.miss_count(), 1);
    }

    #[tokio::test]
    async fn acquire_on_empty_pool_counts_as_miss() {
        let pool = BackendClientPool::new(4);
        let cfg = test_cfg(); // port 1 — nothing listens there.
        assert!(
            pool.acquire(&cfg).await.is_err(),
            "no idle candidate and nothing listening on port 1"
        );
        assert_eq!(pool.miss_count(), 1);
        assert_eq!(pool.reuse_count(), 0);
        assert_eq!(pool.discard_count(), 0);
    }

    #[tokio::test]
    async fn acquire_drops_dead_idle_candidate_and_counts_it_as_discard() {
        let pool = BackendClientPool::new(4);
        let cfg = test_cfg();
        // A client whose peer has been dropped is no longer "probably alive"
        // — but the FIN is not guaranteed to be visible to `poll_peek`
        // instantly, even on loopback (see the identical wait loop in
        // `backend::stream::tests::test_is_probably_alive_detects_peer_close`),
        // so poll until it actually reads dead before handing it to the pool.
        let dead = {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let client_side = TcpStream::connect(addr).await.unwrap();
            let (server_side, _) = listener.accept().await.unwrap();
            drop(server_side); // peer gone: the socket is now dead.
            let client = BackendClient::from_tcp_for_test(client_side);
            for _ in 0..50 {
                if !client.is_probably_alive() {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            assert!(!client.is_probably_alive(), "peer close did not propagate");
            client
        };
        pool.release(&cfg, dead);
        assert_eq!(pool.idle_count(), 1);

        // acquire() must skip the dead candidate (counting it as a discard)
        // and fall through to a fresh dial (counting a miss), since nothing
        // listens on port 1.
        assert!(pool.acquire(&cfg).await.is_err());
        assert_eq!(pool.discard_count(), 1);
        assert_eq!(pool.miss_count(), 1);
        assert_eq!(pool.reuse_count(), 0);
    }

    #[tokio::test]
    async fn explicit_discard_counts() {
        let pool = BackendClientPool::new(4);
        pool.discard(live_client().await);
        assert_eq!(pool.discard_count(), 1);
        assert_eq!(pool.idle_count(), 0, "a discarded client is never pooled");
    }

    #[test]
    fn session_neutral_classifier() {
        // Plain autocommit SQL is reusable.
        assert!(statement_is_session_neutral("SELECT 1"));
        assert!(statement_is_session_neutral("  insert into t values (1); "));
        // Transaction control and session state are not.
        assert!(!statement_is_session_neutral("BEGIN"));
        assert!(!statement_is_session_neutral("START TRANSACTION"));
        assert!(!statement_is_session_neutral("COMMIT"));
        assert!(!statement_is_session_neutral("ROLLBACK;"));
        assert!(!statement_is_session_neutral("SET search_path = x"));
        assert!(!statement_is_session_neutral("DISCARD ALL"));
        assert!(!statement_is_session_neutral(
            "DECLARE c CURSOR FOR SELECT 1"
        ));
        assert!(!statement_is_session_neutral("CREATE TEMP TABLE t (x int)"));
        // Multi-statement strings can hide anything after the lead.
        assert!(!statement_is_session_neutral("SELECT 1; SET x = 1"));
    }

    #[test]
    fn the_word_lists_are_sorted_lower_case() {
        for list in [STATEMENT_FUNCTIONS, WORDS_BEFORE_PAREN] {
            assert!(list.windows(2).all(|w| w[0] < w[1]));
            assert!(list.iter().all(|w| w.len() <= 32 && listed(list, w)));
        }
        for outlives in [
            "set_config",
            "pg_advisory_lock",
            "nextval",
            "setval",
            "lo_open",
        ] {
            assert!(!listed(STATEMENT_FUNCTIONS, outlives), "{outlives}");
        }
    }

    /// A statement that may leave something behind closes its connection.
    #[test]
    fn a_statement_whose_effect_may_outlive_it_is_not_neutral() {
        for sql in [
            "SELECT set_config('app.user', 'bob', false)",
            "SELECT pg_catalog.set_config('app.user', 'bob', false)",
            r#"SELECT "set_config"('app.user', 'bob', false)"#,
            "SELECT set_config /* x */ ('app.user', 'bob', false)",
            "WITH x AS (SELECT set_config('a.b', 'c', false)) SELECT * FROM x",
            "SELECT pg_advisory_lock(1)",
            "SELECT pg_try_advisory_lock(1), count(*) FROM t",
            "SELECT my_function()",
            "SELECT * FROM my_function(1)",
            "SELECT my_schema.lower('x')",
            "SELECT filter(1)",
            "SELECT a[1:my_function(2)] FROM t",
            "INSERT INTO t (a) VALUES (my_function(1))",
            "INSERT INTO t (a) SELECT set_config('a.b', 'c', false)",
            "/* note */ SET search_path = x",
            "-- note\nBEGIN",
            "-- note\rBEGIN",
            "SELECT 1 -- note\r; SET x = 1",
            "SELECT 1 INTO TEMP kept",
            "SELECT 1 INTO TEMPORARY TABLE kept",
            "SELECT 1 INTO LOCAL TEMP kept",
            "SELECT 1INTO TEMP kept",
            "SELECT 1 INTO pg_temp.kept",
            "SELECT 1 INTO TABLE pg_temp.kept",
            r#"SELECT 1 INTO U&"pg\005ftemp".kept"#,
            "EXPLAIN ANALYZE CREATE TABLE kept AS SELECT 1",
            "PREPARE p AS SELECT 1",
            "LOAD 'auto_explain'",
            "LISTEN c",
            "ABORT",
            "END",
            "SAVEPOINT s",
            "DO $$ BEGIN PERFORM 1; END $$",
            "CALL p()",
            "EXECUTE p(1)",
            "",
        ] {
            assert!(!statement_is_session_neutral(sql), "{sql}");
        }
    }

    /// Plain reads and writes keep their pooled connection.
    #[test]
    fn plain_statements_are_neutral() {
        for sql in [
            "select a, count(*), now() from t where b in (1, 2) group by (a)",
            "SELECT coalesce(max(a), 0) FROM s.t WHERE created_at > now() - interval '1 day';",
            "/* app=web */ SELECT 1 -- done",
            "SELECT 'set_config(1)', \"set_config\" FROM t",
            "SELECT * FROM t WHERE EXISTS (SELECT 1 FROM u WHERE u.id = t.id)",
            "SELECT id::numeric(10, 2), CAST(a AS varchar(20)) FROM t",
            "SELECT * FROM unnest(ARRAY[1, 2]) AS x (a)",
            "SELECT row_number() OVER (PARTITION BY a ORDER BY b) FROM t",
            "WITH x (a) AS (SELECT 1) SELECT a FROM x",
            "INSERT INTO t (a, b) VALUES ($1, $2), ($3, $4) RETURNING id",
            r#"INSERT INTO "public"."t" ("a") VALUES ($1) RETURNING "a""#,
            "INSERT INTO templates (a) VALUES (1)",
            "INSERT INTO t (a) VALUES (1) ON CONFLICT (a) DO UPDATE SET a = excluded.a",
            "UPDATE t SET a = lower(a) WHERE id = 1",
            "DELETE FROM t WHERE id = ANY ($1)",
            "EXPLAIN (ANALYZE, FORMAT JSON) SELECT count(*) FROM t",
            "SHOW server_version",
            "(SELECT 1) UNION ALL (SELECT 2)",
        ] {
            assert!(statement_is_session_neutral(sql), "{sql}");
        }
    }
}
