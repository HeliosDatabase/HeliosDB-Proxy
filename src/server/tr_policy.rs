/// Side-effect-free functions whose answer is about the primary, or that
/// fail during recovery: a read calling one is never offloaded to a standby
/// (`[load_balancer] standby_reads`). Connection-identity functions such as
/// `inet_server_addr()` are not here — on a standby they truthfully describe
/// the server that ran the read.
pub(super) const STANDBY_UNSAFE_FUNCTIONS: &[&str] = &[
    "pg_current_snapshot",
    "pg_current_wal_flush_lsn",
    "pg_current_wal_insert_lsn",
    "pg_current_wal_lsn",
    "pg_current_xact_id",
    "pg_current_xact_id_if_assigned",
    "pg_export_snapshot",
    "pg_get_wal_replay_pause_state",
    "pg_is_in_recovery",
    "pg_is_wal_replay_paused",
    "pg_last_wal_receive_lsn",
    "pg_last_wal_replay_lsn",
    "pg_last_xact_replay_timestamp",
    "txid_current",
    "txid_current_if_assigned",
    "txid_current_snapshot",
];

/// Historical builtin spellings for explicit-trust policy test fixtures.
/// Runtime eligibility never infers purity from these names.
#[cfg(test)]
pub(super) const TR_PURE_BUILTINS: &[&str] = &[
    "abs",
    "acos",
    "acosh",
    "age",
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
    "cot",
    "count",
    "covar_pop",
    "covar_samp",
    "cume_dist",
    "current_database",
    "current_query",
    "current_schema",
    "current_schemas",
    "current_setting",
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
    "gcd",
    "gen_random_uuid",
    "generate_series",
    "generate_subscripts",
    "get_bit",
    "get_byte",
    "greatest",
    "has_column_privilege",
    "has_database_privilege",
    "has_function_privilege",
    "has_schema_privilege",
    "has_table_privilege",
    "inet_client_addr",
    "inet_client_port",
    "inet_server_addr",
    "inet_server_port",
    "initcap",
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
    "lag",
    "last_value",
    "lcm",
    "lead",
    "least",
    "left",
    "length",
    "ln",
    "localtime",
    "localtimestamp",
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
    "nlevel",
    "now",
    "nth_value",
    "ntile",
    "nullif",
    "num_nonnulls",
    "num_nulls",
    "obj_description",
    "octet_length",
    "overlay",
    "parse_ident",
    "percent_rank",
    "percentile_cont",
    "percentile_disc",
    "pg_backend_pid",
    "pg_client_encoding",
    "pg_column_size",
    "pg_conf_load_time",
    "pg_current_wal_flush_lsn",
    "pg_current_wal_insert_lsn",
    "pg_current_wal_lsn",
    "pg_database_size",
    "pg_get_constraintdef",
    "pg_get_expr",
    "pg_get_functiondef",
    "pg_get_indexdef",
    "pg_get_userbyid",
    "pg_get_viewdef",
    "pg_has_role",
    "pg_indexes_size",
    "pg_is_in_recovery",
    "pg_last_wal_receive_lsn",
    "pg_last_wal_replay_lsn",
    "pg_last_xact_replay_timestamp",
    "pg_postmaster_start_time",
    "pg_relation_size",
    "pg_size_bytes",
    "pg_size_pretty",
    "pg_sleep",
    "pg_sleep_for",
    "pg_sleep_until",
    "pg_table_size",
    "pg_total_relation_size",
    "pg_typeof",
    "pi",
    "position",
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
    "regr_avgx",
    "regr_avgy",
    "regr_count",
    "regr_intercept",
    "regr_r2",
    "regr_slope",
    "regr_sxx",
    "regr_sxy",
    "regr_syy",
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
    "set_bit",
    "set_byte",
    "sha224",
    "sha256",
    "sha384",
    "sha512",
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
    "timeofday",
    "to_ascii",
    "to_char",
    "to_date",
    "to_hex",
    "to_json",
    "to_jsonb",
    "to_number",
    "to_timestamp",
    "to_tsquery",
    "to_tsvector",
    "transaction_timestamp",
    "translate",
    "trim",
    "trim_scale",
    "trunc",
    "unnest",
    "upper",
    "var_pop",
    "var_samp",
    "variance",
    "version",
    "width_bucket",
    "xmlagg",
];

/// SQL keywords that can be followed by `(` without being a function call.
#[cfg(test)]
pub(super) const TR_CALL_KEYWORDS: &[&str] = &[
    "all",
    "and",
    "any",
    "array",
    "as",
    "asc",
    "between",
    "by",
    "case",
    "cast",
    "collate",
    "cross",
    "date",
    "desc",
    "distinct",
    "else",
    "end",
    "except",
    "exists",
    "filter",
    "first",
    "following",
    "for",
    "from",
    "full",
    "group",
    "having",
    "in",
    "inner",
    "intersect",
    "interval",
    "is",
    "join",
    "lateral",
    "least",
    "left",
    "limit",
    "natural",
    "not",
    "null",
    "nulls",
    "offset",
    "on",
    "or",
    "order",
    "outer",
    "over",
    "partition",
    "preceding",
    "range",
    "returning",
    "right",
    "row",
    "rows",
    "select",
    "some",
    "table",
    "then",
    "time",
    "timestamp",
    "unbounded",
    "union",
    "using",
    "values",
    "when",
    "where",
    "window",
    "with",
    "within",
];

/// Explicit operator trust for call-shaped read syntax (`tr_read_functions`).
#[derive(Debug, Default)]
pub struct TrReadPolicy {
    /// Lowercased extra function names treated as side-effect-free.
    pub(super) extra: std::collections::HashSet<String>,
}

impl TrReadPolicy {
    pub fn from_config(names: &[String]) -> Self {
        Self {
            extra: names.iter().map(|n| n.to_ascii_lowercase()).collect(),
        }
    }

    pub(super) fn allows_call(&self, name: &str) -> bool {
        // A spelling cannot prove which schema/signature the backend resolves.
        // Only an explicit operator assertion permits retry/offload of a call.
        if self.extra.is_empty() {
            return false;
        }
        // Names are ASCII identifiers by validation; fold without allocating
        // for the overwhelmingly common short case.
        let mut buf = [0u8; 64];
        let lower: &str = if name.len() <= buf.len() && name.is_ascii() {
            let b = &mut buf[..name.len()];
            b.copy_from_slice(name.as_bytes());
            b.make_ascii_lowercase();
            std::str::from_utf8(b).unwrap_or(name)
        } else {
            return self.extra.contains(&name.to_ascii_lowercase());
        };
        self.extra.contains(lower)
    }
}

/// One deferred session-GUC change inside an explicit transaction (TR-04).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum GucOp {
    /// A `SET` statement to replay verbatim.
    Set(String),
    /// `RESET <name>`: forget the variable.
    Reset(String),
    /// `RESET ALL`: forget every variable except `role` and
    /// `session_authorization`, which PostgreSQL's `RESET ALL` leaves alone.
    ResetAll,
    /// `DISCARD ALL`: forget every variable, role and session authorization
    /// included.
    DiscardAll,
}

/// TR-06: a bounded, order-sensitive digest of the frames a client observed
/// from one response. Recorded per statement while a transaction is being
/// captured for replay; recomputed over the replacement backend's response at
/// replay time and compared, so a replay never continues a transaction whose
/// earlier results came from a different snapshot.
pub(super) struct Observation {
    pub(super) hasher: std::collections::hash_map::DefaultHasher,
    pub(super) bytes: usize,
    pub(super) cap: usize,
    pub(super) overflow: bool,
    /// Whether the transaction the observed results belong to is open.
    pub(super) in_transaction: bool,
}

impl Observation {
    /// The observation of a request sent inside a transaction.
    pub(super) fn new(cap: usize) -> Self {
        Self {
            hasher: std::collections::hash_map::DefaultHasher::new(),
            bytes: 0,
            cap,
            overflow: false,
            in_transaction: true,
        }
    }

    /// The observation of a request sent outside a transaction, which may
    /// open one: many drivers send `BEGIN` and the first statement together.
    /// What follows the completion of `BEGIN` belongs to the transaction.
    pub(super) fn from_begin(cap: usize) -> Self {
        Self {
            in_transaction: false,
            ..Self::new(cap)
        }
    }

    fn records(session: &super::ClientSession) -> bool {
        use crate::config::TrMode;
        matches!(session.tr_mode, TrMode::Select | TrMode::Transaction)
    }

    fn of_request(session: &super::ClientSession, cap: usize) -> Self {
        if session
            .in_transaction
            .load(std::sync::atomic::Ordering::Relaxed)
        {
            Self::new(cap)
        } else {
            Self::from_begin(cap)
        }
    }

    /// The observation of the response that ends `session`'s request, going on
    /// from what [`Self::note_early`] saw of it. `None` unless the session's
    /// `tr_mode` records transactions.
    pub(super) fn of_response(session: &super::ClientSession, cap: usize) -> Option<Self> {
        Self::records(session)
            .then(|| Self::take_early(session).unwrap_or_else(|| Self::of_request(session, cap)))
    }

    /// Note whole frames the client is shown before its request ends: the
    /// output of a Flush. A replay sends the cycle at once and compares all of
    /// its results.
    pub(super) fn note_early(session: &super::ClientSession, cap: usize, frames: &[u8]) {
        if !Self::records(session) {
            return;
        }
        let mut early = session
            .early_observation
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let mut rest = frames;
        while let Some(&[tag, a, b, c, d]) = rest.first_chunk::<5>() {
            let (frame, next) = rest.split_at(1 + u32::from_be_bytes([a, b, c, d]) as usize);
            if Self::observes(tag) {
                early
                    .get_or_insert_with(|| Self::of_request(session, cap))
                    .note(frame);
            }
            rest = next;
        }
    }

    /// Take what [`Self::note_early`] has seen of the open request.
    pub(super) fn take_early(session: &super::ClientSession) -> Option<Self> {
        session
            .early_observation
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take()
    }

    /// Frames that carry what the client sees of a result, the rows of a
    /// `COPY ... TO STDOUT` (`d`) included. Notices, parameter status and
    /// notifications are asynchronous and excluded; ReadyForQuery is the
    /// recorder's own bookkeeping.
    pub(super) fn observes(mtype: u8) -> bool {
        matches!(mtype, b'T' | b'D' | b'C' | b'I' | b'd')
    }

    pub(super) fn note(&mut self, frame: &[u8]) {
        if !self.in_transaction {
            self.in_transaction = frame[0] == b'C'
                && frame.get(5..).is_some_and(|tag| {
                    ["BEGIN", "START"]
                        .iter()
                        .any(|word| crate::protocol::leads_with_keyword(tag, word))
                });
        }
        if self.overflow || !self.in_transaction || !Self::observes(frame[0]) {
            return;
        }
        if self.bytes.saturating_add(frame.len()) > self.cap {
            self.overflow = true;
            return;
        }
        use std::hash::Hasher as _;
        self.hasher.write(frame);
        self.bytes += frame.len();
    }

    /// `None` when the response exceeded the budget (unverifiable); otherwise a
    /// non-zero digest (zero is reserved for "none recorded"). Only meaningful
    /// once `in_transaction` is set.
    pub(super) fn finish(&self) -> Option<u64> {
        use std::hash::Hasher as _;
        (!self.overflow).then(|| self.hasher.finish().max(1))
    }
}
