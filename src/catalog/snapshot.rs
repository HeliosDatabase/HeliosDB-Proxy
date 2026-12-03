//! Out-of-band PostgreSQL catalog snapshot loader shared by schema routing's
//! auto-discovery (`[schema_routing] discover`) and the GraphQL gateway's
//! schema introspection (`[graphql_gateway] introspect`).
//!
//! [`discover_catalog`] opens a single `BEGIN ISOLATION LEVEL REPEATABLE READ
//! READ ONLY` ... `COMMIT` snapshot on a [`BackendClient`] so relations,
//! columns, indexes, and foreign keys are observed from one consistent catalog
//! view. Non-PostgreSQL engines (SQLSTATE `0A*`, `42*`, `XX000` or canned
//! non-matching column shapes) surface as [`CatalogError::Unsupported`].

use std::collections::HashMap;

use super::unsupported::{is_unsupported_sqlstate, UnsupportedBackend};
use crate::backend::{BackendClient, BackendError, QueryResult, TextValue};

/// Which relations a catalog snapshot read covers.
#[derive(Debug, Clone, Copy)]
pub enum CatalogScope<'a> {
    /// Every relation in these schemas (or every non-system schema when empty).
    Schemas(&'a [String]),
    /// Explicit relation names resolved via `pg_catalog.to_regclass` under the
    /// connection's `search_path` (unknown names are omitted).
    Tables(&'a [String]),
}

/// Which kinds of relation a catalog snapshot includes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RelationKinds {
    /// Ordinary tables, partitioned tables, materialized views, and foreign tables.
    Stored,
    /// Stored relation kinds plus views (`'v'`).
    StoredAndViews,
}

impl RelationKinds {
    fn sql(self) -> &'static str {
        match self {
            RelationKinds::Stored => "'r', 'p', 'm', 'f'",
            RelationKinds::StoredAndViews => "'r', 'p', 'm', 'f', 'v'",
        }
    }
}

/// PostgreSQL `pg_class.relkind` classification for a catalog relation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub enum RelationKind {
    /// Ordinary heap table (`'r'`).
    #[default]
    Table,
    /// Partitioned table (`'p'`).
    PartitionedTable,
    /// View (`'v'`).
    View,
    /// Materialized view (`'m'`).
    MaterializedView,
    /// Foreign table (`'f'`).
    ForeignTable,
    /// Any other `pg_class.relkind` code.
    Other(char),
}

impl RelationKind {
    /// Classify a single `pg_class.relkind` character.
    pub fn from_relkind(c: char) -> Self {
        match c {
            'r' => Self::Table,
            'p' => Self::PartitionedTable,
            'v' => Self::View,
            'm' => Self::MaterializedView,
            'f' => Self::ForeignTable,
            other => Self::Other(other),
        }
    }

    /// Return the underlying PostgreSQL `relkind` character.
    pub fn as_char(self) -> char {
        match self {
            Self::Table => 'r',
            Self::PartitionedTable => 'p',
            Self::View => 'v',
            Self::MaterializedView => 'm',
            Self::ForeignTable => 'f',
            Self::Other(c) => c,
        }
    }
}

impl From<char> for RelationKind {
    fn from(value: char) -> Self {
        Self::from_relkind(value)
    }
}

impl PartialEq<char> for RelationKind {
    fn eq(&self, other: &char) -> bool {
        self.as_char() == *other
    }
}

/// Consistent catalog snapshot loaded inside one `REPEATABLE READ READ ONLY`
/// transaction.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct CatalogSnapshot {
    /// Discovered relations ordered by `(schema, name)`.
    pub tables: Vec<TableMeta>,
}

/// Metadata for one relation in a [`CatalogSnapshot`].
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct TableMeta {
    /// Schema (`pg_namespace.nspname`).
    pub schema: String,
    /// Relation name (`pg_class.relname`).
    pub name: String,
    /// Relation kind (`pg_class.relkind`).
    pub kind: RelationKind,
    /// Estimated live rows (`GREATEST(n_live_tup, reltuples, 0)`).
    pub rows: u64,
    /// Sequential scans since statistics reset.
    pub seq_scans: u64,
    /// Index scans since statistics reset.
    pub idx_scans: u64,
    /// Tuples inserted + updated + deleted since statistics reset.
    pub writes: u64,
    /// Columns in `attnum` order.
    pub columns: Vec<ColumnMeta>,
    /// Indexes on this relation.
    pub indexes: Vec<IndexMeta>,
    /// Outgoing foreign-key constraints on this relation.
    pub foreign_keys: Vec<ForeignKeyMeta>,
}

impl TableMeta {
    /// Whether this relation holds pgvector embeddings: a `vector`, `halfvec`,
    /// or `sparsevec` column in any schema, or an `hnsw`/`ivfflat` vector index.
    pub fn has_vectors(&self) -> bool {
        self.columns.iter().any(|c| is_vector_type(&c.data_type))
            || self.indexes.iter().any(|i| is_vector_index(&i.method))
    }

    /// Primary-key column names in column order.
    pub fn primary_key(&self) -> Vec<String> {
        self.columns
            .iter()
            .filter(|c| c.primary_key)
            .map(|c| c.name.clone())
            .collect()
    }
}

/// Metadata for one relation column.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ColumnMeta {
    /// Column name (`pg_attribute.attname`).
    pub name: String,
    /// `pg_catalog.format_type(atttypid, atttypmod)` (e.g. `integer`,
    /// `extensions.vector(1536)`).
    pub data_type: String,
    /// Whether `attnotnull` is set.
    pub not_null: bool,
    /// Whether `atthasdef` is set.
    pub has_default: bool,
    /// Whether the column participates in the relation's primary key.
    pub primary_key: bool,
}

/// Metadata for one index on a relation.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct IndexMeta {
    /// Index relation name.
    pub name: String,
    /// Access method (`btree`, `hash`, `gin`, `gist`, `hnsw`, `ivfflat`, …).
    pub method: String,
    /// Indexed column names in key order (empty string for an expression key).
    pub columns: Vec<String>,
    /// Whether `indisunique` is set.
    pub unique: bool,
    /// Whether `indisprimary` is set.
    pub primary: bool,
}

/// Metadata for one foreign-key constraint on a relation.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ForeignKeyMeta {
    /// Constraint name (`pg_constraint.conname`).
    pub name: String,
    /// Referencing columns in key order.
    pub columns: Vec<String>,
    /// Referenced relation schema.
    pub ref_schema: String,
    /// Referenced relation name.
    pub ref_table: String,
    /// Referenced columns in key order.
    pub ref_columns: Vec<String>,
}

/// Type alias preserving `CatalogTable` naming for gateway callers.
pub type CatalogTable = TableMeta;
/// Type alias preserving `CatalogColumn` naming for gateway callers.
pub type CatalogColumn = ColumnMeta;
/// Type alias preserving `CatalogIndex` naming for gateway callers.
pub type CatalogIndex = IndexMeta;
/// Type alias preserving `CatalogForeignKey` naming for gateway callers.
pub type CatalogForeignKey = ForeignKeyMeta;

/// Failure returned by out-of-band catalog snapshot or dependency queries.
#[derive(Debug, thiserror::Error)]
pub enum CatalogError {
    /// The backend does not implement PostgreSQL's system catalogs or returned
    /// a canned non-matching column shape.
    #[error(transparent)]
    Unsupported(#[from] UnsupportedBackend),
    /// Transport, timeout, or transient backend execution failure.
    #[error("catalog query failed: {0}")]
    Backend(#[from] BackendError),
    /// A catalog row had a missing or unparseable value.
    #[error("unexpected catalog row: {0}")]
    Shape(String),
}

impl CatalogError {
    /// Whether the failure classifies the backend as lacking PostgreSQL catalog support.
    pub fn is_unsupported(&self) -> bool {
        matches!(self, Self::Unsupported(_))
    }
}

/// Whether `data_type` (a `pg_catalog.format_type` spelling) names a pgvector
/// column type (`vector`, `halfvec`, `sparsevec`) in any schema (e.g.
/// `vector(1536)`, `public.vector(3)`, `extensions.vector(1536)`,
/// `"my.schema"."halfvec"(16)`). Array types (`vector(3)[]`) return `false`.
pub fn is_vector_type(data_type: &str) -> bool {
    let trimmed = data_type.trim();
    if trimmed.is_empty() || trimmed.ends_with(']') {
        return false;
    }

    // Strip any trailing `(typmod)` outside double-quoted identifiers.
    let mut in_quotes = false;
    let mut paren_at = None;
    let bytes = trimmed.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'"' => {
                if in_quotes && bytes.get(i + 1) == Some(&b'"') {
                    i += 2;
                    continue;
                }
                in_quotes = !in_quotes;
            }
            b'(' if !in_quotes => {
                paren_at = Some(i);
                break;
            }
            _ => {}
        }
        i += 1;
    }
    if in_quotes {
        return false;
    }
    let qualified = match paren_at {
        Some(idx) => {
            if !trimmed.ends_with(')') {
                return false;
            }
            trimmed[..idx].trim()
        }
        None => trimmed,
    };

    // Strip any schema prefix on the last unquoted `.` (equivalent to
    // `base.rsplit('.').next().unwrap_or(base)` while respecting quoted
    // schema names containing dots such as `"my.schema".vector`).
    let qbytes = qualified.as_bytes();
    let mut last_dot = None;
    let mut j = 0;
    while j < qbytes.len() {
        match qbytes[j] {
            b'"' => {
                j += 1;
                while j < qbytes.len() {
                    if qbytes[j] == b'"' {
                        if qbytes.get(j + 1) == Some(&b'"') {
                            j += 2;
                            continue;
                        }
                        break;
                    }
                    j += 1;
                }
            }
            b'.' => last_dot = Some(j),
            _ => {}
        }
        j += 1;
    }

    let raw_type = match last_dot {
        Some(dot) => qualified[dot + 1..].trim(),
        None => qualified.trim(),
    };

    let unquoted: std::borrow::Cow<'_, str> =
        if raw_type.len() >= 2 && raw_type.starts_with('"') && raw_type.ends_with('"') {
            let inner = &raw_type[1..raw_type.len() - 1];
            let mut out = String::with_capacity(inner.len());
            let mut chars = inner.chars().peekable();
            while let Some(c) = chars.next() {
                if c == '"' {
                    if chars.peek() == Some(&'"') {
                        chars.next();
                        out.push('"');
                    } else {
                        return false;
                    }
                } else {
                    out.push(c);
                }
            }
            std::borrow::Cow::Owned(out)
        } else {
            std::borrow::Cow::Borrowed(raw_type)
        };

    ["vector", "halfvec", "sparsevec"]
        .iter()
        .any(|t| unquoted.eq_ignore_ascii_case(t))
}

/// Whether `method` is a pgvector index access method (`hnsw`, `ivfflat`).
pub fn is_vector_index(method: &str) -> bool {
    method.eq_ignore_ascii_case("hnsw") || method.eq_ignore_ascii_case("ivfflat")
}

/// Format `value` as a PostgreSQL escape-string literal (`E'…'`) with `'` and
/// `\` doubled so its meaning is independent of `standard_conforming_strings`.
pub fn escape_literal(value: &str) -> String {
    let mut out = String::with_capacity(value.len() + 3);
    out.push_str("E'");
    for c in value.chars() {
        match c {
            '\'' => out.push_str("''"),
            '\\' => out.push_str("\\\\"),
            c => out.push(c),
        }
    }
    out.push('\'');
    out
}

/// Optional subsections loaded alongside the base relation rows.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CatalogParts {
    /// Load columns and primary-key membership.
    pub columns: bool,
    /// Load index definitions.
    pub indexes: bool,
    /// Load foreign-key constraints.
    pub foreign_keys: bool,
}

impl CatalogParts {
    /// Load relations, columns, indexes, and foreign keys.
    pub const ALL: CatalogParts = CatalogParts {
        columns: true,
        indexes: true,
        foreign_keys: true,
    };
}

const SNAPSHOT_BEGIN_SQL: &str = "BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY";
const SNAPSHOT_COMMIT_SQL: &str = "COMMIT";
const SNAPSHOT_ROLLBACK_SQL: &str = "ROLLBACK";

fn relations_cte(scope: CatalogScope<'_>, kinds: RelationKinds, max_tables: usize) -> String {
    relations_cte_with_stats(scope, kinds, max_tables, true)
}

fn relations_cte_with_stats(
    scope: CatalogScope<'_>,
    kinds: RelationKinds,
    max_tables: usize,
    with_stats: bool,
) -> String {
    let filter = match scope {
        CatalogScope::Schemas([]) => {
            "n.nspname NOT IN ('information_schema', 'crdb_internal', 'citus', \
             'citus_internal', 'columnar', 'columnar_internal') \
             AND n.nspname !~ '^(pg_|hdb_|yb_|aurora_)'"
                .to_string()
        }
        CatalogScope::Schemas(schemas) => format!(
            "n.nspname IN ({})",
            schemas
                .iter()
                .map(|s| escape_literal(s))
                .collect::<Vec<_>>()
                .join(", ")
        ),
        CatalogScope::Tables([]) => "false".to_string(),
        CatalogScope::Tables(tables) => format!(
            "c.oid IN (SELECT pg_catalog.to_regclass(x)::pg_catalog.oid FROM (VALUES {}) AS v(x))",
            tables
                .iter()
                .map(|t| format!("({})", escape_literal(t)))
                .collect::<Vec<_>>()
                .join(", ")
        ),
    };
    if with_stats {
        format!(
            "WITH t AS (SELECT c.oid, n.nspname, c.relname, c.relkind, \
             GREATEST(COALESCE(s.n_live_tup, 0), c.reltuples::bigint, 0) AS est_rows, \
             COALESCE(s.seq_scan, 0) AS seq_scans, COALESCE(s.idx_scan, 0) AS idx_scans, \
             COALESCE(s.n_tup_ins, 0) + COALESCE(s.n_tup_upd, 0) + COALESCE(s.n_tup_del, 0) AS writes \
             FROM pg_catalog.pg_class c \
             JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
             LEFT JOIN pg_catalog.pg_stat_all_tables s ON s.relid = c.oid \
             WHERE c.relkind IN ({}) AND {filter} \
             ORDER BY est_rows DESC, n.nspname, c.relname LIMIT {max_tables}) ",
            kinds.sql()
        )
    } else {
        format!(
            "WITH t AS (SELECT c.oid, n.nspname, c.relname, c.relkind, \
             0::bigint AS est_rows, 0::bigint AS seq_scans, \
             0::bigint AS idx_scans, 0::bigint AS writes \
             FROM pg_catalog.pg_class c \
             JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
             WHERE c.relkind IN ({}) AND {filter} \
             ORDER BY n.nspname, c.relname LIMIT {max_tables}) ",
            kinds.sql()
        )
    }
}

pub(crate) fn tables_query(cte: &str) -> String {
    format!(
        "{cte}SELECT t.oid::text AS oid, t.nspname AS nspname, t.relname AS relname, \
         t.relkind::text AS relkind, t.est_rows::text AS est_rows, \
         t.seq_scans::text AS seq_scans, t.idx_scans::text AS idx_scans, \
         t.writes::text AS writes FROM t ORDER BY t.oid"
    )
}

pub(crate) fn columns_query(cte: &str) -> String {
    format!(
        "{cte}SELECT t.oid::text AS oid, a.attname AS attname, \
         pg_catalog.format_type(a.atttypid, a.atttypmod) AS data_type, \
         a.attnotnull AS not_null, a.atthasdef AS has_default, \
         EXISTS (SELECT 1 FROM pg_catalog.pg_index i \
         WHERE i.indrelid = t.oid AND i.indisprimary AND a.attnum = ANY (i.indkey)) AS primary_key \
         FROM t JOIN pg_catalog.pg_attribute a ON a.attrelid = t.oid \
         WHERE a.attnum > 0 AND NOT a.attisdropped ORDER BY t.oid, a.attnum"
    )
}

pub(crate) fn indexes_query(cte: &str) -> String {
    format!(
        "{cte}SELECT t.oid::text AS oid, i.relname AS relname, am.amname AS amname, \
         ix.indisunique AS is_unique, ix.indisprimary AS is_primary, \
         k.ord::text AS ord, COALESCE(a.attname, '') AS attname \
         FROM t JOIN pg_catalog.pg_index ix ON ix.indrelid = t.oid \
         JOIN pg_catalog.pg_class i ON i.oid = ix.indexrelid \
         JOIN pg_catalog.pg_am am ON am.oid = i.relam \
         CROSS JOIN LATERAL pg_catalog.unnest(ix.indkey::int2[]) WITH ORDINALITY AS k(attnum, ord) \
         LEFT JOIN pg_catalog.pg_attribute a ON a.attrelid = t.oid AND a.attnum = k.attnum \
         ORDER BY t.oid, i.relname, k.ord"
    )
}

pub(crate) fn foreign_keys_query(cte: &str) -> String {
    format!(
        "{cte}SELECT t.oid::text AS oid, con.conname AS conname, k.ord::text AS ord, \
         a.attname AS attname, fn.nspname AS ref_nspname, fc.relname AS ref_relname, \
         fa.attname AS ref_attname FROM t JOIN pg_catalog.pg_constraint con \
         ON con.conrelid = t.oid AND con.contype = 'f' \
         JOIN pg_catalog.pg_class fc ON fc.oid = con.confrelid \
         JOIN pg_catalog.pg_namespace fn ON fn.oid = fc.relnamespace \
         CROSS JOIN LATERAL generate_subscripts(con.conkey, 1) AS k(ord) \
         JOIN pg_catalog.pg_attribute a ON a.attrelid = con.conrelid AND a.attnum = con.conkey[k.ord] \
         JOIN pg_catalog.pg_attribute fa ON fa.attrelid = con.confrelid AND fa.attnum = con.confkey[k.ord] \
         ORDER BY t.oid, con.conname, k.ord"
    )
}

pub(crate) fn classify_backend_error(client: &BackendClient, err: BackendError) -> CatalogError {
    if let Some(code) = client.last_error_sqlstate() {
        if is_unsupported_sqlstate(code.as_bytes()) {
            return CatalogError::Unsupported(UnsupportedBackend::new(format!(
                "SQLSTATE {code}: {err}"
            )));
        }
    }
    CatalogError::Backend(err)
}

fn verify_select_shape(
    result: &QueryResult,
    what: &str,
    expected_arity: usize,
    first_col: &str,
) -> Result<(), CatalogError> {
    if result.columns.len() != expected_arity
        || !result.columns[0].name.eq_ignore_ascii_case(first_col)
    {
        let got: Vec<&str> = result.columns.iter().map(|c| c.name.as_str()).collect();
        return Err(CatalogError::Unsupported(UnsupportedBackend::new(format!(
            "{what}: expected {expected_arity} columns starting with {first_col:?}, got {got:?}"
        ))));
    }
    Ok(())
}

async fn query_checked(
    client: &mut BackendClient,
    sql: &str,
    what: &str,
    expected_arity: usize,
    first_col: &str,
) -> Result<QueryResult, CatalogError> {
    let res = client
        .simple_query(sql)
        .await
        .map_err(|e| classify_backend_error(client, e))?;
    verify_select_shape(&res, what, expected_arity, first_col)?;
    Ok(res)
}

/// Discover a consistent [`CatalogSnapshot`] of `scope` (at most `max_tables`,
/// largest estimated row count first) inside a single
/// `BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY` ... `COMMIT` transaction.
pub async fn discover_catalog(
    client: &mut BackendClient,
    scope: CatalogScope<'_>,
    kinds: RelationKinds,
    parts: CatalogParts,
    max_tables: usize,
) -> Result<CatalogSnapshot, CatalogError> {
    let mut active_tx = Some(SNAPSHOT_BEGIN_SQL);
    if let Err(err) = client
        .simple_query(SNAPSHOT_BEGIN_SQL)
        .await
        .map_err(|e| classify_backend_error(client, e))
    {
        match err {
            CatalogError::Unsupported(_) => {
                let _ = client.simple_query(SNAPSHOT_ROLLBACK_SQL).await;
                match client
                    .simple_query("BEGIN READ ONLY")
                    .await
                    .map_err(|e| classify_backend_error(client, e))
                {
                    Ok(_) => active_tx = Some("BEGIN READ ONLY"),
                    Err(CatalogError::Unsupported(_)) => {
                        let _ = client.simple_query(SNAPSHOT_ROLLBACK_SQL).await;
                        active_tx = None;
                    }
                    Err(other) => return Err(other),
                }
            }
            other => return Err(other),
        }
    }

    let limit = max_tables.max(1);
    let mut cte = relations_cte(scope, kinds, limit);
    let table_rows = match query_checked(client, &tables_query(&cte), "relations", 8, "oid").await {
        Ok(rows) => rows,
        Err(CatalogError::Unsupported(reason))
            if {
                let msg = reason.reason.to_ascii_lowercase();
                !msg.contains("pg_class")
                    && !msg.contains("pg_namespace")
                    && !msg.contains("expected ")
            } =>
        {
            if let Some(begin) = active_tx {
                let _ = client.simple_query(SNAPSHOT_ROLLBACK_SQL).await;
                client
                    .simple_query(begin)
                    .await
                    .map_err(|e| classify_backend_error(client, e))?;
            }
            cte = relations_cte_with_stats(scope, kinds, limit, false);
            match query_checked(client, &tables_query(&cte), "relations", 8, "oid").await {
                Ok(rows) => rows,
                Err(err) => {
                    if active_tx.is_some() {
                        let _ = client.simple_query(SNAPSHOT_ROLLBACK_SQL).await;
                    }
                    return Err(err);
                }
            }
        }
        Err(err) => {
            if active_tx.is_some() {
                let _ = client.simple_query(SNAPSHOT_ROLLBACK_SQL).await;
            }
            return Err(err);
        }
    };

    let mut tables = match parse_tables(&table_rows) {
        Ok(t) => t,
        Err(err) => {
            if active_tx.is_some() {
                let _ = client.simple_query(SNAPSHOT_ROLLBACK_SQL).await;
            }
            return Err(err);
        }
    };

    if !tables.is_empty() {
        let mut run_part = async |enabled: bool,
                                  sql: String,
                                  what: &str,
                                  arity: usize,
                                  apply: fn(
            &mut HashMap<String, TableMeta>,
            &QueryResult,
        ) -> Result<(), CatalogError>|
               -> Result<(), CatalogError> {
            if !enabled {
                return Ok(());
            }
            match query_checked(client, &sql, what, arity, "oid").await {
                Ok(rows) => {
                    if let Err(err) = apply(&mut tables, &rows) {
                        if active_tx.is_some() {
                            let _ = client.simple_query(SNAPSHOT_ROLLBACK_SQL).await;
                        }
                        return Err(err);
                    }
                    Ok(())
                }
                Err(CatalogError::Unsupported(_)) => {
                    // Recover the session out of an aborted transaction so the
                    // already-discovered tables (and any subsequent independent parts)
                    // survive partial catalog implementations.
                    if active_tx.take().is_some() {
                        let _ = client.simple_query(SNAPSHOT_ROLLBACK_SQL).await;
                    }
                    Ok(())
                }
                Err(err) => {
                    if active_tx.is_some() {
                        let _ = client.simple_query(SNAPSHOT_ROLLBACK_SQL).await;
                    }
                    Err(err)
                }
            }
        };

        run_part(
            parts.columns,
            columns_query(&cte),
            "columns",
            6,
            apply_columns,
        )
        .await?;
        run_part(
            parts.indexes,
            indexes_query(&cte),
            "indexes",
            7,
            apply_indexes,
        )
        .await?;
        run_part(
            parts.foreign_keys,
            foreign_keys_query(&cte),
            "foreign keys",
            7,
            apply_foreign_keys,
        )
        .await?;
    }

    if active_tx.is_some() {
        client
            .simple_query(SNAPSHOT_COMMIT_SQL)
            .await
            .map_err(|e| classify_backend_error(client, e))?;
    }

    let mut out: Vec<TableMeta> = tables.into_values().collect();
    out.sort_by(|a, b| (&a.schema, &a.name).cmp(&(&b.schema, &b.name)));
    Ok(CatalogSnapshot { tables: out })
}

/// Convenience wrapper returning the discovered [`TableMeta`] list directly.
pub async fn read_catalog(
    client: &mut BackendClient,
    scope: CatalogScope<'_>,
    kinds: RelationKinds,
    parts: CatalogParts,
    max_tables: usize,
) -> Result<Vec<TableMeta>, CatalogError> {
    Ok(discover_catalog(client, scope, kinds, parts, max_tables)
        .await?
        .tables)
}

fn cell<'r>(row: &'r [TextValue], i: usize, what: &str) -> Result<&'r str, CatalogError> {
    row.get(i)
        .and_then(TextValue::as_str)
        .ok_or_else(|| CatalogError::Shape(format!("{what}: column {i} missing or NULL")))
}

fn number(row: &[TextValue], i: usize, what: &str) -> Result<u64, CatalogError> {
    let text = cell(row, i, what)?;
    text.parse::<i64>()
        .map(|n| u64::try_from(n).unwrap_or(0))
        .map_err(|_| CatalogError::Shape(format!("{what}: {text:?} is not a number")))
}

fn flag(row: &[TextValue], i: usize, what: &str) -> Result<bool, CatalogError> {
    match cell(row, i, what)? {
        "t" | "true" => Ok(true),
        "f" | "false" => Ok(false),
        other => Err(CatalogError::Shape(format!(
            "{what}: {other:?} is not a boolean"
        ))),
    }
}

pub(crate) fn parse_tables(
    result: &QueryResult,
) -> Result<HashMap<String, TableMeta>, CatalogError> {
    let mut out = HashMap::with_capacity(result.rows.len());
    for row in &result.rows {
        let what = "relations";
        if row.len() != 8 {
            return Err(CatalogError::Shape(format!(
                "{what}: expected 8 fields, got {}",
                row.len()
            )));
        }
        let oid = cell(row, 0, what)?.to_string();
        let kind_char = cell(row, 3, what)?
            .chars()
            .next()
            .ok_or_else(|| CatalogError::Shape(format!("{what}: empty relkind")))?;
        out.insert(
            oid,
            TableMeta {
                schema: cell(row, 1, what)?.to_string(),
                name: cell(row, 2, what)?.to_string(),
                kind: RelationKind::from_relkind(kind_char),
                rows: number(row, 4, what)?,
                seq_scans: number(row, 5, what)?,
                idx_scans: number(row, 6, what)?,
                writes: number(row, 7, what)?,
                ..TableMeta::default()
            },
        );
    }
    Ok(out)
}

pub(crate) fn apply_columns(
    tables: &mut HashMap<String, TableMeta>,
    result: &QueryResult,
) -> Result<(), CatalogError> {
    for row in &result.rows {
        let what = "columns";
        if row.len() != 6 {
            return Err(CatalogError::Shape(format!(
                "{what}: expected 6 fields, got {}",
                row.len()
            )));
        }
        if let Some(table) = tables.get_mut(cell(row, 0, what)?) {
            table.columns.push(ColumnMeta {
                name: cell(row, 1, what)?.to_string(),
                data_type: cell(row, 2, what)?.to_string(),
                not_null: flag(row, 3, what)?,
                has_default: flag(row, 4, what)?,
                primary_key: flag(row, 5, what)?,
            });
        }
    }
    Ok(())
}

pub(crate) fn apply_indexes(
    tables: &mut HashMap<String, TableMeta>,
    result: &QueryResult,
) -> Result<(), CatalogError> {
    for row in &result.rows {
        let what = "indexes";
        if row.len() != 7 {
            return Err(CatalogError::Shape(format!(
                "{what}: expected 7 fields, got {}",
                row.len()
            )));
        }
        let Some(table) = tables.get_mut(cell(row, 0, what)?) else {
            continue;
        };
        let name = cell(row, 1, what)?;
        let column = cell(row, 6, what)?.to_string();
        match table.indexes.last_mut() {
            Some(index) if index.name == name => index.columns.push(column),
            _ => table.indexes.push(IndexMeta {
                name: name.to_string(),
                method: cell(row, 2, what)?.to_string(),
                unique: flag(row, 3, what)?,
                primary: flag(row, 4, what)?,
                columns: vec![column],
            }),
        }
    }
    Ok(())
}

pub(crate) fn apply_foreign_keys(
    tables: &mut HashMap<String, TableMeta>,
    result: &QueryResult,
) -> Result<(), CatalogError> {
    for row in &result.rows {
        let what = "foreign keys";
        if row.len() != 7 {
            return Err(CatalogError::Shape(format!(
                "{what}: expected 7 fields, got {}",
                row.len()
            )));
        }
        let Some(table) = tables.get_mut(cell(row, 0, what)?) else {
            continue;
        };
        let name = cell(row, 1, what)?;
        let column = cell(row, 3, what)?.to_string();
        let ref_column = cell(row, 6, what)?.to_string();
        match table.foreign_keys.last_mut() {
            Some(fk) if fk.name == name => {
                fk.columns.push(column);
                fk.ref_columns.push(ref_column);
            }
            _ => table.foreign_keys.push(ForeignKeyMeta {
                name: name.to_string(),
                columns: vec![column],
                ref_schema: cell(row, 4, what)?.to_string(),
                ref_table: cell(row, 5, what)?.to_string(),
                ref_columns: vec![ref_column],
            }),
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::backend::ColumnMeta as WireCol;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};

    fn result(rows: &[&[Option<&str>]]) -> QueryResult {
        QueryResult {
            columns: Vec::<WireCol>::new(),
            rows: rows
                .iter()
                .map(|r| {
                    r.iter()
                        .map(|c| match c {
                            Some(s) => TextValue::Text((*s).to_string()),
                            None => TextValue::Null,
                        })
                        .collect()
                })
                .collect(),
            command_tag: "SELECT".into(),
        }
    }

    async fn client_pair() -> (BackendClient, TcpStream) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (client, accepted) = tokio::join!(TcpStream::connect(addr), listener.accept());
        (
            BackendClient::from_tcp_for_test(client.unwrap()),
            accepted.unwrap().0,
        )
    }

    async fn read_query(peer: &mut TcpStream) -> String {
        let tag = peer.read_u8().await.unwrap();
        assert_eq!(tag, b'Q');
        let len = peer.read_u32().await.unwrap() as usize;
        let mut body = vec![0u8; len - 4];
        peer.read_exact(&mut body).await.unwrap();
        String::from_utf8(body.strip_suffix(&[0]).unwrap().to_vec()).unwrap()
    }

    fn frame(tag: u8, body: &[u8]) -> Vec<u8> {
        let mut out = vec![tag];
        out.extend_from_slice(&((body.len() + 4) as u32).to_be_bytes());
        out.extend_from_slice(body);
        out
    }

    fn send_cmd_complete(tag: &str, rfq: u8) -> Vec<u8> {
        let mut out = frame(b'C', format!("{tag}\0").as_bytes());
        out.extend_from_slice(&frame(b'Z', &[rfq]));
        out
    }

    fn send_rows(cols: &[&str], rows: &[&[&str]], rfq: u8) -> Vec<u8> {
        let mut desc = (cols.len() as u16).to_be_bytes().to_vec();
        for col in cols {
            desc.extend_from_slice(col.as_bytes());
            desc.push(0);
            desc.extend_from_slice(&0u32.to_be_bytes());
            desc.extend_from_slice(&0u16.to_be_bytes());
            desc.extend_from_slice(&25u32.to_be_bytes());
            desc.extend_from_slice(&(-1i16).to_be_bytes());
            desc.extend_from_slice(&(-1i32).to_be_bytes());
            desc.extend_from_slice(&0u16.to_be_bytes());
        }
        let mut out = frame(b'T', &desc);
        for row in rows {
            let mut d = (row.len() as u16).to_be_bytes().to_vec();
            for cell in *row {
                d.extend_from_slice(&(cell.len() as i32).to_be_bytes());
                d.extend_from_slice(cell.as_bytes());
            }
            out.extend_from_slice(&frame(b'D', &d));
        }
        out.extend_from_slice(&frame(b'C', format!("SELECT {}\0", rows.len()).as_bytes()));
        out.extend_from_slice(&frame(b'Z', &[rfq]));
        out
    }

    fn send_error(sqlstate: &[u8; 5], msg: &str, rfq: u8) -> Vec<u8> {
        let mut err = Vec::new();
        err.extend_from_slice(b"SERROR\0C");
        err.extend_from_slice(sqlstate);
        err.push(0);
        err.push(b'M');
        err.extend_from_slice(msg.as_bytes());
        err.extend_from_slice(b"\0\0");
        let mut out = frame(b'E', &err);
        out.extend_from_slice(&frame(b'Z', &[rfq]));
        out
    }

    #[test]
    fn literals_are_escaped_for_every_string_setting() {
        assert_eq!(escape_literal("orders"), "E'orders'");
        assert_eq!(escape_literal("o'b\\x"), "E'o''b\\\\x'");
    }

    #[test]
    fn vector_types_recognise_any_schema_and_quoted_identifiers() {
        for t in [
            "vector",
            "VECTOR(1536)",
            "halfvec(16)",
            "sparsevec(100)",
            "public.vector(3)",
            "extensions.vector(1536)",
            "extensions.halfvec(768)",
            "ai_ext.sparsevec(4096)",
            "\"extensions\".vector(1536)",
            "\"my.schema\".vector(1536)",
            "extensions.\"vector\"(1536)",
            "\"my.schema\".\"halfvec\"(16)",
            "\"my(schema)\".sparsevec(64)",
        ] {
            assert!(is_vector_type(t), "expected vector type: {t}");
        }
        for t in [
            "",
            "integer",
            "text",
            "vectorish",
            "extensions.vector_ops",
            "vector(3)[]",
            "extensions.vector(1536)[]",
            "character varying(10)",
            "\"unclosed.vector(3)",
        ] {
            assert!(!is_vector_type(t), "expected non-vector type: {t}");
        }
        assert!(is_vector_index("hnsw") && is_vector_index("IVFFLAT"));
        assert!(!is_vector_index("btree"));
    }

    #[test]
    fn rows_fold_into_tables_columns_indexes_and_foreign_keys() {
        let mut tables = parse_tables(&result(&[
            &[
                Some("16384"),
                Some("public"),
                Some("docs"),
                Some("r"),
                Some("5000"),
                Some("3"),
                Some("40"),
                Some("12"),
            ],
            &[
                Some("16390"),
                Some("public"),
                Some("authors"),
                Some("v"),
                Some("-1"),
                Some("0"),
                Some("0"),
                Some("0"),
            ],
        ]))
        .unwrap();
        apply_columns(
            &mut tables,
            &result(&[
                &[
                    Some("16384"),
                    Some("id"),
                    Some("bigint"),
                    Some("t"),
                    Some("t"),
                    Some("t"),
                ],
                &[
                    Some("16384"),
                    Some("embedding"),
                    Some("extensions.vector(1536)"),
                    Some("f"),
                    Some("f"),
                    Some("f"),
                ],
                &[
                    Some("16384"),
                    Some("author_id"),
                    Some("integer"),
                    Some("f"),
                    Some("f"),
                    Some("f"),
                ],
            ]),
        )
        .unwrap();
        apply_indexes(
            &mut tables,
            &result(&[&[
                Some("16384"),
                Some("docs_pkey"),
                Some("btree"),
                Some("t"),
                Some("t"),
                Some("1"),
                Some("id"),
            ]]),
        )
        .unwrap();
        apply_foreign_keys(
            &mut tables,
            &result(&[&[
                Some("16384"),
                Some("docs_author_fk"),
                Some("1"),
                Some("author_id"),
                Some("public"),
                Some("authors"),
                Some("id"),
            ]]),
        )
        .unwrap();
        let docs = &tables["16384"];
        assert_eq!(docs.kind, RelationKind::Table);
        assert_eq!(docs.kind, 'r');
        assert_eq!(docs.rows, 5000);
        assert_eq!(docs.primary_key(), vec!["id".to_string()]);
        assert!(docs.has_vectors());
        assert_eq!(tables["16390"].kind, RelationKind::View);
        assert_eq!(tables["16390"].rows, 0);
    }

    #[tokio::test]
    async fn discover_catalog_runs_in_single_repeatable_read_snapshot() {
        let (mut client, mut peer) = client_pair().await;
        let server = tokio::spawn(async move {
            assert_eq!(read_query(&mut peer).await, SNAPSHOT_BEGIN_SQL);
            peer.write_all(&send_cmd_complete("BEGIN", b'T'))
                .await
                .unwrap();

            let q1 = read_query(&mut peer).await;
            assert!(q1.contains("FROM pg_catalog.pg_class"), "{q1}");
            peer.write_all(&send_rows(
                &[
                    "oid",
                    "nspname",
                    "relname",
                    "relkind",
                    "est_rows",
                    "seq_scans",
                    "idx_scans",
                    "writes",
                ],
                &[&["16384", "public", "items", "r", "42", "1", "2", "3"]],
                b'T',
            ))
            .await
            .unwrap();

            let q2 = read_query(&mut peer).await;
            assert!(q2.contains("pg_catalog.format_type"), "{q2}");
            peer.write_all(&send_rows(
                &[
                    "oid",
                    "attname",
                    "data_type",
                    "not_null",
                    "has_default",
                    "primary_key",
                ],
                &[&["16384", "emb", "extensions.vector(1536)", "t", "f", "f"]],
                b'T',
            ))
            .await
            .unwrap();

            let q3 = read_query(&mut peer).await;
            assert!(q3.contains("pg_catalog.pg_index"), "{q3}");
            peer.write_all(&send_rows(
                &[
                    "oid",
                    "relname",
                    "amname",
                    "is_unique",
                    "is_primary",
                    "ord",
                    "attname",
                ],
                &[],
                b'T',
            ))
            .await
            .unwrap();

            let q4 = read_query(&mut peer).await;
            assert!(q4.contains("pg_catalog.pg_constraint"), "{q4}");
            peer.write_all(&send_rows(
                &[
                    "oid",
                    "conname",
                    "ord",
                    "attname",
                    "ref_nspname",
                    "ref_relname",
                    "ref_attname",
                ],
                &[],
                b'T',
            ))
            .await
            .unwrap();

            assert_eq!(read_query(&mut peer).await, SNAPSHOT_COMMIT_SQL);
            peer.write_all(&send_cmd_complete("COMMIT", b'I'))
                .await
                .unwrap();
        });

        let schemas = vec!["public".to_string()];
        let snap = discover_catalog(
            &mut client,
            CatalogScope::Schemas(&schemas),
            RelationKinds::Stored,
            CatalogParts::ALL,
            100,
        )
        .await
        .unwrap();
        server.await.unwrap();
        assert_eq!(snap.tables.len(), 1);
        assert_eq!(snap.tables[0].name, "items");
        assert!(snap.tables[0].has_vectors());
    }

    #[tokio::test]
    async fn discover_catalog_rolls_back_and_classifies_sqlstate_or_canned_shape_as_unsupported() {
        // 1. SQLSTATE 42P01 inside the snapshot -> ROLLBACK + Unsupported.
        let (mut client, mut peer) = client_pair().await;
        let server = tokio::spawn(async move {
            assert_eq!(read_query(&mut peer).await, SNAPSHOT_BEGIN_SQL);
            peer.write_all(&send_cmd_complete("BEGIN", b'T'))
                .await
                .unwrap();
            let _ = read_query(&mut peer).await;
            peer.write_all(&send_error(
                b"42P01",
                "relation \"pg_class\" does not exist",
                b'E',
            ))
            .await
            .unwrap();
            assert_eq!(read_query(&mut peer).await, SNAPSHOT_ROLLBACK_SQL);
            peer.write_all(&send_cmd_complete("ROLLBACK", b'I'))
                .await
                .unwrap();

            // 2. Canned reply with wrong column shape -> ROLLBACK + Unsupported.
            assert_eq!(read_query(&mut peer).await, SNAPSHOT_BEGIN_SQL);
            peer.write_all(&send_cmd_complete("BEGIN", b'T'))
                .await
                .unwrap();
            let _ = read_query(&mut peer).await;
            peer.write_all(&send_rows(&["inhrelid", "inhparent"], &[], b'T'))
                .await
                .unwrap();
            assert_eq!(read_query(&mut peer).await, SNAPSHOT_ROLLBACK_SQL);
            peer.write_all(&send_cmd_complete("ROLLBACK", b'I'))
                .await
                .unwrap();
        });

        let err1 = discover_catalog(
            &mut client,
            CatalogScope::Schemas(&[]),
            RelationKinds::Stored,
            CatalogParts::ALL,
            10,
        )
        .await
        .unwrap_err();
        assert!(err1.is_unsupported(), "{err1}");

        let err2 = discover_catalog(
            &mut client,
            CatalogScope::Schemas(&[]),
            RelationKinds::Stored,
            CatalogParts::ALL,
            10,
        )
        .await
        .unwrap_err();
        assert!(err2.is_unsupported(), "{err2}");
        server.await.unwrap();
    }
}
