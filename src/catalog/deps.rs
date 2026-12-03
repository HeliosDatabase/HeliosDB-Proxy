//! Recursive PostgreSQL catalog relation-dependency resolver (`pg_rewrite`,
//! `pg_depend`, `pg_policy`, `pg_inherits`, `pg_proc`) shared by in-band query
//! cache dependency resolution (`src/server/cache_deps.rs`) and out-of-band
//! gateway result caching (`BackendClient`).

use std::sync::Arc;

use super::dependency_name;
use super::snapshot::{classify_backend_error, CatalogError};
use super::unsupported::{error_sqlstate, is_unsupported_sqlstate, UnsupportedBackend};
use crate::backend::{BackendClient, TextValue};

/// PostgreSQL `FirstNormalObjectId` (`access/transam.h`): objects below this
/// OID belong to `pg_catalog` / template catalogs, never user base tables.
pub const FIRST_NORMAL_OBJECT_ID: u32 = 16_384;

/// Leading SQL comment tag identifying dependency-resolver queries in logs.
pub const RESOLVER_TAG: &str = "/*helios:deps v1*/";

/// Expected `RowDescription` columns `(name, type_oid)` of [`ResolverQuery`].
pub const RESOLVER_COLUMNS: [(&str, u32); 7] = [
    ("ord", 20),
    ("spelling", 25),
    ("root", 26),
    ("relkind", 18),
    ("relrowsecurity", 16),
    ("deps", 1009),
    ("opaque", 1009),
];

/// Default maximum dependency tables per relation for out-of-band callers.
const DEFAULT_OUT_OF_BAND_MAX_DEPS: usize = 64;

/// Catalog dependency-resolver query and wire parser.
#[derive(Debug, Clone)]
pub struct ResolverQuery {
    sql: String,
    spellings: Vec<String>,
    local_ctes: Vec<String>,
    max_deps: usize,
}

impl ResolverQuery {
    /// Build a resolver query for `spellings` with no local `WITH` CTE names,
    /// capping reported dependencies at `max_deps + 1` so overflows are visible.
    pub fn new(spellings: Vec<String>, max_deps: usize) -> Self {
        Self::with_ctes(spellings, Vec::new(), max_deps)
    }

    /// Build a resolver query for `spellings` where `local_ctes` lists the CTE
    /// names defined by `WITH [RECURSIVE] name AS (...)` in the statement.
    ///
    /// When `pg_catalog.to_regclass(spelling)` returns `NULL`, the spelling is
    /// benign (`opaque: false`) **only** when it matches `local_ctes`; any
    /// other `NULL` root (for example a set-returning function in `FROM srf()`)
    /// resolves as `opaque: true`.
    pub fn with_ctes(spellings: Vec<String>, local_ctes: Vec<String>, max_deps: usize) -> Self {
        let list = spellings
            .iter()
            .map(|s| format!("'{}'", s.replace('\'', "''")))
            .collect::<Vec<_>>()
            .join(",");
        let slice = max_deps.saturating_add(1);
        let sql = format!(
            "{RESOLVER_TAG} WITH RECURSIVE \
roots AS (SELECT n.ord, n.spelling, pg_catalog.to_regclass(n.spelling)::pg_catalog.oid AS root \
FROM pg_catalog.unnest(ARRAY[{list}]::pg_catalog.text[]) WITH ORDINALITY AS n(spelling, ord)), \
reach(root, rel) AS (SELECT root, root FROM roots WHERE root IS NOT NULL \
UNION \
SELECT r.root, e.next FROM reach r JOIN pg_catalog.pg_class c ON c.oid = r.rel \
CROSS JOIN LATERAL (\
SELECT d.refobjid AS next FROM pg_catalog.pg_rewrite w \
JOIN pg_catalog.pg_depend d ON d.classid = 'pg_catalog.pg_rewrite'::pg_catalog.regclass AND d.objid = w.oid \
AND d.refclassid = 'pg_catalog.pg_class'::pg_catalog.regclass \
WHERE c.relkind = 'v' AND w.ev_class = c.oid AND w.rulename = '_RETURN' \
UNION ALL \
SELECT d.refobjid FROM pg_catalog.pg_policy p \
JOIN pg_catalog.pg_depend d ON d.classid = 'pg_catalog.pg_policy'::pg_catalog.regclass AND d.objid = p.oid \
AND d.refclassid = 'pg_catalog.pg_class'::pg_catalog.regclass \
WHERE c.relrowsecurity AND p.polrelid = c.oid AND p.polcmd IN ('r', '*') \
UNION ALL \
SELECT i.inhrelid FROM pg_catalog.pg_inherits i WHERE i.inhparent = c.oid) e \
WHERE e.next <> c.oid), \
up(root, rel) AS (SELECT root, rel FROM reach \
UNION \
SELECT u.root, i.inhparent FROM up u JOIN pg_catalog.pg_inherits i ON i.inhrelid = u.rel), \
defs AS (SELECT r.root, 'pg_catalog.pg_rewrite'::pg_catalog.regclass AS classid, w.oid AS objid, \
w.ev_action::pg_catalog.text AS tree \
FROM reach r JOIN pg_catalog.pg_class c ON c.oid = r.rel AND c.relkind = 'v' \
JOIN pg_catalog.pg_rewrite w ON w.ev_class = c.oid AND w.rulename = '_RETURN' \
UNION ALL \
SELECT r.root, 'pg_catalog.pg_policy'::pg_catalog.regclass, p.oid, \
COALESCE(p.polqual::pg_catalog.text, '') \
FROM reach r JOIN pg_catalog.pg_class c ON c.oid = r.rel AND c.relrowsecurity \
JOIN pg_catalog.pg_policy p ON p.polrelid = c.oid AND p.polcmd IN ('r', '*')), \
opaque(root, why) AS (\
SELECT r.root, pg_catalog.format('relation %s relkind %s', r.rel::pg_catalog.regclass, c.relkind) \
FROM reach r JOIN pg_catalog.pg_class c ON c.oid = r.rel \
JOIN pg_catalog.pg_namespace cn ON cn.oid = c.relnamespace \
WHERE c.relkind NOT IN ('r', 'p', 'v', 'm') \
OR cn.nspname IN ('pg_catalog', 'information_schema', 'crdb_internal', 'citus', 'citus_internal', 'columnar', 'columnar_internal') \
OR cn.nspname ~ '^(pg_|hdb_|yb_|aurora_)' \
UNION ALL \
SELECT f.root, pg_catalog.format('%s %s', d.refclassid::pg_catalog.regclass, d.refobjid) \
FROM defs f JOIN pg_catalog.pg_depend d ON d.classid = f.classid AND d.objid = f.objid \
LEFT JOIN pg_catalog.pg_type t ON d.refclassid = 'pg_catalog.pg_type'::pg_catalog.regclass AND t.oid = d.refobjid \
WHERE d.refclassid NOT IN ('pg_catalog.pg_class'::pg_catalog.regclass, \
'pg_catalog.pg_type'::pg_catalog.regclass, 'pg_catalog.pg_collation'::pg_catalog.regclass) \
OR t.typtype = 'd' \
UNION ALL \
SELECT f.root, pg_catalog.format('function %s', p.oid::pg_catalog.regprocedure) \
FROM defs f CROSS JOIN LATERAL \
pg_catalog.regexp_matches(f.tree, ':(funcid|aggfnoid|winfnoid|opfuncid) ([0-9]+)', 'g') AS m(x) \
JOIN pg_catalog.pg_proc p ON p.oid = m.x[2]::pg_catalog.oid \
WHERE p.provolatile <> 'i' \
UNION ALL \
SELECT f.root, 'clock or sample node' FROM defs f \
WHERE f.tree ~ '[{{](SQLVALUEFUNCTION|TABLESAMPLECLAUSE)') \
SELECT o.ord, o.spelling, o.root, c.relkind, c.relrowsecurity, \
(SELECT (pg_catalog.array_agg(DISTINCT x.relname::pg_catalog.text))[1:{slice}] FROM up r \
JOIN pg_catalog.pg_class x ON x.oid = r.rel \
WHERE r.root = o.root AND x.relkind IN ('r', 'p', 'v', 'm')) AS deps, \
(SELECT pg_catalog.array_agg(DISTINCT q.why) FROM opaque q WHERE q.root = o.root) AS opaque \
FROM roots o LEFT JOIN pg_catalog.pg_class c ON c.oid = o.root ORDER BY o.ord"
        );
        Self {
            sql,
            spellings,
            local_ctes,
            max_deps,
        }
    }

    /// SQL statement text sent to PostgreSQL.
    pub fn sql(&self) -> &str {
        &self.sql
    }

    /// Relation spellings resolved by this query, in output row order.
    pub fn spellings(&self) -> &[String] {
        &self.spellings
    }

    /// Local CTE spellings exempted when `to_regclass` returns `NULL`.
    pub fn local_ctes(&self) -> &[String] {
        &self.local_ctes
    }

    /// Whether `spelling` is a local `WITH` CTE of the originating statement.
    pub fn is_local_cte(&self, spelling: &str) -> bool {
        self.local_ctes.iter().any(|cte| cte == spelling)
    }

    /// Encode this statement as a PostgreSQL simple `Query` (`'Q'`) wire frame.
    pub fn wire(&self) -> Vec<u8> {
        crate::protocol::QueryMessage {
            query: self.sql.clone(),
        }
        .encode()
        .encode()
        .to_vec()
    }

    /// Create a streaming wire-frame parser for this query's backend reply.
    pub fn parser(&self) -> ResolverParser<'_> {
        ResolverParser {
            query: self,
            columns: false,
            complete: false,
            refused: None,
            error: None,
            rows: Vec::with_capacity(self.spellings.len()),
        }
    }

    fn parse_fields(&self, row_index: usize, fields: &[Option<&str>; 7]) -> Option<Resolution> {
        let ord: usize = fields[0]?.parse().ok()?;
        let expected_spelling = self.spellings.get(row_index)?.as_str();
        if ord != row_index + 1 || fields[1]? != expected_spelling {
            return None;
        }
        let Some(root) = fields[2] else {
            // `to_regclass(spelling)` returned NULL: benign ONLY when `spelling`
            // is a local `WITH` CTE in the query. Otherwise (e.g. a set-returning
            // function `SELECT * FROM active_users_srf()`), mark opaque so the
            // cache never stores an un-invalidatable result.
            return Some(Resolution {
                deps: Arc::from([]),
                opaque: !self.is_local_cte(expected_spelling),
                overflow: false,
            });
        };
        root.parse::<u64>().ok()?;
        if fields[3].is_some_and(|kind| kind.len() != 1)
            || fields[4].is_some_and(|rls| rls != "t" && rls != "f")
        {
            return None;
        }
        let names = match fields[5] {
            Some(text) => text_array(text)?,
            None => Vec::new(),
        };
        let reasons = match fields[6] {
            Some(text) => text_array(text)?,
            None => Vec::new(),
        };
        let overflow = names.len() > self.max_deps;
        let mut deps: Vec<String> = names.iter().map(|name| dependency_name(name)).collect();
        deps.sort_unstable();
        deps.dedup();
        Some(Resolution {
            opaque: !reasons.is_empty() || deps.is_empty(),
            deps: Arc::from(deps),
            overflow,
        })
    }
}

/// Resolved base-table dependency set for one relation spelling.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Resolution {
    /// Sorted, deduplicated [`dependency_name`] keys of the relation and all
    /// relations reachable through its views, RLS policies, and partitions.
    pub deps: Arc<[String]>,
    /// True when the relation depends on non-invalidatable state (volatile/stable
    /// functions, foreign tables, sequences, catalog tables, SRFs, etc.).
    pub opaque: bool,
    /// True when the relation depends on more than `max_deps` relations.
    pub overflow: bool,
}

impl Resolution {
    /// Whether every dependency and flag of `self` is already covered by `other`.
    pub fn within(&self, other: &Resolution) -> bool {
        (!self.opaque || other.opaque)
            && (!self.overflow || other.overflow)
            && self
                .deps
                .iter()
                .all(|d| other.deps.binary_search(d).is_ok())
    }
}

/// Outcome of parsing a [`ResolverQuery`] wire reply.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ResolverReply {
    /// Successfully resolved every requested spelling in order.
    Resolved(Vec<Resolution>),
    /// Backend lacks PostgreSQL catalog support or returned a canned reply.
    Unsupported(String),
    /// Transient per-query failure (e.g. cancellation or timeout SQLSTATE).
    Failed(String),
}

/// Streaming wire-frame parser for [`ResolverQuery`] replies.
pub struct ResolverParser<'q> {
    query: &'q ResolverQuery,
    columns: bool,
    complete: bool,
    refused: Option<&'static str>,
    error: Option<String>,
    rows: Vec<Resolution>,
}

impl ResolverParser<'_> {
    /// Feed one backend wire frame (excluding `ReadyForQuery` and async notices).
    pub fn frame(&mut self, tag: u8, body: &[u8]) {
        match tag {
            b'E' => {
                if self.error.is_none() {
                    self.error = Some(error_sqlstate(body).map_or_else(
                        || "unknown".to_string(),
                        |code| String::from_utf8_lossy(code).into_owned(),
                    ));
                }
            }
            _ if self.error.is_some() || self.refused.is_some() => {}
            b'T' if !self.columns && !self.complete => {
                if !resolver_columns(body) {
                    self.refused = Some("its columns are not the resolver's");
                }
                self.columns = true;
            }
            b'D' if self.columns && !self.complete => match self.row(body) {
                Some(resolution) => self.rows.push(resolution),
                None => self.refused = Some("a row is not the resolver's"),
            },
            b'C' if self.columns && !self.complete => {
                if body != format!("SELECT {}\0", self.rows.len()).as_bytes() {
                    self.refused = Some("its completion is not the resolver's");
                }
                self.complete = true;
            }
            _ => self.refused = Some("a frame out of place"),
        }
    }

    fn row(&self, body: &[u8]) -> Option<Resolution> {
        let fields = data_row(body)?;
        self.query.parse_fields(self.rows.len(), &fields)
    }

    /// Finalize the reply once `ReadyForQuery` arrives.
    pub fn finish(self) -> ResolverReply {
        if let Some(code) = self.error {
            return if is_unsupported_sqlstate(code.as_bytes()) {
                ResolverReply::Unsupported(format!("SQLSTATE {code}"))
            } else {
                ResolverReply::Failed(code)
            };
        }
        if let Some(why) = self.refused {
            return ResolverReply::Unsupported(why.to_string());
        }
        if !self.complete || self.rows.len() != self.query.spellings.len() {
            return ResolverReply::Unsupported("its rows are not one per relation".to_string());
        }
        ResolverReply::Resolved(self.rows)
    }
}

/// Out-of-band helper resolving `spellings` over a [`BackendClient`] using the
/// exact same recursive `pg_depend`/`pg_rewrite`/`pg_policy`/`pg_inherits` SQL
/// and row parser as in-band `cache_deps` (for gateway result caches).
pub async fn resolve_relation_dependencies(
    client: &mut BackendClient,
    spellings: &[String],
) -> Result<Vec<Resolution>, CatalogError> {
    resolve_relation_dependencies_with(client, spellings, &[], DEFAULT_OUT_OF_BAND_MAX_DEPS).await
}

/// Out-of-band dependency resolver with explicit `local_ctes` and `max_deps`.
pub async fn resolve_relation_dependencies_with(
    client: &mut BackendClient,
    spellings: &[String],
    local_ctes: &[String],
    max_deps: usize,
) -> Result<Vec<Resolution>, CatalogError> {
    if spellings.is_empty() {
        return Ok(Vec::new());
    }
    let query = ResolverQuery::with_ctes(spellings.to_vec(), local_ctes.to_vec(), max_deps);
    let result = client
        .simple_query(query.sql())
        .await
        .map_err(|e| classify_backend_error(client, e))?;

    if result.columns.len() != RESOLVER_COLUMNS.len()
        || result
            .columns
            .iter()
            .zip(RESOLVER_COLUMNS.iter())
            .any(|(got, (want_name, want_oid))| {
                got.name != *want_name || (got.type_oid != 0 && got.type_oid != *want_oid)
            })
    {
        return Err(CatalogError::Unsupported(UnsupportedBackend::new(
            "its columns are not the resolver's",
        )));
    }

    if result.command_tag != format!("SELECT {}", spellings.len())
        || result.rows.len() != spellings.len()
    {
        return Err(CatalogError::Unsupported(UnsupportedBackend::new(
            "its rows are not one per relation",
        )));
    }

    let mut out = Vec::with_capacity(spellings.len());
    for (idx, row) in result.rows.iter().enumerate() {
        if row.len() != RESOLVER_COLUMNS.len() {
            return Err(CatalogError::Unsupported(UnsupportedBackend::new(
                "a row is not the resolver's",
            )));
        }
        let fields: [Option<&str>; 7] = [
            row[0].as_str(),
            row[1].as_str(),
            row[2].as_str(),
            row[3].as_str(),
            row[4].as_str(),
            row[5].as_str(),
            row[6].as_str(),
        ];
        let _ = TextValue::Null;
        let Some(res) = query.parse_fields(idx, &fields) else {
            return Err(CatalogError::Unsupported(UnsupportedBackend::new(
                "a row is not the resolver's",
            )));
        };
        out.push(res);
    }
    Ok(out)
}

fn resolver_columns(body: &[u8]) -> bool {
    if body.get(..2) != Some(&(RESOLVER_COLUMNS.len() as u16).to_be_bytes()) {
        return false;
    }
    let mut rest = &body[2..];
    for (name, oid) in RESOLVER_COLUMNS {
        let Some(end) = rest.iter().position(|&b| b == 0) else {
            return false;
        };
        if &rest[..end] != name.as_bytes() {
            return false;
        }
        rest = &rest[end + 1..];
        let Some(meta) = rest.get(..18) else {
            return false;
        };
        if meta[6..10] != oid.to_be_bytes() || meta[16..18] != [0, 0] {
            return false;
        }
        rest = &rest[18..];
    }
    rest.is_empty()
}

fn data_row(body: &[u8]) -> Option<[Option<&str>; 7]> {
    if body.get(..2)? != (RESOLVER_COLUMNS.len() as u16).to_be_bytes() {
        return None;
    }
    let mut rest = &body[2..];
    let mut fields: [Option<&str>; 7] = [None; 7];
    for slot in &mut fields {
        let len = i32::from_be_bytes(rest.get(..4)?.try_into().ok()?);
        rest = &rest[4..];
        if len < 0 {
            continue;
        }
        let len = len as usize;
        *slot = Some(std::str::from_utf8(rest.get(..len)?).ok()?);
        rest = &rest[len..];
    }
    rest.is_empty().then_some(fields)
}

/// Parse a one-dimensional PostgreSQL `text[]` literal (`{a,"b c","d\"e"}`),
/// rejecting bounds prefixes, nested arrays, or `NULL` elements.
pub(crate) fn text_array(text: &str) -> Option<Vec<String>> {
    let inner = text.strip_prefix('{')?.strip_suffix('}')?;
    let mut out = Vec::new();
    if inner.is_empty() {
        return Some(out);
    }
    let mut chars = inner.chars().peekable();
    loop {
        match chars.peek()? {
            '{' | '}' => return None,
            '"' => {
                chars.next();
                let mut elem = String::new();
                loop {
                    match chars.next()? {
                        '\\' => elem.push(chars.next()?),
                        '"' => match chars.peek() {
                            Some('"') => {
                                chars.next();
                                elem.push('"');
                            }
                            None | Some(',') => break,
                            Some(_) => return None,
                        },
                        c => elem.push(c),
                    }
                }
                out.push(elem);
            }
            _ => {
                let mut elem = String::new();
                while let Some(&c) = chars.peek() {
                    if c == ',' {
                        break;
                    }
                    if c == '"' || c == '\\' || c == '{' || c == '}' {
                        return None;
                    }
                    chars.next();
                    elem.push(c);
                }
                if elem.is_empty() || elem == "NULL" {
                    return None;
                }
                out.push(elem);
            }
        }
        match chars.next() {
            None => return Some(out),
            Some(',') => {
                chars.peek()?;
            }
            Some(_) => return None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};

    fn desc_body(columns: &[(&str, u32)]) -> Vec<u8> {
        let mut body = (columns.len() as u16).to_be_bytes().to_vec();
        for (name, oid) in columns {
            body.extend_from_slice(name.as_bytes());
            body.push(0);
            body.extend_from_slice(&0u32.to_be_bytes());
            body.extend_from_slice(&0u16.to_be_bytes());
            body.extend_from_slice(&oid.to_be_bytes());
            body.extend_from_slice(&(-1i16).to_be_bytes());
            body.extend_from_slice(&(-1i32).to_be_bytes());
            body.extend_from_slice(&0u16.to_be_bytes());
        }
        body
    }

    fn row_body(fields: &[Option<&str>]) -> Vec<u8> {
        let mut body = (fields.len() as u16).to_be_bytes().to_vec();
        for f in fields {
            match f {
                Some(s) => {
                    body.extend_from_slice(&(s.len() as i32).to_be_bytes());
                    body.extend_from_slice(s.as_bytes());
                }
                None => body.extend_from_slice(&(-1i32).to_be_bytes()),
            }
        }
        body
    }

    #[test]
    fn null_root_is_benign_only_for_local_cte_and_opaque_for_srf() {
        let query = ResolverQuery::with_ctes(
            vec!["local_cte".into(), "active_users_srf".into()],
            vec!["local_cte".into()],
            64,
        );
        let mut parser = query.parser();
        parser.frame(b'T', &desc_body(&RESOLVER_COLUMNS));
        parser.frame(
            b'D',
            &row_body(&[Some("1"), Some("local_cte"), None, None, None, None, None]),
        );
        parser.frame(
            b'D',
            &row_body(&[
                Some("2"),
                Some("active_users_srf"),
                None,
                None,
                None,
                None,
                None,
            ]),
        );
        parser.frame(b'C', b"SELECT 2\0");
        let ResolverReply::Resolved(rows) = parser.finish() else {
            panic!("expected resolved");
        };
        assert!(!rows[0].opaque, "local CTE should be non-opaque");
        assert!(rows[0].deps.is_empty());
        assert!(rows[1].opaque, "non-CTE NULL root (SRF) must be opaque");
        assert!(rows[1].deps.is_empty());
    }

    #[tokio::test]
    async fn out_of_band_resolve_relation_dependencies_shares_sql_and_parser() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (c, s) = tokio::join!(TcpStream::connect(addr), listener.accept());
        let mut client = BackendClient::from_tcp_for_test(c.unwrap());
        let mut peer = s.unwrap().0;

        let server = tokio::spawn(async move {
            let tag = peer.read_u8().await.unwrap();
            assert_eq!(tag, b'Q');
            let len = peer.read_u32().await.unwrap() as usize;
            let mut body = vec![0u8; len - 4];
            peer.read_exact(&mut body).await.unwrap();
            let sql = String::from_utf8(body.strip_suffix(&[0]).unwrap().to_vec()).unwrap();
            assert!(sql.starts_with(RESOLVER_TAG));

            let send = |t: u8, b: &[u8]| {
                let mut f = vec![t];
                f.extend_from_slice(&((b.len() + 4) as u32).to_be_bytes());
                f.extend_from_slice(b);
                f
            };
            let mut resp = send(b'T', &desc_body(&RESOLVER_COLUMNS));
            resp.extend_from_slice(&send(
                b'D',
                &row_body(&[
                    Some("1"),
                    Some("orders_v"),
                    Some("16400"),
                    Some("v"),
                    Some("f"),
                    Some("{orders_v,orders,customers}"),
                    None,
                ]),
            ));
            resp.extend_from_slice(&send(b'C', b"SELECT 1\0"));
            resp.extend_from_slice(&send(b'Z', b"I"));
            peer.write_all(&resp).await.unwrap();
        });

        let got = resolve_relation_dependencies(&mut client, &["orders_v".to_string()])
            .await
            .unwrap();
        server.await.unwrap();
        assert_eq!(got.len(), 1);
        assert!(!got[0].opaque);
        assert_eq!(&*got[0].deps, &["customers", "orders", "orders_v"]);
    }
}
