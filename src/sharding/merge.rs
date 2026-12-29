//! Scatter-gather SQL planner, wire encoder, and batch/streaming merge facade (`PX-W09` `S2`, Wave 2).
//!
//! Compiles cross-shard `SELECT` queries into a [`ScatterPlan`] that pushes
//! `ORDER BY` (including group-key ordering for streaming `GROUP BY` and full-row
//! ordering for streaming `DISTINCT`), expands `LIMIT + OFFSET`, rewrites `AVG`
//! into exact `(SUM, COUNT)` pairs, projects hidden `GROUP BY`/`ORDER BY` keys,
//! strips `HAVING`/`OFFSET`, and delegates execution to the bounded-memory
//! streaming k-way merge engine in [`crate::sharding::stream_merge`].

use crate::backend::{BackendClient, BackendConfig, ColumnMeta, QueryResult, TextValue};
use crate::config::PartialResultPolicy;
use crate::protocol::{ErrorResponse, Message, MessageType};
use crate::sharding::pg_binary::{self, PgNumeric};
use crate::sharding::stream_merge::{
    stream_merge_shards, ShardStreamError, VecRowSink, VecRowSource,
};
use crate::sql_lex::{Piece, Pieces};
use bytes::{BufMut, BytesMut};
use serde::{Deserialize, Serialize};
use std::cmp::Ordering;
use std::time::Duration;

/// Sort direction for one `ORDER BY` key.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SortKey {
    /// Lowercase column name or alias (e.g. `"total"` or `"__hdb_ord_0"`).
    pub col_name: String,
    /// Optional raw expression with qualifier (e.g. `"i.id"`).
    #[serde(default)]
    pub raw_expr: String,
    pub positional_1based: Option<usize>,
    pub descending: bool,
    pub nulls_first: Option<bool>,
}

/// One `GROUP BY` reference (by column name/expression or 1-based position).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GroupByKey {
    Name { col: String, raw_expr: String },
    Positional(usize),
}

/// Supported cross-shard aggregate function merged in-proxy.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AggOp {
    Count,
    Sum,
    Min,
    Max,
    Avg,
    BoolAnd,
    BoolOr,
    StringAgg,
    ArrayAgg,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProjectedAgg {
    pub op: AggOp,
    pub output_name: String,
    /// Canonical lowercase aggregate call (e.g. `"count(*)"`, `"sum(amt)"`) for HAVING matching.
    pub canonical_expr: String,
    /// Indices inside the rewritten shard result (for `Avg`: `(sum_idx, count_idx)`).
    pub shard_sum_idx: usize,
    pub shard_cnt_idx: Option<usize>,
    /// Extracted string separator for `STRING_AGG(col, '<sep>')` (defaults to `","`).
    pub string_agg_sep: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HavingCmp {
    Gt,
    Ge,
    Lt,
    Le,
    Eq,
    Ne,
}

/// Legacy single-predicate `HAVING` summary (preserved for backwards API inspection).
#[derive(Debug, Clone, PartialEq)]
pub struct HavingFilter {
    pub col_name: String,
    pub op: HavingCmp,
    pub threshold: f64,
}

/// Compound `HAVING` boolean predicate tree evaluated with exact typed comparison.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HavingExpr {
    And(Box<HavingExpr>, Box<HavingExpr>),
    Or(Box<HavingExpr>, Box<HavingExpr>),
    Cmp {
        target: String,
        agg_fn_fallback: Option<String>,
        op: HavingCmp,
        rhs_text: String,
    },
    IsNull {
        target: String,
        agg_fn_fallback: Option<String>,
        negated: bool,
    },
}

/// One projected visible column from the original `SELECT` list.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProjectedSelectItem {
    pub output_name: String,
    pub raw_expr: String,
    pub shard_start_idx: usize,
    pub is_agg: bool,
}

/// Parsed scatter-gather rewrite & streaming merge plan.
#[derive(Debug, Clone)]
pub struct ScatterPlan {
    pub original_sql: String,
    pub shard_sql: String,
    pub distinct: bool,
    /// True when shard SQL orders by all projected columns so streaming `DISTINCT`
    /// only retains the single previous row (`O(1)` memory).
    pub distinct_sorted_all: bool,
    /// User-requested `ORDER BY` keys (against output columns).
    pub order_by: Vec<SortKey>,
    /// Sort keys matching the order emitted by each shard for non-grouped k-way merge.
    pub merge_sort_keys: Vec<SortKey>,
    pub limit: Option<usize>,
    pub offset: usize,
    /// Legacy lowercase group-by column names.
    pub group_by_cols: Vec<String>,
    /// Structured `GROUP BY` keys (supporting positional `GROUP BY 1` and hidden columns).
    pub group_by_keys: Vec<GroupByKey>,
    /// Sort keys that shards are ordered by for streaming `GROUP BY` merge.
    pub group_sort_keys: Vec<SortKey>,
    /// True when `shard_sql` was guaranteed to sort by `group_sort_keys`.
    pub group_order_pushed: bool,
    /// True when a grouped query has a post-aggregate `ORDER BY` not satisfied by `group_sort_keys`.
    pub needs_post_group_sort: bool,
    pub aggregates: Vec<ProjectedAgg>,
    pub having: Option<HavingFilter>,
    pub having_expr: Option<HavingExpr>,
    /// 0-based shard column indices appended internally (`__hdb_grp_*` / `__hdb_ord_*`)
    /// that must be stripped before sending `RowDescription`/`DataRow` to the client.
    pub hidden_shard_cols: Vec<usize>,
    /// Mapping from 0-based original SELECT item index -> 0-based shard column index.
    pub orig_to_shard_pos: Vec<usize>,
    pub window_partition_pushed_down: bool,
}

impl ScatterPlan {
    /// Analyze `sql` and compile a streaming scatter-gather rewrite plan.
    pub fn compile(sql: &str) -> Self {
        let trimmed = sql.trim().trim_end_matches(';').trim();
        let toks = scan_tokens(trimmed);
        let top_words = top_level_words(&toks);

        // Detect SELECT DISTINCT (excluding DISTINCT ON (...)).
        let distinct = top_words.len() >= 2
            && top_words[0].text.eq_ignore_ascii_case("SELECT")
            && top_words[1].text.eq_ignore_ascii_case("DISTINCT")
            && !top_words
                .get(2)
                .is_some_and(|w| w.text.eq_ignore_ascii_case("ON"));

        let window_partition_pushed_down = contains_seq_ci_all(&toks, &["OVER", "("])
            && contains_seq_ci_all(&toks, &["PARTITION", "BY"]);

        let clauses = locate_top_level_clauses(&toks, trimmed.len());
        let (limit, offset) = parse_limit_offset_from_clauses(&toks, &clauses);
        let mut order_by = parse_order_by_slice(&toks, clauses.order_by);
        let group_by_keys = parse_group_by_slice(&toks, clauses.group_by);
        let group_by_cols: Vec<String> = group_by_keys
            .iter()
            .map(|k| match k {
                GroupByKey::Name { col, .. } => col.clone(),
                GroupByKey::Positional(p) => p.to_string(),
            })
            .collect();
        let having_expr = clauses
            .having
            .and_then(|(s, e)| parse_having_expr(&toks[s..e]));
        let having = having_expr.as_ref().and_then(legacy_having_filter);

        // Analyze SELECT list: AVG expansion, aggregates, projected columns, `*`.
        let sel = analyze_select_list(trimmed);
        let has_grouping = !sel.aggregates.is_empty() || !group_by_keys.is_empty();

        let mut shard_items = sel.rewritten_items.clone();
        let mut next_shard_col = sel.next_shard_col;
        let mut hidden_shard_cols = Vec::new();
        let mut did_select_rewrite = sel.did_rewrite;
        let mut effective_group_keys = group_by_keys.clone();

        // Project hidden GROUP BY columns when not in SELECT (and not SELECT *).
        if !sel.has_star && sel.has_from && !effective_group_keys.is_empty() {
            let mut hidden_idx = 0usize;
            for gk in &mut effective_group_keys {
                if let GroupByKey::Name { col, raw_expr } = gk {
                    let already_projected = sel.projected.iter().any(|p| {
                        !p.is_agg
                            && (p.output_name.eq_ignore_ascii_case(col)
                                || tail_ident(&p.raw_expr).eq_ignore_ascii_case(col))
                    });
                    if !already_projected {
                        let alias = format!("__hdb_grp_{hidden_idx}");
                        hidden_idx += 1;
                        shard_items.push(format!("{raw_expr} AS {alias}"));
                        hidden_shard_cols.push(next_shard_col);
                        next_shard_col += 1;
                        did_select_rewrite = true;
                        *col = alias;
                    }
                }
            }
        }

        // Project hidden ORDER BY columns for non-grouped, non-DISTINCT queries.
        if !sel.has_star && sel.has_from && !has_grouping && !distinct && !order_by.is_empty() {
            let mut hidden_idx = 0usize;
            for sk in &mut order_by {
                if sk.positional_1based.is_some() {
                    continue;
                }
                let already_projected = sel.projected.iter().any(|p| {
                    p.output_name.eq_ignore_ascii_case(&sk.col_name)
                        || tail_ident(&p.raw_expr).eq_ignore_ascii_case(&sk.col_name)
                });
                if !already_projected && !sk.raw_expr.is_empty() && !sk.raw_expr.contains('(') {
                    let alias = format!("__hdb_ord_{hidden_idx}");
                    hidden_idx += 1;
                    shard_items.push(format!("{} AS {alias}", sk.raw_expr));
                    hidden_shard_cols.push(next_shard_col);
                    next_shard_col += 1;
                    did_select_rewrite = true;
                    sk.col_name = alias;
                }
            }
        }

        // Determine shard ORDER BY & merge strategy.
        let mut group_sort_keys = Vec::new();
        let mut group_order_pushed = false;
        let mut needs_post_group_sort = false;
        let mut merge_sort_keys = order_by.clone();
        let mut distinct_sorted_all = false;
        let mut shard_order_by_clause: Option<String> = None;
        let mut strip_shard_order_by = false;

        // Remap a 1-based original SELECT position into the rewritten shard SELECT position.
        let remap_pos1 = |pos1: usize| -> usize {
            pos1.checked_sub(1)
                .and_then(|i| sel.orig_to_shard_pos.get(i).copied())
                .map(|s| s + 1)
                .unwrap_or(pos1)
        };

        if !effective_group_keys.is_empty() {
            // Build streaming GROUP BY shard ORDER BY clause.
            // Check whether user's ORDER BY aligns with group keys so no post-sort is needed.
            let plan_group = plan_group_order(
                &effective_group_keys,
                &group_by_keys,
                &order_by,
                &sel.projected,
                &remap_pos1,
            );
            group_sort_keys = plan_group.group_sort_keys;
            group_order_pushed = plan_group.pushed;
            needs_post_group_sort = plan_group.needs_post_sort;
            shard_order_by_clause = plan_group.shard_order_sql;
            if !group_order_pushed && clauses.order_by.is_some() {
                strip_shard_order_by = true;
            }
        } else if !sel.aggregates.is_empty() {
            // Global aggregate (no GROUP BY): single output row, strip ORDER BY / LIMIT / OFFSET.
            strip_shard_order_by = clauses.order_by.is_some();
        } else if distinct && !sel.has_star && sel.has_from && !sel.projected.is_empty() {
            // Push full-column ORDER BY so streaming DISTINCT needs only 1 previous row.
            let n_cols = sel.projected.len();
            let mut exprs = Vec::new();
            let mut keys = Vec::new();
            let mut covered_positions = std::collections::HashSet::new();

            for sk in &order_by {
                let expr = if let Some(p1) = sk.positional_1based {
                    covered_positions.insert(p1);
                    format_order_item(&remap_pos1(p1).to_string(), sk.descending, sk.nulls_first)
                } else {
                    if let Some(idx) = sel.projected.iter().position(|p| {
                        p.output_name.eq_ignore_ascii_case(&sk.col_name)
                            || tail_ident(&p.raw_expr).eq_ignore_ascii_case(&sk.col_name)
                    }) {
                        covered_positions.insert(idx + 1);
                    }
                    let base = if !sk.raw_expr.is_empty() {
                        sk.raw_expr.as_str()
                    } else {
                        sk.col_name.as_str()
                    };
                    format_order_item(base, sk.descending, sk.nulls_first)
                };
                exprs.push(expr);
                keys.push(sk.clone());
            }
            for p1 in 1..=n_cols {
                if !covered_positions.contains(&p1) {
                    let shard_p1 = remap_pos1(p1);
                    exprs.push(shard_p1.to_string());
                    keys.push(SortKey {
                        col_name: sel.projected[p1 - 1].output_name.clone(),
                        raw_expr: sel.projected[p1 - 1].raw_expr.clone(),
                        positional_1based: Some(p1),
                        descending: false,
                        nulls_first: None,
                    });
                }
            }
            shard_order_by_clause = Some(format!("ORDER BY {}", exprs.join(", ")));
            merge_sort_keys = keys;
            distinct_sorted_all = true;
        } else if !order_by.is_empty() && did_select_rewrite {
            // Remap positional ORDER BY if AVG or hidden cols shifted anything (non-grouped).
            let mut exprs = Vec::with_capacity(order_by.len());
            for sk in &order_by {
                let base = if let Some(p1) = sk.positional_1based {
                    remap_pos1(p1).to_string()
                } else if !sk.raw_expr.is_empty() {
                    sk.raw_expr.clone()
                } else {
                    sk.col_name.clone()
                };
                exprs.push(format_order_item(&base, sk.descending, sk.nulls_first));
            }
            shard_order_by_clause = Some(format!("ORDER BY {}", exprs.join(", ")));
        }

        // Decide shard LIMIT clause.
        let shard_limit_clause = if has_grouping || having_expr.is_some() {
            // Never push LIMIT into shards for GROUP BY / aggregates / HAVING.
            None
        } else if distinct && !distinct_sorted_all && order_by.is_empty() {
            // Unordered `SELECT DISTINCT *`: shards could overlap arbitrarily.
            None
        } else {
            limit.map(|lim| format!("LIMIT {}", lim.saturating_add(offset)))
        };

        // Reconstruct `shard_sql` cleanly from original SQL slices.
        let shard_sql = rebuild_shard_sql(
            RebuildShardSqlArgs {
                sql: trimmed,
                clauses: &clauses,
                sel: &sel,
                did_select_rewrite,
                shard_items: &shard_items,
                orig_group_keys: &group_by_keys,
                strip_having: having_expr.is_some(),
                shard_order_by: shard_order_by_clause.as_deref(),
                strip_order_by: strip_shard_order_by,
                shard_limit: shard_limit_clause.as_deref(),
                rewrite_limit_offset: limit.is_some() || offset > 0,
            },
            &remap_pos1,
        );

        Self {
            original_sql: sql.to_string(),
            shard_sql,
            distinct,
            distinct_sorted_all,
            order_by,
            merge_sort_keys,
            limit,
            offset,
            group_by_cols,
            group_by_keys: effective_group_keys,
            group_sort_keys,
            group_order_pushed,
            needs_post_group_sort,
            aggregates: sel.aggregates,
            having,
            having_expr,
            hidden_shard_cols,
            orig_to_shard_pos: sel.orig_to_shard_pos,
            window_partition_pushed_down,
        }
    }
}

// =============================================================================
// Top-Level SQL Tokenizer & Clause Scanner
// =============================================================================

#[derive(Debug, Clone)]
struct SqlTok {
    text: String,
    raw: String,
    start: usize,
    depth: usize,
    is_ident: bool,
    is_str: bool,
}

fn scan_tokens(sql: &str) -> Vec<SqlTok> {
    let mut out = Vec::new();
    let mut depth = 0usize;
    for (start, piece) in Pieces::new(sql) {
        match piece {
            Piece::Space(_) | Piece::Comment(_) => {}
            Piece::Rest(t) | Piece::Text(t) | Piece::Number(t) => {
                if t == "(" {
                    out.push(SqlTok {
                        text: t.to_string(),
                        raw: t.to_string(),
                        start,
                        depth,
                        is_ident: false,
                        is_str: false,
                    });
                    depth += 1;
                } else if t == ")" {
                    depth = depth.saturating_sub(1);
                    out.push(SqlTok {
                        text: t.to_string(),
                        raw: t.to_string(),
                        start,
                        depth,
                        is_ident: false,
                        is_str: false,
                    });
                } else {
                    out.push(SqlTok {
                        text: t.to_string(),
                        raw: t.to_string(),
                        start,
                        depth,
                        is_ident: false,
                        is_str: false,
                    });
                }
            }
            Piece::Ident(id) => {
                out.push(SqlTok {
                    text: id.trim_matches('"').to_string(),
                    raw: id.to_string(),
                    start,
                    depth,
                    is_ident: true,
                    is_str: false,
                });
            }
            Piece::Str(s) => {
                out.push(SqlTok {
                    text: s.to_string(),
                    raw: s.to_string(),
                    start,
                    depth,
                    is_ident: false,
                    is_str: true,
                });
            }
            Piece::Dollar(d, _) => {
                out.push(SqlTok {
                    text: d.to_string(),
                    raw: d.to_string(),
                    start,
                    depth,
                    is_ident: false,
                    is_str: true,
                });
            }
        }
    }
    out
}

fn top_level_words(toks: &[SqlTok]) -> Vec<&SqlTok> {
    toks.iter().filter(|t| t.depth == 0).collect()
}

fn contains_seq_ci_all(toks: &[SqlTok], seq: &[&str]) -> bool {
    if seq.is_empty() || toks.len() < seq.len() {
        return false;
    }
    toks.windows(seq.len()).any(|w| {
        w.iter()
            .zip(seq.iter())
            .all(|(a, b)| a.text.eq_ignore_ascii_case(b))
    })
}

/// Token index spans `(start_tok_idx, end_tok_idx)` and byte ranges of top-level clauses.
#[derive(Debug, Default)]
struct TopClauses {
    group_by: Option<(usize, usize)>,
    group_by_bytes: Option<(usize, usize)>,
    having: Option<(usize, usize)>,
    having_bytes: Option<(usize, usize)>,
    order_by: Option<(usize, usize)>,
    order_by_bytes: Option<(usize, usize)>,
    limit_offset_bytes: Option<(usize, usize)>,
    limit_tok: Option<usize>,
    offset_tok: Option<usize>,
    fetch_span: Option<(usize, usize)>,
    for_clause_byte: Option<usize>,
}

fn locate_top_level_clauses(toks: &[SqlTok], sql_len: usize) -> TopClauses {
    #[derive(Clone, Copy, PartialEq, Eq)]
    enum Kind {
        GroupBy,
        Having,
        OrderBy,
        Limit,
        Offset,
        Fetch,
        For,
    }
    let mut markers: Vec<(Kind, usize, usize)> = Vec::new(); // (kind, tok_idx_of_kw, tok_idx_of_body)
    let mut i = 0usize;
    while i < toks.len() {
        if toks[i].depth == 0 && !toks[i].is_str && !toks[i].is_ident {
            let t = toks[i].text.as_str();
            if t.eq_ignore_ascii_case("GROUP")
                && toks
                    .get(i + 1)
                    .is_some_and(|n| n.depth == 0 && n.text.eq_ignore_ascii_case("BY"))
            {
                markers.push((Kind::GroupBy, i, i + 2));
                i += 2;
                continue;
            }
            if t.eq_ignore_ascii_case("HAVING") {
                markers.push((Kind::Having, i, i + 1));
                i += 1;
                continue;
            }
            if t.eq_ignore_ascii_case("ORDER")
                && toks
                    .get(i + 1)
                    .is_some_and(|n| n.depth == 0 && n.text.eq_ignore_ascii_case("BY"))
            {
                markers.push((Kind::OrderBy, i, i + 2));
                i += 2;
                continue;
            }
            if t.eq_ignore_ascii_case("LIMIT") {
                markers.push((Kind::Limit, i, i + 1));
                i += 1;
                continue;
            }
            if t.eq_ignore_ascii_case("OFFSET") {
                markers.push((Kind::Offset, i, i + 1));
                i += 1;
                continue;
            }
            if t.eq_ignore_ascii_case("FETCH")
                && toks.get(i + 1).is_some_and(|n| {
                    n.depth == 0
                        && (n.text.eq_ignore_ascii_case("FIRST")
                            || n.text.eq_ignore_ascii_case("NEXT"))
                })
            {
                markers.push((Kind::Fetch, i, i + 1));
                i += 1;
                continue;
            }
            if t.eq_ignore_ascii_case("FOR") {
                markers.push((Kind::For, i, i + 1));
                i += 1;
                continue;
            }
        }
        i += 1;
    }

    let mut out = TopClauses::default();
    let mut lo_start_byte: Option<usize> = None;
    let mut lo_end_byte: Option<usize> = None;

    for (idx, &(kind, kw_tok, body_tok)) in markers.iter().enumerate() {
        let next_kw_tok = markers
            .get(idx + 1)
            .map(|&(_, nk, _)| nk)
            .unwrap_or(toks.len());
        let start_b = toks[kw_tok].start;
        let end_b = if next_kw_tok < toks.len() {
            toks[next_kw_tok].start
        } else {
            sql_len
        };
        match kind {
            Kind::GroupBy => {
                out.group_by = Some((body_tok, next_kw_tok));
                out.group_by_bytes = Some((start_b, end_b));
            }
            Kind::Having => {
                out.having = Some((body_tok, next_kw_tok));
                out.having_bytes = Some((start_b, end_b));
            }
            Kind::OrderBy => {
                out.order_by = Some((body_tok, next_kw_tok));
                out.order_by_bytes = Some((start_b, end_b));
            }
            Kind::Limit => {
                out.limit_tok = Some(body_tok);
                lo_start_byte = Some(lo_start_byte.map_or(start_b, |p| p.min(start_b)));
                lo_end_byte = Some(lo_end_byte.map_or(end_b, |p| p.max(end_b)));
            }
            Kind::Offset => {
                out.offset_tok = Some(body_tok);
                lo_start_byte = Some(lo_start_byte.map_or(start_b, |p| p.min(start_b)));
                lo_end_byte = Some(lo_end_byte.map_or(end_b, |p| p.max(end_b)));
            }
            Kind::Fetch => {
                if let Some(parsed_end) = parse_fetch_only_end(toks, body_tok) {
                    if parsed_end <= next_kw_tok {
                        out.fetch_span = Some((body_tok, next_kw_tok));
                        lo_start_byte = Some(lo_start_byte.map_or(start_b, |p| p.min(start_b)));
                        lo_end_byte = Some(lo_end_byte.map_or(end_b, |p| p.max(end_b)));
                        continue;
                    }
                }
                if out.for_clause_byte.is_none() {
                    out.for_clause_byte = Some(start_b);
                }
            }
            Kind::For => {
                if out.for_clause_byte.is_none() {
                    out.for_clause_byte = Some(start_b);
                }
            }
        }
    }
    if let (Some(s), Some(e)) = (lo_start_byte, lo_end_byte) {
        out.limit_offset_bytes = Some((s, e));
    }
    out
}

/// Return the token index immediately past `FETCH {FIRST|NEXT} [<n>] {ROW|ROWS} ONLY`
/// if it is a supported plain integer row-count `ONLY` clause (not `WITH TIES` / `PERCENT`).
fn parse_fetch_only_end(toks: &[SqlTok], body_tok: usize) -> Option<usize> {
    let cur = toks.get(body_tok)?;
    if !cur.text.eq_ignore_ascii_case("FIRST") && !cur.text.eq_ignore_ascii_case("NEXT") {
        return None;
    }
    let mut idx = body_tok + 1;
    let tok = toks.get(idx)?;
    if tok.text.parse::<usize>().is_ok() && !tok.is_str && !tok.is_ident {
        idx += 1;
    }
    let unit = toks.get(idx)?;
    if !unit.text.eq_ignore_ascii_case("ROW") && !unit.text.eq_ignore_ascii_case("ROWS") {
        return None;
    }
    let tail = toks.get(idx + 1)?;
    if !tail.text.eq_ignore_ascii_case("ONLY") {
        return None;
    }
    Some(idx + 2)
}

fn parse_limit_offset_from_clauses(
    toks: &[SqlTok],
    clauses: &TopClauses,
) -> (Option<usize>, usize) {
    let limit = clauses
        .limit_tok
        .and_then(|idx| toks.get(idx))
        .and_then(|t| t.text.parse::<usize>().ok())
        .or_else(|| {
            let (body_tok, _) = clauses.fetch_span?;
            let tok = toks.get(body_tok + 1)?;
            if tok.text.eq_ignore_ascii_case("ROW") || tok.text.eq_ignore_ascii_case("ROWS") {
                Some(1)
            } else if !tok.is_str && !tok.is_ident {
                tok.text.parse::<usize>().ok()
            } else {
                None
            }
        });
    let offset = clauses
        .offset_tok
        .and_then(|idx| toks.get(idx))
        .and_then(|t| t.text.parse::<usize>().ok())
        .unwrap_or(0);
    (limit, offset)
}

fn parse_order_by_slice(toks: &[SqlTok], span: Option<(usize, usize)>) -> Vec<SortKey> {
    let Some((start, end)) = span else {
        return Vec::new();
    };
    let slice = &toks[start..end];
    let mut keys = Vec::new();
    let mut i = 0usize;
    while i < slice.len() {
        if slice[i].text == "," {
            i += 1;
            continue;
        }
        // Capture item until top-level comma.
        let item_start = i;
        while i < slice.len() && !(slice[i].depth == 0 && slice[i].text == ",") {
            i += 1;
        }
        let item = &slice[item_start..i];
        if item.is_empty() {
            continue;
        }
        // Scan trailing ASC/DESC/NULLS FIRST/NULLS LAST modifiers.
        let mut expr_end = item.len();
        let mut descending = false;
        let mut nulls_first = None;

        // Parse trailing NULLS FIRST / NULLS LAST.
        if expr_end >= 2
            && item[expr_end - 2].depth == 0
            && item[expr_end - 2].text.eq_ignore_ascii_case("NULLS")
        {
            if item[expr_end - 1].text.eq_ignore_ascii_case("FIRST") {
                nulls_first = Some(true);
                expr_end -= 2;
            } else if item[expr_end - 1].text.eq_ignore_ascii_case("LAST") {
                nulls_first = Some(false);
                expr_end -= 2;
            }
        }
        // Parse trailing ASC / DESC.
        if expr_end >= 1 && item[expr_end - 1].depth == 0 {
            if item[expr_end - 1].text.eq_ignore_ascii_case("DESC") {
                descending = true;
                expr_end -= 1;
            } else if item[expr_end - 1].text.eq_ignore_ascii_case("ASC") {
                descending = false;
                expr_end -= 1;
            }
        }
        if expr_end == 0 {
            continue;
        }
        let expr_toks = &item[..expr_end];
        let raw_expr = join_expr_tokens(expr_toks);
        let (col_name, positional_1based) = if expr_toks.len() == 1 {
            let t = &expr_toks[0].text;
            let pos = if !expr_toks[0].is_ident && !expr_toks[0].is_str {
                t.parse::<usize>().ok()
            } else {
                None
            };
            (t.to_ascii_lowercase(), pos)
        } else if expr_toks.len() == 3 && expr_toks[1].text == "." {
            (expr_toks[2].text.to_ascii_lowercase(), None)
        } else {
            (raw_expr.to_ascii_lowercase(), None)
        };
        keys.push(SortKey {
            col_name,
            raw_expr,
            positional_1based,
            descending,
            nulls_first,
        });
    }
    keys
}

fn parse_group_by_slice(toks: &[SqlTok], span: Option<(usize, usize)>) -> Vec<GroupByKey> {
    let Some((start, end)) = span else {
        return Vec::new();
    };
    let slice = &toks[start..end];
    let mut keys = Vec::new();
    let mut i = 0usize;
    while i < slice.len() {
        if slice[i].text == "," {
            i += 1;
            continue;
        }
        let item_start = i;
        while i < slice.len() && !(slice[i].depth == 0 && slice[i].text == ",") {
            i += 1;
        }
        let item = &slice[item_start..i];
        if item.is_empty() {
            continue;
        }
        if item.len() == 1 && !item[0].is_ident && !item[0].is_str {
            if let Ok(pos1) = item[0].text.parse::<usize>() {
                if pos1 >= 1 {
                    keys.push(GroupByKey::Positional(pos1));
                    continue;
                }
            }
        }
        let raw_expr = join_expr_tokens(item);
        let col = if item.len() == 3 && item[1].text == "." {
            item[2].text.to_ascii_lowercase()
        } else if item.len() == 1 {
            item[0].text.to_ascii_lowercase()
        } else {
            raw_expr.to_ascii_lowercase()
        };
        if !col.is_empty() {
            keys.push(GroupByKey::Name { col, raw_expr });
        }
    }
    keys
}

fn join_expr_tokens(toks: &[SqlTok]) -> String {
    let mut s = String::new();
    for (idx, t) in toks.iter().enumerate() {
        if idx > 0
            && t.raw != "."
            && toks[idx - 1].raw != "."
            && t.raw != "("
            && t.raw != ")"
            && toks[idx - 1].raw != "("
        {
            s.push(' ');
        }
        s.push_str(&t.raw);
    }
    s
}

// =============================================================================
// Compound HAVING Expression Parser
// =============================================================================

fn parse_having_expr(toks: &[SqlTok]) -> Option<HavingExpr> {
    let mut pos = 0usize;
    let expr = parse_having_or(toks, &mut pos)?;
    if pos == toks.len() {
        Some(expr)
    } else {
        None
    }
}

fn parse_having_or(toks: &[SqlTok], pos: &mut usize) -> Option<HavingExpr> {
    let mut lhs = parse_having_and(toks, pos)?;
    while *pos < toks.len() && toks[*pos].text.eq_ignore_ascii_case("OR") {
        *pos += 1;
        let rhs = parse_having_and(toks, pos)?;
        lhs = HavingExpr::Or(Box::new(lhs), Box::new(rhs));
    }
    Some(lhs)
}

fn parse_having_and(toks: &[SqlTok], pos: &mut usize) -> Option<HavingExpr> {
    let mut lhs = parse_having_atom(toks, pos)?;
    while *pos < toks.len() && toks[*pos].text.eq_ignore_ascii_case("AND") {
        *pos += 1;
        let rhs = parse_having_atom(toks, pos)?;
        lhs = HavingExpr::And(Box::new(lhs), Box::new(rhs));
    }
    Some(lhs)
}

fn parse_having_atom(toks: &[SqlTok], pos: &mut usize) -> Option<HavingExpr> {
    if *pos >= toks.len() {
        return None;
    }
    if toks[*pos].text == "(" {
        *pos += 1;
        let inner = parse_having_or(toks, pos)?;
        if toks.get(*pos).is_some_and(|t| t.text == ")") {
            *pos += 1;
            return Some(inner);
        }
        return None;
    }

    // Parse LHS: either `fn(args)` or `[table.]col`.
    let (target, agg_fn_fallback) = if toks.get(*pos + 1).is_some_and(|t| t.text == "(") {
        let fn_name = toks[*pos].text.to_ascii_lowercase();
        let open_depth = toks[*pos + 1].depth;
        *pos += 2;
        let mut inner_parts = Vec::new();
        while *pos < toks.len() {
            if toks[*pos].text == ")" && toks[*pos].depth == open_depth {
                *pos += 1;
                break;
            }
            inner_parts.push(toks[*pos].text.to_ascii_lowercase());
            *pos += 1;
        }
        let inner = inner_parts.join("");
        let canonical = format!("{fn_name}({inner})");
        (canonical, Some(fn_name))
    } else if toks.get(*pos + 1).is_some_and(|t| t.text == ".") {
        let col = toks.get(*pos + 2)?.text.to_ascii_lowercase();
        *pos += 3;
        (col, None)
    } else {
        let col = toks[*pos].text.to_ascii_lowercase();
        *pos += 1;
        (col, None)
    };

    // Check IS [NOT] NULL.
    if toks
        .get(*pos)
        .is_some_and(|t| t.text.eq_ignore_ascii_case("IS"))
    {
        *pos += 1;
        let negated = if toks
            .get(*pos)
            .is_some_and(|t| t.text.eq_ignore_ascii_case("NOT"))
        {
            *pos += 1;
            true
        } else {
            false
        };
        if toks
            .get(*pos)
            .is_some_and(|t| t.text.eq_ignore_ascii_case("NULL"))
        {
            *pos += 1;
            return Some(HavingExpr::IsNull {
                target,
                agg_fn_fallback,
                negated,
            });
        }
        return None;
    }

    // Parse comparison operator.
    let op = match (
        toks.get(*pos).map(|t| t.text.as_str()),
        toks.get(*pos + 1).map(|t| t.text.as_str()),
    ) {
        (Some(">"), Some("=")) => {
            *pos += 2;
            HavingCmp::Ge
        }
        (Some("<"), Some("=")) => {
            *pos += 2;
            HavingCmp::Le
        }
        (Some("<"), Some(">")) | (Some("!"), Some("=")) => {
            *pos += 2;
            HavingCmp::Ne
        }
        (Some(">="), _) => {
            *pos += 1;
            HavingCmp::Ge
        }
        (Some("<="), _) => {
            *pos += 1;
            HavingCmp::Le
        }
        (Some("!="), _) | (Some("<>"), _) => {
            *pos += 1;
            HavingCmp::Ne
        }
        (Some(">"), _) => {
            *pos += 1;
            HavingCmp::Gt
        }
        (Some("<"), _) => {
            *pos += 1;
            HavingCmp::Lt
        }
        (Some("="), _) => {
            *pos += 1;
            HavingCmp::Eq
        }
        _ => return None,
    };

    // Parse RHS literal (optional leading +/- for numbers, or string literal).
    let rhs_text = if toks
        .get(*pos)
        .is_some_and(|t| t.text == "-" || t.text == "+")
    {
        let sign = &toks[*pos].text;
        *pos += 1;
        let val = &toks.get(*pos)?.text;
        *pos += 1;
        format!("{sign}{val}")
    } else {
        let tok = toks.get(*pos)?;
        *pos += 1;
        if tok.is_str {
            unquote_single(&tok.text)
        } else {
            tok.text.clone()
        }
    };

    Some(HavingExpr::Cmp {
        target,
        agg_fn_fallback,
        op,
        rhs_text,
    })
}

fn unquote_single(s: &str) -> String {
    if let Some(inner) = s.strip_prefix('\'').and_then(|r| r.strip_suffix('\'')) {
        inner.replace("''", "'")
    } else {
        s.to_string()
    }
}

fn legacy_having_filter(expr: &HavingExpr) -> Option<HavingFilter> {
    match expr {
        HavingExpr::Cmp {
            target,
            agg_fn_fallback,
            op,
            rhs_text,
        } => {
            let threshold = rhs_text.parse::<f64>().ok()?;
            let col_name = agg_fn_fallback.clone().unwrap_or_else(|| target.clone());
            Some(HavingFilter {
                col_name,
                op: *op,
                threshold,
            })
        }
        _ => None,
    }
}

// =============================================================================
// SELECT List Analysis & AVG / Aggregate Rewriting
// =============================================================================

struct SelectAnalysis {
    has_from: bool,
    has_star: bool,
    did_rewrite: bool,
    after_sel_start: usize,
    from_abs_pos: usize,
    rewritten_items: Vec<String>,
    projected: Vec<ProjectedSelectItem>,
    aggregates: Vec<ProjectedAgg>,
    orig_to_shard_pos: Vec<usize>,
    next_shard_col: usize,
}

fn analyze_select_list(sql: &str) -> SelectAnalysis {
    let empty = SelectAnalysis {
        has_from: false,
        has_star: false,
        did_rewrite: false,
        after_sel_start: 0,
        from_abs_pos: 0,
        rewritten_items: Vec::new(),
        projected: Vec::new(),
        aggregates: Vec::new(),
        orig_to_shard_pos: Vec::new(),
        next_shard_col: 0,
    };
    let lower = sql.to_ascii_lowercase();
    let Some(sel_pos) = find_top_level_kw_ci(&lower, "select") else {
        return empty;
    };
    let rest_after_sel = &lower[sel_pos + 6..];
    let trim_off = rest_after_sel.len() - rest_after_sel.trim_start().len();
    let after_sel_start = if rest_after_sel[trim_off..].starts_with("distinct") {
        let after_dist = &rest_after_sel[trim_off + 8..];
        let next_is_boundary = after_dist
            .bytes()
            .next()
            .is_none_or(|b| !b.is_ascii_alphanumeric() && b != b'_');
        let is_distinct_on = after_dist.trim_start().starts_with("on")
            && after_dist
                .trim_start()
                .as_bytes()
                .get(2)
                .is_none_or(|b| !b.is_ascii_alphanumeric() && *b != b'_');
        if next_is_boundary && !is_distinct_on {
            sel_pos + 6 + trim_off + 8
        } else {
            sel_pos + 6
        }
    } else {
        sel_pos + 6
    };

    let Some(from_rel) = find_top_level_from(&sql[after_sel_start..]) else {
        return empty;
    };
    let from_abs_pos = after_sel_start + from_rel;
    let select_list = &sql[after_sel_start..from_abs_pos];
    let items = split_top_level_commas(select_list);

    let mut aggs = Vec::new();
    let mut rewritten_items = Vec::with_capacity(items.len() + 4);
    let mut projected = Vec::with_capacity(items.len());
    let mut orig_to_shard_pos = Vec::with_capacity(items.len());
    let mut did_rewrite = false;
    let mut has_star = false;
    let mut shard_col_idx = 0usize;

    for (item_idx, raw_item) in items.iter().enumerate() {
        let trimmed = raw_item.trim();
        if trimmed == "*" || trimmed.ends_with(".*") {
            has_star = true;
        }
        orig_to_shard_pos.push(shard_col_idx);
        let (expr, alias) = split_alias(trimmed);
        let lower_expr = expr.to_ascii_lowercase();

        if let Some((op, inner_arg, string_agg_sep)) = detect_agg_op(expr, &lower_expr) {
            let default_name = match op {
                AggOp::Count => "count",
                AggOp::Sum => "sum",
                AggOp::Min => "min",
                AggOp::Max => "max",
                AggOp::Avg => "avg",
                AggOp::BoolAnd => "bool_and",
                AggOp::BoolOr => "bool_or",
                AggOp::StringAgg => "string_agg",
                AggOp::ArrayAgg => "array_agg",
            };
            let output_name = alias.unwrap_or_else(|| default_name.to_string());
            let norm_inner: String = inner_arg
                .chars()
                .filter(|c| !c.is_ascii_whitespace())
                .map(|c| c.to_ascii_lowercase())
                .collect();
            let canonical_expr = format!("{default_name}({norm_inner})");

            projected.push(ProjectedSelectItem {
                output_name: output_name.clone(),
                raw_expr: expr.to_string(),
                shard_start_idx: shard_col_idx,
                is_agg: true,
            });

            if op == AggOp::Avg {
                did_rewrite = true;
                let s_alias = format!("__hdb_avg_sum_{item_idx}");
                let c_alias = format!("__hdb_avg_cnt_{item_idx}");
                rewritten_items.push(format!("SUM({inner_arg}) AS {s_alias}"));
                rewritten_items.push(format!("COUNT({inner_arg}) AS {c_alias}"));
                aggs.push(ProjectedAgg {
                    op: AggOp::Avg,
                    output_name,
                    canonical_expr,
                    shard_sum_idx: shard_col_idx,
                    shard_cnt_idx: Some(shard_col_idx + 1),
                    string_agg_sep: None,
                });
                shard_col_idx += 2;
                continue;
            }
            aggs.push(ProjectedAgg {
                op,
                output_name,
                canonical_expr,
                shard_sum_idx: shard_col_idx,
                shard_cnt_idx: None,
                string_agg_sep,
            });
            rewritten_items.push(trimmed.to_string());
            shard_col_idx += 1;
        } else {
            let output_name = alias.unwrap_or_else(|| tail_ident(expr).to_ascii_lowercase());
            projected.push(ProjectedSelectItem {
                output_name,
                raw_expr: expr.to_string(),
                shard_start_idx: shard_col_idx,
                is_agg: false,
            });
            rewritten_items.push(trimmed.to_string());
            shard_col_idx += 1;
        }
    }

    SelectAnalysis {
        has_from: true,
        has_star,
        did_rewrite,
        after_sel_start,
        from_abs_pos,
        rewritten_items,
        projected,
        aggregates: aggs,
        orig_to_shard_pos,
        next_shard_col: shard_col_idx,
    }
}

fn tail_ident(expr: &str) -> &str {
    let t = expr.trim();
    let tail = t.rsplit('.').next().unwrap_or(t).trim();
    tail.trim_matches('"')
}

struct GroupOrderPlan {
    group_sort_keys: Vec<SortKey>,
    pushed: bool,
    needs_post_sort: bool,
    shard_order_sql: Option<String>,
}

fn plan_group_order(
    effective_group_keys: &[GroupByKey],
    orig_group_keys: &[GroupByKey],
    order_by: &[SortKey],
    projected: &[ProjectedSelectItem],
    remap_pos1: &impl Fn(usize) -> usize,
) -> GroupOrderPlan {
    // Map each group key to its (SortKey, shard ORDER BY expression).
    let group_items: Vec<(SortKey, String)> = effective_group_keys
        .iter()
        .zip(orig_group_keys.iter())
        .map(|(eff, orig)| match (eff, orig) {
            (GroupByKey::Positional(p1), _) => {
                let name = projected
                    .get(p1.saturating_sub(1))
                    .map(|p| p.output_name.clone())
                    .unwrap_or_else(|| p1.to_string());
                let raw = projected
                    .get(p1.saturating_sub(1))
                    .map(|p| p.raw_expr.clone())
                    .unwrap_or_else(|| p1.to_string());
                let sk = SortKey {
                    col_name: name,
                    raw_expr: raw,
                    positional_1based: Some(*p1),
                    descending: false,
                    nulls_first: None,
                };
                (sk, remap_pos1(*p1).to_string())
            }
            (GroupByKey::Name { col, .. }, GroupByKey::Name { raw_expr, .. }) => {
                let sk = SortKey {
                    col_name: col.clone(),
                    raw_expr: raw_expr.clone(),
                    positional_1based: None,
                    descending: false,
                    nulls_first: None,
                };
                (sk, raw_expr.clone())
            }
            (GroupByKey::Name { col, raw_expr }, _) => {
                let sk = SortKey {
                    col_name: col.clone(),
                    raw_expr: raw_expr.clone(),
                    positional_1based: None,
                    descending: false,
                    nulls_first: None,
                };
                (sk, raw_expr.clone())
            }
        })
        .collect();

    // Helper: check if an ORDER BY key matches group item `g_idx`.
    let matches_group = |sk: &SortKey, g_idx: usize| -> bool {
        let (ref gsk, _) = group_items[g_idx];
        if let (Some(a), Some(b)) = (sk.positional_1based, gsk.positional_1based) {
            return a == b;
        }
        if let Some(p1) = sk.positional_1based {
            if let Some(proj) = projected.get(p1.saturating_sub(1)) {
                return !proj.is_agg
                    && (proj.output_name.eq_ignore_ascii_case(&gsk.col_name)
                        || tail_ident(&proj.raw_expr).eq_ignore_ascii_case(&gsk.col_name));
            }
        }
        if let Some(p1) = gsk.positional_1based {
            if let Some(proj) = projected.get(p1.saturating_sub(1)) {
                return !proj.is_agg
                    && (proj.output_name.eq_ignore_ascii_case(&sk.col_name)
                        || tail_ident(&proj.raw_expr).eq_ignore_ascii_case(&sk.col_name));
            }
        }
        sk.col_name.eq_ignore_ascii_case(&gsk.col_name)
            || (!sk.raw_expr.is_empty()
                && tail_ident(&sk.raw_expr).eq_ignore_ascii_case(&gsk.col_name))
            || (!gsk.raw_expr.is_empty()
                && tail_ident(&gsk.raw_expr).eq_ignore_ascii_case(&sk.col_name))
    };

    // Check if every prefix item of `order_by` (up to all group keys) is a group key.
    let mut aligned_order: Vec<(usize, bool, Option<bool>)> = Vec::new();
    let mut used = vec![false; group_items.len()];
    let mut all_user_order_satisfied = true;

    for sk in order_by {
        if let Some(g_idx) = (0..group_items.len()).find(|&gi| !used[gi] && matches_group(sk, gi)) {
            used[g_idx] = true;
            aligned_order.push((g_idx, sk.descending, sk.nulls_first));
        } else if used.iter().all(|&u| u) {
            // All group keys already ordered; additional tie-breakers are redundant because
            // every group key tuple is unique after GROUP BY.
            break;
        } else {
            all_user_order_satisfied = false;
            break;
        }
    }

    if all_user_order_satisfied && !order_by.is_empty() {
        // Append any remaining group keys not mentioned in ORDER BY (ASC).
        for (gi, &is_used) in used.iter().enumerate() {
            if !is_used {
                aligned_order.push((gi, false, None));
            }
        }
        let mut g_keys = Vec::with_capacity(aligned_order.len());
        let mut exprs = Vec::with_capacity(aligned_order.len());
        for (gi, desc, nf) in aligned_order {
            let (mut sk, base_expr) = group_items[gi].clone();
            sk.descending = desc;
            sk.nulls_first = nf;
            exprs.push(format_order_item(&base_expr, desc, nf));
            g_keys.push(sk);
        }
        GroupOrderPlan {
            group_sort_keys: g_keys,
            pushed: true,
            needs_post_sort: false,
            shard_order_sql: Some(format!("ORDER BY {}", exprs.join(", "))),
        }
    } else {
        // Push GROUP BY columns in ASC order to shards so grouping still streams in O(K) memory.
        let mut g_keys = Vec::with_capacity(group_items.len());
        let mut exprs = Vec::with_capacity(group_items.len());
        for (sk, base_expr) in group_items {
            exprs.push(base_expr);
            g_keys.push(sk);
        }
        GroupOrderPlan {
            group_sort_keys: g_keys,
            pushed: true,
            needs_post_sort: !order_by.is_empty(),
            shard_order_sql: Some(format!("ORDER BY {}", exprs.join(", "))),
        }
    }
}

fn format_order_item(base: &str, descending: bool, nulls_first: Option<bool>) -> String {
    let mut s = base.to_string();
    if descending {
        s.push_str(" DESC");
    }
    match nulls_first {
        Some(true) => s.push_str(" NULLS FIRST"),
        Some(false) => s.push_str(" NULLS LAST"),
        None => {}
    }
    s
}

struct RebuildShardSqlArgs<'a> {
    sql: &'a str,
    clauses: &'a TopClauses,
    sel: &'a SelectAnalysis,
    did_select_rewrite: bool,
    shard_items: &'a [String],
    orig_group_keys: &'a [GroupByKey],
    strip_having: bool,
    shard_order_by: Option<&'a str>,
    strip_order_by: bool,
    shard_limit: Option<&'a str>,
    rewrite_limit_offset: bool,
}

fn rebuild_shard_sql(
    args: RebuildShardSqlArgs<'_>,
    remap_pos1: &impl Fn(usize) -> usize,
) -> String {
    let RebuildShardSqlArgs {
        sql,
        clauses,
        sel,
        did_select_rewrite,
        shard_items,
        orig_group_keys,
        strip_having,
        shard_order_by,
        strip_order_by,
        shard_limit,
        rewrite_limit_offset,
    } = args;
    // 1. Collect byte ranges to replace or remove (all non-overlapping, sorted by start).
    let mut edits: Vec<(usize, usize, String)> = Vec::new();

    if did_select_rewrite && sel.has_from {
        edits.push((
            sel.after_sel_start,
            sel.from_abs_pos,
            format!(" {} ", shard_items.join(", ")),
        ));
    }

    // Remap positional GROUP BY references when AVG expansion shifts column positions.
    if sel.did_rewrite {
        if let Some((gs, ge)) = clauses.group_by_bytes {
            let has_pos = orig_group_keys
                .iter()
                .any(|k| matches!(k, GroupByKey::Positional(_)));
            if has_pos {
                let items: Vec<String> = orig_group_keys
                    .iter()
                    .map(|k| match k {
                        GroupByKey::Positional(p1) => remap_pos1(*p1).to_string(),
                        GroupByKey::Name { raw_expr, .. } => raw_expr.clone(),
                    })
                    .collect();
                edits.push((gs, ge, format!("GROUP BY {} ", items.join(", "))));
            }
        }
    }

    if strip_having {
        if let Some((hs, he)) = clauses.having_bytes {
            edits.push((hs, he, String::new()));
        }
    }

    let mut placed_order = false;
    if let Some((os, oe)) = clauses.order_by_bytes {
        if let Some(ob) = shard_order_by {
            edits.push((os, oe, format!("{ob} ")));
            placed_order = true;
        } else if strip_order_by {
            edits.push((os, oe, String::new()));
        }
    }

    let mut placed_limit = false;
    if rewrite_limit_offset {
        if let Some((ls, le)) = clauses.limit_offset_bytes {
            if let Some(lim) = shard_limit {
                edits.push((ls, le, format!("{lim} ")));
            } else {
                edits.push((ls, le, String::new()));
            }
            placed_limit = true;
        }
    }

    // Apply edits from start to end.
    edits.sort_by_key(|(s, _, _)| *s);
    let insert_before = clauses.for_clause_byte.unwrap_or(sql.len());

    let mut out = String::with_capacity(sql.len() + 64);
    let mut cursor = 0usize;
    let mut inserted_tail = false;

    for (s, e, repl) in edits {
        if !inserted_tail && s >= insert_before {
            out.push_str(&sql[cursor..insert_before]);
            append_missing_clauses(
                &mut out,
                if !placed_order { shard_order_by } else { None },
                if !placed_limit { shard_limit } else { None },
            );
            cursor = insert_before;
            inserted_tail = true;
        }
        if s > cursor {
            out.push_str(&sql[cursor..s]);
        }
        out.push_str(&repl);
        cursor = e.max(cursor);
    }

    if !inserted_tail {
        if insert_before > cursor {
            out.push_str(&sql[cursor..insert_before]);
            cursor = insert_before;
        }
        append_missing_clauses(
            &mut out,
            if !placed_order { shard_order_by } else { None },
            if !placed_limit { shard_limit } else { None },
        );
    }
    if cursor < sql.len() {
        if !out.is_empty() && !out.ends_with(' ') && !sql[cursor..].starts_with(' ') {
            out.push(' ');
        }
        out.push_str(&sql[cursor..]);
    }
    out.trim().to_string()
}

fn append_missing_clauses(out: &mut String, order_by: Option<&str>, limit: Option<&str>) {
    if let Some(ob) = order_by {
        let trimmed_len = out.trim_end().len();
        out.truncate(trimmed_len);
        out.push(' ');
        out.push_str(ob);
    }
    if let Some(lim) = limit {
        let trimmed_len = out.trim_end().len();
        out.truncate(trimmed_len);
        out.push(' ');
        out.push_str(lim);
    }
}

fn find_top_level_kw_ci(lower: &str, kw: &str) -> Option<usize> {
    let bytes = lower.as_bytes();
    let klen = kw.len();
    if bytes.len() < klen {
        return None;
    }
    let mut depth = 0usize;
    let mut in_single = false;
    let mut i = 0usize;
    while i + klen <= bytes.len() {
        let b = bytes[i];
        if in_single {
            if b == b'\'' {
                in_single = false;
            }
            i += 1;
            continue;
        }
        match b {
            b'\'' => in_single = true,
            b'(' => depth += 1,
            b')' => depth = depth.saturating_sub(1),
            _ if depth == 0 && &bytes[i..i + klen] == kw.as_bytes() => {
                let prev_ok =
                    i == 0 || !bytes[i - 1].is_ascii_alphanumeric() && bytes[i - 1] != b'_';
                let next_ok = i + klen == bytes.len()
                    || (!bytes[i + klen].is_ascii_alphanumeric() && bytes[i + klen] != b'_');
                if prev_ok && next_ok {
                    return Some(i);
                }
            }
            _ => {}
        }
        i += 1;
    }
    None
}

fn find_top_level_from(s: &str) -> Option<usize> {
    let bytes = s.as_bytes();
    let mut depth = 0usize;
    let mut in_single = false;
    let mut i = 0usize;
    while i + 4 <= bytes.len() {
        let b = bytes[i];
        if in_single {
            if b == b'\'' {
                in_single = false;
            }
            i += 1;
            continue;
        }
        match b {
            b'\'' => in_single = true,
            b'(' => depth += 1,
            b')' => depth = depth.saturating_sub(1),
            _ if depth == 0 && bytes[i..i + 4].eq_ignore_ascii_case(b"FROM") => {
                let prev_ok = i == 0 || bytes[i - 1].is_ascii_whitespace();
                let next_ok = i + 4 == bytes.len() || bytes[i + 4].is_ascii_whitespace();
                if prev_ok && next_ok {
                    return Some(i);
                }
            }
            _ => {}
        }
        i += 1;
    }
    None
}

fn split_top_level_commas(s: &str) -> Vec<&str> {
    let mut out = Vec::new();
    let bytes = s.as_bytes();
    let mut depth = 0usize;
    let mut in_single = false;
    let mut start = 0usize;
    for (i, &b) in bytes.iter().enumerate() {
        if in_single {
            if b == b'\'' {
                in_single = false;
            }
            continue;
        }
        match b {
            b'\'' => in_single = true,
            b'(' => depth += 1,
            b')' => depth = depth.saturating_sub(1),
            b',' if depth == 0 => {
                out.push(&s[start..i]);
                start = i + 1;
            }
            _ => {}
        }
    }
    out.push(&s[start..]);
    out
}

fn split_alias(item: &str) -> (&str, Option<String>) {
    let lower = item.to_ascii_lowercase();
    // Look for top-level ` AS <alias>`.
    let bytes = lower.as_bytes();
    let mut depth = 0usize;
    let mut in_single = false;
    let mut last_as = None;
    let mut i = 0usize;
    while i + 4 <= bytes.len() {
        let b = bytes[i];
        if in_single {
            if b == b'\'' {
                in_single = false;
            }
            i += 1;
            continue;
        }
        match b {
            b'\'' => in_single = true,
            b'(' => depth += 1,
            b')' => depth = depth.saturating_sub(1),
            _ if depth == 0 && &bytes[i..i + 4] == b" as " => {
                last_as = Some(i);
            }
            _ => {}
        }
        i += 1;
    }
    if let Some(pos) = last_as {
        let alias = item[pos + 4..]
            .trim()
            .trim_matches('"')
            .to_ascii_lowercase();
        if !alias.is_empty() && !alias.contains('(') {
            return (item[..pos].trim(), Some(alias));
        }
    }
    (item, None)
}

fn detect_agg_op<'a>(expr: &'a str, lower_expr: &str) -> Option<(AggOp, &'a str, Option<String>)> {
    let open = lower_expr.find('(')?;
    let close = lower_expr.rfind(')')?;
    if close <= open || close != lower_expr.trim_end().len() - 1 {
        return None;
    }
    // Verify the opening `(` matches the final `)` (reject `count(*) + 1` or `sum(a) + sum(b)`).
    let mut depth = 0usize;
    let mut in_single = false;
    for (idx, b) in lower_expr.bytes().enumerate() {
        if in_single {
            if b == b'\'' {
                in_single = false;
            }
            continue;
        }
        match b {
            b'\'' => in_single = true,
            b'(' => depth += 1,
            b')' => {
                depth = depth.saturating_sub(1);
                if depth == 0 && idx != close {
                    return None;
                }
            }
            _ => {}
        }
    }

    let fn_name = lower_expr[..open].trim();
    let inner = expr[open + 1..close].trim();
    let op = match fn_name {
        "count" => AggOp::Count,
        "sum" => AggOp::Sum,
        "min" => AggOp::Min,
        "max" => AggOp::Max,
        "avg" => AggOp::Avg,
        "bool_and" | "every" => AggOp::BoolAnd,
        "bool_or" => AggOp::BoolOr,
        "string_agg" => AggOp::StringAgg,
        "array_agg" => AggOp::ArrayAgg,
        _ => return None,
    };
    let string_agg_sep = if op == AggOp::StringAgg {
        extract_string_agg_separator(inner)
    } else {
        None
    };
    Some((op, inner, string_agg_sep))
}

fn extract_string_agg_separator(inner: &str) -> Option<String> {
    let parts = split_top_level_commas(inner);
    let sep_part = parts.get(1)?.trim();
    // Strip trailing `ORDER BY ...` inside string_agg(col, ',' ORDER BY ...).
    let sep_tok = if let Some(s) = sep_part.strip_prefix('\'') {
        let bytes = s.as_bytes();
        let mut end = None;
        let mut i = 0usize;
        while i < bytes.len() {
            if bytes[i] == b'\'' {
                if bytes.get(i + 1) == Some(&b'\'') {
                    i += 2;
                    continue;
                }
                end = Some(i);
                break;
            }
            i += 1;
        }
        end.map(|e| s[..e].replace("''", "'"))
    } else {
        None
    };
    sep_tok
}

// =============================================================================
// MergedQueryResult & Wire Encoding
// =============================================================================

/// Output of a cross-shard scatter-gather merge.
#[derive(Debug, Clone)]
pub struct MergedQueryResult {
    pub columns: Vec<ColumnMeta>,
    pub rows: Vec<Vec<TextValue>>,
    pub notices: Vec<String>,
}

/// Format code requested for column `idx` (`0` = text, `1` = binary).
pub fn result_format(formats: &[i16], idx: usize) -> i16 {
    match formats {
        [] => 0,
        [all] => *all,
        each => each.get(idx).copied().unwrap_or(0),
    }
}

/// Validate up front that every binary-requested column in `columns` is supported.
pub fn validate_result_formats(
    columns: &[ColumnMeta],
    result_formats: &[i16],
) -> Result<(), String> {
    for (idx, col) in columns.iter().enumerate() {
        if result_format(result_formats, idx) == 1 && !pg_binary::supports_binary_oid(col.type_oid)
        {
            let type_name = pg_binary::pg_type_name(col.type_oid);
            return Err(format!(
                "column \"{}\" (type {type_name}, oid {}) of a read over several shards \
                 cannot be returned in binary format: ask for text",
                col.name, col.type_oid
            ));
        }
    }
    Ok(())
}

/// Encode `RowDescription` ('T') wire frame for `columns` and `result_formats`.
pub fn encode_row_description_frame(columns: &[ColumnMeta], result_formats: &[i16]) -> Vec<u8> {
    let mut rd = BytesMut::with_capacity(2 + columns.len() * 24);
    rd.put_u16(columns.len() as u16);
    for (idx, col) in columns.iter().enumerate() {
        let fmt = result_format(result_formats, idx);
        rd.extend_from_slice(col.name.as_bytes());
        rd.put_u8(0);
        rd.put_i32(0);
        rd.put_i16(0);
        rd.put_u32(col.type_oid);
        rd.put_i16(-1);
        rd.put_i32(-1);
        rd.put_i16(fmt);
    }
    Message::new(MessageType::RowDescription, rd)
        .encode()
        .to_vec()
}

/// Append one encoded `DataRow` ('D') wire frame into `out`.
pub fn append_data_row_frame(
    columns: &[ColumnMeta],
    row: &[TextValue],
    result_formats: &[i16],
    out: &mut Vec<u8>,
) -> Result<(), String> {
    let mut dr = BytesMut::with_capacity(2 + row.len() * 12);
    dr.put_u16(row.len() as u16);
    for (idx, cell) in row.iter().enumerate() {
        match cell {
            TextValue::Null => dr.put_i32(-1),
            TextValue::Text(s) if result_format(result_formats, idx) == 1 => {
                let col = columns.get(idx);
                let (name, oid) = col.map_or(("", 25), |c| (c.name.as_str(), c.type_oid));
                if !pg_binary::put_binary_cell(oid, s, &mut dr) {
                    let type_name = pg_binary::pg_type_name(oid);
                    return Err(format!(
                        "column \"{name}\" (type {type_name}, oid {oid}) of a read over several shards \
                         cannot be returned in binary format: ask for text"
                    ));
                }
            }
            TextValue::Text(s) => {
                dr.put_i32(s.len() as i32);
                dr.extend_from_slice(s.as_bytes());
            }
        }
    }
    out.extend_from_slice(&Message::new(MessageType::DataRow, dr).encode());
    Ok(())
}

/// Encode a `NoticeResponse` ('N') wire frame with SQLSTATE `01000`.
pub fn encode_notice_frame(notice: &str) -> Vec<u8> {
    let mut n = BytesMut::with_capacity(notice.len() + 24);
    n.put_u8(b'S');
    n.extend_from_slice(b"NOTICE\0");
    n.put_u8(b'C');
    n.extend_from_slice(b"01000\0");
    n.put_u8(b'M');
    n.extend_from_slice(notice.as_bytes());
    n.put_u8(0);
    n.put_u8(0);
    Message::new(MessageType::NoticeResponse, n)
        .encode()
        .to_vec()
}

/// Encode a `CommandComplete` ('C') wire frame.
pub fn encode_command_complete_frame(tag: &str) -> Vec<u8> {
    let mut cc = BytesMut::with_capacity(tag.len() + 1);
    cc.extend_from_slice(tag.as_bytes());
    cc.put_u8(0);
    Message::new(MessageType::CommandComplete, cc)
        .encode()
        .to_vec()
}

impl MergedQueryResult {
    /// Encode `RowDescription` ('T') alone (for Extended protocol `Describe`).
    pub fn encode_row_description(&self, result_formats: &[i16]) -> Vec<u8> {
        encode_row_description_frame(&self.columns, result_formats)
    }

    /// Encode `NoticeResponse*` + `DataRow*` + `CommandComplete` without `RowDescription` or `ReadyForQuery`.
    /// Emits `ErrorResponse` (`0A000`) if a column cannot be returned in binary format.
    pub fn encode_execute_frames(&self, result_formats: &[i16]) -> Vec<u8> {
        let refused = |message: &str| {
            let fields = [
                ('S', "ERROR"),
                ('V', "ERROR"),
                ('C', "0A000"),
                ('M', message),
            ];
            let fields = fields.map(|(field, value): (char, &str)| (field, value.to_string()));
            let error = ErrorResponse {
                fields: fields.into(),
            };
            error.encode().encode().to_vec()
        };
        self.execute_frames(result_formats)
            .unwrap_or_else(|message| refused(&message))
    }

    /// [`Self::encode_execute_frames`], returning `Err(message)` when a column
    /// cannot be returned in binary format.
    pub(crate) fn execute_frames(&self, result_formats: &[i16]) -> Result<Vec<u8>, String> {
        validate_result_formats(&self.columns, result_formats)?;
        let mut reply = Vec::with_capacity(256 + self.rows.len() * 64);
        for notice in &self.notices {
            reply.extend_from_slice(&encode_notice_frame(notice));
        }
        for row in &self.rows {
            append_data_row_frame(&self.columns, row, result_formats, &mut reply)?;
        }
        reply.extend_from_slice(&encode_command_complete_frame(&format!(
            "SELECT {}",
            self.rows.len()
        )));
        Ok(reply)
    }

    /// Encode the merged result as a full PG wire response
    /// (`RowDescription + NoticeResponse* + DataRow* + CommandComplete + [ReadyForQuery]`).
    pub fn encode_pg_wire(
        &self,
        result_formats: &[i16],
        include_rfq: bool,
        rfq_status: u8,
    ) -> Vec<u8> {
        let mut reply = self.encode_row_description(result_formats);
        reply.extend_from_slice(&self.encode_execute_frames(result_formats));
        if include_rfq {
            let mut rfq = BytesMut::with_capacity(1);
            rfq.put_u8(rfq_status);
            reply.extend_from_slice(&Message::new(MessageType::ReadyForQuery, rfq).encode());
        }
        reply
    }
}

/// Compare two cells of PostgreSQL type `oid` (`NULL` comparison handled by caller).
pub(crate) fn cmp_cells(a: &TextValue, b: &TextValue, oid: u32) -> Ordering {
    let (TextValue::Text(sa), TextValue::Text(sb)) = (a, b) else {
        return Ordering::Equal;
    };
    pg_binary::cmp_pg_text(sa, sb, oid)
}

/// Evaluate a [`HavingExpr`] against a finalized aggregate row using exact typed comparison.
pub(crate) fn eval_having_expr(
    expr: &HavingExpr,
    out_cols: &[ColumnMeta],
    plan: &ScatterPlan,
    row: &[TextValue],
) -> bool {
    match expr {
        HavingExpr::And(a, b) => {
            eval_having_expr(a, out_cols, plan, row) && eval_having_expr(b, out_cols, plan, row)
        }
        HavingExpr::Or(a, b) => {
            eval_having_expr(a, out_cols, plan, row) || eval_having_expr(b, out_cols, plan, row)
        }
        HavingExpr::IsNull {
            target,
            agg_fn_fallback,
            negated,
        } => {
            let Some(col_idx) =
                resolve_having_col(target, agg_fn_fallback.as_deref(), out_cols, plan)
            else {
                return false;
            };
            let is_null = matches!(row.get(col_idx), None | Some(TextValue::Null));
            if *negated {
                !is_null
            } else {
                is_null
            }
        }
        HavingExpr::Cmp {
            target,
            agg_fn_fallback,
            op,
            rhs_text,
        } => {
            let Some(col_idx) =
                resolve_having_col(target, agg_fn_fallback.as_deref(), out_cols, plan)
            else {
                return false;
            };
            let Some(TextValue::Text(lhs)) = row.get(col_idx) else {
                return false;
            };
            let oid = out_cols.get(col_idx).map(|c| c.type_oid).unwrap_or(25);
            let ord = match oid {
                20 | 21 | 23 | 26 | 1700 => {
                    match (PgNumeric::parse(lhs), PgNumeric::parse(rhs_text)) {
                        (Some(a), Some(b)) => a.cmp(&b),
                        _ => pg_binary::cmp_pg_text(lhs, rhs_text, oid),
                    }
                }
                _ => pg_binary::cmp_pg_text(lhs, rhs_text, oid),
            };
            match op {
                HavingCmp::Gt => ord == Ordering::Greater,
                HavingCmp::Ge => ord != Ordering::Less,
                HavingCmp::Lt => ord == Ordering::Less,
                HavingCmp::Le => ord != Ordering::Greater,
                HavingCmp::Eq => ord == Ordering::Equal,
                HavingCmp::Ne => ord != Ordering::Equal,
            }
        }
    }
}

fn resolve_having_col(
    target: &str,
    agg_fn_fallback: Option<&str>,
    out_cols: &[ColumnMeta],
    plan: &ScatterPlan,
) -> Option<usize> {
    // 1. Direct match on output column name / alias.
    if let Some(pos) = out_cols
        .iter()
        .position(|c| c.name.eq_ignore_ascii_case(target))
    {
        return Some(pos);
    }
    // 2. Match canonical aggregate expression (e.g. `HAVING count(*) > 1` -> `count(*) AS n`).
    if let Some(agg) = plan
        .aggregates
        .iter()
        .find(|a| a.canonical_expr.eq_ignore_ascii_case(target))
    {
        if let Some(pos) = out_cols
            .iter()
            .position(|c| c.name.eq_ignore_ascii_case(&agg.output_name))
        {
            return Some(pos);
        }
    }
    // 3. Fallback by bare aggregate function name (when unambiguous).
    if let Some(fn_name) = agg_fn_fallback {
        if let Some(pos) = out_cols
            .iter()
            .position(|c| c.name.eq_ignore_ascii_case(fn_name))
        {
            return Some(pos);
        }
        let matching: Vec<&ProjectedAgg> = plan
            .aggregates
            .iter()
            .filter(|a| a.canonical_expr.starts_with(&format!("{fn_name}(")))
            .collect();
        if matching.len() == 1 {
            return out_cols
                .iter()
                .position(|c| c.name.eq_ignore_ascii_case(&matching[0].output_name));
        }
    }
    None
}

/// Merge shard `QueryResult` batches according to `plan`, enforcing `max_memory_bytes` (`53200`)
/// and `partial_policy`.
///
/// Delegates to the same exact streaming k-way merge engine used on the wire path
/// (with in-memory `VecRowSource` adapters; pre-sorts per-shard inputs when a
/// batch caller passes unsorted fixtures).
pub fn merge_shard_results(
    plan: &ScatterPlan,
    shard_outcomes: Vec<(String, Result<QueryResult, String>)>,
    partial_policy: PartialResultPolicy,
    max_memory_bytes: usize,
) -> Result<MergedQueryResult, (&'static str, String)> {
    let mut sources = Vec::with_capacity(shard_outcomes.len());
    let mut failures = Vec::new();
    let mut input_bytes = 0usize;

    for (shard_id, outcome) in shard_outcomes {
        match outcome {
            Ok(mut res) => {
                input_bytes = input_bytes.saturating_add(estimate_result_bytes(&res));
                if input_bytes > max_memory_bytes {
                    return Err((
                        "53200",
                        format!(
                            "scatter-gather merge exceeded max_merge_memory_bytes ({input_bytes} > {max_memory_bytes})"
                        ),
                    ));
                }
                // Batch callers may pass unsorted mock shard rows; sort each shard
                // locally to match the SQL ORDER BY that real shards execute.
                if !plan.group_sort_keys.is_empty() && plan.group_order_pushed {
                    sort_rows(&mut res.rows, &res.columns, &plan.group_sort_keys, plan);
                } else if !plan.merge_sort_keys.is_empty()
                    && plan.aggregates.is_empty()
                    && plan.group_by_keys.is_empty()
                {
                    sort_rows(&mut res.rows, &res.columns, &plan.merge_sort_keys, plan);
                }
                sources.push(VecRowSource::new(shard_id, res.columns, res.rows));
            }
            Err(err) => {
                let (sqlstate, msg) = split_sqlstate_prefix(&err);
                failures.push(ShardStreamError {
                    shard_id,
                    sqlstate,
                    message: msg,
                });
            }
        }
    }

    let mut sink = VecRowSink::default();
    let merge_res = poll_immediate_stream(stream_merge_shards(
        plan,
        &mut sources,
        failures,
        partial_policy,
        max_memory_bytes,
        &mut sink,
    ));

    match merge_res {
        Ok(_stats) => Ok(MergedQueryResult {
            columns: sink.columns,
            rows: sink.rows,
            notices: sink.notices,
        }),
        Err(err) => Err((static_sqlstate(&err.sqlstate), err.message)),
    }
}

fn split_sqlstate_prefix(err: &str) -> (String, String) {
    if err.len() >= 7
        && err.as_bytes()[5] == b':'
        && err.as_bytes()[..5]
            .iter()
            .all(|b| b.is_ascii_alphanumeric())
    {
        (err[..5].to_string(), err[6..].trim().to_string())
    } else {
        ("08006".to_string(), err.to_string())
    }
}

pub(crate) fn static_sqlstate(code: &str) -> &'static str {
    match code {
        "53200" => "53200",
        "0A000" => "0A000",
        "08006" => "08006",
        "08007" => "08007",
        "22012" => "22012",
        "22003" => "22003",
        "22P02" => "22P02",
        "22P04" => "22P04",
        "23505" => "23505",
        "23503" => "23503",
        "25P02" => "25P02",
        "40001" => "40001",
        "42501" => "42501",
        "42601" => "42601",
        "42703" => "42703",
        "42P01" => "42P01",
        "57014" => "57014",
        _ => "XX000",
    }
}

/// Poll an always-ready in-memory async future synchronously without requiring a Tokio runtime.
fn poll_immediate_stream<F: std::future::Future>(fut: F) -> F::Output {
    use std::task::{Context, Poll, Waker};
    let waker = Waker::noop();
    let mut cx = Context::from_waker(waker);
    let mut fut = std::pin::pin!(fut);
    match fut.as_mut().poll(&mut cx) {
        Poll::Ready(val) => val,
        Poll::Pending => {
            panic!("in-memory VecRowSource/VecRowSink future unexpectedly yielded Pending")
        }
    }
}

pub(crate) fn estimate_result_bytes(res: &QueryResult) -> usize {
    res.columns.iter().map(|c| c.name.len() + 32).sum::<usize>()
        + res
            .rows
            .iter()
            .map(|r| estimate_row_bytes(r))
            .sum::<usize>()
}

pub(crate) fn estimate_row_bytes(row: &[TextValue]) -> usize {
    24 + row
        .iter()
        .map(|c| match c {
            TextValue::Null => 8,
            TextValue::Text(s) => 16 + s.len(),
        })
        .sum::<usize>()
}

pub(crate) fn resolve_sort_keys(
    cols: &[ColumnMeta],
    keys: &[SortKey],
    plan: &ScatterPlan,
    for_shard_cols: bool,
) -> Vec<(usize, u32, bool, bool)> {
    keys.iter()
        .filter_map(|k| {
            let idx = if let Some(pos1) = k.positional_1based {
                let raw_idx = pos1.checked_sub(1)?;
                let mapped = if for_shard_cols {
                    plan.orig_to_shard_pos
                        .get(raw_idx)
                        .copied()
                        .unwrap_or(raw_idx)
                } else {
                    raw_idx
                };
                (mapped < cols.len()).then_some(mapped)
            } else {
                cols.iter()
                    .position(|c| c.name.eq_ignore_ascii_case(&k.col_name))
            }?;
            let oid = cols[idx].type_oid;
            // PG default: ASC => NULLS LAST, DESC => NULLS FIRST.
            let nulls_first = k.nulls_first.unwrap_or(k.descending);
            Some((idx, oid, k.descending, nulls_first))
        })
        .collect()
}

pub(crate) fn cmp_rows_by_resolved(
    a: &[TextValue],
    b: &[TextValue],
    resolved: &[(usize, u32, bool, bool)],
) -> Ordering {
    for &(idx, oid, desc, nulls_first) in resolved {
        let ca = a.get(idx).unwrap_or(&TextValue::Null);
        let cb = b.get(idx).unwrap_or(&TextValue::Null);
        let ord = match (ca, cb) {
            (TextValue::Null, TextValue::Null) => Ordering::Equal,
            (TextValue::Null, _) => {
                if nulls_first {
                    Ordering::Less
                } else {
                    Ordering::Greater
                }
            }
            (_, TextValue::Null) => {
                if nulls_first {
                    Ordering::Greater
                } else {
                    Ordering::Less
                }
            }
            _ => {
                let c = cmp_cells(ca, cb, oid);
                if desc {
                    c.reverse()
                } else {
                    c
                }
            }
        };
        if ord != Ordering::Equal {
            return ord;
        }
    }
    Ordering::Equal
}

pub(crate) fn sort_rows(
    rows: &mut [Vec<TextValue>],
    cols: &[ColumnMeta],
    keys: &[SortKey],
    plan: &ScatterPlan,
) {
    let resolved = resolve_sort_keys(cols, keys, plan, true);
    if resolved.is_empty() {
        return;
    }
    rows.sort_by(|a, b| cmp_rows_by_resolved(a, b, &resolved));
}

/// Execute `plan.shard_sql` concurrently across `shard_targets` within `timeout_ms` and merge.
pub async fn execute_scatter_gather(
    plan: &ScatterPlan,
    shard_targets: Vec<(String, BackendConfig)>,
    timeout_ms: u64,
    partial_policy: PartialResultPolicy,
    max_memory_bytes: usize,
) -> Result<MergedQueryResult, (&'static str, String)> {
    let sql = plan.shard_sql.clone();
    let deadline = Duration::from_millis(timeout_ms.max(50));
    let mut join_set = tokio::task::JoinSet::new();

    for (shard_id, mut bcfg) in shard_targets {
        bcfg.query_timeout = deadline;
        bcfg.connect_timeout = deadline;
        let q = sql.clone();
        join_set.spawn(async move {
            let res = tokio::time::timeout(deadline, async {
                let mut cli = BackendClient::connect(&bcfg)
                    .await
                    .map_err(|e| e.to_string())?;
                let bounded = cli
                    .simple_query_bounded(&q, usize::MAX, max_memory_bytes)
                    .await
                    .map_err(|e| e.to_string())?;
                cli.close().await;
                if bounded.truncation.byte_limit_hit {
                    return Err("53200: shard result exceeded max_merge_memory_bytes".to_string());
                }
                Ok::<QueryResult, String>(bounded.result)
            })
            .await;
            let flat = match res {
                Ok(inner) => inner,
                Err(_) => Err(format!("scatter shard timeout after {timeout_ms}ms")),
            };
            (shard_id, flat)
        });
    }

    let mut outcomes = Vec::new();
    while let Some(joined) = join_set.join_next().await {
        if let Ok((id, res)) = joined {
            if let Err(ref msg) = res {
                if msg.starts_with("53200:") {
                    return Err(("53200", msg.clone()));
                }
            }
            outcomes.push((id, res));
        }
    }

    merge_shard_results(plan, outcomes, partial_policy, max_memory_bytes)
}

/// Check whether a multi-shard `ScatterRead` SQL statement uses a construct that
/// cannot be executed accurately by HeliosProxy's streaming scatter-gather engine
/// without a distributed planner. Returns `Some(("0A000", message))` to fail closed.
pub fn check_unsupported_scatter_sql(
    sql: &str,
    snap: &super::map::ShardMapSnapshot,
    primary_policy: Option<&super::map::TablePlacement>,
) -> Option<(&'static str, String)> {
    let trimmed = sql.trim().trim_end_matches(';').trim();
    let toks = scan_tokens(trimmed);
    if toks.is_empty() {
        return None;
    }

    // 1. FETCH ... WITH TIES / PERCENT (plain integer FETCH FIRST/NEXT n ROW(S) ONLY is supported).
    for i in 0..toks.len() {
        if toks[i].depth == 0
            && is_kw(&toks[i], "FETCH")
            && toks
                .get(i + 1)
                .is_some_and(|n| is_kw(n, "FIRST") || is_kw(n, "NEXT"))
            && parse_fetch_only_end(&toks, i + 1).is_none()
        {
            return Some((
                "0A000",
                "FETCH WITH TIES, PERCENT, or non-integer row count is not supported across shards"
                    .to_string(),
            ));
        }
    }

    // 2. Top-level SELECT DISTINCT ON (...).
    let top_words = top_level_words(&toks);
    let sel_head = top_words.iter().position(|w| is_kw(w, "SELECT"));
    if let Some(sh) = sel_head {
        if top_words.get(sh + 1).is_some_and(|w| is_kw(w, "DISTINCT"))
            && top_words.get(sh + 2).is_some_and(|w| is_kw(w, "ON"))
        {
            return Some((
                "0A000",
                "SELECT DISTINCT ON is not supported across shards".to_string(),
            ));
        }
    }

    // 3. Top-level set operations: UNION (non-ALL, or ALL with ORDER/LIMIT/OFFSET/FETCH),
    //    INTERSECT, EXCEPT.
    let clauses = locate_top_level_clauses(&toks, trimmed.len());
    let has_top_order_or_limit = clauses.order_by.is_some()
        || clauses.limit_tok.is_some()
        || clauses.offset_tok.is_some()
        || clauses.fetch_span.is_some();
    for i in 0..toks.len() {
        if toks[i].depth != 0 || toks[i].is_str || toks[i].is_ident {
            continue;
        }
        if is_kw(&toks[i], "INTERSECT") || is_kw(&toks[i], "EXCEPT") {
            return Some((
                "0A000",
                "set operations (UNION/INTERSECT/EXCEPT) are not supported across shards"
                    .to_string(),
            ));
        }
        if is_kw(&toks[i], "UNION") {
            let is_all = toks.get(i + 1).is_some_and(|n| is_kw(n, "ALL"));
            if !is_all || has_top_order_or_limit {
                return Some((
                    "0A000",
                    "set operations (UNION/INTERSECT/EXCEPT) are not supported across shards"
                        .to_string(),
                ));
            }
        }
    }

    // 4. COLLATE in top-level ORDER BY or GROUP BY.
    for span in [clauses.order_by, clauses.group_by].into_iter().flatten() {
        if toks[span.0..span.1]
            .iter()
            .any(|t| t.depth == 0 && is_kw(t, "COLLATE"))
        {
            return Some((
                "0A000",
                "COLLATE in ORDER BY or GROUP BY is not supported across shards".to_string(),
            ));
        }
    }

    // 5. WITH CTEs containing grouping/aggregates/DISTINCT/limits/windows/set-ops,
    //    or outer query aggregating/grouping/distincting over a CTE.
    let mut cte_names: Vec<String> = Vec::new();
    let outer_start = if toks.first().is_some_and(|t| is_kw(t, "WITH")) {
        let mut idx = 1usize;
        if toks.get(idx).is_some_and(|t| is_kw(t, "RECURSIVE")) {
            idx += 1;
        }
        while let Some(name_tok) = toks.get(idx) {
            if is_kw(name_tok, "SELECT")
                || is_kw(name_tok, "INSERT")
                || is_kw(name_tok, "UPDATE")
                || is_kw(name_tok, "DELETE")
            {
                break;
            }
            if !name_tok.is_str {
                cte_names.push(super::map::normalize_ident(&name_tok.raw));
            }
            idx += 1;
            // Skip optional column list `(c1, c2)`.
            if toks.get(idx).is_some_and(|t| t.text == "(") {
                if let Some(close) = find_matching_paren(&toks, idx) {
                    idx = close + 1;
                } else {
                    break;
                }
            }
            if !toks.get(idx).is_some_and(|t| is_kw(t, "AS")) {
                break;
            }
            idx += 1;
            // Skip optional MATERIALIZED / NOT MATERIALIZED.
            if toks.get(idx).is_some_and(|t| is_kw(t, "NOT")) {
                idx += 1;
            }
            if toks.get(idx).is_some_and(|t| is_kw(t, "MATERIALIZED")) {
                idx += 1;
            }
            if toks.get(idx).is_some_and(|t| t.text == "(") {
                let Some(close) = find_matching_paren(&toks, idx) else {
                    break;
                };
                if subquery_has_non_distributable_ops(&toks[idx + 1..close]) {
                    return Some((
                        "0A000",
                        "CTE with aggregates, grouping, DISTINCT, limits, windows, or set operations is not supported across shards"
                            .to_string(),
                    ));
                }
                idx = close + 1;
            }
            if toks.get(idx).is_some_and(|t| t.text == ",") {
                idx += 1;
                continue;
            }
            break;
        }
        idx
    } else {
        0
    };

    // 6. Derived tables `FROM (SELECT ...)` / `JOIN (SELECT ...)` with non-distributable ops.
    for i in outer_start..toks.len() {
        if toks[i].depth != 0 {
            continue;
        }
        if (is_kw(&toks[i], "FROM") || is_kw(&toks[i], "JOIN"))
            && toks.get(i + 1).is_some_and(|t| t.text == "(")
        {
            if let Some(close) = find_matching_paren(&toks, i + 1) {
                let inner = &toks[i + 2..close];
                if inner
                    .first()
                    .is_some_and(|t| is_kw(t, "SELECT") || is_kw(t, "WITH"))
                    && subquery_has_non_distributable_ops(inner)
                {
                    return Some((
                        "0A000",
                        "derived table subquery with aggregates, grouping, DISTINCT, limits, windows, or set operations is not supported across shards"
                            .to_string(),
                    ));
                }
            }
        }
    }

    // Check top-level SELECT list, FROM, WHERE, HAVING.
    let outer = &toks[outer_start..];
    if let Some(sel_idx) = outer
        .iter()
        .position(|t| t.depth == 0 && is_kw(t, "SELECT"))
    {
        let mut item_start = sel_idx + 1;
        if outer
            .get(item_start)
            .is_some_and(|t| t.depth == 0 && (is_kw(t, "ALL") || is_kw(t, "DISTINCT")))
        {
            item_start += 1;
        }
        let from_rel = outer[item_start..]
            .iter()
            .position(|t| t.depth == 0 && is_kw(t, "FROM"))
            .map(|p| item_start + p);
        let select_end = from_rel.unwrap_or(outer.len());
        let select_slice = &outer[item_start..select_end];

        // 7. Scalar subqueries in SELECT list.
        if contains_subquery(select_slice) {
            return Some((
                "0A000",
                "scalar subquery is not supported across shards".to_string(),
            ));
        }

        // 8. Aggregate DISTINCT, ordered STRING_AGG/ARRAY_AGG, compound expressions over aggs,
        //    and outer aggregates/GROUP BY/DISTINCT over a CTE.
        let mut outer_has_agg_or_group = clauses.group_by.is_some() || clauses.having.is_some();
        if outer
            .get(sel_idx + 1)
            .is_some_and(|t| t.depth == 0 && is_kw(t, "DISTINCT"))
        {
            outer_has_agg_or_group = true;
        }
        for item in split_toks_top_level_commas(select_slice) {
            if let Some(err) = check_select_item_aggs(item) {
                return Some(err);
            }
            if contains_agg_call(item) {
                outer_has_agg_or_group = true;
            }
        }
        if !cte_names.is_empty() && outer_has_agg_or_group {
            return Some((
                "0A000",
                "CTE with aggregates, grouping, DISTINCT, limits, windows, or set operations is not supported across shards"
                    .to_string(),
            ));
        }

        // 9. Reference outer joins & FULL OUTER JOIN across shards.
        if let Some(from_idx) = from_rel {
            if let Some(err) = check_from_outer_joins(&outer[from_idx..], snap) {
                return Some(err);
            }
        }

        // 10. Window functions `OVER (...)` / `WINDOW name AS (...)`.
        if let Some(err) = check_window_partitioning(outer, primary_policy) {
            return Some(err);
        }

        // 11. Subqueries in WHERE / HAVING / ON (allow only colocated shard-key correlated EXISTS).
        if let Some(span) = clauses.having {
            if contains_subquery(&toks[span.0..span.1]) {
                return Some((
                    "0A000",
                    "scalar subquery is not supported across shards".to_string(),
                ));
            }
        }
        if let Some(from_idx) = from_rel {
            if let Some(err) = check_where_on_subqueries(&outer[from_idx..], snap, primary_policy) {
                return Some(err);
            }
        }
    }

    None
}

fn is_kw(tok: &SqlTok, kw: &str) -> bool {
    !tok.is_str && !tok.is_ident && tok.text.eq_ignore_ascii_case(kw)
}

fn is_agg_func_name(name: &str) -> bool {
    matches!(
        name.to_ascii_lowercase().as_str(),
        "count"
            | "sum"
            | "avg"
            | "min"
            | "max"
            | "bool_and"
            | "bool_or"
            | "string_agg"
            | "array_agg"
            | "bit_and"
            | "bit_or"
            | "bit_xor"
            | "json_agg"
            | "jsonb_agg"
            | "percentile_cont"
            | "percentile_disc"
            | "stddev"
            | "stddev_pop"
            | "stddev_samp"
            | "variance"
            | "var_pop"
            | "var_samp"
    )
}

fn find_matching_paren(toks: &[SqlTok], open_idx: usize) -> Option<usize> {
    let mut depth = 0usize;
    for (idx, tok) in toks.iter().enumerate().skip(open_idx) {
        if !tok.is_str && !tok.is_ident {
            if tok.text == "(" {
                depth += 1;
            } else if tok.text == ")" {
                depth = depth.saturating_sub(1);
                if depth == 0 {
                    return Some(idx);
                }
            }
        }
    }
    None
}

fn contains_agg_call(toks: &[SqlTok]) -> bool {
    toks.windows(2)
        .any(|w| !w[0].is_str && is_agg_func_name(&w[0].text) && !w[1].is_str && w[1].text == "(")
}

fn contains_subquery(toks: &[SqlTok]) -> bool {
    toks.windows(2).any(|w| {
        !w[0].is_str && w[0].text == "(" && (is_kw(&w[1], "SELECT") || is_kw(&w[1], "WITH"))
    })
}

fn subquery_has_non_distributable_ops(toks: &[SqlTok]) -> bool {
    if contains_agg_call(toks) {
        return true;
    }
    toks.iter().any(|t| {
        is_kw(t, "DISTINCT")
            || is_kw(t, "GROUP")
            || is_kw(t, "HAVING")
            || is_kw(t, "LIMIT")
            || is_kw(t, "OFFSET")
            || is_kw(t, "FETCH")
            || is_kw(t, "OVER")
            || is_kw(t, "UNION")
            || is_kw(t, "INTERSECT")
            || is_kw(t, "EXCEPT")
    })
}

fn split_toks_top_level_commas(toks: &[SqlTok]) -> Vec<&[SqlTok]> {
    if toks.is_empty() {
        return Vec::new();
    }
    let base_depth = toks[0].depth;
    let mut out = Vec::new();
    let mut start = 0usize;
    for (idx, tok) in toks.iter().enumerate() {
        if tok.depth == base_depth && !tok.is_str && !tok.is_ident && tok.text == "," {
            out.push(&toks[start..idx]);
            start = idx + 1;
        }
    }
    out.push(&toks[start..]);
    out
}

fn check_select_item_aggs(item: &[SqlTok]) -> Option<(&'static str, String)> {
    if item.is_empty() || !contains_agg_call(item) {
        return None;
    }
    // Window functions like `sum(amt) OVER (...)` are handled by check_window_partitioning.
    if item.iter().any(|t| is_kw(t, "OVER")) {
        return None;
    }
    // Must start with `<agg_func> ( ... )` optionally followed by `[AS] <alias>`.
    let is_bare = item.len() >= 3
        && !item[0].is_str
        && is_agg_func_name(&item[0].text)
        && !item[1].is_str
        && item[1].text == "(";
    if !is_bare {
        return Some((
            "0A000",
            "compound expressions over aggregates are not supported across shards".to_string(),
        ));
    }
    let Some(close) = find_matching_paren(item, 1) else {
        return Some((
            "0A000",
            "compound expressions over aggregates are not supported across shards".to_string(),
        ));
    };
    let rest = &item[close + 1..];
    let tail_ok = rest.is_empty()
        || (rest.len() == 1 && !rest[0].is_str && !is_kw(&rest[0], "FILTER"))
        || (rest.len() == 2 && is_kw(&rest[0], "AS") && !rest[1].is_str);
    if !tail_ok {
        return Some((
            "0A000",
            "compound expressions over aggregates are not supported across shards".to_string(),
        ));
    }
    let inner = &item[2..close];
    let inner_depth = item[1].depth + 1;
    if inner
        .iter()
        .any(|t| t.depth == inner_depth && is_kw(t, "DISTINCT"))
    {
        return Some((
            "0A000",
            "aggregates with DISTINCT are not supported across shards".to_string(),
        ));
    }
    if (item[0].text.eq_ignore_ascii_case("string_agg")
        || item[0].text.eq_ignore_ascii_case("array_agg"))
        && inner
            .windows(2)
            .any(|w| w[0].depth == inner_depth && is_kw(&w[0], "ORDER") && is_kw(&w[1], "BY"))
    {
        return Some((
            "0A000",
            "ordered STRING_AGG or ARRAY_AGG is not supported across shards".to_string(),
        ));
    }
    None
}

fn check_window_partitioning(
    outer: &[SqlTok],
    primary_policy: Option<&super::map::TablePlacement>,
) -> Option<(&'static str, String)> {
    let check_spec = |spec: &[SqlTok]| -> Option<(&'static str, String)> {
        let Some(policy) = primary_policy else {
            return Some((
                "0A000",
                "window function without shard-key PARTITION BY is not supported across shards"
                    .to_string(),
            ));
        };
        if policy.class != crate::config::TableShardClass::Sharded || policy.key_columns.is_empty()
        {
            return Some((
                "0A000",
                "window function without shard-key PARTITION BY is not supported across shards"
                    .to_string(),
            ));
        }
        let spec_depth = spec.first().map_or(0, |t| t.depth);
        let Some(part_pos) = spec.windows(2).position(|w| {
            w[0].depth == spec_depth && is_kw(&w[0], "PARTITION") && is_kw(&w[1], "BY")
        }) else {
            return Some((
                "0A000",
                "window function without shard-key PARTITION BY is not supported across shards"
                    .to_string(),
            ));
        };
        let after_part = &spec[part_pos + 2..];
        let part_end = after_part
            .iter()
            .position(|t| {
                t.depth == spec_depth
                    && (is_kw(t, "ORDER")
                        || is_kw(t, "ROWS")
                        || is_kw(t, "RANGE")
                        || is_kw(t, "GROUPS"))
            })
            .unwrap_or(after_part.len());
        let part_cols: Vec<String> = split_toks_top_level_commas(&after_part[..part_end])
            .into_iter()
            .filter_map(|col_toks| {
                if col_toks.len() == 1 {
                    Some(super::map::normalize_ident(&col_toks[0].raw))
                } else if col_toks.len() == 3 && col_toks[1].text == "." {
                    Some(super::map::normalize_ident(&col_toks[2].raw))
                } else {
                    None
                }
            })
            .collect();
        let all_keys_covered = policy.key_columns.iter().all(|kc| {
            let norm_k = super::map::normalize_ident(&kc.name);
            part_cols.iter().any(|c| c == &norm_k)
        });
        if all_keys_covered {
            None
        } else {
            Some((
                "0A000",
                "window function without shard-key PARTITION BY is not supported across shards"
                    .to_string(),
            ))
        }
    };

    for i in 0..outer.len() {
        if is_kw(&outer[i], "OVER") {
            if outer.get(i + 1).is_some_and(|t| t.text == "(") {
                if let Some(close) = find_matching_paren(outer, i + 1) {
                    if let Some(err) = check_spec(&outer[i + 2..close]) {
                        return Some(err);
                    }
                }
            } else {
                return Some((
                    "0A000",
                    "window function without shard-key PARTITION BY is not supported across shards"
                        .to_string(),
                ));
            }
        }
        if is_kw(&outer[i], "WINDOW")
            && outer.get(i + 2).is_some_and(|t| is_kw(t, "AS"))
            && outer.get(i + 3).is_some_and(|t| t.text == "(")
        {
            if let Some(close) = find_matching_paren(outer, i + 3) {
                if let Some(err) = check_spec(&outer[i + 4..close]) {
                    return Some(err);
                }
            }
        }
    }
    None
}

fn read_table_name_at(toks: &[SqlTok], pos: usize) -> Option<(String, usize)> {
    let first = toks.get(pos)?;
    if first.is_str || first.text == "(" {
        return None;
    }
    if toks.get(pos + 1).is_some_and(|t| t.text == ".") {
        let tbl = toks.get(pos + 2)?;
        Some((format!("{}.{}", first.raw, tbl.raw), pos + 3))
    } else {
        Some((first.raw.clone(), pos + 1))
    }
}

fn check_from_outer_joins(
    from_to_end: &[SqlTok],
    snap: &super::map::ShardMapSnapshot,
) -> Option<(&'static str, String)> {
    let base_depth = from_to_end.first()?.depth;
    let end = from_to_end
        .iter()
        .position(|t| {
            t.depth == base_depth
                && (is_kw(t, "WHERE")
                    || is_kw(t, "GROUP")
                    || is_kw(t, "HAVING")
                    || is_kw(t, "ORDER")
                    || is_kw(t, "LIMIT")
                    || is_kw(t, "OFFSET")
                    || is_kw(t, "FETCH")
                    || is_kw(t, "WINDOW")
                    || is_kw(t, "FOR"))
        })
        .unwrap_or(from_to_end.len());
    let clause = &from_to_end[..end];
    let mut i = 1usize;
    let mut seen_ref = false;
    let mut seen_sharded = false;
    if clause.get(i).is_some_and(|t| is_kw(t, "ONLY")) {
        i += 1;
    }
    if let Some((tbl, next)) = read_table_name_at(clause, i) {
        if let Some(p) = snap.table(&tbl) {
            seen_ref |= p.class == crate::config::TableShardClass::Reference;
            seen_sharded |= p.class == crate::config::TableShardClass::Sharded;
        }
        i = next;
    }
    while i < clause.len() {
        if clause[i].depth != base_depth {
            i += 1;
            continue;
        }
        let join_kind = if is_kw(&clause[i], "LEFT") {
            Some("LEFT")
        } else if is_kw(&clause[i], "RIGHT") {
            Some("RIGHT")
        } else if is_kw(&clause[i], "FULL") {
            Some("FULL")
        } else if is_kw(&clause[i], "JOIN")
            || is_kw(&clause[i], "INNER")
            || is_kw(&clause[i], "CROSS")
        {
            Some("INNER")
        } else {
            None
        };
        if let Some(jk) = join_kind {
            if let Some(jpos) = clause[i..]
                .iter()
                .position(|t| t.depth == base_depth && is_kw(t, "JOIN"))
            {
                let mut tpos = i + jpos + 1;
                if clause.get(tpos).is_some_and(|t| is_kw(t, "ONLY")) {
                    tpos += 1;
                }
                let right_class = read_table_name_at(clause, tpos)
                    .and_then(|(tbl, _)| snap.table(&tbl).map(|p| p.class));
                let right_is_ref = right_class == Some(crate::config::TableShardClass::Reference);
                let right_is_sharded = right_class == Some(crate::config::TableShardClass::Sharded);
                if jk == "FULL" && (seen_sharded || right_is_sharded) {
                    return Some((
                        "0A000",
                        "outer join preserving a reference table or FULL OUTER JOIN across shards is not supported"
                            .to_string(),
                    ));
                }
                if jk == "LEFT" && seen_ref && !seen_sharded {
                    return Some((
                        "0A000",
                        "outer join preserving a reference table or FULL OUTER JOIN across shards is not supported"
                            .to_string(),
                    ));
                }
                if jk == "RIGHT" && seen_sharded && right_is_ref {
                    return Some((
                        "0A000",
                        "outer join preserving a reference table or FULL OUTER JOIN across shards is not supported"
                            .to_string(),
                    ));
                }
                seen_ref |= right_is_ref;
                seen_sharded |= right_is_sharded;
                i = tpos;
                continue;
            }
        }
        i += 1;
    }
    None
}

fn check_where_on_subqueries(
    from_to_end: &[SqlTok],
    snap: &super::map::ShardMapSnapshot,
    primary_policy: Option<&super::map::TablePlacement>,
) -> Option<(&'static str, String)> {
    let base_depth = from_to_end.first()?.depth;
    let mut i = 0usize;
    // Track table aliases declared in the outer FROM/JOIN for correlated EXISTS checks.
    let mut outer_aliases: Vec<(String, String)> = Vec::new();
    while i < from_to_end.len() {
        if from_to_end[i].depth == base_depth
            && (is_kw(&from_to_end[i], "FROM") || is_kw(&from_to_end[i], "JOIN"))
        {
            let mut p = i + 1;
            if from_to_end.get(p).is_some_and(|t| is_kw(t, "ONLY")) {
                p += 1;
            }
            if let Some((tbl, after)) = read_table_name_at(from_to_end, p) {
                let norm_tbl = super::map::normalize_ident(&tbl);
                outer_aliases.push((norm_tbl.clone(), norm_tbl.clone()));
                if let Some(tok) = from_to_end.get(after) {
                    if is_kw(tok, "AS") {
                        if let Some(alias) = from_to_end.get(after + 1) {
                            outer_aliases.push((super::map::normalize_ident(&alias.raw), norm_tbl));
                        }
                    } else if tok.depth == base_depth
                        && !tok.is_str
                        && tok.text != ","
                        && tok.text != "("
                        && !is_kw(tok, "ON")
                        && !is_kw(tok, "WHERE")
                        && !is_kw(tok, "JOIN")
                        && !is_kw(tok, "LEFT")
                        && !is_kw(tok, "RIGHT")
                        && !is_kw(tok, "FULL")
                        && !is_kw(tok, "INNER")
                        && !is_kw(tok, "CROSS")
                        && !is_kw(tok, "GROUP")
                        && !is_kw(tok, "ORDER")
                        && !is_kw(tok, "HAVING")
                        && !is_kw(tok, "LIMIT")
                        && !is_kw(tok, "OFFSET")
                        && !is_kw(tok, "FETCH")
                    {
                        outer_aliases.push((super::map::normalize_ident(&tok.raw), norm_tbl));
                    }
                }
            }
        }
        if from_to_end[i].depth == base_depth && is_kw(&from_to_end[i], "WHERE") {
            let wend = from_to_end[i + 1..]
                .iter()
                .position(|t| {
                    t.depth == base_depth
                        && (is_kw(t, "GROUP")
                            || is_kw(t, "HAVING")
                            || is_kw(t, "ORDER")
                            || is_kw(t, "LIMIT")
                            || is_kw(t, "OFFSET")
                            || is_kw(t, "FETCH")
                            || is_kw(t, "WINDOW")
                            || is_kw(t, "FOR"))
                })
                .map_or(from_to_end.len(), |p| i + 1 + p);
            let wslice = &from_to_end[i + 1..wend];
            let mut j = 0usize;
            while j + 1 < wslice.len() {
                if !wslice[j].is_str
                    && wslice[j].text == "("
                    && (is_kw(&wslice[j + 1], "SELECT") || is_kw(&wslice[j + 1], "WITH"))
                {
                    let Some(close) = find_matching_paren(wslice, j) else {
                        return Some((
                            "0A000",
                            "subquery predicate across shards is not supported".to_string(),
                        ));
                    };
                    let is_exists = j > 0 && is_kw(&wslice[j - 1], "EXISTS");
                    if !is_exists
                        || !is_colocated_shard_key_exists(
                            &wslice[j + 1..close],
                            snap,
                            primary_policy,
                            &outer_aliases,
                        )
                    {
                        return Some((
                            "0A000",
                            "subquery predicate across shards is not supported".to_string(),
                        ));
                    }
                    j = close + 1;
                    continue;
                }
                j += 1;
            }
            break;
        }
        i += 1;
    }
    None
}

fn is_colocated_shard_key_exists(
    inner: &[SqlTok],
    snap: &super::map::ShardMapSnapshot,
    primary_policy: Option<&super::map::TablePlacement>,
    outer_aliases: &[(String, String)],
) -> bool {
    let Some(outer_p) = primary_policy else {
        return false;
    };
    let Some(ref outer_group) = outer_p.colocation_group else {
        return false;
    };
    if outer_p.key_columns.len() != 1 {
        return false;
    }
    let outer_key = super::map::normalize_ident(&outer_p.key_columns[0].name);
    let inner_depth = inner.first().map_or(0, |t| t.depth);
    let Some(from_pos) = inner
        .iter()
        .position(|t| t.depth == inner_depth && is_kw(t, "FROM"))
    else {
        return false;
    };
    let Some((inner_tbl, after_tbl)) = read_table_name_at(inner, from_pos + 1) else {
        return false;
    };
    let Some(inner_p) = snap.table(&inner_tbl) else {
        return false;
    };
    if inner_p.class != crate::config::TableShardClass::Sharded
        || inner_p.colocation_group.as_deref() != Some(outer_group.as_str())
        || inner_p.key_columns.len() != 1
    {
        return false;
    }
    let inner_key = super::map::normalize_ident(&inner_p.key_columns[0].name);
    let inner_norm_tbl = super::map::normalize_ident(&inner_tbl);
    let mut inner_alias = inner_norm_tbl.clone();
    if let Some(tok) = inner.get(after_tbl) {
        if is_kw(tok, "AS") {
            if let Some(a) = inner.get(after_tbl + 1) {
                inner_alias = super::map::normalize_ident(&a.raw);
            }
        } else if tok.depth == inner_depth && !tok.is_str && !is_kw(tok, "WHERE") {
            inner_alias = super::map::normalize_ident(&tok.raw);
        }
    }
    let Some(where_pos) = inner
        .iter()
        .position(|t| t.depth == inner_depth && is_kw(t, "WHERE"))
    else {
        return false;
    };
    let wslice = &inner[where_pos + 1..];
    // Scan for `a.col1 = b.col2` matching `(inner_alias.inner_key, outer_alias.outer_key)`.
    let is_inner_ref = |q: &str, c: &str| {
        let nq = super::map::normalize_ident(q);
        let nc = super::map::normalize_ident(c);
        nc == inner_key && (nq == inner_alias || nq == inner_norm_tbl)
    };
    let is_outer_ref = |q: &str, c: &str| {
        let nq = super::map::normalize_ident(q);
        let nc = super::map::normalize_ident(c);
        nc == outer_key
            && outer_aliases
                .iter()
                .any(|(alias, tbl)| alias == &nq && tbl == &outer_p.name)
    };
    wslice.windows(7).any(|w| {
        w[1].text == "."
            && w[3].text == "="
            && w[5].text == "."
            && ((is_inner_ref(&w[0].raw, &w[2].raw) && is_outer_ref(&w[4].raw, &w[6].raw))
                || (is_outer_ref(&w[0].raw, &w[2].raw) && is_inner_ref(&w[4].raw, &w[6].raw)))
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn meta(name: &str, oid: u32) -> ColumnMeta {
        ColumnMeta {
            name: name.into(),
            type_oid: oid,
        }
    }

    #[test]
    fn a_multibyte_select_list_is_read_like_an_ascii_one() {
        for (text, twin) in crate::protocol::multibyte_twins("SELECT a, b FROM t WHERE c = 1") {
            assert_eq!(
                find_top_level_from(&text),
                find_top_level_from(&twin),
                "{text}"
            );
        }
        assert_eq!(find_top_level_from("numéro FROM 表"), Some(8));
    }

    /// Supported binary types convert cleanly; genuinely unsupported built-in types
    /// fail closed with `0A000` naming the column and type.
    #[test]
    fn a_binary_column_is_converted_or_refused() {
        let converted: &[(u32, &str, &[u8])] = &[
            (16, "t", &[1]),
            (17, "\\x00ff", &[0, 255]),
            (20, "-2", &(-2i64).to_be_bytes()),
            (21, "7", &7i16.to_be_bytes()),
            (23, "7", &7i32.to_be_bytes()),
            (26, "4000000000", &4_000_000_000u32.to_be_bytes()),
            (700, "1.5", &1.5f32.to_be_bytes()),
            (701, "-Infinity", &f64::NEG_INFINITY.to_be_bytes()),
            (1043, "é", "é".as_bytes()),
            (1082, "2026-12-24", &9_854i32.to_be_bytes()),
            (
                1083,
                "01:02:03.000004",
                &((3723i64 * 1_000_000) + 4).to_be_bytes(),
            ),
            (1114, "2000-01-01 00:00:00", &0i64.to_be_bytes()),
            (1184, "2000-01-01 02:00:00+02", &0i64.to_be_bytes()),
            (1700, "12.5", &[0, 2, 0, 0, 0, 0, 0, 1, 0, 12, 0x13, 0x88]),
            (
                2950,
                "00000000-0000-0000-0000-0000000000ff",
                &255u128.to_be_bytes(),
            ),
            (3802, "{}", b"\x01{}"),
            (16_384, "an enum's label", b"an enum's label"),
        ];
        for (oid, text, binary) in converted {
            let mut cell = BytesMut::new();
            assert!(pg_binary::put_binary_cell(*oid, text, &mut cell), "{oid}");
            assert_eq!(cell[..4], (binary.len() as u32).to_be_bytes(), "{oid}");
            assert_eq!(&cell[4..], *binary, "{oid}");
        }

        // Arrays are now supported in binary too.
        for (oid, text) in [
            (1007, "{1,2,NULL}"),
            (1016, "{100,200}"),
            (1231, "{10.10,20.20}"),
            (1182, "{2000-01-01,2026-12-24}"),
            (1115, "{2000-01-01 00:00:00}"),
            (1185, "{2000-01-01 02:00:00+02}"),
            (1009, "{alpha,\"beta,gamma\"}"),
            (1000, "{t,f,NULL}"),
        ] {
            let result = MergedQueryResult {
                columns: vec![meta("a", 23), meta("b", oid)],
                rows: vec![vec![
                    TextValue::Text("1".into()),
                    TextValue::Text(text.into()),
                ]],
                notices: Vec::new(),
            };
            assert!(result.execute_frames(&[1, 1]).is_ok(), "oid={oid}");
        }

        // Genuinely unsupported built-in types (point, inet, int4range) and malformed bytea escape fail closed with 0A000.
        let refused = [
            (600, "(1,2)"),
            (869, "127.0.0.1"),
            (3904, "[1,10)"),
            (17, "a\\000"),
        ];
        for (oid, text) in refused {
            let result = MergedQueryResult {
                columns: vec![meta("a", 23), meta("b", oid)],
                rows: vec![vec![
                    TextValue::Text("1".into()),
                    TextValue::Text(text.into()),
                ]],
                notices: Vec::new(),
            };
            let error = result.execute_frames(&[1, 1]).unwrap_err();
            assert!(error.contains("column \"b\""), "{error}");
            assert_eq!(result.encode_execute_frames(&[1])[0], b'E', "{oid}");
            assert!(result.execute_frames(&[1, 0]).is_ok(), "{oid}");
            assert!(result.execute_frames(&[]).is_ok(), "{oid}");
        }
    }

    #[test]
    fn merge_order_limit_offset_distinct_avg_group_having() {
        // 1. ORDER BY + OFFSET + LIMIT + DISTINCT
        let plan = ScatterPlan::compile(
            "SELECT DISTINCT customer_id, total FROM orders ORDER BY total DESC, customer_id ASC LIMIT 2 OFFSET 1",
        );
        assert!(plan.distinct);
        assert!(plan.distinct_sorted_all);
        assert!(plan.shard_sql.contains("LIMIT 3"), "{}", plan.shard_sql);
        assert!(!plan.shard_sql.contains("OFFSET 1"), "{}", plan.shard_sql);
        let cols = vec![meta("customer_id", 23), meta("total", 23)];
        let s0 = QueryResult {
            columns: cols.clone(),
            rows: vec![
                vec![TextValue::Text("1".into()), TextValue::Text("100".into())],
                vec![TextValue::Text("2".into()), TextValue::Text("50".into())],
            ],
            command_tag: "SELECT 2".into(),
        };
        let s1 = QueryResult {
            columns: cols,
            rows: vec![
                vec![TextValue::Text("1".into()), TextValue::Text("100".into())],
                vec![TextValue::Text("3".into()), TextValue::Text("200".into())],
            ],
            command_tag: "SELECT 2".into(),
        };
        let merged = merge_shard_results(
            &plan,
            vec![("s0".into(), Ok(s0)), ("s1".into(), Ok(s1))],
            PartialResultPolicy::Fail,
            1024 * 1024,
        )
        .unwrap();
        assert_eq!(merged.rows.len(), 2);
        assert_eq!(merged.rows[0][0], TextValue::Text("1".into()));
        assert_eq!(merged.rows[1][0], TextValue::Text("2".into()));

        // 2. AVG rewrite (exact numeric scale) + GROUP BY + HAVING
        let avg_plan = ScatterPlan::compile(
            "SELECT region, AVG(amount) AS avg_amt, COUNT(*) AS cnt FROM orders GROUP BY region HAVING cnt > 2",
        );
        assert!(avg_plan.shard_sql.contains("__hdb_avg_sum_1"));
        assert!(avg_plan.shard_sql.contains("__hdb_avg_cnt_1"));
        assert!(avg_plan.shard_sql.contains("ORDER BY region"));
        let acols = vec![
            meta("region", 25),
            meta("__hdb_avg_sum_1", 1700),
            meta("__hdb_avg_cnt_1", 20),
            meta("cnt", 20),
        ];
        let a0 = QueryResult {
            columns: acols.clone(),
            rows: vec![
                vec![
                    TextValue::Text("eu".into()),
                    TextValue::Text("100".into()),
                    TextValue::Text("2".into()),
                    TextValue::Text("2".into()),
                ],
                vec![
                    TextValue::Text("us".into()),
                    TextValue::Text("50".into()),
                    TextValue::Text("1".into()),
                    TextValue::Text("1".into()),
                ],
            ],
            command_tag: "SELECT 2".into(),
        };
        let a1 = QueryResult {
            columns: acols,
            rows: vec![vec![
                TextValue::Text("eu".into()),
                TextValue::Text("200".into()),
                TextValue::Text("2".into()),
                TextValue::Text("2".into()),
            ]],
            command_tag: "SELECT 1".into(),
        };
        let amerged = merge_shard_results(
            &avg_plan,
            vec![("s0".into(), Ok(a0)), ("s1".into(), Ok(a1))],
            PartialResultPolicy::Fail,
            1024 * 1024,
        )
        .unwrap();
        assert_eq!(amerged.rows.len(), 1);
        assert_eq!(amerged.rows[0][0], TextValue::Text("eu".into()));
        assert_eq!(
            amerged.rows[0][1],
            TextValue::Text("75.0000000000000000".into())
        );
        assert_eq!(amerged.rows[0][2], TextValue::Text("4".into()));

        // 3. Memory budget overflow -> SQLSTATE 53200
        let err = merge_shard_results(
            &plan,
            vec![(
                "s0".into(),
                Ok(QueryResult {
                    columns: vec![meta("x", 25)],
                    rows: vec![vec![TextValue::Text("abcdef".into())]],
                    command_tag: "SELECT 1".into(),
                }),
            )],
            PartialResultPolicy::Fail,
            10,
        )
        .unwrap_err();
        assert_eq!(err.0, "53200");

        // 4. Partial policy Warn emits NOTICE
        let warn_merged = merge_shard_results(
            &ScatterPlan::compile("SELECT id FROM orders"),
            vec![
                (
                    "s0".into(),
                    Ok(QueryResult {
                        columns: vec![meta("id", 23)],
                        rows: vec![vec![TextValue::Text("1".into())]],
                        command_tag: "SELECT 1".into(),
                    }),
                ),
                ("s1".into(), Err("timeout".into())),
            ],
            PartialResultPolicy::Warn,
            1024 * 1024,
        )
        .unwrap();
        assert_eq!(warn_merged.notices.len(), 1);
        assert!(warn_merged.notices[0].contains("s1"));
    }

    #[test]
    fn scatter_plan_ignores_nested_clauses_and_stops_order_by_at_fetch() {
        let string_agg =
            ScatterPlan::compile("SELECT string_agg(note, '-' ORDER BY id) FROM items");
        assert!(string_agg.order_by.is_empty());
        assert_eq!(
            string_agg.shard_sql,
            "SELECT string_agg(note, '-' ORDER BY id) FROM items"
        );

        let cte_agg = ScatterPlan::compile(
            "WITH g AS (SELECT grp, count(*) AS n FROM items GROUP BY grp) SELECT max(n) FROM g",
        );
        assert!(cte_agg.group_by_keys.is_empty());
        assert_eq!(
            cte_agg.shard_sql,
            "WITH g AS (SELECT grp, count(*) AS n FROM items GROUP BY grp) SELECT max(n) FROM g"
        );

        let window = ScatterPlan::compile("SELECT id, row_number() OVER (ORDER BY id) FROM items");
        assert!(window.order_by.is_empty());
        assert_eq!(
            window.shard_sql,
            "SELECT id, row_number() OVER (ORDER BY id) FROM items"
        );

        let fetch = ScatterPlan::compile("SELECT id FROM items ORDER BY id FETCH FIRST 1 ROW ONLY");
        assert_eq!(fetch.order_by.len(), 1);
        assert_eq!(fetch.order_by[0].col_name, "id");
        assert_eq!(fetch.limit, Some(1));
        assert_eq!(fetch.shard_sql, "SELECT id FROM items ORDER BY id LIMIT 1");

        let fetch_hidden =
            ScatterPlan::compile("SELECT note FROM items ORDER BY id FETCH FIRST 1 ROW ONLY");
        assert!(fetch_hidden.shard_sql.contains("id AS __hdb_ord_0"));
        assert!(fetch_hidden.shard_sql.ends_with("ORDER BY id LIMIT 1"));

        let fetch_offset = ScatterPlan::compile(
            "SELECT id FROM items ORDER BY id OFFSET 2 ROWS FETCH FIRST 3 ROWS ONLY",
        );
        assert_eq!(fetch_offset.offset, 2);
        assert_eq!(fetch_offset.limit, Some(3));
        assert_eq!(
            fetch_offset.shard_sql,
            "SELECT id FROM items ORDER BY id LIMIT 5"
        );
    }
}
