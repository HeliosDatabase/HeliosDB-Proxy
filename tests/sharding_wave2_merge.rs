//! Offline verification suite for HeliosProxy v3.6.0 Wave 2 sharding merge & COPY:
//!
//! 1. 500+ generated query shapes (`ORDER BY` multi-key/asc/desc/nulls, `LIMIT`/`OFFSET`,
//!    `DISTINCT`, `GROUP BY` + aggregates + `HAVING`, exact `numeric`/`bigint`/`date`/
//!    `timestamp`/`timestamptz`/`time`/`timetz`/`interval`/array columns) compared
//!    against an in-process single-node reference evaluator.
//! 2. PostgreSQL binary wire encoding/decoding vectors (`numeric`, `date`, `timestamp`,
//!    `timestamptz`, `time`, `timetz`, `interval`, 1-D/N-D arrays) + fail-closed `0A000`
//!    for genuinely unsupported types.
//! 3. Streaming text, CSV, and binary `COPY ... FROM STDIN` split tests (incremental
//!    chunking, valid per-shard binary streams, exact row-number error mapping, and
//!    2PC execution against TCP mock shards).
//! 4. ~2 GB lazy multi-shard sorted streaming merge memory-bound test asserting peak
//!    tracked merge memory stays well below 64 MB, plus early `LIMIT+OFFSET` stop and
//!    mid-stream error recovery on PG wire frames.

#![forbid(unsafe_code)]

use bytes::{BufMut, BytesMut};
use heliosdb_proxy::backend::{BackendConfig, ColumnMeta, QueryResult, TextValue};
use heliosdb_proxy::config::{
    KeyFamily, PartialResultPolicy, ShardFunction, ShardGroupConfig, ShardKeyColumn,
    ShardedTableConfig, ShardingConfig, TableShardClass,
};
use heliosdb_proxy::sharding::copy_split::{
    encode_binary_copy_tuple, make_binary_copy_header, parse_copy_format,
    split_binary_copy_by_shard, CopyFormat, StreamingCopyConfig, StreamingCopySplitter,
    PG_BINARY_COPY_SIGNATURE, PG_BINARY_COPY_TRAILER,
};
use heliosdb_proxy::sharding::hash::ShardHashMode;
use heliosdb_proxy::sharding::map::ShardMapSnapshot;
use heliosdb_proxy::sharding::merge::{
    append_data_row_frame, encode_command_complete_frame, encode_row_description_frame,
    MergedQueryResult, ScatterPlan,
};
use heliosdb_proxy::sharding::pg_binary::{
    cmp_pg_text, decode_binary_array_payload, decode_binary_to_text, parse_pg_date_days,
    parse_pg_timestamp_micros, put_binary_cell, PgInterval, PgNumeric, PgTimeTz,
};
use heliosdb_proxy::sharding::stream_merge::{
    stream_merge_shards, MergeRowSink, PgWireRowSink, PgWireShardStream, ShardRowSource,
    ShardStreamError, VecRowSink, VecRowSource,
};
use heliosdb_proxy::sharding::write_coord::{
    execute_binary_copy_split, split_copy_rows_by_shard_with_mode, CopySplitTarget,
    TwoPhaseCoordinator,
};
use std::cmp::Ordering;
use std::collections::HashMap;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

fn col(name: &str, oid: u32) -> ColumnMeta {
    ColumnMeta {
        name: name.to_string(),
        type_oid: oid,
    }
}

fn tv(s: &str) -> TextValue {
    TextValue::Text(s.to_string())
}

// =============================================================================
// 1. 500+ Query Shape Corpus vs Single-Node In-Process Reference
// =============================================================================

#[derive(Clone)]
struct SyntheticRow {
    id: i32,
    grp: Option<String>,
    subgrp: Option<i32>,
    amt: Option<i32>,
    big: Option<i64>,
    price: Option<String>,
    dt: Option<String>,
    ts: Option<String>,
    tstz: Option<String>,
    tm: Option<String>,
    ttz: Option<String>,
    iv: Option<String>,
    arr: Option<String>,
    flag: Option<bool>,
    note: Option<String>,
}

fn synthetic_schema() -> Vec<ColumnMeta> {
    vec![
        col("id", 23),
        col("grp", 25),
        col("subgrp", 23),
        col("amt", 23),
        col("big", 20),
        col("price", 1700),
        col("dt", 1082),
        col("ts", 1114),
        col("tstz", 1184),
        col("tm", 1083),
        col("ttz", 1266),
        col("iv", 1186),
        col("arr", 1007),
        col("flag", 16),
        col("note", 25),
    ]
}

fn build_synthetic_dataset() -> Vec<SyntheticRow> {
    let groups = [
        Some("alpha"),
        Some("beta"),
        Some("gamma"),
        Some("delta"),
        None,
    ];
    let prices = [
        Some("10.10"),
        Some("2.50"),
        Some("100.00"),
        Some("-5.25"),
        Some("10.100"),
        Some("0.0001"),
        None,
    ];
    let dates = [
        Some("2024-01-15"),
        Some("1999-12-31"),
        Some("2026-12-24"),
        Some("2000-01-01"),
        None,
    ];
    let timestamps = [
        Some("2024-01-15 08:30:00"),
        Some("2000-01-01 00:00:00.000001"),
        Some("2026-06-01 12:00:00.5"),
        None,
    ];
    let tstzs = [
        Some("2026-01-01 02:00:00+02"),
        Some("2026-01-01 00:00:00+00"),
        Some("2026-01-01 03:00:00-05"),
        Some("2025-12-31 23:00:00+00"),
        None,
    ];
    let times = [
        Some("00:00:00"),
        Some("09:15:30.25"),
        Some("23:59:59.999999"),
        None,
    ];
    let ttzs = [
        Some("10:00:00+02"),
        Some("03:00:00-05"),
        Some("12:00:00+00"),
        None,
    ];
    let intervals = [
        Some("1 day 02:00:00"),
        Some("1 mon"),
        Some("00:30:00"),
        Some("-2 days"),
        None,
    ];
    let arrays = [
        Some("{1,2,3}"),
        Some("{10,2}"),
        Some("{1,NULL,3}"),
        Some("{}"),
        None,
    ];

    let mut rows = Vec::with_capacity(60);
    for i in 0..60i32 {
        let idx = i as usize;
        rows.push(SyntheticRow {
            id: i + 1,
            grp: groups[idx % groups.len()].map(str::to_string),
            subgrp: if idx % 7 == 0 { None } else { Some(i % 4) },
            amt: if idx % 9 == 0 {
                None
            } else {
                Some(((i * 17) % 50) - 10)
            },
            big: if idx % 11 == 0 {
                None
            } else {
                Some(9_007_199_254_740_992i64 + i64::from(i))
            },
            price: prices[idx % prices.len()].map(str::to_string),
            dt: dates[idx % dates.len()].map(str::to_string),
            ts: timestamps[idx % timestamps.len()].map(str::to_string),
            tstz: tstzs[idx % tstzs.len()].map(str::to_string),
            tm: times[idx % times.len()].map(str::to_string),
            ttz: ttzs[idx % ttzs.len()].map(str::to_string),
            iv: intervals[idx % intervals.len()].map(str::to_string),
            arr: arrays[idx % arrays.len()].map(str::to_string),
            flag: if idx % 8 == 0 {
                None
            } else {
                Some(idx % 3 == 0)
            },
            note: if idx % 10 == 0 {
                None
            } else {
                Some(format!("n{}", idx % 7))
            },
        });
    }
    rows
}

fn cell_of(row: &SyntheticRow, col_name: &str) -> TextValue {
    match col_name {
        "id" => tv(&row.id.to_string()),
        "grp" => row.grp.as_deref().map_or(TextValue::Null, tv),
        "subgrp" => row.subgrp.map_or(TextValue::Null, |v| tv(&v.to_string())),
        "amt" => row.amt.map_or(TextValue::Null, |v| tv(&v.to_string())),
        "big" => row.big.map_or(TextValue::Null, |v| tv(&v.to_string())),
        "price" => row.price.as_deref().map_or(TextValue::Null, tv),
        "dt" => row.dt.as_deref().map_or(TextValue::Null, tv),
        "ts" => row.ts.as_deref().map_or(TextValue::Null, tv),
        "tstz" => row.tstz.as_deref().map_or(TextValue::Null, tv),
        "tm" => row.tm.as_deref().map_or(TextValue::Null, tv),
        "ttz" => row.ttz.as_deref().map_or(TextValue::Null, tv),
        "iv" => row.iv.as_deref().map_or(TextValue::Null, tv),
        "arr" => row.arr.as_deref().map_or(TextValue::Null, tv),
        "flag" => row
            .flag
            .map_or(TextValue::Null, |b| tv(if b { "t" } else { "f" })),
        "note" => row.note.as_deref().map_or(TextValue::Null, tv),
        other => panic!("unknown column {other}"),
    }
}

fn oid_of(col_name: &str) -> u32 {
    synthetic_schema()
        .into_iter()
        .find(|c| c.name == col_name)
        .unwrap_or_else(|| panic!("unknown col {col_name}"))
        .type_oid
}

fn cmp_tv(a: &TextValue, b: &TextValue, oid: u32, desc: bool, nulls_first: bool) -> Ordering {
    match (a, b) {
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
        (TextValue::Text(sa), TextValue::Text(sb)) => {
            let ord = cmp_pg_text(sa, sb, oid);
            if desc {
                ord.reverse()
            } else {
                ord
            }
        }
    }
}

fn rows_equal_pg(a: &[TextValue], b: &[TextValue], cols: &[ColumnMeta]) -> bool {
    a.len() == b.len()
        && a.iter()
            .zip(b.iter())
            .enumerate()
            .all(|(i, (ca, cb))| match (ca, cb) {
                (TextValue::Null, TextValue::Null) => true,
                (TextValue::Text(sa), TextValue::Text(sb)) => {
                    cmp_pg_text(sa, sb, cols[i].type_oid) == Ordering::Equal
                }
                _ => false,
            })
}

/// Evaluate a SELECT query on a slice of `SyntheticRow`s (serves as both the
/// single-node PostgreSQL reference and each individual shard's local executor).
fn eval_local_sql(rows: &[SyntheticRow], sql: &str) -> QueryResult {
    let trimmed = sql.trim();
    let plan = ScatterPlan::compile(trimmed);

    // Parse raw SELECT items from `trimmed` between SELECT [DISTINCT] and FROM.
    let lower = trimmed.to_ascii_lowercase();
    let sel_end = lower.find(" from ").expect("SELECT ... FROM");
    let mut sel_start = lower.find("select").unwrap() + 6;
    if lower[sel_start..].trim_start().starts_with("distinct") {
        let off = lower[sel_start..].find("distinct").unwrap();
        sel_start += off + 8;
    }
    let items: Vec<&str> = split_commas(&trimmed[sel_start..sel_end]);

    #[derive(Clone)]
    enum EvalItem {
        Col {
            name: String,
            alias: String,
            oid: u32,
        },
        CountStar {
            alias: String,
        },
        CountCol {
            col: String,
            alias: String,
        },
        SumCol {
            col: String,
            alias: String,
            oid: u32,
        },
        AvgCol {
            col: String,
            alias: String,
            oid: u32,
        },
        MinCol {
            col: String,
            alias: String,
            oid: u32,
        },
        MaxCol {
            col: String,
            alias: String,
            oid: u32,
        },
        BoolAnd {
            col: String,
            alias: String,
        },
        BoolOr {
            col: String,
            alias: String,
        },
        StringAgg {
            col: String,
            sep: String,
            alias: String,
        },
        ArrayAgg {
            col: String,
            alias: String,
        },
    }

    let mut parsed_items = Vec::new();
    let mut is_agg_query = false;
    for raw in items {
        let t = raw.trim();
        let (expr, alias_opt) = if let Some(pos) = t.to_ascii_lowercase().rfind(" as ") {
            (
                t[..pos].trim(),
                Some(t[pos + 4..].trim().to_ascii_lowercase()),
            )
        } else {
            (t, None)
        };
        if expr == "*" {
            for m in synthetic_schema() {
                parsed_items.push(EvalItem::Col {
                    name: m.name.clone(),
                    alias: m.name,
                    oid: m.type_oid,
                });
            }
            continue;
        }
        let le = expr.to_ascii_lowercase();
        if let Some(open) = le.find('(') {
            let close = le.rfind(')').unwrap();
            let func = le[..open].trim();
            let arg = expr[open + 1..close].trim();
            is_agg_query = true;
            match func {
                "count" if arg == "*" => parsed_items.push(EvalItem::CountStar {
                    alias: alias_opt.unwrap_or_else(|| "count".into()),
                }),
                "count" => parsed_items.push(EvalItem::CountCol {
                    col: arg.to_ascii_lowercase(),
                    alias: alias_opt.unwrap_or_else(|| "count".into()),
                }),
                "sum" => {
                    let c = arg.to_ascii_lowercase();
                    let out_oid = match oid_of(&c) {
                        21 | 23 => 20,
                        20 | 1700 => 1700,
                        other => other,
                    };
                    parsed_items.push(EvalItem::SumCol {
                        col: c,
                        alias: alias_opt.unwrap_or_else(|| "sum".into()),
                        oid: out_oid,
                    });
                }
                "avg" => {
                    let c = arg.to_ascii_lowercase();
                    let out_oid = if matches!(oid_of(&c), 700 | 701) {
                        701
                    } else {
                        1700
                    };
                    parsed_items.push(EvalItem::AvgCol {
                        col: c,
                        alias: alias_opt.unwrap_or_else(|| "avg".into()),
                        oid: out_oid,
                    });
                }
                "min" => {
                    let c = arg.to_ascii_lowercase();
                    let oid = oid_of(&c);
                    parsed_items.push(EvalItem::MinCol {
                        col: c,
                        alias: alias_opt.unwrap_or_else(|| "min".into()),
                        oid,
                    });
                }
                "max" => {
                    let c = arg.to_ascii_lowercase();
                    let oid = oid_of(&c);
                    parsed_items.push(EvalItem::MaxCol {
                        col: c,
                        alias: alias_opt.unwrap_or_else(|| "max".into()),
                        oid,
                    });
                }
                "bool_and" => parsed_items.push(EvalItem::BoolAnd {
                    col: arg.to_ascii_lowercase(),
                    alias: alias_opt.unwrap_or_else(|| "bool_and".into()),
                }),
                "bool_or" => parsed_items.push(EvalItem::BoolOr {
                    col: arg.to_ascii_lowercase(),
                    alias: alias_opt.unwrap_or_else(|| "bool_or".into()),
                }),
                "string_agg" => {
                    let parts = split_commas(arg);
                    let c = parts[0].trim().to_ascii_lowercase();
                    let sep = parts[1].trim().trim_matches('\'').to_string();
                    parsed_items.push(EvalItem::StringAgg {
                        col: c,
                        sep,
                        alias: alias_opt.unwrap_or_else(|| "string_agg".into()),
                    });
                }
                "array_agg" => parsed_items.push(EvalItem::ArrayAgg {
                    col: arg.to_ascii_lowercase(),
                    alias: alias_opt.unwrap_or_else(|| "array_agg".into()),
                }),
                other => panic!("unexpected agg {other} in {sql}"),
            }
        } else {
            let c = expr.to_ascii_lowercase();
            let oid = oid_of(&c);
            parsed_items.push(EvalItem::Col {
                alias: alias_opt.unwrap_or_else(|| c.clone()),
                name: c,
                oid,
            });
        }
    }

    let columns: Vec<ColumnMeta> = parsed_items
        .iter()
        .map(|it| match it {
            EvalItem::Col { alias, oid, .. } => col(alias, *oid),
            EvalItem::CountStar { alias } | EvalItem::CountCol { alias, .. } => col(alias, 20),
            EvalItem::SumCol { alias, oid, .. }
            | EvalItem::AvgCol { alias, oid, .. }
            | EvalItem::MinCol { alias, oid, .. }
            | EvalItem::MaxCol { alias, oid, .. } => col(alias, *oid),
            EvalItem::BoolAnd { alias, .. } | EvalItem::BoolOr { alias, .. } => col(alias, 16),
            EvalItem::StringAgg { alias, .. } => col(alias, 25),
            EvalItem::ArrayAgg { alias, .. } => col(alias, 1009),
        })
        .collect();

    // Parse GROUP BY column names (resolving positional references against parsed_items).
    let group_cols: Vec<String> = plan
        .group_by_cols
        .iter()
        .map(|g| {
            if let Ok(p1) = g.parse::<usize>() {
                match &parsed_items[p1 - 1] {
                    EvalItem::Col { name, .. } => name.clone(),
                    _ => panic!("positional GROUP BY pointed to agg in {sql}"),
                }
            } else {
                g.clone()
            }
        })
        .collect();

    let mut out_rows: Vec<(Vec<TextValue>, Option<&SyntheticRow>)> = Vec::new();

    if is_agg_query || !group_cols.is_empty() {
        let mut buckets: Vec<(Vec<TextValue>, Vec<&SyntheticRow>)> = Vec::new();
        if group_cols.is_empty() {
            buckets.push((Vec::new(), rows.iter().collect()));
        } else {
            let g_oids: Vec<u32> = group_cols.iter().map(|c| oid_of(c)).collect();
            let g_metas: Vec<ColumnMeta> = group_cols
                .iter()
                .zip(g_oids.iter())
                .map(|(n, &o)| col(n, o))
                .collect();
            for r in rows {
                let gkey: Vec<TextValue> = group_cols.iter().map(|c| cell_of(r, c)).collect();
                if let Some((_, list)) = buckets
                    .iter_mut()
                    .find(|(k, _)| rows_equal_pg(k, &gkey, &g_metas))
                {
                    list.push(r);
                } else {
                    buckets.push((gkey, vec![r]));
                }
            }
        }

        for (_, group_rows) in buckets {
            if group_rows.is_empty() && !group_cols.is_empty() {
                continue;
            }
            let first = group_rows.first().copied();
            let row_vals: Vec<TextValue> = parsed_items
                .iter()
                .map(|it| match it {
                    EvalItem::Col { name, .. } => {
                        first.map_or(TextValue::Null, |r| cell_of(r, name))
                    }
                    EvalItem::CountStar { .. } => tv(&group_rows.len().to_string()),
                    EvalItem::CountCol { col: c, .. } => {
                        let cnt = group_rows
                            .iter()
                            .filter(|r| !matches!(cell_of(r, c), TextValue::Null))
                            .count();
                        tv(&cnt.to_string())
                    }
                    EvalItem::SumCol { col: c, .. } => {
                        let mut acc: Option<PgNumeric> = None;
                        for r in &group_rows {
                            if let TextValue::Text(s) = cell_of(r, c) {
                                let n = PgNumeric::parse(&s).unwrap();
                                acc = Some(match acc {
                                    None => n,
                                    Some(prev) => prev.add(&n),
                                });
                            }
                        }
                        acc.map_or(TextValue::Null, |n| tv(&n.to_string()))
                    }
                    EvalItem::AvgCol { col: c, .. } => {
                        let mut acc: Option<PgNumeric> = None;
                        let mut cnt = 0u64;
                        for r in &group_rows {
                            if let TextValue::Text(s) = cell_of(r, c) {
                                let n = PgNumeric::parse(&s).unwrap();
                                acc = Some(match acc {
                                    None => n,
                                    Some(prev) => prev.add(&n),
                                });
                                cnt += 1;
                            }
                        }
                        if cnt == 0 {
                            TextValue::Null
                        } else {
                            tv(&acc.unwrap().div_u64_pg(cnt).unwrap().to_string())
                        }
                    }
                    EvalItem::MinCol { col: c, oid, .. } => {
                        let mut best: Option<TextValue> = None;
                        for r in &group_rows {
                            let v = cell_of(r, c);
                            if !matches!(v, TextValue::Null) {
                                best = Some(match best {
                                    None => v,
                                    Some(cur) => {
                                        if cmp_tv(&v, &cur, *oid, false, false) == Ordering::Less {
                                            v
                                        } else {
                                            cur
                                        }
                                    }
                                });
                            }
                        }
                        best.unwrap_or(TextValue::Null)
                    }
                    EvalItem::MaxCol { col: c, oid, .. } => {
                        let mut best: Option<TextValue> = None;
                        for r in &group_rows {
                            let v = cell_of(r, c);
                            if !matches!(v, TextValue::Null) {
                                best = Some(match best {
                                    None => v,
                                    Some(cur) => {
                                        if cmp_tv(&v, &cur, *oid, false, false) == Ordering::Greater
                                        {
                                            v
                                        } else {
                                            cur
                                        }
                                    }
                                });
                            }
                        }
                        best.unwrap_or(TextValue::Null)
                    }
                    EvalItem::BoolAnd { col: c, .. } => {
                        let mut acc: Option<bool> = None;
                        for r in &group_rows {
                            if let TextValue::Text(s) = cell_of(r, c) {
                                let b = s == "t";
                                acc = Some(acc.map_or(b, |p| p && b));
                            }
                        }
                        acc.map_or(TextValue::Null, |b| tv(if b { "t" } else { "f" }))
                    }
                    EvalItem::BoolOr { col: c, .. } => {
                        let mut acc: Option<bool> = None;
                        for r in &group_rows {
                            if let TextValue::Text(s) = cell_of(r, c) {
                                let b = s == "t";
                                acc = Some(acc.map_or(b, |p| p || b));
                            }
                        }
                        acc.map_or(TextValue::Null, |b| tv(if b { "t" } else { "f" }))
                    }
                    EvalItem::StringAgg { col: c, sep, .. } => {
                        let parts: Vec<String> = group_rows
                            .iter()
                            .filter_map(|r| match cell_of(r, c) {
                                TextValue::Text(s) => Some(s),
                                TextValue::Null => None,
                            })
                            .collect();
                        if parts.is_empty() {
                            TextValue::Null
                        } else {
                            tv(&parts.join(sep))
                        }
                    }
                    EvalItem::ArrayAgg { col: c, .. } => {
                        let parts: Vec<String> = group_rows
                            .iter()
                            .filter_map(|r| match cell_of(r, c) {
                                TextValue::Text(s) => Some(s),
                                TextValue::Null => None,
                            })
                            .collect();
                        if parts.is_empty() {
                            TextValue::Null
                        } else {
                            tv(&format!("{{{}}}", parts.join(",")))
                        }
                    }
                })
                .collect();
            out_rows.push((row_vals, first));
        }

        if let Some(ref having) = plan.having_expr {
            out_rows.retain(|(r, _)| eval_having_local(having, &columns, &plan, r));
        }
    } else {
        for r in rows {
            let vals: Vec<TextValue> = parsed_items
                .iter()
                .map(|it| match it {
                    EvalItem::Col { name, .. } => cell_of(r, name),
                    _ => unreachable!(),
                })
                .collect();
            out_rows.push((vals, Some(r)));
        }
        if plan.distinct {
            let mut deduped: Vec<(Vec<TextValue>, Option<&SyntheticRow>)> = Vec::new();
            for item in out_rows {
                if !deduped
                    .iter()
                    .any(|(existing, _)| rows_equal_pg(existing, &item.0, &columns))
                {
                    deduped.push(item);
                }
            }
            out_rows = deduped;
        }
    }

    // Apply ORDER BY (supporting hidden columns on source `SyntheticRow` too!).
    if !plan.order_by.is_empty() {
        out_rows.sort_by(|(ra, sa), (rb, sb)| {
            for sk in &plan.order_by {
                let nulls_first = sk.nulls_first.unwrap_or(sk.descending);
                let (ca, cb, oid) = if let Some(p1) = sk.positional_1based {
                    let idx = p1 - 1;
                    (ra[idx].clone(), rb[idx].clone(), columns[idx].type_oid)
                } else if let Some(idx) = columns
                    .iter()
                    .position(|c| c.name.eq_ignore_ascii_case(&sk.col_name))
                {
                    (ra[idx].clone(), rb[idx].clone(), columns[idx].type_oid)
                } else {
                    let col_name = sk.raw_expr.to_ascii_lowercase();
                    (
                        cell_of(sa.expect("source row for hidden ORDER BY"), &col_name),
                        cell_of(sb.expect("source row for hidden ORDER BY"), &col_name),
                        oid_of(&col_name),
                    )
                };
                let ord = cmp_tv(&ca, &cb, oid, sk.descending, nulls_first);
                if ord != Ordering::Equal {
                    return ord;
                }
            }
            Ordering::Equal
        });
    }

    let final_rows: Vec<Vec<TextValue>> = out_rows
        .into_iter()
        .map(|(r, _)| r)
        .skip(plan.offset)
        .take(plan.limit.unwrap_or(usize::MAX))
        .collect();
    let tag = format!("SELECT {}", final_rows.len());
    QueryResult {
        columns,
        rows: final_rows,
        command_tag: tag,
    }
}

fn eval_having_local(
    expr: &heliosdb_proxy::sharding::merge::HavingExpr,
    cols: &[ColumnMeta],
    plan: &ScatterPlan,
    row: &[TextValue],
) -> bool {
    use heliosdb_proxy::sharding::merge::{HavingCmp, HavingExpr};
    match expr {
        HavingExpr::And(a, b) => {
            eval_having_local(a, cols, plan, row) && eval_having_local(b, cols, plan, row)
        }
        HavingExpr::Or(a, b) => {
            eval_having_local(a, cols, plan, row) || eval_having_local(b, cols, plan, row)
        }
        HavingExpr::IsNull {
            target,
            agg_fn_fallback,
            negated,
        } => {
            let idx = find_col(target, agg_fn_fallback.as_deref(), cols, plan);
            let is_null = matches!(row[idx], TextValue::Null);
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
            let idx = find_col(target, agg_fn_fallback.as_deref(), cols, plan);
            let TextValue::Text(lhs) = &row[idx] else {
                return false;
            };
            let oid = cols[idx].type_oid;
            let ord = match oid {
                20 | 21 | 23 | 26 | 1700 => PgNumeric::parse(lhs)
                    .unwrap()
                    .cmp(&PgNumeric::parse(rhs_text).unwrap()),
                _ => cmp_pg_text(lhs, rhs_text, oid),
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

fn find_col(
    target: &str,
    fallback: Option<&str>,
    cols: &[ColumnMeta],
    plan: &ScatterPlan,
) -> usize {
    if let Some(p) = cols
        .iter()
        .position(|c| c.name.eq_ignore_ascii_case(target))
    {
        return p;
    }
    if let Some(agg) = plan
        .aggregates
        .iter()
        .find(|a| a.canonical_expr.eq_ignore_ascii_case(target))
    {
        if let Some(p) = cols
            .iter()
            .position(|c| c.name.eq_ignore_ascii_case(&agg.output_name))
        {
            return p;
        }
    }
    if let Some(fb) = fallback {
        if let Some(p) = cols.iter().position(|c| c.name.eq_ignore_ascii_case(fb)) {
            return p;
        }
    }
    panic!("could not resolve HAVING column {target:?} in {cols:?}");
}

fn split_commas(s: &str) -> Vec<&str> {
    let mut out = Vec::new();
    let mut depth = 0usize;
    let mut in_sq = false;
    let mut start = 0usize;
    for (i, b) in s.bytes().enumerate() {
        if in_sq {
            if b == b'\'' {
                in_sq = false;
            }
            continue;
        }
        match b {
            b'\'' => in_sq = true,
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

fn normalize_multiset(mut rows: Vec<Vec<TextValue>>, cols: &[ColumnMeta]) -> Vec<Vec<TextValue>> {
    rows.sort_by(|a, b| {
        for (i, c) in cols.iter().enumerate() {
            let ord = cmp_tv(&a[i], &b[i], c.type_oid, false, false);
            if ord != Ordering::Equal {
                return ord;
            }
        }
        Ordering::Equal
    });
    rows
}

#[tokio::test]
async fn corpus_500_plus_query_shapes_matches_single_node_reference() {
    let full = build_synthetic_dataset();
    // Distribute deterministically across 4 shards with skewed distribution.
    let mut shards: [Vec<SyntheticRow>; 4] = Default::default();
    for (i, r) in full.iter().enumerate() {
        let s = (i * 7 + (i / 5)) % 4;
        shards[s].push(r.clone());
    }

    let mut queries: Vec<(String, bool)> = Vec::new(); // (sql, order_strict)

    // Family A: ORDER BY single & multi-key across all PG types × ASC/DESC × NULLS × LIMIT/OFFSET (~220 shapes)
    let typed_cols = [
        "amt", "big", "price", "dt", "ts", "tstz", "tm", "ttz", "iv", "arr", "flag", "note",
    ];
    let dirs = ["ASC", "DESC"];
    let nulls_opts = ["", " NULLS FIRST", " NULLS LAST"];
    let limits: &[(Option<usize>, usize)] = &[
        (None, 0),
        (Some(0), 0),
        (Some(5), 0),
        (Some(7), 4),
        (None, 3),
    ];
    for &c in &typed_cols {
        for &d in &dirs {
            for &n in &nulls_opts {
                // Break ties deterministically with `id ASC` so order is strictly unique!
                queries.push((
                    format!("SELECT id, {c} FROM items ORDER BY {c} {d}{n}, id ASC"),
                    true,
                ));
            }
        }
        for &(lim, off) in limits {
            let mut tail = String::new();
            if let Some(l) = lim {
                tail.push_str(&format!(" LIMIT {l}"));
            }
            if off > 0 {
                tail.push_str(&format!(" OFFSET {off}"));
            }
            queries.push((
                format!("SELECT id, {c} FROM items ORDER BY {c} DESC, id ASC{tail}"),
                true,
            ));
        }
    }
    // Hidden ORDER BY column (not in SELECT list).
    for &c in &["amt", "price", "dt", "ts", "id"] {
        for &d in &dirs {
            queries.push((
                format!("SELECT note FROM items ORDER BY {c} {d}, id ASC LIMIT 12 OFFSET 2"),
                true,
            ));
        }
    }
    // Multi-key 3-column ORDER BY combinations.
    for &d1 in &dirs {
        for &d2 in &dirs {
            for &n1 in &nulls_opts {
                queries.push((
                    format!(
                        "SELECT id, grp, price, dt FROM items ORDER BY grp {d1}{n1}, price {d2}, id ASC LIMIT 15 OFFSET 3"
                    ),
                    true,
                ));
            }
        }
    }
    // Pairwise multi-key typed ORDER BY across temporal, numeric, array, and boolean columns.
    let typed_pairs = [
        ("dt", "price"),
        ("tstz", "amt"),
        ("arr", "big"),
        ("iv", "tm"),
        ("ttz", "note"),
        ("flag", "price"),
    ];
    for &(c1, c2) in &typed_pairs {
        for &d1 in &dirs {
            for &d2 in &dirs {
                for &(lim, off) in &[(None, 0), (Some(8), 2), (None, 4)] {
                    let mut tail = String::new();
                    if let Some(l) = lim {
                        tail.push_str(&format!(" LIMIT {l}"));
                    }
                    if off > 0 {
                        tail.push_str(&format!(" OFFSET {off}"));
                    }
                    queries.push((
                        format!(
                            "SELECT id, {c1}, {c2} FROM items ORDER BY {c1} {d1}, {c2} {d2}, id ASC{tail}"
                        ),
                        true,
                    ));
                }
            }
        }
    }
    // Positional ORDER BY across all 12 typed columns × LIMIT/OFFSET.
    for &c in &typed_cols {
        for &(lim, off) in &[(None, 0), (Some(6), 1), (None, 2)] {
            let mut tail = String::new();
            if let Some(l) = lim {
                tail.push_str(&format!(" LIMIT {l}"));
            }
            if off > 0 {
                tail.push_str(&format!(" OFFSET {off}"));
            }
            queries.push((
                format!("SELECT id, {c} FROM items ORDER BY 2 DESC, 1 ASC{tail}"),
                true,
            ));
        }
    }

    // Family B: DISTINCT across typed columns × ORDER BY × LIMIT/OFFSET (~110 shapes)
    let distinct_sets = [
        "grp",
        "price",
        "dt",
        "tstz",
        "arr",
        "flag",
        "grp, subgrp",
        "grp, flag",
        "price, dt",
        "grp, note, flag",
    ];
    for &cols_s in &distinct_sets {
        queries.push((format!("SELECT DISTINCT {cols_s} FROM items"), false));
        let first_col = cols_s.split(',').next().unwrap().trim();
        for &d in &dirs {
            for &(lim, off) in &[(None, 0), (Some(4), 0), (Some(5), 2), (None, 2)] {
                let mut tail = String::new();
                if let Some(l) = lim {
                    tail.push_str(&format!(" LIMIT {l}"));
                }
                if off > 0 {
                    tail.push_str(&format!(" OFFSET {off}"));
                }
                // Order by all projected columns for strict deterministic check.
                queries.push((
                    format!(
                        "SELECT DISTINCT {cols_s} FROM items ORDER BY {first_col} {d}, {cols_s}{tail}"
                    ),
                    true,
                ));
            }
        }
    }
    // SELECT DISTINCT * (exercises bounded hash DISTINCT path).
    queries.push(("SELECT DISTINCT * FROM items".to_string(), false));
    queries.push((
        "SELECT DISTINCT * FROM items ORDER BY id DESC LIMIT 10 OFFSET 5".to_string(),
        true,
    ));

    // Family C: GROUP BY + Aggregates + HAVING + ORDER BY + LIMIT/OFFSET (~180 shapes)
    let agg_specs = [
        "COUNT(*) AS cnt",
        "COUNT(amt) AS cnt_a",
        "SUM(amt) AS s_amt",
        "SUM(big) AS s_big",
        "SUM(price) AS s_price",
        "AVG(amt) AS a_amt",
        "AVG(price) AS a_price",
        "MIN(price) AS min_p, MAX(price) AS max_p",
        "MIN(dt) AS min_d, MAX(dt) AS max_d",
        "MIN(ts) AS min_ts, MAX(ts) AS max_ts",
        "MIN(tstz) AS min_tz, MAX(tstz) AS max_tz",
        "MIN(arr) AS min_a, MAX(arr) AS max_a",
        "BOOL_AND(flag) AS b_and, BOOL_OR(flag) AS b_or",
    ];
    let group_clauses = [
        ("grp", "grp"),
        ("subgrp", "subgrp"),
        ("grp, subgrp", "grp, subgrp"),
        ("flag", "flag"),
        ("dt", "dt"),
    ];
    for &(sel_g, gb) in &group_clauses {
        // GROUP BY without aggregates
        queries.push((
            format!("SELECT {sel_g} FROM items GROUP BY {gb} ORDER BY {gb}"),
            true,
        ));
        for &agg in &agg_specs {
            queries.push((
                format!("SELECT {sel_g}, {agg} FROM items GROUP BY {gb} ORDER BY {gb}"),
                true,
            ));
        }
    }
    // Positional GROUP BY + ORDER BY + AVG rewrite remapping!
    queries.push((
        "SELECT grp, COUNT(*) FROM items GROUP BY 1 ORDER BY 1".to_string(),
        true,
    ));
    queries.push((
        "SELECT AVG(amt), grp FROM items GROUP BY 2 ORDER BY 2 DESC".to_string(),
        true,
    ));
    // Hidden GROUP BY column!
    queries.push(("SELECT COUNT(*) FROM items GROUP BY grp".to_string(), false));
    queries.push((
        "SELECT SUM(price) FROM items GROUP BY grp".to_string(),
        false,
    ));
    // Top-groups (post-aggregate ORDER BY ... LIMIT N with bounded top-N heap).
    for &(lim, off) in &[(Some(1), 0), (Some(2), 0), (Some(3), 1), (None, 1)] {
        let mut tail = String::new();
        if let Some(l) = lim {
            tail.push_str(&format!(" LIMIT {l}"));
        }
        if off > 0 {
            tail.push_str(&format!(" OFFSET {off}"));
        }
        queries.push((
            format!(
                "SELECT grp, SUM(amt) AS total FROM items GROUP BY grp ORDER BY total DESC, grp ASC{tail}"
            ),
            true,
        ));
        queries.push((
            format!(
                "SELECT grp, subgrp, SUM(price) AS sp, COUNT(*) AS c FROM items GROUP BY grp, subgrp ORDER BY sp DESC, grp ASC, subgrp ASC{tail}"
            ),
            true,
        ));
    }
    // HAVING combinations (aliased, aggregate call, compound AND/OR, numeric comparison, IS NOT NULL).
    let having_clauses = [
        "HAVING COUNT(*) > 5",
        "HAVING cnt >= 10",
        "HAVING COUNT(*) > 5 AND SUM(amt) > 50",
        "HAVING COUNT(*) > 15 OR SUM(price) >= 100.00",
        "HAVING SUM(price) > 0 AND AVG(amt) > 0",
        "HAVING SUM(amt) IS NOT NULL AND COUNT(*) != 0",
        "HAVING COUNT(*) <= 12",
        "HAVING SUM(price) < 500",
    ];
    for &hv in &having_clauses {
        for &ord in &[
            "ORDER BY grp ASC",
            "ORDER BY grp DESC",
            "ORDER BY cnt DESC, grp ASC",
            "ORDER BY s_price DESC, grp ASC LIMIT 3",
        ] {
            queries.push((
                format!(
                    "SELECT grp, COUNT(*) AS cnt, SUM(amt) AS s_amt, SUM(price) AS s_price, AVG(amt) AS a_amt FROM items GROUP BY grp {hv} {ord}"
                ),
                true,
            ));
        }
        for &ord2 in &[
            "ORDER BY grp DESC, subgrp ASC",
            "ORDER BY cnt DESC, grp ASC, subgrp ASC LIMIT 5 OFFSET 1",
        ] {
            queries.push((
                format!(
                    "SELECT grp, subgrp, COUNT(*) AS cnt, SUM(amt) AS s_amt, SUM(price) AS s_price, AVG(amt) AS a_amt FROM items GROUP BY grp, subgrp {hv} {ord2}"
                ),
                true,
            ));
        }
    }
    // Streaming GROUP BY with NULLS FIRST / NULLS LAST and LIMIT/OFFSET on group keys.
    for &(sel_g, gb) in &group_clauses {
        for &d in &dirs {
            for &n in &nulls_opts {
                queries.push((
                    format!(
                        "SELECT {sel_g}, COUNT(*) AS cnt, SUM(price) AS sp FROM items GROUP BY {gb} ORDER BY {gb} {d}{n} LIMIT 4 OFFSET 1"
                    ),
                    true,
                ));
            }
        }
    }

    // Family D: Global aggregates (no GROUP BY), with and without HAVING (~30 shapes).
    for &agg in &agg_specs {
        queries.push((format!("SELECT {agg} FROM items"), true));
    }
    queries.push((
        "SELECT COUNT(*), SUM(price), AVG(amt), SUM(big) FROM items HAVING COUNT(*) > 10".into(),
        true,
    ));
    queries.push((
        "SELECT COUNT(*), SUM(price), AVG(amt) FROM items HAVING COUNT(*) > 9999".into(),
        true,
    ));

    assert!(
        queries.len() >= 500,
        "corpus must have >= 500 shapes, got {}",
        queries.len()
    );

    // Run every query shape through the streaming merge engine and compare against single-node reference!
    let mut passed = 0usize;
    for (sql, order_strict) in &queries {
        let plan = ScatterPlan::compile(sql);
        let expected = eval_local_sql(&full, sql);

        let mut sources: Vec<VecRowSource> = shards
            .iter()
            .enumerate()
            .map(|(i, slice)| {
                let qr = eval_local_sql(slice, &plan.shard_sql);
                VecRowSource::new(format!("s{i}"), qr.columns, qr.rows)
            })
            .collect();

        let mut sink = VecRowSink::default();
        stream_merge_shards(
            &plan,
            &mut sources,
            Vec::new(),
            PartialResultPolicy::Fail,
            64 * 1024 * 1024,
            &mut sink,
        )
        .await
        .unwrap_or_else(|e| {
            panic!(
                "streaming merge failed for `{sql}` (shard_sql=`{}`): {e:?}",
                plan.shard_sql
            )
        });

        assert_eq!(
            sink.columns.len(),
            expected.columns.len(),
            "column count mismatch for `{sql}`: got {:?} vs {:?}",
            sink.columns,
            expected.columns
        );
        for (gc, ec) in sink.columns.iter().zip(expected.columns.iter()) {
            assert_eq!(
                gc.type_oid, ec.type_oid,
                "column OID mismatch for `{sql}`: {gc:?} vs {ec:?}"
            );
        }
        assert_eq!(
            sink.rows.len(),
            expected.rows.len(),
            "row count mismatch for `{sql}` (shard_sql=`{}`): got {} vs {}",
            plan.shard_sql,
            sink.rows.len(),
            expected.rows.len()
        );
        if *order_strict {
            for (r_idx, (got, exp)) in sink.rows.iter().zip(expected.rows.iter()).enumerate() {
                assert!(
                    rows_equal_pg(got, exp, &expected.columns),
                    "ordered row {r_idx} mismatch for `{sql}` (shard_sql=`{}`):\n  got: {got:?}\n  exp: {exp:?}",
                    plan.shard_sql
                );
            }
        } else {
            let g_norm = normalize_multiset(sink.rows, &expected.columns);
            let e_norm = normalize_multiset(expected.rows, &expected.columns);
            for (r_idx, (got, exp)) in g_norm.iter().zip(e_norm.iter()).enumerate() {
                assert!(
                    rows_equal_pg(got, exp, &expected.columns),
                    "multiset row {r_idx} mismatch for `{sql}` (shard_sql=`{}`):\n  got: {got:?}\n  exp: {exp:?}",
                    plan.shard_sql
                );
            }
        }
        passed += 1;
    }
    assert!(
        passed >= 500,
        "expected >= 500 shapes verified, got {passed}"
    );

    // Also verify empty-table global aggregate returns COUNT=0, SUM=NULL, AVG=NULL.
    let empty_sql = "SELECT COUNT(*), SUM(price), AVG(amt) FROM items";
    let empty_plan = ScatterPlan::compile(empty_sql);
    let mut empty_sources: Vec<VecRowSource> = (0..2)
        .map(|i| {
            VecRowSource::new(
                format!("s{i}"),
                vec![
                    col("count", 20),
                    col("sum", 1700),
                    col("__hdb_avg_sum_2", 20),
                    col("__hdb_avg_cnt_2", 20),
                ],
                Vec::new(),
            )
        })
        .collect();
    let mut empty_sink = VecRowSink::default();
    stream_merge_shards(
        &empty_plan,
        &mut empty_sources,
        Vec::new(),
        PartialResultPolicy::Fail,
        1024 * 1024,
        &mut empty_sink,
    )
    .await
    .unwrap();
    assert_eq!(
        empty_sink.rows,
        vec![vec![tv("0"), TextValue::Null, TextValue::Null]]
    );

    // Verify bounded hash aggregation fallback fails closed with 53200 when cap exceeded.
    let hash_plan = ScatterPlan::compile("SELECT grp, COUNT(*) FROM items GROUP BY grp");
    // Construct unsorted shard rows so sorted-group merge transitions to bounded hash aggregation.
    let mut unsorted_sources = vec![VecRowSource::new(
        "s0".into(),
        vec![col("grp", 25), col("count", 20)],
        vec![
            vec![tv("zzzz_group_1"), tv("1")],
            vec![tv("aaaa_group_2"), tv("1")],
            vec![tv("mmmm_group_3"), tv("1")],
        ],
    )];
    let mut tiny_sink = VecRowSink::default();
    let err = stream_merge_shards(
        &hash_plan,
        &mut unsorted_sources,
        Vec::new(),
        PartialResultPolicy::Fail,
        120,
        &mut tiny_sink,
    )
    .await
    .unwrap_err();
    assert_eq!(err.sqlstate, "53200");
}

// =============================================================================
// 2. Binary PG Vectors Round-Trip + Unsupported Type 0A000 Refusals
// =============================================================================

#[test]
fn binary_pg_vectors_numeric_dates_times_arrays_and_refusals() {
    // Exact PG binary byte vectors for numeric (1700).
    let numeric_vectors: &[(&str, &[u8])] = &[
        ("0", &[0, 0, 0, 0, 0, 0, 0, 0]),
        ("0.00", &[0, 0, 0, 0, 0, 0, 0, 2]),
        ("12.5", &[0, 2, 0, 0, 0, 0, 0, 1, 0, 12, 0x13, 0x88]),
        (
            "-12345.6789",
            &[0, 3, 0, 1, 0x40, 0, 0, 4, 0, 1, 0x09, 0x29, 0x1a, 0x85],
        ),
        ("0.0001", &[0, 1, 0xff, 0xff, 0, 0, 0, 4, 0, 1]),
        ("0.00001", &[0, 1, 0xff, 0xfe, 0, 0, 0, 5, 0x03, 0xe8]),
        ("10000", &[0, 1, 0, 1, 0, 0, 0, 0, 0, 1]),
        ("NaN", &[0, 0, 0, 0, 0xc0, 0, 0, 0]),
        ("Infinity", &[0, 0, 0, 0, 0xd0, 0, 0, 0]),
        ("-Infinity", &[0, 0, 0, 0, 0xf0, 0, 0, 0]),
    ];
    for &(txt, expected) in numeric_vectors {
        let mut cell = BytesMut::new();
        assert!(put_binary_cell(1700, txt, &mut cell), "{txt}");
        assert_eq!(&cell[4..], expected, "numeric vector {txt}");
        assert_eq!(
            decode_binary_to_text(1700, &cell[4..]).as_deref(),
            Some(txt)
        );
    }

    // Exact PG binary byte vectors for date (1082), timestamp (1114), timestamptz (1184),
    // time (1083), timetz (1266), interval (1186).
    let temporal_vectors: &[(u32, &str, Vec<u8>)] = &[
        (1082, "2000-01-01", 0i32.to_be_bytes().to_vec()),
        (1082, "1999-12-31", (-1i32).to_be_bytes().to_vec()),
        (1082, "1970-01-01", (-10_957i32).to_be_bytes().to_vec()),
        (1082, "2026-12-24", 9_854i32.to_be_bytes().to_vec()),
        (1082, "infinity", i32::MAX.to_be_bytes().to_vec()),
        (1082, "-infinity", i32::MIN.to_be_bytes().to_vec()),
        (1114, "2000-01-01 00:00:00", 0i64.to_be_bytes().to_vec()),
        (
            1114,
            "2000-01-01 00:00:01.000001",
            1_000_001i64.to_be_bytes().to_vec(),
        ),
        (
            1114,
            "1970-01-01 00:00:00",
            (-946_684_800_000_000i64).to_be_bytes().to_vec(),
        ),
        (1184, "2000-01-01 02:00:00+02", 0i64.to_be_bytes().to_vec()),
        (
            1184,
            "2000-01-01 00:00:00-05:30",
            (19_800i64 * 1_000_000).to_be_bytes().to_vec(),
        ),
        (
            1083,
            "12:34:56.789012",
            ((12 * 3600 + 34 * 60 + 56) * 1_000_000i64 + 789_012)
                .to_be_bytes()
                .to_vec(),
        ),
        (1266, "10:00:00+02", {
            let mut b = BytesMut::new();
            PgTimeTz {
                time_us: 10 * 3600 * 1_000_000,
                zone_west_secs: -7200,
            }
            .encode_binary(&mut b);
            b.to_vec()
        }),
        (1186, "1 year 2 mons 3 days 04:05:06.5", {
            let mut b = BytesMut::new();
            PgInterval {
                time_us: (4 * 3600 + 5 * 60 + 6) * 1_000_000 + 500_000,
                days: 3,
                months: 14,
            }
            .encode_binary(&mut b);
            b.to_vec()
        }),
    ];
    for (oid, txt, expected) in temporal_vectors {
        let mut cell = BytesMut::new();
        assert!(put_binary_cell(*oid, txt, &mut cell), "oid={oid} txt={txt}");
        assert_eq!(&cell[4..], expected.as_slice(), "oid={oid} txt={txt}");
        // Verify decode round-trip produces semantically equal value.
        let rt = decode_binary_to_text(*oid, &cell[4..]).expect("decode");
        assert_eq!(
            cmp_pg_text(&rt, txt, *oid),
            Ordering::Equal,
            "oid={oid} rt={rt} vs {txt}"
        );
    }
    assert_eq!(parse_pg_date_days("2026-12-24"), Some(9_854));
    assert_eq!(
        parse_pg_timestamp_micros("2000-01-01 02:00:00+02", true),
        Some(0)
    );

    // Exact PG binary array vectors (1-D, 2-D, 3-D, empty, NULLs, custom lower bounds).
    let mut arr_cell = BytesMut::new();
    assert!(put_binary_cell(1007, "{10,NULL,20}", &mut arr_cell));
    let mut expected_arr = BytesMut::new();
    expected_arr.put_i32(1); // ndim = 1
    expected_arr.put_i32(1); // hasnull = 1
    expected_arr.put_u32(23); // elem_oid = int4
    expected_arr.put_i32(3); // dim = 3
    expected_arr.put_i32(1); // lbound = 1
    expected_arr.put_i32(4);
    expected_arr.put_i32(10);
    expected_arr.put_i32(-1);
    expected_arr.put_i32(4);
    expected_arr.put_i32(20);
    assert_eq!(&arr_cell[4..], &expected_arr[..]);
    let (eoid, parsed) = decode_binary_array_payload(&arr_cell[4..]).unwrap();
    assert_eq!(eoid, 23);
    assert_eq!(parsed.dims, vec![3]);
    assert_eq!(
        parsed.elements,
        vec![Some("10".into()), None, Some("20".into())]
    );

    // 3-D numeric[][][] and custom lbounds [0:2]={...} + dates/timestamps/text/bool arrays.
    for (oid, txt) in [
        (1231, "{{{1.25},{2.50}},{{3.75},{NULL}}}"),
        (1007, "[0:2]={10,20,30}"),
        (1182, "{2000-01-01,2026-12-24}"),
        (1115, "{2000-01-01 00:00:00,2026-12-24 12:30:00}"),
        (1185, "{2000-01-01 02:00:00+02}"),
        (1009, "{\"NULL\",NULL,\"hello, world\",plain}"),
        (1000, "{t,f,NULL}"),
        (1016, "{}"),
    ] {
        let mut c = BytesMut::new();
        assert!(put_binary_cell(oid, txt, &mut c), "oid={oid} txt={txt}");
        let rt = decode_binary_to_text(oid, &c[4..]).expect("array roundtrip");
        assert_eq!(
            cmp_pg_text(&rt, txt, oid),
            Ordering::Equal,
            "oid={oid}: {rt} vs {txt}"
        );
    }

    // Wire-level MergedQueryResult binary encoding succeeds for numeric/date/ts/array
    // and fails closed with 0A000 naming column & type for genuinely unsupported OIDs.
    let ok_res = MergedQueryResult {
        columns: vec![
            col("n", 1700),
            col("d", 1082),
            col("ts", 1114),
            col("arr", 1231),
        ],
        rows: vec![vec![
            tv("123.45"),
            tv("2026-12-24"),
            tv("2026-12-24 12:00:00"),
            tv("{1.50,NULL,2.75}"),
        ]],
        notices: Vec::new(),
    };
    let wire_ok = ok_res.encode_pg_wire(&[1], true, b'I');
    assert_eq!(wire_ok[0], b'T');
    assert!(!wire_ok.windows(5).any(|w| w == b"0A000"));

    for (unsupported_oid, type_word, sample) in [
        (600u32, "point", "(1,2)"),
        (869u32, "inet", "10.0.0.1"),
        (3904u32, "int4range", "[1,5)"),
    ] {
        let bad = MergedQueryResult {
            columns: vec![col("bad_col", unsupported_oid)],
            rows: vec![vec![tv(sample)]],
            notices: Vec::new(),
        };
        let wire_err = bad.encode_execute_frames(&[1]);
        assert_eq!(wire_err[0], b'E');
        let text = String::from_utf8_lossy(&wire_err);
        assert!(text.contains("0A000"), "{text}");
        assert!(text.contains("bad_col"), "{text}");
        assert!(text.contains(type_word), "{text}");
    }
}

// =============================================================================
// 3. Streaming Text, CSV, and Binary COPY Split + Mock TCP Shards
// =============================================================================

fn two_shard_snap(family: KeyFamily) -> ShardMapSnapshot {
    ShardMapSnapshot::from_config(&ShardingConfig {
        enabled: true,
        default_function: ShardFunction::HdbSlotV1,
        shards: vec![
            ShardGroupConfig {
                id: "s0".into(),
                primary: "127.0.0.1:5431".into(),
                slot_ranges: vec![(0, 8191)],
                ..Default::default()
            },
            ShardGroupConfig {
                id: "s1".into(),
                primary: "127.0.0.1:5432".into(),
                slot_ranges: vec![(8192, 16383)],
                ..Default::default()
            },
        ],
        tables: vec![ShardedTableConfig {
            name: "events".into(),
            class: TableShardClass::Sharded,
            key_columns: vec![ShardKeyColumn {
                name: "k".into(),
                family,
            }],
            ..Default::default()
        }],
        ..Default::default()
    })
}

async fn spawn_binary_copy_mock_shard(
    fail_on_row_1based: Option<usize>,
) -> (
    String,
    std::sync::Arc<parking_lot::Mutex<Vec<Vec<u8>>>>,
    std::sync::Arc<parking_lot::Mutex<Vec<String>>>,
    tokio::task::JoinHandle<()>,
) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let payloads = std::sync::Arc::new(parking_lot::Mutex::new(Vec::new()));
    let queries = std::sync::Arc::new(parking_lot::Mutex::new(Vec::new()));
    let p_bg = payloads.clone();
    let q_bg = queries.clone();

    let handle = tokio::spawn(async move {
        while let Ok((mut sock, _)) = listener.accept().await {
            let p_conn = p_bg.clone();
            let q_conn = q_bg.clone();
            tokio::spawn(async move {
                // Startup packet
                let mut len_buf = [0u8; 4];
                if sock.read_exact(&mut len_buf).await.is_err() {
                    return;
                }
                let len = u32::from_be_bytes(len_buf) as usize;
                let mut body = vec![0u8; len.saturating_sub(4)];
                if sock.read_exact(&mut body).await.is_err() {
                    return;
                }
                let _ = sock.write_all(b"R\0\0\0\x08\0\0\0\0Z\0\0\0\x05I").await;

                let mut in_copy = false;
                let mut in_tx = false;
                let mut copy_bytes = Vec::new();
                loop {
                    let mut hdr = [0u8; 5];
                    if sock.read_exact(&mut hdr).await.is_err() {
                        break;
                    }
                    let mlen = u32::from_be_bytes([hdr[1], hdr[2], hdr[3], hdr[4]]) as usize;
                    let mut mbuf = vec![0u8; mlen.saturating_sub(4)];
                    if !mbuf.is_empty() && sock.read_exact(&mut mbuf).await.is_err() {
                        break;
                    }
                    match hdr[0] {
                        b'X' => break,
                        b'd' if in_copy => copy_bytes.extend_from_slice(&mbuf),
                        b'c' if in_copy => {
                            in_copy = false;
                            let count = count_binary_copy_tuples(&copy_bytes);
                            p_conn.lock().push(std::mem::take(&mut copy_bytes));
                            if let Some(fail_line) = fail_on_row_1based {
                                let err = format!(
                                    "SERROR\0C22P02\0Minvalid binary datum\0WCOPY events, line {fail_line}\0\0"
                                );
                                let mut frame = vec![b'E'];
                                frame.extend_from_slice(&((err.len() + 4) as u32).to_be_bytes());
                                frame.extend_from_slice(err.as_bytes());
                                frame.extend_from_slice(&[
                                    b'Z',
                                    0,
                                    0,
                                    0,
                                    5,
                                    if in_tx { b'E' } else { b'I' },
                                ]);
                                let _ = sock.write_all(&frame).await;
                            } else {
                                let tag = format!("COPY {count}\0");
                                let mut frame = vec![b'C'];
                                frame.extend_from_slice(&((tag.len() + 4) as u32).to_be_bytes());
                                frame.extend_from_slice(tag.as_bytes());
                                frame.extend_from_slice(&[
                                    b'Z',
                                    0,
                                    0,
                                    0,
                                    5,
                                    if in_tx { b'T' } else { b'I' },
                                ]);
                                let _ = sock.write_all(&frame).await;
                            }
                        }
                        b'Q' => {
                            let sql = String::from_utf8_lossy(
                                mbuf.split(|&b| b == 0).next().unwrap_or(&mbuf),
                            )
                            .to_string();
                            q_conn.lock().push(sql.clone());
                            let up = sql.trim().to_ascii_uppercase();
                            if up == "BEGIN" {
                                in_tx = true;
                                let _ = sock.write_all(b"C\0\0\0\x0aBEGIN\0Z\0\0\0\x05T").await;
                            } else if up == "COMMIT" || up.starts_with("COMMIT PREPARED") {
                                in_tx = false;
                                let _ = sock.write_all(b"C\0\0\0\x0bCOMMIT\0Z\0\0\0\x05I").await;
                            } else if up == "ROLLBACK" || up.starts_with("ROLLBACK PREPARED") {
                                in_tx = false;
                                let _ = sock.write_all(b"C\0\0\0\x0dROLLBACK\0Z\0\0\0\x05I").await;
                            } else if up.starts_with("PREPARE TRANSACTION") {
                                in_tx = false;
                                let _ = sock
                                    .write_all(b"C\0\0\0\x18PREPARE TRANSACTION\0Z\0\0\0\x05I")
                                    .await;
                            } else if up.starts_with("COPY ") {
                                in_copy = true;
                                copy_bytes.clear();
                                // CopyInResponse with binary overall format (1) + 2 binary cols.
                                let copy_in = [b'G', 0, 0, 0, 11, 1, 0, 2, 0, 1, 0, 1];
                                let _ = sock.write_all(&copy_in).await;
                            }
                        }
                        _ => {}
                    }
                }
            });
        }
    });
    (addr, payloads, queries, handle)
}

fn count_binary_copy_tuples(bytes: &[u8]) -> usize {
    assert!(bytes.len() >= 21, "binary COPY too short: {}", bytes.len());
    assert_eq!(&bytes[..11], PG_BINARY_COPY_SIGNATURE);
    let ext_len = u32::from_be_bytes(bytes[15..19].try_into().unwrap()) as usize;
    let mut pos = 19 + ext_len;
    let mut tuples = 0usize;
    while pos + 2 <= bytes.len() {
        let nf = i16::from_be_bytes([bytes[pos], bytes[pos + 1]]);
        pos += 2;
        if nf == -1 {
            assert_eq!(pos, bytes.len(), "trailing bytes after binary COPY trailer");
            return tuples;
        }
        assert!(nf >= 0);
        for _ in 0..nf {
            let fl = i32::from_be_bytes(bytes[pos..pos + 4].try_into().unwrap());
            pos += 4;
            if fl >= 0 {
                pos += fl as usize;
            }
        }
        tuples += 1;
    }
    panic!("missing binary COPY trailer (-1i16)");
}

#[tokio::test]
async fn binary_and_text_copy_split_streaming_and_mock_shards() {
    assert_eq!(
        parse_copy_format("COPY events (k, v) FROM STDIN WITH (FORMAT binary)"),
        CopyFormat::Binary
    );
    assert_eq!(
        parse_copy_format("COPY events (k, v) FROM STDIN WITH (FORMAT csv)"),
        CopyFormat::Csv
    );

    // 1. Binary COPY split over 2 TCP mock shards with 2PC + chunked verification.
    let snap = two_shard_snap(KeyFamily::Integer);
    let mut bin_stream = make_binary_copy_header();
    for id in 1i32..=40 {
        let id_b = id.to_be_bytes();
        let val = format!("payload-{id}");
        encode_binary_copy_tuple(&[Some(&id_b), Some(val.as_bytes())], &mut bin_stream);
    }
    bin_stream.extend_from_slice(&PG_BINARY_COPY_TRAILER);

    let kcols = vec![ShardKeyColumn {
        name: "k".into(),
        family: KeyFamily::Integer,
    }];
    let by_shard = split_binary_copy_by_shard(
        &bin_stream,
        &CopySplitTarget {
            delimiter: '\t',
            key_col_indices: &[0],
            key_columns: &kcols,
            table_name: "events",
            function: ShardFunction::HdbSlotV1,
            snap: &snap,
            session_tenant: None,
        },
        ShardHashMode::LegacyV1,
    )
    .unwrap();
    assert_eq!(by_shard.len(), 2);
    let total_rows: usize = by_shard.values().map(|s| s.row_numbers.len()).sum();
    assert_eq!(total_rows, 40);

    let mk_bcfg = |addr: &str| {
        let (host, port_s) = addr.rsplit_once(':').unwrap();
        BackendConfig {
            host: host.to_string(),
            port: port_s.parse().unwrap(),
            user: "postgres".to_string(),
            password: None,
            database: Some("postgres".to_string()),
            application_name: None,
            tls_mode: heliosdb_proxy::backend::TlsMode::Disable,
            connect_timeout: Duration::from_secs(3),
            query_timeout: Duration::from_secs(3),
            tls_config: heliosdb_proxy::backend::tls::default_client_config(),
        }
    };

    let (addr0, pay0, q0, h0) = spawn_binary_copy_mock_shard(None).await;
    let (addr1, pay1, q1, h1) = spawn_binary_copy_mock_shard(None).await;
    let mut shard_cfgs = HashMap::new();
    shard_cfgs.insert(0, ("s0".to_string(), mk_bcfg(&addr0)));
    shard_cfgs.insert(1, ("s1".to_string(), mk_bcfg(&addr1)));

    let coord = TwoPhaseCoordinator::new(None).unwrap();
    let inserted = execute_binary_copy_split(
        "events",
        &["k".into(), "v".into()],
        by_shard.clone(),
        &shard_cfgs,
        true,
        &coord,
    )
    .await
    .unwrap();
    assert_eq!(inserted, 40);
    assert_eq!(pay0.lock().len(), 1);
    assert_eq!(pay1.lock().len(), 1);
    assert_eq!(
        count_binary_copy_tuples(&pay0.lock()[0]) + count_binary_copy_tuples(&pay1.lock()[0]),
        40
    );
    assert!(q0.lock().iter().any(|s| s.contains("FORMAT binary")));
    assert!(q0
        .lock()
        .iter()
        .any(|s| s.starts_with("PREPARE TRANSACTION")));
    assert!(q1.lock().iter().any(|s| s.starts_with("COMMIT PREPARED")));

    h0.abort();
    h1.abort();

    // 2. Verify shard COPY error `'W'` line number maps back to exact client input row number!
    let (e_addr0, _, _, eh0) = spawn_binary_copy_mock_shard(None).await;
    let (e_addr1, _, _, eh1) = spawn_binary_copy_mock_shard(Some(2)).await;
    let expected_client_row = by_shard[&1].row_numbers[1]; // 2nd row routed to shard 1
    let mut err_cfgs = HashMap::new();
    err_cfgs.insert(0, ("s0".to_string(), mk_bcfg(&e_addr0)));
    err_cfgs.insert(1, ("s1".to_string(), mk_bcfg(&e_addr1)));
    let (code, msg) = execute_binary_copy_split(
        "events",
        &["k".into(), "v".into()],
        by_shard,
        &err_cfgs,
        true,
        &coord,
    )
    .await
    .unwrap_err();
    assert_eq!(code, Some("22P02"));
    assert!(
        msg.contains(&format!("at input row {expected_client_row}")),
        "expected exact client row {expected_client_row} in error: {msg}"
    );
    eh0.abort();
    eh1.abort();

    // 3. Verify streaming text COPY unescapes `\t` before hashing (matches literal `\t`).
    let text_snap = two_shard_snap(KeyFamily::Text);
    let tkcols = vec![ShardKeyColumn {
        name: "k".into(),
        family: KeyFamily::Text,
    }];
    let escaped_split = split_copy_rows_by_shard_with_mode(
        b"hello\\tworld\t1\n",
        &CopySplitTarget {
            delimiter: '\t',
            key_col_indices: &[0],
            key_columns: &tkcols,
            table_name: "events",
            function: ShardFunction::HdbSlotV1,
            snap: &text_snap,
            session_tenant: None,
        },
        ShardHashMode::StrictV2,
    )
    .unwrap();
    let expected_slot =
        heliosdb_proxy::sharding::hdb_slot_v1(&[heliosdb_proxy::sharding::KeyDatum::Text {
            value: "hello\tworld".into(),
            char_trimmed: false,
        }])
        .unwrap()
        .1;
    let expected_shard = text_snap.shard_for_slot(expected_slot).unwrap();
    assert!(escaped_split.contains_key(&expected_shard));

    // 4. Verify streaming CSV splitter unquotes key column and handles 3-byte chunks.
    let mut csv_splitter = StreamingCopySplitter::new(StreamingCopyConfig {
        format: CopyFormat::Csv,
        delimiter: ',',
        has_header: true,
        table_name: "events".into(),
        key_columns: tkcols,
        key_col_indices: vec![0],
        function: ShardFunction::HdbSlotV1,
        session_tenant: None,
        hash_mode: ShardHashMode::StrictV2,
        max_pending_bytes: 1024 * 1024,
    });
    let csv_payload = b"k,note\n\"alice\",\"one,two\"\n\"bob\",\"three\"\n";
    let mut csv_rows = 0usize;
    for chunk in csv_payload.chunks(3) {
        csv_splitter
            .feed_chunk(chunk, &text_snap, |_| {
                csv_rows += 1;
                Ok(())
            })
            .unwrap();
    }
    csv_splitter
        .finish(&text_snap, |_| {
            csv_rows += 1;
            Ok(())
        })
        .unwrap();
    assert_eq!(csv_rows, 2);

    // 5. Verify malformed binary COPY header fails closed with 22P04.
    let mut bad_splitter = StreamingCopySplitter::new(StreamingCopyConfig {
        format: CopyFormat::Binary,
        delimiter: '\t',
        has_header: false,
        table_name: "events".into(),
        key_columns: kcols,
        key_col_indices: vec![0],
        function: ShardFunction::HdbSlotV1,
        session_tenant: None,
        hash_mode: ShardHashMode::LegacyV1,
        max_pending_bytes: 1024 * 1024,
    });
    let (bad_code, _) = bad_splitter
        .feed_chunk(b"NOTPGCOPY00000000000", &snap, |_| Ok(()))
        .unwrap_err();
    assert_eq!(bad_code, "22P04");
}

// =============================================================================
// 4. ~2 GB Sorted Multi-Shard Streaming Memory-Bound Test + Wire Error Test
// =============================================================================

/// Lazy generator producing sorted rows on demand (zero upfront allocation).
struct LazySortedShard {
    shard_id: String,
    shard_idx: u64,
    stride: u64,
    cur: u64,
    total_rows: u64,
    payload: String,
    columns: Vec<ColumnMeta>,
}

impl LazySortedShard {
    fn new(shard_idx: u64, stride: u64, total_rows: u64, payload_bytes: usize) -> Self {
        Self {
            shard_id: format!("s{shard_idx}"),
            shard_idx,
            stride,
            cur: 0,
            total_rows,
            payload: "x".repeat(payload_bytes),
            columns: vec![col("k", 20), col("pad", 25)],
        }
    }
}

impl ShardRowSource for LazySortedShard {
    fn shard_id(&self) -> &str {
        &self.shard_id
    }

    fn columns(&self) -> &[ColumnMeta] {
        &self.columns
    }

    async fn next_row(&mut self) -> Result<Option<Vec<TextValue>>, ShardStreamError> {
        if self.cur >= self.total_rows {
            return Ok(None);
        }
        let key = self.cur * self.stride + self.shard_idx;
        self.cur += 1;
        Ok(Some(vec![
            TextValue::Text(key.to_string()),
            TextValue::Text(self.payload.clone()),
        ]))
    }
}

/// Streaming verification sink that checks global sort order without storing rows.
struct VerifyingOrderSink {
    prev_key: Option<u64>,
    rows_seen: u64,
    payload_bytes_seen: u64,
}

impl VerifyingOrderSink {
    fn new() -> Self {
        Self {
            prev_key: None,
            rows_seen: 0,
            payload_bytes_seen: 0,
        }
    }
}

impl MergeRowSink for VerifyingOrderSink {
    async fn on_columns(&mut self, _columns: &[ColumnMeta]) -> Result<(), (&'static str, String)> {
        Ok(())
    }

    async fn on_notice(&mut self, _message: &str) -> Result<(), (&'static str, String)> {
        Ok(())
    }

    async fn on_row(&mut self, row: &[TextValue]) -> Result<(), (&'static str, String)> {
        let TextValue::Text(k_str) = &row[0] else {
            panic!("expected key");
        };
        let k: u64 = k_str.parse().unwrap();
        if let Some(prev) = self.prev_key {
            assert_eq!(
                k,
                prev + 1,
                "merged stream out of order: prev={prev}, k={k}"
            );
        } else {
            assert_eq!(k, 0);
        }
        self.prev_key = Some(k);
        if let TextValue::Text(p) = &row[1] {
            self.payload_bytes_seen += p.len() as u64;
        }
        self.rows_seen += 1;
        Ok(())
    }
}

#[tokio::test]
async fn streaming_2gb_sorted_multi_shard_merge_stays_below_64mb() {
    // 4 shards × 131,072 rows × 4,096 B/row = 524,288 rows ≈ 2.15 GB streamed lazily!
    // Fast to run in Rust (~0.5–1.5s) while genuinely streaming > 2 GB through the k-way heap.
    const SHARDS: u64 = 4;
    const ROWS_PER_SHARD: u64 = 131_072;
    const PAYLOAD_BYTES: usize = 4_096;
    const LIMIT_64MB: usize = 64 * 1024 * 1024;

    let plan = ScatterPlan::compile("SELECT k, pad FROM big_table ORDER BY k ASC");
    let mut sources: Vec<LazySortedShard> = (0..SHARDS)
        .map(|i| LazySortedShard::new(i, SHARDS, ROWS_PER_SHARD, PAYLOAD_BYTES))
        .collect();
    let mut sink = VerifyingOrderSink::new();

    let stats = stream_merge_shards(
        &plan,
        &mut sources,
        Vec::new(),
        PartialResultPolicy::Fail,
        LIMIT_64MB,
        &mut sink,
    )
    .await
    .unwrap();

    assert_eq!(stats.rows_emitted, SHARDS * ROWS_PER_SHARD);
    assert_eq!(sink.rows_seen, SHARDS * ROWS_PER_SHARD);
    assert!(
        stats.bytes_streamed >= 2_000_000_000,
        "expected >= 2 GB streamed, got {} bytes",
        stats.bytes_streamed
    );
    assert!(
        sink.payload_bytes_seen >= 2_000_000_000,
        "expected >= 2 GB payload observed, got {} bytes",
        sink.payload_bytes_seen
    );
    assert!(
        stats.peak_memory_bytes < LIMIT_64MB,
        "peak merge memory {} bytes exceeded 64 MB cap!",
        stats.peak_memory_bytes
    );
    // In practice peak memory for 4 × 4 KB rows is only ~20 KB!
    assert!(
        stats.peak_memory_bytes < 1024 * 1024,
        "expected O(K) peak merge memory < 1 MB, got {} bytes",
        stats.peak_memory_bytes
    );

    // Verify early LIMIT + OFFSET stop over the exact same 2 GB lazy streams pulls < 100 rows!
    let lim_plan =
        ScatterPlan::compile("SELECT k, pad FROM big_table ORDER BY k ASC LIMIT 25 OFFSET 10");
    let mut lim_sources: Vec<LazySortedShard> = (0..SHARDS)
        .map(|i| LazySortedShard::new(i, SHARDS, ROWS_PER_SHARD, PAYLOAD_BYTES))
        .collect();
    let mut lim_sink = VecRowSink::default();
    let lim_stats = stream_merge_shards(
        &lim_plan,
        &mut lim_sources,
        Vec::new(),
        PartialResultPolicy::Fail,
        LIMIT_64MB,
        &mut lim_sink,
    )
    .await
    .unwrap();
    assert_eq!(lim_stats.rows_emitted, 25);
    assert!(lim_stats.stopped_early);
    assert!(
        lim_stats.rows_pulled <= 40,
        "expected early stop pulling <= 40 rows, pulled {}",
        lim_stats.rows_pulled
    );
    assert_eq!(lim_sink.rows[0][0], tv("10"));
    assert_eq!(lim_sink.rows[24][0], tv("34"));
}

#[tokio::test]
async fn mid_stream_wire_error_after_flushed_rows_emits_clean_error_and_rfq() {
    let cols = vec![col("id", 23), col("pad", 25)];
    let pad = "p".repeat(1024);

    // Shard 0 streams 200 valid rows cleanly over a duplex pipe.
    let (mut s0_client, mut s0_server) = tokio::io::duplex(16 * 1024);
    let cols0 = cols.clone();
    let pad0 = pad.clone();
    let t0 = tokio::spawn(async move {
        let mut wire = encode_row_description_frame(&cols0, &[]);
        s0_server.write_all(&wire).await.unwrap();
        for i in (0..400).step_by(2) {
            wire.clear();
            append_data_row_frame(&cols0, &[tv(&i.to_string()), tv(&pad0)], &[], &mut wire)
                .unwrap();
            if s0_server.write_all(&wire).await.is_err() {
                return;
            }
        }
        let mut done = encode_command_complete_frame("SELECT 200");
        done.extend_from_slice(&[b'Z', 0, 0, 0, 5, b'I']);
        let _ = s0_server.write_all(&done).await;
    });

    // Shard 1 streams 100 rows (enough to trigger >64 KiB flush to client!) then fails with 22012.
    let (mut s1_client, mut s1_server) = tokio::io::duplex(16 * 1024);
    let cols1 = cols.clone();
    let pad1 = pad.clone();
    let t1 = tokio::spawn(async move {
        let mut wire = encode_row_description_frame(&cols1, &[]);
        s1_server.write_all(&wire).await.unwrap();
        for i in (1..201).step_by(2) {
            wire.clear();
            append_data_row_frame(&cols1, &[tv(&i.to_string()), tv(&pad1)], &[], &mut wire)
                .unwrap();
            if s1_server.write_all(&wire).await.is_err() {
                return;
            }
        }
        let err = b"SERROR\0VERROR\0C22012\0Mdivision by zero\0\0";
        let mut ef = vec![b'E'];
        ef.extend_from_slice(&((err.len() + 4) as u32).to_be_bytes());
        ef.extend_from_slice(err);
        ef.extend_from_slice(&[b'Z', 0, 0, 0, 5, b'I']);
        let _ = s1_server.write_all(&ef).await;
    });

    let mut b0 = BytesMut::new();
    let mut b1 = BytesMut::new();
    let mut ws0 = PgWireShardStream::new(
        "s0".into(),
        &mut s0_client,
        &mut b0,
        1024 * 1024,
        Duration::from_secs(5),
    );
    let mut ws1 = PgWireShardStream::new(
        "s1".into(),
        &mut s1_client,
        &mut b1,
        1024 * 1024,
        Duration::from_secs(5),
    );
    ws0.read_header_and_first_row().await.unwrap();
    ws1.read_header_and_first_row().await.unwrap();

    let mut client_out: Vec<u8> = Vec::new();
    let mut sink = PgWireRowSink::new(&mut client_out, &[], true);
    let plan = ScatterPlan::compile("SELECT id, pad FROM items ORDER BY id ASC");
    let mut streams = vec![ws0, ws1];

    let err = stream_merge_shards(
        &plan,
        &mut streams,
        Vec::new(),
        PartialResultPolicy::Fail,
        64 * 1024 * 1024,
        &mut sink,
    )
    .await
    .unwrap_err();
    assert_eq!(err.sqlstate, "22012");
    assert!(err.rows_already_sent);
    assert!(
        sink.flushed_any_wire(),
        "expected >= 64 KiB flushed before mid-stream error"
    );
    sink.finish_error(&err.sqlstate, &err.message, true, b'I')
        .await
        .unwrap();

    // Walk every PG wire frame sent to client: must be T -> D+ -> E(22012) -> Z('I') with NO 'C'!
    let mut tags = Vec::new();
    let mut pos = 0usize;
    let mut saw_22012 = false;
    while pos + 5 <= client_out.len() {
        let tag = client_out[pos];
        let len = u32::from_be_bytes(client_out[pos + 1..pos + 5].try_into().unwrap()) as usize;
        let payload = &client_out[pos + 5..pos + 1 + len];
        tags.push(tag);
        if tag == b'E' && String::from_utf8_lossy(payload).contains("22012") {
            saw_22012 = true;
        }
        pos += 1 + len;
    }
    assert_eq!(
        pos,
        client_out.len(),
        "wire output must end cleanly on frame boundary"
    );
    assert_eq!(tags[0], b'T');
    assert!(tags.iter().filter(|&&t| t == b'D').count() >= 50);
    assert!(
        !tags.contains(&b'C'),
        "must NOT emit CommandComplete after ErrorResponse"
    );
    assert_eq!(tags[tags.len() - 2], b'E');
    assert_eq!(tags[tags.len() - 1], b'Z');
    assert!(saw_22012);

    t0.abort();
    t1.abort();
}
