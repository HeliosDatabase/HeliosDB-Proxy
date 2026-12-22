#![no_main]

use arbitrary::Arbitrary;
use heliosdb_proxy::config::KeyFamily;
use heliosdb_proxy::sharding::extractor::substitute_pg_binds_typed;
use heliosdb_proxy::sharding::hash::{
    hdb_slot_v1, normalize_decimal_text, parse_datum_for_family, pg_hash_slot, KeyDatum,
};
use heliosdb_proxy::sql_text::{cache_refusal, names_system_catalog, uncacheable_text};
use libfuzzer_sys::fuzz_target;

#[derive(Arbitrary, Debug)]
struct SqlShardInput {
    sql: String,
    literal: String,
    num: i64,
}

fuzz_target!(|input: SqlShardInput| {
    let _ = cache_refusal(&input.sql, None);
    let _ = uncacheable_text(&input.sql);
    let _ = names_system_catalog(input.sql.as_bytes());
    let _ = normalize_decimal_text(&input.literal);
    let _ = parse_datum_for_family(KeyFamily::Integer, &input.literal);
    let _ = parse_datum_for_family(KeyFamily::Numeric, &input.literal);
    let _ = parse_datum_for_family(KeyFamily::Date, &input.literal);
    let _ = parse_datum_for_family(KeyFamily::Timestamp, &input.literal);

    let (_, hdb_slot) = hdb_slot_v1(&[
        KeyDatum::Int8(input.num),
        KeyDatum::Text {
            value: input.literal.clone(),
            char_trimmed: false,
        },
    ])
    .unwrap();
    assert!(hdb_slot < 16384);
    assert!(pg_hash_slot(&[KeyDatum::Int8(input.num)]) < 16384);

    let _ = substitute_pg_binds_typed(&input.sql, &[], &[]);
});
