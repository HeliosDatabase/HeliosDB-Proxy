//! Differential fuzzing & property-based tests (using `proptest`) across
//! HeliosProxy's PG wire codec, quote-aware SQL scanner, shard key hashing &
//! routing plan cache, and transaction journal savepoint stack and capture.

#![forbid(unsafe_code)]

use std::collections::HashMap;

use bytes::{BufMut, Bytes, BytesMut};
use heliosdb_proxy::config::{
    KeyFamily, KeylessWritePolicy, ShardFunction, ShardKeyColumn, TableShardClass,
};
use heliosdb_proxy::journal_capture::{apply_ops, Completion, ResponseOutcome, SessionCapture};
use heliosdb_proxy::protocol::{
    build_negotiate_protocol_version_frame, parse_shard_error_frame, BindMessage, CommandComplete,
    ErrorResponse, ExecuteMessage, Message, MessageType, ParseMessage, ProtocolCodec,
};
use heliosdb_proxy::sharding::extractor::{
    parse_pg_bind_payload, parse_pg_parse_payload, substitute_pg_binds_typed, BindValue, RoutePlan,
    RoutingPlanCache,
};
use heliosdb_proxy::sharding::hash::{
    hdb_slot_v1, normalize_decimal_text, parse_datum_for_family, pg_hash_slot, KeyDatum,
};
use heliosdb_proxy::sharding::map::{ShardGroupState, ShardMapSnapshot, TablePlacement};
use heliosdb_proxy::sql_text::{cache_refusal, names_system_catalog, uncacheable_text};
use heliosdb_proxy::transaction_journal::{
    NewEntry, SourceIdentity, StatementOutcome, TransactionJournal, TransactionJournalEntry,
    WireProtocol,
};
use heliosdb_proxy::NodeId;
use proptest::prelude::*;
use uuid::Uuid;

fn test_shard_snapshot() -> ShardMapSnapshot {
    let shards = vec![
        ShardGroupState {
            id: "s0".into(),
            primary: "10.0.0.1:5432".into(),
            replicas: vec![],
            slot_ranges: vec![(0, 8191)],
            list_values: vec![],
            range_bounds: None,
            region: None,
            tenants: vec![],
            schemas: vec![],
            authority_epoch: 1,
            writable: true,
            capabilities: vec![],
            is_nano: false,
            supports_2pc: true,
            server_version: None,
        },
        ShardGroupState {
            id: "s1".into(),
            primary: "10.0.0.2:5432".into(),
            replicas: vec![],
            slot_ranges: vec![(8192, 16383)],
            list_values: vec![],
            range_bounds: None,
            region: None,
            tenants: vec![],
            schemas: vec![],
            authority_epoch: 1,
            writable: true,
            capabilities: vec![],
            is_nano: false,
            supports_2pc: true,
            server_version: None,
        },
    ];
    let mut tables = HashMap::new();
    tables.insert(
        "orders".into(),
        TablePlacement {
            name: "orders".into(),
            class: TableShardClass::Sharded,
            key_columns: vec![ShardKeyColumn {
                name: "tenant_id".into(),
                family: KeyFamily::Integer,
            }],
            columns: vec!["tenant_id".into(), "amount".into()],
            function: ShardFunction::HdbSlotV1,
            keyless_write: KeylessWritePolicy::Refuse,
            colocation_group: None,
            residency_column: None,
        },
    );
    ShardMapSnapshot::compile(1, None, shards, tables, vec![])
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum Step {
    Write,
    /// A write that fails.
    Fail,
    Read,
    Begin,
    Commit,
    Rollback,
    Savepoint,
    Release,
    RollbackTo,
}

impl Step {
    /// The savepoint commands.
    const NAMED: [Step; 3] = [Step::Savepoint, Step::Release, Step::RollbackTo];

    fn sql(self, name: &str, number: usize) -> String {
        match self {
            Step::Write => format!("insert into t values ({number})"),
            Step::Fail => "insert into t values (null)".into(),
            Step::Read => "select 1".into(),
            Step::Begin => "begin".into(),
            Step::Commit => "commit".into(),
            Step::Rollback => "rollback".into(),
            Step::Savepoint => format!("savepoint {name}"),
            Step::Release => format!("release savepoint {name}"),
            Step::RollbackTo => format!("rollback to {name}"),
        }
    }
}

fn step() -> impl Strategy<Value = Step> {
    prop_oneof![
        6 => Just(Step::Write),
        1 => Just(Step::Fail),
        1 => Just(Step::Read),
        1 => Just(Step::Begin),
        2 => Just(Step::Commit),
        1 => Just(Step::Rollback),
        6 => Just(Step::Savepoint),
        3 => Just(Step::Release),
        5 => Just(Step::RollbackTo),
    ]
}

/// Savepoint names as a client spells them and as PostgreSQL stores them.
const NAMES: [(&str, &str); 3] = [("s", "s"), ("S", "s"), ("\"S\"", "S")];

/// A PostgreSQL session, as far as the recovery journal cares.
#[derive(Default)]
struct PgSession {
    tx: Option<PgTransaction>,
    /// Writes outside BEGIN ... COMMIT in the current request.
    implicit: Vec<String>,
    /// The writes of each committed transaction that has any, or `None` for
    /// one that the journal must mark incomplete.
    committed: Vec<Option<Vec<String>>>,
}

#[derive(Default)]
struct PgTransaction {
    writes: Vec<String>,
    /// Name, and how many writes precede it.
    savepoints: Vec<(String, usize)>,
    failed: bool,
    incomplete: bool,
}

impl PgSession {
    fn status(&self) -> u8 {
        match &self.tx {
            None => b'I',
            Some(tx) if tx.failed => b'E',
            Some(_) => b'T',
        }
    }

    fn commit_implicit(&mut self) {
        let writes = std::mem::take(&mut self.implicit);
        if !writes.is_empty() {
            self.committed.push(Some(writes));
        }
    }

    /// The command tag of a statement, or `None` when it fails.
    fn run(&mut self, step: Step, name: &str, sql: &str) -> Option<&'static str> {
        let Some(tx) = self.tx.as_mut() else {
            match step {
                Step::Write => self.implicit.push(sql.into()),
                Step::Begin => {
                    self.tx = Some(PgTransaction {
                        writes: std::mem::take(&mut self.implicit),
                        ..PgTransaction::default()
                    })
                }
                Step::Commit => self.commit_implicit(),
                Step::Rollback => self.implicit.clear(),
                Step::Read => {}
                Step::Fail | Step::Savepoint | Step::Release | Step::RollbackTo => return None,
            }
            return Some(match step {
                Step::Write => "INSERT 0 1",
                Step::Begin => "BEGIN",
                Step::Commit => "COMMIT",
                Step::Rollback => "ROLLBACK",
                _ => "SELECT 1",
            });
        };
        let newest = tx.savepoints.iter().rposition(|(n, _)| n == name);
        match step {
            Step::Commit | Step::Rollback => {
                let commits = step == Step::Commit && !tx.failed;
                let tx = self.tx.take()?;
                if !commits {
                    return Some("ROLLBACK");
                }
                if tx.incomplete {
                    self.committed.push(None);
                } else if !tx.writes.is_empty() {
                    self.committed.push(Some(tx.writes));
                }
                Some("COMMIT")
            }
            Step::RollbackTo => {
                let at = newest?;
                tx.writes.truncate(tx.savepoints[at].1);
                tx.savepoints.truncate(at + 1);
                tx.failed = false;
                Some("ROLLBACK")
            }
            _ if tx.failed => None,
            Step::Write => {
                tx.writes.push(sql.into());
                Some("INSERT 0 1")
            }
            Step::Fail => None,
            Step::Read => Some("SELECT 1"),
            Step::Begin => Some("BEGIN"),
            Step::Savepoint => {
                tx.savepoints.push((name.into(), tx.writes.len()));
                Some("SAVEPOINT")
            }
            Step::Release => {
                tx.savepoints.truncate(newest?);
                Some("RELEASE")
            }
        }
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(256))]

    /// Whatever a session sends, one statement or several in a string or an
    /// extended batch, the journal holds exactly the writes that committed.
    #[test]
    fn prop_journal_capture_keeps_exactly_the_committed_writes(
        requests in proptest::collection::vec(
            (any::<bool>(), proptest::collection::vec((step(), 0..NAMES.len()), 1..5)),
            1..32,
        ),
    ) {
        let mut postgres = PgSession::default();
        let mut capture = SessionCapture::default();
        let journal = TransactionJournal::new();
        let source = SourceIdentity::default();
        let mut number = 0;
        for (extended, request) in requests {
            let was_open = postgres.tx.is_some();
            let mut steps = Vec::new();
            let mut sent = Vec::new();
            let mut completions = Vec::new();
            let mut failed = false;
            for (mut step, name) in request {
                // Savepoint commands fail outside a transaction: open one.
                if postgres.tx.is_none() && Step::NAMED.contains(&step) {
                    step = Step::Begin;
                }
                number += 1;
                let (spelled, name) = NAMES[name];
                let sql = step.sql(spelled, number);
                if !failed {
                    match postgres.run(step, name, &sql) {
                        Some(tag) => completions.push(Completion::Tag(tag.into())),
                        None => failed = true,
                    }
                }
                steps.push(step);
                sent.push(sql);
            }
            // A string whose statements share one fate is journaled as one
            // entry: when it fails half-way, what it did is not known.
            let one_entry = !extended
                && !steps.iter().any(|s| *s == Step::Rollback || Step::NAMED.contains(s))
                && !steps[..steps.len() - 1].contains(&Step::Commit);
            if !failed {
                postgres.commit_implicit();
            } else {
                postgres.implicit.clear();
                if let Some(tx) = postgres.tx.as_mut() {
                    tx.failed = true;
                    tx.incomplete |= one_entry && was_open && !completions.is_empty();
                }
            }

            capture.begin_cycle();
            if extended {
                for sql in &sent {
                    capture.note_parse("", sql, vec![]);
                    // Unnamed portal and statement, no parameters.
                    capture.note_bind(&[0; 8]);
                    capture.note_execute("");
                }
            } else {
                capture.register_simple(&sent.join("; "));
            }
            let ops = capture.observe(&ResponseOutcome {
                status: postgres.status(),
                completions,
                error: failed.then(|| ("23502".into(), "null value".into())),
            });
            let local = capture.active_mut();
            apply_ops(&journal, ops, Uuid::nil(), NodeId::new(), &source, local);
        }

        let runtime = tokio::runtime::Builder::new_current_thread().build().unwrap();
        let journaled: Vec<Option<Vec<String>>> = runtime
            .block_on(journal.committed_after(0))
            .iter()
            .map(|tx| {
                let statements = tx.entries.iter().flat_map(|e| e.statement.split("; "));
                let writes = statements.filter(|sql| sql.starts_with("insert"));
                tx.incomplete_reason.is_none().then(|| writes.map(String::from).collect())
            })
            .collect();
        prop_assert_eq!(journaled, postgres.committed);
    }

    #[test]
    fn prop_protocol_never_panics_on_arbitrary_bytes(data in proptest::collection::vec(any::<u8>(), 0..512)) {
        let codec = ProtocolCodec::with_max_size(64 * 1024);

        let mut startup_buf = BytesMut::from(data.as_slice());
        let _ = codec.decode_startup_packet(&mut startup_buf);

        let mut legacy_buf = BytesMut::from(data.as_slice());
        let _ = codec.decode_startup(&mut legacy_buf);

        let mut msg_buf = BytesMut::from(data.as_slice());
        while let Ok(Some(_)) = codec.decode_message(&mut msg_buf) {}

        let _ = parse_shard_error_frame(&data);
        let _ = parse_pg_parse_payload(&data);
        let _ = parse_pg_bind_payload(&data, &[]);
    }

    #[test]
    fn prop_protocol_chunked_streaming_matches_single_buffer(
        stmt in "[a-zA-Z0-9_]{0,16}",
        sql in "[a-zA-Z0-9_ =$()',;]{1,80}",
        portal in "[a-zA-Z0-9_]{0,12}",
        params in proptest::collection::vec(proptest::option::of("[a-zA-Z0-9_-]{0,16}"), 0..4),
        max_rows in any::<i32>(),
        tag in "(SELECT 1|INSERT 0 1|UPDATE 3|DELETE 0)",
        chunks in proptest::collection::vec(1usize..13, 1..32),
    ) {
        let mut raw_parse = BytesMut::new();
        raw_parse.extend_from_slice(stmt.as_bytes());
        raw_parse.put_u8(0);
        raw_parse.extend_from_slice(sql.as_bytes());
        raw_parse.put_u8(0);
        raw_parse.put_u16(0);

        let parse_msg = ParseMessage::parse(raw_parse).expect("parse message");
        let mut raw_bind = BytesMut::new();
        raw_bind.extend_from_slice(portal.as_bytes());
        raw_bind.put_u8(0);
        raw_bind.extend_from_slice(stmt.as_bytes());
        raw_bind.put_u8(0);
        raw_bind.put_u16(0); // default text param formats
        raw_bind.put_u16(params.len() as u16);
        for p in &params {
            match p {
                None => raw_bind.put_i32(-1),
                Some(s) => {
                    raw_bind.put_i32(s.len() as i32);
                    raw_bind.extend_from_slice(s.as_bytes());
                }
            }
        }
        raw_bind.put_u16(0); // default text result formats

        let parsed_bind = BindMessage::parse(raw_bind.clone()).expect("bind parse roundtrip");
        let expected_params: Vec<Option<Bytes>> = params
            .iter()
            .map(|p| p.as_ref().map(|s| Bytes::from(s.as_bytes().to_vec())))
            .collect();
        prop_assert_eq!(parsed_bind.param_values, expected_params);

        let exec_msg = ExecuteMessage { portal, max_rows };
        let cc_msg = CommandComplete { tag };
        let err_msg = ErrorResponse {
            fields: [
                ('S', "ERROR".into()),
                ('C', "40001".into()),
                ('M', "serialization failure".into()),
            ]
            .into_iter()
            .collect(),
        };
        let neg_frame = build_negotiate_protocol_version_frame(196_610, &["hdb_slot_v1"]);

        let frames = [
            parse_msg.encode().encode().to_vec(),
            Message::new(MessageType::Bind, raw_bind).encode().to_vec(),
            exec_msg.encode().encode().to_vec(),
            cc_msg.encode().encode().to_vec(),
            err_msg.encode().encode().to_vec(),
            neg_frame,
        ];
        let stream_bytes: Vec<u8> = frames.concat();

        let codec = ProtocolCodec::new();
        let mut full_buf = BytesMut::from(stream_bytes.as_slice());
        let mut whole = Vec::new();
        while let Some(m) = codec.decode_message(&mut full_buf).expect("whole decode") {
            whole.push((m.msg_type, m.payload.to_vec()));
        }
        prop_assert!(full_buf.is_empty());

        let mut streamed_buf = BytesMut::new();
        let mut chunked = Vec::new();
        let mut off = 0usize;
        let mut chunk_idx = 0usize;
        while off < stream_bytes.len() {
            let step = chunks[chunk_idx % chunks.len()];
            chunk_idx += 1;
            let end = (off + step).min(stream_bytes.len());
            streamed_buf.extend_from_slice(&stream_bytes[off..end]);
            off = end;
            while let Some(m) = codec.decode_message(&mut streamed_buf).expect("chunk decode") {
                chunked.push((m.msg_type, m.payload.to_vec()));
            }
        }
        prop_assert!(streamed_buf.is_empty());
        prop_assert_eq!(whole, chunked);
    }

    #[test]
    fn prop_sql_text_comment_injection_never_weakens_refusal(
        table in "(pg_class|pg_catalog\\.pg_tables|orders|users|items)",
        key in 1i64..100_000,
        comment_body in "[a-zA-Z0-9_ :;,]{0,20}",
        arbitrary in ".*",
    ) {
        // Fuzz arbitrary SQL strings for panic freedom
        let _ = cache_refusal(&arbitrary, None);
        let _ = uncacheable_text(&arbitrary);
        let _ = names_system_catalog(arbitrary.as_bytes());

        // Differential invariance: inserting valid SQL comments must not bypass system catalog detection
        let clean = format!("SELECT * FROM {table} WHERE id = {key}");
        let with_block = format!("SELECT /* {comment_body} */ * FROM {table} WHERE id = {key}");
        let with_line = format!("SELECT -- {comment_body}\n * FROM {table} WHERE id = {key}");

        let base_sys = names_system_catalog(clean.as_bytes());
        if base_sys {
            prop_assert!(names_system_catalog(with_block.as_bytes()));
            prop_assert!(names_system_catalog(with_line.as_bytes()));
            prop_assert!(cache_refusal(&with_block, None).is_some());
        }
    }

    #[test]
    fn prop_sharding_hash_and_decimal_normalization_and_plan_cache(
        int_val in any::<i64>(),
        frac in 0u64..1_000_000,
        leading_zeros in 0usize..5,
        trailing_zeros in 0usize..5,
        text_val in "[a-zA-Z0-9_-]{1,32}",
    ) {
        let (_, slot_hdb) = hdb_slot_v1(&[KeyDatum::Int8(int_val)]).expect("hdb slot");
        let slot_pg = pg_hash_slot(&[KeyDatum::Text {
            value: text_val.clone(),
            char_trimmed: false,
        }]);
        prop_assert!(slot_hdb < 16384);
        prop_assert!(slot_pg < 16384);

        // Numeric equivalence across zero padding
        let core_num = (int_val.unsigned_abs() % 999_999).max(1);
        let a = format!("{core_num}.{frac}");
        let b = format!(
            "{}{core_num}.{frac}{}",
            "0".repeat(leading_zeros),
            "0".repeat(trailing_zeros)
        );
        let norm_a = normalize_decimal_text(&a).expect("norm a");
        let norm_b = normalize_decimal_text(&b).expect("norm b");
        prop_assert_eq!(&norm_a, &norm_b);
        prop_assert_eq!(
            hdb_slot_v1(&[parse_datum_for_family(KeyFamily::Numeric, &a).unwrap()]).unwrap(),
            hdb_slot_v1(&[parse_datum_for_family(KeyFamily::Numeric, &b).unwrap()]).unwrap(),
        );

        // Differential check: RoutingPlanCache hit matches cold extract + substitute
        let snap = test_shard_snapshot();
        let cache = RoutingPlanCache::new();
        let sql = "SELECT amount FROM orders WHERE tenant_id = $1";
        let binds = vec![BindValue::Text(int_val.to_string())];
        let cold = cache.plan(sql, &binds, &snap, None, None);
        let warm = cache.plan(sql, &binds, &snap, None, None);
        let substituted = substitute_pg_binds_typed(sql, &binds, &[20]);
        let direct = RoutingPlanCache::new().plan(&substituted, &[], &snap, None, None);
        prop_assert_eq!(format!("{cold:?}"), format!("{warm:?}"));
        match (&cold, &direct) {
            (RoutePlan::SingleShard { shard_idx: a, .. }, RoutePlan::SingleShard { shard_idx: b, .. }) => {
                prop_assert_eq!(a, b);
            }
            _ => prop_assert!(false, "expected SingleShard for both: {cold:?} vs {direct:?}"),
        }
    }

    #[test]
    fn prop_transaction_journal_savepoint_differential_oracle(
        ops in proptest::collection::vec(0u8..3, 1..40),
    ) {
        let mut actual = TransactionJournalEntry::new(Uuid::new_v4(), Uuid::new_v4(), NodeId::new(), 0);
        let mut oracle_entries: Vec<(u64, String, bool)> = Vec::new();
        let mut oracle_savepoints: Vec<(String, u64)> = Vec::new();
        let mut next_seq = 0u64;
        let mut next_sp = 0u64;

        for (step, op) in ops.into_iter().enumerate() {
            match op {
                0 => {
                    next_seq += 1;
                    let is_mut = step % 2 == 0;
                    let sql = if is_mut {
                        format!("INSERT INTO t VALUES ({next_seq})")
                    } else {
                        format!("SELECT {next_seq}")
                    };
                    actual.add_entry(
                        NewEntry {
                            statement: sql.clone(),
                            parameters: vec![],
                            param_types: vec![],
                            result_checksum: None,
                            rows_affected: if is_mut { Some(1) } else { None },
                            duration_ms: 1,
                            outcome: StatementOutcome::Succeeded { tag: "OK".into() },
                            protocol: WireProtocol::Simple,
                        }
                        .into_journal_entry(next_seq),
                    );
                    oracle_entries.push((next_seq, sql, is_mut));
                }
                1 => {
                    next_sp += 1;
                    let name = format!("sp_{next_sp}");
                    actual.create_savepoint(name.clone());
                    oracle_savepoints.push((name, next_seq));
                }
                _ => {
                    if !oracle_savepoints.is_empty() {
                        let pick = step % oracle_savepoints.len();
                        let (name, target_seq) = oracle_savepoints[pick].clone();
                        let got = actual.rollback_to_savepoint(&name);
                        prop_assert_eq!(got, Some(target_seq));
                        oracle_entries.retain(|(s, _, _)| *s <= target_seq);
                        oracle_savepoints.truncate(pick + 1);
                    }
                }
            }

            let actual_sqls: Vec<&str> = actual
                .entries_for_replay()
                .into_iter()
                .map(|e| e.statement.as_str())
                .collect();
            let oracle_sqls: Vec<&str> = oracle_entries
                .iter()
                .map(|(_, s, _)| s.as_str())
                .collect();
            prop_assert_eq!(actual_sqls, oracle_sqls);

            let actual_muts: Vec<&str> = actual
                .mutation_entries()
                .into_iter()
                .map(|e| e.statement.as_str())
                .collect();
            let oracle_muts: Vec<&str> = oracle_entries
                .iter()
                .filter(|(_, _, is_mut)| *is_mut)
                .map(|(_, s, _)| s.as_str())
                .collect();
            prop_assert_eq!(actual_muts, oracle_muts);
            prop_assert!(actual.total_size() > 0 || oracle_entries.is_empty());
        }
    }
}
