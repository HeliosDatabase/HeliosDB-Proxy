#![no_main]

use arbitrary::Arbitrary;
use heliosdb_proxy::transaction_journal::{
    NewEntry, StatementOutcome, TransactionJournalEntry, WireProtocol,
};
use heliosdb_proxy::NodeId;
use libfuzzer_sys::fuzz_target;
use uuid::Uuid;

#[derive(Arbitrary, Debug)]
enum JournalOp {
    Append { is_mutation: bool, tag: String },
    Savepoint { name: String },
    RollbackTo { index: u8 },
}

fuzz_target!(|ops: Vec<JournalOp>| {
    let mut entry = TransactionJournalEntry::new(Uuid::new_v4(), Uuid::new_v4(), NodeId::new(), 0);
    let mut savepoint_names: Vec<String> = Vec::new();
    let mut seq = 0u64;

    for op in ops.into_iter().take(128) {
        match op {
            JournalOp::Append { is_mutation, tag } => {
                seq += 1;
                let statement = if is_mutation {
                    format!("INSERT INTO t VALUES ({seq})")
                } else {
                    format!("SELECT {seq}")
                };
                entry.add_entry(
                    NewEntry {
                        statement,
                        parameters: vec![],
                        param_types: vec![],
                        result_checksum: None,
                        rows_affected: Some(1),
                        duration_ms: 1,
                        outcome: StatementOutcome::Succeeded { tag },
                        protocol: WireProtocol::Simple,
                    }
                    .into_journal_entry(seq),
                );
            }
            JournalOp::Savepoint { name } => {
                let clean: String = name.chars().filter(|c| c.is_ascii_alphanumeric()).take(12).collect();
                let sp = if clean.is_empty() {
                    format!("sp_{seq}")
                } else {
                    format!("{clean}_{seq}")
                };
                entry.create_savepoint(sp.clone());
                savepoint_names.push(sp);
            }
            JournalOp::RollbackTo { index } => {
                if !savepoint_names.is_empty() {
                    let idx = (index as usize) % savepoint_names.len();
                    let name = savepoint_names[idx].clone();
                    let _ = entry.rollback_to_savepoint(&name);
                    savepoint_names.truncate(idx + 1);
                }
            }
        }
        let _ = entry.entries_for_replay().len();
        let _ = entry.mutation_entries().len();
        let _ = entry.total_size();
    }
});
