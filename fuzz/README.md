# HeliosProxy Fuzz Targets

Standalone `cargo-fuzz` workspace (excluded from the root workspace in `../Cargo.toml`).

## Targets

- `fuzz_protocol`: PostgreSQL v3.0/v3.2 startup, cancel request, message framing, and shard-error parsers.
- `fuzz_sql_sharding`: Quote-aware SQL refusal/system-catalog scanners, numeric/date/timestamp key normalization, slot hashing, and bind substitution.
- `fuzz_journal_savepoints`: Transaction journal capture, savepoint stack, and rollback consistency.

## Running

```bash
cd fuzz
cargo +nightly fuzz run fuzz_protocol -- -max_total_time=60
cargo +nightly fuzz run fuzz_sql_sharding -- -max_total_time=60
cargo +nightly fuzz run fuzz_journal_savepoints -- -max_total_time=60
```
