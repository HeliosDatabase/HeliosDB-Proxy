//! Crash-safety, hash-chain integrity, tamper detection, policy filtering, and
//! PII redaction tests for Row 30 (`AuditTrail` + `AuditPolicy`).
//!
//! Includes real OS `SIGKILL` (`kill -9`) subprocess crash tests proving that
//! after N answered statements, reopening and verifying the audit directory
//! recovers all N records with an unbroken SHA-256 hash chain.

#![forbid(unsafe_code)]

#[path = "common_tmp.rs"]
mod common_tmp;

use std::fs::{self, OpenOptions};
use std::io::{BufRead, BufReader, Seek, SeekFrom, Write};
use std::path::Path;
use std::process::{Command, Stdio};

use heliosdb_proxy::journal_store::{
    redact_sql, verify_audit_dir, AuditDurability, AuditError, AuditEvent, AuditOutcome,
    AuditPolicy, AuditRule, AuditStatementKind, AuditTrail, RedactionMode, GENESIS_HASH,
};

fn sample_event(
    sql: &str,
    user: &str,
    db: &str,
    tables: &[&str],
    outcome: AuditOutcome,
) -> AuditEvent {
    AuditEvent {
        session_id: "sess-1".to_string(),
        client_addr: "127.0.0.1:50001".to_string(),
        user: user.to_string(),
        database: db.to_string(),
        tenant: Some("acme".to_string()),
        backend: "127.0.0.1:5432".to_string(),
        sql: sql.to_string(),
        tables: tables.iter().map(|s| (*s).to_string()).collect(),
        outcome,
    }
}

/// Helper invoked as a real child process by the `SIGKILL` crash tests below.
/// No-op unless `HELIOS_AUDIT_CHILD_DIR` is set.
#[test]
fn child_audit_writer_helper() {
    let Ok(dir) = std::env::var("HELIOS_AUDIT_CHILD_DIR") else {
        return;
    };
    let count: u64 = std::env::var("HELIOS_AUDIT_CHILD_COUNT")
        .unwrap_or_else(|_| "100".to_string())
        .parse()
        .unwrap();
    let seg_bytes: u64 = std::env::var("HELIOS_AUDIT_CHILD_SEG_BYTES")
        .unwrap_or_else(|_| "8192".to_string())
        .parse()
        .unwrap();
    let spin_after = std::env::var("HELIOS_AUDIT_CHILD_SPIN_AFTER").is_ok();

    let (trail, _rec) = AuditTrail::open(&dir, seg_bytes, AuditDurability::FsyncBeforeOk)
        .expect("open child trail");
    let policy = AuditPolicy {
        enabled: true,
        dir: dir.into(),
        segment_bytes: seg_bytes,
        include_writes: true,
        default_redaction: RedactionMode::LiteralsMasked,
        ..Default::default()
    };

    let stdout = std::io::stdout();
    let mut out = stdout.lock();
    for i in 1..=count {
        let ev = sample_event(
            &format!("INSERT INTO ledger (id, note) VALUES ({i}, 'secret-pii-{i}@corp.test')"),
            "app_writer",
            "prod",
            &["ledger"],
            AuditOutcome::Executed {
                rows_affected: Some(1),
                tag: Some("INSERT 0 1".to_string()),
            },
        );
        let receipt = trail
            .record_matching(&policy, &ev)
            .expect("durable audit write")
            .expect("write must match policy");
        writeln!(out, "OK {}", receipt.seq).expect("write ack");
        out.flush().expect("flush ack");
    }

    if spin_after {
        // Keep writing until the parent delivers real SIGKILL (kill -9).
        let mut extra = count + 1;
        loop {
            let ev = sample_event(
                &format!("UPDATE ledger SET note = 'extra-{extra}' WHERE id = {extra}"),
                "app_writer",
                "prod",
                &["ledger"],
                AuditOutcome::Allowed,
            );
            let _ = trail.record_matching(&policy, &ev);
            extra += 1;
        }
    } else {
        // Hold process alive without releasing lock so parent kills with SIGKILL.
        writeln!(out, "READY_FOR_SIGKILL").expect("ready");
        out.flush().expect("flush");
        std::thread::sleep(std::time::Duration::from_secs(60));
    }
}

/// Row 30 verification gate: real `SIGKILL` (`kill -9`) after N answered
/// statements recovers exactly N records (and across consecutive SIGKILL
/// restarts, N1 + N2 records) with an unbroken SHA-256 hash chain and zero
/// leaked PII.
#[test]
fn real_sigkill_after_n_answered_statements_preserves_exact_n_records_and_unbroken_chain() {
    let dir = common_tmp::tempdir();
    let exe = std::env::current_exe().expect("test binary path");

    // Round 1: N = 120 answered statements across small 4 KiB rotating segments,
    // then real OS SIGKILL (Child::kill sends SIGKILL on Unix).
    let n1 = 120u64;
    let mut child1 = Command::new(&exe)
        .args(["--exact", "child_audit_writer_helper", "--nocapture"])
        .env("HELIOS_AUDIT_CHILD_DIR", dir.path())
        .env("HELIOS_AUDIT_CHILD_COUNT", n1.to_string())
        .env("HELIOS_AUDIT_CHILD_SEG_BYTES", "4096")
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .spawn()
        .expect("spawn child 1");

    let mut reader1 = BufReader::new(child1.stdout.take().unwrap());
    let mut acked1 = 0u64;
    let mut line = String::new();
    loop {
        line.clear();
        let read = reader1.read_line(&mut line).expect("read child stdout");
        assert!(read > 0, "child exited prematurely at ack {acked1}");
        let trimmed = line.trim();
        if let Some(seq_str) = trimmed.strip_prefix("OK ") {
            let seq: u64 = seq_str.parse().unwrap();
            acked1 += 1;
            assert_eq!(seq, acked1);
        } else if trimmed == "READY_FOR_SIGKILL" {
            break;
        }
    }
    assert_eq!(acked1, n1);

    // Real SIGKILL (kill -9) — no destructors, no flush, no lock release!
    child1.kill().expect("SIGKILL child 1");
    let status1 = child1.wait().expect("reap child 1");
    assert!(!status1.success(), "child 1 must die from SIGKILL");

    // Verify immediately after SIGKILL: exact N1 records, multiple rotated
    // segments, unbroken SHA-256 chain, zero leaked PII.
    let v1 = verify_audit_dir(dir.path()).expect("verify after SIGKILL 1");
    assert_eq!(v1.total_records, n1);
    assert_eq!(v1.head_seq, n1);
    assert!(
        v1.segments >= 2,
        "expected rotated segments, got {}",
        v1.segments
    );
    assert_eq!(v1.records[0].body.prev_hash, GENESIS_HASH);
    for rec in &v1.records {
        let text = rec.body.sql_text.as_deref().unwrap();
        assert!(
            !text.contains("secret-pii-"),
            "PII leaked into audit record: {text}"
        );
        assert!(text.contains("$?"), "expected masked literals in: {text}");
    }

    // Round 2: second process reopens the SIGKILL'd dir, continues chaining
    // for N2 = 130 statements, AND keeps writing mid-flight when hit by SIGKILL!
    let n2 = 130u64;
    let mut child2 = Command::new(&exe)
        .args(["--exact", "child_audit_writer_helper", "--nocapture"])
        .env("HELIOS_AUDIT_CHILD_DIR", dir.path())
        .env("HELIOS_AUDIT_CHILD_COUNT", n2.to_string())
        .env("HELIOS_AUDIT_CHILD_SEG_BYTES", "4096")
        .env("HELIOS_AUDIT_CHILD_SPIN_AFTER", "1")
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .spawn()
        .expect("spawn child 2");

    let mut reader2 = BufReader::new(child2.stdout.take().unwrap());
    let mut acked2 = 0u64;
    while acked2 < n2 {
        line.clear();
        let read = reader2.read_line(&mut line).expect("read child 2 stdout");
        assert!(read > 0, "child 2 exited early at ack {acked2}");
        if let Some(seq_str) = line.trim().strip_prefix("OK ") {
            let seq: u64 = seq_str.parse().unwrap();
            acked2 += 1;
            assert_eq!(seq, n1 + acked2);
        }
    }
    // Kill mid-flight while spinning on extra records after n1 + n2!
    child2.kill().expect("SIGKILL child 2");
    let _ = child2.wait().expect("reap child 2");

    // Reopen recovers any unacknowledged torn tail cleanly, preserving ALL
    // N1 + N2 answered statements and an unbroken SHA-256 chain.
    let (reopened, rec) = AuditTrail::open(dir.path(), 4096, AuditDurability::FsyncBeforeOk)
        .expect("reopen after SIGKILL 2");
    assert!(
        rec.records_verified >= n1 + n2,
        "lost acknowledged audit records: got {} < {}",
        rec.records_verified,
        n1 + n2
    );
    reopened.release();

    let v2 = verify_audit_dir(dir.path()).expect("verify after SIGKILL 2");
    assert_eq!(v2.total_records, rec.records_verified);
    assert_eq!(v2.head_seq, rec.head_seq);
    assert_eq!(v2.head_hash, rec.head_hash);
    for w in v2.records.windows(2) {
        assert_eq!(w[1].body.seq, w[0].body.seq + 1);
        assert_eq!(w[1].body.prev_hash, w[0].record_hash);
    }
}

/// Tampering with ANY byte in an audit segment, deleting/forging records, or
/// corrupting a non-tail segment is detected fail-closed by `verify_audit_dir`
/// and `AuditTrail::open`.
#[test]
fn detects_byte_tampering_chain_forgery_and_truncated_tail_recovery() {
    let dir = common_tmp::tempdir();
    let (trail, _) = AuditTrail::open(dir.path(), 64 * 1024, AuditDurability::FsyncAll).unwrap();
    for i in 1..=10u64 {
        let ev = sample_event(
            &format!("UPDATE accounts SET balance = {i} WHERE id = {i}"),
            "auditor",
            "bank",
            &["accounts"],
            AuditOutcome::Allowed,
        );
        trail
            .record_unconditional(&ev, RedactionMode::Full, None, None)
            .unwrap();
    }
    trail.release();

    let verified = verify_audit_dir(dir.path()).unwrap();
    assert_eq!(verified.total_records, 10);

    let seg_path = first_audit_segment(dir.path());
    let original = fs::read(&seg_path).unwrap();

    // 1. Append an incomplete torn record tail -> AuditTrail::open truncates it
    // cleanly while preserving all 10 committed records.
    {
        let mut f = OpenOptions::new().append(true).open(&seg_path).unwrap();
        f.write_all(b"HA01\x00\x00\x00\x40\x00\x00\x00\x00partial")
            .unwrap();
        f.sync_all().unwrap();
    }
    // Read-only verify fails closed on an unrepaired torn tail.
    assert!(matches!(
        verify_audit_dir(dir.path()),
        Err(AuditError::CorruptSegment { .. })
    ));
    // Opening the trail repairs the unacknowledged torn tail.
    let (repaired, rec) =
        AuditTrail::open(dir.path(), 64 * 1024, AuditDurability::FsyncBeforeOk).unwrap();
    assert_eq!(rec.records_verified, 10);
    assert!(rec.truncated_torn_bytes > 0);
    repaired.release();
    assert_eq!(verify_audit_dir(dir.path()).unwrap().total_records, 10);

    // 2. Flip a single byte inside record #3's payload -> CRC mismatch!
    {
        let mut tampered = original.clone();
        let pos = tampered.len() / 3;
        tampered[pos] ^= 0x01;
        fs::write(&seg_path, &tampered).unwrap();
    }
    assert!(matches!(
        verify_audit_dir(dir.path()),
        Err(AuditError::CorruptSegment { .. })
    ));
    assert!(
        AuditTrail::open(dir.path(), 64 * 1024, AuditDurability::FsyncBeforeOk).is_err(),
        "open must refuse tampered CRC records instead of truncating them"
    );

    // 3. Re-compute valid CRC-32 after tampering a field inside record #1
    // (attacker trying to bypass CRC) -> SHA-256 `record_hash` check catches it!
    {
        let mut f = OpenOptions::new()
            .write(true)
            .truncate(true)
            .open(&seg_path)
            .unwrap();
        let mut forged = verified.records[0].clone();
        forged.body.user = "evil_admin".to_string(); // body mutated without recomputing record_hash
        write_raw_frame(&mut f, &forged);
        f.sync_all().unwrap();
    }
    assert!(matches!(
        verify_audit_dir(dir.path()),
        Err(AuditError::TamperDetected { seq: 1, .. })
    ));

    // 4. Attacker recomputes record #1's record_hash AND CRC-32, leaving
    // record #2's prev_hash pointing to the original record #1 -> ChainBroken!
    {
        let mut f = OpenOptions::new()
            .write(true)
            .truncate(true)
            .open(&seg_path)
            .unwrap();
        let mut rec1 = verified.records[0].clone();
        rec1.body.user = "evil_admin".to_string();
        rec1.record_hash =
            heliosdb_proxy::journal_store::AuditRecord::hash_body(&rec1.body).unwrap();
        write_raw_frame(&mut f, &rec1);
        write_raw_frame(&mut f, &verified.records[1]);
        f.sync_all().unwrap();
    }
    assert!(matches!(
        verify_audit_dir(dir.path()),
        Err(AuditError::ChainBroken { seq: 2, .. })
    ));

    // 5. Attacker deletes record #2 from the middle -> SequenceGap!
    {
        let mut f = OpenOptions::new()
            .write(true)
            .truncate(true)
            .open(&seg_path)
            .unwrap();
        write_raw_frame(&mut f, &verified.records[0]);
        write_raw_frame(&mut f, &verified.records[2]);
        f.sync_all().unwrap();
    }
    assert!(matches!(
        verify_audit_dir(dir.path()),
        Err(AuditError::SequenceGap {
            expected_seq: 2,
            found_seq: 3,
            ..
        })
    ));

    // Restore original and verify clean again.
    let mut f = OpenOptions::new()
        .write(true)
        .truncate(true)
        .open(&seg_path)
        .unwrap();
    f.seek(SeekFrom::Start(0)).unwrap();
    f.write_all(&original).unwrap();
    f.sync_all().unwrap();
    assert_eq!(verify_audit_dir(dir.path()).unwrap().total_records, 10);
}

#[test]
fn audit_policy_filtering_pii_redaction_and_exclusive_lock() {
    let dir = common_tmp::tempdir();
    let (trail, _) =
        AuditTrail::open(dir.path(), 64 * 1024, AuditDurability::FsyncBeforeOk).unwrap();

    // Exclusive per-run owner lock blocks a concurrent second writer fail-closed.
    assert!(matches!(
        AuditTrail::open(dir.path(), 64 * 1024, AuditDurability::FsyncBeforeOk),
        Err(AuditError::LockHeld(_))
    ));

    let policy = AuditPolicy {
        enabled: true,
        dir: dir.path().to_path_buf(),
        default_redaction: RedactionMode::LiteralsMasked,
        redaction_pepper: Some("audit-pii-hmac-pepper".to_string()),
        include_reads: false,
        include_writes: true,
        include_ddl: true,
        include_dcl: true,
        include_denied: true,
        rules: vec![AuditRule {
            name: "pii-hashed-only".to_string(),
            enabled: true,
            tables: vec!["patients".to_string()],
            kinds: vec![AuditStatementKind::Select, AuditStatementKind::Insert],
            redaction: Some(RedactionMode::HashedOnly),
            ..Default::default()
        }],
        ..Default::default()
    };

    // Normal SELECT on non-PII table is skipped (include_reads = false).
    let read_ev = sample_event(
        "SELECT id FROM catalog WHERE id = 7",
        "bob",
        "app",
        &["catalog"],
        AuditOutcome::Allowed,
    );
    assert!(trail.record_matching(&policy, &read_ev).unwrap().is_none());

    // Denied SELECT IS audited (include_denied = true) with literals masked.
    let denied_ev = sample_event(
        "SELECT ssn FROM secrets WHERE email = 'alice@corp.example' -- ssn 123-45-6789",
        "bob",
        "app",
        &["secrets"],
        AuditOutcome::Denied {
            reason: "blocked by policy".to_string(),
        },
    );
    let r1 = trail.record_matching(&policy, &denied_ev).unwrap().unwrap();
    assert_eq!(r1.seq, 1);

    // SELECT on `patients` matches override rule `pii-hashed-only` (HashedOnly).
    let pii_ev = sample_event(
        "SELECT * FROM patients WHERE ssn = '999-00-1111' AND note = $$confidential$$",
        "dr_house",
        "clinic",
        &["patients"],
        AuditOutcome::Allowed,
    );
    let r2 = trail.record_matching(&policy, &pii_ev).unwrap().unwrap();
    assert_eq!(r2.seq, 2);

    trail.release();

    let report = verify_audit_dir(dir.path()).unwrap();
    assert_eq!(report.total_records, 2);

    let rec1_sql = report.records[0].body.sql_text.as_deref().unwrap();
    assert!(!rec1_sql.contains("alice@corp.example"));
    assert!(!rec1_sql.contains("123-45-6789"));
    assert!(rec1_sql.contains("SELECT ssn FROM secrets WHERE email = $?"));

    assert_eq!(
        report.records[1].body.policy_rule.as_deref(),
        Some("pii-hashed-only")
    );
    assert_eq!(report.records[1].body.sql_text, None);
    assert_ne!(report.records[1].body.sql_digest, [0u8; 32]);

    // Check redact_sql preserves identifiers and `$1` placeholders while
    // scrubbing E-strings, dollar quotes, comments, and numbers.
    let masked = redact_sql(
        r#"INSERT INTO "users_2" (col1, bio) VALUES ($1, E'O\'Brien', $$secret 42$$, 98765.43) /* drop me */"#,
        RedactionMode::LiteralsMasked,
    )
    .unwrap();
    assert!(masked.contains(r#""users_2""#), "{masked}");
    assert!(masked.contains("col1"), "{masked}");
    assert!(masked.contains("$1"), "{masked}");
    assert!(!masked.contains("Brien"), "{masked}");
    assert!(!masked.contains("secret"), "{masked}");
    assert!(!masked.contains("98765"), "{masked}");
    assert!(!masked.contains("drop me"), "{masked}");
}

fn first_audit_segment(dir: &Path) -> std::path::PathBuf {
    let mut files: Vec<_> = fs::read_dir(dir)
        .unwrap()
        .flatten()
        .map(|e| e.path())
        .filter(|p| {
            p.file_name()
                .and_then(|n| n.to_str())
                .is_some_and(|n| n.starts_with("audit-") && n.ends_with(".log"))
        })
        .collect();
    files.sort();
    files.into_iter().next().expect("audit segment present")
}

fn write_raw_frame(f: &mut fs::File, record: &heliosdb_proxy::journal_store::AuditRecord) {
    let payload = postcard::to_stdvec(record).unwrap();
    let crc = test_crc32(&payload);
    f.write_all(b"HA01").unwrap();
    f.write_all(&(payload.len() as u32).to_be_bytes()).unwrap();
    f.write_all(&crc.to_be_bytes()).unwrap();
    f.write_all(&payload).unwrap();
}

fn test_crc32(data: &[u8]) -> u32 {
    let mut crc = 0xFFFF_FFFFu32;
    for &b in data {
        crc ^= b as u32;
        for _ in 0..8 {
            crc = if crc & 1 != 0 {
                0xEDB8_8320 ^ (crc >> 1)
            } else {
                crc >> 1
            };
        }
    }
    !crc
}
