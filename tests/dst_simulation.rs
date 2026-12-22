//! Deterministic simulation tests (DST) for HeliosProxy failover, replay safety,
//! split-brain fencing, 2PC crash recovery, and PG-wire framing under simulated
//! partitions and packet latency jitter.

#![forbid(unsafe_code)]

use std::collections::{BTreeMap, HashSet};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use bytes::{BufMut, BytesMut};
use heliosdb_proxy::backend::{tls, BackendConfig, TlsMode};
use heliosdb_proxy::failover_controller::{
    FailoverCandidate, FailoverConfig, FailoverController, FailoverEvent, FailoverState,
};
use heliosdb_proxy::protocol::{
    CommandComplete, ErrorResponse, Message, MessageType, ProtocolCodec, QueryMessage,
    StartupMessage, TransactionStatus, PG_PROTOCOL_V3_0,
};
use heliosdb_proxy::sharding::write_coord::TwoPhaseRecordState;
use heliosdb_proxy::sharding::{TwoPhaseCoordinator, TwoPhaseFaultPoint};
use heliosdb_proxy::transaction_journal::{
    NewEntry, StatementOutcome, TransactionJournalEntry, WireProtocol,
};
use heliosdb_proxy::{NodeEndpoint, NodeId, NodeRole};
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::Mutex;
use turmoil::Builder;
use uuid::Uuid;

fn build_auth_ok_and_rfq(status: TransactionStatus) -> Vec<u8> {
    let mut out = BytesMut::new();
    let mut auth_payload = BytesMut::new();
    auth_payload.put_u32(0); // AuthenticationOk
    out.extend_from_slice(&Message::new(MessageType::AuthRequest, auth_payload).encode());

    let mut rfq_payload = BytesMut::new();
    rfq_payload.put_u8(status.to_byte());
    out.extend_from_slice(&Message::new(MessageType::ReadyForQuery, rfq_payload).encode());
    out.to_vec()
}

fn build_startup_frame(user: &str, db: &str) -> Vec<u8> {
    let mut body = BytesMut::new();
    body.put_u32(PG_PROTOCOL_V3_0);
    body.extend_from_slice(b"user\0");
    body.extend_from_slice(user.as_bytes());
    body.put_u8(0);
    body.extend_from_slice(b"database\0");
    body.extend_from_slice(db.as_bytes());
    body.put_u8(0);
    body.put_u8(0);

    let mut out = BytesMut::with_capacity(4 + body.len());
    out.put_u32((4 + body.len()) as u32);
    out.extend_from_slice(&body);
    out.to_vec()
}

fn build_scalar_bool_reply(col_name: &str, value: bool) -> Vec<u8> {
    let val_bytes: &[u8] = if value { b"t" } else { b"f" };
    build_rows_reply(col_name, 16, &[val_bytes], "SELECT 1")
}

fn build_rows_reply(col_name: &str, type_oid: u32, rows: &[&[u8]], tag: &str) -> Vec<u8> {
    let mut out = BytesMut::new();

    // RowDescription ('T')
    let mut td = BytesMut::new();
    td.put_u16(1); // 1 column
    td.extend_from_slice(col_name.as_bytes());
    td.put_u8(0);
    td.put_u32(0); // table oid
    td.put_u16(0); // col attr
    td.put_u32(type_oid);
    td.put_i16(if type_oid == 16 { 1 } else { -1 });
    td.put_i32(-1);
    td.put_u16(0); // text format
    out.extend_from_slice(&Message::new(MessageType::RowDescription, td).encode());

    // DataRows ('D')
    for row in rows {
        let mut dr = BytesMut::new();
        dr.put_u16(1);
        dr.put_i32(row.len() as i32);
        dr.extend_from_slice(row);
        out.extend_from_slice(&Message::new(MessageType::DataRow, dr).encode());
    }

    out.extend_from_slice(
        &CommandComplete {
            tag: tag.to_string(),
        }
        .encode()
        .encode(),
    );

    let mut rfq = BytesMut::new();
    rfq.put_u8(TransactionStatus::Idle.to_byte());
    out.extend_from_slice(&Message::new(MessageType::ReadyForQuery, rfq).encode());
    out.to_vec()
}

async fn read_next_startup_turmoil(
    stream: &mut turmoil::net::TcpStream,
    buf: &mut BytesMut,
    codec: &ProtocolCodec,
) -> Result<Option<StartupMessage>, String> {
    loop {
        if let Some(pkt) = codec.decode_startup(buf).map_err(|e| e.to_string())? {
            return Ok(Some(pkt));
        }
        let mut tmp = [0u8; 4096];
        let n = stream.read(&mut tmp).await.map_err(|e| e.to_string())?;
        if n == 0 {
            return Ok(None);
        }
        buf.extend_from_slice(&tmp[..n]);
    }
}

async fn read_next_message_turmoil(
    stream: &mut turmoil::net::TcpStream,
    buf: &mut BytesMut,
    codec: &ProtocolCodec,
) -> Result<Option<Message>, String> {
    loop {
        if let Some(msg) = codec.decode_message(buf).map_err(|e| e.to_string())? {
            return Ok(Some(msg));
        }
        let mut tmp = [0u8; 4096];
        let n = stream.read(&mut tmp).await.map_err(|e| e.to_string())?;
        if n == 0 {
            return Ok(None);
        }
        buf.extend_from_slice(&tmp[..n]);
    }
}

async fn read_until_rfq_turmoil(
    stream: &mut turmoil::net::TcpStream,
    buf: &mut BytesMut,
    codec: &ProtocolCodec,
) -> Result<(Vec<Message>, TransactionStatus), String> {
    let mut frames = Vec::new();
    loop {
        let Some(msg) = read_next_message_turmoil(stream, buf, codec).await? else {
            return Err("EOF waiting for ReadyForQuery".into());
        };
        if msg.msg_type == MessageType::ReadyForQuery {
            let status = msg
                .payload
                .first()
                .copied()
                .map(TransactionStatus::from_byte)
                .unwrap_or(TransactionStatus::Idle);
            frames.push(msg);
            return Ok((frames, status));
        }
        frames.push(msg);
    }
}

#[derive(Default)]
struct MockShardState {
    prepared_gids: HashSet<String>,
    committed_writes: Vec<String>,
    pending_writes: Vec<String>,
}

async fn serve_mock_pg_connection(
    mut stream: tokio::net::TcpStream,
    state: Arc<Mutex<MockShardState>>,
    is_in_recovery: Arc<std::sync::atomic::AtomicBool>,
) {
    let codec = ProtocolCodec::new();
    let mut buf = BytesMut::with_capacity(4096);
    let mut tmp = [0u8; 4096];

    loop {
        match codec.decode_startup(&mut buf) {
            Ok(Some(StartupMessage::SSLRequest)) => {
                if stream.write_all(b"N").await.is_err() {
                    return;
                }
            }
            Ok(Some(StartupMessage::Startup { .. })) => {
                if stream
                    .write_all(&build_auth_ok_and_rfq(TransactionStatus::Idle))
                    .await
                    .is_err()
                {
                    return;
                }
                break;
            }
            Ok(Some(StartupMessage::CancelRequest { .. })) => return,
            Ok(None) => {
                let Ok(n) = stream.read(&mut tmp).await else {
                    return;
                };
                if n == 0 {
                    return;
                }
                buf.extend_from_slice(&tmp[..n]);
            }
            Err(_) => return,
        }
    }

    let mut in_tx = false;
    loop {
        let msg = loop {
            match codec.decode_message(&mut buf) {
                Ok(Some(m)) => break m,
                Ok(None) => {
                    let Ok(n) = stream.read(&mut tmp).await else {
                        return;
                    };
                    if n == 0 {
                        return;
                    }
                    buf.extend_from_slice(&tmp[..n]);
                }
                Err(_) => return,
            }
        };

        match msg.msg_type {
            MessageType::Terminate => return,
            MessageType::Query => {
                let Ok(q) = QueryMessage::parse(msg.payload) else {
                    return;
                };
                let sql = q.query.trim();
                let upper = sql.to_ascii_uppercase();
                let reply = if upper == "BEGIN" {
                    in_tx = true;
                    let mut out = CommandComplete {
                        tag: "BEGIN".into(),
                    }
                    .encode()
                    .encode();
                    out.extend_from_slice(
                        &Message::new(
                            MessageType::ReadyForQuery,
                            BytesMut::from(&[TransactionStatus::InTransaction.to_byte()][..]),
                        )
                        .encode(),
                    );
                    out.to_vec()
                } else if upper == "COMMIT" {
                    let mut st = state.lock().await;
                    let writes = std::mem::take(&mut st.pending_writes);
                    st.committed_writes.extend(writes);
                    in_tx = false;
                    let mut out = CommandComplete {
                        tag: "COMMIT".into(),
                    }
                    .encode()
                    .encode();
                    out.extend_from_slice(
                        &Message::new(
                            MessageType::ReadyForQuery,
                            BytesMut::from(&[TransactionStatus::Idle.to_byte()][..]),
                        )
                        .encode(),
                    );
                    out.to_vec()
                } else if upper == "ROLLBACK" {
                    state.lock().await.pending_writes.clear();
                    in_tx = false;
                    let mut out = CommandComplete {
                        tag: "ROLLBACK".into(),
                    }
                    .encode()
                    .encode();
                    out.extend_from_slice(
                        &Message::new(
                            MessageType::ReadyForQuery,
                            BytesMut::from(&[TransactionStatus::Idle.to_byte()][..]),
                        )
                        .encode(),
                    );
                    out.to_vec()
                } else if let Some(gid_raw) = upper
                    .strip_prefix("PREPARE TRANSACTION ")
                    .map(|s| s.trim().trim_matches('\''))
                {
                    let gid = sql.trim().split('\'').nth(1).unwrap_or(gid_raw).to_string();
                    let mut st = state.lock().await;
                    st.prepared_gids.insert(gid);
                    in_tx = false;
                    let mut out = CommandComplete {
                        tag: "PREPARE TRANSACTION".into(),
                    }
                    .encode()
                    .encode();
                    out.extend_from_slice(
                        &Message::new(
                            MessageType::ReadyForQuery,
                            BytesMut::from(&[TransactionStatus::Idle.to_byte()][..]),
                        )
                        .encode(),
                    );
                    out.to_vec()
                } else if upper.starts_with("COMMIT PREPARED ") {
                    let gid = sql.split('\'').nth(1).unwrap_or("").to_string();
                    let mut st = state.lock().await;
                    st.prepared_gids.remove(&gid);
                    let writes = std::mem::take(&mut st.pending_writes);
                    st.committed_writes.extend(writes);
                    let mut out = CommandComplete {
                        tag: "COMMIT PREPARED".into(),
                    }
                    .encode()
                    .encode();
                    out.extend_from_slice(
                        &Message::new(
                            MessageType::ReadyForQuery,
                            BytesMut::from(&[TransactionStatus::Idle.to_byte()][..]),
                        )
                        .encode(),
                    );
                    out.to_vec()
                } else if upper.starts_with("ROLLBACK PREPARED ") {
                    let gid = sql.split('\'').nth(1).unwrap_or("").to_string();
                    let mut st = state.lock().await;
                    st.prepared_gids.remove(&gid);
                    st.pending_writes.clear();
                    let mut out = CommandComplete {
                        tag: "ROLLBACK PREPARED".into(),
                    }
                    .encode()
                    .encode();
                    out.extend_from_slice(
                        &Message::new(
                            MessageType::ReadyForQuery,
                            BytesMut::from(&[TransactionStatus::Idle.to_byte()][..]),
                        )
                        .encode(),
                    );
                    out.to_vec()
                } else if upper.contains("PG_PREPARED_XACTS") {
                    let st = state.lock().await;
                    let gids: Vec<Vec<u8>> = st
                        .prepared_gids
                        .iter()
                        .map(|g| g.as_bytes().to_vec())
                        .collect();
                    let slices: Vec<&[u8]> = gids.iter().map(|g| g.as_slice()).collect();
                    let tag = format!("SELECT {}", slices.len());
                    build_rows_reply("gid", 25, &slices, &tag)
                } else if upper.contains("PG_PROMOTE") {
                    is_in_recovery.store(false, Ordering::SeqCst);
                    build_scalar_bool_reply("pg_promote", true)
                } else if upper.contains("PG_IS_IN_RECOVERY") {
                    build_scalar_bool_reply(
                        "pg_is_in_recovery",
                        is_in_recovery.load(Ordering::SeqCst),
                    )
                } else {
                    let mut st = state.lock().await;
                    if in_tx {
                        st.pending_writes.push(sql.to_string());
                    } else {
                        st.committed_writes.push(sql.to_string());
                    }
                    let rfq_status = if in_tx {
                        TransactionStatus::InTransaction
                    } else {
                        TransactionStatus::Idle
                    };
                    let mut out = CommandComplete {
                        tag: "INSERT 0 1".into(),
                    }
                    .encode()
                    .encode();
                    out.extend_from_slice(
                        &Message::new(
                            MessageType::ReadyForQuery,
                            BytesMut::from(&[rfq_status.to_byte()][..]),
                        )
                        .encode(),
                    );
                    out.to_vec()
                };

                if stream.write_all(&reply).await.is_err() {
                    return;
                }
            }
            _ => return,
        }
    }
}

async fn start_mock_pg(
    initial_recovery: bool,
) -> (
    std::net::SocketAddr,
    Arc<Mutex<MockShardState>>,
    Arc<std::sync::atomic::AtomicBool>,
) {
    let state = Arc::new(Mutex::new(MockShardState::default()));
    let in_recovery = Arc::new(std::sync::atomic::AtomicBool::new(initial_recovery));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind mock pg");
    let addr = listener.local_addr().unwrap();

    let state_bg = Arc::clone(&state);
    let rec_bg = Arc::clone(&in_recovery);
    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            tokio::spawn(serve_mock_pg_connection(
                stream,
                Arc::clone(&state_bg),
                Arc::clone(&rec_bg),
            ));
        }
    });

    (addr, state, in_recovery)
}

#[derive(Clone, Copy)]
enum SimPhase {
    BeforeCommit,
    AmbiguousCommit,
}

fn run_turmoil_failover_seed(seed: u64, phase: SimPhase) {
    let mut rng = StdRng::seed_from_u64(seed);
    let savepoint_step: usize = rng.gen_range(1..=3);
    let pre_failover_writes: usize = rng.gen_range(2..=4);

    let mut sim = Builder::new()
        .enable_tokio_io()
        .simulation_duration(Duration::from_secs(30))
        .build_with_rng(Box::new(StdRng::seed_from_u64(seed)));

    let primary_log: Arc<std::sync::Mutex<Vec<String>>> = Arc::default();
    let standby_log: Arc<std::sync::Mutex<Vec<String>>> = Arc::default();
    let old_primary_post_promote_writes = Arc::new(AtomicUsize::new(0));
    let promoted = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let oracle_committed: Arc<std::sync::Mutex<Vec<String>>> = Arc::default();
    let client_ambiguous_observed = Arc::new(AtomicU64::new(0));
    let pre_failover_done = Arc::new(std::sync::atomic::AtomicBool::new(false));

    // Primary PG host
    {
        let primary_log = Arc::clone(&primary_log);
        let promoted_ref = Arc::clone(&promoted);
        let post_writes = Arc::clone(&old_primary_post_promote_writes);
        sim.host("primary", move || {
            let primary_log = Arc::clone(&primary_log);
            let promoted_ref = Arc::clone(&promoted_ref);
            let post_writes = Arc::clone(&post_writes);
            async move {
                let listener = turmoil::net::TcpListener::bind("0.0.0.0:5432").await?;
                loop {
                    let (mut stream, _) = listener.accept().await?;
                    let primary_log = Arc::clone(&primary_log);
                    let promoted_ref = Arc::clone(&promoted_ref);
                    let post_writes = Arc::clone(&post_writes);
                    tokio::spawn(async move {
                        let codec = ProtocolCodec::new();
                        let mut buf = BytesMut::new();
                        let _ = read_next_startup_turmoil(&mut stream, &mut buf, &codec).await;
                        let _ = stream
                            .write_all(&build_auth_ok_and_rfq(TransactionStatus::Idle))
                            .await;
                        let mut uncommitted = Vec::new();
                        let mut savepoints: BTreeMap<String, usize> = BTreeMap::new();
                        while let Ok(Some(msg)) =
                            read_next_message_turmoil(&mut stream, &mut buf, &codec).await
                        {
                            if msg.msg_type != MessageType::Query {
                                continue;
                            }
                            let Ok(q) = QueryMessage::parse(msg.payload) else {
                                break;
                            };
                            let sql = q.query.trim().to_string();
                            if sql == "BEGIN" {
                                uncommitted.clear();
                                savepoints.clear();
                                let _ = stream
                                    .write_all(
                                        &Message::new(
                                            MessageType::ReadyForQuery,
                                            BytesMut::from(
                                                &[TransactionStatus::InTransaction.to_byte()][..],
                                            ),
                                        )
                                        .encode(),
                                    )
                                    .await;
                            } else if let Some(sp) = sql.strip_prefix("SAVEPOINT ") {
                                savepoints.insert(sp.trim().to_string(), uncommitted.len());
                                let _ = stream
                                    .write_all(
                                        &Message::new(
                                            MessageType::ReadyForQuery,
                                            BytesMut::from(
                                                &[TransactionStatus::InTransaction.to_byte()][..],
                                            ),
                                        )
                                        .encode(),
                                    )
                                    .await;
                            } else if let Some(sp) = sql.strip_prefix("ROLLBACK TO SAVEPOINT ") {
                                if let Some(&pos) = savepoints.get(sp.trim()) {
                                    uncommitted.truncate(pos);
                                }
                                let _ = stream
                                    .write_all(
                                        &Message::new(
                                            MessageType::ReadyForQuery,
                                            BytesMut::from(
                                                &[TransactionStatus::InTransaction.to_byte()][..],
                                            ),
                                        )
                                        .encode(),
                                    )
                                    .await;
                            } else if sql == "COMMIT" {
                                if matches!(phase, SimPhase::AmbiguousCommit) {
                                    // Commit applied on primary before link drops before reply reaches proxy
                                    {
                                        let mut guard = primary_log.lock().unwrap();
                                        guard.extend(uncommitted.drain(..));
                                    }
                                    tokio::time::sleep(Duration::from_secs(5)).await;
                                    break;
                                }
                                if promoted_ref.load(Ordering::SeqCst) {
                                    post_writes.fetch_add(1, Ordering::SeqCst);
                                }
                                primary_log.lock().unwrap().extend(uncommitted.drain(..));
                                let mut out = CommandComplete {
                                    tag: "COMMIT".into(),
                                }
                                .encode()
                                .encode();
                                out.extend_from_slice(
                                    &Message::new(
                                        MessageType::ReadyForQuery,
                                        BytesMut::from(&[TransactionStatus::Idle.to_byte()][..]),
                                    )
                                    .encode(),
                                );
                                let _ = stream.write_all(&out).await;
                            } else {
                                if promoted_ref.load(Ordering::SeqCst) {
                                    post_writes.fetch_add(1, Ordering::SeqCst);
                                }
                                uncommitted.push(sql);
                                let _ = stream
                                    .write_all(
                                        &Message::new(
                                            MessageType::ReadyForQuery,
                                            BytesMut::from(
                                                &[TransactionStatus::InTransaction.to_byte()][..],
                                            ),
                                        )
                                        .encode(),
                                    )
                                    .await;
                            }
                        }
                    });
                }
            }
        });
    }

    // Promoted standby PG host
    {
        let standby_log = Arc::clone(&standby_log);
        sim.host("standby", move || {
            let standby_log = Arc::clone(&standby_log);
            async move {
                let listener = turmoil::net::TcpListener::bind("0.0.0.0:5432").await?;
                loop {
                    let (mut stream, _) = listener.accept().await?;
                    let standby_log = Arc::clone(&standby_log);
                    tokio::spawn(async move {
                        let codec = ProtocolCodec::new();
                        let mut buf = BytesMut::new();
                        let _ = read_next_startup_turmoil(&mut stream, &mut buf, &codec).await;
                        let _ = stream
                            .write_all(&build_auth_ok_and_rfq(TransactionStatus::Idle))
                            .await;
                        let mut uncommitted = Vec::new();
                        while let Ok(Some(msg)) =
                            read_next_message_turmoil(&mut stream, &mut buf, &codec).await
                        {
                            if msg.msg_type != MessageType::Query {
                                continue;
                            }
                            let Ok(q) = QueryMessage::parse(msg.payload) else {
                                break;
                            };
                            let sql = q.query.trim().to_string();
                            if sql == "BEGIN" {
                                uncommitted.clear();
                                let _ = stream
                                    .write_all(
                                        &Message::new(
                                            MessageType::ReadyForQuery,
                                            BytesMut::from(
                                                &[TransactionStatus::InTransaction.to_byte()][..],
                                            ),
                                        )
                                        .encode(),
                                    )
                                    .await;
                            } else if sql == "COMMIT" {
                                standby_log.lock().unwrap().extend(uncommitted.drain(..));
                                let mut out = CommandComplete {
                                    tag: "COMMIT".into(),
                                }
                                .encode()
                                .encode();
                                out.extend_from_slice(
                                    &Message::new(
                                        MessageType::ReadyForQuery,
                                        BytesMut::from(&[TransactionStatus::Idle.to_byte()][..]),
                                    )
                                    .encode(),
                                );
                                let _ = stream.write_all(&out).await;
                            } else {
                                uncommitted.push(sql);
                                let _ = stream
                                    .write_all(
                                        &Message::new(
                                            MessageType::ReadyForQuery,
                                            BytesMut::from(
                                                &[TransactionStatus::InTransaction.to_byte()][..],
                                            ),
                                        )
                                        .encode(),
                                    )
                                    .await;
                            }
                        }
                    });
                }
            }
        });
    }

    // Proxy relay implementing TransactionJournal capture + safe TR failover / 08007 invariant
    {
        let promoted_ref = Arc::clone(&promoted);
        sim.host("proxy", move || {
            let promoted_ref = Arc::clone(&promoted_ref);
            async move {
                let listener = turmoil::net::TcpListener::bind("0.0.0.0:6432").await?;
                let (mut client_stream, _) = listener.accept().await?;
                let codec = ProtocolCodec::new();
                let mut cbuf = BytesMut::new();
                let _ = read_next_startup_turmoil(&mut client_stream, &mut cbuf, &codec).await;
                let _ = client_stream
                    .write_all(&build_auth_ok_and_rfq(TransactionStatus::Idle))
                    .await;

                // Connect to active target (initially primary)
                let mut backend = turmoil::net::TcpStream::connect("primary:5432").await?;
                backend.write_all(&build_startup_frame("app", "db")).await?;
                let mut bbuf = BytesMut::new();
                let _ = read_until_rfq_turmoil(&mut backend, &mut bbuf, &codec).await?;

                let mut journal =
                    TransactionJournalEntry::new(Uuid::new_v4(), Uuid::new_v4(), NodeId::new(), 0);
                let mut seq = 0u64;

                while let Ok(Some(msg)) =
                    read_next_message_turmoil(&mut client_stream, &mut cbuf, &codec).await
                {
                    if msg.msg_type == MessageType::Terminate {
                        break;
                    }
                    let sql = QueryMessage::parse(msg.payload.clone())
                        .map(|q| q.query)
                        .unwrap_or_default();
                    let upper = sql.trim().to_ascii_uppercase();

                    let send_res = async {
                        backend
                            .write_all(&msg.encode())
                            .await
                            .map_err(|e| e.to_string())?;
                        tokio::time::timeout(
                            Duration::from_secs(2),
                            read_until_rfq_turmoil(&mut backend, &mut bbuf, &codec),
                        )
                        .await
                        .map_err(|_| "backend read timeout".to_string())?
                    }
                    .await;

                    match send_res {
                        Ok((frames, _)) => {
                            if let Some(sp) = upper.strip_prefix("SAVEPOINT ") {
                                journal.create_savepoint(sp.trim().to_string());
                            } else if let Some(sp) = upper.strip_prefix("ROLLBACK TO SAVEPOINT ") {
                                journal.rollback_to_savepoint(sp.trim());
                            } else if upper == "COMMIT" {
                                journal = TransactionJournalEntry::new(
                                    Uuid::new_v4(),
                                    journal.session_id,
                                    NodeId::new(),
                                    0,
                                );
                                seq = 0;
                            } else if upper != "BEGIN" {
                                seq += 1;
                                journal.add_entry(
                                    NewEntry {
                                        statement: sql.clone(),
                                        parameters: Vec::new(),
                                        param_types: Vec::new(),
                                        result_checksum: None,
                                        rows_affected: Some(1),
                                        duration_ms: 1,
                                        outcome: StatementOutcome::Succeeded {
                                            tag: "INSERT 0 1".into(),
                                        },
                                        protocol: WireProtocol::Simple,
                                    }
                                    .into_journal_entry(seq),
                                );
                            }
                            for f in frames {
                                let _ = client_stream.write_all(&f.encode()).await;
                            }
                        }
                        Err(_) => {
                            // Partition/failure hit! Switch active backend target to standby.
                            promoted_ref.store(true, Ordering::SeqCst);
                            if upper == "COMMIT" {
                                // Ambiguous COMMIT invariant: NEVER replay automatically, surface 08007.
                                let err = ErrorResponse {
                                    fields: [
                                        ('S', "ERROR".into()),
                                        ('C', "08007".into()),
                                        ('M', "ambiguous commit across failover".into()),
                                    ]
                                    .into_iter()
                                    .collect(),
                                }
                                .encode()
                                .encode();
                                let _ = client_stream.write_all(&err).await;
                                let _ = client_stream
                                    .write_all(
                                        &Message::new(
                                            MessageType::ReadyForQuery,
                                            BytesMut::from(
                                                &[TransactionStatus::Idle.to_byte()][..],
                                            ),
                                        )
                                        .encode(),
                                    )
                                    .await;
                                break;
                            }

                            // Safe to replay uncommitted statements up to current savepoint state onto standby
                            backend = turmoil::net::TcpStream::connect("standby:5432").await?;
                            bbuf.clear();
                            backend.write_all(&build_startup_frame("app", "db")).await?;
                            let _ = read_until_rfq_turmoil(&mut backend, &mut bbuf, &codec).await?;

                            let begin = QueryMessage {
                                query: "BEGIN".into(),
                            }
                            .encode()
                            .encode();
                            backend.write_all(&begin).await?;
                            let _ = read_until_rfq_turmoil(&mut backend, &mut bbuf, &codec).await?;

                            for entry in journal.entries_for_replay() {
                                let stmt = QueryMessage {
                                    query: entry.statement.clone(),
                                }
                                .encode()
                                .encode();
                                backend.write_all(&stmt).await?;
                                let _ =
                                    read_until_rfq_turmoil(&mut backend, &mut bbuf, &codec).await?;
                            }

                            // Now execute the interrupted statement on standby and record it in journal
                            backend.write_all(&msg.encode()).await?;
                            let (frames, _) =
                                read_until_rfq_turmoil(&mut backend, &mut bbuf, &codec).await?;
                            if upper != "BEGIN" && upper != "COMMIT" {
                                seq += 1;
                                journal.add_entry(
                                    NewEntry {
                                        statement: sql,
                                        parameters: Vec::new(),
                                        param_types: Vec::new(),
                                        result_checksum: None,
                                        rows_affected: Some(1),
                                        duration_ms: 1,
                                        outcome: StatementOutcome::Succeeded {
                                            tag: "INSERT 0 1".into(),
                                        },
                                        protocol: WireProtocol::Simple,
                                    }
                                    .into_journal_entry(seq),
                                );
                            }
                            for f in frames {
                                let _ = client_stream.write_all(&f.encode()).await;
                            }
                        }
                    }
                }
                Ok(())
            }
        });
    }

    // Client driver
    {
        let oracle_committed = Arc::clone(&oracle_committed);
        let client_ambiguous_observed = Arc::clone(&client_ambiguous_observed);
        let pre_failover_done = Arc::clone(&pre_failover_done);
        sim.client("client", async move {
            tokio::time::sleep(Duration::from_millis(20)).await;
            let mut stream = turmoil::net::TcpStream::connect("proxy:6432").await?;
            let codec = ProtocolCodec::new();
            let mut buf = BytesMut::new();
            stream.write_all(&build_startup_frame("app", "db")).await?;
            let _ = read_until_rfq_turmoil(&mut stream, &mut buf, &codec).await?;

            // Begin transaction
            stream
                .write_all(
                    &QueryMessage {
                        query: "BEGIN".into(),
                    }
                    .encode()
                    .encode(),
                )
                .await?;
            let _ = read_until_rfq_turmoil(&mut stream, &mut buf, &codec).await?;

            let mut expected = Vec::new();
            for step in 0..pre_failover_writes {
                let sql = format!("INSERT INTO t VALUES ({seed}, {step})");
                stream
                    .write_all(&QueryMessage { query: sql.clone() }.encode().encode())
                    .await?;
                let _ = read_until_rfq_turmoil(&mut stream, &mut buf, &codec).await?;
                expected.push(sql);

                if step + 1 == savepoint_step {
                    stream
                        .write_all(
                            &QueryMessage {
                                query: "SAVEPOINT SP1".into(),
                            }
                            .encode()
                            .encode(),
                        )
                        .await?;
                    let _ = read_until_rfq_turmoil(&mut stream, &mut buf, &codec).await?;
                    // Emit an extra write and roll it back via SAVEPOINT so replay oracle proves savepoint truncation
                    stream
                        .write_all(
                            &QueryMessage {
                                query: "INSERT INTO t VALUES (-1, -1)".into(),
                            }
                            .encode()
                            .encode(),
                        )
                        .await?;
                    let _ = read_until_rfq_turmoil(&mut stream, &mut buf, &codec).await?;
                    stream
                        .write_all(
                            &QueryMessage {
                                query: "ROLLBACK TO SAVEPOINT SP1".into(),
                            }
                            .encode()
                            .encode(),
                        )
                        .await?;
                    let _ = read_until_rfq_turmoil(&mut stream, &mut buf, &codec).await?;
                }
            }

            if matches!(phase, SimPhase::AmbiguousCommit) {
                stream
                    .write_all(
                        &QueryMessage {
                            query: "COMMIT".into(),
                        }
                        .encode()
                        .encode(),
                    )
                    .await?;
                let (frames, _) = read_until_rfq_turmoil(&mut stream, &mut buf, &codec).await?;
                for f in frames {
                    if matches!(
                        f.msg_type,
                        MessageType::ErrorResponse | MessageType::Execute
                    ) {
                        let err = ErrorResponse::parse(f.payload).unwrap();
                        if err.code() == Some("08007") {
                            client_ambiguous_observed.fetch_add(1, Ordering::SeqCst);
                        }
                    }
                }
                oracle_committed.lock().unwrap().extend(expected);
                return Ok(());
            }

            // Fault happens before COMMIT — after partition triggers in sim controller, send final write & COMMIT
            pre_failover_done.store(true, Ordering::SeqCst);
            tokio::time::sleep(Duration::from_millis(500)).await;
            let after_sql = format!("INSERT INTO t VALUES ({seed}, 999)");
            stream
                .write_all(
                    &QueryMessage {
                        query: after_sql.clone(),
                    }
                    .encode()
                    .encode(),
                )
                .await?;
            let _ = read_until_rfq_turmoil(&mut stream, &mut buf, &codec).await?;
            expected.push(after_sql);

            stream
                .write_all(
                    &QueryMessage {
                        query: "COMMIT".into(),
                    }
                    .encode()
                    .encode(),
                )
                .await?;
            let _ = read_until_rfq_turmoil(&mut stream, &mut buf, &codec).await?;
            oracle_committed.lock().unwrap().extend(expected);
            Ok(())
        });
    }

    match phase {
        SimPhase::BeforeCommit => {
            // Advance simulation until client has executed pre-failover writes, then sever proxy <-> primary
            while !pre_failover_done.load(Ordering::SeqCst) {
                let finished = sim.step().unwrap();
                assert!(
                    !finished,
                    "seed {seed}: client finished before pre-failover checkpoint"
                );
            }
            sim.partition("proxy", "primary");
            sim.run().expect("turmoil sim completes cleanly");
            // Repair old primary partition afterwards (split-brain old primary return) and confirm no post-failover writes hit it
            sim.repair("proxy", "primary");

            assert!(
                promoted.load(Ordering::SeqCst),
                "seed {seed}: standby must be promoted"
            );
            assert_eq!(
                old_primary_post_promote_writes.load(Ordering::SeqCst),
                0,
                "seed {seed}: old primary received writes after promotion"
            );
            assert!(
                primary_log.lock().unwrap().is_empty(),
                "seed {seed}: aborted primary tx must not commit on primary"
            );
            assert_eq!(
                *standby_log.lock().unwrap(),
                *oracle_committed.lock().unwrap(),
                "seed {seed}: replayed rows on promoted standby must match oracle without dropped/duplicated/rolled-back rows"
            );
        }
        SimPhase::AmbiguousCommit => {
            sim.run()
                .expect("turmoil ambiguous commit completes cleanly");
            assert_eq!(
                client_ambiguous_observed.load(Ordering::SeqCst),
                1,
                "seed {seed}: proxy must return SQLSTATE 08007 on ambiguous commit"
            );
            assert!(
                standby_log.lock().unwrap().is_empty(),
                "seed {seed}: standby must NOT receive a replayed copy of an ambiguous COMMIT"
            );
            assert_eq!(
                *primary_log.lock().unwrap(),
                *oracle_committed.lock().unwrap(),
                "seed {seed}: primary already committed the transaction once"
            );
        }
    }
}

#[test]
fn dst_tr_failover_and_ambiguous_commit_50_seeds() {
    for seed in 1..=50 {
        run_turmoil_failover_seed(seed, SimPhase::BeforeCommit);
        run_turmoil_failover_seed(seed + 10_000, SimPhase::AmbiguousCommit);
    }
}

#[tokio::test]
async fn dst_failover_controller_split_brain_recovery_probe() {
    let (old_primary_addr, old_state, old_in_rec) = start_mock_pg(false).await;
    let (standby_addr, _standby_state, standby_in_rec) = start_mock_pg(true).await;

    let template = BackendConfig {
        host: "127.0.0.1".into(),
        port: old_primary_addr.port(),
        user: "postgres".into(),
        password: None,
        database: Some("benchdb".into()),
        application_name: Some("dst-failover".into()),
        tls_mode: TlsMode::Disable,
        connect_timeout: Duration::from_secs(2),
        query_timeout: Duration::from_secs(2),
        tls_config: tls::default_client_config(),
    };

    let cfg = FailoverConfig {
        failover_timeout: Duration::from_secs(10),
        ..FailoverConfig::default()
    };
    let mut ctrl = FailoverController::new(cfg).with_backend_template(template);
    let mut rx = ctrl.take_event_receiver().expect("event rx");

    let old_id = NodeId::new();
    let standby_id = NodeId::new();
    ctrl.set_primary(old_id).await;
    ctrl.register_candidate(FailoverCandidate {
        node_id: old_id,
        endpoint: NodeEndpoint::new("127.0.0.1", old_primary_addr.port())
            .with_role(NodeRole::Primary),
        is_sync: false,
        lag_bytes: u64::MAX,
        priority: 100,
        last_heartbeat: None,
    })
    .await;
    ctrl.register_candidate(FailoverCandidate {
        node_id: standby_id,
        endpoint: NodeEndpoint::new("127.0.0.1", standby_addr.port()).with_role(NodeRole::Standby),
        is_sync: true,
        lag_bytes: 0,
        priority: 1,
        last_heartbeat: None,
    })
    .await;

    ctrl.on_primary_failed(old_id)
        .await
        .expect("standby promotion succeeds");

    assert_eq!(ctrl.get_primary().await, Some(standby_id));
    assert!(
        !standby_in_rec.load(Ordering::SeqCst),
        "standby exited recovery"
    );
    assert_eq!(ctrl.state().await, FailoverState::Completed);

    // Simulate old primary returning still believing it is writable (`pg_is_in_recovery = false`)
    ctrl.on_old_primary_recovered(old_id).await;

    let mut saw_promoted = false;
    let mut saw_old_recovered = false;
    while let Ok(ev) = rx.try_recv() {
        match ev {
            FailoverEvent::StandbyPromoted { new_primary } if new_primary == standby_id => {
                saw_promoted = true;
            }
            FailoverEvent::OldPrimaryRecovered { node_id } if node_id == old_id => {
                saw_old_recovered = true;
            }
            _ => {}
        }
    }
    assert!(saw_promoted);
    assert!(saw_old_recovered);
    assert!(!old_in_rec.load(Ordering::SeqCst));
    assert!(old_state.lock().await.committed_writes.is_empty());
}

#[tokio::test]
async fn dst_two_phase_crash_recovery_matrix() {
    for seed in 0u64..15 {
        let shard_count = 2 + (seed as usize % 3);
        let mut shards = Vec::new();
        for i in 0..shard_count {
            let (addr, st, _) = start_mock_pg(false).await;
            let cfg = BackendConfig {
                host: "127.0.0.1".into(),
                port: addr.port(),
                user: "postgres".into(),
                password: None,
                database: Some("benchdb".into()),
                application_name: Some("dst-2pc".into()),
                tls_mode: TlsMode::Disable,
                connect_timeout: Duration::from_secs(2),
                query_timeout: Duration::from_secs(2),
                tls_config: tls::default_client_config(),
            };
            shards.push((format!("s{i}"), cfg, st));
        }

        let shard_cfgs: Vec<(String, BackendConfig)> = shards
            .iter()
            .map(|(id, cfg, _)| (id.clone(), cfg.clone()))
            .collect();

        let faults = [
            TwoPhaseFaultPoint::None,
            TwoPhaseFaultPoint::CrashAfterPrepareBeforeLog,
            TwoPhaseFaultPoint::CrashAfterLogBeforeCommit,
        ];

        for fault in faults {
            let dir = tempfile::tempdir().expect("temp wal dir");
            let coord = TwoPhaseCoordinator::new(Some(dir.path())).expect("2pc coord");
            // Reset mock state cleanly per fault run
            for (_, _, st) in &shards {
                let mut g = st.lock().await;
                g.prepared_gids.clear();
                g.committed_writes.clear();
                g.pending_writes.clear();
            }

            let participants: Vec<(String, BackendConfig, Vec<String>)> = shards
                .iter()
                .map(|(id, cfg, _)| {
                    (
                        id.clone(),
                        cfg.clone(),
                        vec![format!("INSERT INTO items VALUES ({seed}, '{id}')")],
                    )
                })
                .collect();

            let res = coord.execute_2pc(participants, true, fault).await;
            match fault {
                TwoPhaseFaultPoint::None => {
                    assert!(res.is_ok(), "clean 2PC must succeed: {res:?}");
                    assert_eq!(coord.in_doubt_count(), 0);
                    for (_, _, st) in &shards {
                        let g = st.lock().await;
                        assert!(g.prepared_gids.is_empty());
                        assert_eq!(g.committed_writes.len(), 1);
                    }
                }
                TwoPhaseFaultPoint::CrashAfterPrepareBeforeLog => {
                    assert!(res.is_err());
                    assert_eq!(coord.in_doubt_count(), 1);
                    let recovered = coord.recover_in_doubt(&shard_cfgs).await.expect("recover");
                    assert_eq!(recovered, shard_count);
                    assert_eq!(coord.in_doubt_count(), 0);
                    for (_, _, st) in &shards {
                        let g = st.lock().await;
                        assert!(g.prepared_gids.is_empty(), "prepared xact must roll back");
                        assert!(
                            g.committed_writes.is_empty(),
                            "unlogged xact must not commit"
                        );
                    }
                    let states = coord.load_latest_states().unwrap();
                    assert!(states
                        .values()
                        .all(|r| r.state == TwoPhaseRecordState::RolledBack));
                    assert_eq!(coord.recover_in_doubt(&shard_cfgs).await.unwrap(), 0);
                }
                TwoPhaseFaultPoint::CrashAfterLogBeforeCommit => {
                    assert!(res.is_err());
                    assert_eq!(coord.in_doubt_count(), 1);
                    let recovered = coord.recover_in_doubt(&shard_cfgs).await.expect("recover");
                    assert_eq!(recovered, shard_count);
                    assert_eq!(coord.in_doubt_count(), 0);
                    for (_, _, st) in &shards {
                        let g = st.lock().await;
                        assert!(g.prepared_gids.is_empty(), "prepared xact must commit");
                        assert_eq!(
                            g.committed_writes.len(),
                            1,
                            "logged xact must commit on all shards"
                        );
                    }
                    let states = coord.load_latest_states().unwrap();
                    assert!(states
                        .values()
                        .all(|r| r.state == TwoPhaseRecordState::Completed));
                    assert_eq!(coord.recover_in_doubt(&shard_cfgs).await.unwrap(), 0);
                }
            }
        }
    }
}

#[test]
fn dst_fragmented_pg_wire_under_latency_jitter() {
    for seed in 1..=50 {
        let mut sim = Builder::new()
            .enable_tokio_io()
            .tcp_capacity(4096)
            .min_message_latency(Duration::from_millis(1))
            .max_message_latency(Duration::from_millis(25))
            .simulation_duration(Duration::from_secs(20))
            .build_with_rng(Box::new(StdRng::seed_from_u64(seed)));

        let queries: Vec<String> = (0..12)
            .map(|i| {
                format!(
                    "SELECT {seed} AS seed, {i} AS idx, '{}'",
                    "x".repeat((i * 17) + 3)
                )
            })
            .collect();
        let expected = queries.clone();
        let observed: Arc<std::sync::Mutex<Vec<String>>> = Arc::default();
        let observed_srv = Arc::clone(&observed);

        sim.host("server", move || {
            let observed_srv = Arc::clone(&observed_srv);
            async move {
                let listener = turmoil::net::TcpListener::bind("0.0.0.0:5432").await?;
                let (mut stream, _) = listener.accept().await?;
                let codec = ProtocolCodec::new();
                let mut buf = BytesMut::new();
                let startup = read_next_startup_turmoil(&mut stream, &mut buf, &codec)
                    .await
                    .map_err(std::io::Error::other)?;
                assert!(matches!(startup, Some(StartupMessage::Startup { .. })));

                while let Some(msg) = read_next_message_turmoil(&mut stream, &mut buf, &codec)
                    .await
                    .map_err(std::io::Error::other)?
                {
                    if msg.msg_type == MessageType::Terminate {
                        break;
                    }
                    let q = QueryMessage::parse(msg.payload).map_err(std::io::Error::other)?;
                    observed_srv.lock().unwrap().push(q.query);
                }
                stream.write_all(b"K").await?;
                Ok(())
            }
        });

        sim.client("client", async move {
            tokio::time::sleep(Duration::from_millis(10)).await;
            let mut rng = StdRng::seed_from_u64(seed ^ 0x5555_aaaa);
            let mut stream = turmoil::net::TcpStream::connect("server:5432").await?;
            let mut wire = Vec::new();
            wire.extend_from_slice(&build_startup_frame("u", "d"));
            for q in &queries {
                wire.extend_from_slice(&QueryMessage { query: q.clone() }.encode().encode());
            }
            wire.extend_from_slice(&Message::empty(MessageType::Terminate).encode());

            // Split wire buffer into arbitrary chunk sizes to stress frame assembly over jittery links
            let mut off = 0usize;
            while off < wire.len() {
                let step = rng.gen_range(1..=19);
                let end = (off + step).min(wire.len());
                stream.write_all(&wire[off..end]).await?;
                off = end;
            }
            let mut ack = [0u8; 1];
            stream.read_exact(&mut ack).await?;
            assert_eq!(&ack, b"K");
            Ok(())
        });

        sim.run().expect("fragmented wire sim ok");
        assert_eq!(*observed.lock().unwrap(), expected, "seed {seed} mismatch");
    }
}
