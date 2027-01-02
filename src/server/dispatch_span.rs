//! Opt-in OTLP client span hooks for simple and extended PG-wire backend dispatch
//! (`--features observability`, `[observability] enabled = true, trace_pg_wire = true`).
//!
//! When PG-wire tracing is inactive (`!crate::observability::is_pg_wire_tracing_active()`),
//! [`start`] returns `None` after a cheap atomic/OnceLock check without
//! invoking the SQL extractor closure, scanning the payload, or allocating.
//! Boxing the active [`ClientSpan`] keeps `Option<Box<ClientSpan>>` at 8 bytes
//! inside async relay futures.

use super::*;
use crate::observability::layer::ClientSpan;

/// Start a PG-wire client span around backend statement dispatch.
///
/// With PG-wire tracing off, this performs a cheap
/// `is_pg_wire_tracing_active()` check and returns `None` immediately — `sql`
/// is never evaluated, so no UTF-8 scan or string copy happens on the hot path.
#[inline]
pub(super) fn start<'a>(
    operation: &'static str,
    current_node: Option<&str>,
    sql: impl FnOnce() -> Option<&'a str>,
) -> Option<Box<ClientSpan>> {
    if !crate::observability::is_pg_wire_tracing_active() {
        return None;
    }
    crate::observability::pg_client_span(
        operation,
        sql().unwrap_or(""),
        current_node.unwrap_or(""),
        None,
    )
    .map(Box::new)
}

/// Borrow the SQL slice of a simple `Query` frame without allocating.
#[inline]
pub(super) fn simple_sql(msg: &Message, validated_query_end: Option<usize>) -> Option<&str> {
    let end = validated_query_end.unwrap_or_else(|| {
        msg.payload
            .iter()
            .position(|&b| b == 0)
            .unwrap_or(msg.payload.len())
    });
    std::str::from_utf8(msg.payload.get(..end)?).ok()
}

/// Borrow the best-available SQL slice of an extended-protocol batch without allocating.
#[inline]
pub(super) fn extended_sql<'a>(
    ext: &ExtBatch<'a>,
    reprepare: &[String],
    registry: &'a HashMap<String, bytes::Bytes>,
) -> Option<&'a str> {
    ext.route_sql.or_else(|| {
        reprepare
            .first()
            .and_then(|name| registry.get(name))
            .and_then(|parse_msg| ProxyServer::parse_msg_sql(parse_msg))
    })
}

/// Complete a dispatch span with the final node label and outcome status.
/// Never quotes raw SQL or parameter values in error descriptions.
#[inline]
pub(super) fn finish(
    span: Option<Box<ClientSpan>>,
    initial_node: Option<&str>,
    result: &Result<(Option<String>, u64)>,
    session: &ClientSession,
) {
    let Some(mut span) = span else {
        return;
    };
    match result {
        Ok((node_used, _)) => {
            if let Some(node) = node_used.as_deref() {
                if initial_node != Some(node) {
                    span.set_node(node);
                }
            }
            if session.last_response_error.load(Ordering::Relaxed) {
                span.fail("backend error");
            } else {
                span.ok();
            }
        }
        Err(_) => {
            span.fail("backend dispatch failed");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::observability::otlp::{AttributeValue, StatusCode};
    use crate::observability::TestTracing;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    fn wire(tag: u8, body: &[u8]) -> Vec<u8> {
        let mut frame = vec![tag];
        frame.extend_from_slice(&((body.len() + 4) as u32).to_be_bytes());
        frame.extend_from_slice(body);
        frame
    }

    fn parse_frame(name: &str, sql: &str) -> bytes::Bytes {
        let mut payload = name.as_bytes().to_vec();
        payload.push(0);
        payload.extend_from_slice(sql.as_bytes());
        payload.push(0);
        payload.extend_from_slice(&0u16.to_be_bytes());
        bytes::Bytes::from(wire(b'P', &payload))
    }

    fn bind_execute_sync(statement: &str) -> bytes::Bytes {
        let mut bind = vec![0]; // unnamed portal
        bind.extend_from_slice(statement.as_bytes());
        bind.push(0);
        bind.extend_from_slice(&[0, 0, 0, 0, 0, 0]);
        let mut exec = vec![0];
        exec.extend_from_slice(&0u32.to_be_bytes());
        bytes::Bytes::from([wire(b'B', &bind), wire(b'E', &exec), wire(b'S', &[])].concat())
    }

    async fn socket_pair() -> (TcpStream, TcpStream) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (a, b) = tokio::join!(TcpStream::connect(addr), listener.accept());
        (a.unwrap(), b.unwrap().0)
    }

    async fn read_one_client_reply(peer: &mut TcpStream) {
        let mut buf = Vec::new();
        let mut chunk = [0u8; 256];
        loop {
            let n = peer.read(&mut chunk).await.unwrap();
            assert!(n > 0, "unexpected EOF waiting for ReadyForQuery");
            buf.extend_from_slice(&chunk[..n]);
            let mut pos = 0;
            while pos + 5 <= buf.len() {
                let tag = buf[pos];
                let len =
                    u32::from_be_bytes([buf[pos + 1], buf[pos + 2], buf[pos + 3], buf[pos + 4]])
                        as usize;
                if pos + 1 + len > buf.len() {
                    break;
                }
                if tag == b'Z' {
                    return;
                }
                pos += 1 + len;
            }
        }
    }

    #[test]
    fn tracing_off_is_single_check_no_sql_eval_and_returns_none() {
        assert!(!crate::observability::is_tracing_active());
        assert!(!crate::observability::is_pg_wire_tracing_active());
        assert_eq!(
            std::mem::size_of::<Option<Box<ClientSpan>>>(),
            std::mem::size_of::<usize>()
        );
        let span = start("pg.query", Some("127.0.0.1:5432"), || {
            panic!("SQL closure must not be evaluated when tracing is off");
        });
        assert!(span.is_none());
        assert!(crate::observability::pg_client_span(
            "pg.query",
            "SELECT 1",
            "127.0.0.1:5432",
            None,
        )
        .is_none());
    }

    #[test]
    fn gateway_tracing_on_with_trace_pg_wire_false_skips_pg_spans() {
        let tracing = TestTracing::start_with_pg_wire(1.0, true, false);
        assert!(crate::observability::is_tracing_active());
        assert!(!crate::observability::is_pg_wire_tracing_active());
        let span = start("pg.query", Some("127.0.0.1:5432"), || {
            panic!("SQL closure must not be evaluated when trace_pg_wire = false");
        });
        assert!(span.is_none());
        assert!(crate::observability::pg_client_span(
            "pg.query",
            "SELECT 1",
            "127.0.0.1:5432",
            None,
        )
        .is_none());
        assert!(tracing.spans().is_empty());
    }

    #[tokio::test]
    async fn simple_and_extended_dispatch_emit_client_spans() {
        let _tracing = TestTracing::start(1.0, true);

        let (client_sock, mut client_peer) = socket_pair().await;
        let (backend_sock, mut backend_peer) = socket_pair().await;
        let node = backend_sock.peer_addr().unwrap().to_string();

        let mut config = ProxyConfig::default();
        config.nodes.clear();
        config.add_node(&node, "primary").unwrap();
        let server = ProxyServer::new(config.clone()).unwrap();
        let session = ClientSession::new_for_test();
        let mut conns = ConnMap::default();
        let mut backend_conn = BackendConn::new(backend_sock);
        backend_conn.prepared.insert("s1".to_string());
        conns.insert(node.clone(), backend_conn);
        let mut client = ClientStream::Plain(client_sock);

        let backend_task = tokio::spawn(async move {
            let mut scratch = [0u8; 512];
            // 1. Simple OK query.
            let n = backend_peer.read(&mut scratch).await.unwrap();
            assert!(n > 0 && scratch[0] == b'Q');
            backend_peer
                .write_all(&[wire(b'C', b"SELECT 1\0"), wire(b'Z', b"I")].concat())
                .await
                .unwrap();

            // 2. Simple error query.
            let n = backend_peer.read(&mut scratch).await.unwrap();
            assert!(n > 0 && scratch[0] == b'Q');
            backend_peer
                .write_all(&[wire(b'E', b"SERROR\0C42601\0Msyn\0\0"), wire(b'Z', b"I")].concat())
                .await
                .unwrap();

            // 3. Extended named-statement batch.
            let n = backend_peer.read(&mut scratch).await.unwrap();
            assert!(n > 0 && scratch[0] == b'B');
            backend_peer
                .write_all(&[wire(b'2', &[]), wire(b'C', b"SELECT 1\0"), wire(b'Z', b"I")].concat())
                .await
                .unwrap();
        });

        // 1. Simple query carrying W3C traceparent comment.
        let parent_trace = "0af7651916cd43dd8448eb211c80319c";
        let parent_span = "b7ad6b7169203331";
        let sql_ok = format!("/*traceparent='00-{parent_trace}-{parent_span}-01'*/ SELECT 1");
        let msg_ok = crate::protocol::QueryMessage { query: sql_ok }.encode();
        let mut fault = None;
        let (used, _) = ProxyServer::forward_simple_query(
            ForwardCtx {
                client: &mut client,
                conns: &mut conns,
                current_node: Some(&node),
                reads: &ReadRouting::OFF,
                session: &session,
                state: &server.state,
                config: &config,
                fault: &mut fault,
                continues_cycle: None,
            },
            &msg_ok,
        )
        .await
        .unwrap();
        assert_eq!(used.as_deref(), Some(node.as_str()));
        read_one_client_reply(&mut client_peer).await;

        // 2. Simple query returning backend ErrorResponse.
        let msg_err = crate::protocol::QueryMessage {
            query: "SELECT secret_column_value_12345".to_string(),
        }
        .encode();
        let mut fault = None;
        ProxyServer::forward_simple_query(
            ForwardCtx {
                client: &mut client,
                conns: &mut conns,
                current_node: Some(&node),
                reads: &ReadRouting::OFF,
                session: &session,
                state: &server.state,
                config: &config,
                fault: &mut fault,
                continues_cycle: None,
            },
            &msg_err,
        )
        .await
        .unwrap();
        read_one_client_reply(&mut client_peer).await;

        // 3. Extended protocol batch referencing prepared statement `s1`.
        session.cycle_errored.store(false, Ordering::Relaxed);
        let registry = HashMap::from([("s1".to_string(), parse_frame("s1", "SELECT 1"))]);
        let batch = bind_execute_sync("s1");
        let reprepare = vec!["s1".to_string()];
        let mut fault = None;
        ProxyServer::forward_extended_batch(
            ForwardCtx {
                client: &mut client,
                conns: &mut conns,
                current_node: Some(&node),
                reads: &ReadRouting::OFF,
                session: &session,
                state: &server.state,
                config: &config,
                fault: &mut fault,
                continues_cycle: None,
            },
            ExtBatch {
                batch: &batch,
                route_sql: None,
                wait_ready: true,
                defines: &[],
                unnamed: None,
                reparked: None,
                stmt_facts: None,
                unnamed_facts: None,
                prior_unnamed: None,
            },
            &reprepare,
            &registry,
            0,
            &RouteOverride::None,
        )
        .await
        .unwrap();
        read_one_client_reply(&mut client_peer).await;
        backend_task.await.unwrap();

        let spans = _tracing.spans();
        assert_eq!(spans.len(), 3, "expected 2 simple + 1 extended span");

        assert_eq!(spans[0].name, "pg.query");
        assert_eq!(spans[0].status_code, StatusCode::Ok);
        assert_eq!(
            spans[0].parent_span_id,
            Some([0xb7, 0xad, 0x6b, 0x71, 0x69, 0x20, 0x33, 0x31]),
            "simple query must join traceparent SQL comment"
        );
        assert!(spans[0].attributes.iter().any(|(k, v)| {
            k == "db.node" && matches!(v, AttributeValue::String(s) if s == &node)
        }));

        assert_eq!(spans[1].name, "pg.query");
        assert_eq!(spans[1].status_code, StatusCode::Error);
        assert!(
            !spans[1]
                .status_message
                .as_deref()
                .unwrap_or("")
                .contains("secret_column_value_12345"),
            "span error message must never quote SQL"
        );

        assert_eq!(spans[2].name, "pg.query");
        assert_eq!(spans[2].status_code, StatusCode::Ok);
        assert!(spans[2].attributes.iter().any(|(k, v)| {
            k == "db.node" && matches!(v, AttributeValue::String(s) if s == &node)
        }));
    }
}
