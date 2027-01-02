use super::*;
use bytes::{Buf, Bytes};

/// SQLSTATE of a statement whose routing target is not a configured node
/// (`undefined_object`).
const UNKNOWN_TARGET_SQLSTATE: &str = "42704";

/// What [`ProxyServer::prepare_out_of_band`] got from the backend.
pub(super) enum OutOfBand {
    /// The backend holds the statement.
    Prepared,
    /// The backend refused it: `reply` (asynchronous messages, then its
    /// `ErrorResponse` and `ReadyForQuery`) answers the client's batch, and
    /// `status` is that `ReadyForQuery`'s.
    Refused { reply: Vec<u8>, status: u8 },
}

/// What a batch needs done on its backend connection before it is sent
/// ([`ProxyServer::send_ahead`]).
enum Ahead<'a> {
    /// Close a named statement the session closed through another connection.
    Close(&'a String),
    /// Prepare a named statement of the session the connection lacks.
    Prepare(&'a String),
    /// Close the unnamed statement (`S`) or portal (`P`) the session no
    /// longer has.
    CloseUnnamed(u8),
    /// Prepare the session's unnamed statement, whose signature this is.
    PrepareUnnamed(&'a bytes::Bytes),
}

impl Ahead<'_> {
    /// The message type of the backend's answer: CloseComplete or
    /// ParseComplete.
    fn answer(&self) -> u8 {
        match self {
            Self::Close(_) | Self::CloseUnnamed(_) => b'3',
            Self::Prepare(_) | Self::PrepareUnnamed(_) => b'1',
        }
    }
}

/// Bookkeeping for `Close`/`Parse` frames pipelined in the same write as an
/// extended-protocol `Sync` batch (Row 13): strips each expected `b'3'`/`b'1'`
/// answer while forwarding async frames (`N`/`S`/`A`) in arrival order and
/// surfacing any `ErrorResponse` (`b'E'`) verbatim to the client.
pub(super) struct PipelinedAhead<'a> {
    expected: &'a [u8],
    done: usize,
    errored: bool,
    timeout: Duration,
}

/// Optional response-streaming modifiers for
/// [`ProxyServer::stream_until_ready_buffered_with_prefix_and_ahead`].
pub(super) struct StreamReadOpts<'a, 'b> {
    pub(super) hold: usize,
    pub(super) prefix: &'a [u8],
    pub(super) ahead: Option<&'a mut PipelinedAhead<'b>>,
    /// Number of leading `ReadyForQuery` (`Z`) cycles to drain silently before
    /// reading `ahead` / batch responses (Row 14 pipelined owner-change reset).
    pub(super) skip_reset_rfqs: usize,
}

/// Pipelined extended-`Sync` cycle metadata (Row 22).
pub(super) struct PipelinedSyncCycle {
    pub(super) wire: Bytes,
    pub(super) unnamed: Option<Bytes>,
    pub(super) defines: Vec<String>,
    pub(super) refs: Vec<String>,
    pub(super) closes: Vec<String>,
    pub(super) left_closed: Vec<String>,
    pub(super) parses_unnamed: bool,
}

/// Session-scoped mutable handles passed to [`ProxyServer::relay_pipelined_sync_cycles`]
/// (Row 22) without exceeding Clippy's argument limit.
pub(super) struct PipelineSyncCtx<'a> {
    pub(super) client: &'a mut ClientStream,
    pub(super) buffer: &'a mut BytesMut,
    pub(super) conns: &'a mut ConnMap,
    pub(super) current_node: Option<&'a str>,
    pub(super) stmt_registry: &'a mut HashMap<String, Bytes>,
    pub(super) stmt_registry_bytes: &'a mut usize,
    pub(super) stmt_facts: &'a mut HashMap<String, Arc<PreparedStmtFacts>>,
    pub(super) unnamed_facts: &'a mut Option<Arc<PreparedStmtFacts>>,
    pub(super) session_unnamed_parse: &'a mut Option<(Bytes, Bytes)>,
}

/// RAII guard for per-request `/*helios:min_lsn=...*/` causal watermark (`PX-S02`).
struct QueryMinLsnGuard<'a>(&'a ClientSession);

impl<'a> QueryMinLsnGuard<'a> {
    #[inline]
    fn arm(session: &'a ClientSession, min_lsn: Option<u64>) -> Option<Self> {
        let lsn = min_lsn.filter(|&v| v > 0)?;
        session.query_min_lsn.store(lsn, Ordering::Release);
        Some(Self(session))
    }
}

impl Drop for QueryMinLsnGuard<'_> {
    #[inline]
    fn drop(&mut self) {
        self.0.query_min_lsn.store(0, Ordering::Release);
    }
}

/// Per-response cursor state retained across TCP read chunks for outbound OADS hooks.
#[cfg(feature = "oads")]
struct OadsRelayCursor {
    columns: Vec<crate::oads::wire::OadsColumnMeta>,
    row_count: u64,
    command_tag: String,
    had_error: bool,
    started_at: std::time::Instant,
}

#[cfg(feature = "oads")]
impl OadsRelayCursor {
    fn new() -> Self {
        Self {
            columns: Vec::new(),
            row_count: 0,
            command_tag: String::new(),
            had_error: false,
            started_at: std::time::Instant::now(),
        }
    }
}

/// Outcome of running the unified admission pipeline (`src/server/admission.rs`)
/// ahead of `forward_simple_query_prevalidated` in `client.rs`, carried through
/// so `relay.rs` skips re-running admission while keeping the client's original
/// SQL for cache-hint inspection (`/*helios:cache=skip*/`).
pub(super) struct PreAdmittedSimple {
    pub(super) route: RouteOverride,
    #[cfg(feature = "query-cache")]
    pub(super) original_sql: Option<String>,
}

/// Whether `sql` may be a proxy-local control command (`EXPLAIN HELIOS`,
/// `SET/SHOW helios.resume_token`, `SET/SHOW helios.shard`/`helios.tenant`)
/// handled inside `forward_simple_query_inner` ahead of statement admission.
pub(super) fn may_be_proxy_control_sql(
    sql: &str,
    continues_cycle: bool,
    state: &ServerState,
) -> bool {
    if continues_cycle {
        return false;
    }
    if explain_helios::may_be_explain_helios(sql)
        || crate::protocol::contains_ci(sql, "helios.resume_token")
    {
        return true;
    }
    state.sharding.is_some()
        && (crate::protocol::contains_ci(sql, "shard")
            || crate::protocol::contains_ci(sql, "helios.tenant"))
}

impl ProxyServer {
    /// Cold defense-in-depth handler when a primary became unhealthy or moved
    /// in the window between `check_home_moved` and `choose_target_node` while
    /// the client already has an open transaction on `lost`: refuse to silently
    /// dispatch the statement in autocommit on a replacement node, dropping the
    /// old socket and raising a `NotDelivered` fault so `tr_handle_fault`
    /// replays `BEGIN` + prior statements or fails closed cleanly.
    #[cold]
    #[inline(never)]
    pub(super) fn abort_split_tx_target(
        conns: &mut ConnMap,
        lost: &str,
        fault: &mut Option<BackendFault>,
    ) -> ProxyError {
        conns.remove(lost);
        *fault = Some(BackendFault {
            node: lost.to_string(),
            phase: FaultPhase::NotDelivered,
            progress: ResponseProgress::default(),
            kind: None,
            class: crate::FailureClass::NodeFault,
            error: "transaction backend changed before delivery".to_string(),
        });
        ProxyError::Connection("backend connection lost".to_string())
    }

    /// Zero-allocation fast path when `conns` already holds a ready connection
    /// for `target`; boxes the cold dial/pool-checkout future so `dial_backend`
    /// and SCRAM state machines stay out of every idle client task frame
    /// (Row 21).
    #[inline]
    pub(super) async fn open_conn_boxed(
        conns: &mut ConnMap,
        target: &str,
        session: &Arc<ClientSession>,
        config: &ProxyConfig,
        state: &Arc<ServerState>,
        wait: bool,
    ) -> Result<()> {
        if let Some(bc) = conns.get(target) {
            if bc.cancel_hold.as_ref().is_none_or(|h| h.is_idle()) {
                return Ok(());
            }
        } else {
            #[cfg(feature = "pool-modes")]
            if Self::try_checkout_warm_sync(conns, target, session, config, state) {
                return Ok(());
            }
        }
        Box::pin(Self::open_conn_deferred_reset(
            conns, target, session, config, state, wait,
        ))
        .await
    }

    #[inline]
    pub(super) async fn ensure_conn_boxed(
        conns: &mut ConnMap,
        target: &str,
        session: &Arc<ClientSession>,
        config: &ProxyConfig,
        state: &Arc<ServerState>,
    ) -> Result<()> {
        Self::open_conn_boxed(conns, target, session, config, state, true).await
    }

    #[cfg(any(feature = "query-cache", feature = "edge-proxy"))]
    async fn write_scope_rejection(
        client: &mut ClientStream,
        response: &[u8],
        timeout: Duration,
    ) -> Result<()> {
        tokio::time::timeout(timeout, client.write_all(response))
            .await
            .map_err(|_| ProxyError::Network("cache scope rejection write timeout".into()))?
            .map_err(|e| ProxyError::Network(format!("cache scope rejection write error: {e}")))
    }

    /// The configured node a forced target names, by its `name` or its
    /// address; `Err` (the client-visible reason) for anything else.
    pub(super) fn resolve_forced_target(
        config: &ProxyConfig,
        target: &str,
    ) -> std::result::Result<String, String> {
        config
            .nodes
            .iter()
            .find(|n| n.name.as_deref() == Some(target) || n.address() == target)
            .map(|n| n.address().to_string())
            .or_else(|| {
                if !config.sharding.enabled {
                    return None;
                }
                config.sharding.shards.iter().find_map(|s| {
                    if s.id == target || s.primary == target {
                        Some(s.primary.clone())
                    } else {
                        s.replicas.iter().find(|r| r.as_str() == target).cloned()
                    }
                })
            })
            .ok_or_else(|| {
                format!(
                    "routing target {target:?} is not a configured node (a hint, plugin or \
                     schema routing named it); the statement was not run"
                )
            })
    }

    /// Answer a simple Query the proxy refuses before any backend: an
    /// ErrorResponse (`sqlstate`, `reason`) then ReadyForQuery with the
    /// backend's own transaction status, the last one relayed (nothing reached
    /// it, so a transaction open there stays 'T' or 'E'). Returns the bytes
    /// written. Shared by every statement refusal made before a backend.
    pub(super) async fn write_statement_refusal(
        client: &mut ClientStream,
        session: &ClientSession,
        sqlstate: &str,
        reason: &str,
    ) -> Result<u64> {
        let mut response = Self::create_error_response(sqlstate, reason);
        response.extend_from_slice(&Self::create_ready_for_query(
            session.last_rfq_status.load(Ordering::Relaxed),
        ));
        client
            .write_all(&response)
            .await
            .map_err(|e| ProxyError::client_error(format!("Client write error: {}", e)))?;
        Ok(response.len() as u64)
    }

    /// Refuse a read that may run only on the nodes of its tag (`[routing_hints]
    /// vector_fallback = "refuse"`) and that they cannot serve. Nothing of it
    /// reached a backend. A batch that ends in a Flush (`!wait_ready`) gets no
    /// ReadyForQuery.
    async fn refuse_placed_read(
        client: &mut ClientStream,
        session: &ClientSession,
        reason: &str,
        wait_ready: bool,
    ) -> Result<(Option<String>, u64)> {
        let mut resp = Self::create_error_response(super::routing::NO_TAGGED_NODE_SQLSTATE, reason);
        if wait_ready {
            resp.extend_from_slice(&Self::create_ready_for_query(
                session.last_rfq_status.load(Ordering::Relaxed),
            ));
        }
        client
            .write_all(&resp)
            .await
            .map_err(|e| ProxyError::client_error(format!("Client write error: {}", e)))?;
        Ok((None, resp.len() as u64))
    }

    /// Whether a read placed by `placement` may run nowhere but on the nodes
    /// it names. (In a transaction it runs where the transaction does.)
    fn only_on_placed(placement: &super::routing::ReadPlacement, session: &ClientSession) -> bool {
        placement.fallback == super::routing::PlacementFallback::Refuse
            && !session.in_transaction.load(Ordering::Relaxed)
    }

    /// Why such a read is refused when `node`, chosen for it, cannot be used.
    fn placed_node_unusable(node: &str, why: &str) -> String {
        format!(
            "node {node}, chosen by this read's tag, cannot serve it ({why}; [routing_hints] \
             vector_fallback = \"refuse\"); the statement was not run"
        )
    }

    /// Forward a simple-query (`Query`) message and stream its response back
    /// to the client frame-by-frame, ending at ReadyForQuery. Picks (and, if
    /// needed, opens) the target node's connection from the per-session
    /// cache. Returns `(Some(node_used), bytes)` — `None` node means the
    /// request was short-circuited (plugin block) without touching a backend.
    ///
    /// On a backend fault the broken connection is dropped, the node is
    /// demoted, `fwd.fault` is filled with the failed node and whether the
    /// statement had already been delivered, and `Err` is returned so the
    /// caller can run the `tr_mode` recovery. A client-side error leaves
    /// `fwd.fault` untouched.
    pub(super) async fn forward_simple_query(
        fwd: ForwardCtx<'_>,
        msg: &Message,
    ) -> Result<(Option<String>, u64)> {
        Self::forward_simple_query_settled(fwd, msg, None, None, None).await
    }

    /// Forward a Query frame already structurally and UTF-8 validated by the
    /// client handler, avoiding a duplicate NUL scan and UTF-8 check on the
    /// hot path.
    pub(super) async fn forward_simple_query_prevalidated_sql(
        fwd: ForwardCtx<'_>,
        msg: &Message,
        query_end: usize,
        validated_sql: Option<&str>,
        pre_admitted: Option<&PreAdmittedSimple>,
    ) -> Result<(Option<String>, u64)> {
        debug_assert_eq!(query_end + 1, msg.payload.len());
        debug_assert_eq!(msg.payload.get(query_end), Some(&0));
        Self::forward_simple_query_settled(
            fwd,
            msg,
            Some(query_end),
            Some(validated_sql),
            pre_admitted,
        )
        .await
    }

    /// [`Self::forward_simple_query_inner`], sent once more on a fresh
    /// connection when a pooled one leased without its liveness probe
    /// refused it before delivery (`Self::send_failed`), and answered with
    /// 53300 when no backend connection could be had within the proxy's
    /// bounds (`Self::answer_no_connection`).
    async fn forward_simple_query_settled(
        fwd: ForwardCtx<'_>,
        msg: &Message,
        validated_query_end: Option<usize>,
        validated_sql: Option<Option<&str>>,
        pre_admitted: Option<&PreAdmittedSimple>,
    ) -> Result<(Option<String>, u64)> {
        let ForwardCtx {
            client,
            conns,
            current_node,
            reads,
            session,
            state,
            config,
            fault,
            continues_cycle,
        } = fwd;
        let mut retried = false;
        #[cfg(feature = "observability")]
        let span = super::dispatch_span::start("pg.query", current_node, || {
            super::dispatch_span::simple_sql(msg, validated_query_end)
        });
        let result = loop {
            let sent = Self::forward_simple_query_inner(
                ForwardCtx {
                    client: &mut *client,
                    conns: &mut *conns,
                    current_node,
                    reads,
                    session,
                    state,
                    config,
                    fault: &mut *fault,
                    continues_cycle,
                },
                msg,
                validated_query_end,
                validated_sql,
                pre_admitted,
            )
            .await;
            match sent {
                Err(_) if !retried && Self::retry_stale_lease(session, fault) => retried = true,
                Err(e) => {
                    break match Box::pin(Self::answer_no_connection(
                        &e, fault, client, session, true,
                    ))
                    .await
                    {
                        Some(answered) => answered,
                        None => Err(e),
                    };
                }
                ok => break ok,
            }
        };
        #[cfg(feature = "observability")]
        super::dispatch_span::finish(span, current_node, &result, session);
        #[cfg(feature = "query-cache")]
        session.finish_lease_pending_clear(
            matches!(result, Ok((Some(_), _)))
                && !session.last_response_error.load(Ordering::Relaxed),
        );
        result
    }

    /// Cheap inline pre-check for `SHOW/SET helios.resume_token`: rejects
    /// `SELECT` and other common queries in 2-3 byte comparisons without
    /// trimming or polling the async handler.
    #[inline]
    pub(super) fn may_be_resume_token_sql(sql: &str) -> bool {
        let bytes = sql.as_bytes();
        // Fast path: most queries have no leading whitespace or comments.
        if let Some(&first) = bytes.first() {
            if first != b' '
                && first != b'\t'
                && first != b'\n'
                && first != b'\r'
                && first != b'/'
                && first != b'-'
            {
                if !matches!(first, b's' | b'S') {
                    return false;
                }
                return matches!(
                    bytes.get(1..3),
                    Some([b'h' | b'H', b'o' | b'O']) | Some([b'e' | b'E', b't' | b'T'])
                );
            }
        }
        let trimmed = crate::protocol::skip_leading_comments(sql).trim_start();
        let tb = trimmed.as_bytes();
        matches!(tb.first(), Some(b's' | b'S'))
            && matches!(
                tb.get(1..3),
                Some([b'h' | b'H', b'o' | b'O']) | Some([b'e' | b'E', b't' | b'T'])
            )
    }

    async fn maybe_handle_resume_token_sql(
        sql: &str,
        session: &Arc<ClientSession>,
        state: &Arc<ServerState>,
    ) -> Option<std::result::Result<Vec<u8>, String>> {
        let trimmed = crate::protocol::skip_leading_comments(sql).trim();
        let first = *trimmed.as_bytes().first()?;
        if !matches!(first, b's' | b'S') {
            return None;
        }
        let stmt = trimmed.trim_end_matches(|c: char| c == ';' || c.is_ascii_whitespace());

        if crate::protocol::starts_with_ci(stmt, "SHOW")
            && stmt[4..].starts_with(|c: char| c.is_ascii_whitespace())
            && stmt[4..].trim().eq_ignore_ascii_case("helios.resume_token")
        {
            let lsn = session
                .required_min_lsn
                .load(Ordering::Acquire)
                .max(state.latest_primary_lsn.load(Ordering::Acquire));
            let db = session
                .variables
                .read()
                .await
                .get("database")
                .cloned()
                .unwrap_or_default();
            let secret = state.causal_secret();
            let mut tok = crate::lsn::ResumeToken::new(lsn, db);
            if state.session_migrate.is_some() {
                tok = tok.with_session_id(session.id);
            }
            let token = tok.encode(secret.as_deref());

            let mut reply = Vec::with_capacity(128);
            let mut rd = BytesMut::new();
            rd.put_u16(1);
            rd.extend_from_slice(b"helios.resume_token\0");
            rd.put_i32(0); // tableOID
            rd.put_i16(0); // columnNumber
            rd.put_u32(25); // TEXTOID
            rd.put_i16(-1); // typeLen
            rd.put_i32(-1); // typeMod
            rd.put_i16(0); // text format
            reply.extend_from_slice(&Message::new(MessageType::RowDescription, rd).encode());

            let mut dr = BytesMut::new();
            dr.put_u16(1);
            dr.put_i32(token.len() as i32);
            dr.extend_from_slice(token.as_bytes());
            reply.extend_from_slice(&Message::new(MessageType::DataRow, dr).encode());

            let mut cc = BytesMut::new();
            cc.extend_from_slice(b"SHOW\0");
            reply.extend_from_slice(&Message::new(MessageType::CommandComplete, cc).encode());
            reply.extend_from_slice(&Self::create_ready_for_query(
                session.last_rfq_status.load(Ordering::Relaxed),
            ));
            return Some(Ok(reply));
        }

        if crate::protocol::starts_with_ci(stmt, "SET")
            && stmt[3..].starts_with(|c: char| c.is_ascii_whitespace())
        {
            let mut rest = stmt[3..].trim_start();
            for scope in ["SESSION", "LOCAL"] {
                if crate::protocol::starts_with_ci(rest, scope)
                    && rest[scope.len()..].starts_with(|c: char| c.is_ascii_whitespace())
                {
                    rest = rest[scope.len()..].trim_start();
                    break;
                }
            }
            let target = "helios.resume_token";
            if crate::protocol::starts_with_ci(rest, target) {
                let after_name = &rest[target.len()..];
                let rhs = if let Some(s) = after_name.trim_start().strip_prefix('=') {
                    Some(s.trim())
                } else if after_name.starts_with(|c: char| c.is_ascii_whitespace()) {
                    let s = after_name.trim_start();
                    if crate::protocol::starts_with_ci(s, "TO")
                        && s[2..].starts_with(|c: char| c.is_ascii_whitespace())
                    {
                        Some(s[2..].trim())
                    } else {
                        None
                    }
                } else {
                    None
                };
                if let Some(raw_val) = rhs {
                    let unquoted = if raw_val.len() >= 2
                        && raw_val.starts_with('\'')
                        && raw_val.ends_with('\'')
                    {
                        Some(raw_val[1..raw_val.len() - 1].replace("''", "'"))
                    } else {
                        None
                    };
                    let is_default_reset = match &unquoted {
                        Some(s) => s.is_empty(),
                        None => raw_val.eq_ignore_ascii_case("DEFAULT"),
                    };
                    if is_default_reset {
                        session.required_min_lsn.store(0, Ordering::Release);
                        session.explicit_min_lsn.store(false, Ordering::Release);
                    } else {
                        let token_str = unquoted.as_deref().unwrap_or(raw_val);
                        let secret = state.causal_secret();
                        match crate::lsn::ResumeToken::decode_and_verify(
                            token_str,
                            secret.as_deref(),
                        ) {
                            Ok(tok) => {
                                session
                                    .required_min_lsn
                                    .fetch_max(tok.min_lsn, Ordering::AcqRel);
                                session.explicit_min_lsn.store(true, Ordering::Release);
                            }
                            Err(e) => {
                                return Some(Err(format!("invalid helios.resume_token: {e}")));
                            }
                        }
                    }
                    let mut reply = Vec::with_capacity(32);
                    let mut cc = BytesMut::new();
                    cc.extend_from_slice(b"SET\0");
                    reply.extend_from_slice(
                        &Message::new(MessageType::CommandComplete, cc).encode(),
                    );
                    reply.extend_from_slice(&Self::create_ready_for_query(
                        session.last_rfq_status.load(Ordering::Relaxed),
                    ));
                    return Some(Ok(reply));
                }
            }
        }

        None
    }

    async fn forward_simple_query_inner(
        fwd: ForwardCtx<'_>,
        msg: &Message,
        validated_query_end: Option<usize>,
        validated_sql: Option<Option<&str>>,
        pre_admitted: Option<&PreAdmittedSimple>,
    ) -> Result<(Option<String>, u64)> {
        let ForwardCtx {
            client,
            conns,
            current_node,
            reads,
            session,
            state,
            config,
            fault,
            continues_cycle,
        } = fwd;
        if validated_query_end.is_none()
            && !crate::protocol::valid_simple_query_payload(&msg.payload)
        {
            return Box::pin(async {
                let response = Self::create_fatal_response("08P01", "invalid simple Query payload");
                client
                    .write_all(&response)
                    .await
                    .map_err(|e| ProxyError::client_error(format!("Client write error: {}", e)))?;
                client.shutdown().await.map_err(|e| {
                    ProxyError::client_error(format!("Client shutdown error: {}", e))
                })?;
                Err(ProxyError::Protocol("invalid simple Query payload".into()))
            })
            .await;
        }
        // `[batch]` (W05-3): the client loop's verdict on coalescing this
        // statement, consumed here so a re-execution is never coalesced.
        let batch_eligible = Self::take_batch_eligible(session, state);
        // Lazily-memoized lexical classification: built once up front so the
        // rate-limit gate (`tx_end_exempt` and SQL cost estimation) reuses the
        // same `facts.sql` slice without an extra UTF-8 pass.
        let mut facts = match validated_sql {
            Some(sql) => StmtFacts::of_validated_query(msg, sql),
            None => StmtFacts::of_query(msg),
        };
        if continues_cycle.is_none() {
            let raw_sql = facts.sql;
            if explain_helios::may_be_explain_helios(raw_sql) {
                if let Some((fmt, inner_sql)) = explain_helios::parse_explain_helios(raw_sql) {
                    return Box::pin(async {
                        let report = Self::explain_for_session(session, state, config, &inner_sql);
                        let rfq = session.last_rfq_status.load(Ordering::Relaxed);
                        let wire = report.encode_pg_wire(fmt, rfq);
                        client.write_all(&wire).await.map_err(|e| {
                            ProxyError::client_error(format!("Client write error: {}", e))
                        })?;
                        Ok((None, wire.len() as u64))
                    })
                    .await;
                }
            }
            if Self::may_be_resume_token_sql(raw_sql) {
                if let Some(res) =
                    Box::pin(Self::maybe_handle_resume_token_sql(raw_sql, session, state)).await
                {
                    return Box::pin(async {
                        match res {
                            Ok(wire) => {
                                client.write_all(&wire).await.map_err(|e| {
                                    ProxyError::client_error(format!("Client write error: {}", e))
                                })?;
                                Ok((None, wire.len() as u64))
                            }
                            Err(reason) => {
                                let sent = Self::write_statement_refusal(
                                    client, session, "22023", &reason,
                                )
                                .await?;
                                Ok((None, sent))
                            }
                        }
                    })
                    .await;
                }
            }
        }
        let sharded = state
            .sharding
            .as_ref()
            .filter(|_| continues_cycle.is_none());
        if let Some(sharding) = sharded {
            let answered = Box::pin(Self::answer_shard_setting(
                client, facts.sql, sharding, session, config,
            ));
            if let Some(sent) = answered.await? {
                return Ok((None, sent));
            }
        }

        // Single canonical admission pipeline (Row 23): anomaly observation ->
        // WASM plugins (pre_query, rewrite, route) -> `[query_rewrite]` rules ->
        // `[multi_tenancy]` row filter -> `[rate_limit]` on final SQL.
        // Zero-cost fast path when no policy is active on `state`. If `client.rs`
        // already ran Stages 1–4 ahead of the tenant gate / lost-backend check,
        // finish Stage 5 (`[rate_limit]`) here on the final SQL without
        // re-running Stages 1–4.
        let mut plugin_override = RouteOverride::None;
        let mut admitted_msg: Option<Message> = None;
        if let Some(pre) = pre_admitted {
            plugin_override = pre.route.clone();
            #[cfg(feature = "rate-limiting")]
            if state.rate_limiter.is_some() {
                let rl_mode = match continues_cycle {
                    None => admission::RateLimitMode::Check,
                    Some(cycle) if cycle.runs => admission::RateLimitMode::Pace,
                    Some(_) => admission::RateLimitMode::Defer,
                };
                if let Err(refusal) = Box::pin(admission::admit_pg_rate_limit(
                    facts.sql, session, state, config, rl_mode,
                ))
                .await
                {
                    let sent = Box::pin(Self::write_statement_refusal(
                        client,
                        session,
                        refusal.sqlstate(),
                        &refusal.message,
                    ))
                    .await?;
                    return Ok((None, sent));
                }
            }
        } else if admission::any_policy_active(state) {
            let rl_absent = {
                #[cfg(feature = "rate-limiting")]
                {
                    state.rate_limiter.is_none()
                }
                #[cfg(not(feature = "rate-limiting"))]
                {
                    true
                }
            };
            if sharded.is_none() && !admission::any_transform_policy_active(state) && rl_absent {
                #[cfg(feature = "anomaly-detection")]
                if !facts.sql.is_empty() {
                    Self::record_anomaly_sql(facts.sql, state, session);
                }
            } else {
                let rl_mode = match continues_cycle {
                    None => admission::RateLimitMode::Check,
                    Some(cycle) if cycle.runs => admission::RateLimitMode::Pace,
                    Some(_) => admission::RateLimitMode::Defer,
                };
                let admitted = if sharded.is_some() {
                    Box::pin(admission::admit_sharded_statement(
                        facts.sql, session, state, config, rl_mode,
                    ))
                    .await
                } else {
                    Box::pin(admission::admit_pg_statement(
                        admission::AdmissionEntryPoint::PgSimple,
                        facts.sql,
                        session,
                        state,
                        config,
                        rl_mode,
                    ))
                    .await
                };
                match admitted {
                    Ok(admitted) => {
                        #[cfg(feature = "wasm-plugins")]
                        if continues_cycle.is_none() {
                            if let Some(bytes) = admitted.cached.as_deref() {
                                let status = session.last_rfq_status.load(Ordering::Relaxed);
                                match Self::synthesise_cached_response(bytes, status) {
                                    Ok(reply) => {
                                        Box::pin(client.write_all(&reply)).await.map_err(|e| {
                                            ProxyError::client_error(format!(
                                                "Client write error: {}",
                                                e
                                            ))
                                        })?;
                                        return Ok((None, reply.len() as u64));
                                    }
                                    Err(e) => {
                                        tracing::warn!(
                                            error = %e,
                                            "failed to synthesise cached response; falling back to backend"
                                        );
                                    }
                                }
                            }
                        }
                        let sql_changed = admitted.sql_changed();
                        plugin_override = admitted.route;
                        if admitted.rewritten_by_rule {
                            session.cycle_counted.store(false, Ordering::Relaxed);
                        }
                        if sql_changed {
                            session.tr_replay_tainted.store(true, Ordering::Relaxed);
                            admitted_msg = Some(
                                crate::protocol::QueryMessage {
                                    query: admitted.sql.into_owned(),
                                }
                                .encode(),
                            );
                        }
                    }
                    Err(refusal) => {
                        let sent = Box::pin(Self::write_statement_refusal(
                            client,
                            session,
                            refusal.sqlstate(),
                            &refusal.message,
                        ))
                        .await?;
                        return Ok((None, sent));
                    }
                }
            }
        }
        let admitted_ref = admitted_msg.as_ref().unwrap_or(msg);
        if admitted_msg.is_some() {
            facts = StmtFacts::of_query(admitted_ref);
        }

        let cycle = continues_cycle.filter(|cycle| conns.contains_key(cycle.node));
        if let Some(cycle) = cycle.filter(|_| state.sharding.is_some()) {
            let statement = [(facts.sql.to_string(), Vec::new())];
            Box::pin(Self::check_open_cycle(
                client, cycle.node, &statement, conns, session, state, config,
            ))
            .await?;
        }

        let default_is_write = facts.is_write();

        // A route plugin's branch answer moves the session (below).
        let plugin_branch = Self::plugin_branch(&plugin_override);

        // SQL-comment routing hints (feature + `[routing_hints] enabled`)
        // refine the override, recompute the write flag on the stripped SQL,
        // and may rewrite the message to drop the hint comment.
        #[cfg(feature = "routing-hints")]
        let SimpleRoute {
            route: route_override,
            is_write: default_is_write,
            forward: stripped_msg,
            branch: hint_branch,
            max_lag: hint_max_lag,
            min_lsn: hint_min_lsn,
            resume_token_err,
        } = Self::resolve_simple_route(
            admitted_ref,
            plugin_override,
            default_is_write,
            state,
            config,
        );
        #[cfg(not(feature = "routing-hints"))]
        let (
            route_override,
            stripped_msg,
            hint_branch,
            hint_max_lag,
            hint_min_lsn,
            resume_token_err,
        ) = (
            plugin_override,
            Option::<Message>::None,
            Option::<String>::None,
            Option::<Duration>::None,
            Option::<u64>::None,
            Option::<crate::lsn::CausalTokenError>::None,
        );
        if let Some(err) = resume_token_err {
            let sent = Box::pin(Self::write_statement_refusal(
                client,
                session,
                "22023",
                &format!("invalid helios.resume_token hint: {err}"),
            ))
            .await?;
            return Ok((None, sent));
        }
        let _query_lsn_guard = QueryMinLsnGuard::arm(session, hint_min_lsn);

        // A branch request (a `branch=` hint, an OADS RouteBranch action, else
        // the route plugin's answer) moves the session to that branch database
        // before the statement runs, or refuses the statement.
        #[cfg(feature = "oads")]
        let oads_branch = if state.oads_active() {
            session
                .oads_session_if_init()
                .and_then(|s| s.take_pending_branch())
        } else {
            None
        };
        #[cfg(not(feature = "oads"))]
        let oads_branch: Option<String> = None;
        if let Some(branch) = hint_branch.or(oads_branch).or(plugin_branch) {
            if let Err(refusal) = Box::pin(Self::switch_branch(
                &branch,
                continues_cycle.is_none(),
                conns,
                session,
                state,
                config,
            ))
            .await
            {
                let reply = Self::branch_refusal_reply(&refusal, session, true);
                Box::pin(client.write_all(&reply))
                    .await
                    .map_err(|e| ProxyError::client_error(format!("Client write error: {}", e)))?;
                return Ok((None, reply.len() as u64));
            }
        }

        let mut stmt_route = Self::route_by_override(&route_override, default_is_write);
        stmt_route.max_lag = hint_max_lag.filter(|_| !stmt_route.is_write);
        let placement = stmt_route.placement(config);
        let StmtRoute {
            is_write,
            forced: forced_target,
            standby_hint,
            ..
        } = stmt_route;

        // Read-your-writes: stamp the session on a write so subsequent reads
        // pin to the primary for the configured window.
        #[cfg(feature = "lag-routing")]
        if is_write && config.lag_routing.enabled {
            *session.last_write_at.write().await = Some(std::time::Instant::now());
        }

        // Forward the stripped message when routing-hints rewrote it, else the
        // admitted message (borrowed, no copy).
        let forward_msg = stripped_msg.as_ref().unwrap_or(admitted_ref);
        if stripped_msg.is_some() {
            facts = StmtFacts::of_query(forward_msg);
        }

        // Which shards run the final text: as on the extended protocol, the
        // rewrite rules and the tenant filter apply to it too.
        if sharded.is_some() {
            if let Some(res) = Box::pin(Self::handle_sharded_simple(
                client,
                conns,
                current_node,
                &facts,
                session,
                state,
                config,
            ))
            .await?
            {
                return Ok(res);
            }
        }

        // Whether the edge key below keeps whitespace and comments (a
        // HeliosDB backend was seen). Taken before forwarding: if the flag
        // is set meanwhile (this session's first backend dialed for the
        // read), the entry keyed the other way is not stored.
        #[cfg(feature = "edge-proxy")]
        let edge_verbatim = state
            .heliosdb_backend
            .load(std::sync::atomic::Ordering::Acquire);

        #[cfg(any(feature = "query-cache", feature = "edge-proxy"))]
        let any_cache_enabled = {
            #[cfg(feature = "query-cache")]
            let qc_on = state.query_cache.is_some();
            #[cfg(not(feature = "query-cache"))]
            let qc_on = false;
            #[cfg(feature = "edge-proxy")]
            let edge_on = config.edge.enabled;
            #[cfg(not(feature = "edge-proxy"))]
            let edge_on = false;
            qc_on || edge_on || state.cache_deps.is_some()
        };
        #[cfg(any(feature = "query-cache", feature = "edge-proxy"))]
        let cache_read_eligible = any_cache_enabled
            && !is_write
            && continues_cycle.is_none()
            && (config.cache.trust_backend_read_effects
                || crate::replay_sql::literal_scalar_select(facts.sql()));
        #[cfg(any(feature = "query-cache", feature = "edge-proxy"))]
        let cache_candidate = cache_read_eligible
            && !session.in_transaction.load(Ordering::Relaxed)
            && Self::result_cache_consulted(session, state, config);

        // Update per-lease result-cache eligibility before any cache can answer
        // this statement (fail-closed for taints; clearing effects such as
        // RESET ALL / COMMIT are deferred until the backend succeeds).
        #[cfg(feature = "query-cache")]
        if state.query_cache.is_some() {
            session.note_lease_statement_before(facts.sql());
        }

        // Edge cache: independent of the query-cache below — when both are
        // enabled the edge lookup runs first, so an edge hit returns before
        // the query-cache is consulted. On a miss the read's stamp/epoch is
        // taken BEFORE forwarding, so the store gate can reject the store if
        // an invalidation lands while the read is in flight.
        //
        // Session-state stickiness (F2): the shared cache cannot model
        // session-local execution context (SET search_path / SET ROLE / RLS
        // GUCs / temp objects). Any statement that leaves such state makes
        // the session permanently ineligible for edge lookup AND store —
        // conservative, but the alternative is cross-session wrong rows.
        #[cfg(feature = "edge-proxy")]
        if config.edge.enabled
            && !session
                .edge_ineligible
                .load(std::sync::atomic::Ordering::Relaxed)
            && (facts.leaves_session_state() || Self::cache_context_may_change(facts.sql()))
        {
            session
                .edge_ineligible
                .store(true, std::sync::atomic::Ordering::Relaxed);
        }

        // Neither cache answers (nor stores) a query that continues a cycle
        // the backend holds open: only the backend's reply settles it.
        //
        // Reads no tier of either result cache may look up, capture or
        // store (`cache_refuses`): one naming a system catalog relation, one
        // whose comment holds a time-travel clause, and one naming a table of
        // `[cache] exclude_tables`. Fail-closed scans of the forwarded text
        // (comments and literals included), only when one of the caches
        // would look the read up: a cacheable read outside an explicit
        // transaction and outside an open cycle, with the query cache
        // running or the edge cache on for this session. The cheap checks
        // come first, so with neither cache running the statement is never
        // classified (the facts' laziness contract).
        #[cfg(any(feature = "query-cache", feature = "edge-proxy"))]
        let cache_refused = cache_candidate
            && facts.is_cacheable_read(&state.volatile_scan)
            && Self::cache_refuses(state, facts.sql());
        // Preserve the public context-bypass counter even when the sticky
        // decision prevents obtaining an effective namespace below.
        #[cfg(feature = "query-cache")]
        if cache_read_eligible
            && !is_write
            && continues_cycle.is_none()
            && !cache_refused
            && state.query_cache.is_some()
            && session.cache_ineligible.load(Ordering::Relaxed)
            && !session.in_transaction.load(Ordering::Relaxed)
            && facts.is_cacheable_read(&state.volatile_scan)
        {
            state
                .metrics
                .policy
                .query_cache_context_bypassed
                .fetch_add(1, Ordering::Relaxed);
        }

        // Schema/workload routing: an analytical (OLAP) read prefers the
        // analytics nodes, a vector search the nodes tagged `vector`, and a
        // read of a table with a preferred node or rule prefers that target.
        #[cfg(feature = "schema-routing")]
        let placement = match state.schema_analyzer.as_ref() {
            Some(schema) if forced_target.is_none() && !is_write && continues_cycle.is_none() => {
                Self::schema_placement(schema, placement, Some(facts.sql), config)
            }
            _ => placement,
        };

        // Analytics: capture the forwarded SQL + start the latency timer only
        // when the analytics engine is actually active.
        let tenant_started = Self::tenant_latency_start(state);
        #[cfg(feature = "query-analytics")]
        let (analytics_sql, started) = if state.analytics.is_some() {
            // None for text that is not UTF-8.
            let sql = crate::protocol::query_text(&forward_msg.payload).map(str::to_string);
            (sql, Some(std::time::Instant::now()))
        } else {
            (None, None)
        };

        if is_write {
            reads.note_write(session);
            if config.lag_routing.causal_lsn
                && state.latest_primary_lsn.load(Ordering::Relaxed) > 0
                && !Self::is_pure_control_sql(facts.sql)
            {
                Self::note_write_lsn(session, state, config);
            }
            #[cfg(feature = "schema-routing")]
            if let Some(schema) = state.schema_analyzer.as_ref() {
                schema.note_statement(facts.sql);
            }
        }
        // A target a hint or a plugin names must be one of the configured nodes:
        // the proxy never dials an address a client or plugin made up.
        let forced_target = match forced_target.map(|f| Self::resolve_forced_target(config, &f)) {
            None => None,
            Some(Ok(address)) => Some(address),
            Some(Err(reason)) => {
                let sent = Box::pin(Self::write_statement_refusal(
                    client,
                    session,
                    UNKNOWN_TARGET_SQLSTATE,
                    &reason,
                ))
                .await?;
                return Ok((None, sent));
            }
        };
        // A query continuing an open cycle goes to the connection holding it
        // (only that backend's reply settles the cycle), wherever routing
        // would send a new one.
        let mut placed = false;
        // It runs on the nodes of its tag or not at all.
        let mut strict = false;
        let (mut target, mut offloaded) = match continues_cycle {
            Some(cycle) => {
                if let Some(e) = cycle.lost(conns, fault) {
                    return Err(e);
                }
                (cycle.node.to_string(), false)
            }
            None => match placement.filter(|_| !is_write && forced_target.is_none()) {
                Some(placement) => match Box::pin(Self::choose_placed_target(
                    &placement,
                    || {
                        reads.route_causal(session, state, config, standby_hint, || {
                            facts.is_standby_read(&state.tr_read_policy)
                        })
                    },
                    PlacedContext {
                        reads,
                        current_node,
                        session,
                        state,
                        config,
                    },
                ))
                .await?
                {
                    Placed::Target(target, offloaded) => {
                        placed = true;
                        strict = Self::only_on_placed(&placement, session)
                            && !Self::is_write_target(state, config, &target);
                        (target, offloaded)
                    }
                    Placed::Refused(reason) => {
                        return Box::pin(Self::refuse_placed_read(client, session, &reason, true))
                            .await;
                    }
                },
                None => {
                    let read_route = if is_write || forced_target.is_some() {
                        ReadRoute::Stay
                    } else {
                        reads.route_causal(session, state, config, standby_hint, || {
                            facts.is_standby_read(&state.tr_read_policy)
                        })
                    };
                    Self::choose_target_node(
                        is_write,
                        forced_target,
                        current_node,
                        read_route,
                        session,
                        state,
                        config,
                    )
                    .await?
                }
            },
        };
        tracing::debug!(target: "helios::routing", node = %target, is_write, offloaded, "routed simple query");
        if !offloaded && state.sharding.is_none() && session.in_transaction.load(Ordering::Relaxed)
        {
            if let Some(cur) = current_node.filter(|c| *c != target && conns.contains_key(*c)) {
                return Err(Self::abort_split_tx_target(conns, cur, fault));
            }
        }
        if offloaded {
            Self::drop_if_unusable(conns, &target);
        }

        // Circuit breaker: fast-fail when the chosen node's circuit is open
        // (not a query continuing a cycle that node holds open: its reply,
        // or its failure, settles that cycle).
        // A half-open circuit's probe holds its slot until this query is done.
        #[cfg(feature = "circuit-breaker")]
        let _probe = match continues_cycle {
            Some(_) => None,
            None => match Self::circuit_admit(state, &target) {
                Ok(probe) => probe,
                Err(mut resp) => {
                    resp.extend_from_slice(&Self::create_ready_for_query(
                        session.last_rfq_status.load(Ordering::Relaxed),
                    ));
                    Box::pin(client.write_all(&resp)).await.map_err(|e| {
                        ProxyError::client_error(format!("Client write error: {}", e))
                    })?;
                    return Ok((None, resp.len() as u64));
                }
            },
        };

        // `[batch]` (W05-3): an autocommit INSERT into a configured table may
        // run as part of one multi-row INSERT with other sessions', AFTER
        // `circuit_admit` so open circuits and half-open probe caps apply.
        if batch_eligible && is_write && !offloaded && continues_cycle.is_none() {
            if let Some(answered) = Box::pin(Self::coalesce_insert(
                super::batch_insert::CoalesceCtx {
                    client: &mut *client,
                    conns: &mut *conns,
                    target: &target,
                    reads,
                    session,
                    state,
                    config,
                    fault: &mut *fault,
                },
                forward_msg,
            ))
            .await?
            {
                return Ok(answered);
            }
        }

        // Whether this request leased the connection it ends up on (it was
        // not held before): a cache hit then parks it again as it was parked,
        // without the reset, unless settings were mirrored onto it
        // (`release_lease`).
        #[cfg(all(
            feature = "pool-modes",
            any(feature = "query-cache", feature = "edge-proxy")
        ))]
        let mut leased_here = !conns.contains_key(&target);
        // A connect/auth failure trips the breaker (and is propagated as today);
        // for an offloaded read the home serves it instead, which is not kept
        // waiting for a standby that is full.
        let wait = !offloaded || strict;
        if let Err(e) = Self::open_conn_boxed(conns, &target, session, config, state, wait).await {
            if strict {
                Self::record_backend_failure_class(
                    state,
                    &target,
                    Self::classify_proxy_error(&e),
                    &e.to_string(),
                );
                let reason = Self::placed_node_unusable(&target, &e.to_string());
                return Box::pin(Self::refuse_placed_read(client, session, &reason, true)).await;
            }
            if !Self::read_goes_home(offloaded, placed, &target, &e, state, config) {
                Self::record_backend_failure_class(
                    state,
                    &target,
                    Self::classify_proxy_error(&e),
                    &e.to_string(),
                );
                BackendFault::set(fault, &target, FaultPhase::NotDelivered, &e);
                return Err(e);
            }
            Box::pin(async {
                Self::offload_refused(state, session, &target, &e).await;
                offloaded = false;
                target = Self::choose_target_node(
                    false,
                    None,
                    current_node,
                    ReadRoute::Home,
                    session,
                    state,
                    config,
                )
                .await?
                .0;
                #[cfg(all(
                    feature = "pool-modes",
                    any(feature = "query-cache", feature = "edge-proxy")
                ))]
                {
                    leased_here = !conns.contains_key(&target);
                }
                if let Err(e) =
                    Self::ensure_conn_boxed(conns, &target, session, config, state).await
                {
                    Self::record_backend_failure_class(
                        state,
                        &target,
                        Self::classify_proxy_error(&e),
                        &e.to_string(),
                    );
                    BackendFault::set(fault, &target, FaultPhase::NotDelivered, &e);
                    return Err(e);
                }
                Ok::<(), ProxyError>(())
            })
            .await?;
        }
        if config.commit_outcome.enabled
            && config.commit_outcome.auto_create_table
            && !offloaded
            && continues_cycle.is_none()
            && session.last_rfq_status.load(Ordering::Relaxed) == b'I'
        {
            Box::pin(Self::ensure_commit_outcome_ready_cold(
                conns, &target, session, state, config, fault,
            ))
            .await?;
        }
        // An offloaded read runs with the session's settings mirrored onto
        // the standby connection; if that cannot be done, the home serves it.
        // A connection that once took mirrored settings and now serves as home
        // (a standby promoted since) is brought up to date the same way, but
        // never in the middle of a cycle it holds open (a SET there would end
        // that cycle).
        let stale_mirror =
            !offloaded && continues_cycle.is_none() && Self::mirror_stale(conns, &target, reads);
        let mut served_by_standby = offloaded;
        // Settings were mirrored onto the connection the request runs on.
        let mut mirrored = offloaded || stale_mirror;
        if mirrored
            && !Box::pin(Self::mirror_read_gucs(
                client, conns, &target, reads, session, state, config,
            ))
            .await
        {
            if let Some(answered) = Box::pin(async {
                if strict {
                    let why = "the session's settings could not be applied there";
                    let reason = Self::placed_node_unusable(&target, why);
                    return Self::refuse_placed_read(client, session, &reason, true)
                        .await
                        .map(Some);
                }
                served_by_standby = false;
                mirrored = false;
                target = Self::choose_target_node(
                    false,
                    None,
                    current_node,
                    ReadRoute::Home,
                    session,
                    state,
                    config,
                )
                .await?
                .0;
                #[cfg(all(
                    feature = "pool-modes",
                    any(feature = "query-cache", feature = "edge-proxy")
                ))]
                {
                    leased_here = !conns.contains_key(&target);
                }
                if let Err(e) =
                    Self::ensure_conn_boxed(conns, &target, session, config, state).await
                {
                    Self::record_backend_failure_class(
                        state,
                        &target,
                        Self::classify_proxy_error(&e),
                        &e.to_string(),
                    );
                    BackendFault::set(fault, &target, FaultPhase::NotDelivered, &e);
                    return Err(e);
                }
                Ok(None)
            })
            .await?
            {
                return Ok(answered);
            }
        }
        if served_by_standby {
            state
                .metrics
                .reads_offloaded
                .fetch_add(1, Ordering::Relaxed);
        } else if stale_mirror {
            Self::mirror_now_home(conns, &target);
        }
        // Only the settings proof (or nothing) has reached a connection this
        // request leased and mirrored nothing onto.
        #[cfg(all(
            feature = "pool-modes",
            any(feature = "query-cache", feature = "edge-proxy")
        ))]
        let untouched_lease = leased_here && !mirrored;
        #[cfg(not(all(
            feature = "pool-modes",
            any(feature = "query-cache", feature = "edge-proxy")
        )))]
        let _ = mirrored;
        // A shared result must use the effective settings of the exact
        // backend that would execute it, after routing and GUC mirroring.
        #[cfg(any(feature = "query-cache", feature = "edge-proxy"))]
        let effective_namespace = if cache_read_eligible
            && !is_write
            && continues_cycle.is_none()
            && !cache_refused
            && Self::cache_scope_eligible(session, state, config)
            && !session.in_transaction.load(Ordering::Relaxed)
            && facts.is_cacheable_read(&state.volatile_scan)
        {
            match Box::pin(Self::cache_backend_namespace(
                client,
                conns.get_mut(&target).expect("just ensured"),
                session,
                state,
                &target,
            ))
            .await
            {
                Ok(super::cache_scope::BackendCacheScope::Verified(scope)) => Some(scope),
                Ok(super::cache_scope::BackendCacheScope::Unsupported) => None,
                Ok(super::cache_scope::BackendCacheScope::RejectedLost(response)) => {
                    let publication = Self::write_scope_rejection(
                        client,
                        &response,
                        state.limits.client_write_timeout,
                    )
                    .await;
                    // Cleanup must happen even when the client cannot accept
                    // the rejection that preceded this lost backend boundary.
                    Box::pin(Self::abandon_conn(conns, &target, session, state)).await;
                    publication?;
                    // No backend fault: the client loop closes this connection
                    // without retrying a cancelled/refused business request.
                    return Err(ProxyError::Connection(
                        "backend scope rejected the request before its response boundary was lost"
                            .to_string(),
                    ));
                }
                Ok(super::cache_scope::BackendCacheScope::Rejected(response)) => {
                    // The business SQL never reached the backend. A rejected
                    // proof (especially cancellation) is terminal: no backend
                    // fault is set, so TR cannot re-execute this request.
                    Self::write_scope_rejection(
                        client,
                        &response,
                        state.limits.client_write_timeout,
                    )
                    .await?;
                    Self::tally_frames(session, &response);
                    Self::note_ready_for_query(session, b'I', true);
                    return Ok((Some(target), response.len() as u64));
                }
                Err(e) => {
                    Self::send_failed(conns, &target, &e, session, state);
                    BackendFault::set(fault, &target, FaultPhase::NotDelivered, &e);
                    Box::pin(Self::abandon_conn(conns, &target, session, state)).await;
                    return Err(e);
                }
            }
        } else {
            None
        };

        #[cfg(feature = "edge-proxy")]
        type EdgeCtx = (
            crate::edge::CacheKey,
            Vec<String>,
            u64,
            u64,
            std::time::Duration,
        );
        #[cfg(feature = "edge-proxy")]
        let mut edge_ctx: Option<Box<EdgeCtx>> = if !cache_read_eligible
            || is_write
            || continues_cycle.is_some()
            || !config.edge.enabled
            || cache_refused
            || session
                .edge_ineligible
                .load(std::sync::atomic::Ordering::Relaxed)
        {
            None
        } else if let Some(namespace) = effective_namespace {
            let sql = facts.sql();
            // Same gate as the query-cache: a plain deterministic SELECT, and
            // never mid-transaction (visibility would be wrong).
            if facts.is_cacheable_read(&state.volatile_scan)
                && !session
                    .in_transaction
                    .load(std::sync::atomic::Ordering::Relaxed)
            {
                match Box::pin(async {
                    // Tenant identity + result-affecting startup params
                    // (TimeZone, options=-c..., extra_float_digits, ...) all
                    // partition the key: identical SQL under a different
                    // session environment must not share a slot.
                    let (database, user, mut session_vars) = {
                        let vars = session.variables.read().await;
                        let database = vars
                            .get("database")
                            .cloned()
                            .unwrap_or_else(|| "default".to_string());
                        let user = vars.get("user").cloned().unwrap_or_default();
                        let mut rest: Vec<(String, String)> = vars
                            .iter()
                            .filter(|(k, _)| k.as_str() != "database" && k.as_str() != "user")
                            .map(|(k, v)| (k.clone(), v.clone()))
                            .collect();
                        rest.sort();
                        (database, user, rest)
                    };
                    // The synthetic key is internal; it also separates startup
                    // parameters whose names happen to match it.
                    if namespace != [0; 32] {
                        session_vars.push((
                            "__helios_effective_backend_scope".to_string(),
                            format!("{namespace:02x?}"),
                        ));
                    }
                    let fp = crate::edge::fingerprint::analyze_with(
                        sql,
                        &database,
                        &user,
                        &session_vars,
                        edge_verbatim,
                    );
                    // A proven integer literal has no backend relation dependency.
                    // Every other table-free shape still declines caching.
                    if fp.tables.is_empty() && !crate::replay_sql::literal_scalar_select(sql) {
                        return Ok::<_, ProxyError>(Ok(None));
                    }
                    let key = crate::edge::CacheKey {
                        fingerprint: fp.fingerprint,
                        params_hash: fp.params_hash,
                        database,
                        user,
                    };
                    if let Some(entry) = state.edge_cache.get(&key) {
                        tracing::debug!(target: "helios::edge", "edge cache hit");
                        client.write_all(&entry.response_bytes).await.map_err(|e| {
                            ProxyError::client_error(format!("Client write error: {}", e))
                        })?;
                        // Scope verification leased this exact target. A hit
                        // still returns no business-query node, but must not
                        // pin its transaction/statement pool lease.
                        #[cfg(feature = "pool-modes")]
                        Self::release_lease(
                            conns,
                            Some(&target),
                            session,
                            state,
                            config,
                            untouched_lease,
                        )
                        .await;
                        return Ok(Err((None, entry.response_bytes.len() as u64)));
                    }
                    // Miss: stamp the read before it reaches a backend, in
                    // the INVALIDATION clock's domain. Home role: mint from
                    // the local counter (the same clock that versions
                    // writes). Edge role: writes are versioned by the HOME,
                    // so stamp with the last observed home version — any
                    // later home write mints a strictly greater version and
                    // always sweeps this entry; the store race is closed by
                    // the invalidation-epoch snapshot instead of the hwm.
                    let (read_version, inval_epoch) =
                        if config.edge.role == crate::edge::EdgeRole::Edge {
                            (
                                state.edge_cache.observed_home_version(),
                                state.edge_cache.invalidation_epoch(),
                            )
                        } else {
                            (state.edge_cache.next_version(), 0)
                        };
                    // A shorter `[[cache.tables]]` TTL of a table the read
                    // names caps the entry (fail-closed text scan).
                    let default_ttl = config.edge.default_ttl();
                    let ttl = state
                        .edge_table_ttls
                        .as_ref()
                        .and_then(|t| t.min_in(sql))
                        .map_or(default_ttl, |t| t.min(default_ttl));
                    Ok(Ok(Some(Box::new((
                        key,
                        fp.tables,
                        read_version,
                        inval_epoch,
                        ttl,
                    )))))
                })
                .await?
                {
                    Ok(ctx) => ctx,
                    Err(hit) => return Ok(hit),
                }
            } else {
                None
            }
        } else {
            None
        };

        // Query cache: on a cacheable read, a hit is served from cache with no
        // backend round-trip; on a miss we keep the context to store the result.
        // The lookup's hint parse + normalization are carried over to the
        // store below (`put_prepared`), so a miss+store normalizes the SQL
        // once instead of twice. A `cache=skip` read keeps no context, so no
        // capture is armed for it.
        #[cfg(feature = "query-cache")]
        let mut cache_ctx: Option<
            Box<(crate::cache::CacheContext, crate::cache::QueryPrep)>,
        > = if !cache_read_eligible || is_write || continues_cycle.is_some() || cache_refused {
            None
        } else if let (Some(qc), Some(namespace)) =
            (state.query_cache.as_ref(), effective_namespace)
        {
            let sql = facts.sql();
            match Box::pin(async {
                match Self::cacheable_read_ctx(
                    session,
                    facts.is_cacheable_read(&state.volatile_scan),
                )
                .await
                .and_then(|mut ctx| {
                    Self::apply_tenant_cache_tier(session, state, &mut ctx).then_some(ctx)
                }) {
                    Some(ctx) => {
                        // [routing_hints] strip_hints, a rewrite or the tenant
                        // transform may have removed the client's cache hints
                        // from the forwarded text: read them from the client's
                        // own text as well.
                        let client_sql = pre_admitted
                            .and_then(|p| p.original_sql.as_deref())
                            .or_else(|| {
                                (!std::ptr::eq(forward_msg, msg))
                                    .then(|| crate::protocol::query_text(&msg.payload))
                                    .flatten()
                            });
                        Self::cache_use_namespace(session, qc, namespace);
                        let (mut lookup, mut prep) =
                            Box::pin(qc.get_scoped(sql, client_sql, &ctx, &namespace)).await;
                        if let Some(wait) = prep.take_flight_wait() {
                            (lookup, prep) = Box::pin(qc.follow_flight(
                                wait,
                                (sql, client_sql, None),
                                &ctx,
                                &namespace,
                                false,
                            ))
                            .await;
                        }
                        if let crate::cache::CacheLookup::Hit { result, level } = lookup {
                            tracing::debug!(target: "helios::cache", level = %level, "cache hit");
                            client.write_all(&result.data).await.map_err(|e| {
                                ProxyError::client_error(format!("Client write error: {}", e))
                            })?;
                            // Scope verification leased this exact target. A hit
                            // still returns no business-query node, but must not
                            // pin its transaction/statement pool lease.
                            #[cfg(feature = "pool-modes")]
                            Self::release_lease(
                                conns,
                                Some(&target),
                                session,
                                state,
                                config,
                                untouched_lease,
                            )
                            .await;
                            return Ok::<_, ProxyError>(Err((None, result.data.len() as u64)));
                        }
                        Ok(Ok(prep.storable().then(|| Box::new((ctx, prep)))))
                    }
                    None => Ok(Ok(None)),
                }
            })
            .await?
            {
                Ok(ctx) => ctx,
                Err(hit) => return Ok(hit),
            }
        } else {
            None
        };

        // PX-F05 (`[cache] dependency_resolution`): merge known catalog
        // dependencies before fetch, pre-flight refuse when configured with
        // `dependency_resolution_unsupported = "refuse"`, and carry pending
        // spellings to the post-miss store exchange.
        #[cfg(any(feature = "query-cache", feature = "edge-proxy"))]
        let deps = {
            #[cfg(feature = "query-cache")]
            let query_fill = cache_ctx.is_some();
            #[cfg(not(feature = "query-cache"))]
            let query_fill = false;
            #[cfg(feature = "edge-proxy")]
            let edge_fill = edge_ctx.is_some();
            #[cfg(not(feature = "edge-proxy"))]
            let edge_fill = false;
            let refuse_check = state.cache_deps.as_ref().is_some_and(|m| {
                m.unsupported_mode() == crate::config::DependencyResolutionUnsupported::Refuse
            }) && cache_read_eligible
                && !is_write
                && continues_cycle.is_none()
                && !cache_refused
                && facts.is_cacheable_read(&state.volatile_scan)
                && !session
                    .in_transaction
                    .load(std::sync::atomic::Ordering::Relaxed);
            let mut deps = effective_namespace
                .filter(|_| ((query_fill || edge_fill) && !served_by_standby) || refuse_check)
                .and_then(|scope| Self::cache_deps_lookup(state, facts.sql(), &scope));
            if deps.is_some() {
                if let Some(refused_reply) = Box::pin(async {
                    let refused = match Box::pin(Self::cache_deps_preflight_refuse(
                        client,
                        conns.get_mut(&target).expect("just ensured"),
                        session,
                        state,
                        config,
                        &target,
                        &mut deps,
                    ))
                    .await
                    {
                        Ok(refused) => refused,
                        Err(e) => {
                            Self::send_failed(conns, &target, &e, session, state);
                            BackendFault::set(fault, &target, FaultPhase::NotDelivered, &e);
                            Box::pin(Self::abandon_conn(conns, &target, session, state)).await;
                            return Err(e);
                        }
                    };
                    if refused {
                        let response = super::cache_deps::unsupported_refuse_frames();
                        Self::write_scope_rejection(
                            client,
                            &response,
                            state.limits.client_write_timeout,
                        )
                        .await?;
                        Self::tally_frames(session, &response);
                        Self::note_ready_for_query(session, b'I', true);
                        return Ok(Some((Some(target.clone()), response.len() as u64)));
                    }
                    Ok::<_, ProxyError>(None)
                })
                .await?
                {
                    return Ok(refused_reply);
                }
            }
            deps.map(Box::new)
        };
        #[cfg(feature = "query-cache")]
        if let (Some(lookup), Some(qc)) = (deps.as_deref(), state.query_cache.as_ref()) {
            if cache_ctx
                .as_deref_mut()
                .is_some_and(|(_, prep)| !lookup.apply_query(qc, prep))
            {
                cache_ctx = None;
            }
        }
        #[cfg(feature = "edge-proxy")]
        if let Some(lookup) = deps.as_deref() {
            if edge_ctx
                .as_deref_mut()
                .is_some_and(|(_, tables, ..)| !lookup.apply_edge(tables))
            {
                edge_ctx = None;
            }
        }

        let _inflight = matches!(
            config.load_balancer.read_strategy,
            Strategy::LeastConnections | Strategy::PowerOfTwo
        )
        .then(|| state.node_slots.track_inflight(&target));
        // `[pool_mode] prepared_statement_mode = "track"`: a SQL-prepared
        // statement the request uses that this connection lacks is prepared
        // here first (never inside a cycle the connection holds open). Only
        // look up `conns` when the session actually has live SQL-prepared
        // statements so the common path performs a single `get_mut` below.
        if continues_cycle.is_none()
            && session
                .sql_prepared_live
                .load(std::sync::atomic::Ordering::Relaxed)
        {
            let backend = conns.get_mut(&target).expect("just ensured");
            let prepared = async {
                Box::pin(Self::finish_pending_backend_frames(
                    client, backend, session, state,
                ))
                .await?;
                Self::reprepare_sql(backend, &[facts.sql], session, state).await
            };
            if let Err(e) = Box::pin(prepared).await {
                Self::send_failed(conns, &target, &e, session, state);
                BackendFault::set(fault, &target, FaultPhase::NotDelivered, &e);
                conns.remove(&target);
                return Err(e);
            }
        }
        #[cfg(any(feature = "query-cache", feature = "edge-proxy"))]
        struct SimpleCaptureOk {
            sent: u64,
            captured: Vec<u8>,
            rows: usize,
            scope_stable: bool,
            scope_probe_failed: bool,
            resolver_reply: Option<crate::catalog::deps::ResolverReply>,
        }
        enum SimpleRelayOutcome {
            WriteErr(String),
            #[cfg(any(feature = "query-cache", feature = "edge-proxy"))]
            CaptureOk(Box<SimpleCaptureOk>),
            StreamOk(u64),
            StreamErr(ResponseFailure),
        }
        // Single `conns.get_mut(&target)` covering dirty flags, write,
        // `unprobed = false`, and response streaming on the common path.
        let relay_outcome = {
            let backend = conns.get_mut(&target).expect("just ensured");

            // Conditional-reset bookkeeping: if this statement is not provably
            // session-neutral, mark the connection dirty so it is fully reset (not
            // clean-skipped) when parked. Still evaluated only when the
            // optimisation is enabled and the connection is not already dirty (one
            // O(len) scan at most, until the first dirtying statement) — the facts
            // memo just means the edge gate above, when it is also on, shares that
            // one scan instead of doing its own.
            #[cfg(feature = "pool-modes")]
            let has_pool = state.backend_pool.is_some();
            // Flush any deferred owner-change reset for the *previous* borrower
            // BEFORE marking dirty flags for the *current* statement; otherwise
            // clearing flags after `reset_backend_for_owner` would erase the
            // current statement's dirty mark (e.g., `DO $$ set_config(...) $$`).
            #[cfg(feature = "pool-modes")]
            let owner_reset_err = if has_pool
                && config.pool_mode.reset_on_owner_change
                && backend.pending_owner_reset
            {
                let base = config.pool_mode.reset_query.trim();
                let base = if base.is_empty() { "DISCARD ALL" } else { base };
                let role_reset = backend.owner_role_changed || backend.applied_guc_role;
                match Box::pin(Self::reset_backend_for_owner(
                    &mut backend.stream,
                    base,
                    role_reset,
                    state.limits.backend_write_timeout,
                    state.limits.max_backend_frame_bytes,
                ))
                .await
                {
                    Ok(_) => {
                        backend.pending_owner_reset = false;
                        backend.owner_role_changed = false;
                        backend.dirty = false;
                        backend.non_guc_dirty = false;
                        backend.session_locks = false;
                        backend.prepared.clear();
                        backend.prepared_sigs_clear();
                        backend.stale.clear();
                        None
                    }
                    Err(e) => Some(format!("Backend owner-change reset error: {e}")),
                }
            } else {
                None
            };
            #[cfg(not(feature = "pool-modes"))]
            let owner_reset_err: Option<String> = None;

            #[cfg(feature = "pool-modes")]
            if owner_reset_err.is_none()
                && has_pool
                && (config.pool_mode.skip_clean_reset
                    || config.pool_mode.multiplex_session_settings
                    || config.pool_mode.reset_on_owner_change)
                && (!backend.dirty || !backend.non_guc_dirty || !backend.owner_role_changed)
            {
                let opaque = Self::sql_may_call_opaque_function(facts.sql());
                if opaque {
                    backend.dirty = true;
                    backend.non_guc_dirty = true;
                    backend.owner_role_changed = true;
                } else if facts.leaves_session_state() {
                    if config.pool_mode.skip_clean_reset || config.pool_mode.reset_on_owner_change {
                        backend.dirty = true;
                    }
                    if (config.pool_mode.multiplex_session_settings
                        || config.pool_mode.reset_on_owner_change)
                        && !backend.non_guc_dirty
                        && !(config.pool_mode.multiplex_session_settings
                            && Self::is_pure_tracked_guc_query(facts.sql()))
                    {
                        backend.non_guc_dirty = true;
                    }
                }
            }

            // The Query destroys whatever unnamed statement and portal the socket
            // holds (a failed write drops the socket): an identical unnamed Parse
            // after it must reach the backend again. It also retires the
            // connection's settings proof, unless it is the read just proven
            // (a cacheable read leaves the settings as they were).
            #[cfg(any(feature = "query-cache", feature = "edge-proxy"))]
            let keeps_settings = effective_namespace.is_some();
            #[cfg(not(any(feature = "query-cache", feature = "edge-proxy")))]
            let keeps_settings = false;
            if keeps_settings {
                backend.unnamed_destroyed_keeping_settings();
            } else {
                backend.unnamed_destroyed();
            }

            let backend_err = if let Some(msg) = owner_reset_err {
                Some(msg)
            } else {
                match tokio::time::timeout(
                    state.limits.backend_write_timeout,
                    super::vectored_io::write_pg_frame_small_or_vectored(
                        &mut backend.stream,
                        forward_msg.msg_type.to_tag(),
                        &forward_msg.payload,
                    ),
                )
                .await
                {
                    Ok(Ok(())) => None,
                    Ok(Err(e)) => Some(format!("Backend write error: {}", e)),
                    Err(_) => Some("Backend write timeout".to_string()),
                }
            };
            if let Some(msg) = backend_err {
                SimpleRelayOutcome::WriteErr(msg)
            } else {
                // Delivered: a failure from here on is not a stale pooled socket's.
                backend.unprobed = false;

                // TR-09: a read the proxy may re-execute can be held until its
                // ReadyForQuery (opt-in), so a fault before then retries it.
                let hold = Self::tr_hold_bytes(session, state, || {
                    Self::tr_classify(facts.sql, &state.tr_read_policy)
                });

                // TR-07: register the statement the backend is now executing so the
                // relay collects its outcome (writes, COPY and transaction control
                // only — reads register nothing and arm nothing).
                if config.tr_enabled || Self::cache_needs_capture(state) {
                    let starts_cycle = continues_cycle.is_none();
                    if facts.sql.is_empty() {
                        let payload = &forward_msg.payload;
                        Self::journal_register_unreadable(session, payload, starts_cycle);
                    } else {
                        Self::journal_register_simple_cycle(session, facts.sql, starts_cycle);
                    }
                }
                // C-02 for what the capture cannot see: a `;` in a backend-ambiguous
                // rest (`sql_text::ambiguous_rest`).
                #[cfg(feature = "query-cache")]
                if state.table_generations.is_some()
                    && facts.has_interior_semicolon()
                    && crate::sql_text::ambiguous_rest(facts.sql())
                        .is_some_and(|rest| rest.contains(';'))
                {
                    session
                        .cache_unseen_write
                        .store(true, std::sync::atomic::Ordering::Relaxed);
                }

                #[cfg(any(feature = "query-analytics", feature = "circuit-breaker"))]
                let notes = Self::notes_responses(state);
                #[cfg(any(feature = "query-analytics", feature = "circuit-breaker"))]
                if notes {
                    Self::response_note_start(session);
                }

                #[cfg(any(feature = "query-cache", feature = "edge-proxy"))]
                let use_capture = {
                    #[cfg(feature = "query-cache")]
                    let qc_wants =
                        cache_ctx.is_some() && state.query_cache.is_some() && !served_by_standby;
                    #[cfg(not(feature = "query-cache"))]
                    let qc_wants = false;
                    #[cfg(feature = "edge-proxy")]
                    let edge_wants = edge_ctx.is_some() && !served_by_standby;
                    #[cfg(not(feature = "edge-proxy"))]
                    let edge_wants = false;
                    (qc_wants || edge_wants) && backend.response_buf.is_empty()
                };
                #[cfg(not(any(feature = "query-cache", feature = "edge-proxy")))]
                let use_capture = false;

                #[cfg(any(feature = "query-cache", feature = "edge-proxy"))]
                if use_capture {
                    let max_capture = state.live_config.load().cache.max_cacheable_response_bytes;
                    #[cfg(feature = "oads")]
                    let oads_reg = state.load_oads();
                    match Box::pin(Self::stream_until_ready_capture_buffered(
                        client,
                        &mut backend.stream,
                        &mut backend.response_buf,
                        session,
                        RelayLimits {
                            hold_bytes: hold,
                            #[cfg(any(feature = "query-analytics", feature = "circuit-breaker"))]
                            note_errors: notes,
                            ..state.limits.relay()
                        },
                        max_capture,
                        &state.metrics,
                        #[cfg(feature = "oads")]
                        oads_reg.as_deref(),
                        #[cfg(feature = "oads")]
                        &state.latest_primary_lsn,
                    ))
                    .await
                    {
                        Ok((sent, captured, cacheable, rows)) => {
                            let mut scope_probe_failed = false;
                            let mut resolver_reply = None;
                            let scope_stable = if cache_read_eligible
                                && cacheable
                                && !captured.is_empty()
                            {
                                match Box::pin(Self::cache_backend_exchange(
                                    client,
                                    backend,
                                    session,
                                    state,
                                    &target,
                                    deps.as_ref().and_then(|d| d.resolver()),
                                ))
                                .await
                                {
                                    Ok((
                                        super::cache_scope::BackendCacheScope::Verified(namespace),
                                        reply,
                                    )) => {
                                        resolver_reply = reply;
                                        Some(namespace) == effective_namespace
                                    }
                                    Ok((
                                        super::cache_scope::BackendCacheScope::Unsupported
                                        | super::cache_scope::BackendCacheScope::Rejected(_),
                                        _,
                                    )) => false,
                                    Ok((
                                        super::cache_scope::BackendCacheScope::RejectedLost(_),
                                        _,
                                    )) => {
                                        scope_probe_failed = true;
                                        false
                                    }
                                    Err(e) => {
                                        Self::record_backend_failure_class(
                                            state,
                                            &target,
                                            Self::classify_proxy_error(&e),
                                            &e.to_string(),
                                        );
                                        scope_probe_failed = true;
                                        false
                                    }
                                }
                            } else {
                                false
                            };
                            SimpleRelayOutcome::CaptureOk(Box::new(SimpleCaptureOk {
                                sent,
                                captured,
                                rows,
                                scope_stable,
                                scope_probe_failed,
                                resolver_reply,
                            }))
                        }
                        Err(e) => SimpleRelayOutcome::StreamErr(e),
                    }
                } else {
                    match Self::stream_until_ready_buffered(
                        client,
                        &mut backend.stream,
                        &mut backend.response_buf,
                        session,
                        state,
                        hold,
                    )
                    .await
                    {
                        Ok(sent) => SimpleRelayOutcome::StreamOk(sent),
                        Err(e) => SimpleRelayOutcome::StreamErr(e),
                    }
                }
                #[cfg(not(any(feature = "query-cache", feature = "edge-proxy")))]
                {
                    let _ = use_capture;
                    match Self::stream_until_ready_buffered(
                        client,
                        &mut backend.stream,
                        &mut backend.response_buf,
                        session,
                        state,
                        hold,
                    )
                    .await
                    {
                        Ok(sent) => SimpleRelayOutcome::StreamOk(sent),
                        Err(e) => SimpleRelayOutcome::StreamErr(e),
                    }
                }
            }
        };

        #[cfg(any(feature = "query-analytics", feature = "circuit-breaker"))]
        let notes = Self::notes_responses(state);

        match relay_outcome {
            SimpleRelayOutcome::WriteErr(msg) => {
                let e = ProxyError::Network(msg);
                Self::send_failed(conns, &target, &e, session, state);
                BackendFault::set(fault, &target, FaultPhase::NotDelivered, &e);
                Box::pin(Self::drop_undelivered(
                    conns,
                    &target,
                    continues_cycle.is_some(),
                    session,
                    state,
                ))
                .await;
                Err(e)
            }
            #[cfg(any(feature = "query-cache", feature = "edge-proxy"))]
            SimpleRelayOutcome::CaptureOk(ok) => {
                Box::pin(async {
                    let SimpleCaptureOk {
                        sent,
                        captured,
                        rows,
                        scope_stable,
                        scope_probe_failed,
                        resolver_reply,
                    } = *ok;
                    #[cfg(not(any(feature = "query-cache", feature = "query-analytics")))]
                    let _ = rows;
                    #[cfg(any(feature = "query-analytics", feature = "circuit-breaker"))]
                    let note = if notes {
                        Self::response_note_take(session)
                    } else {
                        super::policy::ResponseNote::default()
                    };
                    #[cfg(feature = "circuit-breaker")]
                    Self::circuit_record_response(state, &target, &note);
                    // One conversion; both caches then share the refcounted buffer (no per-miss memcpy, F20).
                    let body = Self::captured_body(captured);
                    let deps_store = match deps.as_deref() {
                        Some(lookup) if scope_stable => {
                            Box::pin(Self::cache_deps_settle(
                                state,
                                config,
                                lookup,
                                resolver_reply,
                            ))
                            .await
                        }
                        _ => super::cache_deps::DepsStore::Store {
                            resolved: Vec::new(),
                            opaque: false,
                        },
                    };
                    #[cfg(feature = "edge-proxy")]
                    if let Some(edge) = edge_ctx {
                        let (key, mut tables, read_version, inval_epoch, ttl) = *edge;
                        let keyed_as_now = edge_verbatim
                            || !state
                                .heliosdb_backend
                                .load(std::sync::atomic::Ordering::Acquire);
                        if scope_stable && keyed_as_now && deps_store.edge_may_store(&mut tables) {
                            let entry = crate::edge::CacheEntry {
                                version: read_version,
                                response_bytes: body.clone(),
                                tables,
                                expires_at: std::time::Instant::now() + ttl,
                            };
                            let stored = if config.edge.role == crate::edge::EdgeRole::Edge {
                                state.edge_cache.insert_if_epoch(key, entry, inval_epoch)
                            } else {
                                state.edge_cache.insert_if_fresh(key, entry)
                            };
                            if !stored {
                                tracing::debug!(
                                    target: "helios::edge",
                                    "edge store skipped — invalidation raced the read"
                                );
                            }
                        }
                    }
                    #[cfg(feature = "query-cache")]
                    if let (Some(ctx_prep), Some(qc)) =
                        (cache_ctx.as_deref(), state.query_cache.as_ref())
                    {
                        let (ctx, prep) = ctx_prep;
                        if scope_stable && deps_store.query_may_store(qc, prep) {
                            Box::pin(qc.put_prepared(
                                facts.sql,
                                ctx,
                                prep,
                                body.clone(),
                                rows,
                                std::time::Duration::ZERO,
                            ))
                            .await;
                        }
                    }
                    let _ = body;
                    if scope_probe_failed {
                        Box::pin(Self::abandon_conn(conns, &target, session, state)).await;
                    }
                    #[cfg(feature = "pool-modes")]
                    if state.backend_pool.is_some()
                        && !scope_probe_failed
                        && config.pool_mode.reset_on_owner_change
                        && !session.last_response_error.load(Ordering::Relaxed)
                        && super::sql_prepared::may_change(facts.sql())
                    {
                        if let Some(bc) = conns.get_mut(&target) {
                            Self::apply_simple_prepared_effects(bc, facts.sql());
                        }
                    }
                    // TR-07: the capture relay has no journal handle; reconcile
                    // the transaction state from the status it recorded.
                    Self::journal_observe_status(session, state).await;
                    Self::tenant_latency_record(state, session, tenant_started);
                    #[cfg(feature = "query-analytics")]
                    if let (Some(sql), Some(started)) = (analytics_sql.as_deref(), started) {
                        Box::pin(Self::record_analytics(
                            state,
                            session,
                            sql,
                            &target,
                            started.elapsed(),
                            rows as u64,
                            Self::analytics_error(&note),
                        ))
                        .await;
                    }
                    Ok((Some(target), sent))
                })
                .await
            }
            SimpleRelayOutcome::StreamOk(sent) => {
                Self::tenant_latency_record(state, session, tenant_started);
                #[cfg(any(feature = "query-analytics", feature = "circuit-breaker"))]
                let note = if notes {
                    Self::response_note_take(session)
                } else {
                    super::policy::ResponseNote::default()
                };
                #[cfg(feature = "circuit-breaker")]
                Self::circuit_record_response(state, &target, &note);
                #[cfg(all(feature = "query-analytics", not(feature = "circuit-breaker")))]
                let _ = &note;
                #[cfg(feature = "edge-proxy")]
                if config.edge.enabled && !config.tr_enabled {
                    let sql = facts.sql();
                    if Self::edge_write_needs_invalidation(
                        is_write,
                        sql,
                        facts.has_interior_semicolon(),
                    ) {
                        let tables = crate::edge::fingerprint::write_tables(sql);
                        if session
                            .copy_in_progress
                            .load(std::sync::atomic::Ordering::Relaxed)
                        {
                            *session
                                .pending_edge_copy_tables
                                .lock()
                                .unwrap_or_else(|e| e.into_inner()) = Some(tables);
                        } else {
                            Box::pin(Self::edge_invalidate_write(state, config, tables)).await;
                        }
                    }
                }
                #[cfg(feature = "query-analytics")]
                if let (Some(sql), Some(started)) = (analytics_sql.as_deref(), started) {
                    Box::pin(Self::record_analytics(
                        state,
                        session,
                        sql,
                        &target,
                        started.elapsed(),
                        note.rows,
                        Self::analytics_error(&note),
                    ))
                    .await;
                }
                #[cfg(feature = "pool-modes")]
                if state.backend_pool.is_some()
                    && config.pool_mode.reset_on_owner_change
                    && !session.last_response_error.load(Ordering::Relaxed)
                    && super::sql_prepared::may_change(facts.sql())
                {
                    if let Some(bc) = conns.get_mut(&target) {
                        Self::apply_simple_prepared_effects(bc, facts.sql());
                    }
                }
                Ok((Some(target), sent))
            }
            SimpleRelayOutcome::StreamErr(e) => {
                Self::tenant_latency_record(state, session, tenant_started);
                #[cfg(any(feature = "query-analytics", feature = "circuit-breaker"))]
                let note = if notes {
                    Self::response_note_take(session)
                } else {
                    super::policy::ResponseNote::default()
                };
                #[cfg(all(feature = "circuit-breaker", not(feature = "query-analytics")))]
                let _ = note;
                // Drop the broken connection so the next use redials.
                Self::record_backend_failure_class(state, &target, e.class, &e.to_string());
                BackendFault::set_response(fault, &target, &e);
                Box::pin(Self::abandon_conn(conns, &target, session, state)).await;
                #[cfg(feature = "query-analytics")]
                if let (Some(sql), Some(started)) = (analytics_sql.as_deref(), started) {
                    Box::pin(Self::record_analytics(
                        state,
                        session,
                        sql,
                        &target,
                        started.elapsed(),
                        note.rows,
                        Some(e.to_string()),
                    ))
                    .await;
                }
                Err(e.error)
            }
        }
    }

    /// Forward an accumulated extended-protocol batch (Parse/Bind/Describe/
    /// Execute/Close terminated by Sync or Flush) and stream the response.
    /// Routing is taken from `ext.route_sql`, the routing SQL `client_loop`
    /// computed: the first Parse's SQL, or under read offload the registered
    /// SQL of the first named statement a Parse-less batch executes. When it
    /// is `None` the batch runs on `fwd.current_node` with no switch — the
    /// statement's connection, or under read offload the unnamed statement's
    /// home — and picks a read node only when the session has none yet.
    ///
    /// `reprepare` borrows the named statements this batch references. Names
    /// in `ext.defines` are excluded here; the others missing on the connection are
    /// re-prepared from `registry` (their original `Parse`) before the batch is
    /// sent, so a named statement survives a backend switch/redial (Batch F.4).
    /// `ext.defines` are the named statements this batch's own `Parse`s
    /// create — recorded against the connection once it accepts the batch.
    /// `hold` is the TR-09 small-read hold budget (`tr_hold_bytes`), 0 = stream.
    /// `plugin_route` is the route plugin's override for the cycle's first
    /// `Parse` (`ExtHooks::route`).
    ///
    /// `fwd.fault` is filled on a backend fault exactly like
    /// `forward_simple_query`. Like it, the batch is sent once more on a
    /// fresh connection when a stale unprobed lease refused it, and answered
    /// with 53300 when no backend connection could be had.
    pub(super) async fn forward_extended_batch(
        fwd: ForwardCtx<'_>,
        ext: ExtBatch<'_>,
        reprepare: &[String],
        registry: &HashMap<String, bytes::Bytes>,
        hold: usize,
        plugin_route: &RouteOverride,
    ) -> Result<(Option<String>, u64)> {
        Self::forward_extended_batch_with_cycle(
            fwd,
            ext,
            reprepare,
            registry,
            hold,
            plugin_route,
            CycleRoute::default(),
        )
        .await
    }

    pub(super) async fn forward_extended_batch_with_cycle(
        fwd: ForwardCtx<'_>,
        ext: ExtBatch<'_>,
        reprepare: &[String],
        registry: &HashMap<String, bytes::Bytes>,
        hold: usize,
        plugin_route: &RouteOverride,
        cycle_route: CycleRoute,
    ) -> Result<(Option<String>, u64)> {
        let ForwardCtx {
            client,
            conns,
            current_node,
            reads,
            session,
            state,
            config,
            fault,
            continues_cycle,
        } = fwd;
        let mut retried = false;
        #[cfg(feature = "observability")]
        let span = super::dispatch_span::start("pg.query", current_node, || {
            super::dispatch_span::extended_sql(&ext, reprepare, registry)
        });
        let result = loop {
            let sent = Self::forward_extended_batch_once(
                ForwardCtx {
                    client: &mut *client,
                    conns: &mut *conns,
                    current_node,
                    reads,
                    session,
                    state,
                    config,
                    fault: &mut *fault,
                    continues_cycle,
                },
                ext,
                reprepare,
                registry,
                hold,
                plugin_route,
                &cycle_route,
            )
            .await;
            match sent {
                Err(_) if !retried && Self::retry_stale_lease(session, fault) => retried = true,
                Err(e) => {
                    break match Box::pin(Self::answer_no_connection(
                        &e,
                        fault,
                        client,
                        session,
                        ext.wait_ready,
                    ))
                    .await
                    {
                        Some(answered) => answered,
                        None => Err(e),
                    };
                }
                ok => break ok,
            }
        };
        #[cfg(feature = "observability")]
        super::dispatch_span::finish(span, current_node, &result, session);
        #[cfg(feature = "query-cache")]
        session.finish_lease_pending_clear(
            matches!(result, Ok((Some(_), _)))
                && !session.last_response_error.load(Ordering::Relaxed),
        );
        result
    }

    async fn forward_extended_batch_once(
        fwd: ForwardCtx<'_>,
        ext: ExtBatch<'_>,
        reprepare: &[String],
        registry: &HashMap<String, bytes::Bytes>,
        hold: usize,
        plugin_route: &RouteOverride,
        cycle_route: &CycleRoute,
    ) -> Result<(Option<String>, u64)> {
        let ForwardCtx {
            client,
            conns,
            current_node,
            reads,
            session,
            state,
            config,
            fault,
            continues_cycle,
        } = fwd;
        let ExtBatch {
            batch,
            route_sql,
            wait_ready,
            defines,
            unnamed,
            reparked,
            stmt_facts,
            unnamed_facts,
            prior_unnamed,
        } = ext;
        #[cfg(not(feature = "query-analytics"))]
        let _ = unnamed_facts;
        #[cfg(not(any(feature = "rate-limiting", feature = "query-analytics")))]
        let _ = prior_unnamed;
        let starts_cycle = continues_cycle.is_none();
        if starts_cycle && wait_ready && defines.is_empty() && reprepare.is_empty() {
            if let Some(sql) = route_sql {
                if explain_helios::may_be_explain_helios(sql) {
                    if let Some((fmt, inner_sql)) = explain_helios::parse_explain_helios(sql) {
                        return Box::pin(async {
                            let report =
                                Self::explain_for_session(session, state, config, &inner_sql);
                            let rfq = session.last_rfq_status.load(Ordering::Relaxed);
                            let wire = report.encode_pg_wire_extended(fmt, rfq, batch);
                            client.write_all(&wire).await.map_err(|e| {
                                ProxyError::client_error(format!("Client write error: {}", e))
                            })?;
                            Ok((None, wire.len() as u64))
                        })
                        .await;
                    }
                }
            }
        }
        // Rate-limit gate. The terminating ReadyForQuery is only appended when
        // the batch carried a Sync (`wait_ready`); a Flush-terminated batch
        // expects an ErrorResponse with no ReadyForQuery. A batch continuing
        // a cycle the backend holds open is part of a request admitted
        // already: refusing it would tell the client its cycle failed while
        // the backend keeps it open (and a later Sync commits it), so one
        // that executes anything is paced instead.
        #[cfg(feature = "rate-limiting")]
        let limited = if state.rate_limiter.is_some() {
            match continues_cycle {
                None => {
                    Box::pin(Self::rate_limit_check(
                        session,
                        state,
                        config,
                        || {
                            let held = unnamed.or(reparked).or_else(|| {
                                prior_unnamed.filter(|_| !Self::batch_parses_unnamed(batch))
                            });
                            Self::tx_end_batch_exempt_with_registry(
                                batch,
                                held.map(|(parse, _)| parse.as_ref()),
                                registry,
                            )
                        },
                        |scope| Self::batch_cost(scope, &ext, registry),
                    ))
                    .await
                }
                Some(cycle) => {
                    if cycle.runs {
                        Box::pin(Self::rate_limit_pace(session, state, config, |scope| {
                            Self::batch_cost(scope, &ext, registry)
                        }))
                        .await;
                    }
                    None
                }
            }
        } else {
            None
        };
        #[cfg(feature = "rate-limiting")]
        if let Some(mut resp) = limited {
            if wait_ready {
                resp.extend_from_slice(&Self::create_ready_for_query(
                    session.last_rfq_status.load(Ordering::Relaxed),
                ));
            }
            Box::pin(client.write_all(&resp))
                .await
                .map_err(|e| ProxyError::client_error(format!("Client write error: {}", e)))?;
            return Ok((None, resp.len() as u64));
        }

        let sharded_forced = if state.sharding.is_some() && starts_cycle {
            match Box::pin(Self::handle_sharded_extended(
                client,
                conns,
                current_node,
                &ext,
                registry,
                session,
                state,
                config,
            ))
            .await?
            {
                super::sharding_relay::ShardedExtOutcome::Handled(res) => return Ok(res),
                super::sharding_relay::ShardedExtOutcome::ForceTarget {
                    addr,
                    offloaded,
                    fallback_primary,
                } => Some((addr, offloaded, fallback_primary)),
                super::sharding_relay::ShardedExtOutcome::NotApplicable => None,
            }
        } else {
            None
        };

        // Analytics: the routable SQL (first Parse, or bound prepared/unnamed
        // statement on Parse-less cycles) + latency timer, strictly gated so
        // disabled analytics pays zero hot-path work.
        let tenant_started = Self::tenant_latency_start(state);
        #[cfg(feature = "query-analytics")]
        let (analytics_sql, started) = if state.analytics.is_some() {
            let resolved_sql = route_sql.or_else(|| {
                reprepare
                    .first()
                    .and_then(|n| {
                        stmt_facts
                            .and_then(|m| m.get(n))
                            .and_then(|f| f.sql())
                            .or_else(|| registry.get(n).and_then(|b| Self::parse_msg_sql(b)))
                    })
                    .or_else(|| {
                        if unnamed.is_some()
                            || reparked.is_some()
                            || Self::batch_binds_unnamed_stmt(batch)
                        {
                            unnamed_facts.and_then(|f| f.sql()).or_else(|| {
                                unnamed
                                    .or(reparked)
                                    .or(prior_unnamed)
                                    .and_then(|(p, _)| Self::parse_msg_sql(p))
                            })
                        } else {
                            None
                        }
                    })
            });
            (
                resolved_sql.map(|s| s.to_string()),
                Some(std::time::Instant::now()),
            )
        } else {
            (None, None)
        };

        // A batch continuing an open cycle goes to the connection holding it,
        // wherever routing would send a new one.
        let pinned = match continues_cycle {
            Some(cycle) => {
                if let Some(e) = cycle.lost(conns, fault) {
                    return Err(e);
                }
                if state.sharding.is_some() {
                    let bound = Self::bound_statements(&ext, registry);
                    Box::pin(Self::check_open_cycle(
                        client, cycle.node, &bound, conns, session, state, config,
                    ))
                    .await?;
                }
                Some(cycle.node)
            }
            None => None,
        };
        // A branch request (a `branch=` hint in the routing SQL or later Parse
        // in the cycle, else the route plugin's answer for the cycle) moves the
        // session to that branch database before the batch runs, or refuses the batch.
        let cycle_needs_route = cycle_route.has_hints()
            || (cycle_route.has_write && {
                let single_primary_attached = !reads.offload_on
                    && !state.authoritative_topology
                    && !config.mirror.enabled
                    && config.nodes.len() == 1
                    && config.nodes[0].role == NodeRole::Primary
                    && pinned
                        .or(current_node)
                        .is_some_and(|c| c == config.nodes[0].address())
                    && (!config.lag_routing.causal_lsn
                        || state.latest_primary_lsn.load(Ordering::Relaxed) == 0)
                    && {
                        #[cfg(feature = "lag-routing")]
                        {
                            !config.lag_routing.enabled
                        }
                        #[cfg(not(feature = "lag-routing"))]
                        {
                            true
                        }
                    }
                    && {
                        #[cfg(feature = "schema-routing")]
                        {
                            state.schema_analyzer.is_none()
                        }
                        #[cfg(not(feature = "schema-routing"))]
                        {
                            true
                        }
                    };
                !single_primary_attached
            });
        let bounded = Duration::from_millis(config.routing_hints.bounded_max_lag_ms);
        let mut routed = if let Some(sql) = route_sql {
            Some(Self::extended_route_with_lsn(
                state,
                sql,
                plugin_route,
                bounded,
            ))
        } else if cycle_needs_route || !matches!(plugin_route, RouteOverride::None) {
            Some((
                Self::route_by_override(plugin_route, false),
                Self::plugin_branch(plugin_route),
                None,
            ))
        } else {
            None
        };
        let mut hint_min_lsn = cycle_route.hint_min_lsn;
        if let Some((stmt_route, branch, route_min_lsn)) = routed.as_mut() {
            if branch.is_none() {
                *branch = cycle_route.hint_branch.clone();
            }
            if let Some(lsn) = *route_min_lsn {
                hint_min_lsn = Some(hint_min_lsn.map_or(lsn, |cur| cur.max(lsn)));
            }
            if let Some(lag) = cycle_route.hint_max_lag {
                stmt_route.max_lag = Some(stmt_route.max_lag.map_or(lag, |cur| cur.min(lag)));
            }
            match &cycle_route.hint_override {
                RouteOverride::None => {
                    #[cfg(not(any(feature = "wasm-plugins", feature = "routing-hints")))]
                    let _ = &stmt_route.forced;
                }
                #[cfg(any(feature = "wasm-plugins", feature = "routing-hints"))]
                RouteOverride::Primary => {
                    stmt_route.is_write = true;
                    stmt_route.standby_hint = false;
                    stmt_route.tag = None;
                    stmt_route.max_lag = None;
                }
                #[cfg(any(feature = "wasm-plugins", feature = "routing-hints"))]
                RouteOverride::Standby => {
                    if !stmt_route.is_write && !cycle_route.has_write && stmt_route.forced.is_none()
                    {
                        stmt_route.standby_hint = true;
                    }
                }
                #[cfg(any(feature = "wasm-plugins", feature = "routing-hints"))]
                RouteOverride::Node(node) => {
                    if stmt_route.forced.is_none() {
                        stmt_route.forced = Some(node.clone());
                    }
                    stmt_route.standby_hint = false;
                }
                #[cfg(feature = "routing-hints")]
                RouteOverride::Tag(tag) => {
                    if !stmt_route.is_write
                        && !cycle_route.has_write
                        && stmt_route.forced.is_none()
                        && stmt_route.tag.is_none()
                    {
                        stmt_route.tag = Some(*tag);
                    }
                }
                #[cfg(feature = "wasm-plugins")]
                RouteOverride::Block(_) | RouteOverride::Branch(_) => {}
            }
            if cycle_route.has_write {
                stmt_route.is_write = true;
                stmt_route.standby_hint = false;
                stmt_route.tag = None;
                stmt_route.max_lag = None;
            }
        }
        let _query_lsn_guard = QueryMinLsnGuard::arm(session, hint_min_lsn);
        let branch = match routed.as_mut() {
            Some((_, branch, _)) => branch.take(),
            None => Self::plugin_branch(plugin_route),
        };
        if let Some(branch) = branch {
            if let Err(refusal) = Box::pin(Self::switch_branch(
                &branch,
                starts_cycle,
                conns,
                session,
                state,
                config,
            ))
            .await
            {
                let reply = Self::branch_refusal_reply(&refusal, session, wait_ready);
                Box::pin(client.write_all(&reply))
                    .await
                    .map_err(|e| ProxyError::client_error(format!("Client write error: {}", e)))?;
                return Ok((None, reply.len() as u64));
            }
        }
        let mut sharded_fallback_primary: Option<String> = None;
        let mut placed = false;
        // It runs on the nodes of its tag or not at all.
        let mut strict = false;
        let (mut target, mut offloaded) = if let Some((addr, sh_offloaded, fb)) = sharded_forced {
            sharded_fallback_primary = fb;
            (addr, sh_offloaded)
        } else {
            match routed {
                Some((stmt_route, _, _)) => {
                    let placement = stmt_route.placement(config).filter(|_| reads.batch_whole);
                    let StmtRoute {
                        is_write,
                        forced,
                        standby_hint,
                        ..
                    } = stmt_route;
                    #[cfg(feature = "schema-routing")]
                    let placement = match state.schema_analyzer.as_ref() {
                        Some(schema)
                            if forced.is_none()
                                && !is_write
                                && reads.batch_whole
                                && starts_cycle =>
                        {
                            // The unnamed statement of an earlier cycle is not
                            // passed: only the connection it is on holds it, so
                            // a batch binding it is not placed.
                            Self::batch_schema_placement(
                                schema,
                                placement,
                                batch,
                                unnamed.or(reparked),
                                registry,
                                config,
                            )
                        }
                        _ => placement,
                    };
                    // Only a configured node is ever a target (see the simple
                    // path).
                    let forced = match forced.map(|f| Self::resolve_forced_target(config, &f)) {
                        None => None,
                        Some(Ok(address)) => Some(address),
                        Some(Err(reason)) => {
                            let mut resp =
                                Self::create_error_response(UNKNOWN_TARGET_SQLSTATE, &reason);
                            if wait_ready {
                                resp.extend_from_slice(&Self::create_ready_for_query(
                                    session.last_rfq_status.load(Ordering::Relaxed),
                                ));
                            }
                            Box::pin(client.write_all(&resp)).await.map_err(|e| {
                                ProxyError::client_error(format!("Client write error: {}", e))
                            })?;
                            return Ok((None, resp.len() as u64));
                        }
                    };
                    #[cfg(feature = "lag-routing")]
                    if is_write && config.lag_routing.enabled {
                        *session.last_write_at.write().await = Some(std::time::Instant::now());
                    }
                    if is_write {
                        reads.note_write(session);
                        if config.lag_routing.causal_lsn
                            && state.latest_primary_lsn.load(Ordering::Relaxed) > 0
                            && !(reads.batch_whole
                                && !cycle_route.has_write
                                && route_sql.is_some_and(Self::is_pure_control_sql))
                        {
                            Self::note_write_lsn(session, state, config);
                        }
                        #[cfg(feature = "schema-routing")]
                        if let Some(schema) = state.schema_analyzer.as_ref() {
                            Self::note_batch_ddl(
                                schema,
                                batch,
                                unnamed.or(reparked).or(prior_unnamed),
                                registry,
                            );
                        }
                    }
                    if let Some(node) = pinned {
                        (node.to_string(), false)
                    } else if let Some(placement) =
                        placement.filter(|_| !is_write && forced.is_none())
                    {
                        match Box::pin(Self::choose_placed_target(
                            &placement,
                            || match reads.route_causal(
                                session,
                                state,
                                config,
                                standby_hint,
                                || reads.batch_reads,
                            ) {
                                ReadRoute::Offload if !reads.batch_whole && !standby_hint => {
                                    ReadRoute::Home
                                }
                                route => route,
                            },
                            PlacedContext {
                                reads,
                                current_node,
                                session,
                                state,
                                config,
                            },
                        ))
                        .await?
                        {
                            Placed::Target(target, offloaded) => {
                                placed = true;
                                strict = Self::only_on_placed(&placement, session)
                                    && !Self::is_write_target(state, config, &target);
                                (target, offloaded)
                            }
                            Placed::Refused(reason) => {
                                return Box::pin(Self::refuse_placed_read(
                                    client, session, &reason, wait_ready,
                                ))
                                .await;
                            }
                        }
                    } else {
                        let read_route = if is_write || forced.is_some() {
                            ReadRoute::Stay
                        } else {
                            match reads.route_causal(session, state, config, standby_hint, || {
                                reads.batch_reads
                            }) {
                                // Part of a Flush-split cycle: the rest of it may write,
                                // so the whole cycle stays on the home node.
                                ReadRoute::Offload if !reads.batch_whole && !standby_hint => {
                                    ReadRoute::Home
                                }
                                route => route,
                            }
                        };
                        Self::choose_target_node(
                            is_write,
                            forced,
                            current_node,
                            read_route,
                            session,
                            state,
                            config,
                        )
                        .await?
                    }
                }
                // No Parse in this batch: stay on the open cycle's, else the
                // prepared-statement / portal connection. Fall back to a read
                // node only if the session has no current connection yet.
                None => (
                    match pinned.or(current_node) {
                        Some(c) => c.to_string(),
                        None => Self::select_read_node(session, state, config).await?,
                    },
                    false,
                ),
            }
        };

        if !offloaded && state.sharding.is_none() && session.in_transaction.load(Ordering::Relaxed)
        {
            if let Some(cur) = current_node.filter(|c| *c != target && conns.contains_key(*c)) {
                return Err(Self::abort_split_tx_target(conns, cur, fault));
            }
        }
        if offloaded {
            Self::drop_if_unusable(conns, &target);
        }

        // Circuit breaker: fast-fail when the chosen node's circuit is open
        // (not a batch continuing a cycle that node holds open: its reply, or
        // its failure, settles that cycle).
        // A half-open circuit's probe holds its slot until this batch is done.
        #[cfg(feature = "circuit-breaker")]
        let _probe = match continues_cycle {
            Some(_) => None,
            None => match Self::circuit_admit(state, &target) {
                Ok(probe) => probe,
                Err(mut resp) => {
                    if wait_ready {
                        resp.extend_from_slice(&Self::create_ready_for_query(
                            session.last_rfq_status.load(Ordering::Relaxed),
                        ));
                    }
                    Box::pin(client.write_all(&resp)).await.map_err(|e| {
                        ProxyError::client_error(format!("Client write error: {}", e))
                    })?;
                    return Ok((None, resp.len() as u64));
                }
            },
        };

        // Backend-less prepared cache fast-path (`Row 17`): when this session
        // holds a fresh verified scope for `(role, target)` and the batch is a
        // named prepared read, serve hits directly with 0 backend round trips
        // before checking out or touching a backend connection.
        #[cfg(feature = "query-cache")]
        let ext_cache_configured = state.query_cache.is_some() || {
            #[cfg(feature = "edge-proxy")]
            {
                config.edge.enabled
            }
            #[cfg(not(feature = "edge-proxy"))]
            {
                false
            }
        };
        #[cfg(feature = "query-cache")]
        let pre_cache_lookup = if ext_cache_configured
            && starts_cycle
            && wait_ready
            && unnamed.is_none()
            && conns.get(&target).is_none_or(|b| {
                b.response_buf.is_empty() && !b.unnamed_untracked && !b.unnamed_stale.any()
            }) {
            match Box::pin(Self::extended_cache_backendless_lookup(
                client, session, state, config, &target, batch, registry,
            ))
            .await?
            {
                super::ext_cache::BackendlessLookup::Hit(sent) => {
                    return Ok((None, sent));
                }
                super::ext_cache::BackendlessLookup::Miss(pre) => Some(Box::new(pre)),
                super::ext_cache::BackendlessLookup::Skip => None,
            }
        } else {
            None
        };

        let wait = !offloaded || strict;
        if let Err(e) = Self::open_conn_boxed(conns, &target, session, config, state, wait).await {
            if strict {
                Self::record_backend_failure_class(
                    state,
                    &target,
                    Self::classify_proxy_error(&e),
                    &e.to_string(),
                );
                let reason = Self::placed_node_unusable(&target, &e.to_string());
                return Box::pin(Self::refuse_placed_read(
                    client, session, &reason, wait_ready,
                ))
                .await;
            }
            if !Self::read_goes_home(offloaded, placed, &target, &e, state, config) {
                Self::record_backend_failure_class(
                    state,
                    &target,
                    Self::classify_proxy_error(&e),
                    &e.to_string(),
                );
                BackendFault::set(fault, &target, FaultPhase::NotDelivered, &e);
                return Err(e);
            }
            // The standby cannot take this session: the home (or owning shard primary) serves the batch.
            Box::pin(async {
                Self::offload_refused(state, session, &target, &e).await;
                offloaded = false;
                target = if let Some(primary) = sharded_fallback_primary.take() {
                    primary
                } else {
                    Self::choose_target_node(
                        false,
                        None,
                        current_node,
                        ReadRoute::Home,
                        session,
                        state,
                        config,
                    )
                    .await?
                    .0
                };
                if let Err(e) =
                    Self::ensure_conn_boxed(conns, &target, session, config, state).await
                {
                    Self::record_backend_failure_class(
                        state,
                        &target,
                        Self::classify_proxy_error(&e),
                        &e.to_string(),
                    );
                    BackendFault::set(fault, &target, FaultPhase::NotDelivered, &e);
                    return Err(e);
                }
                Ok::<(), ProxyError>(())
            })
            .await?;
        }
        if config.commit_outcome.enabled
            && config.commit_outcome.auto_create_table
            && !offloaded
            && continues_cycle.is_none()
            && session.last_rfq_status.load(Ordering::Relaxed) == b'I'
            && (unnamed.is_some()
                || reparked.is_some()
                || !super::sql_prepared::uses_prior_unnamed(batch))
        {
            Box::pin(Self::ensure_commit_outcome_ready_cold(
                conns, &target, session, state, config, fault,
            ))
            .await?;
        }
        // An offloaded batch runs with the session's settings mirrored onto
        // the standby connection; if that cannot be done, the home serves it.
        // A connection that once took mirrored settings and now serves as home
        // is brought up to date the same way, but never in the middle of a
        // cycle it holds open.
        let stale_mirror =
            !offloaded && continues_cycle.is_none() && Self::mirror_stale(conns, &target, reads);
        // A standby's answer may predate a write the caches were just
        // invalidated for: it is served, never stored.
        #[cfg(any(feature = "query-cache", feature = "edge-proxy"))]
        let mut served_by_standby = false;
        if (offloaded || stale_mirror)
            && !Box::pin(Self::mirror_read_gucs(
                client, conns, &target, reads, session, state, config,
            ))
            .await
        {
            if let Some(answered) = Box::pin(async {
                if strict {
                    let why = "the session's settings could not be applied there";
                    let reason = Self::placed_node_unusable(&target, why);
                    return Self::refuse_placed_read(client, session, &reason, wait_ready)
                        .await
                        .map(Some);
                }
                target = if let Some(primary) = sharded_fallback_primary.take() {
                    primary
                } else {
                    Self::choose_target_node(
                        false,
                        None,
                        current_node,
                        ReadRoute::Home,
                        session,
                        state,
                        config,
                    )
                    .await?
                    .0
                };
                if let Err(e) =
                    Self::ensure_conn_boxed(conns, &target, session, config, state).await
                {
                    Self::record_backend_failure_class(
                        state,
                        &target,
                        Self::classify_proxy_error(&e),
                        &e.to_string(),
                    );
                    BackendFault::set(fault, &target, FaultPhase::NotDelivered, &e);
                    return Err(e);
                }
                Ok(None)
            })
            .await?
            {
                return Ok(answered);
            }
        } else if offloaded {
            state
                .metrics
                .reads_offloaded
                .fetch_add(1, Ordering::Relaxed);
            #[cfg(any(feature = "query-cache", feature = "edge-proxy"))]
            {
                served_by_standby = true;
            }
        } else if stale_mirror {
            Self::mirror_now_home(conns, &target);
        }
        let _inflight = matches!(
            config.load_balancer.read_strategy,
            Strategy::LeastConnections | Strategy::PowerOfTwo
        )
        .then(|| state.node_slots.track_inflight(&target));

        // With sharding, a Flush batch that only prepares must not hold what
        // the client sends next on this shard: that may belong to another
        // one. A Sync in place of its Flush ends the cycle here.
        let settles =
            !wait_ready && starts_cycle && state.sharding.is_some() && Self::only_prepares(batch);
        let synced;
        let batch = if settles {
            synced = Self::flush_as_sync(batch);
            &synced
        } else {
            batch
        };

        // After an error in its open cycle a backend skips everything up to
        // the Sync: it would never answer what the proxy sends it first. A
        // refusal of that leaves it in the same state, its ErrorResponse then
        // answering the batch.
        let mut skipping = !starts_cycle && session.cycle_errored.load(Ordering::Relaxed);

        // Row 14: when `[pool_mode] reset_on_owner_change` is enabled, decide
        // and apply any owner-change reset BEFORE planning `Close`/`Parse`
        // ahead frames so that (a) a pipelined `DISCARD ALL` clears stale
        // server-side prepared statements first (no wasted `Close` and no
        // skipped re-`Parse`), and (b) non-pipelined paths (Flush, cache,
        // SQL-reprepare, buffered unread frames) never execute on a dirty
        // changed-owner socket.
        #[cfg(feature = "pool-modes")]
        let owner_reset_enabled =
            state.backend_pool.is_some() && config.pool_mode.reset_on_owner_change;
        #[cfg(feature = "pool-modes")]
        let need_owner_reset = owner_reset_enabled
            && (!session.in_transaction.load(Ordering::Relaxed)
                || conns.get(&target).is_some_and(|b| b.pending_owner_reset));
        #[cfg(not(feature = "pool-modes"))]
        let _need_owner_reset = false;
        #[cfg(feature = "pool-modes")]
        let (owner_reset_wire, pre_cache_may_run, pre_needs_sql_reprepare): (
            Vec<u8>,
            Option<bool>,
            Option<bool>,
        ) = if need_owner_reset {
            Box::pin(async {
                #[cfg(any(feature = "query-cache", feature = "edge-proxy"))]
                let cache_may_run = starts_cycle
                    && wait_ready
                    && conns
                        .get(&target)
                        .is_some_and(|b| b.response_buf.is_empty())
                    && Self::extended_cache_open(session, state, config);
                #[cfg(not(any(feature = "query-cache", feature = "edge-proxy")))]
                let cache_may_run = false;
                let needs_sql_reprepare = starts_cycle
                    && !skipping
                    && session.sql_prepared_live.load(Ordering::Relaxed)
                    && (unnamed.is_some() || !super::sql_prepared::uses_prior_unnamed(batch));
                let owner = Self::pool_owner_key_for(session, false).await;
                let owner_digest = BackendConn::owner_key_digest(&owner);
                let can_pipeline_reset = starts_cycle
                    && wait_ready
                    && !settles
                    && !cache_may_run
                    && !needs_sql_reprepare
                    && conns
                        .get(&target)
                        .is_some_and(|b| b.response_buf.is_empty());
                if can_pipeline_reset {
                    let backend = conns.get_mut(&target).expect("just ensured");
                    let wire = backend
                        .plan_owner_transition(
                            owner_digest,
                            owner.has_role_change,
                            &config.pool_mode.reset_query,
                        )
                        .unwrap_or_default();
                    Ok::<_, ProxyError>((wire, Some(cache_may_run), Some(needs_sql_reprepare)))
                } else {
                    let pending = conns.get(&target).is_some_and(|b| b.pending_owner_reset);
                    if pending {
                        let reset_err = {
                            let backend = conns.get_mut(&target).expect("just ensured");
                            let base = config.pool_mode.reset_query.trim();
                            let base = if base.is_empty() { "DISCARD ALL" } else { base };
                            let role_reset = backend.owner_role_changed || backend.applied_guc_role;
                            match Box::pin(Self::reset_backend_for_owner(
                                &mut backend.stream,
                                base,
                                role_reset,
                                state.limits.backend_write_timeout,
                                state.limits.max_backend_frame_bytes,
                            ))
                            .await
                            {
                                Ok(_) => {
                                    backend.owner_key_hash = Some(owner_digest);
                                    backend.owner_role_changed = owner.has_role_change;
                                    backend.pending_owner_reset = false;
                                    backend.dirty = false;
                                    backend.non_guc_dirty = false;
                                    backend.session_locks = false;
                                    backend.prepared.clear();
                                    backend.prepared_sigs_clear();
                                    backend.stale.clear();
                                    backend.unnamed_sig = None;
                                    backend.unnamed_untracked = false;
                                    backend.unnamed_stale = UnnamedStale::default();
                                    None
                                }
                                Err(e) => Some(e),
                            }
                        };
                        if let Some(e) = reset_err {
                            Self::send_failed(conns, &target, &e, session, state);
                            BackendFault::set(fault, &target, FaultPhase::NotDelivered, &e);
                            Box::pin(Self::abandon_conn(conns, &target, session, state)).await;
                            return Err(e);
                        }
                    }
                    Ok((Vec::new(), Some(cache_may_run), Some(needs_sql_reprepare)))
                }
            })
            .await?
        } else {
            (Vec::new(), None, None)
        };
        #[cfg(not(feature = "pool-modes"))]
        let (owner_reset_wire, pre_cache_may_run, pre_needs_sql_reprepare): (
            Vec<u8>,
            Option<bool>,
            Option<bool>,
        ) = (Vec::new(), None, None);
        #[cfg(feature = "pool-modes")]
        let skip_reset_rfqs = BackendConn::count_owner_reset_frames(&owner_reset_wire);
        #[cfg(not(feature = "pool-modes"))]
        let skip_reset_rfqs = 0usize;

        let backend = conns.get_mut(&target).expect("just ensured");

        // What the batch needs on this connection first, in one exchange.
        let mut steps: Vec<Ahead<'_>> = Vec::new();
        let mut wire: Vec<u8> = Vec::new();
        if !skipping {
            // F2: a name the session closed through another connection may
            // still be defined on this one. Closed before the batch uses or
            // redefines it, a Bind cannot run the old definition and a Parse
            // does not fail with 42P05.
            if !backend.stale.is_empty() {
                let used = reprepare.iter().filter(|name| !defines.contains(name));
                for name in used.chain(defines) {
                    if backend.stale.contains(name) {
                        Self::push_close_statement(&mut wire, name);
                        steps.push(Ahead::Close(name));
                    }
                }
            }
            // Any referenced named statement this socket is missing is
            // prepared again from its original `Parse`. Under Row 14
            // (`reset_on_owner_change = true`), skip `Parse` on exact
            // signature match and prepend `Close(S, name)` + `Parse` when the
            // server holds a different or unknown signature.
            for name in reprepare.iter().filter(|name| !defines.contains(name)) {
                let Some(parse_bytes) = registry.get(name) else {
                    continue; // unknown statement — let the batch surface the error
                };
                if backend.prepared.contains(name) {
                    #[cfg(feature = "pool-modes")]
                    if owner_reset_enabled {
                        let reg_sig = Self::parse_frame_signature_slice(parse_bytes);
                        let srv_sig = backend.prepared_sigs_get(name).map(Bytes::as_ref);
                        let sig_matches = matches!(
                            (srv_sig, reg_sig),
                            (Some(a), Some(b)) if !a.is_empty() && a == b
                        );
                        if sig_matches {
                            continue;
                        }
                        if !steps
                            .iter()
                            .any(|step| matches!(step, Ahead::Close(n) if *n == name))
                        {
                            Self::push_close_statement(&mut wire, name);
                            steps.push(Ahead::Close(name));
                        }
                        wire.extend_from_slice(parse_bytes);
                        steps.push(Ahead::Prepare(name));
                        continue;
                    }
                    continue;
                }
                wire.extend_from_slice(parse_bytes);
                steps.push(Ahead::Prepare(name));
            }
            // Row 14: on same-owner reuse where the client sends an explicit
            // named `Parse` for a statement that is already alive on the
            // backend socket, prepend a pipelined `Close(S, name)` ahead of
            // `Parse` so PostgreSQL does not reject it with 42P05.
            #[cfg(feature = "pool-modes")]
            if owner_reset_enabled && owner_reset_wire.is_empty() {
                for name in defines {
                    let exists_on_backend =
                        backend.prepared.contains(name) || backend.prepared_sigs_contains(name);
                    if exists_on_backend
                        && !steps
                            .iter()
                            .any(|step| matches!(step, Ahead::Close(n) if *n == name))
                        && Self::batch_parses_before_close(batch, name)
                    {
                        Self::push_close_statement(&mut wire, name);
                        steps.push(Ahead::Close(name));
                    }
                }
            }
        }
        // An unnamed statement or portal the session no longer has (see
        // `UnnamedStale`) is closed before a batch that could use it, so the
        // backend answers such a use as PostgreSQL would (26000, 34000), as it
        // answers an F2 stale name.
        let mut unnamed_left = backend.unnamed_stale;
        if starts_cycle && unnamed_left.any() {
            let ends = wait_ready || settles;
            match Self::unnamed_stale_after(batch, unnamed.is_some(), ends, unnamed_left) {
                Ok(left) => unnamed_left = left,
                Err(stale) => {
                    unnamed_left = UnnamedStale::default();
                    for (kind, any) in [(b'S', stale.statement), (b'P', stale.portal)] {
                        if any {
                            Self::push_close(&mut wire, kind, "");
                            steps.push(Ahead::CloseUnnamed(kind));
                        }
                    }
                }
            }
        }
        // The unnamed statement a plugin answered exists for the client only:
        // a batch binding it without a Parse of its own gives this backend
        // that statement first, also when it held the same one until the
        // `Close` above.
        if let Some((parse_msg, sig)) = reparked {
            let closed = steps
                .iter()
                .any(|step| matches!(step, Ahead::CloseUnnamed(b'S')));
            if starts_cycle && (closed || backend.unnamed_sig.as_deref() != Some(&sig[..])) {
                wire.extend_from_slice(parse_msg);
                steps.push(Ahead::PrepareUnnamed(sig));
            }
        }
        // Row 13: for Sync-terminated extended batches that need no pre-write
        // cache lookup or SQL-PREPARE exchange, pipeline `Close`/`Parse` frames
        // in the same write as the batch (eliminating the extra `Flush` RTT and
        // avoiding implicit-transaction 25001 hazards on `BEGIN ISOLATION LEVEL`).
        #[cfg(any(feature = "query-cache", feature = "edge-proxy"))]
        let cache_may_run = match pre_cache_may_run {
            Some(v) => v,
            None => {
                !steps.is_empty()
                    && starts_cycle
                    && wait_ready
                    && backend.response_buf.is_empty()
                    && Self::extended_cache_open(session, state, config)
            }
        };
        #[cfg(not(any(feature = "query-cache", feature = "edge-proxy")))]
        let cache_may_run = {
            let _ = pre_cache_may_run;
            false
        };
        let needs_sql_reprepare = match pre_needs_sql_reprepare {
            Some(v) => v,
            None => {
                !steps.is_empty()
                    && starts_cycle
                    && !skipping
                    && session.sql_prepared_live.load(Ordering::Relaxed)
                    && (unnamed.is_some() || !super::sql_prepared::uses_prior_unnamed(batch))
            }
        };
        let pipeline_ahead = !steps.is_empty()
            && starts_cycle
            && wait_ready
            && !settles
            && !cache_may_run
            && !needs_sql_reprepare
            && backend.response_buf.is_empty();

        let ahead_limit = if starts_cycle {
            state.limits.reprepare_timeout
        } else {
            state
                .limits
                .reprepare_timeout
                .max(state.limits.backend_read_timeout)
        };
        let mut pipelined_wire = Vec::new();
        let mut pipelined_steps: Vec<Ahead<'_>> = Vec::new();
        let mut pipelined_expected: Vec<u8> = Vec::new();

        if !steps.is_empty() {
            if pipeline_ahead {
                pipelined_expected.extend(steps.iter().map(Ahead::answer));
                pipelined_wire = wire;
                pipelined_steps = steps;
            } else {
                let sent = Box::pin(Self::send_ahead(
                    client,
                    backend,
                    wire,
                    &steps,
                    ahead_limit,
                    session,
                    state,
                ));
                let done = match sent.await {
                    Ok(done) => done,
                    Err(e) => {
                        // A socket-level failure is a backend fault (the batch
                        // was never sent); anything else is propagated.
                        if matches!(
                            Self::classify_proxy_error(&e),
                            crate::FailureClass::NodeFault | crate::FailureClass::TimeoutOrWait
                        ) {
                            Self::send_failed(conns, &target, &e, session, state);
                            BackendFault::set(fault, &target, FaultPhase::NotDelivered, &e);
                        }
                        // What was sent may still run there: a Parse waits for
                        // its table's lock like any statement.
                        Box::pin(Self::abandon_conn(conns, &target, session, state)).await;
                        return Err(e);
                    }
                };
                skipping = done < steps.len();
                for step in steps.into_iter().take(done) {
                    match step {
                        Ahead::Close(name) => {
                            backend.stale.remove(name);
                            backend.prepared.remove(name);
                            #[cfg(feature = "pool-modes")]
                            backend.prepared_sigs_remove(name);
                        }
                        Ahead::Prepare(name) => {
                            backend.prepared.insert(name.clone());
                            #[cfg(feature = "pool-modes")]
                            if owner_reset_enabled {
                                if let Some(sig) =
                                    registry.get(name).and_then(Self::parse_frame_signature)
                                {
                                    backend.prepared_sigs_insert(name.clone(), sig);
                                }
                            }
                        }
                        Ahead::CloseUnnamed(b'S') => backend.unnamed_sig = None,
                        Ahead::CloseUnnamed(_) => {}
                        Ahead::PrepareUnnamed(sig) => {
                            backend.unnamed_sig = Some(sig.clone());
                            backend.unnamed_untracked = false;
                        }
                    }
                }
            }
        }
        if !skipping && !pipeline_ahead {
            backend.unnamed_stale = unnamed_left;
        }

        // The result caches on the extended protocol (`ext_cache`): a batch of
        // one of its two shapes that starts a cycle outside a transaction is
        // looked up before anything of it is written, and answered here on a
        // hit. On a miss its response is captured below and stored.
        #[cfg(any(feature = "query-cache", feature = "edge-proxy"))]
        let cache_plan = (starts_cycle
            && wait_ready
            && backend.response_buf.is_empty()
            && Self::extended_cache_open(session, state, config))
        .then(|| super::ext_cache::CacheableBatch::of(batch, unnamed, registry))
        .flatten()
        .filter(|plan| Self::extended_cache_candidate(plan, session, state, config))
        .map(Box::new);
        #[cfg(any(feature = "query-cache", feature = "edge-proxy"))]
        let mut cache_fill = None;
        #[cfg(any(feature = "query-cache", feature = "edge-proxy"))]
        if let Some(plan) = cache_plan.as_deref() {
            use super::ext_cache::ExtendedLookup;
            let registered = (config.tr_enabled || Self::cache_needs_capture(state))
                .then(|| (&batch[..], unnamed.map(|(msg, _)| &msg[..])));
            let mut cache_conn = super::ext_cache::CacheConn {
                client: &mut *client,
                backend: &mut *backend,
                session,
                state,
                config,
                node: &target,
            };
            #[cfg(feature = "query-cache")]
            let looked_up = match pre_cache_lookup {
                Some(pre) => {
                    Box::pin(Self::extended_cache_finish_pre(&mut cache_conn, plan, *pre)).await
                }
                None => {
                    Box::pin(Self::extended_cache_lookup(
                        &mut cache_conn,
                        plan,
                        registered,
                    ))
                    .await
                }
            };
            #[cfg(not(feature = "query-cache"))]
            let looked_up = Box::pin(Self::extended_cache_lookup(
                &mut cache_conn,
                plan,
                registered,
            ))
            .await;
            match looked_up {
                Ok(ExtendedLookup::Bypass) => {}
                Ok(ExtendedLookup::Miss(fill)) => cache_fill = Some(Box::new(fill)),
                // Answered: by the cache, or by the scope proof's refusal.
                Ok(ExtendedLookup::Hit(sent) | ExtendedLookup::Rejected(sent)) => {
                    return Ok((Some(target), sent));
                }
                // The connection failed before the batch was written.
                Err(e) => {
                    if matches!(
                        Self::classify_proxy_error(&e),
                        crate::FailureClass::NodeFault | crate::FailureClass::TimeoutOrWait
                    ) {
                        Self::send_failed(conns, &target, &e, session, state);
                        BackendFault::set(fault, &target, FaultPhase::NotDelivered, &e);
                    }
                    Box::pin(Self::drop_undelivered(
                        conns,
                        &target,
                        continues_cycle.is_some(),
                        session,
                        state,
                    ))
                    .await;
                    return Err(e);
                }
            }
        }

        // `[pool_mode] prepared_statement_mode = "track"`: SQL-prepared
        // statements the batch runs that this connection lacks are prepared
        // here first, at a cycle start, unless the batch relies on the
        // unnamed statement of an earlier cycle (the proxy's own Query would
        // destroy it).
        if starts_cycle
            && !skipping
            && session.sql_prepared_live.load(Ordering::Relaxed)
            && (unnamed.is_some() || !super::sql_prepared::uses_prior_unnamed(batch))
        {
            let texts = super::sql_prepared::executed_texts(
                batch,
                unnamed.map(|(parse, _)| &parse[..]),
                registry,
            );
            let texts: Vec<&str> = texts.iter().map(String::as_str).collect();
            let prepared = async {
                Box::pin(Self::finish_pending_backend_frames(
                    client, backend, session, state,
                ))
                .await?;
                Self::reprepare_sql(backend, &texts, session, state).await
            };
            if let Err(e) = Box::pin(prepared).await {
                Self::send_failed(conns, &target, &e, session, state);
                BackendFault::set(fault, &target, FaultPhase::NotDelivered, &e);
                Box::pin(Self::drop_undelivered(
                    conns, &target, false, session, state,
                ))
                .await;
                return Err(e);
            }
        }

        // Unnamed-`Parse` promotion: if the held unnamed Parse matches what this
        // connection's unnamed statement already holds, skip forwarding it and
        // synthesize its `ParseComplete` to the client; otherwise forward it
        // first (re-establishing the connection's unnamed statement) and record
        // its signature. A fresh/redialed connection has no signature, so the
        // Parse is always (re)forwarded there — correctness is preserved.
        // In an open cycle it is forwarded too: the synthesized answer would
        // overtake what the backend has yet to answer, or follow its error.
        let mut inject_parse_complete = false;
        let mut new_unnamed_sig: Option<bytes::Bytes> = None;
        let unnamed_changed_in_ahead = pipeline_ahead
            && pipelined_steps
                .iter()
                .any(|step| matches!(step, Ahead::CloseUnnamed(b'S') | Ahead::PrepareUnnamed(_)));
        let unnamed_wire: &[u8] = if let Some((parse_msg, sig)) = unnamed {
            if starts_cycle
                && !skipping
                && !unnamed_changed_in_ahead
                && backend.unnamed_sig.as_deref() == Some(&sig[..])
            {
                inject_parse_complete = true;
                &[]
            } else {
                new_unnamed_sig = Some(sig.clone());
                parse_msg
            }
        } else {
            &[]
        };

        // Anything but a proven cacheable read retires the connection's
        // settings proof: the batch may change its settings.
        #[cfg(any(feature = "query-cache", feature = "edge-proxy"))]
        let proven = cache_fill.is_some();
        #[cfg(not(any(feature = "query-cache", feature = "edge-proxy")))]
        let proven = false;
        if !proven {
            backend.forget_cache_scope();
        }
        let mirror_flip_epoch = state.mirror.as_ref().map(|m| m.flip_epoch());
        // Write any pipelined owner-reset prefix, pipelined `Close`/`Parse`
        // prefix, any unpromoted unnamed `Parse`, and the extended `batch` in
        // a single vectored write (TCP) or coalesced write (TLS). When
        // `backend.unprobed` is true, a failure on the very first syscall
        // (0 bytes delivered) returns `NotDelivered` so the caller redials
        // cleanly.
        let write_res = if owner_reset_wire.is_empty()
            && pipelined_wire.is_empty()
            && unnamed_wire.is_empty()
            && !backend.unprobed
        {
            match tokio::time::timeout(
                state.limits.backend_write_timeout,
                backend.stream.write_all(batch),
            )
            .await
            {
                Ok(Ok(())) => Ok(()),
                Ok(Err(e)) => Err((
                    ProxyError::Network(format!("Backend write error: {e}")),
                    FaultPhase::OutcomeUnknown,
                )),
                Err(_) => Err((
                    ProxyError::timeout_wait("Backend write timeout"),
                    FaultPhase::OutcomeUnknown,
                )),
            }
        } else {
            let write_slices: [&[u8]; 4] =
                [&owner_reset_wire, &pipelined_wire, unnamed_wire, batch];
            Box::pin(super::vectored_io::write_extended_slices(
                &mut backend.stream,
                &write_slices,
                backend.unprobed,
                state.limits.backend_write_timeout,
            ))
            .await
        };
        if let Err((e, phase)) = write_res {
            if phase == FaultPhase::NotDelivered {
                Self::send_failed(conns, &target, &e, session, state);
                BackendFault::set(fault, &target, FaultPhase::NotDelivered, &e);
                Box::pin(Self::drop_undelivered(
                    conns,
                    &target,
                    continues_cycle.is_some(),
                    session,
                    state,
                ))
                .await;
            } else {
                Self::record_backend_failure_class(
                    state,
                    &target,
                    Self::classify_proxy_error(&e),
                    &e.to_string(),
                );
                BackendFault::set(fault, &target, phase, &e);
                Box::pin(Self::abandon_conn(conns, &target, session, state)).await;
            }
            return Err(e);
        }
        backend.unprobed = false;
        // Register delivered extended-protocol messages before reading their
        // responses so the journal can associate Parse/Bind/Execute outcomes.
        if config.tr_enabled || Self::cache_needs_capture(state) {
            Self::journal_register_batch_fast(
                session,
                batch,
                unnamed.or(reparked).map(|(msg, _)| &msg[..]),
                starts_cycle,
                !wait_ready && !settles,
                reprepare,
                stmt_facts,
            );
        }
        // An unnamed Parse the promotion did not hold (it is off, or the
        // Parse did not open its batch) replaces the socket's unnamed
        // statement: the recorded signature no longer describes it, and an
        // identical Parse must reach the backend again.
        if unnamed.is_none() && Self::batch_parses_unnamed(batch) {
            backend.unnamed_sig = None;
            backend.unnamed_untracked = true;
        }
        // Conditional reset (`skip_clean_reset`): the socket may now hold an
        // unnamed statement the promotion did not record (it is off, or the
        // Parse did not lead the batch). Parked without its reset, the next
        // session leasing it could Bind that statement without a Parse.
        #[cfg(feature = "pool-modes")]
        let current_batch_dirty_unnamed = state.backend_pool.is_some()
            && (config.pool_mode.skip_clean_reset
                || config.pool_mode.multiplex_session_settings
                || config.pool_mode.reset_on_owner_change)
            && unnamed.is_none()
            && Self::batch_parses_unnamed(batch);
        #[cfg(feature = "pool-modes")]
        if current_batch_dirty_unnamed && (!backend.dirty || !backend.non_guc_dirty) {
            backend.dirty = true;
            backend.non_guc_dirty = true;
        }

        // A missed cache lookup's response is captured as it is relayed.
        #[cfg(any(feature = "query-cache", feature = "edge-proxy"))]
        let mut captured: Option<(Vec<u8>, bool, usize)> = None;
        #[cfg(any(feature = "query-cache", feature = "edge-proxy"))]
        let capture = cache_fill.is_some() && !served_by_standby;
        #[cfg(not(any(feature = "query-cache", feature = "edge-proxy")))]
        let capture = false;

        // The client expects `ParseComplete` first; the backend won't send one
        // for a skipped Parse. On the uncaptured `Sync` hot path (`wait_ready
        // && !capture`), coalesce `[b'1', 0, 0, 0, 4]` into the first client
        // write of `stream_until_ready_buffered_with_prefix` so `ParseComplete`
        // and the backend reply travel in a single write syscall / TLS record.
        // Capture and `Flush` paths retain the standalone pre-write.
        let coalesce_parse_complete = inject_parse_complete && wait_ready && !capture;
        let mut injected: u64 = 0;
        if inject_parse_complete && !coalesce_parse_complete {
            if let Err(e) = client
                .write_all(&[b'1', 0, 0, 0, 4])
                .await
                .map_err(|e| ProxyError::client_error(format!("Client write error: {}", e)))
            {
                Box::pin(Self::abandon_conn(conns, &target, session, state)).await;
                return Err(e);
            }
            injected = 5;
        }

        #[cfg(any(feature = "query-analytics", feature = "circuit-breaker"))]
        let notes = Self::notes_responses(state);
        #[cfg(any(feature = "query-analytics", feature = "circuit-breaker"))]
        if notes && starts_cycle {
            Self::response_note_start(session);
        }

        let mut pipelined_ahead = pipeline_ahead.then(|| PipelinedAhead {
            expected: &pipelined_expected,
            done: 0,
            errored: false,
            timeout: ahead_limit,
        });
        let r = if capture {
            #[cfg(any(feature = "query-cache", feature = "edge-proxy"))]
            {
                // From the live config, as the simple protocol's capture.
                let max_capture = state.live_config.load().cache.max_cacheable_response_bytes;
                Box::pin(Self::stream_until_ready_capture_buffered(
                    client,
                    &mut backend.stream,
                    &mut backend.response_buf,
                    session,
                    RelayLimits {
                        hold_bytes: hold,
                        #[cfg(any(feature = "query-analytics", feature = "circuit-breaker"))]
                        note_errors: notes,
                        ..state.limits.relay()
                    },
                    max_capture,
                    &state.metrics,
                    #[cfg(feature = "oads")]
                    state.load_oads().as_deref(),
                    #[cfg(feature = "oads")]
                    &state.latest_primary_lsn,
                ))
                .await
                .map(|(sent, body, cacheable, rows)| {
                    captured = Some((body, cacheable, rows));
                    sent
                })
            }
            #[cfg(not(any(feature = "query-cache", feature = "edge-proxy")))]
            unreachable!("nothing is captured without a result cache")
        } else if wait_ready {
            Self::stream_until_ready_buffered_with_prefix_and_ahead(
                client,
                &mut backend.stream,
                &mut backend.response_buf,
                session,
                state,
                StreamReadOpts {
                    hold,
                    prefix: if coalesce_parse_complete {
                        &[b'1', 0, 0, 0, 4]
                    } else {
                        &[]
                    },
                    ahead: pipelined_ahead.as_mut(),
                    skip_reset_rfqs,
                },
            )
            .await
        } else if settles {
            Box::pin(Self::stream_until_settled(client, backend, session, state)).await
        } else {
            Box::pin(Self::stream_flush(client, backend, session, state)).await
        };
        #[cfg(feature = "pool-modes")]
        if skip_reset_rfqs > 0 && r.is_ok() {
            backend.pending_owner_reset = false;
            backend.owner_role_changed = false;
            // Preserve dirty marks from the current batch (which ran after the
            // pipelined reset frames on the wire).
            backend.dirty = current_batch_dirty_unnamed;
            backend.non_guc_dirty = current_batch_dirty_unnamed;
            backend.session_locks = false;
            backend.prepared.clear();
            backend.prepared_sigs_clear();
            backend.stale.clear();
            backend.unnamed_sig = None;
            backend.unnamed_untracked = current_batch_dirty_unnamed;
        }
        let (ahead_done, ahead_errored) = pipelined_ahead
            .as_ref()
            .map_or((0, false), |a| (a.done, a.errored));
        if pipeline_ahead {
            for step in pipelined_steps.into_iter().take(ahead_done) {
                match step {
                    Ahead::Close(name) => {
                        backend.stale.remove(name);
                        backend.prepared.remove(name);
                        #[cfg(feature = "pool-modes")]
                        backend.prepared_sigs_remove(name);
                    }
                    Ahead::Prepare(name) => {
                        backend.prepared.insert(name.clone());
                        #[cfg(feature = "pool-modes")]
                        if owner_reset_enabled {
                            if let Some(sig) =
                                registry.get(name).and_then(Self::parse_frame_signature)
                            {
                                backend.prepared_sigs_insert(name.clone(), sig);
                            }
                        }
                    }
                    Ahead::CloseUnnamed(b'S') => backend.unnamed_sig = None,
                    Ahead::CloseUnnamed(_) => {}
                    Ahead::PrepareUnnamed(sig) => {
                        backend.unnamed_sig = Some(sig.clone());
                        backend.unnamed_untracked = false;
                    }
                }
            }
            if !ahead_errored {
                backend.unnamed_stale = unnamed_left;
            } else {
                skipping = true;
            }
        }
        match r {
            Ok(sent) => {
                if settles {
                    session.flush_settled.store(true, Ordering::Relaxed);
                }
                #[cfg(any(feature = "query-analytics", feature = "circuit-breaker"))]
                let note = if notes && wait_ready {
                    Self::response_note_take(session)
                } else {
                    super::policy::ResponseNote::default()
                };
                #[cfg(feature = "circuit-breaker")]
                if wait_ready {
                    Self::circuit_record_response(state, &target, &note);
                } else {
                    Self::circuit_record(state, &target, true, "");
                }
                #[cfg(all(feature = "query-analytics", not(feature = "circuit-breaker")))]
                let _ = &note;
                if wait_ready {
                    Self::tenant_latency_record(state, session, tenant_started);
                }
                #[cfg(feature = "query-analytics")]
                if wait_ready {
                    if let (Some(sql), Some(started)) = (analytics_sql.as_deref(), started) {
                        #[cfg(any(feature = "query-cache", feature = "edge-proxy"))]
                        let rows = captured
                            .as_ref()
                            .map_or(note.rows, |(_, _, rows)| *rows as u64);
                        #[cfg(not(any(feature = "query-cache", feature = "edge-proxy")))]
                        let rows = note.rows;
                        Box::pin(Self::record_analytics(
                            state,
                            session,
                            sql,
                            &target,
                            started.elapsed(),
                            rows,
                            Self::analytics_error(&note),
                        ))
                        .await;
                    }
                }
                if !skipping {
                    // The connection now holds these named statements.
                    for name in defines {
                        backend.prepared.insert(name.clone());
                    }
                    #[cfg(feature = "pool-modes")]
                    if owner_reset_enabled && !defines.is_empty() {
                        Self::record_batch_defined_sigs(
                            batch,
                            session.cycle_errored.load(Ordering::Relaxed),
                            backend.prepared_sigs_mut(),
                        );
                    }
                    // ...and the (re)forwarded unnamed statement. After an error
                    // it may hold another one, or none: the backend refused the
                    // Parse, or skipped it.
                    if let Some(sig) = new_unnamed_sig {
                        backend.unnamed_sig = Some(sig);
                        backend.unnamed_untracked = false;
                    }
                }
                if session.cycle_errored.load(Ordering::Relaxed)
                    && backend.unnamed_sig.take().is_some()
                {
                    backend.unnamed_untracked = true;
                }
                #[cfg(any(feature = "query-cache", feature = "edge-proxy"))]
                if let (Some(plan), Some(fill), Some((mut body, cacheable, rows))) =
                    (cache_plan.as_deref(), cache_fill.take(), captured)
                {
                    // The capture relay has no journal handle; reconcile the
                    // transaction state from the status it recorded.
                    Self::journal_observe_status(session, state).await;
                    if cacheable && !body.is_empty() {
                        // The client's ParseComplete for a Parse the
                        // promotion kept off the wire came from here.
                        if inject_parse_complete {
                            body.splice(0..0, [b'1', 0, 0, 0, 4]);
                        }
                        let stored = Box::pin(Self::extended_cache_store(
                            &mut super::ext_cache::CacheConn {
                                client: &mut *client,
                                backend: &mut *backend,
                                session,
                                state,
                                config,
                                node: &target,
                            },
                            plan,
                            *fill,
                            Self::captured_body(body),
                            rows,
                        ))
                        .await;
                        // The client has its answer: a failed proof only
                        // costs this socket.
                        if let Err(e) = stored {
                            Self::record_backend_failure_class(
                                state,
                                &target,
                                Self::classify_proxy_error(&e),
                                &e.to_string(),
                            );
                            Box::pin(Self::abandon_conn(conns, &target, session, state)).await;
                        }
                    }
                }
                if wait_ready
                    && !session.cycle_errored.load(Ordering::Relaxed)
                    && !session.in_transaction.load(Ordering::Relaxed)
                {
                    if let Some(mirror) = state.mirror.as_ref() {
                        crate::mirror::offer_extended_batch_committed(
                            Some(mirror),
                            batch,
                            unnamed
                                .or(reparked)
                                .or(prior_unnamed)
                                .map(|(parse, _)| &parse[..]),
                            registry,
                            mirror_flip_epoch,
                        );
                    }
                }
                Ok((Some(target), sent + injected))
            }
            Err(mut e) => {
                Self::tenant_latency_record(state, session, tenant_started);
                #[cfg(any(feature = "query-analytics", feature = "circuit-breaker"))]
                let note = if notes {
                    Self::response_note_take(session)
                } else {
                    super::policy::ResponseNote::default()
                };
                #[cfg(all(feature = "circuit-breaker", not(feature = "query-analytics")))]
                let _ = note;
                // A timeout or socket error before all pipelined `Close`/`Parse`
                // frames completed means nothing of the batch itself started
                // executing on the backend: report `NotDelivered` (matching
                // `send_ahead`) and cancel/abandon the socket without demoting
                // a healthy node on a Parse lock timeout.
                let failed_in_ahead =
                    pipeline_ahead && ahead_done < pipelined_expected.len() && !ahead_errored;
                if failed_in_ahead {
                    if matches!(
                        e.class,
                        crate::FailureClass::NodeFault | crate::FailureClass::TimeoutOrWait
                    ) {
                        Self::send_failed(conns, &target, &e.error, session, state);
                        BackendFault::set(fault, &target, FaultPhase::NotDelivered, &e.error);
                    }
                    Box::pin(Self::abandon_conn(conns, &target, session, state)).await;
                } else {
                    Self::record_backend_failure_class(state, &target, e.class, &e.to_string());
                    e.progress.bytes += injected;
                    BackendFault::set_response(fault, &target, &e);
                    Box::pin(Self::abandon_conn(conns, &target, session, state)).await;
                }
                #[cfg(feature = "query-analytics")]
                if let (Some(sql), Some(started)) = (analytics_sql.as_deref(), started) {
                    Box::pin(Self::record_analytics(
                        state,
                        session,
                        sql,
                        &target,
                        started.elapsed(),
                        note.rows,
                        Some(e.to_string()),
                    ))
                    .await;
                }
                Err(e.error)
            }
        }
    }

    /// Do `steps` on a connection before the batch that needs them: send
    /// `wire`, one message for each, with a `Flush`, and take their answers
    /// out of the backend's stream. Whatever else arrives meanwhile is the
    /// client's (a notice, what an open cycle has yet to answer) and keeps
    /// its order. Returns how many steps were done: fewer than all when the
    /// backend sent an ErrorResponse. That then waits in `response_buf` as
    /// the start of the batch's response, and the backend skips the batch up
    /// to its Sync, as it skips the rest of any pipeline after an error.
    /// `limit` bounds each read and the write.
    async fn send_ahead(
        client: &mut ClientStream,
        backend: &mut BackendConn,
        mut wire: Vec<u8>,
        steps: &[Ahead<'_>],
        limit: Duration,
        session: &Arc<ClientSession>,
        state: &Arc<ServerState>,
    ) -> Result<usize> {
        // The answers start at a frame boundary, not in a suffix left by a
        // previous Flush or watch read.
        Box::pin(Self::finish_pending_backend_frames(
            client, backend, session, state,
        ))
        .await?;
        if session.cycle_errored.load(Ordering::Relaxed) {
            return Ok(0);
        }
        wire.extend_from_slice(&[b'H', 0, 0, 0, 4]);
        tokio::time::timeout(limit, backend.stream.write_all(&wire))
            .await
            .map_err(|_| ProxyError::timeout_wait("Backend write timeout ahead of a batch"))?
            .map_err(|e| {
                ProxyError::Network(format!("Backend write error ahead of a batch: {e}"))
            })?;
        let buf = &mut backend.response_buf;
        let mut done = 0;
        // Whole frames before this offset are the client's.
        let mut at = 0;
        loop {
            while let Some(len) =
                backend_frame_len(&buf[at..], state.limits.max_backend_frame_bytes)?
            {
                let end = at + 1 + len;
                if buf.len() < end {
                    break;
                }
                if buf[at] == b'E' {
                    if Self::error_ends_session(&buf[at + 5..end]) {
                        return Err(ProxyError::Network(
                            "Backend ended the connection ahead of a batch".into(),
                        ));
                    }
                    return Ok(done);
                }
                if buf[at] != steps[done].answer() {
                    at = end;
                    continue;
                }
                if end == buf.len() {
                    buf.truncate(at);
                } else {
                    let rest = buf.split_off(end);
                    buf.truncate(at);
                    buf.unsplit(rest);
                }
                done += 1;
                if done == steps.len() {
                    return Ok(done);
                }
            }
            if at > 0 {
                let sent =
                    Self::forward_buffered_backend_frames(client, buf, session, state).await?;
                state
                    .metrics
                    .bytes_sent
                    .fetch_add(sent as u64, Ordering::Relaxed);
                at = 0;
            }
            buf.reserve(16 * 1024);
            let n = tokio::time::timeout(limit, backend.stream.read_buf(buf))
                .await
                .map_err(|_| ProxyError::timeout_wait("Backend read timeout ahead of a batch"))?
                .map_err(|e| {
                    ProxyError::Network(format!("Backend read error ahead of a batch: {e}"))
                })?;
            if n == 0 {
                return Err(ProxyError::Network(
                    "Backend closed the connection ahead of a batch".into(),
                ));
            }
        }
    }

    /// Prepare a named statement on a backend connection from its original
    /// `Parse` message. The statement persists there (the implicit
    /// transaction is closed later by the real batch's `Sync`).
    pub(super) async fn reprepare_statement<S: AsyncReadExt + AsyncWriteExt + Unpin>(
        backend: &mut S,
        parse_bytes: &[u8],
        timeout: Duration,
        max_frame_bytes: usize,
    ) -> Result<()> {
        Self::ask_backend(
            backend,
            parse_bytes.to_vec(),
            b'1',
            timeout,
            max_frame_bytes,
        )
        .await
    }

    /// Send `wire`, one message, with a `Flush` to a backend that owes no
    /// answer, and discard its answer, of type `done`, and what arrives
    /// before it. `Err(Protocol)`: the backend refused it.
    async fn ask_backend<S: AsyncReadExt + AsyncWriteExt + Unpin>(
        backend: &mut S,
        mut wire: Vec<u8>,
        done: u8,
        timeout: Duration,
        max_frame_bytes: usize,
    ) -> Result<()> {
        wire.extend_from_slice(&[b'H', 0, 0, 0, 4]);
        tokio::time::timeout(timeout, backend.write_all(&wire))
            .await
            .map_err(|_| ProxyError::timeout_wait("Backend write timeout: re-prepare"))?
            .map_err(|e| ProxyError::Network(format!("re-prepare write error: {}", e)))?;
        loop {
            let read = Self::read_one_frame_type(backend, max_frame_bytes);
            match tokio::time::timeout(timeout, read)
                .await
                .map_err(|_| ProxyError::timeout_wait("Backend read timeout: re-prepare"))??
            {
                mtype if mtype == done => return Ok(()),
                b'N' | b'S' | b'A' => {} // notice, parameter change, notification
                b'E' => {
                    return Err(ProxyError::Protocol(
                        "re-prepare rejected by backend".to_string(),
                    ))
                }
                other => {
                    return Err(ProxyError::Protocol(format!(
                        "unexpected re-prepare reply: {}",
                        other as char
                    )))
                }
            }
        }
    }

    /// Give a backend socket a statement out of band, as its own cycle: the
    /// `Parse` message `parse_bytes` (after a `Close` of its name, if that
    /// is stale there), then `Sync`, reading to the `ReadyForQuery`. A
    /// backend that refuses the statement returns what it sent (asynchronous
    /// messages, `ErrorResponse`, `ReadyForQuery`): the reply to give the
    /// client instead of the batch that needed the statement. Bounded by the
    /// re-prepare timeout per read and by `max_frame_bytes` per frame.
    pub(super) async fn prepare_out_of_band<S: AsyncReadExt + AsyncWriteExt + Unpin>(
        backend: &mut S,
        parse_bytes: &[u8],
        timeout: Duration,
        max_frame_bytes: usize,
    ) -> Result<OutOfBand> {
        let mut wire = Vec::with_capacity(parse_bytes.len() + 5);
        wire.extend_from_slice(parse_bytes);
        wire.extend_from_slice(&[b'S', 0, 0, 0, 4]);
        tokio::time::timeout(timeout, backend.write_all(&wire))
            .await
            .map_err(|_| ProxyError::timeout_wait("Backend write timeout: prepare"))?
            .map_err(|e| ProxyError::Network(format!("out-of-band prepare write error: {}", e)))?;
        let mut reply = Vec::new();
        let mut parsed = false;
        let mut refused = false;
        loop {
            let mut header = [0u8; 5];
            tokio::time::timeout(timeout, backend.read_exact(&mut header))
                .await
                .map_err(|_| ProxyError::timeout_wait("Backend read timeout: prepare"))?
                .map_err(|e| {
                    ProxyError::Network(format!("out-of-band prepare read error: {}", e))
                })?;
            let len =
                backend_frame_len(&header, max_frame_bytes)?.expect("5 header bytes were read");
            let mut frame = Vec::with_capacity(len + 1);
            frame.extend_from_slice(&header);
            frame.resize(len + 1, 0);
            tokio::time::timeout(timeout, backend.read_exact(&mut frame[5..]))
                .await
                .map_err(|_| ProxyError::timeout_wait("Backend read timeout: prepare"))?
                .map_err(|e| {
                    ProxyError::Network(format!("out-of-band prepare read error: {}", e))
                })?;
            match header[0] {
                b'1' => parsed = true,
                b'3' => {}
                b'E' | b'N' | b'S' | b'A' => {
                    refused |= header[0] == b'E';
                    reply.extend_from_slice(&frame);
                }
                b'Z' if refused => {
                    let status = frame.get(5).copied().unwrap_or(b'I');
                    reply.extend_from_slice(&frame);
                    return Ok(OutOfBand::Refused { reply, status });
                }
                b'Z' if parsed => return Ok(OutOfBand::Prepared),
                b'Z' => {
                    return Err(ProxyError::Protocol(
                        "out-of-band prepare ended without a ParseComplete".to_string(),
                    ))
                }
                other => {
                    return Err(ProxyError::Protocol(format!(
                        "unexpected reply to an out-of-band prepare: {}",
                        other as char
                    )))
                }
            }
        }
    }

    /// Extract the canonical signature bytes (`sql\0 + param_count + param_oids`)
    /// from a full `Parse` wire frame (`b'P'` + 4-byte length + payload).
    #[cfg(feature = "pool-modes")]
    pub(super) fn parse_frame_signature(frame: &Bytes) -> Option<Bytes> {
        if frame.first() != Some(&b'P') || frame.len() < 6 {
            return None;
        }
        let payload = &frame[5..];
        let name_end = payload.iter().position(|&b| b == 0)?;
        let sig_start = 5 + name_end + 1;
        (sig_start <= frame.len()).then(|| frame.slice(sig_start..))
    }

    /// Borrowed counterpart to [`Self::parse_frame_signature`] for zero-alloc
    /// signature comparisons on the Row 14 re-prepare path.
    #[cfg(feature = "pool-modes")]
    pub(super) fn parse_frame_signature_slice(frame: &[u8]) -> Option<&[u8]> {
        if frame.first() != Some(&b'P') || frame.len() < 6 {
            return None;
        }
        let payload = &frame[5..];
        let name_end = payload.iter().position(|&b| b == 0)?;
        Some(&payload[name_end + 1..])
    }

    /// Returns `true` when `batch` sends `Parse(name, ...)` before any
    /// `Close(S, name)` (meaning any pre-existing statement `name` on the
    /// backend must be closed ahead of `batch` to avoid 42P05). Returns
    /// `false` for continuation batches (after `Flush`) that do not carry a
    /// `Parse` frame for `name`.
    #[cfg(feature = "pool-modes")]
    pub(super) fn batch_parses_before_close(batch: &[u8], name: &str) -> bool {
        let mut at = 0usize;
        while let Some(head) = batch.get(at..at + 5) {
            let len = u32::from_be_bytes([head[1], head[2], head[3], head[4]]) as usize;
            if len < 4 {
                break;
            }
            let end = at.saturating_add(1).saturating_add(len);
            let Some(payload) = batch.get(at + 5..end) else {
                break;
            };
            match head[0] {
                b'C' if Self::stmt_kind_name(payload) == Some(name) => return false,
                b'P' if Self::parse_stmt_name(payload) == name => return true,
                _ => {}
            }
            at = end;
        }
        false
    }

    /// Record named `Parse` signatures executed in `batch` onto
    /// `prepared_sigs`. On an errored cycle, store an empty sentinel so later
    /// `Bind`/`Parse` calls fail-closed (never skipping `Parse` or risking 42P05).
    #[cfg(feature = "pool-modes")]
    pub(super) fn record_batch_defined_sigs(
        batch: &[u8],
        errored: bool,
        prepared_sigs: &mut HashMap<String, Bytes>,
    ) {
        let mut at = 0usize;
        while let Some(head) = batch.get(at..at + 5) {
            let len = u32::from_be_bytes([head[1], head[2], head[3], head[4]]) as usize;
            if len < 4 {
                break;
            }
            let end = at.saturating_add(1).saturating_add(len);
            let Some(payload) = batch.get(at + 5..end) else {
                break;
            };
            if head[0] == b'P' {
                let name = Self::parse_stmt_name(payload);
                if !name.is_empty() {
                    let sig = if errored {
                        Bytes::new()
                    } else {
                        let name_end = name.len();
                        Bytes::copy_from_slice(&payload[name_end + 1..])
                    };
                    prepared_sigs.insert(name.to_string(), sig);
                }
            }
            at = end;
        }
    }

    /// Update `bc`'s server-side prepared statement tracking after a successful
    /// simple-protocol `DISCARD ALL` / `DEALLOCATE` statement (Row 14).
    #[cfg(feature = "pool-modes")]
    fn apply_simple_prepared_effects(bc: &mut BackendConn, sql: &str) {
        for stmt in super::sql_prepared::statements(sql) {
            match super::sql_prepared::statement_effect(stmt) {
                Some(super::sql_prepared::PrepareEffect::DeallocateAll) => {
                    bc.prepared.clear();
                    bc.prepared_sigs_clear();
                    bc.stale.clear();
                }
                Some(super::sql_prepared::PrepareEffect::Deallocate(name)) => {
                    bc.prepared.remove(&name);
                    bc.prepared_sigs_remove(&name);
                    bc.stale.remove(&name);
                }
                _ => {}
            }
        }
    }

    /// Append a statement-kind `Close` of `name` to `wire`.
    pub(super) fn push_close_statement(wire: &mut Vec<u8>, name: &str) {
        Self::push_close(wire, b'S', name);
    }

    /// Append a `Close` of `name` to `wire`: `kind` `S` (statement) or `P`
    /// (portal).
    fn push_close(wire: &mut Vec<u8>, kind: u8, name: &str) {
        wire.push(b'C');
        wire.extend_from_slice(&((4 + 1 + name.len() + 1) as u32).to_be_bytes());
        wire.push(kind);
        wire.extend_from_slice(name.as_bytes());
        wire.push(0);
    }

    /// Close the named statement `name` out of band (F2). PostgreSQL does not
    /// treat closing a name it does not hold as an error. Bounded by the
    /// re-prepare timeout.
    pub(super) async fn close_statement<S: AsyncReadExt + AsyncWriteExt + Unpin>(
        backend: &mut S,
        name: &str,
        timeout: Duration,
        max_frame_bytes: usize,
    ) -> Result<()> {
        let mut wire = Vec::with_capacity(name.len() + 11);
        Self::push_close_statement(&mut wire, name);
        Self::ask_backend(backend, wire, b'3', timeout, max_frame_bytes).await
    }

    /// What stays of `stale` (see [`UnnamedStale`]) once `batch` reaches its
    /// socket at the start of a cycle, or `Err` with what must be closed before
    /// it. A first message that is an unnamed `Parse` (`held_parse`: the one
    /// the promotion held aside leads the batch) replaces the statement, even
    /// when it fails. Any other use of a stale object counts, a later unnamed
    /// Parse or Bind to the unnamed portal included (an error before it skips
    /// the rest of the cycle, so it may never run). A Flush-terminated batch
    /// (`!wait_ready`) leaves the cycle open, and its later batches are not
    /// checked: whatever is still stale is closed before it.
    pub(super) fn unnamed_stale_after(
        batch: &[u8],
        held_parse: bool,
        wait_ready: bool,
        mut stale: UnnamedStale,
    ) -> std::result::Result<UnnamedStale, UnnamedStale> {
        if held_parse {
            stale.statement = false;
        }
        let mut lead = !held_parse;
        let mut at = 0;
        while let Some(head) = batch.get(at..at + 5) {
            let len = (u32::from_be_bytes([head[1], head[2], head[3], head[4]]) as usize).max(4);
            let body = batch.get(at + 5..at + 1 + len).unwrap_or_default();
            let unnamed = body.first() == Some(&0);
            let uses = match head[0] {
                b'P' if unnamed && lead => {
                    stale.statement = false;
                    false
                }
                b'P' => unnamed && stale.statement,
                b'B' => {
                    (unnamed && stale.portal)
                        || (stale.statement && Self::bind_stmt_ref(body).is_none())
                }
                b'E' => unnamed && stale.portal,
                b'D' | b'C' => match body {
                    [b'S', 0, ..] => stale.statement,
                    [b'P', 0, ..] => stale.portal,
                    _ => false,
                },
                _ => false,
            };
            if uses {
                return Err(stale);
            }
            lead = false;
            at += 1 + len;
        }
        if !wait_ready && stale.any() {
            return Err(stale);
        }
        Ok(stale)
    }

    /// `batch` has an unnamed `Parse`.
    pub(super) fn batch_parses_unnamed(batch: &[u8]) -> bool {
        let mut at = 0;
        while let Some(head) = batch.get(at..at + 6) {
            if head[0] == b'P' && head[5] == 0 {
                return true;
            }
            at += 1 + (u32::from_be_bytes([head[1], head[2], head[3], head[4]]) as usize).max(4);
        }
        false
    }

    /// Whether `batch` contains a `Bind` referencing the unnamed statement `""`.
    #[cfg(feature = "query-analytics")]
    fn batch_binds_unnamed_stmt(batch: &[u8]) -> bool {
        let mut at = 0;
        while let Some(head) = batch.get(at..at + 5) {
            let len = (u32::from_be_bytes([head[1], head[2], head[3], head[4]]) as usize).max(4);
            if head[0] == b'B' {
                if let Some(body) = batch.get(at + 5..at + 1 + len) {
                    if Self::bind_stmt_ref(body).is_none() {
                        return true;
                    }
                }
            }
            at += 1 + len;
        }
        false
    }

    /// Read exactly one backend message frame (5-byte header + body) and return
    /// its type byte, discarding the body. Used to consume the `ParseComplete`
    /// produced by an out-of-band re-prepare.
    pub(super) async fn read_one_frame_type<S: AsyncReadExt + Unpin>(
        backend: &mut S,
        max_frame_bytes: usize,
    ) -> Result<u8> {
        let mut header = [0u8; 5];
        backend
            .read_exact(&mut header)
            .await
            .map_err(|e| ProxyError::Network(format!("re-prepare read error: {}", e)))?;
        // H-07: validate before trusting the length, and never allocate the
        // advertised body size — discard it through a fixed scratch buffer.
        let len = backend_frame_len(&header, max_frame_bytes)?.expect("5 header bytes were read");
        let mut remaining = len - 4;
        let mut scratch = vec![0u8; 4096];
        while remaining > 0 {
            let n = remaining.min(scratch.len());
            backend
                .read_exact(&mut scratch[..n])
                .await
                .map_err(|e| ProxyError::Network(format!("re-prepare body read error: {}", e)))?;
            remaining -= n;
        }
        Ok(header[0])
    }

    /// Name a `Parse` defines: its first cstring. `""` is the unnamed
    /// statement, which is per-protocol transient and never tracked.
    pub(super) fn parse_stmt_name(payload: &[u8]) -> &str {
        let end = payload.iter().position(|&b| b == 0).unwrap_or(0);
        std::str::from_utf8(&payload[..end]).unwrap_or("")
    }

    /// Prepared-statement name a `Bind` references: the *second* cstring
    /// (portal name first, then statement name). `None` for the unnamed
    /// statement.
    pub(super) fn bind_stmt_ref(payload: &[u8]) -> Option<&str> {
        let portal_end = payload.iter().position(|&b| b == 0)?;
        let rest = &payload[portal_end + 1..];
        let stmt_end = rest.iter().position(|&b| b == 0)?;
        let name = std::str::from_utf8(&rest[..stmt_end]).ok()?;
        (!name.is_empty()).then_some(name)
    }

    /// Statement name a `Describe`/`Close` targets — only when it is
    /// statement-kind (`'S'`, not portal `'P'`). `None` otherwise.
    pub(super) fn stmt_kind_name(payload: &[u8]) -> Option<&str> {
        if payload.first() != Some(&b'S') {
            return None;
        }
        let rest = &payload[1..];
        let end = rest.iter().position(|&b| b == 0)?;
        let name = std::str::from_utf8(&rest[..end]).ok()?;
        (!name.is_empty()).then_some(name)
    }

    /// Stream backend response frames to the client until ReadyForQuery (end
    /// of a Sync/simple-query response). Forwards bytes verbatim, coalescing
    /// all currently-complete frames into one write and keeping only a
    /// partial-frame tail buffered, so proxy memory stays O(frame) rather
    /// than O(result). Also yields on CopyInResponse/CopyBothResponse so the
    /// client can supply COPY data. Updates `tx_state` from the RFQ status.
    /// Returns bytes streamed to the client.
    #[cfg(test)]
    pub(super) async fn stream_until_ready<B: tokio::io::AsyncRead + Unpin>(
        client: &mut ClientStream,
        backend: &mut B,
        session: &Arc<ClientSession>,
        state: &Arc<ServerState>,
    ) -> std::result::Result<u64, ResponseFailure> {
        Self::stream_until_ready_buffered(client, backend, &mut BytesMut::new(), session, state, 0)
            .await
    }

    /// `hold` (TR-09, see [`Self::tr_hold_bytes`]): keep complete frames in
    /// `buf` instead of writing them until ReadyForQuery, while they total at
    /// most this many bytes; past that they are published and the response
    /// streams on. A fault while holding has published nothing. 0 = stream.
    pub(super) async fn stream_until_ready_buffered<B: tokio::io::AsyncRead + Unpin>(
        client: &mut ClientStream,
        backend: &mut B,
        buf: &mut BytesMut,
        session: &Arc<ClientSession>,
        state: &Arc<ServerState>,
        hold: usize,
    ) -> std::result::Result<u64, ResponseFailure> {
        Self::stream_until_ready_buffered_with_prefix(
            client,
            backend,
            buf,
            session,
            state,
            hold,
            &[],
        )
        .await
    }

    /// Like [`Self::stream_until_ready_buffered`], coalescing `prefix` (e.g.
    /// promoted unnamed-`Parse` `ParseComplete` `[b'1', 0, 0, 0, 4]`) into the
    /// first client write so it travels in one syscall / TLS record with the
    /// backend's reply frames. If the backend faults before any frame is
    /// published, `prefix` is not written either (`progress.bytes == 0`).
    pub(super) async fn stream_until_ready_buffered_with_prefix<B: tokio::io::AsyncRead + Unpin>(
        client: &mut ClientStream,
        backend: &mut B,
        buf: &mut BytesMut,
        session: &Arc<ClientSession>,
        state: &Arc<ServerState>,
        hold: usize,
        prefix: &[u8],
    ) -> std::result::Result<u64, ResponseFailure> {
        Self::stream_until_ready_buffered_with_prefix_and_ahead(
            client,
            backend,
            buf,
            session,
            state,
            StreamReadOpts {
                hold,
                prefix,
                ahead: None,
                skip_reset_rfqs: 0,
            },
        )
        .await
    }

    /// Row 14 cold path: drain pipelined owner-change reset `Query` cycle(s)
    /// silently before reading `ahead` or batch frames.
    async fn drain_pipelined_owner_reset<B: tokio::io::AsyncRead + Unpin>(
        backend: &mut B,
        buf: &mut BytesMut,
        state: &ServerState,
        mut skip_reset_rfqs: usize,
        backend_read_timeout: Duration,
        response_deadline: Option<tokio::time::Instant>,
    ) -> Result<()> {
        while skip_reset_rfqs > 0 {
            let mut reset_err: Option<ProxyError> = None;
            loop {
                let len = match backend_frame_len(buf, state.limits.max_backend_frame_bytes) {
                    Ok(Some(len)) => len,
                    Ok(None) => break,
                    Err(error) => {
                        reset_err = Some(error);
                        break;
                    }
                };
                let frame_total = len + 1;
                if buf.len() < frame_total {
                    break;
                }
                let mtype = buf[0];
                if mtype == b'E' {
                    reset_err = Some(ProxyError::Protocol(
                        "pipelined owner-change reset rejected by backend".into(),
                    ));
                    break;
                }
                let status = if mtype == b'Z' && frame_total >= 6 {
                    Some(buf[5])
                } else {
                    None
                };
                let _ = buf.split_to(frame_total);
                if let Some(st) = status {
                    if st != b'I' {
                        reset_err = Some(ProxyError::Protocol(format!(
                            "pipelined owner-change reset left non-idle status {}",
                            st as char
                        )));
                        break;
                    }
                    skip_reset_rfqs -= 1;
                    if skip_reset_rfqs == 0 {
                        break;
                    }
                }
            }
            if let Some(error) = reset_err {
                return Err(error);
            }
            if skip_reset_rfqs > 0 {
                if buf.is_empty() {
                    if buf.capacity() < 2048 {
                        buf.reserve(4096);
                    }
                } else if buf.capacity().saturating_sub(buf.len()) < 4096 {
                    buf.reserve(16384);
                }
                let n = tokio::time::timeout(
                    read_budget(backend_read_timeout, response_deadline)?,
                    backend.read_buf(&mut *buf),
                )
                .await
                .map_err(|_| ProxyError::timeout_wait("Backend read timeout during owner reset"))?
                .map_err(|e| {
                    ProxyError::Network(format!("Backend read error during owner reset: {e}"))
                })?;
                if n == 0 {
                    return Err(ProxyError::Network(
                        "Backend closed the connection during owner reset".into(),
                    ));
                }
            }
        }
        Ok(())
    }

    /// Row 13 cold path: strip completions for pipelined `Close`/`Parse` frames
    /// sent ahead of this batch while forwarding async frames (`N`/`S`/`A`).
    /// Returns `(extra_bytes_sent, errored)`.
    async fn drain_pipelined_ahead<B: tokio::io::AsyncRead + Unpin>(
        client: &mut ClientStream,
        backend: &mut B,
        buf: &mut BytesMut,
        session: &ClientSession,
        state: &ServerState,
        a: &mut PipelinedAhead<'_>,
        response_deadline: Option<tokio::time::Instant>,
    ) -> Result<(u64, bool)> {
        let client_write_timeout = state.limits.client_write_timeout;
        let mut sent = 0u64;
        while a.done < a.expected.len() && !a.errored {
            let mut ahead_err = None;
            loop {
                let len = match backend_frame_len(buf, state.limits.max_backend_frame_bytes) {
                    Ok(Some(len)) => len,
                    Ok(None) => break,
                    Err(error) => {
                        ahead_err = Some(error);
                        break;
                    }
                };
                let frame_total = len + 1;
                if buf.len() < frame_total {
                    break;
                }
                let mtype = buf[0];
                if mtype == b'E' {
                    if Self::error_ends_session(&buf[5..frame_total]) {
                        return Err(ProxyError::Network(
                            "Backend ended the connection ahead of a batch".into(),
                        ));
                    }
                    a.errored = true;
                    break;
                }
                if mtype == a.expected[a.done] {
                    let _ = buf.split_to(frame_total);
                    a.done += 1;
                    if a.done == a.expected.len() {
                        break;
                    }
                    continue;
                }
                Self::tally_frame(session, mtype);
                #[cfg(any(feature = "query-cache", feature = "edge-proxy"))]
                if mtype == b'S' {
                    #[cfg(feature = "query-cache")]
                    if state.query_cache.is_some() {
                        session.cache_ineligible.store(true, Ordering::Relaxed);
                    }
                    #[cfg(feature = "edge-proxy")]
                    session.edge_ineligible.store(true, Ordering::Relaxed);
                }
                let filter_hdb = mtype == b'S'
                    && !state
                        .metrics
                        .policy
                        .forward_hdb_params
                        .load(Ordering::Relaxed)
                    && Self::is_hdb_parameter_status(&buf[..frame_total]);
                let filtered = Self::filter_hdb_parameter_frames(&buf[..frame_total], !filter_hdb);
                let to_client = filtered.as_ref();
                if !to_client.is_empty() {
                    tokio::time::timeout(client_write_timeout, client.write_all(to_client))
                        .await
                        .map_err(|_| ProxyError::client_error("Client write timeout"))?
                        .map_err(|e| {
                            ProxyError::client_error(format!("Client write error: {e}"))
                        })?;
                    sent += to_client.len() as u64;
                }
                let _ = buf.split_to(frame_total);
            }
            if let Some(error) = ahead_err {
                return Err(error);
            }
            if a.done < a.expected.len() && !a.errored {
                if buf.is_empty() {
                    if buf.capacity() < 2048 {
                        buf.reserve(4096);
                    }
                } else if buf.capacity().saturating_sub(buf.len()) < 4096 {
                    buf.reserve(16384);
                }
                let n = tokio::time::timeout(
                    read_budget(a.timeout, response_deadline)?,
                    backend.read_buf(&mut *buf),
                )
                .await
                .map_err(|_| ProxyError::timeout_wait("Backend read timeout ahead of a batch"))?
                .map_err(|e| {
                    ProxyError::Network(format!("Backend read error ahead of a batch: {e}"))
                })?;
                if n == 0 {
                    return Err(ProxyError::Network(
                        "Backend closed the connection ahead of a batch".into(),
                    ));
                }
            }
        }
        Ok((sent, a.errored))
    }

    pub(super) async fn stream_until_ready_buffered_with_prefix_and_ahead<
        B: tokio::io::AsyncRead + Unpin,
    >(
        client: &mut ClientStream,
        backend: &mut B,
        buf: &mut BytesMut,
        session: &Arc<ClientSession>,
        state: &Arc<ServerState>,
        opts: StreamReadOpts<'_, '_>,
    ) -> std::result::Result<u64, ResponseFailure> {
        let StreamReadOpts {
            hold,
            prefix,
            mut ahead,
            mut skip_reset_rfqs,
        } = opts;
        let client_write_timeout = state.limits.client_write_timeout;
        let backend_read_timeout = state.limits.backend_read_timeout;
        let response_deadline = state
            .limits
            .backend_response_timeout
            .map(|d| tokio::time::Instant::now() + d);
        // TR-06: observe only what belongs to an explicit transaction, under a
        // recording mode; everything else pays no hashing.
        let mut observation =
            Observation::of_response(session, state.limits.tr_max_observation_bytes);
        let mut sent: u64 = 0;
        let mut pending_prefix: &[u8] = prefix;
        let mut had_error = false;
        let mut command_complete = false;
        // TR-09: bytes of complete frames held in `buf`, and whether what the
        // client has been shown includes a CommandComplete/ErrorResponse.
        let holding = hold > 0;
        let mut hold = hold;
        let mut held = 0usize;
        let mut published_terminal = false;
        // TR-07: per-statement completions and the first error are collected
        // only when the forward path registered something for this cycle.
        let capture_armed = session.journal_armed.load(Ordering::Relaxed);
        let mut completions: Vec<crate::journal_capture::Completion> = Vec::new();
        let mut first_error: Option<(String, String)> = None;
        let mut proven = 0usize;
        let mut raw_failed = session.cycle_errored.load(Ordering::Relaxed);
        let mut prior_error = raw_failed;
        let mut prepared_consumed = 0usize;
        #[cfg(any(feature = "query-analytics", feature = "circuit-breaker"))]
        let note_errors = Self::notes_responses(state);
        #[cfg(feature = "query-analytics")]
        let count_rows = state.analytics.is_some();
        #[cfg(feature = "oads")]
        let oads_reg = state.load_oads();
        #[cfg(feature = "oads")]
        let mut oads_cursor = oads_reg.is_some().then(|| Box::new(OadsRelayCursor::new()));

        let response = async {
            loop {
                // Row 14: drain any pipelined owner-change reset `Query`
                // cycle(s) silently before reading `ahead` or batch frames.
                if skip_reset_rfqs > 0 {
                    Box::pin(Self::drain_pipelined_owner_reset(
                        backend,
                        buf,
                        state,
                        skip_reset_rfqs,
                        backend_read_timeout,
                        response_deadline,
                    ))
                    .await?;
                    skip_reset_rfqs = 0;
                }
                // Row 13: strip completions for pipelined `Close`/`Parse`
                // frames sent ahead of this batch while forwarding async
                // frames (`N`/`S`/`A`) in exact arrival order and surfacing
                // any `ErrorResponse` (`E`) verbatim.
                if let Some(a) = ahead
                    .as_deref_mut()
                    .filter(|a| a.done < a.expected.len() && !a.errored)
                {
                    let (ahead_sent, errored) = Box::pin(Self::drain_pipelined_ahead(
                        client,
                        backend,
                        buf,
                        session,
                        state,
                        a,
                        response_deadline,
                    ))
                    .await?;
                    sent += ahead_sent;
                    if errored {
                        pending_prefix = &[];
                    }
                }
                // Walk complete frames in `buf` (after any held ones), stopping
                // at a boundary frame.
                let mut consumed = held;
                let mut ready_status: Option<u8> = None;
                let mut yield_for_copy = false;
                let mut frame_error = None;
                let mut has_filtered_hdb_param = false;
                loop {
                    let rem = &buf[consumed..];
                    // H-07: a malformed header (len < 4, or above the budget) is
                    // an error NOW, not "wait for more bytes" — no byte count can
                    // make it valid and the accumulator must not chase it.
                    let len = match backend_frame_len(rem, state.limits.max_backend_frame_bytes) {
                        Ok(Some(len)) => len,
                        Ok(None) => break,
                        Err(error) => {
                            frame_error = Some(error);
                            break;
                        }
                    };
                    if rem.len() < len + 1 {
                        break; // incomplete — need more bytes
                    }
                    let frame_total = len + 1;
                    let mtype = rem[0];
                    if mtype == b'C' && prior_error {
                        frame_error = Some(ProxyError::Protocol("backend CommandComplete after ErrorResponse".into()));
                        break;
                    }
                    prior_error |= mtype == b'E';
                    Self::tally_frame(session, mtype);
                    consumed += frame_total;
                    if mtype == b'E' {
                        had_error = true;
                        Self::note_shard_routing_error(&state.metrics.policy, &rem[..frame_total]);
                        #[cfg(any(feature = "query-analytics", feature = "circuit-breaker"))]
                        if note_errors {
                            Self::note_error_frame(session, &rem[..frame_total]);
                        }
                    }
                    if mtype == b'C' {
                        command_complete = true;
                        #[cfg(feature = "query-analytics")]
                        if count_rows {
                            session.response_rows.fetch_add(
                                Self::command_complete_rows(&rem[..frame_total]),
                                Ordering::Relaxed,
                            );
                        }
                    }
                    if let Some(obs) = observation.as_mut() {
                        obs.note(&rem[..frame_total]);
                    }
                    if capture_armed {
                        if let Err(error) = Self::journal_note_frame(
                            &rem[..frame_total], &mut completions, &mut first_error,
                        ) {
                            consumed -= frame_total;
                            frame_error = Some(error);
                            break;
                        }
                        if mtype == b'C' && first_error.is_none() && matches!(completions.last(),
                            Some(crate::journal_capture::Completion::Tag(tag))
                            if tag.eq_ignore_ascii_case("COMMIT") || tag.eq_ignore_ascii_case("COMMIT PREPARED")) {
                            proven = completions.len();
                        }
                    }
                    #[cfg(any(feature = "query-cache", feature = "edge-proxy"))]
                    if mtype == b'S' {
                        #[cfg(feature = "query-cache")]
                        if state.query_cache.is_some() {
                            session.taint_lease_cache(
                                crate::cache::IneligibilityReason::SessionStateMutation,
                            );
                        }
                        #[cfg(feature = "edge-proxy")]
                        session.edge_ineligible.store(true, Ordering::Relaxed);
                    }
                    if mtype == b'S'
                        && !state
                            .metrics
                            .policy
                            .forward_hdb_params
                            .load(Ordering::Relaxed)
                        && Self::is_hdb_parameter_status(&rem[..frame_total])
                    {
                        has_filtered_hdb_param = true;
                    }
                    if mtype == b'Z' {
                        // ReadyForQuery: payload is one status byte at rem[5].
                        ready_status = Some(if frame_total >= 6 { rem[5] } else { b'I' });
                        break;
                    }
                    if mtype == b'G' || mtype == b'W' {
                        // CopyInResponse / CopyBothResponse: the backend now wants
                        // CopyData from the client — forward up to here and yield.
                        yield_for_copy = true;
                        break;
                    }
                }

                // The common armed cycle arrives whole: its ReadyForQuery is
                // in hand, nothing is held from an earlier Flush/COPY boundary
                // and no explicit commit needs its prefix proven. Stashing its
                // metadata only for the observation below to merge it back
                // yields this same outcome, so hand it over directly (under
                // the same bound) and keep the stash off every write's path.
                let direct = ready_status.is_some()
                    && frame_error.is_none()
                    && !session.journal_response_pending.load(Ordering::Acquire);
                if capture_armed && direct {
                    Self::journal_direct_response_fits(
                        &completions,
                        first_error.as_ref(),
                        state.limits.max_pending_bytes,
                    )?;
                } else if capture_armed
                    && (!completions.is_empty() || first_error.is_some() || proven != 0)
                {
                    prepared_consumed = prepared_consumed.saturating_add(Self::journal_stash_proven_response(
                        session, state, std::mem::take(&mut completions), first_error.take(),
                        std::mem::take(&mut proven),
                    ).await?);
                }

                if let Some(error) = frame_error {
                    // A later invalid frame cannot erase a valid earlier
                    // committed prefix, even if no client bytes are published.
                    if !raw_failed {
                        if capture_armed {
                            let applied = Self::observe_prepared_commit_frames_skipping(&buf[..consumed], state, prepared_consumed);
                            Self::journal_mark_raw_prepared(session, applied);
                        } else { Self::observe_prepared_commit_frames(&buf[..consumed], state); }
                    }
                    return Err(error);
                }

                // C-02: with the query cache on, settle the cycle's capture
                // ops — and move the cache generations of what it wrote —
                // BEFORE the ReadyForQuery that acknowledges it reaches the
                // client, so no read that starts after the acknowledgement is
                // served a pre-commit entry. Without a cache nothing depends
                // on that ordering, so the observation stays after the write,
                // off the client's round trip (as before C-02).
                let mut outcome =
                    ready_status.map(|status| crate::journal_capture::ResponseOutcome {
                        status,
                        completions: std::mem::take(&mut completions),
                        error: first_error.take(),
                    });
                let early = if Self::cache_needs_capture(state) {
                    outcome
                        .take()
                        .and_then(|o| Self::journal_observe_sync(session, state, o))
                } else {
                    None
                };

                let prepared_at_ready = early.as_ref().is_some_and(|cycle| {
                    cycle.ops.iter().any(|op| matches!(op, crate::journal_capture::JournalOp::PreparedCommitted))
                });

                // TR-09: a held response is published at its ReadyForQuery,
                // at a COPY yield, or once it outgrows `hold`.
                let publish = ready_status.is_some() || yield_for_copy || consumed > hold;
                if publish && consumed > 0 {
                    if !raw_failed && !prepared_at_ready {
                        if capture_armed {
                            let applied = Self::observe_prepared_commit_frames_skipping(&buf[..consumed], state, prepared_consumed);
                            Self::journal_mark_raw_prepared(session, applied);
                        } else { Self::observe_prepared_commit_frames(&buf[..consumed], state); }
                    }
                    raw_failed |= had_error;
                    let filtered =
                        Self::filter_hdb_parameter_frames(&buf[..consumed], !has_filtered_hdb_param);
                    #[cfg(feature = "oads")]
                    let filtered = if let (Some(reg), Some(cursor)) =
                        (oads_reg.as_deref(), oads_cursor.as_deref_mut())
                    {
                        Self::process_oads_outbound_frames(filtered, cursor, session, reg).0
                    } else {
                        filtered
                    };
                    let to_client = filtered.as_ref();
                    let write_res: Result<()> = if pending_prefix.is_empty() {
                        tokio::time::timeout(
                            client_write_timeout,
                            client.write_all(to_client),
                        )
                        .await
                        .map_err(|_| ProxyError::client_error("Client write timeout"))
                        .and_then(|r| {
                            r.map_err(|e| ProxyError::client_error(format!("Client write error: {}", e)))
                        })
                    } else {
                        tokio::time::timeout(
                            client_write_timeout,
                            client.write_all_slices(&[pending_prefix, to_client]),
                        )
                        .await
                        .map_err(|_| ProxyError::client_error("Client write timeout"))
                        .and_then(|r| {
                            r.map_err(|e| ProxyError::client_error(format!("Client write error: {}", e)))
                        })
                    };
                    if let Err(err) = write_res {
                        if capture_armed {
                            let observed = early.or_else(|| {
                                outcome
                                    .take()
                                    .and_then(|o| Self::journal_observe_sync(session, state, o))
                            });
                            if let Some(cycle) = observed {
                                Box::pin(Self::journal_observe_finish(session, state, cycle)).await;
                            }
                        }
                        return Err(err);
                    }
                    if !pending_prefix.is_empty() {
                        sent += std::mem::take(&mut pending_prefix).len() as u64;
                    }
                    sent += to_client.len() as u64;
                    if consumed == buf.len() {
                        buf.clear();
                    } else {
                        let _ = buf.split_to(consumed);
                    }
                    prepared_consumed = 0;
                    published_terminal = had_error || command_complete;
                    held = 0;
                    hold = 0;
                } else if !publish {
                    held = consumed;
                }

                if let Some(status) = ready_status {
                    Self::note_ready_for_query(session, status, had_error);
                    Self::note_copy_left(session);
                    Self::note_observation(session, status, observation.as_ref());
                    #[cfg(feature = "oads")]
                    if let (Some(reg), Some(cursor)) =
                        (oads_reg.as_deref(), oads_cursor.as_deref())
                    {
                        Box::pin(Self::finish_oads_relay_response(
                            reg,
                            cursor,
                            session,
                            &state.latest_primary_lsn,
                        ))
                        .await;
                    }
                    let observed = early.or_else(|| {
                        outcome
                            .take()
                            .and_then(|o| Self::journal_observe_sync(session, state, o))
                    });
                    if let Some(cycle) = observed {
                        Self::journal_observe_finish(session, state, cycle).await;
                    }
                    // Row 21: release oversized idle response buffers so
                    // quiescent backend sockets do not pin 16 KiB+ each.
                    if buf.is_empty() && buf.capacity() > 4096 {
                        *buf = BytesMut::new();
                    }
                    return Ok(sent);
                }
                if yield_for_copy {
                    // The backend now awaits CopyData from the client; the session
                    // is mid-COPY, not at a clean boundary. Mark it so pool release
                    // is suppressed until the COPY drains (cleared in the CopyDone
                    // path). Harmless in session mode (release is a no-op there).
                    session
                        .copy_in_progress
                        .store(true, std::sync::atomic::Ordering::Relaxed);
                    return Ok(sent);
                }

                // Read straight into the frame accumulator — no zeroed scratch, no
                // copy. Start compact (4 KiB) for point reads; scale to 16 KiB /
                // 64 KiB when streaming multi-chunk responses.
                if sent == 0 && buf.is_empty() {
                    if buf.capacity() < 4096 {
                        buf.reserve(4096);
                    }
                } else {
                    let want = if sent >= 16384 { 65536 } else { 16384 };
                    if buf.capacity().saturating_sub(buf.len()) < want {
                        buf.reserve(want);
                    }
                }
                let n = tokio::time::timeout(
                    read_budget(backend_read_timeout, response_deadline)?,
                    backend.read_buf(&mut *buf),
                )
                .await
                .map_err(|_| ProxyError::timeout_wait("Backend read timeout"))?
                .map_err(|e| ProxyError::Network(format!("Backend read error: {}", e)))?;
                if n == 0 {
                    return Err(ProxyError::Connection(
                        "Backend closed mid-response".to_string(),
                    ));
                }
            }
        }
        .await;
        response.map_err(|error| {
            let class = Self::classify_proxy_error(&error);
            ResponseFailure {
                error,
                progress: ResponseProgress {
                    bytes: sent,
                    terminal: if holding {
                        published_terminal
                    } else {
                        had_error || command_complete
                    },
                    raw: false,
                },
                class,
            }
        })
    }

    /// Like `stream_until_ready` but also captures the full response bytes for
    /// caching (query-cache and/or edge cache — one shared capture).
    /// Returns `(bytes_sent, captured, cacheable, row_count)`.
    /// `cacheable` is false if the response carried an `ErrorResponse`, ended in
    /// a non-idle transaction status, yielded for COPY, or contained an
    /// asynchronous backend frame — NotificationResponse ('A'), NoticeResponse
    /// ('N'), or ParameterStatus ('S'). Async frames belong to THIS session's
    /// moment in time (a LISTENing session's notification, a GUC change);
    /// replaying them to every later hitter would leak the notification
    /// payload cross-session and desynchronize hitters' parameter state. The
    /// frames are still forwarded to the live requester — only the store is
    /// suppressed.
    ///
    /// `max_capture_bytes` ([cache] `max_cacheable_response_bytes`) bounds the
    /// capture buffer: the capture is a *transient* held per concurrent
    /// session ON TOP of the bytes already streamed out, so an unbounded one
    /// let a single `SELECT * FROM big_table` pin the whole result set in the
    /// proxy. The moment appending would cross the bound the buffer is dropped
    /// (memory freed immediately), nothing further is captured, and the
    /// response is reported non-cacheable. Forwarding to the client is
    /// untouched — the client still receives every byte, byte-for-byte.
    #[cfg(any(feature = "query-cache", feature = "edge-proxy"))]
    #[cfg(test)]
    pub(super) async fn stream_until_ready_capture<B: tokio::io::AsyncRead + Unpin>(
        client: &mut ClientStream,
        backend: &mut B,
        session: &Arc<ClientSession>,
        relay: RelayLimits,
        max_capture_bytes: usize,
        metrics: &ServerMetrics,
    ) -> std::result::Result<(u64, Vec<u8>, bool, usize), ResponseFailure> {
        Self::stream_until_ready_capture_buffered(
            client,
            backend,
            &mut BytesMut::new(),
            session,
            relay,
            max_capture_bytes,
            metrics,
            #[cfg(feature = "oads")]
            None,
            #[cfg(feature = "oads")]
            &AtomicU64::new(0),
        )
        .await
    }

    /// A captured response as the caches keep it: in an allocation of about
    /// its own length. The capture buffer starts at 4 KiB and grows by
    /// doubling, and `Bytes::from(Vec)` keeps the whole capacity alive for
    /// the entry's life, where the byte bounds of the tiers count only the
    /// length: a cache of 60-byte point reads held 4 KiB for each (3.5 GB
    /// resident under a 256 MiB L2 in the profile of 2026-11-20). A response
    /// that fills less than half its buffer is copied out, so the buffer is
    /// freed whole (shrinking it in place left a 4 KiB hole per entry that
    /// no later capture buffer fits: 2.6 GB resident in the same profile);
    /// a larger one is shrunk in place, which copies nothing.
    #[cfg(any(feature = "query-cache", feature = "edge-proxy"))]
    pub(super) fn captured_body(captured: Vec<u8>) -> bytes::Bytes {
        if captured.len() < captured.capacity() / 2 {
            bytes::Bytes::copy_from_slice(&captured)
        } else {
            bytes::Bytes::from(captured.into_boxed_slice())
        }
    }

    #[cfg(any(feature = "query-cache", feature = "edge-proxy"))]
    #[allow(clippy::too_many_arguments)]
    pub(super) async fn stream_until_ready_capture_buffered<B: tokio::io::AsyncRead + Unpin>(
        client: &mut ClientStream,
        backend: &mut B,
        buf: &mut BytesMut,
        session: &Arc<ClientSession>,
        relay: RelayLimits,
        max_capture_bytes: usize,
        metrics: &ServerMetrics,
        #[cfg(feature = "oads")] oads: Option<&crate::oads::OadsRegistry>,
        #[cfg(feature = "oads")] latest_primary_lsn: &AtomicU64,
    ) -> std::result::Result<(u64, Vec<u8>, bool, usize), ResponseFailure> {
        let mut sent: u64 = 0;
        let mut captured: Vec<u8> = Vec::with_capacity(4096);
        let mut had_error = false;
        let mut command_complete = false;
        let mut saw_async = false;
        let mut row_count: usize = 0;
        // Set once the response outgrows `max_capture_bytes`; `captured` is
        // then empty and stays empty for the rest of the response.
        let mut oversize = false;
        #[cfg(feature = "oads")]
        let mut oads_cursor = oads.is_some().then(|| Box::new(OadsRelayCursor::new()));
        #[cfg(feature = "oads")]
        let mut oads_mutated_stream = false;
        let response_deadline = relay
            .response_timeout
            .map(|d| tokio::time::Instant::now() + d);
        let mut observation = Observation::of_response(session, relay.observation_bytes);
        // TR-09 holding, as in `stream_until_ready_buffered`.
        let holding = relay.hold_bytes > 0;
        let mut hold = relay.hold_bytes;
        let mut held = 0usize;
        let mut published_terminal = false;

        let response = async {
            loop {
                let mut consumed = held;
                let mut ready_status: Option<u8> = None;
                let mut yield_for_copy = false;
                let mut has_filtered_hdb_param = false;
                loop {
                    let rem = &buf[consumed..];
                    let Some(len) = backend_frame_len(rem, relay.max_frame_bytes)? else {
                        break;
                    };
                    if rem.len() < len + 1 {
                        break;
                    }
                    let frame_total = len + 1;
                    let mtype = rem[0];
                    Self::tally_frame(session, mtype);
                    #[cfg(feature = "query-cache")]
                    if mtype == b'S' {
                        session.taint_lease_cache(
                            crate::cache::IneligibilityReason::SessionStateMutation,
                        );
                    }
                    #[cfg(feature = "edge-proxy")]
                    if mtype == b'S' {
                        session.edge_ineligible.store(true, Ordering::Relaxed);
                    }
                    if mtype == b'S'
                        && !metrics.policy.forward_hdb_params.load(Ordering::Relaxed)
                        && Self::is_hdb_parameter_status(&rem[..frame_total])
                    {
                        has_filtered_hdb_param = true;
                    }
                    if mtype == b'E' {
                        had_error = true;
                        Self::note_shard_routing_error(&metrics.policy, &rem[..frame_total]);
                        #[cfg(any(feature = "query-analytics", feature = "circuit-breaker"))]
                        if relay.note_errors {
                            Self::note_error_frame(session, &rem[..frame_total]);
                        }
                    }
                    command_complete |= mtype == b'C';
                    if let Some(obs) = observation.as_mut() {
                        obs.note(&rem[..frame_total]);
                    }
                    // Async backend frames (backend 'S' is unambiguous here —
                    // PortalSuspended is lowercase 's').
                    if mtype == b'A' || mtype == b'N' || mtype == b'S' {
                        saw_async = true;
                    }
                    if mtype == b'C' {
                        // CommandComplete tag, e.g. "SELECT 5" — take the row count.
                        if let Some(tag) = rem.get(5..frame_total) {
                            if let Some(end) = tag.iter().position(|&b| b == 0) {
                                if let Ok(s) = std::str::from_utf8(&tag[..end]) {
                                    if let Some(n) =
                                        s.rsplit(' ').next().and_then(|x| x.parse::<usize>().ok())
                                    {
                                        row_count = n;
                                    }
                                }
                            }
                        }
                    }
                    consumed += frame_total;
                    if mtype == b'Z' {
                        ready_status = Some(if frame_total >= 6 { rem[5] } else { b'I' });
                        break;
                    }
                    if mtype == b'G' || mtype == b'W' {
                        yield_for_copy = true;
                        break;
                    }
                }

                let publish = ready_status.is_some() || yield_for_copy || consumed > hold;
                if !publish {
                    held = consumed;
                } else if consumed > 0 {
                    let filtered = Self::filter_hdb_parameter_frames(
                        &buf[..consumed],
                        !has_filtered_hdb_param,
                    );
                    #[cfg(feature = "oads")]
                    let filtered =
                        if let (Some(reg), Some(cursor)) = (oads, oads_cursor.as_deref_mut()) {
                            let (next, mutated) =
                                Self::process_oads_outbound_frames(filtered, cursor, session, reg);
                            oads_mutated_stream |= mutated;
                            next
                        } else {
                            filtered
                        };
                    let to_client = filtered.as_ref();
                    tokio::time::timeout(relay.client_write_timeout, client.write_all(to_client))
                        .await
                        .map_err(|_| ProxyError::client_error("Client write timeout"))?
                        .map_err(|e| {
                            ProxyError::client_error(format!("Client write error: {}", e))
                        })?;
                    if !oversize {
                        if captured.len().saturating_add(to_client.len()) > max_capture_bytes {
                            oversize = true;
                            // Free the transient NOW (`clear` alone keeps the
                            // allocation alive for the rest of the response).
                            captured = Vec::new();
                            metrics
                                .cache_capture_oversize
                                .fetch_add(1, Ordering::Relaxed);
                            tracing::debug!(
                                target: "helios::cache",
                                limit = max_capture_bytes,
                                "response exceeds cache.max_cacheable_response_bytes — \
                                 capture abandoned, response not cached"
                            );
                        } else {
                            captured.extend_from_slice(to_client);
                        }
                    }
                    sent += to_client.len() as u64;
                    let _ = buf.split_to(consumed);
                    published_terminal = had_error || command_complete;
                    held = 0;
                    hold = 0;
                }

                if let Some(status) = ready_status {
                    Self::note_ready_for_query(session, status, had_error);
                    Self::note_copy_left(session);
                    Self::note_observation(session, status, observation.as_ref());
                    #[cfg(feature = "oads")]
                    if let (Some(reg), Some(cursor)) = (oads, oads_cursor.as_deref()) {
                        Box::pin(Self::finish_oads_relay_response(
                            reg,
                            cursor,
                            session,
                            latest_primary_lsn,
                        ))
                        .await;
                    }
                    #[cfg(feature = "oads")]
                    let cacheable = !had_error
                        && status == b'I'
                        && !saw_async
                        && !oversize
                        && !oads_mutated_stream;
                    #[cfg(not(feature = "oads"))]
                    let cacheable = !had_error && status == b'I' && !saw_async && !oversize;
                    return Ok((sent, captured, cacheable, row_count));
                }
                if yield_for_copy {
                    session
                        .copy_in_progress
                        .store(true, std::sync::atomic::Ordering::Relaxed);
                    return Ok((sent, captured, false, row_count));
                }

                // Read straight into the frame accumulator — no zeroed scratch.
                if sent == 0 && buf.is_empty() {
                    if buf.capacity() < 4096 {
                        buf.reserve(4096);
                    }
                } else {
                    let want = if sent >= 16384 { 65536 } else { 16384 };
                    if buf.capacity().saturating_sub(buf.len()) < want {
                        buf.reserve(want);
                    }
                }
                let n = tokio::time::timeout(
                    read_budget(relay.backend_read_timeout, response_deadline)?,
                    backend.read_buf(&mut *buf),
                )
                .await
                .map_err(|_| ProxyError::timeout_wait("Backend read timeout"))?
                .map_err(|e| ProxyError::Network(format!("Backend read error: {}", e)))?;
                if n == 0 {
                    return Err(ProxyError::Connection(
                        "Backend closed mid-response".to_string(),
                    ));
                }
            }
        }
        .await;
        response.map_err(|error| {
            let class = Self::classify_proxy_error(&error);
            ResponseFailure {
                error,
                progress: ResponseProgress {
                    bytes: sent,
                    terminal: if holding {
                        published_terminal
                    } else {
                        had_error || command_complete
                    },
                    raw: false,
                },
                class,
            }
        })
    }

    #[cfg(feature = "oads")]
    #[inline(never)]
    fn process_oads_outbound_frames<'a>(
        input: std::borrow::Cow<'a, [u8]>,
        cursor: &mut OadsRelayCursor,
        session: &Arc<ClientSession>,
        reg: &crate::oads::OadsRegistry,
    ) -> (std::borrow::Cow<'a, [u8]>, bool) {
        let inspect_rows = reg.has_response_hooks();
        let bytes = input.as_ref();
        let oads_sess = session.oads_session();
        let tables = if inspect_rows {
            oads_sess.current_tables.read().clone()
        } else {
            Vec::new()
        };
        let ctx = if inspect_rows {
            Some(oads_sess.request_context(crate::oads::OadsProtocol::PgSimple, HashMap::new()))
        } else {
            None
        };
        let mut out: Option<Vec<u8>> = None;
        let mut modified = false;
        let mut at = 0usize;
        while at + 5 <= bytes.len() {
            let len =
                u32::from_be_bytes([bytes[at + 1], bytes[at + 2], bytes[at + 3], bytes[at + 4]])
                    as usize;
            let Some(end) = at.checked_add(1).and_then(|v| v.checked_add(len)) else {
                break;
            };
            if end > bytes.len() {
                break;
            }
            let frame = &bytes[at..end];
            match frame[0] {
                b'T' => {
                    if let Some(cols) = crate::oads::wire::parse_row_description(frame) {
                        *oads_sess.last_columns.write() = cols.clone();
                        if let Some(stmt_name) = oads_sess.current_stmt_name.read().clone() {
                            oads_sess
                                .prepared_columns
                                .write()
                                .insert(stmt_name, cols.clone());
                        }
                        cursor.columns = cols;
                    }
                    if let Some(buf) = out.as_mut() {
                        buf.extend_from_slice(frame);
                    }
                }
                b'D' if inspect_rows => {
                    cursor.row_count = cursor.row_count.saturating_add(1);
                    if cursor.columns.is_empty() {
                        let stmt_name = oads_sess.current_stmt_name.read().clone();
                        let hydrated = stmt_name
                            .as_deref()
                            .and_then(|n| oads_sess.prepared_columns.read().get(n).cloned())
                            .unwrap_or_else(|| oads_sess.last_columns.read().clone());
                        cursor.columns = hydrated;
                    }
                    let mut action = crate::oads::OadsRowAction::Keep;
                    if let (Some(c), Some(fields)) =
                        (ctx.as_ref(), crate::oads::wire::parse_data_row(frame))
                    {
                        action = reg.run_data_row_pipeline(c, &tables, &cursor.columns, &fields);
                    }
                    match action {
                        crate::oads::OadsRowAction::Keep => {
                            if let Some(buf) = out.as_mut() {
                                buf.extend_from_slice(frame);
                            }
                        }
                        crate::oads::OadsRowAction::Transform(new_fields) => {
                            let buf = out.get_or_insert_with(|| bytes[..at].to_vec());
                            buf.extend_from_slice(&crate::oads::wire::encode_data_row(&new_fields));
                            modified = true;
                        }
                        crate::oads::OadsRowAction::Drop => {
                            let _ = out.get_or_insert_with(|| bytes[..at].to_vec());
                            modified = true;
                        }
                    }
                }
                b'D' => {
                    cursor.row_count = cursor.row_count.saturating_add(1);
                    if let Some(buf) = out.as_mut() {
                        buf.extend_from_slice(frame);
                    }
                }
                b'C' => {
                    if let Some((tag, count)) = crate::oads::wire::parse_command_complete_tag(frame)
                    {
                        cursor.command_tag = tag;
                        if cursor.row_count == 0 && count > 0 {
                            cursor.row_count = count;
                        }
                    }
                    if let Some(buf) = out.as_mut() {
                        buf.extend_from_slice(frame);
                    }
                }
                b'E' => {
                    cursor.had_error = true;
                    if let Some(buf) = out.as_mut() {
                        buf.extend_from_slice(frame);
                    }
                }
                _ => {
                    if let Some(buf) = out.as_mut() {
                        buf.extend_from_slice(frame);
                    }
                }
            }
            at = end;
        }
        if let Some(mut buf) = out {
            if at < bytes.len() {
                buf.extend_from_slice(&bytes[at..]);
            }
            (std::borrow::Cow::Owned(buf), modified)
        } else {
            (input, false)
        }
    }

    #[cfg(feature = "oads")]
    #[inline(never)]
    async fn finish_oads_relay_response(
        reg: &crate::oads::OadsRegistry,
        cursor: &OadsRelayCursor,
        session: &Arc<ClientSession>,
        latest_primary_lsn: &AtomicU64,
    ) {
        let elapsed_us = cursor.started_at.elapsed().as_micros() as u64;
        let oads_sess = session.oads_session();
        let tables = oads_sess.current_tables.read().clone();
        let exec = oads_sess.active_exec.write().take();
        let sql = oads_sess.current_sql.read().clone().unwrap_or_default();
        oads_sess.clear_current_statement();
        let ctx = oads_sess.request_context(crate::oads::OadsProtocol::PgSimple, HashMap::new());
        if reg.has_response_hooks() {
            reg.notify_response_complete(
                &ctx,
                &crate::oads::OadsResponseSummary {
                    tables: tables.clone(),
                    command_tag: cursor.command_tag.clone(),
                    row_count: cursor.row_count,
                    had_error: cursor.had_error,
                    elapsed_us,
                },
            );
        }
        if let Some(exec_state) = exec {
            let outcome = crate::oads::OadsQueryOutcome {
                sql: if exec_state.effective_sql.is_empty() {
                    sql
                } else {
                    exec_state.effective_sql.clone()
                },
                tables: if exec_state.tables.is_empty() {
                    tables
                } else {
                    exec_state.tables.clone()
                },
                command_tag: cursor.command_tag.clone(),
                rows: cursor.row_count,
                elapsed_us,
                lsn: latest_primary_lsn.load(Ordering::Acquire),
                error: cursor.had_error.then(|| "backend error".to_string()),
            };
            let _ = reg.finish_query_pipeline(&ctx, exec_state, &outcome).await;
        }
    }

    /// Observe validated whole backend frames before publishing them. A prepared
    /// commit is independent of local journal history and cannot be undone by a
    /// later error or a missing Sync. Never inspect row/notice payload substrings.
    pub(super) fn observe_prepared_commit_frames(frames: &[u8], state: &ServerState) {
        #[cfg(feature = "query-cache")]
        if let Some(generations) = state.table_generations.as_ref() {
            let mut rest = frames;
            while rest.len() >= 5 {
                let len = u32::from_be_bytes([rest[1], rest[2], rest[3], rest[4]]) as usize;
                let Some(frame) = rest.get(..len.saturating_add(1)) else {
                    return;
                };
                if frame.first() == Some(&b'C')
                    && frame.get(5..) == Some(b"COMMIT PREPARED\0".as_slice())
                {
                    match state.query_cache.as_ref() {
                        Some(cache) => cache.invalidate_all(),
                        None => generations.invalidate_all(),
                    }
                }
                rest = &rest[frame.len()..];
            }
        }
        #[cfg(not(feature = "query-cache"))]
        let _ = (frames, state);
    }

    fn observe_prepared_commit_frames_skipping(
        frames: &[u8],
        state: &ServerState,
        consumed: usize,
    ) -> usize {
        #[cfg(feature = "query-cache")]
        {
            if state.table_generations.is_none() {
                return 0;
            }
            let mut consumed = consumed;
            let mut applied = 0usize;
            let mut rest = frames;
            while rest.len() >= 5 {
                let len = u32::from_be_bytes([rest[1], rest[2], rest[3], rest[4]]) as usize;
                if len < 4 {
                    return applied;
                }
                let Some(frame) = rest.get(..len.saturating_add(1)) else {
                    return applied;
                };
                if frame[0] == b'E' {
                    return applied;
                }
                if frame[0] == b'C' && frame.get(5..) == Some(b"COMMIT PREPARED\0".as_slice()) {
                    if consumed > 0 {
                        consumed -= 1;
                    } else if Self::journal_apply_raw_prepared(state) {
                        applied = applied.saturating_add(1);
                    }
                }
                rest = &rest[frame.len()..];
            }
            applied
        }
        #[cfg(not(feature = "query-cache"))]
        {
            let _ = (frames, state, consumed);
            0
        }
    }

    /// Publish only whole validated frames, keeping the remainder on its socket.
    pub(super) async fn forward_buffered_backend_frames(
        client: &mut ClientStream,
        buf: &mut BytesMut,
        session: &ClientSession,
        state: &ServerState,
    ) -> Result<usize> {
        let (whole, mut header_error) =
            match Self::complete_frame_prefix(buf, state.limits.max_backend_frame_bytes) {
                Ok(whole) => (whole, None),
                Err(error) => {
                    let mut whole = 0usize;
                    while let Ok(Some(len)) =
                        backend_frame_len(&buf[whole..], state.limits.max_backend_frame_bytes)
                    {
                        if buf.len() - whole < len + 1 {
                            break;
                        }
                        whole += len + 1;
                    }
                    (whole, Some(error))
                }
            };
        if whole > 0 {
            // Before the tally below notes an error among these frames.
            let raw_failed = session.cycle_errored.load(Ordering::Relaxed);
            Self::tally_frames(session, &buf[..whole]);
            Observation::note_early(
                session,
                state.limits.tr_max_observation_bytes,
                &buf[..whole],
            );
            #[cfg(any(feature = "query-analytics", feature = "circuit-breaker"))]
            let note_errors = Self::notes_responses(state);
            #[cfg(feature = "query-analytics")]
            let count_rows = state.analytics.is_some();
            let capture_armed = session.journal_armed.load(Ordering::Relaxed)
                || session.journal_response_pending.load(Ordering::Acquire);
            let mut ready = None;
            let mut has_filtered_hdb_param = false;
            let mut at = 0usize;
            while at < whole {
                let len = u32::from_be_bytes(
                    buf[at + 1..at + 5]
                        .try_into()
                        .expect("complete backend frame"),
                ) as usize;
                let end = at + len + 1;
                if buf[at] == b'E' {
                    Self::note_shard_routing_error(&state.metrics.policy, &buf[at..end]);
                    #[cfg(any(feature = "query-analytics", feature = "circuit-breaker"))]
                    if note_errors {
                        Self::note_error_frame(session, &buf[at..end]);
                    }
                } else if buf[at] == b'S'
                    && !state
                        .metrics
                        .policy
                        .forward_hdb_params
                        .load(Ordering::Relaxed)
                    && Self::is_hdb_parameter_status(&buf[at..end])
                {
                    has_filtered_hdb_param = true;
                } else if buf[at] == b'C' {
                    #[cfg(feature = "query-analytics")]
                    if count_rows {
                        session.response_rows.fetch_add(
                            Self::command_complete_rows(&buf[at..end]),
                            Ordering::Relaxed,
                        );
                    }
                } else if buf[at] == b'Z' && len == 5 {
                    ready = Some(buf[at + 5]);
                }
                at = end;
            }
            let mut cycle = None;
            let mut prepared_consumed = 0usize;
            if capture_armed {
                let mut completions = Vec::new();
                let mut error = None;
                let mut proven = 0usize;
                let mut prior_error = raw_failed;
                let mut frame_error = None;
                let mut at = 0usize;
                while at < whole {
                    let len = u32::from_be_bytes(
                        buf[at + 1..at + 5]
                            .try_into()
                            .expect("complete backend frame"),
                    ) as usize;
                    let end = at + len + 1;
                    if buf[at] == b'C' && prior_error {
                        return Err(ProxyError::Protocol(
                            "backend CommandComplete after ErrorResponse".into(),
                        ));
                    }
                    prior_error |= buf[at] == b'E';
                    if let Err(invalid) =
                        Self::journal_note_frame(&buf[at..end], &mut completions, &mut error)
                    {
                        frame_error = Some(invalid);
                        break;
                    }
                    if buf[at] == b'C'
                        && error.is_none()
                        && matches!(completions.last(), Some(crate::journal_capture::Completion::Tag(tag)) if tag.eq_ignore_ascii_case("COMMIT") || tag.eq_ignore_ascii_case("COMMIT PREPARED"))
                    {
                        proven = completions.len();
                    }
                    if buf[at] == b'Z' && len == 5 {
                        ready = Some(buf[at + 5]);
                    }
                    at = end;
                }
                if !completions.is_empty() || error.is_some() || proven != 0 {
                    prepared_consumed = Self::journal_stash_proven_response(
                        session,
                        state,
                        completions,
                        error,
                        proven,
                    )
                    .await?;
                }
                if let Some(invalid) = frame_error {
                    return Err(invalid);
                }
                if let Some(status) = ready {
                    cycle = Self::journal_observe_sync(
                        session,
                        state,
                        crate::journal_capture::ResponseOutcome {
                            status,
                            completions: Vec::new(),
                            error: None,
                        },
                    );
                }
            }
            let prepared_at_ready = cycle.as_ref().is_some_and(|c| {
                c.ops
                    .iter()
                    .any(|op| matches!(op, crate::journal_capture::JournalOp::PreparedCommitted))
            });
            if !raw_failed && !prepared_at_ready {
                let applied = Self::observe_prepared_commit_frames_skipping(
                    &buf[..whole],
                    state,
                    prepared_consumed,
                );
                Self::journal_mark_raw_prepared(session, applied);
            }
            if let Some(status) = ready {
                let failed = session.cycle_errored.load(Ordering::Relaxed);
                Self::note_ready_for_query(session, status, failed);
                Self::note_copy_left(session);
                let observation = Observation::take_early(session);
                Self::note_observation(session, status, observation.as_ref());
            }
            if let Some(error) = header_error.take() {
                return Err(error);
            }
            let filtered =
                Self::filter_hdb_parameter_frames(&buf[..whole], !has_filtered_hdb_param);
            tokio::time::timeout(
                state.limits.client_write_timeout,
                client.write_all(filtered.as_ref()),
            )
            .await
            .map_err(|_| ProxyError::client_error("Client write timeout"))?
            .map_err(|e| ProxyError::client_error(format!("Client write error: {}", e)))?;
            let _ = buf.split_to(whole);
            if let Some(cycle) = cycle {
                Self::journal_observe_finish(session, state, cycle).await;
            }
        }
        if let Some(error) = header_error {
            return Err(error);
        }
        if buf.len() > state.limits.max_pending_bytes {
            return Err(ProxyError::Protocol(format!(
                "backend frame exceeds pending byte limit {}",
                state.limits.max_pending_bytes,
            )));
        }
        Ok(whole)
    }

    /// A backend relayed ReadyForQuery: its connection is not in copy-in.
    /// PostgreSQL ends copy-in at any message other than CopyData, CopyDone
    /// and CopyFail (and the Flush and Sync it ignores there): it fails the
    /// COPY (08P01) without running that message, then answers ReadyForQuery
    /// (a COPY a Query started) or skips to the Sync that does (one an
    /// Execute started). A request arriving in copy-in goes only to the
    /// COPY's own connection (`OpenCycle`), so this is that connection's
    /// answer, and `copy_in_progress` no longer pins the session's tenant
    /// permit and pooled connection, nor disarms its idle timeouts and watch,
    /// for the rest of the session.
    fn note_copy_left(session: &ClientSession) {
        if session.copy_in_progress.load(Ordering::Relaxed) {
            session.copy_in_progress.store(false, Ordering::Relaxed);
        }
    }

    /// Count one relayed backend frame into the session's request tally
    /// (completions and errors; see `ClientSession::cycle_completions`).
    pub(super) fn tally_frame(session: &ClientSession, tag: u8) {
        match tag {
            b'G' | b'W' => session.copy_in_progress.store(true, Ordering::Relaxed),
            b'C' | b'I' | b's' => {
                session.cycle_completions.fetch_add(1, Ordering::Relaxed);
            }
            b'E' => session.cycle_errored.store(true, Ordering::Relaxed),
            #[cfg(any(feature = "query-cache", feature = "edge-proxy"))]
            b'S' => {
                session.parameter_changes.fetch_add(1, Ordering::Relaxed);
            }
            _ => {}
        }
    }

    /// [`Self::tally_frame`] for each of the whole frames in `frames`.
    pub(super) fn tally_frames(session: &ClientSession, frames: &[u8]) {
        let mut at = 0;
        while let Some(head) = frames.get(at..at + 5) {
            Self::tally_frame(session, head[0]);
            at += 1 + u32::from_be_bytes([head[1], head[2], head[3], head[4]]) as usize;
        }
    }

    /// A request ended (or a new one starts): a fresh tally.
    pub(super) fn tally_reset(session: &ClientSession) {
        session.cycle_completions.store(0, Ordering::Relaxed);
        session.cycle_errored.store(false, Ordering::Relaxed);
        session.cycle_counted.store(true, Ordering::Relaxed);
    }

    /// The request's tally: its completions when whole, and whether a
    /// response for it carried an error (`false` when not whole).
    pub(super) fn tally(session: &ClientSession) -> (Option<u32>, bool) {
        let counted = session.cycle_counted.load(Ordering::Relaxed);
        (
            counted.then(|| session.cycle_completions.load(Ordering::Relaxed)),
            counted && session.cycle_errored.load(Ordering::Relaxed),
        )
    }

    /// Finish a previously buffered frame before an internal backend exchange.
    /// Existing re-prepare timeout bounds the whole drain, including slow drip.
    pub(super) async fn finish_pending_backend_frames(
        client: &mut ClientStream,
        backend: &mut BackendConn,
        session: &ClientSession,
        state: &ServerState,
    ) -> Result<()> {
        if backend.response_buf.is_empty() {
            return Ok(());
        }
        tokio::time::timeout(state.limits.reprepare_timeout, async {
            while !backend.response_buf.is_empty() {
                let sent = Self::forward_buffered_backend_frames(
                    client,
                    &mut backend.response_buf,
                    session,
                    state,
                )
                .await?;
                state
                    .metrics
                    .bytes_sent
                    .fetch_add(sent as u64, Ordering::Relaxed);
                if backend.response_buf.is_empty() {
                    break;
                }
                backend.response_buf.reserve(16 * 1024);
                let n = backend
                    .stream
                    .read_buf(&mut backend.response_buf)
                    .await
                    .map_err(|e| {
                        ProxyError::Network(format!("pending backend frame read error: {}", e))
                    })?;
                if n == 0 {
                    return Err(ProxyError::Network(
                        "backend closed with a pending frame".to_string(),
                    ));
                }
            }
            Ok(())
        })
        .await
        .map_err(|_| ProxyError::timeout_wait("Backend read timeout: pending frame"))?
    }

    /// Relay whatever the backend has *already* produced in response to a
    /// `Flush` (which, unlike `Sync`, yields no ReadyForQuery), then return
    /// immediately — without waiting.
    ///
    /// Any Flush output that has not landed in the socket yet is delivered by
    /// the main loop's backend watch (which relays the current backend's
    /// out-of-band bytes while waiting for the client), so there is no fixed
    /// post-Flush stall: the previous version blocked the session loop for up to
    /// 200 ms after the last backend byte before it would read the client's next
    /// message, adding that latency to every `Parse`/`Flush`-then-`Bind` prepare
    /// cycle. Here we drain what is instantly available and hand control back;
    /// the client's next frames are read at once. The eventual `Sync` drains the
    /// final ReadyForQuery via `stream_until_ready`.
    pub(super) async fn stream_flush(
        client: &mut ClientStream,
        backend: &mut BackendConn,
        session: &Arc<ClientSession>,
        state: &Arc<ServerState>,
    ) -> std::result::Result<u64, ResponseFailure> {
        let mut sent: u64 = 0;
        let response = async {
            loop {
                sent += Self::forward_buffered_backend_frames(
                    client,
                    &mut backend.response_buf,
                    session,
                    state,
                )
                .await? as u64;
                backend.response_buf.reserve(16 * 1024);
                match backend.stream.try_read_buf(&mut backend.response_buf) {
                    Ok(0) => {
                        return Err(ProxyError::Connection(
                            "Backend closed mid-flush".to_string(),
                        ))
                    }
                    Ok(_) => {}
                    // Nothing more instantly available — the backend watch delivers
                    // any remaining Flush output as it arrives.
                    Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => return Ok(sent),
                    Err(e) => {
                        return Err(ProxyError::Network(format!("Backend read error: {}", e)))
                    }
                }
            }
        }
        .await;
        response.map_err(|error| {
            let class = Self::classify_proxy_error(&error);
            ResponseFailure {
                error,
                progress: ResponseProgress {
                    bytes: sent,
                    terminal: false,
                    raw: sent > 0,
                },
                class,
            }
        })
    }

    /// Relay the answer to a Flush batch that a Sync of the proxy's own ended
    /// ([`Self::flush_as_sync`]): everything but its ReadyForQuery, which the
    /// client did not ask for. The status that one reports is noted.
    async fn stream_until_settled(
        client: &mut ClientStream,
        backend: &mut BackendConn,
        session: &Arc<ClientSession>,
        state: &Arc<ServerState>,
    ) -> std::result::Result<u64, ResponseFailure> {
        let max = state.limits.max_backend_frame_bytes;
        let deadline = state
            .limits
            .backend_response_timeout
            .map(|d| tokio::time::Instant::now() + d);
        let mut sent: u64 = 0;
        let response = async {
            loop {
                let buf = &mut backend.response_buf;
                let mut whole = 0usize;
                let mut ready = None;
                while let Some(len) = backend_frame_len(&buf[whole..], max)? {
                    if buf.len() - whole < len + 1 {
                        break;
                    }
                    if buf[whole] == b'Z' && len == 5 {
                        ready = Some(buf[whole + 5]);
                        break;
                    }
                    whole += len + 1;
                }
                let mut frames = buf.split_to(whole);
                sent += Self::forward_buffered_backend_frames(client, &mut frames, session, state)
                    .await? as u64;
                if let Some(status) = ready {
                    let _ = buf.split_to(6);
                    let outcome = crate::journal_capture::ResponseOutcome {
                        status,
                        completions: Vec::new(),
                        error: None,
                    };
                    let cycle = Self::journal_observe_sync(session, state, outcome);
                    let failed = session.cycle_errored.load(Ordering::Relaxed);
                    Self::note_ready_for_query(session, status, failed);
                    let observation = Observation::take_early(session);
                    Self::note_observation(session, status, observation.as_ref());
                    if let Some(cycle) = cycle {
                        Self::journal_observe_finish(session, state, cycle).await;
                    }
                    return Ok(sent);
                }
                buf.reserve(16 * 1024);
                let wait = read_budget(state.limits.backend_read_timeout, deadline)?;
                let read =
                    tokio::time::timeout(wait, backend.stream.read_buf(&mut backend.response_buf))
                        .await
                        .map_err(|_| ProxyError::timeout_wait("Backend read timeout"))?
                        .map_err(|e| ProxyError::Network(format!("Backend read error: {}", e)))?;
                if read == 0 {
                    return Err(ProxyError::Connection(
                        "Backend closed mid-response".to_string(),
                    ));
                }
            }
        }
        .await;
        response.map_err(|error| {
            let class = Self::classify_proxy_error(&error);
            ResponseFailure {
                error,
                progress: ResponseProgress {
                    bytes: sent,
                    terminal: false,
                    raw: sent > 0,
                },
                class,
            }
        })
    }

    /// `batch`, which ends with a Flush, ended by a Sync instead.
    pub(super) fn flush_as_sync(batch: &[u8]) -> bytes::Bytes {
        let mut synced = batch.to_vec();
        if let Some(at) = synced.len().checked_sub(5) {
            synced[at] = b'S';
        }
        synced.into()
    }

    /// Whether every message of a Flush batch prepares, describes or closes:
    /// it leaves nothing that a Sync would end.
    fn only_prepares(batch: &[u8]) -> bool {
        let mut at = 0;
        while let Some(head) = batch.get(at..at + 5) {
            if !matches!(head[0], b'P' | b'D' | b'C' | b'H') {
                return false;
            }
            at += 1 + (u32::from_be_bytes([head[1], head[2], head[3], head[4]]) as usize).max(4);
        }
        true
    }

    /// Undo `map` writes recorded as (key, previous value) in arrival order:
    /// restore each previous value, or remove a key that had none. Used for a
    /// batch the aborted-transaction emulation refused without forwarding, so
    /// the statement registry keeps what the backend kept.
    pub(super) fn undo_map_writes<V>(map: &mut HashMap<String, V>, undo: Vec<(String, Option<V>)>) {
        for (key, previous) in undo.into_iter().rev() {
            match previous {
                Some(v) => {
                    map.insert(key, v);
                }
                None => {
                    map.remove(&key);
                }
            }
        }
    }

    /// Append `name` to a per-cycle extended-batch tracker at most once,
    /// bounded by the session's named-statement cap (O-05). A client that
    /// never sends Sync cannot grow `batch_refs`/`batch_defines`/`batch_closes`
    /// without bound, and the re-prepare filter stays linear in the cap.
    pub(super) fn remember_batch_name(list: &mut Vec<String>, name: &str, cap: usize) {
        if list.len() >= cap || list.iter().any(|n| n == name) {
            return;
        }
        list.push(name.to_string());
    }

    /// F2: a named `Parse` later in the batch defines `name` again, so an
    /// earlier `Close` of it in the same batch no longer leaves it closed
    /// (the close-and-replace pattern of drivers such as Npgsql).
    pub(super) fn forget_batch_close(left_closed: &mut Vec<String>, name: &str) {
        if let Some(i) = left_closed.iter().position(|n| n == name) {
            left_closed.swap_remove(i);
        }
    }

    /// F2: account for the named statements a batch closed. `closes` holds
    /// every name it Closed, `left_closed` the ones it did not Parse again
    /// afterwards. On `target`, the connection that ran the batch, the
    /// `left_closed` names are no longer prepared; that socket is also no
    /// longer provably clean for the conditional reset, since a `Close`
    /// skipped after an error in the batch leaves its statement defined. A
    /// name already stale on the target stays stale for the same reason: one
    /// more `Close` before its next use is cheap. Every other cached
    /// connection may still hold its own copy of a closed name, which becomes
    /// stale there. With `target` `None` every connection is "other".
    pub(super) fn note_statement_closes(
        conns: &mut ConnMap,
        target: Option<&str>,
        closes: &[String],
        left_closed: &[String],
    ) {
        if closes.is_empty() {
            return;
        }
        for (addr, bc) in conns.iter_mut() {
            if Some(addr.as_str()) == target {
                for name in left_closed {
                    bc.prepared.remove(name);
                    #[cfg(feature = "pool-modes")]
                    bc.prepared_sigs_remove(name);
                }
                #[cfg(feature = "pool-modes")]
                {
                    bc.dirty = true;
                    bc.non_guc_dirty = true;
                }
            } else {
                for name in closes {
                    #[cfg(feature = "pool-modes")]
                    let had_sig = bc.prepared_sigs_remove(name).is_some();
                    #[cfg(not(feature = "pool-modes"))]
                    let had_sig = false;
                    if bc.prepared.remove(name) || had_sig {
                        bc.stale.insert(name.clone());
                    }
                }
            }
        }
    }

    /// True when `sql` is a pure data-plane statement safe to pipeline across
    /// back-to-back `Sync` cycles (no transaction control, COPY, GUC/session
    /// mutations, DDL, or SQL `PREPARE`/`DEALLOCATE`).
    fn sql_is_pipeline_safe(sql: &str) -> bool {
        let core = crate::protocol::skip_leading_comments(sql).trim();
        let bytes = core.as_bytes();
        let pure_verb = crate::protocol::leads_with_keyword(bytes, "SELECT")
            || crate::protocol::leads_with_keyword(bytes, "INSERT")
            || crate::protocol::leads_with_keyword(bytes, "UPDATE")
            || crate::protocol::leads_with_keyword(bytes, "DELETE")
            || crate::protocol::leads_with_keyword(bytes, "VALUES")
            || crate::protocol::leads_with_keyword(bytes, "WITH");
        if !pure_verb {
            return false;
        }
        let eff = super::session_bound::text_effect(core);
        eff.sets == 0 && eff.clears == 0
    }

    /// Validate that every statement parsed or bound in an extended `Sync`
    /// cycle is pipeline-safe (Row 22).
    pub(super) fn cycle_is_pipeline_safe(
        batch: &[u8],
        unnamed: Option<&[u8]>,
        stmt_facts: &HashMap<String, Arc<PreparedStmtFacts>>,
        unnamed_facts: Option<&PreparedStmtFacts>,
    ) -> bool {
        let check_slice = |slice: &[u8]| -> bool {
            let mut at = 0usize;
            while let Some(head) = slice.get(at..at + 5) {
                let len =
                    (u32::from_be_bytes([head[1], head[2], head[3], head[4]]) as usize).max(4);
                let Some(payload) = slice.get(at + 5..at + 1 + len) else {
                    return false;
                };
                match head[0] {
                    b'P' => {
                        let Some(sql_bytes) = Self::parse_payload_sql_bytes(payload) else {
                            return false;
                        };
                        let Ok(sql) = std::str::from_utf8(sql_bytes) else {
                            return false;
                        };
                        if !Self::sql_is_pipeline_safe(sql) {
                            return false;
                        }
                    }
                    b'B' => {
                        let facts = match Self::bind_stmt_ref(payload) {
                            Some(name) => stmt_facts.get(name).map(Arc::as_ref),
                            None => unnamed_facts,
                        };
                        if !facts
                            .and_then(PreparedStmtFacts::sql)
                            .is_some_and(Self::sql_is_pipeline_safe)
                        {
                            return false;
                        }
                    }
                    b'D' | b'E' | b'C' | b'S' => {}
                    _ => return false,
                }
                at += 1 + len;
            }
            at == slice.len()
        };
        if let Some(u) = unnamed {
            if !check_slice(u) {
                return false;
            }
        }
        check_slice(batch)
    }

    /// Peek `buffer` without consuming it to check whether at least one
    /// complete, pipeline-safe extended `Sync` cycle is already buffered
    /// (Row 22).
    pub(super) fn peek_has_second_pipeline_cycle(
        buffer: &[u8],
        stmt_facts: &HashMap<String, Arc<PreparedStmtFacts>>,
    ) -> bool {
        let mut at = 0usize;
        let mut local_unnamed_safe = false;
        while let Some(head) = buffer.get(at..at + 5) {
            let len = u32::from_be_bytes([head[1], head[2], head[3], head[4]]) as usize;
            if len < 4 {
                return false;
            }
            let end = at.saturating_add(1).saturating_add(len);
            if end > buffer.len() {
                return false;
            }
            let payload = &buffer[at + 5..end];
            match head[0] {
                b'P' => {
                    let Some(sql_bytes) = Self::parse_payload_sql_bytes(payload) else {
                        return false;
                    };
                    let Ok(sql) = std::str::from_utf8(sql_bytes) else {
                        return false;
                    };
                    if !Self::sql_is_pipeline_safe(sql) {
                        return false;
                    }
                    if payload.first() == Some(&0) {
                        local_unnamed_safe = true;
                    }
                }
                b'B' => match Self::bind_stmt_ref(payload) {
                    Some(name) => {
                        if !stmt_facts
                            .get(name)
                            .and_then(|f| f.sql())
                            .is_some_and(Self::sql_is_pipeline_safe)
                        {
                            return false;
                        }
                    }
                    None => {
                        if !local_unnamed_safe {
                            return false;
                        }
                    }
                },
                b'C'..=b'E' => {}
                b'S' if len == 4 => return true,
                _ => return false,
            }
            at = end;
        }
        false
    }

    /// Extract the next complete, pipeline-safe extended `Sync` cycle from
    /// `buffer` when available. Returns `Ok(Some(cycle))` when extracted,
    /// `Ok(None)` when `buffer` only holds a partial cycle, or `Err(())` when
    /// the head of `buffer` starts an ineligible message (leaving `buffer`
    /// untouched so the main session loop handles it).
    fn extract_next_pipeline_cycle(
        buffer: &mut BytesMut,
        stmt_registry: &mut HashMap<String, Bytes>,
        stmt_registry_bytes: &mut usize,
        stmt_facts: &mut HashMap<String, Arc<PreparedStmtFacts>>,
        unnamed_facts: &mut Option<Arc<PreparedStmtFacts>>,
        session_unnamed_parse: &mut Option<(Bytes, Bytes)>,
        ctx: (&Arc<ClientSession>, &Arc<ServerState>),
    ) -> std::result::Result<Option<PipelinedSyncCycle>, ()> {
        let (session, state) = ctx;
        #[cfg(not(feature = "anomaly-detection"))]
        let _ = session;
        let limits = &state.limits;
        let mut at = 0usize;
        let mut sync_end: Option<usize> = None;
        let mut local_named_safe: HashMap<String, bool> = HashMap::new();
        let mut local_unnamed_safe = unnamed_facts
            .as_deref()
            .and_then(PreparedStmtFacts::sql)
            .is_some_and(Self::sql_is_pipeline_safe);
        while let Some(head) = buffer.get(at..at + 5) {
            let len = u32::from_be_bytes([head[1], head[2], head[3], head[4]]) as usize;
            if len < 4 || len > limits.max_pending_bytes {
                return Err(());
            }
            let end = at.saturating_add(1).saturating_add(len);
            if end > buffer.len() {
                return Ok(None);
            }
            let payload = &buffer[at + 5..end];
            match head[0] {
                b'P' => {
                    let Some(sql_bytes) = Self::parse_payload_sql_bytes(payload) else {
                        return Err(());
                    };
                    let Ok(sql) = std::str::from_utf8(sql_bytes) else {
                        return Err(());
                    };
                    if !Self::sql_is_pipeline_safe(sql) {
                        return Err(());
                    }
                    let name = Self::parse_stmt_name(payload);
                    if name.is_empty() {
                        local_unnamed_safe = true;
                    } else {
                        if stmt_registry.len() >= limits.max_prepared_statements
                            && !stmt_registry.contains_key(name)
                        {
                            return Err(());
                        }
                        local_named_safe.insert(name.to_string(), true);
                    }
                }
                b'B' => match Self::bind_stmt_ref(payload) {
                    Some(name) => {
                        let safe = local_named_safe.get(name).copied().unwrap_or_else(|| {
                            stmt_facts
                                .get(name)
                                .and_then(|f| f.sql())
                                .is_some_and(Self::sql_is_pipeline_safe)
                        });
                        if !safe {
                            return Err(());
                        }
                    }
                    None => {
                        if !local_unnamed_safe {
                            return Err(());
                        }
                    }
                },
                b'C'..=b'E' => {}
                b'S' if len == 4 => {
                    sync_end = Some(end);
                    break;
                }
                _ => return Err(()),
            }
            at = end;
        }
        let Some(end) = sync_end else {
            return Ok(None);
        };
        let wire = buffer.split_to(end).freeze();
        let mut defines = Vec::new();
        let mut refs = Vec::new();
        let mut closes = Vec::new();
        let mut left_closed = Vec::new();
        let mut parses_unnamed = false;
        let mut pos = 0usize;
        while pos + 5 <= wire.len() {
            let len =
                u32::from_be_bytes([wire[pos + 1], wire[pos + 2], wire[pos + 3], wire[pos + 4]])
                    as usize;
            let frame_end = pos + 1 + len;
            let frame = wire.slice(pos..frame_end);
            let payload = &wire[pos + 5..frame_end];
            match wire[pos] {
                b'P' => {
                    let name = Self::parse_stmt_name(payload);
                    let facts = PreparedStmtFacts::from_parse_payload(payload);
                    #[cfg(feature = "anomaly-detection")]
                    if let Some(sql) = facts.sql() {
                        Self::record_anomaly_sql(sql, state, session);
                    }
                    if name.is_empty() {
                        parses_unnamed = true;
                        *unnamed_facts = Some(facts);
                        let sig = Bytes::copy_from_slice(&payload[1..]);
                        *session_unnamed_parse = Some((frame, sig));
                    } else {
                        let old_len = stmt_registry.get(name).map_or(0, Bytes::len);
                        if stmt_registry_bytes.saturating_sub(old_len) + frame.len()
                            <= limits.max_prepared_bytes
                        {
                            *stmt_registry_bytes =
                                stmt_registry_bytes.saturating_sub(old_len) + frame.len();
                            stmt_registry.insert(name.to_string(), frame);
                            stmt_facts.insert(name.to_string(), facts);
                        }
                        Self::remember_batch_name(
                            &mut defines,
                            name,
                            limits.max_prepared_statements,
                        );
                        left_closed.retain(|n| n != name);
                    }
                }
                b'B' => {
                    if let Some(name) = Self::bind_stmt_ref(payload) {
                        Self::remember_batch_name(&mut refs, name, limits.max_prepared_statements);
                    }
                }
                b'D' => {
                    if let Some(name) = Self::stmt_kind_name(payload) {
                        Self::remember_batch_name(&mut refs, name, limits.max_prepared_statements);
                    }
                }
                b'C' => {
                    if payload.starts_with(b"S\0") {
                        *session_unnamed_parse = None;
                        *unnamed_facts = None;
                    } else if let Some(name) = Self::stmt_kind_name(payload) {
                        Self::remember_batch_name(
                            &mut closes,
                            name,
                            limits.max_prepared_statements,
                        );
                        Self::remember_batch_name(
                            &mut left_closed,
                            name,
                            limits.max_prepared_statements,
                        );
                    }
                }
                _ => {}
            }
            pos = frame_end;
        }
        Ok(Some(PipelinedSyncCycle {
            wire,
            unnamed: None,
            defines,
            refs,
            closes,
            left_closed,
            parses_unnamed,
        }))
    }

    /// Row 22: bidirectional pipelined relay for consecutive extended-protocol
    /// `Sync` cycles. Writes queued cycles to the backend concurrently with
    /// draining completed backend response frames to the client (and ingesting
    /// additional eligible cycles from the client socket) so `N` pipelined
    /// cycles complete in 1 RTT instead of `N` serialized RTTs while never
    /// deadlocking on TCP backpressure or duplicating writes on a fault.
    pub(super) async fn relay_pipelined_sync_cycles(
        ctx: PipelineSyncCtx<'_>,
        first_cycle: PipelinedSyncCycle,
        session: &Arc<ClientSession>,
        state: &Arc<ServerState>,
        config: &ProxyConfig,
    ) -> Result<Option<String>> {
        use std::collections::VecDeque;
        use std::pin::Pin;
        use std::task::Poll;
        use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

        struct InFlightCycle {
            expected_ahead: Vec<u8>,
            ahead_steps: Vec<(bool, String)>, // (is_prepare, name)
            ahead_done: usize,
            ahead_errored: bool,
            had_error: bool,
            defines: Vec<String>,
            closes: Vec<String>,
            left_closed: Vec<String>,
            parses_unnamed: bool,
        }

        let PipelineSyncCtx {
            client,
            buffer,
            conns,
            current_node,
            stmt_registry,
            stmt_registry_bytes,
            stmt_facts,
            unnamed_facts,
            session_unnamed_parse,
        } = ctx;

        let target = Self::choose_target_node(
            false,
            None,
            current_node,
            ReadRoute::Home,
            session,
            state,
            config,
        )
        .await?
        .0;

        // Gather the initial burst (first_cycle + all currently buffered
        // eligible Sync cycles) before opening the backend connection so a
        // retry on a stale unprobed pooled socket can re-enqueue cleanly.
        let mut initial_cycles: Vec<PipelinedSyncCycle> = Vec::with_capacity(8);
        initial_cycles.push(first_cycle);
        let mut client_open = true;
        while initial_cycles.len() < 64 {
            match Self::extract_next_pipeline_cycle(
                buffer,
                stmt_registry,
                stmt_registry_bytes,
                stmt_facts,
                unnamed_facts,
                session_unnamed_parse,
                (session, state),
            ) {
                Ok(Some(c)) => initial_cycles.push(c),
                Ok(None) => break,
                Err(()) => {
                    client_open = false;
                    break;
                }
            }
        }

        let mut redial_attempt = 0u8;
        loop {
            if let Err(e) = Box::pin(Self::open_conn(
                conns, &target, session, config, state, true,
            ))
            .await
            {
                Self::record_backend_failure_class(
                    state,
                    &target,
                    Self::classify_proxy_error(&e),
                    &e.to_string(),
                );
                return Err(e);
            }

            let was_unprobed = conns.get(&target).is_some_and(|b| b.unprobed);
            let mut planned_prepared: HashSet<String> = conns
                .get(&target)
                .map(|b| b.prepared.clone())
                .unwrap_or_default();
            let mut planned_stale: HashSet<String> = conns
                .get(&target)
                .map(|b| b.stale.clone())
                .unwrap_or_default();
            let mut outbound = BytesMut::with_capacity(4096);
            let mut in_flight: VecDeque<InFlightCycle> =
                VecDeque::with_capacity(initial_cycles.len());

            let enqueue_one =
                |cycle: &PipelinedSyncCycle,
                 outbound: &mut BytesMut,
                 in_flight: &mut VecDeque<InFlightCycle>,
                 planned_prepared: &mut HashSet<String>,
                 planned_stale: &mut HashSet<String>,
                 stmt_registry: &HashMap<String, Bytes>| {
                    let mut expected_ahead = Vec::new();
                    let mut ahead_steps = Vec::new();
                    if !planned_stale.is_empty() {
                        let used = cycle.refs.iter().filter(|n| !cycle.defines.contains(n));
                        for name in used.chain(cycle.defines.iter()) {
                            if planned_stale.remove(name) {
                                let mut close_wire = Vec::with_capacity(name.len() + 7);
                                Self::push_close_statement(&mut close_wire, name);
                                outbound.extend_from_slice(&close_wire);
                                expected_ahead.push(b'3');
                                ahead_steps.push((false, name.clone()));
                            }
                        }
                    }
                    for name in cycle.refs.iter().filter(|n| !cycle.defines.contains(n)) {
                        if planned_prepared.contains(name) {
                            continue;
                        }
                        if let Some(parse_bytes) = stmt_registry.get(name) {
                            outbound.extend_from_slice(parse_bytes);
                            expected_ahead.push(b'1');
                            ahead_steps.push((true, name.clone()));
                            planned_prepared.insert(name.clone());
                        }
                    }
                    for name in &cycle.defines {
                        planned_prepared.insert(name.clone());
                    }
                    for name in &cycle.left_closed {
                        planned_prepared.remove(name);
                    }
                    if let Some(u) = cycle.unnamed.as_ref() {
                        outbound.extend_from_slice(u);
                    }
                    outbound.extend_from_slice(&cycle.wire);
                    in_flight.push_back(InFlightCycle {
                        expected_ahead,
                        ahead_steps,
                        ahead_done: 0,
                        ahead_errored: false,
                        had_error: false,
                        defines: cycle.defines.clone(),
                        closes: cycle.closes.clone(),
                        left_closed: cycle.left_closed.clone(),
                        parses_unnamed: cycle.parses_unnamed,
                    });
                };

            for cycle in &initial_cycles {
                enqueue_one(
                    cycle,
                    &mut outbound,
                    &mut in_flight,
                    &mut planned_prepared,
                    &mut planned_stale,
                    stmt_registry,
                );
            }

            let mut any_written = false;
            let mut needs_flush = false;
            let mut any_unnamed_parsed = false;
            let mut completed_closes: Vec<(Vec<String>, Vec<String>)> = Vec::new();
            let mut to_client_buf = Vec::with_capacity(4096);
            let mut read_scratch = vec![0u8; 8192];
            let client_write_timeout = state.limits.client_write_timeout;
            let backend_io_timeout = state
                .limits
                .backend_read_timeout
                .max(state.limits.backend_write_timeout);
            let forward_hdb = state
                .metrics
                .policy
                .forward_hdb_params
                .load(Ordering::Relaxed);

            enum BackendStep {
                Written(usize),
                Flushed,
                Read(usize),
                WriteErr(std::io::Error),
                ReadErr(std::io::Error),
            }

            let run_result: Result<()> = async {
                while !outbound.is_empty() || needs_flush || !in_flight.is_empty() {
                    let backend = conns.get_mut(&target).expect("just ensured");
                    let can_write = !outbound.is_empty();
                    let can_flush = outbound.is_empty() && needs_flush;
                    let can_read_client =
                        client_open && in_flight.len() < 64 && outbound.len() < 64 * 1024;
                    let can_read_backend = !in_flight.is_empty();

                    enum SelectEvent {
                        Backend(BackendStep),
                        Client(std::io::Result<usize>),
                        Timeout,
                    }

                    let mut read_backend_data = false;
                    let event = {
                        let step_timeout = tokio::time::sleep(backend_io_timeout);
                        tokio::pin!(step_timeout);

                        let backend_io = std::future::poll_fn(|cx| {
                            if can_write {
                                match Pin::new(&mut backend.stream).poll_write(cx, &outbound) {
                                    Poll::Ready(Ok(n)) => {
                                        return Poll::Ready(BackendStep::Written(n));
                                    }
                                    Poll::Ready(Err(e)) => {
                                        return Poll::Ready(BackendStep::WriteErr(e));
                                    }
                                    Poll::Pending => {}
                                }
                            } else if can_flush {
                                match Pin::new(&mut backend.stream).poll_flush(cx) {
                                    Poll::Ready(Ok(())) => {
                                        return Poll::Ready(BackendStep::Flushed)
                                    }
                                    Poll::Ready(Err(e)) => {
                                        return Poll::Ready(BackendStep::WriteErr(e));
                                    }
                                    Poll::Pending => {}
                                }
                            }
                            if can_read_backend {
                                let mut rb = ReadBuf::new(&mut read_scratch);
                                match Pin::new(&mut backend.stream).poll_read(cx, &mut rb) {
                                    Poll::Ready(Ok(())) => {
                                        return Poll::Ready(BackendStep::Read(rb.filled().len()));
                                    }
                                    Poll::Ready(Err(e)) => {
                                        return Poll::Ready(BackendStep::ReadErr(e));
                                    }
                                    Poll::Pending => {}
                                }
                            }
                            Poll::Pending
                        });

                        tokio::select! {
                            biased;
                            step = backend_io, if can_write || can_flush || can_read_backend => {
                                SelectEvent::Backend(step)
                            }
                            c = client.read_buf(buffer), if can_read_client => {
                                SelectEvent::Client(c)
                            }
                            () = &mut step_timeout => SelectEvent::Timeout,
                        }
                    };

                    match event {
                        SelectEvent::Backend(BackendStep::Written(0)) => {
                            return Err(ProxyError::Connection(
                                "Backend closed during pipelined write".into(),
                            ));
                        }
                        SelectEvent::Backend(BackendStep::Written(n)) => {
                            outbound.advance(n);
                            any_written = true;
                            backend.unprobed = false;
                            if outbound.is_empty() {
                                needs_flush = true;
                            }
                        }
                        SelectEvent::Backend(BackendStep::Flushed) => {
                            needs_flush = false;
                        }
                        SelectEvent::Backend(BackendStep::WriteErr(e)) => {
                            return Err(ProxyError::Network(format!(
                                "Backend pipelined write error: {e}"
                            )));
                        }
                        SelectEvent::Backend(BackendStep::Read(0)) => {
                            return Err(ProxyError::Connection(
                                "Backend closed mid-pipeline".into(),
                            ));
                        }
                        SelectEvent::Backend(BackendStep::Read(n)) => {
                            backend.response_buf.extend_from_slice(&read_scratch[..n]);
                            read_backend_data = true;
                        }
                        SelectEvent::Backend(BackendStep::ReadErr(e)) => {
                            return Err(ProxyError::Network(format!(
                                "Backend pipelined read error: {e}"
                            )));
                        }
                        SelectEvent::Client(Ok(0)) => {
                            client_open = false;
                        }
                        SelectEvent::Client(Ok(n)) => {
                            super::worker_local::record_bytes_received(&state.metrics, n as u64);
                            while in_flight.len() < 64 && outbound.len() < 64 * 1024 {
                                match Self::extract_next_pipeline_cycle(
                                    buffer,
                                    stmt_registry,
                                    stmt_registry_bytes,
                                    stmt_facts,
                                    unnamed_facts,
                                    session_unnamed_parse,
                                    (session, state),
                                ) {
                                    Ok(Some(extra)) => {
                                        enqueue_one(
                                            &extra,
                                            &mut outbound,
                                            &mut in_flight,
                                            &mut planned_prepared,
                                            &mut planned_stale,
                                            stmt_registry,
                                        );
                                    }
                                    Ok(None) => break,
                                    Err(()) => {
                                        client_open = false;
                                        break;
                                    }
                                }
                            }
                        }
                        SelectEvent::Client(Err(_)) => {
                            client_open = false;
                        }
                        SelectEvent::Timeout => {
                            return Err(ProxyError::timeout_wait(
                                "Backend pipelined relay timeout",
                            ));
                        }
                    }

                    if read_backend_data {
                        to_client_buf.clear();
                        let buf = &mut backend.response_buf;
                        while let Some(front) = in_flight.front_mut() {
                            let Some(len) =
                                backend_frame_len(buf, state.limits.max_backend_frame_bytes)?
                            else {
                                break;
                            };
                            let frame_total = len + 1;
                            if buf.len() < frame_total {
                                break;
                            }
                            let mtype = buf[0];
                            // Strip Row 13 pipelined Close/Parse answers for this cycle.
                            if front.ahead_done < front.expected_ahead.len() && !front.ahead_errored
                            {
                                if mtype == b'E' {
                                    if Self::error_ends_session(&buf[5..frame_total]) {
                                        return Err(ProxyError::Network(
                                            "Backend ended connection during pipelined ahead"
                                                .into(),
                                        ));
                                    }
                                    front.ahead_errored = true;
                                    // Leave `E` in `buf` so the normal branch below forwards it.
                                } else if mtype == front.expected_ahead[front.ahead_done] {
                                    let _ = buf.split_to(frame_total);
                                    front.ahead_done += 1;
                                    continue;
                                } else {
                                    let filter_hdb = mtype == b'S'
                                        && !forward_hdb
                                        && Self::is_hdb_parameter_status(&buf[..frame_total]);
                                    if !filter_hdb {
                                        to_client_buf.extend_from_slice(&buf[..frame_total]);
                                    }
                                    let _ = buf.split_to(frame_total);
                                    continue;
                                }
                            }
                            if mtype == b'G' || mtype == b'W' {
                                return Err(ProxyError::Protocol(
                                    "Unexpected CopyIn/CopyBoth inside pipelined Sync relay".into(),
                                ));
                            }
                            if mtype == b'E' {
                                front.had_error = true;
                            }
                            let filter_hdb = mtype == b'S'
                                && !forward_hdb
                                && Self::is_hdb_parameter_status(&buf[..frame_total]);
                            if !filter_hdb {
                                to_client_buf.extend_from_slice(&buf[..frame_total]);
                            }
                            let ready_status =
                                (mtype == b'Z')
                                    .then(|| if frame_total >= 6 { buf[5] } else { b'I' });
                            let _ = buf.split_to(frame_total);
                            if let Some(status) = ready_status {
                                let finished = in_flight.pop_front().expect("front just existed");
                                Self::note_ready_for_query(session, status, finished.had_error);
                                for (is_prepare, name) in
                                    finished.ahead_steps.into_iter().take(finished.ahead_done)
                                {
                                    if is_prepare {
                                        backend.prepared.insert(name);
                                    } else {
                                        backend.stale.remove(&name);
                                    }
                                }
                                if !finished.ahead_errored {
                                    for name in &finished.defines {
                                        backend.prepared.insert(name.clone());
                                    }
                                    for name in &finished.left_closed {
                                        backend.prepared.remove(name);
                                    }
                                }
                                if finished.parses_unnamed {
                                    any_unnamed_parsed = true;
                                }
                                if !finished.closes.is_empty() || !finished.left_closed.is_empty() {
                                    completed_closes.push((finished.closes, finished.left_closed));
                                }
                                super::worker_local::record_query_completed(&state.metrics);
                                if status != b'I' {
                                    client_open = false;
                                }
                            }
                        }
                        if !to_client_buf.is_empty() {
                            tokio::time::timeout(
                                client_write_timeout,
                                client.write_all(&to_client_buf),
                            )
                            .await
                            .map_err(|_| ProxyError::client_error("Client write timeout"))?
                            .map_err(|e| {
                                ProxyError::client_error(format!("Client write error: {e}"))
                            })?;
                            super::worker_local::record_bytes_sent(
                                &state.metrics,
                                to_client_buf.len() as u64,
                            );
                        }
                    }
                }
                Ok(())
            }
            .await;

            match run_result {
                Ok(()) => {
                    if let Some(backend) = conns.get_mut(&target) {
                        if any_unnamed_parsed {
                            backend.unnamed_sig = None;
                            backend.unnamed_untracked = true;
                            #[cfg(feature = "pool-modes")]
                            {
                                backend.dirty = true;
                                backend.non_guc_dirty = true;
                            }
                        }
                        if backend.response_buf.is_empty() && backend.response_buf.capacity() > 4096
                        {
                            backend.response_buf = BytesMut::new();
                        }
                    }
                    for (closes, left_closed) in completed_closes {
                        for name in &left_closed {
                            if let Some(removed) = stmt_registry.remove(name) {
                                *stmt_registry_bytes =
                                    stmt_registry_bytes.saturating_sub(removed.len());
                            }
                            stmt_facts.remove(name);
                        }
                        Self::note_statement_closes(conns, Some(&target), &closes, &left_closed);
                    }
                    return Ok(Some(target));
                }
                Err(e) if !any_written && was_unprobed && redial_attempt == 0 => {
                    // Dead pooled socket caught before any byte left the proxy:
                    // drop and redial once cleanly.
                    redial_attempt += 1;
                    Self::send_failed(conns, &target, &e, session, state);
                    conns.remove(&target);
                    continue;
                }
                Err(e) => {
                    let class = Self::classify_proxy_error(&e);
                    Self::record_backend_failure_class(state, &target, class, &e.to_string());
                    Box::pin(Self::abandon_conn(conns, &target, session, state)).await;
                    return Err(e);
                }
            }
        }
    }

    #[cold]
    #[inline(never)]
    async fn ensure_commit_outcome_ready_cold(
        conns: &mut ConnMap,
        target: &str,
        session: &Arc<ClientSession>,
        state: &Arc<ServerState>,
        config: &ProxyConfig,
        fault: &mut Option<BackendFault>,
    ) -> Result<()> {
        let db = {
            let vars = session.variables.read().await;
            vars.get("database").cloned().unwrap_or_default()
        };
        let ready_key = format!("{target}\0{db}");
        if !state.commit_outcome_ready.contains(&ready_key) {
            if let Some(bc) = conns.get_mut(target).filter(|b| !b.hot_standby) {
                if let Err(e) =
                    Self::ensure_commit_outcome_table(bc, state, config, target, &db).await
                {
                    Self::record_backend_failure_class(
                        state,
                        target,
                        Self::classify_proxy_error(&e),
                        &e.to_string(),
                    );
                    BackendFault::set(fault, target, FaultPhase::NotDelivered, &e);
                    conns.remove(target);
                    return Err(e);
                }
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod relay_coalesce_tests {
    use super::*;

    async fn socket_pair() -> (TcpStream, TcpStream) {
        let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = l.local_addr().unwrap();
        let (a, b) = tokio::join!(l.accept(), TcpStream::connect(addr));
        (a.unwrap().0, b.unwrap())
    }

    #[tokio::test]
    async fn coalesced_parse_complete_flushes_with_reply_and_stays_zero_on_early_fault() {
        let mut cfg = ProxyConfig {
            listen_address: "127.0.0.1:0".to_string(),
            ..Default::default()
        };
        cfg.add_node("127.0.0.1:5432", "primary").unwrap();
        let server = ProxyServer::new(cfg).unwrap();
        let session = ClientSession::new_for_test();

        // 1. Happy path: BindComplete + CommandComplete + ReadyForQuery('I')
        // coalesced with `[b'1', 0, 0, 0, 4]` into a single client delivery.
        let (client_sock, mut client_peer) = socket_pair().await;
        let (mut backend_sock, mut backend_peer) = socket_pair().await;
        let mut client = ClientStream::Plain(client_sock);
        let backend_reply = [
            &[b'2', 0, 0, 0, 4][..],
            &[
                b'C', 0, 0, 0, 13, b'S', b'E', b'L', b'E', b'C', b'T', b' ', b'1', 0,
            ][..],
            &[b'Z', 0, 0, 0, 5, b'I'][..],
        ]
        .concat();
        backend_peer.write_all(&backend_reply).await.unwrap();
        backend_peer.flush().await.unwrap();

        let sent = ProxyServer::stream_until_ready_buffered_with_prefix(
            &mut client,
            &mut backend_sock,
            &mut BytesMut::new(),
            &session,
            &server.state,
            0,
            &[b'1', 0, 0, 0, 4],
        )
        .await
        .unwrap();
        drop(client);
        let mut got = Vec::new();
        client_peer.read_to_end(&mut got).await.unwrap();
        let mut expected = vec![b'1', 0, 0, 0, 4];
        expected.extend_from_slice(&backend_reply);
        assert_eq!(got, expected);
        assert_eq!(sent, expected.len() as u64);

        // 2. Early backend EOF before any response frame: nothing (including
        // `ParseComplete`) is sent to the client, so `progress.bytes == 0`.
        let (client_sock2, mut client_peer2) = socket_pair().await;
        let (mut backend_sock2, backend_peer2) = socket_pair().await;
        drop(backend_peer2);
        let mut client2 = ClientStream::Plain(client_sock2);
        let err = ProxyServer::stream_until_ready_buffered_with_prefix(
            &mut client2,
            &mut backend_sock2,
            &mut BytesMut::new(),
            &session,
            &server.state,
            0,
            &[b'1', 0, 0, 0, 4],
        )
        .await
        .unwrap_err();
        drop(client2);
        let mut got2 = Vec::new();
        client_peer2.read_to_end(&mut got2).await.unwrap();
        assert!(
            got2.is_empty(),
            "early fault must not emit orphaned ParseComplete"
        );
        assert_eq!(err.progress.bytes, 0);
    }

    #[tokio::test]
    async fn resume_token_sql_show_set_and_tamper_rejection() {
        let mut cfg = ProxyConfig {
            listen_address: "127.0.0.1:0".to_string(),
            ..Default::default()
        };
        cfg.add_node("127.0.0.1:5432", "primary").unwrap();
        cfg.fleet.enabled = true;
        cfg.fleet.secret = Some("relay-test-fleet-secret".to_string());
        let server = ProxyServer::new(cfg).unwrap();
        server
            .state
            .latest_primary_lsn
            .store(0xABCD_1234, Ordering::Release);

        let s1 = ClientSession::new_for_test();
        {
            let mut vars = s1.variables.write().await;
            vars.insert("database".to_string(), "appdb".to_string());
        }
        let show_wire = ProxyServer::maybe_handle_resume_token_sql(
            "SHOW helios.resume_token;",
            &s1,
            &server.state,
        )
        .await
        .expect("SHOW intercepted")
        .expect("SHOW ok");
        // Parse token out of DataRow ('D' length-prefixed payload).
        let mut pos = 0usize;
        let mut token = String::new();
        while pos + 5 <= show_wire.len() {
            let tag = show_wire[pos];
            let len = i32::from_be_bytes(show_wire[pos + 1..pos + 5].try_into().unwrap()) as usize;
            let body = &show_wire[pos + 5..pos + 1 + len];
            if tag == b'D' {
                let col_len = i32::from_be_bytes(body[2..6].try_into().unwrap()) as usize;
                token = std::str::from_utf8(&body[6..6 + col_len])
                    .unwrap()
                    .to_string();
            }
            pos += 1 + len;
        }
        assert!(token.starts_with("ht1."), "unexpected token {token:?}");

        // Valid SET on a fresh session sets required_min_lsn & explicit_min_lsn.
        let s2 = ClientSession::new_for_test();
        let set_sql = format!("SET LOCAL helios.resume_token = '{token}'");
        ProxyServer::maybe_handle_resume_token_sql(&set_sql, &s2, &server.state)
            .await
            .expect("SET intercepted")
            .expect("SET ok");
        assert_eq!(s2.required_min_lsn.load(Ordering::Acquire), 0xABCD_1234);
        assert!(s2.explicit_min_lsn.load(Ordering::Acquire));

        // Tampered token returns Err.
        let tampered = format!("{token}x");
        let bad_sql = format!("SET helios.resume_token TO '{tampered}'");
        let err = ProxyServer::maybe_handle_resume_token_sql(&bad_sql, &s2, &server.state)
            .await
            .expect("bad SET intercepted")
            .unwrap_err();
        assert!(err.contains("invalid helios.resume_token"), "{err}");

        // Normal query is untouched.
        assert!(
            ProxyServer::maybe_handle_resume_token_sql("SELECT 1", &s2, &server.state)
                .await
                .is_none()
        );
    }

    #[tokio::test]
    async fn resume_token_sql_reads_multibyte_statements_like_ascii_ones() {
        let mut cfg = ProxyConfig {
            listen_address: "127.0.0.1:0".to_string(),
            ..Default::default()
        };
        cfg.add_node("127.0.0.1:5432", "primary").unwrap();
        let server = ProxyServer::new(cfg).unwrap();
        let session = ClientSession::new_for_test();
        let ask = ProxyServer::maybe_handle_resume_token_sql;
        for base in [
            "SHOW helios.resume_token",
            "SET helios.resume_token = DEFAULT",
            "SET SESSION helios.resume_token TO DEFAULT",
            "SET app.tenant = 'Acme'",
            "SELECT 1",
        ] {
            for (text, twin) in crate::protocol::multibyte_twins(base) {
                let got = ask(&text, &session, &server.state).await;
                let want = ask(&twin, &session, &server.state).await;
                assert_eq!(got.map(|a| a.is_ok()), want.map(|a| a.is_ok()), "{text}");
            }
        }
    }

    #[tokio::test]
    async fn extended_write_mirrors_pre_and_post_flip_while_reads_and_errors_do_not() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        fn wire(tag: u8, body: &[u8]) -> Vec<u8> {
            let mut out = vec![tag];
            out.extend_from_slice(&((body.len() + 4) as u32).to_be_bytes());
            out.extend_from_slice(body);
            out
        }

        fn parse_msg(name: &str, sql: &str) -> bytes::Bytes {
            let mut p = name.as_bytes().to_vec();
            p.push(0);
            p.extend_from_slice(sql.as_bytes());
            p.push(0);
            p.extend_from_slice(&0u16.to_be_bytes());
            bytes::Bytes::from(wire(b'P', &p))
        }

        fn bind_exec_sync(stmt: &str, param: &str) -> bytes::Bytes {
            let mut b = vec![0];
            b.extend_from_slice(stmt.as_bytes());
            b.push(0);
            b.extend_from_slice(&0u16.to_be_bytes()); // text format
            b.extend_from_slice(&1u16.to_be_bytes()); // 1 param
            b.extend_from_slice(&(param.len() as i32).to_be_bytes());
            b.extend_from_slice(param.as_bytes());
            b.extend_from_slice(&0u16.to_be_bytes());
            let mut e = vec![0];
            e.extend_from_slice(&0u32.to_be_bytes());
            bytes::Bytes::from([wire(b'B', &b), wire(b'E', &e), wire(b'S', &[])].concat())
        }

        async fn drain_until_rfq(peer: &mut TcpStream) {
            let mut buf = Vec::new();
            let mut chunk = [0u8; 256];
            loop {
                let n = peer.read(&mut chunk).await.unwrap();
                assert!(n > 0);
                buf.extend_from_slice(&chunk[..n]);
                let mut at = 0;
                while at + 5 <= buf.len() {
                    let tag = buf[at];
                    let len =
                        u32::from_be_bytes([buf[at + 1], buf[at + 2], buf[at + 3], buf[at + 4]])
                            as usize;
                    if at + 1 + len > buf.len() {
                        break;
                    }
                    if tag == b'Z' {
                        return;
                    }
                    at += 1 + len;
                }
            }
        }

        let (client_sock, mut client_peer) = socket_pair().await;
        let (backend_sock, mut backend_peer) = socket_pair().await;
        let node = backend_sock.peer_addr().unwrap().to_string();

        let mut cfg = ProxyConfig::default();
        cfg.nodes.clear();
        cfg.add_node(&node, "primary").unwrap();
        cfg.mirror.enabled = true;
        cfg.mirror.backend_host = "127.0.0.1".into();
        cfg.mirror.backend_port = 1;
        let server = ProxyServer::new(cfg.clone()).unwrap();
        let mirror = server.state.mirror.as_ref().expect("mirror enabled");

        let session = ClientSession::new_for_test();
        let mut conns = ConnMap::default();
        let mut bc = BackendConn::new(backend_sock);
        bc.prepared.insert("w1".to_string());
        bc.prepared.insert("r1".to_string());
        conns.insert(node.clone(), bc);
        let mut client = ClientStream::Plain(client_sock);

        let backend_task = tokio::spawn(async move {
            let mut scratch = [0u8; 512];
            for reply in [
                [
                    wire(b'2', &[]),
                    wire(b'C', b"INSERT 0 1\0"),
                    wire(b'Z', b"I"),
                ]
                .concat(),
                [wire(b'2', &[]), wire(b'C', b"SELECT 1\0"), wire(b'Z', b"I")].concat(),
                [
                    wire(b'2', &[]),
                    wire(b'E', b"SERROR\0C23505\0Mdup\0\0"),
                    wire(b'Z', b"I"),
                ]
                .concat(),
                [
                    wire(b'2', &[]),
                    wire(b'C', b"INSERT 0 1\0"),
                    wire(b'Z', b"I"),
                ]
                .concat(),
            ] {
                let n = backend_peer.read(&mut scratch).await.unwrap();
                assert!(n > 0);
                backend_peer.write_all(&reply).await.unwrap();
            }
        });

        let registry = HashMap::from([
            (
                "w1".to_string(),
                parse_msg("w1", "INSERT INTO items(v) VALUES ($1)"),
            ),
            (
                "r1".to_string(),
                parse_msg("r1", "SELECT v FROM items WHERE v = $1"),
            ),
        ]);

        // 1. Pre-flip committed extended write => enqueued & retained as pre_flip.
        let batch_w1 = bind_exec_sync("w1", "alpha");
        let rep_w1 = vec!["w1".to_string()];
        let mut fault = None;
        ProxyServer::forward_extended_batch(
            ForwardCtx {
                client: &mut client,
                conns: &mut conns,
                current_node: Some(&node),
                reads: &ReadRouting::OFF,
                session: &session,
                state: &server.state,
                config: &cfg,
                fault: &mut fault,
                continues_cycle: None,
            },
            ExtBatch {
                batch: &batch_w1,
                route_sql: Some("INSERT INTO items(v) VALUES ($1)"),
                wait_ready: true,
                defines: &[],
                unnamed: None,
                reparked: None,
                stmt_facts: None,
                unnamed_facts: None,
                prior_unnamed: None,
            },
            &rep_w1,
            &registry,
            0,
            &RouteOverride::None,
        )
        .await
        .unwrap();
        drain_until_rfq(&mut client_peer).await;
        assert_eq!(mirror.metrics.enqueued.load(Ordering::Relaxed), 1);
        assert_eq!(mirror.metrics.post_flip_retained.load(Ordering::Relaxed), 0);

        // 2. Extended read => untouched.
        let batch_r1 = bind_exec_sync("r1", "alpha");
        let rep_r1 = vec!["r1".to_string()];
        let mut fault = None;
        ProxyServer::forward_extended_batch(
            ForwardCtx {
                client: &mut client,
                conns: &mut conns,
                current_node: Some(&node),
                reads: &ReadRouting::OFF,
                session: &session,
                state: &server.state,
                config: &cfg,
                fault: &mut fault,
                continues_cycle: None,
            },
            ExtBatch {
                batch: &batch_r1,
                route_sql: Some("SELECT v FROM items WHERE v = $1"),
                wait_ready: true,
                defines: &[],
                unnamed: None,
                reparked: None,
                stmt_facts: None,
                unnamed_facts: None,
                prior_unnamed: None,
            },
            &rep_r1,
            &registry,
            0,
            &RouteOverride::None,
        )
        .await
        .unwrap();
        drain_until_rfq(&mut client_peer).await;
        assert_eq!(mirror.metrics.enqueued.load(Ordering::Relaxed), 1);

        // 3. Backend-errored extended write => not mirrored.
        let batch_err = bind_exec_sync("w1", "dup");
        let mut fault = None;
        ProxyServer::forward_extended_batch(
            ForwardCtx {
                client: &mut client,
                conns: &mut conns,
                current_node: Some(&node),
                reads: &ReadRouting::OFF,
                session: &session,
                state: &server.state,
                config: &cfg,
                fault: &mut fault,
                continues_cycle: None,
            },
            ExtBatch {
                batch: &batch_err,
                route_sql: Some("INSERT INTO items(v) VALUES ($1)"),
                wait_ready: true,
                defines: &[],
                unnamed: None,
                reparked: None,
                stmt_facts: None,
                unnamed_facts: None,
                prior_unnamed: None,
            },
            &rep_w1,
            &registry,
            0,
            &RouteOverride::None,
        )
        .await
        .unwrap();
        drain_until_rfq(&mut client_peer).await;
        assert_eq!(mirror.metrics.enqueued.load(Ordering::Relaxed), 1);

        // 4. Post-flip extended write => retained for rollback_flip, not re-enqueued.
        session.cycle_errored.store(false, Ordering::Relaxed);
        mirror.mark_flipped();
        let batch_post = bind_exec_sync("w1", "beta");
        let mut fault = None;
        ProxyServer::forward_extended_batch(
            ForwardCtx {
                client: &mut client,
                conns: &mut conns,
                current_node: Some(&node),
                reads: &ReadRouting::OFF,
                session: &session,
                state: &server.state,
                config: &cfg,
                fault: &mut fault,
                continues_cycle: None,
            },
            ExtBatch {
                batch: &batch_post,
                route_sql: Some("INSERT INTO items(v) VALUES ($1)"),
                wait_ready: true,
                defines: &[],
                unnamed: None,
                reparked: None,
                stmt_facts: None,
                unnamed_facts: None,
                prior_unnamed: None,
            },
            &rep_w1,
            &registry,
            0,
            &RouteOverride::None,
        )
        .await
        .unwrap();
        drain_until_rfq(&mut client_peer).await;
        assert_eq!(mirror.metrics.enqueued.load(Ordering::Relaxed), 1);
        assert_eq!(mirror.metrics.post_flip_retained.load(Ordering::Relaxed), 1);
        let rolled = mirror.rollback_flip();
        assert_eq!(rolled.len(), 1);
        assert_eq!(rolled[0].tx.origin, crate::mirror::MirrorOrigin::Extended);
        assert_eq!(
            rolled[0].tx.statements[0].params,
            vec![Some("beta".to_string())]
        );

        backend_task.await.unwrap();
    }
}
