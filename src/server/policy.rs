use super::*;

/// The refusal message for a statement naming a tenant table from a session
/// with no identified tenant (`[multi_tenancy] unknown_tenant = "refuse"`).
#[cfg(feature = "multi-tenancy")]
pub(super) const UNIDENTIFIED_TENANT_REFUSAL: &str =
    "statement refused: this session has no identified tenant and the statement references a tenant table";

/// The refusal message for a statement that would change the `search_path`
/// of a schema-isolated session (`[multi_tenancy] lock_search_path`).
#[cfg(feature = "multi-tenancy")]
pub(super) const SEARCH_PATH_LOCKED: &str =
    "statement refused: this session's search_path is its tenant's schema ([multi_tenancy] \
     lock_search_path); qualify names with their schema instead";

/// The outcome of [`ProxyServer::tenant_statement`].
#[cfg(feature = "multi-tenancy")]
pub(super) enum TenantStatement {
    /// Forwarded as it is.
    Unchanged,
    /// Forwarded with the tenant's row filter: this SQL.
    Filtered(String),
    /// Never forwarded: answered SQLSTATE 42501 with this reason.
    Refused(std::borrow::Cow<'static, str>),
}

/// What the forward path noted about one response: the SQLSTATE of its
/// first `ErrorResponse`, and the rows its `CommandComplete` tags reported
/// (counted with analytics on).
#[cfg(any(feature = "query-analytics", feature = "circuit-breaker"))]
#[derive(Debug, Default, Clone, Copy)]
pub(super) struct ResponseNote {
    pub(super) error: Option<ErrorCode>,
    #[cfg(feature = "query-analytics")]
    pub(super) rows: u64,
}

/// A SQLSTATE as an `ErrorResponse` carried it (`?????` when it had none).
#[cfg(any(feature = "query-analytics", feature = "circuit-breaker"))]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct ErrorCode([u8; 5]);

#[cfg(any(feature = "query-analytics", feature = "circuit-breaker"))]
impl ErrorCode {
    /// The SQLSTATE's text.
    pub(super) fn as_str(&self) -> &str {
        std::str::from_utf8(&self.0).unwrap_or("?????")
    }
}

/// Packing of an [`ErrorCode`] into the session's atomic: the five bytes
/// with this bit set, so a noted code is never 0 ("none").
#[cfg(any(feature = "query-analytics", feature = "circuit-breaker"))]
const NOTED_ERROR: u64 = 1 << 40;

impl ProxyServer {
    /// Derive the rate-limit bucket key for a session per the configured
    /// keying dimension, memoizing it on the session.
    ///
    /// Every input is fixed for the life of a connection: `key_by` comes from
    /// the config snapshot this connection was accepted under, the client
    /// address never changes, and `user`/`database` (and the tenant they name)
    /// are set once from the startup packet. So the key (and its rendered
    /// metrics string) is built once and every later query borrows it — no
    /// `LimiterKey` allocation, no `variables` read lock, and no `format!` on
    /// the per-query gate.
    ///
    /// `key_by = "tenant"` resolves the pre-rewrite tenant pinned at session
    /// admission (`session.tenant`) first (zero lock, preserving schema/database/
    /// branch-isolated W07 tenant IDs even after startup parameter rewrites),
    /// falling back to `state.tenant_slots.configured_tenant_of(&vars)` only
    /// when `session.tenant` is unset, and then to `unknown_tenant_key`
    /// (`"_unknown"` -> `tenant:_unknown`, or `"user"` / `"client_ip"`).
    ///
    /// The key also carries where its requests' priority comes from: the
    /// session's user (`priority_by_user`) and its own `helios.priority`
    /// startup setting, which may only lower it.
    #[cfg(feature = "rate-limiting")]
    pub(super) async fn rate_limit_key<'a>(
        session: &'a Arc<ClientSession>,
        state: &ServerState,
        config: &ProxyConfig,
    ) -> std::borrow::Cow<'a, crate::rate_limit::CachedLimiterKey> {
        use crate::config::{RateLimitKeyBy, RateLimitPriority};
        use crate::rate_limit::{CachedLimiterKey, LimiterKey, SessionPriority};
        use std::borrow::Cow;

        if let Some(cached) = session.rate_limit_key.get() {
            return Cow::Borrowed(cached);
        }

        let rl = &config.rate_limit;
        let vars = session.variables.read().await;
        let user = vars.get("user").map(String::as_str);
        let by_user = |user: Option<&str>| match user {
            Some(user) => (LimiterKey::User(user.to_string()), true),
            None => (LimiterKey::User(String::new()), false),
        };
        // `stable` is false only when the key had to fall back to a default
        // because the startup parameter it keys on is not populated yet.
        let (key, stable) = match rl.key_by {
            RateLimitKeyBy::Global => (LimiterKey::Global, true),
            RateLimitKeyBy::ClientIp => (LimiterKey::ClientIp(session.client_addr.ip()), true),
            RateLimitKeyBy::Database => match vars.get("database") {
                Some(db) => (LimiterKey::Database(db.clone()), true),
                None => (LimiterKey::Database(String::new()), false),
            },
            RateLimitKeyBy::User => by_user(user),
            RateLimitKeyBy::Tenant => {
                if let Some(plan) = session.tenant.get() {
                    (LimiterKey::Tenant(plan.id().to_string()), true)
                } else if let Some(tenant) = state.tenant_slots.configured_tenant_of(&vars) {
                    (LimiterKey::Tenant(tenant.to_string()), true)
                } else {
                    let ready = !vars.is_empty() || !config.multi_tenancy.enabled;
                    match rl.unknown_tenant_key.as_str() {
                        "client_ip" => (LimiterKey::ClientIp(session.client_addr.ip()), ready),
                        "user" => {
                            let (k, u_ok) = by_user(user);
                            (k, ready && u_ok)
                        }
                        other => (LimiterKey::Tenant(other.to_string()), ready),
                    }
                }
            }
        };
        // The priority needs the user once `priority_by_user` names any.
        let stable = stable && (user.is_some() || rl.priority_by_user.is_empty());
        let hint = Self::startup_setting(&vars, "helios.priority").and_then(|v| {
            RateLimitPriority::parse(&v).map(|p| match p {
                RateLimitPriority::Background => SessionPriority::Background,
                RateLimitPriority::Low => SessionPriority::Low,
                RateLimitPriority::Normal => SessionPriority::Normal,
                RateLimitPriority::High => SessionPriority::High,
                RateLimitPriority::Critical => SessionPriority::Critical,
            })
        });
        let resolved = CachedLimiterKey::new(key).with_priority_source(user, hint);
        drop(vars);
        if !stable {
            return Cow::Owned(resolved);
        }

        // A concurrent racer may win the init; either way the stored value is
        // the same key, so borrow whatever landed.
        Cow::Borrowed(session.rate_limit_key.get_or_init(|| resolved))
    }

    /// A session setting from its startup packet: the parameter `name`, or
    /// `-c name=value` / `-cname=value` / `--name=value` in `options` (words
    /// separated by unescaped whitespace, a backslash escaping the next
    /// character), as PostgreSQL reads them; the last one given wins.
    #[cfg(feature = "rate-limiting")]
    pub(super) fn startup_setting(vars: &HashMap<String, String>, name: &str) -> Option<String> {
        let mut found = vars.get(name).cloned();
        if let Some(options) = vars.get("options") {
            for (key, value) in Self::options_settings(options) {
                if key == name {
                    found = Some(value);
                }
            }
        }
        found
    }

    /// Check rate limits before a request is forwarded, returning a typed
    /// [`super::admission::AdmissionRefusal`] when refused (`53400` or
    /// `57014` when cancelled).
    ///
    /// Transaction-ending statements (`exempt`: standalone `COMMIT` / `ROLLBACK`
    /// / `END` / `ABORT`) are never blocked or refused by `max_concurrent` or
    /// `on_limit` so a session holding backend locks can always release them.
    #[cfg(feature = "rate-limiting")]
    pub(super) async fn rate_limit_admit(
        session: &Arc<ClientSession>,
        state: &Arc<ServerState>,
        config: &ProxyConfig,
        exempt: impl FnOnce() -> bool,
        cost: impl FnOnce(&crate::rate_limit::CostScope<'_>) -> u32,
    ) -> std::result::Result<(), super::admission::AdmissionRefusal> {
        use crate::rate_limit::{Admission, Admitted, RateLimitRefusal};
        let Some(limiter) = state.rate_limiter.as_ref() else {
            return Ok(());
        };
        if exempt() {
            return Ok(());
        }
        let key = Self::rate_limit_key(session, state, config).await;
        let key = key.as_ref();
        let mut took_slot = false;
        if limiter.in_flight_enforced() && !session.holds_rate_permit() {
            match limiter.try_acquire_in_flight(key) {
                Ok(permit) => {
                    took_slot = permit.holds_slot();
                    if took_slot {
                        session.hold_rate_permit(permit);
                    }
                }
                Err(refusal) => {
                    state
                        .metrics
                        .rate_limit_concurrency_refused
                        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    tracing::info!(key = %key, limit = refusal.limit, "rate limit concurrency exceeded");
                    return Err(super::admission::AdmissionRefusal {
                        kind: super::admission::AdmissionRefusalKind::RateLimited,
                        sqlstate: std::borrow::Cow::Borrowed("53400"),
                        message: format!(
                            "rate limit exceeded: too many concurrent queries for {} (max_concurrent {}); retry when a query completes",
                            key, refusal.limit
                        ),
                        retry_after_ms: None,
                    });
                }
            }
        }
        let admission = match limiter.try_admit_with(key, cost) {
            Admission::Decided(result) => result,
            // Boxed: the wait (its timers, the bucket queue's lock, the
            // cancellation) is the rare path, and would otherwise enlarge
            // the state machine of every forward.
            Admission::Pending(pending) => {
                Box::pin(Self::rate_limit_wait(session, state, pending)).await
            }
        };
        match admission {
            Ok(Admitted::Now) => Ok(()),
            Ok(Admitted::Waited { waited, kind }) => {
                state.latency.rate_limit_wait.record(waited);
                tracing::debug!(key = %key, waited_ms = waited.as_millis() as u64, how = kind.label(), "rate limit: admitted after waiting for a token");
                Ok(())
            }
            Ok(Admitted::Warned(msg)) => {
                tracing::warn!(key = %key, reason = %msg, "rate limit warning");
                Ok(())
            }
            Err(refusal) => {
                if took_slot {
                    session.release_rate_permit();
                }
                if let Some(waited) = refusal.waited() {
                    state.latency.rate_limit_wait.record(waited);
                }
                if let RateLimitRefusal::Cancelled { .. } = &refusal {
                    tracing::info!(key = %key, reason = %refusal, "rate limit wait cancelled");
                    return Err(super::admission::AdmissionRefusal {
                        kind: super::admission::AdmissionRefusalKind::Cancelled,
                        sqlstate: std::borrow::Cow::Borrowed("57014"),
                        message: "canceling statement due to user request".to_string(),
                        retry_after_ms: None,
                    });
                }
                tracing::info!(key = %key, reason = %refusal, "rate limit exceeded");
                let retry_ms = refusal.retry_after().as_millis() as u64;
                let msg = format!(
                    "rate limit exceeded: {} (retry after {}ms)",
                    refusal, retry_ms
                );
                Err(super::admission::AdmissionRefusal {
                    kind: super::admission::AdmissionRefusalKind::RateLimited,
                    sqlstate: std::borrow::Cow::Borrowed("53400"),
                    message: msg,
                    retry_after_ms: Some(retry_ms),
                })
            }
        }
    }

    /// Check rate limits before a request is forwarded. Returns `Some(bytes)`
    /// — a PG `ErrorResponse` (SQLSTATE 53400, or 57014 when cancelled) WITHOUT
    /// a trailing `ReadyForQuery` (the caller appends one as the protocol
    /// requires) — when it is refused; `None` when it may proceed.
    #[cfg(feature = "rate-limiting")]
    pub(super) async fn rate_limit_check(
        session: &Arc<ClientSession>,
        state: &Arc<ServerState>,
        config: &ProxyConfig,
        exempt: impl FnOnce() -> bool,
        cost: impl FnOnce(&crate::rate_limit::CostScope<'_>) -> u32,
    ) -> Option<Vec<u8>> {
        match Self::rate_limit_admit(session, state, config, exempt, cost).await {
            Ok(()) => None,
            Err(refusal) => Some(Self::create_error_response(
                refusal.sqlstate(),
                &refusal.message,
            )),
        }
    }

    /// Wait for a token as `pending` says, until a CancelRequest naming the
    /// session ends the wait (registered under its BackendKeyData with the
    /// session's other cancellable waits).
    #[cfg(feature = "rate-limiting")]
    async fn rate_limit_wait(
        session: &ClientSession,
        state: &ServerState,
        pending: crate::rate_limit::PendingAdmission<'_>,
    ) -> std::result::Result<crate::rate_limit::Admitted, crate::rate_limit::RateLimitRefusal> {
        let Some(cancel_key) = session.cancel_key.get() else {
            return pending.wait(std::future::pending(), || false).await;
        };
        let wait = state.tenant_slots.register_query_wait_v32(cancel_key);
        let result = pending
            .wait(wait.cancelled(), || {
                state
                    .tenant_slots
                    .unregister_query_wait_v32(cancel_key, &wait)
            })
            .await;
        state
            .tenant_slots
            .unregister_query_wait_v32(cancel_key, &wait);
        result
    }

    /// Charge a message that continues a cycle a backend connection holds
    /// open and runs statements of its own (`OpenCycle::runs`: an `Execute`
    /// after a `Flush`, a `Query`).
    #[cfg(feature = "rate-limiting")]
    pub(super) async fn rate_limit_pace(
        session: &Arc<ClientSession>,
        state: &Arc<ServerState>,
        config: &ProxyConfig,
        cost: impl FnOnce(&crate::rate_limit::CostScope<'_>) -> u32,
    ) {
        let Some(limiter) = state.rate_limiter.as_ref() else {
            return;
        };
        let key = Self::rate_limit_key(session, state, config).await;
        let key = key.as_ref();
        let Some(pending) = limiter.try_pace(key, cost) else {
            return;
        };
        let waited = Box::pin(pending.wait()).await;
        state.latency.rate_limit_wait.record(waited);
        tracing::debug!(
            key = %key,
            waited_ms = waited.as_millis() as u64,
            "rate limit exceeded by a message continuing an open cycle; paced it"
        );
    }

    /// Estimate the total token cost of an extended-protocol batch across every
    /// `Parse` and every `Bind`/`Execute` in the cycle, resolving Parse-less
    /// `Bind`s against `stmt_facts` / `registry` (named) and `unnamed_facts` /
    /// `prior_unnamed` (unnamed) so re-executing prepared statements charges
    /// their actual SQL cost rather than `other_cost = 1`.
    #[cfg(feature = "rate-limiting")]
    pub(super) fn batch_cost(
        scope: &crate::rate_limit::CostScope<'_>,
        ext: &ExtBatch<'_>,
        registry: &HashMap<String, bytes::Bytes>,
    ) -> u32 {
        if !scope.estimates() {
            return 1;
        }
        let ExtBatch {
            batch,
            defines,
            unnamed,
            reparked,
            stmt_facts,
            unnamed_facts,
            prior_unnamed,
            ..
        } = *ext;

        let (mut active_unnamed_sql, mut unexecuted_unnamed_parse) = match unnamed {
            Some((parse, _)) => {
                let sql = unnamed_facts
                    .and_then(|f| f.sql())
                    .or_else(|| Self::parse_msg_sql(parse));
                (sql, sql)
            }
            None => {
                let sql = unnamed_facts.and_then(|f| f.sql()).or_else(|| {
                    reparked
                        .or(prior_unnamed)
                        .and_then(|(parse, _)| Self::parse_msg_sql(parse))
                });
                (sql, None)
            }
        };

        let mut parsed_named: Vec<(&str, &str, bool)> = Vec::new();
        let mut unnamed_portal: Option<(Option<&str>, Option<usize>, bool)> = None;
        let mut named_portals: Vec<(&str, Option<&str>, Option<usize>, bool)> = Vec::new();
        let mut total: u32 = 0;
        let mut executes: u32 = 0;
        let mut unexecuted_bind_sql: Option<&str> = None;

        let mut rest = &batch[..];
        while let Some((&tag, tail)) = rest.split_first() {
            let Some(len) = tail
                .first_chunk::<4>()
                .map(|b| u32::from_be_bytes(*b) as usize)
            else {
                break;
            };
            let Some(payload) = len.checked_sub(4).and_then(|n| tail.get(4..4 + n)) else {
                break;
            };
            rest = &tail[4 + payload.len()..];
            match tag {
                b'P' => {
                    if let Some((name_bytes, sql_bytes)) = Self::parse_name_and_text(payload) {
                        let name = std::str::from_utf8(name_bytes).unwrap_or("");
                        let sql = std::str::from_utf8(sql_bytes).ok();
                        if name.is_empty() {
                            if let Some(prev_sql) = unexecuted_unnamed_parse.take() {
                                total = total.saturating_add(scope.statement_cost(prev_sql));
                            }
                            active_unnamed_sql = sql;
                            unexecuted_unnamed_parse = sql;
                        } else if let Some(sql) = sql {
                            parsed_named.push((name, sql, false));
                        }
                    }
                }
                b'B' => {
                    if let Some(portal_end) = payload.iter().position(|&b| b == 0) {
                        let portal = std::str::from_utf8(&payload[..portal_end]).unwrap_or("");
                        let after_portal = &payload[portal_end + 1..];
                        if let Some(stmt_end) = after_portal.iter().position(|&b| b == 0) {
                            let stmt = std::str::from_utf8(&after_portal[..stmt_end]).unwrap_or("");
                            let (resolved_sql, parse_idx, is_unnamed) = if stmt.is_empty() {
                                (active_unnamed_sql, None, true)
                            } else if let Some(idx) =
                                parsed_named.iter().rposition(|(n, _, _)| *n == stmt)
                            {
                                (Some(parsed_named[idx].1), Some(idx), false)
                            } else {
                                let sql = stmt_facts
                                    .filter(|_| !defines.iter().any(|d| d == stmt))
                                    .and_then(|m| m.get(stmt))
                                    .and_then(|f| f.sql())
                                    .or_else(|| {
                                        registry.get(stmt).and_then(|b| Self::parse_msg_sql(b))
                                    });
                                (sql, None, false)
                            };
                            if unexecuted_bind_sql.is_none() {
                                unexecuted_bind_sql = resolved_sql;
                            }
                            if portal.is_empty() {
                                unnamed_portal = Some((resolved_sql, parse_idx, is_unnamed));
                            } else if let Some(pos) =
                                named_portals.iter().position(|(p, _, _, _)| *p == portal)
                            {
                                named_portals[pos] = (portal, resolved_sql, parse_idx, is_unnamed);
                            } else {
                                named_portals.push((portal, resolved_sql, parse_idx, is_unnamed));
                            }
                        }
                    }
                }
                b'E' => {
                    executes = executes.saturating_add(1);
                    let portal_end = payload
                        .iter()
                        .position(|&b| b == 0)
                        .unwrap_or(payload.len());
                    let portal = std::str::from_utf8(&payload[..portal_end]).unwrap_or("");
                    let bound = if portal.is_empty() {
                        unnamed_portal
                    } else {
                        named_portals
                            .iter()
                            .copied()
                            .find(|(p, _, _, _)| *p == portal)
                            .map(|(_, sql, idx, is_un)| (sql, idx, is_un))
                    };
                    match bound {
                        Some((sql_opt, parse_idx, is_unnamed)) => {
                            if is_unnamed {
                                unexecuted_unnamed_parse = None;
                            }
                            if let Some(idx) = parse_idx {
                                parsed_named[idx].2 = true;
                            }
                            let c = match sql_opt {
                                Some(sql) => scope.statement_cost(sql),
                                None => scope.other_cost(),
                            };
                            total = total.saturating_add(c);
                        }
                        None => {
                            total = total.saturating_add(scope.other_cost());
                        }
                    }
                }
                _ => {}
            }
        }

        if let Some(sql) = unexecuted_unnamed_parse {
            total = total.saturating_add(scope.statement_cost(sql));
        }
        for (_, sql, ran) in parsed_named {
            if !ran {
                total = total.saturating_add(scope.statement_cost(sql));
            }
        }
        if total == 0 && executes == 0 {
            total = match unexecuted_bind_sql {
                Some(sql) => scope.statement_cost(sql),
                None => scope.other_cost(),
            };
        }
        total.max(1)
    }

    /// In-band failure feedback. When a query fails against a backend, demote
    /// that node's health *immediately* — a copy-on-write update of the shared
    /// health snapshot, the same structure the periodic health checker
    /// maintains — so routing stops sending work to a dead node within one
    /// query instead of waiting up to a full health-check interval (the
    /// ~`check_interval` blind window). The periodic checker restores the node
    /// on its next successful probe, so this only ever *accelerates* detection.
    ///
    /// True when `err` is evidence the backend itself is unhealthy — and so
    /// should demote it in-band (and trip its circuit breaker) — as opposed to a
    /// client-side problem or a merely slow but healthy query.
    ///
    /// Excluded (return `false`, no penalty):
    /// * `Client …` — a failed or timed-out client write is the client's fault.
    /// * `Backend read timeout`, `Backend write timeout`, `Backend response
    ///   timeout` — a backend that takes or emits no bytes in time is
    ///   indistinguishable from a healthy one that runs a slow statement
    ///   (large sort/aggregate, bulk DML) or waits for a lock, which also a
    ///   `Parse` does; meanwhile it does not read the rest of a pipeline or a
    ///   COPY either. Demoting the whole node — cluster-wide, for every
    ///   session, bypassing the configured `failure_threshold` — over one
    ///   such statement is a false positive; a genuinely
    ///   unresponsive-but-connected backend is still caught by the periodic
    ///   protocol-level health probe.
    /// * `replay drain read timeout`, `replay write timeout`, `recovery
    ///   deadline exceeded` — the same waits while a transaction is replayed
    ///   on the replacement: a replayed statement may run long there or wait
    ///   for a lock, and the deadline is this session's, not the node's.
    /// * A refused login: a wrong password, or a database that does not exist.
    /// * A server at `max_connections`: it serves the connections it has.
    /// * A refused setting of this session or of its tenant.
    ///
    /// Still faults (return `true`): a backend read/write *error* (reset, EOF,
    /// broken pipe), and any connect-time failure.
    /// Classify a [`ProxyError`] into a typed [`crate::FailureClass`] without
    /// scanning error strings for typed variants (`Classified`, `Auth`,
    /// `Timeout`, `PoolExhausted`, `Io`, `Connection`).
    ///
    /// Note: unowned callers (`frames.rs`, `batch_insert.rs`, `cache_scope.rs`,
    /// `fastpath.rs`) still emit raw `ProxyError::Network("Backend ... timeout")`
    /// strings, so `ProxyError::Network` falls through to
    /// [`Self::legacy_classify_message`] to avoid false demotions until those
    /// modules adopt `ProxyError::timeout_wait` / `ProxyError::client_error`.
    pub(super) fn classify_proxy_error(err: &ProxyError) -> crate::FailureClass {
        use crate::FailureClass;
        match err {
            ProxyError::Classified { class, .. } => *class,
            ProxyError::Auth(_) => FailureClass::LoginRefused,
            ProxyError::Timeout(_) => FailureClass::TimeoutOrWait,
            ProxyError::PoolExhausted(msg) => {
                if msg.contains(super::auth::FULL_SERVER_MARKER) {
                    FailureClass::ServerFull
                } else {
                    FailureClass::ProxyCapRefused
                }
            }
            ProxyError::Io(_) | ProxyError::Connection(_) => FailureClass::NodeFault,
            ProxyError::Network(msg) => Self::legacy_classify_message(msg),
            ProxyError::Protocol(msg) if msg.contains(super::tr::REPLAY_REFUSED_MARKER) => {
                FailureClass::ReplayStatementRefused
            }
            _ => FailureClass::NodeFault,
        }
    }

    /// Legacy string-based classifier retained solely for unowned callers
    /// that still pass `&str` into `is_backend_fault` / `note_backend_failure`
    /// / `record_backend_failure`, and for raw `ProxyError::Network` messages
    /// emitted outside the core server modules.
    fn legacy_classify_message(err: &str) -> crate::FailureClass {
        use crate::FailureClass;
        const WAITS: [&str; 6] = [
            "Backend read timeout",
            "Backend write timeout",
            "Backend response timeout",
            "replay drain read timeout",
            "replay write timeout",
            "recovery deadline exceeded",
        ];
        if err.contains("Client") {
            FailureClass::ClientError
        } else if WAITS.iter().any(|wait| err.contains(wait)) {
            FailureClass::TimeoutOrWait
        } else if err.contains(crate::node_slots::REFUSAL_MARKER) {
            FailureClass::ProxyCapRefused
        } else if super::auth::login_was_answered(err) {
            FailureClass::LoginRefused
        } else if err.contains(super::auth::FULL_SERVER_MARKER) {
            FailureClass::ServerFull
        } else if err.contains(super::tr::REPLAY_REFUSED_MARKER) {
            FailureClass::ReplayStatementRefused
        } else {
            FailureClass::NodeFault
        }
    }

    #[cfg(test)]
    pub(super) fn is_backend_fault(err: &str) -> bool {
        Self::legacy_classify_message(err).is_node_fault()
    }

    /// Demote `addr` in-band only when `class` is [`crate::FailureClass::NodeFault`].
    /// Client errors, slow-query/wait timeouts, proxy caps, refused logins,
    /// full-server refusals, rejected replay statements, and session-config
    /// refusals never mark a healthy node unhealthy.
    pub(super) fn note_backend_failure_class(
        state: &Arc<ServerState>,
        addr: &str,
        class: crate::FailureClass,
        detail: &str,
    ) {
        if !class.is_node_fault() {
            return;
        }
        // Serialize the read-modify-write of the shared health snapshot. ArcSwap
        // makes only the final pointer swap atomic; without this lock two
        // concurrent writers — in-band demotions for different nodes, or an
        // in-band demotion racing the periodic checker's full-map rebuild — can
        // each load the same snapshot and clobber the other's update (a lost
        // update that resurrects a demoted node, or evicts a recovered one,
        // until the next probe). The lock serializes writers only; every routing
        // read stays lock-free on the ArcSwap.
        let _writers = state.health_write.lock();
        let snapshot = state.health.load_full();
        // Only act (and pay the clone) when the node is currently marked
        // healthy — avoids churning the snapshot on an already-down node.
        if snapshot.get(addr).map(|h| h.healthy).unwrap_or(false) {
            let mut next = (*snapshot).clone();
            if let Some(nh) = next.get_mut(addr) {
                nh.healthy = false;
                nh.failure_count = nh.failure_count.saturating_add(1);
                nh.last_error = Some(format!("in-band failure: {}", detail));
                tracing::warn!(
                    node = %addr,
                    class = class.label(),
                    error = %detail,
                    "in-band failure — node marked unhealthy for fast failover"
                );
            }
            state.health.store(Arc::new(next));
            Self::publish_routing(state);
        }
    }

    /// Errors that do not demote a backend are filtered via `legacy_classify_message`:
    /// a client disconnecting mid-query, or one merely-slow query, must never
    /// take a healthy backend out of rotation for every session.
    #[cfg(test)]
    pub(super) fn note_backend_failure(state: &Arc<ServerState>, addr: &str, err: &str) {
        Self::note_backend_failure_class(state, addr, Self::legacy_classify_message(err), err);
    }

    /// Record a typed backend forward failure: demote the node's health in-band
    /// AND (when the feature is on) trip its circuit breaker — both keyed off
    /// the same [`crate::FailureClass`] so they can never drift apart.
    pub(super) fn record_backend_failure_class(
        state: &Arc<ServerState>,
        node: &str,
        class: crate::FailureClass,
        detail: &str,
    ) {
        Self::note_backend_failure_class(state, node, class, detail);
        #[cfg(feature = "circuit-breaker")]
        if class.is_node_fault() {
            Self::circuit_record(state, node, false, detail);
        }
    }

    /// Record a backend forward failure from a raw string (compat wrapper for
    /// unowned callers).
    pub(super) fn record_backend_failure(state: &Arc<ServerState>, node: &str, err: &str) {
        let class = Self::legacy_classify_message(err);
        Self::record_backend_failure_class(state, node, class, err);
    }

    /// True when `node`'s circuit would turn a request away now, so reads
    /// prefer other nodes: open and still in its cooldown, or half-open with
    /// every probe slot taken. An open circuit whose cooldown has passed
    /// admits a probe ([`Self::circuit_admit`]).
    #[cfg(feature = "circuit-breaker")]
    pub(super) fn circuit_is_open(state: &Arc<ServerState>, node: &str) -> bool {
        state
            .circuit_breaker
            .as_ref()
            .map(|cb| !cb.get_breaker(node).admits_now())
            .unwrap_or(false)
    }

    /// Record a forward to `node` that the backend answered: a success,
    /// unless its response carried an `ErrorResponse` whose SQLSTATE the
    /// node trips on (`[circuit_breaker] trip_on_sqlstates`).
    #[cfg(feature = "circuit-breaker")]
    pub(super) fn circuit_record_response(
        state: &Arc<ServerState>,
        node: &str,
        note: &ResponseNote,
    ) {
        let Some(cb) = state.circuit_breaker.as_ref() else {
            return;
        };
        let breaker = cb.get_breaker(node);
        match note.error {
            Some(code)
                if <[u8; 5]>::try_from(code.as_str().as_bytes())
                    .is_ok_and(crate::protocol::is_shard_sqlstate) =>
            {
                breaker.record_success();
            }
            Some(code) if cb.trips_on_sqlstates() && breaker.trips_on(code.as_str()) => {
                breaker.record_failure(&format!("backend error SQLSTATE {}", code.as_str()));
            }
            _ => breaker.record_success(),
        }
    }

    /// Whether this forward's response is noted ([`ResponseNote`]):
    /// analytics is on, or some node trips on SQLSTATEs.
    #[cfg(any(feature = "query-analytics", feature = "circuit-breaker"))]
    pub(super) fn notes_responses(state: &ServerState) -> bool {
        #[cfg(feature = "query-analytics")]
        if state.analytics.is_some() {
            return true;
        }
        #[cfg(feature = "circuit-breaker")]
        if state
            .circuit_breaker
            .as_ref()
            .is_some_and(|cb| cb.trips_on_sqlstates())
        {
            return true;
        }
        let _ = state;
        false
    }

    /// Start noting a forward's response: forget what was noted outside a
    /// forward (a COPY drain, Flush output relayed between requests).
    #[cfg(any(feature = "query-analytics", feature = "circuit-breaker"))]
    pub(super) fn response_note_start(session: &ClientSession) {
        session
            .response_error_code
            .store(0, std::sync::atomic::Ordering::Relaxed);
        #[cfg(feature = "query-analytics")]
        session
            .response_rows
            .store(0, std::sync::atomic::Ordering::Relaxed);
    }

    /// What was noted since [`Self::response_note_start`], cleared.
    #[cfg(any(feature = "query-analytics", feature = "circuit-breaker"))]
    pub(super) fn response_note_take(session: &ClientSession) -> ResponseNote {
        let packed = session
            .response_error_code
            .swap(0, std::sync::atomic::Ordering::Relaxed);
        let error = (packed != 0).then(|| {
            let b = packed.to_be_bytes();
            ErrorCode([b[3], b[4], b[5], b[6], b[7]])
        });
        ResponseNote {
            error,
            #[cfg(feature = "query-analytics")]
            rows: session
                .response_rows
                .swap(0, std::sync::atomic::Ordering::Relaxed),
        }
    }

    /// Tally a distributed shard-routing `ErrorResponse` (`HD001`/`HD002`/`HD003`)
    /// frame without counting it as a node failure or circuit-breaker fault.
    pub(super) fn note_shard_routing_error(policy: &SessionPolicyCounters, frame: &[u8]) {
        if crate::protocol::parse_shard_error_frame(frame).is_some() {
            policy.shard_routing_errors.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// Note the SQLSTATE of a relayed `ErrorResponse` frame (header
    /// included): the first of a forward's response is kept.
    #[cfg(any(feature = "query-analytics", feature = "circuit-breaker"))]
    pub(super) fn note_error_frame(session: &ClientSession, frame: &[u8]) {
        let mut code = *b"?????";
        let mut fields = frame.get(5..).unwrap_or(&[]);
        while let Some((&kind, rest)) = fields.split_first() {
            if kind == 0 {
                break;
            }
            let end = memchr::memchr(0, rest).unwrap_or(rest.len());
            if kind == b'C' && end == 5 && rest[..5].iter().all(u8::is_ascii_alphanumeric) {
                code.copy_from_slice(&rest[..5]);
                break;
            }
            fields = rest.get(end + 1..).unwrap_or(&[]);
        }
        let mut packed = [0u8; 8];
        packed[3..].copy_from_slice(&code);
        let packed = u64::from_be_bytes(packed) | NOTED_ERROR;
        let _ = session.response_error_code.compare_exchange(
            0,
            packed,
            std::sync::atomic::Ordering::Relaxed,
            std::sync::atomic::Ordering::Relaxed,
        );
    }

    /// The rows a `CommandComplete` frame (header included) reports: the
    /// number ending its tag (`SELECT 5`, `INSERT 0 3`, `UPDATE 2`, `COPY
    /// 7`), 0 for a tag without one (`CREATE TABLE`). No allocation.
    #[cfg(feature = "query-analytics")]
    pub(super) fn command_complete_rows(frame: &[u8]) -> u64 {
        let tag = frame.get(5..).unwrap_or(&[]);
        let tag = &tag[..memchr::memchr(0, tag).unwrap_or(tag.len())];
        let digits = tag.iter().rev().take_while(|b| b.is_ascii_digit()).count();
        if digits == 0 || digits == tag.len() || tag[tag.len() - digits - 1] != b' ' {
            return 0;
        }
        tag[tag.len() - digits..].iter().fold(0u64, |n, d| {
            n.saturating_mul(10).saturating_add(u64::from(d - b'0'))
        })
    }

    /// Record the outcome of a forward to `node` on its circuit breaker.
    #[cfg(feature = "circuit-breaker")]
    pub(super) fn circuit_record(state: &Arc<ServerState>, node: &str, success: bool, err: &str) {
        if let Some(cb) = state.circuit_breaker.as_ref() {
            let breaker = cb.get_breaker(node);
            if success {
                breaker.record_success();
            } else {
                breaker.record_failure(err);
            }
        }
    }

    /// Admit a request to `node` through its circuit breaker. `Ok(None)`:
    /// closed. `Ok(Some(permit))`: the circuit is half-open (its cooldown
    /// passed) and this request is one of its probes; hold the permit until
    /// the request is done, its outcome recorded as usual
    /// ([`Self::circuit_record`]). `Err`: the fast-fail `ErrorResponse`
    /// (without a trailing `ReadyForQuery`, which the caller appends): open,
    /// or every probe slot taken.
    #[cfg(feature = "circuit-breaker")]
    pub(super) fn circuit_admit(
        state: &Arc<ServerState>,
        node: &str,
    ) -> std::result::Result<Option<crate::circuit_breaker::ProbePermit>, Vec<u8>> {
        let Some(cb) = state.circuit_breaker.as_ref() else {
            return Ok(None);
        };
        match cb.get_breaker(node).admit() {
            crate::circuit_breaker::Admission::Allowed => Ok(None),
            crate::circuit_breaker::Admission::Probe(permit) => {
                tracing::info!(node = %node, "circuit half-open — probing the node");
                Ok(Some(permit))
            }
            crate::circuit_breaker::Admission::Rejected { .. } => {
                tracing::info!(node = %node, "circuit open — fast-failing");
                Err(Self::create_error_response(
                    "08006",
                    &format!("circuit open for node {node}: backend temporarily unavailable"),
                ))
            }
        }
    }

    /// Read-your-writes decision: should reads be pinned to the primary given
    /// the session's last write and the configured window? Pure for testing.
    #[cfg(feature = "lag-routing")]
    pub(super) fn ryw_pins_primary(last_write: Option<std::time::Instant>, window_ms: u64) -> bool {
        window_ms > 0
            && last_write
                .map(|t| t.elapsed() < Duration::from_millis(window_ms))
                .unwrap_or(false)
    }

    /// Lag-exclusion decision: should a standby be dropped from read routing
    /// given its measured lag and the configured ceiling? `max=0` disables
    /// exclusion; unknown lag (None) never excludes. Pure for testing.
    #[cfg(feature = "lag-routing")]
    pub(super) fn lag_excludes_standby(
        lag_bytes: Option<u64>,
        max_lag_bytes: u64,
        require_known: bool,
    ) -> bool {
        match lag_bytes {
            Some(lag) => max_lag_bytes > 0 && lag > max_lag_bytes,
            // Unknown lag is allowed by default (historical behaviour); a
            // strict policy refuses it rather than treating `None` as fresh
            // (H-04).
            None => require_known,
        }
    }

    /// Pure predicate: is `sql` a plain, deterministic, SINGLE-statement
    /// SELECT safe to cache? (Not WITH/locking/volatile/multi-statement/
    /// SELECT INTO.) Uses the built-in volatile list
    /// ([`crate::sql_text::VolatileScan::builtin`]); a result cache that
    /// configures `[cache] extra_volatile_functions` calls
    /// [`Self::is_cacheable_read_sql_with`] with its own scan. Transaction
    /// state is checked separately. Shared by the query-cache and edge-cache
    /// read gates.
    #[cfg(all(test, any(feature = "query-cache", feature = "edge-proxy")))]
    pub(super) fn is_cacheable_read_sql(sql: &str) -> bool {
        Self::is_cacheable_read_sql_with(sql, crate::sql_text::VolatileScan::builtin())
    }

    /// [`Self::is_cacheable_read_sql`] against an explicit `volatile` scan
    /// (the built-in list plus `[cache] extra_volatile_functions`). Shared by
    /// every result cache: the query cache, the edge cache and the MCP tool
    /// cache.
    #[cfg(any(feature = "query-cache", feature = "edge-proxy"))]
    pub(crate) fn is_cacheable_read_sql_with(
        sql: &str,
        volatile: &crate::sql_text::VolatileScan,
    ) -> bool {
        use crate::protocol::starts_with_ci;
        let t = sql.trim_start();
        if !starts_with_ci(t, "SELECT") {
            return false;
        }
        // Multi-statement simple-query strings (`SELECT ...; UPDATE ...`)
        // must never be cached: replaying the capture would fabricate the
        // trailing statements' results while executing nothing. One
        // trailing `;` is fine; a `;` inside a string literal only costs
        // cacheability — safe.
        let core = t.trim_end();
        let core = core.strip_suffix(';').map(str::trim_end).unwrap_or(core);
        if core.contains(';') {
            return false;
        }
        // `SELECT ... INTO t` CREATES a table (CREATE TABLE AS synonym);
        // replaying it from cache would silently skip the DDL. Word-boundary
        // match, so newline/tab-delimited INTO is caught while a column
        // named `into_x` is not (a literal containing the word merely skips
        // caching).
        if Self::contains_word_ci(core, "into") {
            return false;
        }
        // Row-locking clauses, non-deterministic reads (clock, random,
        // sequences, transaction ids, per-connection values) and side-effecting
        // calls (`set_config` emits ParameterStatus and mutates GUCs; replaying
        // it would suppress the side effect) are all one ASCII-case-insensitive
        // Aho-Corasick pass inside `volatile`. Allocation-free.
        !volatile.refuses(t)
    }

    /// Start a per-tenant statement latency timer when `[multi_tenancy]
    /// latency_histogram = true`; `None` (zero `Instant::now()` overhead) when
    /// disabled (`SUP-115`).
    #[inline]
    pub(super) fn tenant_latency_start(state: &ServerState) -> Option<std::time::Instant> {
        state
            .tenant_latency
            .as_ref()
            .map(|_| std::time::Instant::now())
    }

    /// Record elapsed statement latency against the session's tenant histogram
    /// (`SUP-115`). No-op when `started` is `None`.
    #[inline]
    pub(super) fn tenant_latency_record(
        state: &ServerState,
        session: &ClientSession,
        started: Option<std::time::Instant>,
    ) {
        let (Some(hist), Some(started)) = (state.tenant_latency.as_ref(), started) else {
            return;
        };
        let tenant = session
            .tenant
            .get()
            .map(|plan| plan.id())
            .unwrap_or(crate::metrics_hist::UNKNOWN_TENANT_LABEL);
        hist.record(tenant, started.elapsed());
    }

    /// Resolve the session's live per-tenant result-cache tier (`SUP-113`).
    #[inline]
    #[cfg(any(feature = "query-cache", feature = "edge-proxy"))]
    pub(super) fn tenant_cache_tier(
        session: &ClientSession,
        state: &ServerState,
    ) -> crate::config::TenantCacheTier {
        let tenant = session.tenant.get().map(|plan| plan.id());
        state.tenant_controls.effective_tier(tenant)
    }

    /// Apply the session's live per-tenant cache tier onto a query-cache
    /// context (`SUP-113`). Returns `false` if caching is disabled for this
    /// tenant; clears `connection_id` under `SharedOnly` so connection-local L1
    /// is bypassed.
    #[cfg(feature = "query-cache")]
    pub(super) fn apply_tenant_cache_tier(
        session: &ClientSession,
        state: &ServerState,
        ctx: &mut crate::cache::CacheContext,
    ) -> bool {
        match Self::tenant_cache_tier(session, state) {
            crate::config::TenantCacheTier::Disabled => false,
            crate::config::TenantCacheTier::SharedOnly => {
                ctx.connection_id = None;
                true
            }
            crate::config::TenantCacheTier::All | crate::config::TenantCacheTier::L1Only => true,
        }
    }

    /// Whether a result cache would look up a cacheable read of `session`
    /// outside an explicit transaction: the query cache runs, or the edge
    /// cache is on and the session is still eligible for it. The relay's
    /// refusal scans ([`Self::cache_refuses`]) and their counters run only
    /// then.
    #[cfg(any(feature = "query-cache", feature = "edge-proxy"))]
    pub(super) fn result_cache_consulted(
        session: &ClientSession,
        state: &ServerState,
        config: &ProxyConfig,
    ) -> bool {
        let tier = Self::tenant_cache_tier(session, state);
        if tier == crate::config::TenantCacheTier::Disabled {
            return false;
        }
        #[cfg(feature = "query-cache")]
        let query_cache = state.query_cache.is_some();
        #[cfg(not(feature = "query-cache"))]
        let query_cache = {
            let _ = state;
            false
        };
        #[cfg(feature = "edge-proxy")]
        let edge = tier != crate::config::TenantCacheTier::L1Only
            && config.edge.enabled
            && !session
                .edge_ineligible
                .load(std::sync::atomic::Ordering::Relaxed);
        #[cfg(not(feature = "edge-proxy"))]
        let edge = {
            let _ = (session, config);
            false
        };
        query_cache || edge
    }

    /// Whether a result cache may use a backend execution-scope proof for `session`
    /// outside an explicit transaction: the query cache runs, or the edge
    /// cache is on and the session is still eligible for it. The relay's
    /// refusal scans ([`Self::cache_refuses`]) and their counters run only
    /// then.
    #[cfg(any(feature = "query-cache", feature = "edge-proxy"))]
    pub(super) fn cache_scope_eligible(
        session: &ClientSession,
        state: &ServerState,
        config: &ProxyConfig,
    ) -> bool {
        let tier = Self::tenant_cache_tier(session, state);
        if tier == crate::config::TenantCacheTier::Disabled {
            return false;
        }
        #[cfg(feature = "query-cache")]
        let query_cache = state.query_cache.is_some()
            && !session
                .cache_ineligible
                .load(std::sync::atomic::Ordering::Relaxed);
        #[cfg(not(feature = "query-cache"))]
        let query_cache = {
            let _ = state;
            false
        };
        #[cfg(feature = "edge-proxy")]
        let edge = tier != crate::config::TenantCacheTier::L1Only
            && config.edge.enabled
            && !session
                .edge_ineligible
                .load(std::sync::atomic::Ordering::Relaxed);
        #[cfg(not(feature = "edge-proxy"))]
        let edge = {
            let _ = (session, config);
            false
        };
        query_cache || edge
    }

    /// Whether neither result cache may look up, capture or store the
    /// cacheable read `sql` (the forwarded text), in any tier (L1, L2, L3,
    /// `[edge]`), counting why: it names a system catalog relation
    /// (`sql_text::names_system_catalog`: session-dependent, changed by DDL
    /// no write announces, answered by raw-text matching on HeliosDB-Nano), a
    /// comment of it holds a time-travel clause (the keys leave comments
    /// out, HeliosDB-Nano and HeliosDB-Lite read it), its text is
    /// backend-ambiguous (PostgreSQL and HeliosDB-Nano/Lite may read
    /// different statements: `sql_text::uncacheable_text`), or it names a
    /// table of `[cache] exclude_tables`. The caller runs it only for a read
    /// a cache would look up.
    #[cfg(any(feature = "query-cache", feature = "edge-proxy"))]
    pub(super) fn cache_refuses(state: &ServerState, sql: &str) -> bool {
        match crate::sql_text::cache_refusal(sql, state.table_exclusions.as_deref()) {
            None => false,
            Some(refusal) => {
                Self::count_cache_refusal(state, refusal);
                true
            }
        }
    }

    /// Count one read the result cache refused for `refusal`.
    #[cfg(any(feature = "query-cache", feature = "edge-proxy"))]
    pub(super) fn count_cache_refusal(state: &ServerState, refusal: crate::sql_text::CacheRefusal) {
        use crate::sql_text::CacheRefusal;
        let counter = match refusal {
            CacheRefusal::SystemCatalog => &state.metrics.cache_catalog_skipped,
            CacheRefusal::TimeTravelComment => &state.metrics.cache_time_travel_skipped,
            CacheRefusal::AmbiguousText => &state.metrics.cache_ambiguous_skipped,
            CacheRefusal::ExcludedTable => &state.metrics.cache_excluded,
        };
        counter.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }

    /// Unknown functions, writes (including triggers), and context-control
    /// statements cannot preserve a shared result cache's execution identity.
    /// Do not trust the separate operator-extended replay allowlist here.
    #[cfg(any(feature = "query-cache", feature = "edge-proxy"))]
    pub(super) fn cache_context_may_change(sql: &str) -> bool {
        // A name such as abs/count does not prove which catalog function or
        // overload the backend resolved. Until that identity is verified,
        // function-call-shaped reads (and EXPLAIN) must execute natively and
        // make the session ineligible for later cached results too.
        static POLICY: std::sync::LazyLock<TrReadPolicy> =
            std::sync::LazyLock::new(TrReadPolicy::default);
        let core = crate::protocol::skip_leading_comments(sql);
        Self::tr_routing_classify(core, &POLICY) != StmtKind::Read
            || !Self::tr_read_eligible(core, &POLICY)
    }

    #[cfg(any(feature = "query-cache", feature = "edge-proxy"))]
    pub(crate) fn startup_namespace_from_vars<'a>(
        vars: impl IntoIterator<Item = (&'a str, &'a str)>,
    ) -> [u8; 32] {
        use sha2::{Digest, Sha256};
        let mut sorted: Vec<(&'a str, &'a str)> = vars.into_iter().collect();
        if sorted.is_empty() {
            return [0; 32];
        }
        sorted.sort_unstable_by(|a, b| a.0.cmp(b.0));
        let mut hash = Sha256::new();
        hash.update(b"helios-query-cache-startup-v1");
        for (key, value) in sorted {
            for part in [key, value] {
                hash.update((part.len() as u64).to_be_bytes());
                hash.update(part.as_bytes());
            }
        }
        hash.finalize().into()
    }

    #[cfg(any(feature = "query-cache", feature = "edge-proxy"))]
    pub(super) async fn cache_startup_namespace(session: &ClientSession) -> &[u8; 32] {
        if let Some(namespace) = session.cache_startup_namespace.get() {
            return namespace;
        }
        let vars = session.variables.read().await;
        let digest =
            Self::startup_namespace_from_vars(vars.iter().map(|(k, v)| (k.as_str(), v.as_str())));
        session.cache_startup_namespace.get_or_init(|| digest)
    }

    /// L1 uses raw SQL within a client connection; retire it before changing
    /// the effective backend namespace (a route, lease or settings change).
    #[cfg(feature = "query-cache")]
    pub(super) fn cache_use_namespace(
        session: &ClientSession,
        cache: &crate::cache::QueryCache,
        namespace: [u8; 32],
    ) {
        let mut previous = session
            .cache_effective_namespace
            .lock()
            .expect("cache namespace mutex poisoned");
        if previous.is_some_and(|old| old != namespace) {
            cache.remove_l1_cache(session.id.as_u64_pair().0);
        }
        *previous = Some(namespace);
    }

    /// Decide whether a read query is safe to serve from / store in the cache,
    /// and build its `CacheContext`. Returns `None` for anything not a plain,
    /// deterministic, non-transactional SELECT.
    ///
    /// `is_cacheable_read` is `StmtFacts::is_cacheable_read` for the statement
    /// (i.e. `is_cacheable_read_sql`, already computed once for this message).
    #[cfg(feature = "query-cache")]
    pub(super) async fn cacheable_read_ctx(
        session: &Arc<ClientSession>,
        is_cacheable_read: bool,
    ) -> Option<crate::cache::CacheContext> {
        if !is_cacheable_read
            || session
                .cache_ineligible
                .load(std::sync::atomic::Ordering::Relaxed)
        {
            return None;
        }
        // Never cache mid-transaction (visibility would be wrong).
        if session
            .in_transaction
            .load(std::sync::atomic::Ordering::Relaxed)
        {
            return None;
        }
        let (user, database) = {
            let vars = session.variables.read().await;
            (
                vars.get("user").cloned(),
                vars.get("database")
                    .cloned()
                    .unwrap_or_else(|| "default".to_string()),
            )
        };
        Some(crate::cache::CacheContext {
            database,
            user,
            branch: None,
            connection_id: Some(session.id.as_u64_pair().0),
        })
    }

    /// What `[multi_tenancy]` row isolation does to one statement of
    /// `session`, on either protocol: the session's tenant is resolved and
    /// its row filter injected, or the statement is refused (a shape the
    /// filter cannot cover; a tenant table named by a session with no
    /// identified tenant under `unknown_tenant = "refuse"`).
    #[cfg(feature = "multi-tenancy")]
    pub(super) fn tenant_statement_sync(
        tm: &crate::multi_tenancy::TenantManager,
        sql: &str,
        session: &Arc<ClientSession>,
    ) -> TenantStatement {
        // The tenant pinned at admission (W07): the session's startup
        // parameters may have been rewritten for its isolation since.
        let tenant = session
            .tenant
            .get()
            .map(|plan| crate::multi_tenancy::TenantId::new(plan.id()));
        if let Some(plan) = session.tenant.get() {
            if plan.locks_search_path()
                && Self::changes_search_path(sql, plan.reset_leaves_schema())
            {
                return TenantStatement::Refused(SEARCH_PATH_LOCKED.into());
            }
        }
        match tenant {
            Some(tenant) => {
                let res = tm.transform_query(sql, &tenant);
                if let Some(reason) = res.refusal {
                    // Never forwarded: a shape the rewrite cannot filter.
                    TenantStatement::Refused(reason.into())
                } else if res.transformed {
                    tracing::debug!(target: "helios::tenant", tenant = %tenant.0, "tenant filter injected");
                    TenantStatement::Filtered(res.query)
                } else {
                    TenantStatement::Unchanged
                }
            }
            // No tenant to filter by: `unknown_tenant = "refuse"` stops a
            // statement on a tenant table here.
            None if tm.refuses_unknown_tenant_query(sql) => {
                TenantStatement::Refused(UNIDENTIFIED_TENANT_REFUSAL.into())
            }
            None => TenantStatement::Unchanged,
        }
    }

    /// Whether `sql` (any of its statements) changes the session's
    /// `search_path`: `SET [SESSION | LOCAL] search_path`, `SET SCHEMA`, a
    /// `set_config` call naming `search_path`, and, when `resets` (the
    /// schema was `SET` on the connection, `schema_apply =
    /// "set_on_acquire"`), `RESET search_path`, `RESET ALL` and `DISCARD
    /// ALL`, which return it to the backend's default. A text that cannot
    /// be split is read as changing it if it names `search_path` at all.
    #[cfg(feature = "multi-tenancy")]
    pub(super) fn changes_search_path(sql: &str, resets: bool) -> bool {
        if !crate::protocol::contains_ci(sql, "search_path")
            && !crate::protocol::contains_ci(sql, "schema")
            && !(resets
                && (crate::protocol::contains_ci(sql, "reset")
                    || crate::protocol::contains_ci(sql, "discard")))
        {
            return false;
        }
        let statements = match crate::replay_sql::split_statements(sql) {
            Ok(statements) => statements,
            Err(_) => return crate::protocol::contains_ci(sql, "search_path"),
        };
        statements.into_iter().any(|statement| {
            let mut words: Vec<(String, bool)> = Vec::with_capacity(4);
            let _ = crate::replay_sql::words(statement, |w| {
                let text = if w.quoted {
                    w.text.trim_matches('"').to_string()
                } else {
                    w.text.to_ascii_lowercase()
                };
                words.push((text, w.quoted));
                words.len() < 4
            });
            let word = |i: usize| words.get(i).map(|(w, _)| w.as_str());
            let set_target = match (word(0), word(1)) {
                (Some("set"), Some("session" | "local")) => word(2),
                (Some("set"), _) => word(1),
                _ => None,
            };
            if matches!(set_target, Some("search_path" | "schema")) {
                return true;
            }
            if resets {
                match (word(0), word(1)) {
                    (Some("reset"), Some("search_path" | "all"))
                    | (Some("discard"), Some("all")) => return true,
                    _ => {}
                }
            }
            // `set_config('search_path', ...)`: a call of it in a statement
            // that names the setting.
            crate::protocol::contains_ci(statement, "search_path")
                && !crate::replay_sql::all_calls_satisfy(statement, |w| {
                    !w.text.eq_ignore_ascii_case("set_config")
                })
                .unwrap_or(false)
        })
    }

    // ---- TR-07 recovery-journal capture hooks --------------------------
}
