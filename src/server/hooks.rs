use super::*;

#[cfg(feature = "wasm-plugins")]
pub(super) const VECTOR_NODE_ATTRIBUTE: &str = "helios.vector_node";

impl ProxyServer {
    /// Run the pre-query and rewrite plugin hooks on a client message.
    ///
    /// When the `wasm-plugins` feature is off, or no loaded plugin has one of
    /// these hooks, the message is returned untouched with
    /// `PreQueryAction::Forward`.
    ///
    /// Only simple-query (`MessageType::Query`) messages are inspected:
    /// `ext_hooks` runs the hooks of the extended protocol.
    pub(super) fn apply_pre_query_hook(
        msg: Message,
        state: &Arc<ServerState>,
        session: &Arc<ClientSession>,
    ) -> (Message, PreQueryAction, bool) {
        #[cfg(feature = "wasm-plugins")]
        {
            let pm = match state.plugin_manager.as_ref() {
                Some(pm) => pm,
                None => return (msg, PreQueryAction::Forward, false),
            };

            if msg.msg_type != MessageType::Query {
                return (msg, PreQueryAction::Forward, false);
            }

            // Zero plugins registered for pre_query or rewrite — skip the
            // payload clone, SQL parse, and context construction entirely.
            if !pm.has_hook(HookType::PreQuery) && !pm.has_hook(HookType::Rewrite) {
                return (msg, PreQueryAction::Forward, false);
            }

            let query_msg = match QueryMessage::parse(msg.payload.clone()) {
                Ok(q) => q,
                Err(e) => {
                    return (
                        msg,
                        PreQueryAction::Block(format!(
                            "statement could not be parsed for plugin inspection: {e}"
                        )),
                        false,
                    );
                }
            };

            let mut ctx = Self::build_query_context(&query_msg.query, session, Some(state));
            let mut did_rewrite = false;

            if pm.has_hook(HookType::PreQuery) {
                match pm.execute_pre_query(&ctx) {
                    PreQueryResult::Continue => {}
                    PreQueryResult::Block(reason) => {
                        return (msg, PreQueryAction::Block(reason), false);
                    }
                    PreQueryResult::Rewrite(new_sql) => {
                        ctx.query = new_sql;
                        did_rewrite = true;
                    }
                    PreQueryResult::Cached(bytes) => {
                        return (msg, PreQueryAction::Cached(bytes), false);
                    }
                }
            }

            if pm.has_hook(HookType::Rewrite) {
                // It is told the tables of the statement it gets, not of the
                // one before the rewrite.
                if did_rewrite {
                    ctx = Self::build_query_context(&ctx.query, session, Some(state));
                }
                match pm.execute_rewrite(&ctx) {
                    PreQueryResult::Continue => {}
                    PreQueryResult::Block(reason) => {
                        return (msg, PreQueryAction::Block(reason), false);
                    }
                    PreQueryResult::Rewrite(new_sql) => {
                        ctx.query = new_sql;
                        did_rewrite = true;
                    }
                    PreQueryResult::Cached(bytes) => {
                        return (msg, PreQueryAction::Cached(bytes), false);
                    }
                }
            }

            if did_rewrite {
                let rewritten = QueryMessage { query: ctx.query }.encode();
                (rewritten, PreQueryAction::Forward, true)
            } else {
                (msg, PreQueryAction::Forward, false)
            }
        }
        #[cfg(not(feature = "wasm-plugins"))]
        {
            let _ = (state, session);
            (msg, PreQueryAction::Forward, false)
        }
    }

    /// Feed the anomaly detector a per-query observation. Cheap —
    /// only the SQL-injection scan and the novel-fingerprint check
    /// are non-trivial, both well under a microsecond on
    /// representative queries. Returns nothing; detections land in
    /// the detector's ring buffer and are surfaced via /api/anomalies.
    #[cfg(feature = "anomaly-detection")]
    pub(super) fn record_anomaly_observation(
        msg: &Message,
        state: &Arc<ServerState>,
        session: &Arc<ClientSession>,
    ) {
        if msg.msg_type != MessageType::Query || !state.anomaly_detector.is_enabled() {
            return;
        }
        // Borrow the SQL straight out of the payload — the message is
        // forwarded verbatim, so no deep copy of the frame is needed.
        if let Some(query) = crate::protocol::query_text(&msg.payload) {
            Self::record_anomaly_sql(query, state, session);
        }
    }

    /// Feed one SQL statement to the anomaly detector. Shared by the
    /// simple-query path and the extended-protocol `Parse` path so
    /// prepared-statement traffic is observed too.
    #[cfg(feature = "anomaly-detection")]
    pub(super) fn record_anomaly_sql(
        query: &str,
        state: &Arc<ServerState>,
        session: &Arc<ClientSession>,
    ) {
        if !state.anomaly_detector.is_enabled() {
            return;
        }
        const MAX_FP_SCRATCH_BYTES: usize = 16 * 1024;
        thread_local! {
            static FP_SCRATCH: std::cell::RefCell<String> =
                const { std::cell::RefCell::new(String::new()) };
        }
        let now = std::time::Instant::now();
        let events = FP_SCRATCH.with(|cell| {
            if let Ok(mut fp) = cell.try_borrow_mut() {
                anomaly_fingerprint_into(query, &mut fp);
                let evs = session.with_anomaly_tenant(|tenant| {
                    state
                        .anomaly_detector
                        .record_query_slices(tenant, fp.as_str(), query, now)
                });
                if fp.capacity() > MAX_FP_SCRATCH_BYTES {
                    *fp = String::new();
                }
                evs
            } else {
                let mut fp = String::with_capacity(query.len());
                anomaly_fingerprint_into(query, &mut fp);
                session.with_anomaly_tenant(|tenant| {
                    state
                        .anomaly_detector
                        .record_query_slices(tenant, fp.as_str(), query, now)
                })
            }
        });
        for ev in events {
            tracing::warn!(anomaly = ?ev.without_sql(), "anomaly detected");
        }
    }

    /// Answer a simple query from the pre-query plugin's decision: its Block
    /// (an error, then ReadyForQuery) or its cached result (never for a query
    /// that continues a cycle the backend holds open). `Ok(true)`: answered,
    /// it must not reach a backend.
    pub(super) async fn plugin_answered(
        action: &PreQueryAction,
        continues_cycle: bool,
        stream: &mut ClientStream,
        session: &Arc<ClientSession>,
        state: &Arc<ServerState>,
    ) -> Result<bool> {
        let status = session
            .last_rfq_status
            .load(std::sync::atomic::Ordering::Relaxed);
        match action {
            PreQueryAction::Forward => {
                let _ = (continues_cycle, stream, state, status);
                Ok(false)
            }
            #[cfg(feature = "wasm-plugins")]
            PreQueryAction::Block(reason) => {
                tracing::info!(reason = %reason, "pre-query plugin blocked query");
                Self::send_block_response(stream, reason, status, state).await?;
                Ok(true)
            }
            #[cfg(feature = "wasm-plugins")]
            PreQueryAction::Cached(_) if continues_cycle => Ok(false),
            #[cfg(feature = "wasm-plugins")]
            PreQueryAction::Cached(bytes) => {
                match Self::synthesise_cached_response(bytes, status) {
                    Ok(reply) => {
                        stream
                            .write_all(&reply)
                            .await
                            .map_err(|e| ProxyError::Network(format!("Write error: {}", e)))?;
                        state
                            .metrics
                            .bytes_sent
                            .fetch_add(reply.len() as u64, Ordering::Relaxed);
                        Ok(true)
                    }
                    Err(e) => {
                        tracing::warn!(error = %e, "failed to synthesise cached response; falling back to backend");
                        Ok(false)
                    }
                }
            }
        }
    }

    /// Send the client a `Block`-outcome response: an error frame plus
    /// `ReadyForQuery` so the client's state machine is ready for its next
    /// query. `status` is the backend's real transaction status (the last
    /// one relayed): the block never reached the backend, so a transaction
    /// open there stays open, and the client must not be told 'I'.
    #[cfg(feature = "wasm-plugins")]
    pub(super) async fn send_block_response(
        stream: &mut ClientStream,
        reason: &str,
        status: u8,
        state: &Arc<ServerState>,
    ) -> Result<()> {
        let err =
            Self::create_error_response("42000", &format!("Query blocked by plugin: {}", reason));
        stream
            .write_all(&err)
            .await
            .map_err(|e| ProxyError::Network(format!("Write error: {}", e)))?;
        let rfq = Self::create_ready_for_query(status);
        stream
            .write_all(&rfq)
            .await
            .map_err(|e| ProxyError::Network(format!("Write error: {}", e)))?;
        state
            .metrics
            .bytes_sent
            .fetch_add((err.len() + rfq.len()) as u64, Ordering::Relaxed);
        Ok(())
    }

    /// Build a `QueryContext` for a plugin hook call: `query` (verbatim),
    /// `normalized` (its fingerprint: literals replaced by `?`), `tables`
    /// (the relations it names, sorted, schema-qualified as written),
    /// `is_read_only` (from the SQL verb), and the session's `hook_context`
    /// ([`Self::plugin_session_context`]) with a request id of its own.
    #[cfg(feature = "wasm-plugins")]
    pub(super) fn build_query_context(
        query: &str,
        session: &Arc<ClientSession>,
        state: Option<&Arc<ServerState>>,
    ) -> QueryContext {
        let is_read_only = !Self::is_write_query(query);
        // The session's context (identity, database, branch, attributes)
        // with a request id of this call's own.
        let mut hook_context =
            session
                .plugin_context
                .get()
                .cloned()
                .unwrap_or_else(|| HookContext {
                    client_id: Some(session.id.to_string()),
                    ..HookContext::default()
                });
        hook_context.request_id = uuid::Uuid::new_v4().to_string();
        if let Some(node) = state.and_then(|state| Self::plugin_vector_node(session, state)) {
            hook_context
                .attributes
                .insert(VECTOR_NODE_ATTRIBUTE.to_string(), node);
        }
        let mut tables: Vec<String> =
            crate::sql_relations::table_names(&crate::sql_relations::RELATION_PATTERN, query)
                .map(|t| t.split_whitespace().collect::<String>())
                .collect();
        tables.sort();
        tables.dedup();
        QueryContext {
            query: query.to_string(),
            normalized: crate::sql_text::fingerprint(query).text,
            tables,
            is_read_only,
            hook_context,
        }
    }

    #[cfg(feature = "wasm-plugins")]
    pub(super) fn plugin_vector_node(
        session: &ClientSession,
        state: &Arc<ServerState>,
    ) -> Option<String> {
        let config = state.live_config.load();
        if !config
            .nodes
            .iter()
            .any(|n| n.has_tag(crate::config::VECTOR_TAG))
        {
            return None;
        }
        Self::session_tag_node(session, state, &config, RouteTag::Vector)
            .map(|n| n.name.clone().unwrap_or_else(|| n.address().to_string()))
    }

    /// What a session's plugin hook calls carry in `hook_context`, from its
    /// startup parameters (`params`), the identity an Authenticate plugin
    /// gave it, and its tenant (`[multi_tenancy] identify_by`):
    ///
    /// - `client_id` (the session id) and `identity` (the plugin identity's
    ///   username, else the startup `user`);
    /// - `database` and `branch` (`<database>@<branch>` split);
    /// - `attributes`: `client_ip`, `user`, `application_name`, `tenant_id`
    ///   (the configured tenant, else the plugin identity's), the identity
    ///   as `identity.user_id` / `identity.username` / `identity.roles`
    ///   (comma-separated) / `identity.tenant_id`, and every `helios.*`
    ///   setting of the session: a startup parameter, or `-c helios.x=y` /
    ///   `--helios.x=y` in `options`. `helios.agent_id` and
    ///   `helios.model_id` are also given as `agent_id` and `model_id`.
    #[cfg(feature = "wasm-plugins")]
    pub(super) fn plugin_session_context(
        params: &HashMap<String, String>,
        identity: Option<&crate::plugins::Identity>,
        tenant: Option<&str>,
        client_ip: &str,
        session_id: &str,
    ) -> HookContext {
        let mut attributes = HashMap::new();
        attributes.insert("client_ip".to_string(), client_ip.to_string());
        for key in ["user", "application_name"] {
            if let Some(value) = params.get(key) {
                attributes.insert(key.to_string(), value.clone());
            }
        }
        for (key, value) in params.iter().filter(|(k, _)| k.starts_with("helios.")) {
            attributes.insert(key.clone(), value.clone());
        }
        if let Some(options) = params.get("options") {
            for (key, value) in Self::options_settings(options) {
                if key.starts_with("helios.") {
                    attributes.insert(key, value);
                }
            }
        }
        for (prefixed, plain) in [
            ("helios.agent_id", "agent_id"),
            ("helios.model_id", "model_id"),
        ] {
            if let Some(value) = attributes.get(prefixed).cloned() {
                attributes.insert(plain.to_string(), value);
            }
        }
        if let Some(id) = identity {
            attributes.insert("identity.user_id".to_string(), id.user_id.clone());
            attributes.insert("identity.username".to_string(), id.username.clone());
            attributes.insert("identity.roles".to_string(), id.roles.join(","));
            if let Some(t) = &id.tenant_id {
                attributes.insert("identity.tenant_id".to_string(), t.clone());
            }
        }
        let tenant_id = tenant
            .map(str::to_string)
            .or_else(|| identity.and_then(|id| id.tenant_id.clone()));
        if let Some(t) = tenant_id {
            attributes.insert("tenant_id".to_string(), t);
        }
        let user = params.get("user").cloned();
        let database = params.get("database").cloned().or_else(|| user.clone());
        let (database, branch) = match database.as_deref() {
            Some(db) => {
                let (base, branch) = crate::database_name::split_branch(db);
                (Some(base.to_string()), branch.map(str::to_string))
            }
            None => (None, None),
        };
        HookContext {
            request_id: String::new(),
            client_id: Some(session_id.to_string()),
            identity: identity
                .map(|id| id.username.clone())
                .filter(|name| !name.is_empty())
                .or(user),
            database,
            branch,
            attributes,
        }
    }

    /// The `name=value` settings of a startup `options` string, as
    /// PostgreSQL reads it: words separated by unescaped whitespace (a
    /// backslash escapes the next character), each `-c name=value`,
    /// `-cname=value` or `--name=value`.
    #[cfg(feature = "wasm-plugins")]
    pub(super) fn options_settings(options: &str) -> Vec<(String, String)> {
        let mut words = Vec::new();
        let mut word = String::new();
        let mut chars = options.chars();
        while let Some(c) = chars.next() {
            match c {
                '\\' => {
                    if let Some(next) = chars.next() {
                        word.push(next);
                    }
                }
                c if c.is_whitespace() => {
                    if !word.is_empty() {
                        words.push(std::mem::take(&mut word));
                    }
                }
                c => word.push(c),
            }
        }
        if !word.is_empty() {
            words.push(word);
        }
        let mut settings = Vec::new();
        let mut iter = words.into_iter();
        while let Some(w) = iter.next() {
            let setting = if w == "-c" {
                iter.next()
            } else if let Some(rest) = w.strip_prefix("--") {
                Some(rest.to_string())
            } else {
                w.strip_prefix("-c").map(str::to_string)
            };
            if let Some((name, value)) = setting.as_deref().and_then(|s| s.split_once('=')) {
                settings.push((name.to_string(), value.to_string()));
            }
        }
        settings
    }

    /// Run the Authenticate plugin hook at startup. Called from
    /// `connect_and_authenticate` before any backend connection.
    ///
    /// Behaviour by `AuthResult`:
    /// * `Defer` — no plugin opinion; proceed with the default
    ///   PostgreSQL auth flow unchanged.
    /// * `Success(identity)` — store the identity on the session so
    ///   downstream plugins (masking, residency) can gate on roles /
    ///   tenant_id / claims. PostgreSQL backend auth still runs
    ///   normally afterwards (the plugin does not replace PG auth in
    ///   this iteration; that's a follow-up).
    /// * `Denied(reason)` — surfaces as `ProxyError::Auth`, which the
    ///   caller already handles by writing an ErrorResponse to the
    ///   client and closing the connection.
    ///
    /// The `AuthRequest` populated here carries username, database,
    /// and client IP from the PostgreSQL startup parameters. Password
    /// is deliberately `None` — PG protocol sends the password in
    /// response to the backend's challenge, not at startup, so
    /// password-aware plugin auth is a separate future task.
    pub(super) async fn apply_authenticate_hook(
        _params: &HashMap<String, String>,
        _verified_user: Option<&str>,
        _session: &Arc<ClientSession>,
        _state: &Arc<ServerState>,
    ) -> Result<()> {
        #[cfg(feature = "wasm-plugins")]
        {
            let pm = match _state.plugin_manager.as_ref() {
                Some(pm) => pm,
                None => return Ok(()),
            };

            let username = _verified_user
                .map(str::to_owned)
                .or_else(|| _params.get("user").cloned());
            let request = PluginAuthRequest {
                headers: HashMap::new(),
                username,
                password: None,
                client_ip: _session.client_addr.ip().to_string(),
                database: _params.get("database").cloned(),
            };

            match pm.execute_authenticate(&request) {
                AuthResult::Defer => Ok(()),
                AuthResult::Success(identity) => {
                    tracing::debug!(
                        user = %identity.username,
                        roles = ?identity.roles,
                        "plugin authenticated user"
                    );
                    *_session.plugin_identity.write().await = Some(identity);
                    Ok(())
                }
                AuthResult::Denied(reason) => {
                    tracing::info!(
                        reason = %reason,
                        client = %_session.client_addr,
                        user = ?_params.get("user"),
                        "plugin denied authentication"
                    );
                    Err(ProxyError::Auth(format!(
                        "authentication denied by plugin: {}",
                        reason
                    )))
                }
            }
        }
        #[cfg(not(feature = "wasm-plugins"))]
        {
            Ok(())
        }
    }

    /// Run the Route plugin hook on a message. Only simple-query messages
    /// are inspected; other message types always return `None`.
    pub(super) fn apply_route_hook(
        msg: &Message,
        state: &Arc<ServerState>,
        session: &Arc<ClientSession>,
    ) -> RouteOverride {
        #[cfg(feature = "wasm-plugins")]
        {
            let pm = match state.plugin_manager.as_ref() {
                Some(pm) => pm,
                None => return RouteOverride::None,
            };
            if msg.msg_type != MessageType::Query {
                return RouteOverride::None;
            }
            // Zero plugins registered for this hook — skip the payload
            // clone, SQL parse, and context construction entirely.
            if !pm.has_hook(HookType::Route) {
                return RouteOverride::None;
            }
            let query_msg = match QueryMessage::parse(msg.payload.clone()) {
                Ok(q) => q,
                Err(e) => {
                    return RouteOverride::Block(format!(
                        "statement could not be parsed for route plugin inspection: {e}"
                    ));
                }
            };
            let ctx = Self::build_query_context(&query_msg.query, session, Some(state));
            Self::route_result_override(pm.execute_route(&ctx))
        }
        #[cfg(not(feature = "wasm-plugins"))]
        {
            let _ = (msg, state, session);
            RouteOverride::None
        }
    }

    /// A route plugin's answer as the override the relay applies, on either
    /// protocol.
    #[cfg(feature = "wasm-plugins")]
    pub(super) fn route_result_override(result: RouteResult) -> RouteOverride {
        match result {
            RouteResult::Default => RouteOverride::None,
            RouteResult::Primary => RouteOverride::Primary,
            RouteResult::Standby => RouteOverride::Standby,
            RouteResult::Node(name) => RouteOverride::Node(name),
            RouteResult::Block(reason) => RouteOverride::Block(reason),
            // The session moves to the branch before the statement runs
            // (`switch_branch`), or the statement is refused: it never runs
            // on the database the plugin did not mean.
            RouteResult::Branch(name) => RouteOverride::Branch(name),
        }
    }

    /// Map parsed SQL-comment hints to a `RouteOverride`. Precedence:
    /// `node=` > `route=` > `consistency=strong`. Read-tier route targets
    /// (standby/sync/semisync/async/local) all map to the read path; `any`
    /// and `vector` impose no constraint. `lag=` / `consistency=bounded`
    /// freshness enforcement arrives with the lag-routing feature.
    #[cfg(feature = "routing-hints")]
    pub(super) fn hint_to_override(hints: &crate::routing::ParsedHints) -> RouteOverride {
        use crate::routing::{ConsistencyLevel, RouteTarget};
        if let Some(node) = &hints.node {
            return RouteOverride::Node(node.clone());
        }
        if let Some(route) = hints.route {
            return match route {
                RouteTarget::Primary => RouteOverride::Primary,
                RouteTarget::Standby
                | RouteTarget::Sync
                | RouteTarget::SemiSync
                | RouteTarget::Async
                | RouteTarget::Local => RouteOverride::Standby,
                RouteTarget::Vector => RouteOverride::Tag(RouteTag::Vector),
                RouteTarget::Any => RouteOverride::None,
            };
        }
        match hints.consistency {
            Some(ConsistencyLevel::Strong) => RouteOverride::Primary,
            Some(ConsistencyLevel::Eventual | ConsistencyLevel::Bounded) => RouteOverride::Standby,
            None if hints.max_lag.is_some() => RouteOverride::Standby,
            None => RouteOverride::None,
        }
    }

    #[cfg(feature = "routing-hints")]
    pub(super) fn hint_max_lag(
        hints: &crate::routing::ParsedHints,
        bounded: Duration,
    ) -> Option<Duration> {
        use crate::routing::{ConsistencyLevel, RouteTarget};
        if hints.node.is_some()
            || hints.route == Some(RouteTarget::Primary)
            || hints.consistency == Some(ConsistencyLevel::Strong)
        {
            return None;
        }
        hints
            .max_lag
            .or_else(|| (hints.consistency == Some(ConsistencyLevel::Bounded)).then_some(bounded))
    }

    #[cfg(feature = "routing-hints")]
    pub(super) fn resolve_simple_route(
        msg: &Message,
        plugin_override: RouteOverride,
        default_is_write: bool,
        state: &Arc<ServerState>,
        config: &ProxyConfig,
    ) -> SimpleRoute {
        let unhinted = |route| SimpleRoute {
            route,
            is_write: default_is_write,
            forward: None,
            branch: None,
            max_lag: None,
            min_lsn: None,
            resume_token_err: None,
        };
        let parser = match state.hint_parser.as_ref() {
            Some(p) => p,
            None => return unhinted(plugin_override),
        };
        let sql = match crate::protocol::query_text(&msg.payload) {
            Some(s) => s,
            None => return unhinted(plugin_override),
        };
        if !crate::routing::HintParser::has_hint_marker(sql) {
            return unhinted(plugin_override);
        }
        let hints = parser.parse(sql);
        let raw_resume_tok = parser.extract_resume_token(sql);
        if hints.is_empty() && raw_resume_tok.is_none() {
            return unhinted(plugin_override);
        }
        let stripped = parser.strip(sql);
        let is_write = Self::is_write_query(&stripped);
        let effective = match Self::hint_to_override(&hints) {
            RouteOverride::None => plugin_override,
            hint_override => hint_override,
        };
        // The shard planner reads its `shard=` from the comment afterwards.
        let forward = if parser.strip_hints
            && !(state.sharding.is_some() && crate::sharding::extractor::has_shard_hint(sql))
        {
            Some(
                crate::protocol::QueryMessage {
                    query: stripped.into_owned(),
                }
                .encode(),
            )
        } else {
            None
        };
        let max_lag = Self::hint_max_lag(
            &hints,
            Duration::from_millis(config.routing_hints.bounded_max_lag_ms),
        );
        let mut min_lsn = hints.min_lsn;
        let mut resume_token_err = None;
        if let Some(raw_tok) = raw_resume_tok {
            match crate::lsn::ResumeToken::decode_and_verify(
                raw_tok,
                state.causal_secret().as_deref(),
            ) {
                Ok(tok) => {
                    min_lsn = Some(min_lsn.map_or(tok.min_lsn, |cur| cur.max(tok.min_lsn)));
                }
                Err(e) => {
                    resume_token_err = Some(e);
                }
            }
        }
        SimpleRoute {
            route: effective,
            is_write,
            forward,
            branch: hints.branch,
            max_lag,
            min_lsn,
            resume_token_err,
        }
    }

    #[cfg(feature = "routing-hints")]
    pub(super) fn extended_hint_route(
        state: &Arc<ServerState>,
        sql: &str,
        plugin: &RouteOverride,
        bounded: Duration,
    ) -> Option<(StmtRoute, Option<String>, Option<u64>)> {
        let parser = state.hint_parser.as_ref()?;
        if !crate::routing::HintParser::has_hint_marker(sql) {
            return None;
        }
        let hints = parser.parse(sql);
        let raw_resume_tok = parser.extract_resume_token(sql);
        if hints.is_empty() && raw_resume_tok.is_none() {
            return None;
        }
        let stripped = parser.strip(sql);
        let is_write = Self::is_write_query(&stripped);
        let mut route = match Self::hint_to_override(&hints) {
            RouteOverride::None => Self::route_by_override(plugin, is_write),
            hinted => Self::route_by_override(&hinted, is_write),
        };
        route.max_lag = Self::hint_max_lag(&hints, bounded).filter(|_| !route.is_write);
        let mut min_lsn = hints.min_lsn;
        if let Some(raw_tok) = raw_resume_tok {
            if let Ok(tok) = crate::lsn::ResumeToken::decode_and_verify(
                raw_tok,
                state.causal_secret().as_deref(),
            ) {
                min_lsn = Some(min_lsn.map_or(tok.min_lsn, |cur| cur.max(tok.min_lsn)));
            }
        }
        Some((route, hints.branch, min_lsn))
    }

    /// Fire post-query hooks after a message has been forwarded (or failed
    /// to forward). Best-effort; errors from individual plugins are logged
    /// by the plugin manager and never surface here.
    #[cfg(feature = "wasm-plugins")]
    pub(super) fn fire_post_query_hook(
        msg: &Message,
        session: &Arc<ClientSession>,
        state: &Arc<ServerState>,
        result: &Result<(Option<String>, u64)>,
        elapsed: Duration,
    ) {
        let pm = match state.plugin_manager.as_ref() {
            Some(pm) => pm,
            None => return,
        };
        if msg.msg_type != MessageType::Query {
            return;
        }
        // Zero plugins registered for this hook — skip the payload
        // clone, SQL parse, and context construction entirely.
        if !pm.has_hook(HookType::PostQuery) {
            return;
        }
        let query_msg = match QueryMessage::parse(msg.payload.clone()) {
            Ok(q) => q,
            Err(_) => return,
        };
        Self::fire_post_query_sql(pm, &query_msg.query, session, result, elapsed);
    }

    /// Fire the post-query hooks for `sql`: a simple Query, or the first
    /// statement of an extended-protocol cycle its Sync ended.
    #[cfg(feature = "wasm-plugins")]
    pub(super) fn fire_post_query_sql(
        pm: &PluginManager,
        sql: &str,
        session: &Arc<ClientSession>,
        result: &Result<(Option<String>, u64)>,
        elapsed: Duration,
    ) {
        let ctx = Self::build_query_context(sql, session, None);
        let outcome = match result {
            Ok((node, bytes)) => PostQueryOutcome {
                success: true,
                target_node: node.clone(),
                elapsed_us: elapsed.as_micros() as u64,
                response_bytes: *bytes,
                error: None,
            },
            Err(e) => PostQueryOutcome {
                success: false,
                target_node: None,
                elapsed_us: elapsed.as_micros() as u64,
                response_bytes: 0,
                error: Some(e.to_string()),
            },
        };
        pm.execute_post_query(&ctx, &outcome);
    }
}
