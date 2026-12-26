//! The result caches on the extended protocol (`[cache] extended_protocol`, `PX-P06`):
//! the query cache (L1 + L2 + single-flight) and the `[edge]` cache, integrated with
//! catalog dependency resolution (`[cache] dependency_resolution`, `PX-F05`).
//!
//! Which batches are answered, and what an entry is keyed by, is
//! [`crate::cache::extended`]'s ([`CacheableBatch`]): one of two exact shapes
//! ended by `Sync` outside a transaction block, keyed by everything the response
//! bytes depend on beside the statement text and the session scope.
//!
//! - The query cache's per-connection L1 tier is used whenever
//!   `config.cache.l1.enabled` is `true`, keyed by a stack-formatted 65-byte
//!   digest (`plan.l1_key_bytes(&namespace)`) binding `namespace` (which itself
//!   binds `scope`, shape, types, formats, and parameter values) and `sql`, while
//!   retiring the connection's L1 map whenever `scope` changes.
//! - The `[edge]` cache keys extended reads with `__helios_effective_backend_scope`
//!   set to the batch's `namespace` and stores under `insert_if_epoch` /
//!   `insert_if_fresh`.
//! - A hit runs nothing on the backend, while keeping the backend's unnamed
//!   statement signature aligned with what the client believes succeeded.

use super::*;

#[cfg(feature = "query-cache")]
pub(super) use crate::cache::extended::ExtendedRead as CacheableBatch;

#[cfg(not(feature = "query-cache"))]
#[path = "../cache/extended.rs"]
mod extended;
#[cfg(not(feature = "query-cache"))]
pub(super) use extended::ExtendedRead as CacheableBatch;

/// What a statement's text alone says about caching its result, under one
/// daemon's volatile-function list and table exclusions.
#[derive(Debug, Clone, Copy)]
struct ReadText {
    /// `SELECT <integer>`: cacheable without `trust_backend_read_effects`.
    literal_scalar: bool,
    /// A plain, deterministic, single-statement read.
    read: bool,
    /// Why the cache refuses such a read (asked only of one).
    refusal: Option<crate::sql_text::CacheRefusal>,
}

impl ReadText {
    fn of(sql: &str, state: &ServerState) -> Self {
        let mut facts = StmtFacts::new(sql);
        let read = !facts.is_write() && facts.is_cacheable_read(&state.volatile_scan);
        Self {
            literal_scalar: crate::replay_sql::literal_scalar_select(sql),
            read,
            refusal: read
                .then(|| crate::sql_text::cache_refusal(sql, state.table_exclusions.as_deref()))
                .flatten(),
        }
    }
}

/// Whether `sql` carries an opt-in cache hint (`/*helios:cache=on*/`, etc.)
/// without an overriding `cache=skip` (or `cache_ttl=0`).
fn extended_hint_opts_in(sql: &str) -> bool {
    #[cfg(feature = "query-cache")]
    {
        let hints = crate::cache::parse_cache_hints(sql);
        !hints.skip && hints.opt_in
    }
    #[cfg(not(feature = "query-cache"))]
    {
        if !sql.contains("helios:") {
            return false;
        }
        let mut opt_in = false;
        let mut skip = false;
        for body in crate::sql_text::helios_hint_bodies(sql) {
            for piece in body.split(',') {
                let Some((key, value)) = piece.trim().split_once('=') else {
                    continue;
                };
                let key = key.trim();
                let value = value.split_whitespace().next().unwrap_or("");
                if key.eq_ignore_ascii_case("cache") {
                    if matches!(
                        value.to_ascii_lowercase().as_str(),
                        "skip" | "bypass" | "none" | "no" | "off" | "false" | "disable"
                    ) {
                        skip = true;
                    } else if matches!(
                        value.to_ascii_lowercase().as_str(),
                        "all" | "yes" | "on" | "true" | "enable"
                    ) {
                        opt_in = true;
                    }
                } else if (key.eq_ignore_ascii_case("cache_ttl") || key.eq_ignore_ascii_case("ttl"))
                    && matches!(value, "0" | "0s" | "0ms")
                {
                    skip = true;
                }
            }
        }
        !skip && opt_in
    }
}

/// What the cache made of a batch before it reached the backend.
pub(super) enum ExtendedLookup {
    /// Not a read the cache answers or stores: forward it as any batch.
    Bypass,
    /// Answered from the cache; the bytes written to the client.
    Hit(u64),
    /// The scope proof or `dependency_resolution_unsupported = "refuse"` refused
    /// the request and the client was told so (the bytes written): nothing more
    /// reaches the backend for this batch.
    Rejected(u64),
    /// Not cached: forward the batch, capture its response and store it.
    Miss(Box<ExtendedFill>),
}

/// The client and the backend connection its batch was routed to (`node`),
/// idle at a cycle boundary.
pub(super) struct CacheConn<'a> {
    pub(super) client: &'a mut ClientStream,
    pub(super) backend: &'a mut BackendConn,
    pub(super) session: &'a Arc<ClientSession>,
    pub(super) state: &'a Arc<ServerState>,
    pub(super) config: &'a ProxyConfig,
    pub(super) node: &'a str,
}

/// What a missed lookup carries to the store.
pub(super) struct ExtendedFill {
    #[cfg(feature = "query-cache")]
    query: Option<(crate::cache::CacheContext, crate::cache::QueryPrep)>,
    #[cfg(feature = "edge-proxy")]
    edge: Option<EdgeFill>,
    /// The session scope the lookup was keyed under.
    scope: [u8; 32],
    /// The read's dependency resolution (`[cache] dependency_resolution`).
    deps: Option<super::cache_deps::DepsLookup>,
}

/// An edge-cache miss of an extended read, mirroring the simple protocol's.
#[cfg(feature = "edge-proxy")]
struct EdgeFill {
    key: crate::edge::CacheKey,
    tables: Vec<String>,
    read_version: u64,
    inval_epoch: u64,
    ttl: Duration,
    verbatim: bool,
}

impl ProxyServer {
    /// Cheap session/config gate checked before parsing `CacheableBatch::of` so
    /// transactional or uncached batches pay zero frame-inspection overhead.
    pub(super) fn extended_cache_open(
        session: &ClientSession,
        state: &ServerState,
        config: &ProxyConfig,
    ) -> bool {
        if config.cache.extended_protocol == crate::config::ExtendedProtocolCache::Off
            || session.in_transaction.load(Ordering::Relaxed)
        {
            return false;
        }
        #[cfg(feature = "query-cache")]
        let query =
            state.query_cache.is_some() && !session.cache_ineligible.load(Ordering::Relaxed);
        #[cfg(not(feature = "query-cache"))]
        let query = false;
        #[cfg(feature = "edge-proxy")]
        let edge = {
            let _ = state;
            config.edge.enabled && !session.edge_ineligible.load(Ordering::Relaxed)
        };
        #[cfg(not(feature = "edge-proxy"))]
        let edge = false;
        query || edge
    }

    /// Whether a result cache may look up `plan`'s statement at all: statement
    /// classification, `[cache] extended_protocol` (`"hint"` vs `"on"`), and
    /// table/volatile exclusions, memoized per repeating statement text when
    /// `query-cache` is active.
    pub(super) fn extended_cache_candidate(
        plan: &CacheableBatch<'_>,
        session: &ClientSession,
        state: &ServerState,
        config: &ProxyConfig,
    ) -> bool {
        #[cfg(feature = "query-cache")]
        thread_local! {
            static MEMO: std::cell::RefCell<crate::cache::text_memo::TextMemo<ReadText>> =
                std::cell::RefCell::default();
        }
        if !Self::extended_cache_open(session, state, config) {
            return false;
        }
        let sql = plan.sql;
        if config.cache.extended_protocol == crate::config::ExtendedProtocolCache::Hint
            && !extended_hint_opts_in(sql)
        {
            return false;
        }
        #[cfg(feature = "query-cache")]
        let text = match state.query_cache.as_ref() {
            Some(cache) if plan.repeats() => {
                crate::cache::text_memo::of(&MEMO, cache.memo_owner(), sql, || {
                    ReadText::of(sql, state)
                })
            }
            _ => ReadText::of(sql, state),
        };
        #[cfg(not(feature = "query-cache"))]
        let text = ReadText::of(sql, state);

        if !(config.cache.trust_backend_read_effects || text.literal_scalar) || !text.read {
            return false;
        }
        match text.refusal {
            Some(refusal) => {
                Self::count_cache_refusal(state, refusal);
                false
            }
            None => true,
        }
    }

    /// Give the backend the unnamed statement `sig` describes (a `Parse`
    /// payload after its empty name) out of band: one `Parse` and `Flush`,
    /// its `ParseComplete` read here.
    async fn establish_unnamed(io: &mut CacheConn<'_>, sig: &bytes::Bytes) -> Result<()> {
        let mut parse = Vec::with_capacity(6 + sig.len());
        parse.push(b'P');
        parse.extend_from_slice(&((4 + 1 + sig.len()) as u32).to_be_bytes());
        parse.push(0);
        parse.extend_from_slice(sig);
        Self::finish_pending_backend_frames(io.client, io.backend, io.session, io.state).await?;
        Self::reprepare_statement(
            &mut io.backend.stream,
            &parse,
            io.state.limits.reprepare_timeout,
            io.state.limits.max_backend_frame_bytes,
        )
        .await?;
        io.backend.unnamed_sig = Some(sig.clone());
        Ok(())
    }

    /// Run [`Self::cache_backend_exchange`] (with optional pipelined dependency
    /// resolver `resolve`) while preserving the backend's unnamed statement `keep`
    /// if a simple `Query` destroyed it.
    async fn extended_scope(
        io: &mut CacheConn<'_>,
        keep: Option<&bytes::Bytes>,
        resolve: Option<&crate::catalog::deps::ResolverQuery>,
    ) -> Result<(
        super::cache_scope::BackendCacheScope,
        Option<crate::catalog::deps::ResolverReply>,
    )> {
        let (scope, reply) = Self::cache_backend_exchange(
            io.client, io.backend, io.session, io.state, io.node, resolve,
        )
        .await?;
        if let Some(sig) = keep {
            if io.backend.unnamed_sig.is_none()
                && !matches!(
                    scope,
                    super::cache_scope::BackendCacheScope::RejectedLost(_)
                )
            {
                Self::establish_unnamed(io, sig).await?;
            }
        }
        Ok((scope, reply))
    }

    /// Serve a cached named-statement hit directly to `writer` without holding
    /// or checking out a backend connection (`Row 17`).
    ///
    /// Refuses batches carrying an unnamed `Parse` signature (`unnamed_sig.is_some()`),
    /// since serving those without aligning the backend's unnamed statement slot
    /// would cause signature drift on a subsequent `Bind`.
    pub(super) async fn write_backendless_hit<W: tokio::io::AsyncWrite + Unpin>(
        writer: &mut W,
        plan: &CacheableBatch<'_>,
        data: &[u8],
    ) -> Result<Option<u64>> {
        if plan.unnamed_sig.is_some() {
            return Ok(None);
        }
        writer
            .write_all(data)
            .await
            .map_err(|e| ProxyError::Network(format!("Client write error: {}", e)))?;
        Ok(Some(data.len() as u64))
    }

    /// Answer `plan`'s named-statement batch from cache without touching a backend
    /// connection, updating session frame tallies and transaction status.
    #[allow(dead_code)]
    pub(super) async fn extended_hit_backendless(
        client: &mut ClientStream,
        session: &Arc<ClientSession>,
        state: &Arc<ServerState>,
        plan: &CacheableBatch<'_>,
        data: &[u8],
    ) -> Result<Option<u64>> {
        let Some(sent) = Self::write_backendless_hit(client, plan, data).await? else {
            return Ok(None);
        };
        Self::tally_frames(session, data);
        Self::note_ready_for_query(session, b'I', false);
        Self::journal_observe_status(session, state).await;
        Ok(Some(sent))
    }

    /// Answer `plan`'s batch with cached response `data`, keeping unnamed
    /// statement tracking and journal capture consistent.
    async fn extended_hit(
        io: &mut CacheConn<'_>,
        plan: &CacheableBatch<'_>,
        registered: Option<(&[u8], Option<&[u8]>)>,
        data: &[u8],
    ) -> Result<u64> {
        if let Some(sig) = plan.unnamed_sig {
            if io.backend.unnamed_sig.as_ref() != Some(sig) {
                Self::establish_unnamed(io, sig).await?;
            }
            io.backend.unnamed_untracked = false;
        }
        if let Some((batch, held)) = registered {
            Self::journal_register_batch(io.session, batch, held, true, false);
        }
        io.client
            .write_all(data)
            .await
            .map_err(|e| ProxyError::Network(format!("Client write error: {}", e)))?;
        Self::tally_frames(io.session, data);
        Self::note_ready_for_query(io.session, b'I', false);
        Self::journal_observe_status(io.session, io.state).await;
        Ok(data.len() as u64)
    }

    /// Write an inline refusal frame pair (e.g. scope proof rejection or
    /// `dependency_resolution_unsupported = "refuse"`) to the client.
    async fn extended_reject(io: &mut CacheConn<'_>, response: &[u8]) -> Result<ExtendedLookup> {
        tokio::time::timeout(
            io.state.limits.client_write_timeout,
            io.client.write_all(response),
        )
        .await
        .map_err(|_| ProxyError::Network("Client write timeout".to_string()))?
        .map_err(|e| ProxyError::Network(format!("Client write error: {}", e)))?;
        Self::tally_frames(io.session, response);
        Self::note_ready_for_query(io.session, b'I', true);
        Ok(ExtendedLookup::Rejected(response.len() as u64))
    }

    /// Look `plan` up before its batch reaches the backend: `[edge]` cache first,
    /// then `QueryCache` (L1 + L2 + single-flight), then `cache_deps` lookup/refuse.
    pub(super) async fn extended_cache_lookup(
        io: &mut CacheConn<'_>,
        plan: &CacheableBatch<'_>,
        registered: Option<(&[u8], Option<&[u8]>)>,
    ) -> Result<ExtendedLookup> {
        use super::cache_scope::BackendCacheScope;
        if plan.unnamed_sig.is_none() && io.backend.unnamed_untracked {
            return Ok(ExtendedLookup::Bypass);
        }
        let keep = match plan.unnamed_sig {
            Some(_) => None,
            None => io.backend.unnamed_sig.clone(),
        };
        let scope = match Self::extended_scope(io, keep.as_ref(), None).await?.0 {
            BackendCacheScope::Verified(scope) => scope,
            BackendCacheScope::Unsupported => return Ok(ExtendedLookup::Bypass),
            BackendCacheScope::Rejected(response) => {
                return Self::extended_reject(io, &response).await;
            }
            BackendCacheScope::RejectedLost(response) => {
                let _ = tokio::time::timeout(
                    io.state.limits.client_write_timeout,
                    io.client.write_all(&response),
                )
                .await;
                return Err(ProxyError::Connection(
                    "backend scope rejected the request before its response boundary was lost"
                        .to_string(),
                ));
            }
        };
        let namespace = plan.namespace(&scope);

        #[cfg(feature = "edge-proxy")]
        let mut edge = match Self::extended_edge_lookup(io, plan, &namespace).await {
            Ok(fill) => fill,
            Err(data) => {
                let sent = Self::extended_hit(io, plan, registered, &data).await?;
                return Ok(ExtendedLookup::Hit(sent));
            }
        };

        #[cfg(feature = "query-cache")]
        let mut query = None;
        #[cfg(feature = "query-cache")]
        if let Some(cache) = io
            .state
            .query_cache
            .as_ref()
            .filter(|_| !io.session.cache_ineligible.load(Ordering::Relaxed))
        {
            if let Some(mut context) = Self::cacheable_read_ctx(io.session, true).await {
                // Retire connection L1 if `scope` changed (e.g. SET search_path / timezone),
                // while keeping L1 across parameter variations on the same `scope`.
                Self::cache_use_namespace(io.session, cache, scope);
                let l1_buf;
                let l1_key = if cache.l1_enabled() {
                    l1_buf = plan.l1_key_bytes(&namespace);
                    Some(std::str::from_utf8(&l1_buf).expect("ASCII hex L1 key"))
                } else {
                    context.connection_id = None;
                    None
                };
                let repeats = plan.repeats();
                let (mut lookup, mut prep) = cache
                    .get_extended(plan.sql, l1_key, &context, &namespace, repeats)
                    .await;
                if let Some(wait) = prep.take_flight_wait() {
                    (lookup, prep) = cache
                        .follow_flight(
                            wait,
                            (plan.sql, None, l1_key),
                            &context,
                            &namespace,
                            repeats,
                        )
                        .await;
                }
                match lookup {
                    crate::cache::CacheLookup::Hit { result, level } => {
                        tracing::debug!(
                            target: "helios::cache",
                            level = %level,
                            "cache hit (extended protocol)"
                        );
                        let sent = Self::extended_hit(io, plan, registered, &result.data).await?;
                        return Ok(ExtendedLookup::Hit(sent));
                    }
                    crate::cache::CacheLookup::Miss => {
                        query = prep.storable().then_some((context, prep));
                    }
                }
            }
        }

        // Pre-flight check for `dependency_resolution_unsupported = "refuse"` even if
        // neither cache tier is storing (or before applying dependencies to prep/edge).
        let mut deps = Self::cache_deps_lookup(io.state, plan.sql, &scope);
        if deps.is_some() {
            let refused = Self::cache_deps_preflight_refuse(
                io.client, io.backend, io.session, io.state, io.config, io.node, &mut deps,
            )
            .await?;
            if let Some(sig) = keep.as_ref() {
                if io.backend.unnamed_sig.is_none() {
                    Self::establish_unnamed(io, sig).await?;
                }
            }
            if refused {
                let frames = super::cache_deps::unsupported_refuse_frames();
                return Self::extended_reject(io, &frames).await;
            }
        }

        #[cfg(feature = "query-cache")]
        let query_fill = query.is_some();
        #[cfg(not(feature = "query-cache"))]
        let query_fill = false;
        #[cfg(feature = "edge-proxy")]
        let edge_fill = edge.is_some();
        #[cfg(not(feature = "edge-proxy"))]
        let edge_fill = false;
        if !(query_fill || edge_fill) {
            return Ok(ExtendedLookup::Bypass);
        }

        if let Some(lookup) = deps.as_ref() {
            #[cfg(feature = "query-cache")]
            if let Some(cache) = io.state.query_cache.as_ref() {
                if query
                    .as_mut()
                    .is_some_and(|(_, prep)| !lookup.apply_query(cache, prep))
                {
                    query = None;
                }
            }
            #[cfg(feature = "edge-proxy")]
            if edge
                .as_mut()
                .is_some_and(|fill| !lookup.apply_edge(&mut fill.tables))
            {
                edge = None;
            }
        }

        #[cfg(feature = "query-cache")]
        let query_fill = query.is_some();
        #[cfg(feature = "edge-proxy")]
        let edge_fill = edge.is_some();
        if !(query_fill || edge_fill) {
            return Ok(ExtendedLookup::Bypass);
        }
        Ok(ExtendedLookup::Miss(Box::new(ExtendedFill {
            #[cfg(feature = "query-cache")]
            query,
            #[cfg(feature = "edge-proxy")]
            edge,
            scope,
            deps,
        })))
    }

    /// Edge-cache lookup for an extended read (`PX-P06`): `Err(bytes)` is a hit,
    /// `Ok(Some(fill))` is a storable miss, `Ok(None)` skips edge caching.
    #[cfg(feature = "edge-proxy")]
    async fn extended_edge_lookup(
        io: &mut CacheConn<'_>,
        plan: &CacheableBatch<'_>,
        namespace: &[u8; 32],
    ) -> std::result::Result<Option<EdgeFill>, bytes::Bytes> {
        if !io.config.edge.enabled || io.session.edge_ineligible.load(Ordering::Relaxed) {
            return Ok(None);
        }
        let verbatim = io.state.heliosdb_backend.load(Ordering::Acquire);
        let (database, user, mut session_vars) = {
            let vars = io.session.variables.read().await;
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
        session_vars.push((
            "__helios_effective_backend_scope".to_string(),
            format!("{namespace:02x?}"),
        ));
        let fp = crate::edge::fingerprint::analyze_with(
            plan.sql,
            &database,
            &user,
            &session_vars,
            verbatim,
        );
        if fp.tables.is_empty() && !crate::replay_sql::literal_scalar_select(plan.sql) {
            return Ok(None);
        }
        let key = crate::edge::CacheKey {
            fingerprint: fp.fingerprint,
            params_hash: fp.params_hash,
            database,
            user,
        };
        if let Some(entry) = io.state.edge_cache.get(&key) {
            tracing::debug!(target: "helios::edge", "edge cache hit (extended protocol)");
            return Err(entry.response_bytes.clone());
        }
        let (read_version, inval_epoch) = if io.config.edge.role == crate::edge::EdgeRole::Edge {
            (
                io.state.edge_cache.observed_home_version(),
                io.state.edge_cache.invalidation_epoch(),
            )
        } else {
            (io.state.edge_cache.next_version(), 0)
        };
        let default_ttl = io.config.edge.default_ttl();
        let ttl = io
            .state
            .edge_table_ttls
            .as_ref()
            .and_then(|t| t.min_in(plan.sql))
            .map_or(default_ttl, |t| t.min(default_ttl));
        Ok(Some(EdgeFill {
            key,
            tables: fp.tables,
            read_version,
            inval_epoch,
            ttl,
            verbatim,
        }))
    }

    /// Store a missed batch's response (`body`, complete and error-free) once
    /// the backend's scope is proven unchanged since the lookup and catalog
    /// dependencies (`PX-F05`, pipelined into the proof exchange) are settled.
    pub(super) async fn extended_cache_store(
        io: &mut CacheConn<'_>,
        plan: &CacheableBatch<'_>,
        fill: Box<ExtendedFill>,
        body: bytes::Bytes,
        rows: usize,
    ) -> Result<()> {
        use super::cache_scope::BackendCacheScope;
        if io.backend.unnamed_untracked {
            return Ok(());
        }
        let ExtendedFill {
            #[cfg(feature = "query-cache")]
            query,
            #[cfg(feature = "edge-proxy")]
            edge,
            scope,
            deps,
        } = *fill;
        let keep = io.backend.unnamed_sig.clone();
        let resolve = deps.as_ref().and_then(|d| d.resolver());
        let reply = match Self::extended_scope(io, keep.as_ref(), resolve).await? {
            (BackendCacheScope::Verified(proven), reply) if proven == scope => reply,
            (BackendCacheScope::RejectedLost(_), _) => {
                return Err(ProxyError::Connection(
                    "backend scope proof lost its response boundary".to_string(),
                ))
            }
            _ => return Ok(()),
        };
        let store = match deps.as_ref() {
            Some(lookup) => Self::cache_deps_settle(io.state, io.config, lookup, reply).await,
            None => super::cache_deps::DepsStore::Store {
                resolved: Vec::new(),
                opaque: false,
            },
        };
        #[cfg(feature = "edge-proxy")]
        if let Some(mut fill) = edge {
            let keyed_as_now = fill.verbatim || !io.state.heliosdb_backend.load(Ordering::Acquire);
            if keyed_as_now && store.edge_may_store(&mut fill.tables) {
                let entry = crate::edge::CacheEntry {
                    version: fill.read_version,
                    response_bytes: body.clone(),
                    tables: fill.tables,
                    expires_at: std::time::Instant::now() + fill.ttl,
                };
                let stored = if io.config.edge.role == crate::edge::EdgeRole::Edge {
                    io.state
                        .edge_cache
                        .insert_if_epoch(fill.key, entry, fill.inval_epoch)
                } else {
                    io.state.edge_cache.insert_if_fresh(fill.key, entry)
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
        if let (Some(cache), Some((context, prep))) = (io.state.query_cache.as_ref(), query) {
            if store.query_may_store(cache, &prep) {
                cache
                    .put_prepared(plan.sql, &context, &prep, body, rows, Duration::ZERO)
                    .await;
            }
        }
        #[cfg(not(feature = "query-cache"))]
        let _ = (plan, rows);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn wire(tag: u8, payload: &[u8]) -> Vec<u8> {
        let mut frame = vec![tag];
        frame.extend_from_slice(&((payload.len() + 4) as u32).to_be_bytes());
        frame.extend_from_slice(payload);
        frame
    }

    fn parse(name: &str, sql: &str, types: &[u32]) -> bytes::Bytes {
        let mut p = name.as_bytes().to_vec();
        p.push(0);
        p.extend_from_slice(sql.as_bytes());
        p.push(0);
        p.extend_from_slice(&(types.len() as u16).to_be_bytes());
        for oid in types {
            p.extend_from_slice(&oid.to_be_bytes());
        }
        bytes::Bytes::from(wire(b'P', &p))
    }

    fn bind(portal: &str, statement: &str, format: u16, value: &[u8], result: u16) -> Vec<u8> {
        let mut p = portal.as_bytes().to_vec();
        p.push(0);
        p.extend_from_slice(statement.as_bytes());
        p.push(0);
        p.extend_from_slice(&1u16.to_be_bytes());
        p.extend_from_slice(&format.to_be_bytes());
        p.extend_from_slice(&1u16.to_be_bytes());
        p.extend_from_slice(&(value.len() as u32).to_be_bytes());
        p.extend_from_slice(value);
        p.extend_from_slice(&1u16.to_be_bytes());
        p.extend_from_slice(&result.to_be_bytes());
        wire(b'B', &p)
    }

    fn execute(portal: &str, max_rows: u32) -> Vec<u8> {
        let mut p = portal.as_bytes().to_vec();
        p.push(0);
        p.extend_from_slice(&max_rows.to_be_bytes());
        wire(b'E', &p)
    }

    fn describe(kind: u8, name: &str) -> Vec<u8> {
        let mut p = vec![kind];
        p.extend_from_slice(name.as_bytes());
        p.push(0);
        wire(b'D', &p)
    }

    fn sync() -> Vec<u8> {
        wire(b'S', &[])
    }

    const SQL: &str = "SELECT v FROM kv WHERE id = $1";

    fn held(sql: &str, types: &[u32]) -> (bytes::Bytes, bytes::Bytes) {
        let msg = parse("", sql, types);
        let sig = msg.slice(6..);
        (msg, sig)
    }

    fn registry() -> HashMap<String, bytes::Bytes> {
        HashMap::from([("s1".to_string(), parse("s1", SQL, &[23]))])
    }

    #[test]
    fn the_two_shapes_are_cacheable() {
        let unnamed = held(SQL, &[23]);
        let registry = registry();
        for described in [false, true] {
            let mut tail = Vec::new();
            if described {
                tail.extend(describe(b'P', ""));
            }
            tail.extend(execute("", 0));
            tail.extend(sync());
            let batch = [bind("", "", 0, b"7", 0), tail.clone()].concat();
            let plan = CacheableBatch::of(&batch, Some(&unnamed), &registry).expect("unnamed");
            assert_eq!(plan.sql, SQL);
            assert_eq!(plan.unnamed_sig, Some(&unnamed.1));
            let batch = [bind("", "s1", 0, b"7", 0), tail].concat();
            let plan = CacheableBatch::of(&batch, None, &registry).expect("named");
            assert_eq!(plan.sql, SQL);
            assert_eq!(plan.unnamed_sig, None);
        }
    }

    #[test]
    fn a_statement_with_bound_values_repeats() {
        let unnamed = held(SQL, &[23]);
        let registry = registry();
        let tail = [execute("", 0), sync()].concat();
        let bare = |statement: &str| {
            let mut p = vec![0];
            p.extend_from_slice(statement.as_bytes());
            p.extend_from_slice(&[0, 0, 0, 0, 0, 0, 0]);
            wire(b'B', &p)
        };
        for (what, batch, with_held, repeats) in [
            ("unnamed, one value", bind("", "", 0, b"7", 0), true, true),
            ("unnamed, no value", bare(""), true, false),
            (
                "prepared, one value",
                bind("", "s1", 0, b"7", 0),
                false,
                true,
            ),
            ("prepared, no value", bare("s1"), false, true),
        ] {
            let batch = [batch, tail.clone()].concat();
            let plan = CacheableBatch::of(&batch, with_held.then_some(&unnamed), &registry)
                .unwrap_or_else(|| panic!("{what}"));
            assert_eq!(plan.repeats(), repeats, "{what}");
        }
    }

    #[test]
    fn any_other_shape_is_not() {
        let unnamed = held(SQL, &[23]);
        let registry = registry();
        let b = || bind("", "s1", 0, b"7", 0);
        let cases: Vec<(&str, Vec<u8>, bool)> = vec![
            (
                "a named portal",
                [bind("p", "s1", 0, b"7", 0), execute("p", 0), sync()].concat(),
                false,
            ),
            (
                "a row limit",
                [b(), execute("", 10), sync()].concat(),
                false,
            ),
            (
                "an unknown statement",
                [bind("", "s2", 0, b"7", 0), execute("", 0), sync()].concat(),
                false,
            ),
            (
                "the unnamed statement without its Parse",
                [bind("", "", 0, b"7", 0), execute("", 0), sync()].concat(),
                false,
            ),
            (
                "a named statement behind a held Parse",
                [b(), execute("", 0), sync()].concat(),
                true,
            ),
            (
                "a Describe of the statement",
                [b(), describe(b'S', "s1"), execute("", 0), sync()].concat(),
                false,
            ),
            (
                "a Describe of another portal",
                [b(), describe(b'P', "p"), execute("", 0), sync()].concat(),
                false,
            ),
            (
                "two executions",
                [b(), execute("", 0), b(), execute("", 0), sync()].concat(),
                false,
            ),
            (
                "a Close",
                [b(), execute("", 0), wire(b'C', b"P\0"), sync()].concat(),
                false,
            ),
            ("no Sync", [b(), execute("", 0)].concat(), false),
            (
                "a Flush",
                [b(), execute("", 0), wire(b'H', &[])].concat(),
                false,
            ),
            (
                "bytes after the Sync",
                [b(), execute("", 0), sync(), sync()].concat(),
                false,
            ),
            (
                "a Parse in the batch",
                [parse("s3", SQL, &[]).to_vec(), b(), execute("", 0), sync()].concat(),
                false,
            ),
            ("no Execute", [b(), sync()].concat(), false),
            ("nothing", Vec::new(), false),
        ];
        for (what, batch, with_held) in cases {
            let held = with_held.then_some(&unnamed);
            assert!(
                CacheableBatch::of(&batch, held, &registry).is_none(),
                "{what}"
            );
        }
        let whole = [b(), describe(b'P', ""), execute("", 0), sync()].concat();
        assert!(CacheableBatch::of(&whole, None, &registry).is_some());
        for cut in 0..whole.len() {
            assert!(
                CacheableBatch::of(&whole[..cut], None, &registry).is_none(),
                "{cut}"
            );
        }
    }

    #[test]
    fn the_namespace_separates_what_the_response_depends_on() {
        let registry = HashMap::from([
            ("s1".to_string(), parse("s1", SQL, &[23])),
            ("same".to_string(), parse("same", SQL, &[23])),
            ("typed".to_string(), parse("typed", SQL, &[20])),
            ("untyped".to_string(), parse("untyped", SQL, &[])),
        ]);
        let unnamed = held(SQL, &[23]);
        let scope = [7u8; 32];
        let tail = [execute("", 0), sync()].concat();
        let named = |statement: &str, format: u16, value: &[u8], result: u16, described: bool| {
            let mut batch = bind("", statement, format, value, result);
            if described {
                batch.extend(describe(b'P', ""));
            }
            batch.extend(&tail);
            CacheableBatch::of(&batch, None, &registry)
                .expect("cacheable")
                .namespace(&scope)
        };
        let base = named("s1", 0, b"7", 0, false);
        assert_eq!(base, named("same", 0, b"7", 0, false));
        let mut seen = vec![base];
        for (what, namespace) in [
            ("the parameter value", named("s1", 0, b"8", 0, false)),
            ("the parameter format", named("s1", 1, b"7", 0, false)),
            ("the result format", named("s1", 0, b"7", 1, false)),
            ("the declared type", named("typed", 0, b"7", 0, false)),
            ("no declared type", named("untyped", 0, b"7", 0, false)),
            ("the portal's description", named("s1", 0, b"7", 0, true)),
            (
                "a binary value of the same bytes",
                named("s1", 1, b"8", 0, false),
            ),
            ("a longer value", named("s1", 0, b"77", 0, false)),
        ] {
            assert!(!seen.contains(&namespace), "{what}");
            seen.push(namespace);
        }
        let batch = [bind("", "", 0, b"7", 0), tail.clone()].concat();
        let with_parse = CacheableBatch::of(&batch, Some(&unnamed), &registry)
            .expect("cacheable")
            .namespace(&scope);
        assert!(!seen.contains(&with_parse));
        let other = CacheableBatch::of(&batch, Some(&unnamed), &registry)
            .expect("cacheable")
            .namespace(&[8u8; 32]);
        assert_ne!(with_parse, other);
        assert_ne!(with_parse, scope);
    }

    #[test]
    fn extended_hint_opt_in_respects_skip_overrides() {
        assert!(!extended_hint_opts_in("SELECT 1"));
        assert!(extended_hint_opts_in("SELECT 1 /*helios:cache=on*/"));
        assert!(extended_hint_opts_in("SELECT 1 /*helios:cache=true*/"));
        assert!(!extended_hint_opts_in(
            "SELECT 1 /*helios:cache=on,cache=skip*/"
        ));
        assert!(!extended_hint_opts_in(
            "SELECT 1 /*helios:cache=on,cache_ttl=0*/"
        ));
    }

    #[tokio::test]
    async fn backendless_hit_serves_named_batch_and_refuses_unnamed_batch() {
        let registry = registry();
        let unnamed = held(SQL, &[23]);
        let payload = b"2\0\0\0\x04C\0\0\0\x0dSELECT 1\0Z\0\0\0\x05I";

        let named_batch = [bind("", "s1", 0, b"7", 0), execute("", 0), sync()].concat();
        let named_plan = CacheableBatch::of(&named_batch, None, &registry).unwrap();
        let mut sink = Vec::new();
        let sent = ProxyServer::write_backendless_hit(&mut sink, &named_plan, payload)
            .await
            .unwrap();
        assert_eq!(sent, Some(payload.len() as u64));
        assert_eq!(sink.as_slice(), payload);

        let unnamed_batch = [bind("", "", 0, b"7", 0), execute("", 0), sync()].concat();
        let unnamed_plan = CacheableBatch::of(&unnamed_batch, Some(&unnamed), &registry).unwrap();
        let mut sink2 = Vec::new();
        let refused = ProxyServer::write_backendless_hit(&mut sink2, &unnamed_plan, payload)
            .await
            .unwrap();
        assert_eq!(
            refused, None,
            "unnamed batch must not bypass backend slot sync"
        );
        assert!(sink2.is_empty());
    }
}
