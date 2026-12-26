//! Statement hooks on the extended protocol.
//!
//! A simple `Query` passes the pre-query, rewrite and route plugin hooks,
//! the `[query_rewrite]` rules and the `[multi_tenancy]` row filter on its
//! way to a backend. The same statement sent as `Parse`/`Bind`/`Execute`,
//! which is how most drivers send every statement, passes them here:
//!
//! - every `Parse` runs the pre-query, rewrite and route plugin hooks, the
//!   rewrite rules and the tenant row filter on its SQL, in the simple
//!   path's order, before the proxy records anything of it. A rewrite
//!   replaces the SQL of the `Parse` the proxy registers and forwards, so
//!   routing, the caches, Transaction Replay and a later re-prepare all see
//!   the statement that runs; a refusal refuses the cycle
//!   ([`StmtGate::Refuse`]).
//! - a `Bind` that executes a statement Parsed in an earlier cycle runs the
//!   plugin hooks again, on the client's text of that statement (not the
//!   text the rewrite rules or the row filter registered), for their refusal:
//!   a plugin that counts or limits executions sees each one, not only the
//!   `Parse` of a prepared statement. When the pre-query and rewrite hooks
//!   together now leave another text than at the `Parse`, the execution is
//!   refused with `0A000` (the statement must be prepared again): what runs
//!   on the backend is the earlier rewrite, and running it would ignore the
//!   plugins.
//! - a statement whose text is not valid UTF-8 (a client encoding such as
//!   LATIN1) cannot be read by any of these hooks: while one of them is
//!   active it is refused with `22021`, on both protocols, instead of passing
//!   them unread.
//!
//! A pre-query plugin's cached result answers an extended cycle too
//! ([`ProxyServer::plugin_cycle_reply`]) when the cycle is one statement the
//! answer can stand for: a `Bind` of the unnamed portal with no parameters
//! and text results, a `Describe` of that portal (the client learns the
//! plugin's columns from it), an `Execute` without a row limit and a `Sync`,
//! starting a cycle, outside a failed transaction. The statement is the one
//! the `Parse` of the cycle defines (held by the unnamed-`Parse` promotion
//! or not), a named statement prepared earlier, or the unnamed statement a
//! plugin answered before. The reply is `ParseComplete` (when the client
//! sent the `Parse`), `BindComplete`, the plugin's rows, `CommandComplete`
//! and `ReadyForQuery` with the session's status; no backend sees the cycle.
//! A plugin answer at a `Parse` has not seen parameter values, hence no
//! parameters. Any other shape runs on the backend as before. An unnamed
//! statement a plugin answered exists for the client only: a later cycle
//! that binds it without a `Parse` gives the backend that statement first
//! (`forward_extended_batch`, out of band), unless the plugin answers that
//! execution too.

use super::*;

/// SQLSTATE of a statement refused because no hook can read its text
/// (`character_not_in_repertoire`).
#[cfg(any(
    feature = "wasm-plugins",
    feature = "multi-tenancy",
    feature = "query-rewriting",
    feature = "oads"
))]
pub(super) const UNREADABLE_SQLSTATE: &str = "22021";
/// The message of that refusal.
#[cfg(any(
    feature = "wasm-plugins",
    feature = "multi-tenancy",
    feature = "query-rewriting",
    feature = "oads"
))]
pub(super) const UNREADABLE_STATEMENT: &str =
    "statement text is not valid UTF-8: this proxy applies statement hooks (plugins, query \
     rewrite rules or the tenant row filter) that read UTF-8 only; use client_encoding UTF8";
/// SQLSTATE of an execution refused because a plugin's rewrite of the
/// prepared statement changed since its `Parse` (PostgreSQL's code for a
/// prepared statement that must be prepared again).
#[cfg(feature = "wasm-plugins")]
const REPREPARE_SQLSTATE: &str = "0A000";

/// What the statement hooks decide for one extended-protocol message.
pub(super) enum StmtGate {
    /// Forward the client's message.
    Pass,
    /// A `Parse`: register and forward it with this SQL instead.
    Rewrite(String),
    /// Refuse the cycle with this ErrorResponse: nothing of it that the
    /// proxy still holds reaches a backend. A plugin, the tenant row filter,
    /// OADS hook, or any active hook for a statement it cannot read refuses.
    #[cfg(any(
        feature = "wasm-plugins",
        feature = "multi-tenancy",
        feature = "query-rewriting",
        feature = "oads"
    ))]
    Refuse {
        sqlstate: std::borrow::Cow<'static, str>,
        reason: String,
    },
}

/// What the plugin hooks saw of one prepared statement at its `Parse`, kept
/// to run them on the same text when a later cycle executes it.
#[cfg(feature = "wasm-plugins")]
#[derive(Clone, Debug, PartialEq, Eq)]
struct StmtTexts {
    /// The client's statement text: what the first plugin hook reads.
    client: Box<str>,
    /// The text the pre-query and rewrite plugins left, when they changed
    /// it: what the route hook reads. `None`: the client's text.
    after_plugin: Option<Box<str>>,
}

#[cfg(feature = "wasm-plugins")]
impl StmtTexts {
    fn new(client: &str, after_plugin: Option<String>) -> Self {
        Self {
            client: client.into(),
            after_plugin: after_plugin.map(String::into_boxed_str),
        }
    }
}

/// The session's unnamed statement as the plugin hooks can read it.
#[cfg(feature = "wasm-plugins")]
#[derive(Debug)]
enum UnnamedTexts {
    /// None Parsed, or destroyed since.
    Absent,
    /// Its text is not UTF-8.
    Unreadable,
    /// What the hooks saw at its `Parse`.
    Read(StmtTexts),
}

/// The texts an execution of a prepared statement is checked on.
#[cfg(feature = "wasm-plugins")]
struct ExecTexts<'a> {
    client: &'a str,
    after_plugin: &'a str,
}

#[cfg(feature = "wasm-plugins")]
impl<'a> ExecTexts<'a> {
    fn of(texts: &'a StmtTexts) -> Self {
        Self {
            client: &texts.client,
            after_plugin: texts.after_plugin.as_deref().unwrap_or(&texts.client),
        }
    }

    fn same(sql: &'a str) -> Self {
        Self {
            client: sql,
            after_plugin: sql,
        }
    }
}

/// What [`ProxyServer::gate_parse`] decided for one `Parse`.
struct ParseVerdict {
    gate: StmtGate,
    route: RouteOverride,
    /// The plugins' rewrite of the client's text, if any.
    #[cfg(feature = "wasm-plugins")]
    plugin_rewrite: Option<String>,
    /// A plugin's cached result for the statement, if any.
    #[cfg(feature = "wasm-plugins")]
    cached: Option<Vec<u8>>,
}

/// What the plugin hooks decided for a `Parse`'s statement.
#[cfg(feature = "wasm-plugins")]
struct PluginVerdict {
    /// The text the pre-query and rewrite plugins left, when they changed it.
    rewritten: Option<String>,
    /// The route plugin's override.
    route: RouteOverride,
    /// A plugin's cached result.
    cached: Option<Vec<u8>>,
}

#[cfg(feature = "wasm-plugins")]
impl Default for PluginVerdict {
    fn default() -> Self {
        Self {
            rewritten: None,
            route: RouteOverride::None,
            cached: None,
        }
    }
}

/// A plugin's answer to an extended cycle as the client loop keeps it: the
/// whole reply, and the unnamed `Parse` the client sent with the cycle.
pub(super) type PluginCycleAnswer = (Vec<u8>, Option<(bytes::Bytes, bytes::Bytes)>);

/// How a batch routes: `(is_write, forced node, standby hint)`.
#[cfg(all(test, feature = "multi-tenancy", feature = "wasm-plugins"))]
pub(super) type BatchRoute = (bool, Option<String>, bool);

/// An extended cycle a plugin's cached result answered
/// ([`ProxyServer::plugin_cycle_reply`]).
#[cfg(feature = "wasm-plugins")]
pub(super) struct PluginCycleReply {
    /// The whole reply, `ReadyForQuery` included.
    pub(super) reply: Vec<u8>,
    /// The unnamed `Parse` the client sent with the cycle (and its
    /// signature): the client's unnamed statement is now one no backend
    /// holds. `None` when the cycle executed a statement prepared before.
    pub(super) parsed_unnamed: Option<(bytes::Bytes, bytes::Bytes)>,
}

/// Cycle-wide routing facts accumulated across every `Parse` and `Bind`
/// of an extended-protocol cycle (`PX-F11`).
///
/// Ensures a multi-statement or `Parse`-less extended cycle that contains any
/// write (e.g. `Parse("s1", "SELECT 1") + Parse("s2", "INSERT ...")` or
/// `Bind("p1", "read") + Bind("p2", "write")`) always routes with
/// `is_write = true` to the primary, records read-your-writes timestamps, and
/// honours routing hints placed on later `Parse`s or bound statements.
#[derive(Debug, Default, Clone)]
pub(super) struct CycleRoute {
    pub(super) has_write: bool,
    pub(super) hint_override: RouteOverride,
    pub(super) hint_branch: Option<String>,
    pub(super) hint_min_lsn: Option<u64>,
    pub(super) hint_max_lag: Option<Duration>,
}

impl CycleRoute {
    pub(super) fn has_hints(&self) -> bool {
        !matches!(self.hint_override, RouteOverride::None)
            || self.hint_branch.is_some()
            || self.hint_min_lsn.is_some()
            || self.hint_max_lag.is_some()
    }

    pub(super) fn observe_parse(&mut self, facts: &PreparedStmtFacts, state: &Arc<ServerState>) {
        #[cfg(feature = "routing-hints")]
        if let (Some(parser), Some(sql)) = (state.hint_parser.as_ref(), facts.sql()) {
            let hints = parser.parse(sql);
            if !hints.is_empty() {
                let stripped = parser.strip(sql);
                let core = crate::protocol::skip_leading_comments(&stripped);
                let is_write = ProxyServer::is_write_query(core)
                    || crate::protocol::leads_with_keyword(core.as_bytes(), "MERGE")
                    || crate::protocol::leads_with_keyword(core.as_bytes(), "CALL")
                    || crate::protocol::leads_with_keyword(core.as_bytes(), "DO");
                self.has_write |= is_write;
                self.fold_hint_override(ProxyServer::hint_to_override(&hints));
                if self.hint_branch.is_none() {
                    self.hint_branch = hints.branch.clone();
                }
                if let Some(lsn) = hints.min_lsn {
                    self.hint_min_lsn = Some(self.hint_min_lsn.map_or(lsn, |cur| cur.max(lsn)));
                }
                if !is_write {
                    let bounded = Duration::from_millis(
                        state.live_config.load().routing_hints.bounded_max_lag_ms,
                    );
                    if let Some(lag) = ProxyServer::hint_max_lag(&hints, bounded) {
                        self.hint_max_lag = Some(self.hint_max_lag.map_or(lag, |cur| cur.min(lag)));
                    }
                }
                return;
            }
        }
        let _ = state;
        self.has_write |= facts.is_write();
    }

    pub(super) fn observe_bind(&mut self, facts: Option<&Arc<PreparedStmtFacts>>) {
        if let Some(facts) = facts {
            self.has_write |= facts.is_write();
        }
    }

    #[cfg(feature = "routing-hints")]
    fn fold_hint_override(&mut self, next: RouteOverride) {
        use RouteOverride as R;
        self.hint_override = match (std::mem::take(&mut self.hint_override), next) {
            (R::None, next) => next,
            (current, R::None) => current,
            (R::Primary, R::Primary | R::Standby | R::Tag(_))
            | (R::Standby | R::Tag(_), R::Primary) => R::Primary,
            (R::Standby, R::Standby) => R::Standby,
            (R::Tag(tag), R::Standby) | (R::Standby, R::Tag(tag)) => R::Tag(tag),
            (R::Tag(a), R::Tag(_)) => R::Tag(a),
            (R::Node(a), _) => R::Node(a),
            (_, R::Node(b)) => R::Node(b),
            #[cfg(feature = "wasm-plugins")]
            (current, _) => current,
        };
    }
}

#[cfg(feature = "wasm-plugins")]
type OriginalStmtEntry = (Box<str>, StmtTexts);

/// The OADS part of [`ExtHooks`].
#[cfg(feature = "oads")]
#[derive(Default)]
struct OadsExtState {
    /// Synthetic reply produced by an OADS hook during `Parse` (carrying the
    /// prepared statement name) or `Bind` (`None`).
    reply: Option<(Option<String>, crate::oads::wire::OadsSyntheticResult)>,
    /// Synthetic OADS replies stashed at prepare-only `Parse` cycles, consumed
    /// by the subsequent `Bind` + `Execute` cycle without re-running `pre_query`.
    prepared_replies: HashMap<String, crate::oads::wire::OadsSyntheticResult>,
    /// Client SQL of the unnamed statement last Parsed, for OADS `Bind` checks.
    unnamed_sql: Option<String>,
}

/// The session's hook state between the messages of an extended cycle.
pub(super) struct ExtHooks {
    /// The route plugin's answer for the first `Parse` of the open cycle,
    /// which the cycle is routed by (`pending_route_sql`).
    pub(super) route: RouteOverride,
    /// The open cycle Parsed the unnamed statement: its hooks ran then.
    parsed_unnamed: bool,
    /// The unnamed statement as last Parsed, for a `Bind` of it in a later
    /// cycle (also when a plugin is loaded only after the Parse).
    #[cfg(feature = "wasm-plugins")]
    unnamed: UnnamedTexts,
    /// Named statements whose registered text is not the client's: the
    /// registered text, and what the plugin hooks saw at the `Parse`.
    #[cfg(feature = "wasm-plugins")]
    originals: HashMap<String, OriginalStmtEntry>,
    /// Undo snapshot for `unnamed` while `tr.tx_aborted` is active (`PX-F10`).
    #[cfg(feature = "wasm-plugins")]
    unnamed_undo: Option<UnnamedTexts>,
    /// Undo log for `originals` writes while `tr.tx_aborted` is active (`PX-F10`).
    #[cfg(feature = "wasm-plugins")]
    originals_undo: Vec<(String, Option<OriginalStmtEntry>)>,
    /// The pre-query plugin's cached result for a statement of the open
    /// cycle (at its `Parse`, or at the `Bind` executing it): what
    /// [`ProxyServer::plugin_cycle_reply`] may answer the cycle with.
    #[cfg(feature = "wasm-plugins")]
    cached: Option<Vec<u8>>,
    /// Boxed per-session OADS extended-protocol state; `None` until OADS runs,
    /// keeping `ExtHooks` (and `handle_client`'s async frame) compact when idle.
    #[cfg(feature = "oads")]
    oads: Option<Box<OadsExtState>>,
}

impl ExtHooks {
    pub(super) fn new() -> Self {
        Self {
            route: RouteOverride::None,
            parsed_unnamed: false,
            #[cfg(feature = "wasm-plugins")]
            unnamed: UnnamedTexts::Absent,
            #[cfg(feature = "wasm-plugins")]
            originals: HashMap::new(),
            #[cfg(feature = "wasm-plugins")]
            unnamed_undo: None,
            #[cfg(feature = "wasm-plugins")]
            originals_undo: Vec::new(),
            #[cfg(feature = "wasm-plugins")]
            cached: None,
            #[cfg(feature = "oads")]
            oads: None,
        }
    }

    #[cfg(feature = "oads")]
    fn oads_state_mut(&mut self) -> &mut OadsExtState {
        self.oads.get_or_insert_with(Default::default)
    }

    /// Whether a synthetic OADS reply is pending for the open cycle.
    #[cfg(feature = "oads")]
    #[inline]
    pub(super) fn has_oads_reply(&self) -> bool {
        self.oads.as_ref().is_some_and(|o| o.reply.is_some())
    }

    /// Build the synthetic PG extended-protocol wire reply for the open cycle
    /// and stash prepare-only replies for the subsequent `Bind` + `Execute`.
    #[cfg(feature = "oads")]
    #[inline(never)]
    pub(super) fn build_oads_extended_reply(
        &mut self,
        batch: &[u8],
        held_unnamed: bool,
        status_before: u8,
    ) -> Option<Vec<u8>> {
        let oads = self.oads.as_mut()?;
        let (parsed_stmt_name, synth) = oads.reply.take()?;
        let mut has_parse = held_unnamed;
        let mut has_describe_stmt = false;
        let mut has_bind = false;
        let mut has_describe_portal = false;
        let mut has_execute = false;
        let mut at = 0usize;
        while at + 5 <= batch.len() {
            let msg_type = batch[at];
            let len =
                u32::from_be_bytes([batch[at + 1], batch[at + 2], batch[at + 3], batch[at + 4]])
                    as usize;
            match msg_type {
                b'P' => has_parse = true,
                b'B' => has_bind = true,
                b'E' => has_execute = true,
                b'D' => match batch.get(at + 5) {
                    Some(b'S') => has_describe_stmt = true,
                    Some(b'P') => has_describe_portal = true,
                    _ => {}
                },
                _ => {}
            }
            let Some(next) = at.checked_add(1).and_then(|v| v.checked_add(len)) else {
                break;
            };
            at = next;
        }
        if !has_bind && !has_execute {
            oads.prepared_replies
                .insert(parsed_stmt_name.unwrap_or_default(), synth.clone());
        }
        Some(synth.encode_pg_extended_reply(
            has_parse,
            has_describe_stmt,
            has_bind,
            has_describe_portal,
            has_execute,
            status_before,
        ))
    }

    /// The pre-query plugin's cached result for the open cycle's statement.
    #[cfg(feature = "wasm-plugins")]
    pub(super) fn cached(&self) -> Option<&[u8]> {
        self.cached.as_deref()
    }

    /// Whether the route plugin answered for a statement of the open cycle
    /// (its answer, [`ExtHooks::route`], routes the cycle).
    pub(super) fn routes(&self) -> bool {
        !matches!(self.route, RouteOverride::None)
    }

    /// The cycle ended (its `Sync` was answered).
    pub(super) fn end_cycle(&mut self) {
        self.route = RouteOverride::None;
        self.parsed_unnamed = false;
        #[cfg(feature = "wasm-plugins")]
        {
            self.cached = None;
        }
        #[cfg(feature = "oads")]
        if let Some(oads) = self.oads.as_mut() {
            oads.reply = None;
        }
    }

    /// The named statement `name` was deallocated.
    pub(super) fn forget(&mut self, name: &str) {
        #[cfg(feature = "wasm-plugins")]
        if !self.originals.is_empty() {
            self.originals.remove(name);
        }
        #[cfg(feature = "oads")]
        if let Some(oads) = self.oads.as_mut() {
            oads.prepared_replies.remove(name);
        }
        let _ = name;
    }

    /// The session's unnamed statement was destroyed (`Query`, `Close('S', "")`,
    /// or a refused unnamed `Parse`).
    pub(super) fn clear_unnamed(&mut self) {
        #[cfg(feature = "wasm-plugins")]
        {
            self.unnamed = UnnamedTexts::Absent;
        }
        #[cfg(feature = "oads")]
        if let Some(oads) = self.oads.as_mut() {
            oads.unnamed_sql = None;
        }
    }

    /// Roll back `Parse` updates recorded during `tr.tx_aborted` when the
    /// aborted-transaction emulation answered `25P02` without forwarding (`PX-F10`).
    pub(super) fn rollback_aborted(&mut self) {
        #[cfg(feature = "wasm-plugins")]
        {
            if let Some(prev) = self.unnamed_undo.take() {
                self.unnamed = prev;
            }
            if !self.originals_undo.is_empty() {
                ProxyServer::undo_map_writes(
                    &mut self.originals,
                    std::mem::take(&mut self.originals_undo),
                );
            }
        }
    }

    /// Discard any pending `tr.tx_aborted` undo entries once a cycle ends or forwards.
    pub(super) fn clear_aborted_undo(&mut self) {
        #[cfg(feature = "wasm-plugins")]
        {
            self.unnamed_undo = None;
            self.originals_undo.clear();
        }
    }

    /// Run the hooks on `msg`. `defines` and `registry` are the named
    /// statements the open cycle Parsed and the session's registered ones.
    pub(super) async fn on_message(
        &mut self,
        msg: &Message,
        defines: &[String],
        registry: &HashMap<String, bytes::Bytes>,
        record_aborted_undo: bool,
        session: &Arc<ClientSession>,
        state: &Arc<ServerState>,
    ) -> StmtGate {
        #[cfg(not(feature = "wasm-plugins"))]
        let _ = record_aborted_undo;
        match msg.msg_type {
            MessageType::Parse => {
                // A malformed Parse cannot be inspected by active hooks.
                let Some((name, text)) = ProxyServer::parse_name_and_text(&msg.payload) else {
                    return ProxyServer::unreadable_statement(state);
                };
                let Ok(sql) = std::str::from_utf8(text) else {
                    let gate = ProxyServer::unreadable_statement(state);
                    // Forwarded while no hook is active: a plugin loaded
                    // later cannot read it at its Bind either.
                    #[cfg(feature = "wasm-plugins")]
                    if name.is_empty() && matches!(gate, StmtGate::Pass) {
                        self.keep_unnamed(UnnamedTexts::Unreadable, record_aborted_undo);
                    }
                    return gate;
                };
                let mut verdict = ProxyServer::gate_parse(sql, session, state).await;
                #[cfg(any(
                    feature = "wasm-plugins",
                    feature = "multi-tenancy",
                    feature = "query-rewriting",
                    feature = "oads"
                ))]
                if matches!(verdict.gate, StmtGate::Refuse { .. }) {
                    return verdict.gate;
                }
                #[cfg(feature = "oads")]
                if state.oads_active() {
                    if let Some(gate) =
                        Box::pin(self.run_oads_parse(name, sql, &mut verdict, session, state)).await
                    {
                        return gate;
                    }
                }
                // Every statement of the cycle has its say in where the cycle
                // runs, not only the first one.
                let route = std::mem::replace(&mut verdict.route, RouteOverride::None);
                #[cfg(feature = "wasm-plugins")]
                if let Err(conflict) = self.combine_route(route) {
                    return conflict;
                }
                #[cfg(not(feature = "wasm-plugins"))]
                let _ = route;
                if name.is_empty() {
                    self.parsed_unnamed = true;
                    #[cfg(feature = "oads")]
                    if state.oads_active() {
                        self.oads_state_mut().unnamed_sql = Some(sql.to_string());
                    }
                }
                #[cfg(feature = "wasm-plugins")]
                {
                    self.cached = verdict.cached.take();
                    self.remember_texts(name, sql, &verdict, record_aborted_undo, state);
                }
                verdict.gate
            }
            #[cfg(any(feature = "wasm-plugins", feature = "oads"))]
            MessageType::Bind if ProxyServer::execution_hooks_on(state) => {
                #[cfg(feature = "oads")]
                if state.oads_active() {
                    if let Some(gate) =
                        Box::pin(self.run_oads_bind(msg, defines, registry, session, state)).await
                    {
                        return gate;
                    }
                }
                #[cfg(feature = "wasm-plugins")]
                {
                    let texts = match ProxyServer::bind_stmt_ref(&msg.payload) {
                        // Parsed in this cycle: its hooks ran at the Parse.
                        Some(name) if defines.iter().any(|d| d == name) => return StmtGate::Pass,
                        Some(name) => {
                            // No statement of that name: the backend answers 26000.
                            let Some(parse) = registry.get(name) else {
                                return StmtGate::Pass;
                            };
                            let Some(registered) = ProxyServer::parse_msg_sql(parse) else {
                                return ProxyServer::unreadable_statement(state);
                            };
                            match self.originals.get(name) {
                                Some((text, texts)) if &**text == registered => {
                                    ExecTexts::of(texts)
                                }
                                _ => ExecTexts::same(registered),
                            }
                        }
                        None if self.parsed_unnamed => return StmtGate::Pass,
                        None => match &self.unnamed {
                            UnnamedTexts::Read(texts) => ExecTexts::of(texts),
                            UnnamedTexts::Unreadable => {
                                return ProxyServer::unreadable_statement(state);
                            }
                            // Nothing Parsed: the backend answers the Bind.
                            UnnamedTexts::Absent => return StmtGate::Pass,
                        },
                    };
                    match ProxyServer::gate_execution(&texts, session, state) {
                        // The route plugin's answer for this execution routes the
                        // cycle with the others'.
                        Ok((route, cached)) => {
                            self.cached = cached;
                            match self.combine_route(route) {
                                Ok(()) => StmtGate::Pass,
                                Err(conflict) => conflict,
                            }
                        }
                        Err(refusal) => refusal,
                    }
                }
                #[cfg(not(feature = "wasm-plugins"))]
                StmtGate::Pass
            }
            _ => {
                let _ = (defines, registry);
                StmtGate::Pass
            }
        }
    }

    /// Fold one statement's route plugin answer into the cycle's: a cycle
    /// runs on one connection, so the answers must agree. `primary` wins over
    /// `standby`; a `node` wins over `standby` and must be the same node as
    /// any other `node`; a `node` next to `primary` (or another node) cannot
    /// be honoured and refuses the cycle (42000) rather than run a statement
    /// where its plugin did not send it.
    #[cfg(feature = "wasm-plugins")]
    fn combine_route(&mut self, next: RouteOverride) -> std::result::Result<(), StmtGate> {
        use RouteOverride as R;
        let combined = match (std::mem::replace(&mut self.route, R::None), next) {
            (R::None, next) => next,
            (current, R::None) => current,
            (R::Primary, R::Primary | R::Standby) | (R::Standby, R::Primary) => R::Primary,
            (R::Standby, R::Standby) => R::Standby,
            (R::Node(a), R::Node(b)) if a == b => R::Node(a),
            (R::Node(node), R::Standby) | (R::Standby, R::Node(node)) => R::Node(node),
            (R::Branch(a), R::Branch(b)) if a == b => R::Branch(a),
            #[cfg(feature = "routing-hints")]
            (R::Primary, R::Tag(_)) | (R::Tag(_), R::Primary) => R::Primary,
            #[cfg(feature = "routing-hints")]
            (R::Tag(tag), R::Standby) | (R::Standby, R::Tag(tag)) => R::Tag(tag),
            #[cfg(feature = "routing-hints")]
            (R::Tag(a), R::Tag(b)) if a == b => R::Tag(a),
            (current, next) => {
                tracing::info!(
                    first = ?current,
                    then = ?next,
                    "route plugin sent statements of one extended cycle to different targets"
                );
                return Err(StmtGate::Refuse {
                    sqlstate: std::borrow::Cow::Borrowed("42000"),
                    reason: format!(
                        "Query blocked by route plugin: the statements of one extended-protocol \
                         cycle were routed to different targets ({current:?}, then {next:?}); \
                         send them in separate cycles"
                    ),
                });
            }
        };
        self.route = combined;
        Ok(())
    }

    /// Keep what the plugin hooks saw of the statement a `Parse` that passed
    /// them defines: always for the unnamed statement (the proxy holds no
    /// other copy of its client text), for a named one only when the text
    /// registered for it is not the client's (else the registry has it).
    #[cfg(feature = "wasm-plugins")]
    fn remember_texts(
        &mut self,
        name: &[u8],
        sql: &str,
        verdict: &ParseVerdict,
        record_aborted_undo: bool,
        state: &ServerState,
    ) {
        if name.is_empty() {
            let texts = StmtTexts::new(sql, verdict.plugin_rewrite.clone());
            self.keep_unnamed(UnnamedTexts::Read(texts), record_aborted_undo);
            return;
        }
        let name = String::from_utf8_lossy(name);
        match &verdict.gate {
            StmtGate::Rewrite(registered) => {
                // Bounded with the registry it shadows.
                if self.originals.len() < state.limits.max_prepared_statements
                    || self.originals.contains_key(name.as_ref())
                {
                    let key = name.into_owned();
                    let previous = self.originals.insert(
                        key.clone(),
                        (
                            registered.as_str().into(),
                            StmtTexts::new(sql, verdict.plugin_rewrite.clone()),
                        ),
                    );
                    if record_aborted_undo {
                        self.originals_undo.push((key, previous));
                    }
                }
            }
            _ => {
                if !self.originals.is_empty() {
                    if let Some(previous) = self.originals.remove(name.as_ref()) {
                        if record_aborted_undo {
                            self.originals_undo
                                .push((name.into_owned(), Some(previous)));
                        }
                    }
                }
            }
        }
    }

    /// `texts` are the unnamed statement's from here on.
    #[cfg(feature = "wasm-plugins")]
    fn keep_unnamed(&mut self, texts: UnnamedTexts, record_aborted_undo: bool) {
        let previous = std::mem::replace(&mut self.unnamed, texts);
        if record_aborted_undo && self.unnamed_undo.is_none() {
            self.unnamed_undo = Some(previous);
        }
    }

    #[cfg(feature = "oads")]
    #[inline(never)]
    async fn run_oads_parse(
        &mut self,
        name: &[u8],
        sql: &str,
        verdict: &mut ParseVerdict,
        session: &Arc<ClientSession>,
        state: &Arc<ServerState>,
    ) -> Option<StmtGate> {
        let reg = state.load_oads()?;
        if !reg.has_query_pipeline() {
            return None;
        }
        let effective_sql = match &verdict.gate {
            StmtGate::Rewrite(s) => s.as_str(),
            _ => sql,
        };
        if let Some(guc) = crate::oads::maybe_handle_oads_guc(effective_sql, &session.oads_session)
        {
            match guc {
                crate::oads::OadsGucOutcome::Reply(synth) => {
                    let stmt_name = String::from_utf8_lossy(name).into_owned();
                    if name.is_empty() {
                        self.parsed_unnamed = true;
                    }
                    let oads = self.oads_state_mut();
                    oads.reply = Some((Some(stmt_name), synth));
                    if name.is_empty() {
                        oads.unnamed_sql = Some(sql.to_string());
                    }
                    return Some(StmtGate::Pass);
                }
                crate::oads::OadsGucOutcome::Refuse(refusal) => {
                    return Some(StmtGate::Refuse {
                        sqlstate: std::borrow::Cow::Owned(refusal.sqlstate),
                        reason: refusal.message,
                    });
                }
            }
        }
        let ctx = session
            .oads_session
            .request_context(crate::oads::OadsProtocol::PgExtended, HashMap::new());
        let (action, exec) = reg.run_pre_query_pipeline(&ctx, effective_sql).await;
        match action {
            crate::oads::OadsPreQueryAction::Refuse(refusal) => {
                return Some(StmtGate::Refuse {
                    sqlstate: std::borrow::Cow::Owned(refusal.sqlstate),
                    reason: refusal.message,
                });
            }
            crate::oads::OadsPreQueryAction::Reply(synth) => {
                let stmt_name = String::from_utf8_lossy(name).into_owned();
                if name.is_empty() {
                    self.parsed_unnamed = true;
                }
                let oads = self.oads_state_mut();
                oads.reply = Some((Some(stmt_name), synth));
                if name.is_empty() {
                    oads.unnamed_sql = Some(sql.to_string());
                }
                let outcome = crate::oads::OadsQueryOutcome {
                    sql: exec.effective_sql.clone(),
                    tables: exec.tables.clone(),
                    command_tag: String::new(),
                    rows: 0,
                    elapsed_us: 0,
                    lsn: state.latest_primary_lsn.load(Ordering::Acquire),
                    error: None,
                };
                let _ = reg.finish_query_pipeline(&ctx, exec, &outcome).await;
                return Some(StmtGate::Pass);
            }
            crate::oads::OadsPreQueryAction::Rewrite(new_sql) => {
                *session.oads_session.current_stmt_name.write() =
                    Some(String::from_utf8_lossy(name).into_owned());
                session
                    .oads_session
                    .set_current_statement(exec.effective_sql.clone(), exec.tables.clone());
                *session.oads_session.active_exec.write() = Some(exec);
                session.tr_replay_tainted.store(true, Ordering::Relaxed);
                verdict.gate = StmtGate::Rewrite(new_sql);
            }
            crate::oads::OadsPreQueryAction::RouteBranch(branch) => {
                *session.oads_session.current_stmt_name.write() =
                    Some(String::from_utf8_lossy(name).into_owned());
                *session.oads_session.pending_branch.write() = Some(branch);
                session
                    .oads_session
                    .set_current_statement(exec.effective_sql.clone(), exec.tables.clone());
                *session.oads_session.active_exec.write() = Some(exec);
            }
            crate::oads::OadsPreQueryAction::Forward => {
                if ProxyServer::is_write_query(&exec.effective_sql) {
                    reg.invalidate_sem_cache_tables(&exec.tables);
                }
                *session.oads_session.current_stmt_name.write() =
                    Some(String::from_utf8_lossy(name).into_owned());
                session
                    .oads_session
                    .set_current_statement(exec.effective_sql.clone(), exec.tables.clone());
                *session.oads_session.active_exec.write() = Some(exec);
            }
        }
        None
    }

    #[cfg(feature = "oads")]
    #[inline(never)]
    async fn run_oads_bind(
        &mut self,
        msg: &Message,
        defines: &[String],
        registry: &HashMap<String, bytes::Bytes>,
        session: &Arc<ClientSession>,
        state: &Arc<ServerState>,
    ) -> Option<StmtGate> {
        let reg = state.load_oads()?;
        if !reg.has_query_pipeline() {
            return None;
        }
        let stmt_ref = ProxyServer::bind_stmt_ref(&msg.payload);
        *session.oads_session.current_stmt_name.write() = Some(stmt_ref.unwrap_or("").to_string());
        let same_cycle = match stmt_ref {
            Some(name) => defines.iter().any(|d| d == name),
            None => self.parsed_unnamed,
        };
        if !same_cycle {
            let key = stmt_ref.unwrap_or("");
            if let Some(synth) = self
                .oads
                .as_mut()
                .and_then(|o| o.prepared_replies.remove(key))
            {
                self.oads_state_mut().reply = Some((None, synth));
                return Some(StmtGate::Pass);
            }
        }
        let bound_sql = match stmt_ref {
            Some(name) if defines.iter().any(|d| d == name) => None,
            Some(name) => registry
                .get(name)
                .and_then(|p| ProxyServer::parse_msg_sql(p))
                .map(str::to_string),
            None if self.parsed_unnamed => None,
            None => self.oads.as_ref().and_then(|o| o.unnamed_sql.clone()),
        };
        if let Some(sql) = bound_sql {
            let ctx = session
                .oads_session
                .request_context(crate::oads::OadsProtocol::PgExtended, HashMap::new());
            let (action, exec) = reg.run_pre_query_pipeline(&ctx, &sql).await;
            match action {
                crate::oads::OadsPreQueryAction::Refuse(refusal) => {
                    return Some(StmtGate::Refuse {
                        sqlstate: std::borrow::Cow::Owned(refusal.sqlstate),
                        reason: refusal.message,
                    });
                }
                crate::oads::OadsPreQueryAction::Reply(synth) => {
                    self.oads_state_mut().reply = Some((None, synth));
                    let outcome = crate::oads::OadsQueryOutcome {
                        sql: exec.effective_sql.clone(),
                        tables: exec.tables.clone(),
                        command_tag: String::new(),
                        rows: 0,
                        elapsed_us: 0,
                        lsn: state.latest_primary_lsn.load(Ordering::Acquire),
                        error: None,
                    };
                    let _ = reg.finish_query_pipeline(&ctx, exec, &outcome).await;
                    return Some(StmtGate::Pass);
                }
                crate::oads::OadsPreQueryAction::RouteBranch(branch) => {
                    *session.oads_session.pending_branch.write() = Some(branch);
                    session
                        .oads_session
                        .set_current_statement(exec.effective_sql.clone(), exec.tables.clone());
                    *session.oads_session.active_exec.write() = Some(exec);
                }
                _ => {
                    if ProxyServer::is_write_query(&exec.effective_sql) {
                        reg.invalidate_sem_cache_tables(&exec.tables);
                    }
                    session
                        .oads_session
                        .set_current_statement(exec.effective_sql.clone(), exec.tables.clone());
                    *session.oads_session.active_exec.write() = Some(exec);
                }
            }
        }
        None
    }
}

impl ProxyServer {
    /// Whether any statement hook is configured, so the extended path runs
    /// [`ExtHooks::on_message`] at all. Decided once per session: the plugin
    /// manager, the rewriter and the tenant manager exist from startup or
    /// never.
    pub(super) fn extended_hooks_on(state: &ServerState) -> bool {
        let on = false;
        #[cfg(feature = "wasm-plugins")]
        let on = on || state.plugin_manager.is_some();
        #[cfg(feature = "query-rewriting")]
        let on = on || state.rewriter.is_some();
        #[cfg(feature = "multi-tenancy")]
        let on = on || state.tenant_manager.is_some();
        #[cfg(feature = "oads")]
        let on = on || state.oads_active();
        let _ = state;
        on
    }

    /// Whether a plugin or OADS hook that decides per execution (pre-query,
    /// rewrite, route) is loaded now.
    #[cfg(any(
        feature = "wasm-plugins",
        feature = "multi-tenancy",
        feature = "query-rewriting",
        feature = "oads"
    ))]
    fn execution_hooks_on(state: &ServerState) -> bool {
        #[cfg(feature = "wasm-plugins")]
        if state
            .plugin_manager
            .as_ref()
            .is_some_and(|pm| pm.has_execution_hook())
        {
            return true;
        }
        #[cfg(feature = "oads")]
        if state.oads_active()
            && state
                .oads
                .load()
                .as_ref()
                .is_some_and(|r| r.has_query_pipeline())
        {
            return true;
        }
        let _ = state;
        false
    }

    /// Whether a hook that reads statement text is active now: a pre-query,
    /// rewrite or route plugin, the query rewrite rules, the tenant row
    /// filter. A statement none of them can read (not UTF-8) is refused while
    /// one is.
    #[cfg(any(
        feature = "wasm-plugins",
        feature = "multi-tenancy",
        feature = "query-rewriting",
        feature = "oads"
    ))]
    pub(super) fn statement_hooks_active(state: &ServerState) -> bool {
        #[cfg(feature = "query-rewriting")]
        if state.rewriter.is_some() {
            return true;
        }
        #[cfg(feature = "multi-tenancy")]
        if state.tenant_manager.is_some() {
            return true;
        }
        Self::execution_hooks_on(state)
    }

    /// The verdict on a statement whose text is not UTF-8: refused while a
    /// hook that reads statement text is active, else forwarded as before.
    fn unreadable_statement(state: &ServerState) -> StmtGate {
        #[cfg(any(
            feature = "wasm-plugins",
            feature = "multi-tenancy",
            feature = "query-rewriting",
            feature = "oads"
        ))]
        if Self::statement_hooks_active(state) {
            tracing::info!("statement text is not UTF-8 while statement hooks are active; refused");
            return StmtGate::Refuse {
                sqlstate: std::borrow::Cow::Borrowed(UNREADABLE_SQLSTATE),
                reason: UNREADABLE_STATEMENT.to_string(),
            };
        }
        let _ = state;
        StmtGate::Pass
    }

    /// The statement name and text of a `Parse` payload, `None` when either
    /// C string is unterminated.
    pub(super) fn parse_name_and_text(payload: &[u8]) -> Option<(&[u8], &[u8])> {
        let name_end = memchr::memchr(0, payload)?;
        let rest = &payload[name_end + 1..];
        let text_end = memchr::memchr(0, rest)?;
        Some((&payload[..name_end], &rest[..text_end]))
    }

    /// The `Parse` message `msg` with `sql` as its statement text: same
    /// name, same declared parameter types.
    pub(super) fn parse_with_sql(msg: &Message, sql: &str) -> Message {
        let name_end = msg.payload.iter().position(|&b| b == 0).unwrap_or(0);
        let rest = &msg.payload[(name_end + 1).min(msg.payload.len())..];
        let params = rest
            .iter()
            .position(|&b| b == 0)
            .map_or(&[][..], |end| &rest[end + 1..]);
        let mut payload = BytesMut::with_capacity(name_end + 1 + sql.len() + 1 + params.len());
        payload.extend_from_slice(&msg.payload[..name_end]);
        payload.put_u8(0);
        payload.extend_from_slice(sql.as_bytes());
        payload.put_u8(0);
        payload.extend_from_slice(params);
        Message::new(MessageType::Parse, payload)
    }

    /// The hooks of a statement entering through a `Parse`, in the simple
    /// path's order: pre-query, rewrite and route plugins, rewrite rules,
    /// tenant row filter. Also returns the route plugin's override and the
    /// plugins' rewrite.
    async fn gate_parse(
        sql: &str,
        session: &Arc<ClientSession>,
        state: &Arc<ServerState>,
    ) -> ParseVerdict {
        let text = std::borrow::Cow::Borrowed(sql);

        #[cfg(feature = "wasm-plugins")]
        let (text, route, plugin_rewrite, cached) = match Self::gate_plugins(&text, session, state)
        {
            Ok(PluginVerdict {
                rewritten: Some(rewritten),
                route,
                cached,
            }) => (
                std::borrow::Cow::Owned(rewritten.clone()),
                route,
                Some(rewritten),
                cached,
            ),
            Ok(PluginVerdict {
                rewritten: None,
                route,
                cached,
            }) => (text, route, None, cached),
            Err(refusal) => {
                return ParseVerdict {
                    gate: refusal,
                    route: RouteOverride::None,
                    plugin_rewrite: None,
                    cached: None,
                }
            }
        };
        #[cfg(not(feature = "wasm-plugins"))]
        let route = RouteOverride::None;

        #[cfg(feature = "query-rewriting")]
        let text = {
            let rewritten = state.rewriter.as_ref().and_then(|rw| match rw.rewrite(&text) {
                Ok(res) if res.was_rewritten() => {
                    tracing::debug!(target: "helios::rewrite", rules = ?res.rules_applied, "extended statement rewritten");
                    Some(res.query().to_string())
                }
                _ => None,
            });
            rewritten.map_or(text, std::borrow::Cow::Owned)
        };

        #[cfg(feature = "multi-tenancy")]
        let text = match state.tenant_manager.as_ref() {
            Some(tm) => {
                let verdict = Self::tenant_statement(tm, &text, session).await;
                match verdict {
                    TenantStatement::Refused(reason) => {
                        tracing::info!(target: "helios::tenant", reason = %reason, "tenant statement refused");
                        return ParseVerdict {
                            gate: StmtGate::Refuse {
                                sqlstate: std::borrow::Cow::Borrowed(
                                    crate::multi_tenancy::transformer::REFUSAL_SQLSTATE,
                                ),
                                reason: reason.into_owned(),
                            },
                            route: RouteOverride::None,
                            #[cfg(feature = "wasm-plugins")]
                            plugin_rewrite: None,
                            #[cfg(feature = "wasm-plugins")]
                            cached: None,
                        };
                    }
                    TenantStatement::Filtered(filtered) => std::borrow::Cow::Owned(filtered),
                    TenantStatement::Unchanged => text,
                }
            }
            None => text,
        };

        let _ = (session, state);
        let gate = match text {
            std::borrow::Cow::Borrowed(_) => StmtGate::Pass,
            std::borrow::Cow::Owned(rewritten) => StmtGate::Rewrite(rewritten),
        };
        // A cached result answers the statement the client sent; one the
        // rewrite rules or the row filter changed is not that statement.
        #[cfg(feature = "wasm-plugins")]
        let cached = cached.filter(|_| matches!(gate, StmtGate::Pass));
        ParseVerdict {
            gate,
            route,
            #[cfg(feature = "wasm-plugins")]
            plugin_rewrite,
            #[cfg(feature = "wasm-plugins")]
            cached,
        }
    }

    /// The plugin hooks on a `Parse`'s SQL: the pre-query hook, then the
    /// rewrite hook on the statement the first one left (their rewrite or
    /// cached result is returned, a Block refuses), then the route hook on
    /// the statement both left.
    #[cfg(feature = "wasm-plugins")]
    fn gate_plugins(
        sql: &str,
        session: &Arc<ClientSession>,
        state: &Arc<ServerState>,
    ) -> std::result::Result<PluginVerdict, StmtGate> {
        let Some(pm) = state.plugin_manager.as_ref() else {
            return Ok(PluginVerdict::default());
        };
        let mut rewritten = None;
        let mut cached = None;
        if pm.has_hook(HookType::PreQuery) {
            match pm.execute_pre_query(&Self::build_query_context(sql, session, Some(state))) {
                PreQueryResult::Block(reason) => {
                    return Err(Self::plugin_refusal("plugin", &reason))
                }
                PreQueryResult::Rewrite(new_sql) => rewritten = Some(new_sql),
                // See the module comment for a cached result.
                PreQueryResult::Cached(bytes) => cached = Some(bytes),
                PreQueryResult::Continue => {}
            }
        }
        if cached.is_none() && pm.has_hook(HookType::Rewrite) {
            let active_sql = rewritten.as_deref().unwrap_or(sql);
            match pm.execute_rewrite(&Self::build_query_context(active_sql, session, Some(state))) {
                PreQueryResult::Block(reason) => {
                    return Err(Self::plugin_refusal("rewrite plugin", &reason))
                }
                PreQueryResult::Rewrite(new_sql) => rewritten = Some(new_sql),
                PreQueryResult::Cached(bytes) => cached = Some(bytes),
                PreQueryResult::Continue => {}
            }
        }
        let route = if pm.has_hook(HookType::Route) {
            let ctx = Self::build_query_context(
                rewritten.as_deref().unwrap_or(sql),
                session,
                Some(state),
            );
            match Self::route_result_override(pm.execute_route(&ctx)) {
                RouteOverride::Block(reason) => {
                    return Err(Self::plugin_refusal("route plugin", &reason))
                }
                route => route,
            }
        } else {
            RouteOverride::None
        };
        Ok(PluginVerdict {
            rewritten,
            route,
            cached,
        })
    }

    /// The plugin hooks on a prepared statement a `Bind` executes again: a
    /// Block refuses; so does, with `0A000`, a text left by the pre-query and
    /// rewrite hooks other than the one the statement was prepared with (the
    /// backend holds the earlier one). Returns the route plugin's answer,
    /// which routes the cycle with its other statements', and a plugin's
    /// cached result for this execution.
    #[cfg(feature = "wasm-plugins")]
    fn gate_execution(
        texts: &ExecTexts<'_>,
        session: &Arc<ClientSession>,
        state: &Arc<ServerState>,
    ) -> std::result::Result<(RouteOverride, Option<Vec<u8>>), StmtGate> {
        let mut route = RouteOverride::None;
        let mut cached = None;
        if let Some(pm) = state.plugin_manager.as_ref() {
            let mut rewritten: Option<String> = None;
            if pm.has_hook(HookType::PreQuery) {
                match pm.execute_pre_query(&Self::build_query_context(
                    texts.client,
                    session,
                    Some(state),
                )) {
                    PreQueryResult::Block(reason) => {
                        return Err(Self::plugin_refusal("plugin", &reason))
                    }
                    PreQueryResult::Rewrite(sql) => rewritten = Some(sql),
                    PreQueryResult::Cached(bytes) => cached = Some(bytes),
                    PreQueryResult::Continue => {}
                }
            }
            if cached.is_none() && pm.has_hook(HookType::Rewrite) {
                match pm.execute_rewrite(&Self::build_query_context(
                    rewritten.as_deref().unwrap_or(texts.client),
                    session,
                    Some(state),
                )) {
                    PreQueryResult::Block(reason) => {
                        return Err(Self::plugin_refusal("rewrite plugin", &reason))
                    }
                    PreQueryResult::Rewrite(sql) => rewritten = Some(sql),
                    PreQueryResult::Cached(bytes) => cached = Some(bytes),
                    PreQueryResult::Continue => {}
                }
            }
            // Only the text both hooks leave is the statement's.
            if rewritten.is_some_and(|sql| sql != texts.after_plugin) {
                return Err(Self::plugin_rewrite_changed());
            }
            if pm.has_hook(HookType::Route) {
                let ctx = Self::build_query_context(texts.after_plugin, session, Some(state));
                match Self::route_result_override(pm.execute_route(&ctx)) {
                    RouteOverride::Block(reason) => {
                        return Err(Self::plugin_refusal("route plugin", &reason))
                    }
                    answer => route = answer,
                }
            }
        }
        Ok((route, cached))
    }

    /// A pre-query plugin's cached result (`answer`) as the whole reply to
    /// the extended cycle `batch` (its frames up to and including the
    /// `Sync`), when the cycle is one execution the answer can stand for
    /// (see the module comment). `held`: the unnamed `Parse` the promotion
    /// keeps ahead of the batch; `registry`: the session's named statements;
    /// `status`: the session's transaction status, reported unchanged.
    /// `None`: the cycle runs on the backend. (A `Bind` of an unnamed
    /// statement Parsed in an earlier cycle got its answer only if the hooks
    /// knew that statement, at its `Parse`.)
    #[cfg(feature = "wasm-plugins")]
    pub(super) fn plugin_cycle_reply(
        answer: &[u8],
        batch: &[u8],
        held: Option<&(bytes::Bytes, bytes::Bytes)>,
        registry: &HashMap<String, bytes::Bytes>,
        status: u8,
    ) -> Option<PluginCycleReply> {
        use super::frames::{next_frontend_frame as frame, split_cstring as cstring};
        // A failed transaction answers every statement with 25P02.
        if status == b'E' {
            return None;
        }
        let mut rest = batch;
        let mut next = frame(&mut rest)?;
        // An unnamed Parse inside the batch (the promotion is off or did not
        // hold it).
        let mut in_batch: Option<(bytes::Bytes, bytes::Bytes)> = None;
        if next.0 == b'P' {
            let (name, _) = cstring(next.1)?;
            if !name.is_empty() || held.is_some() {
                return None;
            }
            let frame_len = 5 + next.1.len();
            in_batch = Some((
                bytes::Bytes::copy_from_slice(&batch[..frame_len]),
                bytes::Bytes::copy_from_slice(&next.1[1..]),
            ));
            next = frame(&mut rest)?;
        }
        let (b'B', bind) = next else {
            return None;
        };
        let (portal, bind) = cstring(bind)?;
        let (statement, tail) = cstring(bind)?;
        if !portal.is_empty() {
            return None;
        }
        let parsed = in_batch.or_else(|| held.cloned());
        if !statement.is_empty()
            && (parsed.is_some() || !registry.contains_key(std::str::from_utf8(statement).ok()?))
        {
            // Two statements, or one the session never prepared.
            return None;
        }
        // The Bind after its names: parameter format codes, no parameter
        // values (a Parse-time answer saw none), text results only.
        let count = |b: &[u8]| -> Option<usize> {
            let n = i16::from_be_bytes([*b.first()?, *b.get(1)?]);
            usize::try_from(n).ok()
        };
        let formats = count(tail)?;
        let tail = tail.get(2 + 2 * formats..)?;
        if count(tail)? != 0 {
            return None;
        }
        let tail = tail.get(2..)?;
        let results = count(tail)?;
        let codes = tail.get(2..)?;
        if codes.len() != 2 * results || codes.iter().any(|b| *b != 0) {
            return None;
        }
        // The portal described (the plugin's columns reach the client), run
        // to completion, and the cycle ended.
        if frame(&mut rest)? != (b'D', &b"P\0"[..])
            || frame(&mut rest)? != (b'E', &[0, 0, 0, 0, 0][..])
            || frame(&mut rest)? != (b'S', &[][..])
            || !rest.is_empty()
        {
            return None;
        }
        let rows = match Self::synthesise_cached_response(answer, status) {
            Ok(rows) => rows,
            Err(e) => {
                tracing::warn!(error = %e, "plugin cached result unusable; the extended cycle runs on the backend");
                return None;
            }
        };
        let mut reply = Vec::with_capacity(10 + rows.len());
        if parsed.is_some() {
            reply.extend_from_slice(&[b'1', 0, 0, 0, 4]);
        }
        reply.extend_from_slice(&[b'2', 0, 0, 0, 4]);
        reply.extend_from_slice(&rows);
        Some(PluginCycleReply {
            reply,
            parsed_unnamed: parsed,
        })
    }

    /// The refusal of an execution whose prepared text a plugin no longer
    /// rewrites the same way.
    #[cfg(feature = "wasm-plugins")]
    fn plugin_rewrite_changed() -> StmtGate {
        tracing::info!(
            "a plugin rewrites a prepared statement differently than at its Parse; \
             execution refused"
        );
        StmtGate::Refuse {
            sqlstate: std::borrow::Cow::Borrowed(REPREPARE_SQLSTATE),
            reason: "prepared statement must be prepared again: a plugin now rewrites it \
                     differently than when it was prepared"
                .to_string(),
        }
    }

    /// A plugin's Block as the refusal the simple path answers with.
    #[cfg(feature = "wasm-plugins")]
    fn plugin_refusal(by: &str, reason: &str) -> StmtGate {
        tracing::info!(reason = %reason, "{by} blocked an extended-protocol statement");
        StmtGate::Refuse {
            sqlstate: std::borrow::Cow::Borrowed("42000"),
            reason: format!("Query blocked by {by}: {reason}"),
        }
    }

    /// How an extended batch that routes by `sql` is routed: `(is_write,
    /// forced node, standby hint)`. A routing hint in the SQL wins over the
    /// route plugin's override (`plugin`), as on the simple path; the write
    /// flag is taken from the hint-stripped SQL.
    ///
    /// Also returns the batch's branch request: a `branch=` hint, else the
    /// route plugin's `branch` answer (`switch_branch`).
    #[cfg(all(test, feature = "multi-tenancy", feature = "wasm-plugins"))]
    pub(super) fn extended_route(
        state: &Arc<ServerState>,
        sql: &str,
        plugin: &RouteOverride,
    ) -> (BatchRoute, Option<String>) {
        let (route, branch, _) = Self::extended_route_with_lsn(state, sql, plugin, Duration::ZERO);
        (route.triple(), branch)
    }

    pub(super) fn extended_route_with_lsn(
        state: &Arc<ServerState>,
        sql: &str,
        plugin: &RouteOverride,
        bounded: Duration,
    ) -> (StmtRoute, Option<String>, Option<u64>) {
        #[cfg(feature = "routing-hints")]
        if let Some((route, hinted, min_lsn)) =
            Self::extended_hint_route(state, sql, plugin, bounded)
        {
            return (route, Self::branch_request(hinted, plugin), min_lsn);
        }
        let _ = (state, bounded);
        (
            Self::route_by_override(plugin, Self::is_write_query(sql)),
            Self::plugin_branch(plugin),
            None,
        )
    }

    /// The route plugin's `branch` answer, if that is what `plugin` is.
    pub(super) fn plugin_branch(plugin: &RouteOverride) -> Option<String> {
        match plugin {
            #[cfg(feature = "wasm-plugins")]
            RouteOverride::Branch(name) => Some(name.clone()),
            _ => None,
        }
    }

    /// How a statement classified `is_write` routes under `route`.
    pub(super) fn route_by_override(route: &RouteOverride, is_write: bool) -> StmtRoute {
        let plain = |is_write| StmtRoute {
            is_write,
            ..StmtRoute::default()
        };
        match route {
            RouteOverride::None => plain(is_write),
            #[cfg(any(feature = "wasm-plugins", feature = "routing-hints"))]
            RouteOverride::Primary => plain(true),
            #[cfg(any(feature = "wasm-plugins", feature = "routing-hints"))]
            RouteOverride::Standby => StmtRoute {
                standby_hint: !is_write,
                ..plain(false)
            },
            #[cfg(any(feature = "wasm-plugins", feature = "routing-hints"))]
            RouteOverride::Node(node) => StmtRoute {
                forced: Some(node.clone()),
                ..plain(is_write)
            },
            #[cfg(feature = "wasm-plugins")]
            RouteOverride::Block(_) => plain(is_write),
            #[cfg(feature = "wasm-plugins")]
            RouteOverride::Branch(_) => plain(is_write),
            #[cfg(feature = "routing-hints")]
            RouteOverride::Tag(tag) => StmtRoute {
                tag: (!is_write).then_some(*tag),
                ..plain(is_write)
            },
        }
    }
}

#[cfg(test)]
mod ext_hooks_unit_tests {
    use super::*;

    fn make_server(mut cfg: ProxyConfig) -> ProxyServer {
        cfg.listen_address = "127.0.0.1:0".to_string();
        if cfg.nodes.is_empty() {
            cfg.add_node("127.0.0.1:5432", "primary").unwrap();
        }
        ProxyServer::new(cfg).unwrap()
    }

    #[test]
    fn cycle_route_detects_writes_across_multiple_parses_and_binds() {
        let server = make_server(ProxyConfig::default());
        let read_facts = PreparedStmtFacts::from_sql("SELECT 1");
        let write_facts = PreparedStmtFacts::from_sql("INSERT INTO orders VALUES ($1)");

        let mut cr = CycleRoute::default();
        cr.observe_parse(&read_facts, &server.state);
        assert!(!cr.has_write);
        cr.observe_parse(&write_facts, &server.state);
        assert!(cr.has_write, "second Parse write must mark cycle as write");

        let mut bind_cr = CycleRoute::default();
        bind_cr.observe_bind(Some(&read_facts));
        assert!(!bind_cr.has_write);
        bind_cr.observe_bind(Some(&write_facts));
        assert!(
            bind_cr.has_write,
            "Parse-less Bind write must mark cycle as write"
        );
        #[cfg(feature = "routing-hints")]
        {
            let hinted_read = PreparedStmtFacts::from_sql("/*helios:node=pg-standby*/ SELECT 1");
            let mut hint_bind_cr = CycleRoute::default();
            hint_bind_cr.observe_bind(Some(&hinted_read));
            assert!(
                !hint_bind_cr.has_write && !hint_bind_cr.has_hints(),
                "Bind-only read must not re-apply Parse-time node comment hints"
            );
        }
    }

    #[cfg(feature = "routing-hints")]
    #[test]
    fn cycle_route_combines_hints_from_later_parses() {
        let mut cfg = ProxyConfig::default();
        cfg.routing_hints.enabled = true;
        let server = make_server(cfg);

        let p1 = PreparedStmtFacts::from_sql("/*helios:route=standby*/ SELECT 1");
        let p2 = PreparedStmtFacts::from_sql("/*helios:route=primary,branch=dev*/ SELECT 2");
        let mut cr = CycleRoute::default();
        cr.observe_parse(&p1, &server.state);
        assert_eq!(cr.hint_override, RouteOverride::Standby);
        cr.observe_parse(&p2, &server.state);
        assert_eq!(
            cr.hint_override,
            RouteOverride::Primary,
            "Primary hint on later Parse must win over Standby"
        );
        assert_eq!(cr.hint_branch.as_deref(), Some("dev"));
    }

    #[cfg(feature = "wasm-plugins")]
    #[test]
    fn ext_hooks_rollback_aborted_restores_originals_and_unnamed() {
        let server = make_server(ProxyConfig::default());
        let mut hooks = ExtHooks::new();

        let initial_verdict = ParseVerdict {
            gate: StmtGate::Rewrite("SELECT 1 WHERE tenant = 'a'".to_string()),
            route: RouteOverride::None,
            plugin_rewrite: Some("SELECT 1".to_string()),
            cached: None,
        };
        hooks.remember_texts(b"", "SELECT 0", &initial_verdict, false, &server.state);
        hooks.remember_texts(b"s1", "SELECT 1", &initial_verdict, false, &server.state);

        // Now inside `tx_aborted`: overwrite both "" and "s1", and add "s2".
        let aborted_verdict = ParseVerdict {
            gate: StmtGate::Rewrite("SELECT 2 WHERE tenant = 'a'".to_string()),
            route: RouteOverride::None,
            plugin_rewrite: None,
            cached: None,
        };
        hooks.remember_texts(b"", "SELECT 99", &aborted_verdict, true, &server.state);
        hooks.remember_texts(b"s1", "SELECT 2", &aborted_verdict, true, &server.state);
        hooks.remember_texts(b"s2", "SELECT 3", &aborted_verdict, true, &server.state);

        assert!(matches!(&hooks.unnamed, UnnamedTexts::Read(t) if &*t.client == "SELECT 99"));
        assert!(hooks.originals.contains_key("s2"));

        hooks.rollback_aborted();
        assert!(matches!(&hooks.unnamed, UnnamedTexts::Read(t) if &*t.client == "SELECT 0"));
        assert_eq!(
            hooks.originals.get("s1").unwrap().1.client.as_ref(),
            "SELECT 1"
        );
        assert!(!hooks.originals.contains_key("s2"));
    }

    #[cfg(feature = "wasm-plugins")]
    #[test]
    fn combine_route_selects_node_per_statement_and_refuses_conflicts() {
        let mut hooks = ExtHooks::new();
        assert!(hooks.combine_route(RouteOverride::Standby).is_ok());
        assert!(hooks
            .combine_route(RouteOverride::Node("analytics-1".into()))
            .is_ok());
        assert_eq!(hooks.route, RouteOverride::Node("analytics-1".into()));

        // Same node repeated succeeds; different node refuses with 42000.
        assert!(hooks
            .combine_route(RouteOverride::Node("analytics-1".into()))
            .is_ok());
        match hooks.combine_route(RouteOverride::Node("analytics-2".into())) {
            Err(StmtGate::Refuse { sqlstate, .. }) => assert_eq!(sqlstate.as_ref(), "42000"),
            _ => panic!("expected 42000 refusal for conflicting route plugin targets"),
        }

        // Next cycle resets cleanly and can select a different node.
        hooks.end_cycle();
        assert!(hooks
            .combine_route(RouteOverride::Node("analytics-2".into()))
            .is_ok());
        assert_eq!(hooks.route, RouteOverride::Node("analytics-2".into()));
    }

    #[cfg(feature = "wasm-plugins")]
    fn test_session() -> Arc<ClientSession> {
        let id = Uuid::new_v4();
        let client_addr: SocketAddr = "127.0.0.1:0".parse().unwrap();
        Arc::new(ClientSession {
            id,
            client_addr,
            client_ip_str: client_addr.ip().to_string(),
            session_id_str: id.to_string(),
            current_node: RwLock::new(None),
            in_transaction: std::sync::atomic::AtomicBool::new(false),
            copy_in_progress: std::sync::atomic::AtomicBool::new(false),
            last_rfq_status: std::sync::atomic::AtomicU8::new(b'I'),
            last_response_error: std::sync::atomic::AtomicBool::new(false),
            cycle_completions: std::sync::atomic::AtomicU32::new(0),
            cycle_errored: std::sync::atomic::AtomicBool::new(false),
            cycle_counted: std::sync::atomic::AtomicBool::new(true),
            last_response_digest: std::sync::atomic::AtomicU64::new(0),
            last_response_unverifiable: std::sync::atomic::AtomicBool::new(false),
            early_observation: std::sync::Mutex::new(None),
            tr_replay_tainted: std::sync::atomic::AtomicBool::new(false),
            backend_credential: RwLock::new(None),
            #[cfg(feature = "query-cache")]
            tx_cache_stage: std::sync::Mutex::new(TxCacheStage::default()),
            #[cfg(feature = "query-cache")]
            cache_unseen_write: std::sync::atomic::AtomicBool::new(false),
            journal_response_prefix: std::sync::Mutex::new(None),
            journal_response_pending: std::sync::atomic::AtomicBool::new(false),
            journal: std::sync::Mutex::new(crate::journal_capture::SessionCapture::default()),
            journal_armed: std::sync::atomic::AtomicBool::new(false),
            journal_open: std::sync::atomic::AtomicBool::new(false),
            tx_state: RwLock::new(TransactionState::default()),
            variables: RwLock::new(HashMap::new()),
            created_at: chrono::Utc::now(),
            tr_mode: crate::config::TrMode::default(),
            #[cfg(feature = "lag-routing")]
            last_write_at: RwLock::new(None),
            #[cfg(feature = "pool-modes")]
            pool_client_id: crate::pool::lease::ClientId::default(),
            #[cfg(feature = "wasm-plugins")]
            plugin_identity: RwLock::new(None),
            #[cfg(feature = "wasm-plugins")]
            plugin_context: std::sync::OnceLock::new(),
            #[cfg(feature = "query-cache")]
            cache_ineligible: std::sync::atomic::AtomicBool::new(false),
            #[cfg(feature = "query-cache")]
            lease_cache: Default::default(),
            #[cfg(feature = "query-cache")]
            lease_pending_clear: std::sync::atomic::AtomicBool::new(false),
            #[cfg(any(feature = "query-cache", feature = "edge-proxy"))]
            parameter_changes: std::sync::atomic::AtomicU64::new(0),
            #[cfg(any(feature = "query-cache", feature = "edge-proxy"))]
            cache_startup_namespace: std::sync::OnceLock::new(),
            branch_blockers: std::sync::atomic::AtomicU8::new(0),
            branch_home: std::sync::OnceLock::new(),
            #[cfg(feature = "query-cache")]
            cache_effective_namespace: std::sync::Mutex::new(None),
            #[cfg(feature = "edge-proxy")]
            edge_ineligible: std::sync::atomic::AtomicBool::new(false),
            #[cfg(feature = "edge-proxy")]
            pending_edge_copy_tables: std::sync::Mutex::new(None),
            #[cfg(feature = "rate-limiting")]
            rate_limit_key: std::sync::OnceLock::new(),
            #[cfg(feature = "rate-limiting")]
            rate_permit: parking_lot::Mutex::new(None),
            #[cfg(feature = "rate-limiting")]
            rate_permit_held: std::sync::atomic::AtomicBool::new(false),
            journal_identity: parking_lot::Mutex::new(Default::default()),
            journal_identity_generation: std::sync::atomic::AtomicU64::new(1),
            journal_identity_resolved: std::sync::atomic::AtomicU64::new(0),
            startup_slot: parking_lot::Mutex::new(None),
            tenant: std::sync::OnceLock::new(),
            startup_tenant_slot: parking_lot::Mutex::new(None),
            tenant_client_slot: parking_lot::Mutex::new(None),
            #[cfg(feature = "auth-proxy")]
            auth_identity: std::sync::OnceLock::new(),
            #[cfg(feature = "pool-modes")]
            stale_lease: std::sync::atomic::AtomicBool::new(false),
            #[cfg(feature = "pool-modes")]
            fresh_dial: std::sync::atomic::AtomicBool::new(false),
            sql_prepared: parking_lot::Mutex::new(Default::default()),
            sql_prepared_live: std::sync::atomic::AtomicBool::new(false),
            reads_pinned: std::sync::atomic::AtomicBool::new(false),
            read_node: parking_lot::Mutex::new(None),
            last_write: parking_lot::Mutex::new(None),
            tenant_charge: std::sync::OnceLock::new(),
            cancel_key: std::sync::OnceLock::new(),
            cancels: Default::default(),
            drain_waker: parking_lot::Mutex::new(None),
            batch_eligible: std::sync::atomic::AtomicBool::new(false),
            required_min_lsn: std::sync::atomic::AtomicU64::new(0),
            explicit_min_lsn: std::sync::atomic::AtomicBool::new(false),
            query_min_lsn: std::sync::atomic::AtomicU64::new(0),
            guc_snapshot: parking_lot::Mutex::new(Default::default()),
            cockroach_backend: std::sync::atomic::AtomicBool::new(false),
            startup_serializable: std::sync::atomic::AtomicBool::new(false),
            startup_snapshot_sensitive: std::sync::atomic::AtomicBool::new(false),
            database_switched: std::sync::atomic::AtomicBool::new(false),
            shard_override: parking_lot::Mutex::new(None),
            tenant_override: parking_lot::Mutex::new(None),
            pending_sharded_copy: parking_lot::Mutex::new(None),
            sharded_tx: Default::default(),
            flush_settled: std::sync::atomic::AtomicBool::new(false),
            #[cfg(any(feature = "query-analytics", feature = "circuit-breaker"))]
            response_error_code: std::sync::atomic::AtomicU64::new(0),
            #[cfg(feature = "query-analytics")]
            response_rows: std::sync::atomic::AtomicU64::new(0),
            #[cfg(feature = "oads")]
            oads_session: Arc::new(crate::oads::OadsSessionState::new(
                id.to_string(),
                client_addr.ip().to_string(),
            )),
        })
    }

    #[cfg(feature = "wasm-plugins")]
    #[tokio::test]
    async fn guard_and_masking_plugins_fail_closed_on_comment_padded_simple_and_extended() {
        let dir = crate::test_tmp::tempdir();
        let write_limited = |stem: &str, name: &str, hook: &str| {
            let wat = format!(
                r#"(module
                     (memory (export "memory") 1)
                     (func (export "alloc") (param $n i32) (result i32)
                       (if (result i32) (i32.gt_u (local.get $n) (i32.const 512))
                         (then (i32.const 0))
                         (else (i32.const 4096))))
                     (func (export "dealloc") (param i32 i32))
                     (func (export "{hook}") (param i32 i32) (result i64)
                       (i64.const 0)))"#
            );
            std::fs::write(
                dir.path().join(format!("{stem}.wasm")),
                wat::parse_str(&wat).unwrap(),
            )
            .unwrap();
            std::fs::write(
                dir.path().join(format!("{stem}.json")),
                serde_json::json!({ "name": name, "version": "1.0.0", "hooks": [hook] })
                    .to_string(),
            )
            .unwrap();
        };
        write_limited("10-guard", "guard", "pre_query");
        write_limited("20-route", "route-guard", "route");

        let mut cfg = ProxyConfig::default();
        cfg.plugins.enabled = true;
        cfg.plugins.plugin_dir = dir.path().to_string_lossy().into_owned();
        cfg.plugins.fuel_metering = false;
        cfg.plugins.memory_limit_mb = 2;
        let server = make_server(cfg);
        let session = test_session();

        for pad in [1024usize, 64 * 1024, 1024 * 1024] {
            let sql = format!("/*{}*/ SELECT secret FROM users", "a".repeat(pad));
            let simple_msg = QueryMessage { query: sql.clone() }.encode();
            match ProxyServer::apply_pre_query_hook(simple_msg, &server.state, &session).1 {
                PreQueryAction::Block(reason) => {
                    assert!(reason.contains("guard"), "pad={pad} reason={reason}");
                }
                _ => panic!("expected simple PreQueryAction::Block for pad={pad}"),
            }

            let mut payload = BytesMut::new();
            payload.put_u8(0);
            payload.extend_from_slice(sql.as_bytes());
            payload.put_u8(0);
            payload.extend_from_slice(&[0, 0]);
            let parse_msg = Message::new(MessageType::Parse, payload);
            let mut hooks = ExtHooks::new();
            match hooks
                .on_message(
                    &parse_msg,
                    &[],
                    &HashMap::new(),
                    false,
                    &session,
                    &server.state,
                )
                .await
            {
                StmtGate::Refuse { sqlstate, reason } => {
                    assert_eq!(sqlstate.as_ref(), "42000", "pad={pad}");
                    assert!(reason.contains("guard"), "pad={pad} reason={reason}");
                }
                _ => panic!("expected extended StmtGate::Refuse for pad={pad}"),
            }
        }

        // Malformed/invalid-UTF-8 simple Query must fail closed for both pre_query and route hooks.
        let mut bad_payload = BytesMut::new();
        bad_payload.extend_from_slice(b"SELECT '\xff'\0");
        let bad_query = Message::new(MessageType::Query, bad_payload);
        assert!(matches!(
            ProxyServer::apply_pre_query_hook(bad_query.clone(), &server.state, &session).1,
            PreQueryAction::Block(_)
        ));
        assert!(matches!(
            ProxyServer::apply_route_hook(&bad_query, &server.state, &session),
            RouteOverride::Block(_)
        ));

        // Malformed Parse (unterminated C string) must fail closed with 22021 while hooks are active.
        let bad_parse = Message::new(MessageType::Parse, BytesMut::from(&b"s1\0SELECT 1"[..]));
        let mut hooks = ExtHooks::new();
        match hooks
            .on_message(
                &bad_parse,
                &[],
                &HashMap::new(),
                false,
                &session,
                &server.state,
            )
            .await
        {
            StmtGate::Refuse { sqlstate, .. } => assert_eq!(sqlstate.as_ref(), "22021"),
            _ => panic!("expected 22021 refusal for malformed Parse"),
        }

        // Unload pre_query guard and verify a rewrite/masking plugin also fails closed.
        let pm = server.state.plugin_manager.as_ref().unwrap();
        pm.unload_plugin("guard").unwrap();
        write_limited("15-mask", "mask", "rewrite");
        pm.load_plugin(&dir.path().join("15-mask.wasm")).unwrap();
        let sql = format!("/*{}*/ SELECT ssn FROM users", "b".repeat(64 * 1024));
        let simple_msg = QueryMessage { query: sql.clone() }.encode();
        match ProxyServer::apply_pre_query_hook(simple_msg, &server.state, &session).1 {
            PreQueryAction::Block(reason) => assert!(reason.contains("mask"), "{reason}"),
            _ => panic!("expected simple PreQueryAction::Block for failing masking plugin"),
        }
        let mut payload = BytesMut::new();
        payload.put_u8(0);
        payload.extend_from_slice(sql.as_bytes());
        payload.put_u8(0);
        payload.extend_from_slice(&[0, 0]);
        let parse_msg = Message::new(MessageType::Parse, payload);
        let mut hooks = ExtHooks::new();
        match hooks
            .on_message(
                &parse_msg,
                &[],
                &HashMap::new(),
                false,
                &session,
                &server.state,
            )
            .await
        {
            StmtGate::Refuse { sqlstate, reason } => {
                assert_eq!(sqlstate.as_ref(), "42000");
                assert!(reason.contains("mask"), "{reason}");
            }
            _ => panic!("expected extended StmtGate::Refuse for failing masking plugin"),
        }
    }
}
