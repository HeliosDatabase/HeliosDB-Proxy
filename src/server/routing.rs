use super::*;

/// SQLSTATE of a read refused because no node of the class it must run on
/// can serve it (`[routing_hints] vector_fallback = "refuse"`).
pub(super) const NO_TAGGED_NODE_SQLSTATE: &str = "57P03";

/// Read placement constraints beyond [`ReadRoute`]: preferred node, tag class,
/// custom rule tag, rule overrides, fallback policy, and bounded replication lag.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(super) struct ReadPlacement {
    pub(super) node: Option<Arc<str>>,
    pub(super) tag: Option<RouteTag>,
    pub(super) custom_tag: Option<Arc<str>>,
    pub(super) fallback: PlacementFallback,
    pub(super) max_lag: Option<Duration>,
    pub(super) force_primary: bool,
    pub(super) force_read: bool,
}

impl ReadPlacement {
    #[cfg(feature = "schema-routing")]
    pub(super) fn is_empty(&self) -> bool {
        self.node.is_none()
            && self.tag.is_none()
            && self.custom_tag.is_none()
            && self.max_lag.is_none()
            && !self.force_primary
            && !self.force_read
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(super) enum PlacementFallback {
    #[default]
    Read,
    Primary,
    Refuse,
}

impl From<crate::config::VectorFallback> for PlacementFallback {
    fn from(policy: crate::config::VectorFallback) -> Self {
        match policy {
            crate::config::VectorFallback::Read => PlacementFallback::Read,
            crate::config::VectorFallback::Primary => PlacementFallback::Primary,
            crate::config::VectorFallback::Refuse => PlacementFallback::Refuse,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum Placed {
    Target(String, bool),
    Refused(String),
}

pub(super) struct PlacedContext<'a> {
    pub(super) reads: &'a ReadRouting<'a>,
    pub(super) current_node: Option<&'a str>,
    pub(super) session: &'a Arc<ClientSession>,
    pub(super) state: &'a Arc<ServerState>,
    pub(super) config: &'a ProxyConfig,
}

struct ReadCandidate<'c> {
    node: &'c NodeConfig,
    primary: bool,
    latency_ms: f64,
}

struct CandidateFilter<'a> {
    with_primary: bool,
    max_lag: Option<Duration>,
    refusable: Option<&'a (String, String)>,
    session: Option<&'a ClientSession>,
}

#[derive(Default)]
pub(crate) struct PlacementCounters {
    pub(crate) tagged: [AtomicU64; 2],
    pub(crate) tag_fallbacks: [[AtomicU64; 3]; 2],
    pub(crate) preferred: AtomicU64,
    pub(crate) preferred_fallbacks: AtomicU64,
    pub(crate) lag_bounded_standby: AtomicU64,
    pub(crate) lag_bounded_primary: AtomicU64,
}

impl PlacementCounters {
    pub(crate) const FALLBACKS: [&'static str; 3] = ["read", "primary", "refuse"];

    pub(crate) fn to_json(&self) -> serde_json::Value {
        let load = |c: &AtomicU64| c.load(Ordering::Relaxed);
        let mut tags = serde_json::Map::new();
        for tag in RouteTag::ALL {
            let mut fallbacks = serde_json::Map::new();
            for (i, label) in Self::FALLBACKS.iter().enumerate() {
                fallbacks.insert(
                    label.to_string(),
                    load(&self.tag_fallbacks[tag.index()][i]).into(),
                );
            }
            tags.insert(
                tag.as_str().to_string(),
                serde_json::json!({
                    "routed": load(&self.tagged[tag.index()]),
                    "fallbacks": fallbacks,
                }),
            );
        }
        serde_json::json!({
            "tags": tags,
            "preferred_node": {
                "routed": load(&self.preferred),
                "fallbacks": load(&self.preferred_fallbacks),
            },
            "lag_bounded": {
                "standby": load(&self.lag_bounded_standby),
                "primary": load(&self.lag_bounded_primary),
            },
        })
    }

    pub(crate) fn write_prometheus(&self, out: &mut String) {
        use std::fmt::Write as _;
        let load = |c: &AtomicU64| c.load(Ordering::Relaxed);
        let tagged = "heliosdb_proxy_routing_tag_reads_total";
        let _ = writeln!(
            out,
            "# HELP {tagged} Reads served by a node carrying their tag (route=vector, schema \
             routing)\n# TYPE {tagged} counter"
        );
        for tag in RouteTag::ALL {
            let _ = writeln!(
                out,
                "{tagged}{{tag=\"{}\"}} {}",
                tag.as_str(),
                load(&self.tagged[tag.index()])
            );
        }
        let fallbacks = "heliosdb_proxy_routing_tag_fallbacks_total";
        let _ = writeln!(
            out,
            "# HELP {fallbacks} Reads no enabled, healthy node of their tag could serve, by what \
             they did instead ([routing_hints] vector_fallback for vector)\n# TYPE {fallbacks} counter"
        );
        for tag in RouteTag::ALL {
            for (i, label) in Self::FALLBACKS.iter().enumerate() {
                let _ = writeln!(
                    out,
                    "{fallbacks}{{tag=\"{}\",fallback=\"{label}\"}} {}",
                    tag.as_str(),
                    load(&self.tag_fallbacks[tag.index()][i])
                );
            }
        }
        let preferred = "heliosdb_proxy_routing_preferred_node_reads_total";
        let _ = writeln!(
            out,
            "# HELP {preferred} Reads of a table with a [[schema_routing.tables]] preferred_node, \
             by whether that node served them\n# TYPE {preferred} counter"
        );
        let _ = writeln!(
            out,
            "{preferred}{{served=\"preferred\"}} {}",
            load(&self.preferred)
        );
        let _ = writeln!(
            out,
            "{preferred}{{served=\"fallback\"}} {}",
            load(&self.preferred_fallbacks)
        );
        let lag = "heliosdb_proxy_routing_lag_bounded_reads_total";
        let _ = writeln!(
            out,
            "# HELP {lag} Reads with a replication-delay bound (lag=, consistency=bounded), by \
             where they ran\n# TYPE {lag} counter"
        );
        let _ = writeln!(
            out,
            "{lag}{{served_by=\"standby\"}} {}",
            load(&self.lag_bounded_standby)
        );
        let _ = writeln!(
            out,
            "{lag}{{served_by=\"primary\"}} {}",
            load(&self.lag_bounded_primary)
        );
    }

    fn fallback_index(fallback: PlacementFallback) -> usize {
        match fallback {
            PlacementFallback::Read => 0,
            PlacementFallback::Primary => 1,
            PlacementFallback::Refuse => 2,
        }
    }
}

impl ProxyServer {
    /// Select primary node with write timeout during failover
    pub(super) async fn select_primary_with_timeout(
        session: &Arc<ClientSession>,
        state: &Arc<ServerState>,
        config: &ProxyConfig,
    ) -> Result<String> {
        let deadline = tokio::time::Instant::now() + config.write_timeout();
        Self::select_primary_until(session, state, config, deadline).await
    }

    /// Build the authoritative primary tracker from `[topology]` (H-01).
    ///
    /// `static` (the default) returns a standalone tracker and
    /// `authoritative = false`, preserving the historical write-path
    /// behaviour. `postgres` builds a `PostgresTopologyProvider` over every
    /// configured node and `patroni` a `PatroniTopologyProvider` over
    /// `topology.patroni_endpoints` (both feature `postgres-topology`); either
    /// marks the tracker authoritative, so a promotion moves the write
    /// destination without any `proxy.toml` edit.
    pub(super) fn build_primary_tracker(
        config: &ProxyConfig,
    ) -> (Arc<PrimaryTracker>, bool, TopologyPoller) {
        #[cfg(feature = "postgres-topology")]
        {
            if config.topology.provider == crate::config::TopologyProviderKind::Patroni {
                // The leader Patroni names must be one of these addresses,
                // exactly as `[[nodes]]` spells them, or nothing is authorized.
                let nodes = config
                    .nodes
                    .iter()
                    .map(|n| crate::primary_tracker::PatroniNode {
                        node_id: uuid::Uuid::new_v4(),
                        address: n.address().to_string(),
                    })
                    .collect();
                let provider = Arc::new(
                    crate::primary_tracker::PatroniTopologyProvider::new(
                        config.topology.patroni_endpoints.clone(),
                        nodes,
                        Duration::from_millis(config.topology.patroni_request_timeout_ms.max(1)),
                    )
                    .with_poll_interval(Duration::from_secs(
                        config.topology.poll_interval_secs.max(1),
                    ))
                    .with_leader_lock_confirmation(config.topology.patroni_confirm_leader_lock),
                );
                tracing::info!(
                    endpoints = config.topology.patroni_endpoints.len(),
                    confirm_leader_lock = config.topology.patroni_confirm_leader_lock,
                    nodes = config.nodes.len(),
                    poll_interval_secs = config.topology.poll_interval_secs,
                    lease_timeout_secs = config.topology.lease_timeout_secs,
                    "authoritative topology provider enabled: patroni (GET /cluster polling)"
                );
                let tracker = Arc::new(
                    PrimaryTracker::with_provider(provider.clone()).with_lease_timeout(
                        Duration::from_secs(config.topology.lease_timeout_secs.max(1)),
                    ),
                );
                return (tracker, true, TopologyPoller::Patroni(provider));
            }
            if config.topology.provider == crate::config::TopologyProviderKind::Postgres {
                let nodes = config
                    .nodes
                    .iter()
                    .map(|n| crate::primary_tracker::PostgresNode {
                        node_id: uuid::Uuid::new_v4(),
                        host: n.host.clone(),
                        port: n.port,
                        user: config.topology.user.clone(),
                        password: config.topology.password.clone(),
                        database: config.topology.database.clone(),
                    })
                    .collect();
                let tls_mode = if config.tls.is_some() {
                    config.backend_tls_mode()
                } else {
                    crate::backend::TlsMode::Prefer
                };
                let tls_cfg = match config.backend_ca_path() {
                    Some(ca) => crate::backend::tls::client_config_with_ca(Some(ca))
                        .unwrap_or_else(|_| crate::backend::tls::default_client_config()),
                    None => crate::backend::tls::default_client_config(),
                };
                let sni_overrides: std::collections::HashMap<String, String> = config
                    .nodes
                    .iter()
                    .filter_map(|n| {
                        n.tls_sni
                            .as_deref()
                            .map(str::trim)
                            .filter(|s| !s.is_empty())
                            .map(|sni| (n.address().to_string(), sni.to_string()))
                    })
                    .collect();
                let provider = Arc::new(
                    crate::primary_tracker::PostgresTopologyProvider::new(nodes)
                        .with_poll_interval(Duration::from_secs(
                            config.topology.poll_interval_secs.max(1),
                        ))
                        .with_multi_writer(config.is_multi_writer())
                        .with_tls(tls_mode, tls_cfg, sni_overrides),
                );
                tracing::info!(
                    nodes = config.nodes.len(),
                    poll_interval_secs = config.topology.poll_interval_secs,
                    lease_timeout_secs = config.topology.lease_timeout_secs,
                    "authoritative topology provider enabled: postgres (pg_is_in_recovery polling)"
                );
                let tracker = Arc::new(
                    PrimaryTracker::with_provider(provider.clone()).with_lease_timeout(
                        Duration::from_secs(config.topology.lease_timeout_secs.max(1)),
                    ),
                );
                return (tracker, true, TopologyPoller::Postgres(provider));
            }
        }
        #[cfg(feature = "heliosdb-topology")]
        {
            if config.topology.provider == crate::config::TopologyProviderKind::Heliosdb {
                let endpoints = if config.topology.heliosdb_endpoints.is_empty() {
                    config
                        .nodes
                        .iter()
                        .map(|n| format!("http://{}:{}", n.host, n.http_port))
                        .collect()
                } else {
                    config.topology.heliosdb_endpoints.clone()
                };
                let nodes = config
                    .nodes
                    .iter()
                    .map(|n| (uuid::Uuid::new_v4(), n.address().to_string()))
                    .collect();
                let provider = Arc::new(
                    crate::primary_tracker::heliosdb_provider::HeliosdbEndpointProvider::new(
                        endpoints,
                        nodes,
                        Duration::from_millis(config.topology.patroni_request_timeout_ms.max(1)),
                        Duration::from_secs(config.topology.poll_interval_secs.max(1)),
                    ),
                );
                let tracker = Arc::new(
                    PrimaryTracker::with_provider(provider.clone()).with_lease_timeout(
                        Duration::from_secs(config.topology.lease_timeout_secs.max(1)),
                    ),
                );
                return (tracker, true, TopologyPoller::Heliosdb(provider));
            }
        }
        let _ = config;
        (
            Arc::new(PrimaryTracker::new_standalone()),
            false,
            TopologyPoller::Static,
        )
    }

    /// Resolve the authoritative provider's leader against the configured
    /// nodes (H-01/H-02). Returns `Some(address)` only while the tracker's
    /// authority lease is valid (the provider was reached within
    /// `topology.lease_timeout_secs`) and the leader is an **enabled**
    /// configured node; `None` means the write path must wait (fail closed)
    /// instead of falling back to roles or using stale knowledge.
    pub(super) fn authoritative_leader(
        config: &ProxyConfig,
        tracker: &PrimaryTracker,
    ) -> Option<String> {
        if !tracker.authority_valid() {
            return None;
        }
        let addr = tracker.get_primary_address()?;
        config
            .nodes
            .iter()
            .any(|n| n.enabled && n.address() == addr)
            .then_some(addr)
    }

    /// Whether `addr` is currently an eligible write target. Under an
    /// authoritative topology provider only the provider's leader qualifies
    /// (and nothing does while its authority lease is invalid); otherwise the
    /// configured `role = "primary"` decides. A node the provider has demoted
    /// stays `role = "primary"` in a static `[[nodes]]` list, so the role alone
    /// must never be trusted once a provider is in charge.
    pub(super) fn is_write_target(state: &ServerState, config: &ProxyConfig, addr: &str) -> bool {
        if state.authoritative_topology {
            let enabled = config
                .nodes
                .iter()
                .any(|n| n.enabled && n.address() == addr);
            if !enabled {
                return false;
            }
            let now = std::time::Instant::now();
            let snapshot = state.routing.load();
            if config.is_multi_writer() && snapshot.multi_writer {
                return snapshot.write_targets(now).into_iter().any(|w| w == addr);
            }
            return snapshot.write_leader(now) == Some(addr);
        }
        config
            .nodes
            .iter()
            .find(|n| n.address() == addr)
            .map(|n| n.role == NodeRole::Primary)
            .unwrap_or(false)
    }

    /// Full-jitter exponential backoff for the primary-wait loops (H-05):
    /// base 100 ms doubling to a 2 s cap, mixed with a per-session seed so a
    /// fleet waking after the same failover does not stampede the promoted
    /// primary in lockstep. Deterministic per `(seed, attempt)`.
    pub(super) fn reconnect_backoff(attempt: u32, seed: u64) -> Duration {
        let base_ms = 100u64;
        let cap_ms = 2_000u64;
        let window = base_ms
            .saturating_mul(1u64 << attempt.min(5))
            .clamp(1, cap_ms);
        Duration::from_millis(
            splitmix64(seed ^ (attempt as u64).wrapping_mul(0x9e37_79b9_7f4a_7c15)) % window + 1,
        )
    }

    /// `select_primary_with_timeout` against a caller-owned deadline, so one
    /// recovery deadline can be carried through every phase (TR-06).
    pub(super) async fn select_primary_until(
        session: &Arc<ClientSession>,
        state: &Arc<ServerState>,
        config: &ProxyConfig,
        deadline: tokio::time::Instant,
    ) -> Result<String> {
        let start = tokio::time::Instant::now();
        let timeout = deadline.saturating_duration_since(start);
        // H-05: per-session full-jitter backoff instead of a fixed 100 ms poll,
        // so a fleet that lost the same primary does not reconnect in lockstep.
        // A routing publication (a new leader, a recovered node) ends a pause
        // early, after a bounded jitter.
        let backoff_seed = session.id.as_u128() as u64;
        let mut attempt: u32 = 0;
        let mut changes = state.routing.subscribe();

        loop {
            if config.is_multi_writer() {
                if let Some(addr) = Self::pick_multi_writer_node(state, config) {
                    let mut current = session.current_node.write().await;
                    *current = Some(addr.clone());
                    return Ok(addr);
                }
                if tokio::time::Instant::now() >= deadline {
                    state.metrics.failovers.fetch_add(1, Ordering::Relaxed);
                    return Err(ProxyError::NoHealthyNodes);
                }
                tracing::warn!(
                    "Multi-writer topology has no eligible writer; waiting... ({:.1}s elapsed)",
                    start.elapsed().as_secs_f64()
                );
                state
                    .metrics
                    .reconnect_attempts
                    .fetch_add(1, Ordering::Relaxed);
                Self::routing_pause(
                    state,
                    &mut changes,
                    Self::switchover_backoff(state, attempt, backoff_seed),
                    backoff_seed,
                    attempt,
                    deadline,
                )
                .await;
                attempt = attempt.saturating_add(1);
                continue;
            }

            // H-01: when a topology provider is authoritative, only its
            // leader is eligible. If the provider has no leader (or the
            // leader is disabled) new writes wait — they must never fall
            // back to a configured role the provider has not authorised.
            if state.authoritative_topology {
                if let Some(addr) = Self::snapshot_leader(state, config) {
                    let mut current = session.current_node.write().await;
                    *current = Some(addr.clone());
                    return Ok(addr);
                }
                if tokio::time::Instant::now() >= deadline {
                    state.metrics.failovers.fetch_add(1, Ordering::Relaxed);
                    return Err(ProxyError::NoHealthyNodes);
                }
                tracing::warn!(
                    "Authoritative topology has no eligible primary; waiting... ({:.1}s elapsed)",
                    start.elapsed().as_secs_f64()
                );
                state
                    .metrics
                    .reconnect_attempts
                    .fetch_add(1, Ordering::Relaxed);
                Self::routing_pause(
                    state,
                    &mut changes,
                    Self::switchover_backoff(state, attempt, backoff_seed),
                    backoff_seed,
                    attempt,
                    deadline,
                )
                .await;
                attempt = attempt.saturating_add(1);
                continue;
            }

            // Try to find a healthy primary. Every enabled primary is
            // considered in config order (not just the first): a config that
            // lists a promoted/secondary primary must be able to fail over to
            // it once the first is demoted in-band — `select_node_for_startup`
            // already applies the same rule for new sessions.
            let found_primary = {
                let health = state.health.load();
                config
                    .nodes
                    .iter()
                    .find(|n| {
                        n.role == NodeRole::Primary
                            && n.enabled
                            && health.get(n.address()).map(|h| h.healthy).unwrap_or(false)
                    })
                    .map(|n| n.address().to_string())
            };

            if let Some(node_addr) = found_primary {
                // Update session's current node
                let mut current = session.current_node.write().await;
                *current = Some(node_addr.clone());
                return Ok(node_addr);
            }

            // Check if the deadline passed
            if tokio::time::Instant::now() >= deadline {
                state.metrics.failovers.fetch_add(1, Ordering::Relaxed);
                return Err(ProxyError::NoHealthyNodes);
            }

            tracing::warn!(
                "Primary unavailable, waiting for failover... ({:.1}s elapsed, {:.1}s timeout)",
                start.elapsed().as_secs_f64(),
                timeout.as_secs_f64()
            );

            // Wait before retry (jittered exponential backoff, H-05), or
            // until the routing view changes.
            state
                .metrics
                .reconnect_attempts
                .fetch_add(1, Ordering::Relaxed);
            Self::routing_pause(
                state,
                &mut changes,
                Self::switchover_backoff(state, attempt, backoff_seed),
                backoff_seed,
                attempt,
                deadline,
            )
            .await;
            attempt = attempt.saturating_add(1);
        }
    }

    /// Choose one index among the eligible read nodes for `strategy` (H-03).
    ///
    /// Pure and unit-tested: callers pass parallel per-node arrays (weights,
    /// measured health-probe latency, sessions currently attached) plus the
    /// monotonic round-robin ticket. `ticket` also seeds the Random and
    /// PowerOfTwo samplers so the sequence stays deterministic in tests while
    /// behaving as a uniform stream in production.
    ///
    /// Strategies that need load accounting are only invoked after the caller
    /// gathered it, so the default RoundRobin path stays O(1).
    pub(super) fn pick_read_node(
        strategy: crate::config::Strategy,
        weights: &[u32],
        latency_ms: &[f64],
        attached: &[u64],
        ticket: u64,
    ) -> Option<usize> {
        use crate::config::Strategy;
        let len = weights.len();
        if len == 0 || latency_ms.len() != len || attached.len() != len {
            return None;
        }
        let pick_pair = |t: u64, len: usize| -> (usize, usize) {
            let i = (splitmix64(t) % len as u64) as usize;
            let mut j = (splitmix64(t ^ 0x5deece66d) % len as u64) as usize;
            if j == i {
                j = (j + 1) % len;
            }
            (i, j)
        };

        match strategy {
            Strategy::RoundRobin => Some((ticket % len as u64) as usize),
            Strategy::WeightedRoundRobin => {
                let total: u64 = weights.iter().map(|w| *w as u64).sum();
                if total == 0 {
                    return Some((ticket % len as u64) as usize);
                }
                let mut target = ticket % total;
                for (i, w) in weights.iter().enumerate() {
                    if target < *w as u64 {
                        return Some(i);
                    }
                    target -= *w as u64;
                }
                Some(len - 1)
            }
            Strategy::LeastConnections | Strategy::PowerOfTwo => {
                let score = |i: usize| (attached[i], latency_ms[i]);
                if strategy == Strategy::LeastConnections {
                    return (0..len).min_by(|a, b| {
                        score(*a)
                            .partial_cmp(&score(*b))
                            .unwrap_or(std::cmp::Ordering::Equal)
                            .then(a.cmp(b))
                    });
                }
                let (i, j) = pick_pair(ticket, len);
                let (a, b) = (score(i), score(j));
                Some(
                    if a.partial_cmp(&b).unwrap_or(std::cmp::Ordering::Equal)
                        != std::cmp::Ordering::Greater
                    {
                        i
                    } else {
                        j
                    },
                )
            }
            Strategy::LatencyBased => (0..len).min_by(|a, b| {
                latency_ms[*a]
                    .partial_cmp(&latency_ms[*b])
                    .unwrap_or(std::cmp::Ordering::Equal)
                    .then(a.cmp(b))
            }),
            Strategy::Random => Some((splitmix64(ticket) % len as u64) as usize),
        }
    }

    /// Select node for read operations with load balancing
    pub(super) async fn select_read_node(
        session: &Arc<ClientSession>,
        state: &Arc<ServerState>,
        config: &ProxyConfig,
    ) -> Result<String> {
        // If in transaction, stick to current node
        if session
            .in_transaction
            .load(std::sync::atomic::Ordering::Relaxed)
        {
            if let Some(node) = session.current_node.read().await.clone() {
                return Ok(node);
            }
        }
        if let Some(addr) = Self::pick_standby(session, state, config, false, None).await {
            return Ok(addr);
        }
        // Fall back to primary if no healthy standbys
        Self::select_node(session, state, config).await
    }

    /// Effective causal LSN watermark `(min_lsn, explicit)` for `session` (`PX-S02`).
    /// Returns `(0, false)` when no causal LSN requirement applies.
    pub(super) fn effective_session_min_lsn(
        session: &ClientSession,
        config: &ProxyConfig,
    ) -> (u64, bool) {
        let hint_lsn = session.query_min_lsn.load(Ordering::Acquire);
        let sess_lsn = if config.lag_routing.causal_lsn {
            session.required_min_lsn.load(Ordering::Acquire)
        } else {
            0
        };
        let explicit =
            hint_lsn > 0 || (sess_lsn > 0 && session.explicit_min_lsn.load(Ordering::Acquire));
        (hint_lsn.max(sess_lsn), explicit)
    }

    /// Whether at least one enabled standby currently reports a `replay_lsn`.
    pub(super) fn any_standby_has_lsn(state: &ServerState, config: &ProxyConfig) -> bool {
        if state.authoritative_topology {
            let snap = state.routing.load();
            return snap.replicas.iter().any(|r| {
                r.replay_lsn.is_some()
                    && config
                        .nodes
                        .iter()
                        .any(|n| n.enabled && n.address() == r.address)
            });
        }
        let health = state.health.load();
        config.nodes.iter().any(|n| {
            n.enabled
                && matches!(n.role, NodeRole::Standby | NodeRole::ReadReplica)
                && health
                    .get(n.address())
                    .is_some_and(|h| h.healthy && h.replay_lsn.is_some())
        })
    }

    /// Whether a standby with `replay_lsn` satisfies a causal requirement `(min_lsn, explicit)`.
    pub(super) fn standby_satisfies_min_lsn(
        replay_lsn: Option<u64>,
        min_lsn: u64,
        explicit: bool,
        cluster_has_standby_lsn: bool,
    ) -> bool {
        if min_lsn == 0 {
            return true;
        }
        match replay_lsn {
            Some(r) => r >= min_lsn,
            None => !explicit && !cluster_has_standby_lsn,
        }
    }

    /// Whether `sql` is a single session/transaction control statement (`SET`,
    /// `RESET`, `DISCARD`, `BEGIN`, `START`, `SAVEPOINT`, `RELEASE`,
    /// `ROLLBACK`, `ABORT`, or empty) that produces no WAL on the primary.
    pub(super) fn is_pure_control_sql(sql: &str) -> bool {
        if !crate::replay_sql::single_statement(sql) {
            return false;
        }
        let head = crate::protocol::skip_leading_comments_bytes(sql.as_bytes());
        if head.is_empty() || head == b";" {
            return true;
        }
        let kw = |k: &str| crate::protocol::leads_with_keyword(head, k);
        (kw("SET")
            || kw("RESET")
            || kw("DISCARD")
            || kw("BEGIN")
            || kw("START")
            || kw("SAVEPOINT")
            || kw("RELEASE")
            || kw("ROLLBACK")
            || kw("ABORT"))
            && !crate::protocol::contains_ci_bytes(head, "setval")
            && !crate::protocol::contains_ci_bytes(head, "nextval")
    }

    /// Advance `session.required_min_lsn` when a session executes a write and
    /// a primary LSN watermark is known (`PX-S02`).
    #[inline]
    pub(super) fn note_write_lsn(
        session: &ClientSession,
        state: &ServerState,
        config: &ProxyConfig,
    ) {
        if !config.lag_routing.causal_lsn {
            return;
        }
        let p_lsn = state.latest_primary_lsn.load(Ordering::Acquire);
        if p_lsn > 0 {
            session.required_min_lsn.fetch_max(p_lsn, Ordering::AcqRel);
        }
    }

    /// Pick a node that may serve reads right now — a healthy, enabled
    /// standby or read replica that is read-eligible (circuit closed, lag
    /// within `[lag_routing]`, and causal `replay_lsn >= min_lsn`) — with
    /// `[load_balancer] read_strategy`, and pin the session to it.
    pub(super) async fn pick_standby(
        session: &Arc<ClientSession>,
        state: &Arc<ServerState>,
        config: &ProxyConfig,
        sync_only: bool,
        refusable: Option<&(String, String)>,
    ) -> Option<String> {
        let (min_lsn, explicit_lsn) = Self::effective_session_min_lsn(session, config);
        let cluster_has_lsn = min_lsn > 0 && Self::any_standby_has_lsn(state, config);
        let members = if sync_only {
            state.primary_tracker.provider_members()
        } else {
            Vec::new()
        };
        let sync_ok = |addr: &str| {
            (!sync_only || Self::is_sync_standby(config, &members, addr))
                && !refusable.is_some_and(|login| state.offload_refusals.refused(addr, login))
        };

        if state.authoritative_topology {
            let (candidates, weights, latency) = {
                let snapshot = state.routing.load();
                let mut candidates: Vec<String> = Vec::with_capacity(snapshot.replicas.len());
                let mut weights: Vec<u32> = Vec::with_capacity(snapshot.replicas.len());
                let mut latency: Vec<f64> = Vec::with_capacity(snapshot.replicas.len());
                for r in &snapshot.replicas {
                    if config
                        .nodes
                        .iter()
                        .any(|n| n.enabled && n.address() == r.address)
                        && Self::read_eligible(state, config, &r.address, r.lag_bytes)
                        && Self::standby_satisfies_min_lsn(
                            r.replay_lsn,
                            min_lsn,
                            explicit_lsn,
                            cluster_has_lsn,
                        )
                        && sync_ok(&r.address)
                    {
                        candidates.push(r.address.clone());
                        weights.push(r.weight);
                        latency.push(r.latency_ms);
                    }
                }
                (candidates, weights, latency)
            };
            return Self::pin_read_target(
                session,
                state,
                config,
                &candidates,
                String::as_str,
                &weights,
                &latency,
            )
            .await;
        }

        // Get healthy nodes (prefer standbys for reads)
        let (healthy_standbys, weights, latency) = {
            let health = state.health.load();
            let standbys: Vec<&NodeConfig> = config
                .nodes
                .iter()
                .filter(|n| {
                    let nh = health.get(n.address());
                    n.enabled
                        && (n.role == NodeRole::Standby || n.role == NodeRole::ReadReplica)
                        && nh.map(|h| h.healthy).unwrap_or(false)
                        && Self::read_eligible(
                            state,
                            config,
                            n.address(),
                            nh.and_then(|h| h.replication_lag_bytes),
                        )
                        && Self::standby_satisfies_min_lsn(
                            nh.and_then(|h| h.replay_lsn),
                            min_lsn,
                            explicit_lsn,
                            cluster_has_lsn,
                        )
                        && sync_ok(n.address())
                })
                .collect();
            let weights: Vec<u32> = standbys.iter().map(|n| n.weight).collect();
            let latency: Vec<f64> = standbys
                .iter()
                .map(|n| health.get(n.address()).map(|h| h.latency_ms).unwrap_or(0.0))
                .collect();
            (standbys, weights, latency)
        };
        Self::pin_read_target(
            session,
            state,
            config,
            &healthy_standbys,
            |n| n.address(),
            &weights,
            &latency,
        )
        .await
    }

    /// Session-aware wrapper around [`Self::keep_sticky_standby`] enforcing
    /// causal LSN watermarks (`PX-S02`).
    pub(super) fn keep_sticky_standby_for(
        session: &ClientSession,
        state: &Arc<ServerState>,
        config: &ProxyConfig,
        prev: &str,
        sync_only: bool,
        refusable: Option<&(String, String)>,
    ) -> bool {
        let (min_lsn, explicit_lsn) = Self::effective_session_min_lsn(session, config);
        if min_lsn > 0 {
            let cluster_has_lsn = Self::any_standby_has_lsn(state, config);
            let replay = if state.authoritative_topology {
                state
                    .routing
                    .load()
                    .replicas
                    .iter()
                    .find(|r| r.address == prev)
                    .and_then(|r| r.replay_lsn)
            } else {
                state.health.load().get(prev).and_then(|h| h.replay_lsn)
            };
            if !Self::standby_satisfies_min_lsn(replay, min_lsn, explicit_lsn, cluster_has_lsn) {
                return false;
            }
        }
        Self::keep_sticky_standby(state, config, prev, sync_only, refusable)
    }

    /// Whether `prev` (the session's last offloaded standby) should remain
    /// sticky for the next offloaded read (`PX-P02`).
    ///
    /// Re-evaluates standby selection across non-pinned pooled reads and
    /// load-/latency-imbalanced session reads, with a 15% + 0.5 ms hysteresis
    /// band under `LatencyBased` so minor probe jitter never causes herd
    /// oscillation while preserving monotonic async reads in `Session` mode.
    pub(super) fn keep_sticky_standby(
        state: &Arc<ServerState>,
        config: &ProxyConfig,
        prev: &str,
        sync_only: bool,
        refusable: Option<&(String, String)>,
    ) -> bool {
        use crate::config::Strategy;
        if !Self::still_read_target(state, config, prev, sync_only, refusable) {
            return false;
        }
        let strategy = config.load_balancer.read_strategy;
        let beats_latency_hysteresis =
            |prev_ms: f64, cand_ms: f64| -> bool { cand_ms + 0.5 < prev_ms * 0.85 };

        let eligible_peers = || -> Vec<(String, f64)> {
            let members = if sync_only {
                state.primary_tracker.provider_members()
            } else {
                Vec::new()
            };
            let sync_ok = |addr: &str| {
                (!sync_only || Self::is_sync_standby(config, &members, addr))
                    && !refusable.is_some_and(|login| state.offload_refusals.refused(addr, login))
            };
            if state.authoritative_topology {
                let snapshot = state.routing.load();
                snapshot
                    .replicas
                    .iter()
                    .filter(|r| {
                        config
                            .nodes
                            .iter()
                            .any(|n| n.enabled && n.address() == r.address)
                            && Self::read_eligible(state, config, &r.address, r.lag_bytes)
                            && sync_ok(&r.address)
                    })
                    .map(|r| (r.address.clone(), r.latency_ms))
                    .collect()
            } else {
                let health = state.health.load();
                config
                    .nodes
                    .iter()
                    .filter(|n| {
                        n.enabled
                            && (n.role == NodeRole::Standby || n.role == NodeRole::ReadReplica)
                            && health.get(n.address()).map(|h| h.healthy).unwrap_or(false)
                            && Self::read_eligible(
                                state,
                                config,
                                n.address(),
                                health
                                    .get(n.address())
                                    .and_then(|h| h.replication_lag_bytes),
                            )
                            && sync_ok(n.address())
                    })
                    .map(|n| {
                        let ms = health.get(n.address()).map(|h| h.latency_ms).unwrap_or(0.0);
                        (n.address().to_string(), ms)
                    })
                    .collect()
            }
        };

        if config.pool_mode.pooled() {
            if strategy == Strategy::LatencyBased {
                let peers = eligible_peers();
                let prev_ms = peers
                    .iter()
                    .find(|(a, _)| a == prev)
                    .map(|(_, ms)| *ms)
                    .unwrap_or(0.0);
                return !peers
                    .iter()
                    .any(|(a, ms)| a != prev && beats_latency_hysteresis(prev_ms, *ms));
            }
            return false;
        }

        match strategy {
            Strategy::Random => false,
            Strategy::LeastConnections | Strategy::PowerOfTwo => {
                let prev_inflight = state.node_slots.inflight(prev);
                if prev_inflight == 0 {
                    return !sync_only;
                }
                let peers = eligible_peers();
                !peers
                    .iter()
                    .any(|(a, _)| a != prev && state.node_slots.inflight(a) < prev_inflight)
            }
            Strategy::LatencyBased => {
                let peers = eligible_peers();
                let prev_ms = peers
                    .iter()
                    .find(|(a, _)| a == prev)
                    .map(|(_, ms)| *ms)
                    .unwrap_or(0.0);
                !peers
                    .iter()
                    .any(|(a, ms)| a != prev && beats_latency_hysteresis(prev_ms, *ms))
            }
            Strategy::RoundRobin | Strategy::WeightedRoundRobin => !sync_only,
        }
    }

    /// Whether `addr` may still serve a session's offloaded reads (the sticky
    /// read node): the same tests [`Self::pick_standby`] applies, for one node.
    pub(super) fn still_read_target(
        state: &Arc<ServerState>,
        config: &ProxyConfig,
        addr: &str,
        sync_only: bool,
        refusable: Option<&(String, String)>,
    ) -> bool {
        if Self::is_write_target(state, config, addr)
            || refusable.is_some_and(|login| state.offload_refusals.refused(addr, login))
        {
            return false;
        }
        if sync_only
            && !Self::is_sync_standby(config, &state.primary_tracker.provider_members(), addr)
        {
            return false;
        }
        if state.authoritative_topology {
            let snapshot = state.routing.load();
            return snapshot.replicas.iter().any(|r| {
                r.address == addr
                    && config
                        .nodes
                        .iter()
                        .any(|n| n.enabled && n.address() == addr)
                    && Self::read_eligible(state, config, addr, r.lag_bytes)
            });
        }
        let health = state.health.load();
        let Some(h) = health.get(addr) else {
            return false;
        };
        h.healthy
            && config.nodes.iter().any(|n| {
                n.enabled
                    && n.address() == addr
                    && (n.role == NodeRole::Standby || n.role == NodeRole::ReadReplica)
            })
            && Self::read_eligible(state, config, addr, h.replication_lag_bytes)
    }

    /// Whether `addr` replicates synchronously: `[[nodes]] synchronous =
    /// true`, or the provider (Patroni) reports it as `sync_standby`.
    pub(super) fn is_sync_standby(
        config: &ProxyConfig,
        members: &[crate::primary_tracker::TopologyMember],
        addr: &str,
    ) -> bool {
        config
            .nodes
            .iter()
            .any(|n| n.synchronous && n.address() == addr)
            || members
                .iter()
                .any(|m| m.role == "sync_standby" && m.address == addr)
    }

    /// The session's home for statements the primary must serve, found
    /// without waiting: the provider's leader while its lease is valid, or
    /// (static topology) a healthy configured primary. `None` when there is
    /// none right now.
    pub(super) fn home_node(state: &ServerState, config: &ProxyConfig) -> Option<String> {
        if config.is_multi_writer() {
            return Self::pick_multi_writer_node(state, config);
        }
        if state.authoritative_topology {
            let snapshot = state.routing.load();
            return snapshot
                .write_leader(std::time::Instant::now())
                .filter(|a| config.nodes.iter().any(|n| n.enabled && n.address() == *a))
                .map(str::to_string);
        }
        let health = state.health.load();
        config
            .nodes
            .iter()
            .find(|n| {
                n.enabled
                    && n.role == NodeRole::Primary
                    && health.get(n.address()).map(|h| h.healthy).unwrap_or(false)
            })
            .map(|n| n.address().to_string())
    }

    /// Select an active writable node for a multi-writer topology (`[topology]
    /// multi_writer = true` or `role = "multi_writer" | "coordinator" | "router"`),
    /// honoring `[load_balancer] write_strategy` (falling back to `read_strategy`)
    /// and preferring nodes whose circuit breaker is closed.
    pub(super) fn pick_multi_writer_node(
        state: &ServerState,
        config: &ProxyConfig,
    ) -> Option<String> {
        let now = std::time::Instant::now();
        let health = state.health.load();
        let snapshot_writers: Option<Vec<String>> = if state.authoritative_topology {
            let snapshot = state.routing.load();
            if !snapshot.multi_writer {
                return snapshot
                    .write_leader(now)
                    .filter(|a| config.nodes.iter().any(|n| n.enabled && n.address() == *a))
                    .map(str::to_string);
            }
            Some(
                snapshot
                    .write_targets(now)
                    .into_iter()
                    .map(str::to_string)
                    .collect(),
            )
        } else {
            None
        };

        let candidates: Vec<&NodeConfig> = config
            .nodes
            .iter()
            .filter(|n| {
                if !n.enabled || state.node_overrides.is_overridden(n.address()) {
                    return false;
                }
                match &snapshot_writers {
                    Some(addrs) => addrs.iter().any(|a| a == n.address()),
                    None => {
                        n.role == NodeRole::Primary
                            && health.get(n.address()).map(|h| h.healthy).unwrap_or(false)
                    }
                }
            })
            .collect();
        if candidates.is_empty() {
            return None;
        }

        #[cfg(feature = "circuit-breaker")]
        let closed: Vec<&NodeConfig> = candidates
            .iter()
            .copied()
            .filter(|n| {
                state
                    .circuit_breaker
                    .as_ref()
                    .map(|cb| cb.get_breaker(n.address()).admits_now())
                    .unwrap_or(true)
            })
            .collect();
        #[cfg(not(feature = "circuit-breaker"))]
        let closed: Vec<&NodeConfig> = Vec::new();
        let pool = if closed.is_empty() {
            &candidates
        } else {
            &closed
        };

        let weights: Vec<u32> = pool.iter().map(|n| n.weight.max(1)).collect();
        let latency: Vec<f64> = pool
            .iter()
            .map(|n| health.get(n.address()).map(|h| h.latency_ms).unwrap_or(0.0))
            .collect();
        let idx = Self::choose_index_with_strategy(
            state,
            config.effective_write_strategy(),
            pool,
            &|n: &&NodeConfig| n.address(),
            &weights,
            &latency,
        )?;
        Some(pool[idx].address().to_string())
    }

    /// Whether a healthy read candidate may serve reads right now: its
    /// circuit is not open, it does not lag beyond `[lag_routing]`, and its
    /// smoothed probe latency does not hold it out (`[load_balancer]
    /// latency_threshold_ms`).
    pub(super) fn read_eligible(
        state: &Arc<ServerState>,
        config: &ProxyConfig,
        addr: &str,
        lag_bytes: Option<u64>,
    ) -> bool {
        if config.load_balancer.latency_threshold_ms > 0 && state.latency_gate.excludes(addr) {
            return false;
        }
        // Drop a standby whose circuit is open so reads avoid it.
        #[cfg(feature = "circuit-breaker")]
        if Self::circuit_is_open(state, addr) {
            return false;
        }
        // Drop a standby lagging beyond the configured byte threshold.
        #[cfg(feature = "lag-routing")]
        if Self::lag_excludes_standby(
            lag_bytes,
            config.lag_routing.max_lag_bytes,
            config.lag_routing.require_known_lag,
        ) {
            return false;
        }
        let _ = (state, config, addr, lag_bytes);
        true
    }

    /// Pick one of the read candidates (parallel to `weights` / `latency`;
    /// `addr_of` names each) with `[load_balancer] read_strategy` and pin the
    /// session to it. `None` when there is no candidate.
    async fn pin_read_target<C>(
        session: &Arc<ClientSession>,
        state: &Arc<ServerState>,
        config: &ProxyConfig,
        candidates: &[C],
        addr_of: impl Fn(&C) -> &str,
        weights: &[u32],
        latency: &[f64],
    ) -> Option<String> {
        let index = Self::choose_read_index(state, config, candidates, &addr_of, weights, latency)?;
        let node_addr = addr_of(&candidates[index]).to_string();

        let mut current = session.current_node.write().await;
        *current = Some(node_addr.clone());
        Some(node_addr)
    }

    fn choose_index_with_strategy<C>(
        state: &ServerState,
        strategy: Strategy,
        candidates: &[C],
        addr_of: &impl Fn(&C) -> &str,
        weights: &[u32],
        latency: &[f64],
    ) -> Option<usize> {
        if candidates.is_empty() {
            return None;
        }
        let attached: Vec<u64> =
            if matches!(strategy, Strategy::LeastConnections | Strategy::PowerOfTwo) {
                candidates
                    .iter()
                    .map(|c| state.node_slots.inflight(addr_of(c)) as u64)
                    .collect()
            } else {
                vec![0; candidates.len()]
            };

        let ticket = state.lb_state.rr_counter.fetch_add(1, Ordering::Relaxed);
        Some(
            Self::pick_read_node(strategy, weights, latency, &attached, ticket)
                .unwrap_or_else(|| (ticket as usize) % candidates.len()),
        )
    }

    pub(super) fn choose_read_index<C>(
        state: &Arc<ServerState>,
        config: &ProxyConfig,
        candidates: &[C],
        addr_of: &impl Fn(&C) -> &str,
        weights: &[u32],
        latency: &[f64],
    ) -> Option<usize> {
        Self::choose_index_with_strategy(
            state,
            config.load_balancer.read_strategy,
            candidates,
            addr_of,
            weights,
            latency,
        )
    }

    pub(super) async fn choose_placed_target(
        placement: &ReadPlacement,
        read: impl FnOnce() -> ReadRoute,
        ctx: PlacedContext<'_>,
    ) -> Result<Placed> {
        let counters = &ctx.state.metrics.policy.placement;
        let placeable = !ctx.session.in_transaction.load(Ordering::Relaxed)
            && ctx.state.cutover.load_full().is_none();
        if placeable && placement.force_primary {
            let (target, offloaded) = Self::choose_target_node(
                false,
                None,
                ctx.current_node,
                ReadRoute::Home,
                ctx.session,
                ctx.state,
                ctx.config,
            )
            .await?;
            return Ok(Placed::Target(target, offloaded));
        }
        if placeable
            && (placement.node.is_some()
                || placement.tag.is_some()
                || placement.custom_tag.is_some())
        {
            let movable = !ctx.reads.offload_on || ctx.reads.may_offload;
            let picked = if movable {
                Self::pick_placed(placement, ctx.reads.may_offload, &ctx).await
            } else {
                None
            };
            if let Some((target, offloaded, by_tag)) = picked {
                if let Some(tag) = by_tag {
                    counters.tagged[tag.index()].fetch_add(1, Ordering::Relaxed);
                } else if placement.node.is_some() {
                    counters.preferred.fetch_add(1, Ordering::Relaxed);
                }
                tracing::debug!(
                    target: "helios::routing",
                    node = %target,
                    tag = ?by_tag.map(RouteTag::as_str),
                    offloaded,
                    "placed read routed"
                );
                return Ok(Placed::Target(target, offloaded));
            }
            if placement.node.is_some() {
                counters.preferred_fallbacks.fetch_add(1, Ordering::Relaxed);
            }
            if let Some(tag) = placement.tag {
                counters.tag_fallbacks[tag.index()]
                    [PlacementCounters::fallback_index(placement.fallback)]
                .fetch_add(1, Ordering::Relaxed);
                tracing::debug!(
                    target: "helios::routing",
                    tag = tag.as_str(),
                    fallback = ?placement.fallback,
                    "no node of the read's tag can serve it"
                );
            }
            match placement.fallback {
                PlacementFallback::Refuse => {
                    let tag = placement
                        .tag
                        .map(RouteTag::as_str)
                        .or(placement.custom_tag.as_deref())
                        .unwrap_or("");
                    return Ok(Placed::Refused(format!(
                        "no enabled, healthy node tagged {tag:?} can serve this read \
                         ([routing_hints] vector_fallback = \"refuse\"); the statement was not run"
                    )));
                }
                PlacementFallback::Primary => {
                    let (target, offloaded) = Self::choose_target_node(
                        false,
                        None,
                        ctx.current_node,
                        ReadRoute::Home,
                        ctx.session,
                        ctx.state,
                        ctx.config,
                    )
                    .await?;
                    return Ok(Placed::Target(target, offloaded));
                }
                PlacementFallback::Read => {}
            }
        }
        let effective_read = if placeable && placement.force_read && ctx.reads.may_offload {
            ReadRoute::Offload
        } else {
            read()
        };
        if let (true, Some(bound)) = (placeable, placement.max_lag) {
            if let Some(placed) = Self::bounded_read(bound, effective_read, &ctx).await? {
                return Ok(placed);
            }
        }
        let (target, offloaded) = Self::choose_target_node(
            false,
            None,
            ctx.current_node,
            effective_read,
            ctx.session,
            ctx.state,
            ctx.config,
        )
        .await?;
        Ok(Placed::Target(target, offloaded))
    }

    async fn bounded_read(
        bound: Duration,
        read: ReadRoute,
        ctx: &PlacedContext<'_>,
    ) -> Result<Option<Placed>> {
        let counters = &ctx.state.metrics.policy.placement;
        match read {
            ReadRoute::Offload => {
                let login = Self::refusable_login(ctx.state, ctx.session).await;
                let chosen = {
                    let filter = CandidateFilter {
                        with_primary: false,
                        max_lag: Some(bound),
                        refusable: login.as_ref(),
                        session: Some(ctx.session.as_ref()),
                    };
                    let candidates = Self::read_candidates(ctx.state, ctx.config, |_| true, filter);
                    let sticky = ctx.session.read_node.lock().clone();
                    match sticky
                        .filter(|prev| candidates.iter().any(|c| c.node.address() == prev.as_str()))
                    {
                        Some(prev) => Some(prev),
                        None => {
                            let weights: Vec<u32> =
                                candidates.iter().map(|c| c.node.weight).collect();
                            let latency: Vec<f64> =
                                candidates.iter().map(|c| c.latency_ms).collect();
                            Self::choose_read_index(
                                ctx.state,
                                ctx.config,
                                &candidates,
                                &|c: &ReadCandidate<'_>| c.node.address(),
                                &weights,
                                &latency,
                            )
                            .map(|i| candidates[i].node.address().to_string())
                        }
                    }
                };
                if let Some(addr) = chosen {
                    counters.lag_bounded_standby.fetch_add(1, Ordering::Relaxed);
                    *ctx.session.read_node.lock() = Some(addr.clone());
                    *ctx.session.current_node.write().await = Some(addr.clone());
                    return Ok(Some(Placed::Target(addr, true)));
                }
            }
            ReadRoute::Stay => match ctx.current_node {
                Some(node)
                    if !Self::is_write_target(ctx.state, ctx.config, node)
                        && !Self::within_lag(ctx.state, node, bound) => {}
                _ => return Ok(None),
            },
            ReadRoute::Home => return Ok(None),
        }
        counters.lag_bounded_primary.fetch_add(1, Ordering::Relaxed);
        let (target, offloaded) = Self::choose_target_node(
            false,
            None,
            ctx.current_node,
            ReadRoute::Home,
            ctx.session,
            ctx.state,
            ctx.config,
        )
        .await?;
        Ok(Some(Placed::Target(target, offloaded)))
    }

    pub(super) fn within_lag(state: &ServerState, addr: &str, bound: Duration) -> bool {
        state
            .health
            .load()
            .get(addr)
            .and_then(|h| h.replay_lag_ms)
            .is_some_and(|ms| u128::from(ms) <= bound.as_millis())
    }

    async fn pick_placed(
        placement: &ReadPlacement,
        offload: bool,
        ctx: &PlacedContext<'_>,
    ) -> Option<(String, bool, Option<RouteTag>)> {
        let login = Self::refusable_login(ctx.state, ctx.session).await;
        if let Some(name) = placement.node.as_deref() {
            let candidates = Self::read_candidates(
                ctx.state,
                ctx.config,
                |n| n.is_named(name),
                CandidateFilter {
                    with_primary: true,
                    max_lag: placement.max_lag,
                    refusable: login.as_ref(),
                    session: Some(ctx.session.as_ref()),
                },
            );
            if let Some(c) = candidates.first() {
                let addr = c.node.address().to_string();
                let offloaded = offload && !c.primary;
                if offloaded {
                    *ctx.session.read_node.lock() = Some(addr.clone());
                    *ctx.session.current_node.write().await = Some(addr.clone());
                }
                return Some((addr, offloaded, None));
            }
        }
        let candidates = if let Some(tag) = placement.tag {
            Self::read_candidates(
                ctx.state,
                ctx.config,
                |n| tag.carried_by(n, ctx.config),
                CandidateFilter {
                    with_primary: true,
                    max_lag: placement.max_lag,
                    refusable: login.as_ref(),
                    session: Some(ctx.session.as_ref()),
                },
            )
        } else {
            let custom = placement.custom_tag.as_deref()?;
            Self::read_candidates(
                ctx.state,
                ctx.config,
                |n| n.has_tag(custom),
                CandidateFilter {
                    with_primary: true,
                    max_lag: placement.max_lag,
                    refusable: login.as_ref(),
                    session: Some(ctx.session.as_ref()),
                },
            )
        };
        if candidates.is_empty() {
            return None;
        }
        if offload {
            let sticky = ctx.session.read_node.lock().clone();
            if let Some(prev) = sticky.filter(|prev| {
                candidates
                    .iter()
                    .any(|c| !c.primary && c.node.address() == prev.as_str())
            }) {
                *ctx.session.current_node.write().await = Some(prev.clone());
                return Some((prev, true, placement.tag));
            }
        }
        let weights: Vec<u32> = candidates.iter().map(|c| c.node.weight).collect();
        let latency: Vec<f64> = candidates.iter().map(|c| c.latency_ms).collect();
        let index = Self::choose_read_index(
            ctx.state,
            ctx.config,
            &candidates,
            &|c: &ReadCandidate<'_>| c.node.address(),
            &weights,
            &latency,
        )?;
        let chosen = &candidates[index];
        let addr = chosen.node.address().to_string();
        let offloaded = offload && !chosen.primary;
        if offloaded {
            *ctx.session.read_node.lock() = Some(addr.clone());
            *ctx.session.current_node.write().await = Some(addr.clone());
        }
        Some((addr, offloaded, placement.tag))
    }

    #[cfg(feature = "wasm-plugins")]
    pub(super) fn session_tag_node<'c>(
        session: &ClientSession,
        state: &Arc<ServerState>,
        config: &'c ProxyConfig,
        tag: RouteTag,
    ) -> Option<&'c NodeConfig> {
        let candidates = Self::read_candidates(
            state,
            config,
            |n| tag.carried_by(n, config),
            CandidateFilter {
                with_primary: true,
                max_lag: None,
                refusable: None,
                session: Some(session),
            },
        );
        if candidates.is_empty() {
            return None;
        }
        let weights: Vec<u32> = candidates.iter().map(|c| c.node.weight).collect();
        let latency: Vec<f64> = candidates.iter().map(|c| c.latency_ms).collect();
        let attached = vec![0; candidates.len()];
        let ticket = splitmix64(session.id.as_u128() as u64);
        let index = Self::pick_read_node(
            config.load_balancer.read_strategy,
            &weights,
            &latency,
            &attached,
            ticket,
        )
        .unwrap_or(0);
        candidates.get(index).map(|c| c.node)
    }

    fn read_candidates<'c>(
        state: &Arc<ServerState>,
        config: &'c ProxyConfig,
        wanted: impl Fn(&NodeConfig) -> bool,
        filter: CandidateFilter<'_>,
    ) -> Vec<ReadCandidate<'c>> {
        let now = std::time::Instant::now();
        let health = state.health.load_full();
        let snapshot = state.authoritative_topology.then(|| state.routing.load());
        let leader = snapshot
            .as_ref()
            .and_then(|s| s.write_leader(now).map(str::to_string));
        let (min_lsn, explicit_lsn) = filter
            .session
            .map(|s| Self::effective_session_min_lsn(s, config))
            .unwrap_or((0, false));
        let cluster_has_lsn = if min_lsn > 0 {
            Self::any_standby_has_lsn(state, config)
        } else {
            false
        };
        let mut out = Vec::new();
        for node in config.nodes.iter().filter(|n| n.enabled && wanted(n)) {
            let addr = node.address();
            let h = health.get(addr);
            let healthy = h.is_some_and(|h| h.healthy);
            let primary = match &snapshot {
                Some(s) if s.multi_writer => {
                    s.active_writers(now).iter().any(|w| w.address == addr)
                }
                Some(_) => leader.as_deref() == Some(addr),
                None => node.role == NodeRole::Primary,
            };
            if primary {
                #[cfg(feature = "circuit-breaker")]
                let closed = !Self::circuit_is_open(state, addr);
                #[cfg(not(feature = "circuit-breaker"))]
                let closed = true;
                if filter.with_primary && healthy && closed {
                    out.push(ReadCandidate {
                        node,
                        primary: true,
                        latency_ms: h.map_or(0.0, |h| h.latency_ms),
                    });
                }
                continue;
            }
            let (listed, lag_bytes, latency_ms, replay_lsn) = match &snapshot {
                Some(s) => match s.replicas.iter().find(|r| r.address == addr) {
                    Some(r) => (true, r.lag_bytes, r.latency_ms, r.replay_lsn),
                    None => (false, None, 0.0, None),
                },
                None => (
                    healthy,
                    h.and_then(|h| h.replication_lag_bytes),
                    h.map_or(0.0, |h| h.latency_ms),
                    h.and_then(|h| h.replay_lsn),
                ),
            };
            let lsn_ok = min_lsn == 0
                || Self::standby_satisfies_min_lsn(
                    replay_lsn,
                    min_lsn,
                    explicit_lsn,
                    cluster_has_lsn,
                );
            if listed
                && lsn_ok
                && Self::read_eligible(state, config, addr, lag_bytes)
                && filter
                    .max_lag
                    .is_none_or(|bound| Self::within_lag(state, addr, bound))
                && !filter
                    .refusable
                    .is_some_and(|login| state.offload_refusals.refused(addr, login))
            {
                out.push(ReadCandidate {
                    node,
                    primary: false,
                    latency_ms,
                });
            }
        }
        out
    }

    /// Select a backend node for initial connection.
    /// Prefers primary but falls back to standbys for read connections.
    pub(super) async fn select_node(
        session: &Arc<ClientSession>,
        state: &Arc<ServerState>,
        config: &ProxyConfig,
    ) -> Result<String> {
        // If in a transaction, stick to the current node
        if session
            .in_transaction
            .load(std::sync::atomic::Ordering::Relaxed)
        {
            if let Some(node) = session.current_node.read().await.clone() {
                return Ok(node);
            }
        }

        // Scope the `ArcSwap::Guard` before any `.await` so the future stays `Send`.
        let chosen = {
            let health = state.health.load();
            let healthy_nodes: Vec<&NodeConfig> = config
                .nodes
                .iter()
                .filter(|n| {
                    n.enabled && health.get(n.address()).map(|h| h.healthy).unwrap_or(false)
                })
                .collect();

            if healthy_nodes.is_empty() {
                None
            } else if config.is_multi_writer() {
                Self::pick_multi_writer_node(state, config).or_else(|| {
                    healthy_nodes
                        .iter()
                        .find(|n| n.role == NodeRole::Standby)
                        .map(|n| {
                            tracing::warn!(
                                "Multi-writer primaries unavailable, connecting to standby for initial session"
                            );
                            n.address().to_string()
                        })
                })
            } else {
                let leader = if state.authoritative_topology {
                    Self::snapshot_leader(state, config)
                        .filter(|addr| healthy_nodes.iter().any(|n| n.address() == addr))
                } else {
                    None
                };
                leader
                    .or_else(|| {
                        healthy_nodes
                            .iter()
                            .find(|n| n.role == NodeRole::Primary)
                            .map(|n| n.address().to_string())
                    })
                    .or_else(|| {
                        healthy_nodes
                            .iter()
                            .find(|n| n.role == NodeRole::Standby)
                            .map(|n| {
                                tracing::warn!(
                                    "Primary unavailable, connecting to standby for initial session"
                                );
                                n.address().to_string()
                            })
                    })
            }
        };

        let Some(node_addr) = chosen else {
            return Err(ProxyError::NoHealthyNodes);
        };
        let mut current = session.current_node.write().await;
        *current = Some(node_addr.clone());
        Ok(node_addr)
    }

    /// Node selection for a new client startup, with the bounded wait of
    /// `[limits] startup_node_wait_ms`. A startup that finds no eligible
    /// healthy node (both nodes marked unhealthy during a promotion, before the
    /// health checker re-marks the new leader) polls [`Self::select_node`] with
    /// the reconnect backoff until one is eligible or the wait expires; only
    /// then is it refused with `NoHealthyNodes` (08006). The healthy path is
    /// the first `select_node` call and nothing else. No lock is held across
    /// the sleep, and the waiting task owns nothing but its deadline, so a
    /// dropped (disconnected) waiter frees everything it holds.
    pub(super) async fn select_node_for_startup(
        session: &Arc<ClientSession>,
        state: &Arc<ServerState>,
        config: &ProxyConfig,
    ) -> Result<String> {
        let mut changes = state.routing.subscribe();
        match Self::select_node(session, state, config).await {
            Err(ProxyError::NoHealthyNodes) if !state.limits.startup_node_wait.is_zero() => {}
            other => return other,
        }
        state.metrics.startup_waits.fetch_add(1, Ordering::Relaxed);
        let deadline = tokio::time::Instant::now() + state.limits.startup_node_wait;
        let seed = session.id.as_u128() as u64;
        let mut attempt: u32 = 0;
        loop {
            let now = tokio::time::Instant::now();
            if now >= deadline {
                state
                    .metrics
                    .startup_wait_timeouts
                    .fetch_add(1, Ordering::Relaxed);
                tracing::warn!(
                    waited_ms = state.limits.startup_node_wait.as_millis() as u64,
                    "startup: no eligible healthy node within [limits] startup_node_wait_ms; refusing"
                );
                return Err(ProxyError::NoHealthyNodes);
            }
            // The last retry runs at the deadline itself, so a node that
            // became eligible in the final sleep still serves the client.
            Self::routing_pause(
                state,
                &mut changes,
                Self::switchover_backoff(state, attempt, seed),
                seed,
                attempt,
                deadline,
            )
            .await;
            attempt = attempt.saturating_add(1);
            match Self::select_node(session, state, config).await {
                Err(ProxyError::NoHealthyNodes) => continue,
                other => return other,
            }
        }
    }
}

#[cfg(test)]
mod routing_px_p02_tests {
    use super::*;
    use crate::config::{StandbyReads, Strategy};

    fn multi_standby_config(strategy: Strategy) -> ProxyConfig {
        let mut cfg = ProxyConfig::default();
        cfg.add_node("127.0.0.1:15432", "primary").unwrap();
        cfg.add_node("127.0.0.1:15433", "standby").unwrap();
        cfg.add_node("127.0.0.1:15434", "standby").unwrap();
        cfg.load_balancer.standby_reads = StandbyReads::Async;
        cfg.load_balancer.read_strategy = strategy;
        cfg
    }

    #[tokio::test]
    async fn least_connections_uses_o1_node_slots_inflight_and_switches_when_busy() {
        let cfg = multi_standby_config(Strategy::LeastConnections);
        let server = ProxyServer::new(cfg.clone()).unwrap();
        let session = ClientSession::new_for_test();

        let _busy = server.state.node_slots.track_inflight("127.0.0.1:15433");
        let (first, offloaded) = ProxyServer::choose_target_node(
            false,
            None,
            Some("127.0.0.1:15432"),
            ReadRoute::Offload,
            &session,
            &server.state,
            &cfg,
        )
        .await
        .unwrap();
        assert!(offloaded);
        assert_eq!(
            first, "127.0.0.1:15434",
            "LeastConnections must route away from standby with active inflight request"
        );

        // Now load `15434` with 2 inflight requests and free `15433`: sticky standby switches!
        drop(_busy);
        let _g1 = server.state.node_slots.track_inflight("127.0.0.1:15434");
        let _g2 = server.state.node_slots.track_inflight("127.0.0.1:15434");
        let (second, offloaded2) = ProxyServer::choose_target_node(
            false,
            None,
            Some("127.0.0.1:15432"),
            ReadRoute::Offload,
            &session,
            &server.state,
            &cfg,
        )
        .await
        .unwrap();
        assert!(offloaded2);
        assert_eq!(
            second, "127.0.0.1:15433",
            "LeastConnections must leave busy sticky standby for idle peer"
        );
    }

    #[tokio::test]
    async fn latency_hysteresis_prevents_jitter_oscillation_and_switches_on_real_shift() {
        let cfg = multi_standby_config(Strategy::LatencyBased);
        let server = ProxyServer::new(cfg.clone()).unwrap();
        let session = ClientSession::new_for_test();

        let set_latencies = |s1_ms: f64, s2_ms: f64| {
            let mut h = (*server.state.health.load_full()).clone();
            h.get_mut("127.0.0.1:15433").unwrap().latency_ms = s1_ms;
            h.get_mut("127.0.0.1:15434").unwrap().latency_ms = s2_ms;
            server.state.health.store(Arc::new(h));
        };

        set_latencies(10.0, 12.0);
        let (first, _) = ProxyServer::choose_target_node(
            false,
            None,
            Some("127.0.0.1:15432"),
            ReadRoute::Offload,
            &session,
            &server.state,
            &cfg,
        )
        .await
        .unwrap();
        assert_eq!(first, "127.0.0.1:15433");

        // Minor jitter (`15434` = 9.5ms vs `15433` = 10.0ms -> within 15% + 0.5ms band): stays put!
        set_latencies(10.0, 9.5);
        let (within_band, _) = ProxyServer::choose_target_node(
            false,
            None,
            Some("127.0.0.1:15432"),
            ReadRoute::Offload,
            &session,
            &server.state,
            &cfg,
        )
        .await
        .unwrap();
        assert_eq!(within_band, "127.0.0.1:15433");

        // Real latency shift (`15433` = 25.0ms vs `15434` = 5.0ms): switches!
        set_latencies(25.0, 5.0);
        let (switched, _) = ProxyServer::choose_target_node(
            false,
            None,
            Some("127.0.0.1:15432"),
            ReadRoute::Offload,
            &session,
            &server.state,
            &cfg,
        )
        .await
        .unwrap();
        assert_eq!(switched, "127.0.0.1:15434");
    }

    #[cfg(feature = "pool-modes")]
    #[tokio::test]
    async fn pooled_round_robin_re_evaluates_standbys_across_requests() {
        let mut cfg = multi_standby_config(Strategy::RoundRobin);
        cfg.pool_mode.mode = crate::config::PoolingMode::Transaction;
        let server = ProxyServer::new(cfg.clone()).unwrap();
        let session = ClientSession::new_for_test();

        let (r1, _) = ProxyServer::choose_target_node(
            false,
            None,
            Some("127.0.0.1:15432"),
            ReadRoute::Offload,
            &session,
            &server.state,
            &cfg,
        )
        .await
        .unwrap();
        let (r2, _) = ProxyServer::choose_target_node(
            false,
            None,
            Some("127.0.0.1:15432"),
            ReadRoute::Offload,
            &session,
            &server.state,
            &cfg,
        )
        .await
        .unwrap();
        assert_ne!(
            r1, r2,
            "Transaction-pooled RoundRobin must distribute non-pinned reads across standbys"
        );
    }
}
