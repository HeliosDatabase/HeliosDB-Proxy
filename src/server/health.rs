use super::*;

/// One node's probe result: its latency, optional replication lag in bytes,
/// raw WAL LSN / commit positions (`PX-S02`), and server parameters.
#[derive(Debug, Clone, Default)]
pub(super) struct NodeProbeSample {
    pub(super) latency_ms: f64,
    pub(super) lag_bytes: Option<u64>,
    pub(super) replay_lag_ms: Option<u64>,
    pub(super) primary_lsn: Option<u64>,
    pub(super) replay_lsn: Option<u64>,
    pub(super) server_params: Vec<(String, String)>,
}

/// Standby-side lag probe: replay LSN plus age in milliseconds of the last
/// replayed transaction (`NULL` before any).
pub(super) const REPLICA_LAG_QUERY: &str = "SELECT pg_last_wal_replay_lsn()::text, \
     (EXTRACT(EPOCH FROM (clock_timestamp() - pg_last_xact_replay_timestamp())) * 1000)::bigint";

type ProbeOutcome = Result<NodeProbeSample>;

impl ProxyServer {
    /// Spawn health checker background task
    pub(super) fn spawn_health_checker(&self) -> tokio::task::JoinHandle<()> {
        let state = self.state.clone();
        let mut shutdown_rx = self.shutdown_tx.subscribe();
        if let Some(msg) =
            crate::check_cli::lag_or_causal_lsn_health_user_warning(&state.live_config.load())
        {
            tracing::warn!("{msg}");
        }

        tokio::spawn(async move {
            // Clamp to a 1s floor: `tokio::time::interval` panics on a zero
            // period, which would silently kill this task (it would then never
            // probe, so the proxy keeps routing to dead backends). `validate()`
            // already rejects 0 in a file config; this defends a
            // programmatically-built or reloaded config too.
            let mut current_interval_secs =
                state.live_config.load().health.check_interval_secs.max(1);
            let mut interval =
                tokio::time::interval(std::time::Duration::from_secs(current_interval_secs));

            loop {
                tokio::select! {
                    _ = interval.tick() => {
                        // Read the live config each tick so a SIGHUP that
                        // adds/removes nodes or adjusts check_interval_secs
                        // takes effect without restarting.
                        let config = state.live_config.load_full();
                        let wanted_secs = config.health.check_interval_secs.max(1);
                        if wanted_secs != current_interval_secs {
                            current_interval_secs = wanted_secs;
                            interval = tokio::time::interval(
                                std::time::Duration::from_secs(current_interval_secs),
                            );
                            interval.reset();
                        }
                        // Dispatch per-node probes independently (`PX-P02`):
                        // each node is guarded by `ProbeInFlightGuard`, so a
                        // slow or blackholed node never stalls sibling nodes'
                        // health ticks or piles up overlapping probes on itself.
                        Self::launch_health_tick(&state, &config);
                    }
                    _ = shutdown_rx.recv() => {
                        break;
                    }
                }
            }
        })
    }

    /// Launch non-blocking per-node probes for one health-checker tick (`PX-P02`).
    fn launch_health_tick(state: &Arc<ServerState>, config: &Arc<ProxyConfig>) {
        let timeout = Duration::from_secs(config.health.check_timeout_secs);
        let mut sharded_handled = std::collections::HashSet::new();
        if let Some(sh) = state.sharding.as_ref() {
            let snap = sh.map.snapshot();
            let measure_shard_lag = config.health.user.is_some()
                && (Self::measures_lag(config) || config.lag_routing.max_lag_bytes > 0);
            let lag_source_addr = Self::lag_source(state, config).map(|s| s.address().to_string());
            for shard in &snap.shards {
                sharded_handled.insert(shard.primary.clone());
                for rep in &shard.replicas {
                    sharded_handled.insert(rep.clone());
                }
                let primary_addr = shard.primary.clone();
                let replicas = shard.replicas.clone();
                let sample_pri_lsn = measure_shard_lag
                    && (!replicas.is_empty()
                        || lag_source_addr.as_deref() == Some(primary_addr.as_str()));
                let Some(guard) = state.latency_gate.try_acquire_probe(&primary_addr) else {
                    continue;
                };
                let st = Arc::clone(state);
                let cfg = Arc::clone(config);
                let tls_cfg = state.backend_tls_config.load_full();
                tokio::spawn(async move {
                    let _guard = guard;
                    let res = Self::probe_node_with_tls(
                        &cfg,
                        tls_cfg.clone(),
                        &primary_addr,
                        false,
                        sample_pri_lsn,
                        None,
                        Some(&st.metrics.policy),
                        timeout,
                    )
                    .await;
                    let shard_pri_lsn = res.as_ref().ok().and_then(|s| s.primary_lsn);
                    Self::apply_probe_results(&st, &cfg, vec![(primary_addr.clone(), res)]);
                    for rep in replicas {
                        let Some(rguard) = st.latency_gate.try_acquire_probe(&rep) else {
                            continue;
                        };
                        let st2 = Arc::clone(&st);
                        let cfg2 = Arc::clone(&cfg);
                        let tls2 = tls_cfg.clone();
                        tokio::spawn(async move {
                            let _rguard = rguard;
                            let r = Self::probe_node_with_tls(
                                &cfg2,
                                tls2,
                                &rep,
                                measure_shard_lag,
                                false,
                                shard_pri_lsn,
                                Some(&st2.metrics.policy),
                                timeout,
                            )
                            .await;
                            Self::apply_probe_results(&st2, &cfg2, vec![(rep, r)]);
                        });
                    }
                });
            }
        }

        let remaining_nodes: Vec<&NodeConfig> = config
            .nodes
            .iter()
            .filter(|n| !sharded_handled.contains(n.address()))
            .collect();
        if remaining_nodes.is_empty() {
            return;
        }

        let lag_source = Self::lag_source(state, config).cloned();
        let source_addr = lag_source.as_ref().map(|s| s.address().to_string());
        let needs_primary_lsn = lag_source.is_some() && Self::measures_lag(config);

        if needs_primary_lsn {
            // Spawn non-lag-sampled nodes immediately so primary probes never
            // wait on LSN sampling; lag-sampled replicas run right after the
            // bounded primary LSN sample without blocking the ticker loop.
            let mut lag_nodes = Vec::new();
            for node in &remaining_nodes {
                if Self::samples_lag(state, node, lag_source.as_ref()) {
                    lag_nodes.push(node.address().to_string());
                    continue;
                }
                let addr = node.address().to_string();
                let is_primary = source_addr.as_deref() == Some(addr.as_str());
                let Some(guard) = state.latency_gate.try_acquire_probe(&addr) else {
                    continue;
                };
                let st = Arc::clone(state);
                let cfg = Arc::clone(config);
                let tls_cfg = state.backend_tls_config.load_full();
                tokio::spawn(async move {
                    let _guard = guard;
                    let r = Self::probe_node_with_tls(
                        &cfg,
                        tls_cfg,
                        &addr,
                        false,
                        is_primary,
                        None,
                        Some(&st.metrics.policy),
                        timeout,
                    )
                    .await;
                    Self::apply_probe_results(&st, &cfg, vec![(addr, r)]);
                });
            }
            if !lag_nodes.is_empty() {
                let st = Arc::clone(state);
                let cfg = Arc::clone(config);
                let source = lag_source.expect("checked is_some");
                tokio::spawn(async move {
                    let primary_lsn =
                        Self::probe_primary_lsn(&cfg, &source, Some(&st.metrics.policy), timeout)
                            .await;
                    if let Some(lsn) = primary_lsn {
                        st.latest_primary_lsn.fetch_max(lsn, Ordering::AcqRel);
                        let _writers = st.health_write.lock();
                        let mut next = (*st.health.load_full()).clone();
                        let src_addr = source.address().to_string();
                        if let Some(nh) = next.get_mut(&src_addr) {
                            nh.primary_lsn = Some(lsn);
                            st.health.store(Arc::new(next));
                            Self::publish_routing(&st);
                        }
                    }
                    for addr in lag_nodes {
                        let Some(guard) = st.latency_gate.try_acquire_probe(&addr) else {
                            continue;
                        };
                        let st2 = Arc::clone(&st);
                        let cfg2 = Arc::clone(&cfg);
                        let tls_cfg2 = st.backend_tls_config.load_full();
                        tokio::spawn(async move {
                            let _guard = guard;
                            let r = Self::probe_node_with_tls(
                                &cfg2,
                                tls_cfg2,
                                &addr,
                                true,
                                false,
                                primary_lsn,
                                Some(&st2.metrics.policy),
                                timeout,
                            )
                            .await;
                            Self::apply_probe_results(&st2, &cfg2, vec![(addr, r)]);
                        });
                    }
                });
            }
            return;
        }

        for node in remaining_nodes {
            let addr = node.address().to_string();
            let is_primary = source_addr.as_deref() == Some(addr.as_str());
            let Some(guard) = state.latency_gate.try_acquire_probe(&addr) else {
                continue;
            };
            let st = Arc::clone(state);
            let cfg = config.clone();
            let tls_cfg = state.backend_tls_config.load_full();
            tokio::spawn(async move {
                let _guard = guard;
                let r = Self::probe_node_with_tls(
                    &cfg,
                    tls_cfg,
                    &addr,
                    false,
                    is_primary,
                    None,
                    Some(&st.metrics.policy),
                    timeout,
                )
                .await;
                Self::apply_probe_results(&st, &cfg, vec![(addr, r)]);
            });
        }
    }

    /// Check health of all nodes.
    ///
    /// Probes run concurrently (one slow/unreachable node no longer delays
    /// detection on the others — lowers the failover-detection latency
    /// floor), guarded per node by `ProbeInFlightGuard` so concurrent sweeps
    /// never overlap on the same backend.
    #[cfg(test)]
    pub(super) async fn check_all_nodes(state: &Arc<ServerState>, config: &ProxyConfig) {
        // Probe every node in parallel (owned address + timeout so each
        // probe is 'static and runs on its own task).
        let timeout = Duration::from_secs(config.health.check_timeout_secs);
        // H-04: with credentials configured, sample the primary's current WAL
        // position once per sweep so each standby's replay position becomes a
        // byte lag. Best-effort; any failure leaves lag unknown.
        let lag_source = Self::lag_source(state, config);
        let source_addr = lag_source.map(|s| s.address().to_string());
        let primary_lsn = match lag_source {
            Some(source) if Self::measures_lag(config) => {
                Self::probe_primary_lsn(config, source, Some(&state.metrics.policy), timeout).await
            }
            _ => None,
        };

        let mut set = tokio::task::JoinSet::new();
        for node in &config.nodes {
            let addr = node.address().to_string();
            let Some(guard) = state.latency_gate.try_acquire_probe(&addr) else {
                continue;
            };
            let cfg = config.clone();
            let tls_cfg = state.backend_tls_config.load_full();
            let samples_lag = Self::samples_lag(state, node, lag_source);
            let is_primary = source_addr.as_deref() == Some(addr.as_str());
            let policy = Arc::clone(&state.metrics.policy);
            set.spawn(async move {
                let _guard = guard;
                let mut r = Self::probe_node_with_tls(
                    &cfg,
                    tls_cfg,
                    &addr,
                    samples_lag,
                    is_primary,
                    primary_lsn,
                    Some(&policy),
                    timeout,
                )
                .await;
                if is_primary {
                    if let (Ok(sample), Some(lsn)) = (&mut r, primary_lsn) {
                        sample.primary_lsn = sample.primary_lsn.or(Some(lsn));
                    }
                }
                (addr, r)
            });
        }
        let mut results = Vec::with_capacity(config.nodes.len());
        while let Some(joined) = set.join_next().await {
            if let Ok(pair) = joined {
                results.push(pair);
            }
        }
        if let Some(sh) = state.sharding.as_ref() {
            let snap = sh.map.snapshot();
            let measure_shard_lag = config.health.user.is_some()
                && (Self::measures_lag(config) || config.lag_routing.max_lag_bytes > 0);
            for shard in &snap.shards {
                if !results.iter().any(|(a, _)| a == &shard.primary) {
                    if let Some(_guard) = state.latency_gate.try_acquire_probe(&shard.primary) {
                        let r = Self::probe_node_with_tls(
                            config,
                            state.backend_tls_config.load_full(),
                            &shard.primary,
                            false,
                            measure_shard_lag
                                && (!shard.replicas.is_empty()
                                    || source_addr.as_deref() == Some(shard.primary.as_str())),
                            None,
                            Some(&state.metrics.policy),
                            timeout,
                        )
                        .await;
                        results.push((shard.primary.clone(), r));
                    }
                }
                let pri_lsn = results
                    .iter()
                    .find(|(a, _)| a == &shard.primary)
                    .and_then(|(_, r)| r.as_ref().ok().and_then(|s| s.primary_lsn));
                for rep in &shard.replicas {
                    if !results.iter().any(|(a, _)| a == rep) {
                        if let Some(_guard) = state.latency_gate.try_acquire_probe(rep) {
                            let r = Self::probe_node_with_tls(
                                config,
                                state.backend_tls_config.load_full(),
                                rep,
                                measure_shard_lag,
                                false,
                                pri_lsn,
                                Some(&state.metrics.policy),
                                timeout,
                            )
                            .await;
                            results.push((rep.clone(), r));
                        }
                    }
                }
            }
        }
        if !results.is_empty() {
            Self::apply_probe_results(state, config, results);
        }
    }

    /// Probe one node immediately, outside the sweep cadence, and fold the
    /// result into the health snapshot by the same rules as a sweep. Used when
    /// the primary tracker resolves a new leader, so the leader's first success
    /// does not wait for the next `check_interval_secs` tick. A node that is
    /// not an enabled configured node (or already has a probe in flight) is ignored.
    pub(super) async fn probe_node_now(state: &Arc<ServerState>, addr: &str) {
        let config = state.live_config.load_full();
        if !config
            .nodes
            .iter()
            .any(|n| n.enabled && n.address() == addr)
        {
            return;
        }
        let Some(_guard) = state.latency_gate.try_acquire_probe(addr) else {
            return;
        };
        let timeout = Duration::from_secs(config.health.check_timeout_secs);
        let is_primary = Self::lag_source(state, &config).is_some_and(|s| s.address() == addr);
        let tls_cfg = state.backend_tls_config.load_full();
        let result = Self::probe_node_with_tls(
            &config,
            tls_cfg,
            addr,
            false,
            is_primary,
            None,
            Some(&state.metrics.policy),
            timeout,
        )
        .await;
        Self::apply_probe_results(state, &config, vec![(addr.to_string(), result)]);
    }

    /// Fold probe results into a new health snapshot and publish it. Shared by
    /// the periodic sweep and the immediate leader probe.
    fn apply_probe_results(
        state: &Arc<ServerState>,
        config: &ProxyConfig,
        results: Vec<(String, ProbeOutcome)>,
    ) {
        // Clone-and-modify the current snapshot, then atomically swap it in.
        // Hold the write lock so a concurrent in-band demotion landing in this
        // load→store window (or a SIGHUP reconcile) cannot clobber, or be
        // clobbered by, this full-map rebuild. All node probing above already
        // completed; no await is held under the guard.
        let _writers = state.health_write.lock();
        let mut next = (*state.health.load_full()).clone();
        // Always fold successful probe latencies into `latency_gate` (`PX-P02`):
        // feeds EWMA-smoothed `latency_ms` into `NodeHealth` and `RoutingView`
        // even when `latency_threshold_ms == 0`, while also enforcing threshold
        // exclusion when `latency_threshold_ms > 0`.
        let samples: Vec<(String, f64)> = results
            .iter()
            .filter_map(|(addr, r)| r.as_ref().ok().map(|s| (addr.clone(), s.latency_ms)))
            .collect();
        if !samples.is_empty() {
            state.latency_gate.observe(&config.load_balancer, &samples);
        }
        for (addr, result) in results {
            if let Some(node_health) = next.get_mut(&addr) {
                let (ok, sample) = match result {
                    Ok(s) => (true, Some(s)),
                    Err(e) => {
                        node_health.last_error = Some(e.to_string());
                        (false, None)
                    }
                };
                let (healthy, sc, fc) = Self::advance_health(
                    node_health.healthy,
                    node_health.success_count,
                    node_health.failure_count,
                    ok,
                    config.health.failure_threshold,
                    config.health.success_threshold,
                );
                let was_healthy = node_health.healthy;
                node_health.healthy = healthy;
                node_health.success_count = sc;
                node_health.failure_count = fc;
                if let Some(sample) = sample {
                    node_health.latency_ms = state
                        .latency_gate
                        .smoothed_ms(&addr)
                        .unwrap_or(sample.latency_ms);
                    node_health.last_error = None;
                    if let Some(lag) = sample.lag_bytes {
                        node_health.replication_lag_bytes = Some(lag);
                        node_health.replay_lag_ms = sample.replay_lag_ms;
                        node_health.lag_sampled_at = Some(chrono::Utc::now());
                    }
                    if let Some(p_lsn) = sample.primary_lsn {
                        node_health.primary_lsn = Some(p_lsn);
                        if state.sharding.is_none()
                            || Self::lag_source(state, config)
                                .map(|s| s.address() == addr)
                                .unwrap_or(true)
                        {
                            state.latest_primary_lsn.fetch_max(p_lsn, Ordering::AcqRel);
                        }
                    }
                    if let Some(r_lsn) = sample.replay_lsn {
                        node_health.replay_lsn = Some(r_lsn);
                    }
                    for (k, v) in &sample.server_params {
                        if let Some(sh) = state.sharding.as_ref() {
                            sh.map.observe_parameter_status(&addr, k, v);
                        }
                        if k.eq_ignore_ascii_case("server_version") {
                            let mut entry = state
                                .metrics
                                .policy
                                .shard_nodes
                                .entry(addr.clone())
                                .or_default();
                            if entry.server_version.as_deref() != Some(v.as_str()) {
                                entry.server_version = Some(v.clone());
                            }
                        } else if k.get(..4).is_some_and(|p| p.eq_ignore_ascii_case("hdb_")) {
                            let mut entry = state
                                .metrics
                                .policy
                                .shard_nodes
                                .entry(addr.clone())
                                .or_default();
                            if k.eq_ignore_ascii_case("hdb_shard_id") {
                                entry.shard_id = Some(v.clone());
                            } else if k.eq_ignore_ascii_case("hdb_shard_epoch") {
                                entry.shard_epoch = Some(v.clone());
                            } else if k.eq_ignore_ascii_case("hdb_node_id") {
                                entry.node_id = Some(v.clone());
                            }
                            entry.hdb_params.insert(k.clone(), v.clone());
                        }
                    }
                }
                if was_healthy && !healthy {
                    tracing::warn!(
                        "Node {} marked unhealthy after {} failures",
                        addr,
                        node_health.failure_count
                    );
                } else if !was_healthy && healthy {
                    tracing::info!(
                        "Node {} recovered after {} consecutive successes",
                        addr,
                        node_health.success_count
                    );
                }
                node_health.last_check = chrono::Utc::now();
            }
        }
        Self::apply_node_overrides(&state.node_overrides, &mut next);
        state.health.store(Arc::new(next));
        Self::publish_routing(state);
    }

    /// Advance the consecutive success/failure counters and decide health
    /// (H-03). A healthy node stays healthy on success; a node marked
    /// unhealthy only returns to healthy after `success_threshold` consecutive
    /// successes. Failures always count toward `failure_threshold`. Pure so the
    /// policy is unit-tested without a backend.
    pub(super) fn advance_health(
        healthy: bool,
        success_count: u32,
        failure_count: u32,
        ok: bool,
        failure_threshold: u32,
        success_threshold: u32,
    ) -> (bool, u32, u32) {
        if ok {
            let sc = success_count.saturating_add(1);
            (healthy || sc >= success_threshold.max(1), sc, 0)
        } else {
            let fc = failure_count.saturating_add(1);
            let now_healthy = if fc >= failure_threshold.max(1) {
                false
            } else {
                healthy
            };
            (now_healthy, 0, fc)
        }
    }

    /// The node whose WAL position replica lag is measured against (H-04).
    /// Static topology: the first enabled configured primary. Under a
    /// provider: the published write leader (H-01 step 3), so lag keeps being
    /// measured against the real primary after a promotion.
    pub(super) fn lag_source<'c>(
        state: &ServerState,
        config: &'c ProxyConfig,
    ) -> Option<&'c NodeConfig> {
        if state.authoritative_topology {
            let snapshot = state.routing.load();
            let leader = snapshot.write_leader(std::time::Instant::now())?;
            return config
                .nodes
                .iter()
                .find(|n| n.enabled && n.address() == leader);
        }
        config
            .nodes
            .iter()
            .find(|n| n.role == NodeRole::Primary && n.enabled)
    }

    /// Whether sweeps measure standby lag: with `[health] user` and any of
    /// `[lag_routing] enabled`, `causal_lsn`, or `[routing_hints] enabled`.
    pub(super) fn measures_lag(config: &ProxyConfig) -> bool {
        config.health.user.is_some()
            && (config.lag_routing.enabled
                || config.lag_routing.causal_lsn
                || (cfg!(feature = "routing-hints") && config.routing_hints.enabled))
    }

    /// Whether `node`'s probe samples replica lag. Static topology: the
    /// configured standbys and replicas. Under a provider: every node except
    /// the leader, so a demoted former primary is measured and the promoted
    /// former standby is not.
    pub(super) fn samples_lag(
        state: &ServerState,
        node: &NodeConfig,
        source: Option<&NodeConfig>,
    ) -> bool {
        if state.authoritative_topology {
            let snapshot = state.routing.load();
            if snapshot.multi_writer {
                return !snapshot.writers.iter().any(|w| w.address == node.address());
            }
            return source.is_some_and(|s| s.address() != node.address());
        }
        matches!(node.role, NodeRole::Standby | NodeRole::ReadReplica)
    }

    /// One node probe (H-03/H-04): a credential-less protocol probe by default,
    /// or `check_query` plus a WAL-position lag probe (when `samples_lag`)
    /// when `[health] user` is configured. Returns `(latency_ms, lag_bytes)`.
    #[allow(dead_code)]
    pub(super) async fn probe_node(
        health: &crate::config::HealthConfig,
        addr: &str,
        samples_lag: bool,
        samples_primary_lsn: bool,
        primary_lsn: Option<u64>,
        timeout: Duration,
    ) -> ProbeOutcome {
        Self::probe_node_inner(
            health,
            addr,
            samples_lag,
            samples_primary_lsn,
            primary_lsn,
            None,
            timeout,
            crate::backend::TlsMode::Prefer,
            crate::backend::tls::default_client_config(),
            None,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) async fn probe_node_with_tls(
        config: &ProxyConfig,
        tls_config: Arc<rustls::ClientConfig>,
        addr: &str,
        samples_lag: bool,
        samples_primary_lsn: bool,
        primary_lsn: Option<u64>,
        policy: Option<&crate::server::SessionPolicyCounters>,
        timeout: Duration,
    ) -> ProbeOutcome {
        let tls_mode = if config.tls.is_some() {
            config.backend_tls_mode()
        } else {
            crate::backend::TlsMode::Prefer
        };
        let tls_sni = config.node_tls_sni(addr);
        Self::probe_node_inner(
            &config.health,
            addr,
            samples_lag,
            samples_primary_lsn,
            primary_lsn,
            policy,
            timeout,
            tls_mode,
            tls_config,
            tls_sni,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn probe_node_inner(
        health: &crate::config::HealthConfig,
        addr: &str,
        samples_lag: bool,
        samples_primary_lsn: bool,
        primary_lsn: Option<u64>,
        policy: Option<&crate::server::SessionPolicyCounters>,
        timeout: Duration,
        tls_mode: crate::backend::TlsMode,
        tls_config: Arc<rustls::ClientConfig>,
        tls_sni: Option<&str>,
    ) -> ProbeOutcome {
        if health.user.is_none() {
            return Self::check_node_addr(addr, timeout)
                .await
                .map(|latency_ms| NodeProbeSample {
                    latency_ms,
                    ..Default::default()
                });
        }
        Self::check_node_query_with_tls(
            health,
            addr,
            samples_lag,
            samples_primary_lsn,
            primary_lsn,
            policy,
            timeout,
            tls_mode,
            tls_config,
            tls_sni,
        )
        .await
    }

    /// Credentialed probe: connect, run `[health] check_query` and, for a
    /// primary or lag-sampled standby, sample raw WAL LSNs (`PX-S02`) and byte
    /// lag (`H-04`). The LSN probes are best-effort and never fail the health
    /// check (non-PostgreSQL backends simply report unknown LSN / lag).
    #[allow(dead_code)]
    pub(super) async fn check_node_query(
        health: &crate::config::HealthConfig,
        addr: &str,
        samples_lag: bool,
        samples_primary_lsn: bool,
        primary_lsn: Option<u64>,
        timeout: Duration,
    ) -> ProbeOutcome {
        Self::check_node_query_with_tls(
            health,
            addr,
            samples_lag,
            samples_primary_lsn,
            primary_lsn,
            None,
            timeout,
            crate::backend::TlsMode::Prefer,
            crate::backend::tls::default_client_config(),
            None,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) async fn check_node_query_with_tls(
        health: &crate::config::HealthConfig,
        addr: &str,
        samples_lag: bool,
        samples_primary_lsn: bool,
        primary_lsn: Option<u64>,
        policy: Option<&crate::server::SessionPolicyCounters>,
        timeout: Duration,
        tls_mode: crate::backend::TlsMode,
        tls_config: Arc<rustls::ClientConfig>,
        tls_sni: Option<&str>,
    ) -> ProbeOutcome {
        use crate::backend::{BackendClient, BackendConfig, TextValue};
        let (host, port) = addr
            .rsplit_once(':')
            .ok_or_else(|| ProxyError::HealthCheck(format!("bad node address {}", addr)))?;
        let port: u16 = port
            .parse()
            .map_err(|_| ProxyError::HealthCheck(format!("bad node port {}", addr)))?;
        let mk_cfg = |user: String| BackendConfig {
            host: host.to_string(),
            port,
            user,
            password: health.password.clone(),
            database: health.database.clone(),
            application_name: Some("heliosdb-proxy-health".into()),
            tls_mode,
            connect_timeout: timeout,
            query_timeout: timeout,
            tls_config: tls_config.clone(),
        };
        let cfg = mk_cfg(
            health
                .user
                .clone()
                .unwrap_or_else(|| "postgres".to_string()),
        );
        let start = std::time::Instant::now();
        let mut client =
            tokio::time::timeout(timeout, BackendClient::connect_with_sni(&cfg, tls_sni))
                .await
                .map_err(|_| ProxyError::HealthCheck(format!("Timeout connecting to {}", addr)))?
                .map_err(|e| ProxyError::HealthCheck(format!("connect {}: {}", addr, e)))?;
        let server_params: Vec<(String, String)> = client
            .server_parameters
            .iter()
            .filter(|(k, _)| {
                k.eq_ignore_ascii_case("server_version")
                    || k.get(..4).is_some_and(|p| p.eq_ignore_ascii_case("hdb_"))
            })
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        let probe_query = crate::health_checker::effective_health_query(
            &health.check_query,
            &client.server_parameters,
        );
        tokio::time::timeout(timeout, client.simple_query(probe_query))
            .await
            .map_err(|_| ProxyError::HealthCheck(format!("{} check_query timed out", addr)))?
            .map_err(|e| ProxyError::HealthCheck(format!("{} check_query: {}", addr, e)))?;
        let latency_ms = start.elapsed().as_secs_f64() * 1000.0;

        let mut sampled_primary_lsn = None;
        if samples_primary_lsn {
            sampled_primary_lsn = Self::query_primary_lsn(&mut client, addr, policy, timeout).await;
        }

        let mut lag_bytes = None;
        let mut replay_lag_ms = None;
        let mut replay_lsn = None;
        if samples_lag {
            let now = std::time::Instant::now();
            let addr_key = addr.to_string();
            let lsn_suppressed =
                policy.is_some_and(|p| p.lsn_unsupported.is_unsupported(&addr_key, 0, now));
            if !lsn_suppressed {
                let res = match client.simple_query(REPLICA_LAG_QUERY).await {
                    Ok(res) => Ok(res),
                    Err(_) => {
                        match client
                            .simple_query("SELECT pg_last_wal_replay_lsn()::text")
                            .await
                        {
                            Ok(res) => Ok(res),
                            Err(e) => {
                                if let (Some(p), Some(code)) =
                                    (policy, client.last_error_sqlstate())
                                {
                                    if crate::catalog::is_unsupported_sqlstate(code.as_bytes())
                                        && p.lsn_unsupported.record(
                                            addr_key.clone(),
                                            0,
                                            now,
                                            format!("WAL replay LSN unsupported ({code})"),
                                        )
                                    {
                                        tracing::debug!(
                                            node = %addr,
                                            sqlstate = code,
                                            "health: WAL replay LSN probe unsupported; suppressing repeats"
                                        );
                                    }
                                }
                                Err(e)
                            }
                        }
                    }
                };
                if let Ok(res) = res {
                    if let Some(row) = res.rows.first() {
                        let text_at = |i: usize| match row.get(i) {
                            Some(TextValue::Text(s)) => Some(s.as_str()),
                            _ => None,
                        };
                        replay_lsn = text_at(0).and_then(crate::lsn::parse_lsn);
                        if let (Some(primary), Some(replay)) = (primary_lsn, replay_lsn) {
                            let bytes = primary.saturating_sub(replay);
                            lag_bytes = Some(bytes);
                            replay_lag_ms = if bytes == 0 {
                                Some(0)
                            } else {
                                text_at(1)
                                    .and_then(|ms| ms.parse::<i64>().ok())
                                    .map(|ms| u64::try_from(ms).unwrap_or(0))
                            };
                        } else {
                            replay_lag_ms = text_at(1)
                                .and_then(|ms| ms.parse::<i64>().ok())
                                .map(|ms| u64::try_from(ms).unwrap_or(0));
                        }
                    }
                }
            }
            if replay_lag_ms.is_none()
                && !policy.is_some_and(|p| {
                    p.replay_lag_ts_unsupported
                        .is_unsupported(&addr_key, 0, now)
                })
            {
                let ts_query = "SELECT (EXTRACT(EPOCH FROM (clock_timestamp() - pg_last_xact_replay_timestamp())) * 1000)::bigint";
                match client.simple_query(ts_query).await {
                    Ok(res) => {
                        if let Some(TextValue::Text(ms)) = res.rows.first().and_then(|r| r.first())
                        {
                            if let Ok(ms) = ms.parse::<i64>() {
                                replay_lag_ms = Some(u64::try_from(ms).unwrap_or(0));
                            }
                        }
                    }
                    Err(_) => {
                        if let (Some(p), Some(code)) = (policy, client.last_error_sqlstate()) {
                            if crate::catalog::is_unsupported_sqlstate(code.as_bytes())
                                && p.replay_lag_ts_unsupported.record(
                                    addr_key,
                                    0,
                                    now,
                                    format!("replay timestamp lag unsupported ({code})"),
                                )
                            {
                                tracing::debug!(
                                    node = %addr,
                                    sqlstate = code,
                                    "health: pg_last_xact_replay_timestamp unsupported; suppressing repeats"
                                );
                            }
                        }
                    }
                }
            }
        }
        client.close().await;
        Ok(NodeProbeSample {
            latency_ms,
            lag_bytes,
            replay_lag_ms,
            primary_lsn: sampled_primary_lsn,
            replay_lsn,
            server_params,
        })
    }

    async fn query_primary_lsn(
        client: &mut crate::backend::BackendClient,
        addr: &str,
        policy: Option<&crate::server::SessionPolicyCounters>,
        timeout: Duration,
    ) -> Option<u64> {
        let now = std::time::Instant::now();
        let addr_key = addr.to_string();
        if policy.is_some_and(|p| p.lsn_unsupported.is_unsupported(&addr_key, 0, now)) {
            return None;
        }
        let out = match tokio::time::timeout(
            timeout,
            client.simple_query("SELECT pg_current_wal_lsn()::text"),
        )
        .await
        {
            Ok(Ok(out)) => out,
            Ok(Err(_)) => {
                if let (Some(p), Some(code)) = (policy, client.last_error_sqlstate()) {
                    if crate::catalog::is_unsupported_sqlstate(code.as_bytes())
                        && p.lsn_unsupported.record(
                            addr_key,
                            0,
                            now,
                            format!("WAL LSN unsupported ({code})"),
                        )
                    {
                        tracing::debug!(
                            node = %addr,
                            sqlstate = code,
                            "health: pg_current_wal_lsn unsupported; suppressing repeats"
                        );
                    }
                }
                return None;
            }
            Err(_) => return None,
        };
        let text = out
            .rows
            .first()
            .and_then(|r| r.first())
            .and_then(|v| match v {
                crate::backend::TextValue::Text(s) => Some(s.as_str()),
                crate::backend::TextValue::Null => None,
            })?;
        crate::lsn::parse_lsn(text)
    }

    /// Sample `primary`'s current WAL position once per sweep. `None` on any
    /// failure (the replica probes then report unknown lag).
    pub(super) async fn probe_primary_lsn(
        config: &ProxyConfig,
        primary: &NodeConfig,
        policy: Option<&crate::server::SessionPolicyCounters>,
        timeout: Duration,
    ) -> Option<u64> {
        use crate::backend::{tls::default_client_config, BackendClient, BackendConfig, TlsMode};
        let now = std::time::Instant::now();
        let addr_key = primary.address().to_string();
        if policy.is_some_and(|p| p.lsn_unsupported.is_unsupported(&addr_key, 0, now)) {
            return None;
        }
        let tls_mode = if config.tls.is_some() {
            config.backend_tls_mode()
        } else {
            TlsMode::Prefer
        };
        let tls_config = crate::server::ProxyServer::build_backend_tls_config(config)
            .unwrap_or_else(|_| default_client_config());
        let tls_sni = primary
            .tls_sni
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty());
        let cfg = BackendConfig {
            host: primary.host.clone(),
            port: primary.port,
            user: config
                .health
                .user
                .clone()
                .unwrap_or_else(|| "postgres".to_string()),
            password: config.health.password.clone(),
            database: config.health.database.clone(),
            application_name: Some("heliosdb-proxy-health".into()),
            tls_mode,
            connect_timeout: timeout,
            query_timeout: timeout,
            tls_config,
        };
        let mut client =
            tokio::time::timeout(timeout, BackendClient::connect_with_sni(&cfg, tls_sni))
                .await
                .ok()?
                .ok()?;
        let lsn = Self::query_primary_lsn(&mut client, primary.address(), policy, timeout).await;
        client.close().await;
        lsn
    }

    /// Check health of a single node with a protocol-level liveness probe.
    ///
    /// A bare TCP connect is not enough: a wedged backend (postmaster stuck,
    /// out of backend slots, mid-crash-recovery) still *accepts* the socket but
    /// never processes the wire protocol, so a connect-only probe reports it
    /// healthy. Instead we connect, send a PostgreSQL `SSLRequest`, and require
    /// the postmaster to answer (`S`/`N`) within the timeout. The SSLRequest is
    /// auth-free and not logged, so it costs the backend essentially nothing,
    /// yet it proves the server is actually servicing the protocol. Returns the
    /// round-trip latency in milliseconds.
    pub(super) async fn check_node_addr(addr: &str, timeout: Duration) -> Result<f64> {
        // length(8) + SSLRequest code 80877103 (0x04D2162F).
        const SSL_REQUEST: [u8; 8] = [0, 0, 0, 8, 0x04, 0xD2, 0x16, 0x2F];
        let start = std::time::Instant::now();
        let mut stream = tokio::time::timeout(timeout, TcpStream::connect(addr))
            .await
            .map_err(|_| ProxyError::HealthCheck(format!("Timeout connecting to {}", addr)))?
            .map_err(|e| {
                ProxyError::HealthCheck(format!("Failed to connect to {}: {}", addr, e))
            })?;

        let probe = async {
            stream.write_all(&SSL_REQUEST).await?;
            let mut resp = [0u8; 1];
            stream.read_exact(&mut resp).await?;
            Ok::<u8, std::io::Error>(resp[0])
        };
        // Budget whatever time is left after the connect for the handshake.
        let remaining = timeout
            .saturating_sub(start.elapsed())
            .max(Duration::from_millis(1));
        let byte = tokio::time::timeout(remaining, probe)
            .await
            .map_err(|_| {
                ProxyError::HealthCheck(format!("{} did not answer protocol probe in time", addr))
            })?
            .map_err(|e| {
                ProxyError::HealthCheck(format!("{} protocol probe error: {}", addr, e))
            })?;
        // 'S' (TLS available) or 'N' (not) both prove the postmaster is live and
        // talking the protocol; anything else means a non-PostgreSQL listener.
        if byte != b'S' && byte != b'N' {
            return Err(ProxyError::HealthCheck(format!(
                "{} sent unexpected probe reply {:#x}",
                addr, byte
            )));
        }
        let latency = start.elapsed().as_secs_f64() * 1000.0;
        Ok(latency)
    }
}

#[cfg(test)]
mod health_tests {
    use super::*;

    #[tokio::test]
    async fn stalled_node_probe_does_not_block_sibling_and_publishes_ewma_latency() {
        let fast_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let fast_addr = fast_listener.local_addr().unwrap().to_string();
        let stalled_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let stalled_addr = stalled_listener.local_addr().unwrap().to_string();

        let fast_task = tokio::spawn(async move {
            let (mut s, _) = fast_listener.accept().await.unwrap();
            let mut req = [0u8; 8];
            s.read_exact(&mut req).await.unwrap();
            s.write_all(b"N").await.unwrap();
        });

        let mut cfg = ProxyConfig::default();
        cfg.add_node(&fast_addr, "primary").unwrap();
        cfg.add_node(&stalled_addr, "standby").unwrap();
        cfg.health.check_timeout_secs = 2;
        let cfg = Arc::new(cfg);
        let server = ProxyServer::new((*cfg).clone()).unwrap();

        // Simulate an already-in-flight wedged probe on `stalled_addr`:
        // `launch_health_tick` must skip `stalled_addr` and complete `fast_addr` promptly.
        let held = server
            .state
            .latency_gate
            .try_acquire_probe(&stalled_addr)
            .expect("acquire stalled guard");
        ProxyServer::launch_health_tick(&server.state, &cfg);
        fast_task.await.unwrap();
        tokio::time::sleep(Duration::from_millis(30)).await;

        assert!(
            server
                .state
                .health
                .load()
                .get(&fast_addr)
                .is_some_and(|h| h.success_count >= 1),
            "healthy sibling must complete its tick despite wedged peer"
        );
        // Also verify EWMA smoothing updates `node_health.latency_ms` even when `latency_threshold_ms == 0`.
        ProxyServer::apply_probe_results(
            &server.state,
            &cfg,
            vec![(
                stalled_addr.clone(),
                Ok(NodeProbeSample {
                    latency_ms: 10.0,
                    ..Default::default()
                }),
            )],
        );
        ProxyServer::apply_probe_results(
            &server.state,
            &cfg,
            vec![(
                stalled_addr.clone(),
                Ok(NodeProbeSample {
                    latency_ms: 110.0,
                    ..Default::default()
                }),
            )],
        );
        let smoothed = server
            .state
            .health
            .load()
            .get(&stalled_addr)
            .unwrap()
            .latency_ms;
        assert!(
            (smoothed - 40.0).abs() < 1e-6,
            "expected EWMA 0.7*10 + 0.3*110 = 40.0, got {smoothed}"
        );
        drop(held);
        drop(stalled_listener);
    }

    #[test]
    fn effective_health_query_auto_detects_heliosdb_vs_postgres() {
        let mut p = HashMap::new();
        assert_eq!(
            crate::health_checker::effective_health_query("auto", &p),
            "SELECT 1"
        );
        p.insert("server_version".into(), "16.0 (HeliosDB Nano 5.0.0)".into());
        assert_eq!(
            crate::health_checker::effective_health_query("auto", &p),
            "SELECT heliosdb_require_ready()"
        );
        assert_eq!(
            crate::health_checker::effective_health_query("SELECT 42", &p),
            "SELECT 42"
        );
    }
}
