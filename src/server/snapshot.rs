use super::*;
use crate::routing_snapshot::{Authority, NodeFacts, RoutingSnapshot};

impl ProxyServer {
    /// Build the routing snapshot (H-01 step 3) from the live configuration,
    /// the current health map and, when a provider is authoritative, the
    /// tracker's leader.
    pub(super) fn take_routing_snapshot(
        state: &ServerState,
        now: std::time::Instant,
    ) -> RoutingSnapshot {
        let config = state.live_config.load();
        let health = state.health.load();
        let facts: Vec<NodeFacts<'_>> = config
            .nodes
            .iter()
            .map(|n| {
                let h = health.get(n.address());
                NodeFacts {
                    address: n.address(),
                    role: n.role,
                    // An operator override holds the node out as if it were
                    // not enabled; under a provider that also drops the leader.
                    enabled: n.enabled && !state.node_overrides.is_overridden(n.address()),
                    healthy: h.map(|h| h.healthy).unwrap_or(false),
                    weight: n.weight,
                    latency_ms: h.map(|h| h.latency_ms).unwrap_or(0.0),
                    lag_bytes: h.and_then(|h| h.replication_lag_bytes),
                    primary_lsn: h.and_then(|h| h.primary_lsn),
                    replay_lsn: h.and_then(|h| h.replay_lsn),
                }
            })
            .collect();
        let multi_writer = config.is_multi_writer();
        if !state.authoritative_topology {
            return if multi_writer {
                RoutingSnapshot::build_multi_writer(&facts, Authority::Static, None, now)
            } else {
                RoutingSnapshot::build(&facts, Authority::Static, now)
            };
        }
        let tracker = &state.primary_tracker;
        let valid = tracker.authority_valid();
        let leader = if valid {
            tracker.get_primary_address()
        } else {
            None
        };
        // A provider-backed authority expires with its lease; a manual one
        // (no provider) does not.
        let lease = if tracker.has_provider() {
            tracker.lease_remaining()
        } else {
            None
        };
        let authority = Authority::Provider {
            leader: leader.as_deref(),
            epoch: tracker.get_epoch(),
            lease,
        };
        if multi_writer {
            let writers = if valid {
                Some(tracker.writable_addresses())
            } else {
                Some(Vec::new())
            };
            RoutingSnapshot::build_multi_writer(&facts, authority, writers.as_deref(), now)
        } else {
            RoutingSnapshot::build(&facts, authority, now)
        }
    }

    /// Publish a new health map and routing snapshot while preserving the
    /// lock-free ordering invariant for `any_node_unhealthy`: if ANY node in
    /// `next` is unhealthy, `any_node_unhealthy` becomes `true` BEFORE
    /// `state.health.store(...)` so no concurrent `home_moved` check can
    /// observe `any_node_unhealthy == false` while `choose_target_node`
    /// observes `healthy == false` in `state.health`. Clearing back to `false`
    /// happens only AFTER `state.health.store(...)` inside `publish_routing`.
    pub(super) fn store_health_and_publish(state: &ServerState, next: HashMap<String, NodeHealth>) {
        if next.values().any(|h| !h.healthy) {
            state.any_node_unhealthy.store(true, Ordering::Release);
        }
        state.health.store(Arc::new(next));
        Self::publish_routing(state);
    }

    /// Publish a fresh routing snapshot. When the leader moved to another
    /// node, close the idle pooled connections to the old leader: a demoted
    /// server is typically restarted by its HA manager, so they are likely
    /// dead, and none of them may be handed out for a write.
    pub(super) fn publish_routing(state: &ServerState) {
        let outcome = state
            .routing
            .publish_outcome(|| Self::take_routing_snapshot(state, std::time::Instant::now()));
        let any_unhealthy = state.health.load().values().any(|h| !h.healthy);
        state
            .any_node_unhealthy
            .store(any_unhealthy, Ordering::Release);
        let snapshot = state.routing.load();
        if let Some(lsn) = snapshot.primary_lsn {
            state.latest_primary_lsn.fetch_max(lsn, Ordering::AcqRel);
        }
        Self::switchover_on_publish(state, &outcome);
        if !snapshot.multi_writer {
            if let Some(old) = outcome.moved {
                let evicted = Self::evict_idle_backends(state, &old);
                state.routing.record_evicted(evicted);
                tracing::info!(
                    old_leader = %old,
                    new_leader = ?snapshot.leader,
                    evicted,
                    "routing: leader moved; closed idle pooled connections to the old leader"
                );
            }
        }
    }

    fn evict_idle_backends(state: &ServerState, node: &str) -> usize {
        #[cfg(feature = "pool-modes")]
        if let Some(pool) = state.backend_pool.as_ref() {
            return pool.evict_idle_for_node(node);
        }
        let _ = (state, node);
        0
    }

    /// The published write leader, if it is an enabled node of the session's
    /// `config` (a session keeps the configuration it started with across a
    /// SIGHUP, the snapshot follows the live one).
    pub(super) fn snapshot_leader(state: &ServerState, config: &ProxyConfig) -> Option<String> {
        let snapshot = state.routing.load();
        let leader = snapshot.write_leader(std::time::Instant::now())?;
        config
            .nodes
            .iter()
            .any(|n| n.enabled && n.address() == leader)
            .then(|| leader.to_string())
    }

    /// Keep the routing snapshot in step with the authoritative tracker:
    /// republish on every tracker event and on the tracker's own cadence,
    /// which refreshes the leader's lease bound as often as the tracker
    /// refreshes the lease itself. `None` for a static topology, whose
    /// snapshot changes only with health and configuration.
    pub(super) fn spawn_routing_refresher(&self) -> Option<tokio::task::JoinHandle<()>> {
        if !self.state.authoritative_topology {
            return None;
        }
        let state = self.state.clone();
        let mut shutdown_rx = self.shutdown_tx.subscribe();
        Some(tokio::spawn(async move {
            let mut events = state.primary_tracker.subscribe();
            let mut tick = tokio::time::interval(state.primary_tracker.tracking_interval());
            tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                // The address of a leader the tracker just resolved, probed at
                // once below instead of at the next health sweep.
                let mut new_leader: Option<String> = None;
                tokio::select! {
                    event = events.recv() => match event {
                        Err(tokio::sync::broadcast::error::RecvError::Closed) => return,
                        Ok(crate::primary_tracker::PrimaryChangeEvent::Changed { address, .. }) => {
                            new_leader = Some(address);
                        }
                        _ => {}
                    },
                    _ = tick.tick() => {}
                    _ = shutdown_rx.recv() => return,
                }
                Self::publish_routing(&state);
                if let Some(address) = new_leader {
                    let st = state.clone();
                    tokio::spawn(async move { Self::probe_node_now(&st, &address).await });
                }
            }
        }))
    }
}
