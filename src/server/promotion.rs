use super::*;
use crate::auto_promote::{self, OutageClock, PromoNode, PromotionVoteStore, Refusal, VoteStatus};

impl ProxyServer {
    /// Spawn the opt-in automatic-promotion loop (`[auto_promote]`). Returns
    /// `None` unless `enabled = true`; validation already guarantees the
    /// postgres topology provider, so the tracker below is authoritative.
    pub(super) fn spawn_auto_promoter(&self) -> Option<tokio::task::JoinHandle<()>> {
        let cfg = self.state.live_config.load();
        if !cfg.auto_promote.enabled {
            return None;
        }
        let node_addrs: Vec<String> = cfg.nodes.iter().map(|n| n.address().to_string()).collect();
        let vote_path = auto_promote::resolve_vote_state_path(
            cfg.auto_promote.state_path.as_deref(),
            &node_addrs,
        );
        let initial_store = match PromotionVoteStore::open(&vote_path) {
            Ok(store) => Some(store),
            Err(e) => {
                tracing::error!(
                    path = %vote_path.display(),
                    error = %e,
                    "auto_promote: durable vote store failed to load; failing closed"
                );
                None
            }
        };
        {
            let mut st = self.state.promoter.lock();
            st.enabled = true;
            st.state = if initial_store.is_some() {
                "idle"
            } else {
                "vote_store_error"
            }
            .into();
            if let Some(vote) = initial_store.as_ref().and_then(|s| s.active_vote()) {
                st.last_target = Some(vote.target.clone());
                st.attempts_this_outage = vote.attempts;
            }
        }
        let state = self.state.clone();
        let mut shutdown_rx = self.shutdown_tx.subscribe();
        Some(tokio::spawn(async move {
            let mut vote_store = initial_store;
            let mut clock = OutageClock::default();
            let mut last_leader: Option<String> = vote_store
                .as_ref()
                .and_then(|s| s.state().last_leader.clone());
            let mut attempts: u32 = vote_store
                .as_ref()
                .and_then(|s| s.active_vote())
                .map_or(0, |v| v.attempts);
            let mut cooldown_until: Option<tokio::time::Instant> = None;
            loop {
                // Re-read each tick so a SIGHUP retunes the loop.
                let config = state.live_config.load_full();
                let ap = &config.auto_promote;
                let sleep = Duration::from_secs(ap.check_interval_secs.max(1));
                tokio::select! {
                    _ = tokio::time::sleep(sleep) => {}
                    _ = shutdown_rx.recv() => break,
                }
                if !ap.enabled {
                    continue;
                }
                if vote_store.is_none() {
                    match PromotionVoteStore::open(&vote_path) {
                        Ok(s) => {
                            last_leader = s.state().last_leader.clone();
                            attempts = s.active_vote().map_or(0, |v| v.attempts);
                            vote_store = Some(s);
                        }
                        Err(e) => {
                            tracing::error!(
                                path = %vote_path.display(),
                                error = %e,
                                "auto_promote: durable vote store still unreadable; refusing promotion"
                            );
                            let mut st = state.promoter.lock();
                            st.state = "vote_store_error".into();
                            st.last_result = Some(format!("vote store error: {e}"));
                            continue;
                        }
                    }
                }
                let store = vote_store.as_mut().expect("checked is_some");
                // A leader whose node is disabled here gets no traffic from
                // this proxy, but it runs: there is no outage to end.
                let leader =
                    Self::authoritative_leader(&config, &state.primary_tracker).or_else(|| {
                        let tracker = &state.primary_tracker;
                        let known = tracker.authority_valid();
                        known.then(|| tracker.get_primary_address()).flatten()
                    });
                let fallback_old = last_leader.clone().unwrap_or_else(|| {
                    config
                        .nodes
                        .iter()
                        .find(|n| n.role == NodeRole::Primary)
                        .map(|n| n.address().to_string())
                        .unwrap_or_default()
                });
                if let Err(r) = store.observe_leader(leader.as_deref(), &fallback_old) {
                    tracing::error!(error = %r, "auto_promote: failed to persist outage observation");
                    let mut st = state.promoter.lock();
                    st.state = "vote_store_error".into();
                    st.last_result = Some(r.to_string());
                    continue;
                }
                if leader.is_some() {
                    last_leader = leader.clone();
                    if store.active_vote().is_none() {
                        attempts = 0;
                    }
                }
                let absent = clock.observe(std::time::Instant::now(), leader.is_some());
                {
                    let mut st = state.promoter.lock();
                    st.primary_absent_secs = absent.map_or(0, |d| d.as_secs());
                    st.attempts_this_outage = attempts;
                    st.state = if absent.is_none() {
                        "idle"
                    } else {
                        "primary_absent"
                    }
                    .into();
                }
                let Some(absent) = absent else { continue };
                if absent < Duration::from_secs(ap.down_after_secs) {
                    continue;
                }
                // Never promote a second standby (or re-promote) for an outage
                // that already has a persisted `Promoted` vote, even across
                // restarts or after cooldown expires.
                if let Some(vote) = store.active_vote() {
                    if vote.status == VoteStatus::Promoted {
                        let mut st = state.promoter.lock();
                        st.last_target = Some(vote.target.clone());
                        st.state =
                            if cooldown_until.is_some_and(|t| tokio::time::Instant::now() < t) {
                                "cooldown"
                            } else {
                                "voted_promoted"
                            }
                            .into();
                        continue;
                    }
                }
                if attempts >= ap.max_attempts {
                    state.promoter.lock().state = "gave_up".into();
                    continue;
                }
                if cooldown_until.is_some_and(|t| tokio::time::Instant::now() < t) {
                    state.promoter.lock().state = "cooldown".into();
                    continue;
                }

                let health = state.health.load_full();
                let nodes: Vec<PromoNode> = config
                    .nodes
                    .iter()
                    .map(|n| PromoNode {
                        host: n.host.clone(),
                        port: n.port,
                        role: n.role,
                        enabled: n.enabled,
                        lag_bytes: health
                            .get(n.address())
                            .and_then(|h| h.replication_lag_bytes),
                        priority: n.priority.unwrap_or(0),
                        synchronous: n.synchronous,
                    })
                    .collect();
                let candidates = auto_promote::rank_candidates(
                    &nodes,
                    ap.prefer_sync_standby,
                    ap.max_lag_bytes,
                    ap.allow_unknown_lag,
                );
                let top_eligible = candidates
                    .iter()
                    .find(|c| c.eligible)
                    .map(|c| c.address.clone());
                {
                    let mut st = state.promoter.lock();
                    st.candidates = candidates;
                }
                let old_primary = store
                    .state()
                    .active_old_primary
                    .clone()
                    .unwrap_or(fallback_old);

                attempts += 1;
                {
                    let mut st = state.promoter.lock();
                    st.state = "promoting".into();
                    st.attempts_this_outage = attempts;
                    st.last_attempt_at = Some(chrono::Utc::now());
                }
                tracing::warn!(
                    absent_secs = absent.as_secs(),
                    attempt = attempts,
                    outage_id = ?store.active_outage_id(),
                    old_primary = %old_primary,
                    voted_target = ?store.voted_target(),
                    "auto_promote: primary absent past down_after_secs, attempting promotion"
                );
                let live_cfg = state.live_config.load_full();
                if live_cfg.fleet.enabled
                    && live_cfg.fleet.quorum_promote
                    && !live_cfg.fleet.peers.is_empty()
                {
                    let candidate_hint = store
                        .voted_target()
                        .map(str::to_string)
                        .or(top_eligible)
                        .or_else(|| {
                            nodes
                                .iter()
                                .find(|n| n.role == NodeRole::Standby && n.enabled)
                                .map(|n| n.address())
                        })
                        .unwrap_or_default();
                    let quorum = state
                        .fleet
                        .request_promote_quorum(&candidate_hint, &old_primary)
                        .await;
                    if !quorum.granted {
                        let msg = format!(
                            "fleet quorum not reached ({}/{} votes, need {})",
                            quorum.votes_for, quorum.total_members, quorum.quorum_needed
                        );
                        tracing::warn!(reason = %msg, "auto_promote: promotion fenced by fleet quorum");
                        let mut st = state.promoter.lock();
                        st.last_result = Some(msg.clone());
                        st.record_history(crate::auto_promote::PromotionHistoryEntry {
                            at: chrono::Utc::now(),
                            old_primary: old_primary.clone(),
                            target: store.voted_target().map(str::to_string),
                            outcome: msg,
                            fenced: true,
                        });
                        st.state = "primary_absent".into();
                        continue;
                    }
                }
                let hold_gen = state
                    .switchover
                    .gate
                    .begin_hold(crate::switchover_buffer::HoldReason::Promotion);
                let outcome = auto_promote::attempt_with_vote_store(
                    ap,
                    &config.topology,
                    &nodes,
                    &old_primary,
                    store,
                )
                .await;
                match hold_gen {
                    Some(g) => {
                        state.switchover.gate.release_generation(
                            g,
                            crate::switchover_buffer::ReleaseCause::Promotion,
                        );
                    }
                    None => {
                        state.switchover.gate.release_if_reason(
                            crate::switchover_buffer::HoldReason::Promotion,
                            crate::switchover_buffer::ReleaseCause::Promotion,
                        );
                    }
                }
                let mut st = state.promoter.lock();
                match outcome {
                    Ok(p) => {
                        tracing::warn!(
                            target = %p.target,
                            outage_id = ?store.active_outage_id(),
                            fenced = p.fenced,
                            "auto_promote: standby promoted"
                        );
                        st.promotions_total += 1;
                        st.last_target = Some(p.target.clone());
                        st.last_result = Some("promoted".into());
                        st.record_history(crate::auto_promote::PromotionHistoryEntry {
                            at: chrono::Utc::now(),
                            old_primary: old_primary.clone(),
                            target: Some(p.target),
                            outcome: "promoted".into(),
                            fenced: p.fenced,
                        });
                        st.state = "cooldown".into();
                        cooldown_until = Some(
                            tokio::time::Instant::now() + Duration::from_secs(ap.cooldown_secs),
                        );
                        // The topology provider rediscovers the new primary;
                        // restart the outage clock so we do not re-fire.
                        clock = OutageClock::default();
                    }
                    Err(r) => {
                        // A live primary is not a failure of the promoter:
                        // do not burn the attempt budget on it.
                        if matches!(r, Refusal::PrimaryAlive(_)) {
                            attempts = attempts.saturating_sub(1);
                        }
                        let voted_target = store.voted_target().map(str::to_string);
                        if let Some(ref t) = voted_target {
                            st.last_target = Some(t.clone());
                        }
                        tracing::error!(refusal = %r, voted_target = ?voted_target, "auto_promote: promotion refused");
                        st.last_result = Some(r.to_string());
                        if !matches!(r, Refusal::PrimaryAlive(_)) {
                            st.record_history(crate::auto_promote::PromotionHistoryEntry {
                                at: chrono::Utc::now(),
                                old_primary: old_primary.clone(),
                                target: voted_target,
                                outcome: r.to_string(),
                                fenced: matches!(
                                    r,
                                    Refusal::FenceFailed(_)
                                        | Refusal::AlreadyVoted { .. }
                                        | Refusal::AlreadyPromoted { .. }
                                        | Refusal::VoteStoreError(_)
                                ),
                            });
                        }
                        st.state = if matches!(r, Refusal::AlreadyPromoted { .. }) {
                            "voted_promoted"
                        } else if matches!(r, Refusal::VoteStoreError(_)) {
                            "vote_store_error"
                        } else {
                            "primary_absent"
                        }
                        .into();
                    }
                }
            }
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn auto_promote_remains_off_by_default() {
        assert!(!crate::config::ProxyConfig::default().auto_promote.enabled);
        assert!(!crate::config::AutoPromoteConfig::default().enabled);
    }

    #[tokio::test]
    async fn spawn_auto_promoter_loads_configured_state_path() {
        let dir = crate::test_tmp::tempdir();
        let state_path = dir.path().join("custom-promote-votes.json");

        // Pre-populate a persisted vote at the configured state_path so we can
        // prove `spawn_auto_promoter` opened it rather than `default_vote_state_path`.
        let mut seeded = PromotionVoteStore::open(&state_path).unwrap();
        seeded
            .authorize_vote("127.0.0.1:15433", "127.0.0.1:15432")
            .unwrap();

        let mut cfg = ProxyConfig::default();
        cfg.topology.provider = crate::config::TopologyProviderKind::Postgres;
        cfg.add_node("127.0.0.1:15432", "primary").unwrap();
        cfg.add_node("127.0.0.1:15433", "standby").unwrap();
        cfg.auto_promote.enabled = true;
        cfg.auto_promote.check_interval_secs = 60;
        cfg.auto_promote.state_path = Some(state_path.clone());

        let server = ProxyServer::new(cfg).unwrap();
        let task = server
            .spawn_auto_promoter()
            .expect("auto_promoter spawns when enabled");
        {
            let st = server.state.promoter.lock();
            assert!(st.enabled);
            assert_eq!(st.state, "idle");
            assert_eq!(st.last_target.as_deref(), Some("127.0.0.1:15433"));
            assert_eq!(st.attempts_this_outage, 1);
        }
        let _ = server.shutdown_tx.send(());
        task.abort();
    }
}
