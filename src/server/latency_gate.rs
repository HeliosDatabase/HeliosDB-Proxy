//! `[load_balancer] latency_threshold_ms` (W02): standbys too slow to serve
//! offloaded reads.
//!
//! While the threshold is set, every health probe that succeeds folds its
//! latency into the node's smoothed latency (`latency_smoothing`, an
//! exponential moving average). A
//! node whose smoothed latency rises above the threshold is held out of
//! read selection until it falls below `latency_readmit_ratio` of it, so a
//! node near the threshold does not flap. A node never probed counts as
//! eligible; with no eligible standby the primary serves the read, as it
//! does when none is healthy. The probe pays the bookkeeping; a read pays
//! one atomic load of the published set, and only while the threshold is
//! set.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use arc_swap::ArcSwap;
use dashmap::DashSet;

use crate::config::LoadBalancerConfig;

#[derive(Debug, Default, Clone, Copy)]
struct GateNode {
    smoothed: Option<f64>,
    excluded: bool,
}

/// RAII guard ensuring at most one health probe runs per backend node at a time.
pub(super) struct ProbeInFlightGuard {
    set: Arc<DashSet<String>>,
    addr: String,
}

impl Drop for ProbeInFlightGuard {
    fn drop(&mut self) {
        self.set.remove(&self.addr);
    }
}

/// The gate's per-node state, in-flight probe tracker, and the published set of held-out nodes.
#[derive(Default)]
pub(super) struct LatencyGate {
    nodes: parking_lot::Mutex<HashMap<String, GateNode>>,
    excluded: ArcSwap<HashSet<String>>,
    in_flight_probes: Arc<DashSet<String>>,
}

impl LatencyGate {
    /// Fold the latencies of successful probes (`(node, ms)`) in, under the
    /// live `[load_balancer]`.
    pub(super) fn observe(&self, lb: &LoadBalancerConfig, samples: &[(String, f64)]) {
        if samples.is_empty() {
            return;
        }
        let mut nodes = self.nodes.lock();
        let mut changed = false;
        for (addr, ms) in samples {
            let node = nodes.entry(addr.clone()).or_default();
            node.smoothed = Some(lb.smooth_latency(node.smoothed, *ms));
            let excluded = lb.latency_excludes(node.excluded, node.smoothed);
            if excluded != node.excluded {
                changed = true;
                node.excluded = excluded;
                if excluded {
                    tracing::warn!(
                        target: "helios::routing",
                        node = %addr,
                        smoothed_ms = node.smoothed.unwrap_or_default(),
                        threshold_ms = lb.latency_threshold_ms,
                        "standby held out of read routing: smoothed probe latency above [load_balancer] latency_threshold_ms"
                    );
                } else {
                    tracing::info!(
                        target: "helios::routing",
                        node = %addr,
                        smoothed_ms = node.smoothed.unwrap_or_default(),
                        "standby serves reads again: smoothed probe latency below latency_readmit_ratio of the threshold"
                    );
                }
            }
        }
        if changed {
            let set: HashSet<String> = nodes
                .iter()
                .filter(|(_, n)| n.excluded)
                .map(|(addr, _)| addr.clone())
                .collect();
            self.excluded.store(Arc::new(set));
        }
    }

    /// Whether `addr` is held out of reads now.
    pub(super) fn excludes(&self, addr: &str) -> bool {
        self.excluded.load().contains(addr)
    }

    /// Re-evaluate exclusion status across all observed nodes after a live
    /// `[load_balancer]` config change (`latency_threshold_ms` / ratio).
    pub(super) fn re_evaluate(&self, lb: &LoadBalancerConfig) {
        let mut nodes = self.nodes.lock();
        let mut changed = false;
        for node in nodes.values_mut() {
            let excluded = lb.latency_excludes(node.excluded, node.smoothed);
            if excluded != node.excluded {
                node.excluded = excluded;
                changed = true;
            }
        }
        if changed {
            let set: HashSet<String> = nodes
                .iter()
                .filter(|(_, n)| n.excluded)
                .map(|(addr, _)| addr.clone())
                .collect();
            self.excluded.store(Arc::new(set));
        }
    }

    /// The smoothed latency of `addr`, if it was probed.
    pub(super) fn smoothed_ms(&self, addr: &str) -> Option<f64> {
        self.nodes.lock().get(addr).and_then(|n| n.smoothed)
    }

    /// Acquire a per-node in-flight probe guard, returning `None` if a probe
    /// for `addr` is already running (`PX-P02`).
    pub(super) fn try_acquire_probe(&self, addr: &str) -> Option<ProbeInFlightGuard> {
        self.in_flight_probes
            .insert(addr.to_string())
            .then(|| ProbeInFlightGuard {
                set: Arc::clone(&self.in_flight_probes),
                addr: addr.to_string(),
            })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn probe_in_flight_guard_prevents_overlap_and_releases_on_drop() {
        let gate = LatencyGate::default();
        let g1 = gate
            .try_acquire_probe("127.0.0.1:5432")
            .expect("first probe acquires guard");
        assert!(
            gate.try_acquire_probe("127.0.0.1:5432").is_none(),
            "second overlapping probe on same node must be skipped"
        );
        let g2 = gate
            .try_acquire_probe("127.0.0.1:5433")
            .expect("peer node acquires independently");
        drop(g1);
        assert!(
            gate.try_acquire_probe("127.0.0.1:5432").is_some(),
            "guard release allows next tick to probe node again"
        );
        drop(g2);
    }

    #[test]
    fn a_slow_node_goes_out_and_comes_back_below_the_readmit_ratio() {
        let gate = LatencyGate::default();
        let lb = LoadBalancerConfig {
            latency_threshold_ms: 100,
            latency_smoothing: 1.0,
            ..Default::default()
        };
        let probe = |ms: f64| vec![("s:5432".to_string(), ms)];
        assert!(!gate.excludes("s:5432"), "never probed: eligible");
        gate.observe(&lb, &probe(50.0));
        assert!(!gate.excludes("s:5432"));
        gate.observe(&lb, &probe(150.0));
        assert!(gate.excludes("s:5432"));
        gate.observe(&lb, &probe(90.0));
        assert!(gate.excludes("s:5432"), "not yet below 70 ms");
        gate.observe(&lb, &probe(60.0));
        assert!(!gate.excludes("s:5432"));
        assert_eq!(gate.smoothed_ms("s:5432"), Some(60.0));
        // Threshold off: nothing is held out.
        gate.observe(&lb, &probe(500.0));
        assert!(gate.excludes("s:5432"));
        let off = LoadBalancerConfig::default();
        gate.observe(&off, &probe(500.0));
        assert!(!gate.excludes("s:5432"));
    }

    #[test]
    fn smoothing_rides_out_a_single_spike() {
        let gate = LatencyGate::default();
        let lb = LoadBalancerConfig {
            latency_threshold_ms: 100,
            ..Default::default()
        };
        let probe = |ms: f64| vec![("s:5432".to_string(), ms)];
        gate.observe(&lb, &probe(10.0));
        gate.observe(&lb, &probe(300.0));
        assert!(!gate.excludes("s:5432"), "0.7*10 + 0.3*300 = 97");
        gate.observe(&lb, &probe(300.0));
        assert!(gate.excludes("s:5432"));
    }
}
