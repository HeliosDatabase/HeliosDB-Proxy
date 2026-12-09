//! The admin API of the request policies: `GET /api/rate_limit`, `GET` and
//! `POST /api/circuit`, `GET /api/analytics` (`?order_by=`) with its
//! `/slow`, `/patterns` and `/intents` views, and their
//! `/metrics/prometheus` series. Every route is behind the admin bearer
//! token like the rest of the admin API.

#[cfg(any(
    feature = "rate-limiting",
    feature = "circuit-breaker",
    feature = "query-analytics"
))]
use super::{AdminServer, AdminState};
#[cfg(any(
    feature = "rate-limiting",
    feature = "circuit-breaker",
    feature = "query-analytics"
))]
use crate::Result;
#[cfg(any(
    feature = "rate-limiting",
    feature = "circuit-breaker",
    feature = "query-analytics"
))]
use std::sync::Arc;

/// A Prometheus label value (text-format escaping).
#[cfg(any(feature = "circuit-breaker", test))]
fn label(value: &str) -> String {
    value
        .replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace('\n', "\\n")
}

/// `POST /api/circuit` body.
#[cfg(feature = "circuit-breaker")]
#[derive(Debug, serde::Deserialize)]
struct CircuitAction {
    /// A configured node: its `[[nodes]] name` or `host:port`.
    node: String,
    /// `open`, `close` or `reset`.
    action: String,
}

#[cfg(feature = "rate-limiting")]
impl AdminServer {
    /// `GET /api/rate_limit`: the limiter's settings, buckets and decision
    /// counts; `?key=user:alice` (`ip:`, `db:`, `tenant:`, `global`): that
    /// bucket's tokens, window, waiters, in-flight requests and decisions.
    /// 503 when the limiter is not enabled.
    pub(super) async fn handle_rate_limit(
        path: &str,
        state: &Arc<AdminState>,
    ) -> Result<(u16, serde_json::Value)> {
        let Some(limiter) = state.rate_limiter.read().await.clone() else {
            return Ok((
                503,
                serde_json::json!({ "error": "rate limiter not enabled" }),
            ));
        };
        let params = super::parse_query_params(path);
        if let Some(key) = params.get("key") {
            return match crate::rate_limit::LimiterKey::parse(key) {
                Ok(key) => Ok((200, serde_json::to_value(limiter.key_snapshot(&key))?)),
                Err(error) => Ok((400, serde_json::json!({ "error": error }))),
            };
        }
        let (key_by, unknown_tenant_key) = match state.proxy_config.read().await.as_ref() {
            Some(c) => (
                serde_json::to_value(c.rate_limit.key_by)?,
                serde_json::to_value(&c.rate_limit.unknown_tenant_key)?,
            ),
            None => (serde_json::Value::Null, serde_json::Value::Null),
        };
        let config = limiter.config();
        let summary = limiter.summary();
        let action_name = config.exceeded_action.to_string();
        Ok((
            200,
            serde_json::json!({
                "enabled": true,
                "key_by": key_by,
                "unknown_tenant_key": unknown_tenant_key,
                "default_qps": config.default_qps,
                "default_burst": config.default_burst,
                "max_concurrent": config.max_in_flight,
                "on_limit": action_name,
                "exceeded_action": action_name,
                "max_wait_ms": config.queue_max_wait.as_millis() as u64,
                "queue_size": config.queue_size,
                "window_max_requests": config.window_max_requests,
                "window_secs": config.window_size.as_secs(),
                "cost_estimation": config.cost_estimation_enabled,
                "overrides": config.overrides.len(),
                "tracked_keys": summary.tracked_keys,
                "max_buckets": summary.max_buckets,
                "overflow_requests_total": summary.overflow_requests,
                "overflow_admissions_total": summary.overflow_requests,
                "waiting": summary.waiting,
                "in_flight_buckets": summary.in_flight_buckets,
                "decisions_total": summary.decisions,
            }),
        ))
    }

    /// The limiter's series: decisions by kind, buckets with a state of
    /// their own, requests charged to the overflow bucket. (Its waits are
    /// `heliosdb_proxy_rate_limit_wait_seconds`, with the other latency
    /// histograms.)
    pub(super) fn push_rate_limit_prometheus(
        output: &mut String,
        limiter: &crate::rate_limit::RateLimiter,
    ) {
        use crate::rate_limit::DecisionKind;
        use std::fmt::Write as _;
        let metrics = limiter.metrics();
        let _ = writeln!(
            output,
            "# HELP heliosdb_proxy_rate_limit_decisions_total Rate-limit decisions by outcome (allowed, queued, throttled, warned, refused, paced, cancelled)\n# TYPE heliosdb_proxy_rate_limit_decisions_total counter"
        );
        for kind in DecisionKind::ALL {
            let _ = writeln!(
                output,
                "heliosdb_proxy_rate_limit_decisions_total{{decision=\"{}\"}} {}",
                kind.label(),
                metrics.decisions(kind)
            );
        }
        let _ = writeln!(
            output,
            "# HELP heliosdb_proxy_rate_limit_buckets Rate-limit buckets with a state of their own (bounded by [rate_limit] max_buckets)\n# TYPE heliosdb_proxy_rate_limit_buckets gauge\nheliosdb_proxy_rate_limit_buckets {}",
            limiter.tracked_keys()
        );
        let _ = writeln!(
            output,
            "# HELP heliosdb_proxy_rate_limit_overflow_requests_total Requests of keys past [rate_limit] max_buckets, charged to the shared overflow bucket\n# TYPE heliosdb_proxy_rate_limit_overflow_requests_total counter\nheliosdb_proxy_rate_limit_overflow_requests_total {}",
            limiter.overflow_requests()
        );
    }
}

#[cfg(feature = "circuit-breaker")]
impl AdminServer {
    /// One node's circuit as JSON: state, counts (including legacy `"failures"`
    /// and `"total_opens"` fields alongside `"failure_count"` and `"open_count"`),
    /// settings in force, last error, time until half-open, adaptive statistics
    /// and recent transitions.
    fn circuit_json(
        manager: &crate::circuit_breaker::CircuitBreakerManager,
        node: &str,
    ) -> serde_json::Value {
        use crate::circuit_breaker::CircuitState;
        let config = manager.node_config(node);
        let breaker = manager.find_breaker(node);
        let state = breaker
            .as_ref()
            .map_or(CircuitState::Closed, |b| b.get_state());
        let failure_count = breaker.as_ref().map_or(0, |b| b.failure_count());
        let open_count = breaker.as_ref().map_or(0, |b| b.open_count());
        let adaptive = breaker.as_ref().and_then(|b| b.adaptive_stats()).map(|a| {
            serde_json::json!({
                "base_threshold": a.base_threshold,
                "computed_threshold": a.computed_threshold,
                "samples": a.sample_count,
                "average_failures": a.average_failures,
                "std_deviation": a.std_deviation,
                "min_observed": a.min_observed,
                "max_observed": a.max_observed,
            })
        });
        let history: Vec<serde_json::Value> = breaker
            .as_ref()
            .map(|b| b.get_history())
            .unwrap_or_default()
            .iter()
            .rev()
            .take(10)
            .map(|t| {
                serde_json::json!({
                    "from": Self::circuit_state_name(t.from),
                    "to": Self::circuit_state_name(t.to),
                    "reason": t.reason.to_string(),
                    "ago_ms": t.elapsed().as_millis() as u64,
                })
            })
            .collect();
        serde_json::json!({
            "node": node,
            "state": Self::circuit_state_name(state),
            "failure_count": failure_count,
            "failures": failure_count,
            "failure_threshold": breaker
                .as_ref()
                .map_or(config.failure_threshold, |b| b.trip_threshold()),
            "failure_window_secs": config.failure_window.as_secs(),
            "open_secs": config.cooldown.as_secs(),
            "success_threshold": config.half_open_success_threshold,
            "half_open_max_probes": config.half_open_max_probes,
            "open_count": open_count,
            "total_opens": open_count,
            "fast_fail_count": breaker.as_ref().map_or(0, |b| b.fast_fail_count()),
            "total_failures": breaker.as_ref().map_or(0, |b| b.total_failures()),
            "total_successes": breaker.as_ref().map_or(0, |b| b.total_successes()),
            "active_probes": breaker.as_ref().map_or(0, |b| b.active_probes()),
            "half_open_successes": breaker.as_ref().map_or(0, |b| b.half_open_successes()),
            "last_error": breaker.as_ref().and_then(|b| b.last_error()),
            "time_until_half_open_ms": breaker
                .as_ref()
                .and_then(|b| b.time_until_half_open())
                .map(|d| d.as_millis() as u64),
            "adaptive_enabled": config.adaptive_enabled,
            "adaptive": adaptive,
            "recent_transitions": history,
        })
    }

    /// `closed`, `open` or `half_open` (as in `GET /api/stats`).
    pub(super) fn circuit_state_name(state: crate::circuit_breaker::CircuitState) -> &'static str {
        use crate::circuit_breaker::CircuitState;
        match state {
            CircuitState::Closed => "closed",
            CircuitState::Open => "open",
            CircuitState::HalfOpen => "half_open",
        }
    }

    /// The circuits reported: every configured node, then any other node a
    /// breaker was made for (a gateway's backend).
    async fn circuit_nodes(
        state: &Arc<AdminState>,
        manager: &crate::circuit_breaker::CircuitBreakerManager,
    ) -> Vec<String> {
        let mut nodes: Vec<String> = state
            .config_snapshot
            .read()
            .await
            .nodes
            .iter()
            .map(|n| n.address.clone())
            .collect();
        for (node, _) in manager.breakers() {
            if !nodes.contains(&node) {
                nodes.push(node);
            }
        }
        nodes
    }

    /// `GET /api/circuit`: each node's circuit with its details.
    pub(super) async fn handle_circuit_status(
        state: &Arc<AdminState>,
    ) -> Result<(u16, serde_json::Value)> {
        let Some(manager) = state.circuit_breaker.read().await.clone() else {
            return Ok((
                503,
                serde_json::json!({ "error": "circuit breaker not attached" }),
            ));
        };
        let circuits: Vec<serde_json::Value> = Self::circuit_nodes(state, &manager)
            .await
            .iter()
            .map(|node| Self::circuit_json(&manager, node))
            .collect();
        Ok((200, serde_json::json!({ "circuits": circuits })))
    }

    /// `POST /api/circuit` `{"node": "<name or host:port>", "action":
    /// "open" | "close" | "reset"}`: force a node's circuit open, close it, or
    /// reset it (closed, its failure count cleared).
    pub(super) async fn handle_circuit_action(
        body: Option<&str>,
        state: &Arc<AdminState>,
    ) -> Result<(u16, serde_json::Value)> {
        let Some(manager) = state.circuit_breaker.read().await.clone() else {
            return Ok((
                503,
                serde_json::json!({ "error": "circuit breaker not attached" }),
            ));
        };
        let request: CircuitAction = match serde_json::from_str(body.unwrap_or("")) {
            Ok(r) => r,
            Err(e) => {
                return Ok((
                    400,
                    serde_json::json!({
                        "error": format!("body must be {{\"node\": ..., \"action\": \"open\"|\"close\"|\"reset\"}}: {e}")
                    }),
                ))
            }
        };
        let named = state.proxy_config.read().await.as_ref().and_then(|c| {
            c.nodes
                .iter()
                .find(|n| n.name.as_deref() == Some(request.node.as_str()))
                .map(|n| n.address().to_string())
        });
        let node = named.unwrap_or_else(|| request.node.clone());
        if !Self::circuit_nodes(state, &manager).await.contains(&node) {
            return Ok((
                404,
                serde_json::json!({ "error": format!("{:?} is not a configured node", request.node) }),
            ));
        }
        let admin = Some("POST /api/circuit");
        match request.action.as_str() {
            "open" => manager.get_breaker(&node).force_open(admin),
            "close" => manager.get_breaker(&node).force_close(admin),
            "reset" => manager.get_breaker(&node).reset(),
            other => {
                return Ok((
                    400,
                    serde_json::json!({ "error": format!("unknown action {other:?}: open, close or reset") }),
                ))
            }
        }
        tracing::warn!(node = %node, action = %request.action, "circuit changed through the admin API");
        Ok((200, Self::circuit_json(&manager, &node)))
    }

    /// Per node: the circuit's state (0 closed, 1 open, 2 half-open), the
    /// times it opened and the requests it fast-failed.
    pub(super) async fn push_circuit_prometheus(
        output: &mut String,
        state: &Arc<AdminState>,
        manager: &crate::circuit_breaker::CircuitBreakerManager,
    ) {
        use crate::circuit_breaker::CircuitState;
        use std::fmt::Write as _;
        let nodes = Self::circuit_nodes(state, manager).await;
        let breakers: Vec<(String, Option<crate::circuit_breaker::CircuitBreaker>)> = nodes
            .into_iter()
            .map(|n| {
                let b = manager.find_breaker(&n);
                (n, b)
            })
            .collect();
        for (name, help, kind, value) in [
            (
                "heliosdb_proxy_circuit_state",
                "Circuit-breaker state per node: 0 closed, 1 open, 2 half-open",
                "gauge",
                (|b: &crate::circuit_breaker::CircuitBreaker| match b.get_state() {
                    CircuitState::Closed => 0,
                    CircuitState::Open => 1,
                    CircuitState::HalfOpen => 2,
                }) as fn(&crate::circuit_breaker::CircuitBreaker) -> u64,
            ),
            (
                "heliosdb_proxy_circuit_opens_total",
                "Times the node's circuit opened",
                "counter",
                |b| b.open_count(),
            ),
            (
                "heliosdb_proxy_circuit_fast_fail_total",
                "Requests the node's open (or saturated half-open) circuit fast-failed",
                "counter",
                |b| b.fast_fail_count(),
            ),
        ] {
            let _ = writeln!(output, "# HELP {name} {help}\n# TYPE {name} {kind}");
            for (node, breaker) in &breakers {
                let _ = writeln!(
                    output,
                    "{name}{{node=\"{}\"}} {}",
                    label(node),
                    breaker.as_ref().map_or(0, value)
                );
            }
        }
    }
}

#[cfg(feature = "query-analytics")]
impl AdminServer {
    /// The analytics engine, or the 503 answer when it is not enabled.
    async fn analytics_engine(
        state: &Arc<AdminState>,
    ) -> std::result::Result<Arc<crate::analytics::QueryAnalytics>, (u16, serde_json::Value)> {
        state
            .analytics
            .read()
            .await
            .clone()
            .ok_or_else(|| (503, serde_json::json!({ "error": "analytics not enabled" })))
    }

    /// The analytics route of `path` (`/api/analytics...` or its
    /// `/analytics...` alias): the main view or one of its sub-views.
    pub(super) async fn handle_analytics_route(
        path: &str,
        state: &Arc<AdminState>,
    ) -> Result<(u16, serde_json::Value)> {
        let route = path.split('?').next().unwrap_or(path);
        let sub = route
            .strip_prefix("/api/analytics")
            .or_else(|| route.strip_prefix("/analytics"))
            .unwrap_or("");
        match sub {
            "" | "/" => Self::handle_analytics(path, state).await,
            "/slow" => Self::handle_analytics_slow(path, state).await,
            "/patterns" => Self::handle_analytics_patterns(path, state).await,
            "/intents" => Self::handle_analytics_intents(state).await,
            _ => Ok((
                404,
                serde_json::json!({ "error": "unknown analytics view (slow, patterns, intents)" }),
            )),
        }
    }

    /// `GET /api/analytics?order_by=&limit=`: the top statement shapes
    /// (`order_by` = `calls` (default), `total_time`, `avg_time`, `errors`,
    /// `p99`, `rows`), the total of slow queries logged, and the executions
    /// shed by the ingest queue.
    pub(super) async fn handle_analytics(
        path: &str,
        state: &Arc<AdminState>,
    ) -> Result<(u16, serde_json::Value)> {
        use crate::analytics::OrderBy;
        let limit = super::parse_limit_query(path, 50, 1024);
        let a = match Self::analytics_engine(state).await {
            Ok(a) => a,
            Err(answer) => return Ok(answer),
        };
        let params = super::parse_query_params(path);
        let order_by = match params.get("order_by") {
            None => OrderBy::Calls,
            Some(v) => match v.parse::<OrderBy>() {
                Ok(o) => o,
                Err(_) => {
                    return Ok((
                        400,
                        serde_json::json!({
                            "error": format!("unknown order_by {v:?}: calls, total_time, avg_time, errors, p99, rows")
                        }),
                    ))
                }
            },
        };
        let snap = a.get_metrics();
        let top: Vec<serde_json::Value> = a
            .top_queries(order_by, limit)
            .into_iter()
            .map(|s| {
                serde_json::json!({
                    "fingerprint": s.fingerprint_hash,
                    "normalized":  s.normalized,
                    "operation":   format!("{}", s.operation),
                    "calls":       s.calls,
                    "total_ms":    s.total_time.as_secs_f64() * 1000.0,
                    "avg_ms":      s.avg_time.as_secs_f64() * 1000.0,
                    "p50_ms":      s.p50.as_secs_f64() * 1000.0,
                    "p90_ms":      s.p90.as_secs_f64() * 1000.0,
                    "p99_ms":      s.p99.as_secs_f64() * 1000.0,
                    "max_ms":      s.max_time.as_secs_f64() * 1000.0,
                    "rows":        s.rows,
                    "errors":      s.errors,
                })
            })
            .collect();
        let by_operation: serde_json::Map<String, serde_json::Value> = snap
            .by_operation
            .iter()
            .map(|(op, m)| {
                (
                    format!("{op}"),
                    serde_json::json!({
                        "calls":    m.count,
                        "total_ms": m.total_time.as_secs_f64() * 1000.0,
                        "avg_ms":   m.avg_time.as_secs_f64() * 1000.0,
                        "errors":   m.errors,
                        "rows":     m.rows,
                    }),
                )
            })
            .collect();
        let by_node: serde_json::Map<String, serde_json::Value> = snap
            .by_node
            .iter()
            .map(|(node, m)| {
                (
                    node.clone(),
                    serde_json::json!({
                        "calls":    m.count,
                        "total_ms": m.total_time.as_secs_f64() * 1000.0,
                        "avg_ms":   m.avg_time.as_secs_f64() * 1000.0,
                        "errors":   m.errors,
                    }),
                )
            })
            .collect();
        Ok((
            200,
            serde_json::json!({
                "limit":                     limit,
                "order_by":                  params.get("order_by").map_or("calls", |s| s.as_str()),
                "top_queries":               top,
                "slow_query_count":          a.slow_query_total(),
                "analytics_dropped_total":   a.dropped_total(),
                "summary": {
                    "total_queries": snap.total_queries,
                    "total_time_us": snap.total_time.as_micros() as u64,
                    "avg_ms":        snap.avg_time.as_secs_f64() * 1000.0,
                    "total_errors":  snap.total_errors,
                    "by_operation":  by_operation,
                    "by_node":       by_node,
                },
            }),
        ))
    }

    /// `GET /api/analytics/slow?limit=`: the most recent slow queries,
    /// newest first. `query` is the normalized statement (no literal) unless
    /// `[analytics] expose_query_text = true`.
    pub(super) async fn handle_analytics_slow(
        path: &str,
        state: &Arc<AdminState>,
    ) -> Result<(u16, serde_json::Value)> {
        let limit = super::parse_limit_query(path, 50, 1024);
        let a = match Self::analytics_engine(state).await {
            Ok(a) => a,
            Err(answer) => return Ok(answer),
        };
        let entries: Vec<serde_json::Value> = a
            .slow_queries(limit)
            .into_iter()
            .map(|e| {
                serde_json::json!({
                    "timestamp_ms": e.timestamp_nanos / 1_000_000,
                    "duration_ms": e.duration.as_secs_f64() * 1000.0,
                    "query": e.query,
                    "fingerprint": e.fingerprint_hash,
                    "user": e.user,
                    "database": e.database,
                    "client_ip": e.client_ip,
                    "node": e.node,
                    "rows": e.rows,
                    "error": e.error,
                })
            })
            .collect();
        Ok((
            200,
            serde_json::json!({
                "limit": limit,
                "query_text": if a.exposes_query_text() { "raw" } else { "normalized" },
                "slow_query_count": a.slow_query_total(),
                "entries": entries,
            }),
        ))
    }

    /// `GET /api/analytics/patterns?kind=&limit=`: the N+1 and burst alerts,
    /// one per pattern (a session and statement shape, or a session),
    /// most recently seen first; `kind` = `n_plus_one` or `burst`.
    pub(super) async fn handle_analytics_patterns(
        path: &str,
        state: &Arc<AdminState>,
    ) -> Result<(u16, serde_json::Value)> {
        use crate::analytics::{PatternAlert, PatternKind};
        let limit = super::parse_limit_query(path, 100, 1024);
        let a = match Self::analytics_engine(state).await {
            Ok(a) => a,
            Err(answer) => return Ok(answer),
        };
        let params = super::parse_query_params(path);
        let kind = match params.get("kind") {
            None => None,
            Some(v) => match PatternKind::parse(v) {
                Some(k) => Some(k),
                None => {
                    return Ok((
                        400,
                        serde_json::json!({ "error": format!("unknown kind {v:?}: n_plus_one, burst") }),
                    ))
                }
            },
        };
        let alerts: Vec<serde_json::Value> = a
            .get_patterns()
            .into_iter()
            .filter(|alert| kind.is_none_or(|k| alert.kind() == k))
            .take(limit)
            .map(|alert| {
                let severity = alert.severity();
                let description = alert.description();
                match alert {
                    PatternAlert::NplusOne(p) => serde_json::json!({
                        "kind": "n_plus_one",
                        "severity": severity,
                        "description": description,
                        "session_id": p.session_id,
                        "fingerprint": p.fingerprint_hash,
                        "normalized": p.fingerprint,
                        "tables": p.tables,
                        "repeat_count": p.repeat_count,
                        "window_ms": p.window.as_millis() as u64,
                        "occurrences": p.occurrences,
                        "first_seen_ms": p.first_seen_nanos / 1_000_000,
                        "last_seen_ms": p.last_seen_nanos / 1_000_000,
                    }),
                    PatternAlert::Burst(b) => serde_json::json!({
                        "kind": "burst",
                        "severity": severity,
                        "description": description,
                        "session_id": b.session_id,
                        "query_count": b.query_count,
                        "window_ms": b.window.as_millis() as u64,
                        "occurrences": b.occurrences,
                        "top_fingerprints": b.top_fingerprints,
                        "first_seen_ms": b.start_nanos / 1_000_000,
                        "last_seen_ms": b.end_nanos / 1_000_000,
                    }),
                }
            })
            .collect();
        let totals: serde_json::Map<String, serde_json::Value> = PatternKind::ALL
            .iter()
            .map(|k| (k.label().to_string(), a.pattern_alerts_total(*k).into()))
            .collect();
        Ok((
            200,
            serde_json::json!({
                "limit": limit,
                "alerts": alerts,
                "alerts_total": totals,
            }),
        ))
    }

    /// `GET /api/analytics/intents`: executions per intent (retrieval,
    /// storage, embedding, schema, transaction, utility, rag_retrieval,
    /// rag_indexing, agent_memory, unknown), with their time.
    pub(super) async fn handle_analytics_intents(
        state: &Arc<AdminState>,
    ) -> Result<(u16, serde_json::Value)> {
        let a = match Self::analytics_engine(state).await {
            Ok(a) => a,
            Err(answer) => return Ok(answer),
        };
        let intents: serde_json::Map<String, serde_json::Value> = a
            .intent_stats()
            .into_iter()
            .map(|(intent, s)| {
                (
                    intent.to_string(),
                    serde_json::json!({
                        "calls": s.calls,
                        "total_ms": s.total_time_ms,
                        "avg_ms": s.avg_time_ms,
                    }),
                )
            })
            .collect();
        Ok((200, serde_json::json!({ "intents": intents })))
    }

    /// The analytics series: slow queries logged, pattern alerts raised by
    /// kind, executions by intent (fixed label sets).
    pub(super) fn push_analytics_series_prometheus(
        output: &mut String,
        analytics: &crate::analytics::QueryAnalytics,
    ) {
        use crate::analytics::PatternKind;
        use std::fmt::Write as _;
        let _ = writeln!(
            output,
            "# HELP heliosdb_proxy_analytics_slow_queries_total Executions slower than [analytics] slow_query_ms logged to the slow-query log\n# TYPE heliosdb_proxy_analytics_slow_queries_total counter\nheliosdb_proxy_analytics_slow_queries_total {}",
            analytics.slow_query_total()
        );
        let _ = writeln!(
            output,
            "# HELP heliosdb_proxy_analytics_pattern_alerts_total Distinct N+1 and burst patterns detected, by kind\n# TYPE heliosdb_proxy_analytics_pattern_alerts_total counter"
        );
        for kind in PatternKind::ALL {
            let _ = writeln!(
                output,
                "heliosdb_proxy_analytics_pattern_alerts_total{{kind=\"{}\"}} {}",
                kind.label(),
                analytics.pattern_alerts_total(kind)
            );
        }
        let _ = writeln!(
            output,
            "# HELP heliosdb_proxy_analytics_queries_total Executions recorded by analytics, by classified intent\n# TYPE heliosdb_proxy_analytics_queries_total counter"
        );
        for (intent, stats) in analytics.intent_stats() {
            let _ = writeln!(
                output,
                "heliosdb_proxy_analytics_queries_total{{intent=\"{intent}\"}} {}",
                stats.calls
            );
        }
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn labels_are_escaped() {
        assert_eq!(super::label("a\"b\\c\nd"), "a\\\"b\\\\c\\nd");
    }

    #[cfg(feature = "rate-limiting")]
    #[tokio::test]
    async fn rate_limit_endpoint_and_series() {
        use crate::admin::{AdminServer, AdminState};
        use crate::rate_limit::{LimiterKey, RateLimitConfig, RateLimiter};
        use std::sync::Arc;
        let state = Arc::new(AdminState::new());
        let (status, _) = AdminServer::route_request("GET", "/api/rate_limit", None, &state)
            .await
            .unwrap();
        assert_eq!(status, 503);

        let limiter = Arc::new(RateLimiter::new(
            RateLimitConfig::builder()
                .default_qps(1)
                .default_burst(2)
                .build(),
        ));
        let alice = LimiterKey::User("alice".into());
        for _ in 0..3 {
            let _ = limiter.check(&alice, 1);
        }
        state.with_rate_limiter(limiter.clone()).await;

        let (status, summary) = AdminServer::route_request("GET", "/api/rate_limit", None, &state)
            .await
            .unwrap();
        assert_eq!(status, 200);
        assert_eq!(summary["tracked_keys"], 1);
        assert_eq!(summary["decisions_total"]["allowed"], 2);
        assert_eq!(summary["decisions_total"]["refused"], 1);
        assert_eq!(summary["on_limit"], "reject");
        assert_eq!(summary["exceeded_action"], "reject");

        let (status, bucket) =
            AdminServer::route_request("GET", "/api/rate_limit?key=user%3Aalice", None, &state)
                .await
                .unwrap();
        assert_eq!(status, 200);
        assert_eq!(bucket["key"], "user:alice");
        assert_eq!(bucket["tracked"], true);
        assert_eq!(bucket["bucket_capacity"], 2);
        assert_eq!(bucket["requests"], 3);
        assert_eq!(bucket["refused"], 1);
        let (status, _) =
            AdminServer::route_request("GET", "/api/rate_limit?key=nope", None, &state)
                .await
                .unwrap();
        assert_eq!(status, 400);

        let (_, metrics) = AdminServer::route_request("GET", "/metrics/prometheus", None, &state)
            .await
            .unwrap();
        let text = metrics["text"].as_str().unwrap();
        assert!(
            text.contains("heliosdb_proxy_rate_limit_decisions_total{decision=\"refused\"} 1\n")
        );
        assert!(text.contains("heliosdb_proxy_rate_limit_decisions_total{decision=\"queued\"} 0\n"));
        assert!(
            text.contains("heliosdb_proxy_rate_limit_decisions_total{decision=\"cancelled\"} 0\n")
        );
        assert!(text.contains("heliosdb_proxy_rate_limit_buckets 1\n"));
        assert!(text.contains("heliosdb_proxy_rate_limit_overflow_requests_total 0\n"));
    }

    #[cfg(feature = "circuit-breaker")]
    #[tokio::test]
    async fn circuit_endpoint_details_actions_and_series() {
        use crate::admin::{AdminServer, AdminState, NodeSnapshot};
        use crate::circuit_breaker::{CircuitBreakerConfig, CircuitBreakerManager, ManagerConfig};
        use std::sync::Arc;
        let state = Arc::new(AdminState::new());
        state.config_snapshot.write().await.nodes = ["10.0.0.1:5432", "10.0.0.2:5432"]
            .iter()
            .map(|a| NodeSnapshot {
                address: a.to_string(),
                role: "primary".into(),
                weight: 1,
                enabled: true,
            })
            .collect();
        let manager = Arc::new(CircuitBreakerManager::new(ManagerConfig::new(
            CircuitBreakerConfig::builder().failure_threshold(2).build(),
        )));
        state.with_circuit_breaker(manager.clone()).await;
        let breaker = manager.get_breaker("10.0.0.1:5432");
        breaker.record_failure("connection refused");
        breaker.record_failure("connection refused");
        let _ = breaker.admit();

        let (status, body) = AdminServer::route_request("GET", "/api/circuit", None, &state)
            .await
            .unwrap();
        assert_eq!(status, 200);
        let circuits = body["circuits"].as_array().unwrap();
        assert_eq!(circuits.len(), 2);
        let open = &circuits[0];
        assert_eq!(open["state"], "open");
        assert_eq!(open["failure_count"], 2);
        assert_eq!(open["failures"], 2);
        assert_eq!(open["failure_threshold"], 2);
        assert_eq!(open["open_count"], 1);
        assert_eq!(open["total_opens"], 1);
        assert_eq!(open["fast_fail_count"], 1);
        assert_eq!(open["last_error"], "connection refused");
        assert!(open["time_until_half_open_ms"].as_u64().unwrap() > 0);
        assert_eq!(open["recent_transitions"][0]["to"], "open");
        assert_eq!(circuits[1]["state"], "closed");
        assert!(circuits[1]["time_until_half_open_ms"].is_null());

        let (_, metrics) = AdminServer::route_request("GET", "/metrics/prometheus", None, &state)
            .await
            .unwrap();
        let text = metrics["text"].as_str().unwrap();
        assert!(text.contains("heliosdb_proxy_circuit_state{node=\"10.0.0.1:5432\"} 1\n"));
        assert!(text.contains("heliosdb_proxy_circuit_state{node=\"10.0.0.2:5432\"} 0\n"));
        assert!(text.contains("heliosdb_proxy_circuit_opens_total{node=\"10.0.0.1:5432\"} 1\n"));
        assert!(text.contains("heliosdb_proxy_circuit_fast_fail_total{node=\"10.0.0.1:5432\"} 1\n"));

        let post = |body: &'static str| {
            let state = state.clone();
            async move {
                AdminServer::route_request("POST", "/api/circuit", Some(body), &state)
                    .await
                    .unwrap()
            }
        };
        let (status, closed) = post(r#"{"node":"10.0.0.1:5432","action":"close"}"#).await;
        assert_eq!(status, 200);
        assert_eq!(closed["state"], "closed");
        let (_, opened) = post(r#"{"node":"10.0.0.2:5432","action":"open"}"#).await;
        assert_eq!(opened["state"], "open");
        assert_eq!(
            opened["recent_transitions"][0]["reason"],
            "manual force by POST /api/circuit"
        );
        let (_, reset) = post(r#"{"node":"10.0.0.2:5432","action":"reset"}"#).await;
        assert_eq!(reset["state"], "closed");
        assert_eq!(reset["failure_count"], 0);
        assert_eq!(
            post(r#"{"node":"10.9.9.9:5432","action":"open"}"#).await.0,
            404
        );
        assert_eq!(
            post(r#"{"node":"10.0.0.1:5432","action":"explode"}"#)
                .await
                .0,
            400
        );
        assert_eq!(post("not json").await.0, 400);
    }

    #[cfg(feature = "query-analytics")]
    #[tokio::test]
    async fn analytics_views_and_series() {
        use crate::admin::{AdminServer, AdminState};
        use crate::analytics::{AnalyticsConfig, PatternConfig, QueryAnalytics, QueryExecution};
        use std::sync::Arc;
        use std::time::Duration;
        let state = Arc::new(AdminState::new());
        for path in [
            "/api/analytics",
            "/api/analytics/slow",
            "/api/analytics/patterns",
            "/api/analytics/intents",
        ] {
            let (status, _) = AdminServer::route_request("GET", path, None, &state)
                .await
                .unwrap();
            assert_eq!(status, 503, "{path}");
        }
        let analytics = Arc::new(QueryAnalytics::new(
            AnalyticsConfig::builder()
                .patterns(
                    PatternConfig::default()
                        .with_n_plus_one_threshold(3)
                        .with_burst_detection(false),
                )
                .build(),
        ));
        let exec = |sql: &str, ms: u64, error: Option<&str>| QueryExecution {
            error: error.map(str::to_string),
            session_id: Some("s1".to_string()),
            ..QueryExecution::new(sql, Duration::from_millis(ms))
        };
        for i in 0..4 {
            analytics.record_now(exec(
                &format!("SELECT * FROM orders WHERE id = {i}"),
                1,
                None,
            ));
        }
        analytics.record_now(exec("SELECT * FROM t WHERE secret = 'hunter2'", 1500, None));
        analytics.record_now(exec(
            "DELETE FROM t WHERE id = 7",
            2,
            Some("SQLSTATE 23503"),
        ));
        state.with_analytics(analytics).await;

        let get = |path: &'static str| {
            let state = state.clone();
            async move {
                AdminServer::route_request("GET", path, None, &state)
                    .await
                    .unwrap()
            }
        };
        let (status, top) = get("/api/analytics?order_by=errors&limit=1").await;
        assert_eq!(status, 200);
        assert_eq!(top["order_by"], "errors");
        assert_eq!(top["top_queries"][0]["errors"], 1);
        assert!(top["top_queries"][0]["total_ms"].is_f64());
        assert_eq!(top["slow_query_count"], 1);
        assert_eq!(get("/api/analytics?order_by=nope").await.0, 400);

        let (_, slow) = get("/api/analytics/slow").await;
        assert_eq!(slow["query_text"], "normalized");
        let entry = &slow["entries"][0];
        assert!(
            !entry["query"].as_str().unwrap().contains("hunter2"),
            "{entry}"
        );
        assert!(entry["duration_ms"].as_f64().unwrap() >= 1500.0);

        let (_, patterns) = get("/api/analytics/patterns?kind=n_plus_one").await;
        let alerts = patterns["alerts"].as_array().unwrap();
        assert_eq!(alerts.len(), 1, "one alert for the repeated shape");
        assert_eq!(alerts[0]["repeat_count"], 4);
        assert_eq!(alerts[0]["occurrences"], 2);
        assert_eq!(patterns["alerts_total"]["n_plus_one"], 1);
        assert!(get("/api/analytics/patterns?kind=burst").await.1["alerts"]
            .as_array()
            .unwrap()
            .is_empty());
        assert_eq!(get("/api/analytics/patterns?kind=other").await.0, 400);

        let (_, intents) = get("/analytics/intents").await;
        assert_eq!(intents["intents"]["retrieval"]["calls"], 5);
        assert_eq!(intents["intents"]["storage"]["calls"], 1);
        assert_eq!(intents["intents"].as_object().unwrap().len(), 10);
        assert_eq!(get("/api/analytics/nothing").await.0, 404);

        let (_, metrics) = get("/metrics/prometheus").await;
        let text = metrics["text"].as_str().unwrap();
        assert!(text.contains("heliosdb_proxy_analytics_slow_queries_total 1\n"));
        assert!(
            text.contains("heliosdb_proxy_analytics_pattern_alerts_total{kind=\"n_plus_one\"} 1\n")
        );
        assert!(text.contains("heliosdb_proxy_analytics_pattern_alerts_total{kind=\"burst\"} 0\n"));
        assert!(text.contains("heliosdb_proxy_analytics_queries_total{intent=\"retrieval\"} 5\n"));
        assert!(
            text.contains("heliosdb_proxy_analytics_queries_total{intent=\"agent_memory\"} 0\n")
        );
    }
}
