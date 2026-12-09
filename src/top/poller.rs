//! Concurrent single-instance & fleet telemetry poller and HTTP control dispatcher.

use crate::admin::db_vitals::{
    apply_node_rates, parse_postgres_url, probe_node_vitals, DbVitalsResponse, NodeDbVitals,
    PrevNodeCounters,
};
use crate::admin::tune::TuneCurrentSnapshot;
use crate::backend::BackendConfig;
use crate::top::canvas::ViewTab;
use crate::top::model::{
    AnomalyEventEntry, ClusterFrame, FleetSummary, HeatmapTableEntry, PatternAlertEntry,
    PrevProxyCounters, ProxyNodeInfo, ProxySample, ShardSummary, ShardingSummary, SlowQueryEntry,
    TenantSummaryInfo, TopQueryEntry, TuneStateSummary,
};
use chrono::Utc;
use reqwest::Client;
use serde_json::Value;
use std::collections::{BTreeMap, HashMap};
use std::time::{Duration, Instant};
use tokio::task::JoinSet;

pub struct Poller {
    client: Client,
    endpoints: Vec<String>,
    token: Option<String>,
    db_urls: Vec<(String, BackendConfig)>,
    no_db_vitals: bool,
    prev_proxy: HashMap<String, PrevProxyCounters>,
    prev_direct_db: HashMap<String, PrevNodeCounters>,
}

impl Poller {
    pub fn new(
        endpoints: Vec<String>,
        token: Option<String>,
        timeout: Duration,
        raw_db_urls: &[String],
        no_db_vitals: bool,
    ) -> std::result::Result<Self, String> {
        let client = Client::builder()
            .timeout(timeout)
            .build()
            .map_err(|e| format!("failed to build HTTP client: {e}"))?;
        let mut db_urls = Vec::with_capacity(raw_db_urls.len());
        for raw in raw_db_urls {
            db_urls.push(parse_postgres_url(raw)?);
        }
        Ok(Self {
            client,
            endpoints,
            token,
            db_urls,
            no_db_vitals,
            prev_proxy: HashMap::new(),
            prev_direct_db: HashMap::new(),
        })
    }

    pub fn endpoints(&self) -> &[String] {
        &self.endpoints
    }

    pub async fn poll_once(&mut self, active_tab: ViewTab, focus: Option<usize>) -> ClusterFrame {
        let mut proxy_set = JoinSet::new();
        for (idx, base) in self.endpoints.iter().enumerate() {
            let client = self.client.clone();
            let base = base.clone();
            let token = self.token.clone();
            let prev = self.prev_proxy.get(&base).cloned();
            let no_db = self.no_db_vitals;
            proxy_set.spawn(async move {
                let res = poll_one_proxy(
                    &client,
                    &base,
                    token.as_deref(),
                    prev.as_ref(),
                    no_db,
                    active_tab,
                )
                .await;
                (idx, res)
            });
        }

        let mut db_set = JoinSet::new();
        if !self.no_db_vitals {
            for (addr, cfg) in &self.db_urls {
                let addr = addr.clone();
                let cfg = cfg.clone();
                db_set.spawn(async move { probe_node_vitals(&addr, "direct", &cfg, true).await });
            }
        }

        let mut slots: Vec<Option<ProxySample>> = vec![None; self.endpoints.len()];
        while let Some(joined) = proxy_set.join_next().await {
            if let Ok((idx, (sample, next_prev))) = joined {
                if let Some(p) = next_prev {
                    self.prev_proxy.insert(sample.endpoint.clone(), p);
                }
                if idx < slots.len() {
                    slots[idx] = Some(sample);
                }
            }
        }

        let proxies: Vec<ProxySample> = slots
            .into_iter()
            .enumerate()
            .map(|(i, s)| {
                s.unwrap_or_else(|| ProxySample {
                    endpoint: self.endpoints[i].clone(),
                    reachable: false,
                    error: Some("poll task cancelled".to_string()),
                    ..Default::default()
                })
            })
            .collect();

        let now = Instant::now();
        let mut direct_db: Vec<NodeDbVitals> = Vec::new();
        while let Some(joined) = db_set.join_next().await {
            if let Ok(raw) = joined {
                direct_db.push(apply_node_rates(raw, now, &mut self.prev_direct_db));
            }
        }
        direct_db.sort_by(|a, b| a.address.cmp(&b.address));

        let ts = Utc::now().format("%H:%M:%S").to_string();
        ClusterFrame::build(ts, proxies, direct_db, focus)
    }

    /// Execute an admin HTTP JSON request against `targets` (single focused endpoint
    /// or all endpoints in the cluster).
    pub async fn call_targets(
        &self,
        targets: &[String],
        method: &str,
        path: &str,
        body: Option<Value>,
    ) -> Vec<(String, std::result::Result<Value, String>)> {
        let mut set = JoinSet::new();
        for (idx, ep) in targets.iter().enumerate() {
            let client = self.client.clone();
            let ep = ep.clone();
            let path = path.to_string();
            let method = method.to_string();
            let body = body.clone();
            let token = self.token.clone();
            set.spawn(async move {
                let res = send_json_rpc(&client, &ep, &method, &path, body, token.as_deref()).await;
                (idx, ep, res)
            });
        }
        let mut ordered: Vec<(usize, String, std::result::Result<Value, String>)> = Vec::new();
        while let Some(joined) = set.join_next().await {
            if let Ok(item) = joined {
                ordered.push(item);
            }
        }
        ordered.sort_by_key(|(idx, _, _)| *idx);
        ordered.into_iter().map(|(_, ep, res)| (ep, res)).collect()
    }
}

/// Normalize `--admin` / `--endpoints` / env vars into concrete HTTP base URLs.
pub fn resolve_endpoints(
    admin: &str,
    endpoints_opt: Option<&str>,
) -> std::result::Result<Vec<String>, String> {
    if let Some(raw) = endpoints_opt.map(str::trim).filter(|s| !s.is_empty()) {
        return crate::cluster_cli::parse_endpoints(Some(raw));
    }
    if let Ok(env_eps) = std::env::var("HELIOS_CLUSTER_ENDPOINTS") {
        if !env_eps.trim().is_empty() {
            return crate::cluster_cli::parse_endpoints(Some(&env_eps));
        }
    }
    let raw = std::env::var("HELIOS_ADMIN_URL")
        .ok()
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| admin.to_string());
    crate::cluster_cli::parse_endpoints(Some(&raw))
}

async fn get_json(
    client: &Client,
    base: &str,
    path: &str,
    token: Option<&str>,
) -> std::result::Result<Value, String> {
    let url = format!("{base}{path}");
    let mut req = client.get(&url);
    if let Some(tok) = token.filter(|t| !t.is_empty()) {
        req = req.header("Authorization", format!("Bearer {tok}"));
    }
    let resp = req.send().await.map_err(|e| format!("{url}: {e}"))?;
    let status = resp.status();
    let val: Value = resp
        .json()
        .await
        .map_err(|e| format!("{url}: invalid JSON ({status}): {e}"))?;
    if !status.is_success() {
        let msg = val["error"]
            .as_str()
            .unwrap_or_else(|| status.canonical_reason().unwrap_or("HTTP error"));
        return Err(format!("HTTP {}: {msg}", status.as_u16()));
    }
    Ok(val)
}

pub async fn send_json_rpc(
    client: &Client,
    base: &str,
    method: &str,
    path: &str,
    body: Option<Value>,
    token: Option<&str>,
) -> std::result::Result<Value, String> {
    let url = format!("{base}{path}");
    let mut req = match method {
        "POST" => client.post(&url),
        "PUT" => client.put(&url),
        _ => client.get(&url),
    };
    if let Some(tok) = token.filter(|t| !t.is_empty()) {
        req = req.header("Authorization", format!("Bearer {tok}"));
    }
    if let Some(b) = body {
        req = req.json(&b);
    }
    let resp = req.send().await.map_err(|e| format!("{url}: {e}"))?;
    let status = resp.status();
    let text = resp.text().await.map_err(|e| format!("{e}"))?;
    let val: Value =
        serde_json::from_str(&text).unwrap_or_else(|_| serde_json::json!({ "raw": text }));
    if !status.is_success() {
        let msg = val["error"]
            .as_str()
            .map(str::to_string)
            .unwrap_or_else(|| format!("HTTP {}", status.as_u16()));
        return Err(msg);
    }
    Ok(val)
}

async fn poll_one_proxy(
    client: &Client,
    base: &str,
    token: Option<&str>,
    prev: Option<&PrevProxyCounters>,
    no_db_vitals: bool,
    active_tab: ViewTab,
) -> (ProxySample, Option<PrevProxyCounters>) {
    let now = Instant::now();
    let stats_fut = get_json(client, base, "/api/stats", token);
    let topo_fut = get_json(client, base, "/topology", token);
    let fleet_fut = get_json(client, base, "/api/fleet/status", token);
    let shard_fut = get_json(client, base, "/api/sharding/status", token);
    let tune_fut = get_json(client, base, "/api/admin/tune", token);

    let (stats_res, topo_res, fleet_res, shard_res, tune_res) =
        tokio::join!(stats_fut, topo_fut, fleet_fut, shard_fut, tune_fut);

    let stats = match stats_res {
        Ok(v) => v,
        Err(e) => {
            return (
                ProxySample {
                    endpoint: base.to_string(),
                    node_id: base.to_string(),
                    reachable: false,
                    error: Some(e),
                    ..Default::default()
                },
                None,
            );
        }
    };

    let (db_vitals_opt, skew_res, slow_res, topq_res, pat_res, heat_res, anom_res) = tokio::join!(
        async {
            if no_db_vitals {
                None
            } else {
                get_json(client, base, "/api/db/vitals", token).await.ok()
            }
        },
        async {
            if shard_res.as_ref().is_ok_and(|s| s["enabled"] == true) {
                get_json(client, base, "/api/sharding/skew", token)
                    .await
                    .ok()
            } else {
                None
            }
        },
        async {
            if active_tab == ViewTab::SlowSql {
                get_json(client, base, "/api/analytics/slow?limit=20", token)
                    .await
                    .ok()
            } else {
                None
            }
        },
        async {
            if matches!(
                active_tab,
                ViewTab::Topology | ViewTab::ClusterShards | ViewTab::SlowSql | ViewTab::PoolsAndHa
            ) {
                get_json(
                    client,
                    base,
                    "/api/analytics?order_by=calls&limit=20",
                    token,
                )
                .await
                .ok()
            } else {
                None
            }
        },
        async {
            if active_tab == ViewTab::SlowSql {
                get_json(client, base, "/api/analytics/patterns?limit=15", token)
                    .await
                    .ok()
            } else {
                None
            }
        },
        async {
            if active_tab == ViewTab::CacheHeatmap {
                get_json(client, base, "/api/cache/heatmap", token)
                    .await
                    .ok()
            } else {
                None
            }
        },
        async {
            if active_tab == ViewTab::PoolsAndHa || active_tab == ViewTab::Topology {
                get_json(client, base, "/anomalies?limit=15", token)
                    .await
                    .ok()
            } else {
                None
            }
        },
    );

    let mut sample = ProxySample {
        endpoint: base.to_string(),
        node_id: fleet_res
            .as_ref()
            .ok()
            .and_then(|v| v["node_id"].as_str())
            .filter(|s| !s.is_empty() && *s != "standalone")
            .unwrap_or(base)
            .to_string(),
        reachable: true,
        proxy_version: stats["proxy_version"].as_str().unwrap_or("").to_string(),
        uptime_secs: stats["uptime_secs"].as_u64().unwrap_or(0),
        ..Default::default()
    };

    if let Ok(ref fleet) = fleet_res {
        let sha = fleet["config_sha256"].as_str().unwrap_or("").to_string();
        sample.config_sha256 = sha.clone();
        sample.draining = fleet["draining"].as_bool().unwrap_or(false);
        sample.fleet = Some(FleetSummary {
            enabled: fleet["enabled"].as_bool().unwrap_or(false),
            node_id: sample.node_id.clone(),
            config_sha256: sha,
            draining: sample.draining,
            peer_count: fleet["peers"].as_array().map_or(0, Vec::len),
            quorum_size: fleet["quorum_size"].as_u64().unwrap_or(1) as usize,
        });
    }

    if let Ok(ref tune) = tune_res {
        if sample.config_sha256.is_empty() {
            sample.config_sha256 = tune["config_sha256"].as_str().unwrap_or("").to_string();
        }
        if let Ok(current) = serde_json::from_value::<TuneCurrentSnapshot>(tune["current"].clone())
        {
            sample.tune_state = Some(TuneStateSummary {
                config_sha256: tune["config_sha256"].as_str().unwrap_or("").to_string(),
                can_persist: tune["can_persist"].as_bool().unwrap_or(false),
                config_path: tune["config_path"].as_str().map(str::to_string),
                can_undo: tune["can_undo"].as_bool().unwrap_or(false),
                undo_depth: tune["undo_depth"].as_u64().unwrap_or(0) as usize,
                current,
            });
        }
    }

    // Sessions & Traffic
    let traffic = &stats["traffic"];
    let queries_total = traffic["queries_total"].as_u64().unwrap_or(0);
    let reads_offloaded_total = traffic["reads_offloaded_total"].as_u64().unwrap_or(0);
    let bytes_received_total = traffic["bytes_received_total"].as_u64().unwrap_or(0);
    let bytes_sent_total = traffic["bytes_sent_total"].as_u64().unwrap_or(0);
    sample.queries_total = queries_total;
    sample.reads_offloaded_total = reads_offloaded_total;

    sample.sessions_active = stats["sessions"]["active"].as_u64().unwrap_or(0);
    sample.sessions_open = stats["sessions"]["connections_open"].as_u64().unwrap_or(0);
    sample.sessions_waiting = stats["sessions"]["waiting_admission"].as_u64().unwrap_or(0);
    sample.sessions_rejected_total = stats["sessions"]["rejected_total"].as_u64().unwrap_or(0);
    sample.admission_waited_total = stats["sessions"]["admission_waited_total"]
        .as_u64()
        .unwrap_or(0);
    sample.admission_timeouts_total = stats["sessions"]["admission_timeouts_total"]
        .as_u64()
        .unwrap_or(0);

    // Nodes
    let nodes_sec = &stats["nodes"];
    sample.backend_slot_waits_total = nodes_sec["backend_capacity_waits_total"]
        .as_u64()
        .unwrap_or(0);
    sample.backend_slot_refusals_total = nodes_sec["backend_capacity_refusals_total"]
        .as_u64()
        .unwrap_or(0);
    sample.load_balancer = nodes_sec["load_balancer"]
        .as_str()
        .unwrap_or("round_robin")
        .to_string();
    sample.write_leader = nodes_sec["write_leader"]
        .as_str()
        .map(str::to_string)
        .or_else(|| {
            topo_res
                .as_ref()
                .ok()
                .and_then(|t| t["currentPrimary"].as_str())
                .map(str::to_string)
        });

    if let Some(arr) = nodes_sec["items"].as_array() {
        let mut lat_sum = 0.0;
        let mut lat_cnt = 0usize;
        for item in arr {
            let lat = item["latency_ms"].as_f64().unwrap_or(0.0);
            let healthy = item["healthy"].as_bool().unwrap_or(false);
            if healthy && lat > 0.0 {
                lat_sum += lat;
                lat_cnt += 1;
                sample.max_node_latency_ms = sample.max_node_latency_ms.max(lat);
            }
            if let Some(u) = item["backend_connections"]["in_use"].as_u64() {
                sample.backend_conns_in_use =
                    sample.backend_conns_in_use.saturating_add(u as usize);
            }
            if let Some(l) = item["backend_connections"]["limit"].as_u64() {
                sample.backend_conns_limit = sample.backend_conns_limit.saturating_add(l as usize);
            }
            sample.nodes.push(ProxyNodeInfo {
                address: item["address"].as_str().unwrap_or("").to_string(),
                role: item["role"].as_str().unwrap_or("unknown").to_string(),
                enabled: item["enabled"].as_bool().unwrap_or(true),
                healthy,
                write_leader: item["write_leader"].as_bool().unwrap_or(false),
                latency_ms: lat,
                failure_count: item["failure_count"].as_u64().unwrap_or(0) as u32,
                lag_bytes: item["lag_bytes"].as_u64(),
                primary_lsn: item["primary_lsn"].as_str().map(str::to_string),
                replay_lsn: item["replay_lsn"].as_str().map(str::to_string),
                circuit: item["circuit"].as_str().map(str::to_string),
                override_kind: item["override"].as_str().map(str::to_string),
                conns_in_use: item["backend_connections"]["in_use"]
                    .as_u64()
                    .map(|n| n as usize),
                conns_limit: item["backend_connections"]["limit"]
                    .as_u64()
                    .map(|n| n as usize),
                last_error: item["last_error"].as_str().map(str::to_string),
            });
        }
        if lat_cnt > 0 {
            sample.avg_node_latency_ms = lat_sum / lat_cnt as f64;
        }
    }

    // Cache
    let cache = &stats["cache"];
    sample.cache_enabled = cache["enabled"].as_bool().unwrap_or(false);
    let mut cache_hits_total = 0u64;
    let mut cache_misses_total = 0u64;
    let mut cache_invalidations_total = 0u64;
    let mut cache_skips_total = 0u64;
    if sample.cache_enabled {
        let l1 = &cache["tiers"]["l1"];
        let l2 = &cache["tiers"]["l2"];
        let l3 = &cache["tiers"]["l3"];
        let l1_h = l1["hits_total"].as_u64().unwrap_or(0);
        let l2_h = l2["hits_total"].as_u64().unwrap_or(0);
        let l3_h = l3["hits_total"].as_u64().unwrap_or(0);
        cache_hits_total = l1_h + l2_h + l3_h;
        cache_misses_total = cache["misses_total"].as_u64().unwrap_or(0);
        cache_skips_total = cache["skips_total"].as_u64().unwrap_or(0);
        cache_invalidations_total = cache["invalidations_total"].as_u64().unwrap_or(0);
        if cache_hits_total + cache_misses_total > 0 {
            sample.cache_hit_ratio =
                cache_hits_total as f64 / (cache_hits_total + cache_misses_total) as f64;
        }
        sample.cache_misses_total = cache_misses_total;
        sample.cache_puts_total = cache["puts_total"].as_u64().unwrap_or(0);
        sample.cache_skips_total = cache_skips_total;
        sample.cache_invalidations_total = cache_invalidations_total;
        sample.cache_compression_saved_bytes =
            cache["compression_saved_bytes"].as_u64().unwrap_or(0);
        sample.cache_not_cached_oversize =
            cache["not_cached"]["oversize_total"].as_u64().unwrap_or(0);
        sample.cache_not_cached_excluded =
            cache["not_cached"]["excluded_total"].as_u64().unwrap_or(0);
        sample.cache_l1_bytes = l1["bytes"].as_u64().unwrap_or(0);
        sample.cache_l2_bytes = l2["bytes"].as_u64().unwrap_or(0);
        sample.cache_l3_bytes = l3["bytes"].as_u64().unwrap_or(0);
        sample.cache_evictions_total = l1["evictions_total"].as_u64().unwrap_or(0)
            + l2["evictions_total"].as_u64().unwrap_or(0)
            + l3["evictions_total"].as_u64().unwrap_or(0);
        sample.single_flight_collapsed_total = cache["single_flight"]["collapsed_total"]
            .as_u64()
            .unwrap_or(0);
    }
    sample.cache_hits_total = cache_hits_total;

    // Gateways
    let gw = &stats["gateways"];
    sample.http_enabled = gw["http"]["enabled"].as_bool().unwrap_or(false);
    sample.http_idle = gw["http"]["pool"]["idle"].as_u64().unwrap_or(0) as usize;
    sample.graphql_enabled = gw["graphql"]["enabled"].as_bool().unwrap_or(false);
    sample.graphql_idle = gw["graphql"]["pool"]["idle"].as_u64().unwrap_or(0) as usize;
    sample.mcp_enabled = gw["mcp"]["enabled"].as_bool().unwrap_or(false);
    sample.mcp_idle = gw["mcp"]["pool"]["idle"].as_u64().unwrap_or(0) as usize;
    sample.mcp_tool_cache_hits = gw["mcp"]["tool_cache"]["hits_total"].as_u64().unwrap_or(0);

    // Pools
    let pools = &stats["pools"];
    sample.pool_enabled = pools["enabled"].as_bool().unwrap_or(false);
    if sample.pool_enabled {
        sample.pool_mode = pools["mode"].as_str().unwrap_or("session").to_string();
        sample.pool_max_size = pools["max_pool_size"].as_u64().unwrap_or(0) as u32;
        if let Some(ip) = pools["idle_pool"].as_object() {
            sample.pool_idle = ip.get("idle").and_then(Value::as_u64).unwrap_or(0) as usize;
            sample.pool_reuses_total = ip.get("reuses_total").and_then(Value::as_u64).unwrap_or(0);
            sample.pool_parked_total = ip.get("parked_total").and_then(Value::as_u64).unwrap_or(0);
            sample.pool_acquire_timeouts_total = ip
                .get("acquire_timeouts_total")
                .and_then(Value::as_u64)
                .unwrap_or(0);
            sample.pool_topped_up_total = ip
                .get("topped_up_total")
                .and_then(Value::as_u64)
                .unwrap_or(0);
            let denom = sample
                .pool_reuses_total
                .saturating_add(sample.pool_topped_up_total);
            sample.pool_reuse_ratio = if denom > 0 {
                sample.pool_reuses_total as f64 / denom as f64
            } else if sample.pool_reuses_total > 0 {
                1.0
            } else {
                0.0
            };
        }
    } else {
        sample.pool_mode = "session".to_string();
    }

    // Analytics summary from /api/stats
    let an_sec = &stats["analytics"];
    sample.analytics_enabled = an_sec["enabled"].as_bool().unwrap_or(false);
    sample.sql_errors_total = an_sec["errors_total"].as_u64().unwrap_or(0);
    sample.sql_slow_total = an_sec["slow_queries_total"].as_u64().unwrap_or(0);

    // Tenants
    if let Some(arr) = stats["tenants"]["items"].as_array() {
        for t in arr {
            sample.tenants.push(TenantSummaryInfo {
                tenant: t["tenant"].as_str().unwrap_or("").to_string(),
                sessions_active: t["sessions"]["active"].as_u64().unwrap_or(0) as usize,
                sessions_limit: t["sessions"]["limit"].as_u64().unwrap_or(0) as usize,
                queries_active: t["queries"]["active"].as_u64().unwrap_or(0) as usize,
                queries_limit: t["queries"]["limit"].as_u64().unwrap_or(0) as usize,
                replay_bytes: t["replay"]["bytes"].as_u64().unwrap_or(0) as usize,
                replay_limit: t["replay"]["byte_limit"].as_u64().unwrap_or(0) as usize,
                refusals_total: t["sessions"]["refusals_total"].as_u64().unwrap_or(0)
                    + t["queries"]["refusals_total"].as_u64().unwrap_or(0)
                    + t["replay"]["refusals_total"].as_u64().unwrap_or(0),
            });
        }
    }

    // Rate limit
    let rl = &stats["rate_limit"];
    sample.rate_limit_enabled = rl["enabled"].as_bool().unwrap_or(false);
    let mut rate_limited_total = rl["concurrency_refused_total"].as_u64().unwrap_or(0);
    if sample.rate_limit_enabled {
        sample.rate_limit_qps_cap = rl["default_qps"].as_u64().unwrap_or(0) as u32;
        sample.rate_limit_waiting = rl["waiting"].as_u64().unwrap_or(0);
        if let Some(decs) = rl["decisions_total"].as_object() {
            let mut map = BTreeMap::new();
            for (k, v) in decs {
                let n = v.as_u64().unwrap_or(0);
                if k.contains("reject") || k.contains("refus") {
                    rate_limited_total = rate_limited_total.saturating_add(n);
                }
                map.insert(k.clone(), n);
            }
            sample.rate_limit_decisions = map;
        }
    }
    sample.rate_limited_total = rate_limited_total;

    // Circuit breaker & Switchover & TR
    let cb = &stats["circuit_breaker"];
    sample.circuit_enabled = cb["enabled"].as_bool().unwrap_or(false);
    sample.circuit_open_nodes = cb["open_nodes"].as_u64().unwrap_or(0) as usize;
    sample.circuit_half_open_nodes = cb["half_open_nodes"].as_u64().unwrap_or(0) as usize;
    sample.circuit_fast_fails_total = cb["fast_fails_total"].as_u64().unwrap_or(0);

    let sw = &stats["switchover"];
    if sw["enabled"].as_bool().unwrap_or(false) {
        sample.switchover_state = sw["state"].as_str().unwrap_or("open").to_string();
        sample.switchover_reason = sw["reason"].as_str().map(str::to_string);
        sample.switchover_held_requests = sw["held_requests"].as_u64().unwrap_or(0) as usize;
        sample.switchover_held_for_ms = sw["held_for_ms"].as_u64();
        sample.switchover_holds_total = sw["holds_total"].as_u64().unwrap_or(0);
    } else {
        sample.switchover_state = "open".to_string();
    }

    let tr = &stats["transaction_replay"];
    sample.tr_enabled = tr["enabled"].as_bool().unwrap_or(false);
    sample.tr_mode = tr["mode"].as_str().unwrap_or("none").to_string();
    sample.tr_failovers_total = tr["failovers_total"].as_u64().unwrap_or(0);
    sample.tr_replayed_total = tr["transactions_replayed_total"].as_u64().unwrap_or(0);
    sample.tr_replay_failures_total = tr["replay_failures_total"].as_u64().unwrap_or(0);
    sample.tr_journal_committed = tr["journal"]["committed_total"].as_u64().unwrap_or(0);
    sample.tr_journal_statements = tr["journal"]["statements_total"].as_u64().unwrap_or(0);

    // Sharding
    let mut fanout_queries_total = 0u64;
    if let Ok(ref sh) = shard_res {
        if sh["enabled"].as_bool().unwrap_or(false) {
            fanout_queries_total = sh["fanout_queries_total"].as_u64().unwrap_or(0);
            let mut per_shard_stats: HashMap<String, (u64, f64)> = HashMap::new();
            let mut gini = 0.0;
            let mut max_med = 1.0;
            if let Some(ref skew) = skew_res {
                gini = skew["gini_coefficient"].as_f64().unwrap_or(0.0);
                max_med = skew["max_to_median_ratio"].as_f64().unwrap_or(1.0);
                if let Some(arr) = skew["per_shard"].as_array() {
                    let shard_sum: u64 = arr
                        .iter()
                        .map(|s| {
                            s["queries"]
                                .as_u64()
                                .or_else(|| s["requests"].as_u64())
                                .unwrap_or(0)
                        })
                        .sum();
                    for s in arr {
                        let id = s["shard_id"].as_str().unwrap_or("").to_string();
                        let q = s["queries"]
                            .as_u64()
                            .or_else(|| s["requests"].as_u64())
                            .unwrap_or(0);
                        let pct = s["share_pct"].as_f64().unwrap_or_else(|| {
                            if shard_sum > 0 {
                                (q as f64 / shard_sum as f64) * 100.0
                            } else {
                                0.0
                            }
                        });
                        per_shard_stats.insert(id, (q, pct));
                    }
                }
            }
            let mut shards = Vec::new();
            if let Some(arr) = sh["shards"].as_array() {
                for s in arr {
                    let id = s["id"].as_str().unwrap_or("").to_string();
                    let (queries, share_pct) =
                        per_shard_stats.get(&id).copied().unwrap_or((0, 0.0));
                    shards.push(ShardSummary {
                        id,
                        primary: s["primary"].as_str().unwrap_or("").to_string(),
                        replicas: s["replicas"]
                            .as_array()
                            .map(|r| {
                                r.iter()
                                    .filter_map(Value::as_str)
                                    .map(str::to_string)
                                    .collect()
                            })
                            .unwrap_or_default(),
                        slot_count: s["slot_count"].as_u64().unwrap_or(0) as u32,
                        writable: s["writable"].as_bool().unwrap_or(true),
                        is_nano: s["is_nano"].as_bool().unwrap_or(false),
                        authority_epoch: s["authority_epoch"].as_u64().unwrap_or(0),
                        queries,
                        share_pct,
                    });
                }
            }
            sample.sharding = Some(ShardingSummary {
                enabled: true,
                backend_engine: sh["backend_engine"]
                    .as_str()
                    .unwrap_or("postgresql")
                    .to_string(),
                two_phase_mode: sh["two_phase_commit_mode"]
                    .as_str()
                    .unwrap_or("off")
                    .to_string(),
                map_version: sh["shard_map_version"]
                    .as_u64()
                    .or_else(|| sh["version"].as_u64())
                    .unwrap_or(0),
                requests_total: sh["requests_total"].as_u64().unwrap_or(0),
                fanout_queries_total,
                replica_reads_total: sh["replica_reads_total"].as_u64().unwrap_or(0),
                scatter_qps: 0.0,
                in_doubt_2pc: sh["in_doubt_2pc"].as_u64().unwrap_or(0) as usize,
                handover_ranges_active: sh["handover_ranges"].as_array().map_or(0, Vec::len),
                handover_holds_total: sh["handover_holds_total"].as_u64().unwrap_or(0),
                gini_coefficient: gini,
                max_to_median_ratio: max_med,
                shards,
            });
        }
    }

    // DB vitals
    if let Some(dv_val) = db_vitals_opt {
        if let Ok(dv) = serde_json::from_value::<DbVitalsResponse>(dv_val) {
            sample.db_vitals = Some(dv);
        }
    }

    // Drilldowns & SQL analytics latency/operation factors
    let mut analytics_queries_total = 0u64;
    let mut analytics_time_us = 0u64;
    if let Some(ref v) = topq_res {
        if let Some(arr) = v["top_queries"].as_array() {
            let mut call_sum = 0u64;
            let mut avg_w = 0.0;
            let mut p50_w = 0.0;
            let mut p90_w = 0.0;
            let mut p99_w = 0.0;
            for item in arr {
                let calls = item["calls"].as_u64().unwrap_or(0);
                let total_ms = item["total_ms"].as_f64().unwrap_or(0.0);
                let avg_ms = item["avg_ms"].as_f64().unwrap_or(0.0);
                let p50_ms = item["p50_ms"].as_f64().unwrap_or(avg_ms);
                let p90_ms = item["p90_ms"].as_f64().unwrap_or(avg_ms);
                let p99_ms = item["p99_ms"].as_f64().unwrap_or(0.0);
                let operation = item["operation"].as_str().unwrap_or("").to_string();
                call_sum = call_sum.saturating_add(calls);
                avg_w += avg_ms * (calls as f64);
                p50_w += p50_ms * (calls as f64);
                p90_w += p90_ms * (calls as f64);
                p99_w += p99_ms * (calls as f64);
                sample.top_queries.push(TopQueryEntry {
                    fingerprint: item["fingerprint"]
                        .as_str()
                        .map(str::to_string)
                        .or_else(|| item["fingerprint"].as_u64().map(|n| format!("{n:016x}")))
                        .unwrap_or_default(),
                    normalized: item["normalized"].as_str().unwrap_or("").to_string(),
                    operation,
                    calls,
                    total_ms,
                    avg_ms,
                    p50_ms,
                    p90_ms,
                    p99_ms,
                    rows: item["rows"].as_u64().unwrap_or(0),
                    errors: item["errors"].as_u64().unwrap_or(0),
                });
            }
            if call_sum > 0 {
                sample.sql_avg_ms = avg_w / call_sum as f64;
                sample.sql_p50_ms = p50_w / call_sum as f64;
                sample.sql_p90_ms = p90_w / call_sum as f64;
                sample.sql_p99_ms = p99_w / call_sum as f64;
            }
        }
        if let Some(sum) = v.get("summary").and_then(Value::as_object) {
            analytics_queries_total = sum
                .get("total_queries")
                .and_then(Value::as_u64)
                .unwrap_or(0);
            analytics_time_us = sum
                .get("total_time_us")
                .and_then(Value::as_u64)
                .unwrap_or(0);
            if let Some(avg) = sum.get("avg_ms").and_then(Value::as_f64) {
                if avg > 0.0 {
                    sample.sql_avg_ms = avg;
                }
            }
            if let Some(ops) = sum.get("by_operation").and_then(Value::as_object) {
                sample.select_calls_total = ops
                    .get("SELECT")
                    .and_then(|o| o.get("calls"))
                    .and_then(Value::as_u64)
                    .unwrap_or(0);
                let ins = ops
                    .get("INSERT")
                    .and_then(|o| o.get("calls"))
                    .and_then(Value::as_u64)
                    .unwrap_or(0);
                let upd = ops
                    .get("UPDATE")
                    .and_then(|o| o.get("calls"))
                    .and_then(Value::as_u64)
                    .unwrap_or(0);
                let del = ops
                    .get("DELETE")
                    .and_then(|o| o.get("calls"))
                    .and_then(Value::as_u64)
                    .unwrap_or(0);
                sample.dml_calls_total = ins.saturating_add(upd).saturating_add(del);
                let rw_sum = sample
                    .select_calls_total
                    .saturating_add(sample.dml_calls_total);
                if rw_sum > 0 {
                    sample.read_sql_pct =
                        (sample.select_calls_total as f64 / rw_sum as f64) * 100.0;
                }
            }
            if let Some(by_node) = sum.get("by_node").and_then(Value::as_object) {
                for (node_addr, val) in by_node {
                    let c = val["calls"].as_u64().unwrap_or(0);
                    let a = val["avg_ms"].as_f64().unwrap_or(0.0);
                    sample.node_sql_stats.insert(node_addr.clone(), (c, a));
                }
            }
        }
    }
    if let Some(ref v) = slow_res {
        if let Some(arr) = v["entries"].as_array() {
            for item in arr {
                sample.slow_queries.push(SlowQueryEntry {
                    duration_ms: item["duration_ms"].as_f64().unwrap_or(0.0),
                    query: item["query"].as_str().unwrap_or("").to_string(),
                    user: item["user"].as_str().unwrap_or("").to_string(),
                    database: item["database"].as_str().unwrap_or("").to_string(),
                    node: item["node"].as_str().unwrap_or("").to_string(),
                    rows: item["rows"].as_u64().unwrap_or(0),
                });
            }
        }
    }
    if let Some(ref v) = pat_res {
        if let Some(arr) = v["alerts"].as_array() {
            for item in arr {
                sample.patterns.push(PatternAlertEntry {
                    kind: item["kind"].as_str().unwrap_or("").to_string(),
                    severity: item["severity"].as_str().unwrap_or("").to_string(),
                    description: item["description"].as_str().unwrap_or("").to_string(),
                    occurrences: item["occurrences"].as_u64().unwrap_or(0),
                });
            }
        }
    }
    if let Some(ref v) = heat_res {
        if let Some(arr) = v["tables"].as_array() {
            for item in arr {
                let hits = item["hits"].as_u64().unwrap_or(0);
                let misses = item["misses"].as_u64().unwrap_or(0);
                let total = hits + misses;
                sample.cache_heatmap.push(HeatmapTableEntry {
                    table: item["table"].as_str().unwrap_or("").to_string(),
                    hits,
                    misses,
                    writes: item["writes"]
                        .as_u64()
                        .or_else(|| item["invalidations"].as_u64())
                        .unwrap_or(0),
                    hit_ratio: if total > 0 {
                        hits as f64 / total as f64
                    } else {
                        0.0
                    },
                });
            }
        }
        if let Some(recs) = v["recommendations"].as_array() {
            for r in recs {
                if let Some(msg) = r["message"].as_str().or_else(|| r["summary"].as_str()) {
                    sample.cache_recommendations.push(msg.to_string());
                }
            }
        }
    }
    if let Some(ref v) = anom_res {
        if let Some(arr) = v["events"].as_array() {
            for item in arr {
                sample.anomalies.push(AnomalyEventEntry {
                    kind: item["kind"].as_str().unwrap_or("anomaly").to_string(),
                    severity: item["severity"].as_str().unwrap_or("info").to_string(),
                    detail: item["description"]
                        .as_str()
                        .or_else(|| item["query"].as_str())
                        .unwrap_or("")
                        .to_string(),
                });
            }
        }
    }

    // Derive live per-second rates
    let sharding_requests_total = sample.sharding.as_ref().map_or(0, |s| s.requests_total);
    if let Some(p) = prev {
        let dt = now.saturating_duration_since(p.sampled_at).as_secs_f64();
        if dt >= 0.05 && queries_total >= p.queries_total {
            sample.total_qps = (queries_total - p.queries_total) as f64 / dt;
            sample.cache_hit_qps = cache_hits_total.saturating_sub(p.cache_hits_total) as f64 / dt;
            sample.cache_miss_qps =
                cache_misses_total.saturating_sub(p.cache_misses_total) as f64 / dt;
            sample.cache_inval_per_sec =
                cache_invalidations_total.saturating_sub(p.cache_invalidations_total) as f64 / dt;
            sample.cache_skip_qps =
                cache_skips_total.saturating_sub(p.cache_skips_total) as f64 / dt;
            sample.offload_read_qps =
                reads_offloaded_total.saturating_sub(p.reads_offloaded_total) as f64 / dt;
            sample.primary_qps =
                (sample.total_qps - sample.cache_hit_qps - sample.offload_read_qps).max(0.0);
            sample.rate_limited_qps =
                rate_limited_total.saturating_sub(p.rate_limited_total) as f64 / dt;
            sample.bytes_in_per_sec =
                bytes_received_total.saturating_sub(p.bytes_received_total) as f64 / dt;
            sample.bytes_out_per_sec =
                bytes_sent_total.saturating_sub(p.bytes_sent_total) as f64 / dt;
            sample.pool_reuse_per_sec =
                sample.pool_reuses_total.saturating_sub(p.pool_reuses_total) as f64 / dt;
            // If `AdminState.metrics` has not flushed within a sub-second window while
            // direct atomic counters (`sharding.requests_total`) or active sessions show live work,
            // fall back cleanly so QPS never drops spuriously to `0/s`.
            if queries_total == p.queries_total {
                if sharding_requests_total > p.sharding_requests_total {
                    sample.total_qps =
                        (sharding_requests_total - p.sharding_requests_total) as f64 / dt;
                    sample.primary_qps =
                        (sample.total_qps - sample.cache_hit_qps - sample.offload_read_qps)
                            .max(0.0);
                } else if dt < 0.6 && sample.sessions_active > 0 && p.last_total_qps > 0.0 {
                    sample.total_qps = p.last_total_qps;
                    sample.cache_hit_qps = p.last_cache_hit_qps;
                    sample.offload_read_qps = p.last_offload_qps;
                    sample.primary_qps = p.last_primary_qps;
                    sample.bytes_in_per_sec = p.last_bytes_in_per_sec;
                    sample.bytes_out_per_sec = p.last_bytes_out_per_sec;
                }
            }
            if analytics_queries_total > p.analytics_queries_total
                && analytics_time_us >= p.analytics_time_us
            {
                let dq = analytics_queries_total - p.analytics_queries_total;
                let dt_us = analytics_time_us - p.analytics_time_us;
                sample.sql_avg_ms = (dt_us as f64 / dq as f64) / 1000.0;
            }
            if let Some(ref mut sh) = sample.sharding {
                sh.scatter_qps =
                    fanout_queries_total.saturating_sub(p.fanout_queries_total) as f64 / dt;
            }
        }
    }

    let next_prev = PrevProxyCounters {
        sampled_at: now,
        queries_total,
        cache_hits_total,
        cache_misses_total,
        cache_invalidations_total,
        cache_skips_total,
        reads_offloaded_total,
        rate_limited_total,
        bytes_received_total,
        bytes_sent_total,
        fanout_queries_total,
        sharding_requests_total,
        pool_reuses_total: sample.pool_reuses_total,
        analytics_queries_total,
        analytics_time_us,
        last_total_qps: sample.total_qps,
        last_cache_hit_qps: sample.cache_hit_qps,
        last_offload_qps: sample.offload_read_qps,
        last_primary_qps: sample.primary_qps,
        last_bytes_in_per_sec: sample.bytes_in_per_sec,
        last_bytes_out_per_sec: sample.bytes_out_per_sec,
    };
    (sample, Some(next_prev))
}
