//! Multi-proxy fleet administration CLI (`heliosdb-proxy cluster ...`, `PX-H02`).
//!
//! Coordinates operational actions across multiple HeliosProxy admin endpoints
//! (`status`, `topology`, `drift`, `reload`, `upgrade`, `drain`, `undrain`,
//! `nodes`, `circuit`, `cache-flush`, `plugins-reload`), with deterministic
//! `--json` output and clear non-zero exit codes on drift or endpoint errors.

use clap::{Args, Subcommand};
use serde::Serialize;
use serde_json::Value;
use std::collections::BTreeSet;
use std::time::Duration;

#[derive(Args, Debug, Clone)]
pub struct ClusterArgs {
    /// Comma-separated admin base URLs or `host:port` endpoints (defaults to
    /// `HELIOS_CLUSTER_ENDPOINTS` env var).
    #[arg(long, global = true)]
    pub endpoints: Option<String>,

    /// Bearer token sent on `Authorization: Bearer <token>` admin calls
    /// (defaults to `HELIOS_ADMIN_TOKEN` env var).
    #[arg(long, global = true)]
    pub token: Option<String>,

    /// Request timeout per endpoint (seconds).
    #[arg(long, default_value_t = 10, global = true)]
    pub timeout_secs: u64,

    /// Emit machine-readable JSON to stdout.
    #[arg(long, global = true)]
    pub json: bool,

    #[command(subcommand)]
    pub action: ClusterAction,
}

#[derive(Subcommand, Debug, Clone)]
pub enum ClusterAction {
    /// Query `/api/fleet/status` across all endpoints.
    Status,
    /// Query `/topology` across all endpoints.
    Topology,
    /// Compare `config_sha256` across all endpoints; exits 2 on drift or error.
    Drift,
    /// Trigger `POST /api/admin/reload` across all endpoints.
    Reload,
    /// Manage rolling or orchestrated major-version upgrades across endpoints.
    Upgrade {
        /// Optional target endpoint for single-node `/api/upgrade/start`.
        #[arg(long)]
        from_version: Option<u32>,
        #[arg(long)]
        to_version: Option<u32>,
        #[arg(long)]
        to_address: Option<String>,
        /// Perform a rolling `drain -> reload -> undrain` across all fleet endpoints.
        #[arg(long)]
        rolling: bool,
    },
    /// Put one endpoint (or all endpoints when omitted) into drain mode (`POST /api/admin/drain`).
    Drain {
        /// Specific admin endpoint URL/host:port to drain.
        target: Option<String>,
    },
    /// Clear drain mode (`POST /api/admin/undrain`) on one endpoint or all endpoints.
    Undrain {
        /// Specific admin endpoint URL/host:port to undrain.
        target: Option<String>,
    },
    /// Query `/nodes` across all endpoints.
    Nodes,
    /// Query `/api/circuit` across all endpoints.
    Circuit,
    /// Flush query and edge caches across the cluster (`POST /api/cache/flush`).
    CacheFlush,
    /// Reload WASM plugins across the cluster (`POST /plugins/reload`).
    PluginsReload,
}

#[derive(Debug, Clone, Serialize)]
pub struct EndpointResult {
    pub endpoint: String,
    pub ok: bool,
    pub status: Option<u16>,
    pub body: Option<Value>,
    pub error: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct DriftReport {
    pub in_sync: bool,
    pub distinct_hashes: Vec<String>,
    pub results: Vec<EndpointResult>,
}

/// Normalize `--endpoints` CSV into clean `http(s)://...` base URLs.
pub fn parse_endpoints(raw: Option<&str>) -> std::result::Result<Vec<String>, String> {
    let raw = raw.unwrap_or("").trim();
    if raw.is_empty() {
        return Err(
            "no cluster endpoints specified; pass --endpoints http://127.0.0.1:9090,... or set HELIOS_CLUSTER_ENDPOINTS"
                .to_string(),
        );
    }
    let mut out = Vec::new();
    for item in raw.split(',') {
        let ep = item.trim().trim_end_matches('/');
        if ep.is_empty() {
            continue;
        }
        if ep.starts_with("http://") || ep.starts_with("https://") {
            out.push(ep.to_string());
        } else {
            out.push(format!("http://{ep}"));
        }
    }
    if out.is_empty() {
        return Err("cluster endpoints list is empty".to_string());
    }
    Ok(out)
}

fn filter_targets(endpoints: &[String], target: Option<&str>) -> Vec<String> {
    let Some(t) = target.map(str::trim).filter(|s| !s.is_empty()) else {
        return endpoints.to_vec();
    };
    let norm_t = if t.starts_with("http://") || t.starts_with("https://") {
        t.trim_end_matches('/').to_string()
    } else {
        format!("http://{}", t.trim_end_matches('/'))
    };
    let matched: Vec<String> = endpoints
        .iter()
        .filter(|e| *e == &norm_t)
        .cloned()
        .collect();
    if matched.is_empty() {
        vec![norm_t]
    } else {
        matched
    }
}

async fn call_endpoint(
    client: &reqwest::Client,
    base: &str,
    method: &str,
    path: &str,
    body: Option<Value>,
    token: Option<&str>,
) -> EndpointResult {
    let url = format!("{base}{path}");
    let mut builder = match method {
        "POST" => client.post(&url),
        _ => client.get(&url),
    };
    if let Some(tok) = token.filter(|t| !t.is_empty()) {
        builder = builder.header("Authorization", format!("Bearer {tok}"));
    }
    if let Some(payload) = body {
        builder = builder.json(&payload);
    }
    match builder.send().await {
        Ok(resp) => {
            let status = resp.status().as_u16();
            let ok = resp.status().is_success();
            let text = resp.text().await.unwrap_or_default();
            let parsed = serde_json::from_str::<Value>(&text)
                .ok()
                .or_else(|| (!text.is_empty()).then_some(Value::String(text)));
            EndpointResult {
                endpoint: base.to_string(),
                ok,
                status: Some(status),
                body: parsed,
                error: if ok {
                    None
                } else {
                    Some(format!("HTTP {status}"))
                },
            }
        }
        Err(e) => EndpointResult {
            endpoint: base.to_string(),
            ok: false,
            status: None,
            body: None,
            error: Some(e.to_string()),
        },
    }
}

async fn fan_out_all(
    client: &reqwest::Client,
    endpoints: &[String],
    method: &str,
    path: &str,
    body: Option<Value>,
    token: Option<&str>,
) -> Vec<EndpointResult> {
    let mut results = Vec::with_capacity(endpoints.len());
    for ep in endpoints {
        results.push(call_endpoint(client, ep, method, path, body.clone(), token).await);
    }
    results
}

/// Execute a `cluster` command and return `(exit_code, rendered_stdout)`.
pub async fn execute(args: &ClusterArgs) -> (i32, String) {
    let env_endpoints = std::env::var("HELIOS_CLUSTER_ENDPOINTS").ok();
    let endpoints_raw = args.endpoints.as_deref().or(env_endpoints.as_deref());
    let endpoints = match parse_endpoints(endpoints_raw) {
        Ok(e) => e,
        Err(msg) => {
            let v = serde_json::json!({ "ok": false, "error": msg });
            return (
                2,
                if args.json {
                    serde_json::to_string_pretty(&v).unwrap_or(msg)
                } else {
                    format!("error: {msg}")
                },
            );
        }
    };
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(args.timeout_secs.max(1)))
        .build()
        .unwrap_or_else(|_| reqwest::Client::new());
    let env_token = std::env::var("HELIOS_ADMIN_TOKEN").ok();
    let token = args
        .token
        .as_deref()
        .or(env_token.as_deref())
        .filter(|s| !s.is_empty());

    match &args.action {
        ClusterAction::Status => render_list(
            args.json,
            fan_out_all(&client, &endpoints, "GET", "/api/fleet/status", None, token).await,
        ),
        ClusterAction::Topology => render_list(
            args.json,
            fan_out_all(&client, &endpoints, "GET", "/topology", None, token).await,
        ),
        ClusterAction::Nodes => render_list(
            args.json,
            fan_out_all(&client, &endpoints, "GET", "/nodes", None, token).await,
        ),
        ClusterAction::Circuit => render_list(
            args.json,
            fan_out_all(&client, &endpoints, "GET", "/api/circuit", None, token).await,
        ),
        ClusterAction::Reload => render_list(
            args.json,
            fan_out_all(
                &client,
                &endpoints,
                "POST",
                "/api/admin/reload",
                None,
                token,
            )
            .await,
        ),
        ClusterAction::CacheFlush => render_list(
            args.json,
            fan_out_all(&client, &endpoints, "POST", "/api/cache/flush", None, token).await,
        ),
        ClusterAction::PluginsReload => render_list(
            args.json,
            fan_out_all(&client, &endpoints, "POST", "/plugins/reload", None, token).await,
        ),
        ClusterAction::Drain { target } => {
            let targets = filter_targets(&endpoints, target.as_deref());
            render_list(
                args.json,
                fan_out_all(&client, &targets, "POST", "/api/admin/drain", None, token).await,
            )
        }
        ClusterAction::Undrain { target } => {
            let targets = filter_targets(&endpoints, target.as_deref());
            render_list(
                args.json,
                fan_out_all(&client, &targets, "POST", "/api/admin/undrain", None, token).await,
            )
        }
        ClusterAction::Drift => {
            let results = fan_out_all(&client, &endpoints, "GET", "/config", None, token).await;
            let mut hashes = BTreeSet::new();
            let mut all_ok = true;
            for r in &results {
                if !r.ok {
                    all_ok = false;
                    continue;
                }
                if let Some(h) = r
                    .body
                    .as_ref()
                    .and_then(|b| b.get("config_sha256"))
                    .and_then(|v| v.as_str())
                    .filter(|s| !s.is_empty())
                {
                    hashes.insert(h.to_string());
                } else {
                    all_ok = false;
                }
            }
            let in_sync = all_ok && hashes.len() == 1;
            let report = DriftReport {
                in_sync,
                distinct_hashes: hashes.into_iter().collect(),
                results,
            };
            let code = if in_sync { 0 } else { 2 };
            let out = if args.json {
                serde_json::to_string_pretty(&report).unwrap_or_default()
            } else {
                format!(
                    "drift check: in_sync={} hashes={:?} ({} endpoints)",
                    report.in_sync,
                    report.distinct_hashes,
                    report.results.len()
                )
            };
            (code, out)
        }
        ClusterAction::Upgrade {
            from_version,
            to_version,
            to_address,
            rolling,
        } => {
            if *rolling {
                let mut steps = Vec::new();
                let mut all_ok = true;
                for ep in &endpoints {
                    for (method, path) in [
                        ("POST", "/api/admin/drain"),
                        ("POST", "/api/admin/reload"),
                        ("POST", "/api/admin/undrain"),
                    ] {
                        let res = call_endpoint(&client, ep, method, path, None, token).await;
                        if !res.ok {
                            all_ok = false;
                        }
                        steps.push(res);
                    }
                }
                let code = if all_ok { 0 } else { 1 };
                let out = if args.json {
                    serde_json::to_string_pretty(&serde_json::json!({
                        "ok": all_ok,
                        "mode": "rolling",
                        "steps": steps,
                    }))
                    .unwrap_or_default()
                } else {
                    format!(
                        "rolling upgrade complete: ok={all_ok} steps={}",
                        steps.len()
                    )
                };
                return (code, out);
            }
            if let (Some(fv), Some(tv), Some(addr)) = (from_version, to_version, to_address) {
                let payload = serde_json::json!({
                    "from_version": fv,
                    "to_version": tv,
                    "from_address": "",
                    "to_address": addr,
                });
                return render_list(
                    args.json,
                    vec![
                        call_endpoint(
                            &client,
                            &endpoints[0],
                            "POST",
                            "/api/upgrade/start",
                            Some(payload),
                            token,
                        )
                        .await,
                    ],
                );
            }
            render_list(
                args.json,
                fan_out_all(&client, &endpoints, "GET", "/api/upgrade", None, token).await,
            )
        }
    }
}

fn render_list(json: bool, results: Vec<EndpointResult>) -> (i32, String) {
    let all_ok = !results.is_empty() && results.iter().all(|r| r.ok);
    let code = if all_ok { 0 } else { 1 };
    let out = if json {
        serde_json::to_string_pretty(&serde_json::json!({
            "ok": all_ok,
            "endpoints": results,
        }))
        .unwrap_or_default()
    } else {
        results
            .iter()
            .map(|r| {
                if r.ok {
                    format!(
                        "{}: ok ({})",
                        r.endpoint,
                        r.status.map(|s| s.to_string()).unwrap_or_default()
                    )
                } else {
                    format!(
                        "{}: FAIL ({})",
                        r.endpoint,
                        r.error.as_deref().unwrap_or("unknown error")
                    )
                }
            })
            .collect::<Vec<_>>()
            .join("\n")
    };
    (code, out)
}

/// CLI entrypoint called by `main.rs`.
pub async fn run_cli(args: ClusterArgs) -> i32 {
    let (code, output) = execute(&args).await;
    println!("{output}");
    code
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_endpoints_normalizes_csv_and_rejects_empty() {
        assert!(parse_endpoints(None).is_err());
        assert!(parse_endpoints(Some(" , ")).is_err());
        assert_eq!(
            parse_endpoints(Some("127.0.0.1:9090, http://127.0.0.1:9091/")).unwrap(),
            vec![
                "http://127.0.0.1:9090".to_string(),
                "http://127.0.0.1:9091".to_string()
            ]
        );
    }
}
