//! `heliosdb-proxy top` — Live terminal topology monitor & hot control plane.
//!
//! Renders an animated architecture canvas spanning Client Gateways,
//! HeliosProxy pipeline stages, and underlying database internals
//! (`/api/db/vitals` + `/api/stats`), with 15-minute DVR playback and a live
//! hot-tuning control drawer (`Enter` ephemeral, `Ctrl+S` persist, `u` undo).

pub mod canvas;
pub mod control;
pub mod model;
pub mod poller;
pub mod term;
pub mod views;

use crate::top::canvas::{CellCanvas, HitTarget, ViewTab};
use crate::top::control::{ControlActionRequest, ControlCategory, ControlDrawer};
use crate::top::model::{ClusterFrame, DvrRingBuffer, SparklineHistory};
use crate::top::poller::{resolve_endpoints, Poller};
use crate::top::term::{query_terminal_size, spawn_input_reader, InputEvent, KeyCode, RawTerminal};
use crate::top::views::{render_screen, ViewContext};
use clap::Args;
use serde_json::json;
use std::io::{IsTerminal, Write};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

#[derive(Args, Debug, Clone)]
pub struct TopArgs {
    /// Single HeliosProxy admin endpoint URL or `host:port` (defaults to `HELIOS_ADMIN_URL`).
    #[arg(long, default_value = "http://127.0.0.1:9090")]
    pub admin: String,

    /// Comma-separated cluster admin endpoints (`http://p1:9090,http://p2:9090`, defaults to `HELIOS_CLUSTER_ENDPOINTS`).
    #[arg(long)]
    pub endpoints: Option<String>,

    /// Admin bearer token (defaults to `HELIOS_ADMIN_TOKEN`).
    #[arg(long)]
    pub token: Option<String>,

    /// Telemetry poll interval in milliseconds (>= 200).
    #[arg(long, default_value_t = 1000)]
    pub interval_ms: u64,

    /// Per-HTTP-request timeout in milliseconds (>= 200).
    #[arg(long, default_value_t = 2500)]
    pub timeout_ms: u64,

    /// Optional direct PostgreSQL URL(s) (`postgres://user:pass@host:port/db`) for client-side DB vitals probing.
    #[arg(long = "db-url")]
    pub db_urls: Vec<String>,

    /// Disable querying `/api/db/vitals` and `--db-url` probes.
    #[arg(long)]
    pub no_db_vitals: bool,

    /// Use strict 7-bit ASCII box-drawing, conduits, and sparklines.
    #[arg(long)]
    pub ascii: bool,

    /// Poll a live delta snapshot once, print to stdout, and exit cleanly (for non-TTY / scripts).
    #[arg(long)]
    pub once: bool,

    /// Emit machine-readable JSON snapshot when paired with `--once`.
    #[arg(long)]
    pub json: bool,

    /// Initial view tab number (`1`=Topology, `2`=Cluster/Shards, `3`=Sessions/Locks, `4`=SlowSQL, `5`=Cache, `6`=Pools/HA).
    #[arg(long, default_value_t = 1)]
    pub view: u8,

    /// Named initial view tab (`topology|shards|sessions|slow|cache|pools`, overrides `--view`).
    #[arg(long)]
    pub tab: Option<String>,

    /// Fixed canvas width override (used by `--once` when stdout has no TTY; defaults to 120).
    #[arg(long)]
    pub width: Option<u16>,

    /// Fixed canvas height override (used by `--once` when stdout has no TTY; defaults to 38).
    #[arg(long)]
    pub height: Option<u16>,

    /// Seconds of telemetry retained in the DVR rewind buffer (default 900 = 15m).
    #[arg(long, default_value_t = 900)]
    pub history_secs: usize,
}

pub async fn run_cli(args: TopArgs) -> i32 {
    let endpoints = match resolve_endpoints(&args.admin, args.endpoints.as_deref()) {
        Ok(eps) => eps,
        Err(e) => {
            eprintln!("error: {e}");
            return 2;
        }
    };
    let token = args.token.clone().filter(|t| !t.is_empty()).or_else(|| {
        std::env::var("HELIOS_ADMIN_TOKEN")
            .ok()
            .filter(|t| !t.is_empty())
    });

    let interval_ms = args.interval_ms.max(200);
    let timeout = Duration::from_millis(args.timeout_ms.max(200));

    let mut poller = match Poller::new(
        endpoints.clone(),
        token,
        timeout,
        &args.db_urls,
        args.no_db_vitals,
    ) {
        Ok(p) => p,
        Err(e) => {
            eprintln!("error: {e}");
            return 2;
        }
    };

    let initial_tab = match args.tab.as_deref() {
        Some(raw) => match ViewTab::from_cli_name(raw) {
            Some(t) => t,
            None => {
                eprintln!(
                    "error: unknown --tab {:?}; expected one of topology|shards|sessions|slow|cache|pools (or 1..6)",
                    raw
                );
                return 2;
            }
        },
        None => tab_from_num(args.view),
    };

    if args.once || !std::io::stdin().is_terminal() || !std::io::stdout().is_terminal() {
        return run_once(&mut poller, &args, initial_tab).await;
    }

    run_interactive(poller, &args, interval_ms, initial_tab).await
}

fn tab_from_num(n: u8) -> ViewTab {
    match n {
        2 => ViewTab::ClusterShards,
        3 => ViewTab::SessionsLocks,
        4 => ViewTab::SlowSql,
        5 => ViewTab::CacheHeatmap,
        6 => ViewTab::PoolsAndHa,
        _ => ViewTab::Topology,
    }
}

async fn run_once(poller: &mut Poller, args: &TopArgs, tab: ViewTab) -> i32 {
    let _first = poller.poll_once(tab, None).await;
    // Cross the server's 1s metrics sync tick so `--once` computes real non-zero QPS/TPS deltas.
    tokio::time::sleep(Duration::from_millis(1150)).await;
    let frame = poller.poll_once(tab, None).await;

    let any_reachable = frame.proxies.iter().any(|p| p.reachable) || !frame.db_nodes.is_empty();
    if args.json {
        let payload = frame_to_json(&frame);
        println!(
            "{}",
            serde_json::to_string_pretty(&payload).unwrap_or_else(|_| "{}".to_string())
        );
        return if any_reachable { 0 } else { 1 };
    }

    let (term_w, term_h) = query_terminal_size().unwrap_or((120, 38));
    let w = args.width.unwrap_or(term_w).max(40);
    let h = args.height.unwrap_or(term_h).max(12);
    let use_color =
        std::io::stdout().is_terminal() && std::env::var_os("NO_COLOR").is_none() && !args.ascii;

    let mut dvr = DvrRingBuffer::new(args.history_secs);
    let mut sparks = SparklineHistory::new(60);
    sparks.push_frame(&frame);
    dvr.push(frame);

    let mut canvas = CellCanvas::new(w, h, args.ascii, use_color);
    let ctx = ViewContext {
        tab,
        focus_proxy: None,
        dvr: &dvr,
        sparks: &sparks,
        poll_interval_ms: args.interval_ms.max(200),
        phase_tick: 1,
        toast: None,
    };
    render_screen(&mut canvas, &ctx);
    println!("{}", canvas.render_plain_text(use_color));

    if any_reachable {
        0
    } else {
        1
    }
}

async fn run_interactive(
    mut poller: Poller,
    args: &TopArgs,
    interval_ms: u64,
    mut tab: ViewTab,
) -> i32 {
    let _raw = match RawTerminal::enter() {
        Ok(r) => r,
        Err(e) => {
            eprintln!("failed to initialize raw terminal: {e} (try --once)");
            return 1;
        }
    };

    let (w, h) = query_terminal_size().unwrap_or((120, 38));
    let color_enabled = std::env::var_os("NO_COLOR").is_none() && !args.ascii;
    let mut canvas = CellCanvas::new(w, h, args.ascii, color_enabled);

    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<InputEvent>();
    let stop_reader = Arc::new(AtomicBool::new(false));
    let reader_handle = spawn_input_reader(tx.clone(), stop_reader.clone());

    #[cfg(unix)]
    let mut sigwinch =
        tokio::signal::unix::signal(tokio::signal::unix::SignalKind::window_change()).ok();
    #[cfg(not(unix))]
    let mut sigwinch: Option<()> = None;

    let mut dvr = DvrRingBuffer::new(args.history_secs);
    let mut sparks = SparklineHistory::new(60);
    let mut drawer = ControlDrawer::new();
    let mut focus_proxy: Option<usize> = None;
    let mut phase_tick = 0u64;
    let mut poll_count = 0u64;
    let mut toast: Option<(String, bool, std::time::Instant)> = None;
    let mut force_full = true;

    // Immediate first sample
    let first = poller.poll_once(tab, focus_proxy).await;
    sparks.push_frame(&first);
    dvr.push(first);

    let mut poll_tick = tokio::time::interval(Duration::from_millis(interval_ms));
    poll_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut anim_tick = tokio::time::interval(Duration::from_millis(200));
    anim_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

    loop {
        if let Some((nw, nh)) = query_terminal_size() {
            if (nw, nh) != (canvas.width(), canvas.height()) {
                canvas.resize(nw, nh);
                force_full = true;
            }
        }
        let active_toast = toast.as_ref().and_then(|(m, err, exp)| {
            (std::time::Instant::now() < *exp).then(|| (m.clone(), *err))
        });

        {
            let ctx = ViewContext {
                tab,
                focus_proxy,
                dvr: &dvr,
                sparks: &sparks,
                poll_interval_ms: interval_ms,
                phase_tick,
                toast: active_toast.as_ref(),
            };
            render_screen(&mut canvas, &ctx);
            drawer.render(&mut canvas, dvr.active_frame(), focus_proxy);
        }

        let diff = canvas.render_diff(force_full);
        force_full = false;
        if !diff.is_empty() {
            let mut stdout = std::io::stdout();
            let _ = stdout.write_all(&diff);
            let _ = stdout.flush();
        }

        tokio::select! {
            _ = poll_tick.tick() => {
                let sample = poller.poll_once(tab, focus_proxy).await;
                sparks.push_frame(&sample);
                dvr.push(sample);
                poll_count = poll_count.wrapping_add(1);
                if poll_count % 5 == 0 {
                    force_full = true;
                }
            }
            _ = anim_tick.tick() => {
                phase_tick = phase_tick.wrapping_add(1);
            }
            _ = wait_sigwinch(&mut sigwinch) => {
                if let Some((nw, nh)) = query_terminal_size() {
                    canvas.resize(nw, nh);
                    force_full = true;
                }
            }
            maybe_ev = rx.recv() => {
                let Some(ev) = maybe_ev else {
                    break;
                };
                match ev {
                    InputEvent::Resize(nw, nh) => {
                        canvas.resize(nw, nh);
                        force_full = true;
                    }
                    InputEvent::MouseClick { col, row, .. } => {
                        if let Some(target) = canvas.hit_test(col, row) {
                            match target {
                                HitTarget::Tab(t) => {
                                    tab = t;
                                    drawer.close();
                                    force_full = true;
                                }
                                HitTarget::ProxyFocus(f_idx) => {
                                    focus_proxy = f_idx;
                                    force_full = true;
                                    if let Some(latest) = dvr.latest_frame().cloned() {
                                        let rebuilt = ClusterFrame::build(
                                            latest.captured_at,
                                            latest.proxies,
                                            latest.direct_db_vitals,
                                            focus_proxy,
                                        );
                                        dvr.push(rebuilt);
                                    }
                                }
                                HitTarget::TuneOpen => {
                                    if drawer.open {
                                        drawer.close();
                                    } else {
                                        drawer.open_for(poller.endpoints().len());
                                    }
                                    force_full = true;
                                }
                                HitTarget::TuneCategory(idx) => {
                                    if idx < ControlCategory::ALL.len() {
                                        drawer.category = ControlCategory::ALL[idx];
                                        drawer.selected_row = 0;
                                    }
                                }
                                HitTarget::DvrToggle => {
                                    dvr.toggle_pause();
                                }
                            }
                        }
                    }
                    InputEvent::MouseScroll { up, .. } => {
                        if drawer.open {
                            let k = if up { KeyCode::Up } else { KeyCode::Down };
                            let _ = drawer.handle_key(k, dvr.active_frame(), focus_proxy);
                        } else if up {
                            dvr.step_back(1);
                        } else {
                            dvr.step_forward(1);
                        }
                    }
                    InputEvent::Key(key) => {
                        if key == KeyCode::CtrlC || (!drawer.open && key == KeyCode::Char('q')) {
                            break;
                        }
                        if drawer.open {
                            let was_open = drawer.open;
                            if let Some(action) = drawer.handle_key(key, dvr.active_frame(), focus_proxy) {
                                let msg = execute_control_action(&poller, action, focus_proxy).await;
                                toast = Some((
                                    msg.0,
                                    msg.1,
                                    std::time::Instant::now() + Duration::from_secs(4),
                                ));
                                let refreshed = poller.poll_once(tab, focus_proxy).await;
                                sparks.push_frame(&refreshed);
                                dvr.push(refreshed);
                                force_full = true;
                            } else if was_open && !drawer.open {
                                force_full = true;
                            }
                            continue;
                        }
                        match key {
                            KeyCode::F(1) | KeyCode::Char('1') => {
                                tab = ViewTab::Topology;
                                force_full = true;
                            }
                            KeyCode::F(2) | KeyCode::Char('2') => {
                                tab = ViewTab::ClusterShards;
                                force_full = true;
                            }
                            KeyCode::F(3) | KeyCode::Char('3') => {
                                tab = ViewTab::SessionsLocks;
                                force_full = true;
                            }
                            KeyCode::F(4) | KeyCode::Char('4') => {
                                tab = ViewTab::SlowSql;
                                force_full = true;
                            }
                            KeyCode::F(5) | KeyCode::Char('5') => {
                                tab = ViewTab::CacheHeatmap;
                                force_full = true;
                            }
                            KeyCode::F(6) | KeyCode::Char('6') => {
                                tab = ViewTab::PoolsAndHa;
                                force_full = true;
                            }
                            KeyCode::Char('t') => {
                                drawer.open_for(poller.endpoints().len());
                                force_full = true;
                            }
                            KeyCode::Char(' ') => dvr.toggle_pause(),
                            KeyCode::Char('[') => dvr.step_back(1),
                            KeyCode::Char(']') => dvr.step_forward(1),
                            KeyCode::Char('{') => dvr.step_back(30),
                            KeyCode::Char('}') => dvr.step_forward(30),
                            KeyCode::Char('l') | KeyCode::Char('L') => dvr.snap_live(),
                            KeyCode::Char('r') | KeyCode::Char('R') => force_full = true,
                            KeyCode::Char('0') => {
                                focus_proxy = None;
                                force_full = true;
                            }
                            KeyCode::Tab | KeyCode::Right => {
                                let n = poller.endpoints().len();
                                focus_proxy = match focus_proxy {
                                    None if n > 0 => Some(0),
                                    Some(i) if i + 1 < n => Some(i + 1),
                                    _ => None,
                                };
                                force_full = true;
                            }
                            KeyCode::BackTab | KeyCode::Left => {
                                let n = poller.endpoints().len();
                                focus_proxy = match focus_proxy {
                                    None => (n > 0).then(|| n - 1),
                                    Some(0) => None,
                                    Some(i) => Some(i - 1),
                                };
                                force_full = true;
                            }
                            _ => {}
                        }
                    }
                }
            }
        }
    }

    stop_reader.store(true, Ordering::SeqCst);
    let _ = reader_handle.join();
    0
}

#[cfg(unix)]
async fn wait_sigwinch(sig: &mut Option<tokio::signal::unix::Signal>) {
    match sig.as_mut() {
        Some(s) => {
            s.recv().await;
        }
        None => std::future::pending().await,
    }
}

#[cfg(not(unix))]
async fn wait_sigwinch(_sig: &mut Option<()>) {
    std::future::pending().await
}

async fn execute_control_action(
    poller: &Poller,
    action: ControlActionRequest,
    focus_proxy: Option<usize>,
) -> (String, bool) {
    let all = poller.endpoints();
    let targets: Vec<String> = match &action {
        ControlActionRequest::Tune { fleet_fanout, .. }
        | ControlActionRequest::Undo { fleet_fanout }
        | ControlActionRequest::HttpPost { fleet_fanout, .. } => {
            if *fleet_fanout || all.len() <= 1 {
                all.to_vec()
            } else if let Some(idx) = focus_proxy.filter(|&i| i < all.len()) {
                vec![all[idx].clone()]
            } else {
                vec![all[0].clone()]
            }
        }
    };

    match action {
        ControlActionRequest::Tune { patch, persist, .. } => {
            let mut body = serde_json::to_value(&patch).unwrap_or_else(|_| json!({}));
            if let Some(obj) = body.as_object_mut() {
                obj.insert("persist".to_string(), json!(persist));
            }
            let results = poller
                .call_targets(&targets, "POST", "/api/admin/tune", Some(body))
                .await;
            summarize_rpc_results(
                if persist {
                    "Applied live + saved to proxy.toml"
                } else {
                    "Applied live (ephemeral RAM)"
                },
                &results,
            )
        }
        ControlActionRequest::Undo { .. } => {
            let results = poller
                .call_targets(&targets, "POST", "/api/admin/tune/undo", None)
                .await;
            summarize_rpc_results("Reverted last tune patch", &results)
        }
        ControlActionRequest::HttpPost {
            path,
            body,
            summary,
            ..
        } => {
            let results = poller.call_targets(&targets, "POST", &path, body).await;
            summarize_rpc_results(&summary, &results)
        }
    }
}

fn summarize_rpc_results(
    label: &str,
    results: &[(String, Result<serde_json::Value, String>)],
) -> (String, bool) {
    let ok_n = results.iter().filter(|(_, r)| r.is_ok()).count();
    let total = results.len();
    if ok_n == total {
        let sha = results
            .first()
            .and_then(|(_, r)| r.as_ref().ok())
            .and_then(|v| v["config_sha256"].as_str())
            .map(|s| format!(" (#{})", s.get(..7).unwrap_or(s)))
            .unwrap_or_default();
        (format!("✓ {label}{sha} [{ok_n}/{total}]"), false)
    } else {
        let first_err = results
            .iter()
            .find_map(|(ep, r)| r.as_ref().err().map(|e| format!("{ep}: {e}")))
            .unwrap_or_else(|| "unknown error".to_string());
        (
            format!("✖ {label} failed ({ok_n}/{total}): {first_err}"),
            true,
        )
    }
}

pub fn frame_to_json(frame: &ClusterFrame) -> serde_json::Value {
    json!({
        "captured_at": frame.captured_at,
        "config_in_sync": frame.config_in_sync,
        "distinct_config_hashes": frame.distinct_hashes,
        "proxy_aggregate": {
            "total_qps": frame.agg_qps,
            "cache_hit_qps": frame.agg_cache_hit_qps,
            "offload_qps": frame.agg_offload_qps,
            "primary_qps": frame.agg_primary_qps,
            "rate_limited_qps": frame.agg_rate_limited_qps,
            "sessions_active": frame.agg_sessions_active,
            "sessions_waiting": frame.agg_sessions_waiting,
            "cache_hit_ratio": frame.agg_cache_hit_ratio,
            "cache_bytes": frame.agg_cache_bytes,
            "avg_node_latency_ms": frame.agg_avg_latency_ms,
            "max_wal_lag_bytes": frame.agg_max_wal_lag_bytes,
        },
        "db_cluster": frame.db_cluster,
        "db_nodes": frame.db_nodes,
        "proxies": frame.proxies.iter().map(|p| json!({
            "endpoint": p.endpoint,
            "node_id": p.node_id,
            "reachable": p.reachable,
            "error": p.error,
            "version": p.proxy_version,
            "uptime_secs": p.uptime_secs,
            "config_sha256": p.config_sha256,
            "draining": p.draining,
            "tr_enabled": p.tr_enabled,
            "tr_mode": p.tr_mode,
            "load_balancer": p.load_balancer,
            "write_leader": p.write_leader,
            "total_qps": p.total_qps,
            "sessions_active": p.sessions_active,
            "sessions_open": p.sessions_open,
            "nodes": p.nodes.iter().map(|n| json!({
                "address": n.address,
                "role": n.role,
                "healthy": n.healthy,
                "write_leader": n.write_leader,
                "latency_ms": n.latency_ms,
                "lag_bytes": n.lag_bytes,
            })).collect::<Vec<_>>(),
        })).collect::<Vec<_>>(),
        "alarms": frame.alarms.iter().map(|a| json!({
            "severity": format!("{:?}", a.severity),
            "source": a.source,
            "message": a.message,
        })).collect::<Vec<_>>(),
    })
}

#[cfg(test)]
mod rpc_summary_tests {
    use super::*;

    #[test]
    fn a_config_hash_is_shortened_between_characters() {
        for (hash, shown) in [
            ("0123456789", "(#0123456)"),
            ("0123", "(#0123)"),
            ("表表表", "(#表表表)"),
        ] {
            let answer = ("p1".to_string(), Ok(json!({ "config_sha256": hash })));
            let (line, failed) = summarize_rpc_results("reload", &[answer]);
            assert!(line.contains(shown) && !failed, "{line}");
        }
    }
}
